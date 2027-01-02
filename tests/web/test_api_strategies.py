"""Web API tests for strategy control & config CRUD endpoints (§7.2, §9.6–§9.9, B9)."""

from __future__ import annotations

import asyncio
import datetime
from pathlib import Path
import sys
from typing import Any

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.clock import FakeClock  # noqa: E402
from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.constants import E_ACCOUNT_NOT_READY, E_INTERNAL  # noqa: E402
from qmt_gateway.core import pnl_service  # noqa: E402
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig  # noqa: E402
from qmt_gateway.errors import GatewayError  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.storage.db import UnitOfWork  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER  # noqa: E402
from tests.component.test_shared_allocation import _seed_credit_snapshot  # noqa: E402
from tests.component.test_strategy_pnl_service import SYM, YUAN, _enable, _quote, _scan, _stock_env  # noqa: E402
from tests.helpers.b_series_kit import seed_owner_ledger  # noqa: E402
import json
import os
import stat
import time
from qmt_gateway.web.server import serve_web  # noqa: E402

pytestmark = pytest.mark.trading_days("20261222")

WEB_TOKEN = "b9_strat_web_bearer_token_at_least_32_characters_long"
AGENT_TOKEN = "b9_strat_agent_htsc01_token_at_least_32_characters"
_GRID_PARAMS = {"account": "acc_a", "symbol": "600519.SH", "capital_yuan": 60_000, "base_mode": "buy"}


def _clock_at(hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, 22, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _make_cfg(tmp_path: Path) -> Any:
    return load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "strat_web.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{(tmp_path / "logs").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_b: {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b9-strat"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{(tmp_path / "st").as_posix()}"\n'
        '  env_allowlist: ["TICKFLOW_TOKEN"]\n'
    )


def _headers(extra: dict[str, str] | None = None) -> dict[str, str]:
    base = {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }
    if extra:
        base.update(extra)
    return base


async def test_strategy_control_guards_cas_idempotency_rate_limit_and_stop_all(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    child_code = "import sys; sys.stdin.readline(); cmd = sys.stdin.readline().strip(); sys.exit(0)"
    monkeypatch.setattr(svc.spm, "_build_argv", lambda *a, **kw: [sys.executable, "-c", child_code])
    try:
        svc.strategy_registry.create_strategy(
            "s_live",
            StrategyRevConfig(
                kind="managed",
                mode="paper",
                entry="strategies.grid:GridStrategy",
                allowed_accounts=("acc_a",),
                can_trade=False,
                takeover_required=True,
                duplicate_session="reject",
                stop_orders="cancel",
            ),
            request_id="cr-s_live",
            actor="op",
            publish=True,
        )
        svc.strategy_registry.create_strategy(
            "s_stopped",
            StrategyRevConfig(
                kind="managed",
                mode="live",
                entry="strategies.grid:GridStrategy",
                allowed_accounts=("acc_b",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
                stop_orders="cancel",
            ),
            request_id="cr-s_stopped",
            actor="op",
            publish=True,
        )
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. Origin mismatch -> 403; non-JSON Content-Type -> 415
                r_org = await client.post(
                    "/api/v1/strategies/s_live/start",
                    headers=_headers({"Origin": "https://evil.example"}),
                    json={"expected_rev": 0},
                )
                assert r_org.status_code == 403

                r_ct = await client.post(
                    "/api/v1/strategies/s_live/start",
                    headers={"Authorization": f"Bearer {WEB_TOKEN}", "Content-Type": "text/plain"},
                    content="{}",
                )
                assert r_ct.status_code == 415
                assert r_ct.headers.get("cache-control") == "no-store"

                # 2. Pause s_live first -> start returns risk_paused: True!
                r_bad_cf = await client.post(
                    "/api/v1/strategies/s_live/pause",
                    headers=_headers(),
                    json={"confirm_sid": "wrong", "reason": "check"},
                )
                assert r_bad_cf.status_code == 422

                r_p = await client.post(
                    "/api/v1/strategies/s_live/pause",
                    headers=_headers(),
                    json={"confirm_sid": "s_live", "reason": "ops_hold", "request_id": "req-pause-1"},
                )
                assert r_p.status_code == 200 and r_p.json()["paused"] is True

                # Idempotency replay with same request_id returns cached 200; different params -> 409!
                r_p2 = await client.post(
                    "/api/v1/strategies/s_live/pause",
                    headers=_headers(),
                    json={"confirm_sid": "s_live", "reason": "ops_hold", "request_id": "req-pause-1"},
                )
                assert r_p2.status_code == 200
                r_p_diff = await client.post(
                    "/api/v1/strategies/s_live/pause",
                    headers=_headers(),
                    json={"confirm_sid": "s_live", "reason": "other", "request_id": "req-pause-1"},
                )
                assert r_p_diff.status_code == 409 and r_p_diff.json()["error"]["data"]["reason"] == "request_id_reused"

                # 3. Start with wrong expected_rev -> 409 CAS
                r_cas = await client.post(
                    "/api/v1/strategies/s_live/start",
                    headers=_headers(),
                    json={"expected_rev": 99},
                )
                assert r_cas.status_code == 409

                # A live strategy that could not run is refused up front; the read-only check gives the same answer.
                r_pre = await client.get("/api/v1/strategies/s_stopped/preflight", headers=_headers())
                assert r_pre.status_code == 200 and r_pre.json()["ok"] is False
                assert [b["code"] for b in r_pre.json()["blockers"]] == ["alloc_not_enabled", "no_quote_source"]
                r_blk = await client.post(
                    "/api/v1/strategies/s_stopped/start", headers=_headers(), json={"expected_rev": 0}
                )
                assert r_blk.status_code == 409
                assert r_blk.json()["error"]["data"]["blockers"] == r_pre.json()["blockers"]
                for query, status in (("rev=x", 422), ("rev=9", 404)):
                    r_bad = await client.get(f"/api/v1/strategies/s_stopped/preflight?{query}", headers=_headers())
                    assert r_bad.status_code == status, query

                # 4. Valid start -> 200 with risk_paused=True & Cache-Control: no-store
                r_st = await client.post(
                    "/api/v1/strategies/s_live/start",
                    headers=_headers(),
                    json={"expected_rev": 0, "request_id": "req-start-1"},
                )
                assert r_st.status_code == 200
                assert r_st.headers.get("cache-control") == "no-store"
                body_st = r_st.json()
                assert body_st["risk_paused"] is True
                run_id = body_st["run_id"]
                assert run_id

                # 5. GET /strategies & /strategies/{sid}/status include rev pointers, safe_to_shutdown, last_run
                r_list = await client.get("/api/v1/strategies", headers=_headers())
                assert r_list.status_code == 200
                assert "safe_to_shutdown" in r_list.json() and "last_run" in r_list.json()
                r_det = await client.get("/api/v1/strategies/s_live/status", headers=_headers())
                assert r_det.status_code == 200
                det = r_det.json()
                assert det["current_rev"] == 1 and det["effective_rev"] == 1 and det["risk_paused"] is True

                # 6. stop-all requires confirm == 'STOP-ALL' and covers BOTH running AND stopped sids!
                r_sa_bad = await client.post(
                    "/api/v1/strategies/stop-all",
                    headers=_headers(),
                    json={"confirm": "NO"},
                )
                assert r_sa_bad.status_code == 422
                r_sa = await client.post(
                    "/api/v1/strategies/stop-all",
                    headers=_headers(),
                    json={"confirm": "STOP-ALL", "request_id": "req-stop-all-1"},
                )
                assert r_sa.status_code == 200
                assert set(r_sa.json()["stopped"]) == {"s_live", "s_stopped"}

                # Cancel jobs were enqueued for both (stop_orders='cancel')
                r_cj = await client.get("/api/v1/cancel-jobs", headers=_headers())
                assert r_cj.status_code == 200
                assert {j["scope_id"] for j in r_cj.json()["items"]} >= {"s_live", "s_stopped"}

                # 7. B10-01: restore-last-run with explicit sids filter starts ONLY checked strategies!
                for _ in range(50):
                    if not svc._app.spm.has_live_run("s_live"):
                        break
                    await asyncio.sleep(0.02)
                for rsid in ("s_live", "s_stopped"):
                    svc.strategy_registry.mark_restorable(rsid, rev=1)
                    sp = svc.strategy_registry.generation.strategies[rsid]
                    svc.strategy_registry.update_desired_action(
                        rsid,
                        desired="running",
                        action="none",
                        expected_rev=sp.desired.action_rev,
                        expected_run_id=sp.desired.run_id,
                        target_rev=1,
                        actor="op",
                    )
                r_rlr = await client.post(
                    "/api/v1/strategies/restore-last-run",
                    headers=_headers(),
                    json={"sids": ["s_live"], "request_id": "rlr-only-live"},
                )
                assert r_rlr.status_code == 200
                assert r_rlr.json()["started"] == ["s_live"]
                assert svc._app.spm.has_live_run("s_live") is True
                assert svc._app.spm.has_live_run("s_stopped") is False
                # Empty sids list starts nothing
                r_rlr_empty = await client.post(
                    "/api/v1/strategies/restore-last-run",
                    headers=_headers(),
                    json={"sids": [], "request_id": "rlr-empty"},
                )
                assert r_rlr_empty.status_code == 200 and r_rlr_empty.json()["started"] == []

                # 8. Per-sid rate limit (6/min -> 7th returns 429 E_BUSY)
                got_429 = False
                for i in range(10):
                    r_rl = await client.post(
                        "/api/v1/strategies/s_stopped/resume",
                        headers=_headers(),
                        json={"request_id": f"rl-{i}"},
                    )
                    if r_rl.status_code == 429:
                        got_429 = True
                        break
                assert got_429
    finally:
        await svc.stop(0.2)


async def test_strategy_config_crud_credential_once_concurrent_limits_and_archive_vs_apply(
    tmp_path: Path,
) -> None:
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. GET /api/v1/strategy-entries runs `qgw-strategy describe`
                r_desc = await client.get("/api/v1/strategy-entries", headers=_headers())
                assert r_desc.status_code == 200
                entry = r_desc.json()["strategies"]["strategies.grid:GridStrategy"]
                symbol_spec = entry["params_schema"]["$defs"]["GridParams"]["properties"]["symbol"]
                assert entry["two_sided_orders"] is True
                assert (symbol_spec["x-qgw-widget"], symbol_spec["x-qgw-group"]) == ("symbol", "primary")
                assert r_desc.json()["errors"] == {}

                # 2. Reject illegal entry & disallowed env_passthrough var!
                bad_entry = {
                    "sid": "s_bad_entry",
                    "config": {
                        "kind": "managed",
                        "mode": "paper",
                        "entry": "os:system",
                        "allowed_accounts": ["acc_a"],
                        "can_trade": False,
                    },
                }
                assert (await client.post("/api/v1/strategies", headers=_headers(), json=bad_entry)).status_code == 422

                bad_env = {
                    "sid": "s_bad_env",
                    "config": {
                        "kind": "managed",
                        "mode": "paper",
                        "entry": "strategies.grid:GridStrategy",
                        "allowed_accounts": ["acc_a"],
                        "can_trade": False,
                        "env_passthrough": ["QGW_WEB_TOKEN"],
                        "params": _GRID_PARAMS,
                    },
                }
                assert (await client.post("/api/v1/strategies", headers=_headers(), json=bad_env)).status_code == 422

                # Live strategies refuse to start above a 10s grace, so saving one must fail with the exact field.
                live = {
                    "kind": "managed",
                    "mode": "live",
                    "entry": "strategies.grid:GridStrategy",
                    "allowed_accounts": ["acc_a"],
                    "can_trade": True,
                    "cancel_on_disconnect": True,
                    "takeover_required": True,
                    "params": _GRID_PARAMS,
                }
                for sid, over, expected in (
                    ("s_grace_default", {}, 201),
                    ("s_grace_cap", {"disconnect_grace_ms": 10_000}, 201),
                    ("s_grace_over", {"disconnect_grace_ms": 30_000}, 422),
                    ("s_grace_paper", {"disconnect_grace_ms": 30_000, "mode": "paper", "can_trade": False,
                                       "cancel_on_disconnect": False}, 201),
                ):
                    r_live = await client.post(
                        "/api/v1/strategies", headers=_headers(), json={"sid": sid, "config": {**live, **over}}
                    )
                    assert r_live.status_code == expected, (sid, r_live.text)
                    if expected == 422:
                        assert r_live.json()["error"]["data"]["field"] == "disconnect_grace_ms"

                # 3. Create external_host strategy + save rev 2 + rollback (creates rev 3!) + list revisions
                ext_cfg = {
                    "kind": "external_host",
                    "mode": "paper",
                    "entry": "strategies.grid:GridStrategy",
                    "allowed_accounts": ["acc_a"],
                    "can_trade": False,
                    "params": _GRID_PARAMS,
                }
                r_cr = await client.post(
                    "/api/v1/strategies",
                    headers=_headers(),
                    json={"sid": "s_ext", "config": ext_cfg, "publish": True, "request_id": "cr-ext-1"},
                )
                assert r_cr.status_code == 201 and r_cr.json()["current_rev"] == 1

                ext_cfg2 = {
                    **ext_cfg,
                    "params": {**_GRID_PARAMS, "grid_bp": 400},
                }
                r_sv = await client.put(
                    "/api/v1/strategies/s_ext/config",
                    headers=_headers(),
                    json={"config": ext_cfg2, "expected_config_rev": 1, "request_id": "sv-ext-2"},
                )
                assert r_sv.status_code == 200 and r_sv.json()["current_rev"] == 2

                r_rb = await client.post(
                    "/api/v1/strategies/s_ext/config/rollback",
                    headers=_headers(),
                    json={"from_rev": 1, "expected_config_rev": 2, "request_id": "rb-ext-3"},
                )
                assert r_rb.status_code == 200 and r_rb.json()["current_rev"] == 3

                r_hist = await client.get("/api/v1/strategies/s_ext/config/revisions", headers=_headers())
                assert r_hist.status_code == 200 and len(r_hist.json()["revisions"]) == 3

                # 4. Credential issue returns secret ONCE ONLY; replay -> already_issued=True, NO secret
                r_c1 = await client.post(
                    "/api/v1/strategies/s_ext/credentials",
                    headers=_headers(),
                    json={"request_id": "cred-req-1", "expected_credential_version": None},
                )
                assert r_c1.status_code == 200
                c1 = r_c1.json()
                assert c1["already_issued"] is False and len(c1["secret"]) >= 32 and c1["credential_version"] == 1

                r_c1_rep = await client.post(
                    "/api/v1/strategies/s_ext/credentials",
                    headers=_headers(),
                    json={"request_id": "cred-req-1", "expected_credential_version": None},
                )
                assert r_c1_rep.status_code == 200
                c1_rep = r_c1_rep.json()
                assert c1_rep["already_issued"] is True
                assert "secret" not in c1_rep
                assert c1_rep["credential_version"] == 1  # Never re-rotated!

                # Read/history endpoints NEVER expose secret or K!
                r_cfg_get = await client.get("/api/v1/strategies/s_ext/config", headers=_headers())
                assert c1["secret"] not in r_cfg_get.text

                # 5. Concurrent limits CAS: two operators edit same version -> EXACTLY [1, 0] (one 200, one 409)
                r_lim_a, r_lim_b = await asyncio.gather(
                    client.put(
                        "/api/v1/strategies/s_ext/limits",
                        headers=_headers(),
                        json={"expected_limits_version": 1, "max_open_orders": 10},
                    ),
                    client.put(
                        "/api/v1/strategies/s_ext/limits",
                        headers=_headers(),
                        json={"expected_limits_version": 1, "max_open_orders": 20},
                    ),
                )
                assert sorted([r_lim_a.status_code, r_lim_b.status_code]) == [200, 409]

                # 6. Archive vs apply race with same expected_rev -> EXACTLY one 200 and one 409!
                cur_rev = (await client.get("/api/v1/strategies/s_ext/config", headers=_headers())).json()["action_rev"]
                r_arch, r_app = await asyncio.gather(
                    client.post(
                        "/api/v1/strategies/s_ext/archive",
                        headers=_headers(),
                        json={"confirm_sid": "s_ext", "expected_rev": cur_rev, "expected_run_id": None},
                    ),
                    client.post(
                        "/api/v1/strategies/s_ext/config/apply",
                        headers=_headers(),
                        json={"target_rev": 2, "expected_rev": cur_rev, "expected_run_id": None},
                    ),
                )
                assert sorted([r_arch.status_code, r_app.status_code]) == [200, 409]

                # Unarchive restores ACTIVE if archived
                if r_arch.status_code == 200:
                    r_un = await client.post("/api/v1/strategies/s_ext/unarchive", headers=_headers(), json={})
                    assert r_un.status_code == 200 and r_un.json()["state"] == "ACTIVE"

                # 7. Fee schedules create (with name) & list
                r_fs = await client.post(
                    "/api/v1/fee-schedules",
                    headers=_headers(),
                    json={
                        "commission_ppm": 200,
                        "min_commission_e4": 50000,
                        "stamp_duty_ppm": 500,
                        "transfer_fee_ppm": 10,
                        "name": "华泰万2",
                    },
                )
                assert r_fs.status_code == 201 and r_fs.json()["fee_ver"] >= 1
                assert r_fs.json()["name"] == "华泰万2"
                r_fs_l = await client.get("/api/v1/fee-schedules", headers=_headers())
                assert r_fs_l.status_code == 200 and len(r_fs_l.json()["items"]) >= 1
                assert any(
                    it["fee_ver"] == r_fs.json()["fee_ver"] and it["name"] == "华泰万2"
                    for it in r_fs_l.json()["items"]
                )
    finally:
        await svc.stop(0.2)


async def test_exclusive_mode_is_rejected_but_old_revisions_stay_usable(tmp_path: Path) -> None:
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            cfg = {"kind": "unmanaged_sdk", "allowed_accounts": ["acc_a"], "can_trade": True}
            asked = {**cfg, "exclusive_accounts": True}
            r = await client.post("/api/v1/strategies", headers=_headers(), json={"sid": "s_x", "config": asked})
            assert r.status_code == 422
            assert r.json()["error"]["data"]["field"] == "exclusive_accounts"
            assert "shared allocation" in r.json()["error"]["msg"]

            body = {"sid": "s_x", "config": {**cfg, "exclusive_accounts": False}, "publish": True}
            assert (await client.post("/api/v1/strategies", headers=_headers(), json=body)).status_code == 201
            r = await client.put(
                "/api/v1/strategies/s_x/config", headers=_headers(), json={"config": asked, "expected_config_rev": 1}
            )
            assert r.status_code == 422

            # A revision written before the removal: readable, publishable, and no longer blocks workbench orders.
            reg = svc.strategy_registry
            old_json = json.dumps({**reg.load_revision("s_x", 1).to_dict(), "exclusive_accounts": True})
            conn = svc._app.db.conn
            conn.execute(
                "INSERT INTO strategy_config_revs(sid, rev, kind, config_json, request_id, actor, note, created_us) "
                "VALUES('s_x', 2, 'unmanaged_sdk', ?, 'old', 'op', NULL, 1)",
                (old_json,),
            )
            conn.execute("UPDATE strategy_configs SET current_rev = 2 WHERE sid = 's_x'")
            reg.load_from_db()
            assert reg.publish_revision("s_x", target_rev=2, actor="op").effective_rev == 2
            r = await client.get("/api/v1/strategies/s_x/config/revisions", headers=_headers())
            assert "exclusive_accounts" not in r.json()["revisions"][1]["config"]
            assert svc.is_workbench_account_forbidden("acc_a") is False
    finally:
        await svc.stop(0.2)


async def test_strategy_display_name_create_rename_clear_validation_and_allocations(tmp_path: Path) -> None:
    """display_name: create, rename without rev bump/restart, clear to null, validation, /strategies & /allocations."""
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    try:
        # Verify fresh v1 schema includes nullable display_name column and stays at SCHEMA_VERSION=1
        cols = {str(r[1]) for r in svc._app.db.conn.execute("PRAGMA table_info(strategy_configs)").fetchall()}
        assert "display_name" in cols
        assert int(svc._app.db.conn.execute("PRAGMA user_version").fetchone()[0]) == 1

        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. Create with display_name (trimmed)
                r_cr = await client.post(
                    "/api/v1/strategies",
                    headers=_headers(),
                    json={
                        "sid": "s_named",
                        "display_name": "  沪深300网格  ",
                        "request_id": "cr-named-1",
                        "publish": True,
                        "config": {
                            "kind": "unmanaged_sdk",
                            "allowed_accounts": ["acc_a"],
                            "can_trade": False,
                            "cancel_on_disconnect": False,
                            "takeover_required": False,
                        },
                    },
                )
                assert r_cr.status_code == 201, r_cr.text
                assert r_cr.json()["display_name"] == "沪深300网格"

                # 2. Verify /strategies list & /config return display_name
                r_lst = await client.get("/api/v1/strategies", headers=_headers())
                item = next(x for x in r_lst.json()["items"] if x["sid"] == "s_named")
                assert item["display_name"] == "沪深300网格"
                rev_before = (item["current_rev"], item["effective_rev"], item["action_rev"])
                revs_count_before = int(
                    svc._app.db.conn.execute(
                        "SELECT COUNT(*) FROM strategy_config_revs WHERE sid = 's_named'"
                    ).fetchone()[0]
                )

                # Enable shared allocation on acc_a with s_named and verify /allocations returns display_name!
                from qmt_gateway.core.strategy_registry import AllocConfig

                fs = svc.strategy_registry.get_or_create_fee_schedule()
                svc.strategy_registry.enable_allocation(
                    "acc_a",
                    owners=["s_named"],
                    alloc_cfg=AllocConfig(),
                    fee_ver=fs.fee_ver,
                    account_day="20261222",
                    request_id="en-named-1",
                    actor="op",
                )
                r_al1 = await client.get("/api/v1/accounts/acc_a/allocations", headers=_headers())
                assert r_al1.status_code == 200
                own1 = next(o for o in r_al1.json()["owners"] if o["owner"] == "s_named")
                assert own1["display_name"] == "沪深300网格"

                # 3. Rename via PUT /display-name -> NO rev bump, NO new strategy_config_revs row!
                r_ren = await client.put(
                    "/api/v1/strategies/s_named/display-name",
                    headers=_headers(),
                    json={"display_name": "中证500反转"},
                )
                assert r_ren.status_code == 200, r_ren.text
                assert r_ren.json() == {"sid": "s_named", "display_name": "中证500反转"}

                r_cfg = await client.get("/api/v1/strategies/s_named/config", headers=_headers())
                assert r_cfg.json()["display_name"] == "中证500反转"
                assert (
                    r_cfg.json()["current_rev"],
                    r_cfg.json()["effective_rev"],
                    r_cfg.json()["action_rev"],
                ) == rev_before
                revs_count_after = int(
                    svc._app.db.conn.execute(
                        "SELECT COUNT(*) FROM strategy_config_revs WHERE sid = 's_named'"
                    ).fetchone()[0]
                )
                assert revs_count_after == revs_count_before

                r_al2 = await client.get("/api/v1/accounts/acc_a/allocations", headers=_headers())
                own2 = next(o for o in r_al2.json()["owners"] if o["owner"] == "s_named")
                assert own2["display_name"] == "中证500反转"

                # 4. Clear to null (whitespace-only or explicit null)
                r_clr = await client.put(
                    "/api/v1/strategies/s_named/display-name",
                    headers=_headers(),
                    json={"display_name": "   "},
                )
                assert r_clr.status_code == 200 and r_clr.json()["display_name"] is None
                r_clr2 = await client.put(
                    "/api/v1/strategies/s_named/display-name",
                    headers=_headers(),
                    json={"display_name": None},
                )
                assert r_clr2.status_code == 200 and r_clr2.json()["display_name"] is None

                # 5. Validation rejections: >64 chars, control chars, unknown sid -> 404
                r_long = await client.put(
                    "/api/v1/strategies/s_named/display-name",
                    headers=_headers(),
                    json={"display_name": "名" * 65},
                )
                assert r_long.status_code == 422

                r_ctrl = await client.put(
                    "/api/v1/strategies/s_named/display-name",
                    headers=_headers(),
                    json={"display_name": "bad\nname"},
                )
                assert r_ctrl.status_code == 422

                r_404 = await client.put(
                    "/api/v1/strategies/no_such_sid/display-name",
                    headers=_headers(),
                    json={"display_name": "测试"},
                )
                assert r_404.status_code == 404
    finally:
        await svc.stop(0.2)


# --- Merged from tests/web/test_api_strategy_logs.py ---

def _make_logs_cfg(tmp_path: Path) -> tuple[object, Path]:
    log_root = tmp_path / "slogs"
    log_root.mkdir(parents=True, exist_ok=True)
    cfg = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "wblogs.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{log_root.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b9-logs"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{(tmp_path / "st").as_posix()}"\n'
    )
    return cfg, log_root


def _seed_strategy(svc: GatewayService, sid: str, account_id: str = "acc_a") -> None:
    svc.strategy_registry.create_strategy(
        sid,
        StrategyRevConfig(
            kind="managed",
            mode="paper",
            entry="strategies.grid:GridStrategy",
            allowed_accounts=(account_id,),
            can_trade=False,
        ),
        request_id=f"cr-{sid}",
        actor="op",
        publish=True,
    )


async def test_web_logs_endpoints_redaction_bad_cursor_and_permission_denied(tmp_path: Path) -> None:
    cfg, log_root = _make_logs_cfg(tmp_path)
    svc = await GatewayService.start(cfg, run_ticker=False)  # type: ignore[arg-type]
    try:
        _seed_strategy(svc, "s1")
        sdir = log_root / "s1"
        sdir.mkdir()
        (sdir / "app-00000001.jsonl").write_text(
            json.dumps({"ts_us": 1, "level": "INFO", "msg": f"leaked {WEB_TOKEN}"}) + "\n",
            encoding="utf-8",
        )
        app = create_app(svc, token=WEB_TOKEN)
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # Paginated logs redact QGW_WEB_TOKEN & include Cache-Control: no-store
                r = await client.get("/api/v1/strategies/s1/logs?stream=app", headers=hdrs)
                assert r.status_code == 200
                assert r.headers.get("cache-control") == "no-store"
                assert WEB_TOKEN not in r.text
                assert "***" in r.json()["items"][0]["msg"]

                # Invalid cursor -> 422
                r_bad = await client.get("/api/v1/strategies/s1/logs?cursor=not-a-cursor", headers=hdrs)
                assert r_bad.status_code == 422

                # ``day`` filters by the time in each line, not by the segment number in the file name
                assert r.json()["available_days"] == ["19700101"]
                r_day = await client.get("/api/v1/strategies/s1/logs?day=20261222", headers=hdrs)
                assert (r_day.status_code, r_day.json()["items"]) == (200, [])
                r_bad_day = await client.get("/api/v1/strategies/s1/logs?day=2026-12-22", headers=hdrs)
                assert r_bad_day.status_code == 422
                assert r_bad_day.json()["error"]["data"] == {"field": "day"}

                # Unknown strategy -> 404
                r_404 = await client.get("/api/v1/strategies/nope/logs", headers=hdrs)
                assert r_404.status_code == 404

                # Permission denied: /status -> 200 with logs_status="permission_denied", /logs -> 403!
                if sys.platform != "win32" and os.geteuid() != 0:
                    st_f = sdir / "status.json"
                    st_f.write_text('{"state":"running","hb_us":1}', encoding="utf-8")
                    os.chmod(st_f, 0)
                    try:
                        r_st = await client.get("/api/v1/strategies/s1/status", headers=hdrs)
                        assert r_st.status_code == 200
                        assert r_st.json()["logs_status"] == "permission_denied"
                    finally:
                        os.chmod(st_f, stat.S_IRUSR | stat.S_IWUSR)

                    os.chmod(sdir, 0)
                    try:
                        r_perm = await client.get("/api/v1/strategies/s1/logs", headers=hdrs)
                        assert r_perm.status_code == 403
                    finally:
                        os.chmod(sdir, 0o700)
    finally:
        await svc.stop(0.2)


async def test_web_sse_server_stop_broadcast_and_under_1s_shutdown(tmp_path: Path) -> None:
    cfg, log_root = _make_logs_cfg(tmp_path)
    svc = await GatewayService.start(cfg, run_ticker=False)  # type: ignore[arg-type]
    try:
        _seed_strategy(svc, "s1")
        sdir = log_root / "s1"
        sdir.mkdir()
        (sdir / "app-00000001.jsonl").write_text(
            json.dumps({"ts_us": 1, "level": "INFO", "msg": "boot"}) + "\n",
            encoding="utf-8",
        )
        web = await serve_web(svc, host="127.0.0.1", port=0, token=WEB_TOKEN)
        base = f"http://127.0.0.1:{web.port}"
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}
        received: list[str] = []
        connected = asyncio.Event()

        async def _consume_sse() -> None:
            async with httpx.AsyncClient(timeout=10.0) as client:
                async with client.stream(
                    "GET", f"{base}/api/v1/strategies/s1/logs/stream?cursor=1:0", headers=hdrs
                ) as resp:
                    assert resp.status_code == 200
                    connected.set()
                    async for line in resp.aiter_lines():
                        if line:
                            received.append(line)

        consumer = asyncio.create_task(_consume_sse())
        await asyncio.wait_for(connected.wait(), timeout=3.0)
        await asyncio.sleep(0.15)

        t0 = time.monotonic()
        await web.stop()
        elapsed = time.monotonic() - t0
        await asyncio.wait_for(consumer, timeout=2.0)

        assert elapsed < 1.0, f"web.stop() took {elapsed:.2f}s (expected < 1s)"
        joined = "\n".join(received)
        assert "event: log" in joined
        assert "event: end" in joined and "server_stop" in joined
    finally:
        await svc.stop(0.2)


async def test_immediate_disconnect_never_leaks_sse_slots(tmp_path: Path) -> None:
    """B9-05: 8 immediate client disconnects BEFORE first event MUST release all slots so 9th succeeds!"""
    cfg, log_root = _make_logs_cfg(tmp_path)
    svc = await GatewayService.start(cfg, run_ticker=False)  # type: ignore[arg-type]
    try:
        for i in range(1, 6):
            _seed_strategy(svc, f"s{i}")
            (log_root / f"s{i}").mkdir(exist_ok=True)
        app = create_app(svc, token=WEB_TOKEN)

        # Simulate 8 immediate ASGI disconnects right when the StreamingResponse is invoked (before generator runs!)
        for sid in ("s1", "s1", "s2", "s2", "s3", "s3", "s4", "s4"):
            events = svc.open_strategy_log_stream(sid, poll_interval_s=1.0)
            from qmt_gateway.web.sse import sse_response

            resp = sse_response(events)

            async def _recv() -> dict[str, object]:
                return {"type": "http.disconnect"}

            async def _send(_msg: dict[str, object]) -> None:
                return None

            await resp({"type": "http"}, _recv, _send)  # type: ignore[arg-type]

        # Zero leaked slots -> 9th stream on s5 MUST succeed (not 429)!
        assert svc._app.strategy_logs._sse_global == 0
        assert svc._app.strategy_logs._sse_per_sid == {}
        ninth = svc.open_strategy_log_stream("s5", poll_interval_s=0.1)
        await ninth.aclose()  # type: ignore[attr-defined]
        assert svc._app.strategy_logs._sse_global == 0
        _ = app
    finally:
        await svc.stop(0.2)


async def test_strategy_orders_and_trades_are_isolated_paged_and_read_only(tmp_path: Path) -> None:
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    try:
        for sid in ("s1", "s2"):
            _seed_strategy(svc, sid)
        db = svc._app.db
        # (strategy, account, day, state); order_uid follows this order.
        orders = [
            ("s1", "acc_a", "20261221", "ACCEPTED"),  # left open since yesterday
            ("s1", "acc_a", "20261221", "FILLED"),
            ("s1", "acc_a", "20261222", "FILLED"),
            ("s1", "acc_b", "20261222", "REJECTED"),
            ("s1", "acc_b", "20261222", "PARTIALLY_FILLED"),
            ("s2", "acc_a", "20261222", "ACCEPTED"),
        ]
        with UnitOfWork(db) as uow:
            for uid, (sid, acc, day, state) in enumerate(orders, start=1):
                uow.execute(
                    "INSERT INTO orders(order_uid, strategy_id, client_order_id, account_id, account_type, "
                    "trading_day, exchange, symbol, biz, risk_class, side, price_type, price_e4, qty, op_type, "
                    "order_type, pr_type, broker_tag, req_fingerprint, state, state_source, cancel_state, version, "
                    "agent_id, reject_msg, created_us, updated_us) "
                    "VALUES(?,?,?,?,'STOCK',?,'SH','600000.SH','BUY','OPEN_LONG','BUY','LIMIT',"
                    "100000,100,23,1101,5,?,'fp',?,'BROKER','NONE',1,'htsc-01',?,1,1)",
                    (uid, sid, f"c{uid}", acc, day, f"Q{uid}", state, "no funds" if state == "REJECTED" else None),
                )
            for uid in (2, 3, 5, 6):
                _sid, acc, day, _state = orders[uid - 1]
                uow.execute(
                    "INSERT INTO trades(trade_uid, account_id, trading_day, exchange, broker_trade_id, "
                    "broker_order_id, order_uid, link_state, symbol, side, biz, price_e4, qty, amount_e4, "
                    "commission_e4, trade_time, source, recv_us) "
                    "VALUES(?,?,?,'SH',?,?,?,'LINKED','600000.SH','BUY','BUY',100000,100,10000000,"
                    "NULL,'100000','CALLBACK',1)",
                    (uid, acc, day, f"T{uid}", f"B{uid}", uid),
                )
        svc._app.oms.load_from_db()
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:

                async def get(path: str) -> dict[str, Any]:
                    r = await client.get(f"/api/v1/strategies/{path}", headers=_headers())
                    assert r.status_code == 200, (path, r.text)
                    assert r.headers["cache-control"] == "no-store"
                    return dict(r.json())

                async def uids(path: str, key: str = "order_uid") -> list[int]:
                    return [it[key] for it in (await get(path))["items"]]

                today = await get("s1/orders")
                assert today["trading_day"] == "20261222"
                assert [(it["order_uid"], it["state"]) for it in today["items"]] == [
                    (5, "PARTIALLY_FILLED"),
                    (4, "REJECTED"),
                    (3, "FILLED"),
                ]
                assert today["items"][1]["reject_msg"] == "no funds"
                assert await uids("s1/orders?trading_day=20261221") == [2, 1]
                assert await uids("s1/orders?account_id=acc_a") == [3]
                # Without a day, open orders of earlier days are included.
                assert await uids("s1/orders?active_only=true") == [5, 1]
                assert await uids("s1/orders?active_only=true&trading_day=20261222") == [5]
                assert await uids("s1/orders?active_only=true&account_id=acc_a") == [1]

                assert await uids("s1/trades", "trade_uid") == [5, 3]
                assert await uids("s1/trades?trading_day=20261221", "trade_uid") == [2]
                assert await uids("s1/trades?account_id=acc_b", "trade_uid") == [5]
                assert await uids("s2/trades", "trade_uid") == [6]

                for kind in ("orders", "orders?active_only=true", "trades"):
                    sep = "&" if "?" in kind else "?"
                    first = await get(f"s1/{kind}{sep}limit=1")
                    second = await get(f"s1/{kind}{sep}limit=1&offset=1")
                    assert first["has_more"] is True and len(first["items"]) == 1, kind
                    assert first["items"] != second["items"], kind
                assert (await get("s1/trades?limit=1&offset=1"))["has_more"] is False

                for kind in ("orders", "trades"):
                    r404 = await client.get(f"/api/v1/strategies/nope/{kind}", headers=_headers())
                    assert r404.status_code == 404
                    for bad, field in (
                        ("trading_day=2026-12-22", "trading_day"),
                        ("trading_day=20261322", "trading_day"),
                        ("limit=501", "limit"),
                        ("limit=0", "limit"),
                        ("offset=-1", "offset"),
                    ):
                        r = await client.get(f"/api/v1/strategies/s1/{kind}?{bad}", headers=_headers())
                        assert (r.status_code, r.json()["error"]["data"]) == (422, {"field": field}), (kind, bad)
                r_bool = await client.get("/api/v1/strategies/s1/orders?active_only=maybe", headers=_headers())
                assert r_bool.status_code == 422

        # The page is polled on the thread that places orders: neither query may walk the strategy's whole history.
        seen: list[str] = []
        db.conn.set_trace_callback(seen.append)
        await svc.strategy_orders(WORKBENCH_CALLER, "s1", active_only=True)
        assert seen == []
        await svc.strategy_trades(WORKBENCH_CALLER, "s1")
        db.conn.set_trace_callback(None)
        plan = [str(r[3]) for r in db.conn.execute("EXPLAIN QUERY PLAN " + seen[-1])]
        assert any("ux_trades_key (account_id=? AND trading_day=?)" in step for step in plan), plan
    finally:
        await svc.stop(0.2)


async def test_exit_plan_then_archive_reclaims_shared_balance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    try:
        reg = svc.strategy_registry
        _seed_strategy(svc, "s_exit")
        reg.enable_allocation(
            "acc_a", owners=["s_exit"], alloc_cfg=AllocConfig(), fee_ver=None, account_day="20261222",
            request_id="en-a", actor="op",
        )
        seed_owner_ledger(svc._app.db, "acc_a", "s_exit", cash_e4=1_000_000_037, positions={"588000.SH": (100, 0, 9)})
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                url = "/api/v1/strategies/s_exit"

                async def _plan(query: str = "") -> dict[str, Any]:
                    r = await client.get(f"{url}/exit-plan{query}", headers=_headers())
                    assert r.status_code == 200, r.text
                    return dict(r.json())

                async def _archive(**over: Any) -> httpx.Response:
                    body = {"confirm_sid": "s_exit", "expected_rev": 0, "expected_run_id": None, **over}
                    return await client.post(f"{url}/archive", headers=_headers(), json=body)

                for path, status in (
                    ("/api/v1/strategies/ghost/exit-plan", 404),
                    (f"{url}/exit-plan?account_id=ghost", 404),
                    (f"{url}/exit-plan?account_id=%20", 422),
                ):
                    assert (await client.get(path, headers=_headers())).status_code == status, path
                assert [b["code"] for b in (await _plan("?account_id=acc_b"))["blockers"]] == ["not_active_owner"]

                plan = await _plan()
                assert plan["ok"] is True and plan["residuals"] == []
                position = {"symbol": "588000.SH", "total_qty": 100, "sellable_qty": 0, "cost_e4": 9}
                (acc,) = plan["accounts"]
                assert (acc["cash_e4"], acc["positions"]) == (1_000_000_037, [position])
                versions = {"acc_a": acc["owner_version"]}

                for bad in (
                    {"request_id": "x", "reclaim_owner_versions": {"acc_a": -1}},
                    {"request_id": "x", "reclaim_owner_versions": {" ": 1}},
                    {"request_id": "  ", "reclaim_owner_versions": versions},
                    {"reclaim_owner_versions": versions},
                    {"request_id": ""},
                ):
                    assert (await _archive(**bad)).status_code == 422, bad

                strict = await _archive()
                assert strict.status_code == 409
                assert strict.json()["error"]["data"] == {"reason": "active_shared_owner", "accounts": ["acc_a"]}

                # Waiting to relaunch has no live process but must not be archived under it.
                svc.spm._rt("s_exit").state = "BACKOFF"
                assert [b["code"] for b in (await _plan())["blockers"]] == ["strategy_running"]
                busy = await _archive(request_id="arch-1", reclaim_owner_versions=versions)
                assert busy.status_code == 409 and busy.json()["error"]["data"] == {"reason": "strategy_running"}
                svc.spm._rt("s_exit").state = "STOPPED"

                # The commit succeeds but its result cannot be read back: never journaled as aborted, safe to retry.
                def _unreadable(_rid: str) -> dict[str, Any]:
                    raise GatewayError(E_INTERNAL, "read failed")

                with monkeypatch.context() as m:
                    m.setattr(svc, "_committed_alloc_result", _unreadable)
                    lost = await _archive(request_id="arch-1", reclaim_owner_versions=versions)
                assert lost.status_code == 500
                journal = (tmp_path / "bkp" / "ops-journal.jsonl").read_text(encoding="utf-8").splitlines()
                assert [r["phase"] for r in map(json.loads, journal) if r["request_id"] == "arch-1"] == ["intent"]

                done = await _archive(request_id="arch-1", reclaim_owner_versions=versions)
                assert done.status_code == 200
                assert done.json() == {
                    "sid": "s_exit",
                    "state": "ARCHIVED",
                    "action_rev": 1,
                    "reclaimed": [
                        {
                            "account_id": "acc_a",
                            "members_version": acc["members_version"] + 1,
                            "cash_e4": 1_000_000_037,
                            "positions": [position],
                        }
                    ],
                }
                audits = svc._app.repo.list_audit_logs(target="s_exit", actions=["STRATEGY_ARCHIVE"])
                assert len(audits) == 1
                archived = await _plan()
                assert archived["ok"] is False and archived["blockers"] == [{"code": "archived"}]
    finally:
        await svc.stop(0.2)


@pytest.mark.trading_days("20261221", "20261222")
async def test_performance_groups_strategies_and_reports_capital_left_in_idle_ones(tmp_path: Path) -> None:
    app, clock, svc = _stock_env(tmp_path)
    registry = app.strategy_registry
    try:
        _seed_credit_snapshot(app, clock)
        _enable(svc, "acc_credit", [{"sid": "s1", "cash_e4": 100_000 * YUAN}])
        _seed_credit_snapshot(app, clock, account_id="acc_credit_excl")
        _enable(svc, "acc_credit_excl", [{"sid": "s_excl", "cash_e4": 1_000 * YUAN}])
        for sid in ("performance", "broken", "old"):
            _seed_strategy(svc, sid, "acc_stock")
        with UnitOfWork(app.db) as uow:
            uow.execute("UPDATE strategy_configs SET state = 'ARCHIVED' WHERE sid = 'old'")
            uow.execute(
                "INSERT INTO strategy_config_revs(sid, rev, kind, config_json, request_id, actor, created_us) "
                "VALUES('broken', 2, 'managed', '{}', 'bad', 'op', 0)"
            )
            uow.execute("UPDATE strategy_configs SET current_rev = 2, effective_rev = 2 WHERE sid = 'broken'")
        registry.load_from_db()
        for sid in ("performance", "broken", "old"):  # only connected strategies nobody manages count as running
            app.takeover.on_session_active(sid, f"sess-{sid}")
        for sid in ("s1", "s_excl"):
            app.takeover.on_session_closed(sid, f"sess-{sid}")
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _quote(app, clock, 10.5)

        web = create_app(svc, token=WEB_TOKEN)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:

            async def get(query: str = "") -> dict[str, Any]:
                r = await client.get(f"/api/v1/strategies/performance{query}", headers=_headers())
                assert (r.status_code, r.headers["cache-control"]) == (200, "no-store"), r.text
                return r.json()

            body = await get("?window=30d&sids=s1")
            items = {it["sid"]: it for it in body["items"]}
            assert {sid: it["status_group"] for sid, it in items.items()} == {
                "broken": "problem",
                "old": None,
                "performance": "idle",
                "s1": "idle",
                "s2": "running",  # connected from outside
                "s_excl": "idle",
            }
            groups = body["groups"]
            assert {name: g["sids"] for name, g in groups.items()} == {
                "running": ["s2"],
                "active": ["broken", "performance", "s1", "s2", "s_excl"],
                "all": sorted(items),
                "selected": ["s1"],
            }
            assert body["window"] == items["s2"]["perf"]["rates"]["window"]["key"] == "30d"
            assert items["s1"]["perf"]["basis"] == "mixed" and groups["selected"]["perf"] == items["s1"]["perf"]
            old = (await client.get("/api/v1/strategies/pnl", headers=_headers())).json()
            assert [it["pnl"] for it in body["items"]] == old["items"]
            assert body["not_running_with_capital"] == {
                "sids": ["s1", "s_excl"],
                "unknown_sids": [],
                "untracked_sids": ["broken", "performance"],
                "by_basis": {
                    "cash": {"equity_e4": 10_500 * YUAN, "mv_e4": 10_500 * YUAN},
                    "credit_limit": {"equity_e4": 101_000 * YUAN, "mv_e4": 0},
                },
            }

            for proc, expected in (
                ("RUNNING", "running"), ("STARTING", "running"), ("STOPPING", "running"), ("RESTART_WAIT", "running"),
                ("FAILED", "problem"), ("BACKOFF", "problem"), ("STOPPED", "idle"),
            ):  # fmt: skip
                app.spm._rt("performance").state = proc  # type: ignore[assignment]
                body = await get()
                assert ("performance" in body["groups"]["running"]["sids"]) is (expected == "running"), proc
                assert next(it for it in body["items"] if it["sid"] == "performance")["status_group"] == expected, proc
            r = await client.get("/api/v1/strategies/performance/status", headers=_headers())
            assert r.status_code == 200 and r.json()["sid"] == "performance"

            del app.quotes.lvc[SYM]  # the shares have no price any more
            body = await get("?sids=s1")
            left = body["not_running_with_capital"]
            assert (left["sids"], left["unknown_sids"]) == (["s_excl"], ["s1"])
            assert left["by_basis"]["cash"] == {"equity_e4": None, "mv_e4": None}
            assert left["by_basis"]["credit_limit"]["equity_e4"] == 101_000 * YUAN
            amounts = body["groups"]["selected"]["pnl"]
            assert (amounts["today_e4"], amounts["today_excluded_sids"]) == (None, ["s1"])
    finally:
        app.strategy_logs.close()
        app.db.close()


@pytest.mark.trading_days("20261221", "20261222")
async def test_performance_refuses_bad_parameters_and_tells_loading_from_failing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        app.takeover.on_session_closed("s1", "sess-s1")
        web = create_app(svc, token=WEB_TOKEN)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:

            async def get(**params: str) -> httpx.Response:
                return await client.get("/api/v1/strategies/performance", params=params, headers=_headers())

            many = ",".join(f"x{i}" for i in range(200))
            for params, data in (
                ({"window": "7d"}, {"field": "window"}),
                ({"window": ""}, {"field": "window"}),
                ({"sids": "s1,,s2"}, {"field": "sids", "reason": "empty_segment", "sids": []}),
                ({"sids": "s1,"}, {"field": "sids", "reason": "empty_segment", "sids": []}),
                ({"sids": "s1,s2,s1"}, {"field": "sids", "reason": "duplicate", "sids": ["s1"]}),
                ({"sids": "s1,nope"}, {"field": "sids", "reason": "unknown", "sids": ["nope"]}),
                ({"sids": many}, {"field": "sids", "reason": "unknown", "sids": sorted(many.split(","))}),
                ({"sids": many + ",s1"}, {"field": "sids", "reason": "too_many", "sids": []}),
                ({"sids": "x" * 8_001}, {"field": "sids", "reason": "too_long", "sids": []}),
            ):
                r = await get(**params)
                assert (r.status_code, r.json()["error"]["data"]) == (422, data), params

            assert (await get()).json()["groups"]["selected"] is None
            empty = (await get(sids="")).json()["groups"]["selected"]
            assert (empty["sids"], empty["perf"]["status"], empty["perf"]["reasons"]) == ([], "unavailable", ["empty"])
            assert empty["pnl"]["total_e4"] is None and empty["pnl"]["by_basis"]["cash"]["equity_e4"] == 0

            with monkeypatch.context() as slow:
                slow.setattr(pnl_service, "BUILD_BUDGET_MS", 0.0)
                app.pnl._price_version += 1
                assert (await get()).json()["warming"] is True

            value = app.pnl._value_ledger
            with monkeypatch.context() as broken:
                broken.setattr(app.pnl, "_value_ledger", lambda key: 1 / 0 if key[1] == "s1" else value(key))
                body = (await get()).json()
                status = {it["sid"]: (it["pnl"]["status"], it["perf"]["status"]) for it in body["items"]}
                assert status["s1"] == ("unavailable", "unavailable") and status["s2"] == ("ok", "no_capital")
                assert body["not_running_with_capital"]["unknown_sids"] == ["s1"]

            with monkeypatch.context() as loading:
                loading.setattr(app.pnl, "_ready", lambda: False)
                r = await get()
                assert r.status_code == 200
                for it in r.json()["items"]:
                    assert it["pnl"]["reasons"] == it["perf"]["reasons"] == ["initializing"]
                left = r.json()["not_running_with_capital"]
                assert (left["unknown_sids"], left["by_basis"]["cash"]["equity_e4"]) == (["s1"], None)
            with monkeypatch.context() as failing:
                failing.setattr(app.pnl, "_ready", lambda: 1 / 0)
                r = await get()
                assert (r.status_code, r.json()["error"]["code"]) == (500, E_INTERNAL)
                assert r.json()["error"]["data"] == {"reason": "pnl_read_failed"}
    finally:
        app.db.close()


@pytest.mark.trading_days("20261221", "20261222")
async def test_performance_history_refuses_bad_requests_and_keeps_its_shape_without_a_series(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        web = create_app(svc, token=WEB_TOKEN)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web), base_url="http://test") as client:

            async def get(query: str) -> httpx.Response:
                return await client.get(f"/api/v1/strategies/performance/history?{query}", headers=_headers())

            no_credit = {"field": "basis", "reason": "basis_unavailable", "basis_available": ["cash"]}
            for query, status, data in (
                ("", 422, {"field": "target"}),
                ("sid=s1&group=all", 422, {"field": "target"}),
                ("sid=s1&sids=", 422, {"field": "target"}),
                ("sid=nope", 404, None),
                ("group=selected", 422, {"field": "group"}),
                ("sids=s1,nope", 422, {"field": "sids", "reason": "unknown", "sids": ["nope"]}),
                ("sid=s1&period=week", 422, {"field": "period"}),
                ("sid=s1&basis=mixed", 422, {"field": "basis"}),
                ("sid=s1&basis=credit_limit", 422, no_credit),
                ("sid=s_excl&basis=cash", 422, {**no_credit, "basis_available": []}),
                ("sid=s1&from=2026-12-01", 422, {"field": "from"}),
                ("sid=s1&from=00010101", 422, {"field": "from"}),
                ("sid=s1&to=all", 422, {"field": "to"}),
                ("sid=s1&page_to=20261301", 422, {"field": "page_to"}),
                ("sid=s1&period=month&from=20261220&to=20261210", 422, {"field": "from"}),  # one month all the same
                ("group=all&account_id=acc_stock", 422, {"field": "account_id"}),
                ("sids=s1&account_id=acc_stock", 422, {"field": "account_id"}),
                ("sid=s1&account_id=acc_credit", 404, {"field": "account_id"}),
            ):
                r = await get(query)
                assert (r.status_code, r.json()["error"]["data"]) == (status, data), query

            nothing = {
                "basis": None, "coverage": None, "page": None, "series_start": None, "range": None, "live": None,
                "basis_available": [], "buckets": [], "breaks": [], "truncated": False, "next_page_to": None,
            }  # fmt: skip
            for query, outcome, key in (
                ("sids=&period=month", ("unavailable", ["empty"]), "selected"),
                ("sids=&period=month&basis=cash", ("unavailable", ["empty"]), "selected"),
                ("sid=s_excl&period=month", ("not_tracked", ["not_shared"]), "s_excl"),
            ):
                body = (await get(query)).json()
                assert (body["status"], body["reasons"]) == outcome and body["target"]["key"] == key, query
                assert {k: body[k] for k in nothing} == nothing, query
                assert body["request"] == {"from": "all", "to": "20261221", "page_to": None}
                assert body["normalized"] == {"from": None, "to": "20261220"}

            series = (await get("sid=s1&from=20260101&to=99991231")).json()  # far beyond the last session
            assert set(series) == set(body) and series["normalized"]["to"] == "20261220"
            assert (series["page"], series["buckets"], series["live"]["day"]) == (None, [], "20261221")
            assert series["range"]["null_reason"] == "no_capital"
            annualized = {k: v for k, v in series["range"].items() if k.startswith("annualized_")}
            assert annualized == {
                "annualized_return_ppm": None, "annualized_span_days": None, "annualized_null_reason": "no_capital",
            }  # fmt: skip

            with monkeypatch.context() as loading:
                loading.setattr(app.pnl, "_ready", lambda: False)
                r = await get("sid=s1")
                assert r.json()["error"]["code"] == E_ACCOUNT_NOT_READY
                assert r.json()["error"]["data"] == {"reason": "pnl_initializing"}
            with monkeypatch.context() as failing:
                failing.setattr(app.pnl, "_ready", lambda: 1 / 0)
                r = await get("sid=s1")
                assert (r.status_code, r.json()["error"]["data"]) == (500, {"reason": "pnl_read_failed"})
    finally:
        app.db.close()
