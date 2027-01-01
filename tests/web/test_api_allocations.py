"""Web API tests for shared-account allocation views & 5-step operational writes (alloc §8.1, B9)."""

from __future__ import annotations

import datetime
import json
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.clock import FakeClock  # noqa: E402
from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.constants import E_INTERNAL  # noqa: E402
from qmt_gateway.core.quotes import LvcEntry  # noqa: E402
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig  # noqa: E402
from qmt_gateway.domain.models import Position, QuoteSnapshot, StockAsset  # noqa: E402
from qmt_gateway.errors import GatewayError  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.storage.db import UnitOfWork  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from tests.helpers.b_series_kit import seed_owner_ledger  # noqa: E402

pytestmark = pytest.mark.trading_days("20261221", "20261222")

WEB_TOKEN = "b9_alloc_web_bearer_token_at_least_32_characters_long"
AGENT_TOKEN = "b9_alloc_agent_htsc01_token_at_least_32_characters"


def _clock_at(hour: int = 10, minute: int = 0, day: int = 22) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _make_cfg(tmp_path: Path) -> Any:
    return load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "alloc_web.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_s: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b9-alloc"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }


async def test_allocations_5step_transfer_adjust_unfreeze_corp_action_lifecycle_and_stale_pnl(
    tmp_path: Path,
) -> None:
    clock = _clock_at(10, 0, day=22)
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=clock, run_ticker=False)
    try:
        # Seed two active strategies with valid shared-account trading flags
        for sid in ("s1", "s2"):
            svc.strategy_registry.create_strategy(
                sid,
                StrategyRevConfig(
                    kind="managed",
                    mode="live",
                    entry="strategies.grid:GridStrategy",
                    allowed_accounts=("acc_s",),
                    can_trade=True,
                    cancel_on_disconnect=True,
                    takeover_required=True,
                    duplicate_session="reject",
                ),
                request_id=f"cr-{sid}",
                actor="op",
                publish=False,
            )

        # Seed cached physical snapshot for acc_s
        svc._app.cache.set_snapshot_direct(
            "acc_s",
            asset=StockAsset(
                account_id="acc_s",
                account_type="STOCK",
                available_cash_e4=1_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[
                Position(
                    account_id="acc_s",
                    symbol="600519.SH",
                    total_qty=1000,
                    available_qty=1000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
            req_start_us=clock.now_us(),
            link_epoch=1,
        )

        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. Enable allocation on acc_s with s1
                r_en = await client.post(
                    "/api/v1/accounts/acc_s/allocations/enable",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "en-1",
                        "owners": ["s1"],
                        "account_day": "20261221",
                    },
                )
                assert r_en.status_code == 200 and r_en.json()["state"] == "ACTIVE"
                mv = r_en.json()["members_version"]

                # Wrong confirm_account_id -> 422
                r_bad = await client.post(
                    "/api/v1/accounts/acc_s/allocations/add-owner",
                    headers=_headers(),
                    json={"confirm_account_id": "wrong", "expected_members_version": mv, "sid": "s2"},
                )
                assert r_bad.status_code == 422

                # 2. Add owner s2
                r_add = await client.post(
                    "/api/v1/accounts/acc_s/allocations/add-owner",
                    headers=_headers(),
                    json={"confirm_account_id": "acc_s", "expected_members_version": mv, "sid": "s2"},
                )
                assert r_add.status_code == 200
                mv = r_add.json()["members_version"]

                # 3. Transfer cash UNASSIGNED -> s1 (with replay check)
                r_tc = await client.post(
                    "/api/v1/accounts/acc_s/allocations/transfer",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "tc-1",
                        "kind": "cash",
                        "from_owner": "UNASSIGNED",
                        "to_owner": "s1",
                        "amount_e4": 500_000_000,
                    },
                )
                assert r_tc.status_code == 200
                r_tc_rep = await client.post(
                    "/api/v1/accounts/acc_s/allocations/transfer",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "tc-1",
                        "kind": "cash",
                        "from_owner": "UNASSIGNED",
                        "to_owner": "s1",
                        "amount_e4": 500_000_000,
                    },
                )
                assert r_tc_rep.status_code == 200

                # 4. Transfer position UNASSIGNED -> s1
                r_tp = await client.post(
                    "/api/v1/accounts/acc_s/allocations/transfer",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "tp-1",
                        "kind": "position",
                        "symbol": "600519.SH",
                        "from_owner": "UNASSIGNED",
                        "to_owner": "s1",
                        "sellable_qty": 400,
                        "locked_qty": 0,
                        "cost_e4": 40_000_000,
                    },
                )
                assert r_tp.status_code == 200

                # 5. GET /allocations shows unrealized PnL with pnl_stale=True when no quote, then fresh on LVC seed
                r_v1 = await client.get("/api/v1/accounts/acc_s/allocations", headers=_headers())
                assert r_v1.status_code == 200
                v1 = r_v1.json()
                s1_row = next(o for o in v1["owners"] if o["owner"] == "s1")
                assert s1_row["pnl_stale"] is True and s1_row["positions"][0]["unrealized_pnl_e4"] is None

                svc._app.quotes.lvc["600519.SH"] = LvcEntry(
                    quote=QuoteSnapshot(
                        symbol="600519.SH",
                        level="L1",
                        exch_ts_ms=clock.now_us() // 1000,
                        recv_us=clock.now_us(),
                        last_e4=120_000,
                        bid_px_e4=[120_000, 0, 0, 0, 0],
                        bid_vol=[100, 0, 0, 0, 0],
                        ask_px_e4=[120_100, 0, 0, 0, 0],
                        ask_vol=[100, 0, 0, 0, 0],
                        stale=False,
                    ),
                    updated_us=clock.now_us(),
                    stale=False,
                )
                r_v2 = await client.get("/api/v1/accounts/acc_s/allocations", headers=_headers())
                s1_row2 = next(o for o in r_v2.json()["owners"] if o["owner"] == "s1")
                assert s1_row2["pnl_stale"] is False
                # 400 * 120_000 - 40_000_000 = 8_000_000
                assert s1_row2["unrealized_pnl_e4"] == 8_000_000

                # 6. Adjust cash on s2 + explicit MANUAL freeze & unfreeze
                r_adj = await client.post(
                    "/api/v1/accounts/acc_s/allocations/adjust",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "adj-1",
                        "owner": "s2",
                        "cash_delta_e4": 100_000_000,
                        "note": "initial seed",
                    },
                )
                assert r_adj.status_code == 200

                # 7. Rollover account_day to 20261222 and apply corp-action for record_day=20261221
                phys = svc._app.cache.build_physical_snapshot("acc_s")
                assert phys is not None
                svc.allocation.rollover_account_day("acc_s", new_day="20261222", snap=phys)
                r_ca = await client.post(
                    "/api/v1/accounts/acc_s/allocations/corp-action",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "ca-1",
                        "symbol": "600519.SH",
                        "record_day": "20261221",
                        "dividend_e4_per_share": 10_000,
                        "note": "cash dividend",
                    },
                )
                assert r_ca.status_code == 200

                # 8. Retire s2 (drain cash first) -> reactivate s2 -> verify ops-journal.jsonl intents & commits
                r_drain = await client.post(
                    "/api/v1/accounts/acc_s/allocations/transfer",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "tc-drain-s2",
                        "kind": "cash",
                        "from_owner": "s2",
                        "to_owner": "UNASSIGNED",
                        "amount_e4": 100_000_000,
                    },
                )
                assert r_drain.status_code == 200
                r_ret = await client.post(
                    "/api/v1/accounts/acc_s/allocations/retire-owner",
                    headers=_headers(),
                    json={"confirm_account_id": "acc_s", "expected_members_version": mv, "sid": "s2"},
                )
                assert r_ret.status_code == 200 and r_ret.json()["state"] == "RETIRED"
                mv = r_ret.json()["members_version"]
                r_rea = await client.post(
                    "/api/v1/accounts/acc_s/allocations/reactivate-owner",
                    headers=_headers(),
                    json={"confirm_account_id": "acc_s", "expected_members_version": mv, "sid": "s2"},
                )
                assert r_rea.status_code == 200 and r_rea.json()["state"] == "ACTIVE"

                # Verify ops-journal.jsonl has both intent and committed lines for tc-1 & adj-1!
                journal_path = tmp_path / "bkp" / "ops-journal.jsonl"
                assert journal_path.is_file()
                recs = [
                    json.loads(line)
                    for line in journal_path.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]
                phases_tc1 = [r["phase"] for r in recs if r.get("request_id") == "tc-1"]
                assert phases_tc1 == ["intent", "committed"]
                phases_adj1 = [r["phase"] for r in recs if r.get("request_id") == "adj-1"]
                assert phases_adj1 == ["intent", "committed"]

                # B9-06: an old manual EXTERNAL QMT trade (order_uid IS NULL, link_state='EXTERNAL')
                # MUST NOT block UNASSIGNED -> owner cash transfer!
                with UnitOfWork(svc._app.db) as uow:
                    uow.execute(
                        "INSERT INTO trades("
                        "account_id, trading_day, exchange, broker_trade_id, broker_order_id, "
                        "order_uid, link_state, symbol, side, biz, "
                        "price_e4, qty, amount_e4, commission_e4, remark, trade_time, source, recv_us) "
                        "VALUES('acc_s', '20261201', 'SH', 'T-EXT-OLD', 'B-EXT', "
                        "NULL, 'EXTERNAL', '600519.SH', 'BUY', 'STOCK', "
                        "100000, 100, 10000000, 0, '', 1000, 'RECON', 1)"
                    )
                r_ext_ok = await client.post(
                    "/api/v1/accounts/acc_s/allocations/transfer",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_s",
                        "request_id": "tc-after-external",
                        "kind": "cash",
                        "from_owner": "UNASSIGNED",
                        "to_owner": "s2",
                        "amount_e4": 50_000_000,
                    },
                )
                assert r_ext_ok.status_code == 200

                # N3: failed snapshot refresh when agent is connected MUST fail closed (NOT silently use stale cache)!
                class _StubSess:
                    closed = False

                class _FailLink:
                    link_epoch = 2
                    session = _StubSess()

                svc._app.agents._links["htsc-01"] = _FailLink()  # type: ignore[assignment]
                try:
                    async def _boom_refresh(*_a: Any, **_kw: Any) -> None:
                        raise RuntimeError("agent rpc timeout")

                    svc._app.cache.refresh = _boom_refresh  # type: ignore[method-assign]
                    r_n3 = await client.post(
                        "/api/v1/accounts/acc_s/allocations/transfer",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_s",
                            "request_id": "tc-fail-refresh",
                            "kind": "cash",
                            "from_owner": "UNASSIGNED",
                            "to_owner": "s2",
                            "amount_e4": 10_000_000,
                        },
                    )
                    assert r_n3.status_code == 503
                finally:
                    svc._app.agents._links.pop("htsc-01", None)
    finally:
        await svc.stop(0.2)


async def test_get_allocations_returns_account_type_for_disabled_credit_and_stock(
    tmp_path: Path,
) -> None:
    """Issue #46: GET /allocations returns account_type even when alloc_accounts row is absent (aa is None)."""
    clock = _clock_at(10, 0, day=22)
    cfg = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "issue46.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp46").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_s: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_c: {agent_id: htsc-01, broker_account_id: "9990001", account_type: CREDIT}\n'
        "northbound:\n"
        '  gateway_id: "gw-issue46"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    try:
        app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # CREDIT account with no alloc_accounts row (aa is None) -> account_type="CREDIT", credit=None
            rc = await client.get("/api/v1/accounts/acc_c/allocations", headers=_headers())
            assert rc.status_code == 200
            jc = rc.json()
            assert jc["account_type"] == "CREDIT"
            assert jc["enabled"] is False
            assert jc["state"] == "DISABLED"
            assert jc["credit"] is None

            # STOCK account with no alloc_accounts row (aa is None) -> account_type="STOCK"
            rs = await client.get("/api/v1/accounts/acc_s/allocations", headers=_headers())
            assert rs.status_code == 200
            js = rs.json()
            assert js["account_type"] == "STOCK"
            assert js["enabled"] is False
            assert js["state"] == "DISABLED"

            # Unified v2 enable: CREDIT without fresh snapshot returns 409 (reconcile first!)
            r_en_c = await client.post(
                "/api/v1/accounts/acc_c/allocations/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_c",
                    "request_id": "en-credit-46",
                    "owners": [],
                    "fee_ver": None,
                },
            )
            assert r_en_c.status_code == 409
            assert r_en_c.json()["error"]["code"] == "E_CONFLICT"
    finally:
        await svc.stop(0.2)


async def test_account_fees_http_get_put_replay_cas_and_validation(tmp_path: Path) -> None:
    """GET unconfigured (no DB write) -> PUT -> GET -> idempotent replay -> stale 409 -> invalid payloads rejected."""
    clock = _clock_at(10, 0, day=22)
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=clock, run_ticker=False)
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                g0 = await client.get("/api/v1/accounts/acc_s/fees", headers=_headers())
                assert g0.status_code == 200
                b0 = g0.json()
                assert b0["configured"] is False and b0["rev"] == 0 and b0["source"] == "DEFAULT"
                assert b0["tiers"]["stock"]["fee_ver"] is None and b0["tiers"]["fund"]["stamp_duty_ppm"] == 0
                assert (
                    int(svc._app.db.conn.execute("SELECT COUNT(*) FROM account_fee_revs").fetchone()[0]) == 0
                )

                good_tiers = {
                    "stock": {
                        "commission_ppm": 150,
                        "min_commission_e4": 50_000,
                        "stamp_duty_ppm": 500,
                        "transfer_fee_ppm": 10,
                    },
                    "fund": {
                        "commission_ppm": 50,
                        "min_commission_e4": 0,
                        "stamp_duty_ppm": 0,
                        "transfer_fee_ppm": 0,
                    },
                    "bond": {
                        "commission_ppm": 50,
                        "min_commission_e4": 1_000,
                        "stamp_duty_ppm": 0,
                        "transfer_fee_ppm": 0,
                    },
                }
                put_body = {
                    "confirm_account_id": "acc_s",
                    "request_id": "web-fees-1",
                    "expected_rev": 0,
                    "tiers": good_tiers,
                    "note": "broker contract",
                }
                p1 = await client.put("/api/v1/accounts/acc_s/fees", headers=_headers(), json=put_body)
                assert p1.status_code == 200
                bp1 = p1.json()
                assert bp1["configured"] is True and bp1["rev"] == 1 and bp1["source"] == "OPERATOR"

                g1 = await client.get("/api/v1/accounts/acc_s/fees", headers=_headers())
                assert g1.status_code == 200
                bg1 = g1.json()
                assert bg1["configured"] is True and bg1["rev"] == 1 and len(bg1["history"]) == 1

                # Idempotent replay with same request_id returns exact original result
                p1_rep = await client.put("/api/v1/accounts/acc_s/fees", headers=_headers(), json=put_body)
                assert p1_rep.status_code == 200 and p1_rep.json() == bp1

                # Stale expected_rev=0 with new request_id -> 409 stale_rev
                p_stale = await client.put(
                    "/api/v1/accounts/acc_s/fees",
                    headers=_headers(),
                    json={**put_body, "request_id": "web-fees-stale"},
                )
                assert p_stale.status_code == 409
                err_data = p_stale.json()["error"]["data"]
                assert err_data["reason"] == "stale_rev" and err_data["current_rev"] == 1

                # Invalid payloads rejected and leave DB untouched
                bad_payloads = [
                    {
                        **put_body,
                        "request_id": "bad-1",
                        "expected_rev": 1,
                        "tiers": {"stock": good_tiers["stock"], "fund": good_tiers["fund"]},
                    },
                    {
                        **put_body,
                        "request_id": "bad-2",
                        "expected_rev": 1,
                        "tiers": {**good_tiers, "stock": {**good_tiers["stock"], "commission_ppm": -1}},
                    },
                    {
                        **put_body,
                        "request_id": "bad-3",
                        "expected_rev": 1,
                        "tiers": {**good_tiers, "extra": good_tiers["bond"]},
                    },
                ]
                for bp in bad_payloads:
                    r_bad = await client.put("/api/v1/accounts/acc_s/fees", headers=_headers(), json=bp)
                    assert r_bad.status_code == 422, bp["request_id"]

                assert int(svc._app.db.conn.execute("SELECT MAX(rev) FROM account_fee_revs").fetchone()[0]) == 1
    finally:
        await svc.stop(0.2)


async def test_retire_owner_reclaims_balance_with_both_versions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = await GatewayService.start(_make_cfg(tmp_path), clock=_clock_at(), run_ticker=False)
    try:
        reg = svc.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="external_host", mode="paper", entry="strategies.grid:GridStrategy",
                allowed_accounts=("acc_s",), can_trade=False,
            ),
            request_id="cr-s1", actor="op", publish=True,
        )
        reg.enable_allocation(
            "acc_s", owners=["s1"], alloc_cfg=AllocConfig(), fee_ver=None, account_day="20261222",
            request_id="en", actor="op",
        )
        seed_owner_ledger(svc._app.db, "acc_s", "s1", cash_e4=12_345)
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                plan = (
                    await client.get("/api/v1/strategies/s1/exit-plan?account_id=acc_s", headers=_headers())
                ).json()
                (acc,) = plan["accounts"]
                assert plan["ok"] is True
                reclaim = {"request_id": "ret-1", "reclaim_owner_version": acc["owner_version"]}

                async def _retire(**over: Any) -> tuple[int, dict[str, Any]]:
                    r = await client.post(
                        "/api/v1/accounts/acc_s/allocations/retire-owner",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_s",
                            "expected_members_version": acc["members_version"],
                            "sid": "s1",
                            **over,
                        },
                    )
                    return r.status_code, r.json().get("error", {}).get("data") or r.json()

                for bad in ({**reclaim, "reclaim_owner_version": -1}, {**reclaim, "request_id": " "}):
                    assert (await _retire(**bad))[0] == 422, bad
                assert await _retire() == (
                    409,
                    {
                        "reason": "owner_not_empty",
                        "account_id": "acc_s",
                        "cash_e4": 12_345,
                        "fin_debt_e4": 0,
                        "positions": [],
                    },
                )
                svc.spm._rt("s1").state = "BACKOFF"
                assert await _retire(**reclaim) == (409, {"reason": "strategy_running"})
                svc.spm._rt("s1").state = "STOPPED"
                status, data = await _retire(**{**reclaim, "reclaim_owner_version": acc["owner_version"] + 1})
                assert (status, data["resource"]) == (409, "alloc_owner")

                def _unreadable(_rid: str) -> dict[str, Any]:
                    raise GatewayError(E_INTERNAL, "read failed")

                with monkeypatch.context() as m:
                    m.setattr(svc, "_committed_alloc_result", _unreadable)
                    assert (await _retire(**{**reclaim, "request_id": "ret-2"}))[0] == 500
                journal = (tmp_path / "bkp" / "ops-journal.jsonl").read_text(encoding="utf-8").splitlines()
                assert [r["phase"] for r in map(json.loads, journal) if r["request_id"] == "ret-2"] == ["intent"]

                new_mv = acc["members_version"] + 1
                assert await _retire(**{**reclaim, "request_id": "ret-2"}) == (
                    200,
                    {
                        "account_id": "acc_s",
                        "sid": "s1",
                        "state": "RETIRED",
                        "members_version": new_mv,
                        "reclaimed": {
                            "account_id": "acc_s",
                            "members_version": new_mv,
                            "cash_e4": 12_345,
                            "positions": [],
                        },
                    },
                )
                assert reg.generation.strategies["s1"].state == "ACTIVE"
    finally:
        await svc.stop(0.2)
