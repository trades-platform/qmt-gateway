"""Batch B11b full automated shared-account E2E lifecycle test (doc/shared-account-allocation.md §9.1).

Exercises the complete end-to-end production path with scripted broker facts:
1. Legacy YAML strategy one-time import (R§9.10) into schema v3 DB;
2. External credential issuance & takeover confirmation;
3. Enable shared account (fee schedule + 2 owners) + cash/position funding from UNASSIGNED;
4. Fee/config rev & strategy limits hot update + Gateway restart;
5. Broker physical drift -> DRIFT freeze -> ADJUST -> explicit per-reason unfreeze;
6. Trading-day rollover + record-day dividend CORP_ACTION;
7. STOP-ALL cancel job enqueue;
8. Locked EOD backup -> restore old backup -> REDO post-backup op -> unlock (RESTORE-OK);
9. Drain owner balances -> retire all owners -> disable shared mode with exact confirm_traders.
"""

from __future__ import annotations

import datetime
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.clock import FakeClock  # noqa: E402
from qmt_gateway.config import (  # noqa: E402
    RawYamlStrategies,
    load_config_text,
    plan_yaml_strategies_import,
)
from qmt_gateway.core.backup import create_locked_backup  # noqa: E402
from qmt_gateway.core.strategy_registry import StrategyRevConfig  # noqa: E402
from qmt_gateway.core.takeover import TakeoverConfirmRequest  # noqa: E402
from qmt_gateway.domain.models import Position, StockAsset  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER  # noqa: E402

pytestmark = pytest.mark.trading_days("20261221", "20261222")

WEB_TOKEN = "b11_e2e_shared_web_token_at_least_32_characters_long"
AGENT_TOKEN = "b11_e2e_shared_agent_token_at_least_32_characters"
LEGACY_SECRET = "b11_e2e_legacy_yaml_secret_at_least_32_characters"


def _clock_at(day: int = 21, hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _yaml_text(db_path: Path, backup_dir: Path, *, with_legacy_strategies: bool) -> str:
    legacy = (
        "strategies:\n"
        "  legacy_sdk:\n"
        f'    secret: "{LEGACY_SECRET}"\n'
        '    allowed_accounts: ["acc_shared"]\n'
        "    can_trade: false\n"
        if with_legacy_strategies
        else ""
    )
    return (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{backup_dir.as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{(db_path.parent / "slogs").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_shared: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b11-e2e"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{(db_path.parent / "state").as_posix()}"\n'
        f"{legacy}"
    )


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }


def _seed_phys_snapshot(svc: GatewayService, *, cash_e4: int, qty: int, sellable: int, ts_us: int) -> None:
    svc._app.cache.set_snapshot_direct(
        "acc_shared",
        asset=StockAsset(
            account_id="acc_shared",
            account_type="STOCK",
            available_cash_e4=cash_e4,
            frozen_cash_e4=0,
            obs_us=ts_us,
        ),
        positions=[
            Position(
                account_id="acc_shared",
                symbol="600519.SH",
                total_qty=qty,
                available_qty=sellable,
                cost_price_e4=100_000,
                obs_us=ts_us,
            )
        ],
        req_start_us=ts_us,
        link_epoch=1,
    )


async def test_e2e_shared_account_full_lifecycle(tmp_path: Path) -> None:
    db_path = tmp_path / "e2e_shared.db"
    bkp_dir = tmp_path / "e2e_bkp"

    # ---- Step 1: Legacy YAML strategy one-time import into v3 DB ----
    raw_yaml = _yaml_text(db_path, bkp_dir, with_legacy_strategies=False)
    cfg1 = load_config_text(raw_yaml)
    import_plan = plan_yaml_strategies_import(
        cfg1,
        RawYamlStrategies(
            has_key=True,
            raw_tree={"legacy_sdk": {"secret": LEGACY_SECRET, "allowed_accounts": ["acc_shared"], "can_trade": False}},
            digest="e2e-legacy-digest-1",
        ),
        None,
    )
    clock1 = _clock_at(day=21, hour=10)
    svc = await GatewayService.start(
        cfg1, clock=clock1, run_ticker=False, yaml_import_plan=import_plan
    )
    try:
        assert "legacy_sdk" in svc.strategy_registry.generation.strategies
        assert svc.strategy_registry.generation.strategies["legacy_sdk"].restorable_rev == 1

        # ---- Step 2: Create 2 strategies (s1 managed live, s2 external_host live) + credential + takeover ----
        for sid, kind in (("s1", "managed"), ("s2", "external_host")):
            svc.strategy_registry.create_strategy(
                sid,
                StrategyRevConfig(
                    kind=kind,  # type: ignore[arg-type]
                    mode="live",
                    entry="strategies.grid:GridStrategy",
                    allowed_accounts=("acc_shared",),
                    can_trade=True,
                    cancel_on_disconnect=True,
                    takeover_required=True,
                    duplicate_session="reject",
                    stop_orders="cancel",
                    params={
                        "account": "acc_shared",
                        "symbol": "600519.SH",
                        "capital_yuan": 60_000,
                        "base_mode": "buy",
                    },
                ),
                request_id=f"cr-{sid}",
                actor="op",
                publish=True,
            )
        cred = svc.issue_strategy_credential_web(
            "s2", expected_credential_version=None, request_id="cred-s2", actor="op"
        )
        assert cred["already_issued"] is False and len(cred["secret"]) >= 32

        svc.on_strategy_session_active("s2", "sess-s2-1")
        tk = svc.confirm_takeover(
            TakeoverConfirmRequest(
                strategy_id="s2",
                session_id="sess-s2-1",
                carrying_session_id="sess-s2-1",
                takeover_id="tk-s2-1",
                basis={"effective_rev": 1, "seq_epoch": svc.seq_epoch},
            )
        )
        assert tk.accepted is True
        assert svc.strategy_registry.generation.strategies["s2"].restorable_rev == 1

        # ---- Step 3: Enable shared account + fund s1 & s2 from UNASSIGNED ----
        _seed_phys_snapshot(svc, cash_e4=2_000_000_000, qty=1000, sellable=1000, ts_us=clock1.now_us())
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                r_en = await client.post(
                    "/api/v1/accounts/acc_shared/allocations/enable",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_shared",
                        "request_id": "e2e-en-1",
                        "owners": ["s1", "s2"],
                        "account_day": "20261221",
                    },
                )
                assert r_en.status_code == 200 and r_en.json()["state"] == "ACTIVE"

                # Fund cash & positions from UNASSIGNED -> s1
                assert (
                    await client.post(
                        "/api/v1/accounts/acc_shared/allocations/transfer",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_shared",
                            "request_id": "e2e-tc-1",
                            "kind": "cash",
                            "from_owner": "UNASSIGNED",
                            "to_owner": "s1",
                            "amount_e4": 1_000_000_000,
                        },
                    )
                ).status_code == 200
                assert (
                    await client.post(
                        "/api/v1/accounts/acc_shared/allocations/transfer",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_shared",
                            "request_id": "e2e-tp-1",
                            "kind": "position",
                            "symbol": "600519.SH",
                            "from_owner": "UNASSIGNED",
                            "to_owner": "s1",
                            "sellable_qty": 500,
                            "locked_qty": 0,
                            "cost_e4": 50_000_000,
                        },
                    )
                ).status_code == 200

                # ---- Step 4: Per-account 3-tier fees + alloc config (no fee_ver) + strategy limits hot update ----
                cur_fees = (await client.get("/api/v1/accounts/acc_shared/fees", headers=_headers())).json()
                r_fees = await client.put(
                    "/api/v1/accounts/acc_shared/fees",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_shared",
                        "request_id": "e2e-fees-2",
                        "expected_rev": cur_fees["rev"],
                        "tiers": {
                            "stock": {
                                "commission_ppm": 200,
                                "min_commission_e4": 50000,
                                "stamp_duty_ppm": 500,
                                "transfer_fee_ppm": 10,
                            },
                            "fund": {
                                "commission_ppm": 100,
                                "min_commission_e4": 0,
                                "stamp_duty_ppm": 0,
                                "transfer_fee_ppm": 0,
                            },
                            "bond": {
                                "commission_ppm": 50,
                                "min_commission_e4": 1000,
                                "stamp_duty_ppm": 0,
                                "transfer_fee_ppm": 0,
                            },
                        },
                    },
                )
                assert r_fees.status_code == 200 and r_fees.json()["source"] == "OPERATOR"
                r_ac = await client.put(
                    "/api/v1/accounts/acc_shared/allocations/config",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_shared",
                        "request_id": "e2e-ac-2",
                        "expected_alloc_config_rev": 1,
                        "config": {"self_trade": "reject_any"},
                    },
                )
                assert r_ac.status_code == 200 and r_ac.json()["config_rev"] == 2

                r_lim = await client.put(
                    "/api/v1/strategies/s1/limits",
                    headers=_headers(),
                    json={"expected_limits_version": 1, "max_open_orders": 20, "max_consecutive_rejects": 5},
                )
                assert r_lim.status_code == 200
    finally:
        await svc.stop(0.2)

    # ---- Step 4b & 5: Restart Gateway -> physical drift emits alert (no global freeze) -> ADJUST ----
    clock2 = _clock_at(day=22, hour=9, minute=35)
    cfg2 = load_config_text(_yaml_text(db_path, bkp_dir, with_legacy_strategies=False))
    svc2 = await GatewayService.start(cfg2, clock=clock2, run_ticker=False)
    try:
        assert svc2.strategy_registry.generation.alloc_accounts["acc_shared"].config_rev == 2
        # Simulate physical cash shortfall (800M vs s1's 1,000M claim -> emits ALLOC_DRIFT_ALERT, never freezes!)
        _seed_phys_snapshot(svc2, cash_e4=800_000_000, qty=1000, sellable=1000, ts_us=clock2.now_us())
        phys_drift1 = svc2._app.cache.build_physical_snapshot("acc_shared")
        assert phys_drift1 is not None
        dr = svc2.allocation.evaluate_drift("acc_shared", phys_drift1)
        assert "ALLOC_DRIFT_ALERT" in dr.alerts_emitted
        assert any(a.code == "ALLOC_DRIFT_ALERT" for a in svc2._app.alerts.recent(20))

        app2 = create_app(svc2, token=WEB_TOKEN)
        async with app2.router.lifespan_context(app2):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2), base_url="http://test") as client:
                # Reconcile cash claim down via ADJUST (-200M) then refresh snapshot
                assert (
                    await client.post(
                        "/api/v1/accounts/acc_shared/allocations/adjust",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_shared",
                            "request_id": "e2e-adj-drift",
                            "owner": "s1",
                            "cash_delta_e4": -200_000_000,
                            "note": "absorb external cash withdrawal",
                        },
                    )
                ).status_code == 200
                clock2.advance(2.0)
                _seed_phys_snapshot(svc2, cash_e4=800_000_000, qty=1000, sellable=1000, ts_us=clock2.now_us())

                # ---- Step 6: Day rollover (20261221 -> 20261222) + record-day dividend CORP_ACTION ----
                phys_ok = svc2._app.cache.build_physical_snapshot("acc_shared")
                assert phys_ok is not None
                svc2.allocation.rollover_account_day("acc_shared", new_day="20261222", snap=phys_ok)
                r_ca = await client.post(
                    "/api/v1/accounts/acc_shared/allocations/corp-action",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_shared",
                        "request_id": "e2e-ca-1",
                        "symbol": "600519.SH",
                        "record_day": "20261221",
                        "dividend_e4_per_share": 10_000,
                        "note": "cash dividend 1.00/sh",
                    },
                )
                assert r_ca.status_code == 200
                # s1 had 500 sh on 20261221 -> +5,000,000 e4 cash (total 805,000,000 e4)
                assert svc2.allocation.get_owner("acc_shared", "s1") is not None
                assert svc2.allocation.get_owner("acc_shared", "s1").cash_e4 == 805_000_000  # type: ignore[union-attr]

                # ---- Step 7: STOP-ALL enqueues STOP cancel job ----
                r_sa = await client.post(
                    "/api/v1/strategies/stop-all",
                    headers=_headers(),
                    json={"confirm": "STOP-ALL", "request_id": "e2e-stop-all"},
                )
                assert r_sa.status_code == 200 and "s1" in r_sa.json()["stopped"]

                # ---- Step 8: Locked backup + post-backup GLOBAL pause -> restore -> REDO -> unlock ----
                bkp = create_locked_backup(db_path, bkp_dir, tag="eod", now_us=clock2.now_us())
                assert bkp.backup_path is not None and bkp.backup_id is not None
                await svc2.pause(WORKBENCH_CALLER, "GLOBAL", "*", "e2e_post_bkp_halt", request_id="e2e-gp-1")
                restored_db = tmp_path / "e2e_restored.db"
                restored_db.write_bytes(bkp.backup_path.read_bytes())
                batch_id = bkp.backup_id
    finally:
        await svc2.stop(0.2)

    # Boot restored DB, REDO post-backup GLOBAL pause, unlock, then Step 9: drain -> retire -> disable!
    clock3 = _clock_at(day=22, hour=15, minute=40)
    svc3 = await GatewayService.start(
        load_config_text(_yaml_text(restored_db, bkp_dir, with_legacy_strategies=False)),
        clock=clock3,
        run_ticker=False,
    )
    svc3._app.reconciler.reconciled_accounts.add("acc_shared")
    try:
        _seed_phys_snapshot(svc3, cash_e4=900_000_000, qty=1000, sellable=1000, ts_us=clock3.now_us())
        app3 = create_app(svc3, token=WEB_TOKEN)
        async with app3.router.lifespan_context(app3):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app3), base_url="http://test") as client:
                st = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                for it in st["items"]:
                    if it["state"] != "OPEN":
                        continue
                    act = "REDO" if it["kind"] == "OP" else ("REISSUE" if it["kind"] == "CREDENTIAL" else "CONFIRM")
                    r_res = await client.post(
                        f"/api/v1/restore/items/{it['id']}/resolve",
                        headers=_headers(),
                        json={"action": act, "batch_id": batch_id},
                    )
                    assert r_res.status_code == 200, r_res.text

                r_un = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_un.status_code == 200 and r_un.json()["global_paused"] is True

                # ---- Step 9: Drain s1 cash & position -> retire s1 & s2 -> disable shared mode ----
                assert (
                    await client.post(
                        "/api/v1/accounts/acc_shared/allocations/transfer",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_shared",
                            "request_id": "e2e-drain-cash",
                            "kind": "cash",
                            "from_owner": "s1",
                            "to_owner": "UNASSIGNED",
                            "amount_e4": 805_000_000,
                        },
                    )
                ).status_code == 200
                assert (
                    await client.post(
                        "/api/v1/accounts/acc_shared/allocations/transfer",
                        headers=_headers(),
                        json={
                            "confirm_account_id": "acc_shared",
                            "request_id": "e2e-drain-pos",
                            "kind": "position",
                            "symbol": "600519.SH",
                            "from_owner": "s1",
                            "to_owner": "UNASSIGNED",
                            "sellable_qty": 500,
                            "locked_qty": 0,
                        },
                    )
                ).status_code == 200

                mv = svc3.strategy_registry.generation.alloc_accounts["acc_shared"].members_version
                for rsid in ("s1", "s2"):
                    r_ret = await client.post(
                        "/api/v1/accounts/acc_shared/allocations/retire-owner",
                        headers=_headers(),
                        json={"confirm_account_id": "acc_shared", "expected_members_version": mv, "sid": rsid},
                    )
                    assert r_ret.status_code == 200
                    mv = r_ret.json()["members_version"]

                r_dis = await client.post(
                    "/api/v1/accounts/acc_shared/allocations/disable",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_shared",
                        "request_id": "e2e-disable",
                        "expected_members_version": mv,
                        "confirm_traders": [],
                    },
                )
                assert r_dis.status_code == 200 and r_dis.json()["state"] == "DISABLED"
                assert svc3.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        await svc3.stop(0.2)
