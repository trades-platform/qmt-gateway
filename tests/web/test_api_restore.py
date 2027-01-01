"""Web API tests for restore-lock checklist, R3 sign-off rule ① (positive/reverse/crash), and unlock (§5.3, B9)."""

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
from qmt_gateway.core.backup import create_locked_backup  # noqa: E402
from qmt_gateway.core.ops_journal import OpsJournal  # noqa: E402
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig  # noqa: E402
from qmt_gateway.errors import GatewayError  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.storage.db import UnitOfWork  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER  # noqa: E402
from tests.helpers.b_series_kit import seed_owner_ledger  # noqa: E402

pytestmark = pytest.mark.trading_days("20261222")

WEB_TOKEN = "b9_restore_web_bearer_token_at_least_32_characters_long"
AGENT_TOKEN = "b9_restore_agent_htsc01_token_at_least_32_characters"
_GRID_PARAMS = {"account": "acc_a", "symbol": "600519.SH", "capital_yuan": 60_000, "base_mode": "buy"}


def _clock_at(hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, 22, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _make_cfg(db_path: Path, backup_dir: Path) -> Any:
    return load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{backup_dir.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b9-restore"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }


async def _create_backup_db(
    tmp_path: Path,
    *,
    initial_global_paused: bool,
    with_external_strategy: bool = False,
) -> tuple[Path, Path, str]:
    """Create a live DB, optionally pause GLOBAL, publish a locked backup, and return (backup_db, bkp_dir, batch_id)."""
    src_db = tmp_path / "src.db"
    bkp_dir = tmp_path / "bkp"
    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        if initial_global_paused:
            await svc.pause(WORKBENCH_CALLER, "GLOBAL", "*", "pre_backup_pause")
        if with_external_strategy:
            svc.strategy_registry.create_strategy(
                "s_ext",
                StrategyRevConfig(
                    kind="external_host",
                    mode="paper",
                    entry="strategies.grid:GridStrategy",
                    allowed_accounts=("acc_a",),
                    can_trade=False,
                ),
                request_id="cr-ext-pre",
                actor="op",
                publish=True,
            )
            svc.strategy_registry.mark_restorable("s_ext", rev=1)
            svc.strategy_registry.issue_credential("s_ext", expected_credential_version=None, actor="op")
        res = create_locked_backup(src_db, bkp_dir, tag="eod", now_us=_clock_at().now_us())
        assert res.backup_path is not None and res.backup_id is not None
        # Copy published backup out of backup_dir (matching production restore procedure & B1-02 safety check)
        restored_db = tmp_path / "restored.db"
        restored_db.write_bytes(res.backup_path.read_bytes())
        return restored_db, bkp_dir, res.backup_id
    finally:
        await svc.stop(0.2)


async def test_positive_backup_unpaused_later_global_pause_redo_stays_paused_after_unlock(
    tmp_path: Path,
) -> None:
    """R3 Rule ① (Positive): backup was unpaused, journal has later GLOBAL pause -> REDO -> unlock MUST stay paused!"""
    bkp_db, bkp_dir, batch_id = await _create_backup_db(tmp_path, initial_global_paused=False)

    # Record a post-backup GLOBAL pause in ops-journal.jsonl (missing from backup DB)
    j = OpsJournal(bkp_dir / "ops-journal.jsonl", clock=_clock_at())
    j.write_intent(
        request_id="op-gp-1",
        op="pause",
        actor="op:alice",
        params={"scope": "GLOBAL", "scope_id": "*", "reason": "emergency_halt"},
    )
    j.write_outcome(request_id="op-gp-1", op="pause", phase="committed", actor="op:alice")

    svc = await GatewayService.start(_make_cfg(bkp_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    svc._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. Ordinary resume(GLOBAL) MUST fail with 409 restore_pending during restore lock!
                with pytest.raises(Exception) as ei:
                    await svc.resume(WORKBENCH_CALLER, "GLOBAL", "*")
                assert "restore_pending" in str(ei.value)

                # 2. GET /api/v1/restore/status shows batch_id, initial target paused=False, and 1 OPEN OP item
                st = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st["restore_pending"] is True and st["batch_id"] == batch_id
                assert st["actual_global_paused"] is True
                assert st["restore_target_global"]["paused"] is False
                assert st["can_unlock"] is False
                assert len(st["items"]) == 1 and st["items"][0]["id"] == "OP:op-gp-1"

                # 3. Wrong batch_id -> 409 batch_mismatch
                r_wb = await client.post(
                    "/api/v1/restore/items/OP:op-gp-1/resolve",
                    headers=_headers(),
                    json={"action": "REDO", "batch_id": "wrong-batch"},
                )
                assert r_wb.status_code == 409 and r_wb.json()["error"]["data"]["reason"] == "batch_mismatch"

                # 4. REDO the GLOBAL pause -> updates restore_target_global ONLY (actual lock stays RESTORE_PENDING!)
                r_redo = await client.post(
                    "/api/v1/restore/items/OP:op-gp-1/resolve",
                    headers=_headers(),
                    json={"action": "REDO", "batch_id": batch_id},
                )
                assert r_redo.status_code == 200 and r_redo.json()["state"] == "REDONE"

                st2 = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st2["actual_global_paused"] is True and st2["actual_global_reason"] == "RESTORE_PENDING"
                assert st2["restore_target_global"]["paused"] is True
                assert st2["restore_target_global"]["reason"] == "emergency_halt"
                assert st2["can_unlock"] is True
    finally:
        # Simulate crash AFTER REDO and BEFORE unlock (close & reboot Gateway on same DB!)
        await svc.stop(0.2)

    svc2 = await GatewayService.start(_make_cfg(bkp_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    svc2._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        app2 = create_app(svc2, token=WEB_TOKEN)
        async with app2.router.lifespan_context(app2):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2), base_url="http://test") as client:
                # Target & REDONE progress survived crash!
                st_post = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st_post["restore_target_global"]["paused"] is True
                assert st_post["can_unlock"] is True

                # Wrong confirm phrase -> 422
                r_wc = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "WRONG", "batch_id": batch_id},
                )
                assert r_wc.status_code == 422

                # Unlock with RESTORE-OK -> GLOBAL MUST STAY PAUSED with reason 'emergency_halt'!
                r_un = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_un.status_code == 200
                assert r_un.json()["global_paused"] is True
                assert r_un.json()["global_reason"] == "emergency_halt"

                # Verify live RiskEngine switch is PAUSED (NOT overwritten with backup's unpaused state!)
                g_sw = svc2._app.risk.switches[("GLOBAL", "*")]
                assert g_sw.paused is True and g_sw.reason == "emergency_halt"
    finally:
        await svc2.stop(0.2)


async def test_reverse_backup_paused_later_global_resume_redo_resumes_after_unlock(
    tmp_path: Path,
) -> None:
    """R3 Rule ① (Reverse): backup was paused, journal has later GLOBAL resume -> REDO -> unlock MUST resume!"""
    bkp_db, bkp_dir, batch_id = await _create_backup_db(tmp_path, initial_global_paused=True)

    j = OpsJournal(bkp_dir / "ops-journal.jsonl", clock=_clock_at())
    j.write_intent(
        request_id="op-gr-1",
        op="resume",
        actor="op:bob",
        params={"scope": "GLOBAL", "scope_id": "*"},
    )
    j.write_outcome(request_id="op-gr-1", op="resume", phase="committed", actor="op:bob")

    svc = await GatewayService.start(_make_cfg(bkp_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    svc._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                st = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st["restore_target_global"]["paused"] is True

                r_redo = await client.post(
                    "/api/v1/restore/items/OP:op-gr-1/resolve",
                    headers=_headers(),
                    json={"action": "REDO", "batch_id": batch_id},
                )
                assert r_redo.status_code == 200
                # During restore lock, actual GLOBAL switch STILL stays paused!
                assert svc._app.risk.switches[("GLOBAL", "*")].paused is True
                st2 = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st2["restore_target_global"]["paused"] is False

                # Unlock applies final target: GLOBAL RESUMED!
                r_un = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_un.status_code == 200 and r_un.json()["global_paused"] is False
                assert svc._app.risk.switches[("GLOBAL", "*")].paused is False
    finally:
        await svc.stop(0.2)


async def test_restore_ordering_credential_reissue_deferred_and_intent_checks(tmp_path: Path) -> None:
    bkp_db, bkp_dir, batch_id = await _create_backup_db(
        tmp_path, initial_global_paused=False, with_external_strategy=True
    )
    j = OpsJournal(bkp_dir / "ops-journal.jsonl", clock=_clock_at())
    for idx in (1, 2):
        j.write_intent(
            request_id=f"op-seq-{idx}",
            op="update_auto_restore",
            actor="op",
            params={"sid": "s_ext", "auto_restore": idx == 2},
        )
        j.write_outcome(request_id=f"op-seq-{idx}", op="update_auto_restore", phase="committed", actor="op")

    svc = await GatewayService.start(_make_cfg(bkp_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    svc._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        # Insert an OPEN intent_check to verify step 4 gate
        with UnitOfWork(svc._app.db) as uow:
            uow.execute(
                "INSERT INTO intent_checks("
                "strategy_id, client_order_id, seq_epoch, account_id, symbol, side, qty, price_e4, state, created_us) "
                "VALUES('s_ext', 'cid-1', ?, 'acc_a', '600519.SH', 'BUY', 100, 100000, 'OPEN', 1)",
                (svc.seq_epoch,),
            )

        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. Out-of-order OP (op-seq-2 before op-seq-1) -> 409 out_of_order!
                r_ooo = await client.post(
                    "/api/v1/restore/items/OP:op-seq-2/resolve",
                    headers=_headers(),
                    json={"action": "SKIP", "batch_id": batch_id},
                )
                assert r_ooo.status_code == 409 and r_ooo.json()["error"]["data"]["reason"] == "out_of_order"

                # Resolve op-seq-1 (SKIP) then op-seq-2 (REDO)
                assert (
                    await client.post(
                        "/api/v1/restore/items/OP:op-seq-1/resolve",
                        headers=_headers(),
                        json={"action": "SKIP", "batch_id": batch_id},
                    )
                ).status_code == 200
                assert (
                    await client.post(
                        "/api/v1/restore/items/OP:op-seq-2/resolve",
                        headers=_headers(),
                        json={"action": "REDO", "batch_id": batch_id},
                    )
                ).status_code == 200

                # 2. CREDENTIAL REISSUE returns secret once & marks CONFIRMED
                r_cred = await client.post(
                    "/api/v1/restore/items/CREDENTIAL:s_ext/resolve",
                    headers=_headers(),
                    json={"action": "REISSUE", "batch_id": batch_id},
                )
                assert r_cred.status_code == 200 and len(r_cred.json()["secret"]) >= 32

                # 3. PARTICIPANT DEFERRED -> unlock sets STRATEGY pause (RESTORE_DEFERRED)!
                r_part = await client.post(
                    "/api/v1/restore/items/PARTICIPANT:s_ext/resolve",
                    headers=_headers(),
                    json={"action": "DEFERRED", "batch_id": batch_id},
                )
                assert r_part.status_code == 200

                # 4. Unlock still blocked by OPEN intent_check -> resolve intent -> unlock succeeds!
                r_blk = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_blk.status_code == 409 and r_blk.json()["error"]["data"]["reason"] == "open_intent_checks"

                r_int = await client.post(
                    "/api/v1/restore/intents/s_ext/cid-1",
                    headers=_headers(),
                    json={"state": "NOT_SENT", "note": "confirmed never sent"},
                )
                assert r_int.status_code == 200

                r_ok = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_ok.status_code == 200
                assert "s_ext" in r_ok.json()["deferred_strategies"]
                st_sw = svc._app.risk.switches[("STRATEGY", "s_ext")]
                assert st_sw.paused is True and st_sw.reason == "RESTORE_DEFERRED"
    finally:
        await svc.stop(0.2)


async def test_real_svc_pause_global_restore_redo_stays_paused(tmp_path: Path) -> None:
    """B9-01: real svc.pause(GLOBAL) writes ops-journal + alloc_requests -> restore -> REDO -> unlock stays paused!"""
    src_db = tmp_path / "src_b901.db"
    bkp_dir = tmp_path / "bkp_b901"
    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        # Take backup while GLOBAL is unpaused
        res = create_locked_backup(src_db, bkp_dir, tag="eod", now_us=_clock_at().now_us())
        assert res.backup_path is not None and res.backup_id is not None
        # Now trigger real emergency GLOBAL pause via svc.pause (NO manual journal writes!)
        await svc.pause(WORKBENCH_CALLER, "GLOBAL", "*", "real_emergency_halt")
        restored_db = tmp_path / "restored_b901.db"
        restored_db.write_bytes(res.backup_path.read_bytes())
        batch_id = res.backup_id
    finally:
        await svc.stop(0.2)

    svc2 = await GatewayService.start(_make_cfg(restored_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    svc2._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        app2 = create_app(svc2, token=WEB_TOKEN)
        async with app2.router.lifespan_context(app2):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2), base_url="http://test") as client:
                st = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                op_items = [it for it in st["items"] if it["kind"] == "OP"]
                assert len(op_items) == 1 and op_items[0]["detail"]["op"] == "pause"

                r_redo = await client.post(
                    f"/api/v1/restore/items/{op_items[0]['id']}/resolve",
                    headers=_headers(),
                    json={"action": "REDO", "batch_id": batch_id},
                )
                assert r_redo.status_code == 200
                r_un = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_un.status_code == 200
                assert r_un.json()["global_paused"] is True
                assert r_un.json()["global_reason"] == "real_emergency_halt"
                assert svc2._app.risk.switches[("GLOBAL", "*")].paused is True
    finally:
        await svc2.stop(0.2)


async def test_backup_after_ops_zero_missing_and_replay_aborted_safety(tmp_path: Path) -> None:
    """B9-02/03: pre-backup ops have 0 missing items; replay returns committed result; aborted never hides committed."""
    src_db = tmp_path / "src_b902.db"
    bkp_dir = tmp_path / "bkp_b902"
    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        base_cfg = {
            "kind": "external_host",
            "mode": "paper",
            "entry": "strategies.grid:GridStrategy",
            "allowed_accounts": ["acc_a"],
            "can_trade": False,
            "params": _GRID_PARAMS,
        }
        r1 = await svc.create_strategy_web(
            sid="s_ops", config=base_cfg, request_id="req-cr-1", actor="op", publish=True
        )
        # B9-03: replaying same request_id returns committed result WITHOUT writing aborted to journal!
        r1_rep = await svc.create_strategy_web(
            sid="s_ops", config=base_cfg, request_id="req-cr-1", actor="op", publish=True
        )
        assert r1_rep["sid"] == r1["sid"] and r1_rep["current_rev"] == 1

        cfg2 = {
            **base_cfg,
            "params": {**_GRID_PARAMS, "grid_bp": 400},
        }
        await svc.save_strategy_config_web(
            "s_ops", config=cfg2, expected_config_rev=1, request_id="req-sv-2", actor="op"
        )
        svc.update_strategy_limits_web(
            "s_ops",
            max_daily_buy_notional_e4=None,
            max_open_orders=12,
            max_consecutive_rejects=5,
            expected_limits_version=1,
            actor="op",
            request_id="req-lim-1",
        )
        svc.apply_strategy_config_web(
            "s_ops", target_rev=2, expected_rev=0, expected_run_id=None, actor="op", request_id="req-app-1"
        )
        svc.archive_strategy_web("s_ops", expected_rev=1, expected_run_id=None, actor="op", request_id="req-arch-1")
        svc.unarchive_strategy_web("s_ops", actor="op", request_id="req-unarch-1")

        # Backup AFTER all ops -> 0 missing OP items on restore!
        res = create_locked_backup(src_db, bkp_dir, tag="eod", now_us=_clock_at().now_us())
        assert res.backup_path is not None
        restored_db = tmp_path / "restored_b902.db"
        restored_db.write_bytes(res.backup_path.read_bytes())

        # Also test B9-03 scanner rule: a later 'aborted' line for a committed request_id MUST NOT hide it!
        j = OpsJournal(bkp_dir / "ops-journal.jsonl", clock=_clock_at())
        j.write_intent(
            request_id="op-committed-then-aborted",
            op="update_auto_restore",
            actor="op",
            params={"sid": "s_ops", "auto_restore": True},
        )
        j.write_outcome(
            request_id="op-committed-then-aborted", op="update_auto_restore", phase="committed", actor="op"
        )
        j.write_outcome(
            request_id="op-committed-then-aborted",
            op="update_auto_restore",
            phase="aborted",
            actor="op",
            error="replay",
        )
    finally:
        await svc.stop(0.2)

    svc2 = await GatewayService.start(_make_cfg(restored_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        st = svc2.get_restore_status()
        op_keys = [it["item_key"] for it in st["items"] if it["kind"] == "OP"]
        # None of the pre-backup ops are listed as missing; ONLY the post-backup committed-then-aborted op is listed!
        assert op_keys == ["op-committed-then-aborted"]
    finally:
        await svc2.stop(0.2)


async def test_unlock_requires_reconciled_accounts_and_zero_orphans(tmp_path: Path) -> None:
    """B9-04: unlock MUST fail when any configured account is unreconciled since boot OR any ORPHAN trade exists."""
    bkp_db, bkp_dir, batch_id = await _create_backup_db(tmp_path, initial_global_paused=False)
    svc = await GatewayService.start(_make_cfg(bkp_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. No account reconciled -> can_unlock False, unlock -> 409 accounts_unreconciled
                st1 = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st1["can_unlock"] is False
                assert st1["unreconciled_accounts"] == ["acc_a"]
                r1 = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r1.status_code == 409 and r1.json()["error"]["data"]["reason"] == "accounts_unreconciled"

                # 2. Mark acc_a reconciled, insert an ORPHAN trade -> still can_unlock False, unlock -> 409!
                svc._app.reconciler.reconciled_accounts.add("acc_a")
                with UnitOfWork(svc._app.db) as uow:
                    uow.execute(
                        "INSERT INTO trades("
                        "account_id, trading_day, exchange, broker_trade_id, broker_order_id, "
                        "order_uid, link_state, symbol, side, biz, "
                        "price_e4, qty, amount_e4, commission_e4, remark, trade_time, source, recv_us) "
                        "VALUES('acc_a', '20261222', 'SH', 'T-ORPH-1', 'B-1', "
                        "NULL, 'ORPHAN', '600519.SH', 'BUY', 'STOCK', "
                        "100000, 100, 10000000, 0, '', 1000, 'RECON', 1)"
                    )
                st2 = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st2["can_unlock"] is False and st2["unresolved_orphans_count"] == 1
                r2 = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r2.status_code == 409 and r2.json()["error"]["data"]["reason"] == "unresolved_orphans"

                # 3. Resolve ORPHAN (e.g. mark EXTERNAL) -> unlock now succeeds!
                with UnitOfWork(svc._app.db) as uow:
                    uow.execute("UPDATE trades SET link_state = 'EXTERNAL' WHERE broker_trade_id = 'T-ORPH-1'")
                r3 = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r3.status_code == 200
    finally:
        await svc.stop(0.2)


async def test_redo_adjust_and_rollback(tmp_path: Path) -> None:
    """N2: REDO supports rollback_revision and ADJUST directly without manual skip."""
    src_db = tmp_path / "src_n2.db"
    bkp_dir = tmp_path / "bkp_n2"
    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        base_cfg = {
            "kind": "external_host",
            "mode": "paper",
            "entry": "strategies.grid:GridStrategy",
            "allowed_accounts": ["acc_a"],
            "can_trade": False,
            "params": _GRID_PARAMS,
        }
        await svc.create_strategy_web(sid="s_rb", config=base_cfg, request_id="n2-cr", actor="op", publish=True)
        cfg2 = {
            **base_cfg,
            "params": {**_GRID_PARAMS, "grid_bp": 400},
        }
        await svc.save_strategy_config_web(
            "s_rb", config=cfg2, expected_config_rev=1, request_id="n2-sv2", actor="op"
        )

        res = create_locked_backup(src_db, bkp_dir, tag="eod", now_us=_clock_at().now_us())
        assert res.backup_path is not None and res.backup_id is not None
        # Perform rollback AFTER backup -> recorded in ops-journal, missing from backup!
        await svc.rollback_strategy_config_web(
            "s_rb", from_rev=1, expected_config_rev=2, request_id="n2-rb3", actor="op"
        )
        restored_db = tmp_path / "restored_n2.db"
        restored_db.write_bytes(res.backup_path.read_bytes())
        batch_id = res.backup_id
    finally:
        await svc.stop(0.2)

    svc2 = await GatewayService.start(_make_cfg(restored_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        r = svc2.resolve_restore_item("OP:n2-rb3", action="REDO", actor="op", batch_id=batch_id)
        assert r["state"] == "REDONE"
        assert svc2.strategy_registry.generation.strategies["s_rb"].current_rev == 3
    finally:
        await svc2.stop(0.2)


async def test_redo_archive_and_retire_reclaims_only_authorized_accounts(tmp_path: Path) -> None:
    src_db, bkp_dir, restored_db = tmp_path / "src.db", tmp_path / "bkp", tmp_path / "restored.db"
    sids = ("s_done", "s_subset", "s_extra", "s_legacy", "s_retire", "s_gone")
    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        reg = svc.strategy_registry
        for sid in sids:
            reg.create_strategy(
                sid,
                StrategyRevConfig(
                    kind="external_host", mode="paper", entry="strategies.grid:GridStrategy",
                    allowed_accounts=("acc_a",), can_trade=False,
                ),
                request_id=f"cr-{sid}", actor="op", publish=True,
            )
        owners = [s for s in sids if s != "s_gone"]
        reg.enable_allocation(
            "acc_a", owners=owners, alloc_cfg=AllocConfig(), fee_ver=None,
            account_day="20261222", request_id="en", actor="op",
        )
        for sid in owners:
            seed_owner_ledger(svc._app.db, "acc_a", sid, cash_e4=100)
        res = create_locked_backup(src_db, bkp_dir, tag="eod", now_us=_clock_at().now_us())
        assert res.backup_path is not None and res.backup_id is not None
        restored_db.write_bytes(res.backup_path.read_bytes())
        svc.archive_strategy_web(
            "s_done", expected_rev=0, expected_run_id=None, actor="op", request_id="op-done",
            reclaim_owner_versions=reg.owner_exit_versions("s_done"),
        )
    finally:
        await svc.stop(0.2)

    # Only op-retire kept its outcome line, recording another balance than the one in the backup.
    journal = OpsJournal(bkp_dir / "ops-journal.jsonl", clock=_clock_at())
    archive = {"expected_rev": 0, "expected_run_id": None}
    retire = {"account_id": "acc_a", "expected_members_version": 1, "reclaim_owner_version": 1}
    journaled = {"account_id": "acc_a", "members_version": 2, "cash_e4": 999, "positions": []}
    for rid, op, params in (
        ("op-subset", "archive_strategy", {**archive, "reclaim_owner_versions": {"acc_a": 1, "acc_left": 4}}),
        ("op-retire", "alloc_retire_owner", retire),
        ("op-extra", "archive_strategy", {**archive, "reclaim_owner_versions": {"acc_left": 4}}),
        ("op-legacy", "archive_strategy", archive),
        ("op-gone", "alloc_retire_owner", retire),
    ):
        sid = rid.replace("op-", "s_")
        journal.write_intent(request_id=rid, op=op, actor="op", params={**params, "sid": sid})
    journal.write_outcome(
        request_id="op-retire", op="alloc_retire_owner", phase="committed", actor="op", result={"reclaimed": journaled}
    )

    svc2 = await GatewayService.start(_make_cfg(restored_db, bkp_dir), clock=_clock_at(), run_ticker=False)
    try:
        def _resolve(rid: str, action: str) -> dict[str, Any]:
            return svc2.resolve_restore_item(f"OP:{rid}", action=action, actor="op", batch_id=res.backup_id)

        def _ledger(sid: str) -> tuple[str, int]:
            own = svc2._app.allocation.get_owner("acc_a", sid)
            assert own is not None
            return own.state, own.cash_e4

        def _audited(rid: str) -> dict[str, Any]:
            (row,) = svc2._app.repo.list_audit_logs(target=rid, actions=["RESTORE_OP_REDO"])
            return dict(json.loads(row["detail_json"]))

        for rid, sid in (("op-done", "s_done"), ("op-subset", "s_subset"), ("op-retire", "s_retire")):
            out = _resolve(rid, "REDO")
            reclaimed = out["result"]["reclaimed"]
            (one,) = reclaimed if isinstance(reclaimed, list) else [reclaimed]
            assert out["state"] == "REDONE" and (one["account_id"], one["cash_e4"]) == ("acc_a", 100), rid
            assert _ledger(sid) == ("RETIRED", 0), rid
        assert "journaled_reclaimed" not in _audited("op-done")
        assert _audited("op-subset")["journaled_reclaimed"] is None
        assert _audited("op-retire")["journaled_reclaimed"] == journaled

        for rid, data in (
            ("op-extra", {"reason": "reclaim_accounts_mismatch", "expected": ["acc_left"], "actual": ["acc_a"]}),
            ("op-legacy", {"reason": "active_shared_owner", "accounts": ["acc_a"]}),
            ("op-gone", {"reason": "not_active_owner", "account_id": "acc_a"}),
        ):
            with pytest.raises(GatewayError) as ei:
                _resolve(rid, "REDO")
            assert ei.value.data == data
            # Only an OPEN item can be skipped, so the refused REDO left it unresolved.
            assert _resolve(rid, "SKIP")["state"] == "DISCARDED"
        assert _ledger("s_extra") == _ledger("s_legacy") == ("ACTIVE", 100)
        assert svc2._app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        await svc2.stop(0.2)
