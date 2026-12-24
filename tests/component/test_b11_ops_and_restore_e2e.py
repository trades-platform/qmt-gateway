"""Batch B11 component & E2E tests: OpsNotifier (webhook/dedup/09:00/disk), EOD backup, & full restore (N4/N6/R3 ①)."""

from __future__ import annotations

import asyncio
from collections import namedtuple
import datetime
from pathlib import Path
import time
from typing import Any

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.clock import FakeClock  # noqa: E402
from qmt_gateway.config import AlertsConfig, AlertWebhookConfig, load_config_text  # noqa: E402
from qmt_gateway.core.alerts import AlertSink  # noqa: E402
from qmt_gateway.core.backup import create_locked_backup, verify_backup  # noqa: E402
from qmt_gateway.core.notify import OpsNotifier, format_webhook_payload  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.storage.db import UnitOfWork  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER  # noqa: E402

WEB_TOKEN = "b11_ops_web_bearer_token_at_least_32_characters_long"
AGENT_TOKEN = "b11_ops_agent_htsc01_token_at_least_32_characters"
_DiskUsage = namedtuple("_DiskUsage", ["total", "used", "free"])


def _clock_at(hour: int = 10, minute: int = 0, day: int = 22) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _make_cfg(db_path: Path, backup_dir: Path, *, webhook_url: str = "") -> Any:
    wh_block = (
        "alerts:\n"
        '  daily_selfcheck_time: "09:00"\n'
        "  webhooks:\n"
        f'    - type: "generic"\n      url: "{webhook_url}"\n      min_level: "ERROR"\n      timeout_s: 2\n'
        if webhook_url
        else ""
    )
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
        'calendar:\n  open_days: ["20261221", "20261222"]\n'
        "northbound:\n"
        '  gateway_id: "gw-b11"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        f"{wh_block}"
    )


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }


async def _wait_for(pred: Any, *, timeout_s: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if pred():
            return
        await asyncio.sleep(0.02)
    assert pred(), "condition not met within timeout"


def test_b11a_webhook_nonblocking_dedup_selfcheck_and_low_disk_guard(tmp_path: Path) -> None:
    clock = _clock_at(8, 59, day=22)
    sink = AlertSink(clock=clock)
    sent: list[tuple[str, dict[str, Any]]] = []

    def _fake_post(url: str, payload: dict[str, Any], _timeout: float) -> None:
        sent.append((url, payload))

    cfg = AlertsConfig(
        webhooks=[AlertWebhookConfig(type="generic", url="https://hook.example/secret-tok", min_level="ERROR")],
        daily_selfcheck_time="09:00",
    )
    low_free = 512 * 1024 * 1024  # 512 MiB < 1 GiB
    notifier = OpsNotifier(
        cfg,
        sink,
        clock=clock,
        cooldown_s=300.0,
        disk_paths=(tmp_path,),
        post_fn=_fake_post,
        disk_usage_fn=lambda _p: _DiskUsage(total=10**10, used=10**10 - low_free, free=low_free),
    )
    notifier.bind_selfcheck(
        summary_builder=lambda: {"agents_connected": 1, "accounts_ready": 1},
        is_trading_day=lambda d: d == "20261222",
    )
    try:
        # 1. Payload format checks for wecom/dingtalk/feishu/generic
        rec_sample = sink.emit("TEST_INFO", level="INFO", msg="ignored by min_level=ERROR")
        assert format_webhook_payload("wecom", rec_sample)["msgtype"] == "text"
        assert format_webhook_payload("dingtalk", rec_sample)["msgtype"] == "text"
        assert format_webhook_payload("feishu", rec_sample)["msg_type"] == "text"

        # 2. Level filter + 5-min per-code dedup
        sink.emit("E_FAIL", level="ERROR", msg="first")
        sink.emit("E_FAIL", level="ERROR", msg="duplicate within 5m")
        clock.advance(301.0)
        sink.emit("E_FAIL", level="ERROR", msg="after cooldown")

        # 3. 09:00 trading-day self-check (bypass min_level as dead-man's switch) + 60s disk guard
        notifier.tick()
        # Tick again same day -> selfcheck fires only ONCE!
        notifier.tick()

        deadline = time.monotonic() + 3.0
        while len(sent) < 4 and time.monotonic() < deadline:
            time.sleep(0.02)

        codes = [p["code"] for _u, p in sent]
        assert codes.count("E_FAIL") == 2  # deduped the duplicate!
        assert "TEST_INFO" not in codes
        assert codes.count("DAILY_SELFCHECK") == 1
        assert codes.count("LOW_DISK_SPACE") == 1
        assert notifier.stats()["sent"] == 4
    finally:
        notifier.close(wait=True)


async def test_b11a_eod_backup_skipped_under_restore_lock_and_caught_up_on_unlock(tmp_path: Path) -> None:
    src_db = tmp_path / "eod_src.db"
    bkp_dir = tmp_path / "eod_bkp"
    clock = _clock_at(15, 10, day=22)

    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=clock, run_ticker=False)
    try:
        # 1. Normal EOD reconciliation triggers off-loop locked EOD backup automatically!
        await svc._app.reconciler.run_eod()
        await _wait_for(lambda: svc._app.last_backup_us is not None, timeout_s=5.0)
        bkps = sorted(bkp_dir.glob("qgw-backup-*-eod-*.db"))
        assert len(bkps) == 1
        ver = verify_backup(bkps[0])
        assert ver.ok and ver.global_locked and ver.leaked_credential_rows == 0
        restored_db = tmp_path / "restored_eod.db"
        restored_db.write_bytes(bkps[0].read_bytes())
        batch_id = ver.restore_pending
        assert batch_id is not None
    finally:
        await svc.stop(0.2)

    # 2. Boot locked backup -> EOD backup MUST be skipped with BACKUP_SKIPPED_RESTORE; unlock catches up!
    svc2 = await GatewayService.start(
        _make_cfg(restored_db, bkp_dir), clock=_clock_at(15, 20, day=22), run_ticker=False
    )
    svc2._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        assert svc2._app.trigger_eod_backup() is False
        alert_codes = [a.code for a in svc2._app.alerts.recent(50)]
        assert "BACKUP_SKIPPED_RESTORE" in alert_codes
        assert svc2._app._eod_backup_deferred is True

        # Unlock -> immediately schedules post-restore catch-up backup!
        res = svc2.unlock_restore(confirm="RESTORE-OK", actor="op", batch_id=batch_id)
        assert res["unlocked"] is True
        await _wait_for(lambda: svc2._app.last_backup_us is not None, timeout_s=5.0)
        post_bkps = sorted(bkp_dir.glob("qgw-backup-*-post-restore-*.db"))
        assert len(post_bkps) == 1
    finally:
        await svc2.stop(0.2)


async def test_b11b_full_restore_e2e_publish_vs_ready_n4_orphan_ack_and_n6_fee_schedule_redo(tmp_path: Path) -> None:
    """End-to-end restore covering (8,7) vs (8,8) publish/ready separation, B9 R2 N4 ORPHAN ack, and N6 fee REDO."""
    src_db = tmp_path / "full_src.db"
    bkp_dir = tmp_path / "full_bkp"
    clock = _clock_at(10, 0, day=22)

    svc = await GatewayService.start(_make_cfg(src_db, bkp_dir), clock=clock, run_ticker=False)
    try:
        base_cfg = {
            "kind": "external_host",
            "mode": "paper",
            "entry": "strategies.sma_cross:SmaCrossStrategy",
            "allowed_accounts": ["acc_a"],
            "can_trade": False,
            "params": {"account": "acc_a", "symbol": "600519.SH", "fast_window": 3, "slow_window": 5},
        }
        await svc.create_strategy_web(sid="s_ext", config=base_cfg, request_id="cr-s_ext", actor="op", publish=True)
        svc.strategy_registry.mark_restorable("s_ext", rev=1)
        svc.strategy_registry.issue_credential("s_ext", expected_credential_version=None, actor="op")
        # Save rev 2 draft BEFORE backup (so backup has rev 1 effective/restorable and rev 2 draft)
        cfg2 = {**base_cfg, "params": {"account": "acc_a", "symbol": "600519.SH", "fast_window": 4, "slow_window": 8}}
        await svc.save_strategy_config_web("s_ext", config=cfg2, expected_config_rev=1, request_id="sv-2", actor="op")

        # Insert an old historical ORPHAN trade (B9 R2 N4!)
        with UnitOfWork(svc._app.db) as uow:
            uow.execute(
                "INSERT INTO trades("
                "account_id, trading_day, exchange, broker_trade_id, broker_order_id, "
                "order_uid, link_state, symbol, side, biz, "
                "price_e4, qty, amount_e4, commission_e4, remark, trade_time, source, recv_us) "
                "VALUES('acc_a', '20260105', 'SH', 'T-HIST-ORPH', 'B-OLD', "
                "NULL, 'ORPHAN', '600519.SH', 'BUY', 'STOCK', "
                "100000, 100, 10000000, 0, '', 1000, 'RECON', 1)"
            )

        # Publish locked backup BEFORE post-backup ops!
        bkp = create_locked_backup(src_db, bkp_dir, tag="eod", now_us=clock.now_us())
        assert bkp.backup_path is not None and bkp.backup_id is not None
        restored_db = tmp_path / "full_restored.db"
        restored_db.write_bytes(bkp.backup_path.read_bytes())
        batch_id = bkp.backup_id

        # Post-backup ops:
        # (a) publish rev 2 (WITHOUT ready -> proves (2, 1) separation!),
        svc.apply_strategy_config_web(
            "s_ext", target_rev=2, expected_rev=0, expected_run_id=None, actor="op", request_id="op-pub-2"
        )
        # (b) B9 R2 N6: create fee schedule + enable allocation on acc_a (journaled in order!)
        fee = svc.create_fee_schedule_web(
            commission_ppm=200, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10,
            request_id="op-fee-1", actor="op",
        )
        svc.alloc_lifecycle_web(
            "acc_a",
            op="enable",
            payload={"owners": [], "fee_ver": fee["fee_ver"], "account_day": "20261222", "request_id": "op-en-1"},
            actor="op",
        )
        # (c) ready rev 2 + GLOBAL pause (R3 rule ①)
        svc.strategy_registry.mark_restorable("s_ext", rev=2)
        await svc.pause(WORKBENCH_CALLER, "GLOBAL", "*", "post_bkp_halt", request_id="op-gp-1")
    finally:
        await svc.stop(0.2)

    svc2 = await GatewayService.start(_make_cfg(restored_db, bkp_dir), clock=_clock_at(10, 5, day=22), run_ticker=False)
    svc2._app.reconciler.reconciled_accounts.add("acc_a")
    try:
        app2 = create_app(svc2, token=WEB_TOKEN)
        async with app2.router.lifespan_context(app2):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2), base_url="http://test") as client:
                st = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                assert st["unresolved_orphans_count"] == 1
                assert st["orphans"][0]["broker_trade_id"] == "T-HIST-ORPH"

                # 1. REDO op-pub-2 ONLY -> (effective, restorable) MUST be (2, 1), NOT (2, 2)!
                assert (
                    await client.post(
                        "/api/v1/restore/items/OP:op-pub-2/resolve",
                        headers=_headers(),
                        json={"action": "REDO", "batch_id": batch_id},
                    )
                ).status_code == 200
                sn = svc2.strategy_registry.generation.strategies["s_ext"]
                assert (sn.effective_rev, sn.restorable_rev) == (2, 1)

                # 2. B9 R2 N6: REDO op-fee-1 then op-en-1 -> alloc_enable SUCCEEDS 200 (zero dangling fee_ver!)
                assert (
                    await client.post(
                        "/api/v1/restore/items/OP:op-fee-1/resolve",
                        headers=_headers(),
                        json={"action": "REDO", "batch_id": batch_id},
                    )
                ).status_code == 200
                assert (
                    await client.post(
                        "/api/v1/restore/items/OP:op-en-1/resolve",
                        headers=_headers(),
                        json={"action": "REDO", "batch_id": batch_id},
                    )
                ).status_code == 200
                assert svc2.strategy_registry.generation.alloc_accounts["acc_a"].state == "ACTIVE"

                # 3. REDO remaining OP items (ready rev 2 + GLOBAL pause) -> (effective, restorable) becomes (2, 2)!
                st_mid = (await client.get("/api/v1/restore/status", headers=_headers())).json()
                for it in st_mid["items"]:
                    if it["kind"] == "OP" and it["state"] == "OPEN":
                        r = await client.post(
                            f"/api/v1/restore/items/{it['id']}/resolve",
                            headers=_headers(),
                            json={"action": "REDO", "batch_id": batch_id},
                        )
                        assert r.status_code == 200, r.text
                sn2 = svc2.strategy_registry.generation.strategies["s_ext"]
                assert (sn2.effective_rev, sn2.restorable_rev) == (2, 2)

                # 4. Resolve CREDENTIAL (REISSUE) & PARTICIPANT (DEFERRED)
                assert (
                    await client.post(
                        "/api/v1/restore/items/CREDENTIAL:s_ext/resolve",
                        headers=_headers(),
                        json={"action": "REISSUE", "batch_id": batch_id},
                    )
                ).status_code == 200
                assert (
                    await client.post(
                        "/api/v1/restore/items/PARTICIPANT:s_ext/resolve",
                        headers=_headers(),
                        json={"action": "DEFERRED", "batch_id": batch_id},
                    )
                ).status_code == 200

                # 5. B9 R2 N4: Unlock still blocked by historical ORPHAN -> online ack with audit -> unlock succeeds!
                r_blk = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_blk.status_code == 409 and r_blk.json()["error"]["data"]["reason"] == "unresolved_orphans"

                r_ack = await client.post(
                    "/api/v1/restore/orphans/acc_a/T-HIST-ORPH",
                    headers=_headers(),
                    json={"resolution": "EXTERNAL", "note": "verified pre-migration manual trade", "actor": "op:alice"},
                )
                assert r_ack.status_code == 200
                # Audit row recorded
                aud = svc2._app.db.conn.execute(
                    "SELECT action, target FROM audit_log WHERE action = 'RESTORE_ORPHAN_ACK'"
                ).fetchone()
                assert aud is not None and aud[1] == "acc_a:T-HIST-ORPH"

                # 6. Unlock -> succeeds & keeps GLOBAL PAUSED (R3 rule ①) + s_ext paused RESTORE_DEFERRED!
                r_un = await client.post(
                    "/api/v1/restore/unlock",
                    headers=_headers(),
                    json={"confirm": "RESTORE-OK", "batch_id": batch_id},
                )
                assert r_un.status_code == 200
                assert r_un.json()["global_paused"] is True
                assert r_un.json()["global_reason"] == "post_bkp_halt"
                assert svc2._app.risk.switches[("GLOBAL", "*")].paused is True
                assert svc2._app.risk.switches[("STRATEGY", "s_ext")].reason == "RESTORE_DEFERRED"
    finally:
        await svc2.stop(0.2)


async def test_b11_fix1_b1101_default_session_guard_off_weekday_selfcheck_and_sunday_skip(tmp_path: Path) -> None:
    """B11-01: default session_guard='off' with webhook still refreshes calendar & fires Tue 09:00; Sunday -> 0!"""
    # Tuesday 2026-12-22 09:01 with NO open_days preconfigured and session_guard='off' (default)
    tue_clock = _clock_at(9, 1, day=22)
    cfg_tue = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "tue.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp_tue").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "alerts:\n"
        '  daily_selfcheck_time: "09:00"\n'
        "  webhooks:\n"
        '    - type: "generic"\n      url: "https://hook.example/b1101"\n      min_level: "ERROR"\n'
    )
    svc_tue = await GatewayService.start(cfg_tue, clock=tue_clock, run_ticker=False)
    try:
        # Calendar refresh MUST be enabled when webhooks are configured even though session_guard == 'off'!
        assert svc_tue._app._is_calendar_enforced() is True
        sent: list[dict[str, Any]] = []
        svc_tue._app.notifier._post_fn = lambda _u, p, _t: sent.append(p)
        # Calendar still unknown on Tuesday 09:01 -> STILL sends DAILY_SELFCHECK marked 'calendar unknown'!
        svc_tue._app.notifier.tick()
        await _wait_for(lambda: len(sent) >= 1, timeout_s=3.0)
        assert sent[0]["code"] == "DAILY_SELFCHECK"
        assert "calendar unknown" in sent[0]["msg"]
        assert sent[0]["data"]["calendar_unknown"] is True
    finally:
        await svc_tue.stop(0.2)

    # Sunday 2026-12-20 09:01 -> 0 self-checks!
    sun_clock = _clock_at(9, 1, day=20)
    assert sun_clock.now_dt().weekday() == 6
    cfg_sun = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "sun.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp_sun").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "alerts:\n"
        '  daily_selfcheck_time: "09:00"\n'
        "  webhooks:\n"
        '    - type: "generic"\n      url: "https://hook.example/b1101-sun"\n      min_level: "ERROR"\n'
    )
    svc_sun = await GatewayService.start(cfg_sun, clock=sun_clock, run_ticker=False)
    try:
        sent_sun: list[dict[str, Any]] = []
        svc_sun._app.notifier._post_fn = lambda _u, p, _t: sent_sun.append(p)
        svc_sun._app.notifier.tick()
        await asyncio.sleep(0.1)
        assert sent_sun == []
    finally:
        await svc_sun.stop(0.2)


def test_b11_fix1_b1102_b1103_windows_installer_script_contract() -> None:
    """B11-02 & B11-03: install_gateway_task.ps1 sets ExecutionTimeLimit=0, battery flags, & WorkingDirectory."""
    ps1 = (Path(__file__).resolve().parents[2] / "deploy/windows/install_gateway_task.ps1").read_text(encoding="utf-8")
    assert "[string]$WorkingDirectory" in ps1
    assert "-WorkingDirectory $WorkingDirectory" in ps1
    assert "-ExecutionTimeLimit ([TimeSpan]::Zero)" in ps1
    assert "-AllowStartIfOnBatteries" in ps1
    assert "-DontStopIfGoingOnBatteries" in ps1
    assert "-AtLogOn" in ps1 and "-LogonType Interactive" in ps1
    assert "schtasks.exe /Create" not in ps1


async def test_b11_fix1_n1_n2_n3_n5_regressions(tmp_path: Path) -> None:
    """N1 (fee_ver mismatch), N2 (orphan ack batch gate), N3 (Sunday skip + late boot warn), N5 (fee retry)."""
    # N2 & N5: normal mode (no restore pending) -> acknowledge_orphan rejected; fee retry replays 200
    db1 = tmp_path / "n2_n5.db"
    bkp1 = tmp_path / "bkp_n2_n5"
    # Boot after EOD time (15:45) on Tuesday -> N3 emits EOD_WINDOW_PASSED_ON_BOOT warning on first tick!
    svc = await GatewayService.start(_make_cfg(db1, bkp1), clock=_clock_at(15, 45, day=22), run_ticker=False)
    try:
        svc._app.reconciler.tick()
        assert "EOD_WINDOW_PASSED_ON_BOOT" in [a.code for a in svc._app.alerts.recent(50)]

        # N5: retrying create_fee_schedule_web with the SAME request_id replays cleanly (no 409!)
        f1 = svc.create_fee_schedule_web(
            commission_ppm=111, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10,
            request_id="fee-retry-1", actor="op",
        )
        f2 = svc.create_fee_schedule_web(
            commission_ppm=111, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10,
            request_id="fee-retry-1", actor="op",
        )
        assert f1 == f2

        # N2: acknowledge_orphan MUST reject with 409 not_restoring when no restore batch is active!
        from qmt_gateway.errors import GatewayError

        with pytest.raises(GatewayError) as ei_n2:
            svc.acknowledge_restore_orphan("acc_a", "T-1", actor="op", note="should fail")
        assert ei_n2.value.data.get("reason") == "not_restoring"
    finally:
        await svc.stop(0.2)

    # N3: Sunday EOD run MUST NOT create an EOD backup!
    db_sun = tmp_path / "sun_eod.db"
    bkp_sun = tmp_path / "bkp_sun_eod"
    svc_sun = await GatewayService.start(_make_cfg(db_sun, bkp_sun), clock=_clock_at(15, 40, day=20), run_ticker=False)
    try:
        await svc_sun._app.reconciler.run_eod()
        await asyncio.sleep(0.15)
        assert svc_sun._app.last_backup_us is None
        assert list(bkp_sun.glob("qgw-backup-*.db")) == []
    finally:
        await svc_sun.stop(0.2)

    # N1: REDO of create_fee_schedule when a different schedule already stole its fee_ver MUST fail loudly!
    db_n1 = tmp_path / "n1.db"
    bkp_n1 = tmp_path / "bkp_n1"
    svc_n1 = await GatewayService.start(_make_cfg(db_n1, bkp_n1), clock=_clock_at(10, 0, day=22), run_ticker=False)
    try:
        bkp = create_locked_backup(db_n1, bkp_n1, tag="eod", now_us=_clock_at(10, 0, day=22).now_us())
        assert bkp.backup_path is not None and bkp.backup_id is not None
        # Post-backup fee schedule gets fee_ver=1 (commission 111)
        svc_n1.create_fee_schedule_web(
            commission_ppm=111, min_commission_e4=50_000, stamp_duty_ppm=500, transfer_fee_ppm=10,
            request_id="op-fee-n1", actor="op",
        )
        restored_n1 = tmp_path / "restored_n1.db"
        restored_n1.write_bytes(bkp.backup_path.read_bytes())
        bid_n1 = bkp.backup_id
    finally:
        await svc_n1.stop(0.2)

    svc_n1r = await GatewayService.start(
        _make_cfg(restored_n1, bkp_n1), clock=_clock_at(10, 5, day=22), run_ticker=False
    )
    try:
        # Operator creates a DIFFERENT schedule (commission 999) during restore -> steals fee_ver=1!
        svc_n1r.strategy_registry.get_or_create_fee_schedule(commission_ppm=999)
        from qmt_gateway.errors import GatewayError

        with pytest.raises(GatewayError) as ei_n1:
            svc_n1r.resolve_restore_item("OP:op-fee-n1", action="REDO", actor="op", batch_id=bid_n1)
        assert ei_n1.value.data.get("reason") == "fee_ver_mismatch"
    finally:
        await svc_n1r.stop(0.2)


def test_b11_fix1_n4_hung_webhook_daemon_thread_never_delays_python_exit() -> None:
    """N4: true daemon thread + close() dropping backlog lets Python exit immediately even with hung webhooks."""
    import subprocess
    import sys

    code = (
        "import time\n"
        "from qmt_gateway.config import AlertsConfig, AlertWebhookConfig\n"
        "from qmt_gateway.core.alerts import AlertSink\n"
        "from qmt_gateway.core.notify import OpsNotifier\n"
        "sink = AlertSink()\n"
        "wh = AlertWebhookConfig(type='generic', url='https://hook.example/hang', min_level='ERROR')\n"
        "cfg = AlertsConfig(webhooks=[wh])\n"
        "n = OpsNotifier(cfg, sink, cooldown_s=0.0, post_fn=lambda u, p, t: time.sleep(30))\n"
        "for i in range(6):\n"
        "    sink.emit(f'HANG_{i}', level='ERROR', msg='x')\n"
        "time.sleep(0.05)\n"
        "n.close()\n"
        "assert n.dropped_count >= 4\n"
    )
    t0 = time.monotonic()
    cp = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=5.0, check=False)
    elapsed = time.monotonic() - t0
    assert cp.returncode == 0, cp.stderr
    assert elapsed < 2.0, f"process exit delayed by hung webhook ({elapsed:.2f}s)"


@pytest.mark.asyncio
async def test_create_fee_schedule_redo_preserves_name_and_replay_digest(tmp_path: Path) -> None:
    """F2 regression: create_fee_schedule REDO preserves name and keeps alloc_requests digest aligned."""
    db_src = tmp_path / "fee_name_src.db"
    bkp_dir = tmp_path / "bkp_fee_name"
    req_id = "op-fee-named-redo"

    svc = await GatewayService.start(_make_cfg(db_src, bkp_dir), clock=_clock_at(10, 0, day=22), run_ticker=False)
    try:
        bkp = create_locked_backup(db_src, bkp_dir, tag="eod", now_us=_clock_at(10, 0, day=22).now_us())
        assert bkp.backup_path is not None and bkp.backup_id is not None
        orig = svc.create_fee_schedule_web(
            commission_ppm=180,
            min_commission_e4=50_000,
            stamp_duty_ppm=500,
            transfer_fee_ppm=10,
            name="恢复模板",
            request_id=req_id,
            actor="op",
        )
        assert orig["name"] == "恢复模板"
        restored = tmp_path / "fee_name_restored.db"
        restored.write_bytes(bkp.backup_path.read_bytes())
        bid = bkp.backup_id
    finally:
        await svc.stop(0.2)

    svc_r = await GatewayService.start(_make_cfg(restored, bkp_dir), clock=_clock_at(10, 5, day=22), run_ticker=False)
    try:
        res = svc_r.resolve_restore_item(f"OP:{req_id}", action="REDO", actor="op", batch_id=bid)
        assert res["state"] == "REDONE"
        assert res["result"]["fee_ver"] == orig["fee_ver"]
        assert res["result"]["name"] == "恢复模板"

        row = svc_r._app.db.conn.execute(
            "SELECT name FROM alloc_fee_schedules WHERE fee_ver = ?",
            (orig["fee_ver"],),
        ).fetchone()
        assert row is not None and str(row["name"]) == "恢复模板"
        assert svc_r.strategy_registry.generation.fee_schedules[orig["fee_ver"]].name == "恢复模板"

        # Client retry with the same request_id + name MUST replay cleanly (exact alloc_requests digest match!)
        replayed = svc_r.create_fee_schedule_web(
            commission_ppm=180,
            min_commission_e4=50_000,
            stamp_duty_ppm=500,
            transfer_fee_ppm=10,
            name="恢复模板",
            request_id=req_id,
            actor="op",
        )
        assert replayed == orig
    finally:
        await svc_r.stop(0.2)

