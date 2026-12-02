"""Advanced edge-case & concurrency tests (T-AGT-07/08/20/21/22, T-REC-17/18, T-QTE-05/06, tools)."""

from __future__ import annotations

from pathlib import Path
import socket
import sys
import threading
import time
import zipfile

import pytest

from qmt_agent import AgentRuntime
from qmt_agent.codec import decode_envelope
from qmt_agent.config import AgentConfig
from qmt_agent.constants import (
    E_SESSION_EXPIRED,
    JOURNAL_DISPATCHING,
    JOURNAL_DROPPED_STALE,
    JOURNAL_STALE,
    MSG_ORDER_UPDATE,
)
from qmt_agent.framing import TransportClosed
from qmt_agent.link import Conn
from qmt_agent.mock_backend import MockQmtBackend
from qmt_agent.sched import ThreadedDualPriorityScheduler
from qmt_agent.transport_tcp import SyncTcpTransport
from qmt_gateway.clock import FakeClock
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.broker_tag import make_tag
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.service import GatewayService
from tests.e2e.test_e2e_full import (
    TOK1,
    _assert_risk_zero_drift,
    _gw_cfg,
    _start_agent,
    _stop_agent_async,
    _wait_until,
)
from tools.package_agent import package_agent


def test_agt_07_08_21_22_fence_duplicate_waiters_hi_overflow_and_half_open() -> None:
    cfg = AgentConfig(
        {
            "agent_id": "edge-01",
            "provider": "htsc",
            "gateway_url": "tcp://127.0.0.1:7101",
            "auth_token": TOK1,
            "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
            "dispatch_mode": "direct",
            "subscribe_thread": "any",
            "gil_switch_interval_s": None,
            "hi_max_bytes": 2048,
            "io_timeout_s": 0.4,
        }
    )
    be = MockQmtBackend(accounts=cfg.accounts)
    rt = AgentRuntime(cfg, be)
    rt.dispatch_thread = threading.Thread(target=rt.dispatcher.run_dispatch_loop, daemon=True)
    rt.dispatch_thread.start()

    class _DummyTr:
        def __init__(self) -> None:
            self.closed_reasons: list[str] = []

        def close(self, reason: str) -> None:
            self.closed_reasons.append(reason)

    try:
        # T-AGT-07: Stale epoch request rejected in pre-register_ack window (sid=0) and recorded as STALE
        t0 = _DummyTr()
        s0 = ThreadedDualPriorityScheduler(hi_max_bytes=2048)
        c0 = Conn(1, t0, s0, 1 << 20)
        c0.sid = 0
        c0.live = False
        place_p = {
            "broker_account_id": "8880001",
            "account_type": "STOCK",
            "op_type": 23,
            "order_type": 1101,
            "symbol": "600000.SH",
            "pr_type": 11,
            "price": 10.0,
            "volume": 100,
            "strategy_name": "QGW",
            "broker_tag": "Q11Y700010P",
            "quick_trade": 2,
            "ttl_ms": 5000,
        }
        rt.dispatcher.submit(c0, {"id": 1, "sid": 99, "m": "place_order", "p": place_p})
        _, data = s0.pop_next(timeout_s=1.0)
        ev, _ = decode_envelope(data[1])
        assert ev["e"]["code"] == E_SESSION_EXPIRED
        assert len(be.passorder_calls) == 0
        _, snap = rt.dispatcher.journal.snapshot_keys(["Q11Y700010P"])
        assert snap["Q11Y700010P"]["state"] == JOURNAL_STALE
        s0.close()

        # Queued item dropped on disconnect -> DROPPED_STALE
        t1 = _DummyTr()
        s1 = ThreadedDualPriorityScheduler(hi_max_bytes=1 << 20)
        c1 = Conn(2, t1, s1, 1 << 20)
        c1.sid = 5
        c1.live = True
        with rt.link.emit_lock:
            rt.link.current = c1
        with rt.dispatcher.api_lock:
            rt.dispatcher.submit(
                c1, {"id": 2, "sid": 5, "m": "place_order", "p": dict(place_p, broker_tag="Q11Y700011Q")}
            )
            rt.dispatcher.on_conn_lost(2)
        _, snap2 = rt.dispatcher.journal.snapshot_keys(["Q11Y700011Q"])
        assert snap2["Q11Y700011Q"]["state"] == JOURNAL_DROPPED_STALE
        assert len(be.passorder_calls) == 0

        # T-AGT-08: Duplicate broker_tag while passorder hangs -> 1 passorder, reader non-blocking, all waiters get resp
        be.passorder_hang(0.8)
        dup_p = dict(place_p, broker_tag="Q11Y700012R")
        rt.dispatcher.submit(c1, {"id": 10, "sid": 5, "m": "place_order", "p": dup_p})
        disp_deadline = time.perf_counter() + 2.0
        while time.perf_counter() < disp_deadline:
            _, snap_d = rt.dispatcher.journal.snapshot_keys(["Q11Y700012R"])
            if snap_d.get("Q11Y700012R", {}).get("state") == JOURNAL_DISPATCHING:
                break
            time.sleep(0.005)
        t_sub = time.perf_counter()
        rt.dispatcher.submit(c1, {"id": 11, "sid": 5, "m": "place_order", "p": dup_p})
        assert (time.perf_counter() - t_sub) < 0.25  # Reader thread did NOT block!
        # Inline sys.ping works while passorder is hung!
        rt.dispatcher.submit(c1, {"id": 12, "sid": 5, "m": "sys.ping", "p": {}})

        got_ids: set[int] = set()
        deadline = time.perf_counter() + 5.0
        while not {10, 11, 12}.issubset(got_ids) and time.perf_counter() < deadline:
            k, d = s1.pop_next(timeout_s=0.5)
            if k == "hi" and d[0] == "bytes":
                e_resp, _ = decode_envelope(d[1])
                got_ids.add(e_resp["id"])
        assert {10, 11, 12}.issubset(got_ids)
        assert len(be.passorder_calls) == 1
        s1.close()

        # T-AGT-21: HI overflow inside emit_reliable disconnects OUTSIDE emit_lock (zero deadlock!)
        t2 = _DummyTr()
        s2 = ThreadedDualPriorityScheduler(hi_max_bytes=2048)
        c2 = Conn(3, t2, s2, 1 << 20)
        c2.sid = 6
        c2.live = True
        with rt.link.emit_lock:
            rt.link.current = c2
        for i in range(5):
            rt.link.emit_reliable(MSG_ORDER_UPDATE, {"i": i})
        assert "hi_overflow" in t2.closed_reasons
        s2.close()

        # T-AGT-22: SyncTcpTransport shutdown(SHUT_RDWR) wakes blocked recv_frame promptly
        srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        acc_sock = None
        cli_t = None
        try:
            if sys.platform != "win32":
                srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv_sock.bind(("127.0.0.1", 0))
            srv_sock.listen(1)
            port = srv_sock.getsockname()[1]
            cli_t = SyncTcpTransport("127.0.0.1", port, max_frame_bytes=65536, io_timeout_s=3.0)
            cli_t.connect(2.0)
            acc_sock, _ = srv_sock.accept()
            err_box: list[BaseException] = []

            def _blk_recv() -> None:
                assert cli_t is not None
                try:
                    cli_t.recv_frame()
                except BaseException as exc:
                    err_box.append(exc)

            th = threading.Thread(target=_blk_recv, daemon=True)
            th.start()
            time.sleep(0.05)
            t_close = time.perf_counter()
            cli_t.close("half_open_abort")
            th.join(3.0)
            assert not th.is_alive() and (time.perf_counter() - t_close) < 1.5
            assert len(err_box) == 1 and isinstance(err_box[0], TransportClosed)
        finally:
            if cli_t is not None:
                cli_t.close("cleanup")
            if acc_sock is not None:
                acc_sock.close()
            srv_sock.close()
    finally:
        rt.dispatcher.stop()
        if rt.dispatch_thread is not None:
            rt.dispatch_thread.join(2.0)
        be.stop()


@pytest.mark.e2e
async def test_rec_17_18_and_qte_05_06_grace_persistence_whole_market_and_diffsync(tmp_path: Path) -> None:
    clock = FakeClock()
    db_path = tmp_path / "rec18.db"
    svc = await GatewayService.start(
        _gw_cfg(db_path, grace_ms=1000, requery_ms=200, confirm_queries=2, hb_timeout_ms=600000),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("r18")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
    be.set_auto_match(False)
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)

        # T-QTE-06: Agent reconnect diff-sync removes zombie sub & re-subscribes desired sub
        await svc.subscribe_quotes(ctx, ["600000.SH"])
        assert "600000.SH" in rt.quote_subs
        # Inject a zombie sub directly on Agent that Gateway does NOT want
        rt.quote_subs["000002.SZ"] = be.subscribe_quote("000002.SZ", "tick", lambda _d: None)
        # Reconnect agent -> sync_after_ready unsubscribes 000002.SZ & keeps 600000.SH!
        prev_epoch = svc._app.agents.current_link("htsc-01").link_epoch  # type: ignore[union-attr]
        be.disconnect_link()
        await _wait_until(
            lambda: (
                svc._app.agents.current_link("htsc-01") is not None
                and svc._app.agents.current_link("htsc-01").link_epoch > prev_epoch  # type: ignore[union-attr]
                and svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY
            ),
        )
        await _wait_until(lambda: "000002.SZ" not in rt.quote_subs and "600000.SH" in rt.quote_subs)

        # T-REC-18: GRACE persisted across Gateway restart AND Agent restart (instance_gen comparison!)
        pred_tag = make_tag("Q", "1", clock.trading_date(), 1)
        be.lose_after_passorder(pred_tag)
        r = await svc.place_order(
            ctx,
            PlaceOrderCmd("s1", "cid-g18", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
        )
        await _wait_until(
            lambda: svc._app.oms.get_or_load(r.order.order_uid).state is OrderState.SUBMITTED  # type: ignore[union-attr]
        )
        await svc.reconcile(ctx, "htsc_stock_01")
        o_g = svc._app.oms.get_or_load(r.order.order_uid)
        assert o_g is not None and o_g.recon_flag == "GRACE" and o_g.grace_enter_gen == 1

        # Restart BOTH Gateway and Agent (new instance_id -> instance_gen becomes 2, aseq resets to 0!)
        await _stop_agent_async(rt, be)
        await svc.stop()

        clock.advance(2.0)  # Past grace_deadline_us
        svc2 = await GatewayService.start(
            _gw_cfg(db_path, grace_ms=1000, requery_ms=200, confirm_queries=2, hb_timeout_ms=600000),
            clock=clock,
            auth_fail_delay_range=(0.0, 0.01),
        )
        rt2, be2 = _start_agent(svc2.bound_addresses[0], dispatch_mode="direct")
        try:
            await _wait_until(lambda: svc2._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
            # T1 recon on restart counted miss #1 (with instance_gen=2 > grace_enter_gen=1)
            # One more grace query -> miss #2 -> transitions cleanly to UNKNOWN!
            await svc2._app.reconciler.reconcile(svc2._app.router.get("htsc_stock_01"), "grace")
            o_unk = await svc2.get_order(ctx, r.order.order_uid)
            assert o_unk.state is OrderState.UNKNOWN

            # Resolve via resolve_order(action="reject")
            resolved = await svc2.resolve_order(ctx, r.order.order_uid, "reject", "verified absent at desk")
            assert resolved.state is OrderState.REJECTED and resolved.recon_flag == "MANUAL"
            _assert_risk_zero_drift(svc2)
        finally:
            await _stop_agent_async(rt2, be2)
            await svc2.stop()
    finally:
        await _stop_agent_async(rt, be)
        if svc._app._running:
            await svc.stop()


@pytest.mark.e2e
async def test_qte_05_whole_market_static_mode(tmp_path: Path) -> None:
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / "whole.db", sub_mode="whole_market"),
        auth_fail_delay_range=(0.0, 0.01),
    )
    ctx = CallerContext.internal("wm")
    rt, be = _start_agent(svc.bound_addresses[0], dispatch_mode="direct")
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        await _wait_until(lambda: rt.whole_quote_sub_id is not None)
        await svc.subscribe_quotes(ctx, ["600000.SH"])

        be.push_whole_ticks(
            {
                "600000.SH": {
                    "time": 500,
                    "lastPrice": 11.11,
                    "bidPrice": [11.10],
                    "bidVol": [50],
                    "askPrice": [11.11],
                    "askVol": [50],
                },
                "600001.SH": {
                    "time": 500,
                    "lastPrice": 9.99,
                    "bidPrice": [9.98],
                    "bidVol": [50],
                    "askPrice": [9.99],
                    "askVol": [50],
                },
            }
        )
        await _wait_until(lambda: svc._app.quotes.get_cached_quote("600000.SH") is not None)
        # Filtered symbol 600001.SH should NOT enter LVC
        assert svc._app.quotes.get_cached_quote("600001.SH") is None
        assert svc._app.quotes.get_cached_quote("600000.SH").last_e4 == 111_100  # type: ignore[union-attr]
        _assert_risk_zero_drift(svc)
    finally:
        await _stop_agent_async(rt, be)
        await svc.stop()


def test_tools_package_agent(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent.parent
    out_zip = tmp_path / "qmt_agent.zip"
    package_agent(repo_root, out_zip)
    assert out_zip.exists()
    with zipfile.ZipFile(out_zip, "r") as zf:
        names = set(zf.namelist())
    assert "qmt_agent/__init__.py" in names
    assert "qmt_agent/transport_zmq.py" in names
    assert "agent.example.json" in names
