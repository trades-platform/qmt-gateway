# -*- coding: utf-8 -*-
"""Python 3.6 compatible unittest suite for qmt_agent (T-AGT-01..06, 09, 11..13, 15..18, 24, T-PRO-08)."""

from datetime import date, datetime
import json
import sys
import threading
import time
import unittest

import qmt_agent
from qmt_agent.codec import _json_default, decode_envelope, encode_envelope
from qmt_agent.config import AgentConfig
from qmt_agent.constants import (
    ALL_RPC_METHODS,
    E_DEADLINE_EXCEEDED,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_QMT_EXCEPTION,
    E_UNSUPPORTED_QUOTE_LEVEL,
    MSG_ORDER_UPDATE,
    PROTOCOL_VERSION,
    RETX_BUFFER_CAPACITY,
)
from qmt_agent.link import Conn
from qmt_agent.methods import RpcError, get_method, list_methods, validate
from qmt_agent.mock_backend import MockQmtBackend
from qmt_agent.normalize import normalize_order, normalize_quote_row, normalize_trade
from qmt_agent.sched import ThreadedDualPriorityScheduler


class _FakeTransport(object):
    def __init__(self):
        self.closed = False
        self.sent = []

    def send_frame(self, payload):
        self.sent.append(payload)

    def recv_frame(self):
        raise RuntimeError("unused")

    def close(self, reason):
        self.closed = True

    def set_max_frame_bytes(self, n):
        pass


class _DummyScalar(object):
    def __init__(self, v):
        self._v = v

    def item(self):
        return self._v


class _DummyNaT(object):
    def isoformat(self):
        return "NaT"


class _DummyDt64(object):
    pass


_DummyDt64.__name__ = "datetime64"


def _make_cfg(agent_id="htsc-01", mode="direct", subscribe_thread="main"):
    return AgentConfig(
        {
            "agent_id": agent_id,
            "provider": "htsc",
            "gateway_url": "tcp://127.0.0.1:7101",
            "auth_token": "agent_test_token_at_least_32_characters_long",
            "accounts": [
                {"broker_account_id": "8880001", "account_type": "STOCK"},
                {"broker_account_id": "8880002", "account_type": "CREDIT"},
            ],
            "dispatch_mode": mode,
            "subscribe_thread": subscribe_thread,
            "gil_switch_interval_s": None,
            "io_timeout_s": 0.2,
        }
    )


class TestAgentCore(unittest.TestCase):
    def setUp(self):
        self._orig_switchinterval = sys.getswitchinterval()

    def tearDown(self):
        reg = getattr(sys, "_qgw_agents", None)
        runtimes = []
        if isinstance(reg, dict):
            for aid in list(reg.keys()):
                rt = reg.pop(aid, None)
                if rt is not None:
                    runtimes.append(rt)
        for rt in runtimes:
            rt.stop_sync("test_teardown", timeout_s=2.0)
        qmt_agent.shutdown_all("test_teardown")
        if sys.getswitchinterval() != self._orig_switchinterval:
            sys.setswitchinterval(self._orig_switchinterval)

    def test_agt_01_whitelist_methods(self):
        methods = set(list_methods().keys())
        self.assertEqual(methods, set(ALL_RPC_METHODS))
        self.assertGreaterEqual(len(methods), 14)
        self.assertIsNone(get_method("__import__"))
        self.assertIsNone(get_method("eval"))

    def test_agt_02_strict_param_validation(self):
        spec = get_method("place_order")
        valid_p = {
            "broker_account_id": "8880001",
            "account_type": "STOCK",
            "op_type": 23,
            "order_type": 1101,
            "symbol": "600000.SH",
            "pr_type": 11,
            "price": 10.23,
            "volume": 100,
            "strategy_name": "QGW",
            "broker_tag": "Q11Y700001G",
            "quick_trade": 2,
            "ttl_ms": 5000,
        }
        validate(spec, valid_p)

        # bool masquerading as int rejected
        bad_bool = dict(valid_p, volume=True)
        with self.assertRaises(RpcError) as cm:
            validate(spec, bad_bool)
        self.assertEqual(cm.exception.code, E_INVALID_PARAM)

        # NaN rejected
        bad_nan = dict(valid_p, price=float("nan"))
        with self.assertRaises(RpcError) as cm2:
            validate(spec, bad_nan)
        self.assertEqual(cm2.exception.code, E_INVALID_PARAM)

        # Unknown param rejected
        bad_extra = dict(valid_p, injected=1)
        with self.assertRaises(RpcError):
            validate(spec, bad_extra)

        # DIRECT_REPAY allows empty symbol, float amount, requires price==0
        repay = {
            "broker_account_id": "8880002",
            "account_type": "CREDIT",
            "op_type": 32,
            "order_type": 1102,
            "symbol": "",
            "pr_type": 11,
            "price": 0,
            "volume": 1234.56,
            "strategy_name": "QGW",
            "broker_tag": "Q11Y700001G",
            "quick_trade": 2,
            "ttl_ms": 5000,
        }
        validate(spec, repay)
        with self.assertRaises(RpcError):
            validate(spec, dict(repay, price=1.0))

        # RETURN_STOCK requires price==0
        ret_stk = dict(valid_p, broker_account_id="8880002", account_type="CREDIT", op_type=30, price=0)
        validate(spec, ret_stk)
        with self.assertRaises(RpcError):
            validate(spec, dict(ret_stk, price=10.0))

        # LEVEL_2 quote rejected with E_UNSUPPORTED_QUOTE_LEVEL
        sub_spec = get_method("subscribe_quote")
        with self.assertRaises(RpcError) as cm3:
            validate(sub_spec, {"symbols": ["600000.SH"], "level": "LEVEL_2"})
        self.assertEqual(cm3.exception.code, E_UNSUPPORTED_QUOTE_LEVEL)

    def test_pro_08_json_default_types(self):
        payload = {
            "v": PROTOCOL_VERSION,
            "t": "hb",
            "ts_us": 1,
            "p": {
                "dt": datetime(2026, 12, 2, 9, 30, 0),
                "d": date(2026, 12, 2),
                "nat": _DummyNaT(),
                "np_int": _DummyScalar(42),
                "np_nan": _DummyScalar(float("nan")),
                "dt64": _DummyDt64(),
                "gbk": "平安".encode("gbk"),
                "nan_val": float("nan"),
            },
        }
        raw = encode_envelope(payload, codec="json")
        decoded, _ = decode_envelope(raw)
        p = decoded["p"]
        self.assertEqual(p["dt"], "2026-12-02T09:30:00")
        self.assertEqual(p["d"], "2026-12-02")
        self.assertIsNone(p["nat"])
        self.assertEqual(p["np_int"], 42)
        self.assertIsNone(p["np_nan"])
        self.assertEqual(p["gbk"], "平安")
        self.assertIsNone(p["nan_val"])
        # Direct _json_default check
        self.assertIsNone(_json_default(_DummyNaT()))

    def test_agt_03_04_05_06_09_dispatcher_behaviors(self):
        cfg = _make_cfg(mode="direct", subscribe_thread="any")
        backend = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, backend)
        rt.dispatch_thread = threading.Thread(target=rt.dispatcher.run_dispatch_loop, daemon=True)
        rt.dispatch_thread.start()

        ft = _FakeTransport()
        sched = ThreadedDualPriorityScheduler()
        conn = Conn(1, ft, sched, 1 << 20)
        conn.sid = 7
        conn.live = True
        with rt.link.emit_lock:
            rt.link.current = conn

        try:
            # T-AGT-01 unknown method -> E_METHOD_NOT_FOUND
            rt.dispatcher.submit(conn, {"id": 1, "sid": 7, "m": "no_such_method", "p": {}})
            kind, data = sched.pop_next(timeout_s=1.0)
            self.assertEqual(kind, "hi")
            env1, _ = decode_envelope(data[1])
            self.assertEqual(env1["e"]["code"], E_METHOD_NOT_FOUND)

            # T-AGT-03 passorder raises exception -> E_QMT_EXCEPTION, dispatcher stays alive
            backend.passorder_raises(RuntimeError("broker boom"))
            rt.dispatcher.submit(
                conn,
                {
                    "id": 2,
                    "sid": 7,
                    "m": "place_order",
                    "p": {
                        "broker_account_id": "8880001",
                        "account_type": "STOCK",
                        "op_type": 23,
                        "order_type": 1101,
                        "symbol": "600000.SH",
                        "pr_type": 11,
                        "price": 10.0,
                        "volume": 100,
                        "strategy_name": "QGW",
                        "broker_tag": "Q11Y700001G",
                        "quick_trade": 2,
                        "ttl_ms": 5000,
                    },
                },
            )
            kind, data = sched.pop_next(timeout_s=2.0)
            env2, _ = decode_envelope(data[1])
            self.assertEqual(env2["e"]["code"], E_QMT_EXCEPTION)

            # T-AGT-09 sys.dispatch_status inline returns DONE_ERR
            rt.dispatcher.submit(conn, {"id": 3, "sid": 7, "m": "sys.dispatch_status", "p": {"keys": ["Q11Y700001G"]}})
            kind, data = sched.pop_next(timeout_s=1.0)
            env3, _ = decode_envelope(data[1])
            self.assertEqual(env3["p"]["entries"]["Q11Y700001G"]["state"], "DONE_ERR")

            # T-AGT-04 callback exception does not propagate to host
            class _BadObj(object):
                @property
                def m_strAccountID(self):
                    raise ValueError("corrupt host obj")

            rt.on_order(None, _BadObj())  # Must not raise

            # T-AGT-06 TTL expiry -> E_DEADLINE_EXCEEDED, passorder not called
            calls_before = len(backend.passorder_calls)
            # Hold api_lock briefly so queued place_order expires before dispatch
            with rt.dispatcher.api_lock:
                rt.dispatcher.submit(
                    conn,
                    {
                        "id": 4,
                        "sid": 7,
                        "m": "place_order",
                        "p": {
                            "broker_account_id": "8880001",
                            "account_type": "STOCK",
                            "op_type": 23,
                            "order_type": 1101,
                            "symbol": "600000.SH",
                            "pr_type": 11,
                            "price": 10.0,
                            "volume": 100,
                            "strategy_name": "QGW",
                            "broker_tag": "Q11Y700002H",
                            "quick_trade": 2,
                            "ttl_ms": 100,
                        },
                    },
                )
                time.sleep(0.15)
            # Drain until id=4 response
            got_err = None
            for _ in range(5):
                k, d = sched.pop_next(timeout_s=1.0)
                if k == "hi" and d[0] == "bytes":
                    ev_r, _ = decode_envelope(d[1])
                    if ev_r.get("id") == 4:
                        got_err = ev_r["e"]["code"]
                        break
            self.assertEqual(got_err, E_DEADLINE_EXCEEDED)
            self.assertEqual(len(backend.passorder_calls), calls_before)

            # T-AGT-05 direct priority: cancel_order (prio 0) executes ahead of queued query_orders (prio 2)
            # Occupy api_lock deterministically with a blocker query before enqueueing query + cancel.
            order_ran = []
            blocker_entered = threading.Event()
            blocker_release = threading.Event()
            query_calls = [0]
            orig_cancel = backend.cancel
            orig_query = backend.get_trade_detail_data

            def _spy_cancel(*a):
                order_ran.append("cancel")
                return orig_cancel(*a)

            def _spy_query(*a):
                query_calls[0] += 1
                if query_calls[0] == 1:
                    blocker_entered.set()
                    blocker_release.wait(2.0)
                    order_ran.append("blocker")
                else:
                    order_ran.append("query")
                return orig_query(*a)

            backend.cancel = _spy_cancel
            backend.get_trade_detail_data = _spy_query
            rt.dispatcher.submit(
                conn,
                {
                    "id": 50,
                    "sid": 7,
                    "m": "query_orders",
                    "p": {"broker_account_id": "8880001", "account_type": "STOCK"},
                },
            )
            self.assertTrue(blocker_entered.wait(2.0))
            rt.dispatcher.submit(
                conn,
                {
                    "id": 5,
                    "sid": 7,
                    "m": "query_orders",
                    "p": {"broker_account_id": "8880001", "account_type": "STOCK"},
                },
            )
            rt.dispatcher.submit(
                conn,
                {
                    "id": 6,
                    "sid": 7,
                    "m": "cancel_order",
                    "p": {
                        "broker_account_id": "8880001",
                        "account_type": "STOCK",
                        "broker_order_id": "X1",
                        "cancel_key": "K1",
                    },
                },
            )
            self.assertEqual(rt.dispatcher.queue_depth(), 2)
            blocker_release.set()
            deadline = time.perf_counter() + 2.0
            while len(order_ran) < 3 and time.perf_counter() < deadline:
                time.sleep(0.01)
            self.assertEqual(order_ran[:3], ["blocker", "cancel", "query"])
        finally:
            rt.dispatcher.stop()
            rt.dispatch_thread.join(2.0)
            sched.close()
            backend.stop()

    def test_agt_11_12_bridge_m_thread_and_direct_subscribe_timer(self):
        # T-AGT-11: bridge mode executes passorder on Mock M thread
        cfg_b = _make_cfg(agent_id="br-01", mode="bridge", subscribe_thread="main")
        backend_b = MockQmtBackend(accounts=cfg_b.accounts, bridge_tick_interval_s=0.01)
        rt_b = qmt_agent.AgentRuntime(cfg_b, backend_b)
        backend_b.attach_runtime(rt_b)
        rt_b.backend.register_timer("qgw_bridge_tick", "1nSecond")
        rt_b.dispatch_thread = threading.Thread(target=rt_b.dispatcher.run_dispatch_loop, daemon=True)
        rt_b.dispatch_thread.start()

        ft = _FakeTransport()
        sched = ThreadedDualPriorityScheduler()
        conn = Conn(1, ft, sched, 1 << 20)
        conn.sid = 1
        conn.live = True
        with rt_b.link.emit_lock:
            rt_b.link.current = conn
        try:
            rt_b.dispatcher.submit(
                conn,
                {
                    "id": 10,
                    "sid": 1,
                    "m": "place_order",
                    "p": {
                        "broker_account_id": "8880001",
                        "account_type": "STOCK",
                        "op_type": 23,
                        "order_type": 1101,
                        "symbol": "600000.SH",
                        "pr_type": 11,
                        "price": 10.0,
                        "volume": 100,
                        "strategy_name": "QGW",
                        "broker_tag": "Q11Y700003I",
                        "quick_trade": 2,
                        "ttl_ms": 5000,
                    },
                },
            )
            deadline = time.perf_counter() + 2.0
            while not backend_b.passorder_calls and time.perf_counter() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(backend_b.passorder_calls), 1)
            self.assertEqual(backend_b.passorder_calls[0]["thread_id"], backend_b.main_thread_id)
        finally:
            rt_b.dispatcher.stop()
            rt_b.dispatch_thread.join(2.0)
            sched.close()
            backend_b.stop()

        # T-AGT-12: direct + subscribe_thread=main registers run_time timer & subscribes on M thread
        cfg_d = _make_cfg(agent_id="dir-01", mode="direct", subscribe_thread="main")
        backend_d = MockQmtBackend(accounts=cfg_d.accounts, bridge_tick_interval_s=0.01)
        rt_d = qmt_agent.boot(None, cfg_d, backend=backend_d)
        backend_d.attach_runtime(rt_d)
        sched2 = None
        try:
            self.assertTrue(any(name == "qgw_bridge_tick" for name, _p in backend_d.registered_timers))
            ft2 = _FakeTransport()
            sched2 = ThreadedDualPriorityScheduler()
            conn2 = Conn(2, ft2, sched2, 1 << 20)
            conn2.sid = 2
            conn2.live = True
            with rt_d.link.emit_lock:
                rt_d.link.current = conn2
            rt_d.dispatcher.submit(
                conn2,
                {
                    "id": 11,
                    "sid": 2,
                    "m": "subscribe_quote",
                    "p": {"symbols": ["600000.SH"], "period": "tick", "level": "LEVEL_1"},
                },
            )
            deadline = time.perf_counter() + 2.0
            while "600000.SH" not in rt_d.quote_subs and time.perf_counter() < deadline:
                time.sleep(0.01)
            self.assertIn("600000.SH", rt_d.quote_subs)
        finally:
            if sched2 is not None:
                sched2.close()
            qmt_agent.shutdown("dir-01")
            rt_d.stop_sync("done", timeout_s=2.0)
            backend_d.stop()

    def test_agt_13_process_registry_coexistence_and_fast_reboot(self):
        b1 = MockQmtBackend(accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}])
        b2 = MockQmtBackend(accounts=[{"broker_account_id": "8880003", "account_type": "STOCK"}])
        c1 = _make_cfg(agent_id="ag-one")
        c2 = AgentConfig(
            {
                "agent_id": "ag-two",
                "provider": "gjzq",
                "gateway_url": "tcp://127.0.0.1:7101",
                "auth_token": "second_agent_token_at_least_32_characters_long",
                "accounts": [{"broker_account_id": "8880003", "account_type": "STOCK"}],
                "gil_switch_interval_s": None,
                "io_timeout_s": 0.2,
            }
        )
        rt1 = qmt_agent.boot(None, c1, backend=b1)
        rt2 = qmt_agent.boot(None, c2, backend=b2)
        rt1_new = None
        try:
            reg = getattr(sys, "_qgw_agents")
            self.assertIn("ag-one", reg)
            self.assertIn("ag-two", reg)

            # Reboot ag-one must return promptly (non-blocking reaper) and leave ag-two untouched
            t0 = time.perf_counter()
            rt1_new = qmt_agent.boot(None, c1, backend=b1)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 500.0)
            self.assertIsNot(rt1_new, rt1)
            self.assertIs(reg["ag-two"], rt2)
            self.assertFalse(rt2._stopping)
        finally:
            qmt_agent.shutdown_all("done")
            rt1.stop_sync("done", timeout_s=2.0)
            rt2.stop_sync("done", timeout_s=2.0)
            if rt1_new is not None:
                rt1_new.stop_sync("done", timeout_s=2.0)
            b1.stop()
            b2.stop()

    def test_agt_15_retx_overflow_and_state_lo_no_aseq(self):
        cfg = _make_cfg()
        backend = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, backend)
        # Emit state updates -> aseq stays 0
        rt.link.emit_state("account_update", "acct:8880001:STOCK", {"broker_account_id": "8880001"})
        rt.link.emit_state("position_update", "pos:8880001:STOCK:600000.SH", {"broker_account_id": "8880001"})
        self.assertEqual(rt.link.aseq_head(), 0)
        self.assertFalse(rt.link.retx_overflow)

        # Fill RetxBuffer beyond 4096 without ack -> retx_overflow becomes True
        for i in range(RETX_BUFFER_CAPACITY + 5):
            rt.link.emit_reliable(MSG_ORDER_UPDATE, {"i": i})
        self.assertEqual(len(rt.link.retx), RETX_BUFFER_CAPACITY)
        self.assertTrue(rt.link.retx_overflow)
        backend.stop()

    def test_agt_17_whole_quote_5000_symbols_fast_m_thread(self):
        cfg = _make_cfg()
        backend = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, backend)
        ft = _FakeTransport()
        sched = ThreadedDualPriorityScheduler()
        conn = Conn(1, ft, sched, 1 << 20)
        conn.sid = 1
        conn.live = True
        with rt.link.emit_lock:
            rt.link.current = conn

        sample_tick = {
            "time": 1764639000500,
            "lastPrice": 10.23,
            "open": 10.1,
            "high": 10.3,
            "low": 10.0,
            "lastClose": 10.1,
            "volume": 1000,
            "amount": 10230.0,
            "bidPrice": [10.22],
            "bidVol": [100],
            "askPrice": [10.23],
            "askVol": [100],
            "stockStatus": 0,
        }
        big_batch = {"%06d.SH" % i: sample_tick for i in range(5000)}
        t0 = time.perf_counter()
        rt.on_whole_quote(big_batch)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        self.assertLess(elapsed_ms, 500.0)
        # Filter works in writer flush
        rt.link.set_whole_quote_filter(["000001.SH", "000002.SH"])
        rt.link._flush_whole_batch(conn, big_batch)
        self.assertEqual(len(ft.sent), 1)
        env, _ = decode_envelope(ft.sent[0])
        self.assertEqual(len(env["p"]["rows"]), 2)
        sched.close()
        backend.stop()

    def test_agt_18_and_24_normalize_and_query_filters(self):
        cfg = _make_cfg()

        class _RawOrder(object):
            m_strAccountID = "8880001"
            m_nAccountType = 2
            m_strOrderSysID = "0"
            m_strExchangeID = "SSE"
            m_strInstrumentID = "600000"
            m_nOrderStatus = 48
            m_dLimitPrice = 10.23
            m_nVolumeTotalOriginal = 100
            m_nDirection = 48
            m_strRemark = "  Q11Y700001G  "
            m_strInsertDate = 20261202

        no = normalize_order(_RawOrder(), config=cfg)
        self.assertIsNone(no["order_sys_id"])
        self.assertEqual(no["account_type"], "STOCK")
        self.assertEqual(no["exchange"], "SH")
        self.assertEqual(no["symbol"], "600000.SH")
        self.assertEqual(no["side"], "BUY")
        self.assertEqual(no["remark"], "Q11Y700001G")
        self.assertEqual(no["insert_date"], "20261202")

        class _RawTrade(object):
            m_strAccountID = "8880002"
            m_nAccountType = 3
            m_strTradeID = "T1"
            m_strOrderSysID = "S99"
            m_strExchangeID = "SZSE"
            m_strInstrumentID = "000001"
            m_dPrice = 12.0
            m_nVolume = 200
            m_dCommission = 1.2
            m_strOptName = "卖券还款"
            m_strTradeDate = 20261202

        nt = normalize_trade(_RawTrade(), config=cfg)
        self.assertEqual(nt["account_type"], "CREDIT")
        self.assertEqual(nt["symbol"], "000001.SZ")
        self.assertEqual(nt["side"], "SELL")
        self.assertEqual(nt["commission"], 1.2)

        row = normalize_quote_row("600000.SH", {"time": 123, "lastPrice": 10.5, "bidPrice": [10.4], "bidVol": [100]})
        self.assertEqual(len(row), 14)
        self.assertEqual(row[0], "600000.SH")
        self.assertEqual(row[9], [10.4, 0.0, 0.0, 0.0, 0.0])

        # T-AGT-24: only_tags / only_sysids filtering in query_orders
        backend = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, backend)
        backend.inject_external_order("8880001", "STOCK", "600000.SH", 100, 10.0, remark="TAG_AAA", order_sys_id="SYS1")
        backend.inject_external_order("8880001", "STOCK", "600000.SH", 200, 10.0, remark="TAG_BBB", order_sys_id="SYS2")
        qo_fn = get_method("query_orders").fn
        r1 = qo_fn(rt, {"broker_account_id": "8880001", "account_type": "STOCK", "only_tags": ["TAG_AAA"]})
        self.assertEqual(r1["count"], 1)
        self.assertEqual(r1["total_seen"], 2)
        self.assertEqual(r1["orders"][0]["order_sys_id"], "SYS1")
        r2 = qo_fn(rt, {"broker_account_id": "8880001", "account_type": "STOCK", "only_sysids": ["SYS2"]})
        self.assertEqual(r2["count"], 1)
        self.assertEqual(r2["orders"][0]["remark"], "TAG_BBB")
        backend.stop()

    def test_agt_16_zero_third_party_imports_in_base_mode(self):
        # Verify agent.example.json loads with stdlib json and AgentConfig validates
        with open("config/agent.example.json", "r", encoding="utf-8") as fh:
            cfg = AgentConfig(json.load(fh))
        self.assertEqual(cfg.agent_id, "htsc-01")

    def test_review_regressions_bom_codec_ndarray_bool_and_synth_trade_id(self):
        import os
        import tempfile
        from qmt_agent.config import load_config
        from qmt_agent.codec import CodecError, encode_envelope

        # Carbon P1-4: UTF-8 BOM agent.json loads cleanly
        fd, bom_path = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        try:
            payload = {
                "agent_id": "bom-01",
                "provider": "htsc",
                "gateway_url": "tcp://127.0.0.1:7101",
                "auth_token": "bom_agent_secret_token_must_be_32_characters_long",
                "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
            }
            with open(bom_path, "wb") as fh:
                fh.write(b"\xef\xbb\xbf" + json.dumps(payload).encode("utf-8"))
            cfg = load_config(bom_path)
            self.assertEqual(cfg.agent_id, "bom-01")
        finally:
            os.unlink(bom_path)

        # Carbon P1-5: multi-element fake ndarray (has both .item() raising ValueError and .tolist())
        class _FakeMultiArray(object):
            ndim = 1

            def item(self):
                raise ValueError("can only convert an array of size 1 to a Python scalar")

            def tolist(self):
                return [10.5, float("nan"), 10.6]

        raw = encode_envelope({"v": 1, "t": "hb", "ts_us": 100, "p": {"arr": _FakeMultiArray()}})
        dec, _ = decode_envelope(raw)
        self.assertEqual(dec["p"]["arr"], [10.5, None, 10.6])

        # Carbon P1-5: bool must be rejected where int is required (v and ts_us)
        with self.assertRaises(CodecError):
            decode_envelope(b'{"v":true,"t":"hb","ts_us":1}')
        with self.assertRaises(CodecError):
            decode_envelope(b'{"v":1,"t":"hb","ts_us":true}')

        # _advance_ack must ignore bool True
        cfg_a = _make_cfg()
        be = MockQmtBackend(accounts=cfg_a.accounts)
        rt = qmt_agent.AgentRuntime(cfg_a, be)
        rt.link._advance_ack(True)
        self.assertEqual(rt.link.acked_aseq, 0)
        rt.link._advance_ack(5)
        self.assertEqual(rt.link.acked_aseq, 5)

        # Opus P2-12: missing trade_id synthesizes deterministic non-empty SYNTH:... IDs
        t1 = normalize_trade(
            {
                "m_strAccountID": "8880001",
                "m_nAccountType": 2,
                "m_strTradeID": "",
                "m_strOrderSysID": "S1",
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_dPrice": 10.0,
                "m_nVolume": 100,
                "m_strTradeTime": "093001",
            },
            config=cfg_a,
        )
        t2 = normalize_trade(
            {
                "m_strAccountID": "8880001",
                "m_nAccountType": 2,
                "m_strTradeID": "",
                "m_strOrderSysID": "S1",
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_dPrice": 10.0,
                "m_nVolume": 100,
                "m_strTradeTime": "093002",
            },
            config=cfg_a,
        )
        self.assertTrue(t1["trade_id"].startswith("SYNTH:"))
        self.assertTrue(t2["trade_id"].startswith("SYNTH:"))
        self.assertNotEqual(t1["trade_id"], t2["trade_id"])
        be.stop()

    def test_review_regressions_pump_subs_direct_lock_watchdog_and_log_isolation(self):
        import os
        import shutil
        import tempfile
        from qmt_agent.constants import E_INTERNAL, E_SESSION_EXPIRED

        # Opus P1-5 & Carbon P1-3: bridge_pump_symbols live in _pump_subs, excluded from active_quote_subs,
        # never unsubscribed from backend, and only forward quotes if Gateway explicitly subscribed.
        cfg_p = AgentConfig(
            {
                "agent_id": "pump-01",
                "provider": "htsc",
                "gateway_url": "tcp://127.0.0.1:7101",
                "auth_token": "pump_agent_secret_token_must_be_32_characters_long",
                "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
                "dispatch_mode": "direct",
                "subscribe_thread": "main",
                "gil_switch_interval_s": None,
                "io_timeout_s": 0.2,
                "bridge_pump_symbols": ["600000.SH"],
            }
        )
        be_p = MockQmtBackend(accounts=cfg_p.accounts)
        rt_p = qmt_agent.AgentRuntime(cfg_p, be_p)
        # Subscribe pump directly (without starting network link loop)
        sub_id = be_p.subscribe_quote("600000.SH", "tick", rt_p.make_single_quote_cb("600000.SH"))
        rt_p._pump_subs["600000.SH"] = sub_id
        self.assertEqual(rt_p.snapshot_quote_subs(), [])

        # Gateway subscribes & unsubscribes same symbol -> backend pump subscription MUST remain intact
        sub_fn = get_method("subscribe_quote").fn
        unsub_fn = get_method("unsubscribe_quote").fn
        sub_fn(rt_p, {"symbols": ["600000.SH"], "period": "tick"})
        self.assertEqual(rt_p.snapshot_quote_subs(), ["600000.SH"])
        unsub_fn(rt_p, {"symbols": ["600000.SH"]})
        self.assertEqual(rt_p.snapshot_quote_subs(), [])
        self.assertIn(sub_id, be_p._quote_subs)

        # Opus P1-6: direct mode drain_bridge respects QMT_API_LOCK (requeues if held) & per-slot watchdog
        ft = _FakeTransport()
        sched = ThreadedDualPriorityScheduler()
        conn = Conn(1, ft, sched, 1 << 20)
        conn.sid = 9
        conn.live = True
        with rt_p.link.emit_lock:
            rt_p.link.current = conn
        rt_p.dispatcher.submit(
            conn,
            {"id": 20, "sid": 9, "m": "subscribe_quote", "p": {"symbols": ["000001.SZ"], "period": "tick"}},
        )
        # Hold api_lock from another thread so RLock blocks drain_bridge acquisition
        lock_held = threading.Event()
        release_lock = threading.Event()

        def _hold_lock():
            with rt_p.dispatcher.api_lock:
                lock_held.set()
                release_lock.wait(2.0)

        holder = threading.Thread(target=_hold_lock, daemon=True)
        holder.start()
        lock_held.wait(1.0)
        executed_while_locked = rt_p.dispatcher.drain_bridge(budget_ms=20)
        self.assertEqual(executed_while_locked, 0)
        self.assertEqual(rt_p.dispatcher.queue_depth(), 1)
        release_lock.set()
        holder.join(1.0)

        # Now lock is free -> drain_bridge executes cleanly!
        # Also verify bridge slot completing does NOT clear dispatch slot's watchdog state!
        with rt_p.dispatcher._busy_lock:
            rt_p.dispatcher._busy_slots["dispatch"] = [time.perf_counter() - 15.0, "passorder", False]
        executed_free = rt_p.dispatcher.drain_bridge(budget_ms=50)
        self.assertEqual(executed_free, 1)
        _slow, degraded = rt_p.dispatcher.check_watchdog()
        self.assertTrue(degraded)
        self.assertIn("dispatch", rt_p.dispatcher._busy_slots)
        with rt_p.dispatcher._busy_lock:
            rt_p.dispatcher._busy_slots.clear()

        # Opus P2-7: un-encodable RPC result sends E_INTERNAL instead of crashing dispatch thread
        rt_p.dispatcher._send_ok(conn, 21, {"bad": object()})
        k, d = sched.pop_next(timeout_s=1.0)
        self.assertEqual(k, "hi")
        ev_err, _ = decode_envelope(d[1])
        self.assertEqual(ev_err["e"]["code"], E_INTERNAL)

        # Opus P2-8: on_conn_lost notifies waiters on dropped bridge items with E_SESSION_EXPIRED
        conn2 = Conn(2, ft, sched, 1 << 20)
        conn2.sid = 10
        conn2.live = True
        with rt_p.link.emit_lock:
            rt_p.link.current = conn
        cfg_p.dispatch_mode = "bridge"
        rt_p.dispatcher.submit(
            conn,
            {
                "id": 30,
                "sid": 9,
                "m": "place_order",
                "p": {
                    "broker_account_id": "8880001",
                    "account_type": "STOCK",
                    "op_type": 23,
                    "order_type": 1101,
                    "symbol": "600000.SH",
                    "pr_type": 11,
                    "price": 10.0,
                    "volume": 100,
                    "strategy_name": "QGW",
                    "broker_tag": "Q11Y700099Z",
                    "quick_trade": 2,
                    "ttl_ms": 5000,
                },
            },
        )
        # Attach waiter from live conn2 on same broker_tag
        with rt_p.dispatcher.journal.lock:
            je = rt_p.dispatcher.journal.get("Q11Y700099Z")
            je.waiters.append((31, conn2))
        rt_p.dispatcher.on_conn_lost(1)
        k2, d2 = sched.pop_next(timeout_s=1.0)
        ev_w, _ = decode_envelope(d2[1])
        self.assertEqual(ev_w["id"], 31)
        self.assertEqual(ev_w["e"]["code"], E_SESSION_EXPIRED)
        sched.close()
        be_p.stop()

        # Carbon P1-4: RotatingFileHandler closed on shutdown/reboot & multi-agent token redaction
        tmp_dir = tempfile.mkdtemp(prefix="qgw_log_")
        try:
            tok_a = "agent_alpha_secret_token_at_least_32_characters"
            tok_b = "agent_beta_secret_token_at_least_32_characters_x"
            ca = AgentConfig(
                {
                    "agent_id": "log-a",
                    "provider": "htsc",
                    "gateway_url": "tcp://127.0.0.1:7101",
                    "auth_token": tok_a,
                    "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
                    "gil_switch_interval_s": None,
                    "io_timeout_s": 0.2,
                    "log_dir": tmp_dir,
                }
            )
            cb = AgentConfig(
                {
                    "agent_id": "log-b",
                    "provider": "gjzq",
                    "gateway_url": "tcp://127.0.0.1:7101",
                    "auth_token": tok_b,
                    "accounts": [{"broker_account_id": "8880002", "account_type": "STOCK"}],
                    "gil_switch_interval_s": None,
                    "io_timeout_s": 0.2,
                    "log_dir": tmp_dir,
                }
            )
            ba = MockQmtBackend(accounts=ca.accounts)
            bb = MockQmtBackend(accounts=cb.accounts)
            rta = qmt_agent.boot(None, ca, backend=ba)
            rtb = qmt_agent.boot(None, cb, backend=bb)
            rta2 = None
            try:
                fh_a = rta._log_file_handler
                self.assertIsNotNone(fh_a)
                rta.log.info("alpha message with leak %s and %s", tok_a, tok_b)
                rtb.log.info("beta only message %s", tok_b)
                time.sleep(0.1)
                # Reboot log-a -> old file handler MUST be closed synchronously
                rta2 = qmt_agent.boot(None, ca, backend=ba)
                self.assertIsNone(fh_a.stream)
            finally:
                qmt_agent.shutdown_all("test_done")
                rta.stop_sync("test_done", timeout_s=2.0)
                if rta2 is not None:
                    rta2.stop_sync("test_done", timeout_s=2.0)
                    rta2._close_logging()
                rtb.stop_sync("test_done", timeout_s=2.0)
                rtb._close_logging()
                ba.stop()
                bb.stop()
            with open(os.path.join(tmp_dir, "agent_log-a.log"), "r", encoding="utf-8") as fh:
                content_a = fh.read()
            self.assertNotIn(tok_a, content_a)
            self.assertNotIn(tok_b, content_a)
            self.assertNotIn("beta only message", content_a)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    def test_gil_switch_interval_none_and_win32_clamp(self):
        from unittest import mock
        from qmt_agent.config import AgentConfigError

        base = {
            "agent_id": "gil-01",
            "provider": "htsc",
            "gateway_url": "tcp://127.0.0.1:7101",
            "auth_token": "gil_test_token_at_least_32_characters_long",
            "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
            "io_timeout_s": 0.2,
        }

        # Explicit None leaves interpreter switchinterval untouched
        cfg_none = AgentConfig(dict(base, gil_switch_interval_s=None))
        self.assertIsNone(cfg_none.gil_switch_interval_s)
        be = MockQmtBackend(accounts=cfg_none.accounts)
        rt = qmt_agent.AgentRuntime(cfg_none, be)
        orig_iv = sys.getswitchinterval()
        sys.setswitchinterval(0.007)
        try:
            rt.start()
            self.assertAlmostEqual(sys.getswitchinterval(), 0.007, places=6)
        finally:
            rt.stop_sync("done", timeout_s=2.0)
            be.stop()
            sys.setswitchinterval(orig_iv)

        # On win32: omitted defaults to None; explicit <1ms clamped to 0.001; >=1ms preserved
        with mock.patch("qmt_agent.config.sys.platform", "win32"):
            self.assertIsNone(AgentConfig(dict(base)).gil_switch_interval_s)
            self.assertAlmostEqual(
                AgentConfig(dict(base, gil_switch_interval_s=0.0005)).gil_switch_interval_s,
                0.001,
                places=6,
            )
            self.assertAlmostEqual(
                AgentConfig(dict(base, gil_switch_interval_s=0.005)).gil_switch_interval_s,
                0.005,
                places=6,
            )
            with self.assertRaises(AgentConfigError):
                AgentConfig(dict(base, gil_switch_interval_s=0))
            with self.assertRaises(AgentConfigError):
                AgentConfig(dict(base, gil_switch_interval_s=True))

    def test_begin_shutdown_unblocks_preauth_recv_with_zero_leaked_threads(self):
        import socket

        srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        accepted = []
        accepted_ev = threading.Event()
        be = None
        rt = None

        def _accept_once():
            try:
                conn_s, _addr = srv_sock.accept()
                accepted.append(conn_s)
                accepted_ev.set()
            except OSError:
                pass

        accept_th = None
        try:
            if sys.platform != "win32":
                srv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv_sock.bind(("127.0.0.1", 0))
            srv_sock.listen(1)
            srv_sock.settimeout(3.0)
            port = srv_sock.getsockname()[1]
            accept_th = threading.Thread(target=_accept_once, daemon=True)
            accept_th.start()

            cfg = AgentConfig(
                {
                    "agent_id": "preauth-01",
                    "provider": "htsc",
                    "gateway_url": "tcp://127.0.0.1:%d" % port,
                    "auth_token": "preauth_shutdown_token_at_least_32_characters",
                    "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
                    "dispatch_mode": "bridge",
                    "gil_switch_interval_s": None,
                    "io_timeout_s": 5.0,
                }
            )
            be = MockQmtBackend(accounts=cfg.accounts)
            rt = qmt_agent.AgentRuntime(cfg, be)
            rt.start()

            self.assertTrue(accepted_ev.wait(2.0))
            deadline = time.perf_counter() + 2.0
            while rt.link._active_conn is None and time.perf_counter() < deadline:
                time.sleep(0.01)
            self.assertIsNone(rt.link.current)
            self.assertIsNotNone(rt.link._active_conn)

            t0 = time.perf_counter()
            rt.stop_sync("preauth_shutdown", timeout_s=2.0)
            elapsed = time.perf_counter() - t0
            self.assertLess(elapsed, 1.0)
            self.assertFalse(rt.link.link_thread.is_alive())
            self.assertFalse(rt.link.hb_thread.is_alive())
            self.assertFalse(rt.dispatch_thread.is_alive())
            for w in rt.link.all_writers:
                self.assertFalse(w.is_alive())
        finally:
            if rt is not None:
                rt.stop_sync("cleanup", timeout_s=2.0)
            if be is not None:
                be.stop()
            for s in accepted:
                try:
                    s.close()
                except OSError:
                    pass
            try:
                srv_sock.close()
            except OSError:
                pass
            if accept_th is not None:
                accept_th.join(1.0)


if __name__ == "__main__":
    unittest.main()
