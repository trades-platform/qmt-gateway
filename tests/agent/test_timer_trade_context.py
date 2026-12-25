# -*- coding: utf-8 -*-
"""Issue #30 frame-local ContextInfo contracts for scheduler ticks (CPython 3.6, stdlib unittest)."""

import sys
import threading
import unittest
from unittest import mock

import qmt_agent
from qmt_agent import driver, pump, transport_tcp
from qmt_agent.codec import decode_envelope, encode_envelope
from qmt_agent.constants import ALERT_TIMER_TRADE_CONTEXT
from qmt_agent.framing import FrameDecoder, encode_frame
from qmt_agent.link import Conn
from qmt_agent.sched import OutboundBuffer
from tests.agent.test_resident_pump import _cfg, _rpc_env
from tests.agent.test_timer_driver import FakeScheduler


def _host_dispatch(fn, *args):
    """Models the native host boundary: no Python frames above a callback."""
    return fn(*args)


def _walk(frame, mode):
    while frame is not None and frame.f_code is not _host_dispatch.__code__:
        for key, val in frame.f_locals.items():
            if type(val) is FrameHost and (mode == "type" or key == "ContextInfo"):
                return frame.f_code.co_name, key, val
        frame = frame.f_back
    return None


class FrameHost(FakeScheduler):
    """Fake host whose G-layer trade query walks caller frames for a direct local FrameHost."""

    def __init__(self, mode="type", reject=False, **kw):
        FakeScheduler.__init__(self, **kw)
        self.mode = mode
        self.reject = reject
        self.walks = []
        self.invoke_has_local = []
        self.raised = []
        self.custom_g_error = None
        self.full_tick_error = None

    def wrapper(self):
        return FrameHost.__new__(FrameHost)

    def fire(self, *args):
        return _host_dispatch(self.callback, *args)

    def get_full_tick(self, symbols):
        if self.full_tick_error is not None:
            raise self.full_tick_error
        return {}

    def g_trade_detail(self, acc, atype, dtype):
        caller = sys._getframe(1)
        self.invoke_has_local.append("ContextInfo" in caller.f_locals)
        hit = _walk(caller, self.mode)
        self.walks.append(hit)
        if self.custom_g_error is not None:
            self.raised.append(self.custom_g_error)
            raise self.custom_g_error
        if hit is None or self.reject:
            exc = AttributeError("'NoneType' object has no attribute 'request_id'")
            self.raised.append(exc)
            raise exc
        return []


def _init(ContextInfo, cfg, ns):
    return qmt_agent.boot(ContextInfo, cfg, ns, template_api=2)


def qgw_bridge_tick_stub(ContextInfo, rt):
    return qmt_agent.on_timer_tick(ContextInfo, rt=rt)


class TestTimerTradeContext(unittest.TestCase):
    def setUp(self):
        self.now = 100.0
        self.runtimes = []
        for key in ("_qgw_in_pump", "_qgw_mthread_used"):
            absent = object()
            saved = sys.__dict__.pop(key, absent)
            self.addCleanup(self._restore, key, saved, absent)
        for module in (qmt_agent, driver, pump, transport_tcp):
            clock = mock.patch.object(module, "mono", side_effect=lambda: self.now)
            clock.start()
            self.addCleanup(clock.stop)
        self.addCleanup(self._shutdown)

    def _restore(self, key, saved, absent):
        if saved is absent:
            sys.__dict__.pop(key, None)
        else:
            sys.__dict__[key] = saved

    def _shutdown(self):
        for rt in reversed(self.runtimes):
            rt.begin_shutdown("test")
            if getattr(rt.driver, "timer_api", None) == "schedule_run" and not rt.pump.finalized:
                rt.driver.tick()

    def _config(self, name, **options):
        cfg = _cfg("i30-" + name, accounts=[{"broker_account_id": "acct-" + name, "account_type": "STOCK"}])
        for key in ("resident_blocking", "trade_callback_mode"):
            del cfg[key]
        cfg.update(options)
        return cfg

    def _boot(self, name, host=None, **options):
        host = FrameHost() if host is None else host
        config = dict(resident_driver="timer", trade_pull_mode="off")
        config.update(options)
        rt = _host_dispatch(_init, host, self._config(name, **config), {"get_trade_detail_data": host.g_trade_detail})
        self.runtimes.append(rt)
        return rt, host

    def _fire(self, host, *args, **kw):
        self.now += kw.get("delay", 0.0156)
        return host.fire(*args)

    def _use_conn(self, rt, live=True):
        sent = []

        def send_nb(data):
            sent.append(bytes(data))
            return len(data)

        transport = mock.Mock()
        transport.recv_some.return_value = None
        transport.send_nonblocking.side_effect = send_nb
        sched = OutboundBuffer(1024 * 1024, 16)
        conn = Conn(1, transport, sched, 1024 * 1024)
        conn.live, conn.sid = live, 7
        conn.last_rx_mono = self.now
        rt.pump.conn = rt.link.current = rt.link._active_conn = conn
        rt.pump.transport = rt.link._active_transport = transport
        rt.pump.decoder = FrameDecoder(conn.max_frame_bytes)
        rt.pump.next_hb_due = self.now + 100
        return conn, sent

    def _queue_rpc(self, conn, rt, req_id, method, params=None):
        if params is None:
            params = {
                "broker_account_id": rt.config.accounts[0]["broker_account_id"],
                "account_type": "STOCK",
            }
        req = _rpc_env(req_id, method, params)
        conn.transport.recv_some.side_effect = [encode_frame(encode_envelope(req)), None]

    def _decode_responses(self, sent):
        dec = FrameDecoder(1024 * 1024)
        out = []
        for chunk in sent:
            dec.feed(chunk)
            while True:
                frame = dec.pop_frame()
                if frame is None:
                    break
                env, _codec = decode_envelope(frame)
                if env.get("t") == "rpc_resp":
                    out.append(env)
        return out

    def _ctx_alerts(self, rt):
        return [a for a in rt._pending_alerts if a[0] == ALERT_TIMER_TRADE_CONTEXT]

    def test_timer_binds_callback_wrapper_in_invoke_frame_cold_and_cached(self):
        for mode in ("type", "name"):
            with self.subTest(mode=mode):
                host = FrameHost(mode=mode)
                rt, host = self._boot("cold-cached-" + mode, host, trade_pull_mode="auto")
                w1 = host.wrapper()
                self._fire(host, w1)
                self.assertIn(("get_trade_detail_data", None), rt.backend._form_cache)
                self.assertEqual(host.walks, [("_invoke", "ContextInfo", w1), ("_invoke", "ContextInfo", w1)])

                conn, sent = self._use_conn(rt)
                self._queue_rpc(conn, rt, 1, "query_account")
                w2 = host.wrapper()
                self._fire(host, w2)
                self.assertGreaterEqual(len(host.walks), 3)
                self.assertEqual(host.walks[2:], [("_invoke", "ContextInfo", w2)] * len(host.walks[2:]))
                resps = self._decode_responses(sent)
                self.assertEqual(len(resps), 1)
                self.assertIn("p", resps[0])
                self.assertNotIn("e", resps[0])
                self.assertEqual(rt.driver.stats()["call_ctx"]["callback"], 2)

    def test_zero_arg_and_foreign_arg_ticks_fall_back_to_boot(self):
        rt, host = self._boot("fallback-boot", trade_pull_mode="auto")
        self._fire(host)
        self.assertEqual(host.walks, [("_invoke", "ContextInfo", host), ("_invoke", "ContextInfo", host)])
        self.assertEqual(rt.driver.stats()["call_ctx"]["boot"], 1)
        self.assertEqual(rt.driver.stats()["call_ctx"]["callback"], 0)

        conn, sent = self._use_conn(rt)
        self._queue_rpc(conn, rt, 2, "query_account")
        self._fire(host, object())
        self.assertGreaterEqual(len(host.walks), 3)
        self.assertTrue(all(h == ("_invoke", "ContextInfo", host) for h in host.walks[2:]))
        resp = self._decode_responses(sent)[0]
        self.assertIn("p", resp)
        self.assertNotIn("e", resp)
        self.assertEqual(rt.driver.stats()["call_ctx"]["boot"], 2)
        self.assertEqual(rt.driver.stats()["call_ctx"]["callback"], 0)

    def test_boot_identity_stable_across_wrappers_and_crash(self):
        rt, host = self._boot("boot-stable")
        w1 = host.wrapper()
        self._fire(host, w1)
        for _ in range(4):
            self._fire(host, host.wrapper())
        with mock.patch.object(rt.pump, "step", side_effect=RuntimeError("boom")):
            self._fire(host, host.wrapper())
        self.assertEqual(rt.driver.tick_crashes, 1)
        self.assertIs(rt.backend._C, host)
        self.assertIs(rt.backend.context_ref(), host)
        self.assertIsNone(rt.backend._call_ctx)
        self.assertIs(rt.backend._resolver.get("cancel_schedule_run").fn, host.cancel_schedule_run)

        aid = rt.config.agent_id
        self.assertFalse(qmt_agent.stop_strategy(w1, agent_id=aid, rt=rt))
        self.assertFalse(rt._stopping)
        host.cancel_schedule_run.assert_not_called()

        self.assertTrue(qmt_agent.stop_strategy(host, agent_id=aid, rt=rt))
        self.assertTrue(rt._stopping)
        host.cancel_schedule_run.assert_called_once_with(42)

    def test_reentrant_and_cross_thread_ticks_keep_outer_context(self):
        rt, host = self._boot("reentry-xthread")
        w1, w2, w3 = host.wrapper(), host.wrapper(), host.wrapper()
        seen = []

        def fake_step(*_args):
            seen.append(rt.backend._call_ctx)
            host.fire(w2)
            t = threading.Thread(target=host.fire, args=(w3,))
            t.start()
            t.join(5.0)
            self.assertFalse(t.is_alive())
            seen.append(rt.backend._call_ctx)

        with mock.patch.object(rt.pump, "step", side_effect=fake_step):
            self._fire(host, w1)
        self.assertEqual(seen, [w1, w1])
        self.assertEqual(rt.driver.stats()["gate_skips"], 2)
        self.assertEqual(rt.driver.stats()["reentry_skips"], 1)
        self.assertIsNone(rt.backend._call_ctx)

    def test_step_crash_after_miss_restores_context_and_alerts(self):
        host = FrameHost(reject=True)
        rt, host = self._boot("step-crash-miss", host, trade_pull_mode="auto")
        with mock.patch.object(rt.pump, "step", side_effect=RuntimeError("step boom")):
            self._fire(host, host.wrapper())
        self.assertEqual(rt.driver.tick_crashes, 1)
        self.assertIsNone(rt.backend._call_ctx)
        self.assertGreaterEqual(rt.driver.stats()["call_ctx"]["misses"], 1)
        alerts = self._ctx_alerts(rt)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0][2], "CRITICAL")
        self.assertEqual(alerts[0][3]["api"], "get_trade_detail_data")

