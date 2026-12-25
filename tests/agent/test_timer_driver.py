# -*- coding: utf-8 -*-
"""Offline timer, host-thread and pump contracts (stdlib unittest on CPython 3.6)."""

from datetime import datetime, timedelta
import heapq
import select
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

import qmt_agent
from qmt_agent import driver, pump, transport_tcp
from qmt_agent.codec import encode_envelope
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import ALERT_TICK_STARVED, ALERT_TIMER_DRIVER_DEGRADED
from qmt_agent.framing import FrameDecoder, encode_frame
from qmt_agent.lease import accounts_claimed
from qmt_agent.link import Conn
from qmt_agent.sched import OutboundBuffer
from tests.agent.test_resident_pump import _cfg, _rpc_env


class FakeScheduler(object):
    def __init__(self, timer_id=42, cancel=True, last_bar=True, recorder=None):
        self.do_back_test = False
        self.context = mock.Mock(spec=["schedule_run"])
        self.schedule_run = mock.Mock(side_effect=self._schedule)
        self.timer_id = timer_id
        self.callback = None
        self.cancel_schedule_run = mock.Mock(return_value=cancel, side_effect=recorder)
        self.run_time = mock.Mock()
        self.set_account = mock.Mock()
        self.set_auto_trade_callback = mock.Mock()
        self.is_last_bar = mock.Mock(return_value=last_bar)
        self.unsubscribe_quote = mock.Mock(return_value=True)
        self.trade_data = mock.Mock(return_value=[])

    def _schedule(self, *args):
        self.callback = args[0]
        return self.timer_id

    def fire(self):
        # The real C wrapper passes a raw __PyContext, not the C wrapper captured at boot.
        self.callback(object())


class TestTimerDriver(unittest.TestCase):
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
        cfg = _cfg("p1b-" + name, accounts=[{"broker_account_id": "acct-" + name, "account_type": "STOCK"}])
        for key in ("resident_blocking", "trade_callback_mode"):
            del cfg[key]
        cfg.update(options)
        return cfg

    def _boot(self, name, host=None, **options):
        host = FakeScheduler() if host is None else host
        config = dict(resident_driver="timer", trade_pull_mode="off")
        config.update(options)
        rt = qmt_agent.boot(host, self._config(name, **config), {"get_trade_detail_data": host.trade_data})
        self.runtimes.append(rt)
        return rt, host

    def _alert_codes(self, rt):
        return [a[0] for a in rt._pending_alerts]

    def _fire(self, host, delay=0.0156):
        self.now += delay
        host.fire()

    def _use_conn(self, rt, live=True):
        transport = mock.Mock()
        transport.recv_some.return_value = None
        transport.send_nonblocking.side_effect = len
        sched = OutboundBuffer(1024 * 1024, 16)
        conn = Conn(1, transport, sched, 1024 * 1024)
        conn.live, conn.sid = live, 7
        conn.last_rx_mono = self.now
        rt.pump.conn = rt.link.current = rt.link._active_conn = conn
        rt.pump.transport = rt.link._active_transport = transport
        rt.pump.decoder = FrameDecoder(conn.max_frame_bytes)
        rt.pump.next_hb_due = self.now + 100
        return conn

    def test_cfg_driver_matrix_and_connect_binding(self):
        cases = (
            ({}, "blocking"),
            ({"resident_blocking": True}, "blocking"),
            ({"resident_blocking": False}, "manual"),
            ({"resident_driver": "timer"}, "timer"),
            ({"resident_driver": "timer", "resident_blocking": True}, "timer"),
            ({"resident_driver": "timer", "resident_blocking": False}, "timer"),
            ({"resident_driver": "manual"}, "manual"),
            ({"resident_driver": "manual", "resident_blocking": False}, "manual"),
            ({"resident_driver": "manual", "resident_blocking": True}, None),
            ({"resident_driver": "blocking"}, "blocking"),
            ({"resident_driver": "blocking", "resident_blocking": True}, "blocking"),
            ({"resident_driver": "blocking", "resident_blocking": False}, None),
            ({"resident_driver": "timer", "connect_mode": "blocking"}, None),
        )
        for options, expected in cases:
            with self.subTest(options=options):
                if expected is None:
                    with self.assertRaises(AgentConfigError):
                        AgentConfig(self._config("cfg", **options))
                else:
                    cfg = AgentConfig(self._config("cfg", **options))
                    self.assertEqual(cfg.resident_driver, expected)
                    self.assertEqual(cfg.resident_blocking, expected == "blocking")
                    self.assertEqual(cfg.connect_mode, "nonblocking" if expected == "timer" else "auto")
                    self.assertEqual(cfg.trade_callback_mode, "hooks" if expected == "timer" else "hybrid")
        for mode in ("bridge", "direct"):
            with self.assertRaisesRegex(AgentConfigError, "removed"):
                AgentConfig(self._config("cfg", dispatch_mode=mode, resident_driver="timer"))
        cfg = AgentConfig(self._config("cfg", resident_driver="timer", trade_callback_mode="hybrid"))
        self.assertEqual(cfg.trade_callback_mode, "hybrid")
        self.assertEqual((cfg.contention_gap_ms, cfg.global_mthread_cap_ms, cfg.timer_fallback), (250, 50, "handlebar"))
        with self.assertRaises(AgentConfigError):
            AgentConfig(self._config("cfg", global_mthread_cap_ms=101))

    def test_inst_uses_c_datetime_interval_and_captured_context(self):
        rt, host = self._boot("install", trade_pull_mode="auto")
        cb, start, repeat, interval, name = host.schedule_run.call_args[0]
        self.assertTrue(callable(cb))
        self.assertIsInstance(start, datetime)
        self.assertLess(abs((start - datetime.now()).total_seconds() - 0.05), 0.25)
        self.assertEqual((repeat, interval, name), (
            -1, timedelta(milliseconds=10), "qgw:p1b-install:g%d:%s" % (rt.lease_gen, rt.instance_id[:8]),
        ))
        host.context.schedule_run.assert_not_called()
        host.trade_data.assert_not_called()
        host.run_time.assert_not_called()
        with mock.patch.object(rt.pump, "step"):
            host.fire()
        self.assertEqual(host.trade_data.call_count, 2)
        self.assertIs(rt.backend.context_ref(), host)
        stats = rt.sys_info()["driver"]
        self.assertEqual((stats["timer_layer"], stats["timer_form"], stats["timer_ticks"]), ("C", 0, 1))
        self.assertIn("resident_timer", rt.link._build_register_envelope()["p"]["caps"])
        with self.assertRaisesRegex(RuntimeError, "init must return"):
            rt.run_forever()

    def test_inst_retry_after_init_and_explicit_blocking_fallback(self):
        rt, host = self._boot("retry", FakeScheduler(timer_id=None),
                              timer_fallback="none", allow_blocking_fallback=True)
        self.assertTrue(rt.config.resident_blocking)
        host.timer_id = 43
        qmt_agent.on_after_init(host, rt=rt)
        self.assertIn("schedule_run recovered; installed timer id=43",
                      [line[-1] for line in rt.snapshot_logs()[0]])
        self.assertFalse(rt.config.resident_blocking)
        self.assertEqual(rt.driver.timer_id, 43)
        self.assertEqual(host.schedule_run.call_count, 2)
        self.assertEqual(self._alert_codes(rt).count(ALERT_TIMER_DRIVER_DEGRADED), 1)

    def test_starve_and_long_tick_have_distinct_attribution(self):
        rt, host = self._boot("starved")
        with mock.patch.object(rt.pump, "step"):
            host.fire()
            self._fire(host, 1.2)
            self._fire(host, 1.2)
        self.assertEqual(rt.driver.starved_ticks, 2)
        self.assertAlmostEqual(rt.driver.starved_s, 2.4)
        self.assertEqual(rt.driver.overruns, 0)
        self.assertEqual(self._alert_codes(rt).count(ALERT_TICK_STARVED), 1)
        rt, host = self._boot("overrun")

        def long_step(*args):
            self.now += 0.025

        with mock.patch.object(rt.pump, "step", side_effect=long_step):
            host.fire()
        with mock.patch.object(rt.pump, "step"):
            self._fire(host)
        self.assertEqual(rt.driver.overruns, 1)
        self.assertEqual(rt.driver.starved_ticks, 0)
        self.assertNotIn(ALERT_TICK_STARVED, self._alert_codes(rt))
        self.assertEqual(rt.driver.tick_crashes, 0)

    def test_credit_connecting_ready_and_pending_after_20s(self):
        for ready in (True, False):
            with self.subTest(ready=ready):
                rt, host = self._boot("credit-" + str(ready))
                sock = mock.Mock()
                sock.connect_ex.return_value = 10035
                sock.getsockopt.return_value = 0
                sock.recv.side_effect = BlockingIOError
                sock.send.side_effect = len
                with mock.patch.object(transport_tcp.socket, "socket", return_value=sock), \
                        mock.patch.object(select, "select", return_value=([], [], [])) as poll, \
                        mock.patch.object(transport_tcp, "apply_tcp_sockopts"):
                    host.fire()
                    before = rt.pump._connect_deadline
                    connecting = rt.pump._connecting
                    if ready:
                        poll.return_value = ([], [sock], [])
                    self._fire(host, 20)
                    self.assertEqual(poll.call_count, 2)
                    sock.connect_ex.assert_called_once()
                self.assertAlmostEqual(rt.driver.credit_applied_s, 20 - 0.0156)
                self.assertAlmostEqual(connecting._connect_deadline, before + rt.driver.credit_applied_s)
                if ready:
                    self.assertIsNotNone(rt.pump.conn)
                else:
                    self.assertAlmostEqual(rt.pump._connect_deadline, connecting._connect_deadline)
                    self.assertIsNone(rt.pump.conn)

    def test_stop_false_or_exception_is_normal_and_finalizes(self):
        for raises in (False, True):
            with self.subTest(raises=raises):
                rt, host = self._boot("stop-" + str(raises), FakeScheduler(cancel=False))
                rt.quote_subs["600001.SH"] = 9
                if raises:
                    host.cancel_schedule_run.side_effect = RuntimeError("already removed")
                with self.assertLogs(rt.log.name, "DEBUG") as logs, \
                        mock.patch.object(rt, "queue_alert", wraps=rt.queue_alert) as alert:
                    qmt_agent.stop_strategy(host, rt.config.agent_id, rt=rt)
                    rt.begin_shutdown()
                self.assertEqual(sum("expected" in entry for entry in logs.output), 1)
                alert.assert_not_called()
                host.cancel_schedule_run.assert_called_once_with(42)
                host.unsubscribe_quote.assert_called_once_with(9)
                self.assertIsNone(rt.driver.timer_id)
                self.assertEqual(rt.driver.cancel["stop_false"], 1)
                self.assertTrue(rt.pump.finalized)
                self.assertEqual(accounts_claimed(rt), 0)

    def test_stop_foreign_thread_next_tick_and_superseding_reclaim_are_mutually_exclusive(self):
        for replace in (False, True):
            with self.subTest(replace=replace):
                name = "foreign-" + str(replace)
                rt, host = self._boot(name)
                rt.quote_subs["600001.SH"] = 13
                worker = threading.Thread(target=rt.begin_shutdown)
                worker.start()
                worker.join(2)
                self.assertFalse(worker.is_alive())
                host.cancel_schedule_run.assert_not_called()
                host.unsubscribe_quote.assert_not_called()
                self.assertFalse(rt.pump.finalized)
                with qmt_agent._get_orphan_lock():
                    entry = qmt_agent._get_orphan_ledger()[rt.config.agent_id][0]
                    self.assertIs(entry, rt._phase_b_claims[0])
                    self.assertEqual(entry, (13, host, None))
                if replace:
                    self._boot(name, host)
                    rt.driver.tick()  # A captured callback from the old timer.
                else:
                    host.fire()
                self.assertTrue(rt.pump.finalized)
                host.unsubscribe_quote.assert_called_once_with(13)
                host.cancel_schedule_run.assert_called_once_with(42)
                self.assertEqual(rt.driver.cancel["self_ok"], 1)
                self.assertNotIn(rt.config.agent_id, qmt_agent._get_orphan_ledger())

    def test_supersede_double_backend_cancel_and_zombie_old_context(self):
        calls = []

        def cancel_on(name, result):
            def cancel(key):
                calls.append((name, key))
                return result
            return cancel

        old, old_host = self._boot("replace", FakeScheduler(recorder=cancel_on("old", False)))
        old.quote_subs["600001.SH"] = 11
        new, new_host = self._boot("replace", FakeScheduler(timer_id=43, recorder=cancel_on("new", False)))
        self.assertEqual(calls, [("old", 42), ("new", 42)])
        messages = [line[-1] for line in new.snapshot_logs()[0]]
        self.assertEqual(messages.count("supersede timer cancel id=42 old=False new=False"), 1)
        old_host.unsubscribe_quote.assert_called_once_with(11)
        new_host.unsubscribe_quote.assert_not_called()
        self.assertEqual(new.sys_info()["driver"]["cancel"]["supersede_old"], False)
        self.assertEqual(new.sys_info()["driver"]["cancel"]["supersede_new"], False)
        with mock.patch.object(old.pump, "step") as step, self.assertLogs(old.log.name, "WARNING") as logs:
            for _ in range(4):
                old_host.fire()
            step.assert_not_called()
        self.assertEqual(calls, [("old", 42), ("new", 42), ("old", 42)])
        self.assertEqual(len(logs.output), 1)
        self.assertEqual(old.driver.cancel["self_false"], 1)
        self.assertEqual(new.sys_info()["driver"]["pred_zombie_ticks"], 3)

    def test_seed_runs_after_init_or_first_tick_before_connect_and_rpc(self):
        for after_init in (True, False):
            with self.subTest(after_init=after_init):
                host = FakeScheduler()
                order = []

                def seed(*args):
                    order.append("seed")
                    host.fire()  # Defensive reentry; the seed must remain first.
                    return []

                host.trade_data.side_effect = seed
                rt, host = self._boot("seed-" + str(after_init), host, trade_pull_mode="auto")
                self.assertEqual(order, [])
                conn = self._use_conn(rt)
                req = _rpc_env(1, "query_account", {
                    "broker_account_id": rt.config.accounts[0]["broker_account_id"], "account_type": "STOCK",
                })

                def connect():
                    order.append("connect")
                    rt.pump.conn = conn
                    conn.transport.recv_some.side_effect = [encode_frame(encode_envelope(req)), None]

                rt.pump.conn = None
                def rpc(_):
                    order.append("rpc")
                    return 0

                with mock.patch.object(rt.pump, "_connect_step", side_effect=connect), \
                        mock.patch.object(rt.dispatcher, "execute_resident", side_effect=rpc):
                    if after_init:
                        qmt_agent.on_after_init(host, rt=rt)
                        self.assertEqual(order, ["seed", "seed"])
                    host.fire()
                self.assertEqual(order, ["seed", "seed", "connect", "rpc"])

    def test_gate_reentry_and_cross_thread_ticks_skip(self):
        rt, host = self._boot("gate")

        def reenter(*args):
            host.fire()
            t = threading.Thread(target=host.fire)
            t.start()
            t.join(2)
            self.assertFalse(t.is_alive())

        with mock.patch.object(rt.pump, "step", side_effect=reenter) as step:
            host.fire()
            step.assert_called_once()
        self.assertEqual(rt.pump.gate_skips, 2)
        self.assertEqual(rt.pump.reentry_skips, 1)

    def test_rpc_progress_budget_and_forced_heavy_under_priority_pressure(self):
        rt, _ = self._boot("budget")
        p, disp = rt.pump, rt.dispatcher
        done = []

        def make(seq, prio):
            return SimpleNamespace(seq=seq, prio=prio, cancelled=False, coalesce_key=None,
                                   spec=SimpleNamespace(name="test"))

        def enqueue(seq, prio):
            heapq.heappush(disp._heap, (prio, seq, make(seq, prio)))

        enqueue(1, 0)
        enqueue(2, 3)
        with mock.patch.object(disp, "execute_resident", side_effect=lambda item: done.append(item.seq) or 0):
            p._run_timer_rpcs(self.now, lean=True)
            self.assertEqual(done, [1])
            p._run_timer_rpcs(self.now + 0.002, lean=False)
            self.assertEqual(done, [1])
            self.now += 0.501
            enqueue(3, 0)
            enqueue(4, 0)
            p._run_timer_rpcs(self.now, lean=False)
            self.assertEqual(done, [1, 3, 2])

    def test_trade_inbox_fifo_state_coalesces_and_lean_defers_state(self):
        rt, host = self._boot("inbox")
        self._use_conn(rt)
        calls = []
        with mock.patch.object(rt, "_emit_order_norm", side_effect=lambda p, _: calls.append(p)), \
                mock.patch.object(rt, "_emit_state", side_effect=lambda _e, _k, p: calls.append(p)):
            for i in range(102):
                rt._hook_enqueue("trade", "order", lambda: i)
            for i in range(3):
                rt._hook_enqueue("state", "state", lambda: ("account", "a", i + 200))
            driver.mthread_note(0.050, self.now)
            host.fire()
            self.assertEqual(calls, list(range(100)))
            self._fire(host, 0.101)
        self.assertEqual(calls, list(range(102)) + [202])


if __name__ == "__main__":
    unittest.main()
