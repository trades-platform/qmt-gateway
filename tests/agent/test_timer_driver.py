# -*- coding: utf-8 -*-
"""Offline timer, host-thread and pump contracts (stdlib unittest on CPython 3.6)."""

from datetime import datetime, timedelta
import heapq
import select
import sys
import threading
import time
from types import SimpleNamespace
import unittest
from unittest import mock

import qmt_agent
from qmt_agent import driver, pump, transport_tcp
from qmt_agent.codec import encode_envelope
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import ALERT_MTHREAD_CONTENTION, ALERT_TICK_STARVED, ALERT_TIMER_DRIVER_DEGRADED, MSG_HB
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
            with self.assertLogs("qmt_agent.config", "INFO"):
                cfg = AgentConfig(self._config("cfg", dispatch_mode=mode, resident_driver="timer"))
            self.assertIsNone(cfg.resident_driver)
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

    def test_inst_bad_id_and_explicit_run_time(self):
        for name, value in (("none", None), ("bool", True)):
            with self.subTest(value=value):
                rt, host = self._boot(name, FakeScheduler(timer_id=value))
                self.assertEqual(rt.driver.timer_api, "handlebar")
                self.assertIsNone(rt.driver.timer_id)
                host.cancel_schedule_run.assert_called_once_with(rt.driver.timer_name)
                host.run_time.assert_not_called()
                self.assertIn(ALERT_TIMER_DRIVER_DEGRADED, self._alert_codes(rt))
        missing = FakeScheduler()
        missing.schedule_run = None
        rt, host = self._boot("rt-fallback", missing, timer_fallback="run_time")
        host.context.schedule_run.assert_not_called()
        host.run_time.assert_called_once_with("qgw_bridge_tick", "1nSecond", "2020-01-01 09:00:00")
        self.assertEqual(rt.driver.timer_api, "run_time")
        self.assertIn(ALERT_TIMER_DRIVER_DEGRADED, self._alert_codes(rt))
        with mock.patch.object(rt.pump, "step") as step:
            qmt_agent.on_after_init(host, rt=rt)
            qmt_agent.on_timer_tick(host, rt=rt)
            step.assert_called_once()
        host.run_time.assert_called_once()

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

    def test_blocking_finalize_continues_after_subscription_release_error(self):
        rt, _ = self._boot("blocking-finalize", resident_driver="blocking")
        with mock.patch.object(rt.pump, "step", return_value=False), \
                mock.patch.object(rt, "release_resident_subscriptions", side_effect=RuntimeError("release failed")), \
                mock.patch.object(rt, "finalize_resident", wraps=rt.finalize_resident) as finalize, \
                self.assertLogs(rt.pump.log.name, "ERROR") as logs:
            rt.run_forever()
        finalize.assert_called_once()
        self.assertIn("quote subscription release failed", logs.output[0])
        self.assertTrue(rt.pump.finalized)
        self.assertIsNone(rt._log_handler)
        self.assertNotIn(rt.config.agent_id, qmt_agent._get_process_registry())

    def test_blocking_loop_idles_on_gate_miss_but_manual_pump_does_not(self):
        rt, _ = self._boot("blocking-gate", resident_driver="blocking")
        with mock.patch.object(rt.pump, "step") as step, \
                mock.patch.object(pump, "_blocking_idle_wait", side_effect=lambda _: rt.begin_shutdown()) as idle, \
                driver.pump_gate(rt.pump):
            self.assertTrue(rt.pump_once(0))
            idle.assert_not_called()
            rt.run_forever()
        step.assert_not_called()
        self.assertEqual(idle.call_count, 1)
        self.assertGreater(idle.call_args[0][0], 0)

    def test_blocking_fallback_uses_blocking_metrics_and_jitter_alert(self):
        rt, _ = self._boot("fallback-hb", FakeScheduler(timer_id=None),
                           timer_fallback="none", allow_blocking_fallback=True)
        conn = self._use_conn(rt)
        self.assertTrue(rt.config.resident_blocking)
        rt.pump.jitter_ms.append(750.0)
        with mock.patch.object(rt.link, "emit_alert") as alert:
            rt.pump._send_hb(conn, self.now)
        hb = conn.sched.hi[0][0][2]
        self.assertEqual(hb["pump_jitter_p99_ms"], 750.0)
        self.assertEqual(hb["gil_lag_p99_ms"], 750.0)
        self.assertTrue({"driver", "tick_period_ms", "tick_gap_p99_ms"}.isdisjoint(hb))
        self.assertEqual(alert.call_count, 1)
        self.assertEqual(alert.call_args[0][0], "PUMP_JITTER")
        info = rt.sys_info()
        self.assertEqual(info["pump"]["pump_jitter_p99_ms"], 750.0)
        self.assertEqual(info["driver"]["kind"], "blocking")
        self.assertNotIn("tick_gap_ms", info["driver"])
        self.assertNotIn("resident_timer", rt.link._build_register_envelope()["p"]["caps"])

    def test_blocking_fallback_shutdown_unlinks_registered_runtime_before_loop_exit(self):
        for shutdown_all in (False, True):
            with self.subTest(shutdown_all=shutdown_all):
                rt, _ = self._boot("fallback-stop-" + str(shutdown_all), FakeScheduler(timer_id=None),
                                   timer_fallback="none", allow_blocking_fallback=True)
                aid = rt.config.agent_id
                rt.owner_tag = "fallback-stop-test"
                # The blocking pump owns finalization when its loop is still running.
                rt.pump.running = True
                try:
                    if shutdown_all:
                        qmt_agent.shutdown_all(owner_tag=rt.owner_tag)
                    else:
                        qmt_agent.shutdown(aid, rt=rt)
                    self.assertNotIn(aid, qmt_agent._get_process_registry())
                    self.assertTrue(rt._stopping)
                    self.assertFalse(rt.pump.finalized)
                finally:
                    driver.BlockingDriver(rt.pump).finalize()
                    rt.pump.running = False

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

    def test_starve_115ms_neighbor_does_not_trigger_contention(self):
        rt, host = self._boot("neighbor")
        with mock.patch.object(rt.pump, "step"):
            for i in range(1800):
                self._fire(host, 0.115 if i % 64 == 0 else 0.0156)
        self.assertGreater(self.now, 130)
        self.assertFalse(rt.driver.throttled)
        self.assertNotIn(ALERT_MTHREAD_CONTENTION, self._alert_codes(rt))

    def test_starve_contention_min_samples_warmup_hysteresis_and_rate_limit(self):
        rt, host = self._boot("contention")
        with mock.patch.object(rt.pump, "step"):
            host.fire()
            for _ in range(63):
                self._fire(host, 0.300)
            self.assertFalse(rt.driver.throttled)
            self._fire(host, 0.300)
            self.assertTrue(rt.driver.throttled)
            self.assertEqual(self._alert_codes(rt).count(ALERT_MTHREAD_CONTENTION), 1)
            for _ in range(200):
                self._fire(host, 0.300)
            self.assertEqual(self._alert_codes(rt).count(ALERT_MTHREAD_CONTENTION), 2)
            while rt.driver._quiet_since is None:
                self._fire(host)
            quiet_since = rt.driver._quiet_since
            self._fire(host)
            self.assertTrue(rt.driver.throttled)
            # Keep the quiet run continuous; a single fresh long gap must not satisfy hysteresis.
            for _ in range(650):
                self._fire(host)
            self.assertGreaterEqual(self.now - quiet_since, 10)
            self.assertFalse(rt.driver.throttled)
        rt, host = self._boot("warmup")
        with mock.patch.object(rt.pump, "step"):
            host.fire()
            for i in range(64):
                self._fire(host, 0.300 if i in (0, 1) else 0.01)
            self.assertEqual(len(rt.driver.idles), 64)
            self.assertGreater(rt.driver.stats()["idle_gap_ms"]["p99"], 250)
        self.assertFalse(rt.driver.throttled)
        self.assertNotIn(ALERT_MTHREAD_CONTENTION, self._alert_codes(rt))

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

    def test_credit_progress_clocks_only_and_hb_sent_after_starvation(self):
        rt, host = self._boot("progress")
        p = rt.pump
        conn = self._use_conn(rt, live=False)
        p.conn_started_mono = p.decoder.partial_since = conn.sched.tx_stalled_since = self.now - 1
        p.next_hb_due, p.backoff_until = self.now + 1, self.now + 2
        p.apply_starvation_credit(10)
        self.assertEqual(p.conn_started_mono, self.now + 9)
        self.assertEqual(p.decoder.partial_since, self.now + 9)
        self.assertEqual(conn.last_rx_mono, self.now + 10)
        self.assertEqual(conn.sched.tx_stalled_since, self.now + 9)
        self.assertEqual((p.next_hb_due, p.backoff_until), (self.now + 1, self.now + 2))

        conn.live = True
        p.decoder = FrameDecoder(conn.max_frame_bytes)
        conn.last_rx_mono = self.now
        host.fire()
        with mock.patch.object(rt.link, "encode_hi_item", wraps=rt.link.encode_hi_item) as encode:
            self._fire(host, 20)
        self.assertIs(p.conn, conn)
        hb = [c[0][1][2] for c in encode.call_args_list if c[0][1][1] == MSG_HB]
        self.assertEqual(len(hb), 1)
        self.assertGreater(p.next_hb_due, self.now)
        self.assertLess(p.backoff_until, self.now)

    def test_hb_formula_and_no_pump_jitter_alert(self):
        rt, _ = self._boot("hb")
        conn = self._use_conn(rt)
        rt.driver.gaps.extend([15.6] * 118 + [700, 950])
        rt.driver.idles.extend([10] * 118 + [680, 700])
        rt.driver.starved_ticks = 4
        rt.pump.jitter_ms.append(800)
        with mock.patch.object(rt.link, "emit_alert") as alert:
            rt.pump._send_hb(conn, self.now)
        alert.assert_not_called()
        payload = conn.sched.hi[0][0][2]
        self.assertEqual(payload["driver"], "timer")
        self.assertEqual(payload["tick_period_ms"], 15.6)
        self.assertEqual(payload["idle_gap_p99_ms"], 680)
        self.assertEqual(payload["starved_ticks"], 4)
        self.assertEqual(payload["pump_jitter_p99_ms"], 684.4)
        self.assertEqual(payload["gil_lag_p99_ms"], payload["pump_jitter_p99_ms"])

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

    def test_timer_phase_b_logs_failures_after_handler_is_detached(self):
        rt, _ = self._boot("stop-release-error")
        with mock.patch.object(rt, "release_quote_subs", side_effect=RuntimeError("release failed")):
            rt.begin_shutdown()
        self.assertTrue(rt.pump.finalized)
        errors = [line[-1] for line in rt.snapshot_logs(min_level="ERROR")[0]]
        self.assertEqual(len(errors), 1)
        self.assertIn("timer finalize: quote subscription release failed", errors[0])
        self.assertIn("RuntimeError: release failed", errors[0])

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

    def test_supersede_success_on_old_backend_does_not_try_new_backend(self):
        old, old_host = self._boot("replace-success")
        new, new_host = self._boot("replace-success", FakeScheduler(timer_id=43))
        old_host.cancel_schedule_run.assert_called_once_with(42)
        new_host.cancel_schedule_run.assert_not_called()
        self.assertTrue(new.driver.cancel["supersede_old"])
        self.assertIsNone(new.driver.cancel["supersede_new"])
        old_host.fire()
        self.assertEqual(old.driver.zombie_ticks, 1)
        old_host.cancel_schedule_run.assert_called_once_with(42)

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

    def test_seed_unexpected_failure_logs_once_then_services_rpc(self):
        for after_init in (False, True):
            with self.subTest(after_init=after_init):
                rt, host = self._boot("seed-error-" + str(after_init), trade_pull_mode="auto")
                events = []

                def fail_seed():
                    events.append("seed")
                    raise RuntimeError("pull setup failed")

                def connect():
                    events.append("connect")
                    conn = self._use_conn(rt)
                    req = _rpc_env(1, "query_account", {
                        "broker_account_id": rt.config.accounts[0]["broker_account_id"], "account_type": "STOCK",
                    })
                    conn.transport.recv_some.side_effect = [encode_frame(encode_envelope(req)), None, None]

                def execute(item):
                    events.append(item.spec.name)
                    return 0

                with mock.patch.object(rt, "_start_trade_pull", side_effect=fail_seed), \
                        mock.patch.object(rt.pump, "_connect_step", side_effect=connect), \
                        mock.patch.object(rt.dispatcher, "execute_resident", side_effect=execute), \
                        self.assertLogs(rt.log.name, "ERROR") as logs:
                    if after_init:
                        qmt_agent.on_after_init(host, rt=rt)
                    self._fire(host)
                    self._fire(host)
                self.assertEqual(events, ["seed", "connect", "query_account"])
                self.assertEqual(len(logs.output), 1)
                self.assertIn("continuing without pull-diff", logs.output[0])
                self.assertEqual(rt.driver.tick_crashes, 0)

    def test_assist_gates_history_strict_bool_and_debounce(self):
        rt, host = self._boot("assist", FakeScheduler(last_bar=False))
        with mock.patch.object(rt.pump, "step") as step:
            for _ in range(6050):
                qmt_agent.on_tick_main(host, rt=rt)
            host.is_last_bar.return_value = 1
            qmt_agent.on_tick_main(host, rt=rt)
            step.assert_not_called()
            host.is_last_bar.return_value = True
            qmt_agent.on_tick_main(host, rt=rt)
            self.now += 0.004
            qmt_agent.on_tick_main(host, rt=rt)
            step.assert_called_once()
        self.assertEqual(rt.driver.handlebar_ticks, 1)

    def test_assist_without_api_requires_timer_and_exception_disables_assist(self):
        host = FakeScheduler()
        host.is_last_bar = None
        rt, host = self._boot("no-last-bar", host)
        with mock.patch.object(rt.pump, "step") as step:
            qmt_agent.on_tick_main(host, rt=rt)
            step.assert_not_called()
            host.fire()
            self.now += 0.008
            qmt_agent.on_tick_main(host, rt=rt)
            self.assertEqual(step.call_count, 2)
        rt, host = self._boot("bad-last-bar")
        host.is_last_bar.side_effect = ValueError("unavailable")
        with mock.patch.object(rt.pump, "step") as step:
            qmt_agent.on_tick_main(host, rt=rt)
            qmt_agent.on_tick_main(host, rt=rt)
            step.assert_not_called()
        host.is_last_bar.assert_called_once()

    def test_cap_one_agent_stays_full_two_agents_yield(self):
        rt, host = self._boot("cap-one")

        def busy_step(*args):
            self.now += 0.005

        with mock.patch.object(rt.pump, "step", side_effect=busy_step) as step:
            for _ in range(32):
                self._fire(host, 0.0106)
            self.assertEqual(rt.driver.lean_ticks, 0)
            peer, other_host = self._boot("cap-two")
            with mock.patch.object(peer.pump, "step", side_effect=busy_step) as peer_step:
                for _ in range(32):
                    self._fire(host, 0.003)
                    self._fire(other_host, 0.0026)
            profiles = [c[0][1] for c in step.call_args_list + peer_step.call_args_list]
        self.assertIn(driver.LEAN, profiles)
        self.assertGreater(rt.driver.lean_ticks + peer.driver.lean_ticks, 0)
        self.assertEqual(sys._qgw_mthread_used["window_s"], 0.100)

    def test_zero_threads_sleep_and_missing_register_callback(self):
        host = FakeScheduler()
        with mock.patch.object(threading.Thread, "start", side_effect=AssertionError("thread started")) as start, \
                mock.patch.object(time, "sleep", side_effect=AssertionError("sleep called")) as sleep, \
                self.assertLogs("qmt_agent.agent.p1b-zero", "WARNING") as logs:
            begin = time.perf_counter()
            rt, host = self._boot("zero", host, register_callback_arg=7)
            elapsed = time.perf_counter() - begin
            with mock.patch.object(rt.link, "emit_alert") as alert:
                qmt_agent.on_after_init(host, rt=rt)
                self._use_conn(rt)
                host.fire()
                rt.begin_shutdown()
                alert.assert_not_called()
            start.assert_not_called()
            sleep.assert_not_called()
        self.assertLess(elapsed, 0.005)
        self.assertEqual(sum("register_callback unavailable on this host" in line for line in logs.output), 1)
        self.assertNotIn("CALLBACK_ERROR", self._alert_codes(rt))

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
            heapq.heappush(disp._dir_heap, (prio, seq, make(seq, prio)))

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

    def test_cancelled_rpcs_do_not_consume_the_progress_slot_or_tick_quotas(self):
        for prio, quota, lean in ((0, 1, True), (0, 8, False), (2, 4, False), (3, 1, False)):
            with self.subTest(prio=prio, quota=quota, lean=lean):
                rt, _ = self._boot("cancelled-rpc-%d-%d" % (prio, quota))
                disp = rt.dispatcher
                for seq in range(quota + 2):
                    item = SimpleNamespace(seq=seq, prio=prio, cancelled=(seq == 0), coalesce_key=None,
                                           spec=SimpleNamespace(name="test"))
                    heapq.heappush(disp._dir_heap, (prio, seq, item))
                with mock.patch.object(disp, "execute_resident", return_value=0) as execute:
                    # The lean case has exhausted its budget before dispatch and still owes one live urgent RPC.
                    rt.pump._run_timer_rpcs(self.now if lean else self.now + 0.005, lean)
                self.assertEqual([call[0][0].seq for call in execute.call_args_list], list(range(quota + 1)))
                self.assertEqual(rt.pump.rpcs_executed, quota)
                self.assertEqual(disp.peek_resident().seq, quota + 1)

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
