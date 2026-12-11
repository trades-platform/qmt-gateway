"""Offline Phase 0 acceptance tests for the pasteable big-QMT strategies."""

import datetime
import errno
import io
import re
import socket
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

_PROBES = Path(__file__).resolve().parents[2] / "tools" / "qmt_probe"
_EPOCH = 1700000000
_PERIODS = {"1nSecond": 1, "5nMilliSecond": .005, "500nMilliSecond": .5}


def _load(name):
    path = _PROBES / (name + ".py")
    ns = {"__name__": "__" + name + "__"}
    exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), ns)
    return ns


class FakeHost(object):
    """Virtual scheduler: normal callbacks are serial; overrun can inject overlap."""

    def __init__(self, missing=False, ret_type=int, interval_requires_int=False, overrun_policy="skip",
                 cancel_scope="per_C", destructive_global=False, sync_first_packet=False,
                 handlebar_rate=.04, startup_burst=4, populated_dates=True):
        self.now = 0.
        self.cpu = 0.
        self.missing = missing
        self.ret_type = ret_type
        self.interval_requires_int = interval_requires_int
        self.overrun_policy = overrun_policy
        self.cancel_scope = cancel_scope
        self.destructive_global = destructive_global
        self.sync_first_packet = sync_first_packet
        self.handlebar_rate = handlebar_rate
        self.startup_burst = startup_burst
        self.populated_dates = populated_dates
        self.jobs = {}
        self.subs = {}
        self.writes = []
        self.cancels = []
        self.errors = []
        self.contexts = []
        self.current = None
        self.next_id = 0
        self.next_quote = 0.025
        self.next_bar = handlebar_rate
        self.cpu_thread = threading.get_ident()
        self.shared = {}
        self.quote_mark = 0
        self.smoke_order = None

    def clock(self):
        return self.now

    def wall(self):
        return _EPOCH + self.now

    def perf_cpu(self):
        return self.cpu

    def sleep(self, seconds):
        if threading.current_thread().name == "qgwprobe-gil":
            time.sleep(.0001)
        else:
            self.delay(seconds, busy=False)

    def busy(self, ms):
        self.delay(ms / 1000., busy=True)

    def delay(self, duration, busy):
        if threading.get_ident() != self.cpu_thread:
            return  # The nested fire represents a simultaneous second host thread.
        job = self.current
        if job and "overrun:" in (job["name"] or "") and self.overrun_policy == "concurrent" and not job["overlap"]:
            job["overlap"] = True
            thread = threading.Thread(target=job["cb"], args=(job["C"],))
            thread.start()
            thread.join(1)
            if thread.is_alive():
                raise AssertionError("overlap callback did not exit")
        if busy:
            self.cpu += duration
        self.now += duration

    def context(self, ns, backtest=False):
        ns.update(_clock=self.clock, _wall=self.wall, _cpu=self.perf_cpu, _sleep=self.sleep, _busy=self.busy,
                  get_trade_detail_data=self.trade_detail, passorder=self.passorder, cancel=self.cancel_order)
        C = FakeContextInfo(self, ns, backtest)
        self.contexts.append(C)
        return C

    def start(self, C):
        C.in_init = True
        C.ns["init"](C)
        C.in_init = False
        C.running = not C.do_back_test
        if C.running:
            C.ns["after_init"](C)
            for _ in range(self.startup_burst if self.handlebar_rate else 0):
                C.ns["handlebar"](C)

    def stop(self, C):
        C.ns["stop"](C)
        C.running = False

    def add(self, C, cb, interval, name, repeat, due, runtime=False):
        self.next_id += 1
        ident = self.next_id
        self.jobs[ident] = dict(C=C, cb=cb, iv=interval, name=name, repeat=repeat, due=due,
                                runtime=runtime, overlap=False)
        return ident

    def cancel_timer(self, C, target):
        self.cancels.append((C, target))
        matches = [ident for ident, job in self.jobs.items()
                   if not job["runtime"] and (ident == target or job["name"] == target)
                   and (job["C"] is C or self.cancel_scope == "global")]
        for ident in matches:
            del self.jobs[ident]
        return bool(matches)

    def subscribe(self, C, symbols, cb):
        self.next_id += 1
        self.subs[self.next_id] = (C, symbols, cb)
        self.writes.append(("sub", C, self.next_id))
        if self.sync_first_packet:
            cb({symbol: {"time": self.now} for symbol in symbols})
        return self.next_id

    def unsubscribe(self, C, sid):
        self.writes.append(("unsub", C, sid))
        entry = self.subs.get(sid)
        if entry is not None and (entry[0] is C or self.cancel_scope == "global"):
            del self.subs[sid]
            return True
        return False

    def passorder(self, *args):
        self.writes.append(("passorder", args))
        self.smoke_order = mock.Mock(m_strOrderSysID="fake-order-id", m_strRemark=args[-2], m_strAccountID=args[2])
        context = args[-1]
        context.ns["order_callback"](context, self.smoke_order)

    def cancel_order(self, *args):
        self.writes.append(("cancel_order", args))

    def trade_detail(self, *args):
        if args[2] == "ACCOUNT":
            return [{"m_strAccountID": "123456789"}]
        return [self.smoke_order] if self.smoke_order is not None and args[2] == "ORDER" else []

    def cache(self, C, kind):
        if kind != "order":
            return []
        if self.destructive_global:
            out = self.shared.get(kind, [])
            self.shared[kind] = []
            return out
        return [self.smoke_order] if self.smoke_order is not None else [
            {"m_strOrderSysID": "1", "m_strRemark": "fake-order"}]

    def advance(self, seconds):
        end = self.now + seconds
        while True:
            due, ident = min(((j["due"], i) for i, j in self.jobs.items()), default=(float("inf"), None))
            if self.handlebar_rate and self.next_bar <= min(end, due, self.next_quote):
                self.now = max(self.now, self.next_bar)
                self.next_bar = self.now + self.handlebar_rate
                for C in self.contexts:
                    if C.running:
                        C.ns["handlebar"](C)
                continue
            if self.next_quote <= min(end, due):
                self.now = max(self.now, self.next_quote)
                self.quote_mark += 1
                self.next_quote = self.now + .025
                for _, symbols, cb in list(self.subs.values()):
                    cb({sym: {"time": self.now} for sym in symbols})
                continue
            if due > end:
                break
            self.now = max(self.now, due)
            job = self.current = self.jobs[ident]
            try:
                job["cb"](job["C"])
            except ValueError as exc:
                self.errors.append(exc)
            finally:
                self.current = None
            if ident in self.jobs:
                if job["repeat"] == 1:
                    del self.jobs[ident]
                else:
                    if job["repeat"] > 1:
                        job["repeat"] -= 1
                    overrun = "overrun:" in (job["name"] or "")
                    if overrun and self.overrun_policy == "catchup":
                        # A finite backlog: keep at most 100ms of missed deadlines.
                        job["due"] = max(self.now - .1, due + job["iv"])
                    else:
                        job["due"] = max(self.now, due) + job["iv"]
        self.now = max(self.now, end)


class FakeContextInfo(object):
    def __init__(self, host, ns, backtest):
        self.host, self.ns = host, ns
        self.do_back_test = backtest
        self.context = None
        self.in_init = self.running = False
        self.bars = 0
        if host.missing:
            self.schedule_run = None

    def schedule_run(self, cb, first, repeat, interval, name):
        """schedule_run(cb, first, repeat, interval, name)"""
        if self.host.interval_requires_int and not isinstance(interval, int):
            raise TypeError("integer interval required")
        if isinstance(first, str):
            first = datetime.datetime.strptime(first, "%Y%m%d%H%M%S")
        due = max(self.host.now + .001, first.timestamp() - _EPOCH)
        iv = interval / 1000. if isinstance(interval, int) else interval.total_seconds()
        self.host.writes.append(("schedule", name))
        ident = self.host.add(self, cb, iv, name, repeat, due)
        return self.host.ret_type(ident)

    def cancel_schedule_run(self, target):
        return self.host.cancel_timer(self, target)

    cancel_scheduled_run = cancel_schedule_run

    def run_time(self, name, period, start):
        self.host.writes.append(("runtime", name, period))
        return self.host.add(self, self.ns[name], _PERIODS[period], name, -1,
                             self.host.now + _PERIODS[period], runtime=True)

    def set_account(self, acc):
        self.host.writes.append(("set_account", acc))

    def set_auto_trade_callback(self, enabled):
        self.host.writes.append(("auto", enabled))
        return True

    def register_callback(self, arg):
        self.host.writes.append(("register", arg))
        return True

    def subscribe_quote(self, symbol, period, dividend, *args):
        return self.host.subscribe(self, [symbol], args[-1])

    def subscribe_whole_quote(self, symbols, cb):
        return self.host.subscribe(self, symbols, cb)

    def unsubscribe_quote(self, sid):
        return self.host.unsubscribe(self, sid)

    def get_full_tick(self, symbols):
        return {sym: {"time": self.host.quote_mark} for sym in symbols}

    def get_trading_dates(self, *args):
        return [] if self.in_init or not self.host.populated_dates else ["20261102"]

    def get_market_data_ex(self, *args):
        return {} if self.in_init else {"600000.SH": []}

    def get_instrument_detail(self, symbol):
        return {"InstrumentID": symbol} if not self.in_init else None

    def get_order_callback_cache(self):
        return self.host.cache(self, "order")

    def get_deal_callback_cache(self):
        return self.host.cache(self, "deal")

    def get_ordererror_callback_cache(self):
        return self.host.cache(self, "ordererror")

    def is_last_bar(self):
        self.bars += 1
        return self.bars >= 4


class _FakeProbeOv(object):
    event = 11

    def __init__(self, calls):
        self.calls = calls

    def cancel(self):
        self.calls.append("cancel")

    def GetOverlappedResult(self, wait):
        self.calls.append("result")
        return 0, 995


class _FakeProbeWinapi(object):
    PIPE_ACCESS_DUPLEX = 3
    FILE_FLAG_OVERLAPPED = 0x40000000
    NULL = 0

    def __init__(self, settle_rc, available):
        self.calls = []
        self.wait_ms = []
        self.settle_rc = settle_rc
        self.available = available
        self.opened = False

    def CreateNamedPipe(self, *args):
        self.calls.append("create")
        return 77

    def ConnectNamedPipe(self, h, overlapped=True):
        self.calls.append("connect")
        return _FakeProbeOv(self.calls)

    def CreateFile(self, path, *args):
        self.calls.append("open")
        if path.endswith("-missing"):
            raise OSError(2, "missing")
        if self.available and not self.opened:
            self.opened = True
            return 88
        raise OSError(231 if self.opened else 5, "unavailable")

    def WaitForSingleObject(self, event, ms):
        self.calls.append("wait")
        self.wait_ms.append(ms)
        return self.settle_rc

    def CloseHandle(self, handle):
        self.calls.append(("close", handle))


class TestCoopProbe(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        self.patch("stdout", self.out)
        for attr in ("_qgw_probe_coop", "_qgw_probe_coop_parked"):
            self.patch(attr, None, create=True)

    def patch(self, attr, value, **kwargs):
        patcher = mock.patch.object(sys, attr, value, **kwargs)
        patcher.start()
        self.addCleanup(patcher.stop)

    def main(self, host, **overrides):
        ns = _load("probe_coop_timer")
        ns.update(CTL_INTERVAL_MS=20, IDLE_BASELINE_S=.15, FIDELITY_S=.16, OVERRUN_S=.12, RECOVERY_S=.11,
                  CANCEL_OBSERVE_S=.12, EXC_S=.12, REENTRY_S=.24, CONNECT_DEADLINE_S=.30, TCP_BLACKHOLE=None,
                  QUOTES_S=.8, CACHE_S=1.2, GIL_S=.28, RUNTIME_MS_S=.62, ACCOUNTS=[("123456789", "STOCK")])
        ns.update(overrides)
        return host.context(ns)

    def peer(self, host, **overrides):
        ns = _load("probe_coop_peer")
        ns.update(PEER_TIMER_MS=10, PEER_REPORT_S=5, PEER_WORK_MS=25, ACCOUNTS=[("123456789", "STOCK")])
        ns.update(overrides)
        C = host.context(ns)
        host.start(C)
        return C

    def output(self):
        return self.out.getvalue()

    def run_full(self, host, peer=False, **overrides):
        if peer:
            self.peer(host)
        C = self.main(host, **overrides)
        host.start(C)
        self.finish_phases(host, C)
        if not overrides.get("ENABLE_ORDER_SMOKE"):
            self.assertFalse(any(write[0] in ("passorder", "cancel_order") for write in host.writes))
        return C

    def finish_phases(self, host, C):
        for _ in range(220):
            if self.state(C)["summary"]:
                break
            host.advance(.25)
        self.assertIn("reason=phases_done", self.output(), self.output()[-4500:])

    def state(self, C):
        return sys._qgw_probe_coop["states"][C.ns["_GEN"]]

    def row(self, label):
        pattern = r"^\[PROBE_COOP\] " + re.escape(label) + r"(?: |$).*"
        matches = re.findall(pattern, self.output(), re.MULTILINE)
        self.assertTrue(matches, self.output()[-4500:])
        return matches[-1]

    def test_01_backtest_refused_without_effects(self):
        host = FakeHost()
        for script in ("probe_coop_timer", "probe_coop_peer"):
            host.start(host.context(_load(script), backtest=True))
        self.assertEqual(host.jobs, {})
        self.assertEqual(host.writes, [])
        self.assertIsNone(sys._qgw_probe_coop)
        self.assertEqual(self.output().count("refused do_back_test=True"), 2)

    def test_02_init_installs_only_control_and_zombie(self):
        host = FakeHost()
        C = self.main(host)
        host.start(C)
        self.assertEqual({job["name"] for job in host.jobs.values()}, {"qgwprobe:1:ctl", "qgwprobe:1:zombie"})
        self.assertEqual(self.state(C)["init_ms"], 0)
        self.assertEqual(self.state(C)["phase"], -1)
        self.assertFalse(any(write[0] in ("passorder", "cancel_order") for write in host.writes))

    def test_03_full_dual_strategy_summary_and_decision(self):
        host = FakeHost(interval_requires_int=True)
        C = self.run_full(host, peer=True)
        output = self.output()
        self.assertTrue(all(len(line) <= 400 for line in output.splitlines()))
        body = re.search(r"SUMMARY gen=1 v=1 reason=phases_done.*?END SUMMARY gen=1", output, re.S).group(0)
        ids = re.findall(r"^\[PROBE_COOP\] (env|P0-\d+|P-05|whole|peer|XREF|DECISION)(?= )", body, re.M)
        expected = ["env", "P-05", "whole", "peer", "XREF", "DECISION"] + ["P0-%d" % n for n in range(1, 17)]
        self.assertCountEqual(ids, expected + ["P0-2"] * 3 + ["P0-3"])
        self.assertRegex(self.row("DECISION"), r"driver=timer timer_interval_ms=5 cancel_by=id "
                         r"name_scope=\S+ connect=\S+ tcm_timer=hybrid handlebar_assist=on register_callback=\S+$")
        self.assertRegex(self.row("P0-1"), r"iv_form=int .*repeat3_fires=.*closure_dt:3")
        self.assertTrue(all(form["n"] == 3 for form in self.state(C)["forms"]))
        self.assertIn("after_init=1", self.row("P0-9"))
        self.assertIn("rt5 n=", self.row("P0-12"))
        self.assertIn("peer_after_main_unsub=yes", self.row("whole"))
        self.assertIn("[PROBE_COOP_PEER] ===== SUMMARY", output)
        self.assertEqual(set(self.state(C)["status"]), set(C.ns["_PHASES"][:-1]))
        self.assertEqual({job["name"] for job in host.jobs.values() if job["C"] is C and not job["runtime"]},
                         {"qgwprobe:1:zombie"})

    def test_04_runtime_fallback_and_skipped_phases(self):
        host = FakeHost(missing=True)
        C = self.run_full(host, GIL_S=.2, QUOTES_S=.2, CONNECT_DEADLINE_S=2, RUNTIME_MS_S=1.2)
        self.assertEqual(self.state(C)["mode"], "run_time")
        self.assertRegex(self.row("P0-1"), r"schedule_run=- .*ret_type=skipped\(schedule_run\)")
        self.assertIn("status=skipped(schedule_run)", self.row("P0-2"))
        self.assertIn("status=skipped(schedule_run)", self.row("P0-3"))
        self.assertIn("driver=run_time", self.row("DECISION"))
        host.advance(1.1)
        self.assertGreater(self.state(C)["post_phase_calls"], 0)

    def test_05_overrun_catchup_and_overlap(self):
        for policy, field in (("catchup", "catchup_burst_500ms"), ("concurrent", "concurrent")):
            with self.subTest(policy=policy):
                sys._qgw_probe_coop = None
                self.out.seek(0)
                self.out.truncate()
                self.run_full(FakeHost(overrun_policy=policy))
                self.assertRegex(self.row("P0-3"), r"%s=[1-9]\d*" % field)

    def test_06_peer_cancel_name_and_id_scope(self):
        for scope, label in (("global", "process_global"), ("per_C", "per_strategy")):
            with self.subTest(scope=scope):
                sys._qgw_probe_coop = None
                self.out.seek(0)
                self.out.truncate()
                host = FakeHost(cancel_scope=scope)
                self.run_full(host, peer=True)
                self.assertIn("name_scope=%s id_scope=%s" % (label, label), self.row("P0-5"))

    def test_07_destructive_shared_cache_prefers_hooks(self):
        host = FakeHost(destructive_global=True)
        C = self.main(host)
        peer = self.peer(host)
        read = host.cache
        injected = []

        def cache(context, kind):
            if context is C and kind == "order" and self.state(C)["phase"] == 9 and not injected:
                injected.append(True)
                host.shared["order"] = [{"m_strOrderSysID": "1", "m_strRemark": "fake-order",
                                         "m_strAccountID": "123456789"}]
            return read(context, kind)

        host.start(C)
        with mock.patch.object(host, "cache", side_effect=cache):
            self.finish_phases(host, C)
        self.assertIn("scope=process_global cross_steal=yes", self.row("P0-8"))
        self.assertIn("tcm_timer=hooks", self.row("DECISION"))
        self.assertGreater(sys._qgw_probe_coop["peer_states"][peer.ns["_PGEN"]]["destructive_votes"], 0)
        self.assertNotIn("fake-order", self.output())

    def test_08_synchronous_quote_reentry_and_opt_in_smoke(self):
        host = FakeHost(sync_first_packet=True)
        C = self.run_full(host, ENABLE_ORDER_SMOKE=True)
        self.assertIn("sync_quote_first_packet=yes", self.row("P0-4"))
        self.assertRegex(self.row("P0-4"), r"subscribe_quote:quote:[1-9]")
        self.assertEqual([args for op, *args in host.writes if op == "cancel_order"],
                         [[("fake-order-id", "123456789", "STOCK", C)]])
        self.assertRegex(self.row("P0-10"), r"order_cb_lat_ms=0.00 cache_lat_ms=\d+\.\d+ detail_lat_ms=\d+\.\d+")
        self.assertNotIn("123456789", self.output())

    def test_09_stop_and_previous_generation_cleanup(self):
        host = FakeHost(cancel_scope="global")
        old = self.main(host)
        host.start(old)
        host.advance(.15)
        old_timer = self.state(old)["zombie"]["id"]
        host.stop(old)
        self.assertIn("===== STOP gen=1 =====", self.output())
        self.assertIn("reason=stop", self.output())
        self.assertIn("status=not_run", self.row("P0-3"))
        self.assertEqual(set(host.jobs), {old_timer})
        host.advance(.3)
        new = self.main(host)
        host.start(new)
        host.advance(2.25)
        self.assertIn((new, old_timer), host.cancels)
        self.assertNotIn(old_timer, host.jobs)
        self.assertIn("prev_zombie_alive=yes", self.row("PREV prev_gen=1"))
        host.stop(new)
        prev = self.row("P0-6 prev_gen=1")
        self.assertIn("prev_stop_before_init=yes", prev)
        self.assertIn("prev_zombie_alive=yes", prev)
        self.assertIn("cross_C_cancel=True/yes", prev)
        self.assertRegex(prev, r"prev_zombie_fires_after_stop=[1-9]\d*")

    def test_10_host_can_continue_after_callback_exception(self):
        host = FakeHost()
        self.run_full(host)
        self.assertEqual(len(host.errors), 1)
        self.assertRegex(self.row("P0-15"), r"continued=yes fires_after=[1-9]\d*")

    def test_11_real_tcp_loopback_and_fake_winapi_w6(self):
        if sys.platform != "win32":
            import select

            ns = _load("probe_coop_timer")
            data = {"select_fn": select.select}
            ns["TCP_BLACKHOLE"] = None
            p = {}
            st = {"gen": 99, "connect": data}
            for _ in range(150):
                ns["_connect_step"](st, p)
                if p.get("done"):
                    break
                time.sleep(.01)
            self.assertTrue(p.get("done"))
            self.assertEqual(data["tcp_ok"]["terminal"], "connected")
            self.assertEqual(data["tcp_refused"]["terminal"], "failed")
            labels = [label for label, _ in data["calls"]]
            self.assertEqual(labels.count("connect_ex"), 2)
            self.assertIn(data["tcp_refused"]["ready_errno"], (errno.ECONNREFUSED, 10061))
            self.assertTrue(data["select_ok"])
            self.assertEqual(data["tcp_blackhole"]["terminal"], "skipped")
            self.assertLess(data["max_us"], 50000)
            self.assertEqual(data["npipe"]["ok"], "skipped(non-win32)")
            classify = ns["_classify_connect_rc"]
            self.assertEqual(classify(errno.EISCONN), "connected")
            self.assertEqual(classify(errno.EINPROGRESS), "pending")
            self.assertEqual(classify(10022), "failed")
            self.assertEqual(classify(10056), "connected")
        for wait, available in ((0, True), (0, False), (258, False)):
            with self.subTest(wait=wait, available=available):
                ns = _load("probe_coop_timer")
                fake = _FakeProbeWinapi(wait, available)
                host = FakeHost()
                ns["_clock"] = host.clock
                data = {"tcp_max_us": 200}
                wait_fn = fake.WaitForSingleObject

                def slow_wait(event, ms):
                    host.sleep(.025)
                    return wait_fn(event, ms)

                with mock.patch.dict(sys.modules, {"_winapi": fake}), mock.patch.object(sys, "platform", "win32"):
                    with mock.patch.object(fake, "WaitForSingleObject", side_effect=slow_wait):
                        result = ns["_npipe_probe"](1, data)
                self.assertTrue(result["none"].startswith("2/"))
                self.assertEqual(len(fake.wait_ms), 1)
                self.assertGreater(fake.wait_ms[0], 0)
                self.assertLessEqual(fake.wait_ms[0], 100)
                self.assertAlmostEqual(data["max_us"], 25000)
                self.assertEqual(data["tcp_max_us"], 200)
                self.assertLess(fake.calls.index("cancel"), fake.calls.index("wait"))
                if wait:
                    self.assertNotIn("result", fake.calls)
                    self.assertNotIn(("close", 77), fake.calls)
                    self.assertEqual(ns["_PROBE_PARKED"][-1][1], 77)
                else:
                    self.assertLess(fake.calls.index("wait"), fake.calls.index("result"))
                    self.assertLess(fake.calls.index("result"), fake.calls.index(("close", 77)))
                if available:
                    self.assertTrue(result["busy"].startswith("231/"))
                    self.assertIn(("close", 88), fake.calls)

    def test_12_strategy_readonly_v15_v16_v17(self):
        host = FakeHost(startup_burst=0)
        ns = _load("probe_strategy")
        ns["ACCOUNTS"] = [("123456789", "STOCK")]
        C = host.context(ns)
        C.context = FakeContextInfo(host, ns, False)

        def surprise(*args):
            raise AssertionError("V-15 must inspect without invoking")
        surprise.__doc__ = "abc" * 80
        ns["set_auto_trade_callback"] = surprise
        host.start(C)
        for _ in range(5):
            ns["handlebar"](C)
        output = self.output()
        self.assertEqual(len(re.findall(r"\[V-15\]", output)), 21)
        self.assertIn("[V-15] C.schedule_run present=True", output)
        self.assertIn("[V-15] CTX.cancel_scheduled_run present=True", output)
        self.assertIn("[V-15] G.set_auto_trade_callback present=True doc=%r" % surprise.__doc__[:200], output)
        self.assertNotIn(surprise.__doc__, output)
        self.assertIn("[V-16] thread_id=", output)
        self.assertIn("[V-08] phase=init C.get_trading_dates sample=[]", output)
        self.assertIn("[V-08] phase=after_init CTX.get_trading_dates sample=['20261102']", output)
        self.assertEqual(len(re.findall(r"\[V-17\]", output)), 4)
        self.assertRegex(output, r"\[V-17\] call=4 is_last_bar=True cost_us=\d+\.\d+ before_true=3")
        self.assertEqual(host.jobs, {})
        self.assertEqual(host.writes, [])

    def test_13_slow_localhost_resolution_does_not_change_select_decision(self):
        host = FakeHost()

        def getaddrinfo(name, port, family, socktype):
            if name == "localhost":
                host.sleep(.025)
            return [(family, socktype, 6, "", ("127.0.0.1", port))]

        C = self.main(host)
        # Keep this DNS timing test independent of actual Winsock SYN retry time. Real refusal is
        # exercised separately in test_11 on Linux and test_phase1a on both platforms.
        from select import select
        import select as select_module

        clients = []

        def new_case(call, case, name):
            client = mock.Mock()
            client.connect_ex.return_value = errno.EINPROGRESS
            client.getsockopt.return_value = 0 if name == "tcp_ok" else errno.ECONNREFUSED
            clients.append(client)
            case.update(client=client, target=("127.0.0.1", 9))
            if name == "tcp_ok":
                case["accepted"] = mock.Mock()

        def readiness(readers, writers, errors, timeout):
            if writers and writers[0] in clients:
                return [], writers, []
            return select(readers, writers, errors, timeout)

        C.ns["_new_tcp_case"] = new_case
        with mock.patch.object(socket, "getaddrinfo", side_effect=getaddrinfo), \
                mock.patch.object(select_module, "select", side_effect=readiness):
            host.start(C)
            self.finish_phases(host, C)
        data = self.state(C)["connect"]
        self.assertTrue(data["select_ok"])
        self.assertEqual(len(data["gai_localhost"]), 5)
        self.assertGreater(data["max_us"], 1000)
        self.assertLessEqual(data["tcp_max_us"], 1000)
        row = self.row("P0-11")
        self.assertIn("gai_localhost_us=25000.00", row)
        self.assertIn("tcp_max_us=0.00", row)
        self.assertLessEqual(len(row), 400)
        self.assertIn("connect=select", self.row("DECISION"))

    def test_p0_11b_synchronous_refusal_keeps_errno(self):
        ns = _load("probe_coop_timer")
        client = mock.Mock()
        client.connect_ex.return_value = 10061
        ns["_new_tcp_case"] = lambda call, case, name: case.update(client=client, target=("127.0.0.1", 9))
        poll = mock.Mock()
        case = {}
        self.assertTrue(ns["_tcp_step"]({"select_fn": poll}, case, "tcp_refused"))
        self.assertEqual(case["terminal"], "failed")
        self.assertEqual(case["ready_errno"], 10061)
        client.connect_ex.assert_called_once()
        client.getsockopt.assert_not_called()
        poll.assert_not_called()

    def test_p0_11b_refusal_can_take_over_one_second_but_blackhole_cannot(self):
        ns = _load("probe_coop_timer")
        host = FakeHost()
        ns["_clock"] = host.clock

        def new_case(call, case, name):
            case.update(client=client, target=("127.0.0.1", 9))

        ns["_new_tcp_case"] = new_case
        for name in ("tcp_refused", "tcp_blackhole"):
            with self.subTest(name=name):
                client = mock.Mock()
                client.connect_ex.return_value = 10035
                client.getsockopt.return_value = 10061
                poll = mock.Mock(return_value=([], [], []))
                data, case = {"select_fn": poll}, {}
                step = ns["_tcp_step"]
                self.assertFalse(step(data, case, name))
                host.sleep(0.9)
                self.assertFalse(step(data, case, name))
                host.sleep(0.2)
                if name == "tcp_refused":
                    self.assertFalse(step(data, case, name))
                    host.sleep(1)
                    poll.return_value = ([], [], [client])
                    self.assertTrue(step(data, case, name))
                    self.assertEqual(case["seq"], ["10035/n/a", "x:10061"])
                    self.assertEqual(case["terminal"], "failed")
                    client.getsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_ERROR)
                else:
                    self.assertTrue(step(data, case, name))
                    self.assertEqual(case["terminal"], "deadline")
                    client.getsockopt.assert_not_called()
                client.connect_ex.assert_called_once()
                for call in poll.call_args_list:
                    self.assertEqual(call[0], ([], [client], [client], 0))

    def test_14_cache_waits_for_a_recheck_and_requires_common_account_evidence(self):
        shared, different = ("123456789", "STOCK"), ("129999989", "STOCK")
        cases = (
            ("next_read", [shared], [shared], shared[0], 2, 1.6),
            ("later_read", [shared], [shared], shared[0], 3, 1.6),
            ("no_recheck", [shared], [shared], shared[0], None, .2),
            ("different_accounts_same_mask", [shared], [different], different[0], None, 1.6),
            ("row_outside_overlap", [shared], [shared, different], different[0], None, 1.6),
        )
        for name, main_accounts, peer_accounts, row_account, main_read, duration in cases:
            with self.subTest(case=name):
                sys._qgw_probe_coop = None
                self.out.seek(0)
                self.out.truncate()
                host = FakeHost()
                C = self.main(host, ACCOUNTS=main_accounts, CACHE_S=duration)
                peer = self.peer(host, ACCOUNTS=peer_accounts)
                order = {"m_strOrderSysID": "staggered", "m_strAccountID": row_account}
                reads = {C: 0, peer: 0}
                seen = []

                def cache(context, kind):
                    if kind != "order" or self.state(C)["phase"] != 9:
                        return []
                    reads[context] += 1
                    if reads[context] == (1 if context is peer else main_read):
                        seen.append(context)
                        return [order]
                    return []

                host.start(C)
                with mock.patch.object(host, "cache", side_effect=cache):
                    self.finish_phases(host, C)
                self.assertEqual(seen, [peer, C] if main_read else [peer])
                expected = "no" if main_read else "unknown"
                self.assertRegex(self.row("P0-8"), r"scope=unknown cross_steal=%s\b" % expected)
                self.assertIn("tcm_timer=%s" % ("hybrid" if main_read else "unknown"), self.row("DECISION"))
                self.assertEqual(sys._qgw_probe_coop["peer_states"][peer.ns["_PGEN"]]["destructive_votes"], 0)
                self.assertNotIn(row_account, self.output())

    def test_15_main_init_uses_two_seconds_after_peer_block_but_not_concurrent_start(self):
        for delay, result in ((.2, "yes"), (2.1, "no"), (-.2, "no")):
            with self.subTest(delay=delay):
                sys._qgw_probe_coop = None
                self.out.seek(0)
                self.out.truncate()
                host = FakeHost()
                self.peer(host, PEER_BLOCK_INIT_S=1)
                host.advance(max(delay, 0))
                C = self.main(host)
                if delay < 0:
                    # Replay A's init timestamp inside the already recorded peer block window.
                    C.ns["_wall"] = lambda: host.wall() + delay
                host.start(C)
                C.ns["_wall"] = host.wall
                host.stop(C)
                self.assertIn("main_init_blocked_by_peer=%s" % result, self.row("P0-7"))
                self.assertIn("main_init_after_peer_ms=%.2f" % (delay * 1000), self.row("P0-7"))
