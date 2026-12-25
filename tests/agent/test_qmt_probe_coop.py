"""Offline Phase 0 acceptance tests for the pasteable big-QMT strategies."""

import datetime
import io
import re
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

    def test_02_default_smoke_off_zero_writes(self):
        ns = _load("probe_coop_timer")
        self.assertFalse(ns["ENABLE_ORDER_SMOKE"])
        host = FakeHost(interval_requires_int=True)
        C = self.run_full(host, peer=True)
        self.assertFalse(any(write[0] in ("passorder", "cancel_order") for write in host.writes))
        self.assertEqual(set(self.state(C)["status"]), set(C.ns["_PHASES"][:-1]))
        self.assertNotIn("123456789", self.output())

    def test_03_opt_in_smoke_places_far_price_and_cancels(self):
        host = FakeHost(sync_first_packet=True)
        C = self.run_full(host, ENABLE_ORDER_SMOKE=True)
        self.assertTrue(any(op == "passorder" for op, *_ in host.writes))
        self.assertEqual(
            [args for op, *args in host.writes if op == "cancel_order"],
            [[("fake-order-id", "123456789", "STOCK", C)]],
        )
        self.assertNotIn("123456789", self.output())
