# -*- coding: utf-8 -*-
"""Resident pump drivers and the process-wide host thread budget (ABI v1)."""

from collections import deque
from contextlib import contextmanager
from datetime import datetime, timedelta
import logging
from statistics import median
import sys
import threading
import time
import weakref

from qmt_agent.compat import mono
from qmt_agent.config import is_active_timer
from qmt_agent.constants import (
    ALERT_MTHREAD_CONTENTION,
    ALERT_TICK_STARVED,
    ALERT_TIMER_DRIVER_DEGRADED,
    ALERT_TIMER_TRADE_CONTEXT,
)
from qmt_agent.lease import _table_lock

BLOCKING, TIMER, LEAN = "blocking", "timer", "lean"
SCHEDULER_SOURCES = ("timer", "run_time")
CTX_ALERT_INTERVAL_S = 60.0
CRASH_WINDOW_S = 60.0
CRASH_MAX = 10
MTHREAD_WINDOW_S = 0.100
SAMPLE_WINDOW = 120
STARVE_GAP_MS = 1000
STARVE_CREDIT_MIN_MS = 250


def _blocking_crash_backoff():
    time.sleep(0.05)


def _shared(name, make):
    obj = sys.__dict__.get(name)
    if obj is None:
        with _table_lock():
            obj = sys.__dict__.get(name)
            if obj is None:
                obj = make()
                setattr(sys, name, obj)
    return obj


@contextmanager
def pump_gate(pump):
    gate = _shared("_qgw_in_pump", lambda: {
        "lock": threading.Lock(), "owner": None, "agent": None, "since": 0.0, "skips": 0,
    })
    ident = threading.get_ident()
    if not gate["lock"].acquire(False):
        gate["skips"] += 1
        pump.gate_skips += 1
        if gate["owner"] == ident:
            pump.reentry_skips += 1
        yield False
        return
    try:
        gate.update(owner=ident, agent=pump.config.agent_id, since=mono())
        yield True
    finally:
        gate.update(owner=None, agent=None, since=0.0)
        gate["lock"].release()


def _mthread_window():
    return _shared("_qgw_mthread_used", lambda: {
        "lock": threading.Lock(), "win": deque(), "window_s": MTHREAD_WINDOW_S,
    })


def _expire(window, now):
    win = window["win"]
    cutoff = now - window["window_s"]
    while win and win[0][0] < cutoff:
        win.popleft()
    return win


def mthread_note(dur_s, now):
    window = _mthread_window()
    with window["lock"]:
        _expire(window, now).append((now, dur_s))


def mthread_used(now):
    window = _mthread_window()
    with window["lock"]:
        return sum(dur for _, dur in _expire(window, now))


def _stats(samples):
    values = sorted(samples)
    if not values:
        return {"p50": 0.0, "p99": 0.0, "max": 0.0}
    return {"p50": median(values), "p99": values[int(len(values) * 0.99)], "max": values[-1]}


def _record_crash(pump, now):
    pump.log.exception("resident pump tick failed")
    try:
        pump._disconnect("pump_exception")
    except Exception:
        pass
    pump.crashes.append(now)
    while pump.crashes and now - pump.crashes[0] > CRASH_WINDOW_S:
        pump.crashes.popleft()
    if len(pump.crashes) <= CRASH_MAX:
        return True
    pump.exit_reason = "crash_loop"
    msg = ("[qmt_agent] CRITICAL: resident pump crashed %d times within %ds; agent %s stopped, "
           "manual restart required" % (len(pump.crashes), int(CRASH_WINDOW_S), pump.config.agent_id))
    pump.log.critical(msg)
    try:
        print(msg)
    except Exception:
        pass
    try:
        pump.rt.begin_shutdown("pump_crash_loop")
    except Exception:
        pump.log.exception("resident crash shutdown failed")
    return False


class BlockingDriver(object):
    def __init__(self, pump):
        self.pump = pump

    def stats(self):
        cfg = self.pump.config
        return {"kind": BLOCKING if cfg.resident_blocking else cfg.resident_driver, "ticks": self.pump.ticks,
                "gate_skips": self.pump.gate_skips, "reentry_skips": self.pump.reentry_skips}

    def run_forever(self):
        """Block the calling (big-QMT init) thread until stopped or superseded; returns the exit reason."""
        pump = self.pump
        if pump.running:
            raise RuntimeError("resident pump is already running")
        rt = pump.rt
        pump.running = True
        pump._exit_event.clear()
        rt.main_thread_ident = threading.get_ident()
        try:
            while True:
                try:
                    if not pump.pump_once(idle_on_gate_miss=True):
                        break
                except Exception:
                    if not self._on_tick_crash():
                        break
        except BaseException:
            # KeyboardInterrupt/SystemExit (e.g. engine-forced strategy stop) are never swallowed.
            if pump.exit_reason is None:
                pump.exit_reason = "interrupted"
            raise
        finally:
            try:
                self.finalize()
            finally:
                pump.running = False
                pump._exit_event.set()
        return pump.exit_reason

    def _on_tick_crash(self):
        if not _record_crash(self.pump, mono()):
            return False
        _blocking_crash_backoff()
        return True

    def finalize(self):
        """Owner-thread cleanup once the pump stops (idempotent)."""
        pump = self.pump
        if pump.finalized:
            return
        pump.finalized = True
        if pump.exit_reason is None:
            pump.exit_reason = pump._lease_exit_reason()
        pump._disconnect("shutdown", quiet=True)
        rt = pump.rt
        if not rt._stopping:
            rt.begin_shutdown(pump.exit_reason)
        # A foreign-thread stop() leaves live quote subscriptions to us: release them here on the M thread
        # (ContextInfo still valid) within quote_release_budget_ms, then reclaim same-C orphans.
        try:
            rt.release_resident_subscriptions()
        except Exception:
            pump.log.exception("resident finalize: quote subscription release failed")
        rt.finalize_resident()


class TimerDriver(object):
    """Drive the transport and host API on the original ContextInfo thread."""

    def __init__(self, pump):
        self.pump = pump
        self.rt = pump.rt
        self.config = pump.config
        self.backend = self.rt.backend
        self.timer_id = None
        self.timer_name = "qgw:%s:g%d:%s" % (
            self.config.agent_id, self.rt.lease_gen, self.rt.instance_id[:8],
        )
        self.timer_api = None
        self.timer_layer = None
        self.timer_form = None
        self.fallback = None
        self._degraded = False
        self._installing = False
        self._assist = self.config.handlebar_assist
        self._has_last_bar = None
        self.period_ms = max(15.6, self.config.timer_interval_ms)
        self.prev_start = self.prev_end = None
        self.gaps = deque(maxlen=SAMPLE_WINDOW)
        self.idles = deque(maxlen=SAMPLE_WINDOW)
        self.durations = deque(maxlen=SAMPLE_WINDOW)
        self.ticks = self.timer_ticks = self.handlebar_ticks = 0
        self.lean_ticks = self.overruns = self.tick_crashes = 0
        self.starved_ticks = self.starved_s = self.credit_applied_s = 0
        self.throttled = False
        self.contention_since = self._quiet_since = None
        self._starve_alert_at = self._contention_alert_at = float("-inf")
        self.crash_backoff_until = 0
        self.cancel = dict(stop_false=0, self_ok=0, self_false=0, supersede_old=None, supersede_new=None)
        self._retry_id = None
        self._self_cancel_attempted = False
        self.zombie_ticks = 0
        self._predecessor = None
        self.call_ctx = {"callback": 0, "boot": 0, "misses": 0}
        self._ctx_alert_at = float("-inf")
        self._bind_ctx = getattr(self.backend, "bind_call_context", None)
        self._ctx_misses = getattr(self.backend, "call_context_misses", None)

    def install(self, register_run_time):
        if self.timer_api == "schedule_run" or self._installing or not self.pump.lease_active():
            return
        self._installing = True
        try:
            self._install(register_run_time)
        finally:
            self._installing = False

    def _install(self, register_run_time):
        cfg = self.config
        interval = timedelta(milliseconds=cfg.timer_interval_ms)
        start = datetime.now() + timedelta(milliseconds=cfg.timer_first_delay_ms)
        try:
            timer_id = self.backend.schedule_timer(self._tick_cb, start, interval, self.timer_name)
            if not isinstance(timer_id, int) or isinstance(timer_id, bool):
                raise RuntimeError("invalid timer id")
        except Exception as exc:
            self.pump.log.debug("schedule_run install failed: %s", exc)
        else:
            self.timer_id = timer_id
            self.timer_api = "schedule_run"
            self.timer_layer = "C"
            form = getattr(self.backend, "schedule_timer_form", None)
            if form is not None:
                _, self.timer_form = form()
            self.fallback = None
            if not self.pump.lease_active():
                self._self_cancel()
            elif self._degraded:
                self._degraded = False
                self.rt.log.info("schedule_run recovered; installed timer id=%s", timer_id)
            return
        if self.timer_api == "run_time":
            return
        if not self.pump.lease_active():
            return
        if cfg.timer_fallback == "run_time":
            try:
                register_run_time()
                self.timer_api = "run_time"
            except Exception as exc:
                self.pump.log.debug("run_time fallback failed: %s", exc)
        if self.timer_api != "run_time":
            self.timer_api = "handlebar" if cfg.timer_fallback != "none" and self._assist else None
        self.fallback = self.timer_api or "none"
        if self.timer_api is None and cfg.allow_blocking_fallback:
            self.fallback = "blocking"
        if not self._degraded:
            self._degraded = True
            msg = "schedule_run unavailable; timer fallback=%s" % self.fallback
            self.rt.log.critical(msg)
            self.rt.queue_alert(ALERT_TIMER_DRIVER_DEGRADED, msg=msg, level="CRITICAL",
                                data={"fallback": self.fallback})

    def _tick_cb(self, *args):
        # Issue #30: the host passes its context wrapper as args[0]; forward it instead of discarding it.
        return self.tick(args[0] if args else None, source="timer")

    def assist(self):
        if not self._assist or not self.pump.lease_active():
            return
        if self.prev_start is not None and (mono() - self.prev_start) * 1000 < self.period_ms / 2:
            return
        self.tick(source="handlebar")

    def _is_assist_ready(self):
        try:
            if self._has_last_bar is None:
                self._has_last_bar = self.backend.has_api("is_last_bar")
            if self._has_last_bar:
                return self.backend.is_last_bar() is True
            return self.timer_ticks > 0
        except Exception:
            self._assist = False
            self.rt.log.warning("handlebar assist disabled: is_last_bar failed", exc_info=True)
            return False

    def tick(self, _context=None, source="timer"):
        try:
            with pump_gate(self.pump) as allowed:
                if not allowed or threading.get_ident() != self.rt.main_thread_ident:
                    return
                if not self.pump.lease_active():
                    if self._self_cancel_attempted:
                        self.zombie_ticks += 1
                    else:
                        if not self.rt._stopping:
                            self.rt.begin_shutdown("superseded")
                        if self.rt.finish_timer_shutdown("self"):
                            self._self_cancel()
                    return
                if not is_active_timer(self.config):
                    return
                if source == "handlebar" and not self._is_assist_ready():
                    return
                now = mono()
                if self._installing or now < self.crash_backoff_until:
                    return
                self._run_tick(now, source, _context)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException:
            self.tick_crashes += 1
            now = mono()
            if _record_crash(self.pump, now):
                self.crash_backoff_until = now + 0.05

    def _call_context(self, source, context):
        """Scheduler ticks only: the host's callback wrapper when it has the boot wrapper's type, else boot C."""
        if source not in SCHEDULER_SOURCES or self._bind_ctx is None:
            return None, None
        try:
            boot = self.backend.context_ref()
        except Exception:
            return None, None
        if boot is None:
            return None, None
        if context is not None and type(context) is type(boot):
            return context, "callback"
        return boot, "boot"

    def _run_tick(self, start, source, context=None):
        self.ticks += 1
        if source == "handlebar":
            self.handlebar_ticks += 1
        else:
            self.timer_ticks += 1
        ctx, kind = self._call_context(source, context)
        bound = False
        prev = None
        before = self.call_ctx["misses"]
        try:
            if ctx is not None:
                prev = self._bind_ctx(ctx)
                bound = True
                self.call_ctx[kind] += 1
                if self._ctx_misses is not None:
                    before = self._ctx_misses()[0]
            self._record_gap(start)
            lean = mthread_used(start) * 1000 >= self.config.global_mthread_cap_ms
            self.lean_ticks += lean
            if self.rt.ensure_timer_seed() and self.pump.lease_active():
                self.pump.step(start + self.config.tick_budget_ms / 1000.0, LEAN if lean else TIMER, 0.0)
        finally:
            try:
                if bound and self._ctx_misses is not None:
                    self._check_ctx_misses(before, source)
            except Exception:
                self.rt.log.debug("call_context_misses check failed", exc_info=True)
            finally:
                if bound:
                    self._bind_ctx(prev)
            end = mono()
            elapsed = end - start
            tick_ms = elapsed * 1000
            self.prev_start, self.prev_end = start, end
            self.durations.append(tick_ms)
            self.overruns += tick_ms > 4 * self.config.tick_budget_ms
            mthread_note(elapsed, end)

    def _check_ctx_misses(self, before, source):
        count, api = self._ctx_misses()
        if count <= before:
            return
        self.call_ctx["misses"] = count
        now = mono()
        if now - self._ctx_alert_at < CTX_ALERT_INTERVAL_S:
            return
        self._ctx_alert_at = now
        msg = (
            "QMT rejected %s in a %s callback ('request_id'): timer trading is unavailable on this "
            "terminal; restart the strategy with resident_driver='blocking'" % (api, source)
        )
        self.rt.log.critical("%s", msg)
        self.rt.queue_alert(
            ALERT_TIMER_TRADE_CONTEXT,
            msg=msg,
            level="CRITICAL",
            data={"api": api, "source": source, "misses": count, "hint": "resident_driver=blocking"},
        )

    def _record_gap(self, now):
        if self.prev_start is None:
            return
        idle_ms = max(0.0, (now - self.prev_end) * 1000)
        prev_ms = (self.prev_end - self.prev_start) * 1000
        period = self.period_ms
        self.gaps.append((now - self.prev_start) * 1000)
        self.idles.append(idle_ms)
        self.period_ms = median(self.gaps)
        if idle_ms >= STARVE_GAP_MS:
            self.starved_ticks += 1
            self.starved_s += idle_ms / 1000
            if now - self._starve_alert_at >= 10:
                self._starve_alert_at = now
                self.rt.queue_alert(ALERT_TICK_STARVED, msg="host did not schedule the Agent",
                                    data={"idle_gap_ms": idle_ms, "prev_tick_ms": prev_ms})
        if idle_ms >= STARVE_CREDIT_MIN_MS and idle_ms > period:
            credit = (idle_ms - period) / 1000
            self.pump.apply_starvation_credit(credit)
            self.credit_applied_s += credit
        if now - self.rt.boot_mono >= 2 and len(self.idles) >= 64:
            self._check_contention(now, _stats(self.idles)["p99"])

    def _check_contention(self, now, p99):
        limit = self.config.contention_gap_ms
        if p99 > limit:
            if not self.throttled:
                self.throttled = True
                self.contention_since = now
            if now - self._contention_alert_at >= 60:
                self._contention_alert_at = now
                self.rt.queue_alert(ALERT_MTHREAD_CONTENTION, msg="host thread contention",
                                    data={"idle_gap_p99_ms": p99})
        if self.throttled and p99 < limit / 2:
            if self._quiet_since is None:
                self._quiet_since = now
            elif now - self._quiet_since >= 10:
                self.throttled = False
                self.contention_since = None
                self._quiet_since = None
        else:
            self._quiet_since = None

    def _cancel_with(self, backend, timer_id):
        try:
            return backend.cancel_timer(timer_id) is True
        except Exception:
            self.rt._log_lifecycle(logging.DEBUG, "timer cancel id=%s raised", timer_id, exc_info=True)
            return False

    def stop_cancel(self):
        timer_id, self.timer_id = self.timer_id, None
        if timer_id is None:
            return
        ok = self._cancel_with(self.backend, timer_id)
        self.rt._log_lifecycle(logging.DEBUG, "timer cancel in stop id=%s ok=%s", timer_id, ok)
        self._self_cancel_attempted = True
        if not ok:
            self.cancel["stop_false"] += 1
            if self.cancel["stop_false"] == 1:
                self.rt._log_lifecycle(
                    logging.INFO, "timer cancel returned False in stop (host already cleared strategy timers; expected)"
                )

    def supersede(self, old):
        self._predecessor = weakref.ref(old)
        first, second = cancel_superseded_timer(self.rt, old)
        self.cancel.update(supersede_old=first, supersede_new=second)

    def _self_cancel(self):
        if self._self_cancel_attempted:
            return
        self._self_cancel_attempted = True
        timer_id = self.timer_id if self.timer_id is not None else self._retry_id
        self.timer_id = self._retry_id = None
        if timer_id is None:
            return
        if self._cancel_with(self.backend, timer_id):
            self.cancel["self_ok"] += 1
            self.rt._log_lifecycle(logging.DEBUG, "timer self cancel id=%s", timer_id)
        else:
            self.cancel["self_false"] += 1
            self.rt._log_lifecycle(
                logging.WARNING, "timer self cancel failed id=%s; stale callbacks will do no work", timer_id
            )

    def hb_metrics(self):
        gaps = _stats(self.gaps)
        lag = round(max(0.0, gaps["p99"] - gaps["p50"]), 3)
        return lag, {
            "driver": "timer", "tick_gap_p99_ms": gaps["p99"], "tick_ms_p99": _stats(self.durations)["p99"],
            "tick_period_ms": self.period_ms, "idle_gap_p99_ms": _stats(self.idles)["p99"],
            "starved_ticks": self.starved_ticks, "pump_jitter_p99_ms": lag,
        }

    def stats(self):
        if not is_active_timer(self.config):
            return dict(BlockingDriver(self.pump).stats(), fallback=self.fallback)
        pred = self._predecessor() if self._predecessor is not None else None
        return {
            "kind": "timer", "timer_api": self.timer_api, "timer_id": self.timer_id, "timer_name": self.timer_name,
            "timer_layer": self.timer_layer, "timer_form": self.timer_form,
            "interval_ms": self.config.timer_interval_ms,
            "fallback": self.fallback, "ticks": self.ticks, "timer_ticks": self.timer_ticks,
            "handlebar_ticks": self.handlebar_ticks, "reentry_skips": self.pump.reentry_skips,
            "gate_skips": self.pump.gate_skips, "lean_ticks": self.lean_ticks, "overruns": self.overruns,
            "tick_crashes": self.tick_crashes, "tick_gap_ms": _stats(self.gaps),
            "tick_ms_p99": _stats(self.durations)["p99"], "after_init_seen": self.rt.after_init_seen,
            "tick_period_ms": self.period_ms, "idle_gap_ms": _stats(self.idles),
            "starved_ticks": self.starved_ticks, "starved_s": self.starved_s, "throttled": self.throttled,
            "contention": {"state": self.throttled, "since": self.contention_since},
            "credit_applied_s": self.credit_applied_s, "cancel": dict(self.cancel),
            "zombie_ticks": self.zombie_ticks, "pred_zombie_ticks": pred.zombie_ticks if pred is not None else 0,
            "call_ctx": dict(self.call_ctx),
        }


def cancel_superseded_timer(rt, old):
    """Best effort; preserve the old closure's one self-cancel if neither C succeeds."""
    timer_id, old.timer_id = old.timer_id, None
    if timer_id is None:
        return None, None
    first = old._cancel_with(old.backend, timer_id)
    second = None if first else old._cancel_with(rt.backend, timer_id)
    if first or second:
        old._self_cancel_attempted = True
    else:
        old._retry_id = timer_id
    # boot() cancels the predecessor before starting the successor's logging.
    rt._supersede_cancel_result = (timer_id, first, second)
    return first, second
