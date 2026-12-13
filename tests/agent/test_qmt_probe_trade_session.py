# -*- coding: utf-8 -*-
"""Offline unit tests for Gate A probe tools/qmt_probe/probe_trade_session.py (CPython 3.6, stdlib)."""

import contextlib
import io
import os
import sys
import unittest

_PROBE_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "tools",
    "qmt_probe",
    "probe_trade_session.py",
)


def _host_dispatch(fn, *args):
    """Models the native host boundary: frame walker stops here."""
    return fn(*args)


class _InnerCtx(object):
    def __init__(self, req_id="REQ-SECRET-9999"):
        self.request_id = req_id


class ProbeCtx(object):
    """Fake QMT __PyContext wrapper with inner .context and request_id."""

    def __init__(self, host, do_back_test=False, req_id="REQ-SECRET-9999", last_bar=True):
        self._host = host
        self.do_back_test = do_back_test
        self.context = _InnerCtx(req_id=req_id)
        self._last_bar = last_bar

    @property
    def request_id(self):
        return self.context.request_id

    def clone(self):
        c = ProbeCtx(self._host, do_back_test=False, req_id=self.request_id, last_bar=self._last_bar)
        c.context = self.context
        return c

    def schedule_run(self, cb, first, repeat, interval, name):
        self._host.sched_calls.append((cb, name))
        self._host.sched_cb = cb
        self._host.sched_id += 1
        return self._host.sched_id

    def cancel_schedule_run(self, key):
        self._host.cancelled.append(key)
        self._host.sched_cb = None
        return True

    def run_time(self, name, period, start):
        self._host.rt_calls.append((name, period))
        self._host.rt_names.append(name)

    def is_last_bar(self):
        return self._last_bar


class _ForeignAccepted(object):
    pass


class FakeProbeHost(object):
    def __init__(self, mode="type", accept_boot=True, accept_cb=True, accept_inner=False,
                 accept_foreign=False, global_ok=False, global_accounts=(), always_fail=False,
                 rows=None, extra_error=None, slow_once=False):
        self.mode = mode
        self.accept_boot = accept_boot
        self.accept_cb = accept_cb
        self.accept_inner = accept_inner
        self.accept_foreign = accept_foreign
        self.global_ok = global_ok
        self.global_accounts = set(global_accounts)
        self.always_fail = always_fail
        self.rows = [] if rows is None else rows
        self.extra_error = extra_error
        self.slow_once = slow_once
        self._slow_done = False
        self.now = 0.0
        self.sched_cb = None
        self.sched_id = 0
        self.sched_calls = []
        self.rt_calls = []
        self.rt_names = []
        self.cancelled = []
        self.boot_ctx = None
        self.g_calls = 0

    def clock(self):
        return self.now

    def _walk(self, frame):
        while frame is not None and frame.f_code is not _host_dispatch.__code__:
            for key, val in frame.f_locals.items():
                if self.mode == "name" and key != "ContextInfo":
                    continue
                if self.accept_foreign and type(val) is _ForeignAccepted:
                    return val
                if self.accept_inner and type(val) is _InnerCtx:
                    return val
                if type(val) is ProbeCtx or isinstance(val, ProbeCtx):
                    if val is self.boot_ctx and self.accept_boot:
                        return val
                    if val is not self.boot_ctx and self.accept_cb:
                        return val
            frame = frame.f_back
        return None

    def g_trade_detail(self, acc, atype, dtype):
        self.g_calls += 1
        if self.slow_once and not self._slow_done:
            self._slow_done = True
            self.now += 1.5
        if self.extra_error is not None:
            raise self.extra_error
        if self.always_fail:
            raise AttributeError("'NoneType' object has no attribute 'request_id'")
        if self.global_ok or acc in self.global_accounts:
            return list(self.rows)
        hit = self._walk(sys._getframe(1))
        if hit is None:
            raise AttributeError("'NoneType' object has no attribute 'request_id'")
        return list(self.rows)

    def g_compacts(self, acc, atype):
        return self.g_trade_detail(acc, atype, "COMPACTS")

    def g_can_cancel(self, sysid, acc, atype):
        self.g_trade_detail(acc, atype, "CAN_CANCEL")
        return True


def _load_probe(host, accounts=None, panel_acc=None, panel_type=None, backtest=False,
                can_cancel_sysid="", ctx_cls=ProbeCtx):
    with open(_PROBE_PATH, "r", encoding="utf-8") as fh:
        source = fh.read()
    ns = {"__name__": "__probe_trade_session__"}
    exec(compile(source, _PROBE_PATH, "exec"), ns)
    ns["_clock"] = host.clock
    ns["get_trade_detail_data"] = host.g_trade_detail
    ns["get_unclosed_compacts"] = host.g_compacts
    ns["can_cancel_order"] = host.g_can_cancel
    if accounts is not None:
        ns["ACCOUNTS"] = list(accounts)
    if panel_acc is not None:
        ns["account"] = panel_acc
    if panel_type is not None:
        ns["accountType"] = panel_type
    if can_cancel_sysid:
        ns["CAN_CANCEL_SYSID"] = can_cancel_sysid
    ctx = ctx_cls(host, do_back_test=backtest)
    host.boot_ctx = ctx
    return ns, ctx


def _run_captured(fn):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        fn()
    return buf.getvalue()


def _parse_lines(output, prefix):
    return [line for line in output.splitlines() if line.startswith(prefix)]


class TestProbeTradeSession(unittest.TestCase):
    def _drive_all(self, host, ns, ctx, max_steps=80, fire_rt=True):
        _host_dispatch(ns["init"], ctx)
        _host_dispatch(ns["after_init"], ctx)
        ctx._last_bar = False
        _host_dispatch(ns["handlebar"], ctx)
        ctx._last_bar = True
        _host_dispatch(ns["handlebar"], ctx)
        _host_dispatch(ns["handlebar"], ctx)
        for _ in range(max_steps):
            if ns["_ST"]["done"]:
                break
            host.now += 0.5
            if host.sched_cb is not None:
                _host_dispatch(host.sched_cb, ctx.clone())
            if fire_rt:
                for name in list(host.rt_names):
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns[name], ctx.clone())

    def test_type_walker_host_boot_local(self):
        host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK"), ("660098765432", "CREDIT")])
        out = _run_captured(lambda: self._drive_all(host, ns, ctx))
        plan_line = next(row for row in out.splitlines() if row.startswith("[TSESS] plan "))
        self.assertIn("NO_CALLBACK", plan_line)
        env_line = next(row for row in out.splitlines() if row.startswith("[TSESS] env "))
        self.assertIn("inner_type=_InnerCtx", env_line)
        self.assertIn("[TSESS] ===== SUMMARY reason=done =====", out)
        self.assertIn("[TSESS] DECISION carrier=sched result=boot_local agent_path=callback", out)
        self.assertIn("[TSESS] DECISION carrier=runt_var result=boot_local agent_path=callback", out)
        self.assertIn("[TSESS] DECISION carrier=runt_named result=ok agent_path=callback", out)
        self.assertIn("[TSESS] AGENT_EXPECT=ok", out)
        none_line = next(row for row in out.splitlines() if "carrier=sched variant=none " in row)
        self.assertIn("ok=0/14 sig=14 err=0 none=0 mixed=0 skip=0 slow=0", none_line)
        self.assertIn("get_trade_detail_data:POSITION", none_line)
        self.assertIn("get_unclosed_compacts", none_line)
        for v in ("cb@ContextInfo", "boot@ContextInfo", "boot@C", "cb@C", "boot@ContextInfo/far"):
            line = next(row for row in out.splitlines() if ("carrier=sched variant=%s " % v) in row)
            self.assertIn("ok=2/2 sig=0 err=0 none=0 mixed=0 skip=0 slow=0", line)
        for v in ("boot.inner@ContextInfo", "cb.inner@ContextInfo"):
            line = next(row for row in out.splitlines() if ("carrier=sched variant=%s " % v) in row)
            self.assertIn("ok=0/2 sig=2", line)

        with self.subTest(case="inner_variants_succeed_when_host_matches_inner"):
            h2 = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True, accept_inner=True)
            ns2, ctx2 = _load_probe(h2, accounts=[("660012345689", "STOCK")])
            out2 = _run_captured(lambda: self._drive_all(h2, ns2, ctx2))
            for v in ("boot.inner@ContextInfo", "cb.inner@ContextInfo"):
                line = next(row for row in out2.splitlines() if ("carrier=sched variant=%s " % v) in row)
                self.assertIn("ok=2/2 sig=0 err=0", line)

    def test_slow_marker_reported_in_result(self):
        host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True, slow_once=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])
        out = _run_captured(lambda: self._drive_all(host, ns, ctx))
        result_lines = _parse_lines(out, "[TSESS] RESULT ")
        self.assertTrue(result_lines)
        self.assertTrue(all(" slow=" in row for row in result_lines))
        self.assertTrue(any(" slow=1 " in row for row in result_lines))

    def test_mixed_type_eq_does_not_falsely_qualify(self):
        with self.subTest(case="failing_cb_with_one_foreign_arg_is_not_ok"):
            host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=False)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def drive():
                _host_dispatch(ns["init"], ctx)
                for step in range(28):
                    host.now += 0.5
                    arg = object() if step == 10 else ctx.clone()
                    _host_dispatch(host.sched_cb, arg)
                    for name in list(host.rt_names):
                        if not ns["_ST"]["done"]:
                            _host_dispatch(ns[name], ctx.clone())

            out = _run_captured(drive)
            self.assertIn("[TSESS] DECISION carrier=sched result=boot_local agent_path=both", out)
            self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

        with self.subTest(case="both_paths_ok_qualifies"):
            host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def drive():
                _host_dispatch(ns["init"], ctx)
                for step in range(28):
                    host.now += 0.5
                    arg = object() if step == 10 else ctx.clone()
                    _host_dispatch(host.sched_cb, arg)
                    for name in list(host.rt_names):
                        if not ns["_ST"]["done"]:
                            _host_dispatch(ns[name], ctx.clone())

            out = _run_captured(drive)
            self.assertIn("[TSESS] DECISION carrier=sched result=boot_local agent_path=both", out)
            self.assertIn("[TSESS] AGENT_EXPECT=ok", out)

    def test_mixed_ok_and_sig_within_vote_is_not_pure_sig(self):
        host = FakeProbeHost(
            mode="type", accept_boot=True, accept_cb=True, global_accounts=("660011111111",),
        )
        ns, ctx = _load_probe(host, accounts=[("660011111111", "STOCK"), ("660022222222", "STOCK")])
        out = _run_captured(lambda: self._drive_all(host, ns, ctx))
        none_line = next(row for row in out.splitlines() if "carrier=sched variant=none " in row)
        self.assertIn("ok=0/14 sig=0 err=0 none=0 mixed=14", none_line)
        self.assertIn("[TSESS] DECISION carrier=sched result=inconclusive(mixed)", out)
        self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

    def test_name_walker_isolates_local_name(self):
        host = FakeProbeHost(mode="name", accept_boot=True, accept_cb=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])
        out = _run_captured(lambda: self._drive_all(host, ns, ctx))
        for v in ("boot@C", "cb@C"):
            line = next(row for row in out.splitlines() if ("carrier=sched variant=%s " % v) in row)
            self.assertIn("ok=0/2 sig=2", line)
        for v in ("boot@ContextInfo", "cb@ContextInfo"):
            line = next(row for row in out.splitlines() if ("carrier=sched variant=%s " % v) in row)
            self.assertIn("ok=2/2 sig=0", line)
        self.assertIn("[TSESS] DECISION carrier=sched result=boot_local agent_path=callback", out)
        self.assertIn("[TSESS] AGENT_EXPECT=ok", out)

    def test_callback_only_host(self):
        host = FakeProbeHost(mode="type", accept_boot=False, accept_cb=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])
        out = _run_captured(lambda: self._drive_all(host, ns, ctx))
        boot_line = next(row for row in out.splitlines() if "carrier=sched variant=boot@ContextInfo " in row)
        cb_line = next(row for row in out.splitlines() if "carrier=sched variant=cb@ContextInfo " in row)
        self.assertIn("ok=0/2 sig=2", boot_line)
        self.assertIn("ok=2/2 sig=0", cb_line)
        self.assertIn("[TSESS] DECISION carrier=sched result=callback_local_only agent_path=callback", out)
        self.assertIn("[TSESS] AGENT_EXPECT=ok", out)

    def test_unavailable_and_global_hosts(self):
        with self.subTest(case="unavailable"):
            host = FakeProbeHost(always_fail=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])
            out = _run_captured(lambda: self._drive_all(host, ns, ctx))
            self.assertIn("[TSESS] DECISION carrier=sched result=unavailable agent_path=callback", out)
            self.assertIn("[TSESS] AGENT_EXPECT=blocking_only", out)

        with self.subTest(case="global_ok"):
            host = FakeProbeHost(global_ok=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])
            out = _run_captured(lambda: self._drive_all(host, ns, ctx))
            self.assertIn("[TSESS] DECISION carrier=sched result=global_ok agent_path=callback", out)
            self.assertIn("[TSESS] AGENT_EXPECT=ok", out)

    def test_sanitized_output(self):
        raw_explicit = "666639732389"
        raw_panel = "888877665544"
        secret_row = {"m_strAccountID": raw_explicit, "token": "SECRET_ROW_TOKEN"}

        with self.subTest(source="explicit_and_generic_host_exception"):
            host = FakeProbeHost(
                global_ok=True,
                rows=[secret_row],
                extra_error=RuntimeError(
                    "broker failed acc=%s panel=%s req=REQ-SECRET-9999 token=LIVE-TOKEN-XYZ"
                    % (raw_explicit, raw_panel)
                ),
            )
            ns, ctx = _load_probe(
                host, accounts=[(raw_explicit, "STOCK")], panel_acc=raw_panel, can_cancel_sysid="SYSID-998877",
            )
            out = _run_captured(lambda: self._drive_all(host, ns, ctx))
            for forbidden in (
                raw_explicit, raw_panel, "SECRET_ROW_TOKEN", "REQ-SECRET-9999", "LIVE-TOKEN-XYZ", "SYSID-998877",
            ):
                self.assertNotIn(forbidden, out)
            self.assertIn("66********89", out)
            self.assertIn("exc=RuntimeError", out)

        with self.subTest(source="substring_overlapping_accounts"):
            host = FakeProbeHost(global_ok=True)
            ns, ctx = _load_probe(host, accounts=[("123456", "STOCK"), ("1234567890", "CREDIT")])
            _run_captured(lambda: _host_dispatch(ns["init"], ctx))
            scrubbed = ns["_scrub"]("a=123456 b=1234567890")
            self.assertNotIn("123456", scrubbed)
            self.assertNotIn("7890", scrubbed)
            self.assertEqual(scrubbed, "a=12**56 b=12******90")

        with self.subTest(source="panel_account"):
            host = FakeProbeHost(global_ok=True, rows=[secret_row])
            ns, ctx = _load_probe(host, accounts=[], panel_acc=raw_panel, panel_type="3")
            out = _run_captured(lambda: self._drive_all(host, ns, ctx))
            self.assertNotIn(raw_panel, out)
            self.assertNotIn("SECRET_ROW_TOKEN", out)
            self.assertNotIn("REQ-SECRET-9999", out)
            self.assertIn("88********44", out)
            self.assertIn("types=CREDIT", out)

    def test_late_after_init_past_deadline_and_raising_context_getter(self):
        with self.subTest(case="late_after_init_past_deadline"):
            host = FakeProbeHost(mode="type")
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def run():
                _host_dispatch(ns["init"], ctx)
                host.now = ns["DEADLINE_S"] + 1.0
                _host_dispatch(ns["after_init"], ctx)

            out = _run_captured(run)
            self.assertEqual(len(_parse_lines(out, "[TSESS] ===== SUMMARY ")), 1)
            self.assertIn("[TSESS] ===== SUMMARY reason=deadline =====", out)
            self.assertNotIn("carrier=after_init", out)

        with self.subTest(case="raising_context_getter_in_summary"):
            class BrokenInnerCtx(ProbeCtx):
                @property
                def context(self):
                    raise RuntimeError("SECRET_INNER_ERR")

                @context.setter
                def context(self, _value):
                    pass

            host = FakeProbeHost(mode="type")
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")], ctx_cls=BrokenInnerCtx)

            def run():
                _host_dispatch(ns["init"], ctx)
                _host_dispatch(ns["stop"], ctx)
                _host_dispatch(ns["stop"], ctx)

            out = _run_captured(run)
            self.assertEqual(len(_parse_lines(out, "[TSESS] ===== SUMMARY ")), 1)
            self.assertIn("inner_type=err", out)
            self.assertIn("[TSESS] ===== END =====", out)
            self.assertNotIn("SECRET_INNER_ERR", out)

    def test_finite_deadline_and_idempotent_stop(self):
        with self.subTest(case="deadline_when_runtime_never_fires"):
            host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def run():
                _host_dispatch(ns["init"], ctx)
                for _ in range(40):
                    host.now += 1.0
                    _host_dispatch(host.sched_cb, ctx.clone())
                # sched completed all variants, but run_time never fired -> no SUMMARY before DEADLINE_S.
                self.assertFalse(ns["_ST"]["done"])
                host.now = ns["DEADLINE_S"] + 0.1
                _host_dispatch(host.sched_cb, ctx.clone())
                self.assertTrue(ns["_ST"]["done"])
                calls_at_done = host.g_calls
                # Subsequent callbacks & stop() must be inert and never duplicate SUMMARY.
                _host_dispatch(ns["probe_sched"], ctx.clone())
                _host_dispatch(ns["probe_runt_var"], ctx.clone())
                _host_dispatch(ns["qgw_bridge_tick"], ctx.clone())
                _host_dispatch(ns["stop"], ctx)
                self.assertEqual(host.g_calls, calls_at_done)

            out = _run_captured(run)
            self.assertEqual(len(_parse_lines(out, "[TSESS] ===== SUMMARY ")), 1)
            self.assertIn("[TSESS] ===== SUMMARY reason=deadline =====", out)
            self.assertIn("[TSESS] DECISION carrier=runt_var result=inconclusive(no_callbacks)", out)
            self.assertIn("[TSESS] DECISION carrier=runt_named result=inconclusive(no_callbacks)", out)
            self.assertEqual(host.cancelled, [1])

        with self.subTest(case="no_callbacks_emits_on_stop"):
            host = FakeProbeHost(mode="type")
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def run():
                _host_dispatch(ns["init"], ctx)
                _host_dispatch(ns["stop"], ctx)
                _host_dispatch(ns["stop"], ctx)

            out = _run_captured(run)
            self.assertEqual(len(_parse_lines(out, "[TSESS] ===== SUMMARY ")), 1)
            self.assertIn("[TSESS] ===== SUMMARY reason=stop =====", out)
            self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

    def test_backtest_or_missing_account_registers_nothing(self):
        with self.subTest(case="backtest"):
            host = FakeProbeHost()
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")], backtest=True)
            out = _run_captured(lambda: _host_dispatch(ns["init"], ctx))
            self.assertIn("refuse backtest", out)
            self.assertEqual(host.sched_calls, [])
            self.assertEqual(host.rt_calls, [])

        with self.subTest(case="missing_account"):
            host = FakeProbeHost()
            ns, ctx = _load_probe(host, accounts=[])
            out = _run_captured(lambda: _host_dispatch(ns["init"], ctx))
            self.assertIn("refuse no_account", out)
            self.assertEqual(host.sched_calls, [])
            self.assertEqual(host.rt_calls, [])

    def test_callback_variants_skip_foreign_args_instead_of_qualifying(self):
        host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=False, accept_foreign=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

        def drive():
            _host_dispatch(ns["init"], ctx)
            for step in range(28):
                if ns["_ST"]["done"]:
                    break
                host.now += 0.5
                # Beats 1 and 15 are the two cb@ContextInfo slots; pass a foreign object accepted by host.
                arg = _ForeignAccepted() if step in (1, 15) else ctx.clone()
                _host_dispatch(host.sched_cb, arg)
                for name in list(host.rt_names):
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns[name], ctx.clone())

        out = _run_captured(drive)
        cb_line = next(row for row in out.splitlines() if "carrier=sched variant=cb@ContextInfo " in row)
        self.assertIn("ok=0/0 sig=0 err=0 none=0 mixed=0 skip=2", cb_line)
        self.assertIn("[TSESS] DECISION carrier=sched result=boot_local agent_path=both", out)
        self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

    def test_runt_named_mixed_paths_does_not_qualify(self):
        with self.subTest(case="same_type_then_foreign"):
            host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def drive():
                _host_dispatch(ns["init"], ctx)
                for step in range(28):
                    if ns["_ST"]["done"]:
                        break
                    host.now += 0.5
                    _host_dispatch(host.sched_cb, ctx.clone())
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns["probe_runt_var"], ctx.clone())
                    if not ns["_ST"]["done"]:
                        named_arg = object() if step == 2 else ctx.clone()
                        _host_dispatch(ns["qgw_bridge_tick"], named_arg)

            out = _run_captured(drive)
            self.assertIn(
                "[TSESS] DECISION carrier=runt_named result=inconclusive(unverified_boot_path) agent_path=both",
                out,
            )
            self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

        with self.subTest(case="only_foreign_or_zero_arg"):
            host = FakeProbeHost(global_ok=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def drive():
                _host_dispatch(ns["init"], ctx)
                for step in range(28):
                    if ns["_ST"]["done"]:
                        break
                    host.now += 0.5
                    _host_dispatch(host.sched_cb, ctx.clone())
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns["probe_runt_var"], ctx.clone())
                    if not ns["_ST"]["done"]:
                        if step % 2 == 0:
                            _host_dispatch(ns["qgw_bridge_tick"], object())
                        else:
                            _host_dispatch(ns["qgw_bridge_tick"])

            out = _run_captured(drive)
            self.assertIn(
                "[TSESS] DECISION carrier=runt_named result=inconclusive(unverified_boot_path) agent_path=boot",
                out,
            )
            self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

        with self.subTest(case="mixed_fewer_than_min_samples"):
            host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True)
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def drive():
                _host_dispatch(ns["init"], ctx)
                for step in range(28):
                    if ns["_ST"]["done"]:
                        break
                    host.now += 0.5
                    _host_dispatch(host.sched_cb, ctx.clone())
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns["probe_runt_var"], ctx.clone())
                    if not ns["_ST"]["done"]:
                        # Beat 0: 1 real vote (< MIN_SAMPLES); beat 1: foreign skip completes runt_named with n=1.
                        named_arg = ctx.clone() if step == 0 else object()
                        _host_dispatch(ns["qgw_bridge_tick"], named_arg)

            out = _run_captured(drive)
            self.assertIn(
                "[TSESS] DECISION carrier=runt_named result=inconclusive(unverified_boot_path) agent_path=both",
                out,
            )
            self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

        with self.subTest(case="mixed_with_host_error"):
            host = FakeProbeHost(extra_error=RuntimeError("host error"))
            ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

            def drive():
                _host_dispatch(ns["init"], ctx)
                for step in range(28):
                    if ns["_ST"]["done"]:
                        break
                    host.now += 0.5
                    _host_dispatch(host.sched_cb, ctx.clone())
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns["probe_runt_var"], ctx.clone())
                    if not ns["_ST"]["done"]:
                        named_arg = object() if step == 2 else ctx.clone()
                        _host_dispatch(ns["qgw_bridge_tick"], named_arg)

            out = _run_captured(drive)
            self.assertIn(
                "[TSESS] DECISION carrier=runt_named result=inconclusive(unverified_boot_path) agent_path=both",
                out,
            )
            self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

    def test_raising_eq_and_bool_on_context_and_request_id_survives(self):
        class _HostileReqId(object):
            def __eq__(self, _other):
                raise RuntimeError("HOSTILE_REQID_EQ")

            def __bool__(self):
                raise RuntimeError("HOSTILE_REQID_BOOL")

        class _HostileInner(object):
            def __init__(self):
                self.request_id = _HostileReqId()

            def __eq__(self, _other):
                raise RuntimeError("HOSTILE_INNER_EQ")

            def __bool__(self):
                raise RuntimeError("HOSTILE_INNER_BOOL")

        class HostileCtx(ProbeCtx):
            def __init__(self, host, do_back_test=False, req_id=None, last_bar=True):
                ProbeCtx.__init__(self, host, do_back_test=do_back_test, last_bar=last_bar)
                self.context = _HostileInner()

            def clone(self):
                c = HostileCtx(self._host, do_back_test=False, last_bar=self._last_bar)
                c.context = self.context
                return c

        host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")], ctx_cls=HostileCtx)
        out = _run_captured(lambda: self._drive_all(host, ns, ctx))
        self.assertIn("[TSESS] ===== SUMMARY reason=done =====", out)
        self.assertIn("[TSESS] ===== END =====", out)
        self.assertIn("inner_is=yes reqid_eq=unreadable", out)
        self.assertIn("[TSESS] AGENT_EXPECT=ok", out)
        for leaked in ("HOSTILE_REQID_EQ", "HOSTILE_REQID_BOOL", "HOSTILE_INNER_EQ", "HOSTILE_INNER_BOOL"):
            self.assertNotIn(leaked, out)

    def test_skipped_observed_callback_path_is_inconclusive_not_unavailable(self):
        # T-48B #1: sched observes both same-type and foreign args; all cb* slots receive foreign args
        # (skipped -> n=0) while every executed vote returns SIG. Must NOT claim unavailable/blocking_only.
        host = FakeProbeHost(always_fail=True)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])
        cb_steps = set((1, 7, 11, 15, 21, 25))  # cb@ContextInfo, cb@C, cb.inner@ContextInfo across 2 cycles

        def drive():
            _host_dispatch(ns["init"], ctx)
            for step in range(28):
                if ns["_ST"]["done"]:
                    break
                host.now += 0.5
                arg = object() if step in cb_steps else ctx.clone()
                _host_dispatch(host.sched_cb, arg)
                for name in list(host.rt_names):
                    if not ns["_ST"]["done"]:
                        _host_dispatch(ns[name], ctx.clone())

        out = _run_captured(drive)
        cb_line = next(row for row in out.splitlines() if "carrier=sched variant=cb@ContextInfo " in row)
        self.assertIn("ok=0/0 sig=0 err=0 none=0 mixed=0 skip=2", cb_line)
        self.assertIn(
            "[TSESS] DECISION carrier=sched result=inconclusive(unverified_observed_path) agent_path=both",
            out,
        )
        self.assertNotIn("carrier=sched result=unavailable", out)
        self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)

    def test_runt_named_sig_then_zero_arg_is_inconclusive_not_unavailable(self):
        # T-48B #2: two named SIG votes followed by a 0-arg beat make agent_path=both; boot fallback
        # was never tested, so runt_named must be inconclusive(unverified_boot_path), NOT unavailable.
        host = FakeProbeHost(mode="type", accept_boot=True, accept_cb=False)
        ns, ctx = _load_probe(host, accounts=[("660012345689", "STOCK")])

        def drive():
            _host_dispatch(ns["init"], ctx)
            for step in range(28):
                if ns["_ST"]["done"]:
                    break
                host.now += 0.5
                _host_dispatch(host.sched_cb, ctx.clone())
                if not ns["_ST"]["done"]:
                    _host_dispatch(ns["probe_runt_var"], ctx.clone())
                if not ns["_ST"]["done"]:
                    if step == 2:
                        _host_dispatch(ns["qgw_bridge_tick"])
                    else:
                        _host_dispatch(ns["qgw_bridge_tick"], ctx.clone())

        out = _run_captured(drive)
        self.assertIn(
            "[TSESS] DECISION carrier=runt_named result=inconclusive(unverified_boot_path) agent_path=both",
            out,
        )
        self.assertNotIn("carrier=runt_named result=unavailable", out)
        self.assertIn("[TSESS] AGENT_EXPECT=rerun", out)
