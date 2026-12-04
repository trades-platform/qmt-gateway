# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for Phase 2B Batch 1 (T-P2B-01..09, 18, 19)."""

import io
import logging
import logging.handlers
import os
import queue
import shutil
import sys
import tempfile
import threading
import time
import unittest

import qmt_agent
from qmt_agent.backend import RealQmtBackend
from qmt_agent.codec import decode_envelope
from qmt_agent.compat import mono
from qmt_agent.config import AgentConfig
from qmt_agent.constants import (
    E_INVALID_PARAM,
    E_QMT_API_UNAVAILABLE,
    E_QMT_EXCEPTION,
    E_QMT_PERMISSION,
)
from qmt_agent.link import Conn
from qmt_agent.logsink import MemoryRingHandler, RedactingQueueHandler
from qmt_agent.methods import RpcError, _raw_remark_sysid, classify_host_exc, get_method
from qmt_agent.mock_backend import MockQmtBackend
from qmt_agent.mock_host import MockQmtHost, PoisonAttr, PybindEnum, PybindFunc, make_ext_module, make_pybind_class
from qmt_agent.normalize import _raw_dict, filter_open_compacts, normalize_debt, normalize_order, normalize_quote_row
from qmt_agent.resolver import ApiResolver
from qmt_agent.sched import ThreadedDualPriorityScheduler
from tests.agent.host_harness import load_entry_strategy


def _cfg_dict(agent_id="p2b-01", **overrides):
    base = {
        "agent_id": agent_id,
        "provider": "htsc",
        "gateway_url": "tcp://127.0.0.1:19999",
        "auth_token": "p2b_secret_token_must_be_at_least_32_characters_01",
        "accounts": [
            {"broker_account_id": "8880001", "account_type": "STOCK"},
            {"broker_account_id": "8880002", "account_type": "CREDIT"},
        ],
        "dispatch_mode": "direct",
        "subscribe_thread": "any",
        "gil_switch_interval_s": None,
        "io_timeout_s": 0.2,
        "log_console_level": "OFF",
    }
    base.update(overrides)
    return base


class TestPhase2BCore(unittest.TestCase):
    def setUp(self):
        self._orig_switch = sys.getswitchinterval()
        self._cleanup_agents()

    def tearDown(self):
        self._cleanup_agents()
        if sys.getswitchinterval() != self._orig_switch:
            sys.setswitchinterval(self._orig_switch)

    def _cleanup_agents(self):
        reg = getattr(sys, "_qgw_agents", None)
        if isinstance(reg, dict):
            for aid in list(reg.keys()):
                rt = reg.pop(aid, None)
                if rt is not None:
                    rt.stop_sync("test_cleanup", timeout_s=2.0)
        ledger = getattr(sys, "_qgw_orphan_subs", None)
        if isinstance(ledger, dict):
            ledger.clear()

    def test_p2b_01_cancel_arg_order_on_mock_host(self):
        cfg = AgentConfig(_cfg_dict("p2b-01-cancel"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        eng.set_auto_match(False)
        host = MockQmtHost(eng)
        g = host.make_globals()
        res = ApiResolver(host.context_info, g)
        be = RealQmtBackend(host.context_info, res, g, cfg)

        # Inject a live order to cancel
        sysid = eng.inject_external_order("8880001", "STOCK", "600000.SH", 100, 10.0, remark="Q11Y700001G")
        try:
            # Correct order (acc, type, sysid) via RealQmtBackend succeeds
            ok = be.cancel("8880001", "STOCK", sysid)
            self.assertTrue(ok)
            cancel_calls = [c for c in host.call_log() if c[1] == "cancel"]
            self.assertEqual(len(cancel_calls), 1)
            self.assertEqual(cancel_calls[0][0], "G")
            self.assertEqual(cancel_calls[0][2][0], repr("8880001"))
            self.assertEqual(cancel_calls[0][2][1], repr("STOCK"))
            self.assertEqual(cancel_calls[0][2][2], repr(sysid))

            # Replaying old wrong order (sysid, acc, type, C) against host returns False
            wrong_ok = g["cancel"](sysid, "8880001", "STOCK", host.context_info)
            self.assertFalse(wrong_ok)
        finally:
            eng.stop()

    def test_p2b_02_subscribe_positional_arities_partial_fail_and_whole_release(self):
        # Test both C-4-arg and CTX-5-arg (when C has no subscribe_quote) hosts
        for c_arity, ctx_arity in ((4, 5), (None, 5)):
            cfg = AgentConfig(_cfg_dict("p2b-02-%s" % c_arity))
            eng = MockQmtBackend(accounts=cfg.accounts)
            host = MockQmtHost(eng, c_subscribe_arity=c_arity, ctx_subscribe_arity=ctx_arity)
            g = host.make_globals()
            res = ApiResolver(host.context_info, g)
            be = RealQmtBackend(host.context_info, res, g, cfg)
            rt = qmt_agent.AgentRuntime(cfg, be)
            try:
                sub_fn = get_method("subscribe_quote").fn
                out = sub_fn(rt, {"symbols": ["600000.SH", "000001.SZ"], "period": "tick"})
                self.assertEqual(sorted(out["subscribed"].keys()), ["000001.SZ", "600000.SH"])
                self.assertNotIn("failed", out)
                # Invalid seq from host must NOT enter quote_subs and must report in failed
                orig_sub = eng.subscribe_quote

                def _bad_seq(sym, period, cb):
                    if sym == "600519.SH":
                        return -1
                    return orig_sub(sym, period, cb)

                eng.subscribe_quote = _bad_seq
                out2 = sub_fn(rt, {"symbols": ["600519.SH", "000002.SZ"], "period": "tick"})
                self.assertIn("000002.SZ", out2["subscribed"])
                self.assertNotIn("600519.SH", rt.quote_subs)
                self.assertEqual(out2["failed"]["600519.SH"], E_QMT_EXCEPTION)

                # Invalid symbol still fails whole RPC
                with self.assertRaises(RpcError) as cm:
                    sub_fn(rt, {"symbols": ["BADSYM"], "period": "tick"})
                self.assertEqual(cm.exception.code, E_INVALID_PARAM)

                # Whole quote subscribe, code replacement, and release
                wfn = get_method("subscribe_whole_quote").fn
                w1 = wfn(rt, {"codes": ["SH"], "filter_symbols": ["600000.SH"]})
                sid1 = w1["sub_id"]
                self.assertIsNotNone(sid1)
                w2 = wfn(rt, {"codes": ["SH", "SZ"], "filter_symbols": ["600000.SH", "000001.SZ"]})
                self.assertNotEqual(w2["sub_id"], sid1)
                self.assertNotIn(sid1, eng._whole_subs)
                w3 = wfn(rt, {"codes": []})
                self.assertIsNone(w3["sub_id"])
                self.assertTrue(w3["released"])
                self.assertIsNone(rt.whole_quote_sub_id)
            finally:
                eng.stop()

    def test_p2b_03_subscription_lifecycle_orphan_ledger_and_budget(self):
        cfg = AgentConfig(_cfg_dict("p2b-03-sub", quote_release_budget_ms=20))
        eng = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.boot(None, cfg, backend=eng)
        try:
            # Register regular, pump, and whole subs
            s1 = eng.subscribe_quote("600000.SH", "tick", rt.make_single_quote_cb("600000.SH"))
            s2 = eng.subscribe_quote("000001.SZ", "tick", rt.make_single_quote_cb("000001.SZ"))
            sw = eng.subscribe_whole_quote(["SH"], rt.on_whole_quote)
            rt.quote_subs["600000.SH"] = s1
            rt._pump_subs["000001.SZ"] = s2
            rt.whole_quote_sub_id = sw

            # Shutdown on M thread (same thread as boot) releases all 3
            rt.begin_shutdown("test_stop")
            self.assertEqual(len(eng._quote_subs), 0)
            self.assertEqual(len(eng._whole_subs), 0)
            self.assertEqual(len(getattr(sys, "_qgw_orphan_subs", {}).get("p2b-03-sub", [])), 0)
            rt.stop_sync("test_stop", timeout_s=2.0)

            # Shutdown from NON-M thread puts all subs into orphan ledger without unsubscribing
            rt2 = qmt_agent.boot(None, cfg, backend=eng)
            s3 = eng.subscribe_quote("600000.SH", "tick", rt2.make_single_quote_cb("600000.SH"))
            rt2.quote_subs["600000.SH"] = s3
            done = threading.Event()

            def _off_thread_stop():
                rt2.begin_shutdown("off_thread")
                done.set()

            threading.Thread(target=_off_thread_stop, daemon=True).start()
            self.assertTrue(done.wait(2.0))
            self.assertIn(s3, eng._quote_subs)
            ledger = getattr(sys, "_qgw_orphan_subs")
            self.assertEqual(len(ledger["p2b-03-sub"]), 1)
            rt2.stop_sync("done", timeout_s=2.0)

            # Foreign ctx_ref entry must be discarded, not unsubscribed with new backend
            foreign_ctx = object()
            ledger["p2b-03-sub"].append((99999, foreign_ctx, None))
            unsub_log = []
            orig_unsub = eng.unsubscribe_quote

            def _track_unsub(sid):
                unsub_log.append(sid)
                return orig_unsub(sid)

            eng.unsubscribe_quote = _track_unsub
            rt3 = qmt_agent.boot(None, cfg, backend=eng)
            self.assertIn(s3, unsub_log)
            self.assertNotIn(99999, unsub_log)
            self.assertEqual(rt3.orphan_subs_reclaimed, 1)
            self.assertEqual(rt3.orphan_subs_discarded, 1)
            rt3.stop_sync("done", timeout_s=2.0)

            # Budget check (P1-3): 1000 orphans with 1ms sleep per unsubscribe_quote
            eng2 = MockQmtBackend(accounts=cfg.accounts)
            sleep_calls = [0]

            def _slow_unsub(sid):
                sleep_calls[0] += 1
                time.sleep(0.001)
                return True

            eng2.unsubscribe_quote = _slow_unsub
            ledger["p2b-03-budget"] = [(i, eng2, None) for i in range(1, 1001)]
            cfg_b = AgentConfig(_cfg_dict("p2b-03-budget", quote_release_budget_ms=20))
            rt_b = qmt_agent.boot(None, cfg_b, backend=eng2)
            # Boot inline budget is 2ms -> at most 3 items (2ms + 1-call margin)
            self.assertLessEqual(rt_b.orphan_subs_reclaimed, 3)
            self.assertGreater(rt_b.sys_info()["orphan_subs_pending"], 990)
            self.assertTrue(rt_b.main_timer)

            # Progressive reclaim on on_tick_main: switch to fast unsub so test completes quickly
            reclaimed_alerts = []
            orig_qa = rt_b.queue_alert

            def _spy_alert(code, msg="", level="WARNING", data=None):
                if code == "ORPHAN_SUBS_RECLAIMED":
                    reclaimed_alerts.append(data)
                return orig_qa(code, msg=msg, level=level, data=data)

            rt_b.queue_alert = _spy_alert
            eng2.unsubscribe_quote = lambda sid: True
            ticks = 0
            while rt_b.orphans_pending() and ticks < 100:
                rt_b.on_tick_main(None)
                ticks += 1
            self.assertEqual(rt_b.sys_info()["orphan_subs_pending"], 0)
            self.assertEqual(rt_b.orphan_subs_reclaimed, 1000)
            self.assertEqual(len(reclaimed_alerts), 1)
            self.assertEqual(reclaimed_alerts[0]["count"], 1000)

            # Verify stop() path uses 20ms budget (not 2ms)
            eng2.unsubscribe_quote = _slow_unsub
            for i in range(1, 50):
                rt_b.quote_subs["%06d.SH" % i] = i
            before_calls = sleep_calls[0]
            rt_b.begin_shutdown("stop_budget_test")
            released_on_stop = sleep_calls[0] - before_calls
            self.assertGreater(released_on_stop, 5)
            rt_b.stop_sync("done", timeout_s=2.0)
            eng2.stop()
        finally:
            eng.stop()

    def test_p2b_04_credit_debts_legacy_compact_fallback_without_dedicated_api(self):
        cfg = AgentConfig(_cfg_dict("p2b-04-debt"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        eng.disable_api("get_unclosed_compacts")  # host predates get_unclosed_compacts (#11)
        # Add a closed compact (status 50), a zero-vol/zero-bal compact, and an unknown-status compact
        eng._debts["8880002"].extend([
            {
                "m_strCompactId": "CLOSED-50",
                "m_eCompactType": 0,
                "m_eCompactStatus": 50,
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_nRealCompactVol": 100,
                "m_dRealCompactBalance": 1000.0,
            },
            {
                "m_strCompactId": "ZERO-BOTH",
                "m_eCompactType": 0,
                "m_eCompactStatus": 48,
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_nRealCompactVol": 0,
                "m_dRealCompactBalance": 0.0,
            },
            {
                "m_strCompactId": "UNKNOWN-ST",
                "m_eCompactType": 0,
                "m_eCompactStatus": None,
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_nRealCompactVol": 200,
                "m_dRealCompactBalance": 2000.0,
            },
        ])
        host = MockQmtHost(eng)
        g = host.make_globals()
        self.assertNotIn("get_unclosed_compacts", g)
        res = ApiResolver(host.context_info, g)
        be = RealQmtBackend(host.context_info, res, g, cfg)
        self.assertEqual(be.credit_debts_source(), "legacy_compact")

        # Spy single-arg call contract on get_credit_debts
        spy_args = []
        orig_gcd = be.get_credit_debts

        def _spy_gcd(baid):
            spy_args.append(baid)
            return orig_gcd(baid)

        be.get_credit_debts = _spy_gcd
        rt = qmt_agent.AgentRuntime(cfg, be)
        qa_fn = get_method("query_account").fn
        try:
            # CREDIT account calls get_credit_debts(baid) -> legacy COMPACT 3-arg -> filters closed
            req = {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True}
            with self.assertLogs("qmt_agent.agent.p2b-04-debt", level="WARNING") as cm:
                out = qa_fn(rt, req)
                qa_fn(rt, req)
            self.assertEqual(spy_args, ["8880002", "8880002"])
            self.assertEqual(len([m for m in cm.output if "get_unclosed_compacts unavailable" in m]), 1)
            degraded = [a for a in rt._pending_alerts if a[0] == "CREDIT_DEBTS_DEGRADED"]
            self.assertEqual([a[3] for a in degraded], [{"reason": "legacy_compact", "rows": 5}])
            ids = [d["compact_id"] for d in out["debts"]]
            self.assertNotIn("CLOSED-50", ids)
            self.assertNotIn("ZERO-BOTH", ids)
            self.assertIn("UNKNOWN-ST", ids)
            self.assertIn("FIN-001", ids)
            self.assertEqual(out["debts_closed_dropped"], 2)
            # Verify 3-arg COMPACT call (V-02) in host call log
            compact_calls = [c for c in host.call_log() if c[1] == "get_trade_detail_data" and "'COMPACT'" in c[2]]
            self.assertEqual(len(compact_calls), 2)
            self.assertEqual(len(compact_calls[0][2]), 3)
            gtd_calls = [c for c in host.call_log() if c[1] == "get_trade_detail_data"]
            self.assertTrue(gtd_calls)
            self.assertTrue(all(len(c[2]) == 3 for c in gtd_calls))  # never tries the 4-arg (…, C) form first

            # STOCK account with include_debts=True must NOT call get_credit_debts
            out_stk = qa_fn(rt, {"broker_account_id": "8880001", "account_type": "STOCK", "include_debts": True})
            self.assertEqual(out_stk["debts"], [])
            self.assertEqual(len(spy_args), 2)

            # V-02 compat: a host build accepting only (acc, atype, dtype, C) still works via signature fallback
            c_obj = object()
            gtd4_calls = []

            def _gtd4_impl(acc, atype, dtype, ctx):
                gtd4_calls.append((acc, atype, dtype, ctx))
                return [dtype]

            gtd4 = PybindFunc("get_trade_detail_data", (4,), _gtd4_impl)
            be4 = RealQmtBackend(c_obj, ApiResolver(None, {"get_trade_detail_data": gtd4}), {}, cfg)
            self.assertEqual(be4.get_trade_detail_data("8880001", "STOCK", "ORDER"), ["ORDER"])
            self.assertEqual(be4._form_cache[("get_trade_detail_data", None)][1], 1)
            self.assertEqual(be4.get_trade_detail_data("8880001", "STOCK", "DEAL"), ["DEAL"])
            self.assertEqual(gtd4_calls, [("8880001", "STOCK", "ORDER", c_obj), ("8880001", "STOCK", "DEAL", c_obj)])
        finally:
            eng.stop()

    def test_p2b_04_credit_debts_use_get_unclosed_compacts(self):
        cfg = AgentConfig(_cfg_dict("p2b-04-unclosed"))
        eng = MockQmtBackend(accounts=cfg.accounts, pybind_objects=True)
        eng._debts["8880002"].extend([
            {"m_strCompactId": "CLOSED-50", "m_eCompactType": 0, "m_eCompactStatus": 50, "m_strExchangeID": "SH",
             "m_strInstrumentID": "600000", "m_nRealCompactVol": 100, "m_dRealCompactBalance": 1000.0},
            {"m_strCompactId": "ZERO-BOTH", "m_eCompactType": 0, "m_eCompactStatus": 48, "m_strExchangeID": "SH",
             "m_strInstrumentID": "600000", "m_nRealCompactVol": 0, "m_dRealCompactBalance": 0.0},
            # A fixture supplying both fee spellings keeps its explicit m_dRealCompactFare
            {"m_strCompactId": "FARE-KEEP", "m_eCompactType": 0, "m_eCompactStatus": 48, "m_strExchangeID": "SH",
             "m_strInstrumentID": "600000", "m_nRealCompactVol": 100, "m_dRealCompactBalance": 1000.0,
             "m_dRealCompactInterest": 99.0, "m_dRealCompactFare": 7.5},
        ])
        host = MockQmtHost(eng)
        g = host.make_globals()
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        rt = qmt_agent.AgentRuntime(cfg, be)
        rt_mock = qmt_agent.AgentRuntime(cfg, eng)
        qa_fn = get_method("query_account").fn
        req = {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True}
        try:
            self.assertEqual(be.credit_debts_source(), "get_unclosed_compacts")
            self.assertIn("get_unclosed_compacts", be.capabilities())
            self.assertIn("get_unclosed_compacts", eng.capabilities())
            out = qa_fn(rt, req)
            # Only the dedicated G-layer 2-arg call; "COMPACT" is never queried
            dedicated = [c for c in host.call_log() if c[1] == "get_unclosed_compacts"]
            self.assertEqual([(c[0], c[2]) for c in dedicated], [("G", (repr("8880002"), repr("CREDIT")))])
            self.assertEqual([c for c in host.call_log() if "'COMPACT'" in c[2]], [])
            ids = [d["compact_id"] for d in out["debts"]]
            self.assertEqual(ids, ["FIN-001", "SLO-001", "FARE-KEEP"])
            self.assertEqual(out["debts_closed_dropped"], 1)  # ZERO-BOTH; CLOSED-50 never leaves the host
            fin = out["debts"][0]
            self.assertIsNone(fin["compact_status"])
            self.assertEqual((fin["compact_type"], fin["real_compact_interest"]), (0, 100.0))
            self.assertEqual(fin["due_date"], "20270601")
            self.assertEqual(out["debts"][2]["real_compact_interest"], 7.5)
            self.assertEqual([a for a in rt._pending_alerts if a[0] == "CREDIT_DEBTS_DEGRADED"], [])
            # mock_backend and real_on_mock_host report identical debts
            self.assertEqual(qa_fn(rt_mock, req)["debts"], out["debts"])
            # A signature drift surfaces as E_QMT_EXCEPTION instead of silently falling back to "COMPACT"
            g3 = dict(g)
            g3["get_unclosed_compacts"] = PybindFunc("get_unclosed_compacts", (3,), lambda a, t, c: [])
            be3 = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g3), g3, cfg)
            n_before = len(host.call_log())
            with self.assertRaises(RpcError) as ctx:
                be3.get_credit_debts("8880002")
            self.assertEqual(ctx.exception.code, E_QMT_EXCEPTION)
            self.assertEqual(host.call_log()[n_before:], [])
        finally:
            eng.stop()

    def test_p2b_04_debt_alias_priority_and_open_filter_on_unclosed_rows(self):
        dbl = 1.7976931348623157e308
        both = make_pybind_class("CStkUnclosedCompacts", {
            "m_strCompactId": "", "m_strCompactID": "C123", "m_dRealCompactInterest": dbl,
            "m_dRealCompactFare": 88.5, "m_nRetEndDate": 0, "m_nRetendDate": 20261231, "m_nRealCompactVol": 0,
            "m_dRealCompactBalance": 0.0, "m_eCompactRenewalStatus": 50,
        })()
        d = normalize_debt(both)
        self.assertEqual((d["compact_id"], d["real_compact_interest"], d["due_date"]), ("C123", 88.5, "20261231"))
        self.assertIsNone(d["compact_status"])  # renewal status never maps to compact_status
        self.assertEqual(filter_open_compacts([d]), ([d], 0))
        # Official m_dRealCompactFare wins; a sentinel/NaN yields to the legacy spelling; 0.0 is a real value
        self.assertEqual(normalize_debt({"m_dRealCompactFare": float("nan"), "m_dRealCompactInterest": 12.0})
                         ["real_compact_interest"], 12.0)
        self.assertEqual(normalize_debt({"m_dRealCompactFare": 0.0, "m_dRealCompactInterest": 12.0})
                         ["real_compact_interest"], 0.0)
        self.assertEqual(normalize_debt({"m_strCompactId": "  "})["compact_id"], "")
        for raw, want in ((48, 48), (49, 49), (PybindEnum(48), 48), (PybindEnum(49), 49), (b"0", 0), ("1", 1)):
            self.assertEqual(normalize_debt({"m_eCompactType": raw})["compact_type"], want)
        rows = [
            normalize_debt({"m_strCompactId": cid, "m_nRealCompactVol": v, "m_dRealCompactBalance": b,
                            "m_dRealCompactFare": f})
            for cid, v, b, f in (
                ("BAL", 0, 500.0, 0.0), ("FARE", 0, 0.0, 3.2), ("SETTLED", 0, 0.0, 0.0),
                ("SETTLED-NOFARE", 0, 0.0, None), ("DRIFT", None, None, None),
            )
        ]
        kept, dropped = filter_open_compacts(rows)
        self.assertEqual([r["compact_id"] for r in kept], ["BAL", "FARE", "DRIFT"])
        self.assertEqual(dropped, 2)

    def test_p2b_04_credit_debt_shape_note_names_only_one_shot_per_runtime(self):
        cfg = AgentConfig(_cfg_dict("p2b-04-shape"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        host = MockQmtHost(eng)
        g = host.make_globals()
        owner_reads = []

        def _owner(self):
            owner_reads.append(1)
            return "SECRET-777"

        odd_base = make_pybind_class("COddCompact", {"m_strCompactID": "X9", "m_dSomething": 12.5,
                                                     "m_strCorrupt": PoisonAttr()})
        odd_cls = type("COddCompact", (odd_base,), {
            "__slots__": (),
            "m_strOwner": property(_owner),
            "calcRisk": lambda self: "SECRET-777",
        })
        # The first sample has no public attributes; the diagnostic picks the first informative one
        rows = [object(), odd_cls()]
        g["get_unclosed_compacts"] = PybindFunc("get_unclosed_compacts", (2,), lambda acc, atype: list(rows))
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        qa_fn = get_method("query_account").fn
        req = {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True}
        try:
            rt1 = qmt_agent.AgentRuntime(cfg, be)
            with self.assertLogs("qmt_agent.agent.p2b-04-shape", level="WARNING") as cm:
                out = qa_fn(rt1, req)
                qa_fn(rt1, req)
            self.assertEqual([d["compact_id"] for d in out["debts"]], [None, "X9"])  # drifted rows are retained
            notes = [m for m in cm.output if "raw attribute names" in m]
            self.assertEqual(len(notes), 1)
            self.assertIn("row_type=COddCompact", notes[0])
            for name in ("'m_dSomething'", "'m_strCompactID'", "'m_strCorrupt'", "'m_strOwner'"):
                self.assertIn(name, notes[0])
            for leaked in ("calcRisk", "12.5", "X9", "SECRET-777"):
                self.assertNotIn(leaked, notes[0])
            self.assertEqual(owner_reads, [])  # names are classified on the class: no instance getter runs
            alerts = [a for a in rt1._pending_alerts if a[0] == "CREDIT_DEBTS_DEGRADED"]
            self.assertEqual(len(alerts), 1)
            self.assertEqual(alerts[0][3], {"reason": "shape_drift", "rows": 2, "row_type": "COddCompact",
                                            "attrs": ["m_dSomething", "m_strCompactID", "m_strCorrupt", "m_strOwner"]})
            # One-shot state is per AgentRuntime, not process-global
            rt2 = qmt_agent.AgentRuntime(cfg, be)
            rows[:] = [object()]  # no public attributes: names-only, never a repr/address
            with self.assertLogs("qmt_agent.agent.p2b-04-shape", level="WARNING") as cm2:
                qa_fn(rt2, req)
            self.assertEqual(len(cm2.output), 1)
            self.assertIn("row_type=object raw attribute names=[]", cm2.output[0])
            self.assertNotIn("0x", cm2.output[0])
        finally:
            eng.stop()

    def test_p2b_04_unclosed_compacts_non_sequence_host_return_yields_empty(self):
        cfg = AgentConfig(_cfg_dict("p2b-04-nonseq"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        host = MockQmtHost(eng)
        g = host.make_globals()
        ret = [None]
        g["get_unclosed_compacts"] = PybindFunc("get_unclosed_compacts", (2,), lambda acc, atype: ret[0])
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        try:
            for bad in ({"m_strCompactId": "C1"}, -1, 0, True, False, 3.5, "C1", b"C1", None):
                ret[0] = bad
                self.assertEqual(be.get_credit_debts("8880002"), [], bad)
            row = {"m_strCompactId": "C1"}
            ret[0] = (row,)
            self.assertEqual(be.get_credit_debts("8880002"), [row])
        finally:
            eng.stop()

    def test_p2b_04_credit_debts_empty_with_debt_note_one_shot(self):
        cfg = AgentConfig(_cfg_dict("p2b-04-emptydebt"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        host = MockQmtHost(eng)
        g = host.make_globals()
        g["get_unclosed_compacts"] = PybindFunc("get_unclosed_compacts", (2,), lambda acc, atype: [])
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        qa_fn = get_method("query_account").fn
        req = {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True}
        try:
            rt = qmt_agent.AgentRuntime(cfg, be)
            with self.assertLogs("qmt_agent.agent.p2b-04-emptydebt", level="WARNING") as cm:
                out = qa_fn(rt, req)
                qa_fn(rt, req)
            self.assertGreater(out["account"]["total_debt"], 0)
            self.assertEqual(out["debts"], [])
            self.assertEqual(len(cm.output), 1)
            self.assertIn("source=get_unclosed_compacts", cm.output[0])
            for leaked in ("8880002", "200000", "150000", "50000"):
                self.assertNotIn(leaked, cm.output[0])
            alerts = [a for a in rt._pending_alerts if a[0] == "CREDIT_DEBTS_DEGRADED"]
            self.assertEqual([a[3] for a in alerts], [{"reason": "empty_with_debt", "source": "get_unclosed_compacts"}])
            # No outstanding debt on the account: an empty compact list is expected, not degraded
            eng._assets[("8880002", "CREDIT")].update({"m_dTotalDebt": 0.0, "m_dFinDebt": 0.0, "m_dSloDebt": 0.0})
            rt_zero = qmt_agent.AgentRuntime(cfg, be)
            qa_fn(rt_zero, req)
            self.assertEqual([a for a in rt_zero._pending_alerts if a[0] == "CREDIT_DEBTS_DEGRADED"], [])
        finally:
            eng.stop()

    def test_p2b_05_pybind_normalization_hardening(self):
        cfg = AgentConfig(_cfg_dict("p2b-05-norm"))
        cls = make_pybind_class(
            "COrderDetail",
            {
                "m_strAccountID": "8880002",
                "m_nAccountType": PybindEnum(3, "CREDIT"),
                "m_strOrderSysID": "SYS999",
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_nOrderStatus": PybindEnum(50, "REPORTED"),
                "m_dLimitPrice": float("nan"),
                "m_nVolumeTotalOriginal": 100,
                "m_strCancelInfo": PoisonAttr("corrupt gbk"),
                "m_strRemark": "Q11Y700001G",
            },
        )
        obj = cls()
        with self.assertRaises(TypeError):
            vars(obj)
        with self.assertRaises(AttributeError):
            obj.new_attr = 1

        raw = _raw_dict(obj)
        self.assertTrue(raw)
        self.assertEqual(raw["m_strAccountID"], "8880002")
        self.assertEqual(raw["m_nAccountType"], 3)
        self.assertIsNone(raw["m_dLimitPrice"])
        self.assertNotIn("m_strCancelInfo", raw)

        norm = normalize_order(obj, config=cfg, include_raw=True)
        self.assertEqual(norm["account_type"], "CREDIT")
        self.assertEqual(norm["status"], 50)
        self.assertIsNone(norm["price"])
        self.assertIsNone(norm["cancel_info"])
        self.assertEqual(norm["symbol"], "600000.SH")

        # timetag fallback and volume stays None (D-12)
        row = normalize_quote_row("600000.SH", {"timetag": "20261202 09:30:05.500", "lastPrice": 10.5, "pvolume": 999})
        self.assertEqual(len(row), 14)
        self.assertGreater(row[1], 1700000000000)
        self.assertIsNone(row[7])

        # Debt compact_status normalization
        d = normalize_debt({"m_strCompactId": "C1", "m_eCompactStatus": PybindEnum(50, "DONE")})
        self.assertEqual(d["compact_status"], 50)

    def test_p2b_06_backtest_guard_via_real_sink_hooks(self):
        live_cfg = _cfg_dict("p2b-06-shared")
        live_eng = MockQmtBackend(accounts=live_cfg["accounts"], pybind_objects=True)
        live_host = MockQmtHost(live_eng, backtest=False)
        load_entry_strategy(live_host, live_cfg)
        live_host.run_init(timeout_s=2.0)

        bt_eng = MockQmtBackend(accounts=live_cfg["accounts"], pybind_objects=True)
        bt_host = MockQmtHost(bt_eng, backtest=True)
        bt_ns = load_entry_strategy(bt_host, live_cfg)
        try:
            reg = getattr(sys, "_qgw_agents")
            live_rt = reg["p2b-06-shared"]
            self.assertFalse(getattr(live_rt, "blocked", False))

            # Run backtest strategy init -> blocked, does NOT touch registry or orphan ledger
            bt_host.run_init(timeout_s=2.0)
            self.assertEqual(bt_ns["_AGENT_ID"], "__qgw_backtest_blocked__")
            self.assertIs(reg["p2b-06-shared"], live_rt)
            self.assertFalse(live_rt._stopping)

            before_aseq = live_rt.link.aseq_head()
            # Trigger an order callback from backtest engine -> flows through bt_ns["order_callback"](C_bt, obj)
            bt_eng.inject_external_order("8880001", "STOCK", "600000.SH", 100, 10.0, remark="BT_FAKE")
            time.sleep(0.05)
            self.assertEqual(live_rt.link.aseq_head(), before_aseq)

            # Even direct call targeting live agent_id with backtest ContextInfo is dropped
            fake_order = bt_eng._to_obj({"m_strAccountID": "8880001", "m_strOrderSysID": "BT1"}, kind="order")
            qmt_agent.on_order(bt_host.context_info, fake_order, agent_id="p2b-06-shared")
            self.assertEqual(live_rt.link.aseq_head(), before_aseq)
        finally:
            live_host.run_stop(timeout_s=2.0)
            live_eng.stop()
            bt_eng.stop()

    def test_p2b_07_strategy_remark_sync_and_context_readonly(self):
        cfg = AgentConfig(_cfg_dict("p2b-07-rem", sync_strategy_remark=True))
        eng = MockQmtBackend(accounts=cfg.accounts)
        host = MockQmtHost(eng)
        g = host.make_globals()
        g["strategyRemark"] = "ORIG_REMARK"
        observed_during = []
        orig_po = eng.passorder

        def _spy_po(*args):
            observed_during.append(g["strategyRemark"])
            return orig_po(*args)

        eng.passorder = _spy_po
        res = ApiResolver(host.context_info, g)
        be = RealQmtBackend(host.context_info, res, g, cfg)
        try:
            be.passorder(23, 1101, "8880001", "600000.SH", 11, 10.0, 100, "QGW", 2, "Q11Y700001G")
            self.assertEqual(observed_during, ["Q11Y700001G"])
            self.assertEqual(g["strategyRemark"], "ORIG_REMARK")

            # When host did NOT inject strategyRemark, RealQmtBackend must NOT create the key
            g2 = host.make_globals()
            g2.pop("strategyRemark", None)
            res2 = ApiResolver(host.context_info, g2)
            be2 = RealQmtBackend(host.context_info, res2, g2, cfg)
            be2.passorder(23, 1101, "8880001", "600000.SH", 11, 10.0, 100, "QGW", 2, "Q11Y700002H")
            self.assertNotIn("strategyRemark", g2)

            # Verify MockContextInfo rejects writes
            with self.assertRaises(AttributeError):
                host.context_info.injected = 123
        finally:
            eng.stop()

    def test_p2b_08_resolver_priority_x_layer_and_garbage_filter(self):
        eng = MockQmtBackend(accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}])
        x_mod = make_ext_module(eng)
        host = MockQmtHost(eng, inject_enum_garbage=True, x_module=x_mod)
        g = host.make_globals()
        try:
            # Default x_enabled=False excludes X-only get_cb_info
            r_off = ApiResolver(host.context_info, g, x_module=x_mod, x_enabled=False)
            self.assertFalse(r_off.has("get_cb_info"))
            self.assertTrue(r_off.has("get_instrument_detail"))
            self.assertEqual(r_off.get("get_instrument_detail").name, "get_instrumentdetail")
            self.assertEqual(r_off.get("get_instrument_detail").layer, "C")
            # Enum garbage keys never enter caps
            for garbage in ("48", "49", "j", "w"):
                self.assertNotIn(garbage, r_off.caps())
            # Unregistered canonical raises ValueError
            with self.assertRaises(ValueError):
                r_off.all("totally_unknown_api")

            # With x_enabled=True, X-layer get_cb_info resolves; get_sector_list still G-only
            r_on = ApiResolver(host.context_info, g, x_module=x_mod, x_enabled=True)
            self.assertTrue(r_on.has("get_cb_info"))
            self.assertEqual(r_on.get("get_cb_info").layer, "X")
            self.assertEqual([a.layer for a in r_on.all("get_sector_list")], ["G"])
        finally:
            eng.stop()

    def test_p2b_09_logsink_memory_fallback_redaction_rollover_and_pagination(self):
        secret = "top_secret_agent_token_0123456789_abcdef"
        # 1) Unwritable log_dir (child path under a regular file fails on both POSIX and Windows) -> memory mode
        tmp_blk = tempfile.mkdtemp(prefix="qgw_p2b09_blk_")
        blocker_file = os.path.join(tmp_blk, "not_a_dir")
        with open(blocker_file, "w") as bf:
            bf.write("x")
        bad_dir = os.path.join(blocker_file, "sub_cannot_mkdir")
        cfg = AgentConfig(_cfg_dict("p2b-09-mem", auth_token=secret, log_dir=bad_dir, log_level="INFO"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, eng)
        rt._setup_logging()
        try:
            self.assertEqual(rt._log_mode, "memory")
            self.assertIsNotNone(rt._log_error)
            rt.log.info("hello info with %s", secret)
            try:
                raise RuntimeError("boom %s" % secret)
            except RuntimeError:
                rt.log.exception("caught error")
            # Give QueueListener a moment to flush into MemoryRingHandler
            deadline = mono() + 1.0
            while mono() < deadline:
                recs, _nxt, _drp = rt.snapshot_logs(since_seq=0, min_level="INFO", limit=10)
                if len(recs) >= 2:
                    break
                time.sleep(0.01)
            recs, nxt, _drp = rt.snapshot_logs(since_seq=0, min_level="INFO", limit=10)
            self.assertGreaterEqual(len(recs), 2)
            for row in recs:
                self.assertNotIn(secret, row[4])
            # Pagination via sys.logs
            logs_fn = get_method("sys.logs").fn
            p1 = logs_fn(rt, {"since_seq": 0, "min_level": "INFO", "limit": 1})
            self.assertEqual(len(p1["records"]), 1)
            p2 = logs_fn(rt, {"since_seq": p1["next_seq"], "min_level": "INFO", "limit": 10})
            self.assertGreaterEqual(len(p2["records"]), 1)
            self.assertNotEqual(p1["records"][0][0], p2["records"][0][0])
        finally:
            rt._close_logging()
            eng.stop()
            shutil.rmtree(tmp_blk, ignore_errors=True)

        # 2) Runtime rollover failure degrades automatically to memory mode
        tmp_dir = tempfile.mkdtemp(prefix="qgw_p2b09_")
        try:
            cfg2 = AgentConfig(_cfg_dict("p2b-09-roll", auth_token=secret, log_dir=tmp_dir, log_level="INFO"))
            eng2 = MockQmtBackend(accounts=cfg2.accounts)
            rt2 = qmt_agent.AgentRuntime(cfg2, eng2)
            rt2._setup_logging()
            self.assertEqual(rt2._log_mode, "file+memory")
            fh = rt2._log_file_handler
            self.assertIsNotNone(fh)

            def _boom_rotate(src, dst):
                raise PermissionError("disk read-only on rollover")

            fh.rotate = _boom_rotate
            fh.doRollover()
            self.assertTrue(fh._dead)
            self.assertEqual(rt2._log_mode, "memory")
            rt2._close_logging()
            eng2.stop()
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    def test_p2b_18_needs_main_timer_six_conditions_and_console_m_thread(self):
        # 1) All 6 conditions false -> main_timer is False
        base_cfg = AgentConfig(
            _cfg_dict(
                "p2b-18-none",
                dispatch_mode="direct",
                subscribe_thread="any",
                log_console_level="OFF",
                trade_callback_mode="hooks",
                download_thread="worker",
            )
        )
        eng0 = MockQmtBackend(accounts=base_cfg.accounts)
        rt0 = qmt_agent.boot(None, base_cfg, backend=eng0)
        try:
            self.assertFalse(rt0.main_timer)
            self.assertFalse(rt0.sys_info()["main_timer"])
            self.assertEqual(eng0.registered_timers, [])
        finally:
            rt0.stop_sync("done", timeout_s=2.0)
            eng0.stop()

        # 2) Each of the 5 config conditions individually triggers qgw_bridge_tick registration
        cases = [
            {"dispatch_mode": "bridge"},
            {"subscribe_thread": "main"},
            {"log_console_level": "WARNING"},
            {"trade_callback_mode": "hybrid"},
            {"download_thread": "main"},
        ]
        for idx, ov in enumerate(cases):
            c = AgentConfig(_cfg_dict("p2b-18-c%d" % idx, **ov))
            e = MockQmtBackend(accounts=c.accounts)
            r = qmt_agent.boot(None, c, backend=e)
            try:
                self.assertTrue(r.main_timer, "expected main_timer=True for %r" % (ov,))
                self.assertTrue(r.sys_info()["main_timer"])
                self.assertTrue(any(name == "qgw_bridge_tick" for name, _p in e.registered_timers))
            finally:
                r.stop_sync("done", timeout_s=2.0)
                e.stop()

        # 3) 6th condition: pending orphans triggers main_timer even with all 5 config knobs off
        c_orp = AgentConfig(_cfg_dict("p2b-18-orp"))
        e_orp = MockQmtBackend(accounts=c_orp.accounts)
        e_orp.unsubscribe_quote = lambda sid: (time.sleep(0.002), True)[1]
        getattr(sys, "_qgw_orphan_subs", {})
        setattr(sys, "_qgw_orphan_subs", {"p2b-18-orp": [(i, e_orp, None) for i in range(1, 20)]})
        r_orp = qmt_agent.boot(None, c_orp, backend=e_orp)
        try:
            self.assertTrue(r_orp.orphans_pending())
            self.assertTrue(r_orp.main_timer)
            self.assertTrue(any(name == "qgw_bridge_tick" for name, _p in e_orp.registered_timers))
        finally:
            r_orp.stop_sync("done", timeout_s=2.0)
            e_orp.stop()

        # 4) direct+any+WARNING on MockQmtHost prints WARNING to stdout strictly on mock-main thread
        c_con = _cfg_dict(
            "p2b-18-console",
            dispatch_mode="direct",
            subscribe_thread="any",
            log_console_level="WARNING",
        )
        eng_c = MockQmtBackend(accounts=c_con["accounts"], bridge_tick_interval_s=0.01)
        host_c = MockQmtHost(eng_c)
        load_entry_strategy(host_c, c_con)
        buf = io.StringIO()
        print_threads = []
        orig_stdout = sys.stdout

        class _CaptureStdout(object):
            def write(self, s):
                if "console_marker_xyz" in s:
                    print_threads.append(threading.get_ident())
                return buf.write(s)

            def flush(self):
                buf.flush()

        try:
            host_c.run_init(timeout_s=2.0)
            rt_c = getattr(sys, "_qgw_agents")["p2b-18-console"]
            self.assertTrue(rt_c.main_timer)
            sys.stdout = _CaptureStdout()
            rt_c.log.warning("console_marker_xyz")
            deadline = mono() + 2.0
            while not print_threads and mono() < deadline:
                time.sleep(0.02)
            self.assertTrue(print_threads, "WARNING log was not printed to stdout by M-thread timer")
            self.assertEqual(print_threads[0], eng_c.main_thread_id)
        finally:
            sys.stdout = orig_stdout
            host_c.run_stop(timeout_s=2.0)
            eng_c.stop()

    def test_p2b_19_invoke_error_classification_and_form_cache(self):
        cfg = AgentConfig(_cfg_dict("p2b-19-inv"))
        # 1) Empty resolution -> 3108 E_QMT_API_UNAVAILABLE
        empty_res = ApiResolver(None, {})
        be_empty = RealQmtBackend(None, empty_res, {}, cfg)
        with self.assertRaises(RpcError) as cm:
            be_empty._invoke("get_etf_iopv", (("510300.SH",),))
        self.assertEqual(cm.exception.code, E_QMT_API_UNAVAILABLE)

        # 2) Resolved but all forms mismatch signature -> E_QMT_EXCEPTION with tried + last_error
        strict_fn = PybindFunc("get_etf_iopv", (9,), lambda *a: 1.0)
        res_mis = ApiResolver(None, {"get_etf_iopv": strict_fn})
        be_mis = RealQmtBackend(None, res_mis, {}, cfg)
        with self.assertRaises(RpcError) as cm2:
            be_mis._invoke("get_etf_iopv", (("510300.SH",), ("510300.SH", "extra")))
        self.assertEqual(cm2.exception.code, E_QMT_EXCEPTION)
        self.assertEqual(cm2.exception.data["tried"], [["G", 1], ["G", 2]])
        self.assertIn("incompatible function arguments", cm2.exception.data["last_error"])

        # 3) Cached form hit: single call only; even if TypeError('takes ...') raised later, NO retry of other forms
        call_count = [0]

        def _flaky(*args):
            call_count[0] += 1
            if call_count[0] == 1:
                return 42
            raise TypeError("flaky() takes 1 positional argument but runtime failed")

        res_cache = ApiResolver(None, {"get_etf_iopv": _flaky})
        be_cache = RealQmtBackend(None, res_cache, {}, cfg)
        r1, _, idx1 = be_cache._invoke("get_etf_iopv", (("a",), ("a", "b")))
        self.assertEqual((r1, idx1), (42, 0))
        with self.assertRaises(TypeError):
            be_cache._invoke("get_etf_iopv", (("a",), ("a", "b")))
        self.assertEqual(call_count[0], 2)  # strictly 1 call on cache hit, no fallback to form 1!

        # 4) Semantic TypeError (no sig marker) propagates on first form immediately
        sem_calls = [0]

        def _semantic_te(*args):
            sem_calls[0] += 1
            raise TypeError("unsupported operand type(s) for +: 'NoneType' and 'int'")

        res_sem = ApiResolver(None, {"get_etf_iopv": _semantic_te})
        be_sem = RealQmtBackend(None, res_sem, {}, cfg)
        with self.assertRaises(TypeError):
            be_sem._invoke("get_etf_iopv", (("a",), ("a", "b")))
        self.assertEqual(sem_calls[0], 1)

        # 5) accept rejects all forms -> returns first result without caching
        acc_calls = [0]

        def _zero_fn(*args):
            acc_calls[0] += 1
            return 0

        res_acc = ApiResolver(None, {"get_bond_facevalue": _zero_fn})
        be_acc = RealQmtBackend(None, res_acc, {}, cfg)
        val, _, fidx = be_acc._invoke(
            "get_bond_facevalue",
            (("113050", "SH"), ("113050.SH", "SH")),
            accept=lambda v: v > 0,
        )
        self.assertEqual((val, fidx), (0, 0))
        self.assertNotIn(("get_bond_facevalue", None), be_acc._form_cache)
        self.assertEqual(acc_calls[0], 2)

        # 6) classify_host_exc maps VIP/permission keywords -> E_QMT_PERMISSION, others -> E_QMT_EXCEPTION
        self.assertEqual(classify_host_exc(RuntimeError("VIP权限不足")), E_QMT_PERMISSION)
        self.assertEqual(classify_host_exc(RuntimeError("Level2 not authorized")), E_QMT_PERMISSION)
        self.assertEqual(classify_host_exc(RuntimeError("connection reset")), E_QMT_EXCEPTION)

    def test_p2b_review_whole_quote_bare_key_collision_drops_and_alerts(self):
        """Opus P1-2 + Carbon P2-4: colliding bare 6-digit SH/SZ keys are dropped with ambiguous=True alert."""
        cfg = AgentConfig(_cfg_dict("p2b-rev-bare"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, eng)

        class _RecTransport(object):
            def __init__(self):
                self.frames = []

            def send_frame(self, payload):
                self.frames.append(payload)

            def close(self, reason):
                pass

        tr = _RecTransport()
        sched = ThreadedDualPriorityScheduler()
        conn = Conn(1, tr, sched, 1 << 20)
        conn.sid = 1
        conn.live = True
        with rt.link.emit_lock:
            rt.link.current = conn

        try:
            rt.link.set_whole_quote_filter(["000001.SH", "000001.SZ", "600000.SH"])
            rt.link._flush_whole_batch(
                conn,
                {
                    "000001": {"time": 1764639000500, "lastPrice": 3300.0},
                    "600000": {"time": 1764639000500, "lastPrice": 10.50},
                },
            )
            # Only unambiguous 600000 -> 600000.SH is sent; colliding 000001 is dropped!
            self.assertEqual(len(tr.frames), 1)
            env, _ = decode_envelope(tr.frames[0])
            rows = env["p"]["rows"]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][0], "600000.SH")

            # Alert WHOLE_QUOTE_BARE_KEY emitted with ambiguous=True
            kind, item = sched.pop_next(timeout_s=0.5)
            self.assertEqual(kind, "hi")
            self.assertEqual(item[0], "ctrl")
            self.assertEqual(item[1], "alert")
            alert = item[2]
            self.assertEqual(alert["code"], "WHOLE_QUOTE_BARE_KEY")
            self.assertTrue(alert["data"]["ambiguous"])
            self.assertEqual(alert["data"]["key"], "000001")
        finally:
            sched.close()
            eng.stop()

    def test_p2b_review_logging_isolation_dict_args_and_redacting_queue_handler(self):
        """Carbon P1-1 + Opus P2-16b: propagate=False, permanent NullHandler, dict args, exc_info redaction."""
        secret = "secret_iso_token_9876543210_abcdefghij"
        pkg_logger = logging.getLogger("qmt_agent")
        self.assertFalse(pkg_logger.propagate)
        self.assertTrue(any(isinstance(h, logging.NullHandler) for h in pkg_logger.handlers))

        root_records = []

        class _RootSpy(logging.Handler):
            def emit(self, record):
                root_records.append(record)

        root_logger = logging.getLogger()
        spy = _RootSpy()
        root_logger.addHandler(spy)
        cfg = AgentConfig(_cfg_dict("p2b-rev-log", auth_token=secret, log_level="INFO"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        rt = qmt_agent.AgentRuntime(cfg, eng)
        rt._setup_logging()
        try:
            # Verify RedactingQueueHandler.prepare redacts exc_info & clears exc_text before queueing
            q = queue.Queue()
            rqh = RedactingQueueHandler(q, secrets_fn=lambda: [secret])
            try:
                raise RuntimeError("connect fail token=%s" % secret)
            except RuntimeError:
                rec = rt.log.makeRecord(
                    rt.log.name, logging.ERROR, __file__, 0, "err=%s", (RuntimeError("arg=" + secret),), sys.exc_info()
                )
            prepared = rqh.prepare(rec)
            self.assertNotIn(secret, prepared.msg)
            self.assertNotIn(secret, prepared.message)
            self.assertIn("Traceback", prepared.msg)
            self.assertIsNone(prepared.exc_text)

            # Opus R2-P2-1: monkeypatch QueueHandler.prepare with CPython 3.6 body and verify
            # RedactingQueueHandler retains full redacted Traceback without mutating shared record.
            orig_base_prepare = logging.handlers.QueueHandler.prepare

            def _py36_queue_prepare(self_qh, record):
                self_qh.format(record)
                record.msg = record.message
                record.args = None
                record.exc_info = None
                return record

            logging.handlers.QueueHandler.prepare = _py36_queue_prepare
            try:
                q36 = queue.Queue()
                rqh36 = RedactingQueueHandler(q36, secrets_fn=lambda: [secret])
                ring36 = MemoryRingHandler(16, secrets_fn=lambda: [secret])
                listener36 = logging.handlers.QueueListener(q36, ring36, respect_handler_level=True)
                listener36.start()
                try:
                    try:
                        raise ValueError("py36 boom %s" % secret)
                    except ValueError:
                        orig_rec = rt.log.makeRecord(
                            rt.log.name, logging.ERROR, __file__, 0, "outer=%s", (secret,), sys.exc_info()
                        )
                    rqh36.emit(orig_rec)
                    # Original record must NOT be mutated (safe for sibling handlers on CPython 3.6)
                    self.assertIsNotNone(orig_rec.exc_info)
                    self.assertEqual(orig_rec.args, (secret,))
                    dl36 = mono() + 1.0
                    recs36 = []
                    while mono() < dl36:
                        recs36, _, _ = ring36.snapshot(since_seq=0, min_levelno=logging.ERROR, limit=10)
                        if recs36:
                            break
                        time.sleep(0.01)
                    self.assertEqual(len(recs36), 1)
                    self.assertIn("Traceback", recs36[0][4])
                    self.assertIn("ValueError: py36 boom ***", recs36[0][4])
                    self.assertNotIn(secret, recs36[0][4])
                finally:
                    listener36.stop()
            finally:
                logging.handlers.QueueHandler.prepare = orig_base_prepare

            # Log from background thread including dict mapping args & exc_info -> zero root propagation!
            done = threading.Event()

            def _bg():
                rt.log.warning("dict_arg=%(tok)s", {"tok": secret})
                try:
                    raise RuntimeError("bg boom %s" % secret)
                except RuntimeError:
                    rt.log.exception("bg exc")
                done.set()

            threading.Thread(target=_bg, daemon=True).start()
            self.assertTrue(done.wait(2.0))

            deadline = mono() + 1.0
            recs = []
            while mono() < deadline:
                recs, _, _ = rt.snapshot_logs(since_seq=0, min_level="WARNING", limit=10)
                if len(recs) >= 2:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(len(recs), 2)
            self.assertEqual(root_records, [])
            joined = "\n".join(r[4] for r in recs)
            self.assertIn("dict_arg=***", joined)
            self.assertNotIn(secret, joined)

            # After _close_logging, permanent NullHandler remains attached (prevents logging.lastResort)
            rt._close_logging()
            self.assertTrue(any(isinstance(h, logging.NullHandler) for h in pkg_logger.handlers))
        finally:
            rt._close_logging()
            root_logger.removeHandler(spy)
            eng.stop()

    def test_p2b_review_unsubscribe_seq_layer_fallback_when_ctx_lacks_unsub(self):
        """Carbon P1-4: subscribe on CTX + unsubscribe_quote only on C must fall back to C instead of 3108."""
        cfg = AgentConfig(_cfg_dict("p2b-rev-unsub"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        host = MockQmtHost(eng, c_subscribe_arity=None, ctx_subscribe_arity=5)
        # Build a ContextInfo whose inner CTX has subscribe_quote (5-arg) but NO unsubscribe_quote,
        # while C has unsubscribe_quote (matches big-QMT doc/qmt-api-reference.md §2 asymmetry).
        unsub_calls = []

        class _InnerOnlySub(object):
            __slots__ = ()
            subscribe_quote = host.context_info.context.subscribe_quote

        inner_only = _InnerOnlySub()

        class _OuterWithUnsub(object):
            __slots__ = ()
            context = property(lambda self: inner_only)
            do_back_test = property(lambda self: False)
            unsubscribe_quote = PybindFunc(
                "unsubscribe_quote",
                (1,),
                lambda sid: (unsub_calls.append(sid), eng.unsubscribe_quote(sid))[1],
            )

        ctx_asym = _OuterWithUnsub()
        g = host.make_globals()
        res = ApiResolver(ctx_asym, g)
        be = RealQmtBackend(ctx_asym, res, g, cfg)
        try:
            self.assertEqual(res.get("subscribe_quote").layer, "CTX")
            self.assertIsNone(res.get("unsubscribe_quote", layer="CTX"))
            self.assertEqual(res.get("unsubscribe_quote").layer, "C")

            sid = be.subscribe_quote("600000.SH", "tick", lambda d: None)
            self.assertEqual(be.seq_layer(sid), "CTX")
            ok = be.unsubscribe_quote(sid)
            self.assertTrue(ok)
            self.assertEqual(unsub_calls, [sid])
            self.assertNotIn(sid, eng._quote_subs)
        finally:
            eng.stop()

    def test_p2b_review_p2_hardenings_upgrade_timers_poison_remark_and_compact_interest(self):
        """Opus P2-4/5/14 + Carbon P2-2 + Carbon P2-5.4 hardenings."""
        # 1) sys._qgw_orphan_lock exists
        self.assertIsNotNone(getattr(sys, "_qgw_orphan_lock", None))

        # 2) Phase-1 old runtime (begin_shutdown without release_deadline) upgrades cleanly on boot()
        cfg = AgentConfig(_cfg_dict("p2b-rev-p1up", log_console_level="WARNING"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        old_calls = []

        class _LegacyPhase1Runtime(object):
            def begin_shutdown(self, reason):
                old_calls.append(reason)

        reg = getattr(sys, "_qgw_agents", None)
        if reg is None:
            reg = {}
            setattr(sys, "_qgw_agents", reg)
        reg["p2b-rev-p1up"] = _LegacyPhase1Runtime()
        rt1 = None
        rt2 = None
        rt3 = None
        rt4 = None
        try:
            rt1 = qmt_agent.boot(None, cfg, backend=eng)
            self.assertEqual(old_calls, ["reboot"])
            self.assertEqual(len(eng.registered_timers), 1)
            self.assertFalse(rt1.sys_info()["main_timer_reused"])
            # Rebooting on same backend without stop must NOT stack run_time registrations (Opus P2-14)
            rt2 = qmt_agent.boot(None, cfg, backend=eng)
            self.assertTrue(rt2.main_timer)
            self.assertTrue(rt2.sys_info()["main_timer_reused"])
            self.assertEqual(len(eng.registered_timers), 1)
            # Opus R2-P1-1: boot -> shutdown(aid) -> boot on same backend re-registers timer (len == 2)
            qmt_agent.shutdown("p2b-rev-p1up", reason="qmt_stop")
            rt3 = qmt_agent.boot(None, cfg, backend=eng, owner_tag="tag-r2")
            self.assertTrue(rt3.main_timer)
            self.assertFalse(rt3.sys_info()["main_timer_reused"])
            self.assertEqual(len(eng.registered_timers), 2)
            # shutdown_all also forgets timer
            qmt_agent.shutdown_all(reason="qmt_stop", owner_tag="tag-r2")
            rt4 = qmt_agent.boot(None, cfg, backend=eng, owner_tag="tag-r2")
            self.assertTrue(rt4.main_timer)
            self.assertFalse(rt4.sys_info()["main_timer_reused"])
            self.assertEqual(len(eng.registered_timers), 3)

            # Opus N4: non-release_deadline TypeError inside begin_shutdown must NOT be swallowed
            class _BrokenRuntime(object):
                def begin_shutdown(self, reason, release_deadline=None):
                    raise TypeError("unrelated internal bug")

            reg["p2b-rev-p1up-err"] = _BrokenRuntime()
            with self.assertRaises(TypeError):
                qmt_agent.boot(None, AgentConfig(_cfg_dict("p2b-rev-p1up-err")), backend=eng)
            reg.pop("p2b-rev-p1up-err", None)
        finally:
            for r in (rt1, rt2, rt3, rt4):
                if r is not None:
                    r.stop_sync("done", timeout_s=2.0)
            eng.stop()

        # 3) _raw_remark_sysid swallows PoisonAttr without raising UnicodeDecodeError (Carbon P2-2)
        poison_cls = make_pybind_class(
            "PoisonOrder",
            {"m_strRemark": PoisonAttr("corrupt gbk"), "order_sysid": "SYS777"},
        )
        rem_s, sid_s = _raw_remark_sysid(poison_cls(), ("", "0"))
        self.assertEqual(rem_s, "")
        self.assertEqual(sid_s, "SYS777")

        # 4) filter_open_compacts retains compacts with residual real_compact_interest > 0 (Carbon P2-5.4)
        kept, dropped = filter_open_compacts(
            [
                {
                    "compact_id": "INT-OPEN",
                    "compact_status": 48,
                    "real_compact_vol": 0,
                    "real_compact_balance": 0.0,
                    "real_compact_interest": 12.5,
                },
                {
                    "compact_id": "ALL-ZERO",
                    "compact_status": 48,
                    "real_compact_vol": 0,
                    "real_compact_balance": 0.0,
                    "real_compact_interest": 0.0,
                },
            ]
        )
        self.assertEqual([r["compact_id"] for r in kept], ["INT-OPEN"])
        self.assertEqual(dropped, 1)


if __name__ == "__main__":
    unittest.main()
