# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for Phase 2B Batch 2 data RPCs and DownloadWorker (T-P2B-10)."""

from datetime import datetime
from decimal import Decimal
import sys
import threading
import time
from types import SimpleNamespace
import unittest

import qmt_agent
from qmt_agent.backend import RealQmtBackend, _valid_bond_value
from qmt_agent.codec import decode_envelope, encode_envelope, sanitize_for_wire
from qmt_agent.compat import mono
from qmt_agent.config import AgentConfig
from qmt_agent.constants import E_QMT_DATA_NOT_READY, E_QMT_EXCEPTION, E_QMT_PERMISSION, PROTOCOL_VERSION
from qmt_agent.link import Conn
from qmt_agent.methods import _BOND_FIELDS, RpcError, _bond_field_value, _cb_underlying, get_method
from qmt_agent.mock_backend import MockQmtBackend, _FakeDataFrame, _mock_in_range, _mock_range_bound
from qmt_agent.mock_host import MockQmtHost, PybindFunc, make_ext_module
from qmt_agent.normalize import (
    _clean_bool,
    _clean_float,
    _clean_int,
    _num,
    _parse_divid_key,
    _raw_dict,
    _scalar,
    _yyyymmdd,
    normalize_divid_factors,
    normalize_quote_row,
    normalize_trading_dates,
    sanitize_tree,
)
from qmt_agent.resolver import ApiResolver
from qmt_agent.sched import ThreadedDualPriorityScheduler
from tests.agent.host_harness import load_entry_strategy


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


def _cfg_dict(agent_id="p2b-10", **overrides):
    base = {
        "agent_id": agent_id,
        "provider": "htsc",
        "gateway_url": "tcp://127.0.0.1:19998",
        "auth_token": "p2b10_secret_token_must_be_at_least_32_characters_01",
        "accounts": [
            {"broker_account_id": "8880001", "account_type": "STOCK"},
            {"broker_account_id": "8880002", "account_type": "CREDIT"},
        ],
        "dispatch_mode": "direct",
        "subscribe_thread": "any",
        "gil_switch_interval_s": None,
        "io_timeout_s": 0.2,
        "log_console_level": "OFF",
        "x_layer_enabled": True,
    }
    base.update(overrides)
    return base


class TestPhase2BDataRpcs(unittest.TestCase):
    def tearDown(self):
        reg = getattr(sys, "_qgw_agents", None)
        if isinstance(reg, dict):
            for aid in list(reg.keys()):
                rt = reg.pop(aid, None)
                if rt is not None:
                    rt.stop_sync("teardown", timeout_s=2.0)

    def test_p2b_10_etf_sectors_divid_trading_dates_and_bond(self):
        cfg = AgentConfig(_cfg_dict("p2b-10-ref"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        eng.set_price("510300.SH", 3.990, bid=3.989, ask=3.990)
        eng.set_etf("510300.SH", iopv=3.9876, nav=3.9810, pre_trading_day="20261201", stocks=["600000.SH", "000001.SZ"])
        eng.set_sector("QGW测试", ["510300.SH", " 600000.sh ", "600000.SH", ""])
        eng.set_divid(
            "510300.SH",
            [
                {
                    "ex_date": "20260615",
                    "interest": 0.085,
                    "stockBonus": 0.0,
                    "stockGift": 0.0,
                    "allotNum": 0.0,
                    "allotPrice": 0.0,
                    "gugai": 0.0,
                    "dr": float("nan"),
                },
                {
                    "ex_date": "20250615",
                    "interest": 0.05,
                    "dr": 1.015,
                },
            ],
        )
        eng.set_holidays(["20261202"])
        eng.set_bond(
            "113050.SH",
            fields={
                "face_value": 100.0,
                "issue_price": 100.0,
                "due_date": 20300101,
                "rating": "AA+",
                "bond_type": "可转债",
                "payments_per_year": 1,
                "is_municipal": False,
                "market": "SH",
            },
            cb={"bondConvPrice": 8.5, "stockCode": "600000"},
        )
        x_mod = make_ext_module(eng, cb_all_zero=True)
        host = MockQmtHost(eng, x_module=x_mod)
        g = host.make_globals()
        res = ApiResolver(host.context_info, g, x_module=x_mod, x_enabled=True)
        be = RealQmtBackend(host.context_info, res, g, cfg)
        rt = qmt_agent.AgentRuntime(cfg, be)

        try:
            # 1) ETF IOPV with_nav=True + 300s cache hit (get_etf_info host calls stay 1)
            iopv_fn = get_method("get_etf_iopv").fn
            r1 = iopv_fn(rt, {"symbols": ["510300.SH"], "with_tick": True, "with_nav": True})
            item1 = r1["items"]["510300.SH"]
            self.assertAlmostEqual(item1["iopv"], 3.9876, places=4)
            self.assertAlmostEqual(item1["nav"], 3.9810, places=4)
            self.assertEqual(item1["nav_trading_day"], "20261201")
            self.assertEqual(len(item1["tick"]), 14)
            etf_info_calls_1 = len([c for c in host.call_log() if c[1] == "get_etf_info"])
            self.assertEqual(etf_info_calls_1, 1)

            r2 = iopv_fn(rt, {"symbols": ["510300.SH"], "with_tick": False, "with_nav": True})
            self.assertIsNone(r2["items"]["510300.SH"]["tick"])
            self.assertAlmostEqual(r2["items"]["510300.SH"]["nav"], 3.9810, places=4)
            etf_info_calls_2 = len([c for c in host.call_log() if c[1] == "get_etf_info"])
            self.assertEqual(etf_info_calls_2, 1)

            # 2) Sectors
            sec_list = get_method("get_sector_list").fn(rt, {"category": ""})
            self.assertIn("QGW测试", sec_list["sectors"])
            sec_syms = get_method("get_sector_stocks").fn(rt, {"sector": "QGW测试"})
            self.assertEqual(sec_syms["symbols"], ["510300.SH", "600000.SH"])

            # 3) Dividend factors: strictly 1-arg call, NaN dr -> None, date clipping
            div_res = get_method("get_divid_factors").fn(
                rt, {"symbol": "510300.SH", "start_date": "20260101", "end_date": "20261231"}
            )
            self.assertEqual(len(div_res["rows"]), 1)
            self.assertEqual(div_res["rows"][0][1], "20260615")
            self.assertIsNone(div_res["rows"][0][8])  # NaN dr -> None
            div_calls = [c for c in host.call_log() if c[1] == "get_divid_factors"]
            self.assertTrue(div_calls)
            for c in div_calls:
                self.assertEqual(len(c[2]), 1)  # NEVER 2-arg call (D-06)!

            # 4) Trading dates
            td_res = get_method("get_trading_dates").fn(
                rt, {"market": "SH", "start_date": "20261201", "end_date": "20261204", "count": -1}
            )
            self.assertEqual(td_res["dates"], ["20261201", "20261203", "20261204"])

            # 5) Bond + CB: form cache (_bond2_idx), bare 6-digit stockCode -> .SH
            bond_fn = get_method("get_bond_info").fn
            b1 = bond_fn(rt, {"symbol": "113050.SH", "include_cb": True, "strict_cb": False})
            self.assertEqual(be._bond2_idx, 0)
            self.assertEqual(b1["cb_state"], "OK")
            self.assertEqual(b1["cb"]["underlying_symbol"], "600000.SH")
            self.assertAlmostEqual(b1["cb"]["conv_price"], 8.5)
            self.assertEqual(b1["bond"]["due_date"], "20300101")

            # Bond with conv_price=0 / empty stockCode -> LOCKED_OR_EMPTY (and strict_cb -> E_QMT_PERMISSION)
            eng.set_bond("113051.SH", fields={"face_value": 100.0}, cb={"bondConvPrice": 0.0, "stockCode": ""})
            b2 = bond_fn(rt, {"symbol": "113051.SH", "include_cb": True, "strict_cb": False})
            self.assertEqual(b2["cb_state"], "LOCKED_OR_EMPTY")
            self.assertIsNone(b2["cb"])
            with self.assertRaises(RpcError) as cm:
                bond_fn(rt, {"symbol": "113051.SH", "include_cb": True, "strict_cb": True})
            self.assertEqual(cm.exception.code, E_QMT_PERMISSION)

            # cb_all_zero guard from make_ext_module when engine has no cb dict
            eng.set_bond("113052.SH", fields={"face_value": 100.0}, cb=None)
            b3 = bond_fn(rt, {"symbol": "113052.SH", "include_cb": True, "strict_cb": False})
            self.assertEqual(b3["cb_state"], "LOCKED_OR_EMPTY")
        finally:
            eng.stop()

    def test_p2b_10_download_worker_nonblocking_and_states(self):
        cfg = AgentConfig(_cfg_dict("p2b-10-dl", dispatch_hang_ms=500))
        eng = MockQmtBackend(accounts=cfg.accounts)
        eng.set_download_latency(1.5)
        rt = qmt_agent.AgentRuntime(cfg, eng)
        rt.dispatch_thread = threading.Thread(target=rt.dispatcher.run_dispatch_loop, daemon=True)
        rt.dispatch_thread.start()

        ft = _FakeTransport()
        sched = ThreadedDualPriorityScheduler()
        conn = Conn(1, ft, sched, 1 << 20)
        conn.sid = 1
        conn.live = True
        with rt.link.emit_lock:
            rt.link.current = conn

        try:
            dl_fn = get_method("download_history_data").fn
            st_fn = get_method("download_status").fn
            sub = dl_fn(
                rt,
                {
                    "symbols": ["510300.SH", "600000.SH"],
                    "period": "1d",
                    "start_date": "20261101",
                    "end_date": "20261130",
                    "client_job_id": "cli-001",
                },
            )
            self.assertEqual(sub["state"], "QUEUED")
            self.assertFalse(sub["deduped"])

            # Dedup by client_job_id
            sub_dup = dl_fn(
                rt,
                {
                    "symbols": ["510300.SH", "600000.SH"],
                    "period": "1d",
                    "start_date": "20261101",
                    "end_date": "20261130",
                    "client_job_id": "cli-001",
                },
            )
            self.assertEqual(sub_dup["job_id"], sub["job_id"])
            self.assertTrue(sub_dup["deduped"])

            # While download blocks for 3s (2 x 1.5s), place_order latency stays < 50ms & degraded=False!
            time.sleep(0.1)
            latencies_ms = []
            for i in range(5):
                t0 = mono()
                rt.dispatcher.submit(
                    conn,
                    {
                        "id": 100 + i,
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
                            "broker_tag": "Q11Y70001%dG" % i,
                            "quick_trade": 2,
                            "ttl_ms": 5000,
                        },
                    },
                )
                k, d = sched.pop_next(timeout_s=1.0)
                self.assertEqual(k, "hi")
                env, _ = decode_envelope(d[1])
                self.assertIn("p", env)
                latencies_ms.append((mono() - t0) * 1000.0)
            self.assertLess(max(latencies_ms), 50.0)
            _slow, degraded = rt.dispatcher.check_watchdog()
            self.assertFalse(degraded)

            # Wait for SUCCEEDED
            deadline = mono() + 5.0
            st = None
            while mono() < deadline:
                st = st_fn(rt, {"job_id": sub["job_id"]})
                if st["state"] in ("SUCCEEDED", "PARTIAL", "FAILED", "CANCELLED"):
                    break
                time.sleep(0.05)
            self.assertEqual(st["state"], "SUCCEEDED")
            self.assertEqual(st["done"], 2)

            # PARTIAL and FAILED states
            eng.set_download_latency(0.0, fail_symbols=("BAD001.SH",))
            p_sub = dl_fn(
                rt,
                {
                    "symbols": ["510300.SH", "BAD001.SH"],
                    "period": "1d",
                    "start_date": "20261101",
                    "end_date": "20261105",
                },
            )
            f_sub = dl_fn(
                rt,
                {"symbols": ["BAD001.SH"], "period": "1d", "start_date": "20261101", "end_date": "20261105"},
            )
            deadline = mono() + 3.0
            while mono() < deadline:
                ps = st_fn(rt, {"job_id": p_sub["job_id"]})
                fs = st_fn(rt, {"job_id": f_sub["job_id"]})
                if ps["state"] == "PARTIAL" and fs["state"] == "FAILED":
                    break
                time.sleep(0.02)
            self.assertEqual(ps["state"], "PARTIAL")
            self.assertEqual(len(ps["failed"]), 1)
            self.assertEqual(fs["state"], "FAILED")
        finally:
            rt.downloader.stop()
            rt.dispatcher.stop()
            rt.dispatch_thread.join(2.0)
            sched.close()
            eng.stop()

    def test_p2b_18_download_thread_main_runs_on_m_thread(self):
        cfg_d = _cfg_dict("p2b-18-dlmain", download_thread="main")
        eng = MockQmtBackend(accounts=cfg_d["accounts"], bridge_tick_interval_s=0.01)
        eng.set_download_latency(0.0)
        host = MockQmtHost(eng)
        load_entry_strategy(host, cfg_d)
        try:
            host.run_init(timeout_s=2.0)
            rt = getattr(sys, "_qgw_agents")["p2b-18-dlmain"]
            self.assertTrue(rt.main_timer)
            sub = get_method("download_history_data").fn(
                rt,
                {"symbols": ["510300.SH"], "period": "1d", "start_date": "20261101", "end_date": "20261105"},
            )
            deadline = mono() + 2.0
            st = None
            while mono() < deadline:
                st = get_method("download_status").fn(rt, {"job_id": sub["job_id"]})
                if st["state"] == "SUCCEEDED":
                    break
                time.sleep(0.02)
            self.assertEqual(st["state"], "SUCCEEDED")
            self.assertEqual(len(eng.download_calls), 1)
            self.assertEqual(eng.download_calls[0]["thread_id"], eng.main_thread_id)
        finally:
            host.run_stop(timeout_s=2.0)
            eng.stop()

    def test_p2b_review_dataframe_ndarray_truthiness_dates_and_scalar(self):
        """Carbon P1-2 + Opus P2-12 + Carbon P2-3: DataFrame/ndarray bool(), 14-digit dates, invalid dates, _scalar."""
        class _StrictNdArray(object):
            def __init__(self, items):
                self._items = list(items)

            def __bool__(self):
                raise ValueError("The truth value of an array with more than one element is ambiguous")

            __nonzero__ = __bool__

            def tolist(self):
                return list(self._items)

        class _NpFloat32(object):
            def __init__(self, val):
                self._val = float(val)

            def item(self):
                return self._val

            def __int__(self):
                return int(self._val)

        class _NpBool(object):
            def __init__(self, val):
                self._val = bool(val)

            def item(self):
                return self._val

            def __int__(self):
                return 1 if self._val else 0

        # 1) _FakeDataFrame raises ValueError on bool() and still normalizes cleanly
        df = _FakeDataFrame(
            ["interest", "stockBonus", "stockGift", "allotNum", "allotPrice", "gugai", "dr"],
            [datetime(2026, 6, 15, 0, 0, 0), "20261202000000", "99999999", "00000000"],
            [
                [0.10, 0.0, 0.0, 0.0, 0.0, 0.0, 1.02],
                [0.20, 0.0, 0.0, 0.0, 0.0, 0.0, 1.05],
                [0.30, 0.0, 0.0, 0.0, 0.0, 0.0, 1.08],
                [0.40, 0.0, 0.0, 0.0, 0.0, 0.0, 1.09],
            ],
        )
        with self.assertRaises(ValueError):
            bool(df)
        _cols, rows = normalize_divid_factors(df)
        self.assertEqual([r[1] for r in rows], ["20260615", "20261202"])

        # 2) Dict with ndarray 7-float values + 14-digit int key
        _cols2, rows2 = normalize_divid_factors(
            {20261202000000: _StrictNdArray([0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 1.03])}
        )
        self.assertEqual(len(rows2), 1)
        self.assertEqual(rows2[0][1], "20261202")
        self.assertAlmostEqual(rows2[0][8], 1.03)

        # 3) normalize_trading_dates & normalize_quote_row accept strict ndarray without bool() crash
        arr_dates = _StrictNdArray(
            ["20261202000000", 20261203000000, datetime(2026, 12, 4, 0, 0, 0), "2026-12-05 00:00:00", "99999999"]
        )
        self.assertEqual(normalize_trading_dates(arr_dates), ["20261202", "20261203", "20261204", "20261205"])
        qrow = normalize_quote_row(
            "600000.SH",
            {
                "time": 1764639000500,
                "lastPrice": 10.5,
                "bidPrice": _StrictNdArray([10.49, 10.48]),
                "bidVol": _StrictNdArray([100, 200]),
                "askPrice": _StrictNdArray([10.50]),
                "askVol": _StrictNdArray([150]),
            },
        )
        self.assertEqual(qrow[9][:2], [10.49, 10.48])
        self.assertEqual(qrow[10][:2], [100, 200])

        # 4) 14-digit dates never become Year 2612; invalid/overflow timestamps return None
        self.assertEqual(_yyyymmdd("20261202000000"), "20261202")
        self.assertEqual(_yyyymmdd(20261202000000), "20261202")
        self.assertEqual(_yyyymmdd("2026-12-02T09:30:00"), "20261202")
        self.assertIsNone(_yyyymmdd("00000000"))
        self.assertIsNone(_yyyymmdd("99999999"))
        self.assertIsNone(_yyyymmdd("20260230"))
        self.assertIsNone(_yyyymmdd(999999999999999999))
        self.assertEqual(_parse_divid_key(20261202000000)[1], "20261202")
        self.assertEqual(_parse_divid_key("99999999"), (None, None))

        # 5) _scalar unwraps .item() and preserves float32/Decimal/bool_ (no int truncation)
        self.assertAlmostEqual(_scalar(_NpFloat32(3.981)), 3.981, places=3)
        self.assertIs(_scalar(_NpBool(True)), True)
        self.assertIs(_scalar(_NpBool(False)), False)
        self.assertAlmostEqual(_scalar(Decimal("3.981")), 3.981, places=3)

    def test_s2_dbl_max_sentinel_and_int_passthrough(self):
        """T-P2B-21: host DBL_MAX "unset" sentinel (+negated/scaled) -> None; ints never coerced through float."""
        dbl_max = float("1.7976931348623157e308")

        class _ItemDblMax(object):
            def item(self):
                return dbl_max

        for f in (dbl_max, -dbl_max, dbl_max / 100.0, 1e300, -1e300, float("nan"), float("inf"), float("-inf")):
            self.assertIsNone(_scalar(f), f)
            self.assertIsNone(_num(f), f)
            self.assertIsNone(_clean_float(f), f)
            self.assertIsNone(_clean_int(f), f)
        self.assertEqual(_scalar(1e299), 1e299)
        self.assertEqual(_num(1e299), 1e299)
        self.assertEqual(_clean_float(-1e299), -1e299)
        self.assertEqual(_scalar(10 ** 20), 10 ** 20)
        self.assertEqual(_scalar(1764639000500), 1764639000500)
        self.assertIsNone(_num(10 ** 400))
        self.assertIsNone(_clean_float(10 ** 400))
        self.assertIsNone(_scalar(_ItemDblMax()))
        self.assertIsNone(_num(_ItemDblMax()))
        self.assertEqual(
            sanitize_tree({"SettlementPrice": dbl_max, "PriceTick": 0.01, "FloatVolumn": 1.5e9}),
            {"SettlementPrice": None, "PriceTick": 0.01, "FloatVolumn": 1.5e9},
        )
        # Wire-level defense in depth: raw dicts / tables bypassing sanitize_tree still never carry DBL_MAX.
        self.assertEqual(
            sanitize_for_wire({"raw": {"m_dPrice": dbl_max, "n": 10 ** 20}, "rows": [[-dbl_max, 1.5, 1e300]]}),
            {"raw": {"m_dPrice": None, "n": 10 ** 20}, "rows": [[None, 1.5, None]]},
        )
        frame = encode_envelope({"v": PROTOCOL_VERSION, "t": "x", "ts_us": 1, "p": {"x": _ItemDblMax()}})
        env, _ = decode_envelope(frame)
        self.assertIsNone(env["p"]["x"])

    def test_s2_bond_unready_sentinels(self):
        """T-P2B-22: simulation-mode bond sentinels -> per-field/whole E_QMT_DATA_NOT_READY; forms never cached."""
        for bad in (-1.0, 0, 0.0, float("1.7976931348623157e308"), float("nan"), "", "  ", None, True, 10 ** 400):
            self.assertFalse(_valid_bond_value(bad), repr(bad))
        self.assertTrue(_valid_bond_value(100.0))
        self.assertTrue(_valid_bond_value("SH"))

        cfg = AgentConfig(_cfg_dict("s2-bond"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        unready = {
            "face_value": -1.0,
            "issue_price": -1.0,
            "due_date": 0,
            "ipo_date": 0,
            "rating": "",
            "bond_type": "",
            "industry": "",
            "payments_per_year": -1,
            "circulation": 0,
            "exch_city": "",
            "is_municipal": -1,
            "market": "",
        }
        eng.set_bond("113050.SH", fields=unready)
        lone_bool = dict(unready)
        lone_bool["is_municipal"] = 0  # simulation hosts answer 0/False while every other field is a sentinel
        eng.set_bond("113053.SH", fields=lone_bool)
        eng.set_bond("113051.SH", fields={"face_value": -1.0, "rating": "AA+", "is_municipal": False})
        host = MockQmtHost(eng)
        g = host.make_globals()
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        rt = qmt_agent.AgentRuntime(cfg, be)
        bond_fn = get_method("get_bond_info").fn
        try:
            for sym in ("113050.SH", "113053.SH"):
                with self.assertRaises(RpcError) as cm:
                    bond_fn(rt, {"symbol": sym, "include_cb": True, "strict_cb": False})
                self.assertEqual(cm.exception.code, E_QMT_DATA_NOT_READY, sym)
                errs = cm.exception.data["errors"]
                self.assertEqual(errs["face_value"], E_QMT_DATA_NOT_READY)
                self.assertEqual(errs["market"], E_QMT_DATA_NOT_READY)
                self.assertEqual(errs["circulation"], E_QMT_DATA_NOT_READY)
            self.assertIsNone(be._bond2_idx)
            # No get_bond_* sentinel (not just facevalue/market) may pin a form in the cache.
            self.assertEqual(be._form_cache, {})
            self.assertFalse([c for c in host.call_log() if c[1] == "get_cb_info"])

            res = bond_fn(rt, {"symbol": "113051.SH", "include_cb": False})
            self.assertNotIn("face_value", res["bond"])
            self.assertEqual(res["bond"]["rating"], "AA+")
            self.assertIs(res["bond"]["is_municipal"], False)
            self.assertEqual(res["errors"]["face_value"], E_QMT_DATA_NOT_READY)
            self.assertEqual(res["errors"]["issue_price"], E_QMT_DATA_NOT_READY)
            self.assertNotIn("rating", res["errors"])
            self.assertEqual(be._bond2_idx, 0)  # pinned by the first real value (rating), not only by facevalue
            self.assertEqual(set(be._form_cache), {("get_bond_level", None)})
        finally:
            eng.stop()

    def test_s2_review_bond_symbol_form_partial_ready_and_error_codes(self):
        """Carbon P1-2/P1-3: (symbol, mkt)-only hosts keep partial-ready fields; host errors stay FAIL-able."""
        num_apis = ("get_bond_facevalue", "get_bond_issueprice")
        calls = []

        def _host(values, only_suffixed=True, exc=None):
            def _mk(name):
                def _impl(code, mkt):
                    calls.append((name, code, mkt))
                    if exc is not None and name != "get_bond_is_municipalbond":
                        raise exc
                    if only_suffixed and not str(code).endswith("." + mkt):
                        return None
                    return values.get(name, -1.0 if name in num_apis else None)

                return PybindFunc(name, (2,), _impl)

            g = dict((name, _mk(name)) for _, name, _ in _BOND_FIELDS if name != "get_bond_market")
            return RealQmtBackend(None, ApiResolver(None, g), g, None)

        bond_fn = get_method("get_bond_info").fn

        def _rt(be):
            return SimpleNamespace(link=SimpleNamespace(aseq_head=lambda: 7), backend=be)

        be = _host({"get_bond_level": "AA+", "get_bond_is_municipalbond": False})
        res = bond_fn(_rt(be), {"symbol": "113051.SH", "include_cb": False})
        self.assertEqual(res["bond"], {"rating": "AA+", "is_municipal": False})
        self.assertEqual(res["errors"]["face_value"], E_QMT_DATA_NOT_READY)
        self.assertEqual(be._bond2_idx, 1)
        layer = be._resolver.all("get_bond_level")[0].layer
        self.assertEqual(be._form_cache, {("get_bond_level", None): (layer, 0)})
        del calls[:]
        res = bond_fn(_rt(be), {"symbol": "113051.SH", "include_cb": False})
        self.assertEqual(res["bond"]["rating"], "AA+")
        self.assertTrue(calls)
        self.assertTrue(all(code == "113051.SH" for _, code, _ in calls), calls)  # single pinned form only
        self.assertEqual(be._form_cache, {("get_bond_level", None): (layer, 0)})

        for exc, code in ((RuntimeError("host boom"), E_QMT_EXCEPTION), (RuntimeError("权限不足"), E_QMT_PERMISSION)):
            be = _host({"get_bond_is_municipalbond": False}, only_suffixed=False, exc=exc)  # lone bool + errors
            with self.assertRaises(RpcError) as cm:
                bond_fn(_rt(be), {"symbol": "113050.SH", "include_cb": False})
            self.assertEqual(cm.exception.code, code)
            self.assertEqual(cm.exception.data["errors"]["face_value"], code)

        be = _host({"get_bond_issueprice": 0.0}, only_suffixed=False)  # all sentinels -> NOT_READY, nothing cached
        with self.assertRaises(RpcError) as cm:
            bond_fn(_rt(be), {"symbol": "113050.SH", "include_cb": False})
        self.assertEqual(cm.exception.code, E_QMT_DATA_NOT_READY)
        self.assertEqual(be._form_cache, {})

    def test_s2_review_scalar_hardening(self):
        """Neon P1-4 / Carbon P2-3: numpy-like / Decimal / bytes scalars and _raw_dict DBL_MAX are sanitized."""
        dbl_max = float("1.7976931348623157e308")

        class _NpScalar(object):
            def __init__(self, v):
                self._v = v

            def item(self):
                return self._v

            def __float__(self):
                return float(self._v)

            def __int__(self):
                return int(self._v)

        class _HugeNum(object):
            def __float__(self):
                raise OverflowError("int too large to convert to float")

            def __int__(self):
                return 10 ** 400

        class _Order(object):
            def __init__(self):
                self.m_dPrice = dbl_max
                self.m_nVolume = 5
                self.m_dCost = Decimal("1.5")

        for bad in (
            _NpScalar(-1.0), _NpScalar(0.0), _NpScalar(float("nan")), _NpScalar(-1), _NpScalar(False),
            _NpScalar(dbl_max), Decimal("-1.0"), Decimal("0"), Decimal("NaN"), b"", b"  ", bytearray(b" "),
        ):
            self.assertFalse(_valid_bond_value(bad), repr(bad))
        for good in (_NpScalar(100.0), _NpScalar(3), Decimal("100.0"), b"AA+", _NpScalar("SH")):
            self.assertTrue(_valid_bond_value(good), repr(good))

        self.assertIsNone(_clean_int(Decimal("1.7976931348623157e308")))
        self.assertIsNone(_clean_int(Decimal("NaN")))
        self.assertIsNone(_clean_int(_NpScalar(dbl_max)))
        self.assertIsNone(_clean_int(_NpScalar(True)))
        self.assertIsNone(_clean_float(_NpScalar(True)))
        self.assertEqual(_clean_int(_NpScalar(7)), 7)
        self.assertEqual(_clean_int(Decimal("12.7")), 12)
        self.assertEqual(_clean_float(_NpScalar(2.5)), 2.5)
        self.assertIs(_clean_bool(_NpScalar(True)), True)
        self.assertIs(_bond_field_value("bool", _NpScalar(False)), False)
        self.assertIsNone(_scalar(_HugeNum()))
        self.assertIsNone(_yyyymmdd(dbl_max))
        self.assertEqual(_parse_divid_key(-dbl_max), (None, None))

        self.assertEqual(
            _raw_dict({"p": dbl_max, "d": Decimal("1.5"), "n": {"x": float("nan"), "b": b"ok"}}),
            {"p": None, "d": 1.5, "n": {"x": None, "b": "ok"}},
        )
        self.assertEqual(_raw_dict(_Order()), {"m_dPrice": None, "m_nVolume": 5, "m_dCost": 1.5})

    def test_s2_market_data_range_passthrough(self):
        """T-P2B-24: start_time/end_time reach get_market_data_ex via MockQmtHost (staticmethod fix) and clip bars."""
        cfg = AgentConfig(_cfg_dict("s2-kline"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        host = MockQmtHost(eng)
        g = host.make_globals()
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        rt = qmt_agent.AgentRuntime(cfg, be)
        md_fn = get_method("get_market_data").fn
        base = {"symbols": ["600000.SH"], "period": "1m", "count": 5, "fields": ["time", "close"]}
        try:
            p = dict(base, start_time="20261202093100", end_time="20261202093300")
            tbl = md_fn(rt, p)["data"]["600000.SH"]
            self.assertEqual(tbl["index"], ["20261202093100", "20261202093200", "20261202093300"])
            self.assertEqual(len(tbl["rows"]), 3)
            self.assertEqual(md_fn(rt, dict(base, start_time="20261203"))["data"]["600000.SH"]["rows"], [])
            self.assertEqual(len(md_fn(rt, dict(base, end_time="20261202"))["data"]["600000.SH"]["rows"]), 5)
            self.assertEqual(len(md_fn(rt, dict(base))["data"]["600000.SH"]["rows"]), 5)
            self.assertTrue([c for c in host.call_log() if c[1] == "get_market_data_ex"])
        finally:
            eng.stop()
        # 8-digit day keys compare by calendar day; bounds accept ASCII digits only (Carbon P1-5, Neon P2-3).
        self.assertTrue(_mock_in_range("20261202", "20261202093000", "20261202150000"))
        self.assertTrue(_mock_in_range(datetime(2026, 12, 2, 9, 30), "20261202093000", None))
        self.assertFalse(_mock_in_range("20261202093000", "20261202093100", None))
        self.assertIsNone(_mock_range_bound("\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff12", False))
        self.assertEqual(_mock_range_bound("20261202", True), "20261202235959")

    def test_p2b_review_downloader_over_50_all_fail_is_failed_and_iopv_tick_order(self):
        """Opus P2-1 (>50 all-fail -> FAILED), Opus P1-1 (tick after NAV), Carbon P2-5.1/5.2 (bond/CB)."""
        cfg = AgentConfig(_cfg_dict("p2b-rev-dl55"))
        eng = MockQmtBackend(accounts=cfg.accounts)
        syms_55 = ["%06d.SH" % (600000 + i) for i in range(55)]
        eng.set_download_latency(0.0, fail_symbols=syms_55)
        rt = qmt_agent.AgentRuntime(cfg, eng)
        try:
            dl_fn = get_method("download_history_data").fn
            st_fn = get_method("download_status").fn
            sub = dl_fn(
                rt,
                {"symbols": syms_55, "period": "1d", "start_date": "20261101", "end_date": "20261105"},
            )
            deadline = mono() + 3.0
            st = None
            while mono() < deadline:
                st = st_fn(rt, {"job_id": sub["job_id"]})
                if st["state"] in ("SUCCEEDED", "PARTIAL", "FAILED", "CANCELLED"):
                    break
                time.sleep(0.02)
            self.assertEqual(st["state"], "FAILED")
            self.assertEqual(st["done"], 55)
            self.assertEqual(len(st["failed"]), 50)
        finally:
            rt.downloader.stop()
            eng.stop()

        # Verify m_get_etf_iopv calls host APIs in order: NAV -> IOPV -> tick (Opus P1-1 + N1)
        eng2 = MockQmtBackend(accounts=cfg.accounts)
        eng2.set_price("510300.SH", 4.0)
        eng2.set_etf("510300.SH", iopv=3.99, nav=3.98, pre_trading_day="20261201")
        host = MockQmtHost(eng2)
        g = host.make_globals()
        res = ApiResolver(host.context_info, g)
        be = RealQmtBackend(host.context_info, res, g, cfg)
        rt2 = qmt_agent.AgentRuntime(cfg, be)
        try:
            get_method("get_etf_iopv").fn(rt2, {"symbols": ["510300.SH"], "with_tick": True, "with_nav": True})
            names = [c[1] for c in host.call_log() if c[1] in ("get_etf_info", "get_etf_iopv", "get_full_tick")]
            self.assertEqual(names, ["get_etf_info", "get_etf_iopv", "get_full_tick"])
        finally:
            eng2.stop()

        # Carbon P2-5.1: get_bond_market accept=_valid_bond_value falls back to (inst,) when (symbol,) returns ""
        bm_calls = []

        def _bm_impl(arg):
            bm_calls.append(arg)
            return "SH" if arg == "113050" else ""

        bm_res = ApiResolver(None, {"get_bond_market": PybindFunc("get_bond_market", (1,), _bm_impl)})
        bm_be = RealQmtBackend(None, bm_res, {}, cfg)
        self.assertEqual(bm_be.get_bond_field("get_bond_market", "113050.SH"), "SH")
        self.assertEqual(bm_calls, ["113050.SH", "113050"])

        # Carbon P2-5.2: _cb_underlying rejects all-zero stockCode placeholders
        for bad_code in ("0", "000000", "000000.SH", "000000.SZ", "SH000000", "SZ000000"):
            self.assertIsNone(_cb_underlying(bad_code, "SH"))
        self.assertEqual(_cb_underlying("600000", "SH"), "600000.SH")


if __name__ == "__main__":
    unittest.main()
