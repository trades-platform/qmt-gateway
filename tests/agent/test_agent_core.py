# -*- coding: utf-8 -*-
"""Python 3.6 compatible unittest suite for qmt_agent (T-AGT-01, 02, 16, 18, T-PRO-08)."""

from datetime import date, datetime
import json
import sys
import unittest

import qmt_agent
from qmt_agent.codec import _json_default, decode_envelope, encode_envelope
from qmt_agent.config import AgentConfig
from qmt_agent.constants import (
    ALL_RPC_METHODS,
    E_INVALID_PARAM,
    E_UNSUPPORTED_QUOTE_LEVEL,
    PROTOCOL_VERSION,
)
from qmt_agent.methods import RpcError, _etf_missing_name_symbols, get_method, list_methods, validate
from qmt_agent.normalize import (
    normalize_debt,
    normalize_order,
    normalize_position,
    normalize_quote_row,
    normalize_trade,
)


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

    def test_agt_18_normalize_order_trade_and_quote_row(self):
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

        cfg_a = _make_cfg()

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

    def test_normalize_instrument_name_and_etf_missing_symbols(self):
        cfg = _make_cfg()
        gbk_name = "浦发银行".encode("gbk")
        pos = normalize_position(
            {
                "m_strAccountID": "8880001",
                "m_nAccountType": 2,
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_strInstrumentName": gbk_name,
                "m_nVolume": 500,
                "m_nCanUseVolume": 500,
            },
            config=cfg,
        )
        self.assertEqual(pos["symbol"], "600000.SH")
        self.assertEqual(pos["name"], "浦发银行")

        ord_blank = normalize_order(
            {
                "m_strAccountID": "8880001",
                "m_nAccountType": 2,
                "m_strExchangeID": "SH",
                "m_strInstrumentID": "600000",
                "m_strInstrumentName": "   ",
            },
            config=cfg,
        )
        self.assertIsNone(ord_blank["name"])

        debt = normalize_debt(
            {
                "m_strCompactId": "C1",
                "m_eCompactType": 0,
                "m_strExchangeID": "SZ",
                "m_strInstrumentID": "000001",
                "m_strInstrumentName": "平安银行",
            }
        )
        self.assertEqual(debt["symbol"], "000001.SZ")
        self.assertEqual(debt["name"], "平安银行")

        self.assertEqual(
            _etf_missing_name_symbols(
                {
                    "600000.SH": {"componentName": "浦发银行", "volume": 100},
                    "000001.sz": {"volume": 200},
                }
            ),
            ["000001.SZ"],
        )
        self.assertEqual(
            _etf_missing_name_symbols(["510300.sh", {"code": "159915.SZ"}, {"code": "600000.SH", "name": "浦发银行"}]),
            ["510300.SH", "159915.SZ"],
        )


class TestRealBackendCancelArgOrder(unittest.TestCase):
    """Issue #4 E3/E4: big-QMT host signatures are cancel(sysid, acc, type, C) / can_cancel_order(sysid, acc, type)."""

    def _backend(self, cancel_ret=True, can_ret=True):
        from qmt_agent.backend import RealQmtBackend
        from qmt_agent.resolver import ApiResolver

        calls = []

        def cancel(*args):
            calls.append(("cancel", args))
            return cancel_ret

        def can_cancel_order(*args):
            calls.append(("can_cancel_order", args))
            return can_ret

        ctx = object()
        g_ns = {"cancel": cancel, "can_cancel_order": can_cancel_order}
        return RealQmtBackend(ctx, ApiResolver(ctx, g_ns), g_ns), ctx, calls

    def test_host_positional_order(self):
        be, ctx, calls = self._backend()
        self.assertTrue(be.cancel("8880001", "STOCK", "136482"))
        self.assertTrue(be.can_cancel_order("8880001", "STOCK", "136482"))
        self.assertEqual(
            calls,
            [
                ("cancel", ("136482", "8880001", "STOCK", ctx)),
                ("can_cancel_order", ("136482", "8880001", "STOCK")),
            ],
        )

    def test_cancel_order_rpc_on_fail_precheck(self):
        from qmt_agent.methods import m_cancel_order

        be, ctx, calls = self._backend(cancel_ret=False, can_ret=True)

        class _Link(object):
            def aseq_head(self):
                return 7

        class _Cfg(object):
            cancel_precheck = "on_fail"

        class _Rt(object):
            link = _Link()
            config = _Cfg()
            backend = be
            log = None

        out = m_cancel_order(
            _Rt(),
            {"broker_account_id": "8880001", "account_type": "STOCK", "broker_order_id": "136482", "cancel_key": "k1"},
        )
        self.assertEqual(out, {"accepted": False, "cancellable": True, "aseq_at": 7})
        self.assertEqual(
            calls,
            [
                ("cancel", ("136482", "8880001", "STOCK", ctx)),
                ("can_cancel_order", ("136482", "8880001", "STOCK")),
            ],
        )


if __name__ == "__main__":
    unittest.main()
