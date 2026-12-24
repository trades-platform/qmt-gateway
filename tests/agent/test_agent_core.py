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
from qmt_agent.methods import (
    DEBTS_SRC_LEGACY,
    DEBTS_SRC_UNCLOSED,
    RpcError,
    _etf_missing_name_symbols,
    _note_credit_debts,
    get_method,
    list_methods,
    m_query_account,
    validate,
)
from qmt_agent.normalize import (
    debt_identity_mismatches,
    debt_rates_out_of_range,
    filter_open_compacts,
    normalize_account,
    normalize_debt,
    normalize_order,
    normalize_position,
    normalize_quote_row,
    normalize_trade,
)

_DBL_MAX = sys.float_info.max


class _UnclosedCompact(object):
    """Slotted stand-in for CStkUnclosedCompacts, modelled on the 2026-12-08 Huatai live sample (#21).

    Unset slots raise AttributeError like a host object lacking that member.
    """

    __slots__ = (
        "m_strAccountID",
        "m_strExchangeID",
        "m_strInstrumentID",
        "m_eCompactType",
        "m_eCashgroupProp",
        "m_nOpenDate",
        "m_nBusinessVol",
        "m_nRealCompactVol",
        "m_nRetEndDate",
        "m_dBusinessBalance",
        "m_dBusinessFare",
        "m_dRealCompactBalance",
        "m_dRealCompactFare",
        "m_dRepaidFare",
        "m_dRepaidBalance",
        "m_strCompactId",
        "m_strEntrustNo",
        "m_nEntrustVol",
        "m_dEntrustPrice",
        "m_dEntrustBalance",
        "m_eCompactRenewalStatus",
        "m_nDeferTimes",
        "m_dYearRate",
    )

    SAMPLE = {
        "m_strAccountID": "8880002",
        "m_strExchangeID": "SZ",
        "m_strInstrumentID": "000001",
        "m_eCompactType": 48,
        "m_eCashgroupProp": 48,
        "m_nOpenDate": 20261020,
        "m_nBusinessVol": 2000,
        "m_nRealCompactVol": 0,
        "m_nRetEndDate": 20270420,
        "m_dBusinessBalance": 18669.77,
        "m_dBusinessFare": 31.64,
        "m_dRealCompactBalance": 8000.0,
        "m_dRealCompactFare": 17.05,
        "m_dRepaidFare": 14.59,
        "m_dRepaidBalance": 10669.77,
        "m_strCompactId": "C20261020000123",
        "m_strEntrustNo": "E0001",
        "m_nEntrustVol": 2000,
        "m_dEntrustPrice": 9.33,
        "m_dEntrustBalance": 18660.0,
        "m_eCompactRenewalStatus": 48,
        "m_nDeferTimes": 0,
        "m_dYearRate": 0.0329,
    }

    def __init__(self, **over):
        vals = dict(self.SAMPLE)
        vals.update(over)
        for name in self.__slots__:
            if vals.get(name, None) is not None:
                setattr(self, name, vals[name])


class _HostObj(object):
    def __init__(self, **attrs):
        self.__dict__.update(attrs)


class _FakeLog(object):
    def __init__(self):
        self.records = []

    def warning(self, fmt, *args):
        self.records.append(fmt % args if args else fmt)

    def debug(self, fmt, *args, **kwargs):
        self.records.append(fmt % args if args else fmt)


class _FakeBackend(object):
    def __init__(self, account_rows=(), debt_rows=(), debt_source=DEBTS_SRC_UNCLOSED):
        self.account_rows = list(account_rows)
        self.debt_rows = list(debt_rows)
        self._debt_source = debt_source

    def credit_debts_source(self):
        return self._debt_source

    def get_trade_detail_data(self, broker_account_id, account_type, kind):
        return list(self.account_rows) if kind == "ACCOUNT" else []

    def get_credit_debts(self, broker_account_id):
        return list(self.debt_rows)

    def has_api(self, name):
        return False


class _FakeLink(object):
    def aseq_head(self):
        return 1


class _FakeRt(object):
    def __init__(self, backend):
        self.backend = backend
        self.link = _FakeLink()
        self.config = None
        self.log = _FakeLog()
        self.alerts = []
        self._credit_debt_notes = set()

    def queue_alert(self, code, msg="", level="WARNING", data=None, merge=None):
        self.alerts.append({"code": code, "msg": msg, "level": level, "data": data})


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


def _make_cfg(agent_id="htsc-01"):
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
            "io_timeout_s": 0.2,
        }
    )


class TestAgentCore(unittest.TestCase):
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

    def test_i21_normalize_debt_unclosed_compacts_sample(self):
        d = normalize_debt(_UnclosedCompact())
        self.assertEqual(d["symbol"], "000001.SZ")
        self.assertEqual(d["compact_type"], 48)
        self.assertIsNone(d["compact_status"])
        self.assertEqual(d["year_rate"], 0.0329)
        self.assertEqual(d["repaid_balance"], 10669.77)
        self.assertEqual(d["repaid_interest"], 14.59)
        self.assertEqual(d["business_interest"], 31.64)
        self.assertEqual(d["real_compact_interest"], 17.05)
        self.assertEqual(d["renewal_status"], 48)
        self.assertEqual(d["defer_times"], 0)
        self.assertEqual(debt_identity_mismatches([d]), (1, 0, 0))

        legacy = normalize_debt({"m_strCompactId": "C1", "m_eCompactType": 48, "m_dBusinessBalance": 1.0})
        for key in ("year_rate", "repaid_balance", "repaid_interest", "business_interest", "renewal_status",
                    "defer_times"):
            self.assertIsNone(legacy[key], key)
        spelled = normalize_debt({"year_rate": 0.05, "repaid_interest": 1.5, "renewal_status": 49, "defer_times": 2})
        self.assertEqual(
            (spelled["year_rate"], spelled["repaid_interest"], spelled["renewal_status"], spelled["defer_times"]),
            (0.05, 1.5, 49, 2),
        )

    def test_i21_renewal_status_isolated(self):
        for code in (50, 51, 52, 53):
            d = normalize_debt(_UnclosedCompact(m_eCompactRenewalStatus=code))
            self.assertIsNone(d["compact_status"], code)
            self.assertEqual(d["renewal_status"], code)
            kept, dropped = filter_open_compacts([d])
            self.assertEqual((len(kept), dropped), (1, 0), code)

    def test_i21_debt_sentinels_and_bounds(self):
        for bad in (_DBL_MAX, -_DBL_MAX, float("nan")):
            d = normalize_debt(
                _UnclosedCompact(m_dYearRate=bad, m_dRepaidBalance=bad, m_dRepaidFare=bad, m_dBusinessFare=bad)
            )
            for key in ("year_rate", "repaid_balance", "repaid_interest", "business_interest"):
                self.assertIsNone(d[key], (key, bad))
        zero = normalize_debt(_UnclosedCompact(m_dYearRate=0.0, m_dRepaidFare=0.0))
        self.assertIsNotNone(zero["year_rate"])
        self.assertEqual(zero["year_rate"], 0.0)
        self.assertEqual(zero["repaid_interest"], 0.0)
        for bad in (2147483647, -1, 1000):
            self.assertIsNone(normalize_debt(_UnclosedCompact(m_nDeferTimes=bad))["defer_times"], bad)
        self.assertEqual(normalize_debt(_UnclosedCompact(m_nDeferTimes=999))["defer_times"], 999)
        for bad in (2147483647, -1, 256):
            self.assertIsNone(normalize_debt(_UnclosedCompact(m_eCompactRenewalStatus=bad))["renewal_status"], bad)

    def test_i21_normalize_account_interest_and_no_shadowing(self):
        acct = normalize_account(
            _HostObj(
                m_strAccountID="8880002",
                m_nAccountType=3,
                m_dInstrumentValue=_DBL_MAX,
                m_dStockValue=123.45,
                m_dBalance=_DBL_MAX,
                m_dAsset=999.0,
                m_dFinCompactInterest=1161.19,
                m_dSloCompactInterest=0.0,
            )
        )
        self.assertEqual(acct["broker_account_id"], "8880002")
        self.assertEqual(acct["account_type"], "CREDIT")
        self.assertEqual(acct["market_value"], 123.45)
        self.assertEqual(acct["total_asset"], 999.0)
        self.assertEqual(acct["fin_interest"], 1161.19)
        self.assertIsNotNone(acct["slo_interest"])
        self.assertEqual(acct["slo_interest"], 0.0)
        self.assertIsNone(acct["fin_fee"])
        self.assertIsNone(acct["slo_fee"])
        # A usable first spelling (including 0.0 and negatives) still wins; an all-sentinel field stays null.
        first = normalize_account(
            _HostObj(
                m_dBalance=0.0,
                m_dAsset=999.0,
                m_dPositionProfit=-12.5,
                m_dFloatProfit=99.0,
                m_dFinCompactInterest=_DBL_MAX,
            )
        )
        self.assertEqual(first["total_asset"], 0.0)
        self.assertEqual(first["position_profit"], -12.5)
        self.assertIsNone(first["fin_interest"])
        self.assertIsNone(normalize_account(_HostObj(m_dInstrumentValue=_DBL_MAX))["market_value"])
        self.assertEqual(normalize_account({"fin_interest": 1.0, "slo_interest": 2.0})["fin_interest"], 1.0)
        self.assertEqual(
            set(normalize_account({})),
            {
                "broker_account_id", "account_type", "total_asset", "available", "frozen", "market_value",
                "withdrawable", "position_profit", "commission", "net_asset", "total_debt", "fin_debt", "slo_debt",
                "slo_market_value", "maintenance_ratio", "available_margin", "fin_quota_max", "fin_quota_enable",
                "fin_quota_used", "slo_quota_max", "slo_quota_enable", "slo_quota_used", "slo_sell_balance",
                "used_slo_sell_balance", "surplus_slo_sell_balance", "assure_enbuy_balance", "fin_fee", "slo_fee",
                "fin_interest", "slo_interest",
            },
        )

    def test_normalize_account_total_debt_fallback(self):
        base_keys = set(normalize_account({}))
        # Primary m_dTotalDebt / total_debt always wins (including 0.0).
        primary = normalize_account(
            _HostObj(m_dTotalDebt=1234.56, m_dFinDebt=896374.51, m_dSloDebt=10.0)
        )
        self.assertEqual(primary["total_debt"], 1234.56)
        self.assertEqual(set(primary), base_keys)
        zero_primary = normalize_account({"total_debt": 0.0, "fin_debt": 896374.51})
        self.assertEqual(zero_primary["total_debt"], 0.0)

        # Tier-1 HTSC fallback: m_dTotalDebt unset (DBL_MAX / None), m_dFinDebt populated.
        htsc = normalize_account(
            _HostObj(
                m_strAccountID="8880002",
                m_nAccountType=3,
                m_dTotalDebt=_DBL_MAX,
                m_dFinDebt=896374.51,
                m_dSloDebt=_DBL_MAX,
            )
        )
        self.assertEqual(htsc["total_debt"], 896374.51)
        self.assertEqual(htsc["fin_debt"], 896374.51)
        self.assertIsNone(htsc["slo_debt"])
        self.assertEqual(set(htsc), base_keys)

        # Tier-1 sums all non-None components (fin_debt + slo_debt + m_dOtherRealCompactBalance).
        tier1_sum = normalize_account(
            _HostObj(
                m_dTotalDebt=_DBL_MAX,
                m_dFinDebt=100.25,
                m_dSloDebt=20.5,
                m_dOtherRealCompactBalance=4.25,
                m_dFinCompactBalance=9999.0,
            )
        )
        self.assertEqual(tier1_sum["total_debt"], 125.0)
        self.assertEqual(set(tier1_sum), base_keys)

        # Tier-1 zero debt stays 0.0 (does not fall through to tier-2 or None).
        tier1_zero = normalize_account(
            _HostObj(m_dTotalDebt=_DBL_MAX, m_dFinDebt=0.0, m_dFinCompactBalance=500.0)
        )
        self.assertEqual(tier1_zero["total_debt"], 0.0)

        # Tier-2 fallback: compact balances when tier-1 fields are all missing/DBL_MAX.
        tier2 = normalize_account(
            _HostObj(
                m_dTotalDebt=_DBL_MAX,
                m_dFinDebt=_DBL_MAX,
                m_dSloDebt=_DBL_MAX,
                m_dFinCompactBalance=800.5,
                m_dSloCompactBalance=19.5,
            )
        )
        self.assertEqual(tier2["total_debt"], 820.0)
        self.assertEqual(set(tier2), base_keys)

        # All debt fields missing / DBL_MAX -> total_debt stays None.
        all_missing = normalize_account(
            _HostObj(
                m_dTotalDebt=_DBL_MAX,
                m_dFinDebt=_DBL_MAX,
                m_dSloDebt=_DBL_MAX,
                m_dOtherRealCompactBalance=_DBL_MAX,
                m_dFinCompactBalance=_DBL_MAX,
                m_dSloCompactBalance=_DBL_MAX,
            )
        )
        self.assertIsNone(all_missing["total_debt"])
        self.assertIsNone(normalize_account({})["total_debt"])

    def test_i21_identity_tolerance_and_scope(self):
        def row(**kw):
            base = {
                "compact_type": 48,
                "business_balance": 100.0,
                "repaid_balance": 60.0,
                "real_compact_balance": 40.0,
                "business_interest": 31.64,
                "repaid_interest": 14.59,
                "real_compact_interest": 17.05,
            }
            base.update(kw)
            return base

        self.assertEqual(debt_identity_mismatches([row()]), (1, 0, 0))
        self.assertEqual(debt_identity_mismatches([row(real_compact_balance=39.99)]), (1, 0, 0))
        self.assertEqual(debt_identity_mismatches([row(real_compact_balance=39.98)]), (1, 1, 0))
        self.assertEqual(debt_identity_mismatches([row(repaid_interest=14.57)]), (1, 0, 1))
        self.assertEqual(
            debt_identity_mismatches([row(compact_type=0, real_compact_balance=39.98, real_compact_interest=17.0)]),
            (1, 1, 1),
        )
        off = {"real_compact_balance": -60.0, "real_compact_interest": 100.0}
        self.assertEqual(
            debt_identity_mismatches([row(compact_type=ct, **off) for ct in (49, 1, None, 7)]),
            (0, 0, 0),
        )
        self.assertEqual(debt_identity_mismatches([row(repaid_balance=None, business_interest=None)]), (0, 0, 0))
        self.assertEqual(debt_identity_mismatches([row(repaid_balance=None, real_compact_interest=0.0)]), (1, 0, 1))

        self.assertEqual(
            debt_rates_out_of_range([{"year_rate": 0.0329}, {"year_rate": 0.0}, {"year_rate": 1.0}, {"year_rate": None},
                                     {}]),
            (3, 0),
        )
        self.assertEqual(
            debt_rates_out_of_range([{"year_rate": 3.29}, {"year_rate": -0.01}, {"year_rate": 0.0329}]),
            (3, 2),
        )

    def test_i21_note_credit_debts_one_shot_and_redacted(self):
        rt = _FakeRt(_FakeBackend())
        raw = [_UnclosedCompact(m_strCompactId="C2"), _UnclosedCompact(m_dRealCompactBalance=7999.98)]
        rows = [normalize_debt(r) for r in raw]
        kept, _ = filter_open_compacts(rows)
        _note_credit_debts(rt, raw, rows, account=None, kept=kept)
        self.assertEqual(len(rt.alerts), 1)
        alert = rt.alerts[0]
        self.assertEqual(alert["code"], "CREDIT_DEBTS_DEGRADED")
        self.assertEqual(alert["level"], "WARNING")
        self.assertEqual(
            alert["data"],
            {
                "reason": "identity_mismatch",
                "rows": 2,
                "balance_mismatch": 1,
                "interest_mismatch": 0,
                "source": DEBTS_SRC_UNCLOSED,
            },
        )
        blob = repr(rt.alerts) + repr(rt.log.records)
        for secret in ("8880002", "C20261020000123", "000001", "18669.77", "10669.77", "7999.98", "0.0329"):
            self.assertNotIn(secret, blob)

        _note_credit_debts(rt, raw, rows, account=None, kept=kept)
        self.assertEqual(len(rt.alerts), 1)

        pct = [normalize_debt(_UnclosedCompact(m_dYearRate=3.29))]
        _note_credit_debts(rt, pct, pct, account=None, kept=pct)
        self.assertEqual(len(rt.alerts), 2)
        self.assertEqual(rt.alerts[1]["data"], {"reason": "rate_out_of_range", "rows": 1, "out_of_range": 1})
        self.assertNotIn("3.29", repr(rt.alerts[1]))
        _note_credit_debts(rt, pct, pct, account=None, kept=pct)
        self.assertEqual(len(rt.alerts), 2)

    def test_i21_m_query_account_kept_rows_only(self):
        acct = _HostObj(
            m_strAccountID="8880002",
            m_nAccountType=3,
            m_dBalance=_DBL_MAX,
            m_dAsset=50000.0,
            m_dFinCompactInterest=1161.19,
        )
        open_row = _UnclosedCompact()
        # Fully repaid row (dropped by filter_open_compacts) whose identity would fail: must not alert.
        closed_row = _UnclosedCompact(
            m_strCompactId="C9", m_dRealCompactBalance=0.0, m_dRealCompactFare=0.0, m_dRepaidBalance=1.0
        )
        rt = _FakeRt(_FakeBackend([acct], [open_row, closed_row]))
        out = m_query_account(rt, {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True})
        self.assertEqual(out["aseq_at"], 1)
        self.assertEqual(out["account"]["total_asset"], 50000.0)
        self.assertEqual(out["account"]["fin_interest"], 1161.19)
        self.assertEqual(len(out["debts"]), 1)
        self.assertEqual(out["debts_closed_dropped"], 1)
        d = out["debts"][0]
        self.assertEqual(
            {k: d[k] for k in ("year_rate", "repaid_balance", "repaid_interest", "business_interest",
                                "renewal_status", "defer_times")},
            {
                "year_rate": 0.0329,
                "repaid_balance": 10669.77,
                "repaid_interest": 14.59,
                "business_interest": 31.64,
                "renewal_status": 48,
                "defer_times": 0,
            },
        )
        self.assertEqual(rt.alerts, [])

    def test_i34_m_query_account_debts_degraded_per_call_and_non_degraded_modes(self):
        params = {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True}

        # 1. legacy_compact with empty rows -> debts_degraded=True on EVERY call (not limited by one-shot notes)
        acct_row = {"broker_account_id": "8880002", "account_type": "CREDIT"}
        rt_leg = _FakeRt(_FakeBackend([acct_row], [], DEBTS_SRC_LEGACY))
        out1 = m_query_account(rt_leg, params)
        out2 = m_query_account(rt_leg, params)
        self.assertTrue(out1.get("debts_degraded"))
        self.assertTrue(out2.get("debts_degraded"))
        self.assertEqual(len(rt_leg.alerts), 1)  # alert stays one-shot while flag is emitted every call

        # 2. empty_with_debt -> debts_degraded=True on EVERY call (even on modern source)
        acct_with_debt = {"broker_account_id": "8880002", "account_type": "CREDIT", "fin_debt": 100.0}
        rt_emp = _FakeRt(_FakeBackend([acct_with_debt], [], DEBTS_SRC_UNCLOSED))
        self.assertTrue(m_query_account(rt_emp, params).get("debts_degraded"))
        self.assertTrue(m_query_account(rt_emp, params).get("debts_degraded"))

        # 3. shape_drift -> debts_degraded=True on EVERY call
        rt_drift = _FakeRt(_FakeBackend([], [_HostObj(unknown_field=123)], DEBTS_SRC_UNCLOSED))
        self.assertTrue(m_query_account(rt_drift, params).get("debts_degraded"))
        self.assertTrue(m_query_account(rt_drift, params).get("debts_degraded"))

        # 4. rate_out_of_range & identity_mismatch -> MUST NOT set debts_degraded (preserve rows for display)
        bad_rate_and_id = _UnclosedCompact(m_dYearRate=3.29, m_dRealCompactBalance=7999.98)
        rt_ok = _FakeRt(_FakeBackend([], [bad_rate_and_id], DEBTS_SRC_UNCLOSED))
        out_ok = m_query_account(rt_ok, params)
        self.assertNotIn("debts_degraded", out_ok)
        self.assertEqual(len(out_ok["debts"]), 1)

        # 5. Confirmed empty on modern source with zero debt -> NOT degraded
        acct_zero = {"broker_account_id": "8880002", "account_type": "CREDIT", "total_debt": 0.0}
        rt_zero = _FakeRt(_FakeBackend([acct_zero], [], DEBTS_SRC_UNCLOSED))
        out_zero = m_query_account(rt_zero, params)
        self.assertNotIn("debts_degraded", out_zero)
        self.assertEqual(out_zero["debts"], [])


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
