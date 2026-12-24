# -*- coding: utf-8 -*-
"""QMT object & callback field normalization (Python 3.6 compatible, zero third-party deps, §5.8, §12.5, §12.6)."""

import calendar
from datetime import date as _datetime_date
import math
import re
import time

from qmt_agent.constants import DEFAULT_SYSID_PLACEHOLDERS

_MISSING = object()
# Host C++ "unset" double sentinel: DBL_MAX (1.7976931348623157e308) plus negated/scaled variants (#6-3).
_DBL_SENTINEL_ABS = 1.0e300
_TIMETAG_RE = re.compile(r"^(\d{4})-?(\d{2})-?(\d{2})\s+(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$")
_CLOSED_COMPACT_STATUS = frozenset((50, 51, 52, 53, 2, 3, 4, 5))
_FIN_COMPACT_TYPES = frozenset((0, 48))
# Counter amounts are 2-dp; a true identity can only show 0 / ±0.01 after per-field rounding (#21).
_DEBT_IDENTITY_TOL = 0.015
_MAX_YEAR_RATE = 1.0
_RENEWAL_STATUS_MAX = 255
_DEFER_TIMES_MAX = 999

_ETF_INFO_KEYS = (
    ("etfCode", "etf_code", "str"),
    ("etfExchID", "exchange", "str"),
    ("prCode", "pr_code", "str"),
    ("nav", "nav", "num"),
    ("navPerCU", "nav_per_cu", "num"),
    ("reportUnit", "report_unit", "int"),
    ("cashBalance", "cash_balance", "num"),
    ("ecc", "ecc", "num"),
    ("maxCashRatio", "max_cash_ratio", "num"),
    ("creationLimit", "creation_limit", "int"),
    ("redemptionLimit", "redemption_limit", "int"),
    ("enableCreation", "enable_creation", "bool"),
    ("enableRedemption", "enable_redemption", "bool"),
    ("needPublish", "need_publish", "bool"),
    ("preTradingDay", "pre_trading_day", "date"),
)
_ETF_MAPPED_RAW_KEYS = frozenset(item[0] for item in _ETF_INFO_KEYS) | frozenset(("stocks",))

DIVID_FACTOR_COLUMNS = [
    "ex_ts_ms",
    "ex_date",
    "interest",
    "stock_bonus",
    "stock_gift",
    "allot_num",
    "allot_price",
    "gugai",
    "dr",
]

_EXCHANGE_MAP = {
    "SH": "SH",
    "SSE": "SH",
    "SZ": "SZ",
    "SZSE": "SZ",
}

_ACCOUNT_TYPE_INT_MAP = {
    2: "STOCK",
    3: "CREDIT",
}

_BUY_OPS = frozenset((23, 33, 27, 29))
_SELL_OPS = frozenset((24, 34, 28, 31))
_NONE_OPS = frozenset((30, 32))

# Constant candidate attribute lookup tables (§5.8 & §12.5)
_ORDER_ATTRS = (
    ("broker_account_id", ("m_strAccountID", "account_id", "accountID")),
    ("account_type_raw", ("m_nAccountType", "account_type")),
    ("order_sys_id", ("m_strOrderSysID", "order_sysid", "order_sys_id")),
    ("exchange", ("m_strExchangeID", "exchange")),
    ("instrument", ("m_strInstrumentID", "instrument", "stock_code")),
    ("instrument_name", ("m_strInstrumentName", "instrument_name", "stock_name", "name")),
    ("status", ("m_nOrderStatus", "order_status", "status")),
    ("price", ("m_dLimitPrice", "price")),
    ("volume", ("m_nVolumeTotalOriginal", "order_volume", "volume")),
    ("traded_volume", ("m_nVolumeTraded", "traded_volume")),
    ("left_volume", ("m_nVolumeTotal", "left_volume")),
    ("traded_price", ("m_dTradedPrice", "traded_price")),
    ("traded_amount", ("m_dTradeAmount", "traded_amount")),
    ("price_type", ("m_nOrderPriceType", "price_type")),
    ("op_type", ("m_nOpType", "op_type", "order_type")),
    ("direction", ("m_nDirection", "direction")),
    ("op_name", ("m_strOptName", "op_name")),
    ("remark", ("m_strRemark", "order_remark", "remark")),
    ("cancel_info", ("m_strCancelInfo", "status_msg", "cancel_info")),
    ("insert_date", ("m_strInsertDate", "insert_date")),
    ("insert_time", ("m_strInsertTime", "insert_time")),
)

_TRADE_ATTRS = (
    ("broker_account_id", ("m_strAccountID", "account_id", "accountID")),
    ("account_type_raw", ("m_nAccountType", "account_type")),
    ("trade_id", ("m_strTradeID", "traded_id", "trade_id")),
    ("order_sys_id", ("m_strOrderSysID", "order_sysid", "order_sys_id")),
    ("exchange", ("m_strExchangeID", "exchange")),
    ("instrument", ("m_strInstrumentID", "instrument", "stock_code")),
    ("instrument_name", ("m_strInstrumentName", "instrument_name", "stock_name", "name")),
    ("price", ("m_dPrice", "traded_price", "price")),
    ("volume", ("m_nVolume", "traded_volume", "volume")),
    ("amount", ("m_dTradeAmount", "traded_amount", "amount")),
    ("commission", ("m_dComssion", "m_dCommission", "commission")),
    ("op_type", ("m_nOpType", "op_type")),
    ("direction", ("m_nDirection", "direction")),
    ("op_name", ("m_strOptName", "op_name")),
    ("remark", ("m_strRemark", "order_remark", "remark")),
    ("trade_date", ("m_strTradeDate", "trade_date")),
    ("trade_time", ("m_strTradeTime", "trade_time")),
)

_POSITION_ATTRS = (
    ("broker_account_id", ("m_strAccountID", "account_id", "accountID")),
    ("account_type_raw", ("m_nAccountType", "account_type")),
    ("exchange", ("m_strExchangeID", "exchange")),
    ("instrument", ("m_strInstrumentID", "instrument", "stock_code")),
    ("instrument_name", ("m_strInstrumentName", "instrument_name", "stock_name", "name")),
    ("volume", ("m_nVolume", "volume")),
    ("can_use_volume", ("m_nCanUseVolume", "can_use_volume")),
    ("frozen_volume", ("m_nFrozenVolume", "frozen_volume")),
    ("yesterday_volume", ("m_nYesterdayVolume", "yesterday_volume")),
    ("on_road_volume", ("m_nOnRoadVolume", "on_road_volume")),
    ("open_price", ("m_dOpenPrice", "open_price")),
    ("position_cost", ("m_dPositionCost", "position_cost")),
    ("market_value", ("m_dMarketValue", "market_value")),
    ("last_price", ("m_dLastPrice", "m_dSettlementPrice", "last_price")),
    ("position_profit", ("m_dPositionProfit", "m_dFloatProfit", "position_profit")),
)

_ACCOUNT_ID_ATTRS = (
    ("broker_account_id", ("m_strAccountID", "account_id", "accountID")),
    ("account_type_raw", ("m_nAccountType", "account_type")),
)

_ACCOUNT_NUM_ATTRS = (
    ("total_asset", ("m_dBalance", "m_dAsset", "total_asset", "m_dTotalAsset")),
    ("available", ("m_dAvailable", "available", "m_dEnableBalance")),
    ("frozen", ("m_dFrozenCash", "frozen")),
    ("market_value", ("m_dInstrumentValue", "m_dStockValue", "m_dMarketValue", "market_value")),
    ("withdrawable", ("m_dFetchBalance", "withdrawable")),
    ("position_profit", ("m_dPositionProfit", "m_dFloatProfit", "position_profit")),
    ("commission", ("m_dCommission", "commission")),
    ("net_asset", ("m_dAssureAsset", "net_asset")),
    ("total_debt", ("m_dTotalDebt", "total_debt")),
    ("fin_debt", ("m_dFinDebt", "fin_debt")),
    ("slo_debt", ("m_dSloDebt", "slo_debt")),
    ("slo_market_value", ("m_dSloMarketValue", "slo_market_value")),
    ("maintenance_ratio", ("m_dPerAssurescaleValue", "maintenance_ratio")),
    ("available_margin", ("m_dEnableBailBalance", "available_margin")),
    ("fin_quota_max", ("m_dFinMaxQuota", "fin_quota_max")),
    ("fin_quota_enable", ("m_dFinEnableQuota", "fin_quota_enable")),
    ("fin_quota_used", ("m_dFinUsedQuota", "fin_quota_used")),
    ("slo_quota_max", ("m_dSloMaxQuota", "slo_quota_max")),
    ("slo_quota_enable", ("m_dSloEnableQuota", "slo_quota_enable")),
    ("slo_quota_used", ("m_dSloUsedQuota", "slo_quota_used")),
    ("slo_sell_balance", ("m_dSloSellBalance", "slo_sell_balance")),
    ("used_slo_sell_balance", ("m_dUsedSloSellBalance", "used_slo_sell_balance")),
    ("surplus_slo_sell_balance", ("m_dSurplusSloSellBalance", "surplus_slo_sell_balance")),
    ("assure_enbuy_balance", ("m_dAssureEnbuyBalance", "assure_enbuy_balance")),
    # CCreditDetail (query_credit_account) only; CCreditAccountDetail from "ACCOUNT" has no m_dFinFee -> null.
    # Never alias interest here (#21).
    ("fin_fee", ("m_dFinFee", "fin_fee")),
    ("slo_fee", ("m_dSloFee", "slo_fee")),
    ("fin_interest", ("m_dFinCompactInterest", "fin_interest")),
    ("slo_interest", ("m_dSloCompactInterest", "slo_interest")),
)

_ACCOUNT_ATTRS = _ACCOUNT_ID_ATTRS + _ACCOUNT_NUM_ATTRS

# Candidates cover the legacy "COMPACT" rows and CStkUnclosedCompacts from get_unclosed_compacts() (#11): official
# spellings first. CStkUnclosedCompacts has no m_eCompactStatus; m_eCompactRenewalStatus (48..54, 展期状态) is mapped
# to the independent renewal_status key and must never feed compact_status (50..53 would read as closed).
_DEBT_ATTRS = (
    ("compact_id", ("m_strCompactId", "m_strCompactID", "compact_id")),
    ("compact_type", ("m_eCompactType", "compact_type")),
    ("compact_status", ("m_eCompactStatus", "m_nCompactStatus", "compact_status")),
    ("exchange", ("m_strExchangeID", "exchange")),
    ("instrument", ("m_strInstrumentID", "instrument")),
    ("instrument_name", ("m_strInstrumentName", "instrument_name", "stock_name", "name")),
    ("open_date", ("m_nOpenDate", "open_date")),
    ("due_date", ("m_nRetEndDate", "m_nRetendDate", "due_date")),
    ("business_vol", ("m_nBusinessVol", "business_vol")),
    ("real_compact_vol", ("m_nRealCompactVol", "real_compact_vol")),
    ("business_balance", ("m_dBusinessBalance", "business_balance")),
    ("real_compact_balance", ("m_dRealCompactBalance", "real_compact_balance")),
    ("real_compact_interest", ("m_dRealCompactFare", "m_dRealCompactInterest", "real_compact_interest")),
    ("year_rate", ("m_dYearRate", "year_rate")),
    ("repaid_balance", ("m_dRepaidBalance", "repaid_balance")),
    ("repaid_interest", ("m_dRepaidFare", "repaid_interest")),
    ("business_interest", ("m_dBusinessFare", "business_interest")),
    ("renewal_status", ("m_eCompactRenewalStatus", "renewal_status")),
    ("defer_times", ("m_nDeferTimes", "defer_times")),
)
_DEBT_CANDS = dict(_DEBT_ATTRS)

_ORDER_ERROR_ATTRS = (
    ("remark", ("remark", "userOrderId", "m_strRemark", "strRemark")),
    ("broker_account_id", ("accountID", "accountId", "m_strAccountID", "account_id")),
    ("account_type_raw", ("accountType", "m_nAccountType", "account_type")),
    ("symbol", ("orderCode", "stockCode", "m_strInstrumentID", "symbol")),
    ("op_type", ("opType", "m_nOpType", "op_type")),
    ("volume", ("volume", "m_nVolumeTotalOriginal", "orderVolume")),
    ("price", ("price", "m_dLimitPrice", "orderPrice")),
)


def _safe_getattr(obj, name):
    """Safely read an attribute from a pybind11/C++ object, swallowing decode/runtime errors (§2.4)."""
    try:
        return getattr(obj, name, _MISSING)
    except Exception:
        return _MISSING


def _extract_table(obj, table):
    """Extract fields from a QMT object or dict using a compile-time constant attribute table."""
    out = {}
    is_dict = isinstance(obj, dict)
    for std_key, candidates in table:
        val = _MISSING
        for name in candidates:
            if is_dict:
                if name in obj:
                    val = obj[name]
                    break
            else:
                v = _safe_getattr(obj, name)
                if v is not _MISSING:
                    val = v
                    break
        out[std_key] = None if val is _MISSING else val
    return out


def _pick_clean(obj, candidates, clean):
    """``clean()`` of the first candidate yielding a usable value (#11).

    A present but unusable spelling (DBL_MAX/NaN -> None, 0 date -> None, blank id -> "") no longer shadows a later
    usable one; when none is usable the first present candidate's cleaned value is returned, as _extract_table did.
    """
    is_dict = isinstance(obj, dict)
    first = _MISSING
    for name in candidates:
        if is_dict:
            if name not in obj:
                continue
            val = obj[name]
        else:
            val = _safe_getattr(obj, name)
            if val is _MISSING:
                continue
        cv = clean(val)
        if cv is not None and cv != "":
            return cv
        if first is _MISSING:
            first = cv
    return None if first is _MISSING else first


_ATTR_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")


def _attr_names(obj, limit=64):
    """Sorted public data-attribute names of a host row for shape diagnostics: names only, never values or repr.

    Slotted/pybind11 rows are classified on the class (property/getset descriptors are not callable, methods are), so
    no instance getter runs and unreadable fields (PoisonAttr) are still named; only names with no class attribute
    (dynamic ``__getattr__``) fall back to probing the instance.
    """
    if isinstance(obj, dict):
        names = list(obj.keys())
    else:
        d = _safe_getattr(obj, "__dict__")
        if isinstance(d, dict) and d:
            names = list(d.keys())
        else:
            try:
                names = [n for n in dir(obj) if not n.startswith("_")]
            except Exception:
                names = []
            cls = type(obj)
            kept = []
            for n in names[:256]:
                cls_attr = _safe_getattr(cls, n)
                if cls_attr is not _MISSING:
                    if not callable(cls_attr):
                        kept.append(n)
                elif not callable(_safe_getattr(obj, n)):
                    kept.append(n)
            names = kept
    return sorted(n for n in names if isinstance(n, str) and _ATTR_NAME_RE.match(n))[:limit]


def _finite_float(f):
    """Return float ``f`` unless it is NaN/±Inf or a host DBL_MAX-class sentinel (|f| >= 1e300) -> None."""
    if math.isfinite(f) and -_DBL_SENTINEL_ABS < f < _DBL_SENTINEL_ABS:
        return f
    return None


def _scalar(v):
    """Convert any host scalar (pybind enums, numpy scalars, Decimal, GBK bytes, NaN) into JSON-safe primitives."""
    if v is None or type(v) is bool or isinstance(v, str):
        return v
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return _finite_float(v)
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).decode("gbk", errors="replace")
    item_fn = getattr(v, "item", None)
    if callable(item_fn):
        try:
            iv = item_fn()
        except Exception:
            iv = _MISSING
        if iv is not _MISSING and iv is not v:
            return _scalar(iv)
    if hasattr(v, "__float__") and not hasattr(v, "__index__"):
        try:
            return _finite_float(float(v))
        except OverflowError:
            return None  # e.g. Decimal("1e400"): never fall through to a 400-digit int(v)
        except Exception:
            pass
    if hasattr(v, "__int__"):
        try:
            return int(v)
        except Exception:
            pass
    try:
        return str(v)[:200]
    except Exception:
        return ""


def _num(v):
    """Strict numeric coercion for data tables: bool/str/NaN/inf -> None; finite int/float -> float (§2.4)."""
    if v is None or type(v) is bool:
        return None
    if isinstance(v, (int, float)):
        try:
            return _finite_float(float(v))
        except OverflowError:
            return None
    if not isinstance(v, (str, bytes, bytearray)):
        item_fn = getattr(v, "item", None)
        if callable(item_fn):
            try:
                iv = item_fn()
            except Exception:
                return None
            if type(iv) is not bool and isinstance(iv, (int, float)):
                try:
                    return _finite_float(float(iv))
                except OverflowError:
                    return None
    return None


def sanitize_tree(obj, depth=4, max_items=20000):
    """Recursively sanitize host dicts/lists into bounded JSON-safe trees (§2.4)."""
    budget = [0]

    def _walk(node, rem_depth):
        if node is None or type(node) is bool or isinstance(node, (int, float, str, bytes, bytearray)):
            return _scalar(node)
        if isinstance(node, dict):
            if rem_depth <= 0:
                return {"__truncated__": True}
            out = {}
            for k, v in node.items():
                if budget[0] >= max_items:
                    out["__truncated__"] = True
                    break
                budget[0] += 1
                out[str(k)] = _walk(v, rem_depth - 1)
            return out
        if isinstance(node, (list, tuple)):
            if rem_depth <= 0:
                return [{"__truncated__": True}] if node else []
            out = []
            for x in node:
                if budget[0] >= max_items:
                    out.append({"__truncated__": True})
                    break
                budget[0] += 1
                out.append(_walk(x, rem_depth - 1))
            return out
        return _scalar(node)

    return _walk(obj, depth)


def _clean_float(val):
    val = _unwrap_scalar(val)
    if val is None or type(val) is bool:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return _finite_float(f)


def _clean_int(val):
    val = _unwrap_scalar(val)
    if val is None or type(val) is bool:
        return None
    try:
        if isinstance(val, float) or (
            not isinstance(val, (int, str, bytes, bytearray))
            and hasattr(val, "__float__")
            and not hasattr(val, "__index__")
        ):
            if _finite_float(float(val)) is None:
                return None
        return int(val)
    except (TypeError, ValueError, OverflowError):
        return None


def _bounded_int(lo, hi):
    """``_clean_int`` limited to [lo, hi]; host int sentinels (INT_MAX, -1) -> None (#21)."""
    def clean(val):
        iv = _clean_int(val)
        return iv if iv is not None and lo <= iv <= hi else None
    return clean


_clean_renewal_status = _bounded_int(0, _RENEWAL_STATUS_MAX)
_clean_defer_times = _bounded_int(0, _DEFER_TIMES_MAX)


def _clean_str(val):
    if val is None:
        return None
    if isinstance(val, bytes):
        try:
            return val.decode("gbk").strip()
        except UnicodeDecodeError:
            return val.decode("latin-1").strip()
    return str(val).strip()


def clean_sysid(raw, placeholders=DEFAULT_SYSID_PLACEHOLDERS):
    s = _clean_str(raw)
    if not s or s in placeholders:
        return None
    return s


def normalize_exchange(raw):
    s = _clean_str(raw)
    if not s:
        return None
    return _EXCHANGE_MAP.get(s.upper())


def normalize_date(raw):
    if raw is None or type(raw) is bool:
        return None
    s = _clean_str(raw)
    if not s or s == "0":
        return None
    if len(s) == 8 and s.isdigit():
        return s
    return None


def normalize_account_type(raw, broker_account_id, config=None, fallback_type=None):
    if raw is not None:
        if not isinstance(raw, str):
            iv = _clean_int(raw)
            if iv in _ACCOUNT_TYPE_INT_MAP:
                return _ACCOUNT_TYPE_INT_MAP[iv]
        s = _clean_str(raw)
        if s in ("STOCK", "CREDIT"):
            return s
        if s == "2":
            return "STOCK"
        if s == "3":
            return "CREDIT"
    if fallback_type in ("STOCK", "CREDIT"):
        return fallback_type
    if config is not None and broker_account_id:
        return config.unique_account_type_for(broker_account_id)
    return None


def derive_side(op_type, direction, op_name):
    op = _clean_int(op_type)
    if op is not None:
        if op in _BUY_OPS:
            return "BUY"
        if op in _SELL_OPS:
            return "SELL"
        if op in _NONE_OPS:
            return "NONE"
    d = _clean_int(direction)
    if d == 48:
        return "BUY"
    if d == 49:
        return "SELL"
    name = _clean_str(op_name) or ""
    if "买" in name:
        return "BUY"
    if "卖" in name:
        return "SELL"
    if "还" in name:
        return "NONE"
    return None


def _split_symbol(exchange_raw, instrument_raw):
    exch = normalize_exchange(exchange_raw)
    inst = _clean_str(instrument_raw)
    if inst and "." in inst:
        parts = inst.split(".", 1)
        inst = parts[0]
        if not exch:
            exch = normalize_exchange(parts[1])
    sym = ("%s.%s" % (inst, exch)) if (inst and exch) else (inst or None)
    return exch, inst, sym


def _raw_dict(obj):
    if isinstance(obj, dict):
        return sanitize_tree(obj, depth=2)
    d = _safe_getattr(obj, "__dict__")
    if isinstance(d, dict) and d:
        return sanitize_tree({k: v for k, v in d.items() if not str(k).startswith("__")}, depth=2)
    out = {}
    try:
        names = [n for n in dir(obj) if not n.startswith("_")]
    except Exception:
        names = []
    for name in names[:128]:
        val = _safe_getattr(obj, name)
        if val is _MISSING or callable(val):
            continue
        out[name] = _scalar(val)
    if out:
        return out
    try:
        return {"repr": repr(obj)[:200]}
    except Exception:
        return {"repr": "<unreprable>"}


_LOCAL_ORDER_ID_ATTRS = ("m_strOrderID", "m_nOrderID", "order_id", "orderId")


def _include_local_order_id(obj, norm):
    order_id = _pick_clean(obj, _LOCAL_ORDER_ID_ATTRS, lambda v: clean_sysid(v, ("", "0", "-1")))
    if order_id:
        norm["order_id"] = order_id


def normalize_order(
    obj,
    config=None,
    fallback_account_type=None,
    placeholders=DEFAULT_SYSID_PLACEHOLDERS,
    include_raw=False,
    include_order_id=False,
):
    raw = _extract_table(obj, _ORDER_ATTRS)
    baid = _clean_str(raw["broker_account_id"]) or ""
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config, fallback_type=fallback_account_type)
    exch, inst, sym = _split_symbol(raw["exchange"], raw["instrument"])
    op_type = _clean_int(raw["op_type"])
    op_name = _clean_str(raw["op_name"])
    res = {
        "broker_account_id": baid,
        "account_type": atype,
        "order_sys_id": clean_sysid(raw["order_sys_id"], placeholders),
        "exchange": exch,
        "instrument": inst,
        "symbol": sym,
        "name": _clean_str(raw["instrument_name"]) or None,
        "status": _clean_int(raw["status"]),
        "price": _clean_float(raw["price"]),
        "volume": _clean_int(raw["volume"]),
        "traded_volume": _clean_int(raw["traded_volume"]),
        "left_volume": _clean_int(raw["left_volume"]),
        "traded_price": _clean_float(raw["traded_price"]),
        "traded_amount": _clean_float(raw["traded_amount"]),
        "price_type": _clean_int(raw["price_type"]),
        "op_type": op_type,
        "broker_op_type": op_type,
        "op_name": op_name,
        "side": derive_side(op_type, raw["direction"], op_name),
        "remark": _clean_str(raw["remark"]),
        "cancel_info": _clean_str(raw["cancel_info"]),
        "insert_date": normalize_date(raw["insert_date"]),
        "insert_time": _clean_str(raw["insert_time"]),
    }
    if include_order_id:
        _include_local_order_id(obj, res)
    if include_raw:
        res["raw"] = _raw_dict(obj)
    return res


def normalize_trade(
    obj,
    config=None,
    fallback_account_type=None,
    placeholders=DEFAULT_SYSID_PLACEHOLDERS,
    include_raw=False,
    synth_seq=None,
    include_order_id=False,
):
    raw = _extract_table(obj, _TRADE_ATTRS)
    baid = _clean_str(raw["broker_account_id"]) or ""
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config, fallback_type=fallback_account_type)
    exch, inst, sym = _split_symbol(raw["exchange"], raw["instrument"])
    op_type = _clean_int(raw["op_type"])
    op_name = _clean_str(raw["op_name"])
    price = _clean_float(raw["price"])
    vol = _clean_int(raw["volume"])
    price_val = 0.0 if price is None else price
    vol_val = 0 if vol is None else vol
    trade_time = _clean_str(raw["trade_time"])
    trade_id = _clean_str(raw["trade_id"]) or ""
    # Opus P2-12: synthesize deterministic non-empty trade_id when broker leaves it blank so
    # multiple anonymous fills under the same order are not silently collapsed by ux_trades_key.
    if not trade_id:
        base = "SYNTH:%s:%s:%d" % (trade_time or "", repr(price_val), vol_val)
        trade_id = "%s:%d" % (base, synth_seq) if (synth_seq is not None and synth_seq > 1) else base
    res = {
        "broker_account_id": baid,
        "account_type": atype,
        "trade_id": trade_id,
        "order_sys_id": clean_sysid(raw["order_sys_id"], placeholders),
        "exchange": exch,
        "instrument": inst,
        "symbol": sym,
        "name": _clean_str(raw["instrument_name"]) or None,
        "price": price_val,
        "volume": vol_val,
        "amount": _clean_float(raw["amount"]),
        "commission": _clean_float(raw["commission"]),
        "trade_date": normalize_date(raw["trade_date"]),
        "trade_time": trade_time,
        "remark": _clean_str(raw["remark"]),
        "op_type": op_type,
        "broker_op_type": op_type,
        "op_name": op_name,
        "side": derive_side(op_type, raw["direction"], op_name),
    }
    if include_order_id:
        _include_local_order_id(obj, res)
    if include_raw:
        res["raw"] = _raw_dict(obj)
    return res


def normalize_position(obj, config=None, fallback_account_type=None):
    raw = _extract_table(obj, _POSITION_ATTRS)
    baid = _clean_str(raw["broker_account_id"]) or ""
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config, fallback_type=fallback_account_type)
    exch, inst, sym = _split_symbol(raw["exchange"], raw["instrument"])
    vol = _clean_int(raw["volume"])
    can_use = _clean_int(raw["can_use_volume"])
    return {
        "broker_account_id": baid,
        "account_type": atype,
        "exchange": exch or "",
        "instrument": inst or "",
        "symbol": sym or "",
        "name": _clean_str(raw["instrument_name"]) or None,
        "volume": 0 if vol is None else vol,
        "can_use_volume": 0 if can_use is None else can_use,
        "frozen_volume": _clean_int(raw["frozen_volume"]),
        "yesterday_volume": _clean_int(raw["yesterday_volume"]),
        "on_road_volume": _clean_int(raw["on_road_volume"]),
        "open_price": _clean_float(raw["open_price"]),
        "position_cost": _clean_float(raw["position_cost"]),
        "market_value": _clean_float(raw["market_value"]),
        "last_price": _clean_float(raw["last_price"]),
        "position_profit": _clean_float(raw["position_profit"]),
    }


def normalize_account(obj, config=None, fallback_account_type=None):
    raw = _extract_table(obj, _ACCOUNT_ID_ATTRS)
    baid = _clean_str(raw["broker_account_id"]) or ""
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config, fallback_type=fallback_account_type)
    out = {"broker_account_id": baid, "account_type": atype or "STOCK"}
    # First usable cleaned candidate: CCreditAccountDetail leaves many doubles at DBL_MAX, which must not
    # shadow a later valid spelling (m_dInstrumentValue=DBL_MAX vs m_dStockValue) (#21, same rule as #11 debts).
    for key, candidates in _ACCOUNT_NUM_ATTRS:
        out[key] = _pick_clean(obj, candidates, _clean_float)
    # HTSC CCreditAccountDetail may leave m_dTotalDebt unset (DBL_MAX -> None) while m_dFinDebt / compact
    # balances are populated; derive total_debt without adding any wire keys.
    if out["total_debt"] is None:
        other_debt = _pick_clean(obj, ("m_dOtherRealCompactBalance",), _clean_float)
        tier1 = [v for v in (out["fin_debt"], out["slo_debt"], other_debt) if v is not None]
        if tier1:
            out["total_debt"] = _finite_float(sum(tier1))
        else:
            fin_compact = _pick_clean(obj, ("m_dFinCompactBalance",), _clean_float)
            slo_compact = _pick_clean(obj, ("m_dSloCompactBalance",), _clean_float)
            tier2 = [v for v in (fin_compact, slo_compact, other_debt) if v is not None]
            if tier2:
                out["total_debt"] = _finite_float(sum(tier2))
    return out


def normalize_debt(obj):
    c = _DEBT_CANDS
    exch, inst, sym = _split_symbol(
        _pick_clean(obj, c["exchange"], _clean_str),
        _pick_clean(obj, c["instrument"], _clean_str),
    )
    return {
        "compact_id": _pick_clean(obj, c["compact_id"], _clean_str),
        "compact_type": _pick_clean(obj, c["compact_type"], _clean_int),
        "compact_status": _pick_clean(obj, c["compact_status"], _clean_int),
        "exchange": exch,
        "instrument": inst,
        "symbol": sym,
        "name": _pick_clean(obj, c["instrument_name"], _clean_str) or None,
        "open_date": _pick_clean(obj, c["open_date"], normalize_date),
        "due_date": _pick_clean(obj, c["due_date"], normalize_date),
        "business_vol": _pick_clean(obj, c["business_vol"], _clean_int),
        "real_compact_vol": _pick_clean(obj, c["real_compact_vol"], _clean_int),
        "business_balance": _pick_clean(obj, c["business_balance"], _clean_float),
        "real_compact_balance": _pick_clean(obj, c["real_compact_balance"], _clean_float),
        "real_compact_interest": _pick_clean(obj, c["real_compact_interest"], _clean_float),
        "year_rate": _pick_clean(obj, c["year_rate"], _clean_float),
        "repaid_balance": _pick_clean(obj, c["repaid_balance"], _clean_float),
        "repaid_interest": _pick_clean(obj, c["repaid_interest"], _clean_float),
        "business_interest": _pick_clean(obj, c["business_interest"], _clean_float),
        "renewal_status": _pick_clean(obj, c["renewal_status"], _clean_renewal_status),
        "defer_times": _pick_clean(obj, c["defer_times"], _clean_defer_times),
    }


def filter_open_compacts_with_closed_ids(rows):
    """Filter out closed credit compacts and return ``(kept, dropped, closed_ids)`` (§4.2, C1).

    Retains any row with unknown status or residual interest; captures non-empty ``compact_id`` values of dropped
    closed contracts so Gateway can distinguish explicit close vs unexplained disappearance.
    """
    kept = []
    closed_ids = []
    dropped = 0
    for row in rows:
        st = row.get("compact_status")
        is_closed = st in _CLOSED_COMPACT_STATUS
        if not is_closed:
            vol = row.get("real_compact_vol")
            bal = row.get("real_compact_balance")
            interest = row.get("real_compact_interest")
            if (
                vol is not None
                and bal is not None
                and vol <= 0
                and bal <= 0
                and not (interest is not None and interest > 0)
            ):
                is_closed = True
        if is_closed:
            dropped += 1
            cid = _clean_str(row.get("compact_id"))
            if cid:
                closed_ids.append(cid)
            continue
        kept.append(row)
    return kept, dropped, closed_ids


def filter_open_compacts(rows):
    """Filter out closed credit compacts; retain any row with unknown status or residual interest (D-03, §2.4)."""
    kept, dropped, _closed_ids = filter_open_compacts_with_closed_ids(rows)
    return kept, dropped


def debt_identity_mismatches(rows):
    """(checked, balance_bad, interest_bad) over FIN rows for business = repaid + unpaid (#21).

    SLO / unknown compact types are skipped (no real-host sample; SLO balances may be marked to market); an identity
    is only evaluated when all three operands are present, never treating None as 0.
    """
    checked = bal_bad = int_bad = 0
    for r in rows:
        if r.get("compact_type") not in _FIN_COMPACT_TYPES:
            continue
        hit = False
        for total, repaid, unpaid, is_bal in (
            ("business_balance", "repaid_balance", "real_compact_balance", True),
            ("business_interest", "repaid_interest", "real_compact_interest", False),
        ):
            t, p, u = r.get(total), r.get(repaid), r.get(unpaid)
            if t is None or p is None or u is None:
                continue
            hit = True
            if abs(t - p - u) > _DEBT_IDENTITY_TOL:
                if is_bal:
                    bal_bad += 1
                else:
                    int_bad += 1
        if hit:
            checked += 1
    return checked, bal_bad, int_bad


def debt_rates_out_of_range(rows):
    """(rated, bad): rows carrying year_rate and those outside [0, _MAX_YEAR_RATE] (e.g. percent units) (#21)."""
    rated = bad = 0
    for r in rows:
        v = r.get("year_rate")
        if v is None:
            continue
        rated += 1
        if not (0.0 <= v <= _MAX_YEAR_RATE):
            bad += 1
    return rated, bad


def normalize_order_error(order_args, err_msg, config=None):
    raw = _extract_table(order_args, _ORDER_ERROR_ATTRS)
    baid = _clean_str(raw["broker_account_id"])
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config)
    vol_raw = raw["volume"]
    if isinstance(vol_raw, int) and type(vol_raw) is not bool:
        vol = vol_raw
    else:
        vol = _clean_float(vol_raw)
    op_type = _clean_int(raw["op_type"])
    norm = {
        "broker_account_id": baid,
        "account_type": atype,
        "symbol": _clean_str(raw["symbol"]),
        "remark": _clean_str(raw["remark"]),
        "op_type": op_type,
        "broker_op_type": op_type,
        "volume": vol,
        "price": _clean_float(raw["price"]),
        "err_msg": _clean_str(err_msg) or "",
        "raw": _raw_dict(order_args),
    }
    _include_local_order_id(order_args, norm)
    sysid = clean_sysid(_pick_clean(order_args, ("m_strOrderSysID", "order_sysid", "order_sys_id"), _clean_str),
                       config.sysid_placeholders if config is not None else DEFAULT_SYSID_PLACEHOLDERS)
    if sysid:
        norm["order_sys_id"] = sysid
    exchange = _pick_clean(order_args, ("m_strExchangeID", "exchange"), normalize_exchange)
    if exchange:
        norm["exchange"] = exchange
    insert_date = _pick_clean(order_args, ("m_strInsertDate", "insert_date"), normalize_date)
    if insert_date:
        norm["insert_date"] = insert_date
    return norm


def _as_seq(seq):
    if seq is None or isinstance(seq, (str, bytes, bytearray, dict)):
        return None
    tolist = getattr(seq, "tolist", None)
    if callable(tolist):
        try:
            seq = tolist()
        except Exception:
            return None
    if isinstance(seq, (list, tuple)):
        return seq
    try:
        return list(seq)
    except Exception:
        return None


def _pad5_floats(seq):
    out = [0.0, 0.0, 0.0, 0.0, 0.0]
    items = _as_seq(seq)
    if items is not None:
        for i in range(min(5, len(items))):
            v = _clean_float(items[i])
            out[i] = 0.0 if v is None else v
    return out


def _pad5_ints(seq):
    out = [0, 0, 0, 0, 0]
    items = _as_seq(seq)
    if items is not None:
        for i in range(min(5, len(items))):
            v = _clean_int(items[i])
            out[i] = 0 if v is None else v
    return out


def _parse_timetag_ms(raw):
    """Parse 'YYYYMMDD HH:MM:SS[.fff]' in fixed +08:00 timezone into epoch milliseconds (§2.4)."""
    s = _clean_str(raw)
    if not s:
        return None
    m = _TIMETAG_RE.match(s)
    if not m:
        return None
    yr, mo, dy, hh, mm, ss = (int(m.group(i)) for i in range(1, 7))
    frac = m.group(7) or ""
    if frac:
        ms = int((frac + "000")[:3])
    else:
        ms = 0
    try:
        utc_sec = calendar.timegm((yr, mo, dy, hh, mm, ss, 0, 0, 0)) - 8 * 3600
    except Exception:
        return None
    return utc_sec * 1000 + ms


def normalize_quote_row(symbol, tick_dict):
    """Normalize QMT tick dict into §12.6 frozen f=1 14-element positional array."""
    if not isinstance(tick_dict, dict):
        return None
    ts_ms = _clean_int(tick_dict.get("time"))
    if ts_ms is None:
        ts_ms = _parse_timetag_ms(tick_dict.get("timetag"))
    return [
        symbol,
        0 if ts_ms is None else ts_ms,
        _clean_float(tick_dict.get("lastPrice")),
        _clean_float(tick_dict.get("open")),
        _clean_float(tick_dict.get("high")),
        _clean_float(tick_dict.get("low")),
        _clean_float(tick_dict.get("lastClose")),
        _clean_int(tick_dict.get("volume")),
        _clean_float(tick_dict.get("amount")),
        _pad5_floats(tick_dict.get("bidPrice")),
        _pad5_ints(tick_dict.get("bidVol")),
        _pad5_floats(tick_dict.get("askPrice")),
        _pad5_ints(tick_dict.get("askVol")),
        _clean_int(tick_dict.get("stockStatus")),
    ]


def dataframe_to_table(df):
    """Duck-typed pandas DataFrame / dict conversion without importing pandas (§5.7)."""
    if isinstance(df, dict) and "columns" in df and "index" in df and "rows" in df:
        return {
            "columns": list(df["columns"]),
            "index": list(df["index"]),
            "rows": [list(r) for r in df["rows"]],
        }
    cols_attr = getattr(df, "columns", None)
    idx_attr = getattr(df, "index", None)
    vals_attr = getattr(df, "values", None)
    if cols_attr is not None and idx_attr is not None and vals_attr is not None:
        return {
            "columns": cols_attr.tolist(),
            "index": idx_attr.tolist(),
            "rows": vals_attr.tolist(),
        }
    raise TypeError("unsupported market data table type: %s" % type(df).__name__)


def _valid_ymd(yr, mo, dy):
    if not (1900 <= yr <= 2999):
        return None
    try:
        _datetime_date(yr, mo, dy)
    except ValueError:
        return None
    return "%04d%02d%02d" % (yr, mo, dy)


def _ms_to_yyyymmdd(ms_val):
    try:
        tm = time.gmtime((ms_val // 1000) + 8 * 3600)
    except (OverflowError, OSError, ValueError):
        return None
    return _valid_ymd(tm.tm_year, tm.tm_mon, tm.tm_mday)


def _unwrap_scalar(val):
    if isinstance(val, (int, float, str, bytes, bytearray)):
        return val
    if hasattr(val, "year") and hasattr(val, "month") and hasattr(val, "day"):
        return val
    item_fn = getattr(val, "item", None)
    if callable(item_fn):
        try:
            iv = item_fn()
            if iv is not val:
                return iv
        except Exception:
            pass
    return val


def _yyyymmdd(val):
    """Normalize YYYYMMDD, 14-digit YYYYMMDDHHMMSS, ISO/Timestamp, or 12-13 digit ms (+08:00) into YYYYMMDD."""
    if val is None or type(val) is bool:
        return None
    val = _unwrap_scalar(val)
    if val is None or type(val) is bool:
        return None
    if not isinstance(val, (int, float, str, bytes, bytearray)) and (
        hasattr(val, "year") and hasattr(val, "month") and hasattr(val, "day")
    ):
        try:
            return _valid_ymd(int(val.year), int(val.month), int(val.day))
        except (TypeError, ValueError):
            return None
    if isinstance(val, (int, float)):
        if isinstance(val, float) and _finite_float(val) is None:
            return None
        try:
            iv = int(val)
        except (OverflowError, ValueError):
            return None
        if 19000101 <= iv <= 29991231:
            return _valid_ymd(iv // 10000, (iv // 100) % 100, iv % 100)
        if 19000101000000 <= iv <= 29991231235959:
            ymd = iv // 1000000
            hh = (iv // 10000) % 100
            mm = (iv // 100) % 100
            ss = iv % 100
            if hh <= 23 and mm <= 59 and ss <= 59:
                return _valid_ymd(ymd // 10000, (ymd // 100) % 100, ymd % 100)
            return None
        if 100000000000 <= iv <= 9999999999999:
            return _ms_to_yyyymmdd(iv)
        return None
    s = _clean_str(val)
    if not s:
        return None
    head = s.split()[0].split("T")[0]
    compact = head.replace("-", "").replace("/", "")
    if len(compact) == 8 and compact.isdigit():
        return _valid_ymd(int(compact[0:4]), int(compact[4:6]), int(compact[6:8]))
    if len(compact) == 14 and compact.isdigit():
        hh = int(compact[8:10])
        mm = int(compact[10:12])
        ss = int(compact[12:14])
        if hh <= 23 and mm <= 59 and ss <= 59:
            return _valid_ymd(int(compact[0:4]), int(compact[4:6]), int(compact[6:8]))
        return None
    if 12 <= len(compact) <= 13 and compact.isdigit():
        iv = int(compact)
        if 100000000000 <= iv <= 9999999999999:
            return _ms_to_yyyymmdd(iv)
    return None


def _date_to_ts_ms(yyyymmdd):
    try:
        yr = int(yyyymmdd[0:4])
        mo = int(yyyymmdd[4:6])
        dy = int(yyyymmdd[6:8])
        _datetime_date(yr, mo, dy)
        return (calendar.timegm((yr, mo, dy, 0, 0, 0, 0, 0, 0)) - 8 * 3600) * 1000
    except (OverflowError, OSError, TypeError, ValueError):
        return None


def _clean_bool(val):
    val = _unwrap_scalar(val)
    if val is None:
        return None
    if type(val) is bool:
        return val
    iv = _clean_int(val)
    if iv is not None:
        return iv != 0
    return None


def normalize_etf_info(raw, include_stocks=False):
    """Normalize get_etf_info dict using constant key table _ETF_INFO_KEYS (§5.2)."""
    out = {}
    for raw_key, out_key, kind in _ETF_INFO_KEYS:
        if raw_key not in raw:
            continue
        v = raw[raw_key]
        if kind == "str":
            out[out_key] = _clean_str(v)
        elif kind == "num":
            out[out_key] = _num(v)
        elif kind == "int":
            out[out_key] = _clean_int(v)
        elif kind == "bool":
            out[out_key] = _clean_bool(v)
        elif kind == "date":
            out[out_key] = _yyyymmdd(v)
    stocks = raw.get("stocks")
    if isinstance(stocks, (dict, list, tuple)):
        out["stocks_count"] = len(stocks)
    else:
        out["stocks_count"] = 0
    if include_stocks:
        out["stocks"] = sanitize_tree(stocks) if stocks is not None else {}
    extra = {}
    for k, v in raw.items():
        if k in _ETF_MAPPED_RAW_KEYS:
            continue
        if isinstance(v, (dict, list, tuple, set)):
            continue
        extra[str(k)] = _scalar(v)
    if extra:
        out["extra"] = extra
    return out


def _parse_divid_key(key):
    if key is None or type(key) is bool:
        return None, None
    key = _unwrap_scalar(key)
    if key is None or type(key) is bool:
        return None, None
    if isinstance(key, (int, float)):
        if isinstance(key, float) and _finite_float(key) is None:
            return None, None
        try:
            iv = int(key)
        except (OverflowError, ValueError):
            return None, None
        if 100000000000 <= iv <= 9999999999999:
            ds = _ms_to_yyyymmdd(iv)
            return (iv, ds) if ds is not None else (None, None)
        ds = _yyyymmdd(iv)
        if ds is not None:
            ts = _date_to_ts_ms(ds)
            return (ts, ds) if ts is not None else (None, None)
        return None, None
    ds = _yyyymmdd(key)
    if ds is not None:
        ts = _date_to_ts_ms(ds)
        return (ts, ds) if ts is not None else (None, None)
    return None, None


_DIVID_FIELD_CANDIDATES = (
    ("interest", "interest"),
    ("stockBonus", "stock_bonus"),
    ("stockGift", "stock_gift"),
    ("allotNum", "allot_num"),
    ("allotPrice", "allot_price"),
    ("gugai", "gugai"),
    ("dr", "dr"),
)


def normalize_divid_factors(raw, start_date=None, end_date=None):
    """Normalize get_divid_factors dict or DataFrame into 9-column table sorted ascending by ex_ts_ms (§5.2)."""
    rows = []
    if raw is None or (isinstance(raw, (dict, list, tuple)) and len(raw) == 0):
        return list(DIVID_FACTOR_COLUMNS), rows

    if isinstance(raw, dict) and not ("columns" in raw and "index" in raw and "rows" in raw):
        for k, v in raw.items():
            ts_ms, ds = _parse_divid_key(k)
            if ts_ms is None or ds is None:
                continue
            tolist = getattr(v, "tolist", None)
            if callable(tolist) and not isinstance(v, (bytes, bytearray)):
                try:
                    v = tolist()
                except Exception:
                    pass
            if isinstance(v, (list, tuple)) and len(v) >= 7:
                vals = [_num(v[i]) for i in range(7)]
            elif isinstance(v, dict):
                vals = []
                for c1, c2 in _DIVID_FIELD_CANDIDATES:
                    vals.append(_num(v[c1] if c1 in v else v.get(c2)))
            else:
                continue
            rows.append([ts_ms, ds] + vals)
    else:
        tbl = dataframe_to_table(raw)
        cols = tbl["columns"]
        col_idx = {str(c): i for i, c in enumerate(cols)}
        for idx_val, r in zip(tbl["index"], tbl["rows"]):
            ts_ms, ds = _parse_divid_key(idx_val)
            if ts_ms is None or ds is None:
                continue
            vals = []
            for c1, c2 in _DIVID_FIELD_CANDIDATES:
                pos = col_idx.get(c1)
                if pos is None:
                    pos = col_idx.get(c2)
                vals.append(_num(r[pos]) if (pos is not None and pos < len(r)) else None)
            rows.append([ts_ms, ds] + vals)

    rows.sort(key=lambda item: item[0])
    if start_date:
        rows = [r for r in rows if r[1] >= start_date]
    if end_date:
        rows = [r for r in rows if r[1] <= end_date]
    return list(DIVID_FACTOR_COLUMNS), rows


def normalize_trading_dates(raw):
    """Normalize trading dates (str/int YYYYMMDD, 14-digit, Timestamp, or ms) into deduplicated YYYYMMDD list."""
    out = []
    seen = set()
    if raw is None:
        return out
    tolist = getattr(raw, "tolist", None)
    if callable(tolist) and not isinstance(raw, (bytes, bytearray)):
        try:
            raw = tolist()
        except Exception:
            pass
    for item in raw:
        ds = _yyyymmdd(item)
        if ds and ds not in seen:
            seen.add(ds)
            out.append(ds)
    return out
