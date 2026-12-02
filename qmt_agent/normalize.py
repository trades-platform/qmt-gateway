# -*- coding: utf-8 -*-
"""QMT object & callback field normalization (Python 3.6 compatible, zero third-party deps, §5.8, §12.5, §12.6)."""

import math

from qmt_agent.constants import DEFAULT_SYSID_PLACEHOLDERS

_MISSING = object()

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

_ACCOUNT_ATTRS = (
    ("broker_account_id", ("m_strAccountID", "account_id", "accountID")),
    ("account_type_raw", ("m_nAccountType", "account_type")),
    ("total_asset", ("m_dBalance", "m_dAsset", "total_asset")),
    ("available", ("m_dAvailable", "available")),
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
    ("fin_fee", ("m_dFinFee", "fin_fee")),
    ("slo_fee", ("m_dSloFee", "slo_fee")),
)

_DEBT_ATTRS = (
    ("compact_id", ("m_strCompactId", "compact_id")),
    ("compact_type", ("m_eCompactType", "compact_type")),
    ("exchange", ("m_strExchangeID", "exchange")),
    ("instrument", ("m_strInstrumentID", "instrument")),
    ("open_date", ("m_nOpenDate", "open_date")),
    ("due_date", ("m_nRetEndDate", "due_date")),
    ("business_vol", ("m_nBusinessVol", "business_vol")),
    ("real_compact_vol", ("m_nRealCompactVol", "real_compact_vol")),
    ("business_balance", ("m_dBusinessBalance", "business_balance")),
    ("real_compact_balance", ("m_dRealCompactBalance", "real_compact_balance")),
    ("real_compact_interest", ("m_dRealCompactInterest", "real_compact_interest")),
)

_ORDER_ERROR_ATTRS = (
    ("remark", ("remark", "userOrderId", "m_strRemark", "strRemark")),
    ("broker_account_id", ("accountID", "accountId", "m_strAccountID", "account_id")),
    ("account_type_raw", ("accountType", "m_nAccountType", "account_type")),
    ("symbol", ("orderCode", "stockCode", "m_strInstrumentID", "symbol")),
    ("op_type", ("opType", "m_nOpType", "op_type")),
    ("volume", ("volume", "m_nVolumeTotalOriginal", "orderVolume")),
    ("price", ("price", "m_dLimitPrice", "orderPrice")),
)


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
                v = getattr(obj, name, _MISSING)
                if v is not _MISSING:
                    val = v
                    break
        out[std_key] = None if val is _MISSING else val
    return out


def _clean_float(val):
    if val is None or type(val) is bool:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return f


def _clean_int(val):
    if val is None or type(val) is bool:
        return None
    try:
        if isinstance(val, float) and not math.isfinite(val):
            return None
        return int(val)
    except (TypeError, ValueError):
        return None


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
        if isinstance(raw, int) and raw in _ACCOUNT_TYPE_INT_MAP:
            return _ACCOUNT_TYPE_INT_MAP[raw]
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
        return dict(obj)
    d = getattr(obj, "__dict__", None)
    if isinstance(d, dict):
        return {k: v for k, v in d.items() if not k.startswith("__")}
    return {"repr": repr(obj)}


def normalize_order(
    obj,
    config=None,
    fallback_account_type=None,
    placeholders=DEFAULT_SYSID_PLACEHOLDERS,
    include_raw=False,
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
        "status": _clean_int(raw["status"]),
        "price": _clean_float(raw["price"]),
        "volume": _clean_int(raw["volume"]),
        "traded_volume": _clean_int(raw["traded_volume"]),
        "left_volume": _clean_int(raw["left_volume"]),
        "traded_price": _clean_float(raw["traded_price"]),
        "traded_amount": _clean_float(raw["traded_amount"]),
        "price_type": _clean_int(raw["price_type"]),
        "op_type": op_type,
        "op_name": op_name,
        "side": derive_side(op_type, raw["direction"], op_name),
        "remark": _clean_str(raw["remark"]),
        "cancel_info": _clean_str(raw["cancel_info"]),
        "insert_date": normalize_date(raw["insert_date"]),
        "insert_time": _clean_str(raw["insert_time"]),
    }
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
        "price": price_val,
        "volume": vol_val,
        "amount": _clean_float(raw["amount"]),
        "commission": _clean_float(raw["commission"]),
        "trade_date": normalize_date(raw["trade_date"]),
        "trade_time": trade_time,
        "remark": _clean_str(raw["remark"]),
        "op_type": op_type,
        "op_name": op_name,
        "side": derive_side(op_type, raw["direction"], op_name),
    }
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
    raw = _extract_table(obj, _ACCOUNT_ATTRS)
    baid = _clean_str(raw["broker_account_id"]) or ""
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config, fallback_type=fallback_account_type)
    return {
        "broker_account_id": baid,
        "account_type": atype or "STOCK",
        "total_asset": _clean_float(raw["total_asset"]),
        "available": _clean_float(raw["available"]),
        "frozen": _clean_float(raw["frozen"]),
        "market_value": _clean_float(raw["market_value"]),
        "withdrawable": _clean_float(raw["withdrawable"]),
        "position_profit": _clean_float(raw["position_profit"]),
        "commission": _clean_float(raw["commission"]),
        "net_asset": _clean_float(raw["net_asset"]),
        "total_debt": _clean_float(raw["total_debt"]),
        "fin_debt": _clean_float(raw["fin_debt"]),
        "slo_debt": _clean_float(raw["slo_debt"]),
        "slo_market_value": _clean_float(raw["slo_market_value"]),
        "maintenance_ratio": _clean_float(raw["maintenance_ratio"]),
        "available_margin": _clean_float(raw["available_margin"]),
        "fin_quota_max": _clean_float(raw["fin_quota_max"]),
        "fin_quota_enable": _clean_float(raw["fin_quota_enable"]),
        "fin_quota_used": _clean_float(raw["fin_quota_used"]),
        "slo_quota_max": _clean_float(raw["slo_quota_max"]),
        "slo_quota_enable": _clean_float(raw["slo_quota_enable"]),
        "slo_quota_used": _clean_float(raw["slo_quota_used"]),
        "slo_sell_balance": _clean_float(raw["slo_sell_balance"]),
        "used_slo_sell_balance": _clean_float(raw["used_slo_sell_balance"]),
        "surplus_slo_sell_balance": _clean_float(raw["surplus_slo_sell_balance"]),
        "assure_enbuy_balance": _clean_float(raw["assure_enbuy_balance"]),
        "fin_fee": _clean_float(raw["fin_fee"]),
        "slo_fee": _clean_float(raw["slo_fee"]),
    }


def normalize_debt(obj):
    raw = _extract_table(obj, _DEBT_ATTRS)
    exch, inst, sym = _split_symbol(raw["exchange"], raw["instrument"])
    return {
        "compact_id": _clean_str(raw["compact_id"]),
        "compact_type": _clean_int(raw["compact_type"]),
        "exchange": exch,
        "instrument": inst,
        "symbol": sym,
        "open_date": normalize_date(raw["open_date"]),
        "due_date": normalize_date(raw["due_date"]),
        "business_vol": _clean_int(raw["business_vol"]),
        "real_compact_vol": _clean_int(raw["real_compact_vol"]),
        "business_balance": _clean_float(raw["business_balance"]),
        "real_compact_balance": _clean_float(raw["real_compact_balance"]),
        "real_compact_interest": _clean_float(raw["real_compact_interest"]),
    }


def normalize_order_error(order_args, err_msg, config=None):
    raw = _extract_table(order_args, _ORDER_ERROR_ATTRS)
    baid = _clean_str(raw["broker_account_id"])
    atype = normalize_account_type(raw["account_type_raw"], baid, config=config)
    vol_raw = raw["volume"]
    if isinstance(vol_raw, int) and type(vol_raw) is not bool:
        vol = vol_raw
    else:
        vol = _clean_float(vol_raw)
    return {
        "broker_account_id": baid,
        "account_type": atype,
        "symbol": _clean_str(raw["symbol"]),
        "remark": _clean_str(raw["remark"]),
        "op_type": _clean_int(raw["op_type"]),
        "volume": vol,
        "price": _clean_float(raw["price"]),
        "err_msg": _clean_str(err_msg) or "",
        "raw": _raw_dict(order_args),
    }


def _pad5_floats(seq):
    out = [0.0, 0.0, 0.0, 0.0, 0.0]
    if seq:
        for i in range(min(5, len(seq))):
            v = _clean_float(seq[i])
            out[i] = 0.0 if v is None else v
    return out


def _pad5_ints(seq):
    out = [0, 0, 0, 0, 0]
    if seq:
        for i in range(min(5, len(seq))):
            v = _clean_int(seq[i])
            out[i] = 0 if v is None else v
    return out


def normalize_quote_row(symbol, tick_dict):
    """Normalize QMT tick dict into §12.6 frozen f=1 14-element positional array."""
    if not isinstance(tick_dict, dict):
        return None
    ts_ms = _clean_int(tick_dict.get("time"))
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
