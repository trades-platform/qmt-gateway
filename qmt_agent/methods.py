# -*- coding: utf-8 -*-
"""@rpc_method whitelist registry and strict parameter validation (Py3.6, §5.6, §5.7)."""

from datetime import date
import logging
import math
import re

from qmt_agent.compat import mono
from qmt_agent.constants import (
    E_INVALID_PARAM,
    E_PAYLOAD_TOO_LARGE,
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QMT_EXCEPTION,
    E_QMT_PERMISSION,
    E_UNSUPPORTED_QUOTE_LEVEL,
    OP_DIRECT_REPAY,
    OP_RETURN_STOCK,
    PR_LIMIT,
    QUICK_TRADE_IMMEDIATE,
    QUOTE_ROW_FORMAT_V1,
    VALID_OP_TYPES,
    VALID_ORDER_TYPES,
    VALID_PR_TYPES,
)
from qmt_agent.logsink import _mask_account
from qmt_agent.normalize import (
    _MISSING,
    _attr_names,
    _clean_int,
    _clean_str,
    _num,
    _safe_getattr,
    _unwrap_scalar,
    _yyyymmdd,
    clean_sysid,
    dataframe_to_table,
    debt_identity_mismatches,
    debt_rates_out_of_range,
    filter_open_compacts_with_closed_ids,
    normalize_account,
    normalize_debt,
    normalize_divid_factors,
    normalize_etf_info,
    normalize_order,
    normalize_position,
    normalize_quote_row,
    normalize_trade,
    normalize_trading_dates,
    sanitize_tree,
)

DEBTS_SRC_UNCLOSED = "get_unclosed_compacts"
DEBTS_SRC_LEGACY = "legacy_compact"

_SYMBOL_RE = re.compile(r"^\d{6}\.(SH|SZ)$")
_INSTRUMENT_RE = re.compile(r"^[0-9A-Za-z]{1,16}\.[A-Z]{2,4}$")
_DATE8_RE = re.compile(r"^\d{8}$")
_BARE_6_RE = re.compile(r"^\d{6}$")
_PREFIX_6_RE = re.compile(r"^(SH|SZ)(\d{6})$")
_REPAY_SYMBOL_RE = re.compile(r"^[0-9A-Za-z._]{0,16}$")
_BROKER_TAG_RE = re.compile(r"^[0-9A-Z]{11}$")
_ASCII_32_RE = re.compile(r"^[\x20-\x7E]{1,32}$")
_VALID_DL_PERIODS = frozenset(("tick", "1m", "5m", "1d"))
_NAV_CACHE_TTL_S = 300.0
_NAV_CACHE_MAX = 4096
_INST_NAME_CACHE_MAX = 16384
_LOG_LIST_MAX = 10
_ETF_STOCK_CODE_KEYS = ("symbol", "code", "stock_code", "componentCode", "stockCode")
_ETF_STOCK_NAME_KEYS = ("componentName", "name", "stockName")


def _log_call(rt, level, msg, *args):
    logger = getattr(rt, "log", None)
    if logger is not None:
        logger.log(level, msg, *args)


def _lookup_inst_name(rt, sym):
    """Best-effort cached InstrumentName lookup for canonical symbol; never raises."""
    if not sym or not isinstance(sym, str) or not _INSTRUMENT_RE.match(sym):
        return None
    cache = getattr(rt, "inst_name_cache", None)
    if isinstance(cache, dict) and sym in cache:
        return cache[sym]
    if not rt.backend.has_api("get_instrument_detail"):
        return None
    name = None
    try:
        detail = rt.backend.get_instrument_detail(sym)
        if isinstance(detail, dict):
            name = _clean_str(detail.get("InstrumentName")) or None
    except Exception:
        return None
    if isinstance(cache, dict):
        if len(cache) >= _INST_NAME_CACHE_MAX:
            cache.clear()
        cache[sym] = name
    return name


def _etf_missing_name_symbols(stocks):
    out = []
    seen = set()
    if isinstance(stocks, dict):
        for k, v in stocks.items():
            if isinstance(v, dict) and any(_clean_str(v.get(nk)) for nk in _ETF_STOCK_NAME_KEYS):
                continue
            sym = _clean_str(k)
            if sym:
                sym_u = sym.upper()
                if sym_u not in seen:
                    seen.add(sym_u)
                    out.append(sym_u)
    elif isinstance(stocks, list):
        for item in stocks:
            if isinstance(item, str):
                sym = _clean_str(item)
                if sym:
                    sym_u = sym.upper()
                    if sym_u not in seen:
                        seen.add(sym_u)
                        out.append(sym_u)
            elif isinstance(item, dict):
                if any(_clean_str(item.get(nk)) for nk in _ETF_STOCK_NAME_KEYS):
                    continue
                for ck in _ETF_STOCK_CODE_KEYS:
                    sym = _clean_str(item.get(ck))
                    if sym:
                        sym_u = sym.upper()
                        if sym_u not in seen:
                            seen.add(sym_u)
                            out.append(sym_u)
                        break
    return out

_MARKET_ANCHOR = {
    "SH": "000001.SH",
    "SZ": "399001.SZ",
}

_BOND_FIELDS = (
    ("face_value", "get_bond_facevalue", "num"),
    ("issue_price", "get_bond_issueprice", "num"),
    ("due_date", "get_bond_duedate", "date"),
    ("ipo_date", "get_bond_ipodate", "date"),
    ("rating", "get_bond_level", "str"),
    ("bond_type", "get_bond_type", "str"),
    ("industry", "get_bond_industry", "str"),
    ("payments_per_year", "get_bond_payment_frequency", "int"),
    ("circulation", "get_bond_cirulation", "int"),
    ("exch_city", "get_bond_exchcity", "str"),
    ("is_municipal", "get_bond_is_municipalbond", "bool"),
    ("market", "get_bond_market", "str"),
)


def _bond_field_value(kind, raw_v):
    """Normalize one get_bond_* host value; ``_MISSING`` marks an unset/simulation sentinel (#6-5)."""
    if kind == "num":
        v = _num(raw_v)
        return v if (v is not None and v > 0) else _MISSING
    if kind == "int":
        v = _clean_int(raw_v)
        return v if (v is not None and v > 0) else _MISSING
    if kind == "date":
        v = _yyyymmdd(raw_v)
        return _MISSING if v is None else v
    if kind == "bool":
        raw_v = _unwrap_scalar(raw_v)
        if type(raw_v) is bool:
            return raw_v
        iv = _clean_int(raw_v)
        return _MISSING if (iv is None or iv < 0) else (iv != 0)
    v = _clean_str(raw_v)
    return v if v else _MISSING

_PERMISSION_MARKERS = (
    "vip",
    "权限",
    "permission",
    "level2",
    "level-2",
    "未开通",
    "无权",
    "unauthorized",
    "not authorized",
)


def classify_host_exc(exc):
    """Map an uncaught host exception to E_QMT_PERMISSION or E_QMT_EXCEPTION (§2.3)."""
    text = str(exc).lower()
    for marker in _PERMISSION_MARKERS:
        if marker in text:
            return E_QMT_PERMISSION
    return E_QMT_EXCEPTION


_ZERO_CODE_RE = re.compile(r"^0+(?:\.(?:SH|SZ))?$")


def _cb_underlying(stock_code, bond_mkt):
    """Normalize get_cb_info.stockCode into <code.MKT> or None (D-26, §5.2)."""
    s = str(stock_code or "").strip().upper()
    if not s or _ZERO_CODE_RE.match(s):
        return None
    if _INSTRUMENT_RE.match(s):
        code_part = s.split(".", 1)[0]
        if code_part.isdigit() and int(code_part) == 0:
            return None
        return s
    if _BARE_6_RE.match(s) and bond_mkt in ("SH", "SZ"):
        return s + "." + bond_mkt
    m = _PREFIX_6_RE.match(s)
    if m:
        if int(m.group(2)) == 0:
            return None
        return m.group(2) + "." + m.group(1)
    return None


class RpcError(Exception):
    def __init__(self, code, msg="", data=None):
        super(RpcError, self).__init__("%s: %s" % (code, msg) if msg else code)
        self.code = code
        self.msg = msg
        self.data = data


class MethodSpec(object):
    __slots__ = ("name", "fn", "prio", "params", "post_validate", "journal_key", "needs_api", "coalesce")

    def __init__(self, name, fn, prio, params, post_validate, journal_key, needs_api, coalesce):
        self.name = name
        self.fn = fn
        self.prio = prio
        self.params = params
        self.post_validate = post_validate
        self.journal_key = journal_key
        self.needs_api = needs_api
        self.coalesce = coalesce


_REGISTRY = {}


def rpc_method(name, prio, params, post_validate=None, journal_key=None, needs_api=True, coalesce=False):
    if coalesce:
        params = dict(params, ttl_ms=((int,), False, lambda v: 100 <= v <= 60000))

    def deco(fn):
        if name in _REGISTRY:
            raise RuntimeError("duplicate rpc method: %s" % name)
        _REGISTRY[name] = MethodSpec(name, fn, prio, params, post_validate, journal_key, needs_api, coalesce)
        return fn
    return deco


def get_method(name):
    return _REGISTRY.get(name)


def list_methods():
    return dict(_REGISTRY)


def validate(spec, p):
    if not isinstance(p, dict):
        raise RpcError(E_INVALID_PARAM, "params must be object")
    for k, rule in spec.params.items():
        types, required, check = rule
        if k not in p:
            if required:
                raise RpcError(E_INVALID_PARAM, "missing %s" % k)
            continue
        v = p[k]
        if v is None and not required and type(None) in types:
            continue
        if type(v) is bool and bool not in types:
            raise RpcError(E_INVALID_PARAM, "bad type %s" % k)
        if not isinstance(v, types):
            raise RpcError(E_INVALID_PARAM, "bad type %s" % k)
        if isinstance(v, float) and not math.isfinite(v):
            raise RpcError(E_INVALID_PARAM, "non-finite %s" % k)
        if check is not None and not check(v):
            raise RpcError(E_INVALID_PARAM, "bad value %s" % k)
    extra = set(p) - set(spec.params)
    if extra:
        raise RpcError(E_INVALID_PARAM, "unknown params %s" % sorted(extra))
    if spec.post_validate is not None:
        spec.post_validate(p)


def _non_empty_str(v):
    return len(v.strip()) > 0


def _valid_acc_type(v):
    return v in ("STOCK", "CREDIT")


def _valid_str_list(max_len):
    def _chk(v):
        if len(v) > max_len:
            return False
        for item in v:
            if not isinstance(item, str):
                return False
        return True
    return _chk


_P_ACC = {
    "broker_account_id": ((str,), True, _non_empty_str),
    "account_type": ((str,), True, _valid_acc_type),
}


def _merge(base, extra):
    d = dict(base)
    d.update(extra)
    return d


def _post_validate_place_order(p):
    op_type = p["op_type"]
    sym = p["symbol"]
    pr_type = p["pr_type"]
    price = p["price"]
    volume = p["volume"]

    if op_type == OP_DIRECT_REPAY:
        if not _REPAY_SYMBOL_RE.match(sym):
            raise RpcError(E_INVALID_PARAM, "invalid DIRECT_REPAY symbol: %r" % (sym,))
        if price != 0:
            raise RpcError(E_INVALID_PARAM, "DIRECT_REPAY price must be 0")
        if volume <= 0:
            raise RpcError(E_INVALID_PARAM, "DIRECT_REPAY volume (amount) must be > 0")
    else:
        if not _SYMBOL_RE.match(sym):
            raise RpcError(E_INVALID_PARAM, "invalid symbol: %r" % (sym,))
        if not isinstance(volume, int) or type(volume) is bool or volume <= 0:
            raise RpcError(E_INVALID_PARAM, "volume must be positive int")
        if op_type == OP_RETURN_STOCK:
            if price != 0:
                raise RpcError(E_INVALID_PARAM, "RETURN_STOCK price must be 0")
        elif pr_type == PR_LIMIT:
            if price <= 0:
                raise RpcError(E_INVALID_PARAM, "LIMIT price must be > 0")


def _post_validate_quote_level(p):
    level = p.get("level", "LEVEL_1")
    if level != "LEVEL_1":
        raise RpcError(E_UNSUPPORTED_QUOTE_LEVEL, "unsupported quote level: %s" % level)


@rpc_method(
    name="place_order",
    prio=1,
    params=_merge(_P_ACC, {
        "op_type": ((int,), True, lambda v: v in VALID_OP_TYPES),
        "order_type": ((int,), True, lambda v: v in VALID_ORDER_TYPES),
        "symbol": ((str,), True, None),
        "pr_type": ((int,), True, lambda v: v in VALID_PR_TYPES),
        "price": ((int, float), True, lambda v: v >= 0),
        "volume": ((int, float), True, lambda v: v > 0),
        "strategy_name": ((str,), True, lambda v: bool(_ASCII_32_RE.match(v))),
        "broker_tag": ((str,), True, lambda v: bool(_BROKER_TAG_RE.match(v))),
        "quick_trade": ((int,), True, lambda v: v == QUICK_TRADE_IMMEDIATE),
        "ttl_ms": ((int,), True, lambda v: 100 <= v <= 60000),
    }),
    post_validate=_post_validate_place_order,
    journal_key=lambda p: p["broker_tag"],
    needs_api=True,
)
def m_place_order(rt, p):
    # Logged before dispatch so a host failure (reported by the dispatcher) still has its order details.
    _log_call(
        rt, logging.INFO,
        "place_order acc=%s account_type=%s symbol=%s op=%s pr=%s price=%s vol=%s tag=%s strategy=%s",
        _mask_account(p["broker_account_id"]), p["account_type"], p["symbol"], p["op_type"], p["pr_type"],
        p["price"], p["volume"], p["broker_tag"], p["strategy_name"],
    )
    aseq_at = rt.link.aseq_head()
    pull = getattr(rt, "pull", None)
    if pull is not None:
        # Registered before passorder: a delayed pull-diff seed must never silently absorb our own new order.
        pull.note_placed(p["broker_tag"], p["broker_account_id"], p["account_type"])
    try:
        rt.backend.passorder(
            p["op_type"],
            p["order_type"],
            p["broker_account_id"],
            p["symbol"],
            p["pr_type"],
            float(p["price"]),
            p["volume"],
            p["strategy_name"],
            p["quick_trade"],
            p["broker_tag"],
        )
    except Exception:
        if pull is not None:
            pull.forget_placed(p["broker_tag"])
        raise
    return {"dispatched": True, "broker_tag": p["broker_tag"], "aseq_at": aseq_at}


@rpc_method(
    name="cancel_order",
    prio=0,
    params=_merge(_P_ACC, {
        "broker_order_id": ((str,), True, _non_empty_str),
        "cancel_key": ((str,), True, _non_empty_str),
    }),
    journal_key=lambda p: "C:" + p["cancel_key"],
    needs_api=True,
)
def m_cancel_order(rt, p):
    aseq_at = rt.link.aseq_head()
    accepted = bool(rt.backend.cancel(p["broker_account_id"], p["account_type"], p["broker_order_id"]))
    _log_call(
        rt, logging.INFO, "cancel_order acc=%s account_type=%s order_id=%s cancel_key=%s accepted=%s",
        _mask_account(p["broker_account_id"]), p["account_type"], p["broker_order_id"], p["cancel_key"], accepted,
    )
    out = {"accepted": accepted, "aseq_at": aseq_at}
    if not accepted and rt.config.cancel_precheck == "on_fail" and rt.backend.has_api("can_cancel_order"):
        try:
            out["cancellable"] = bool(
                rt.backend.can_cancel_order(p["broker_account_id"], p["account_type"], p["broker_order_id"])
            )
        except Exception:
            rt.log.debug("can_cancel_order precheck failed", exc_info=True)
    return out


@rpc_method(
    name="can_cancel_order",
    prio=2,
    params=_merge(_P_ACC, {
        "broker_order_id": ((str,), True, _non_empty_str),
    }),
    needs_api=True,
)
def m_can_cancel_order(rt, p):
    aseq_at = rt.link.aseq_head()
    cancellable = bool(
        rt.backend.can_cancel_order(p["broker_account_id"], p["account_type"], p["broker_order_id"])
    )
    return {"cancellable": cancellable, "aseq_at": aseq_at}


_REMARK_ATTRS = ("m_strRemark", "order_remark", "remark")
_SYSID_ATTRS = ("m_strOrderSysID", "order_sysid", "order_sys_id")


def _first_field(obj, names):
    if isinstance(obj, dict):
        for name in names:
            if name in obj:
                return obj[name]
        return None
    for name in names:
        v = _safe_getattr(obj, name)
        if v is not _MISSING:
            return v
    return None


def _raw_remark_sysid(obj, placeholders):
    rem = _first_field(obj, _REMARK_ATTRS)
    sid = _first_field(obj, _SYSID_ATTRS)
    rem_s = (_clean_str(rem) or "").upper()
    sid_s = clean_sysid(sid, placeholders)
    return rem_s, sid_s


@rpc_method(
    name="query_orders",
    coalesce=True,
    prio=2,
    params=_merge(_P_ACC, {
        "only_tags": ((list,), False, _valid_str_list(1000)),
        "only_sysids": ((list,), False, _valid_str_list(1000)),
    }),
    needs_api=True,
)
def m_query_orders(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_list = rt.backend.get_trade_detail_data(p["broker_account_id"], p["account_type"], "ORDER") or []
    total_seen = len(raw_list)
    tag_set = set(t.strip().upper() for t in p["only_tags"]) if "only_tags" in p else None
    sysid_set = set(s.strip() for s in p["only_sysids"]) if "only_sysids" in p else None
    placeholders = rt.config.sysid_placeholders

    orders = []
    for obj in raw_list:
        if tag_set is not None or sysid_set is not None:
            rem_s, sid_s = _raw_remark_sysid(obj, placeholders)
            hit = False
            if tag_set is not None and rem_s in tag_set:
                hit = True
            if sysid_set is not None and sid_s is not None and sid_s in sysid_set:
                hit = True
            if not hit:
                continue
        norm_ord = normalize_order(
            obj,
            config=rt.config,
            fallback_account_type=p["account_type"],
            placeholders=placeholders,
            include_raw=rt.config.normalize_include_raw,
        )
        if not norm_ord.get("name") and norm_ord.get("symbol"):
            norm_ord["name"] = _lookup_inst_name(rt, norm_ord["symbol"])
        orders.append(norm_ord)
    return {"orders": orders, "count": len(orders), "total_seen": total_seen, "aseq_at": aseq_at}


@rpc_method(
    name="query_trades",
    coalesce=True,
    prio=2,
    params=_merge(_P_ACC, {
        "only_tags": ((list,), False, _valid_str_list(1000)),
        "only_sysids": ((list,), False, _valid_str_list(1000)),
    }),
    needs_api=True,
)
def m_query_trades(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_list = rt.backend.get_trade_detail_data(p["broker_account_id"], p["account_type"], "DEAL") or []
    total_seen = len(raw_list)
    tag_set = set(t.strip().upper() for t in p["only_tags"]) if "only_tags" in p else None
    sysid_set = set(s.strip() for s in p["only_sysids"]) if "only_sysids" in p else None
    placeholders = rt.config.sysid_placeholders

    trades = []
    synth_seen = {}
    for obj in raw_list:
        if tag_set is not None or sysid_set is not None:
            rem_s, sid_s = _raw_remark_sysid(obj, placeholders)
            hit = False
            if tag_set is not None and rem_s in tag_set:
                hit = True
            if sysid_set is not None and sid_s is not None and sid_s in sysid_set:
                hit = True
            if not hit:
                continue
        norm = normalize_trade(
            obj,
            config=rt.config,
            fallback_account_type=p["account_type"],
            placeholders=placeholders,
            include_raw=rt.config.normalize_include_raw,
        )
        if not norm.get("name") and norm.get("symbol"):
            norm["name"] = _lookup_inst_name(rt, norm["symbol"])
        if norm["trade_id"].startswith("SYNTH:"):
            skey = (norm.get("order_sys_id") or "", norm["trade_id"])
            cnt = synth_seen.get(skey, 0) + 1
            synth_seen[skey] = cnt
            if cnt > 1:
                norm["trade_id"] = "%s:%d" % (norm["trade_id"], cnt)
        trades.append(norm)
    return {"trades": trades, "count": len(trades), "total_seen": total_seen, "aseq_at": aseq_at}


@rpc_method(
    name="query_positions",
    coalesce=True,
    prio=2,
    params=dict(_P_ACC),
    needs_api=True,
)
def m_query_positions(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_list = rt.backend.get_trade_detail_data(p["broker_account_id"], p["account_type"], "POSITION") or []
    positions = []
    for obj in raw_list:
        pos = normalize_position(obj, config=rt.config, fallback_account_type=p["account_type"])
        if not pos.get("name") and pos.get("symbol"):
            pos["name"] = _lookup_inst_name(rt, pos["symbol"])
        positions.append(pos)
    return {"positions": positions, "aseq_at": aseq_at}


@rpc_method(
    name="query_account",
    coalesce=True,
    prio=2,
    params=_merge(_P_ACC, {
        "include_debts": ((bool,), False, None),
    }),
    needs_api=True,
)
def m_query_account(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_list = rt.backend.get_trade_detail_data(p["broker_account_id"], p["account_type"], "ACCOUNT") or []
    is_placeholder = len(raw_list) == 0
    acct_obj = (
        raw_list[0]
        if raw_list
        else {"broker_account_id": p["broker_account_id"], "account_type": p["account_type"]}
    )
    account = normalize_account(acct_obj, config=rt.config, fallback_account_type=p["account_type"])
    out = {"account": account, "aseq_at": aseq_at}
    if is_placeholder:
        out["account_placeholder"] = True
    if p.get("include_debts", False):
        if p["account_type"] == "CREDIT":
            raw_debts = list(rt.backend.get_credit_debts(p["broker_account_id"]) or [])
            debts = [normalize_debt(d) for d in raw_debts]
            kept, dropped, closed_ids = filter_open_compacts_with_closed_ids(debts)
            _note_credit_debts(rt, raw_debts, debts, account=account, kept=kept)
            for d in kept:
                if not d.get("name") and d.get("symbol"):
                    d["name"] = _lookup_inst_name(rt, d["symbol"])
            out["debts"] = kept
            if dropped > 0:
                out["debts_closed_dropped"] = dropped
            if closed_ids:
                out["debts_closed_ids"] = closed_ids
            src = getattr(rt.backend, "credit_debts_source", None)
            src_val = src() if callable(src) else None
            if src_val is not None:
                out["debts_source"] = src_val
            if _is_credit_debts_degraded(rt.backend, raw_debts, debts, account):
                out["debts_degraded"] = True
        else:
            out["debts"] = []
    return out


def _is_credit_debts_degraded(backend, raw_rows, rows, account):
    """Per-call check (independent of one-shot alert notes) for unreliable credit-debt payloads (#34 D1-2).

    Only structural / empty-fallback modes set ``debts_degraded``:
    - legacy COMPACT fallback returning no rows
    - empty rows while the account reports outstanding debt (total_debt / fin_debt / slo_debt > 0)
    - non-empty rows mapping neither remaining balance nor remaining volume (shape_drift)
    ``rate_out_of_range`` and ``identity_mismatch`` intentionally stay False so contract rows remain visible.
    """
    src = getattr(backend, "credit_debts_source", None)
    src_val = src() if callable(src) else None
    if src_val == DEBTS_SRC_LEGACY and not raw_rows:
        return True
    if (
        not raw_rows
        and isinstance(account, dict)
        and any((account.get(k) or 0) > 0 for k in ("total_debt", "fin_debt", "slo_debt"))
    ):
        return True
    if raw_rows and not any(
        r.get("real_compact_balance") is not None or r.get("real_compact_vol") is not None for r in rows
    ):
        return True
    return False


def _note_credit_debts(rt, raw_rows, rows, account=None, kept=None):
    """One-shot (per AgentRuntime and reason) WARNING log + CREDIT_DEBTS_DEGRADED alert for the credit-debt failure
    modes invisible in the result (#11, V-02/VERIFY-11). Type/attribute names only, never values, account numbers or
    amounts; never fails the RPC. Shape/empty checks use all rows; identity/rate checks run on kept (open) rows only
    (#21)."""
    notes = getattr(rt, "_credit_debt_notes", None)
    if notes is None:
        return
    try:
        found = []
        src = getattr(rt.backend, "credit_debts_source", None)
        src_val = src() if callable(src) else None
        if DEBTS_SRC_LEGACY not in notes and src_val == DEBTS_SRC_LEGACY:
            found.append((
                DEBTS_SRC_LEGACY,
                "get_unclosed_compacts unavailable on this host; credit debts fall back to the legacy "
                "get_trade_detail_data COMPACT query, which returns no rows on current terminals",
                {"rows": len(raw_rows)},
            ))
        if (
            "shape_drift" not in notes
            and raw_rows
            and not any(
                r.get("real_compact_balance") is not None or r.get("real_compact_vol") is not None for r in rows
            )
        ):
            sample, names = raw_rows[0], []
            for cand in raw_rows[:8]:
                names = _attr_names(cand)
                if names:
                    sample = cand
                    break
            row_type = type(sample).__name__
            found.append((
                "shape_drift",
                "credit debt rows map no remaining amount/volume; row_type=%s raw attribute names=%s"
                % (row_type, names),
                {"attrs": names, "row_type": row_type, "rows": len(raw_rows)},
            ))
        if (
            "empty_with_debt" not in notes
            and not raw_rows
            and isinstance(account, dict)
            and any((account.get(k) or 0) > 0 for k in ("total_debt", "fin_debt", "slo_debt"))
        ):
            found.append((
                "empty_with_debt",
                "credit debt query returned no rows while the account reports outstanding debt (source=%s)"
                % (src_val,),
                {"source": src_val},
            ))
        open_rows = rows if kept is None else kept
        if "identity_mismatch" not in notes and open_rows:
            checked, bal_bad, int_bad = debt_identity_mismatches(open_rows)
            if bal_bad or int_bad:
                found.append((
                    "identity_mismatch",
                    "credit debt rows break counter identity business = repaid + unpaid: balance=%d interest=%d "
                    "of %d checked FIN rows (source=%s)" % (bal_bad, int_bad, checked, src_val),
                    {"rows": checked, "balance_mismatch": bal_bad, "interest_mismatch": int_bad, "source": src_val},
                ))
        if "rate_out_of_range" not in notes and open_rows:
            rated, bad = debt_rates_out_of_range(open_rows)
            if bad:
                found.append((
                    "rate_out_of_range",
                    "credit debt year_rate outside [0, 1] on %d of %d rows; rate_bp left null (possible percent unit)"
                    % (bad, rated),
                    {"rows": rated, "out_of_range": bad},
                ))
        for reason, msg, extra in found:
            if reason in notes:
                continue
            notes.add(reason)
            rt.log.warning("%s", msg)
            data = {"reason": reason}
            data.update(extra)
            rt.queue_alert("CREDIT_DEBTS_DEGRADED", msg=msg, level="WARNING", data=data)
    except Exception:
        rt.log.debug("credit debt diagnostics failed", exc_info=True)


@rpc_method(
    name="subscribe_quote",
    prio=3,
    params={
        "symbols": ((list,), True, _valid_str_list(500)),
        "period": ((str,), False, lambda v: v == "tick"),
        "level": ((str,), False, None),
    },
    post_validate=_post_validate_quote_level,
    needs_api=True,
)
def m_subscribe_quote(rt, p):
    aseq_at = rt.link.aseq_head()
    period = p.get("period", "tick")
    for sym in p["symbols"]:
        if not _SYMBOL_RE.match(sym):
            raise RpcError(E_INVALID_PARAM, "invalid symbol: %r" % (sym,))
    subscribed = {}
    already = []
    failed = {}
    for sym in p["symbols"]:
        with rt._quote_subs_lock:
            if sym in rt._quote_gen or sym in rt.quote_subs:
                already.append(sym)
                continue
            if rt._stopping:
                break
            gen = next(rt._quote_gen_seq)
            rt._quote_gen[sym] = gen
        try:
            sub_id = rt.backend.subscribe_quote(sym, period, rt.make_single_quote_cb(sym, gen))
        except Exception as exc:
            with rt._quote_subs_lock:
                if rt._quote_gen.get(sym) == gen:
                    del rt._quote_gen[sym]
            failed[sym] = exc.code if isinstance(exc, RpcError) else classify_host_exc(exc)
            continue
        with rt._quote_subs_lock:
            committed = rt._quote_gen.get(sym) == gen and not rt._stopping
            if committed:
                rt.quote_subs[sym] = sub_id
        if committed:
            subscribed[sym] = sub_id
        else:
            _release_uncommitted_quote(rt, sub_id)
    _clear_quote_fingerprints(rt, list(subscribed))
    out = {"subscribed": subscribed, "already": already, "aseq_at": aseq_at}
    if failed:
        out["failed"] = failed
        _log_call(
            rt, logging.WARNING, "subscribe_quote period=%s subscribed=%d already=%d failed=%d first_failed=%s",
            period, len(subscribed), len(already), len(failed),
            ",".join("%s:%s" % (s, failed[s]) for s in list(failed)[:_LOG_LIST_MAX]),
        )
    elif subscribed:
        _log_call(
            rt, logging.INFO, "subscribe_quote period=%s subscribed=%d already=%d",
            period, len(subscribed), len(already),
        )
    return out


@rpc_method(
    name="unsubscribe_quote",
    prio=3,
    params={
        "symbols": ((list,), True, _valid_str_list(500)),
    },
    needs_api=True,
)
def m_unsubscribe_quote(rt, p):
    aseq_at = rt.link.aseq_head()
    unsubscribed = []
    for sym in p["symbols"]:
        with rt._quote_subs_lock:
            rt._quote_gen.pop(sym, None)
            sub_id = rt.quote_subs.pop(sym, None)
        if sub_id is not None:
            rt.backend.unsubscribe_quote(sub_id)
            unsubscribed.append(sym)
    if unsubscribed:
        rt.link.drop_quote_lo(unsubscribed)
        _clear_quote_fingerprints(rt, unsubscribed)
        _log_call(rt, logging.INFO, "unsubscribe_quote unsubscribed=%d", len(unsubscribed))
    return {"unsubscribed": unsubscribed, "aseq_at": aseq_at}


def _release_uncommitted_quote(rt, sub_id):
    try:
        rt.backend.unsubscribe_quote(sub_id)
    except Exception:
        rt.log.debug("unsubscribe uncommitted quote %s failed", sub_id, exc_info=True)


def _clear_quote_fingerprints(rt, symbols):
    """Forget resident quote fingerprints/hook timestamps so the next snapshot of ``symbols`` always ships."""
    clear = getattr(rt, "clear_quote_fingerprints", None)
    if callable(clear) and symbols:
        clear(symbols)


def _whole_filter_released(rt, old_filter, new_filter, released=False):
    """Whole-quote filter released/narrowed: drop queued rows + fingerprints of symbols no longer watched.

    ``released`` = whole quote cancelled (codes=[]); ``new_filter`` None (unfiltered) watches a superset.
    """
    if not old_filter:
        return
    if released:
        removed = set(old_filter)
    elif new_filter is None:
        return
    else:
        removed = set(old_filter) - set(new_filter)
    if not removed:
        return
    with rt._quote_subs_lock:
        removed = sorted(s for s in removed if s not in rt.quote_subs)
    if removed:
        rt.link.drop_quote_lo(removed)
        _clear_quote_fingerprints(rt, removed)


@rpc_method(
    name="subscribe_whole_quote",
    prio=3,
    params={
        "codes": ((list,), True, _valid_str_list(100)),
        "filter_symbols": ((list, type(None)), False, lambda v: v is None or _valid_str_list(10000)(v)),
        "level": ((str,), False, None),
    },
    post_validate=_post_validate_quote_level,
    needs_api=True,
)
def m_subscribe_whole_quote(rt, p):
    aseq_at = rt.link.aseq_head()
    codes = p["codes"]
    old_filter = rt.link.whole_filter_symbols()
    filt = p.get("filter_symbols")
    norm_codes = sorted(codes)
    with rt._quote_subs_lock:
        if rt._stopping and codes:
            return {"sub_id": None, "aseq_at": aseq_at}
        old_sub = rt.whole_quote_sub_id
        replace = not codes or old_sub is None or rt.whole_quote_codes != norm_codes
        if replace:
            gen = rt._invalidate_whole_quotes()
            rt.whole_quote_sub_id = None
            rt.whole_quote_codes = []
        filter_changed = rt.link.set_whole_quote_filter(set() if not codes else (None if filt is None else set(filt)))
        if filter_changed and not replace:
            rt._discard_whole_quotes()
    _whole_filter_released(rt, old_filter, filt, released=not codes)
    if replace and old_sub is not None:
        try:
            rt.backend.unsubscribe_quote(old_sub)
        except Exception:
            rt.log.debug("unsubscribe whole quote failed", exc_info=True)
    if not codes:
        _log_call(rt, logging.INFO, "subscribe_whole_quote released=%s", old_sub is not None)
        return {"sub_id": None, "released": old_sub is not None, "aseq_at": aseq_at}

    if replace:
        try:
            sub_id = rt.backend.subscribe_whole_quote(codes, rt.make_whole_quote_cb(gen))
        except Exception:
            with rt._quote_subs_lock:
                if rt._whole_gen == gen:
                    rt._invalidate_whole_quotes()
            raise
        with rt._quote_subs_lock:
            committed = rt._whole_gen == gen and not rt._stopping
            if committed:
                rt.whole_quote_sub_id = sub_id
                rt.whole_quote_codes = norm_codes
        if not committed:
            _release_uncommitted_quote(rt, sub_id)
    if replace or filter_changed:
        _log_call(
            rt, logging.INFO, "subscribe_whole_quote codes=%d:%s sub_id=%s filter=%s",
            len(codes), ",".join(codes[:_LOG_LIST_MAX]), rt.whole_quote_sub_id, "all" if filt is None else len(filt),
        )
    return {"sub_id": rt.whole_quote_sub_id, "aseq_at": aseq_at}


@rpc_method(
    name="get_instrument_detail",
    prio=3,
    params={
        "symbol": ((str,), True, lambda v: bool(_INSTRUMENT_RE.match(v))),
    },
    needs_api=True,
)
def m_get_instrument_detail(rt, p):
    aseq_at = rt.link.aseq_head()
    sym = p["symbol"]
    detail = rt.backend.get_instrument_detail(sym)
    clean = sanitize_tree(detail) if isinstance(detail, dict) else {}
    cache = getattr(rt, "inst_name_cache", None)
    if isinstance(cache, dict) and isinstance(clean, dict):
        if len(cache) >= _INST_NAME_CACHE_MAX:
            cache.clear()
        cache[sym] = _clean_str(clean.get("InstrumentName")) or None
    return {"detail": clean, "aseq_at": aseq_at}


@rpc_method(
    name="get_market_data",
    prio=4,
    params={
        "symbols": ((list,), True, lambda v: 1 <= len(v) <= 50 and all(isinstance(x, str) for x in v)),
        "period": ((str,), True, _non_empty_str),
        "start_time": ((str,), False, None),
        "end_time": ((str,), False, None),
        "count": ((int,), False, lambda v: v >= -1),
        "fields": ((list,), False, _valid_str_list(50)),
        "dividend_type": ((str,), False, _non_empty_str),
        "fill_data": ((bool,), False, None),
    },
    needs_api=True,
)
def m_get_market_data(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_map = rt.backend.get_market_data(
        p.get("fields") or [],
        p["symbols"],
        p["period"],
        p.get("start_time", ""),
        p.get("end_time", ""),
        p.get("count", -1),
        p.get("dividend_type", "none"),
        p.get("fill_data", True),
    )
    out = {}
    total_cells = 0
    max_cells = rt.config.max_cells
    for sym, table_obj in (raw_map or {}).items():
        tbl = dataframe_to_table(table_obj)
        cells = len(tbl["rows"]) * len(tbl["columns"])
        total_cells += cells
        if total_cells > max_cells:
            raise RpcError(
                E_PAYLOAD_TOO_LARGE,
                "get_market_data cells %d exceeds max_cells %d" % (total_cells, max_cells),
            )
        out[sym] = tbl
    return {"data": out, "aseq_at": aseq_at}


@rpc_method(
    name="sys.ping",
    prio=0,
    params={},
    needs_api=False,
)
def m_sys_ping(rt, p):
    return {"pong": True, "instance_id": rt.instance_id, "aseq_at": rt.link.aseq_head()}


@rpc_method(
    name="sys.info",
    prio=0,
    params={},
    needs_api=False,
)
def m_sys_info(rt, p):
    return rt.sys_info()


@rpc_method(
    name="sys.dispatch_status",
    prio=0,
    params={
        "keys": ((list,), True, _valid_str_list(2000)),
    },
    needs_api=False,
)
def m_sys_dispatch_status(rt, p):
    evicted, entries = rt.dispatcher.journal.snapshot_keys(p["keys"])
    return {
        "instance_id": rt.instance_id,
        "evicted": evicted,
        "boot_us": rt.boot_us,
        "entries": entries,
        "aseq_at": rt.link.aseq_head(),
    }


@rpc_method(
    name="sys.logs",
    prio=0,
    params={
        "limit": ((int,), False, lambda v: 1 <= v <= 500),
        "min_level": ((str,), False, lambda v: v in ("DEBUG", "INFO", "WARNING", "ERROR")),
        "since_seq": ((int,), False, lambda v: v >= 0),
    },
    needs_api=False,
)
def m_sys_logs(rt, p):
    records, next_seq, dropped = rt.snapshot_logs(
        since_seq=p.get("since_seq", 0),
        min_level=p.get("min_level", "INFO"),
        limit=p.get("limit", 100),
    )
    return {
        "records": records,
        "next_seq": next_seq,
        "dropped": dropped,
        "log_mode": rt._log_mode,
        "aseq_at": rt.link.aseq_head(),
    }


def _valid_instrument_list(min_len, max_len):
    def _chk(v):
        if len(v) < min_len or len(v) > max_len:
            return False
        for item in v:
            if not isinstance(item, str) or not _INSTRUMENT_RE.match(item):
                return False
        return True
    return _chk


def _parse_date8(s):
    if not isinstance(s, str) or not _DATE8_RE.match(s):
        raise RpcError(E_INVALID_PARAM, "invalid YYYYMMDD date: %r" % (s,))
    try:
        return date(int(s[0:4]), int(s[4:6]), int(s[6:8]))
    except ValueError:
        raise RpcError(E_INVALID_PARAM, "invalid calendar date: %r" % (s,))


def _validate_date_range(start_s, end_s, allow_empty_end=False):
    d0 = _parse_date8(start_s)
    if allow_empty_end and end_s == "":
        return
    d1 = _parse_date8(end_s)
    if d1 < d0:
        raise RpcError(E_INVALID_PARAM, "end_date %s < start_date %s" % (end_s, start_s))
    if (d1 - d0).days > 3660:
        raise RpcError(E_INVALID_PARAM, "date range exceeds 3660 days")


def _no_ctrl_str(min_len, max_len):
    def _chk(v):
        if len(v) < min_len or len(v) > max_len:
            return False
        for ch in v:
            if ord(ch) < 32 or ord(ch) == 127:
                return False
        return True
    return _chk


@rpc_method(
    name="get_full_tick",
    prio=2,
    params={
        "symbols": ((list,), True, _valid_instrument_list(1, 500)),
    },
    needs_api=True,
)
def m_get_full_tick(rt, p):
    aseq_at = rt.link.aseq_head()
    symbols = p["symbols"]
    raw_map = rt.backend.get_full_tick(symbols) or {}
    rows = []
    missing = []
    for sym in symbols:
        tick = raw_map.get(sym) if isinstance(raw_map, dict) else None
        row = normalize_quote_row(sym, tick) if isinstance(tick, dict) else None
        if row is None:
            missing.append(sym)
        else:
            rows.append(row)
    return {"f": QUOTE_ROW_FORMAT_V1, "rows": rows, "missing": missing, "aseq_at": aseq_at}


@rpc_method(
    name="get_etf_iopv",
    prio=2,
    params={
        "symbols": ((list,), True, _valid_instrument_list(1, 200)),
        "with_tick": ((bool,), False, None),
        "with_nav": ((bool,), False, None),
    },
    needs_api=True,
)
def m_get_etf_iopv(rt, p):
    aseq_at = rt.link.aseq_head()
    symbols = p["symbols"]
    with_tick = p.get("with_tick", True)
    with_nav = p.get("with_nav", True)

    # Order host calls as NAV -> IOPV -> tick so a cold NAV pass never skews IOPV vs tick (Opus N1)
    nav_by_sym = {}
    nav_errors = {}
    if with_nav and symbols and rt.backend.has_api("get_etf_iopv"):
        now_m = mono()
        if len(rt.etf_nav_cache) > _NAV_CACHE_MAX:
            rt.etf_nav_cache.clear()
        for sym in symbols:
            cached = rt.etf_nav_cache.get(sym)
            if cached is not None and (now_m - cached[0]) < _NAV_CACHE_TTL_S:
                nav_by_sym[sym] = (cached[1], cached[2])
                continue
            try:
                info = rt.backend.get_etf_info(sym)
                if isinstance(info, dict) and info:
                    nav_v = _num(info.get("nav"))
                    if nav_v is not None and nav_v <= 0:
                        nav_v = None
                    nav_day = _yyyymmdd(info.get("preTradingDay"))
                else:
                    nav_v = None
                    nav_day = None
                rt.etf_nav_cache[sym] = (now_m, nav_v, nav_day)
                nav_by_sym[sym] = (nav_v, nav_day)
            except RpcError as exc:
                nav_by_sym[sym] = (None, None)
                nav_errors[sym] = exc.code
            except Exception as exc:
                nav_by_sym[sym] = (None, None)
                nav_errors[sym] = classify_host_exc(exc)

    iopv_by_sym = {}
    ok_syms = []
    missing = []
    errors = {}
    for sym in symbols:
        try:
            raw_val = rt.backend.get_etf_iopv(sym)
        except RpcError as exc:
            errors[sym] = exc.code
            continue
        except Exception as exc:
            errors[sym] = classify_host_exc(exc)
            continue
        val = _num(raw_val)
        if val is None or val <= 0:
            iopv_by_sym[sym] = None
            missing.append(sym)
        else:
            iopv_by_sym[sym] = val
        ok_syms.append(sym)

    tick_by_sym = {}
    if with_tick and ok_syms and rt.backend.has_api("get_full_tick"):
        try:
            raw_ticks = rt.backend.get_full_tick(ok_syms) or {}
            if isinstance(raw_ticks, dict):
                for sym in ok_syms:
                    td = raw_ticks.get(sym)
                    tick_by_sym[sym] = normalize_quote_row(sym, td) if isinstance(td, dict) else None
        except Exception:
            rt.log.debug("get_etf_iopv with_tick fetch failed", exc_info=True)

    ok_set = set(ok_syms)
    items = {}
    for sym in ok_syms:
        nav_v, nav_day = nav_by_sym.get(sym, (None, None)) if with_nav else (None, None)
        items[sym] = {
            "iopv": iopv_by_sym[sym],
            "tick": tick_by_sym.get(sym) if with_tick else None,
            "nav": nav_v,
            "nav_trading_day": nav_day,
        }

    out = {"items": items, "missing": missing, "aseq_at": aseq_at}
    if errors:
        out["errors"] = errors
    if nav_errors:
        filtered_nav_errors = {s: c for s, c in nav_errors.items() if s in ok_set}
        if filtered_nav_errors:
            out["nav_errors"] = filtered_nav_errors
    return out


@rpc_method(
    name="get_etf_info",
    prio=3,
    params={
        "symbol": ((str,), True, lambda v: bool(_INSTRUMENT_RE.match(v))),
        "include_stocks": ((bool,), False, None),
    },
    needs_api=True,
)
def m_get_etf_info(rt, p):
    aseq_at = rt.link.aseq_head()
    raw = rt.backend.get_etf_info(p["symbol"])
    if not isinstance(raw, dict) or not raw:
        raise RpcError(
            E_QMT_DATA_NOT_READY,
            "ETF info not ready for %s" % p["symbol"],
            {"symbol": p["symbol"]},
        )
    include_stocks = p.get("include_stocks", False)
    info = normalize_etf_info(raw, include_stocks=include_stocks)
    if include_stocks:
        stock_names = {}
        for sym in _etf_missing_name_symbols(info.get("stocks")):
            nm = _lookup_inst_name(rt, sym)
            if nm:
                stock_names[sym] = nm
        if stock_names:
            info["stock_names"] = stock_names
    return {
        "info": info,
        "aseq_at": aseq_at,
    }


@rpc_method(
    name="get_sector_list",
    prio=3,
    params={
        "category": ((str,), False, lambda v: len(v) <= 64),
    },
    needs_api=True,
)
def m_get_sector_list(rt, p):
    aseq_at = rt.link.aseq_head()
    raw = rt.backend.get_sector_list(p.get("category", "")) or []
    sectors = [str(s) for s in raw if s is not None]
    return {"sectors": sectors, "aseq_at": aseq_at}


@rpc_method(
    name="get_sector_stocks",
    prio=3,
    params={
        "sector": ((str,), True, _no_ctrl_str(1, 128)),
    },
    needs_api=True,
)
def m_get_sector_stocks(rt, p):
    aseq_at = rt.link.aseq_head()
    sector = p["sector"]
    raw = rt.backend.get_sector_stocks(sector) or []
    symbols = []
    seen = set()
    for item in raw:
        s = str(item or "").strip().upper()
        if s and s not in seen:
            seen.add(s)
            symbols.append(s)
    names = {}
    for sym in symbols:
        nm = _lookup_inst_name(rt, sym)
        if nm:
            names[sym] = nm
    out = {"sector": sector, "symbols": symbols, "aseq_at": aseq_at}
    if names:
        out["names"] = names
    return out


def _post_validate_divid_dates(p):
    s = p.get("start_date")
    e = p.get("end_date")
    if s is not None and s != "":
        _parse_date8(s)
    if e is not None and e != "":
        _parse_date8(e)
    if s and e:
        _validate_date_range(s, e)


@rpc_method(
    name="get_divid_factors",
    prio=3,
    params={
        "symbol": ((str,), True, lambda v: bool(_INSTRUMENT_RE.match(v))),
        "start_date": ((str, type(None)), False, None),
        "end_date": ((str, type(None)), False, None),
    },
    post_validate=_post_validate_divid_dates,
    needs_api=True,
)
def m_get_divid_factors(rt, p):
    aseq_at = rt.link.aseq_head()
    sym = p["symbol"]
    raw = rt.backend.get_divid_factors(sym)
    start_d = p.get("start_date") or None
    end_d = p.get("end_date") or None
    cols, rows = normalize_divid_factors(raw, start_date=start_d, end_date=end_d)
    return {"symbol": sym, "columns": cols, "rows": rows, "aseq_at": aseq_at}


def _post_validate_trading_dates(p):
    _validate_date_range(p["start_date"], p["end_date"], allow_empty_end=False)


@rpc_method(
    name="get_trading_dates",
    prio=3,
    params={
        "market": ((str,), True, lambda v: v in ("SH", "SZ")),
        "start_date": ((str,), True, lambda v: bool(_DATE8_RE.match(v))),
        "end_date": ((str,), True, lambda v: bool(_DATE8_RE.match(v))),
        "count": ((int,), False, lambda v: v >= -1),
    },
    post_validate=_post_validate_trading_dates,
    needs_api=True,
)
def m_get_trading_dates(rt, p):
    aseq_at = rt.link.aseq_head()
    mkt = p["market"]
    start_d = p["start_date"]
    end_d = p["end_date"]
    count = p.get("count", -1)
    raw = rt.backend.get_trading_dates(mkt, start_d, end_d, count)
    dates = normalize_trading_dates(raw)
    if not dates:
        anchor = _MARKET_ANCHOR.get(mkt, "000001.SH")
        raise RpcError(
            E_QMT_DATA_NOT_READY,
            "trading dates empty for %s [%s..%s]" % (mkt, start_d, end_d),
            {"remediation": "download_history_data(['%s'],'1d','%s','%s')" % (anchor, start_d, end_d)},
        )
    return {"market": mkt, "dates": dates, "aseq_at": aseq_at}


@rpc_method(
    name="get_bond_info",
    prio=3,
    params={
        "symbol": ((str,), True, lambda v: bool(_INSTRUMENT_RE.match(v))),
        "include_cb": ((bool,), False, None),
        "strict_cb": ((bool,), False, None),
    },
    needs_api=True,
)
def m_get_bond_info(rt, p):
    aseq_at = rt.link.aseq_head()
    sym = p["symbol"]
    include_cb = p.get("include_cb", True)
    strict_cb = p.get("strict_cb", False)
    bond_mkt = sym.split(".", 1)[1] if "." in sym else ""

    bond = {}
    errors = {}
    unavail_cnt = 0
    ok_cnt = 0
    substantive_cnt = 0
    for out_key, canonical, kind in _BOND_FIELDS:
        if not rt.backend.has_api(canonical):
            errors[out_key] = E_QMT_API_UNAVAILABLE
            unavail_cnt += 1
            continue
        try:
            raw_v = rt.backend.get_bond_field(canonical, sym)
        except RpcError as exc:
            errors[out_key] = exc.code
            if exc.code == E_QMT_API_UNAVAILABLE:
                unavail_cnt += 1
            continue
        except Exception as exc:
            errors[out_key] = classify_host_exc(exc)
            continue
        val = _bond_field_value(kind, raw_v)
        if val is _MISSING:
            errors[out_key] = E_QMT_DATA_NOT_READY
            continue
        bond[out_key] = val
        ok_cnt += 1
        if out_key != "is_municipal":
            substantive_cnt += 1

    if unavail_cnt == len(_BOND_FIELDS):
        raise RpcError(E_QMT_API_UNAVAILABLE, "no bond APIs available", {"api": "get_bond_*"})
    # A lone is_municipal (simulation hosts answer 0/False while every other field is a sentinel) is not readiness.
    if ok_cnt == 0 or substantive_cnt == 0:
        err_codes = set(errors.values())
        if E_QMT_DATA_NOT_READY not in err_codes:
            # Host exceptions / permission errors must stay FAIL-able, never masked as not-ready (T-P2B-19).
            for code in (E_QMT_EXCEPTION, E_QMT_PERMISSION):
                if code in err_codes:
                    raise RpcError(
                        code, "bond metadata unavailable for %s (get_bond_* host errors)" % sym, {"errors": errors}
                    )
        raise RpcError(
            E_QMT_DATA_NOT_READY,
            "bond metadata not ready for %s (no valid get_bond_* field)" % sym,
            {"errors": errors},
        )

    cb = None
    if not include_cb:
        cb_state = "SKIPPED"
    elif not rt.backend.has_api("get_cb_info"):
        cb_state = "UNAVAILABLE"
    else:
        try:
            cb_raw = rt.backend.get_cb_info(sym)
        except RpcError as exc:
            errors["cb"] = exc.code
            if exc.code == E_QMT_PERMISSION:
                if strict_cb:
                    raise
                cb_state = "LOCKED_OR_EMPTY"
            else:
                cb_state = "UNAVAILABLE"
        except Exception as exc:
            code = classify_host_exc(exc)
            errors["cb"] = code
            if code == E_QMT_PERMISSION:
                if strict_cb:
                    raise RpcError(E_QMT_PERMISSION, str(exc)[:300])
                cb_state = "LOCKED_OR_EMPTY"
            else:
                cb_state = "UNAVAILABLE"
        else:
            conv_price = _num(cb_raw.get("bondConvPrice")) if isinstance(cb_raw, dict) else None
            underlying = _cb_underlying(cb_raw.get("stockCode"), bond_mkt) if isinstance(cb_raw, dict) else None
            if (
                not isinstance(cb_raw, dict)
                or not cb_raw
                or conv_price is None
                or conv_price <= 0
                or underlying is None
            ):
                if strict_cb:
                    raise RpcError(E_QMT_PERMISSION, "convertible bond info locked or empty for %s" % sym)
                cb_state = "LOCKED_OR_EMPTY"
                cb = None
            else:
                cb_state = "OK"
                cb = {
                    "conv_price": conv_price,
                    "underlying_symbol": underlying,
                    "raw": sanitize_tree(cb_raw),
                }

    return {"bond": bond, "errors": errors, "cb": cb, "cb_state": cb_state, "aseq_at": aseq_at}


def _post_validate_download(p):
    _validate_date_range(p["start_date"], p.get("end_date", ""), allow_empty_end=True)


@rpc_method(
    name="download_history_data",
    prio=4,
    params={
        "symbols": ((list,), True, _valid_instrument_list(1, 500)),
        "period": ((str,), True, lambda v: v in _VALID_DL_PERIODS),
        "start_date": ((str,), True, lambda v: bool(_DATE8_RE.match(v))),
        "end_date": ((str,), False, lambda v: v == "" or bool(_DATE8_RE.match(v))),
        "client_job_id": ((str, type(None)), False, lambda v: v is None or (len(v.strip()) > 0 and len(v) <= 64)),
    },
    post_validate=_post_validate_download,
    needs_api=False,
)
def m_download_history_data(rt, p):
    aseq_at = rt.link.aseq_head()
    res = rt.downloader.submit(
        p["symbols"],
        p["period"],
        p["start_date"],
        p.get("end_date", ""),
        client_job_id=p.get("client_job_id"),
    )
    _log_call(
        rt, logging.INFO, "download_history_data job_id=%s symbols=%d period=%s range=%s-%s deduped=%s",
        res.get("job_id"), len(p["symbols"]), p["period"], p["start_date"], p.get("end_date", ""), res.get("deduped"),
    )
    res["aseq_at"] = aseq_at
    return res


@rpc_method(
    name="download_status",
    prio=4,
    params={
        "job_id": ((str,), True, lambda v: 0 < len(v.strip()) <= 64),
    },
    needs_api=False,
)
def m_download_status(rt, p):
    aseq_at = rt.link.aseq_head()
    res = rt.downloader.status(p["job_id"])
    res["aseq_at"] = aseq_at
    return res
