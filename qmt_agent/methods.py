# -*- coding: utf-8 -*-
"""@rpc_method whitelist registry and strict parameter validation (Py3.6, §5.6, §5.7)."""

import math
import re

from qmt_agent.constants import (
    E_INVALID_PARAM,
    E_PAYLOAD_TOO_LARGE,
    E_UNSUPPORTED_QUOTE_LEVEL,
    OP_DIRECT_REPAY,
    OP_RETURN_STOCK,
    PR_LIMIT,
    QUICK_TRADE_IMMEDIATE,
    VALID_OP_TYPES,
    VALID_ORDER_TYPES,
    VALID_PR_TYPES,
)
from qmt_agent.normalize import (
    clean_sysid,
    dataframe_to_table,
    normalize_account,
    normalize_debt,
    normalize_order,
    normalize_position,
    normalize_trade,
)

_SYMBOL_RE = re.compile(r"^\d{6}\.(SH|SZ)$")
_REPAY_SYMBOL_RE = re.compile(r"^[0-9A-Za-z._]{0,16}$")
_BROKER_TAG_RE = re.compile(r"^[0-9A-Z]{11}$")
_ASCII_32_RE = re.compile(r"^[\x20-\x7E]{1,32}$")


class RpcError(Exception):
    def __init__(self, code, msg="", data=None):
        super(RpcError, self).__init__("%s: %s" % (code, msg) if msg else code)
        self.code = code
        self.msg = msg
        self.data = data


class MethodSpec(object):
    __slots__ = ("name", "fn", "prio", "params", "post_validate", "journal_key", "needs_api", "affinity")

    def __init__(self, name, fn, prio, params, post_validate, journal_key, needs_api, affinity):
        self.name = name
        self.fn = fn
        self.prio = prio
        self.params = params
        self.post_validate = post_validate
        self.journal_key = journal_key
        self.needs_api = needs_api
        self.affinity = affinity


_REGISTRY = {}


def rpc_method(name, prio, params, post_validate=None, journal_key=None, needs_api=True, affinity="any"):
    def deco(fn):
        if name in _REGISTRY:
            raise RuntimeError("duplicate rpc method: %s" % name)
        _REGISTRY[name] = MethodSpec(name, fn, prio, params, post_validate, journal_key, needs_api, affinity)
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
    affinity="any",
)
def m_place_order(rt, p):
    aseq_at = rt.link.aseq_head()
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
    affinity="any",
)
def m_cancel_order(rt, p):
    aseq_at = rt.link.aseq_head()
    accepted = bool(rt.backend.cancel(p["broker_order_id"], p["broker_account_id"], p["account_type"]))
    return {"accepted": accepted, "aseq_at": aseq_at}


def _raw_remark_sysid(obj, placeholders):
    if isinstance(obj, dict):
        rem = obj.get("m_strRemark", obj.get("remark", ""))
        sid = obj.get("m_strOrderSysID", obj.get("order_sys_id", ""))
    else:
        rem = getattr(obj, "m_strRemark", getattr(obj, "remark", ""))
        sid = getattr(obj, "m_strOrderSysID", getattr(obj, "order_sys_id", ""))
    rem_s = str(rem).strip().upper() if rem is not None else ""
    sid_s = clean_sysid(sid, placeholders)
    return rem_s, sid_s


@rpc_method(
    name="query_orders",
    prio=2,
    params=_merge(_P_ACC, {
        "only_tags": ((list,), False, _valid_str_list(1000)),
        "only_sysids": ((list,), False, _valid_str_list(1000)),
    }),
    needs_api=True,
    affinity="any",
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
        orders.append(
            normalize_order(
                obj,
                config=rt.config,
                fallback_account_type=p["account_type"],
                placeholders=placeholders,
                include_raw=rt.config.normalize_include_raw,
            )
        )
    return {"orders": orders, "count": len(orders), "total_seen": total_seen, "aseq_at": aseq_at}


@rpc_method(
    name="query_trades",
    prio=2,
    params=_merge(_P_ACC, {
        "only_tags": ((list,), False, _valid_str_list(1000)),
        "only_sysids": ((list,), False, _valid_str_list(1000)),
    }),
    needs_api=True,
    affinity="any",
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
    prio=2,
    params=dict(_P_ACC),
    needs_api=True,
    affinity="any",
)
def m_query_positions(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_list = rt.backend.get_trade_detail_data(p["broker_account_id"], p["account_type"], "POSITION") or []
    positions = [
        normalize_position(obj, config=rt.config, fallback_account_type=p["account_type"])
        for obj in raw_list
    ]
    return {"positions": positions, "aseq_at": aseq_at}


@rpc_method(
    name="query_account",
    prio=2,
    params=_merge(_P_ACC, {
        "include_debts": ((bool,), False, None),
    }),
    needs_api=True,
    affinity="any",
)
def m_query_account(rt, p):
    aseq_at = rt.link.aseq_head()
    raw_list = rt.backend.get_trade_detail_data(p["broker_account_id"], p["account_type"], "ACCOUNT") or []
    acct_obj = (
        raw_list[0]
        if raw_list
        else {"broker_account_id": p["broker_account_id"], "account_type": p["account_type"]}
    )
    account = normalize_account(acct_obj, config=rt.config, fallback_account_type=p["account_type"])
    out = {"account": account, "aseq_at": aseq_at}
    if p.get("include_debts", False):
        raw_debts = rt.backend.get_credit_debts(p["broker_account_id"]) or []
        out["debts"] = [normalize_debt(d) for d in raw_debts]
    return out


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
    affinity="main",
)
def m_subscribe_quote(rt, p):
    aseq_at = rt.link.aseq_head()
    period = p.get("period", "tick")
    subscribed = {}
    already = []
    for sym in p["symbols"]:
        if not _SYMBOL_RE.match(sym):
            raise RpcError(E_INVALID_PARAM, "invalid symbol: %r" % (sym,))
        with rt._quote_subs_lock:
            if sym in rt.quote_subs:
                already.append(sym)
                continue
            pump_sub_id = rt._pump_subs.get(sym)
            if pump_sub_id is not None:
                rt.quote_subs[sym] = pump_sub_id
                subscribed[sym] = pump_sub_id
                continue
        sub_id = rt.backend.subscribe_quote(sym, period, rt.make_single_quote_cb(sym))
        with rt._quote_subs_lock:
            rt.quote_subs[sym] = sub_id
        subscribed[sym] = sub_id
    return {"subscribed": subscribed, "already": already, "aseq_at": aseq_at}


@rpc_method(
    name="unsubscribe_quote",
    prio=3,
    params={
        "symbols": ((list,), True, _valid_str_list(500)),
    },
    needs_api=True,
    affinity="main",
)
def m_unsubscribe_quote(rt, p):
    aseq_at = rt.link.aseq_head()
    unsubscribed = []
    for sym in p["symbols"]:
        with rt._quote_subs_lock:
            sub_id = rt.quote_subs.pop(sym, None)
            is_pump = sym in rt._pump_subs
        if sub_id is not None:
            # Never unsubscribe bridge_pump_symbols from backend; only stop forwarding to Gateway (Opus P1-5)
            if not is_pump:
                rt.backend.unsubscribe_quote(sub_id)
            unsubscribed.append(sym)
    if unsubscribed:
        rt.link.drop_quote_lo(unsubscribed)
    return {"unsubscribed": unsubscribed, "aseq_at": aseq_at}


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
    affinity="main",
)
def m_subscribe_whole_quote(rt, p):
    aseq_at = rt.link.aseq_head()
    filt = p.get("filter_symbols")
    rt.link.set_whole_quote_filter(set(filt) if filt is not None else None)
    if rt.whole_quote_sub_id is None:
        sub_id = rt.backend.subscribe_whole_quote(p["codes"], rt.on_whole_quote)
        rt.whole_quote_sub_id = sub_id
    return {"sub_id": rt.whole_quote_sub_id, "aseq_at": aseq_at}


@rpc_method(
    name="get_instrument_detail",
    prio=3,
    params={
        "symbol": ((str,), True, lambda v: bool(_SYMBOL_RE.match(v))),
    },
    needs_api=True,
    affinity="any",
)
def m_get_instrument_detail(rt, p):
    aseq_at = rt.link.aseq_head()
    detail = rt.backend.get_instrument_detail(p["symbol"])
    return {"detail": detail or {}, "aseq_at": aseq_at}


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
    affinity="any",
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
    affinity="any",
)
def m_sys_ping(rt, p):
    return {"pong": True, "instance_id": rt.instance_id, "aseq_at": rt.link.aseq_head()}


@rpc_method(
    name="sys.info",
    prio=0,
    params={},
    needs_api=False,
    affinity="any",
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
    affinity="any",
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
