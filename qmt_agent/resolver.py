# -*- coding: utf-8 -*-
"""Three-layer, four-point big-QMT API resolver (Python 3.6 compatible, zero third-party deps, §2.1)."""

import builtins

from qmt_agent.constants import E_QMT_API_UNAVAILABLE
from qmt_agent.methods import RpcError

LAYER_G = "G"
LAYER_C = "C"
LAYER_CTX = "CTX"
LAYER_X = "X"

# Pure literal tuple validated by T-STA-09: (canonical, aliases in priority order, layers in priority order)
_API_SPECS = (
    ("passorder", ("passorder",), ("G",)),
    ("cancel", ("cancel",), ("G",)),
    ("can_cancel_order", ("can_cancel_order",), ("G",)),
    ("get_trade_detail_data", ("get_trade_detail_data",), ("G",)),
    ("get_unclosed_compacts", ("get_unclosed_compacts",), ("G",)),
    ("set_auto_trade_callback", ("set_auto_trade_callback",), ("G", "C")),
    ("register_callback", ("register_callback",), ("C", "CTX")),
    ("schedule_run", ("schedule_run",), ("C", "CTX")),
    ("cancel_schedule_run", ("cancel_schedule_run", "cancel_scheduled_run"), ("C", "CTX")),
    ("is_last_bar", ("is_last_bar",), ("C", "CTX")),
    ("get_order_callback_cache", ("get_order_callback_cache",), ("G",)),
    ("get_deal_callback_cache", ("get_deal_callback_cache",), ("G",)),
    ("get_ordererror_callback_cache", ("get_ordererror_callback_cache",), ("G",)),
    ("set_account", ("set_account",), ("C",)),
    ("run_time", ("run_time",), ("C",)),
    ("get_market_data", ("get_market_data",), ("C",)),
    ("subscribe_quote", ("subscribe_quote",), ("C", "CTX")),
    ("subscribe_whole_quote", ("subscribe_whole_quote",), ("C", "CTX")),
    ("unsubscribe_quote", ("unsubscribe_quote",), ("C", "CTX")),
    ("get_market_data_ex", ("get_market_data_ex",), ("C", "CTX")),
    ("get_full_tick", ("get_full_tick",), ("C", "CTX", "X")),
    ("get_instrument_detail", ("get_instrument_detail", "get_instrumentdetail"), ("C", "CTX", "X")),
    ("get_etf_iopv", ("get_etf_iopv",), ("G",)),
    ("get_etf_info", ("get_etf_info",), ("G", "X")),
    ("get_stock_list_in_sector", ("get_stock_list_in_sector",), ("G", "X")),
    ("download_history_data", ("download_history_data", "down_history_data"), ("G", "X")),
    ("get_sector_list", ("get_sector_list",), ("G",)),
    ("get_divid_factors", ("get_divid_factors", "getDividFactors"), ("C", "CTX", "X")),
    ("get_trading_dates", ("get_trading_dates",), ("CTX", "C", "X")),
    ("get_bond_facevalue", ("get_bond_facevalue",), ("G",)),
    ("get_bond_issueprice", ("get_bond_issueprice",), ("G",)),
    ("get_bond_duedate", ("get_bond_duedate",), ("G",)),
    ("get_bond_ipodate", ("get_bond_ipodate",), ("G",)),
    ("get_bond_level", ("get_bond_level",), ("G",)),
    ("get_bond_type", ("get_bond_type",), ("G",)),
    ("get_bond_industry", ("get_bond_industry",), ("G",)),
    ("get_bond_payment_frequency", ("get_bond_payment_frequency",), ("G",)),
    ("get_bond_cirulation", ("get_bond_cirulation",), ("G",)),
    ("get_bond_exchcity", ("get_bond_exchcity",), ("G",)),
    ("get_bond_is_municipalbond", ("get_bond_is_municipalbond",), ("G",)),
    ("get_bond_market", ("get_bond_market",), ("G",)),
    ("get_cb_info", ("get_cb_info",), ("X",)),
)

REQUIRED_APIS = (
    "passorder",
    "cancel",
    "get_trade_detail_data",
    "set_account",
    "subscribe_quote",
    "unsubscribe_quote",
    "get_full_tick",
    "get_instrument_detail",
)

_KNOWN_CANONICALS = frozenset(spec[0] for spec in _API_SPECS)


def _is_api_callable(val):
    return val is not None and callable(val) and not isinstance(val, type)


def _safe_attr(obj, name):
    if obj is None:
        return None
    try:
        return getattr(obj, name, None)
    except Exception:
        return None


class ResolvedApi(object):
    __slots__ = ("canonical", "name", "layer", "fn")

    def __init__(self, canonical, name, layer, fn):
        self.canonical = canonical
        self.name = name
        self.layer = layer
        self.fn = fn


class ApiResolver(object):
    """Resolves big-QMT APIs across G / C / CTX / X layers at construction time without calling any function."""

    def __init__(self, context_info, global_ns=None, x_module=None, x_enabled=False):
        self._resolved = {}
        g_dict = global_ns if isinstance(global_ns, dict) else {}
        inner_ctx = _safe_attr(context_info, "context") if context_info is not None else None
        x_obj = x_module if (x_enabled and x_module is not None) else None

        for canonical, aliases, layers in _API_SPECS:
            hits = []
            for layer in layers:
                hit = self._lookup_layer(layer, canonical, aliases, g_dict, context_info, inner_ctx, x_obj)
                if hit is not None:
                    hits.append(hit)
            self._resolved[canonical] = tuple(hits)

    @staticmethod
    def _lookup_layer(layer, canonical, aliases, g_dict, context_info, inner_ctx, x_obj):
        for alias in aliases:
            val = None
            if layer == LAYER_G:
                cand = g_dict.get(alias)
                if _is_api_callable(cand):
                    val = cand
                else:
                    cand2 = _safe_attr(builtins, alias)
                    if _is_api_callable(cand2):
                        val = cand2
            elif layer == LAYER_C:
                cand = _safe_attr(context_info, alias)
                if _is_api_callable(cand):
                    val = cand
            elif layer == LAYER_CTX:
                cand = _safe_attr(inner_ctx, alias)
                if _is_api_callable(cand):
                    val = cand
            elif layer == LAYER_X:
                if x_obj is not None:
                    cand = _safe_attr(x_obj, alias)
                    if _is_api_callable(cand):
                        val = cand
            if val is not None:
                return ResolvedApi(canonical, alias, layer, val)
        return None

    def all(self, canonical):
        if canonical not in _KNOWN_CANONICALS:
            raise ValueError("unregistered canonical QMT API: %r" % (canonical,))
        return list(self._resolved[canonical])

    def get(self, canonical, layer=None):
        apis = self.all(canonical)
        if layer is not None:
            for a in apis:
                if a.layer == layer:
                    return a
            return None
        return apis[0] if apis else None

    def has(self, canonical):
        return bool(self.all(canonical))

    def require(self, canonical, layer=None):
        api = self.get(canonical, layer=layer)
        if api is None:
            raise RpcError(
                E_QMT_API_UNAVAILABLE,
                "QMT API unavailable: %s" % canonical,
                {"api": canonical},
            )
        return api

    def caps(self):
        return sorted(c for c, apis in self._resolved.items() if apis)

    def missing_required(self):
        return [c for c in REQUIRED_APIS if not self._resolved.get(c)]

    def layers(self):
        out = {}
        for c, apis in self._resolved.items():
            if apis:
                out[c] = "%s:%s" % (apis[0].layer, apis[0].name)
        return out
