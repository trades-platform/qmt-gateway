# -*- coding: utf-8 -*-
"""QmtBackend abstract interface and RealQmtBackend adapter (Python 3.6 compatible, §2.2, §2.5, §5.11)."""

import math
import logging
import threading

from qmt_agent.constants import E_QMT_API_UNAVAILABLE, E_QMT_EXCEPTION
from qmt_agent.methods import DEBTS_SRC_LEGACY, DEBTS_SRC_UNCLOSED, RpcError
from qmt_agent.normalize import _DBL_SENTINEL_ABS, _clean_int, _unwrap_scalar
from qmt_agent.resolver import LAYER_G, LAYER_X

log = logging.getLogger("qmt_agent.backend")

_SIG_MARKERS = (
    "incompatible function arguments",
    "positional argument",
    "takes ",
    "required argument",
    "keyword argument",
)

_MARKET_ANCHOR = {
    "SH": "000001.SH",
    "SZ": "399001.SZ",
}

_CB_CACHE_API = {
    "order": "get_order_callback_cache",
    "deal": "get_deal_callback_cache",
    "ordererror": "get_ordererror_callback_cache",
}


def _is_sig_mismatch(exc):
    return isinstance(exc, TypeError) and any(m in str(exc) for m in _SIG_MARKERS)


def _valid_bond_value(v):
    """Form-discovery ``accept`` for get_bond_*: reject None/bool, non-positive/sentinel numbers, blank strings."""
    if isinstance(v, (list, tuple, dict, set)):
        return len(v) > 0
    v = _unwrap_scalar(v)
    if v is None or type(v) is bool:
        return False
    if isinstance(v, (bytes, bytearray)):
        return bool(bytes(v).decode("gbk", errors="replace").strip())
    if isinstance(v, str):
        return bool(v.strip())
    if isinstance(v, (int, float)) or (hasattr(v, "__float__") and not hasattr(v, "__index__")):
        try:
            f = float(v)
        except (OverflowError, TypeError, ValueError):
            return False
        return math.isfinite(f) and 0.0 < f < _DBL_SENTINEL_ABS
    return True


class QmtBackend(object):
    """Abstract QMT host API backend (implemented by RealQmtBackend)."""

    # ---- Trading ----

    def set_account(self, broker_account_id):
        raise NotImplementedError

    def passorder(
        self,
        op_type,
        order_type,
        broker_account_id,
        symbol,
        pr_type,
        price,
        volume,
        strategy_name,
        quick_trade,
        user_order_id,
    ):
        raise NotImplementedError

    # Backend-level order (account, type, sysid); RealQmtBackend reorders to the host's (sysid, account, type[, C]).
    def cancel(self, broker_account_id, account_type, order_sys_id):
        raise NotImplementedError

    def can_cancel_order(self, broker_account_id, account_type, order_sys_id):
        raise NotImplementedError

    def get_trade_detail_data(self, broker_account_id, account_type, data_type):
        raise NotImplementedError

    def get_credit_debts(self, broker_account_id, account_type="CREDIT"):
        raise NotImplementedError

    def credit_debts_source(self):
        """Host source get_credit_debts() reads: methods.DEBTS_SRC_UNCLOSED | DEBTS_SRC_LEGACY | None (unknown)."""
        return None

    # ---- Market Data ----

    def subscribe_quote(self, symbol, period, callback):
        raise NotImplementedError

    def subscribe_whole_quote(self, codes, callback):
        raise NotImplementedError

    def unsubscribe_quote(self, sub_id):
        raise NotImplementedError

    def unsubscribe_seq(self, seq, layer):
        raise NotImplementedError

    def seq_layer(self, seq):
        raise NotImplementedError

    def context_ref(self):
        raise NotImplementedError

    def get_full_tick(self, symbols):
        raise NotImplementedError

    def get_instrument_detail(self, symbol):
        raise NotImplementedError

    def get_market_data(
        self,
        fields,
        symbols,
        period,
        start_time,
        end_time,
        count,
        dividend_type,
        fill_data,
    ):
        raise NotImplementedError

    def register_timer(self, func_name, period):
        raise NotImplementedError

    # ---- Reference Data ----

    def has_api(self, canonical):
        raise NotImplementedError

    def get_etf_iopv(self, symbol):
        raise NotImplementedError

    def get_etf_info(self, symbol):
        raise NotImplementedError

    def get_sector_list(self, category):
        raise NotImplementedError

    def get_sector_stocks(self, sector):
        raise NotImplementedError

    def get_divid_factors(self, symbol):
        raise NotImplementedError

    def get_trading_dates(self, market, start, end, count):
        raise NotImplementedError

    def get_bond_field(self, canonical, symbol):
        raise NotImplementedError

    def get_cb_info(self, symbol):
        raise NotImplementedError

    def download_history_data(self, symbol, period, start, end):
        raise NotImplementedError

    # ---- Hybrid Callback Cache ----

    def register_callback(self, arg):
        raise NotImplementedError

    def schedule_timer(self, cb, start_dt, interval_td, name):
        raise NotImplementedError

    def cancel_timer(self, key):
        raise NotImplementedError

    def is_last_bar(self):
        raise NotImplementedError

    def set_auto_trade_callback(self, enabled):
        raise NotImplementedError

    def drain_callback_cache(self, kind):
        raise NotImplementedError

    def capabilities(self):
        raise NotImplementedError

    def api_layers(self):
        return {}

    # ---- Issue #30: frame-local host context ----

    def bind_call_context(self, ctx):
        """Scope ``ctx`` for G-layer stack lookups during one scheduler tick; returns the previous value."""
        return None

    def call_context_misses(self):
        """(count, last canonical) of G-layer ``request_id`` failures while a call context was bound."""
        return 0, None


class RealQmtBackend(QmtBackend):
    """Concrete big-QMT backend routing all host invocations through ApiResolver and positional _invoke()."""

    def __init__(self, context_info, resolver, g_ns=None, cfg=None):
        self._C = context_info
        self._resolver = resolver
        self._g_ns = g_ns if isinstance(g_ns, dict) else {}
        self._cfg = cfg
        self._lock = threading.Lock()
        self._form_cache = {}
        self._seq_layer = {}
        self._bond2_idx = None
        self._call_ctx = None
        self._ctx_misses = 0
        self._ctx_miss_api = None

    def bind_call_context(self, ctx):
        prev, self._call_ctx = self._call_ctx, ctx
        return prev

    def call_context_misses(self):
        return self._ctx_misses, self._ctx_miss_api

    def _note_ctx_miss(self, canonical, api, exc):
        if self._call_ctx is not None and api.layer == LAYER_G and "request_id" in str(exc):
            self._ctx_misses += 1
            self._ctx_miss_api = canonical

    def _invoke(self, canonical, forms, layer=None, accept=None):
        """Sole host call gateway (D-05, T-STA-08): positional-only api.fn(*args) with cached form dispatch.

        Issue #30: big-QMT G-layer trade calls find ContextInfo among the direct locals of the calling Python
        frames. During a timer/run_time tick the owner binds it here, in the same frame as both host calls.
        """
        if self._call_ctx is not None:
            ContextInfo = self._call_ctx  # noqa: F841  read by the host's frame walk, not by Python
        apis = self._resolver.all(canonical)
        if layer is not None:
            apis = [a for a in apis if a.layer == layer]
        if not apis:
            raise RpcError(
                E_QMT_API_UNAVAILABLE,
                "QMT API unavailable: %s" % canonical,
                {"api": canonical, "layer": layer},
            )
        ckey = (canonical, layer)
        with self._lock:
            hit = self._form_cache.get(ckey)
        if hit is not None:
            for api in apis:
                if api.layer == hit[0]:
                    fl = forms(api.layer) if callable(forms) else forms
                    if hit[1] < len(fl):
                        try:
                            r = api.fn(*fl[hit[1]])
                        except AttributeError as exc:
                            self._note_ctx_miss(canonical, api, exc)
                            raise
                        return r, api, hit[1]
        tried = []
        last_sig = None
        fallback = None
        for api in apis:
            fl = forms(api.layer) if callable(forms) else forms
            for idx, args in enumerate(fl):
                try:
                    r = api.fn(*args)
                except TypeError as exc:
                    if not _is_sig_mismatch(exc):
                        raise
                    tried.append([api.layer, len(args)])
                    last_sig = str(exc)[:300]
                    continue
                except AttributeError as exc:
                    self._note_ctx_miss(canonical, api, exc)
                    raise
                if accept is not None and not accept(r):
                    tried.append([api.layer, len(args)])
                    if fallback is None:
                        fallback = (r, api, idx)
                    continue
                with self._lock:
                    self._form_cache[ckey] = (api.layer, idx)
                return r, api, idx
        if fallback is not None:
            return fallback
        raise RpcError(
            E_QMT_EXCEPTION,
            "no matching signature for %s: %s" % (canonical, last_sig),
            {"api": canonical, "tried": tried, "last_error": last_sig},
        )

    def _track_seq(self, raw_seq, layer):
        seq = _clean_int(raw_seq)
        if seq is None or seq < 0:
            raise RpcError(E_QMT_EXCEPTION, "invalid subscribe seq", {"raw": repr(raw_seq)[:80]})
        with self._lock:
            self._seq_layer[seq] = layer
        return seq

    # ---- Trading ----

    def set_account(self, broker_account_id):
        self._invoke("set_account", ((broker_account_id,),))

    def passorder(
        self,
        op_type,
        order_type,
        broker_account_id,
        symbol,
        pr_type,
        price,
        volume,
        strategy_name,
        quick_trade,
        user_order_id,
    ):
        sync_rem = (
            self._cfg is not None
            and self._cfg.sync_strategy_remark
            and "strategyRemark" in self._g_ns
        )
        prev = self._g_ns["strategyRemark"] if sync_rem else None
        if sync_rem:
            self._g_ns["strategyRemark"] = user_order_id
        try:
            r, _, _ = self._invoke(
                "passorder",
                ((
                    op_type,
                    order_type,
                    broker_account_id,
                    symbol,
                    pr_type,
                    price,
                    volume,
                    strategy_name,
                    quick_trade,
                    user_order_id,
                    self._C,
                ),),
            )
            return r
        finally:
            if sync_rem:
                self._g_ns["strategyRemark"] = prev

    # Host positional order is (order_sys_id, account, account_type[, C]) (Issue #4 E3/E4, real big-QMT); all three
    # are str, so a wrong order never raises TypeError and cancel() still returns True for an unknown sysid.
    def cancel(self, broker_account_id, account_type, order_sys_id):
        r, _, _ = self._invoke("cancel", ((order_sys_id, broker_account_id, account_type, self._C),))
        return bool(r)

    def can_cancel_order(self, broker_account_id, account_type, order_sys_id):
        r, _, _ = self._invoke("can_cancel_order", ((order_sys_id, broker_account_id, account_type),))
        return bool(r)

    def get_trade_detail_data(self, broker_account_id, account_type, data_type):
        # V-02 (#6): official 4th positional is ``strategyName: str``; real Big-QMT rejects ``C`` there (TypeError).
        r, _, _ = self._invoke(
            "get_trade_detail_data",
            (
                (broker_account_id, account_type, data_type),
                (broker_account_id, account_type, data_type, self._C),
            ),
        )
        return list(r) if r else []

    def get_credit_debts(self, broker_account_id, account_type="CREDIT"):
        """Raw unclosed credit compacts (#11): get_trade_detail_data has no "COMPACT" datatype (real terminals return
        []), so the official 2-arg get_unclosed_compacts(acc, type) is the only source when the host has it; the
        legacy credit_compact_kind query only serves hosts without it. Host errors propagate (no silent fallback)."""
        if self.credit_debts_source() == DEBTS_SRC_UNCLOSED:
            r, _, _ = self._invoke("get_unclosed_compacts", ((broker_account_id, account_type),))
            # A buggy host returning a scalar/str/dict must not raise or yield dict keys as compact rows
            if r is None or isinstance(r, (bool, int, float, str, bytes, bytearray, dict)):
                return []
            return list(r)
        kind = self._cfg.credit_compact_kind if self._cfg is not None else "COMPACT"
        return self.get_trade_detail_data(broker_account_id, account_type, kind)

    def credit_debts_source(self):
        return DEBTS_SRC_UNCLOSED if self._resolver.has("get_unclosed_compacts") else DEBTS_SRC_LEGACY

    # ---- Market Data ----

    def subscribe_quote(self, symbol, period, callback):
        r, api, _ = self._invoke(
            "subscribe_quote",
            (
                (symbol, period, "none", "dict", callback),
                (symbol, period, "none", callback),
            ),
        )
        return self._track_seq(r, api.layer)

    def subscribe_whole_quote(self, codes, callback):
        r, api, _ = self._invoke("subscribe_whole_quote", ((list(codes), callback),))
        return self._track_seq(r, api.layer)

    def unsubscribe_quote(self, sub_id):
        with self._lock:
            layer = self._seq_layer.pop(sub_id, None)
        return self.unsubscribe_seq(sub_id, layer)

    def unsubscribe_seq(self, seq, layer):
        target_layer = layer
        if target_layer is not None and self._resolver.get("unsubscribe_quote", layer=target_layer) is None:
            target_layer = None
        r, _, _ = self._invoke("unsubscribe_quote", ((int(seq),),), layer=target_layer)
        return bool(r)

    def seq_layer(self, seq):
        with self._lock:
            return self._seq_layer.get(seq)

    def context_ref(self):
        return self._C

    def get_full_tick(self, symbols):
        r, _, _ = self._invoke("get_full_tick", ((list(symbols),),))
        return r if isinstance(r, dict) else {}

    def get_instrument_detail(self, symbol):
        r, _, _ = self._invoke("get_instrument_detail", ((symbol,),))
        return r

    def get_market_data(
        self,
        fields,
        symbols,
        period,
        start_time,
        end_time,
        count,
        dividend_type,
        fill_data,
    ):
        api = self._resolver.get("get_market_data_ex")
        if api is not None:
            return api.fn(
                fields,
                symbols,
                period=period,
                start_time=start_time,
                end_time=end_time,
                count=count,
                dividend_type=dividend_type,
                fill_data=fill_data,
            )
        api = self._resolver.get("get_market_data")
        if api is None:
            raise RpcError(
                E_QMT_API_UNAVAILABLE,
                "QMT API unavailable: get_market_data",
                {"api": "get_market_data"},
            )
        return api.fn(
            fields,
            stock_code=symbols,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            fill_data=fill_data,
        )

    def register_timer(self, func_name, period):
        self._invoke("run_time", ((func_name, period, "2020-01-01 09:00:00"),))

    # ---- Reference Data ----

    def has_api(self, canonical):
        return self._resolver.has(canonical)

    def get_etf_iopv(self, symbol):
        r, _, _ = self._invoke("get_etf_iopv", ((symbol,),))
        return r

    def get_etf_info(self, symbol):
        r, _, _ = self._invoke("get_etf_info", ((symbol,),))
        return r

    def get_sector_list(self, category):
        r, _, _ = self._invoke("get_sector_list", ((category,),))
        return r

    def get_sector_stocks(self, sector):
        r, _, _ = self._invoke("get_stock_list_in_sector", ((sector,),))
        return r

    def get_divid_factors(self, symbol):
        r, _, _ = self._invoke("get_divid_factors", ((symbol,),))
        return r

    def get_trading_dates(self, market, start, end, count):
        anchor = _MARKET_ANCHOR.get(market, "000001.SH")

        def _forms(layer):
            if layer == LAYER_X:
                return ((market, start, end, count),)
            return ((anchor, start, end, count, "1d"),)

        r, _, _ = self._invoke("get_trading_dates", _forms)
        return r

    def get_bond_field(self, canonical, symbol):
        inst, mkt = symbol.split(".", 1)
        if canonical == "get_bond_market":
            r, _, _ = self._invoke(canonical, ((symbol,), (inst,)), accept=_valid_bond_value)
            return r
        with self._lock:
            bidx = self._bond2_idx
        if bidx is None:
            # Any get_bond_* with a real value pins the 2-arg form; sentinels never reach _form_cache.
            r, api, idx = self._invoke(canonical, ((inst, mkt), (symbol, mkt)), accept=_valid_bond_value)
            if _valid_bond_value(r):
                with self._lock:
                    self._bond2_idx = idx
                    # Later calls pass the single pinned form, so its cached position is 0.
                    self._form_cache[(canonical, None)] = (api.layer, 0)
            return r
        args = (symbol, mkt) if bidx == 1 else (inst, mkt)
        r, _, _ = self._invoke(canonical, (args,), accept=_valid_bond_value)
        return r

    def get_cb_info(self, symbol):
        r, _, _ = self._invoke("get_cb_info", ((symbol,),))
        return r

    def download_history_data(self, symbol, period, start, end):
        r, _, _ = self._invoke("download_history_data", ((symbol, period, start, end),))
        return r

    # ---- Hybrid Callback Cache ----

    def register_callback(self, arg):
        result, _, _ = self._invoke("register_callback", ((arg,),))
        return result

    def schedule_timer(self, cb, start_dt, interval_td, name):
        forms = (
            (cb, start_dt, -1, interval_td, name),
            (cb, start_dt, -1, interval_td),
            (cb, start_dt.strftime("%Y%m%d%H%M%S"), -1, interval_td, name),
        )
        result, _, _ = self._invoke("schedule_run", forms, layer="C")
        if isinstance(result, int) and not isinstance(result, bool):
            return result
        log.warning("schedule_run returned a non-integer timer id; cleaning up %s", name)
        try:
            self._cancel_timer_by_name(name)
        except Exception:
            log.warning("schedule_run cleanup failed for %s", name, exc_info=True)
        raise RuntimeError("schedule_run did not return an integer timer id")

    def schedule_timer_form(self):
        with self._lock:
            return self._form_cache.get(("schedule_run", "C"), (None, None))

    def _cancel_timer_by_name(self, name):
        result, _, _ = self._invoke("cancel_schedule_run", ((name,),))
        return result

    def cancel_timer(self, key):
        if not isinstance(key, int) or isinstance(key, bool):
            raise TypeError("cancel_timer requires an integer id")
        result, _, _ = self._invoke("cancel_schedule_run", ((key,),))
        return result

    def is_last_bar(self):
        result, _, _ = self._invoke("is_last_bar", ((),))
        return result

    def set_auto_trade_callback(self, enabled):
        forms = ((self._C, bool(enabled)), (bool(enabled),))
        r, _, _ = self._invoke("set_auto_trade_callback", lambda layer: forms if layer == LAYER_G else forms[::-1])
        return r

    def drain_callback_cache(self, kind):
        """Drain one trade callback cache: in-place fill ``fn(list, C)`` or returning ``fn(C)`` host forms."""
        canonical = _CB_CACHE_API[kind]
        lst = []
        r, _, _ = self._invoke(canonical, ((lst, self._C), (self._C,)))
        if lst:
            return lst
        if isinstance(r, (list, tuple)):
            return list(r)
        return lst

    def capabilities(self):
        caps = set(self._resolver.caps())
        caps.update(("whole_quote_release", "sys_logs", "download_jobs"))
        if self._cfg is not None:
            has_cache = all(self._resolver.has(api) for api in _CB_CACHE_API.values())
            if self._cfg.trade_callback_mode in ("hybrid", "cache_poll") and has_cache:
                caps.add("trade_callback_cache")
            caps.add("resident_pump")
            if self._cfg.x_layer_enabled:
                caps.add("x_layer")
        return sorted(caps)

    def api_layers(self):
        return self._resolver.layers()
