# -*- coding: utf-8 -*-
"""High-fidelity pybind11 big-QMT host simulator driving RealQmtBackend (Python 3.6 compatible, §6.1-6.2)."""

import sys
import threading
import time


class PybindFunc(object):
    """Simulates a pybind11 C++ function: rejects kwargs and checks exact positional arity."""

    __slots__ = ("name", "arities", "impl", "calls")

    def __init__(self, name, arities, impl):
        self.name = name
        self.arities = tuple(arities)
        self.impl = impl
        self.calls = []

    def __call__(self, *args, **kwargs):
        if kwargs or len(args) not in self.arities:
            raise TypeError(
                "%s(): incompatible function arguments. The following argument types are supported: arities=%r"
                % (self.name, self.arities)
            )
        self.calls.append((args, threading.get_ident()))
        return self.impl(*args)


class PybindEnum(object):
    """Non-int enum wrapper matching pybind11 enum behavior (implements __int__/__index__/__eq__/__hash__/__repr__)."""

    __slots__ = ("_val", "_name")

    def __init__(self, value, name="ENUM"):
        self._val = int(value)
        self._name = str(name)

    def __int__(self):
        return self._val

    def __index__(self):
        return self._val

    def __eq__(self, other):
        if isinstance(other, PybindEnum):
            return self._val == other._val
        if type(other) is int:
            return self._val == other
        return False

    def __hash__(self):
        return hash(self._val)

    def __repr__(self):
        return "<%s: %d>" % (self._name, self._val)


class PoisonAttr(object):
    """Marker value whose attribute access raises UnicodeDecodeError (simulates corrupt GBK string)."""

    __slots__ = ("msg",)

    def __init__(self, msg="invalid GBK byte sequence"):
        self.msg = msg


def _make_field_prop(field_name):
    def _getter(self):
        data = object.__getattribute__(self, "_qgw_fields")
        val = data.get(field_name)
        if isinstance(val, PoisonAttr):
            raise UnicodeDecodeError("gbk", b"\xff\xfe", 0, 1, val.msg)
        return val

    return property(_getter)


def make_pybind_class(type_name, fields):
    """Create a read-only slotted class with no __dict__ (vars() -> TypeError, setattr -> AttributeError)."""
    is_dict = isinstance(fields, dict)
    field_names = tuple(fields.keys()) if is_dict else tuple(fields)
    defaults = dict(fields) if is_dict else {}

    def _init(self, data=None):
        vals = dict(defaults)
        if isinstance(data, dict):
            vals.update(data)
        object.__setattr__(self, "_qgw_fields", vals)

    def _setattr(self, name, value):
        raise AttributeError("%r object attribute %r is read-only" % (type(self).__name__, name))

    def _delattr(self, name):
        raise AttributeError("%r object attribute %r is read-only" % (type(self).__name__, name))

    ns = {
        "__slots__": ("_qgw_fields",),
        "__init__": _init,
        "__setattr__": _setattr,
        "__delattr__": _delattr,
    }
    for fname in field_names:
        ns[fname] = _make_field_prop(fname)
    return type(str(type_name), (object,), ns)


def make_context_class(c_funcs, ctx_obj, backtest):
    """Create a read-only __slots__=() ContextInfo class; C funcs are non-descriptor PybindFunc attrs (§6.1)."""
    ns = {
        "__slots__": (),
        "do_back_test": property(lambda self: backtest),
        "context": property(lambda self: ctx_obj),
    }
    for name, fn in c_funcs.items():
        # Plain functions (e.g. get_market_data_ex) must not bind as methods; PybindFunc is already non-descriptor.
        ns[name] = fn if isinstance(fn, PybindFunc) else staticmethod(fn)
    return type("MockContextInfo", (object,), ns)


def _make_inner_context(ctx_funcs):
    ns = {"__slots__": ()}
    for name, fn in ctx_funcs.items():
        ns[name] = fn if isinstance(fn, PybindFunc) else staticmethod(fn)
    return type("MockInnerContext", (object,), ns)()


class _ExtModule(object):
    """Simulated external market-data extension module (X layer)."""

    def __init__(self, funcs):
        for k, v in funcs.items():
            setattr(self, k, v)


def make_ext_module(engine, *, cb_all_zero=True):
    """Build an X-layer mock module with get_cb_info, get_trading_dates, 0-arg get_sector_list, get_full_tick."""

    def _get_cb_info(sym):
        res = engine.get_cb_info(sym)
        if res is None and cb_all_zero:
            return {"bondConvPrice": 0.0, "stockCode": ""}
        return res

    funcs = {
        "get_cb_info": PybindFunc("get_cb_info", (1,), _get_cb_info),
        "get_trading_dates": PybindFunc(
            "get_trading_dates",
            (4,),
            lambda mkt, start, end, cnt: engine.get_trading_dates(mkt, start, end, cnt),
        ),
        "get_sector_list": PybindFunc("get_sector_list", (0,), lambda: engine.get_sector_list("")),
        "get_full_tick": PybindFunc("get_full_tick", (1,), lambda syms: engine.get_full_tick(syms)),
        "get_etf_info": PybindFunc("get_etf_info", (1,), lambda sym: engine.get_etf_info(sym)),
        "get_stock_list_in_sector": PybindFunc(
            "get_stock_list_in_sector",
            (1,),
            lambda sector: engine.get_sector_stocks(sector),
        ),
        "download_history_data": PybindFunc(
            "download_history_data",
            (4,),
            lambda sym, period, start, end: engine.download_history_data(sym, period, start, end),
        ),
    }
    return _ExtModule(funcs)


_BOND_2ARG_APIS = (
    "get_bond_facevalue",
    "get_bond_issueprice",
    "get_bond_duedate",
    "get_bond_ipodate",
    "get_bond_level",
    "get_bond_type",
    "get_bond_industry",
    "get_bond_payment_frequency",
    "get_bond_cirulation",
    "get_bond_exchcity",
    "get_bond_is_municipalbond",
)


class MockQmtHost(object):
    """Drives RealQmtBackend through pybind-like G/C/CTX functions and delivers callbacks via strategy hooks (§6.2)."""

    HOOKS = {
        "order": "order_callback",
        "deal": "deal_callback",
        "order_error": "orderError_callback",
        "account": "account_callback",
        "position": "position_callback",
    }

    def __init__(
        self,
        engine,
        *,
        backtest=False,
        c_subscribe_arity=4,
        ctx_subscribe_arity=5,
        inject_enum_garbage=True,
        x_module=None,
        full_tick_timetag=False,
    ):
        self._engine = engine
        self._backtest = backtest
        self._c_sub_arity = c_subscribe_arity
        self._ctx_sub_arity = ctx_subscribe_arity
        self._inject_enum_garbage = bool(inject_enum_garbage)
        self.x_module = x_module
        self._full_tick_timetag = bool(full_tick_timetag)

        self._ns = None
        self._log_lock = threading.Lock()
        self._calls = []
        self.undelivered = {}
        self._resident_done = None
        self._resident_err = None

        c_funcs = self._build_c_funcs()
        ctx_funcs = self._build_ctx_funcs()
        inner_ctx = _make_inner_context(ctx_funcs)
        ctx_cls = make_context_class(c_funcs, inner_ctx, backtest)
        self.context_info = ctx_cls()

    def _record(self, layer, name, args):
        summary = tuple(repr(a)[:48] for a in args)
        with self._log_lock:
            self._calls.append((layer, name, summary, threading.get_ident()))

    def call_log(self):
        with self._log_lock:
            return list(self._calls)

    def _wrap(self, layer, name, arities, fn):
        def _impl(*args):
            self._record(layer, name, args)
            return fn(*args)

        return PybindFunc(name, arities, _impl)

    def _make_sub_impl(self, arity):
        if arity == 4:
            return lambda sym, period, div_type, cb: self._engine.subscribe_quote(sym, period, cb)
        return lambda sym, period, div_type, res_type, cb: self._engine.subscribe_quote(sym, period, cb)

    def _get_full_tick_impl(self, symbols):
        raw = self._engine.get_full_tick(symbols)
        if not self._full_tick_timetag:
            return raw
        out = {}
        for sym, td in raw.items():
            ntd = dict(td)
            ntd.pop("time", None)
            ntd["timetag"] = "20261202 09:30:05.500"
            out[sym] = ntd
        return out

    def _get_divid_impl(self, *args):
        if len(args) == 2:
            return {}
        return self._engine.get_divid_factors(args[0])

    def _build_c_funcs(self):
        funcs = {}
        funcs["set_account"] = self._wrap("C", "set_account", (1,), lambda acc: self._engine.set_account(acc))
        funcs["run_time"] = self._wrap(
            "C",
            "run_time",
            (3,),
            lambda name, period, _start: self._engine.register_timer(name, period),
        )
        if self._c_sub_arity is not None:
            funcs["subscribe_quote"] = self._wrap(
                "C",
                "subscribe_quote",
                (self._c_sub_arity,),
                self._make_sub_impl(self._c_sub_arity),
            )
        funcs["unsubscribe_quote"] = self._wrap(
            "C",
            "unsubscribe_quote",
            (1,),
            lambda seq: self._engine.unsubscribe_quote(int(seq)),
        )
        funcs["subscribe_whole_quote"] = self._wrap(
            "C",
            "subscribe_whole_quote",
            (2,),
            lambda codes, cb: self._engine.subscribe_whole_quote(codes, cb),
        )
        funcs["get_full_tick"] = self._wrap("C", "get_full_tick", (1,), self._get_full_tick_impl)
        funcs["get_instrumentdetail"] = self._wrap(
            "C",
            "get_instrumentdetail",
            (1,),
            lambda sym: self._engine.get_instrument_detail(sym),
        )
        funcs["get_divid_factors"] = self._wrap("C", "get_divid_factors", (1, 2), self._get_divid_impl)

        def _get_market_data_ex(
            fields,
            symbols,
            period="1d",
            start_time="",
            end_time="",
            count=-1,
            dividend_type="none",
            fill_data=True,
        ):
            self._record("C", "get_market_data_ex", (fields, symbols, period))
            return self._engine.get_market_data(
                fields, symbols, period, start_time, end_time, count, dividend_type, fill_data
            )

        funcs["get_market_data_ex"] = _get_market_data_ex
        return funcs

    def _build_ctx_funcs(self):
        funcs = {}
        if self._ctx_sub_arity is not None:
            funcs["subscribe_quote"] = self._wrap(
                "CTX",
                "subscribe_quote",
                (self._ctx_sub_arity,),
                self._make_sub_impl(self._ctx_sub_arity),
            )
        funcs["unsubscribe_quote"] = self._wrap(
            "CTX",
            "unsubscribe_quote",
            (1,),
            lambda seq: self._engine.unsubscribe_quote(int(seq)),
        )
        funcs["subscribe_whole_quote"] = self._wrap(
            "CTX",
            "subscribe_whole_quote",
            (2,),
            lambda codes, cb: self._engine.subscribe_whole_quote(codes, cb),
        )
        funcs["get_full_tick"] = self._wrap("CTX", "get_full_tick", (1,), self._get_full_tick_impl)
        funcs["get_instrumentdetail"] = self._wrap(
            "CTX",
            "get_instrumentdetail",
            (1,),
            lambda sym: self._engine.get_instrument_detail(sym),
        )
        funcs["get_divid_factors"] = self._wrap("CTX", "get_divid_factors", (1, 2), self._get_divid_impl)
        funcs["get_trading_dates"] = self._wrap(
            "CTX",
            "get_trading_dates",
            (5,),
            lambda anchor, start, end, count, _period: self._engine.get_trading_dates(
                anchor.split(".")[-1] if "." in str(anchor) else str(anchor),
                start,
                end,
                count,
            ),
        )
        return funcs

    def _known_accounts(self):
        return set(a["broker_account_id"] for a in self._engine._accounts_cfg)

    def make_globals(self, extra=None):
        g = {}

        def _passorder(op, ot, acc, sym, pr, px, vol, sname, qt, uid, ctx):
            if ctx is not self.context_info:
                return False
            return self._engine.passorder(op, ot, acc, sym, pr, px, vol, sname, qt, uid)

        def _cancel(acc, atype, sysid, ctx):
            if ctx is not self.context_info:
                return False
            if acc not in self._known_accounts():
                return False
            return self._engine.cancel(acc, atype, sysid)

        def _get_trade_detail_data(*args):
            if len(args) == 4 and args[3] is not self.context_info:
                return []
            return self._engine.get_trade_detail_data(args[0], args[1], args[2])

        g["passorder"] = self._wrap("G", "passorder", (11,), _passorder)
        g["cancel"] = self._wrap("G", "cancel", (4,), _cancel)
        g["can_cancel_order"] = self._wrap(
            "G",
            "can_cancel_order",
            (3,),
            lambda acc, atype, sysid: self._engine.can_cancel_order(acc, atype, sysid),
        )
        g["get_trade_detail_data"] = self._wrap("G", "get_trade_detail_data", (3, 4), _get_trade_detail_data)
        if self._engine.has_api("get_unclosed_compacts"):
            # Hosts predating the dedicated API (engine.disable_api) exercise the legacy COMPACT fallback (#11).
            g["get_unclosed_compacts"] = self._wrap(
                "G",
                "get_unclosed_compacts",
                (2,),
                lambda acc, atype: self._engine.get_unclosed_compacts(acc, atype),
            )
        g["get_etf_iopv"] = self._wrap("G", "get_etf_iopv", (1,), lambda sym: self._engine.get_etf_iopv(sym))
        g["get_etf_info"] = self._wrap("G", "get_etf_info", (1,), lambda sym: self._engine.get_etf_info(sym))
        g["get_sector_list"] = self._wrap("G", "get_sector_list", (1,), lambda cat: self._engine.get_sector_list(cat))
        g["get_stock_list_in_sector"] = self._wrap(
            "G",
            "get_stock_list_in_sector",
            (1,),
            lambda sector: self._engine.get_sector_stocks(sector),
        )
        g["download_history_data"] = self._wrap(
            "G",
            "download_history_data",
            (4,),
            lambda sym, period, start, end: self._engine.download_history_data(sym, period, start, end),
        )

        def _make_bond2(canonical_name):
            def _fn(code, mkt):
                sym = code if "." in str(code) else ("%s.%s" % (code, mkt))
                return self._engine.get_bond_field(canonical_name, sym)

            return self._wrap("G", canonical_name, (2,), _fn)

        for bapi in _BOND_2ARG_APIS:
            g[bapi] = _make_bond2(bapi)

        g["get_bond_market"] = self._wrap(
            "G",
            "get_bond_market",
            (1,),
            lambda code: self._engine.get_bond_field("get_bond_market", code),
        )

        g["set_auto_trade_callback"] = self._wrap(
            "G",
            "set_auto_trade_callback",
            (2,),
            lambda ctx, enabled: self._engine.set_auto_trade_callback(bool(enabled)),
        )

        def _make_drain(kind_name, api_name):
            def _drain(lst, ctx):
                items = self._engine.drain_callback_cache(kind_name)
                lst.extend(items)
                return len(items)

            return self._wrap("G", api_name, (2,), _drain)

        g["get_order_callback_cache"] = _make_drain("order", "get_order_callback_cache")
        g["get_deal_callback_cache"] = _make_drain("deal", "get_deal_callback_cache")
        g["get_ordererror_callback_cache"] = _make_drain("ordererror", "get_ordererror_callback_cache")

        first_acc = self._engine._accounts_cfg[0] if self._engine._accounts_cfg else None
        g["strategyRemark"] = ""
        g["account"] = first_acc["broker_account_id"] if first_acc else ""
        g["accountType"] = first_acc["account_type"] if first_acc else ""

        if self._inject_enum_garbage:
            g["48"] = 48
            g["49"] = 49
            g["j"] = 106
            g["w"] = 119

        if extra:
            g.update(extra)
        return g

    def load_strategy(self, ns):
        """Bind strategy namespace and route engine callbacks through strategy hooks on mock-main thread (D-29)."""
        self._ns = ns
        self._engine.set_host_cb_sink(self._on_engine_cb)
        self._engine.start_main_thread()

    def _on_engine_cb(self, kind, args):
        if self._ns is None:
            return
        if kind == "timer":
            fn = self._ns.get(args[0])
            if callable(fn):
                fn(self.context_info)
            return
        hook_name = self.HOOKS.get(kind, "")
        fn = self._ns.get(hook_name)
        if not callable(fn):
            self.undelivered[kind] = self.undelivered.get(kind, 0) + 1
            return
        fn(self.context_info, *args)

    def _run_on_main(self, fn, timeout_s=2.0):
        done = threading.Event()
        err = [None]

        def _task():
            try:
                fn()
            except BaseException as exc:
                err[0] = exc
            finally:
                done.set()

        self._engine._enqueue_main(_task, delay_s=0.0)
        if not done.wait(timeout_s):
            raise TimeoutError("MockQmtHost main-thread call timed out after %.2fs" % timeout_s)
        if err[0] is not None:
            raise err[0]

    def _resident_blocking_config(self):
        """True when the loaded strategy's INLINE_CONFIG makes init() block in the resident pump (Issue #4)."""
        if self._ns is None or self._backtest or self._ns.get("CONFIG_PATH") is not None:
            return False
        cfg = self._ns.get("INLINE_CONFIG")
        if not isinstance(cfg, dict):
            return False
        return cfg.get("dispatch_mode", "resident") == "resident" and bool(cfg.get("resident_blocking", True))

    def run_init(self, timeout_s=2.0, callback_delivery=None):
        if self._ns is None:
            raise RuntimeError("call load_strategy(ns) before run_init()")
        init_fn = self._ns.get("init")
        if not callable(init_fn):
            raise RuntimeError("strategy namespace missing init(ContextInfo)")
        if self._resident_blocking_config():
            self.start_resident(timeout_s=timeout_s, callback_delivery=callback_delivery)
            return
        self._run_on_main(lambda: init_fn(self.context_info), timeout_s=timeout_s)
        reg = getattr(sys, "_qgw_agents", None)
        aid = self._ns.get("_AGENT_ID")
        if isinstance(reg, dict) and aid in reg:
            rt = reg[aid]
            if not getattr(rt, "blocked", False):
                self._engine.attach_runtime(rt)

    def start_resident(self, timeout_s=2.0, callback_delivery=None):
        """Run a blocking resident init(C) on mock-main without waiting for it to return.

        Engine-side work moves to the "mock-broker" thread (big-QMT keeps matching orders while init blocks).
        ``callback_delivery`` defaults to "cache_only" (hooks never fire while init blocks, VERIFY-1).
        """
        init_fn = self._ns.get("init")
        self._engine.enable_resident_broker(callback_delivery or "cache_only")
        done = threading.Event()
        err = [None]

        def _task():
            try:
                init_fn(self.context_info)
            except BaseException as exc:
                err[0] = exc
            finally:
                done.set()

        self._resident_done = done
        self._resident_err = err
        self._engine._enqueue_main(_task, delay_s=0.0)
        cfg = self._ns.get("INLINE_CONFIG") or {}
        aid = cfg.get("agent_id")
        deadline = time.time() + float(timeout_s)
        rt = None
        while rt is None:
            reg = getattr(sys, "_qgw_agents", None)
            cand = reg.get(aid) if isinstance(reg, dict) else None
            if (
                cand is not None
                and self._ns.get("_AGENT_ID") == aid
                and cand is self._ns.get("_RT")
                and getattr(getattr(cand, "pump", None), "running", False)
            ):
                rt = cand
                break
            if done.is_set():
                if err[0] is not None:
                    raise err[0]
                raise RuntimeError("resident init() returned before the pump started")
            if time.time() >= deadline:
                raise TimeoutError("resident init() pump did not start within %.2fs" % timeout_s)
            done.wait(0.005)
        self._engine.attach_runtime(rt)
        return rt

    def resident_init_running(self):
        return self._resident_done is not None and not self._resident_done.is_set()

    def run_stop(self, timeout_s=2.0):
        if self._ns is None:
            return
        stop_fn = self._ns.get("stop")
        done = self._resident_done
        if done is not None and not done.is_set():
            # init() blocks mock-main: big-QMT invokes stop() from another (UI) thread; wait for init to return.
            if callable(stop_fn):
                stop_fn(self.context_info)
            if not done.wait(timeout_s):
                raise TimeoutError("resident init() did not return within %.2fs after stop()" % timeout_s)
            self._resident_done = None
            err = self._resident_err[0] if self._resident_err else None
            if err is not None:
                raise err
            return
        if callable(stop_fn):
            self._run_on_main(lambda: stop_fn(self.context_info), timeout_s=timeout_s)
