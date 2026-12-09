# -*- coding: utf-8 -*-
"""Big-QMT Python 3.6 probe strategy for closing §18 VERIFY items (V-01..V-17).

Paste into big-QMT Strategy Editor. Set ENABLE_ORDER_SMOKE=True only after manual confirmation
on a test/simulation account with a far-away limit price. Enable
ENABLE_LEGACY_ACTIVE_PROBES separately to verify subscriptions or set_account.
"""

import sys
import threading
import time

ENABLE_ORDER_SMOKE = False
ENABLE_LEGACY_ACTIVE_PROBES = False  # opt in to V-01 live subscriptions and VERIFY-16 set_account
ACCOUNTS = []  # e.g. [("8880001", "STOCK"), ("8880002", "CREDIT")]
SMOKE_SYMBOL = "600000.SH"
ETF_SYMBOL = "510300.SH"
BOND_SYMBOL = "113050.SH"
SMOKE_PRICE = 1.00
SMOKE_QTY = 100
SMOKE_TAG = "Q000000001X"
_SMOKE_CANCELLED = False
_ACTIVE_SUBS = []  # [(label, seq, unsub_fn)]
_QUOTE_CB_SEEN = 0
_WHOLE_CB_SEEN = 0
_INIT_END = None
_HANDLEBAR_COUNT = 0
_BEFORE_LAST_BAR = None

API_CANDIDATES = (
    "passorder",
    "cancel",
    "can_cancel_order",
    "get_trade_detail_data",
    "get_unclosed_compacts",
    "get_etf_iopv",
    "get_etf_info",
    "get_sector_list",
    "get_stock_list_in_sector",
    "download_history_data",
    "set_auto_trade_callback",
    "get_order_callback_cache",
    "get_deal_callback_cache",
    "get_ordererror_callback_cache",
)
# Spelling variants normalize.py's debt table must arbitrate (VERIFY-11, #11)
_DEBT_ALIAS_NAMES = (
    "m_strCompactId",
    "m_strCompactID",
    "m_eCompactStatus",
    "m_eCompactRenewalStatus",
    "m_nRetEndDate",
    "m_nRetendDate",
    "m_dRealCompactFare",
    "m_dRealCompactInterest",
    # #21 repaid / rate / renewal fields (existence check for V-21)
    "m_dYearRate",
    "m_dRepaidBalance",
    "m_dRepaidFare",
    "m_dBusinessFare",
    "m_nDeferTimes",
)


def _has_attr(obj, name):
    try:
        getattr(obj, name)
    except AttributeError:
        return False
    except Exception:
        return True  # present but unreadable (e.g. corrupt GBK)
    return True


def _dump_attrs(label, obj):
    names = [n for n in dir(obj) if not n.startswith("__")]
    sample = {}
    for n in names[:60]:
        try:
            v = getattr(obj, n)
            if not callable(v):
                sample[n] = repr(v)[:80]
        except Exception as exc:
            sample[n] = "<ERR:%s>" % type(exc).__name__
    print("[PROBE] %s type=%s attrs=%s" % (label, type(obj).__name__, sample))


def _on_probe_quote(datas):
    global _QUOTE_CB_SEEN
    _QUOTE_CB_SEEN += 1
    if _QUOTE_CB_SEEN <= 5:
        keys = list(datas.keys())[:5] if isinstance(datas, dict) else repr(datas)[:80]
        print("[PROBE_P2B][V-01] subscribe_quote_cb #%d thread_id=%s keys=%r" % (
            _QUOTE_CB_SEEN, threading.get_ident(), keys
        ))
        if isinstance(datas, dict):
            for k, v in list(datas.items())[:1]:
                print("[PROBE_P2B][V-01] quote sample %s=%r" % (k, v))


def _on_probe_whole_quote(datas):
    global _WHOLE_CB_SEEN
    _WHOLE_CB_SEEN += 1
    if _WHOLE_CB_SEEN <= 5:
        keys = list(datas.keys())[:5] if isinstance(datas, dict) else repr(datas)[:80]
        print("[PROBE_P2B][V-01] subscribe_whole_quote_cb #%d thread_id=%s count=%s keys=%r" % (
            _WHOLE_CB_SEEN,
            threading.get_ident(),
            len(datas) if isinstance(datas, dict) else "?",
            keys,
        ))


def _release_probe_subs(ContextInfo=None):
    fallback_unsub = getattr(ContextInfo, "unsubscribe_quote", None) if ContextInfo is not None else None
    while _ACTIVE_SUBS:
        label, sid, unsub = _ACTIVE_SUBS.pop(0)
        fn = unsub if callable(unsub) else fallback_unsub
        if callable(fn):
            try:
                print("[PROBE_P2B][V-01] stop unsub %s(%d) -> %r" % (label, sid, fn(sid)))
            except Exception as uexc:
                print("[PROBE_P2B][V-01] stop unsub %s(%d) err=%r" % (label, sid, uexc))
        else:
            print("[PROBE_P2B][V-01] stop unsub %s(%d) skipped (no unsubscribe_quote)" % (label, sid))


def _probe_v08(ContextInfo, phase):
    for layer, target in (("CTX", getattr(ContextInfo, "context", None)), ("C", ContextInfo)):
        try:
            fn = getattr(target, "get_trading_dates", None)
            if callable(fn):
                res = fn("000001.SH", "20261101", "20261110", -1, "1d")
                print("[PROBE_P2B][V-08] phase=%s %s.get_trading_dates sample=%r" %
                      (phase, layer, (res or [])[:5]))
            else:
                print("[PROBE_P2B][V-08] phase=%s %s.get_trading_dates present=False" % (phase, layer))
        except Exception as exc:
            print("[PROBE_P2B][V-08] phase=%s %s.get_trading_dates err=%r" % (phase, layer, exc))


def _probe_v15(ContextInfo, g):
    names = ("schedule_run", "cancel_schedule_run", "cancel_scheduled_run", "run_time",
             "is_last_bar", "register_callback", "set_auto_trade_callback")
    for label, obj in (("C", ContextInfo), ("CTX", getattr(ContextInfo, "context", None)), ("G", g)):
        for name in names:
            try:
                value = obj.get(name) if label == "G" else getattr(obj, name, None)
                doc = (getattr(value, "__doc__", None) or "")[:200]
                print("[PROBE_P2B][V-15] %s.%s present=%s doc=%r" % (label, name, value is not None, doc))
            except Exception as exc:
                print("[PROBE_P2B][V-15] %s.%s err=%s" % (label, name, type(exc).__name__))


def _probe_p2b(ContextInfo, g):
    """Read-only Phase 2B verification probe covering V-01..V-17 (no orders, no cancels, no downloads)."""
    print("[PROBE_P2B] === BEGIN READ-ONLY PROBE ===")
    inner = getattr(ContextInfo, "context", None)

    # V-10: do_back_test type & value
    try:
        dbt = getattr(ContextInfo, "do_back_test", "<MISSING>")
        print("[PROBE_P2B][V-10] do_back_test=%r type=%s" % (dbt, type(dbt).__name__))
    except Exception as exc:
        print("[PROBE_P2B][V-10] do_back_test err=%r" % (exc,))

    # V-01: subscribe_quote & subscribe_whole_quote arity/keys/thread (kept alive until stop())
    c_unsub = getattr(ContextInfo, "unsubscribe_quote", None)
    for layer_name, target in (("C", ContextInfo), ("CTX", inner)):
        if target is None:
            print("[PROBE_P2B][V-01] %s is None" % layer_name)
            continue
        fn = getattr(target, "subscribe_quote", None)
        unsub = getattr(target, "unsubscribe_quote", None)
        if not callable(unsub) and callable(c_unsub):
            unsub = c_unsub
        print(
            "[PROBE_P2B][V-01] %s subscribe_quote=%r unsubscribe_quote=%r"
            % (layer_name, fn is not None, callable(unsub))
        )
        if callable(fn) and ENABLE_LEGACY_ACTIVE_PROBES:
            for arity, args in (
                (5, (SMOKE_SYMBOL, "tick", "none", "dict", _on_probe_quote)),
                (4, (SMOKE_SYMBOL, "tick", "none", _on_probe_quote)),
            ):
                try:
                    sid = fn(*args)
                    print("[PROBE_P2B][V-01] %s subscribe_quote arity=%d -> seq=%r" % (layer_name, arity, sid))
                    if isinstance(sid, int) and sid >= 0:
                        _ACTIVE_SUBS.append((layer_name + ":single", sid, unsub))
                    break
                except Exception as exc:
                    print("[PROBE_P2B][V-01] %s subscribe_quote arity=%d err=%r" % (layer_name, arity, exc))

        wfn = getattr(target, "subscribe_whole_quote", None)
        if callable(wfn) and ENABLE_LEGACY_ACTIVE_PROBES:
            try:
                wsid = wfn(["SH"], _on_probe_whole_quote)
                print("[PROBE_P2B][V-01] %s subscribe_whole_quote(['SH']) -> seq=%r" % (layer_name, wsid))
                if isinstance(wsid, int) and wsid >= 0:
                    _ACTIVE_SUBS.append((layer_name + ":whole", wsid, unsub))
            except Exception as wexc:
                print("[PROBE_P2B][V-01] %s subscribe_whole_quote err=%r" % (layer_name, wexc))

    # V-02: get_trade_detail_data 4-arg vs 3-arg and COMPACT rows / EXTCompactStatus
    gtdd = g.get("get_trade_detail_data")
    if callable(gtdd):
        for acc_id, acc_type in ACCOUNTS:
            if acc_type != "CREDIT":
                continue
            for arity, args in ((4, (acc_id, acc_type, "COMPACT", ContextInfo)), (3, (acc_id, acc_type, "COMPACT"))):
                try:
                    rows = gtdd(*args) or []
                    print("[PROBE_P2B][V-02] COMPACT arity=%d count=%d" % (arity, len(rows)))
                    if rows:
                        _dump_attrs("V02_COMPACT_%d" % arity, rows[0])
                except Exception as exc:
                    print("[PROBE_P2B][V-02] COMPACT arity=%d err=%r" % (arity, exc))
    ext_cs = g.get("EXTCompactStatus")
    if ext_cs is not None:
        print("[PROBE_P2B][V-02] EXTCompactStatus members=%s" % [n for n in dir(ext_cs) if not n.startswith("_")][:40])

    # V-02 / VERIFY-11 (#11): "COMPACT" is not a get_trade_detail_data datatype (real terminals return []);
    # credit debts come from the dedicated G-layer get_unclosed_compacts(acc, "CREDIT") -> [CStkUnclosedCompacts]
    guc = g.get("get_unclosed_compacts")
    print("[PROBE_P2B][V-02] get_unclosed_compacts=%s" % callable(guc))
    if callable(guc):
        for acc_id, acc_type in ACCOUNTS:
            if acc_type != "CREDIT":
                continue
            try:
                rows = guc(acc_id, acc_type) or []
                print("[PROBE_P2B][V-02] get_unclosed_compacts arity=2 count=%d" % len(rows))
                if rows:
                    _dump_attrs("V02_UNCLOSED", rows[0])
                    present = [n for n in _DEBT_ALIAS_NAMES if _has_attr(rows[0], n)]
                    types = sorted(set(repr(getattr(r, "m_eCompactType", None)) for r in rows))
                    print("[PROBE_P2B][V-02] unclosed aliases present=%s compact_types=%s" % (present, types))
            except Exception as exc:
                print("[PROBE_P2B][V-02] get_unclosed_compacts arity=2 err=%r" % (exc,))

    # V-03: EBrokerPriceType members
    ebpt = g.get("EBrokerPriceType")
    if ebpt is not None:
        members = {}
        for n in dir(ebpt):
            if not n.startswith("_"):
                try:
                    members[n] = repr(getattr(ebpt, n))[:40]
                except Exception:
                    pass
        print("[PROBE_P2B][V-03] EBrokerPriceType=%s" % members)
    else:
        print("[PROBE_P2B][V-03] EBrokerPriceType not in globals")

    # V-04: get_bond_* forms
    inst, mkt = BOND_SYMBOL.split(".", 1)
    fv_fn = g.get("get_bond_facevalue")
    if callable(fv_fn):
        for args in ((inst, mkt), (BOND_SYMBOL, mkt)):
            try:
                print("[PROBE_P2B][V-04] get_bond_facevalue%r -> %r" % (args, fv_fn(*args)))
            except Exception as exc:
                print("[PROBE_P2B][V-04] get_bond_facevalue%r err=%r" % (args, exc))
    bm_fn = g.get("get_bond_market")
    if callable(bm_fn):
        for args in ((BOND_SYMBOL,), (inst,)):
            try:
                print("[PROBE_P2B][V-04] get_bond_market%r -> %r" % (args, bm_fn(*args)))
            except Exception as exc:
                print("[PROBE_P2B][V-04] get_bond_market%r err=%r" % (args, exc))

    # V-05: trade callback cache presence (read-only check only; do not toggle auto callback)
    cb_apis = (
        "set_auto_trade_callback",
        "get_order_callback_cache",
        "get_deal_callback_cache",
        "get_ordererror_callback_cache",
    )
    for cname in cb_apis:
        print("[PROBE_P2B][V-05] %s present=%s" % (cname, callable(g.get(cname))))

    # V-06: sandbox fileIO & exec/compile/importlib availability
    try:
        import importlib
        import importlib.abc
        import importlib.util

        _has_loader = hasattr(importlib.util, "spec_from_loader") and hasattr(importlib.abc, "MetaPathFinder")
        code = compile("x = 1 + 1", "<probe>", "exec")
        ns_probe = {}
        exec(code, ns_probe)
        print("[PROBE_P2B][V-06] compile/exec/importlib OK x=%r loader=%s" % (ns_probe.get("x"), _has_loader))
    except Exception as exc:
        print("[PROBE_P2B][V-06] compile/exec/importlib err=%r" % (exc,))
    open_bi = __builtins__.get("open") if isinstance(__builtins__, dict) else getattr(__builtins__, "open", None)
    print("[PROBE_P2B][V-06] open_in_builtins=%r" % (open_bi,))

    # V-07: download_history_data presence (read-only; do NOT execute download)
    for dname in ("download_history_data", "down_history_data"):
        print("[PROBE_P2B][V-07] G.%s present=%s" % (dname, callable(g.get(dname))))

    _probe_v08(ContextInfo, "init")

    # V-09: get_etf_iopv & get_etf_info (maxCashRatio / nav / latency)
    iopv_fn = g.get("get_etf_iopv")
    if callable(iopv_fn):
        try:
            print("[PROBE_P2B][V-09] get_etf_iopv(%s)=%r" % (ETF_SYMBOL, iopv_fn(ETF_SYMBOL)))
        except Exception as exc:
            print("[PROBE_P2B][V-09] get_etf_iopv err=%r" % (exc,))
    etf_fn = g.get("get_etf_info")
    if callable(etf_fn):
        try:
            info = etf_fn(ETF_SYMBOL)
            if isinstance(info, dict):
                print("[PROBE_P2B][V-09] get_etf_info keys=%s nav=%r maxCashRatio=%r preTradingDay=%r" % (
                    sorted(info.keys())[:25], info.get("nav"), info.get("maxCashRatio"), info.get("preTradingDay")
                ))
            else:
                print("[PROBE_P2B][V-09] get_etf_info=%r" % (info,))
        except Exception as exc:
            print("[PROBE_P2B][V-09] get_etf_info err=%r" % (exc,))

    # V-11: get_full_tick full keyset
    for layer_name, target in (("C", ContextInfo), ("CTX", inner)):
        ft_fn = getattr(target, "get_full_tick", None) if target is not None else None
        if callable(ft_fn):
            try:
                ticks = ft_fn([SMOKE_SYMBOL])
                sample = ticks.get(SMOKE_SYMBOL) if isinstance(ticks, dict) else None
                keys = sorted(sample.keys()) if isinstance(sample, dict) else repr(sample)[:80]
                print("[PROBE_P2B][V-11] %s.get_full_tick keys=%r" % (layer_name, keys))
            except Exception as exc:
                print("[PROBE_P2B][V-11] %s.get_full_tick err=%r" % (layer_name, exc))

    # V-12 / V-13: X layer & get_cb_info status (only if caller injected X_MODULE in globals)
    x_mod = g.get("X_MODULE")
    print("[PROBE_P2B][V-12] X_MODULE injected=%s" % (x_mod is not None))
    if x_mod is not None:
        cb_fn = getattr(x_mod, "get_cb_info", None)
        if callable(cb_fn):
            try:
                print("[PROBE_P2B][V-13] get_cb_info(%s)=%r" % (BOND_SYMBOL, cb_fn(BOND_SYMBOL)))
            except Exception as exc:
                print("[PROBE_P2B][V-13] get_cb_info err=%r" % (exc,))

    # V-14: can_cancel_order presence (read-only) & run_time presence
    cco_fn = g.get("can_cancel_order")
    print("[PROBE_P2B][V-14] can_cancel_order=%s run_time=%s" % (
        callable(cco_fn), callable(getattr(ContextInfo, "run_time", None))
    ))
    _probe_v15(ContextInfo, g)
    print("[PROBE_P2B] === END READ-ONLY PROBE ===")


def init(ContextInfo):
    global _SMOKE_CANCELLED, _QUOTE_CB_SEEN, _WHOLE_CB_SEEN
    global _INIT_END, _HANDLEBAR_COUNT, _BEFORE_LAST_BAR
    _release_probe_subs(ContextInfo)
    _SMOKE_CANCELLED = False
    _INIT_END = _BEFORE_LAST_BAR = None
    _HANDLEBAR_COUNT = 0
    _QUOTE_CB_SEEN = 0
    _WHOLE_CB_SEEN = 0
    print("[PROBE] init thread_id=%s py=%s" % (threading.get_ident(), sys.version))
    g = globals()
    found = [n for n in API_CANDIDATES if n in g]
    missing = [n for n in API_CANDIDATES if n not in g]
    print("[PROBE] APIs found=%s missing=%s" % (found, missing))

    for acc_id, acc_type in ACCOUNTS if ENABLE_LEGACY_ACTIVE_PROBES else ():
        try:
            ContextInfo.set_account(acc_id)
            print("[PROBE] set_account ok: %s (%s)" % (acc_id, acc_type))
        except Exception as exc:
            print("[PROBE] set_account err %s: %s" % (acc_id, exc))

    for acc_id, acc_type in ACCOUNTS:
        dtypes = (
            ("ACCOUNT", "POSITION", "ORDER", "DEAL", "COMPACT")
            if acc_type == "CREDIT"
            else ("ACCOUNT", "POSITION", "ORDER", "DEAL")
        )
        for dtype in dtypes:
            try:
                fn = g.get("get_trade_detail_data")
                if fn is not None:
                    try:
                        rows = fn(acc_id, acc_type, dtype, ContextInfo) or []
                    except TypeError:
                        rows = fn(acc_id, acc_type, dtype) or []
                    print("[PROBE] query %s/%s/%s count=%d" % (acc_id, acc_type, dtype, len(rows)))
                    if rows:
                        _dump_attrs("%s_%s" % (acc_type, dtype), rows[0])
            except Exception as exc:
                print("[PROBE] query %s/%s/%s err: %s" % (acc_id, acc_type, dtype, exc))

    try:
        detail = ContextInfo.get_instrumentdetail(SMOKE_SYMBOL)
        print("[PROBE] instrumentdetail(%s)=%s" % (SMOKE_SYMBOL, detail))
    except Exception as exc:
        print("[PROBE] instrumentdetail err: %s" % exc)

    _probe_p2b(ContextInfo, g)

    if ENABLE_ORDER_SMOKE and ACCOUNTS:
        acc_id, _acc_type = ACCOUNTS[0]
        fn = g.get("passorder")
        if fn is not None:
            print("[PROBE] submitting smoke order tag=%s (will auto-cancel on sysid)" % SMOKE_TAG)
            fn(23, 1101, acc_id, SMOKE_SYMBOL, 11, SMOKE_PRICE, SMOKE_QTY, "QGW_PROBE", 2, SMOKE_TAG, ContextInfo)

    _INIT_END = time.perf_counter()


def after_init(ContextInfo):
    ms = "%.2f" % ((time.perf_counter() - _INIT_END) * 1000) if _INIT_END is not None else "n/a"
    print("[PROBE_P2B][V-16] thread_id=%s since_init_ms=%s" % (threading.get_ident(), ms))
    _probe_v08(ContextInfo, "after_init")


def handlebar(ContextInfo):
    global _HANDLEBAR_COUNT, _BEFORE_LAST_BAR
    _HANDLEBAR_COUNT += 1
    print("[PROBE] handlebar thread_id=%s" % threading.get_ident())
    n = _HANDLEBAR_COUNT
    if n > 3 and _BEFORE_LAST_BAR is not None:
        return
    start = time.perf_counter()
    try:
        fn = getattr(ContextInfo, "is_last_bar", None)
        if not callable(fn):
            fn = getattr(getattr(ContextInfo, "context", None), "is_last_bar", None)
        if not callable(fn):
            fn = globals().get("is_last_bar")
        value = fn() if callable(fn) else "missing"
    except Exception as exc:
        value = "err:%s" % type(exc).__name__
    cost = (time.perf_counter() - start) * 1000000
    first_true = value is True and _BEFORE_LAST_BAR is None
    if first_true:
        _BEFORE_LAST_BAR = n - 1
    if n <= 3 or first_true:
        before = _BEFORE_LAST_BAR if _BEFORE_LAST_BAR is not None else n
        print("[PROBE_P2B][V-17] call=%d is_last_bar=%r cost_us=%.2f before_true=%d true_seen=%s" %
              (n, value, cost, before, _BEFORE_LAST_BAR is not None))


def account_callback(ContextInfo, accountInfo):
    print("[PROBE] account_cb thread_id=%s" % threading.get_ident())
    _dump_attrs("account_cb", accountInfo)


def order_callback(ContextInfo, orderInfo):
    global _SMOKE_CANCELLED
    print("[PROBE] order_cb thread_id=%s" % threading.get_ident())
    _dump_attrs("order_cb", orderInfo)
    if ENABLE_ORDER_SMOKE and not _SMOKE_CANCELLED and ACCOUNTS:
        rem = str(getattr(orderInfo, "m_strRemark", "") or "").strip()
        sysid = str(getattr(orderInfo, "m_strOrderSysID", "") or "").strip()
        if rem == SMOKE_TAG and sysid and sysid != "0":
            cancel_fn = globals().get("cancel")
            if cancel_fn is not None:
                acc_id, acc_type = ACCOUNTS[0]
                _SMOKE_CANCELLED = True
                try:
                    ok = cancel_fn(sysid, acc_id, acc_type, ContextInfo)
                    print("[PROBE] auto-cancel smoke order sysid=%s ok=%r" % (sysid, ok))
                except Exception as exc:
                    print("[PROBE] auto-cancel smoke order err: %s" % exc)


def deal_callback(ContextInfo, dealInfo):
    print("[PROBE] deal_cb thread_id=%s" % threading.get_ident())
    _dump_attrs("deal_cb", dealInfo)


def position_callback(ContextInfo, positionInfo):
    print("[PROBE] position_cb thread_id=%s" % threading.get_ident())
    _dump_attrs("position_cb", positionInfo)


def orderError_callback(ContextInfo, orderArgs, errMsg):
    print("[PROBE] orderError_cb thread_id=%s errMsg=%r" % (threading.get_ident(), errMsg))
    _dump_attrs("orderError_args", orderArgs)


def stop(ContextInfo):
    print("[PROBE] stop thread_id=%s quote_cbs=%d whole_cbs=%d" % (
        threading.get_ident(), _QUOTE_CB_SEEN, _WHOLE_CB_SEEN
    ))
    _release_probe_subs(ContextInfo)
