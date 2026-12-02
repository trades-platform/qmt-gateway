# -*- coding: utf-8 -*-
"""Big-QMT Python 3.6 probe strategy for closing §18 VERIFY-1..24 items.

Paste into big-QMT Strategy Editor. Set ENABLE_ORDER_SMOKE=True only after manual confirmation
on a test/simulation account with a far-away limit price.
"""

import sys
import threading

ENABLE_ORDER_SMOKE = False
ACCOUNTS = []  # e.g. [("8880001", "STOCK"), ("8880002", "CREDIT")]
SMOKE_SYMBOL = "600000.SH"
SMOKE_PRICE = 1.00
SMOKE_QTY = 100
SMOKE_TAG = "Q000000001X"
_SMOKE_CANCELLED = False

API_CANDIDATES = (
    "passorder",
    "cancel",
    "get_trade_detail_data",
    "get_unclosed_compacts",
    "get_debt_contract",
)


def _dump_attrs(label, obj):
    names = [n for n in dir(obj) if not n.startswith("__")]
    sample = {}
    for n in names[:60]:
        try:
            v = getattr(obj, n)
            if not callable(v):
                sample[n] = repr(v)[:80]
        except Exception:
            pass
    print("[PROBE] %s type=%s attrs=%s" % (label, type(obj).__name__, sample))


def _on_probe_quote(datas):
    print("[PROBE] subscribe_quote_cb thread_id=%s keys=%s" % (threading.get_ident(), list(datas.keys())))
    for k, v in list(datas.items())[:1]:
        print("[PROBE] quote sample %s=%r" % (k, v))


def init(ContextInfo):
    global _SMOKE_CANCELLED
    _SMOKE_CANCELLED = False
    print("[PROBE] init thread_id=%s py=%s" % (threading.get_ident(), sys.version))
    g = globals()
    found = [n for n in API_CANDIDATES if n in g]
    missing = [n for n in API_CANDIDATES if n not in g]
    print("[PROBE] APIs found=%s missing=%s" % (found, missing))

    for acc_id, acc_type in ACCOUNTS:
        try:
            ContextInfo.set_account(acc_id)
            print("[PROBE] set_account ok: %s (%s)" % (acc_id, acc_type))
        except Exception as exc:
            print("[PROBE] set_account err %s: %s" % (acc_id, exc))

    for acc_id, acc_type in ACCOUNTS:
        for dtype in ("ACCOUNT", "POSITION", "ORDER", "DEAL"):
            try:
                fn = g.get("get_trade_detail_data")
                if fn is not None:
                    rows = fn(acc_id, acc_type, dtype) or []
                    print("[PROBE] query %s/%s/%s count=%d" % (acc_id, acc_type, dtype, len(rows)))
                    if rows:
                        _dump_attrs("%s_%s" % (acc_type, dtype), rows[0])
            except Exception as exc:
                print("[PROBE] query %s/%s/%s err: %s" % (acc_id, acc_type, dtype, exc))

        # VERIFY-11: credit debt APIs
        if acc_type == "CREDIT":
            for debt_api in ("get_unclosed_compacts", "get_debt_contract"):
                dfn = g.get(debt_api)
                if dfn is not None:
                    try:
                        drows = dfn(acc_id, ContextInfo) or []
                        print("[PROBE] %s(%s) count=%d" % (debt_api, acc_id, len(drows)))
                        if drows:
                            _dump_attrs(debt_api, drows[0])
                    except Exception as exc:
                        print("[PROBE] %s err: %s" % (debt_api, exc))

    try:
        detail = ContextInfo.get_instrumentdetail(SMOKE_SYMBOL)
        print("[PROBE] instrumentdetail(%s)=%s" % (SMOKE_SYMBOL, detail))
    except Exception as exc:
        print("[PROBE] instrumentdetail err: %s" % exc)

    # VERIFY-13 / VERIFY-24: subscribe_quote callback thread and tick schema
    try:
        sub_fn = getattr(ContextInfo, "subscribe_quote", None)
        if sub_fn is not None:
            sub_id = sub_fn(SMOKE_SYMBOL, "tick", "", _on_probe_quote)
            print("[PROBE] subscribe_quote(%s) sub_id=%r" % (SMOKE_SYMBOL, sub_id))
    except Exception as exc:
        print("[PROBE] subscribe_quote err: %s" % exc)

    try:
        ContextInfo.run_time("probe_timer_cb", "1nSecond", "2020-01-01 09:00:00")
    except Exception as exc:
        print("[PROBE] run_time err: %s" % exc)

    if ENABLE_ORDER_SMOKE and ACCOUNTS:
        acc_id, _acc_type = ACCOUNTS[0]
        fn = g.get("passorder")
        if fn is not None:
            print("[PROBE] submitting smoke order tag=%s (will auto-cancel on sysid)" % SMOKE_TAG)
            fn(23, 1101, acc_id, SMOKE_SYMBOL, 11, SMOKE_PRICE, SMOKE_QTY, "QGW_PROBE", 2, SMOKE_TAG, ContextInfo)


def handlebar(ContextInfo):
    print("[PROBE] handlebar thread_id=%s" % threading.get_ident())


def probe_timer_cb(ContextInfo):
    print("[PROBE] timer thread_id=%s" % threading.get_ident())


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
