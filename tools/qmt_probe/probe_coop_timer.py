# -*- coding: utf-8 -*-
"""Phase 0 cooperative timer probe. Paste this file into a live/simulation QMT strategy.

Run probe_coop_peer.py in another tab first for the cross-strategy cases. Run once
outside and once during market hours; keep SUMMARY, STOP and the next run's PREV.
Only enable the order smoke on a simulation account with a far-away limit price.
"""

import datetime
import errno
import os
import socket
import struct
import sys
import threading
import time

CTL_INTERVAL_MS = 100
INTERVALS_MS = (1, 5, 10, 20)
FIDELITY_S = 30
IDLE_BASELINE_S = 5
OVERRUN_MS = 30
OVERRUN_IV_MS = 5
OVERRUN_S = 5
RECOVERY_S = 3
OVERRUN_MODES = ("busy", "sleep")
CANCEL_OBSERVE_S = 2
EXC_S = 2
REENTRY_S = 5
CONNECT_DEADLINE_S = 1.0
TCP_BLACKHOLE = ("10.255.255.1", 7101)
QUOTE_SYMBOLS = ["600000.SH", "000001.SZ"]
QUOTES_S = 20
WHOLE_QUOTE_CODES = ["SH", "SZ"]
CACHE_S = 10
MANUAL_ORDER_WINDOW_S = 0
GIL_S = 20
RUNTIME_MS_S = 10
RUNTIME_PERIODS = ("5nMilliSecond", "500nMilliSecond")
ZOMBIE_IV_MS = 100
REGISTER_CALLBACK_TEST = True
ENABLE_ORDER_SMOKE = False
SMOKE_SYMBOL = "600000.SH"
SMOKE_PRICE = 1.00
SMOKE_QTY = 100
SMOKE_TAG = "Q000000003C"
FOREIGN_THREAD_CANCEL = False
REENTRY_CANCEL_BOGUS = False
ACCOUNTS = []

_clock = time.perf_counter
_wall = time.time
_cpu = time.process_time
_sleep = time.sleep

_PHASES = ("FORMS", "IDLE", "FIDELITY", "OVERRUN", "CANCEL", "EXCEPTION", "REENTRY",
           "CONNECT", "QUOTES", "CACHE", "GIL", "RUNTIME_MS", "SUMMARY")
_KINDS = ("order", "deal", "account", "position", "orderError", "cancelError")
_CACHES = ("order", "deal", "ordererror")
_APIS = ("schedule_run", "cancel_schedule_run", "cancel_scheduled_run", "run_time",
         "is_last_bar", "register_callback", "set_auto_trade_callback")
_XREF = ("XREF P-01=P0-1,P0-2,P0-3,P0-5 P-02=P0-4,P0-7 P-03=P0-8,P0-9,P0-14 "
         "P-04=P0-13,whole,P0-10 P-05=P0-11,gil_ctrl P-06=P0-6,STOP")
_HOST_CALL = None
_HOST_DEPTH = 0
_GEN = None
_OWNER = object()
_PROBE_PARKED = getattr(sys, "_qgw_probe_coop_parked", None)


def _busy(ms):
    until = _clock() + ms / 1000.0
    while _clock() < until:
        pass


def _p(msg):
    # Structured rows fit in _row. This also protects incidental diagnostics.
    line = "[PROBE_COOP] " + str(msg).replace("\r", " ").replace("\n", " ")
    print(line if len(line) <= 400 else line[:395] + "...+1")


def _row(label, *fields):
    """A list-valued field is rendered as CSV and shortened without losing other keys."""
    parts = [(key, value if isinstance(value, list) else None, str(value))
             for key, value in fields]
    sizes = [len(items) if items is not None else 0 for _, items, _ in parts]
    while True:
        tokens = [label]
        for (key, items, value), size in zip(parts, sizes):
            if items is not None:
                rest = len(items) - size
                value = ",".join(str(item) for item in items[:size])
                if rest:
                    value += "+%d" % rest
                value = value or "-"
            tokens.append("%s=%s" % (key, value) if key else value)
        row = " ".join(tokens)
        if len(row) <= 386 or not any(sizes):
            _p(row)
            return
        index = max(range(len(parts)), key=lambda i: sum(len(str(v)) + 1 for v in (parts[i][1] or [])[:sizes[i]]))
        sizes[index] -= 1


def _pct(values, q):
    if not values:
        return 0.0
    return sorted(values)[min(len(values) - 1, int(len(values) * q))]


def _stats(values, *keys):
    values = list(values)
    stats = {"p50": _pct(values, .50), "p95": _pct(values, .95), "p99": _pct(values, .99),
             "max": max(values or [0]), "n": len(values)}
    return " ".join("%s=%s" % (key, stats[key] if key == "n" else _f(stats[key]))
                    for key in (keys or ("p50", "p95", "p99", "max", "n")))


def _f(value):
    return "%.2f" % value


def _yn(value):
    return "n/a" if value is None else ("yes" if value else "no")


def _ms(start, end=None):
    return ((end if end is not None else _clock()) - start) * 1000.0


def _safe_attr(obj, name, default=None):
    try:
        return getattr(obj, name, default)
    except Exception:
        return default


def _g(name):
    return globals().get(name) or (globals().get("__builtins__", {}).get(name)
                                  if isinstance(globals().get("__builtins__"), dict)
                                  else _safe_attr(globals().get("__builtins__"), name))


def _ctx_layers(C):
    return (("C", C), ("CTX", _safe_attr(C, "context")))


def _layers(C, name):
    return [(label, fn) for label, fn in
            [(layer, _safe_attr(obj, name)) for layer, obj in _ctx_layers(C)] + [("G", _g(name))]
            if callable(fn)]


def _c_attr(C, *names):
    for name in names:
        found = _layers(C, name)
        if found:
            return found[0][1]
    return None


def _mask_account(acc):
    value = str(acc or "")
    return "*" * len(value) if len(value) <= 4 else value[:2] + "*" * (len(value) - 4) + value[-2:]


def _accounts():
    if ACCOUNTS:
        return [(str(a), str(t)) for a, t in ACCOUNTS]
    acc = globals().get("account")
    kind = str(globals().get("accountType") or "").upper()
    return [(str(acc).strip(), "CREDIT" if kind == "3" or "CREDIT" in kind else "STOCK")] if acc else []


def _registry():
    reg = _safe_attr(sys, "_qgw_probe_coop")
    if not isinstance(reg, dict):
        reg = sys._qgw_probe_coop = dict(gen=0, states={}, bus={}, zombie={}, peer_gen=0, peer_states={})
    return reg


def _lookup(C):
    reg = _registry()
    local = reg["states"].get(_GEN)
    if local is not None and local["C"] is C:
        return local
    for gen in sorted(reg["states"], reverse=True):
        st = reg["states"][gen]
        if st["owner"] is _OWNER and st["C"] is C:
            return st
    return local


def _active(st):
    return st is not None and not st["stopped"] and st["gen"] == _registry()["gen"]


def _ret(value):
    if isinstance(value, str):
        return "".join(ch if ch.isalnum() or ch in "_.:-" else "_" for ch in value[:20]) or "empty"
    if value is None or isinstance(value, (bool, int, float)):
        return str(value)[:20]
    return type(value).__name__


def _id(value):
    return type(value) is int and value >= 0


def _err(exc):
    return "err:%s" % type(exc).__name__


def _attempt(fn, *args):
    if not callable(fn):
        return "missing", False
    try:
        value = fn(*args)
        return _ret(value), value is not False and not (type(value) is int and value < 0)
    except Exception as exc:
        return _err(exc), False


def _call_forms(fn, forms):
    if fn is None:
        raise AttributeError("missing API")
    for args in forms[:-1]:
        try:
            return fn(*args)
        except TypeError:
            pass
    return fn(*forms[-1])


def _cancel(C, target, alias=False):
    return _attempt(_c_attr(C, "cancel_scheduled_run") if alias else
                    _c_attr(C, "cancel_schedule_run"), target)


def _timer(st, part, cb, iv, repeat=-1, start="datetime", delay=None, name=None):
    fn = _c_attr(st["C"], "schedule_run")
    if fn is None:
        return {"id": None, "name": None, "error": "missing"}
    name = name or "qgwprobe:%d:%s" % (st["gen"], part)
    when = datetime.datetime.fromtimestamp(_wall() + (iv / 1000.0 if delay is None else delay))
    if start == "str":
        when = when.strftime("%Y%m%d%H%M%S")
    timer = dict(id=None, name=name, error=None, iv_form="timedelta")
    st["timers"].append(timer)
    try:
        try:
            timer["id"] = fn(cb, when, repeat, datetime.timedelta(milliseconds=iv), name)
        except TypeError:
            timer["iv_form"] = "int"
            timer["id"] = fn(cb, when, repeat, iv, name)
    except Exception as exc:
        timer["error"] = _err(exc)
        # A host call can fail after partially registering. Keep the name for cleanup.
    return timer


def _release_timer(st, timer, C=None):
    if not timer or not timer["name"] or timer.get("released"):
        return "n/a", False
    C = st["C"] if C is None else C
    targets = [timer["id"], timer["name"]] if _id(timer["id"]) else [timer["name"]]
    for target in targets:
        for alias in (False, True):
            ret, ok = _cancel(C, target, alias=alias)
            if ok:
                timer["released"] = True
                return ret, ok
    return ret, False


def _runtime(C, name, period):
    fn = _c_attr(C, "run_time")
    return _attempt(fn, name, period, "2020-01-01 09:00:00")


def _unsub(C, sid):
    if not _id(sid):
        return "n/a", False
    return _attempt(_c_attr(C, "unsubscribe_quote"), sid)


def _sub(st, symbols, cb, whole=False):
    C = st["C"]
    fn = _c_attr(C, "subscribe_whole_quote" if whole else "subscribe_quote")
    # An active subscription with no teardown path is not safe even in a probe.
    if not _c_attr(C, "unsubscribe_quote") or fn is None:
        return None
    try:
        if whole:
            sid = fn(symbols, cb)
        else:
            sid = _call_forms(fn, ((symbols, "tick", "none", "dict", cb), (symbols, "tick", "none", cb)))
    except Exception:
        return None
    if _id(sid):
        st["subs"].add(sid)
        return sid
    return None


def _drop_sub(st, sid, C=None):
    ret, ok = _unsub(st["C"] if C is None else C, sid)
    if ok:
        st["subs"].discard(sid)
    return ret, ok


def _host(st, label, fn, *args):
    """Track host calls for synchronous or cross-thread callback reentry."""
    global _HOST_CALL, _HOST_DEPTH
    prev = _HOST_CALL
    _HOST_CALL = label
    _HOST_DEPTH += 1
    start = _clock()
    try:
        return fn(*args)
    finally:
        st["host_ms"].setdefault(label, []).append(_ms(start))
        _HOST_DEPTH -= 1
        _HOST_CALL = prev


def _hook(st, kind):
    if not _active(st):
        if st is not None and st["gen"] != _registry()["gen"]:
            st["old_hooks"] += 1
        return False
    if _HOST_CALL is not None:
        key = (_HOST_CALL, kind)
        st["reentered"][key] = st["reentered"].get(key, 0) + 1
        st["depth"] = max(st["depth"], _HOST_DEPTH + 1)
        if _HOST_CALL == "subscribe_quote" and kind == "quote":
            st["sync_quote"] = True
    return True


def _v08(st, C, where):
    sym = QUOTE_SYMBOLS[0] if QUOTE_SYMBOLS else SMOKE_SYMBOL
    cases = (
        ("trading_dates", ("get_trading_dates",), ((sym, "20261101", "20261110", -1, "1d"),)),
        ("mdex", ("get_market_data_ex",), (([], [sym], "1d", "", "", 20, "none", True),)),
        ("inst", ("get_instrument_detail", "get_instrumentdetail"), ((sym,),)),
    )
    for key, names, forms in cases:
        values = []
        for layer, obj in _ctx_layers(C):
            fn = next((f for f in (_safe_attr(obj, n) for n in names) if callable(f)), None)
            if fn is None:
                continue
            try:
                data = _call_forms(fn, forms)
                val = ("ok" if data else "empty") if key == "inst" else str(len(data) if data is not None else 0)
            except Exception as exc:
                val = _err(exc)
            values.append((layer, val))
        # Keep both observations; prefer the C form for the headline when it worked.
        st["v08"].setdefault(key, {})[where] = next(
            (value for _, value in values if not value.startswith("err:")), values[0][1] if values else "n/a")
        if values:
            _row("V08", ("at", where), ("api", key), ("layers", ["%s:%s" % pair for pair in values]))


def _auto_cb(st, C, where):
    for layer, fn in _layers(C, "set_auto_trade_callback"):
        forms = ((C, True), (True,)) if layer == "G" else ((True,),)
        try:
            ret = _ret(_call_forms(fn, forms))
        except Exception as exc:
            ret = _err(exc)
        st["auto_cb"][layer] = ret
        _row("auto_cb", ("at", where), ("layer", layer), ("ret", ret))


def _configure_callbacks(st, C, where):
    _auto_cb(st, C, where)
    if REGISTER_CALLBACK_TEST:
        fn = _c_attr(C, "register_callback")
        st["register"][where] = _attempt(fn, 0)[0]
        st["register_counts"][where] = sum(st["callbacks"].values())


def _trade_detail(st, C, dtype):
    fn = _c_attr(C, "get_trade_detail_data")
    rows = []
    for acc, kind in st["accounts"]:
        rows.extend(_call_forms(fn, ((acc, kind, dtype, C), (acc, kind, dtype))) or [])
    return rows


def _tick_sample(st, C, quotes=False):
    fn = _c_attr(C, "get_full_tick")
    if fn is None or not QUOTE_SYMBOLS:
        return
    try:
        ticks = fn(list(QUOTE_SYMBOLS))
        for sym in QUOTE_SYMBOLS:
            tick = ticks.get(sym)
            if tick is None:
                continue
            fingerprint = repr(tick)
            prev = st["fingerprints"].get(sym)
            if prev is not None and fingerprint != prev:
                if quotes:
                    st["quote_changes"][sym] = st["quote_changes"].get(sym, 0) + 1
                st["tick_activity"] += 1
            st["fingerprints"][sym] = fingerprint
    except Exception:
        pass


def _event(st, kind, item):
    if not _hook(st, kind):
        return
    st["callbacks"][kind] += 1
    acc = _safe_attr(item, "m_strAccountID") or _safe_attr(item, "accountID")
    if acc:
        st["accounts_seen"].add(_mask_account(acc))
    if kind == "order":
        _order_seen(st, item, "order")


def account_callback(ContextInfo, accountInfo):
    _event(_lookup(ContextInfo), "account", accountInfo)


def order_callback(ContextInfo, orderInfo):
    _event(_lookup(ContextInfo), "order", orderInfo)


def deal_callback(ContextInfo, dealInfo):
    _event(_lookup(ContextInfo), "deal", dealInfo)


def position_callback(ContextInfo, positionInfo):
    _event(_lookup(ContextInfo), "position", positionInfo)


def orderError_callback(ContextInfo, orderArgs, errMsg):
    _event(_lookup(ContextInfo), "orderError", orderArgs)


def cancelError_callback(ContextInfo, cancelArgs, errMsg):
    _event(_lookup(ContextInfo), "cancelError", cancelArgs)


def handlebar(ContextInfo):
    st = _lookup(ContextInfo)
    if not _hook(st, "handlebar"):
        return
    now = _clock()
    if st["hb_count"] == 0:
        st["hb_first"] = now
        st["hb_thread"] = threading.get_ident()
        st["hb_count"] += 1
        _v08(st, ContextInfo, "handlebar")
    else:
        st["hb_count"] += 1
    if st["timer_first"] is None:
        st["startup_burst"] += 1
        st["startup_last"] = now
    fn = _c_attr(ContextInfo, "is_last_bar")
    if fn is not None and not st["summary"]:
        start = _clock()
        try:
            st["hb_true"] += bool(fn())
        except Exception:
            pass
        st["hb_us"].append(_ms(start) * 1000)


def after_init(ContextInfo):
    st = _lookup(ContextInfo)
    if not _hook(st, "after_init") or st["after_first"] is not None:
        return
    st["after_first"], st["after_thread"] = _clock(), threading.get_ident()
    _v08(st, ContextInfo, "after_init")
    _configure_callbacks(st, ContextInfo, "after_init")


def _session(wall):
    t = datetime.datetime.fromtimestamp(wall)
    hm = t.hour * 60 + t.minute
    return "in_market" if t.weekday() < 5 and (570 <= hm <= 690 or 780 <= hm <= 900) else "off_market"


def _new_state(gen, C):
    return dict(
        gen=gen, C=C, owner=_OWNER, started=_clock(), started_wall=_wall(),
        init_thread=threading.get_ident(), init_end=None,
        init_ms=0, session=_session(_wall()), accounts=_accounts(), accounts_seen=set(), stopped=False, stop_at=None,
        timers=[], subs=set(), zombie=None, zombie_sub=None, zombie_fires=0, zombie_quotes=0, old_hooks=0, prev=[],
        summary=False, closing=False, ctl_lock=threading.Lock(), timer_first=None, timer_thread=None,
        after_first=None, after_thread=None, hb_first=None, hb_thread=None, hb_count=0, startup_burst=0,
        startup_last=None, hb_true=0, hb_us=[], phase=-1, phase_state=None, status={}, mode=None,
        layers={name: [layer for layer, _ in _layers(C, name)] for name in _APIS},
        v08={}, auto_cb={}, register={}, register_counts={}, callbacks=dict.fromkeys(_KINDS, 0),
        host_ms={}, reentered={}, depth=0, sync_quote=None, forms=[], idle_pct=0, fidelity=[], overrun=[],
        cancel={}, scope="unknown", steal="unknown", cache_positive=False, caches={}, quote_counts={}, quote_changes={},
        fingerprints={}, tick_activity=0, whole={}, connect={}, exc={}, runtime={}, post_phase_calls=0,
        run_time_available=False, peer_seq=None, lag=[], peer_gaps=[], smoke={}, stop_ops=[],
    )


def _watch_prev(st, old):
    old.setdefault("superseded", (old["zombie_fires"], old["zombie_quotes"], old["old_hooks"]))
    st["prev"].append(dict(old=old, fires=old["zombie_fires"], quotes=old["zombie_quotes"],
                           stop_before=old["stop_at"] is not None and old["stop_at"] <= st["started"]))


def _prev_step(st, force=False):
    elapsed = _clock() - st["started"]
    for prev in st["prev"]:
        old = prev["old"]
        if "alive" not in prev and (elapsed >= 1 or force):
            prev["alive"] = old["zombie_fires"] > prev["fires"] if elapsed >= 1 else None
            prev["baseline"] = old["zombie_fires"]
            prev["cancel_at"] = _clock()
            timer = old["zombie"]
            if timer and _id(timer["id"]):
                prev["cancel"], prev["cancel_ok"] = _cancel(st["C"], timer["id"])
            sid = old["zombie_sub"]
            before = old.get("at_stop", old["superseded"])
            if old["zombie_quotes"] > before[1]:
                prev["released"] = "no"
            elif (prev["stop_before"] and elapsed >= 1 and old["session"] == "in_market"
                  and before[1] > 0):
                prev["released"] = "yes"
            else:
                prev["released"] = "unknown"
            if _id(sid):
                prev["unsub"] = _unsub(st["C"], sid)[0]
        if "baseline" not in prev or "stopped" in prev:
            continue
        observed = _clock() - prev["cancel_at"] >= 1
        if observed or force:
            if old["zombie_fires"] > prev["baseline"]:
                prev["stopped"] = False
            else:
                prev["stopped"] = True if observed and prev["alive"] and prev.get("cancel_ok") else None
            if not force:
                _prev_row("PREV", prev)


def init(ContextInfo):
    global _GEN
    if _safe_attr(ContextInfo, "do_back_test", False):
        _p("refused do_back_test=True")
        return
    reg = _registry()
    gen = reg["gen"] + 1
    st = _new_state(gen, ContextInfo)
    _GEN = reg["gen"] = gen
    for old_gen in sorted(reg["states"])[-7:]:
        _watch_prev(st, reg["states"][old_gen])
    reg["states"][gen] = st
    reg["zombie"][gen] = st
    for mapping in (reg["states"], reg["zombie"]):
        for old_gen in sorted(mapping)[:-8]:
            mapping.pop(old_gen)["prev"].clear()
    _v08(st, ContextInfo, "init")
    _configure_callbacks(st, ContextInfo, "init")

    def ctl(*args):
        _ctl(st)

    def zombie(*args):
        st["zombie_fires"] += 1

    # State exists before registration: some hosts invoke the callback synchronously.
    timer = st["ctl"] = _timer(st, "ctl", ctl, CTL_INTERVAL_MS)
    if _id(timer["id"]):
        st["mode"] = "schedule_run"
    else:
        _release_timer(st, timer)
        _, st["run_time_available"] = _runtime(ContextInfo, "probe_coop_ctl", "1nSecond")
        st["mode"] = "run_time" if st["run_time_available"] else None
    st["zombie"] = _timer(st, "zombie", zombie, ZOMBIE_IV_MS)
    st["init_end"] = _clock()
    st["init_ms"] = _ms(st["started"], st["init_end"])
    if st["mode"] is None:
        _summary(st, "error")


def probe_coop_ctl(ContextInfo):
    st = _lookup(ContextInfo)
    if st is not None and st["mode"] == "run_time":
        if _active(st) and not st["summary"]:
            _ctl(st)
        else:
            st["post_phase_calls"] += 1


def _running(st, p):
    return _active(st) and not st["closing"] and not st["summary"] and st["phase_state"] is p


def _sample_timer(st, p, part, iv, on_fire=None):
    data = dict(n=0, first=None, last=None, times=[], gaps=[], threads=set())

    def sample(*args):
        if not _running(st, p):
            return
        now = _clock()
        previous = data["last"]
        data["n"] += 1
        data["last"] = now
        data["threads"].add(threading.get_ident())
        if previous is None:
            data["first"] = now
        else:
            data["gaps"].append(_ms(previous, now))
        data["times"].append(now)
        if on_fire is not None:
            on_fire(data)

    data["timer"] = _timer(st, part, sample, iv)
    p["timers"].append(data["timer"])
    return data


class _BoundForm(object):
    def __init__(self, hit):
        self.hit = hit

    def callback(self, *args):
        self.hit(args)


def _record_form(st, p, form, args):
    if not _running(st, p):
        return
    form["n"] += 1
    if form["first"] is None:
        form["first"] = _clock()
        form["args"] = "%d:%s" % (len(args), "/".join(type(v).__name__[:24] for v in args[:6]) or "-")


def _module_hit(key, args):
    st = _lookup(args[0] if args else None)
    if st is not None and st["phase"] == 0 and st["phase_state"] is not None:
        p = st["phase_state"]
        if key in p:
            _record_form(st, p, p[key], args)


def _module_form(*args):
    _module_hit("module_dt", args)


def _module_form_str(*args):
    _module_hit("module_str", args)


def _closure_form(hit):
    def callback(*args):
        hit(args)
    return callback


def _start_forms(st, p):
    for kind in ("closure", "bound", "module"):
        for start in ("datetime", "str"):
            key = "%s_%s" % (kind, "dt" if start == "datetime" else "str")
            form = dict(key=key, n=0, first=None, args=None, started=_clock())
            if kind == "module":
                p[key] = form
                cb = _module_form if start == "datetime" else _module_form_str
            else:
                # Capture the generation and the individual registration.
                def hit(args, form=form):
                    _record_form(st, p, form, args)
                cb = _BoundForm(hit).callback if kind == "bound" else _closure_form(hit)
            form["timer"] = _timer(st, "form:%s" % key, cb, 20, repeat=3, start=start, delay=1)
            p["timers"].append(form["timer"])
            st["forms"].append(form)


def _forms(st, p, now):
    if now - p["at"] >= 3 or all(f["timer"]["error"] for f in st["forms"]):
        for form in st["forms"]:
            timer = form["timer"]
            _row("form", ("key", form["key"]), ("ret_type", type(timer["id"]).__name__),
                 ("ret", timer["error"] or _ret(timer["id"])), ("iv_form", timer["iv_form"]),
                 ("cb_args", form["args"] or "n/a"), ("fires", form["n"]),
                 ("first_delay_ms", _f(_ms(form["started"], form["first"])) if form["first"] is not None else "n/a"))
        return True
    return False


def _idle(st, p, now):
    if now - p["at"] < IDLE_BASELINE_S:
        return False
    st["idle_pct"] = 100 * (_cpu() - p["cpu"]) / max(now - p["at"], .000001)
    return True


def _fidelity(st, p, now):
    idx = p.get("index", 0)
    if idx >= len(INTERVALS_MS):
        return True
    iv = INTERVALS_MS[idx]
    if "data" not in p:
        p["data"] = _sample_timer(st, p, "fid:%d" % iv, iv)
        p.update(start=now, cpu_start=_cpu(), next_sample=now)
    data = p["data"]
    if now >= p["next_sample"]:
        _tick_sample(st, st["C"])
        p["next_sample"] = now + 1
    dur = now - p["start"]
    if dur >= FIDELITY_S:
        _release_timer(st, data["timer"])
        data.update(iv=iv, expect=round(dur * 1000 / iv),
                    cpu_delta=100 * (_cpu() - p["cpu_start"]) / max(dur, .000001) - st["idle_pct"])
        st["fidelity"].append(data)
        del p["data"]
        p["index"] = idx + 1
    return False


def _overrun(st, p, now):
    idx = p.get("index", 0)
    if idx >= len(OVERRUN_MODES):
        return True
    mode = OVERRUN_MODES[idx]
    if "data" not in p:
        start, inside, lock = now, {}, threading.Lock()

        def work(data):
            elapsed = _clock() - start
            ident = threading.get_ident()
            with lock:
                data["nested"] += int(ident in inside)
                data["concurrent"] += int(any(t != ident for t in inside))
                inside[ident] = inside.get(ident, 0) + 1
            try:
                if elapsed < OVERRUN_S:
                    (_busy if mode == "busy" else lambda ms: _sleep(ms / 1000.0))(OVERRUN_MS)
                elif elapsed < OVERRUN_S + .5:
                    data["burst"] += 1
            finally:
                with lock:
                    inside[ident] -= 1
                    if not inside[ident]:
                        del inside[ident]

        # Use the same data object during a synchronous callback on registration.
        def count(data):
            if "nested" not in data:
                data.update(nested=0, concurrent=0, burst=0)
            work(data)

        data = p["data"] = _sample_timer(st, p, "overrun:%s" % mode, OVERRUN_IV_MS, count)
        for key in ("nested", "concurrent", "burst"):
            data.setdefault(key, 0)
        p["start"] = now
    if now - p["start"] >= OVERRUN_S + RECOVERY_S:
        data = p.pop("data")
        _release_timer(st, data["timer"])
        data["mode"] = mode
        st["overrun"].append(data)
        p["index"] = idx + 1
    return False


def _peer_snapshot():
    return _registry()["bus"].get("peer", {})


def _peer_alive():
    peer = _peer_snapshot()
    return bool(peer) and 0 <= _wall() - peer["alive_wall"] <= 2.5 and not peer.get("stopped")


def _command(st, op, **args):
    """Advance one outstanding request, never wait inside a host callback."""
    bus = _registry()["bus"]
    pending = st["peer_seq"]
    if pending is None:
        if not _peer_alive():
            return "peer_missing", None
        seq = bus["seq"] = bus.get("seq", 0) + 1
        deadline = _wall() + 1
        args["deadline_wall"] = deadline
        bus["cmd"] = {"seq": seq, "op": op, "args": args}
        st["peer_seq"] = (seq, op, _clock() + 1, deadline)
        return None, None
    seq, waiting_for, until, deadline = pending
    if waiting_for != op:
        return "peer_pending", None
    ack = bus.get("ack", {}).get(seq)
    if ack is not None or _clock() >= until:
        st["peer_seq"] = None
        ack_too_late = ack is not None and ack["t"] > deadline
        if ack is None or ack_too_late:
            if bus.get("cmd", {}).get("seq") == seq:
                del bus["cmd"]
            _row("peer_command", ("op", op), ("result", "peer_timeout"))
            return "peer_timeout", None
        if ack["ok"]:
            return "ok", ack["result"]
        return ("peer_timeout" if ack["result"] == "peer_timeout" else "peer_error"), None
    return None, None


def _send_cleanup(st, op, **args):
    # Terminal cleanup cannot wait for an acknowledgement. The peer also has a deadline for active work.
    bus = _registry()["bus"]
    pending = st["peer_seq"]
    if pending is not None and bus.get("cmd", {}).get("seq") == pending[0]:
        del bus["cmd"]
    st["peer_seq"] = None
    if st["gen"] == _registry()["gen"] and _peer_alive():
        seq = bus["seq"] = bus.get("seq", 0) + 1
        bus["cmd"] = {"seq": seq, "op": op, "args": args}


def _cancel_local(st, p, now, case, sub):
    C = st["C"]
    timer = sub.get("data")
    if timer is None:
        def on_fire(data):
            if case == "self" and data["n"] == 5:
                sub["ret"], sub["ok"] = _cancel(C, data["timer"]["id"]) if "timer" in data else ("no_id", False)
                sub.update(base=[data["n"]], canceled=_clock())

        sub["data"] = _sample_timer(st, p, "dup" if case == "dup_name" else "c:%s" % case, 10, on_fire)
        if case == "dup_name":
            sub["second"] = _sample_timer(st, p, "dup", 10)
        sub["started"] = now
        return False
    data = [timer] + ([sub["second"]] if case == "dup_name" else [])
    if "canceled" not in sub:
        if (case == "self" or not all(d["n"] for d in data)) and now - sub["started"] < 1:
            return False
        reg = timer["timer"]
        by_name = case in ("name", "dup_name")
        target = reg["name"] if by_name else reg["id"]
        if case == "self":
            sub["ret"], sub["ok"] = "not_fired", False
        elif not by_name and not _id(target):
            sub["ret"], sub["ok"] = "no_id", False
        elif case == "foreign_thread":
            def foreign():
                sub["ret"], sub["ok"] = _cancel(C, target)
            if "thread" not in sub:
                sub["thread"] = threading.Thread(name="qgwprobe-cancel", target=foreign, daemon=True)
                sub["thread"].start()
            if "ret" not in sub and now - sub["started"] < 2:
                return False
            sub.setdefault("ret", "timeout")
            sub.setdefault("ok", False)
        else:
            sub["ret"], sub["ok"] = _cancel(C, target, alias=case == "alias")
        sub.update(base=[d["n"] for d in data], canceled=now)
        return False
    if now - sub["canceled"] < CANCEL_OBSERVE_S:
        return False
    residual = [d["n"] - n for d, n in zip(data, sub["base"])]
    stopped = [sub["ok"] and n > 0 and r == 0 for n, r in zip(sub["base"], residual)]
    for d, done in zip(data, stopped):
        if done:
            d["timer"]["released"] = True
        else:
            _release_timer(st, d["timer"])
    if case == "dup_name":
        ids = "/".join(_ret(d["timer"]["id"]) for d in data)
        st["cancel"][case] = ("%s/%d" % (ids, sum(stopped)), all(stopped))
    else:
        st["cancel"][case] = ("%s/%d" % (sub["ret"], residual[0]), stopped[0])
    return True


def _cancel_peer(st, now, kind, sub):
    step = sub.get("step", 0)
    field = kind + "_scope"
    if step == 0:
        status, timer = _command(st, "reg_shared")
        if status is None:
            return False
        if status != "ok" or not timer or not timer["name"]:
            st["cancel"][field] = (status if status == "peer_timeout" else "n/a", False)
            return True
        sub.update(timer=timer, step=1, started=now)
    elif step == 1:
        if now - sub["started"] >= .2:
            status, count = _command(st, "report_shared")
            if status is None:
                return False
            target = sub["timer"][kind]
            if status != "ok" or not count or (kind == "id" and not _id(target)):
                st["cancel"][field] = (status if status == "peer_timeout" else "n/a", False)
                return True
            ret, ok = _cancel(st["C"], target)
            sub.update(step=2, ret=ret, ok=ok)
    elif step == 2:
        status, count = _command(st, "report_shared")
        if status is None:
            return False
        if status != "ok" or not isinstance(count, int):
            st["cancel"][field] = (status if status == "peer_timeout" else "n/a", False)
            return True
        # The pre-cancel ack may be one or more peer ticks old. Measure
        # residual callbacks between two snapshots taken after cancellation.
        sub.update(step=3, started=now, baseline=count)
    elif now - sub["started"] >= CANCEL_OBSERVE_S:
        status, count = _command(st, "report_shared", tested=kind, baseline=sub["baseline"], cleanup=kind == "id")
        if status is None:
            return False
        if isinstance(count, int):
            scope = "process_global" if count == sub["baseline"] else "per_strategy"
            if count == sub["baseline"] and not sub["ok"]:
                scope = "n/a"
        else:
            scope = "peer_timeout" if status == "peer_timeout" else "n/a"
        st["cancel"][field] = (scope, scope == "process_global")
        _row("cancel_peer", ("by", kind), ("ret", sub["ret"]), ("scope", scope))
        return True
    return False


def _cancel_stage(st, p, now):
    cases = ("id", "name", "self", "bogus", "alias", "dup_name", "peer_name", "peer_id", "foreign_thread")
    idx = p.get("index", 0)
    if idx >= len(cases):
        return True
    case = cases[idx]
    sub = p.setdefault("case", {})
    if case == "bogus":
        for key, value in (("bogus_id", 987654321), ("bogus_name", "qgwprobe:%d:nonexistent" % st["gen"])):
            st["cancel"][key] = _cancel(st["C"], value)
        done = True
    elif case.startswith("peer_"):
        done = _cancel_peer(st, now, case[5:], sub)
    elif ((case == "alias" and not _c_attr(st["C"], "cancel_scheduled_run"))
          or (case == "foreign_thread" and not FOREIGN_THREAD_CANCEL)):
        st["cancel"][case] = ("skipped", False)
        done = True
    else:
        done = _cancel_local(st, p, now, case, sub)
    if done:
        p["index"] = idx + 1
        del p["case"]
    return False


def _exception(st, p, now):
    if "data" not in p:
        def raise_second(data):
            if data["n"] == 2:
                p["thrown"] = _clock()
                raise ValueError("intentional qgwprobe callback error")

        p["data"] = _sample_timer(st, p, "exception", 20, raise_second)
    thrown = p.get("thrown")
    if ((thrown is None and now - p["at"] >= EXC_S)
            or (thrown is not None and now >= max(p["at"] + EXC_S, thrown + 1))):
        after = max(0, p["data"]["n"] - 2)
        st["exc"] = dict(continued=after > 0, after=after, thrown=thrown is not None)
        return True
    return False


def _reentry(st, p, now):
    C = st["C"]
    if "sentinel" not in p:
        if st["mode"] == "schedule_run":
            p["sentinel"] = _sample_timer(st, p, "sentinel", 1, lambda d: _hook(st, "sentinel"))
        else:
            p["sentinel"] = None
    sym = QUOTE_SYMBOLS[0] if QUOTE_SYMBOLS else SMOKE_SYMBOL

    def quote():
        st["sync_quote"] = False
        return _sub(st, sym, lambda *args: _hook(st, "quote"))

    def unsub():
        return _drop_sub(st, p.get("reentry_sid"))

    trading = _trade_detail if st["accounts"] and _c_attr(C, "get_trade_detail_data") else None
    actions = [
        ("get_trade_detail_data(ACCOUNT)", trading, (st, C, "ACCOUNT")),
        ("get_trade_detail_data(ORDER)", trading, (st, C, "ORDER")),
        ("get_full_tick", _c_attr(C, "get_full_tick"), ([sym],)),
        ("get_market_data_ex", _c_attr(C, "get_market_data_ex"), ([], [sym], "1m", "", "", 500, "none", True)),
        ("get_instrument_detail", _c_attr(C, "get_instrument_detail", "get_instrumentdetail"), (sym,)),
        ("subscribe_quote", quote if _c_attr(C, "subscribe_quote") and _c_attr(C, "unsubscribe_quote") else None, ()),
        ("unsubscribe_quote", unsub if _id(p.get("reentry_sid")) else None, ()),
        ("set_auto_trade_callback", _auto_cb if st["layers"]["set_auto_trade_callback"] else None, (st, C, "reentry")),
        ("get_order_callback_cache", _read_cache if _c_attr(C, "get_order_callback_cache") else None, (C, "order")),
    ]
    if ENABLE_ORDER_SMOKE and REENTRY_CANCEL_BOGUS and st["accounts"]:
        acc, kind = st["accounts"][0]
        actions.append(("cancel", _g("cancel"), ("987654321", acc, kind, C)))
    index = p.get("index", 0)
    if index < len(actions):
        label, fn, args = actions[index]
        if fn is not None:
            try:
                ret = _host(st, label, fn, *args)
                if label == "subscribe_quote":
                    p["reentry_sid"] = ret
                    if ret is None:
                        st["sync_quote"] = None
            except Exception as exc:
                _row("host_error", ("api", label), ("ret", _err(exc)))
        p["index"] = index + 1
    return p["index"] >= len(actions) and now - p["at"] >= REENTRY_S


_PENDING_RC = (errno.EINPROGRESS, errno.EALREADY, errno.EWOULDBLOCK, errno.EINTR, 10035, 10036, 10037, 10004)


def _classify_connect_rc(rc, so_error=0):
    if so_error and so_error != rc:
        return _classify_connect_rc(so_error)
    if rc in (0, errno.EISCONN, 10056):
        return "connected"
    return "pending" if rc in _PENDING_RC else "failed"


def _timed(data, label, fn, *args, loopback=False):
    start = _clock()
    try:
        return fn(*args)
    finally:
        us = _ms(start) * 1000
        data["max_us"] = max(data.get("max_us", 0), us)
        if loopback:
            data["tcp_max_us"] = max(data.get("tcp_max_us", 0), us)
        data["call_us"] = us
        data.setdefault("calls", []).append((label, us))


def _close_tcp(data, case, loopback=False):
    for key in ("accepted", "client", "listener"):
        sock = case.pop(key, None)
        if sock is not None:
            _timed(data, "close", sock.close, loopback=loopback)


def _error_code(exc):
    return getattr(exc, "winerror", None) or getattr(exc, "errno", None) or type(exc).__name__


def _new_tcp_case(call, case, name):
    if name != "tcp_blackhole":
        server = case["listener"] = call("socket", socket.socket)
        call("setblocking", server.setblocking, False)
        call("bind", server.bind, ("127.0.0.1", 0))
        case["target"] = call("getsockname", server.getsockname)
        if name == "tcp_ok":
            call("listen", server.listen, 1)
        else:
            call("close", case.pop("listener").close)
    else:
        case["target"] = TCP_BLACKHOLE
    client = case["client"] = call("socket", socket.socket)
    call("setblocking", client.setblocking, False)


def _tcp_step(data, case, name):
    loopback = name in ("tcp_ok", "tcp_refused")

    def call(label, fn, *args):
        return _timed(data, label, fn, *args, loopback=loopback)

    now = _clock()
    try:
        if "started" not in case:
            case.update(started=now, seq=[], terminal="pending", ready=False)
            _new_tcp_case(call, case, name)
        client = case["client"]
        if case["terminal"] == "pending":
            rc = call("connect_ex", client.connect_ex, case["target"])
            connect_us = data["call_us"]
            so_error, ready = 0, False
            if data["select_fn"] is not None and name != "tcp_blackhole":
                try:
                    _, writers, errors = call("select", data["select_fn"], [], [client], [client], 0)
                    ready = bool(writers or errors)
                except Exception:
                    case["select_failed"] = True
            case["ready"] = case["ready"] or ready
            if rc not in _PENDING_RC:
                so_error = call("SO_ERROR", client.getsockopt, socket.SOL_SOCKET, socket.SO_ERROR)
                case["terminal"] = _classify_connect_rc(rc, so_error)
                case["poll_terminal"] = True
                if case["ready"]:
                    case["select_result"] = case["terminal"]
            elif ready and case.get("ready_on_previous_poll"):
                # SO_ERROR clears the pending error. Give connect_ex another poll before trying select
                # on its own, so a refused connection can produce a connect_ex terminal result.
                so_error = call("SO_ERROR", client.getsockopt, socket.SOL_SOCKET, socket.SO_ERROR)
                case["select_result"] = _classify_connect_rc(so_error)
                case["terminal"] = case["select_result"]
            else:
                so_error = "n/a"
            case["ready_on_previous_poll"] = ready
            if len(case["seq"]) < 110:
                case["seq"].append("%s/%s" % (rc, so_error))
            _row("connect_call", ("case", name), ("rc", rc), ("so_error", so_error),
                 ("select_ready", _yn(ready)), ("us", _f(connect_us)))
        if name == "tcp_ok" and "accepted" not in case and case["terminal"] != "failed":
            try:
                case["accepted"], _ = call("accept", case["listener"].accept)
            except BlockingIOError:
                pass
        done = case["terminal"] != "pending"
        if name == "tcp_ok" and case["terminal"] == "connected":
            done = "accepted" in case
        if not done and _clock() - case["started"] >= CONNECT_DEADLINE_S:
            case["terminal"] = "deadline"
            done = True
    except Exception as exc:
        case["seq"].append(_ret(_error_code(exc)))
        case["terminal"], done = "failed", True
    if done:
        case["ms"] = _ms(case["started"])
        _close_tcp(data, case, loopback=loopback)
    return done


def _park(ov, handle):
    global _PROBE_PARKED
    if _PROBE_PARKED is None:
        _PROBE_PARKED = sys._qgw_probe_coop_parked = []
    _PROBE_PARKED.append((ov, handle))


def _ov_settle(winapi, ov, handle, data):
    try:
        _timed(data, "CancelIoEx", ov.cancel)
    except Exception:
        pass  # Already completed may race cancellation. The event/result still decide.
    try:
        # Cancellation completion can arrive after CancelIoEx returns.
        if _timed(data, "WaitForSingleObject", winapi.WaitForSingleObject, ov.event, 50) == 0:
            try:
                _, code = _timed(data, "GetOverlappedResult", ov.GetOverlappedResult, False)
                if code in (0, 995):
                    return True
            except OSError as exc:
                if _error_code(exc) == 995:
                    return True
    except Exception:
        pass
    _park(ov, handle)
    return False


def _npipe_probe(gen, data):
    if sys.platform != "win32":
        return dict(ok="skipped(non-win32)")
    try:
        import _winapi
    except ImportError:
        return dict(ok="skipped(no-winapi)")

    def open_pipe(path):
        start = _clock()
        try:
            handle = _timed(data, "CreateFile", _winapi.CreateFile, path, 0x80000002, 0, _winapi.NULL,
                            3, 0x40110000, _winapi.NULL)
            return handle, 0, _ms(start) * 1000
        except Exception as exc:
            return None, _error_code(exc), _ms(start) * 1000

    path = "\\\\.\\pipe\\qgwprobe-coop-%d-%d" % (os.getpid(), gen)
    result = {}
    server, client, extra, ov = None, None, None, None
    try:
        extra, code, us = open_pipe(path + "-missing")
        result["none"] = "%s/%s" % (code, _f(us))
        if extra is not None:
            _timed(data, "CloseHandle", _winapi.CloseHandle, extra)
            extra = None
        server = _timed(data, "CreateNamedPipe", _winapi.CreateNamedPipe, path,
                        _winapi.PIPE_ACCESS_DUPLEX | _winapi.FILE_FLAG_OVERLAPPED | 0x80000,
                        0x8, 1, 4096, 4096, 50, _winapi.NULL)
        ov = _timed(data, "ConnectNamedPipe", _winapi.ConnectNamedPipe, server, True)
        client, code, us = open_pipe(path)
        result["ok"] = _f(us) if client is not None else "err:%s/%s" % (code, _f(us))
        if client is not None:
            extra, code, us = open_pipe(path)
            result["busy"] = "%s/%s" % (code, _f(us))
    except Exception as exc:
        result["ok"] = _err(exc)
    finally:
        if ov is not None and not _ov_settle(_winapi, ov, server, data):
            server = None
            result["parked"] = True
        for handle in (extra, client, server):
            if handle is not None:
                try:
                    _timed(data, "CloseHandle", _winapi.CloseHandle, handle)
                except Exception:
                    pass
    return result


def _connect_step(st, p):
    data = st["connect"]
    names = ("tcp_ok", "tcp_refused", "tcp_blackhole")
    index = p.get("index", 0)
    if index < len(names):
        name = names[index]
        if name == "tcp_blackhole" and TCP_BLACKHOLE is None:
            data[name] = dict(terminal="skipped")
            p["index"] = index + 1
        elif _tcp_step(data, data.setdefault(name, {}), name):
            p["index"] = index + 1
        return
    if index < len(names) + 10:
        tag, host = ("numeric", "127.0.0.1") if index < len(names) + 5 else ("localhost", "localhost")
        try:
            _timed(data, "getaddrinfo", socket.getaddrinfo, host, 0, socket.AF_INET, socket.SOCK_STREAM)
        except Exception as exc:
            _row("connect_error", ("case", tag), ("ret", _err(exc)))
        data.setdefault("gai_" + tag, []).append(data["call_us"])
        _row("connect_gai", ("form", tag), ("us", _f(data["call_us"])))
        p["index"] = index + 1
        return
    if index == len(names) + 10:
        data["npipe"] = _npipe_probe(st["gen"], data)
        if data["npipe"].get("parked"):
            _p("connect_npipe parked=yes")
        p["index"] = index + 1
    ok, refused = data["tcp_ok"], data["tcp_refused"]
    refused_codes = (str(errno.ECONNREFUSED), "10061")
    refused_expected = any(code in refused_codes for code in refused["seq"][-1].split("/"))
    expected = ok["terminal"] == "connected" and refused["terminal"] == "failed" and refused_expected
    in_time = max(ok["ms"], refused["ms"]) <= CONNECT_DEADLINE_S * 1000
    data["terminal_ok"] = bool(expected and in_time and ok.get("poll_terminal") and refused.get("poll_terminal"))
    data["select_ok"] = (expected and in_time and ok.get("select_result") == "connected"
                         and refused.get("select_result") == "failed"
                         and not (ok.get("select_failed") or refused.get("select_failed")))
    data["suspect"] = not expected
    p["done"] = True


def _connect(st, p, now):
    if "started" not in p:
        p["started"] = True
        try:
            import select

            st["connect"]["select_fn"] = select.select
        except ImportError:
            st["connect"]["select_fn"] = None
        if st["mode"] == "schedule_run":
            probe = _sample_timer(st, p, "connect", 10, lambda d: _connect_tick(st, p))
            p["fast"] = _id(probe["timer"]["id"])
    if not p.get("fast"):
        _connect_tick(st, p)
    return p.get("done", False)


def _connect_tick(st, p):
    if p.get("in_connect") or p.get("done"):
        return
    p["in_connect"] = True
    try:
        _connect_step(st, p)
    finally:
        p["in_connect"] = False


def _quotes(st, p, now):
    whole = st["whole"]
    if "singles" not in p:
        p["singles"] = []
        st["fingerprints"].clear()
        for idx, sym in enumerate(QUOTE_SYMBOLS):
            def quote(*args, sym=sym, first=idx == 0):
                if first:
                    st["zombie_quotes"] += 1
                if _running(st, p) and _hook(st, "quote"):
                    st["quote_counts"][sym] = st["quote_counts"].get(sym, 0) + 1
            sid = _sub(st, sym, quote)
            p["singles"].append(sid)
            if idx == 0:
                st["zombie_sub"] = sid
        whole.update(count=0, symbols=0, copy=[], sync=None)
        p["inside_sub"] = True

        def packet(datas, *args):
            if not _hook(st, "whole_quote") or not _running(st, p):
                return
            if p["inside_sub"]:
                whole["sync"] = True
            start = _clock()
            try:
                size = len(dict(datas))
            except Exception:
                return
            whole["copy"].append(_ms(start) * 1000)
            whole["count"] += 1
            whole["symbols"] += size

        p["whole_sid"] = _sub(st, list(WHOLE_QUOTE_CODES), packet, whole=True) if WHOLE_QUOTE_CODES else None
        p["inside_sub"] = False
        if p["whole_sid"] is not None and whole["sync"] is None:
            whole["sync"] = False
        p["peer_step"] = 0 if p["whole_sid"] is not None else 7
    _tick_sample(st, st["C"], quotes=True)
    if p["peer_step"] < 7:
        _whole_peer(st, p, now)
    if now - p["at"] >= QUOTES_S and p["peer_step"] >= 7:
        for sid in p["singles"][1:] + [p["whole_sid"]]:
            _drop_sub(st, sid)
        return True
    return False


def _whole_peer(st, p, now):
    step = p["peer_step"]
    wait = min(5, QUOTES_S / 4.0)
    if step == 0:
        status, result = _command(st, "whole_sub", codes=list(WHOLE_QUOTE_CODES))
        if status is None:
            return
        if status != "ok" or not _id(result):
            st["whole"]["after_main"] = status if status == "peer_timeout" else "n/a"
            p["peer_step"] = 6 if status == "peer_timeout" else 7
            return
        p.update(peer_sid=result, peer_at=now)
    elif step == 1:
        if now - p["peer_at"] < wait:
            return
        status, result = _command(st, "whole_report")
        if status is None:
            return
        p["peer_before"] = result if status == "ok" else None
        ret, ok = _drop_sub(st, p["whole_sid"])
        p.update(main_unsub_ok=ok, peer_at=now, unsub_tick_activity=st["tick_activity"])
        if ok:
            p["whole_sid"] = None
        _row("whole_main_unsub", ("ret", ret))
    elif step == 2:
        if now - p["peer_at"] < wait:
            return
        status, count = _command(st, "whole_report", tested="main", baseline=p["peer_before"])
        if status is None:
            return
        p["peer_after"] = count
        before = p["peer_before"]
        if p["main_unsub_ok"] and isinstance(count, int) and isinstance(before, int):
            if count > before or (before and st["tick_activity"] > p["unsub_tick_activity"]):
                st["whole"]["after_main"] = _yn(count > before)
    elif step == 3:
        st["whole"]["foreign"] = _unsub(st["C"], p["peer_sid"])[0]
        p["peer_at"] = now
        p["foreign_tick_activity"] = st["tick_activity"]
    elif step == 4:
        if now - p["peer_at"] < wait:
            return
        status, count = _command(st, "whole_report", tested="foreign", baseline=p["peer_after"])
        if status is None:
            return
        if isinstance(count, int) and isinstance(p["peer_after"], int):
            if count > p["peer_after"]:
                st["whole"]["foreign_recv"] = "yes"
            elif (st["whole"].get("after_main") == "yes"
                  and st["tick_activity"] > p["foreign_tick_activity"]):
                st["whole"]["foreign_recv"] = "no"
    elif step == 6:
        status, _ = _command(st, "whole_cleanup")
        if status is None:
            return
    p["peer_step"] = step + 1


def _item_keys(row):
    keys = []
    for field in ("m_strOrderSysID", "m_strRemark"):
        value = row.get(field) if isinstance(row, dict) else _safe_attr(row, field)
        if value and str(value) != "0":
            keys.append((field, str(value)))
    return keys


def _cache_keys(row):
    get = row.get if isinstance(row, dict) else lambda name: _safe_attr(row, name)
    account = str(get("m_strAccountID") or get("accountID") or "").strip()
    return [(account, field, value) for field, value in _item_keys(row)]


def _read_cache(C, kind):
    layers = _layers(C, "get_%s_callback_cache" % kind)
    if not layers:
        return "missing", []
    layer, fn = layers[0]
    rows = []
    forms = ((rows, C), (C,), (rows,), ()) if layer == "G" else ((rows,), (), (rows, C), (C,))
    ret = _call_forms(fn, forms)
    if rows:
        return "inplace", rows
    if isinstance(ret, (list, tuple)):
        return type(ret).__name__, list(ret)
    if isinstance(ret, dict):
        return "dict", [ret] if _item_keys(ret) else list(ret.values())
    return "inplace" if ret is None else type(ret).__name__, rows


def _cache_sample(st):
    C = st["C"]
    sample = {}
    for kind in _CACHES:
        try:
            form, rows = _read_cache(C, kind)
        except Exception as exc:
            sample[kind] = (_err(exc), 0, [])
            continue
        keys = []
        for row in rows:
            keys.extend(_cache_keys(row))
            if kind == "order":
                _order_seen(st, row, "cache")
        if form != "missing":
            counts = st["caches"].setdefault(kind, dict(form=form, n=0, votes=0, keys=set()))
            counts["form"] = form
            counts["n"] += len(rows)
            counts["keys"].update(keys[:100])
            if len(counts["keys"]) > 200:
                counts["keys"] = set(keys[:100])
        sample[kind] = (form, len(rows), keys[:200])
    return sample


def _cache_compare(st, p):
    """Conclude only after a later read on the side that missed a key."""
    main_accounts = {str(acc).strip() for acc, _ in st["accounts"]} - {""}
    peer_accounts = set(p["peer_accounts"])
    common = main_accounts & peer_accounts
    if not common:
        return 0
    only_common = next(iter(common)) if len(common) == 1 else ""

    def keys_on_common_accounts(keys):
        # Without a row account, attribution is only safe if every binding is shared.
        return {(account or only_common, field, value) for account, field, value in keys
                if account in common or (not account and main_accounts == peer_accounts)}

    def good_samples(samples, kind):
        for index, sample in samples:
            form, count, keys = sample.get(kind, ("missing", 0, ()))
            if not form.startswith(("missing", "err:")):
                yield index, (count, keys)

    votes, isolated = 0, False
    for kind in _CACHES:
        main = dict(good_samples(enumerate(p["main_samples"]), kind))
        peer = dict(good_samples(p["peer_samples"], kind))
        if not main or not peer:
            continue
        seen_main = {(field, value) for _, keys in main.values() for _, field, value in keys}
        seen_peer = {(field, value) for _, keys in peer.values() for _, field, value in keys}
        eligible_main = {index: keys_on_common_accounts(keys) for index, (_, keys) in main.items()}
        eligible_peer = {index: keys_on_common_accounts(keys) for index, (_, keys) in peer.items()}
        if set().union(*eligible_main.values()) & set().union(*eligible_peer.values()):
            st["cache_positive"] = True
        last_main, last_peer = max(main), max(peer)
        stolen = set()
        for index in main.keys() & peer.keys():
            main_n, peer_n = main[index][0], peer[index][0]
            main_keys, peer_keys = eligible_main[index], eligible_peer[index]
            if not peer_n and index < last_peer:
                stolen.update(key for key in main_keys if key[1:] not in seen_peer)
            if not main_n and index < last_main:
                stolen.update(key for key in peer_keys if key[1:] not in seen_main)
            if main_keys and peer_keys:
                # Preserve the per-context signal when both caches deliver different keys
                # for the same account in a paired read.
                isolated |= bool({key[0] for key in main_keys} & {key[0] for key in peer_keys} - {""})
        if stolen:
            st["caches"][kind]["votes"] += len(stolen)
            votes += len(stolen)
    if votes:
        st["scope"], st["steal"] = "process_global", "yes"
    elif st["cache_positive"]:
        st["steal"] = "no"
    elif isolated:
        st["scope"], st["steal"] = "per_C", "no"
    return votes


def _order_seen(st, row, source):
    smoke = st["smoke"]
    if "at" not in smoke:
        return
    keys = dict(_item_keys(row))
    oid = keys.get("m_strOrderSysID")
    if smoke.get("manual"):
        if source == "order" and not smoke.get("keys") and keys:
            smoke["keys"] = set(keys.items())
        if not smoke.get("keys", set()).intersection(keys.items()):
            return
    elif keys.get("m_strRemark") != SMOKE_TAG and (not oid or oid != smoke.get("id")):
        return
    if oid:
        smoke["id"] = oid
    smoke.setdefault(source, _ms(smoke["at"]))


def _smoke_cancel(st, force=False):
    smoke = st["smoke"]
    if not smoke.get("submitted") or smoke.get("canceled") or not smoke.get("id"):
        return
    if force or _clock() >= smoke["at"] + 3:
        acc, kind = st["accounts"][0]
        ret, ok = _attempt(_g("cancel"), smoke["id"], acc, kind, st["C"])
        smoke.update(canceled=ok, cancel_attempted=True)
        _row("smoke_cancel", ("ret", ret))


def _start_smoke(st):
    smoke = st["smoke"]
    if ENABLE_ORDER_SMOKE and st["accounts"] and callable(_g("passorder")) and callable(_g("cancel")):
        acc = st["accounts"][0][0]
        smoke.update(at=_clock(), submitted=True)
        try:
            _host(st, "passorder", _g("passorder"), 23, 1101, acc, SMOKE_SYMBOL, 11, SMOKE_PRICE, SMOKE_QTY,
                  "QGW_PROBE", 2, SMOKE_TAG, st["C"])
        except Exception as exc:
            _row("smoke_order", ("ret", _err(exc)))
    elif MANUAL_ORDER_WINDOW_S > 0:
        smoke.update(at=_clock(), manual=True)
        _row("manual_order_window", ("seconds", MANUAL_ORDER_WINDOW_S))


def _cache_stage(st, p, now):
    if "next_sample" not in p:
        _start_smoke(st)
        p.update(next_sample=now, sample_index=None, main_samples=[], peer_samples=[], cache_peer_gen=None)
    smoke = st["smoke"]
    end = p["at"] + max(CACHE_S, 3.5 if smoke.get("submitted") else MANUAL_ORDER_WINDOW_S)
    if p["sample_index"] is not None:
        status, peer = _command(st, "read_cache_on", owner=st["gen"], until=_wall() + max(0, end - now),
                                once=True)
        if status is None:
            return False
        if status == "ok" and isinstance(peer, dict) and isinstance(peer.get("caches"), dict):
            if p["cache_peer_gen"] != peer["gen"]:
                p.update(cache_peer_gen=peer["gen"], peer_accounts=peer["accounts"], peer_samples=[])
            p["peer_samples"].append((p["sample_index"], peer["caches"]))
        p["sample_index"] = None
    if now >= end:
        if p["cache_peer_gen"] is not None:
            if "destructive_votes" not in p:
                p["destructive_votes"] = _cache_compare(st, p)
            status, _ = _command(st, "read_cache_off", peer_gen=p["cache_peer_gen"],
                                 destructive_votes=p["destructive_votes"])
            if status is None:
                return False
        _smoke_cancel(st)
        if smoke.get("submitted") and not smoke.get("canceled"):
            _p("smoke_cancel unresolved=yes check_simulation_orders=yes")
        return True
    if now >= p["next_sample"]:
        p["main_samples"].append(_cache_sample(st))
        if _peer_alive():
            p["sample_index"] = len(p["main_samples"]) - 1
            _command(st, "read_cache_on", owner=st["gen"], until=_wall() + max(0, end - now),
                     once=True)
        if smoke.get("submitted") or smoke.get("manual"):
            try:
                for row in _trade_detail(st, st["C"], "ORDER"):
                    _order_seen(st, row, "detail")
            except Exception:
                pass
            if not smoke.get("cancel_attempted"):
                _smoke_cancel(st)
        p["next_sample"] = now + .5
    return False


def _gil(st, p, now):
    if "worker" not in p:
        end = now + GIL_S

        def worker():
            while _clock() < end and _running(st, p):
                start = _clock()
                _sleep(.005)
                st["lag"].append(_ms(start) - 5)

        p["worker"] = threading.Thread(name="qgwprobe-gil", target=worker, daemon=True)
        p["worker"].start()
        p["window"] = _wall()
        p["enabled"] = False
        if st["mode"] == "schedule_run":
            def during_work(data):
                if not data["gaps"]:
                    return
                wall = _wall()
                for t0, t1 in _peer_snapshot().get("work_windows", ()):
                    if t0 >= p["window"] and t0 <= wall and (t1 is None or t1 >= wall - data["gaps"][-1] / 1000):
                        st["peer_gaps"].append(data["gaps"][-1])
                        break

            _sample_timer(st, p, "gil", 10, during_work)
    if not p["enabled"]:
        status, _ = _command(st, "work_on", owner=st["gen"], until=p["window"] + GIL_S)
        if status is None:
            return False
        p.update(enabled=True, peer_work=status == "ok")
    if now - p["at"] >= GIL_S:
        if p["peer_work"]:
            status, _ = _command(st, "work_off")
            return status is not None
        return True
    return False


def _runtime_sample(C, name):
    st = _lookup(C)
    if st is None:
        return
    if (not _active(st) or st["summary"] or st["closing"]
            or st["phase"] != 11 or st["phase_state"] is None):
        st["post_phase_calls"] += 1
        return
    report = st["runtime"].get(name)
    if report is None:
        return
    if name == "rt1":
        st["run_time_available"] = True
    now = _clock()
    if report["last"] is not None:
        report["gaps"].append(_ms(report["last"], now))
    report.update(n=report["n"] + 1, last=now)


def probe_coop_rt5(ContextInfo):
    _runtime_sample(ContextInfo, "rt5")


def probe_coop_rt500(ContextInfo):
    _runtime_sample(ContextInfo, "rt500")


def probe_coop_rt1(ContextInfo):
    _runtime_sample(ContextInfo, "rt1")


def _runtime_stage(st, p, now):
    if not p.get("started"):
        p["started"] = True
        C = st["C"]
        for name, period in zip(("rt5", "rt500"), RUNTIME_PERIODS):
            data = st["runtime"][name] = dict(n=0, last=None, gaps=[])
            data["ret"], data["ok"] = _runtime(C, "probe_coop_" + name, period)
            _row("runtime", ("name", name), ("period", period), ("ret", data["ret"]))
        ret, ok = _runtime(C, "probe_coop_rt500", RUNTIME_PERIODS[1])
        _row("runtime", ("name", "rt500"), ("repeat_ret", ret))
        st["runtime"]["rt500"]["dup_ok"] = ok
        if st["mode"] == "schedule_run":
            st["runtime"]["rt1"] = dict(n=0, last=None, gaps=[])
            ret, _ = _runtime(C, "probe_coop_rt1", "1nSecond")
            _row("runtime", ("name", "rt1"), ("period", "1nSecond"), ("ret", ret))
    if now - p["at"] >= RUNTIME_MS_S:
        st["runtime"]["rt500"]["dup_rate"] = st["runtime"]["rt500"]["n"] * .5 / max(now - p["at"], .000001)
        return True
    return False


_STEPS = (_forms, _idle, _fidelity, _overrun, _cancel_stage, _exception, _reentry,
          _connect, _quotes, _cache_stage, _gil, _runtime_stage)
_NEEDS_SCHEDULE = ("FORMS", "FIDELITY", "OVERRUN", "CANCEL", "EXCEPTION")


def _finish_phase(st):
    p = st["phase_state"]
    if p is None:
        return
    st["phase_state"] = None  # disable callbacks before calling back into the host
    for timer in p["timers"]:
        _release_timer(st, timer)
    if st["phase"] == 7:
        for name in ("tcp_ok", "tcp_refused", "tcp_blackhole"):
            _close_tcp(st["connect"], st["connect"].get(name, {}), loopback=name != "tcp_blackhole")


def _ctl(st):
    if (not _active(st) or st["summary"] or st["closing"] or st["init_end"] is None
            or not st["ctl_lock"].acquire(False)):
        return
    try:
        now = _clock()
        if st["timer_first"] is None:
            st["timer_first"], st["timer_thread"] = now, threading.get_ident()
            _v08(st, st["C"], "tick")
        _prev_step(st)
        p = st["phase_state"]
        if p is None:
            st["phase"] += 1
            phase = _PHASES[st["phase"]]
            if phase == "SUMMARY":
                _release_timer(st, st["ctl"])
                _summary(st, "phases_done")
                return
            reason = None
            if phase in _NEEDS_SCHEDULE and st["mode"] != "schedule_run":
                reason = "schedule_run"
            elif phase == "RUNTIME_MS" and not st["layers"]["run_time"]:
                reason = "run_time"
            if reason:
                st["status"][phase] = "skipped(%s)" % reason
                return
            st["status"][phase] = "running"
            p = st["phase_state"] = dict(at=now, cpu=_cpu(), timers=[])
            if phase == "FORMS":
                _start_forms(st, p)
        phase = _PHASES[st["phase"]]
        if _STEPS[st["phase"]](st, p, now) and _running(st, p):
            st["status"][phase] = "done"
            _finish_phase(st)
    except Exception as exc:
        st["closing"] = True
        _row("error", ("phase", _PHASES[max(st["phase"], 0)]), ("ret", _err(exc)))
        _stop_resources(st, st["C"])
        _summary(st, "error")
    finally:
        st["ctl_lock"].release()


def _status(st, phase):
    return st["status"].get(phase, "not_run")


def _decision(st, c):
    fid = {d["iv"]: d for d in st["fidelity"] if d["gaps"]}
    form_ok = any(_id(d["timer"]["id"]) and not d["timer"]["error"] and d["n"] for d in st["forms"])
    cancel_id = st["cancel"].get("id", ("n/a", False))[1]
    cancel_name = st["cancel"].get("name", ("n/a", False))[1]
    rt5 = st["runtime"].get("rt5", {}).get("gaps", [])
    if form_ok and cancel_id and 10 in fid and _pct(fid[10]["gaps"], .99) <= 30:
        driver = "timer"
    elif (rt5 and _pct(rt5, .99) <= 50) or st["run_time_available"]:
        driver = "run_time"
    else:
        driver = "blocking"
    iv = next((iv for iv in (5, 10, 20) if iv in fid and _pct(fid[iv]["gaps"], .99) <= 3 * iv
               and fid[iv]["cpu_delta"] <= 1.0), "n/a")
    connect = ("connect_ex" if c.get("terminal_ok") and c.get("tcp_max_us", 1001) <= 1000
               else "select" if c.get("select_ok") else "sliced")
    tcm = ("hooks" if st["scope"] == "process_global" and st["steal"] == "yes"
           else "hybrid" if st["scope"] == "per_C" or st["cache_positive"] else "unknown")
    last_bar = st["layers"]["is_last_bar"]
    assist = ((bool(st["hb_us"]) and _pct(st["hb_us"], .99) <= 50)
              if last_bar else st["startup_burst"] <= 1000)
    registers = st["register"]
    register = "unknown"
    if any(ret.startswith("err:") for ret in registers.values()):
        register = "drop"
    elif len(registers) == 2 and all(ret not in ("missing", "False") for ret in registers.values()):
        before = st["register_counts"]["after_init"] - st["register_counts"]["init"]
        after = sum(st["callbacks"].values()) - st["register_counts"]["after_init"]
        if after > 0 and after >= before:
            register = "keep"
    _row("DECISION", ("driver", driver), ("timer_interval_ms", iv),
         ("cancel_by", "id" if cancel_id else "name" if cancel_name else "n/a"),
         ("name_scope", st["cancel"].get("name_scope", ("n/a", False))[0]), ("connect", connect),
         ("tcm_timer", tcm), ("handlebar_assist", "on" if assist else "off"), ("register_callback", register))


def _prev_summary(st):
    if not st["prev"]:
        _row("P0-6", ("prev_gen", "none"), ("prev_stop_before_init", "n/a"), ("rerun_without_stop", "no"),
             ("prev_zombie_fires_after_stop", 0), ("prev_zombie_alive", "n/a"),
             ("prev_hooks_after_supersede", 0), ("prev_subs_auto_released", "unknown"),
             ("cross_C_cancel", "n/a/n/a"), ("cross_C_unsub", "n/a"))
        return
    for idx, prev in enumerate(reversed(st["prev"])):
        _prev_row("P0-6" if not idx else "PREV", prev)


def _prev_row(label, prev):
    old = prev["old"]
    base = old.get("at_stop", old["superseded"])
    _row(label, ("prev_gen", old["gen"]),
         ("prev_stop_before_init", _yn(prev["stop_before"])), ("rerun_without_stop", _yn(not prev["stop_before"])),
         ("prev_zombie_fires_after_stop", old["zombie_fires"] - base[0]),
         ("prev_zombie_alive", _yn(prev.get("alive"))),
         ("prev_hooks_after_supersede", old["old_hooks"] - old["superseded"][2]),
         ("prev_subs_auto_released", prev.get("released", "unknown")),
         ("cross_C_cancel", "%s/%s" % (prev.get("cancel", "n/a"), _yn(prev.get("stopped")))),
         ("cross_C_unsub", prev.get("unsub", "n/a")))


def _summary_forms(st):
    forms = st["forms"]
    ok = [f for f in forms if not f["timer"]["error"]]
    status = _status(st, "FORMS")
    first_delays = [_ms(f["started"], f["first"]) for f in ok if f["first"] is not None]
    api = st["layers"]

    def layers(name):
        return ",".join(api[name]) or "-"

    _row("P0-1", ("schedule_run", layers("schedule_run")), ("cancel", layers("cancel_schedule_run")),
         ("alias", layers("cancel_scheduled_run")), ("run_time", layers("run_time")),
         ("is_last_bar", layers("is_last_bar")), ("register_callback", layers("register_callback")),
         ("ret_type", type(ok[0]["timer"]["id"]).__name__ if ok else status),
         ("iv_form", "int" if any(f["timer"]["iv_form"] == "int" for f in forms) else "timedelta" if forms else "n/a"),
         ("forms_ok", [f["key"] for f in ok]),
         ("forms_fail", [f["key"] + ":" + f["timer"]["error"] for f in forms if f["timer"]["error"]]),
         ("cb_args", sorted({f["args"] for f in forms if f["args"]})),
         ("repeat3_fires", ["%s:%d" % (f["key"], f["n"]) for f in ok]),
         ("first_delay_ms", _f(min(first_delays)) if first_delays else "n/a"))
    if not st["fidelity"]:
        _row("P0-2", ("status", _status(st, "FIDELITY")), ("cpu_idle_pct", _f(st["idle_pct"])))
    for data in st["fidelity"]:
        _row("P0-2", ("iv", "%dms" % data["iv"]), ("n", data["n"]), ("expect", data["expect"]),
             ("", "gap_ms " + _stats(data["gaps"], "p50", "p95", "p99", "max")),
             ("cpu_pct_delta", _f(data["cpu_delta"])),
             ("threads", len(data["threads"])), ("cpu_idle_pct", _f(st["idle_pct"])),
             ("timer", data["timer"]["error"] or _ret(data["timer"]["id"])))
    if not st["overrun"]:
        _row("P0-3", ("status", _status(st, "OVERRUN")))
    for data in st["overrun"]:
        _row("P0-3", ("mode", data["mode"]), ("overrun_ms", OVERRUN_MS), ("iv", OVERRUN_IV_MS), ("fires", data["n"]),
             ("", "gap_ms " + _stats(data["gaps"], "p50", "p99")), ("catchup_burst_500ms", data["burst"]),
             ("nested", data["nested"]), ("concurrent", data["concurrent"]), ("threads", len(data["threads"])),
             ("timer", data["timer"]["error"] or _ret(data["timer"]["id"])))


def _callback_counts(counters):
    return "/".join(str(counters.get(kind, 0)) for kind in _KINDS)


def _summary_host(st, peer):
    _row("P0-4", ("host_ms", ["%s:%s/%s" % (label, _f(_pct(xs, .5)), _f(max(xs)))
                              for label, xs in sorted(st["host_ms"].items())]),
         ("reentered", ["%s:%s:%d" % (label, kind, n) for (label, kind), n in sorted(st["reentered"].items())]
          or "none"), ("max_depth", st["depth"]), ("sync_quote_first_packet", _yn(st["sync_quote"])),
         ("status", _status(st, "REENTRY")))
    _row("P0-5", *((key, st["cancel"].get(key, ("n/a", False))[0]) for key in
                    ("id", "name", "self", "bogus_id", "bogus_name", "alias", "dup_name", "name_scope", "id_scope",
                     "foreign_thread")), ("status", _status(st, "CANCEL")))
    _prev_summary(st)
    counters = peer.get("counters", {})
    block = peer.get("block_window")
    if block and block[1] is None:
        block = None
    # A queued strategy may still need time to load after the peer releases the host thread.
    blocked = None if not block else (block[1] <= st["started_wall"] <= block[1] + 2.0)
    tids = (st["init_thread"], st["after_thread"], st["timer_thread"], st["hb_thread"],
            counters.get("init_thread"), counters.get("timer_thread"))
    _row("P0-7 threads", *((key, value if value is not None else "-") for key, value in
                            zip(("init", "after_init", "timer", "handlebar", "peer_init", "peer_timer"), tids)),
         ("same_thread", _yn(len(set(t for t in tids if t is not None)) == 1)),
         ("peer_init_block_s", _f(block[1] - block[0]) if block else "0.00"),
         ("main_init_blocked_by_peer", _yn(blocked)),
         ("main_init_after_peer_ms", _f((st["started_wall"] - block[1]) * 1000) if block else "n/a"),
         ("gap_p99_during_peer_work_ms", _f(_pct(st["peer_gaps"], .99))))
    _row("P0-8", ("auto_cb", ["%s:%s" % pair for pair in sorted(st["auto_cb"].items())]),
         ("register_callback", ["%s:%s" % pair for pair in sorted(st["register"].items())]),
         ("caches", ["%s:%s/%d/%d" % (kind, ct["form"], ct["n"], ct["votes"]) for kind, ct in st["caches"].items()]),
         ("scope", st["scope"]), ("cross_steal", st["steal"]), ("", "cb_routing"),
         ("main", _callback_counts(st["callbacks"])), ("peer", _callback_counts(counters.get("callbacks", {}))),
         ("status", _status(st, "CACHE")))
    if st["accounts_seen"] or st["caches"]:
        _row("cache_keys", ("order/deal/ordererror", "/".join(str(len(st["caches"].get(kind, {}).get("keys", ())))
                                                            for kind in _CACHES)),
             ("accounts_seen", sorted(st["accounts_seen"])))
    dates, mdex, inst = (st["v08"].get(key, {}) for key in ("trading_dates", "mdex", "inst"))
    _row("P0-9 trading_dates", *((key, dates.get(key, "n/a")) for key in ("init", "after_init", "tick", "handlebar")),
         ("", "mdex"), ("init", mdex.get("init", "n/a")), ("tick", mdex.get("tick", "n/a")),
         ("", "inst"), ("init", inst.get("init", "n/a")), ("tick", inst.get("tick", "n/a")))
    _row("P0-10", ("quotes", ["%s:%d/%d" % (sym, st["quote_counts"].get(sym, 0), st["quote_changes"].get(sym, 0))
                             for sym in QUOTE_SYMBOLS]),
         *((key + "_lat_ms", _f(st["smoke"][source]) if source in st["smoke"] else "n/a")
           for key, source in (("order_cb", "order"), ("cache", "cache"), ("detail", "detail"))),
         ("status", _status(st, "QUOTES")),
         *([("lat_from", "window_open")] if st["smoke"].get("manual") else []))


def _summary_io(st):
    c = st["connect"]
    tcp = []
    for key in ("tcp_ok", "tcp_refused", "tcp_blackhole"):
        data = c.get(key, {})
        tcp.extend([(key, data.get("seq") or data.get("terminal", "n/a")), ("t_ms", _f(data.get("ms", 0)))])
    pipe = c.get("npipe", {})
    _row("P0-11", *tcp, ("max_call_us", _f(c.get("max_us", 0))), ("tcp_max_us", _f(c.get("tcp_max_us", 0))),
         ("select", _yn(c.get("select_fn") is not None)),
         ("select_ok", _yn(c.get("select_ok"))), ("gai_numeric_us", _f(max(c.get("gai_numeric", [0])))),
         ("gai_localhost_us", _f(max(c.get("gai_localhost", [0])))), ("npipe_none", pipe.get("none", "n/a")),
         ("npipe_busy", pipe.get("busy", "n/a")), ("npipe_ok", pipe.get("ok", "n/a")),
         ("status", _status(st, "CONNECT")))
    rt5, rt500 = (st["runtime"].get(key, {}) for key in ("rt5", "rt500"))
    _row("P0-12 rt5", ("n", rt5.get("n", 0)), ("", "gap_ms " + _stats(rt5.get("gaps", []), "p50", "p99")),
         ("", "rt500 gap_ms " + _stats(rt500.get("gaps", []), "p50", "p99")),
         ("dup_rate_x", _f(rt500.get("dup_rate", 0))), ("post_phase_calls", st["post_phase_calls"]),
         ("rt1_available", _yn(st["run_time_available"])), ("status", _status(st, "RUNTIME_MS")))
    duration = max(_clock() - st["started"], .000001)
    hlast = st["startup_last"]
    _row("P0-13 handlebar", ("total", st["hb_count"]),
         ("startup_burst", "%d/%s" % (st["startup_burst"], _f(_ms(st["hb_first"], hlast) if hlast is not None else 0))),
         ("is_last_bar", "present" if st["layers"]["is_last_bar"] else "missing"), ("true", st["hb_true"]),
         ("", "cost_us " + _stats(st["hb_us"], "p50", "p99")), ("rate_per_s", _f(st["hb_count"] / duration)))
    after = st["after_first"]
    _row("P0-14 after_init", ("called", _yn(after is not None)),
         ("thread_same", _yn(st["after_thread"] == st["init_thread"] if after is not None else None)),
         ("t_ms", _f(_ms(st["init_end"], after)) if after is not None and st["init_end"] is not None else "n/a"),
         ("before_first_timer", _yn(after < st["timer_first"] if after is not None and st["timer_first"] is not None
                                  else None)),
         ("before_first_handlebar", _yn(after < st["hb_first"] if after is not None and st["hb_first"] is not None
                                       else None)))
    _row("P0-15 exc", ("continued", _yn(st["exc"].get("continued"))), ("fires_after", st["exc"].get("after", 0)),
         ("status", _status(st, "EXCEPTION")))
    _p("P0-16 see STOP block (state=%s)" % ("stopped" if st["stopped"] else "not_stopped"))


def _summary(st, reason):
    if st["summary"]:
        return
    st["summary"] = True
    peer = _peer_snapshot() if _peer_alive() else {}
    c, whole = st["connect"], st["whole"]
    _prev_step(st, force=True)
    _p("===== SUMMARY gen=%d v=1 reason=%s (paste into Issue #4) =====" % (st["gen"], reason))
    env = (("tcp_enforced", "suspect"),) if c.get("suspect") else ()
    _row("env", ("python", ".".join(str(v) for v in sys.version_info[:3])), ("bits", struct.calcsize("P") * 8),
         ("platform", sys.platform), ("session", st["session"]), ("tick_activity", st["tick_activity"]),
         ("do_back_test", False), ("init_ms", _f(st["init_ms"])), ("init_thread", st["init_thread"]),
         ("accounts", len(st["accounts"])), ("peer", "alive:gen=%d" % peer["gen"] if peer else "none"),
         ("run_s", _f(_clock() - st["started"])), *env)
    _summary_forms(st)
    _summary_host(st, peer)
    _summary_io(st)
    _row("P-05 gil_ctrl", ("", "lag_ms " + _stats(st["lag"], "p50", "p99", "max", "n")), ("status", _status(st, "GIL")))
    count = whole.get("count", 0)
    _row("whole", ("codes", list(WHOLE_QUOTE_CODES)), ("sync_first", _yn(whole.get("sync"))), ("cb", count),
         ("avg_syms", _f(whole.get("symbols", 0) / max(1, count))),
         ("", "copy_us " + _stats(whole.get("copy", []), "p50", "p99")),
         ("peer_after_main_unsub", whole.get("after_main", "n/a")),
         ("foreign_unsub", "%s/%s" % (whole.get("foreign", "n/a"), whole.get("foreign_recv", "n/a"))))
    ct = peer.get("counters", {})
    _row("peer", ("gen", peer.get("gen", "none")), ("", "timer_gap"), ("p99", _f(ct.get("gap_p99", 0))),
         ("max", _f(ct.get("gap_max", 0))), ("stalls_200ms", ct.get("stalls", 0)),
         ("callbacks", _callback_counts(ct.get("callbacks", {}))), ("caches_read", ct.get("caches_read", 0)))
    _p(_XREF)
    _decision(st, c)
    _p("===== END SUMMARY gen=%d =====" % st["gen"])
    st["prev"].clear()


def _stop_resources(st, C):
    p = st["phase_state"]
    if p is not None:
        if st["phase"] == 8:
            _send_cleanup(st, "whole_cleanup")
        elif st["phase"] == 9:
            _send_cleanup(st, "read_cache_off")
        elif st["phase"] == 10:
            _send_cleanup(st, "work_off")
        elif st["phase"] == 4 and p.get("index", 0) in (6, 7):
            _send_cleanup(st, "report_shared", cleanup=True)
        if st["phase"] == 7:
            for name in ("tcp_ok", "tcp_refused", "tcp_blackhole"):
                _close_tcp(st["connect"], st["connect"].get(name, {}), loopback=name != "tcp_blackhole")
    st["phase_state"] = None
    _smoke_cancel(st, force=True)
    if st["smoke"].get("submitted") and not st["smoke"].get("canceled"):
        _p("smoke_cancel unresolved=yes check_simulation_orders=yes")
    for kind, objects, release in (
        ("cancel", [t for t in st["timers"] if t is not st["zombie"] and t["name"] and not t.get("released")],
         lambda t: _release_timer(st, t, C)),
        ("unsub", sorted(st["subs"] - {st["zombie_sub"]}), lambda sid: _drop_sub(st, sid, C)),
    ):
        for obj in objects:
            start = _clock()
            ret, ok = release(obj)
            us = _ms(start) * 1000
            st["stop_ops"].append((kind, ok, us))
            _row("stop_op", ("op", kind), ("target", obj["name"] if kind == "cancel" else obj),
                 ("ret", ret), ("us", _f(us)))


def stop(ContextInfo):
    st = _lookup(ContextInfo)
    if st is None or st["stopped"]:
        return
    st["closing"] = st["stopped"] = True
    st["stop_at"] = _clock()
    st["at_stop"] = (st["zombie_fires"], st["zombie_quotes"], st["old_hooks"])
    _p("===== STOP gen=%d =====" % st["gen"])
    _stop_resources(st, ContextInfo)
    try:
        query = "ok:%d" % len(_trade_detail(st, ContextInfo, "ACCOUNT")) if st["accounts"] else "n/a"
    except Exception as exc:
        query = _err(exc)
    counts = []
    for kind in ("cancel", "unsub"):
        ops = [(ok, us) for key, ok, us in st["stop_ops"] if key == kind]
        counts.extend(((kind + "_in_stop", "%d/%d" % (sum(ok for ok, _ in ops), len(ops))),
                       (kind + "_us_max", _f(max([us for _, us in ops] or [0])))))
    thread = threading.get_ident()
    _row("P0-16", ("stop_thread", thread), ("same_thread_as_init", _yn(thread == st["init_thread"])),
         ("same_context_object", _yn(st["C"] is ContextInfo)), *counts, ("readonly_query_in_stop", query))
    zombie = st["zombie"] or {}
    _row("P0-6", ("zombie_left", _ret(zombie.get("id"))), ("name", zombie.get("name") or "none"),
         ("zombie_sub", st["zombie_sub"] if st["zombie_sub"] is not None else "none"),
         ("", "(next run reports prev_zombie_*)"))
    _p("===== END STOP gen=%d =====" % st["gen"])
    if st["summary"]:
        _row("runtime_tail", ("post_phase_calls", st["post_phase_calls"]))
    _summary(st, "stop")
