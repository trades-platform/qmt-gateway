# -*- coding: utf-8 -*-
"""Phase 0 companion probe. Paste into a separate QMT strategy in the same process.

Run before probe_coop_timer.py. Keep both summaries; set PEER_BLOCK_INIT_S only
for the deliberate startup stall case. This strategy never submits orders.
"""

import datetime
import sys
import threading
import time
from collections import deque

PEER_TIMER_MS = 50
PEER_BLOCK_INIT_S = 0
PEER_WORK_MS = 100
PEER_READ_CACHE = True
PEER_REPORT_S = 60
ACCOUNTS = []

_clock = time.perf_counter
_wall = time.time
_cpu = time.process_time
_sleep = time.sleep
_PGEN = None
_OWNER = object()
_KINDS = ("order", "deal", "account", "position", "orderError", "cancelError")
_CACHES = ("order", "deal", "ordererror")


def _busy(ms):
    end = _clock() + ms / 1000.0
    while _clock() < end:
        pass


def _p(msg):
    line = "[PROBE_COOP_PEER] " + str(msg).replace("\r", " ").replace("\n", " ")
    print(line if len(line) <= 400 else line[:395] + "...+1")


def _csv(items, limit=170):
    items = list(items)
    for n in range(len(items), -1, -1):
        remaining = len(items) - n
        text = ",".join(items[:n]) + ("+%d" % remaining if remaining else "")
        if len(text) <= limit:
            return text or "-"
    return "-"


def _safe_attr(obj, name, default=None):
    try:
        return getattr(obj, name, default)
    except Exception:
        return default


def _g(name):
    builtins = globals().get("__builtins__")
    return globals().get(name) or (builtins.get(name) if isinstance(builtins, dict) else _safe_attr(builtins, name))


def _layer_fn(C, name):
    for layer, obj in (("C", C), ("CTX", _safe_attr(C, "context"))):
        fn = _safe_attr(obj, name)
        if callable(fn):
            return layer, fn
    fn = _g(name)
    return ("G", fn) if callable(fn) else ("-", None)


def _c_attr(C, name):
    return _layer_fn(C, name)[1]


def _mask_account(acc):
    value = str(acc or "")
    return "*" * len(value) if len(value) <= 4 else value[:2] + "*" * (len(value) - 4) + value[-2:]


def _registry():
    reg = _safe_attr(sys, "_qgw_probe_coop")
    if not isinstance(reg, dict):
        reg = sys._qgw_probe_coop = dict(gen=0, states={}, bus={}, zombie={}, peer_gen=0, peer_states={})
    return reg


def _lookup(C):
    reg = _registry()
    local = reg["peer_states"].get(_PGEN)
    if local is not None and local["C"] is C:
        return local
    for st in reg["peer_states"].values():
        if st["owner"] is _OWNER and st["C"] is C:
            return st
    return local


def _active(st):
    return st is not None and not st["stopped"] and st["gen"] == _registry()["peer_gen"]


def _id(value):
    return type(value) is int and value >= 0


def _yn(value):
    return "n/a" if value is None else ("yes" if value else "no")


def _pct(ordered, q):
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))] if ordered else 0.


def _timer(st, name, cb, ms):
    fn = _c_attr(st["C"], "schedule_run")
    if fn is not None:
        when = datetime.datetime.fromtimestamp(_wall() + ms / 1000.0)
        try:
            return fn(cb, when, -1, datetime.timedelta(milliseconds=ms), name)
        except TypeError:
            return fn(cb, when, -1, ms, name)
    return None


def _cancel(st, timer_id, name):
    if not name:
        return
    targets = (timer_id, name) if _id(timer_id) else (name,)
    for target in targets:
        for api in ("cancel_schedule_run", "cancel_scheduled_run"):
            fn = _c_attr(st["C"], api)
            if fn is not None:
                try:
                    ret = fn(target)
                    if ret is not False and not (type(ret) is int and ret < 0):
                        return
                except Exception:
                    pass


def _shared_cleanup(st):
    _cancel(st, st["shared_id"], st["shared_name"])
    st["shared_id"] = st["shared_name"] = None


def _whole_cleanup(st):
    fn = _c_attr(st["C"], "unsubscribe_quote")
    if fn is not None and _id(st["whole_sid"]):
        ret = fn(st["whole_sid"])
        if ret is False or (type(ret) is int and ret < 0):
            # Keep the ID for a later retry, unless a foreign unsubscribe already did the work.
            if st["foreign_unsub"] is not False:
                return False
    st["whole_sid"] = None
    return True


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


def _read_one(st, kind):
    C = st["C"]
    layer, fn = _layer_fn(C, "get_%s_callback_cache" % kind)
    if fn is None:
        return "missing", []
    rows = []
    forms = ((rows, C), (C,), (rows,), ()) if layer == "G" else ((rows,), (), (rows, C), (C,))
    for args in forms[:-1]:
        try:
            ret = fn(*args)
            break
        except TypeError:
            continue
    else:
        ret = fn(*forms[-1])
    if rows:
        return "inplace", rows
    if isinstance(ret, (list, tuple)):
        return type(ret).__name__, list(ret)
    if isinstance(ret, dict):
        return "dict", [ret] if _item_keys(ret) else list(ret.values())
    return "inplace" if ret is None else type(ret).__name__, rows


def _read_caches(st):
    st["cache_reads"] += 1
    snapshot = {}
    for kind in _CACHES:
        try:
            form, rows = _read_one(st, kind)
        except Exception as exc:
            snapshot[kind] = ("err:%s" % type(exc).__name__, 0, [])
            continue
        keys = [key for row in rows for key in _cache_keys(row)][:200]
        st["cache_items"] += len(rows)
        st["cache_keys"].update(keys)
        if len(st["cache_keys"]) > 400:
            st["cache_keys"] = set(keys)
        snapshot[kind] = (form, len(rows), keys)
    return snapshot


def _publish(st, stats=False):
    if stats:
        gaps = sorted(st["gaps"])
        st["gap_p99"], st["gap_max"] = _pct(gaps, .99), max(gaps or [0])
    counters = dict(init_thread=st["init_thread"], after_thread=st["after_thread"],
                    timer_thread=st["timer_thread"], handlebar_thread=st["handlebar_thread"],
                    gap_p99=st["gap_p99"], gap_max=st["gap_max"], stalls=st["stalls"],
                    callbacks=dict(st["callbacks"]), accounts_seen=sorted(st["accounts_seen"]),
                    caches_read=st["cache_reads"], cache_items=st["cache_items"], handlebar=st["handlebar"])
    _registry()["bus"]["peer"] = dict(
        gen=st["gen"], alive_wall=_wall(), timer_id=st["timer_id"], timer_name=st["timer_name"], counters=counters,
        work_windows=list(st["work_windows"]), block_window=st["block_window"], stopped=st["stopped"],
    )


def _exec_cmd(st, op, args):
    now = _clock()
    if op == "reg_shared":
        _shared_cleanup(st)
        st["shared_count"] = 0
        name = st["shared_name"] = "qgwprobe:shared"

        def shared(*args):
            if _active(st):
                st["shared_count"] += 1

        st["shared_id"] = _timer(st, name, shared, 20)
        return dict(id=st["shared_id"] if _id(st["shared_id"]) else None, name=name)
    if op == "report_shared":
        count = st["shared_count"]
        if args.get("tested") in ("name", "id") and isinstance(args.get("baseline"), int):
            st["shared_killed_" + args["tested"]] = count == args["baseline"]
        if args.get("cleanup"):
            _shared_cleanup(st)
        return count
    if op == "whole_sub":
        if not _whole_cleanup(st):
            raise RuntimeError("previous subscription still registered")
        st["whole_count"] = 0

        def quote(*args):
            if _active(st):
                st["whole_count"] += 1

        fn = _c_attr(st["C"], "subscribe_whole_quote")
        if fn is None or _c_attr(st["C"], "unsubscribe_quote") is None:
            raise AttributeError("whole quote API")
        sid = fn(args["codes"], quote)
        st["whole_sid"] = sid if _id(sid) else None
        return st["whole_sid"]
    if op == "whole_report":
        baseline = args.get("baseline")
        tested = args.get("tested")
        if isinstance(baseline, int) and tested in ("main", "foreign"):
            st["main_unsub" if tested == "main" else "foreign_unsub"] = st["whole_count"] > baseline
        return st["whole_count"]
    if op == "whole_cleanup":
        return _whole_cleanup(st)
    if op == "read_cache_on":
        if not PEER_READ_CACHE:
            raise RuntimeError("cache reads disabled")
        snapshot = _read_caches(st)
        st["cache_request"] = None if args.get("once") else (args.get("owner"), args.get("until", _wall() + 10))
        st["next_cache"] = now + .5
        # Account identities are for comparison on the in-process bus only.
        return dict(gen=st["gen"], accounts=st["accounts"], caches=snapshot)
    if op == "read_cache_off":
        st["cache_request"] = None
        if args.get("peer_gen") == st["gen"]:
            st["destructive_votes"] += args.get("destructive_votes", 0)
    elif op == "work_on":
        st["work_request"] = (args.get("owner"), args.get("until", _wall() + 20))
        st["next_work"] = now
    elif op == "work_off":
        st["work_request"] = None
    elif op == "report":
        _publish(st, stats=True)
        return _registry()["bus"]["peer"]["counters"]
    else:
        raise ValueError("unknown command")
    return None


def _poll(st, now):
    reg = _registry()
    bus = reg["bus"]
    command = bus.get("cmd", {})
    seq = command.get("seq", 0)
    if seq > st["last_seq"]:
        st["last_seq"] = seq
        op = command["op"]
        try:
            args = command["args"]
            if "deadline_wall" in args and _wall() > args["deadline_wall"]:
                result, ok = "peer_timeout", False
            else:
                result, ok = _exec_cmd(st, op, args), True
        except Exception as exc:
            result, ok = type(exc).__name__, False
        history = bus.setdefault("ack", {})
        history[seq] = dict(ok=ok, result=result, t=_wall())
        for old in sorted(history)[:-32]:
            del history[old]
        st["commands"][op] = ok
    for key in ("cache_request", "work_request"):
        request = st[key]
        if request is not None and (request[0] not in (None, reg["gen"]) or _wall() >= request[1]):
            st[key] = None
    if st["cache_request"] is not None and now >= st["next_cache"]:
        _read_caches(st)
        st["next_cache"] = now + .5
    if st["work_request"] is not None and now >= st["next_work"]:
        start = _wall()
        st["work_windows"].append((start, None))
        _publish(st)
        try:
            _busy(PEER_WORK_MS)
        finally:
            st["work_windows"][-1] = (start, _wall())
        st["next_work"] = now + 1


def _tick(st):
    if not _active(st) or not st["lock"].acquire(False):
        return
    try:
        now = _clock()
        st["timer_thread"] = threading.get_ident()
        previous = st["last_tick"]
        if previous is not None:
            gap = (now - previous) * 1000
            st["gaps"].append(gap)
            st["stalls"] += int(gap >= 200)
        st["last_tick"] = now
        st["timer_n"] += 1
        _poll(st, now)
        stats = now >= st["next_stats"]
        _publish(st, stats=stats)
        if stats:
            st["next_stats"] = now + 1
        if now >= st["next_report"]:
            _summary(st, "periodic")
            st["next_report"] = now + PEER_REPORT_S
    finally:
        st["lock"].release()


def init(ContextInfo):
    global _PGEN
    if _safe_attr(ContextInfo, "do_back_test", False):
        _p("refused do_back_test=True")
        return
    reg = _registry()
    _PGEN = reg["peer_gen"] = reg["peer_gen"] + 1
    now, bus = _clock(), reg["bus"]
    configured = [a for a, _ in ACCOUNTS] if ACCOUNTS else [globals().get("account")]
    accounts = tuple(sorted({str(acc).strip() for acc in configured if acc} - {""}))
    st = dict(C=ContextInfo, gen=_PGEN, owner=_OWNER, init_thread=threading.get_ident(),
              after_thread=None, handlebar_thread=None,
              timer_thread=None, handlebar=0, block_window=None, stopped=False, lock=threading.Lock(),
              timer_name="qgwprobe:peer:%d" % _PGEN, timer_id=None, timer_iv=PEER_TIMER_MS,
              timer_n=0, gaps=deque(maxlen=1200), gap_p99=0, gap_max=0, stalls=0, last_tick=None,
              next_report=now + PEER_REPORT_S, next_stats=now, last_seq=bus.get("seq", 0), commands={},
              callbacks=dict.fromkeys(_KINDS, 0), accounts=accounts,
              accounts_seen={_mask_account(acc) for acc in accounts},
              cache_request=None, cache_reads=0, cache_items=0, cache_keys=set(), destructive_votes=0,
              work_request=None, work_windows=deque(maxlen=64), shared_name=None, shared_id=None, shared_count=0,
              shared_killed_name=None, shared_killed_id=None, whole_sid=None, whole_count=0, main_unsub=None,
              foreign_unsub=None, post_phase_calls=0, init_wall=_wall(), after_ms=None)
    reg["peer_states"][_PGEN] = st
    for old in sorted(reg["peer_states"])[:-8]:
        del reg["peer_states"][old]
    if PEER_BLOCK_INIT_S > 0:
        start = _wall()
        st["block_window"] = (start, None)
        _publish(st)
        _busy(PEER_BLOCK_INIT_S * 1000)
        st["block_window"] = (start, _wall())

    def tick(*args):
        _tick(st)

    try:
        st["timer_id"] = _timer(st, st["timer_name"], tick, PEER_TIMER_MS)
    except Exception:
        pass
    if not _id(st["timer_id"]):
        _cancel(st, st["timer_id"], st["timer_name"])
        st["timer_iv"] = 1000
        fn = _c_attr(ContextInfo, "run_time")
        if fn is not None:
            try:
                fn("probe_coop_peer_tick", "1nSecond", "2020-01-01 09:00:00")
            except Exception as exc:
                _p("run_time err=%s" % type(exc).__name__)
    _publish(st)


def probe_coop_peer_tick(ContextInfo):
    st = _lookup(ContextInfo)
    if not _active(st):
        if st is not None:
            st["post_phase_calls"] += 1
        return
    _tick(st)


def after_init(ContextInfo):
    st = _lookup(ContextInfo)
    if _active(st):
        st["after_thread"] = threading.get_ident()
        st["after_ms"] = (_wall() - st["init_wall"]) * 1000


def handlebar(ContextInfo):
    st = _lookup(ContextInfo)
    if _active(st):
        st["handlebar_thread"] = threading.get_ident()
        st["handlebar"] += 1


def _event(C, kind, item):
    st = _lookup(C)
    if _active(st):
        st["callbacks"][kind] += 1
        acc = _safe_attr(item, "m_strAccountID") or _safe_attr(item, "accountID")
        if acc:
            st["accounts_seen"].add(_mask_account(acc))


def account_callback(ContextInfo, accountInfo):
    _event(ContextInfo, "account", accountInfo)


def order_callback(ContextInfo, orderInfo):
    _event(ContextInfo, "order", orderInfo)


def deal_callback(ContextInfo, dealInfo):
    _event(ContextInfo, "deal", dealInfo)


def position_callback(ContextInfo, positionInfo):
    _event(ContextInfo, "position", positionInfo)


def orderError_callback(ContextInfo, orderArgs, errMsg):
    _event(ContextInfo, "orderError", orderArgs)


def cancelError_callback(ContextInfo, cancelArgs, errMsg):
    _event(ContextInfo, "cancelError", cancelArgs)


def _summary(st, reason):
    _p("===== SUMMARY peer_gen=%d reason=%s =====" % (st["gen"], reason))
    tids = [st[key] for key in ("init_thread", "after_thread", "timer_thread", "handlebar_thread")]
    window = st["block_window"]
    duration = window[1] - window[0] if window and window[1] is not None else 0
    _p("threads init=%s after_init=%s timer=%s handlebar=%s same=%s init_block_s=%.2f window=%s" %
       tuple(tids + [_yn(len(set(t for t in tids if t is not None)) == 1), duration,
                     "%.2f,%.2f" % window if window and window[1] is not None else "n/a"]))
    gaps = sorted(st["gaps"])
    _p("timer iv=%dms n=%d gap_ms p50=%.2f p99=%.2f max=%.2f stalls_200ms=%d" %
       (st["timer_iv"], st["timer_n"], _pct(gaps, .5), _pct(gaps, .99), max(gaps or [0]), st["stalls"]))
    _p("callbacks %s accounts_seen=%s" % (
        " ".join("%s=%d" % (k, st["callbacks"][k]) for k in _KINDS), _csv(sorted(st["accounts_seen"]))))
    _p("caches reads=%d items=%d destructive_votes=%d keys=%d" %
       (st["cache_reads"], st["cache_items"], st["destructive_votes"], len(st["cache_keys"])))
    _p("cmds=%s shared_killed_by_name=%s by_id=%s whole_after_main_unsub=%s after_foreign_unsub=%s" %
       (_csv("%s:%s" % (op, "ok" if ok else "err") for op, ok in sorted(st["commands"].items())),
        _yn(st.get("shared_killed_name")), _yn(st.get("shared_killed_id")),
        _yn(st["main_unsub"]), _yn(st["foreign_unsub"])))
    _p("===== END SUMMARY peer_gen=%d =====" % st["gen"])


def stop(ContextInfo):
    st = _lookup(ContextInfo)
    if st is None or st["stopped"]:
        return
    st["stopped"] = True
    _cancel(st, st["timer_id"], st["timer_name"])
    _shared_cleanup(st)
    try:
        _whole_cleanup(st)
    except Exception as exc:
        _p("unsubscribe err=%s" % type(exc).__name__)
    if st["gen"] == _registry()["peer_gen"]:
        _publish(st, stats=True)
    _summary(st, "stop")
