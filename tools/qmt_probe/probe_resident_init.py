# -*- coding: utf-8 -*-
"""Step-0 resident init() probe for Issue #4 (paste into big-QMT Strategy Editor; CPython 3.6, zero deps).

Blocks inside init(ContextInfo) for DURATION_S seconds -- exactly like qmt_agent dispatch_mode="resident" -- and
verifies on the real terminal:

  (a) the init loop keeps running without starvation (tick sleep jitter p50/p95/p99/max every 10s);
  (b) the engine never force-interrupts / crashes the blocked init;
  (c) whether handlebar or a run_time timer is still dispatched while init blocks;
  (d) whether subscribe_quote / subscribe_whole_quote callbacks fire while init blocks vs live get_full_tick changes;
  (e) Stop / rerun semantics: stop() thread vs init thread, whether stop() receives the SAME ContextInfo object as
      init, BaseException delivered into init, and generation replacement through sys._qgw_probe_gen;
  (f) set_auto_trade_callback + get_order/deal/ordererror_callback_cache signatures, destructive vs cumulative reads,
      item fields (optional far-limit order smoke, OFF by default, auto-cancelled);
  (g) latency baselines (p50/p99 ms over SUCCESSFUL calls only) of common host calls for the Issue #4 table;
  (h) npipe_selftest: a local named pipe loopback inside the QMT process (built-in _winapi server + the agent's
      SyncNamedPipeTransport when importable, else an inline _winapi client) -- the npipe:// fallback admission gate.

Every generation keeps its own state in sys._qgw_probe_states[gen], so a rerun never corrupts the previous or the
next run. Backtest mode is refused (no 300s UI freeze). Paste the "[PROBE_RESIDENT] ===== SUMMARY" block into #4.
"""

import os
import struct
import sys
import threading
import time

DURATION_S = 300  # use 60 for a quick smoke run
TICK_S = 0.2
REPORT_EVERY_S = 10.0
QUOTE_SYMBOLS = ["600000.SH", "000001.SZ"]
WHOLE_QUOTE_CODES = []  # e.g. ["SH", "SZ"]; empty skips the whole-market subscription (storm disturbs (a))
ACCOUNTS = []  # e.g. [("8880001", "STOCK")]; empty -> auto-detect the panel-injected account/accountType
HOST_CALL_SAMPLES = 20
REGISTER_RUN_TIME = True
NPIPE_SELFTEST = True  # (h) named pipe loopback; prints skipped(non-win32) off Windows

ENABLE_ORDER_SMOKE = False  # set True only on a simulation account after manual confirmation
SMOKE_SYMBOL = "600000.SH"
SMOKE_PRICE = 1.00
SMOKE_QTY = 100
SMOKE_TAG = "Q000000002R"

_TAG = "[PROBE_RESIDENT]"
_KEY_FIELDS = (
    "m_strAccountID",
    "m_nAccountType",
    "m_strOrderSysID",
    "m_strRemark",
    "m_nOrderStatus",
    "m_nVolumeTraded",
    "m_nVolumeTotal",
    "m_strTradeID",
    "m_strInstrumentID",
    "m_strExchangeID",
    "m_strCancelInfo",
    "m_strErrorMsg",
    "errMsg",
    "userOrderId",
    "remark",
    "orderCode",
    "accountID",
)


def _p(msg):
    try:
        print("%s %s" % (_TAG, msg))
    except Exception:
        pass


def _new_state(gen, ctx):
    return {
        "gen": gen,
        "init_ctx": ctx,
        "init_thread": None,
        "stop_called": 0,
        "stop_thread": None,
        "stop_same_ctx": None,
        "stop_flag": False,
        "base_exception": None,
        "exception": None,
        "superseded": False,
        "handlebar_calls": 0,
        "handlebar_thread": None,
        "timer_calls": 0,
        "timer_thread": None,
        "quote_cb": 0,
        "quote_cb_thread": None,
        "whole_cb": 0,
        "whole_cb_thread": None,
        "full_tick_changes": 0,
        "ticks": 0,
        "jitter_all": [],
        "cache": {},
        "host_ms": {},
        "host_err": {},
        "forms": {},
        "subs": [],
        "accounts": [],
        "summary_printed": False,
        "started_at": None,
        "ended_at": None,
        "npipe": None,
    }


def _states():
    states = getattr(sys, "_qgw_probe_states", None)
    if not isinstance(states, dict):
        states = {}
        setattr(sys, "_qgw_probe_states", states)
    return states


def _current_state():
    gen = getattr(sys, "_qgw_probe_gen", None)
    return _states().get(gen)


def _pct(values, q):
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * q))
    return ordered[idx]


def _stats(values):
    return "p50=%.2f p95=%.2f p99=%.2f max=%.2f n=%d" % (
        _pct(values, 0.50),
        _pct(values, 0.95),
        _pct(values, 0.99),
        max(values) if values else 0.0,
        len(values),
    )


def _safe_attr(obj, name, default=None):
    """GBK-safe attribute read: broken host strings raise UnicodeDecodeError on access."""
    try:
        return getattr(obj, name, default)
    except Exception as exc:
        return "<%s>" % type(exc).__name__


def _g(name):
    fn = globals().get(name)
    if fn is None:
        try:
            import builtins

            fn = getattr(builtins, name, None)
        except Exception:
            fn = None
    return fn


def _ctx_layers(C):
    layers = []
    gc = globals().get("C")
    for obj in (C, _safe_attr(C, "context"), gc, _safe_attr(gc, "context") if gc is not None else None):
        if obj is None or isinstance(obj, str):
            continue
        if not any(obj is seen for seen in layers):
            layers.append(obj)
    return layers


def _c_attr(C, *names):
    """Find a host method on ContextInfo, ContextInfo.context, global C or C.context (first hit wins)."""
    for obj in _ctx_layers(C):
        for name in names:
            fn = _safe_attr(obj, name)
            if callable(fn):
                return fn
    return None


def _resolve_form(st, label, fn, forms):
    """Probe the working positional signature once (TypeError -> next form); returns args or None."""
    for args in forms:
        try:
            fn(*args)
            st["forms"][label] = len(args)
            return args
        except TypeError:
            continue
        except Exception as exc:
            st["host_err"][label] = st["host_err"].get(label, 0) + 1
            _p("(g) %s probe error=%r" % (label, exc))
            return None
    _p("(g) %s: no matching signature among %d forms" % (label, len(forms)))
    return None


def _time_call(st, label, fn, args, kwargs=None):
    """Time one call; only SUCCESSFUL calls enter the latency baseline, failures are counted separately."""
    t0 = time.perf_counter()
    try:
        fn(*args, **(kwargs or {}))
    except Exception as exc:
        st["host_err"][label] = st["host_err"].get(label, 0) + 1
        if st["host_err"][label] <= 3:
            _p("(g) %s error=%r" % (label, exc))
        return False
    st["host_ms"].setdefault(label, []).append((time.perf_counter() - t0) * 1000.0)
    return True


def _account_type_name(raw):
    if isinstance(raw, int) and not isinstance(raw, bool):
        return "CREDIT" if raw == 3 else "STOCK"
    text = str(raw or "").upper()
    return "CREDIT" if ("CREDIT" in text or text == "3") else "STOCK"


def _resolve_accounts():
    if ACCOUNTS:
        return [(str(a), str(t)) for a, t in ACCOUNTS]
    acc = globals().get("account")
    if acc:
        return [(str(acc).strip(), _account_type_name(globals().get("accountType")))]
    return []


# ---- (g) host call baselines ----


def _baseline_host_calls(st, C, phase):
    gtd = _g("get_trade_detail_data")
    for acc, atype in st["accounts"]:
        for dtype in ("ACCOUNT", "POSITION", "ORDER", "DEAL"):
            if gtd is None:
                break
            label = "get_trade_detail_data(%s)" % dtype
            args = _resolve_form(st, label, gtd, ((acc, atype, dtype, C), (acc, atype, dtype)))
            if args is None:
                continue
            for _i in range(HOST_CALL_SAMPLES):
                _time_call(st, label, gtd, args)
    syms = list(QUOTE_SYMBOLS)
    gft = _c_attr(C, "get_full_tick")
    if gft is not None and syms:
        label = "get_full_tick(%d)" % len(syms)
        args = _resolve_form(st, label, gft, ((syms,),))
        for _i in range(HOST_CALL_SAMPLES if args is not None else 0):
            _time_call(st, label, gft, args)
    gid = _c_attr(C, "get_instrument_detail", "get_instrumentdetail")
    if gid is not None and syms:
        args = _resolve_form(st, "get_instrument_detail", gid, ((syms[0],),))
        for _i in range(HOST_CALL_SAMPLES if args is not None else 0):
            _time_call(st, "get_instrument_detail", gid, args)
    if syms:
        _baseline_market_data(st, C, syms[0])
    _p("(g) baseline phase=%s done" % phase)


def _baseline_market_data(st, C, sym):
    label = "get_market_data(1d,20)"
    gmd = _c_attr(C, "get_market_data_ex")
    n = max(1, HOST_CALL_SAMPLES // 4)
    if gmd is not None:
        args = _resolve_form(st, label, gmd, (([], [sym], "1d", "", "", 20, "none", True),))
        if args is not None:
            for _i in range(n):
                _time_call(st, label, gmd, args)
            return
        kwargs = {"period": "1d", "count": 20}
        try:
            gmd([], [sym], **kwargs)
            st["forms"][label] = "ex(kwargs)"
            for _i in range(n):
                _time_call(st, label, gmd, ([], [sym]), kwargs)
            return
        except Exception as exc:
            st["host_err"][label] = st["host_err"].get(label, 0) + 1
            _p("(g) get_market_data_ex kwargs error=%r" % (exc,))
    legacy = _c_attr(C, "get_market_data")
    if legacy is not None:
        kwargs = {"stock_code": [sym], "period": "1d", "count": 20}
        try:
            legacy([], **kwargs)
            st["forms"][label] = "legacy(kwargs)"
            for _i in range(n):
                _time_call(st, label, legacy, ([],), kwargs)
        except Exception as exc:
            st["host_err"][label] = st["host_err"].get(label, 0) + 1
            _p("(g) get_market_data error=%r" % (exc,))


# ---- (c)/(d) callbacks ----


def handlebar(ContextInfo):
    st = _current_state()
    if st is None:
        return
    st["handlebar_calls"] += 1
    if st["handlebar_thread"] is None:
        st["handlebar_thread"] = threading.get_ident()
        _p("(c) handlebar dispatched thread=%s init_thread=%s" % (st["handlebar_thread"], st["init_thread"]))


def probe_resident_timer(ContextInfo):
    st = _current_state()
    if st is None:
        return
    st["timer_calls"] += 1
    if st["timer_thread"] is None:
        st["timer_thread"] = threading.get_ident()
        _p("(c) run_time timer dispatched thread=%s" % st["timer_thread"])


def _make_quote_cb(st):
    def _on_quote(datas):
        st["quote_cb"] += 1
        if st["quote_cb_thread"] is None:
            st["quote_cb_thread"] = threading.get_ident()
            _p("(d) subscribe_quote callback fired thread=%s init_thread=%s" % (
                st["quote_cb_thread"], st["init_thread"]
            ))

    return _on_quote


def _make_whole_cb(st):
    def _on_whole(datas):
        st["whole_cb"] += 1
        if st["whole_cb_thread"] is None:
            st["whole_cb_thread"] = threading.get_ident()
            _p("(d) subscribe_whole_quote callback fired thread=%s count=%s" % (
                st["whole_cb_thread"],
                len(datas) if isinstance(datas, dict) else "?",
            ))

    return _on_whole


def _valid_sid(sid):
    return isinstance(sid, int) and not isinstance(sid, bool) and sid >= 0


def _subscribe(st, C):
    sub = _c_attr(C, "subscribe_quote")
    cb = _make_quote_cb(st)
    if sub is not None:
        for sym in QUOTE_SYMBOLS:
            sid = None
            for args in ((sym, "tick", "none", "dict", cb), (sym, "tick", "none", cb)):
                try:
                    sid = sub(*args)
                    break
                except TypeError:
                    continue
                except Exception as exc:
                    _p("(d) subscribe_quote(%s) error=%r" % (sym, exc))
                    break
            _p("(d) subscribe_quote(%s) -> %r%s" % (sym, sid, "" if _valid_sid(sid) else " (INVALID)"))
            if _valid_sid(sid):
                st["subs"].append(sid)
    whole = _c_attr(C, "subscribe_whole_quote")
    if WHOLE_QUOTE_CODES and whole is not None:
        try:
            sid = whole(list(WHOLE_QUOTE_CODES), _make_whole_cb(st))
            _p("(d) subscribe_whole_quote(%r) -> %r" % (WHOLE_QUOTE_CODES, sid))
            if _valid_sid(sid):
                st["subs"].append(sid)
        except Exception as exc:
            _p("(d) subscribe_whole_quote error=%r" % (exc,))


def _unsubscribe(st, C):
    unsub = _c_attr(C, "unsubscribe_quote")
    while st["subs"]:
        sid = st["subs"].pop()
        if unsub is not None:
            try:
                unsub(sid)
            except Exception as exc:
                _p("(d) unsubscribe_quote(%r) error=%r" % (sid, exc))


def _tick_fingerprint(C):
    gft = _c_attr(C, "get_full_tick")
    if gft is None:
        return None
    try:
        data = gft(list(QUOTE_SYMBOLS))
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    out = []
    for sym in QUOTE_SYMBOLS:
        t = data.get(sym) or {}
        out.append((sym, t.get("timetag", t.get("time")), t.get("lastPrice"), t.get("volume")))
    return tuple(out)


# ---- (f) trade callback caches ----


def _read_cache(C, name):
    fn = _g(name)
    if fn is None:
        return None, "missing"
    lst = []
    try:
        ret = fn(lst, C)
        if lst:
            return lst, "fn(list, C)"
        return (list(ret) if isinstance(ret, (list, tuple)) else lst), "fn(list, C)"
    except TypeError:
        pass
    except Exception as exc:
        return None, "error=%r" % (exc,)
    try:
        ret = fn(C)
        return (list(ret) if isinstance(ret, (list, tuple)) else []), "fn(C)"
    except Exception as exc:
        return None, "error=%r" % (exc,)


def _describe(obj, depth=0):
    if isinstance(obj, (tuple, list)):
        parts = [_describe(x, depth + 1) for x in list(obj)[:2]] if depth < 1 else []
        return "seq(len=%d, items=[%s])" % (len(obj), "; ".join(parts))
    if isinstance(obj, dict):
        keys = sorted(str(k) for k in obj.keys())
        picked = ["%s=%r" % (k, obj.get(k)) for k in _KEY_FIELDS if k in obj]
        return "dict(%s | keys=%s)" % (", ".join(picked), keys[:60])
    if isinstance(obj, (str, bytes, int, float)):
        return repr(obj)[:200]
    try:
        names = [n for n in dir(obj) if not n.startswith("__")]
    except Exception:
        names = []
    picked = []
    for k in _KEY_FIELDS:
        if k in names:
            picked.append("%s=%r" % (k, _safe_attr(obj, k)))
    prio = [n for n in names if n.startswith(("m_str", "err", "order", "m_n"))]
    rest = [n for n in names if n not in prio]
    return "%s(%s | attrs=%s)" % (type(obj).__name__, ", ".join(picked), (prio + rest)[:60])


def _probe_caches(st, C, label):
    for name in ("get_order_callback_cache", "get_deal_callback_cache", "get_ordererror_callback_cache"):
        first, form = _read_cache(C, name)
        second, _f2 = _read_cache(C, name)
        n1 = len(first) if isinstance(first, list) else -1
        n2 = len(second) if isinstance(second, list) else -1
        entry = st["cache"].setdefault(name, {"form": form, "reads": 0, "items": 0, "destructive_votes": 0})
        entry["form"] = form
        entry["reads"] += 2
        entry["items"] += max(0, n1)
        if n1 > 0 and n2 == 0:
            entry["destructive_votes"] += 1
        if n1 > 0 or label == "start":
            sample = _describe(first[0]) if n1 > 0 else "-"
            _p("(f) %s %s form=%s read1=%d read2=%d sample=%s" % (label, name, form, n1, n2, sample))


def _auto_trade_callback(C):
    fn = _g("set_auto_trade_callback")
    if fn is None:
        _p("(f) set_auto_trade_callback missing")
        return "missing"
    for args, shown in (((C, True), "(C, True)"), ((True,), "(True)")):
        try:
            r = fn(*args)
            _p("(f) set_auto_trade_callback%s -> %r" % (shown, r))
            return "ok%s" % shown
        except TypeError:
            continue
        except Exception as exc:
            return "error=%r" % (exc,)
    return "signature_mismatch"


def _order_smoke(st, C):
    if not ENABLE_ORDER_SMOKE or not st["accounts"]:
        return False
    passorder = _g("passorder")
    if passorder is None:
        _p("(f) smoke skipped: passorder missing")
        return False
    acc = st["accounts"][0][0]
    try:
        passorder(23, 1101, acc, SMOKE_SYMBOL, 11, float(SMOKE_PRICE), SMOKE_QTY, "QGWPROBE", 2, SMOKE_TAG, C)
        _p("(f) smoke passorder sent tag=%s (far limit; cancelled after ~3s)" % SMOKE_TAG)
        return True
    except Exception as exc:
        _p("(f) smoke passorder error=%r" % (exc,))
        return False


def _cancel_smoke(st, C):
    acc, atype = st["accounts"][0]
    gtd = _g("get_trade_detail_data")
    cancel = _g("cancel")
    if gtd is None or cancel is None:
        _p("(f) smoke cancel skipped: get_trade_detail_data/cancel missing -- CANCEL %s MANUALLY" % SMOKE_TAG)
        return
    try:
        try:
            orders = gtd(acc, atype, "ORDER", C)
        except TypeError:
            orders = gtd(acc, atype, "ORDER")
    except Exception as exc:
        _p("(f) smoke order query error=%r -- CANCEL %s MANUALLY" % (exc, SMOKE_TAG))
        return
    for o in orders or []:
        if str(_safe_attr(o, "m_strRemark", "")) != SMOKE_TAG:
            continue
        sysid = str(_safe_attr(o, "m_strOrderSysID", ""))
        try:
            # Host positional order is (order_sys_id, account, account_type, C) (Issue #4 E3/E4).
            _p("(f) smoke cancel(%s) -> %r" % (sysid, cancel(sysid, acc, atype, C)))
        except Exception as exc:
            _p("(f) smoke cancel error=%r -- CANCEL %s MANUALLY" % (exc, SMOKE_TAG))
        return
    _p("(f) smoke order %s not found yet -- verify/cancel manually" % SMOKE_TAG)


# ---- (h) npipe self-test ----

_PROBE_PARKED = []  # (op, handle) whose cancellation never completed: kept alive forever (never use-after-free)
ERROR_IO_PENDING = 997


def _ov_wait(winapi, ov, ms=2000, h=None):
    """Wait for one overlapped op; on timeout cancel -> wait for the event -> only then let it go (W1).

    An op still running 2s after cancel() is parked together with its handle (the caller must not close it).
    """
    if winapi.WaitForSingleObject(ov.event, ms) != 0:
        try:
            ov.cancel()
        except Exception:
            pass
        if winapi.WaitForSingleObject(ov.event, 2000) != 0:
            _PROBE_PARKED.append((ov, h))
        else:
            try:
                ov.GetOverlappedResult(False)
            except Exception:
                pass
        raise RuntimeError("overlapped op timed out after %dms" % ms)
    return ov.GetOverlappedResult(False)


def _ov_settle(winapi, ov, h):
    """Before CloseHandle (W6): cancel -> wait -> GetOverlappedResult; False = parked with ``h`` (never close it)."""
    try:
        ov.cancel()
    except Exception:
        pass
    if winapi.WaitForSingleObject(ov.event, 2000) != 0:
        _PROBE_PARKED.append((ov, h))
        return False
    try:
        ov.GetOverlappedResult(False)
    except Exception:
        pass
    return True


def _ov_finish(winapi, h, ov, err):
    if err == ERROR_IO_PENDING:
        return _ov_wait(winapi, ov, h=h)
    # Completed synchronously: no event wait needed (W3: GetOverlappedResult before getbuffer()).
    return ov.GetOverlappedResult(False)


def _pipe_read_exact(winapi, h, n):
    buf = b""
    while len(buf) < n:
        ov, err = winapi.ReadFile(h, n - len(buf), overlapped=True)
        nbytes, err = _ov_finish(winapi, h, ov, err)
        if err != 0 or nbytes <= 0:
            raise RuntimeError("pipe read failed nbytes=%s err=%s after %d/%d bytes" % (nbytes, err, len(buf), n))
        buf += ov.getbuffer()
    return buf


def _pipe_write_all(winapi, h, data):
    ov, err = winapi.WriteFile(h, data, overlapped=True)
    nbytes, err = _ov_finish(winapi, h, ov, err)
    if err != 0 or nbytes != len(data):
        raise RuntimeError("short pipe write %d/%d err=%s" % (nbytes, len(data), err))


def _frame(payload):
    return struct.pack(">I", len(payload)) + payload


def _npipe_selftest(st):
    """(h) Round-trip one framed ping/pong over a private local pipe without Winsock or builtins.open."""
    res = {"result": "skipped(non-win32)"}
    st["npipe"] = res
    if sys.platform != "win32":
        _p("(h) npipe_selftest skipped(non-win32)")
        return res
    res.update({"bits": struct.calcsize("P") * 8, "client": None, "rtt_ms": None})
    try:
        res["winver"] = ".".join(str(x) for x in tuple(sys.getwindowsversion())[:3])
    except Exception:
        res["winver"] = "?"
    try:
        import ctypes  # noqa: F401 -- reported only: the agent npipe transport itself never needs _ctypes.pyd

        res["ctypes"] = True
    except Exception as exc:
        res["ctypes"] = "missing(%s)" % type(exc).__name__
    try:
        import _winapi
    except Exception as exc:
        res["winapi"] = False
        res["result"] = "FAIL(_winapi unavailable: %r)" % (exc,)
        _p("(h) npipe_selftest %s" % res["result"])
        return res
    res["winapi"] = True
    name = "qgw-probe-%d-%d" % (os.getpid(), st["gen"])
    path = "\\\\.\\pipe\\" + name
    ping = b"qgw-probe-ping"
    pong = b"qgw-probe-pong"
    h = None
    ch = None
    cov = None
    cov_done = False
    transport = None
    parked_before = len(_PROBE_PARKED)
    try:
        h = _winapi.CreateNamedPipe(
            path,
            _winapi.PIPE_ACCESS_DUPLEX | _winapi.FILE_FLAG_OVERLAPPED | 0x00080000,  # FIRST_PIPE_INSTANCE
            0x00000008,  # PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS
            1,
            65536,
            65536,
            50,
            _winapi.NULL,
        )
        cov = _winapi.ConnectNamedPipe(h, overlapped=True)
        t0 = time.perf_counter()
        try:
            from qmt_agent.transport_npipe import SyncNamedPipeTransport
        except Exception:
            SyncNamedPipeTransport = None
        if SyncNamedPipeTransport is not None:
            res["client"] = "SyncNamedPipeTransport"
            transport = SyncNamedPipeTransport(name, max_frame_bytes=65536, io_timeout_s=2.0)
            transport.connect(1.0)
            _ov_wait(_winapi, cov, h=h)
            cov_done = True
            transport.send_frame(ping)
            got = _pipe_read_exact(_winapi, h, 4 + len(ping))
            _pipe_write_all(_winapi, h, _frame(pong))
            reply = transport.recv_frame()
        else:
            res["client"] = "inline_winapi"
            ch = _winapi.CreateFile(
                path,
                0x80000000 | 0x0002,  # GENERIC_READ | FILE_WRITE_DATA
                0,
                _winapi.NULL,
                3,  # OPEN_EXISTING
                0x40000000 | 0x00100000 | 0x00010000,  # OVERLAPPED | SQOS_PRESENT | SECURITY_IDENTIFICATION
                _winapi.NULL,
            )
            _ov_wait(_winapi, cov, h=h)
            cov_done = True
            _pipe_write_all(_winapi, ch, _frame(ping))
            got = _pipe_read_exact(_winapi, h, 4 + len(ping))
            _pipe_write_all(_winapi, h, _frame(pong))
            reply = _pipe_read_exact(_winapi, ch, 4 + len(pong))[4:]
        res["rtt_ms"] = round((time.perf_counter() - t0) * 1000.0, 3)
        ok = got == _frame(ping) and reply == pong
        res["result"] = "PASS" if ok else "FAIL(payload mismatch got=%r reply=%r)" % (got, reply)
    except Exception as exc:
        res["result"] = "FAIL(%s: %s)" % (type(exc).__name__, exc)
    finally:
        if transport is not None:
            try:
                transport.close("probe_done")
            except Exception:
                pass
        # W6: an unfinished ConnectNamedPipe must be cancelled and confirmed complete before CloseHandle(h);
        # if any op could not be confirmed, its handle stays open forever (leak, never use-after-free).
        if cov is not None and not cov_done:
            _ov_settle(_winapi, cov, h)
        if len(_PROBE_PARKED) > parked_before:
            res["parked_ops"] = len(_PROBE_PARKED) - parked_before
            _PROBE_PARKED.append((None, (ch, h)))
        else:
            for handle in (ch, h):
                if handle is not None:
                    try:
                        _winapi.CloseHandle(handle)
                    except Exception:
                        pass
    _p("(h) npipe_selftest %s" % _fmt_npipe(res))
    return res


def _fmt_npipe(res):
    if not res:
        return "not_run"
    keys = ("result", "client", "rtt_ms", "bits", "winver", "winapi", "ctypes", "parked_ops")
    return " ".join("%s=%s" % (k, res[k]) for k in keys if k in res)


# ---- summary ----


def _print_summary(st, reason):
    if st["summary_printed"]:
        return
    st["summary_printed"] = True
    started = st["started_at"] or time.time()
    ended = st["ended_at"] or time.time()
    _p("===== SUMMARY gen=%s (paste into Issue #4) =====" % st["gen"])
    _p("python=%s reason=%s duration_s=%.1f ticks=%d accounts=%d" % (
        sys.version.split()[0], reason, ended - started, st["ticks"], len(st["accounts"])
    ))
    _p("(a) tick_jitter_ms %s" % _stats(st["jitter_all"]))
    _p("(b) base_exception=%s exception=%s" % (st["base_exception"], st["exception"]))
    _p("(c) handlebar_calls=%d handlebar_thread=%s run_time_calls=%d timer_thread=%s init_thread=%s" % (
        st["handlebar_calls"], st["handlebar_thread"], st["timer_calls"], st["timer_thread"], st["init_thread"]
    ))
    _p("(d) quote_cb=%d quote_cb_thread=%s whole_cb=%d whole_cb_thread=%s full_tick_changes=%d" % (
        st["quote_cb"], st["quote_cb_thread"], st["whole_cb"], st["whole_cb_thread"], st["full_tick_changes"]
    ))
    _p("(e) stop_called=%d stop_thread=%s same_thread_as_init=%s same_context_object=%s superseded=%s gen=%s/%s" % (
        st["stop_called"],
        st["stop_thread"],
        (st["stop_thread"] == st["init_thread"]) if st["stop_thread"] is not None else None,
        st["stop_same_ctx"],
        st["superseded"],
        st["gen"],
        getattr(sys, "_qgw_probe_gen", None),
    ))
    for name in sorted(st["cache"]):
        e = st["cache"][name]
        _p("(f) %s form=%s reads=%d items=%d destructive_votes=%d" % (
            name, e["form"], e["reads"], e["items"], e["destructive_votes"]
        ))
    for label in sorted(set(st["host_ms"]) | set(st["host_err"])):
        _p("(g) %s %s errors=%d form=%s" % (
            label, _stats(st["host_ms"].get(label, [])), st["host_err"].get(label, 0), st["forms"].get(label)
        ))
    _p("(h) npipe_selftest %s" % _fmt_npipe(st.get("npipe")))
    _p("===== END SUMMARY gen=%s =====" % st["gen"])


# ---- strategy entry points ----


def init(ContextInfo):
    C = ContextInfo
    if bool(_safe_attr(C, "do_back_test", False)) is True:
        _p("backtest mode detected: probe refuses to block init() (run it on a live/simulation account)")
        return
    gen = int(getattr(sys, "_qgw_probe_gen", 0) or 0) + 1
    setattr(sys, "_qgw_probe_gen", gen)
    st = _new_state(gen, C)
    _states()[gen] = st
    st["init_thread"] = threading.get_ident()
    st["started_at"] = time.time()
    st["accounts"] = _resolve_accounts()
    _p("init gen=%d thread=%s python=%s duration_s=%d tick_s=%.3f accounts=%s" % (
        gen, st["init_thread"], sys.version.split()[0], DURATION_S, TICK_S, [a for a, _t in st["accounts"]]
    ))
    reason = "duration_elapsed"
    try:
        for acc, _atype in st["accounts"]:
            try:
                C.set_account(acc)
            except Exception as exc:
                _p("set_account(%s) error=%r" % (acc, exc))
        if REGISTER_RUN_TIME:
            try:
                C.run_time("probe_resident_timer", "1nSecond", "2020-01-01 09:00:00")
                _p("(c) run_time registered")
            except Exception as exc:
                _p("(c) run_time error=%r" % (exc,))
        _p("(f) auto_trade_callback=%s" % _auto_trade_callback(C))
        if NPIPE_SELFTEST:
            _npipe_selftest(st)
        _subscribe(st, C)
        _baseline_host_calls(st, C, "start")
        _probe_caches(st, C, "start")
        smoke_pending = _order_smoke(st, C)

        window = []
        t_start = time.perf_counter()
        last_report = t_start
        last_cache = t_start
        last_fp = _tick_fingerprint(C)
        deadline = t_start + DURATION_S
        while True:
            if st["stop_flag"]:
                reason = "stop_called"
                break
            if getattr(sys, "_qgw_probe_gen", gen) != gen:
                st["superseded"] = True
                reason = "superseded_by_rerun"
                break
            now = time.perf_counter()
            if now >= deadline:
                break
            t0 = time.perf_counter()
            time.sleep(TICK_S)
            jitter = max(0.0, (time.perf_counter() - t0 - TICK_S) * 1000.0)
            window.append(jitter)
            st["jitter_all"].append(jitter)
            st["ticks"] += 1
            now = time.perf_counter()
            if smoke_pending and now - t_start >= 3.0:
                smoke_pending = False
                _cancel_smoke(st, C)
            if now - last_cache >= 1.0:
                last_cache = now
                fp = _tick_fingerprint(C)
                if fp is not None and fp != last_fp:
                    st["full_tick_changes"] += 1
                    last_fp = fp
                _probe_caches(st, C, "loop")
            if now - last_report >= REPORT_EVERY_S:
                last_report = now
                _p("(a) gen=%d jitter_ms %s | handlebar=%d timer=%d quote_cb=%d whole_cb=%d tick_changes=%d" % (
                    gen,
                    _stats(window),
                    st["handlebar_calls"],
                    st["timer_calls"],
                    st["quote_cb"],
                    st["whole_cb"],
                    st["full_tick_changes"],
                ))
                window = []
        st["ended_at"] = time.time()
        if not st["superseded"]:
            try:
                _baseline_host_calls(st, C, "end")
            except Exception as exc:
                st["exception"] = repr(exc)
    except BaseException as exc:
        st["base_exception"] = "%s: %s" % (type(exc).__name__, exc)
        reason = "base_exception"
        raise
    finally:
        if st["ended_at"] is None:
            st["ended_at"] = time.time()
        _unsubscribe(st, C)
        _print_summary(st, reason)


def stop(ContextInfo):
    st = _current_state()
    if st is None:
        _p("(e) stop() called with no active probe generation")
        return
    st["stop_called"] += 1
    st["stop_thread"] = threading.get_ident()
    st["stop_same_ctx"] = ContextInfo is st["init_ctx"]
    st["stop_flag"] = True
    _p("(e) stop() gen=%s thread=%s init_thread=%s same_context_object=%s" % (
        st["gen"], st["stop_thread"], st["init_thread"], st["stop_same_ctx"]
    ))
    if st["stop_thread"] != st["init_thread"]:
        # Called from another (UI) thread while init may still loop: let init print the full summary first.
        deadline = time.perf_counter() + 2 * TICK_S + 1.0
        while not st["summary_printed"] and time.perf_counter() < deadline:
            time.sleep(0.05)
    if st["started_at"] is not None and st["ended_at"] is None:
        st["ended_at"] = time.time()
    _print_summary(st, "stop")
