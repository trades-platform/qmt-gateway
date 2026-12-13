# -*- coding: utf-8 -*-
"""Gate A read-only trade-session context probe (Issue #30, Python 3.6 compatible, zero deps).

Paste into a live/simulation big-QMT strategy tab and run (do NOT run in the same tab as qmt_agent).
Votes on whether G-layer trade APIs succeed in schedule_run / run_time callbacks when a ContextInfo
object is bound as a direct frame local (near vs far, ContextInfo vs C, callback vs boot, outer vs
inner). Strictly read-only: no set_account warm-up, no passorder/cancel, no callback cache reads,
zero threads, masked account output. Copy the [TSESS] ===== SUMMARY ... ===== END block back.
"""

import datetime
import sys
import time

ACCOUNTS = []              # explicit allowlist [("<acct>", "STOCK"|"CREDIT")]; empty -> guarded panel account
CAN_CANCEL_SYSID = ""      # optional KNOWN valid order sysid for read-only can_cancel_order; "" = skip
TICK_INTERVAL_MS = 500
RT_PERIOD = "1nSecond"
RUN_TIME_NAMED = True      # also register production-shaped qgw_bridge_tick(ContextInfo)
MIN_SAMPLES = 2            # per (carrier, variant)
DEADLINE_S = 150           # monotonic, from init
_clock = time.monotonic    # tests override

_DATA_TYPES = ("ACCOUNT", "ORDER", "DEAL", "POSITION")
_VALID_TYPES = ("STOCK", "CREDIT")
_MATRIX_OTHERS = (
    "cb@ContextInfo",
    "boot@ContextInfo",
    "boot@C",
    "cb@C",
    "boot.inner@ContextInfo",
    "cb.inner@ContextInfo",
    "boot@ContextInfo/far",
)
_ALL_MATRIX_VARIANTS = ("none",) + _MATRIX_OTHERS
_MISSING = object()


def _new_state():
    return {
        "active": False,
        "done": False,
        "start_mono": 0.0,
        "init_C": None,
        "slot": None,
        "cb_arg": None,
        "cb_argc": 0,
        "accounts": [],
        "raw_secrets": [],
        "g_fn": None,
        "g_src": "missing",
        "compacts_fn": None,
        "can_cancel_fn": None,
        "sched_handle": None,
        "planned": {"sched": 0, "runt_var": 0, "runt_named": 0},
        "observed": {"sched": 0, "runt_var": 0, "runt_named": 0, "bar": 0, "last_bar_true": 0},
        "bar_hist_voted": False,
        "bar_ident_sampled": False,
        "idents": [],
        "carrier_paths": {},
        "stats": {},
        "cursor": {"sched": 0, "runt_var": 0},
    }


_ST = _new_state()


def _mask(acc):
    s = str(acc or "")
    if len(s) <= 4:
        return "*" * len(s)
    return s[:2] + ("*" * (len(s) - 4)) + s[-2:]


def _scrub(text):
    out = str(text or "").replace("\r", " ").replace("\n", " ")
    for secret, repl in _ST["raw_secrets"]:
        if secret:
            out = out.replace(secret, repl)
    return out


def _p(msg):
    try:
        print("[TSESS] " + _scrub(msg))
    except Exception:
        pass


def _finalize_secrets(secrets):
    seen = {}
    for secret, repl in secrets:
        if secret and secret not in seen:
            seen[secret] = repl
    return sorted(seen.items(), key=lambda kv: len(kv[0]), reverse=True)


def _resolve_g(name):
    fn = globals().get(name)
    if callable(fn):
        return fn, "G"
    b = globals().get("__builtins__")
    if isinstance(b, dict):
        fn = b.get(name)
    else:
        fn = getattr(b, name, None)
    if callable(fn):
        return fn, "builtins"
    return None, "missing"


def _resolve_accounts():
    secrets = []
    panel_acc = globals().get("account")
    if panel_acc:
        s_panel = str(panel_acc).strip()
        if s_panel:
            secrets.append((s_panel, _mask(s_panel)))
    if CAN_CANCEL_SYSID:
        secrets.append((str(CAN_CANCEL_SYSID), "<sysid>"))
    if ACCOUNTS:
        for item in ACCOUNTS:
            if isinstance(item, (list, tuple)) and item:
                raw_a = str(item[0] or "").strip()
                if raw_a:
                    secrets.append((raw_a, _mask(raw_a)))
        out = []
        for item in list(ACCOUNTS)[:2]:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                return None, "invalid_account_entry", _finalize_secrets(secrets)
            acc = str(item[0] or "").strip()
            atype = str(item[1] or "").strip().upper()
            if not acc or atype not in _VALID_TYPES:
                return None, "invalid_account_type", _finalize_secrets(secrets)
            out.append((acc, atype))
        return out, None, _finalize_secrets(secrets)
    if not panel_acc:
        return [], "no_account", _finalize_secrets(secrets)
    acc = str(panel_acc).strip()
    if not acc:
        return [], "no_account", _finalize_secrets(secrets)
    raw_kind = str(globals().get("accountType") or "").strip().upper()
    atype = "CREDIT" if raw_kind == "3" or "CREDIT" in raw_kind else "STOCK"
    return [(acc, atype)], None, _finalize_secrets(secrets)


def _stat_bucket(carrier, variant):
    key = (carrier, variant)
    bucket = _ST["stats"].get(key)
    if bucket is None:
        bucket = {
            "ok": 0, "n": 0, "sig": 0, "err": 0, "none": 0, "odd": 0, "mixed": 0, "skip": 0,
            "slow": 0, "apis_failed": set(),
        }
        _ST["stats"][key] = bucket
    return bucket


# ---- Minimal G-layer call frames: exact near vs far and ContextInfo vs C ----

def _call_g_plain(fn, args):
    return fn(*args)


def _call_g_near_ctxinfo(fn, args):
    ContextInfo = _ST["slot"]  # noqa: F841  read by host frame walker
    return fn(*args)


def _call_g_near_c(fn, args):
    C = _ST["slot"]  # noqa: F841  read by host frame walker
    return fn(*args)


def _call_g_far_ctxinfo(fn, args):
    ContextInfo = _ST["slot"]  # noqa: F841  read by host frame walker
    return _call_g_plain(fn, args)


def _classify_call(invoker, fn, args):
    if not callable(fn):
        return "unavailable", None, False
    t0 = _clock()
    try:
        res = invoker(fn, args)
    except AttributeError as exc:
        slow = (_clock() - t0) > 1.0
        if "request_id" in str(exc):
            return "sig", "AttributeError:request_id", slow
        return "err:AttributeError", "AttributeError", slow
    except Exception as exc:
        slow = (_clock() - t0) > 1.0
        exc_name = type(exc).__name__
        return "err:%s" % exc_name, exc_name, slow
    slow = (_clock() - t0) > 1.0
    if res is None:
        return "none", None, slow
    if isinstance(res, (list, tuple)):
        return "ok", len(res), slow
    if isinstance(res, bool):
        return "ok", res, slow
    return "odd:%s" % type(res).__name__, None, slow


def _exec_vote(carrier, variant, invoker):
    bucket = _stat_bucket(carrier, variant)
    bucket["n"] += 1
    statuses = []
    any_slow = False
    for acc, atype in _ST["accounts"]:
        for dtype in _DATA_TYPES:
            status, info, slow = _classify_call(invoker, _ST["g_fn"], (acc, atype, dtype))
            any_slow = any_slow or slow
            if status.startswith("err:") and bucket["err"] == 0:
                _p("error carrier=%s variant=%s api=%s exc=%s" % (carrier, variant, dtype, info))
            statuses.append(("get_trade_detail_data:" + dtype, status))
        if atype == "CREDIT":
            status, info, slow = _classify_call(invoker, _ST["compacts_fn"], (acc, "CREDIT"))
            any_slow = any_slow or slow
            if status.startswith("err:") and bucket["err"] == 0:
                _p("error carrier=%s variant=%s api=compacts exc=%s" % (carrier, variant, info))
            statuses.append(("get_unclosed_compacts", status))
        if CAN_CANCEL_SYSID:
            status, info, slow = _classify_call(invoker, _ST["can_cancel_fn"], (CAN_CANCEL_SYSID, acc, atype))
            any_slow = any_slow or slow
            if status.startswith("err:") and bucket["err"] == 0:
                _p("error carrier=%s variant=%s api=can_cancel exc=%s" % (carrier, variant, info))
            statuses.append(("can_cancel_order", status))
    if any_slow:
        bucket["slow"] += 1
    all_statuses = [st for _label, st in statuses]
    if all(st == "ok" for st in all_statuses):
        bucket["ok"] += 1
        return
    for label, st in statuses:
        if st != "ok":
            bucket["apis_failed"].add(label)
    if all(st == "sig" for st in all_statuses):
        bucket["sig"] += 1
    elif any(st == "none" for st in all_statuses):
        bucket["none"] += 1
    elif any(st.startswith("odd:") for st in all_statuses):
        bucket["odd"] += 1
    elif any(st == "ok" for st in all_statuses):
        bucket["mixed"] += 1
    else:
        bucket["err"] += 1


def _record_skip(carrier, variant):
    bucket = _stat_bucket(carrier, variant)
    bucket["skip"] += 1


def _safe_inner(obj):
    try:
        return getattr(obj, "context", None)
    except Exception:
        return _MISSING


def _safe_reqid(obj):
    try:
        val = getattr(obj, "request_id", _MISSING)
    except Exception:
        return _MISSING
    return val


def _note_carrier_path(carrier, argc, obj):
    boot = _ST["init_C"]
    paths = _ST["carrier_paths"].setdefault(carrier, set())
    if argc >= 1 and obj is not None and boot is not None and type(obj) is type(boot):
        paths.add("callback")
    else:
        paths.add("boot")


def _sample_ident(carrier, beat, argc, obj):
    boot = _ST["init_C"]
    if argc <= 0 or obj is None:
        row = (
            "ident carrier=%s beat=%d argc=%d arg_type=- arg_mod=- "
            "is_boot=no type_eq=no inner_is=n/a reqid_eq=unreadable"
            % (carrier, beat, argc)
        )
        _ST["idents"].append(row)
        return
    arg_type = type(obj).__name__
    arg_mod = getattr(type(obj), "__module__", "-")
    is_boot = obj is boot
    type_eq = boot is not None and type(obj) is type(boot)
    boot_inner = _safe_inner(boot) if boot is not None else None
    arg_inner = _safe_inner(obj)
    if boot_inner is None or boot_inner is _MISSING or arg_inner is None or arg_inner is _MISSING:
        inner_is = "n/a"
    else:
        inner_is = "yes" if arg_inner is boot_inner else "no"
    b_req = _safe_reqid(boot) if boot is not None else _MISSING
    a_req = _safe_reqid(obj)
    if b_req is _MISSING or a_req is _MISSING:
        reqid_eq = "unreadable"
    else:
        try:
            reqid_eq = "eq" if bool(a_req == b_req) else "ne"
        except Exception:
            reqid_eq = "unreadable"
    row = (
        "ident carrier=%s beat=%d argc=%d arg_type=%s arg_mod=%s "
        "is_boot=%s type_eq=%s inner_is=%s reqid_eq=%s"
        % (
            carrier, beat, argc, arg_type, arg_mod,
            "yes" if is_boot else "no",
            "yes" if type_eq else "no",
            inner_is, reqid_eq,
        )
    )
    _ST["idents"].append(row)


def _interleaved_variant(index):
    if index % 2 == 0:
        return "none"
    return _MATRIX_OTHERS[(index // 2) % len(_MATRIX_OTHERS)]


def _carrier_complete(carrier):
    if _ST["planned"].get(carrier, 0) <= 0:
        return True
    if carrier == "runt_named":
        b = _ST["stats"].get(("runt_named", "none"))
        return b is not None and (b["n"] + b["skip"]) >= MIN_SAMPLES
    for variant in _ALL_MATRIX_VARIANTS:
        b = _ST["stats"].get((carrier, variant))
        if b is None or (b["n"] + b["skip"]) < MIN_SAMPLES:
            return False
    return True


def _all_planned_complete():
    active = [c for c in ("sched", "runt_var", "runt_named") if _ST["planned"][c] > 0]
    if not active:
        return False
    return all(_carrier_complete(c) for c in active)


def _check_finish():
    if _ST["done"] or not _ST["active"]:
        return True
    if (_clock() - _ST["start_mono"]) >= DEADLINE_S:
        _summary("deadline")
        return True
    if _all_planned_complete():
        _summary("done")
        return True
    return False


def _cb_arg_eligible():
    return (
        _ST["cb_argc"] > 0
        and _ST["cb_arg"] is not None
        and _ST["init_C"] is not None
        and type(_ST["cb_arg"]) is type(_ST["init_C"])
    )


def _run_matrix_variant(carrier, variant):
    _ST["slot"] = None
    try:
        if variant == "none":
            _exec_vote(carrier, variant, _call_g_plain)
            return
        if variant == "cb@ContextInfo":
            if not _cb_arg_eligible():
                _record_skip(carrier, variant)
                return
            _ST["slot"] = _ST["cb_arg"]
            _exec_vote(carrier, variant, _call_g_near_ctxinfo)
            return
        if variant == "boot@ContextInfo":
            _ST["slot"] = _ST["init_C"]
            _exec_vote(carrier, variant, _call_g_near_ctxinfo)
            return
        if variant == "boot@C":
            _ST["slot"] = _ST["init_C"]
            _exec_vote(carrier, variant, _call_g_near_c)
            return
        if variant == "cb@C":
            if not _cb_arg_eligible():
                _record_skip(carrier, variant)
                return
            _ST["slot"] = _ST["cb_arg"]
            _exec_vote(carrier, variant, _call_g_near_c)
            return
        if variant == "boot.inner@ContextInfo":
            _ST["slot"] = _safe_inner(_ST["init_C"])
            if _ST["slot"] is None or _ST["slot"] is _MISSING:
                _ST["slot"] = None
                _record_skip(carrier, variant)
                return
            _exec_vote(carrier, variant, _call_g_near_ctxinfo)
            return
        if variant == "cb.inner@ContextInfo":
            if not _cb_arg_eligible():
                _record_skip(carrier, variant)
                return
            _ST["slot"] = _safe_inner(_ST["cb_arg"])
            if _ST["slot"] is None or _ST["slot"] is _MISSING:
                _ST["slot"] = None
                _record_skip(carrier, variant)
                return
            _exec_vote(carrier, variant, _call_g_near_ctxinfo)
            return
        if variant == "boot@ContextInfo/far":
            _ST["slot"] = _ST["init_C"]
            _exec_vote(carrier, variant, _call_g_far_ctxinfo)
    finally:
        _ST["slot"] = None


def _step_matrix_carrier(carrier):
    if _check_finish():
        return
    beat = _ST["observed"][carrier]
    _ST["observed"][carrier] = beat + 1
    _note_carrier_path(carrier, _ST["cb_argc"], _ST["cb_arg"])
    if beat in (0, 1) or beat % 10 == 0:
        _sample_ident(carrier, beat, _ST["cb_argc"], _ST["cb_arg"])
    if not _carrier_complete(carrier):
        idx = _ST["cursor"][carrier]
        _ST["cursor"][carrier] = idx + 1
        _run_matrix_variant(carrier, _interleaved_variant(idx))
    _check_finish()


def probe_sched(*args):
    if _ST["done"] or not _ST["active"]:
        return
    _ST["cb_argc"] = len(args)
    _ST["cb_arg"] = args[0] if args else None
    try:
        _step_matrix_carrier("sched")
    finally:
        _ST["cb_arg"] = None
        _ST["cb_argc"] = 0


def probe_runt_var(*args):
    if _ST["done"] or not _ST["active"]:
        return
    _ST["cb_argc"] = len(args)
    _ST["cb_arg"] = args[0] if args else None
    try:
        _step_matrix_carrier("runt_var")
    finally:
        _ST["cb_arg"] = None
        _ST["cb_argc"] = 0


def qgw_bridge_tick(ContextInfo=_MISSING):
    if _ST["done"] or not _ST["active"]:
        return
    if _check_finish():
        return
    beat = _ST["observed"]["runt_named"]
    _ST["observed"]["runt_named"] = beat + 1
    has_arg = ContextInfo is not _MISSING
    _note_carrier_path("runt_named", 1 if has_arg else 0, ContextInfo if has_arg else None)
    if beat in (0, 1) or beat % 10 == 0:
        _sample_ident("runt_named", beat, 1 if has_arg else 0, ContextInfo if has_arg else None)
    if not _carrier_complete("runt_named"):
        eligible = (
            has_arg
            and ContextInfo is not None
            and _ST["init_C"] is not None
            and type(ContextInfo) is type(_ST["init_C"])
        )
        if eligible:
            _exec_vote("runt_named", "none", _call_g_plain)
        else:
            _record_skip("runt_named", "none")
    _check_finish()


def _bucket_clean_ok(b):
    return (
        b is not None and b["n"] >= MIN_SAMPLES and b["ok"] == b["n"]
        and b["none"] == 0 and b["odd"] == 0 and b["mixed"] == 0
    )


def _bucket_all_sig(b):
    return b is not None and b["n"] >= MIN_SAMPLES and b["sig"] == b["n"]


def _carrier_agent_path(carrier):
    paths = _ST["carrier_paths"].get(carrier) or set()
    if "callback" in paths and "boot" in paths:
        return "both"
    if "callback" in paths:
        return "callback"
    return "boot"


def _carrier_decision(carrier):
    agent_path = _carrier_agent_path(carrier)
    if _ST["observed"].get(carrier, 0) == 0:
        return "inconclusive(no_callbacks)", agent_path
    if carrier == "runt_named":
        b = _ST["stats"].get(("runt_named", "none"))
        if b is None or b["n"] < MIN_SAMPLES:
            return "inconclusive(low_samples)", agent_path
        if b["none"] > 0 or b["odd"] > 0 or b["err"] > 0:
            return "inconclusive(unexpected_error)", agent_path
        if b["mixed"] > 0:
            return "inconclusive(mixed)", agent_path
        if agent_path != "callback":
            return "inconclusive(unverified_boot_path)", agent_path
        if b["ok"] == b["n"]:
            return "ok", agent_path
        if b["sig"] == b["n"]:
            return "unavailable", agent_path
        return "inconclusive(mixed)", agent_path

    base = _ST["stats"].get((carrier, "none"))
    if base is None or base["n"] < MIN_SAMPLES:
        return "inconclusive(low_samples)", agent_path
    if base["none"] > 0 or base["odd"] > 0 or base["err"] > 0:
        return "inconclusive(unexpected_error)", agent_path
    if base["mixed"] > 0:
        return "inconclusive(mixed)", agent_path
    if base["ok"] == base["n"]:
        return "global_ok", agent_path
    if base["sig"] != base["n"]:
        return "inconclusive(mixed)", agent_path

    boot_b = _ST["stats"].get((carrier, "boot@ContextInfo"))
    cb_b = _ST["stats"].get((carrier, "cb@ContextInfo"))
    for key_b in (boot_b, cb_b):
        if key_b is not None and (key_b["none"] > 0 or key_b["odd"] > 0 or key_b["err"] > 0):
            return "inconclusive(unexpected_error)", agent_path
        if key_b is not None and key_b["mixed"] > 0:
            return "inconclusive(mixed)", agent_path
    if _bucket_clean_ok(boot_b):
        return "boot_local", agent_path
    if _bucket_clean_ok(cb_b):
        return "callback_local_only", agent_path
    observed_buckets = []
    if agent_path in ("boot", "both"):
        observed_buckets.append(boot_b)
    if agent_path in ("callback", "both"):
        observed_buckets.append(cb_b)
    if any(b is None or b["n"] < MIN_SAMPLES for b in observed_buckets):
        return "inconclusive(unverified_observed_path)", agent_path
    executed = [
        _ST["stats"].get((carrier, v)) for v in _ALL_MATRIX_VARIANTS
        if _ST["stats"].get((carrier, v)) is not None and _ST["stats"][(carrier, v)]["n"] > 0
    ]
    if executed and all(_bucket_all_sig(b) for b in executed):
        return "unavailable", agent_path
    return "inconclusive(mixed)", agent_path


def _carrier_agent_ok(carrier, result, agent_path):
    if carrier == "runt_named":
        return result == "ok" and agent_path == "callback"
    if result == "global_ok":
        return True
    if result not in ("boot_local", "callback_local_only"):
        return False
    if agent_path == "both":
        return (
            _bucket_clean_ok(_ST["stats"].get((carrier, "cb@ContextInfo")))
            and _bucket_clean_ok(_ST["stats"].get((carrier, "boot@ContextInfo")))
        )
    target = "cb@ContextInfo" if agent_path == "callback" else "boot@ContextInfo"
    return _bucket_clean_ok(_ST["stats"].get((carrier, target)))


def _compute_agent_expect(decisions):
    sched_res, sched_path = decisions["sched"]
    if sched_res == "unavailable":
        return "blocking_only"
    if _ST["observed"]["sched"] <= 0:
        return "rerun"
    if not _carrier_agent_ok("sched", sched_res, sched_path):
        return "rerun"
    for rt_carrier in ("runt_var", "runt_named"):
        if _ST["observed"][rt_carrier] > 0:
            res, path = decisions[rt_carrier]
            if not _carrier_agent_ok(rt_carrier, res, path):
                return "rerun"
    return "ok"


def _cancel_schedule():
    handle = _ST["sched_handle"]
    _ST["sched_handle"] = None
    if handle is None or _ST["init_C"] is None:
        return
    try:
        fn = getattr(_ST["init_C"], "cancel_schedule_run", None)
        if callable(fn):
            fn(handle)
    except Exception:
        pass


def _summary(reason):
    if _ST["done"]:
        return
    _ST["done"] = True
    _cancel_schedule()
    boot = _ST["init_C"]
    boot_type = type(boot).__name__ if boot is not None else "-"
    boot_mod = getattr(type(boot), "__module__", "-") if boot is not None else "-"
    inner = _safe_inner(boot) if boot is not None else None
    if inner is _MISSING:
        inner_type = "err"
    elif inner is None:
        inner_type = "none"
    else:
        inner_type = type(inner).__name__
    types_csv = ",".join(sorted(set(t for _a, t in _ST["accounts"]))) or "-"
    acct_masks = ",".join(_mask(a) for a, _t in _ST["accounts"]) or "-"

    _p("===== SUMMARY reason=%s =====" % reason)
    _p(
        "env py=%s accounts=%d masked=%s types=%s g_fn=%s can_cancel=%s boot_type=%s boot_mod=%s inner_type=%s"
        % (
            sys.version.split()[0], len(_ST["accounts"]), acct_masks, types_csv,
            _ST["g_src"], "on" if CAN_CANCEL_SYSID else "skip",
            boot_type, boot_mod, inner_type,
        )
    )
    for row in _ST["idents"]:
        _p(row)
    for (carrier, variant) in sorted(_ST["stats"].keys()):
        b = _ST["stats"][(carrier, variant)]
        failed_csv = ",".join(sorted(b["apis_failed"])) if b["apis_failed"] else "-"
        _p(
            "RESULT carrier=%s variant=%s ok=%d/%d sig=%d err=%d none=%d mixed=%d skip=%d slow=%d apis_failed=%s"
            % (
                carrier, variant, b["ok"], b["n"], b["sig"], b["err"], b["none"],
                b["mixed"], b["skip"], b["slow"], failed_csv,
            )
        )
    _p(
        "PLANNED/OBSERVED sched=%d/%d runt_var=%d/%d runt_named=%d/%d bar=%d last_bar_true=%d"
        % (
            _ST["planned"]["sched"], _ST["observed"]["sched"],
            _ST["planned"]["runt_var"], _ST["observed"]["runt_var"],
            _ST["planned"]["runt_named"], _ST["observed"]["runt_named"],
            _ST["observed"]["bar"], _ST["observed"]["last_bar_true"],
        )
    )
    decisions = {}
    for carrier in ("sched", "runt_var", "runt_named"):
        res, path = _carrier_decision(carrier)
        decisions[carrier] = (res, path)
        _p("DECISION carrier=%s result=%s agent_path=%s" % (carrier, res, path))
    _p("AGENT_EXPECT=%s" % _compute_agent_expect(decisions))
    if _ST["planned"]["runt_var"] > 0 or _ST["planned"]["runt_named"] > 0:
        _p("run_time callbacks are inert; stop the strategy to remove them")
    _p("===== END =====")


def init(ContextInfo):
    global _ST
    _ST = _new_state()
    _ST["init_C"] = ContextInfo
    _ST["start_mono"] = _clock()
    if getattr(ContextInfo, "do_back_test", False) is True:
        _p("refuse backtest: do_back_test=True; nothing registered")
        return
    accounts, err_reason, secrets = _resolve_accounts()
    _ST["raw_secrets"] = secrets
    if err_reason is not None or not accounts:
        _p("refuse %s: configure ACCOUNTS or bind a panel account; nothing registered" % (err_reason or "no_account"))
        return
    _ST["accounts"] = accounts
    _ST["g_fn"], _ST["g_src"] = _resolve_g("get_trade_detail_data")
    _ST["compacts_fn"], _ = _resolve_g("get_unclosed_compacts")
    _ST["can_cancel_fn"], _ = _resolve_g("can_cancel_order")
    _ST["active"] = True

    _exec_vote("init", "entry", _call_g_plain)

    matrix_beats = 2 * len(_MATRIX_OTHERS) * MIN_SAMPLES
    sched_fn = getattr(ContextInfo, "schedule_run", None)
    if callable(sched_fn):
        try:
            start_dt = datetime.datetime.now() + datetime.timedelta(milliseconds=300)
            iv = datetime.timedelta(milliseconds=TICK_INTERVAL_MS)
            handle = sched_fn(probe_sched, start_dt, -1, iv, "tsess")
            if handle is not None:
                _ST["sched_handle"] = handle
                _ST["planned"]["sched"] = matrix_beats
        except Exception as exc:
            _p("schedule_run register failed: %s" % type(exc).__name__)

    rt_fn = getattr(ContextInfo, "run_time", None)
    if callable(rt_fn):
        try:
            rt_fn("probe_runt_var", RT_PERIOD, "2020-01-01 09:00:00")
            _ST["planned"]["runt_var"] = matrix_beats
        except Exception as exc:
            _p("run_time(probe_runt_var) failed: %s" % type(exc).__name__)
        if RUN_TIME_NAMED:
            try:
                rt_fn("qgw_bridge_tick", RT_PERIOD, "2020-01-01 09:00:00")
                _ST["planned"]["runt_named"] = MIN_SAMPLES
            except Exception as exc:
                _p("run_time(qgw_bridge_tick) failed: %s" % type(exc).__name__)

    _p(
        "plan carriers=sched:%d,runt_var:%d,runt_named:%d variants=%d min_samples=%d deadline_s=%d; "
        "if no SUMMARY appears after %ds, stop the strategy manually and report NO_CALLBACK"
        % (
            _ST["planned"]["sched"], _ST["planned"]["runt_var"], _ST["planned"]["runt_named"],
            len(_ALL_MATRIX_VARIANTS), MIN_SAMPLES, DEADLINE_S, DEADLINE_S + 10,
        )
    )


def after_init(ContextInfo):
    if _ST["done"] or not _ST["active"]:
        return
    if _check_finish():
        return
    _sample_ident("after_init", 0, 1, ContextInfo)
    _exec_vote("after_init", "entry", _call_g_plain)
    _check_finish()


def handlebar(ContextInfo):
    if _ST["done"] or not _ST["active"]:
        return
    if _check_finish():
        return
    _ST["observed"]["bar"] += 1
    if not _ST["bar_ident_sampled"]:
        _ST["bar_ident_sampled"] = True
        _sample_ident("bar", 0, 1, ContextInfo)
    is_last_fn = getattr(ContextInfo, "is_last_bar", None)
    last_val = None
    if callable(is_last_fn):
        try:
            last_val = is_last_fn()
        except Exception:
            last_val = None
    if last_val is True:
        _ST["observed"]["last_bar_true"] += 1
        b = _ST["stats"].get(("bar", "entry"))
        if b is None or b["n"] < MIN_SAMPLES:
            _exec_vote("bar", "entry", _call_g_plain)
    elif not _ST["bar_hist_voted"]:
        _ST["bar_hist_voted"] = True
        label = repr(last_val) if (last_val is None or isinstance(last_val, bool)) else type(last_val).__name__
        _p("bar_non_last is_last_bar=%s" % label)
        _exec_vote("bar_hist", "entry", _call_g_plain)


def stop(ContextInfo):
    if not _ST["active"]:
        return
    if not _ST["done"]:
        try:
            _sample_ident("stop", 0, 1 if ContextInfo is not None else 0, ContextInfo)
        except Exception:
            pass
        _summary("stop")
