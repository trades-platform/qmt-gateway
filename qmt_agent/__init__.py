# -*- coding: utf-8 -*-
"""qmt_agent entrypoint: boot(), shutdown_all(), process registry, hooks, and logging (Py3.6, §5.10)."""

import builtins
from collections import OrderedDict, deque
import itertools
import logging
import logging.handlers
import os
import queue
import sys
import threading
import uuid
import weakref

from qmt_agent.backend import RealQmtBackend
from qmt_agent.compat import mono, now_us, py_version_str
from qmt_agent.config import AgentConfig, is_active_timer, load_config
from qmt_agent.constants import (
    AGENT_VERSION,
    MSG_ACCOUNT_UPDATE,
    MSG_ORDER_ERROR,
    MSG_ORDER_UPDATE,
    MSG_POSITION_UPDATE,
    MSG_TRADE,
    STATUS_CANCELED,
    STATUS_JUNK,
    STATUS_PART_CANCEL,
    STATUS_SUCCEEDED,
)
from qmt_agent.dispatcher import Dispatcher
from qmt_agent.downloader import DownloadWorker
from qmt_agent.driver import BlockingDriver, TimerDriver, cancel_superseded_timer, pump_gate
from qmt_agent.lease import (
    ABI_VERSION,
    account_keys,
    accounts_claimed,
    claim_accounts,
    claim_lease,
    get_process_registry,
    last_stopped,
    note_stop,
    registry_lock,
    release_accounts,
    revoke_lease,
    unregister_runtime,
)
from qmt_agent.link import AgentLink
from qmt_agent.logsink import (
    DirectRedactingHandler,
    MemoryRingHandler,
    RedactingQueueHandler,
    SafeRotatingFileHandler,
    redact_text,
)
from qmt_agent.normalize import (
    _MISSING,
    _clean_int,
    _safe_getattr,
    normalize_account,
    normalize_account_type,
    normalize_order,
    normalize_order_error,
    normalize_position,
    normalize_quote_row,
    normalize_trade,
)
from qmt_agent.ordercache import OrderCallbackCache
from qmt_agent.pulldiff import TradePullDiff
from qmt_agent.pump import ResidentPump
from qmt_agent.resolver import ApiResolver

log = logging.getLogger("qmt_agent")
log.propagate = False
_NULL_HANDLER = logging.NullHandler()
if not any(isinstance(h, logging.NullHandler) for h in log.handlers):
    log.addHandler(_NULL_HANDLER)

_REGISTRY_ATTR = "_qgw_agents"
_ORPHAN_SUBS_ATTR = "_qgw_orphan_subs"
_ORPHAN_LOCK_ATTR = "_qgw_orphan_lock"
_TIMERS_ATTR = "_qgw_timers"


def _get_orphan_lock():
    lk = getattr(sys, _ORPHAN_LOCK_ATTR, None)
    if lk is None:
        lk = threading.Lock()
        setattr(sys, _ORPHAN_LOCK_ATTR, lk)
    return lk


def _get_registered_timers():
    timers = getattr(sys, _TIMERS_ATTR, None)
    if timers is None:
        timers = {}
        setattr(sys, _TIMERS_ATTR, timers)
    return timers


def _timer_already_registered(ctx_ref, func_name):
    if ctx_ref is None:
        return False
    timers = _get_registered_timers()
    ref = timers.get((id(ctx_ref), func_name))
    if ref is None:
        return False
    if isinstance(ref, weakref.ref):
        return ref() is ctx_ref
    return ref is ctx_ref


def _mark_timer_registered(ctx_ref, func_name):
    if ctx_ref is None:
        return
    timers = _get_registered_timers()
    if len(timers) >= 256:
        timers.clear()
    try:
        ref = weakref.ref(ctx_ref)
    except TypeError:
        ref = ctx_ref
    timers[(id(ctx_ref), func_name)] = ref


def _forget_timer(rt, func_name="qgw_bridge_tick"):
    be = getattr(rt, "backend", None)
    ctx_fn = getattr(be, "context_ref", None) if be is not None else None
    ctx = ctx_fn() if callable(ctx_fn) else None
    timers = getattr(sys, _TIMERS_ATTR, None)
    if ctx is not None and timers is not None:
        timers.pop((id(ctx), func_name), None)


_ORPHAN_LOCK = _get_orphan_lock()

BOOT_INLINE_UNSUB_BUDGET_MS = 2
ORPHAN_TICK_BUDGET_MS = 2
ORPHAN_TICK_MAX_ITEMS = 64
ORPHAN_LEDGER_CAP = 4096
HYBRID_DEDUP_CAP = 8192
HYBRID_TICK_MAX_ITEMS = 200
WEAK_DEDUP_TTL_S = 15.0
WARM_WINDOW_S = 10.0
HOT_ORDERS_CAP = 1024
HOOK_QUOTE_INBOX_CAP = 20000
DEFERRED_ALERTS_CAP = 64
LOG_FILE_FLUSH_PER_TICK = 64
DEDUP_PURGE_PER_TICK = 64
ORDER_LAST_STATE_CAP = 8192
STALE_STOP_WINDOW_S = 10.0
PREDECESSOR_RECENT_S = 10.0
TERMINAL_ORDER_STATUSES = frozenset((STATUS_PART_CANCEL, STATUS_CANCELED, STATUS_SUCCEEDED, STATUS_JUNK))


def _order_dedup_parts(norm):
    """Return (ident, state, weak_key) for an order_update (Issue #5: account/type/exchange scoped identity).

    ``ident`` is None when neither order_sys_id nor remark exists (manual external unsubmitted order); such
    orders only use the weak cross-source credit key.
    """
    baid = norm.get("broker_account_id") or ""
    atype = norm.get("account_type") or ""
    sys_id = norm.get("order_sys_id") or ""
    remark = norm.get("remark") or ""
    state = (
        norm.get("status"),
        norm.get("traded_volume"),
        norm.get("left_volume"),
        norm.get("cancel_info") or "",
    )
    if sys_id or remark:
        ident = ("O", baid, atype, norm.get("exchange") or "", sys_id if sys_id else ("R:" + remark))
        return ident, state, None
    weak_key = ("O_WEAK", baid, atype, norm.get("symbol") or "", norm.get("op_type"), norm.get("volume")) + state
    return None, state, weak_key


def _deal_dedup_key(norm):
    """Return (strong, key) for a trade; synthetic/empty trade ids are weak so identical fills are never merged.

    The strong key carries trade_date (like the gateway's ux_trades_key): counters restart trade/contract numbers
    every day, so a reused trade_id the next morning is a new fill, never a duplicate."""
    baid = norm.get("broker_account_id") or ""
    atype = norm.get("account_type") or ""
    exch = norm.get("exchange") or ""
    sys_id = norm.get("order_sys_id") or ""
    trade_id = norm.get("trade_id") or ""
    if trade_id and not trade_id.startswith("SYNTH:"):
        return True, ("D", baid, atype, exch, norm.get("trade_date") or "", trade_id, sys_id)
    return False, ("D_WEAK", baid, atype, exch, norm.get("symbol") or "", sys_id, trade_id)


def _order_error_dedup_key(norm):
    """Return (strong, key) for an order_error; remark-less rejects are weak so repeated rejects all ship."""
    baid = norm.get("broker_account_id") or ""
    atype = norm.get("account_type") or ""
    remark = norm.get("remark") or ""
    err = (norm.get("err_msg") or "")[:120]
    if remark:
        return True, ("E", baid, atype, remark, err)
    return False, (
        "E_WEAK",
        baid,
        atype,
        norm.get("symbol") or "",
        norm.get("op_type"),
        norm.get("price"),
        norm.get("volume"),
        err,
    )


def _mask_account(acc):
    s = str(acc or "")
    if len(s) <= 4:
        return "*" * len(s)
    return s[:2] + "*" * (len(s) - 4) + s[-2:]


def _collect_active_secrets(own_secret=""):
    secrets = []
    if own_secret:
        secrets.append(own_secret)
    reg = getattr(sys, _REGISTRY_ATTR, None)
    if isinstance(reg, dict):
        for rt in list(reg.values()):
            tok = getattr(getattr(rt, "config", None), "auth_token", None)
            if tok and tok not in secrets:
                secrets.append(tok)
    return secrets


def _log_owner():
    ref = getattr(sys, "_qgw_log_owner", None)
    return ref() if ref is not None else None


def _update_log_owner(runtime, acquiring):
    with registry_lock():
        owner = _log_owner()
        if not acquiring and owner is not runtime:
            return
        if acquiring and owner is not None and not owner._stopping:
            return
        candidates = [runtime] if acquiring else list(_get_process_registry().values())
        for candidate in candidates:
            if not candidate._stopping and getattr(candidate, "_log_handler", None) is not None:
                sys._qgw_log_owner = weakref.ref(candidate)
                logging.getLogger("qmt_agent").setLevel(candidate.log.level)
                return
        sys._qgw_log_owner = None


class _TokenRedactingFilter(logging.Filter):
    """Redacts tokens of ALL active agents in this process and isolates per-agent logger records (Carbon P1-4)."""

    def __init__(self, secret, runtime):
        super(_TokenRedactingFilter, self).__init__()
        self._secret = secret or ""
        self._runtime = runtime

    def _active_secrets(self):
        return _collect_active_secrets(self._secret)

    def filter(self, record):
        if record.name.startswith("qmt_agent.agent."):
            prefix = self._runtime.log.name
            if record.name != prefix and not record.name.startswith(prefix + "."):
                return False
        else:
            owner = _log_owner()
            owner_id = record.__dict__.setdefault("_qgw_log_owner_id", getattr(owner, "instance_id", None))
            if owner_id != self._runtime.instance_id:
                return False
        secrets = self._active_secrets()
        if secrets:
            if isinstance(record.msg, str):
                record.msg = redact_text(record.msg, secrets)
            if record.args:
                if isinstance(record.args, dict):
                    record.args = {
                        k: (redact_text(v, secrets) if isinstance(v, str) else v)
                        for k, v in record.args.items()
                    }
                elif isinstance(record.args, tuple):
                    record.args = tuple(
                        redact_text(a, secrets) if isinstance(a, str) else a for a in record.args
                    )
                elif isinstance(record.args, str):
                    record.args = redact_text(record.args, secrets)
        return True


def _get_process_registry():
    return get_process_registry()


def _get_orphan_ledger():
    ledger = getattr(sys, _ORPHAN_SUBS_ATTR, None)
    if ledger is None:
        ledger = {}
        setattr(sys, _ORPHAN_SUBS_ATTR, ledger)
    return ledger


def _is_backtest(context_info, fail_closed):
    """Detect QMT backtest mode safely (D-07, §3.4)."""
    if context_info is None:
        return False
    try:
        v = getattr(context_info, "do_back_test", False)
    except Exception:
        return fail_closed
    if isinstance(v, bool):
        return v
    iv = _clean_int(v)
    return (iv != 0) if iv is not None else fail_closed


class _BlockedConfig(object):
    __slots__ = ("agent_id",)

    def __init__(self, agent_id):
        self.agent_id = agent_id


class _BlockedRuntime(object):
    """No-op runtime returned when boot fails closed."""

    is_resident = False
    lease_gen = None
    _stopping = True

    def __init__(self, reason, agent_id="__qgw_backtest_blocked__"):
        self.config = _BlockedConfig(agent_id)
        self.blocked = True
        self.blocked_reason = reason
        self.stale_hook_drops = 0

    def start(self):
        pass

    def run_forever(self):
        return None

    def pump_once(self, timeout_s=None):
        return False

    def begin_shutdown(self, reason="shutdown", release_deadline=None):
        return None

    def stop_sync(self, reason="shutdown", timeout_s=5.0):
        pass

    def _close_logging(self):
        pass

    def on_tick_main(self, context_info):
        pass

    def on_account(self, context_info, account_info):
        pass

    def on_order(self, context_info, order_info):
        pass

    def on_deal(self, context_info, deal_info):
        pass

    def on_position(self, context_info, position_info):
        pass

    def on_order_error(self, context_info, order_args, err_msg):
        pass


def collect_api(global_ns, names):
    """Collect injected QMT API callables from strategy globals or builtins (§5.10)."""
    api = {}
    missing = []
    for name in names:
        fn = global_ns.get(name)
        if fn is None:
            fn = getattr(builtins, name, None)
        if fn is None:
            missing.append(name)
        else:
            api[name] = fn
    return {"api": api, "missing": missing}


class AgentRuntime(object):
    """Complete Agent runtime bound to one agent_id and one QmtBackend."""

    def __init__(self, config, backend, missing_api=None, owner_tag=None):
        self.config = config
        self.backend = backend
        self.missing_api = list(missing_api or [])
        self.owner_tag = owner_tag
        self.instance_id = uuid.uuid4().hex
        self.boot_us = now_us()
        self.boot_mono = mono()
        self.main_thread_ident = None

        self._quote_subs_lock = threading.Lock()
        self.quote_subs = {}
        self._quote_gen = {}
        self._quote_gen_seq = itertools.count(1)
        self._quote_pending = {}
        self._pump_quote_gen = {}
        self._whole_gen = 0
        self._whole_latest = OrderedDict()
        self._pump_subs = {}
        self.whole_quote_sub_id = None
        self.whole_quote_codes = []
        self._stopping = False
        self._err_alert_at = -1e9
        self.log = logging.getLogger("qmt_agent.agent.%s" % config.agent_id)
        self.bundle_sha = globals().get("BUNDLE_SHA256", "pkg")
        self._owned = account_keys(config)
        self._owned_ids = {baid for baid, _atype in self._owned}
        self.foreign_account_events = 0
        self.stale_hook_drops = 0
        self.after_init_seen = False

        self.link = AgentLink(self, logger=self.log.getChild("link"))
        self.dispatcher = Dispatcher(self, logger=self.log.getChild("dispatcher"))
        self._order_cache = OrderCallbackCache(self.dispatcher.journal)
        self.dispatch_thread = None
        self._log_lock = threading.Lock()
        self._log_listener = None
        self._log_handler = None
        self._log_file_handler = None
        self._log_ring = MemoryRingHandler(self.config.log_ring_capacity, secrets_fn=self._active_secrets)
        self._log_mode = "memory"
        self._log_error = None
        self._console_cursor = 0
        self._pending_alerts_lock = threading.Lock()
        self._pending_alerts = []
        self._credit_debt_notes = set()  # one-shot credit-debt diagnostics already reported (#11)
        self.orphan_subs_reclaimed = 0
        self.orphan_subs_discarded = 0
        self.boot_inline_unsub_us = 0
        self.main_timer = False
        self.main_timer_reused = False
        self.etf_nav_cache = {}
        self.inst_name_cache = {}
        self.downloader = DownloadWorker(self)
        self._cb_backlog = deque()
        self._cb_dedup = OrderedDict()
        self._cb_dedup_lock = threading.Lock()
        self._weak_credits = OrderedDict()
        self._order_last = OrderedDict()
        self._reaper = None
        self._started = False

        # Resident pump state (Issue #4/#5). Hook inboxes are lock-free deques (CPython-atomic append).
        self.lease_gen = None
        self._registered = False
        self._replaced_local_predecessor = False
        self._predecessor_shutdown_mono = None
        self.pump = None
        self.driver = None
        self._register_callback_missing_warned = False
        self._timer_seed_started = self._timer_seed_done = False
        self._supersede_cancel_result = None
        self._phase_a_done = self._phase_b_started = False
        self._phase_b_claims = []
        self._download_next_mono = 0.0
        self._hook_inbox = deque()  # Legacy FIFO, preserves blocking/manual wire ordering.
        self._hook_trade_inbox = deque()
        self._hook_state_inbox = OrderedDict()
        self._hook_state_lock = threading.Lock()
        self._hook_quote_inbox = deque(maxlen=HOOK_QUOTE_INBOX_CAP)
        self._hook_dirty = False
        self._hook_errors = 0
        self._deferred_alerts = deque(maxlen=DEFERRED_ALERTS_CAP)
        self._last_hook_quote_mono = {}
        self._last_emitted_quote_row = {}
        self._hot_orders = OrderedDict()
        self._hot_until_mono = -1e9
        self.pull = None  # TradePullDiff (resident + trade_pull_mode != "off")

    @property
    def is_resident(self):
        return self.config.dispatch_mode == "resident"

    def _active_secrets(self):
        return _collect_active_secrets(self.config.auth_token)

    def queue_alert(self, code, msg="", level="WARNING", data=None, merge=None):
        """Emit alert immediately if link is live, otherwise buffer until register_ack (§4.4).

        ``merge(old_data, new_data) -> (msg, data)`` coalesces a buffered alert with the same code in place, so a
        recurring alert occupies at most one of the 64 offline slots.
        """
        sent = False
        with self.link.emit_lock:
            conn = self.link.current
            live = conn is not None and conn.live and not conn.closed
        if live:
            self.link.emit_alert(code, msg=msg, level=level, data=data)
            sent = True
        if not sent:
            with self._pending_alerts_lock:
                if merge is not None:
                    for i, (c, _msg, _level, old) in enumerate(self._pending_alerts):
                        if c == code:
                            mmsg, mdata = merge(old, data)
                            self._pending_alerts[i] = (code, mmsg, level, mdata)
                            return
                if len(self._pending_alerts) < 64:
                    self._pending_alerts.append((code, msg, level, data))

    def flush_pending_alerts(self):
        with self._pending_alerts_lock:
            pending = list(self._pending_alerts)
            self._pending_alerts = []
        for code, msg, level, data in pending:
            try:
                self.link.emit_alert(code, msg=msg, level=level, data=data)
            except Exception:
                pass

    def snapshot_quote_subs(self):
        """Thread-safe snapshot of Gateway-managed quote subscriptions (excluding pump subs)."""
        with self._quote_subs_lock:
            return sorted(self.quote_subs.keys())

    def snapshot_logs(self, since_seq=0, min_level="INFO", limit=100):
        min_levelno = getattr(logging, str(min_level).upper(), logging.INFO)
        ring = self._log_ring
        if ring is None:
            return [], since_seq, 0
        return ring.snapshot(since_seq=since_seq, min_levelno=min_levelno, limit=limit)

    def _orphans_pending_count(self):
        me = self.backend.context_ref()
        with _get_orphan_lock():
            entries = _get_orphan_ledger().get(self.config.agent_id, ())
            cnt = 0
            for _seq, ctx_ref, _layer in entries:
                if ctx_ref is me:
                    cnt += 1
            return cnt

    def orphans_pending(self):
        return self._orphans_pending_count() > 0

    def _needs_main_timer(self):
        """Return True whenever any M-thread periodic task requires qgw_bridge_tick (D-22, §4.5)."""
        c = self.config
        return (
            c.dispatch_mode == "bridge"
            or c.subscribe_thread == "main"
            or c.log_console_level != "OFF"
            or c.trade_callback_mode in ("hybrid", "cache_poll")
            or c.download_thread == "main"
            or self.orphans_pending()
        )

    def start(self):
        if self._started:
            return
        self._started = True

        iv = self.config.gil_switch_interval_s
        if iv is not None and not self.is_resident:
            if sys.platform == "win32":
                # CPython win32 condvar.h truncates (DWORD)(us/1000); <1ms becomes 0ms busy-poll storm.
                iv = max(iv, 0.001)
            try:
                sys.setswitchinterval(iv)
            except Exception:
                pass

        self._setup_logging()
        cancel_result, self._supersede_cancel_result = self._supersede_cancel_result, None
        if cancel_result is not None:
            self.log.info("supersede timer cancel id=%s old=%s new=%s", *cancel_result)

        for acc in self.config.accounts:
            try:
                self.backend.set_account(acc["broker_account_id"])
            except Exception:
                self.log.exception("set_account failed for %s", acc["broker_account_id"])

        if self.is_resident:
            self._start_resident()
            return

        if self.config.trade_callback_mode in ("hybrid", "cache_poll"):
            try:
                self.backend.set_auto_trade_callback(True)
            except Exception:
                self.log.exception("set_auto_trade_callback(True) failed")
        self._register_callback()

        self.main_timer = False
        self.main_timer_reused = False
        if self._needs_main_timer():
            ctx_ref = self.backend.context_ref()
            if _timer_already_registered(ctx_ref, "qgw_bridge_tick"):
                self.main_timer = True
                self.main_timer_reused = True
            else:
                try:
                    self.backend.register_timer("qgw_bridge_tick", self.config.bridge_timer_period)
                    _mark_timer_registered(ctx_ref, "qgw_bridge_tick")
                    self.main_timer = True
                except Exception:
                    self.log.exception("register_timer failed")

        # Optional bridge pump symbols stored separately in _pump_subs so Gateway diff-sync
        # never unsubscribes them (Opus P1-5, Carbon P1-3)
        for sym in self.config.bridge_pump_symbols:
            try:
                gen = next(self._quote_gen_seq)
                sub_id = self.backend.subscribe_quote(sym, "tick", self.make_single_quote_cb(sym, gen))
                with self._quote_subs_lock:
                    self._pump_subs[sym] = sub_id
                    self._pump_quote_gen[sym] = gen
            except Exception:
                self.log.exception("bridge pump subscribe failed for %s", sym)

        self.dispatch_thread = threading.Thread(
            target=self._run_dispatch_guarded,
            name="qgw-dispatch-%s" % self.config.agent_id,
            daemon=True,
        )
        self.dispatch_thread.start()
        self.link.start()

    def _register_callback(self):
        arg = self.config.register_callback_arg
        if arg is None:
            return
        if not self.backend.has_api("register_callback"):
            if not self._register_callback_missing_warned:
                self._register_callback_missing_warned = True
                self.log.warning("register_callback unavailable on this host")
            return
        self._guard("register_callback", lambda: self.backend.register_callback(arg))

    def on_after_init(self, context_info):
        if isinstance(self.driver, TimerDriver):
            if threading.get_ident() == self.main_thread_ident:
                with pump_gate(self.pump) as allowed:
                    if allowed and self.pump.lease_active() and self._after_init_hooks():
                        self.ensure_timer_seed()
                        self._install_resident_timer()
        else:
            self._after_init_hooks()

    def _after_init_hooks(self):
        with registry_lock():
            if self.after_init_seen or self._stopping:
                return False
            self.after_init_seen = True
        if self.config.trade_callback_mode in ("hybrid", "cache_poll"):
            self._guard("after_init/set_auto_trade_callback", lambda: self.backend.set_auto_trade_callback(True))
        self._register_callback()
        return True

    def _run_dispatch_guarded(self):
        try:
            self.dispatcher.run_dispatch_loop()
        except BaseException:
            self.log.exception("qgw-dispatch thread exited abnormally")

    # ---- Resident single-thread mode (Issue #4/#5) ----

    def _start_resident(self):
        """The pump owns all resident I/O, on the boot thread, with no helper threads."""
        if self.config.trade_callback_mode in ("hybrid", "cache_poll"):
            try:
                self.backend.set_auto_trade_callback(True)
            except Exception as exc:
                self.log.warning("set_auto_trade_callback(True) unavailable (%s); relying on hooks", exc)
        elif self.config.resident_driver != "timer":
            self.log.warning(
                "resident mode with trade_callback_mode='hooks': trade events rely on opportunistic hooks only"
            )
        self._register_callback()
        if self.config.bridge_pump_symbols:
            self.log.info("bridge_pump_symbols ignored in resident mode (quotes use get_full_tick fallback)")
        self.main_timer = False
        self.main_timer_reused = False
        self.link.on_whole_row = self._on_whole_row
        self._prepare_resident_driver()
        if isinstance(self.driver, TimerDriver):
            self._install_resident_timer()
        else:
            self._start_trade_pull()

    def _prepare_resident_driver(self):
        if self.pump is not None:
            return
        if self.lease_gen is None:
            self.lease_gen = claim_lease(self.config.agent_id)
        if self.main_thread_ident is None:
            self.main_thread_ident = threading.get_ident()
        self.pump = ResidentPump(self, logger=self.log.getChild("pump"))
        driver_cls = TimerDriver if self.config.resident_driver == "timer" else BlockingDriver
        self.driver = driver_cls(self.pump)

    def _install_resident_timer(self):
        self.driver.install(self._register_resident_run_time)
        self.config.resident_blocking = self.driver.fallback == "blocking"

    def _register_resident_run_time(self):
        ctx_ref = self.backend.context_ref()
        if not _timer_already_registered(ctx_ref, "qgw_bridge_tick"):
            self.backend.register_timer("qgw_bridge_tick", self.config.timer_fallback_period)
            _mark_timer_registered(ctx_ref, "qgw_bridge_tick")
        else:
            self.main_timer_reused = True
        self.main_timer = True

    def ensure_timer_seed(self):
        """M thread only; a reentrant tick during seed must not begin connecting."""
        if self._timer_seed_done or self._timer_seed_started:
            return self._timer_seed_done
        self._timer_seed_started = True
        try:
            self._start_trade_pull()
        except Exception:
            # Unexpected pull setup failures must not prevent all gateway I/O. Individual
            # account seed failures are already retried by the pull-diff itself.
            self.log.exception("timer trade pull setup failed; continuing without pull-diff")
        finally:
            self._timer_seed_started = False
        self._timer_seed_done = True
        return True

    def _start_trade_pull(self):
        """Seed the pull-diff baseline synchronously before the first connect (no gateway RPC can race it)."""
        if self.config.trade_pull_mode == "off":
            return
        try:
            has = self.backend.has_api("get_trade_detail_data")
        except Exception:
            has = True
        if not has:
            self.log.warning("trade_pull_mode=%s but get_trade_detail_data is unavailable; pull-diff disabled",
                             self.config.trade_pull_mode)
            return
        pull = TradePullDiff(self, logger=self.log.getChild("pulldiff"))
        try:
            pull.seed_all()
        except Exception:
            self.log.exception("trade pull-diff seed failed; accounts retry on their next pull")
        self.pull = pull

    def run_forever(self):
        """Resident mode: block the calling (big-QMT init) thread in the pump until stopped or superseded."""
        if not self.is_resident:
            raise RuntimeError("run_forever() requires dispatch_mode='resident'")
        if self.config.resident_driver == "timer":
            if is_active_timer(self.config):
                raise RuntimeError("timer driver: init must return")
            self.ensure_timer_seed()
            return BlockingDriver(self.pump).run_forever()
        if not self._started:
            self.start()
        return self.driver.run_forever()

    def pump_once(self, timeout_s=None):
        """Resident mode: run exactly one pump tick (tests and custom drivers); False once stopped/superseded."""
        if not self.is_resident:
            raise RuntimeError("pump_once() requires dispatch_mode='resident'")
        if is_active_timer(self.config):
            raise RuntimeError("timer driver: use the host timer callback")
        if not self._started:
            self.start()
        if self.config.resident_driver == "timer":
            self.ensure_timer_seed()
        return self.pump.pump_once(timeout_s)

    def resident_chores(self, deadline=None, throttled=False):
        """Low-priority pump duties executed when the RPC heap is empty (deferred alerts flush every tick)."""
        if deadline is not None:
            self._timer_chores(deadline, throttled)
            return
        if self.downloader is not None and self.config.download_thread == "main":
            self._guard("download_step", self.downloader.step_main)
        if self.orphans_pending():
            self._guard(
                "reclaim_orphans",
                lambda: self.reclaim_orphans(
                    mono() + ORPHAN_TICK_BUDGET_MS / 1000.0,
                    min_items=1,
                    max_items=ORPHAN_TICK_MAX_ITEMS,
                ),
            )
        if self.config.log_console_level != "OFF":
            self._guard("pump_console", self.pump_console)
        self.flush_log_buffer(LOG_FILE_FLUSH_PER_TICK)
        self._expire_hot_orders()
        self._purge_dedup_tables(DEDUP_PURGE_PER_TICK)

    def _timer_chores(self, deadline, throttled):
        now = mono()
        if (not throttled and now >= self._download_next_mono and now < deadline
                and self.downloader is not None):
            self._download_next_mono = now + self.config.download_main_interval_s
            self._guard("download_step", self.downloader.step_main)
        now = mono()
        if now < deadline and self.orphans_pending():
            self._guard("reclaim_orphans", lambda: self.reclaim_orphans(min(now + 0.001, deadline), max_items=4))
        if mono() < deadline and self.config.log_console_level != "OFF":
            self._guard("pump_console", self.pump_console)
        if mono() < deadline:
            self.flush_log_buffer(16)
        if mono() < deadline:
            self._expire_hot_orders()
            self._purge_dedup_tables(32)

    def flush_log_buffer(self, max_records=LOG_FILE_FLUSH_PER_TICK):
        """Resident: write up to max_records buffered log records to the file sink (never holds agent locks)."""
        handler = self._log_handler
        if isinstance(handler, DirectRedactingHandler):
            return handler.flush_file(max_records=max_records)
        return 0

    def _expire_hot_orders(self, now=None):
        now = mono() if now is None else now
        hot = self._hot_orders
        while hot:
            key = next(iter(hot))
            if hot[key] > now:
                break
            hot.popitem(last=False)

    def has_warm_orders(self, now=None):
        """True while some non-terminal order was active within WARM_WINDOW_S (drives the 50ms WARM tick)."""
        self._expire_hot_orders(now)
        return bool(self._hot_orders)

    def clear_quote_fingerprints(self, symbols):
        """Forget emitted-quote fingerprints / hook timestamps so the next snapshot of ``symbols`` always ships."""
        for sym in symbols:
            self._last_emitted_quote_row.pop(sym, None)
            self._last_hook_quote_mono.pop(sym, None)

    def _on_whole_row(self, sym, row, filtered):
        """Pump thread (whole_batch_payloads): record hook freshness + fingerprint for watched symbols only."""
        if filtered or sym in self.quote_subs:
            self._last_hook_quote_mono[sym] = mono()
            self._last_emitted_quote_row[sym] = row[1:]

    def flush_deferred_alerts(self):
        dq = self._deferred_alerts
        while dq:
            try:
                code, msg, level, data = dq.popleft()
            except IndexError:
                break
            self.queue_alert(code, msg=msg, level=level, data=data)

    def release_resident_subscriptions(self):
        """Pump finalize on the M thread: unsubscribe live quotes within budget, then reclaim same-C orphans.

        Only over-budget leftovers reach the orphan ledger; orphans are left to a newer generation if one exists.
        """
        if threading.get_ident() != self.main_thread_ident:
            left = self._collect_and_clear_quote_subs()
            if left:
                self._append_orphans(left)
            return
        budget_s = self.config.quote_release_budget_ms / 1000.0
        left = self.release_quote_subs(mono() + budget_s)
        if left:
            self._append_orphans(left)
        newer = _get_process_registry().get(self.config.agent_id)
        if (newer is None or newer is self) and self.orphans_pending():
            self._guard("finalize_reclaim_orphans", lambda: self.reclaim_orphans(mono() + budget_s))

    def finalize_resident(self):
        """Owner-thread final cleanup of a resident runtime (CAS registry pop + logging close)."""
        unregister_runtime(self)
        self._close_logging()

    def _defer_hook_error(self, label, exc):
        self._hook_errors += 1
        self._deferred_alerts.append(("CALLBACK_ERROR", "%s: %s" % (label, str(exc)[:300]), "WARNING", None))
        self._hook_dirty = True

    def _hook_enqueue(self, label, kind, build):
        """Resident hook path: normalize immediately (pybind objects may expire) and append; no locks, no I/O."""
        try:
            payload = build()
        except Exception as exc:
            self._defer_hook_error(label, exc)
            return
        if is_active_timer(self.config):
            if kind == "state":
                etype, ckey, norm = payload
                with self._hook_state_lock:
                    self._hook_state_inbox[(etype, ckey)] = norm
            else:
                self._hook_trade_inbox.append((kind, payload))
        else:
            self._hook_inbox.append((kind, payload))
        self._hook_dirty = True

    def process_state_inbox(self, max_items, deadline):
        for _ in range(max_items):
            if mono() >= deadline or self._stopping:
                break
            with self._hook_state_lock:
                if not self._hook_state_inbox:
                    break
                (etype, ckey), norm = self._hook_state_inbox.popitem(last=False)
            self._guard("hook_state", lambda: self._emit_state(etype, ckey, norm))

    def process_hook_inbox(self, max_items, deadline=None):
        """Pump-thread drain of opportunistic hook events (cache_poll: trade hooks only wake the pump)."""
        inbox = self._hook_inbox if deadline is None else self._hook_trade_inbox
        cache_only = self.config.trade_callback_mode == "cache_poll"
        n = 0
        while inbox and n < max_items and (deadline is None or (mono() < deadline and not self._stopping)):
            try:
                kind, payload = inbox.popleft()
            except IndexError:
                break
            n += 1
            if kind == "state":
                etype, ckey, norm = payload
                self._guard("hook_state", lambda e=etype, k=ckey, p=norm: self._emit_state(e, k, p))
            elif cache_only:
                # Trade hooks only wake the pump. Count the foreign event when its cache copy is consumed.
                continue
            elif kind == "order":
                self._guard("hook_order", lambda p=payload: self._emit_order_norm(p, "hook"))
            elif kind == "deal":
                self._guard("hook_deal", lambda p=payload: self._emit_deal_norm(p, "hook"))
            elif kind == "order_error":
                self._guard("hook_order_error", lambda p=payload: self._emit_order_error_norm(p, "hook"))
        return n

    def ensure_dispatch_thread_alive(self):
        """Called by qgw-hb to respawn dispatch thread if it died unexpectedly (§5.4)."""
        if self._stopping:
            return
        t = self.dispatch_thread
        if t is not None and not t.is_alive():
            self.log.error("qgw-dispatch thread died unexpectedly; respawning")
            nt = threading.Thread(
                target=self._run_dispatch_guarded,
                name="qgw-dispatch-%s" % self.config.agent_id,
                daemon=True,
            )
            self.dispatch_thread = nt
            nt.start()

    def _on_file_log_fail(self, exc):
        err_text = repr(exc)[:300]
        self._log_mode = "memory"
        self._log_error = err_text
        if self.is_resident:
            # Called from inside a logging handler: never touch emit_lock/sockets here, the pump ships it later.
            self._deferred_alerts.append(("SANDBOX_FILEIO_DISABLED", err_text, "WARNING", None))
            return
        self.queue_alert("SANDBOX_FILEIO_DISABLED", msg=err_text, level="WARNING")

    def _setup_logging(self):
        # Step 1: Set this instance level independently of any other strategy.
        root_logger = logging.getLogger("qmt_agent")
        root_logger.propagate = False
        self.log.setLevel(getattr(logging, self.config.log_level, logging.INFO))

        # Step 2: Always create/reuse MemoryRingHandler regardless of log_dir
        ring = self._log_ring
        if ring is None:
            ring = MemoryRingHandler(self.config.log_ring_capacity, secrets_fn=self._active_secrets)
            self._log_ring = ring
        handlers = [ring]
        fh = None

        # Step 3: Optional file handler with sandbox fail-safe degradation
        if self.config.log_dir:
            try:
                if not os.path.isdir(self.config.log_dir):
                    os.makedirs(self.config.log_dir)
                log_path = os.path.join(self.config.log_dir, "agent_%s.log" % self.config.agent_id)
                # Probe builtin open() so restricted-builtins sandboxes (S1) also trigger degradation
                with open(log_path, "a", encoding="utf-8"):
                    pass
                cand_fh = SafeRotatingFileHandler(
                    log_path,
                    max_bytes=50 * 1024 * 1024,
                    backup_count=5,
                    on_fail=self._on_file_log_fail,
                    secrets_fn=self._active_secrets,
                )
                cand_fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
                cand_fh.stream = cand_fh._open()
                fh = cand_fh
                handlers.append(fh)
                self._log_mode = "file+memory"
                self._log_error = None
            except Exception as exc:
                self._log_mode = "memory"
                self._log_error = repr(exc)[:300]
                if self.is_resident:
                    self._deferred_alerts.append(("SANDBOX_FILEIO_DISABLED", self._log_error, "WARNING", None))
                else:
                    self.queue_alert("SANDBOX_FILEIO_DISABLED", msg=self._log_error, level="WARNING")
        else:
            self._log_mode = "memory"
            self._log_error = None

        if self.is_resident:
            # Step 4 (resident): synchronous zero-thread handler; no QueueListener background thread (Issue #4).
            # The ring is written inline; file records are buffered and flushed by the pump (resident_chores).
            dh = DirectRedactingHandler([ring], secrets_fn=self._active_secrets, file_handler=fh)
            dh.setLevel(self.log.level)
            dh.addFilter(_TokenRedactingFilter(self.config.auth_token, self))
            root_logger.addHandler(dh)
            with self._log_lock:
                self._log_handler = dh
                self._log_listener = None
                self._log_file_handler = fh
            _update_log_owner(self, acquiring=True)
            return

        # Step 4: RedactingQueueHandler + QueueListener
        log_q = queue.Queue(maxsize=10000)
        qh = RedactingQueueHandler(log_q, secrets_fn=self._active_secrets)
        qh.setLevel(self.log.level)
        qh.addFilter(_TokenRedactingFilter(self.config.auth_token, self))
        listener = logging.handlers.QueueListener(log_q, *handlers, respect_handler_level=True)
        listener.start()
        root_logger.addHandler(qh)
        with self._log_lock:
            self._log_handler = qh
            self._log_listener = listener
            self._log_file_handler = fh
        _update_log_owner(self, acquiring=True)

    def _detach_logging(self):
        """Non-blocking detach on reboot: remove handler, close file handle, wake listener without joining."""
        with self._log_lock:
            listener = self._log_listener
            handler = self._log_handler
            fh = self._log_file_handler
            self._log_handler = None
            self._log_file_handler = None
        _update_log_owner(self, acquiring=False)
        if handler is not None:
            try:
                logging.getLogger("qmt_agent").removeHandler(handler)
            except Exception:
                pass
            if isinstance(handler, DirectRedactingHandler):
                # Reboot path runs on the new boot() thread: bounded flush only (never stall boot on disk I/O).
                handler.detach_targets(flush_max=LOG_FILE_FLUSH_PER_TICK)
        if fh is not None:
            try:
                fh.close()
            except Exception:
                pass
        if listener is not None:
            try:
                listener.queue.put_nowait(listener._sentinel)
            except Exception:
                pass

    def _log_lifecycle(self, level, msg, *args, exc_info=False):
        if self._log_handler is None and self._log_ring is not None and self.log.isEnabledFor(level):
            exc = sys.exc_info() if exc_info else None
            self._log_ring.handle(self.log.makeRecord(self.log.name, level, "", 0, msg, args, exc))
        self.log.log(level, msg, *args, exc_info=exc_info)

    def _close_logging(self):
        """Stop QueueListener and explicitly close RotatingFileHandler (prevents Windows WinError 32)."""
        with self._log_lock:
            listener = self._log_listener
            handler = self._log_handler
            fh = self._log_file_handler
            self._log_listener = None
            self._log_handler = None
            self._log_file_handler = None
        _update_log_owner(self, acquiring=False)
        if handler is not None:
            try:
                logging.getLogger("qmt_agent").removeHandler(handler)
            except Exception:
                pass
            if isinstance(handler, DirectRedactingHandler):
                handler.detach_targets(flush_max=None)
        if listener is not None:
            try:
                listener.stop()
            except Exception:
                pass
        if fh is not None:
            try:
                fh.close()
            except Exception:
                pass

    def pump_console(self):
        """Print up to 5 buffered log lines >= log_console_level strictly on the M thread (§4.4)."""
        if self.config.log_console_level == "OFF":
            return
        if self.main_thread_ident is None or threading.get_ident() != self.main_thread_ident:
            return
        ring = self._log_ring
        if ring is None:
            return
        min_levelno = getattr(logging, self.config.log_console_level, logging.WARNING)
        lines, new_cursor = ring.drain_console(self._console_cursor, min_levelno, 5)
        self._console_cursor = new_cursor
        for line in lines:
            try:
                print(line)
            except Exception:
                break

    def _collect_and_clear_quote_subs(self):
        seen = set()
        items = []
        with self._quote_subs_lock:
            all_seqs = list(self.quote_subs.values()) + list(self._pump_subs.values())
            if self.whole_quote_sub_id is not None:
                all_seqs.append(self.whole_quote_sub_id)
            self.quote_subs.clear()
            self._quote_gen.clear()
            self._quote_pending.clear()
            self._pump_subs.clear()
            self._pump_quote_gen.clear()
            self._whole_gen += 1
            self._whole_latest.clear()
            self.whole_quote_sub_id = None
            self.whole_quote_codes = []
        for seq in all_seqs:
            if seq is None or seq in seen:
                continue
            seen.add(seq)
            items.append((seq, self.backend.seq_layer(seq)))
        return items

    def _acquire_m_api_lock(self, deadline, force_min=False):
        if self.config.dispatch_mode != "direct":
            return False, True
        if not force_min and mono() >= deadline:
            return False, False
        acquired = self.dispatcher.api_lock.acquire(False)
        return acquired, acquired

    def release_quote_subs(self, deadline):
        """Release active quote subscriptions on M thread within deadline; return leftover [(seq, layer)] (§3.3)."""
        items = self._collect_and_clear_quote_subs()
        left = []
        for idx, (seq, layer) in enumerate(items):
            if mono() >= deadline:
                left.extend(items[idx:])
                break
            acquired, ok = self._acquire_m_api_lock(deadline)
            if not ok:
                left.extend(items[idx:])
                break
            try:
                self.backend.unsubscribe_seq(seq, layer)
            except Exception:
                self._log_lifecycle(logging.DEBUG, "release unsubscribe_seq(%s) failed", seq, exc_info=True)
            finally:
                if acquired:
                    self.dispatcher.api_lock.release()
        return left

    def _append_orphans(self, items):
        if not items:
            return []
        ctx_ref = self.backend.context_ref()
        entries = [(seq, ctx_ref, layer) for seq, layer in items]
        with _get_orphan_lock():
            ledger = _get_orphan_ledger()
            lst = ledger.setdefault(self.config.agent_id, [])
            lst.extend(entries)
            if len(lst) > ORPHAN_LEDGER_CAP:
                overflow = len(lst) - ORPHAN_LEDGER_CAP
                del lst[:overflow]
                self.orphan_subs_discarded += overflow
        return entries

    def reclaim_orphans(self, deadline, min_items=0, max_items=None):
        """Reclaim same-ContextInfo orphan subscriptions within budget; discard foreign ContextInfo entries (§3.3)."""
        with _get_orphan_lock():
            ledger = _get_orphan_ledger()
            entries = ledger.pop(self.config.agent_id, None)
        if not entries:
            return 0

        me = self.backend.context_ref()
        matching = []
        foreign = 0
        for seq, ctx_ref, layer in entries:
            if ctx_ref is me:
                matching.append((seq, ctx_ref, layer))
            else:
                foreign += 1

        if foreign:
            self.orphan_subs_discarded += foreign
            if self._log_handler is not None:
                self.log.warning("discarded %d orphan quote subscriptions from foreign context", foreign)
            elif self._log_ring is not None:
                self._log_ring.emit(
                    self.log.makeRecord(
                        self.log.name,
                        logging.WARNING,
                        globals().get("__file__", "<qgw-bundle:qmt_agent>"),
                        0,
                        "discarded %d orphan quote subscriptions from foreign context",
                        (foreign,),
                        None,
                    )
                )

        processed = 0
        for seq, _ctx_ref, layer in matching:
            if max_items is not None and processed >= max_items:
                break
            if processed >= min_items and mono() >= deadline:
                break
            acquired, ok = self._acquire_m_api_lock(deadline, force_min=(processed < min_items))
            if not ok:
                break
            try:
                self.backend.unsubscribe_seq(seq, layer)
            except Exception:
                self.log.debug("reclaim orphan unsubscribe_seq(%s) failed", seq, exc_info=True)
            finally:
                if acquired:
                    self.dispatcher.api_lock.release()
            processed += 1

        self.orphan_subs_reclaimed += processed
        rest = matching[processed:]
        became_empty = False
        with _get_orphan_lock():
            ledger = _get_orphan_ledger()
            if rest:
                existing = ledger.get(self.config.agent_id, [])
                combined = rest + existing
                if len(combined) > ORPHAN_LEDGER_CAP:
                    overflow = len(combined) - ORPHAN_LEDGER_CAP
                    del combined[:overflow]
                    self.orphan_subs_discarded += overflow
                ledger[self.config.agent_id] = combined
            else:
                if not ledger.get(self.config.agent_id):
                    ledger.pop(self.config.agent_id, None)
                    became_empty = True

        if became_empty:
            self.queue_alert(
                "ORPHAN_SUBS_RECLAIMED",
                msg="reclaimed=%d discarded=%d" % (self.orphan_subs_reclaimed, self.orphan_subs_discarded),
                level="INFO",
                data={"count": self.orphan_subs_reclaimed, "discarded": self.orphan_subs_discarded},
            )
        return processed

    def _begin_timer_shutdown(self, reason, release_deadline):
        # Publish the phase B handoff only after transports are closed and the ledger is ready.
        with registry_lock():
            first = not self._stopping
            if first:
                self._stopping = True
                revoke_lease(self.config.agent_id, up_to_gen=self.lease_gen)
                note_stop(self.config.agent_id, self)
                unregister_runtime(self)
                release_accounts(self)
        owner = threading.get_ident() == self.main_thread_ident
        if first:
            self.link.begin_shutdown(reason)
            self.dispatcher.stop()
            if self.downloader is not None:
                self.downloader.stop()
            if not owner:
                self._phase_b_claims = self._append_orphans(self._collect_and_clear_quote_subs())
            self._detach_logging()
            self._phase_a_done = True
        if owner:
            cancel_source = "supersede" if reason == "reboot" else ("self" if reason == "superseded" else "stop")
            self.finish_timer_shutdown(cancel_source, release_deadline)
        return None

    def finish_timer_shutdown(self, cancel_source, deadline=None):
        if not self._phase_a_done or threading.get_ident() != self.main_thread_ident:
            return False
        if self._phase_b_started:
            return self.pump.finalized
        self._phase_b_started = True
        if deadline is None:
            deadline = mono() + self.config.quote_release_budget_ms / 1000.0
        if cancel_source == "stop":
            self.driver.stop_cancel()
        elif cancel_source == "self":
            self.driver._self_cancel()
        try:
            self.pump._disconnect("shutdown", quiet=True)
            self._release_timer_claims(deadline)
            self._append_orphans(self.release_quote_subs(deadline))
            newer = _get_process_registry().get(self.config.agent_id)
            if (newer is None or newer is self) and mono() < deadline and self.orphans_pending():
                self.reclaim_orphans(deadline)
        except Exception:
            self._log_lifecycle(logging.ERROR, "timer finalize: quote subscription release failed", exc_info=True)
        finally:
            self.pump.finalized = True
            if self.pump.exit_reason is None:
                self.pump.exit_reason = self.pump._lease_exit_reason()
            self.finalize_resident()
        return True

    def _release_timer_claims(self, deadline):
        if not self._phase_b_claims:
            return
        # The ledger may already be owned by the next generation's reclaim. Match by identity,
        # never by seq/context equality: the host can reuse a subscription number.
        claims, self._phase_b_claims = self._phase_b_claims, []
        claimed_ids = {id(entry) for entry in claims}
        with _get_orphan_lock():
            ledger = _get_orphan_ledger()
            entries = ledger.get(self.config.agent_id)
            if not entries:
                return
            ready = [entry for entry in entries if id(entry) in claimed_ids]
            entries[:] = [entry for entry in entries if id(entry) not in claimed_ids]
            if not entries:
                ledger.pop(self.config.agent_id, None)
        for i, (seq, ctx, layer) in enumerate(ready):
            if mono() >= deadline:
                with _get_orphan_lock():
                    ledger = _get_orphan_ledger()
                    entries = ledger.setdefault(self.config.agent_id, [])
                    entries[:0] = ready[i:]
                    if len(entries) > ORPHAN_LEDGER_CAP:
                        overflow = len(entries) - ORPHAN_LEDGER_CAP
                        del entries[:overflow]
                        self.orphan_subs_discarded += overflow
                break
            try:
                self.backend.unsubscribe_seq(seq, layer)
            except Exception:
                self._log_lifecycle(logging.DEBUG, "release unsubscribe_seq(%s) failed", seq, exc_info=True)

    def begin_shutdown(self, reason="shutdown", release_deadline=None):
        """Begin shutdown; resident timer host cleanup runs only on its boot thread."""
        if self.driver is not None and is_active_timer(self.config):
            return self._begin_timer_shutdown(reason, release_deadline)
        if self._stopping:
            return None
        self._stopping = True
        with self._quote_subs_lock:
            self._whole_gen += 1
            self._whole_latest.clear()
            self._quote_gen.clear()
            self._quote_pending.clear()
        release_accounts(self)
        _update_log_owner(self, acquiring=False)
        if self.is_resident and self.lease_gen is not None:
            revoke_lease(self.config.agent_id, up_to_gen=self.lease_gen)
        if self.is_resident:
            note_stop(self.config.agent_id, self)

        # Resident + stop() from a foreign (UI/rerun) thread while the pump runs: do NOT orphan the live quote
        # subscriptions here; the M thread is about to leave run_forever() and releases them in pump.finalize()
        # with ContextInfo still valid (only the over-budget remainder goes to the orphan ledger).
        pump = self.pump if self.is_resident else None
        owner_releases = pump is not None and pump.running and threading.get_ident() != self.main_thread_ident
        if self.main_thread_ident is not None and not owner_releases:
            if threading.get_ident() == self.main_thread_ident:
                dl = (
                    release_deadline
                    if release_deadline is not None
                    else (mono() + self.config.quote_release_budget_ms / 1000.0)
                )
                left = self.release_quote_subs(dl)
            else:
                left = self._collect_and_clear_quote_subs()
            if left:
                self._append_orphans(left)

        if self.downloader is not None:
            try:
                self.downloader.stop()
            except Exception:
                pass
        self.dispatcher.stop()
        self.link.begin_shutdown(reason)

        if self.is_resident:
            # Zero threads: closing the transport wakes a pump blocked in recv(); the pump thread finalizes
            # itself. Without an active pump (never run / stepped manually) clean up inline right now.
            if pump is None or not pump.running:
                if pump is not None:
                    pump.finalized = True
                self.finalize_resident()
            return None

        threads = []
        for t in [self.link.link_thread, self.link.hb_thread, self.dispatch_thread] + list(self.link.all_writers):
            if t is not None and t.is_alive():
                threads.append(t)

        def _reap():
            deadline = mono() + 5.0
            for t in threads:
                rem = max(0.05, deadline - mono())
                t.join(rem)
            self._close_logging()

        reaper = threading.Thread(
            target=_reap,
            name="qgw-reaper-%s" % self.config.agent_id,
            daemon=True,
        )
        self._reaper = reaper
        reaper.start()
        return reaper

    def stop_sync(self, reason="shutdown", timeout_s=5.0):
        if self.is_resident:
            self.begin_shutdown(reason)
            pump = self.pump
            if pump is not None and pump.running and threading.get_ident() != self.main_thread_ident:
                pump.wait_exit(timeout_s)
            return
        reaper = self.begin_shutdown(reason)
        if reaper is None:
            reaper = self._reaper
        if reaper is not None:
            reaper.join(timeout_s)

    def sys_info(self):
        return {
            "agent_id": self.config.agent_id,
            "provider": self.config.provider,
            "instance_id": self.instance_id,
            "agent_version": AGENT_VERSION,
            "py_version": py_version_str(),
            "dispatch_mode": self.config.dispatch_mode,
            "subscribe_thread": self.config.subscribe_thread,
            "boot_us": self.boot_us,
            "aseq_head": self.link.aseq_head(),
            "missing_api": list(self.missing_api),
            "active_quote_subs": self.snapshot_quote_subs(),
            "whole_quote_active": self.whole_quote_sub_id is not None,
            "log_mode": self._log_mode,
            "log_error": self._log_error,
            "log_ring_dropped": self._log_ring.dropped if self._log_ring is not None else 0,
            "api_layers": self.backend.api_layers(),
            "x_layer_enabled": self.config.x_layer_enabled,
            "orphan_subs_pending": self._orphans_pending_count(),
            "orphan_subs_reclaimed": self.orphan_subs_reclaimed,
            "orphan_subs_discarded": self.orphan_subs_discarded,
            "boot_inline_unsub_us": self.boot_inline_unsub_us,
            "main_timer": self.main_timer,
            "main_timer_reused": self.main_timer_reused,
            "download_queue": self.downloader.queue_len() if self.downloader is not None else 0,
            "trade_callback_mode": self.config.trade_callback_mode,
            "foreign_account_events": self.foreign_account_events,
            "stale_hook_drops": self.stale_hook_drops,
            "after_init_seen": self.after_init_seen,
            "accounts_claimed": accounts_claimed(self),
            "abi": ABI_VERSION,
            "lease_gen": self.lease_gen,
            "pump": self.pump.stats() if self.pump is not None else None,
            "resident_driver": self.config.resident_driver,
            "driver": self.driver.stats() if self.driver is not None else None,
            "trade_pull": self.pull.stats() if self.pull is not None else None,
            "gateway_url_active": self.link.failover.current_url(),
            "transport_failovers": self.link.failover.failovers,
        }

    # ---- M-thread guarded callbacks (§5.4, §5.8, §4.5) ----

    def _guard(self, label, fn):
        try:
            return fn()
        except Exception as exc:
            now_m = mono()
            if (now_m - self._err_alert_at) >= 1.0:
                self._err_alert_at = now_m
                self.log.exception("callback %s error: %s", label, exc)
                try:
                    self.link.emit_alert("CALLBACK_ERROR", msg="%s: %s" % (label, str(exc)[:300]))
                except Exception:
                    pass

    def _maybe_drain_bridge(self):
        if self.config.dispatch_mode == "bridge" or self.config.subscribe_thread == "main":
            self._guard("drain_bridge", self.dispatcher.drain_bridge)

    def _dedup_enabled(self):
        return self.config.trade_callback_mode in ("hybrid", "cache_poll")

    def _hybrid_dedup_seen(self, key):
        """Strong-key LRU dedup (exact order transition / real trade_id / unique remark)."""
        if not self._dedup_enabled():
            return False
        return self._strong_dedup_mark(key)

    def _strong_dedup_mark(self, key):
        """Check-and-insert into the shared strong-key LRU; True when ``key`` was already present."""
        with self._cb_dedup_lock:
            if key in self._cb_dedup:
                self._cb_dedup.move_to_end(key)
                return True
            self._cb_dedup[key] = True
            while len(self._cb_dedup) > HYBRID_DEDUP_CAP:
                self._cb_dedup.popitem(last=False)
            return False

    def _weak_credit_suppressed(self, key, source):
        """Cross-source credit table: one hook delivery cancels exactly one cache delivery of the same key.

        Every credit carries its own expiry (``deque`` of ``now + WEAK_DEDUP_TTL_S``) so a periodic single-source
        stream never renews stale credits. Identical events from the SAME source are all emitted (two SYNTH fills,
        two remark-less rejects, a legitimately revisited order state).
        """
        if not self._dedup_enabled():
            return False
        now = mono()
        mine = 0 if source == "hook" else 1
        other = 1 - mine
        with self._cb_dedup_lock:
            tbl = self._weak_credits
            entry = tbl.get(key)
            if entry is not None:
                for dq in entry:
                    while dq and dq[0] <= now:
                        dq.popleft()
                if entry[other]:
                    entry[other].popleft()
                    if not entry[0] and not entry[1]:
                        del tbl[key]
                    return True
            else:
                entry = (deque(), deque())
                tbl[key] = entry
            entry[mine].append(now + WEAK_DEDUP_TTL_S)
            tbl.move_to_end(key)
            while len(tbl) > HYBRID_DEDUP_CAP:
                tbl.popitem(last=False)
            return False

    def _purge_dedup_tables(self, max_items):
        """Resident chores: drop expired cross-source credits from the oldest entries (bounded work per tick)."""
        now = mono()
        with self._cb_dedup_lock:
            tbl = self._weak_credits
            for key in list(itertools.islice(tbl, max_items)):
                entry = tbl.get(key)
                if entry is None:
                    continue
                for dq in entry:
                    while dq and dq[0] <= now:
                        dq.popleft()
                if not entry[0] and not entry[1]:
                    del tbl[key]

    def _dedup_suppressed(self, strong_key, source):
        strong, key = strong_key
        if strong:
            return self._hybrid_dedup_seen(key)
        return self._weak_credit_suppressed(key, source)

    def _order_suppressed(self, norm, source):
        """Order states are revisitable (50 -> 51 -> 50, 55 -> 52 -> 55 when a cancel is rejected), so orders
        are never deduped by a lifetime set: only a same-source consecutive repeat of the exact state is dropped,
        and hook/cache copies of one transition cancel 1:1 through the per-credit-TTL cross-source table."""
        if not self._dedup_enabled():
            return False
        ident, state, weak_key = _order_dedup_parts(norm)
        if ident is None:
            return self._weak_credit_suppressed(weak_key, source)
        last_key = (source,) + ident
        with self._cb_dedup_lock:
            last = self._order_last.get(last_key)
            self._order_last[last_key] = state
            self._order_last.move_to_end(last_key)
            while len(self._order_last) > ORDER_LAST_STATE_CAP:
                self._order_last.popitem(last=False)
        if last == state:
            return True
        return self._weak_credit_suppressed(ident + state, source)

    def _track_order_activity(self, norm):
        """Adaptive-tick bookkeeping: non-terminal orders keep the pump WARM (50ms) for WARM_WINDOW_S."""
        if not self.is_resident:
            return
        baid = norm.get("broker_account_id") or ""
        atype = norm.get("account_type") or ""
        keys = []
        remark = norm.get("remark") or ""
        sys_id = norm.get("order_sys_id") or ""
        if remark:
            keys.append((baid, atype, "R:" + remark))
        if sys_id:
            keys.append((baid, atype, "S:" + sys_id))
        if not keys:
            return
        hot = self._hot_orders
        if norm.get("status") in TERMINAL_ORDER_STATUSES:
            for k in keys:
                hot.pop(k, None)
            return
        for k in keys[1:]:
            hot.pop(k, None)
        hot[keys[0]] = mono() + WARM_WINDOW_S
        hot.move_to_end(keys[0])
        while len(hot) > HOT_ORDERS_CAP:
            hot.popitem(last=False)

    def _owned_event(self, norm):
        baid = norm.get("broker_account_id")
        if not baid or self.config.callback_account_filter == "all":
            return True
        atype = norm.get("account_type")
        if ((baid, atype) in self._owned if atype else baid in self._owned_ids):
            return True
        self.foreign_account_events += 1
        return False

    def _emit_state(self, etype, ckey, norm):
        if self._owned_event(norm):
            self.link.emit_state(etype, ckey, norm)

    def _normalize_order(self, order_info):
        return normalize_order(
            order_info,
            config=self.config,
            placeholders=self.config.sysid_placeholders,
            include_raw=self.config.normalize_include_raw,
            include_order_id=True,
        )

    def _normalize_deal(self, deal_info):
        return normalize_trade(
            deal_info,
            config=self.config,
            placeholders=self.config.sysid_placeholders,
            include_raw=self.config.normalize_include_raw,
            include_order_id=True,
        )

    def _emit_order_norm(self, norm, source):
        if not self._owned_event(norm):
            return False
        self._order_cache.observe(norm)
        if self._order_suppressed(norm, source):
            return False
        self.link.emit_reliable(MSG_ORDER_UPDATE, norm)
        self._track_order_activity(norm)
        if self.pull is not None:
            self.pull.observe_push("order", norm)
        return True

    def _emit_deal_norm(self, norm, source):
        if not self._owned_event(norm):
            return False
        strong, key = _deal_dedup_key(norm)
        if strong and self.pull is not None:
            # The pull-diff shares the strong trade LRU in every callback mode (hooks included), so a pull copy and
            # a push copy of one real trade_id suppress each other in both directions.
            if self._strong_dedup_mark(key):
                return False
        elif self._dedup_suppressed((strong, key), source):
            return False
        norm = self._backfill_order_event(norm)
        self.link.emit_reliable(MSG_TRADE, norm)
        if self.pull is not None:
            self.pull.observe_push("deal", norm)
        return True

    def _emit_pull_order(self, norm):
        """Pull-diff order_update: bypasses the 2-slot hook/cache credit table (pull dedups on its own baseline)."""
        if not self._owned_event(norm):
            return False
        self._order_cache.observe(norm)
        self.link.emit_reliable(MSG_ORDER_UPDATE, norm)
        self._track_order_activity(norm)
        return True

    def _emit_pull_deal(self, norm):
        """Pull-diff trade: a strong trade_id is check-and-inserted into the shared strong LRU, so a cache copy that
        arrives right after (push takeover window) is suppressed, and vice versa."""
        if not self._owned_event(norm):
            return False
        strong, key = _deal_dedup_key(norm)
        if strong and self._strong_dedup_mark(key):
            return False
        norm = self._backfill_order_event(norm)
        self.link.emit_reliable(MSG_TRADE, norm)
        return True

    def _emit_order_error_norm(self, norm, source):
        if not self._owned_event(norm):
            return False
        if self._dedup_suppressed(_order_error_dedup_key(norm), source):
            return False
        self.link.emit_reliable(MSG_ORDER_ERROR, self._backfill_order_event(norm))
        return True

    def _backfill_order_event(self, norm):
        # Enrich only the emitted copy so a caller reusing the normalized row keeps the original dedup identity.
        payload = dict(norm)
        self._order_cache.backfill(payload)
        return payload

    def _handle_order(self, order_info, source="hook"):
        return self._emit_order_norm(self._normalize_order(order_info), source)

    def _handle_deal(self, deal_info, source="hook"):
        return self._emit_deal_norm(self._normalize_deal(deal_info), source)

    def _handle_order_error(self, order_args, err_msg, source="hook"):
        return self._emit_order_error_norm(normalize_order_error(order_args, err_msg, config=self.config), source)

    @staticmethod
    def _split_order_error_item(obj):
        """Cache ordererror items may be (orderArgs, errMsg) pairs, dicts, or objects with errMsg/m_strErrorMsg."""
        if isinstance(obj, (tuple, list)) and len(obj) == 2:
            return obj[0], obj[1] if obj[1] is not None else ""
        if isinstance(obj, dict):
            emsg = obj.get("errMsg")
            if emsg is None:
                emsg = obj.get("m_strErrorMsg", "")
            return obj, emsg
        emsg = _safe_getattr(obj, "errMsg")
        if emsg is _MISSING or emsg is None:
            emsg = _safe_getattr(obj, "m_strErrorMsg")
        if emsg is _MISSING or emsg is None:
            emsg = ""
        return obj, emsg

    def _drain_trade_callback_caches(self, max_items=HYBRID_TICK_MAX_ITEMS, deadline=None):
        """Drain QMT callback caches into _cb_backlog and process at most 200 items per tick (§5.5)."""
        acquired = False
        can_drain = True
        if self.config.dispatch_mode == "direct":
            acquired = self.dispatcher.api_lock.acquire(False)
            can_drain = acquired
        if can_drain:
            try:
                for kind in ("order", "deal", "ordererror"):
                    if deadline is not None and (mono() >= deadline or self._stopping):
                        self._hook_dirty = True  # An unread cache should be serviced next tick.
                        break
                    try:
                        items = self.backend.drain_callback_cache(kind) or []
                    except Exception:
                        self.log.debug("drain_callback_cache(%s) failed", kind, exc_info=True)
                        continue
                    for obj in items:
                        self._cb_backlog.append((kind, obj))
            finally:
                if acquired:
                    self.dispatcher.api_lock.release()

        processed = 0
        while self._cb_backlog and processed < max_items:
            if deadline is not None and (mono() >= deadline or self._stopping):
                break
            kind, obj = self._cb_backlog.popleft()
            processed += 1
            if kind == "order":
                self._guard("cache_order", lambda o=obj: self._handle_order(o, source="cache"))
            elif kind == "deal":
                self._guard("cache_deal", lambda o=obj: self._handle_deal(o, source="cache"))
            elif kind == "ordererror":
                oargs, emsg = self._split_order_error_item(obj)
                self._guard(
                    "cache_order_error",
                    lambda o=oargs, m=emsg: self._handle_order_error(o, m, source="cache"),
                )

        return processed

    def _legacy_trade_hooks_enabled(self):
        return self.config.trade_callback_mode != "cache_poll"

    def on_order(self, context_info, order_info):
        if self.is_resident:
            self._hook_enqueue("on_order", "order", lambda: self._normalize_order(order_info))
            return
        if self._legacy_trade_hooks_enabled():
            self._guard("on_order", lambda: self._handle_order(order_info, source="hook"))
        self._maybe_drain_bridge()

    def on_deal(self, context_info, deal_info):
        if self.is_resident:
            self._hook_enqueue("on_deal", "deal", lambda: self._normalize_deal(deal_info))
            return
        if self._legacy_trade_hooks_enabled():
            self._guard("on_deal", lambda: self._handle_deal(deal_info, source="hook"))
        self._maybe_drain_bridge()

    def _account_state(self, account_info):
        norm = normalize_account(account_info, config=self.config)
        ckey = "acct:%s:%s" % (norm["broker_account_id"], norm["account_type"])
        return MSG_ACCOUNT_UPDATE, ckey, norm

    def _position_state(self, position_info):
        norm = normalize_position(position_info, config=self.config)
        ckey = "pos:%s:%s:%s" % (
            norm["broker_account_id"],
            norm.get("account_type") or "",
            norm["symbol"],
        )
        return MSG_POSITION_UPDATE, ckey, norm

    def on_account(self, context_info, account_info):
        if self.is_resident:
            self._hook_enqueue("on_account", "state", lambda: self._account_state(account_info))
            return

        def _work():
            etype, ckey, norm = self._account_state(account_info)
            self._emit_state(etype, ckey, norm)
        self._guard("on_account", _work)
        self._maybe_drain_bridge()

    def on_position(self, context_info, position_info):
        if self.is_resident:
            self._hook_enqueue("on_position", "state", lambda: self._position_state(position_info))
            return

        def _work():
            etype, ckey, norm = self._position_state(position_info)
            self._emit_state(etype, ckey, norm)
        self._guard("on_position", _work)
        self._maybe_drain_bridge()

    def on_order_error(self, context_info, order_args, err_msg):
        if self.is_resident:
            self._hook_enqueue(
                "on_order_error",
                "order_error",
                lambda: normalize_order_error(order_args, err_msg, config=self.config),
            )
            return
        if self._legacy_trade_hooks_enabled():
            self._guard("on_order_error", lambda: self._handle_order_error(order_args, err_msg, source="hook"))
        self._maybe_drain_bridge()

    def on_tick_main(self, context_info):
        """M-thread periodic pipeline: bridge drain, orphan reclaim, hybrid cache, main download, console (§4.5)."""
        if self.is_resident:
            if self.driver is not None and is_active_timer(self.config):
                self.driver.assist()
            return
        self._maybe_drain_bridge()
        if self.orphans_pending():
            self._guard(
                "reclaim_orphans",
                lambda: self.reclaim_orphans(
                    mono() + ORPHAN_TICK_BUDGET_MS / 1000.0,
                    min_items=1,
                    max_items=ORPHAN_TICK_MAX_ITEMS,
                ),
            )
        if self._dedup_enabled():
            self._guard("drain_cb_cache", self._drain_trade_callback_caches)
        if self.config.download_thread == "main" and self.downloader is not None:
            self._guard("download_step", self.downloader.step_main)
        if self.config.log_console_level != "OFF":
            self._guard("pump_console", self.pump_console)

    @staticmethod
    def _pick_tick(symbol, datas):
        if not isinstance(datas, dict):
            return None
        tick = datas.get(symbol)
        if tick is None and len(datas) == 1:
            tick = next(iter(datas.values()))
        return tick if isinstance(tick, dict) else None

    def make_single_quote_cb(self, symbol, gen):
        def _pump_active():
            return self._pump_quote_gen.get(symbol) == gen and symbol in self._pump_subs

        def _cb(datas):
            if self._stopping:
                return
            if self._quote_gen.get(symbol) != gen:
                if not self.is_resident and _pump_active():
                    self._maybe_drain_bridge()
                return

            def _work():
                tick = self._pick_tick(symbol, datas)
                row = normalize_quote_row(symbol, tick) if tick is not None else None
                if row is None:
                    return
                if self.is_resident:
                    self._hook_quote_inbox.append((symbol, gen, row, mono()))
                    return
                with self._quote_subs_lock:
                    if self._quote_gen.get(symbol) != gen:
                        return
                    if symbol in self.quote_subs:
                        self.link.emit_quote_row(symbol, row)
                    else:
                        self._quote_pending[symbol].append(row)

            if self.is_resident:
                try:
                    _work()
                except Exception as exc:
                    self._defer_hook_error("quote_cb", exc)
            else:
                self._guard("quote_cb", _work)
                # A synchronous callback during subscribe must not recursively drain bridge RPCs.
                forwarding = self._quote_gen.get(symbol) == gen and symbol in self.quote_subs
                if not self._stopping and (forwarding or _pump_active()):
                    self._maybe_drain_bridge()
        return _cb

    def make_whole_quote_cb(self, gen):
        def _cb(datas):
            self.on_whole_quote(datas, gen)
        return _cb

    def _discard_whole_quotes(self):
        """Caller holds the quote lock."""
        self._whole_latest.clear()
        conn = self.link.current
        if conn is not None:
            conn.sched.clear_whole_inbox()

    def _invalidate_whole_quotes(self):
        """Caller holds the quote lock. Fence old host callbacks and discard unsent whole data."""
        self._whole_gen += 1
        self._discard_whole_quotes()
        return self._whole_gen

    def take_whole_latest(self, max_items=256):
        with self._quote_subs_lock:
            return dict(self._whole_latest.popitem(last=False)
                        for _ in range(min(max_items, len(self._whole_latest))))

    def on_whole_quote(self, datas, gen):
        if self._stopping or gen != self._whole_gen or not isinstance(datas, dict):
            return
        conn = self.link.current
        if self.is_resident and (conn is None or not conn.live or conn.closed):
            return
        if self.link.whole_hook_keys() == ():
            return

        def _work():
            with self._quote_subs_lock:
                if self._stopping or gen != self._whole_gen:
                    return
                if self.is_resident and (self.link.current is not conn or not conn.live or conn.closed):
                    return
                keys = self.link.whole_hook_keys()
                if keys == ():
                    return
                if keys is not None:
                    batch = {}
                    for key in keys:
                        tick = datas.get(key)
                        if tick is not None:
                            batch[key] = tick
                else:
                    batch = datas
                if batch:
                    if self.is_resident:
                        self._whole_latest.update(batch)
                    else:
                        self.link.update_whole_quotes(batch)

        if self.is_resident:
            try:
                _work()
            except Exception as exc:
                self._defer_hook_error("whole_quote_cb", exc)
        else:
            self._guard("whole_quote_cb", _work)
            if self.whole_quote_sub_id is not None:
                self._maybe_drain_bridge()


# ---- Strategy-facing module functions (§4.1, §5.10) ----

def _resolve_config(config_or_path):
    if isinstance(config_or_path, AgentConfig):
        return config_or_path
    if isinstance(config_or_path, dict):
        return AgentConfig(config_or_path)
    return load_config(config_or_path)


def _split_bundle(api_bundle, owner_tag):
    if isinstance(api_bundle, dict):
        if "__name__" in api_bundle:
            if owner_tag is None:
                owner_tag = api_bundle.get("__name__")
            return api_bundle, owner_tag
        if "api" in api_bundle and "missing" in api_bundle and isinstance(api_bundle["api"], dict):
            return api_bundle["api"], owner_tag
        return api_bundle, owner_tag
    return {}, owner_tag


def _check_account_panel(rt, g_ns):
    if not isinstance(g_ns, dict):
        return
    raw_acc = g_ns.get("account")
    if not raw_acc:
        return
    acc_s = str(raw_acc).strip()
    if not acc_s:
        return
    raw_type = g_ns.get("accountType")
    atype_s = normalize_account_type(raw_type, acc_s) if raw_type is not None else None
    for a in rt.config.accounts:
        if a["broker_account_id"] == acc_s and (atype_s is None or a["account_type"] == atype_s):
            return
    rt.queue_alert(
        "ACCOUNT_PANEL_MISMATCH",
        msg="strategy panel account %s (%s) not in config.accounts" % (acc_s, atype_s or raw_type),
        level="INFO",
        data={"account": acc_s, "account_type": atype_s},
    )


def boot(context_info, config_or_path, api_bundle=None, backend=None, owner_tag=None, x_module=None, template_api=1):
    """Register an AgentRuntime by agent_id; resident I/O begins only when the caller drives the pump."""
    if template_api not in (1, 2):
        raise ValueError("unsupported template_api: %r" % (template_api,))
    # 1. Fail-closed backtest guard (D-07, §3.4)
    if _is_backtest(context_info, fail_closed=True):
        aid = None
        if isinstance(config_or_path, AgentConfig):
            aid = config_or_path.agent_id
        elif isinstance(config_or_path, dict):
            raw_aid = config_or_path.get("agent_id")
            if isinstance(raw_aid, str) and raw_aid.strip():
                aid = raw_aid.strip()
        if aid:
            print(
                "[qmt_agent] CRITICAL: backtest mode detected (agent_id=%s); refusing to start live agent" % aid
            )
        else:
            print("[qmt_agent] CRITICAL: backtest mode detected; refusing to start live agent")
        return _BlockedRuntime("backtest")

    # 2. Resolve config & G namespace
    cfg = _resolve_config(config_or_path)
    g_ns, owner_tag = _split_bundle(api_bundle, owner_tag)

    # 3. Shared 2ms deadline for inline release + orphan reclaim (D-23)
    deadline = mono() + BOOT_INLINE_UNSUB_BUDGET_MS / 1000.0
    t_unsub0 = mono()

    # Construct the backend without host calls. Register and claim accounts in one process transaction.
    if backend is None:
        resolver = ApiResolver(context_info, g_ns, x_module=x_module, x_enabled=cfg.x_layer_enabled)
        backend = RealQmtBackend(context_info, resolver, g_ns, cfg)
        missing = resolver.missing_required()
    else:
        missing = []
    rt = AgentRuntime(cfg, backend, missing_api=missing, owner_tag=owner_tag)
    rt.main_thread_ident = threading.get_ident()
    reg = _get_process_registry()
    with registry_lock():
        sys.__dict__.setdefault("_qgw_abi", ABI_VERSION)
        old = reg.get(cfg.agent_id)
        peers = list(reg.values())
        conflict = claim_accounts(cfg, rt)
        if conflict is None:
            if rt.is_resident:
                rt.lease_gen = claim_lease(cfg.agent_id)
            elif old is not None and getattr(old, "lease_gen", None) is not None:
                revoke_lease(cfg.agent_id, up_to_gen=old.lease_gen)
            rt._registered = True
            reg[cfg.agent_id] = rt

    if conflict is not None:
        msg = "agent %s cannot claim an account held by %s" % (cfg.agent_id, conflict.config.agent_id)
        print("[qmt_agent] CRITICAL: ACCOUNT_CLAIM_CONFLICT: %s" % msg)
        queue_alert = getattr(conflict, "queue_alert", None)
        if callable(queue_alert):
            queue_alert("ACCOUNT_CLAIM_CONFLICT", msg=msg, level="CRITICAL", data={"claimant": cfg.agent_id})
        return _BlockedRuntime("account_claim_conflict", cfg.agent_id)

    if rt.is_resident:
        rt._prepare_resident_driver()
    # The registry swap fences the old generation before its host calls or asynchronous cleanup.
    pred = old
    pred_mono = None
    duplicate_id = False
    if old is not None:
        old_driver = getattr(old, "driver", None)
        if old_driver is not None and getattr(old_driver, "timer_api", None) == "schedule_run":
            if isinstance(rt.driver, TimerDriver):
                rt.driver.supersede(old_driver)
            else:
                cancel_superseded_timer(rt, old_driver)
        duplicate_id = not old._stopping and old.backend.context_ref() is not context_info
        try:
            old.begin_shutdown("reboot", release_deadline=deadline)
        except TypeError as exc:
            if "release_deadline" not in str(exc):
                raise
            old.begin_shutdown("reboot")
        pred_mono = mono()
    else:
        # A recently stopped pump can still be settling the previous Gateway connection.
        last, last_stop = last_stopped(cfg.agent_id)
        if last is not None:
            still_running = bool(getattr(getattr(last, "pump", None), "running", False))
            recent = last_stop is not None and (mono() - last_stop) < PREDECESSOR_RECENT_S
            if still_running or recent:
                pred, pred_mono = last, last_stop
    if rt.is_resident:
        rt._replaced_local_predecessor = pred is not None
        rt._predecessor_shutdown_mono = pred_mono
    unsub_s = mono() - t_unsub0

    # 7. Inline orphan reclaim sharing the same 2ms deadline
    t_rc0 = mono()
    rt.reclaim_orphans(deadline=deadline)
    rt.boot_inline_unsub_us = int((unsub_s + (mono() - t_rc0)) * 1000000)

    # 8. Detach old logging outside the 2ms window without joining QueueListener, then start new runtime
    if pred is not None and pred is not rt:
        detach = getattr(pred, "_detach_logging", None)
        if callable(detach):
            detach()
    if reg.get(cfg.agent_id) is not rt or rt._stopping:
        return rt
    rt.start()
    skew = sorted({str(getattr(peer, "bundle_sha", "legacy"))[:12] for peer in peers
                   if not peer._stopping or peer is old
                   if getattr(peer, "bundle_sha", None) != rt.bundle_sha})
    if skew:
        rt.log.info("BUNDLE_SKEW: loaded %s alongside %s", rt.bundle_sha[:12], ", ".join(skew))
        rt.queue_alert("BUNDLE_SKEW", level="INFO", data={"bundle_sha": rt.bundle_sha[:12], "peers": skew})
    if duplicate_id:
        rt.log.warning("DUPLICATE_LOCAL_AGENT_ID: %s replaced a live runtime on another ContextInfo", cfg.agent_id)
        rt.queue_alert("DUPLICATE_LOCAL_AGENT_ID", data={"agent_id": cfg.agent_id})
    _check_account_panel(rt, g_ns)
    _log_fingerprint(rt)
    return rt


def _log_fingerprint(rt):
    """Deployment fingerprint banner (#7): operators verify the engine is not running a cached strategy file."""
    sha = rt.bundle_sha[:12]
    accounts = ",".join(
        "%s/%s" % (_mask_account(a["broker_account_id"]), a["account_type"]) for a in rt.config.accounts
    )
    line = "[qmt_agent] boot agent_id=%s mode=%s bundle_sha=%s version=%s lease_gen=%s accounts=%s" % (
        rt.config.agent_id,
        rt.config.dispatch_mode,
        sha,
        AGENT_VERSION,
        rt.lease_gen,
        accounts,
    )
    rt.log.info("%s", line)
    if rt.config.log_console_level != "OFF":
        try:
            print(line)
        except Exception:
            pass


def shutdown(agent_id, reason="qmt_stop", rt=None):
    """Stop an agent. With ``rt`` given, only that runtime is stopped and the registry entry is popped only if
    it still points to ``rt`` (CAS) so a stale stop() from a previous strategy generation never kills a newer one."""
    reg = _get_process_registry()
    with registry_lock():
        cur = reg.get(agent_id)
        target = cur if rt is None else rt
        if target is None:
            return
        if cur is target and not is_active_timer(target.config):
            reg.pop(agent_id, None)
    try:
        target.begin_shutdown(reason)
    finally:
        _forget_timer(target)


def _context_matches(rt, context_info):
    if context_info is None:
        return True
    be = getattr(rt, "backend", None)
    ref_fn = getattr(be, "context_ref", None) if be is not None else None
    ref = ref_fn() if callable(ref_fn) else None
    if ref is None or ref is context_info:
        return True
    try:
        return bool(ref == context_info)
    except Exception:
        return False


def stop_strategy(context_info, agent_id=None, rt=None, owner_tag=None, reason="qmt_stop"):
    """Entry-template ``stop(ContextInfo)``: stop the generation that owns ``context_info``.

    If the engine re-executed the strategy into the same module dict, a delayed ``stop(old_C)`` could arrive
    after ``init`` already rebound ``_RT`` to the new generation; such a ContextInfo-mismatched stop arriving
    within STALE_STOP_WINDOW_S of that generation's boot is ignored (never kills the newer runtime). Outside the
    window a mismatch is logged and the stop proceeds (ContextInfo wrappers might not be identity-stable).
    Returns True when a stop was issued.
    """
    if getattr(rt, "blocked", False):
        return False
    if agent_id is None:
        shutdown_all(reason, owner_tag=owner_tag)
        return True
    if rt is None:
        shutdown(agent_id, reason)
        return True
    if _context_matches(rt, context_info):
        shutdown(agent_id, reason, rt=rt)
        return True
    age_s = mono() - getattr(rt, "boot_mono", 0.0)
    log_fn = getattr(getattr(rt, "log", None), "warning", None)
    if age_s < STALE_STOP_WINDOW_S:
        msg = "[qmt_agent] ignored stale stop(ContextInfo) for agent %s: ContextInfo belongs to a superseded run" % (
            agent_id
        )
        if callable(log_fn):
            log_fn("%s", msg)
        try:
            print(msg)
        except Exception:
            pass
        return False
    if callable(log_fn):
        log_fn("stop(ContextInfo) mismatch for agent %s after %.1fs; stopping anyway", agent_id, age_s)
    shutdown(agent_id, reason, rt=rt)
    return True


def shutdown_all(reason="qmt_stop", owner_tag=None):
    reg = _get_process_registry()
    for aid in list(reg.keys()):
        rt = reg.get(aid)
        if rt is None:
            continue
        if owner_tag is not None and rt.owner_tag != owner_tag:
            continue
        if not is_active_timer(rt.config):
            unregister_runtime(rt)
        try:
            rt.begin_shutdown(reason)
        finally:
            _forget_timer(rt)


def _active_runtimes(agent_id=None, rt=None):
    reg = _get_process_registry()
    if rt is not None:
        if rt._stopping or reg.get(rt.config.agent_id) is not rt:
            rt.stale_hook_drops = getattr(rt, "stale_hook_drops", 0) + 1
            return []
        return [rt]
    if agent_id is not None:
        target = reg.get(agent_id)
        return [target] if target is not None and not target._stopping else []
    with registry_lock():
        if len(reg) == 1:
            target = next(iter(reg.values()))
            return [target] if not target._stopping else []
        warn = len(reg) > 1 and not sys.__dict__.setdefault("_qgw_ambiguous_hook_warned", False)
        if warn:
            sys._qgw_ambiguous_hook_warned = True
    if warn:
        log.warning("ignoring a hook without a runtime or agent_id while multiple agents are registered")
    return []


def _hook_targets(context_info, agent_id, rt):
    if _is_backtest(context_info, fail_closed=False):
        return []
    return _active_runtimes(agent_id, rt=rt)


def on_tick_main(context_info, agent_id=None, rt=None):
    # A foreign-thread stop may still need its owner-thread cleanup when no schedule_run exists.
    driver = getattr(rt, "driver", None)
    if driver is not None and is_active_timer(rt.config) and rt._stopping and driver.timer_api == "handlebar":
        if _context_matches(rt, context_info):
            driver.tick(source="handlebar")
        return
    for target in _hook_targets(context_info, agent_id, rt):
        target.on_tick_main(context_info)


def on_timer_tick(context_info, agent_id=None, rt=None):
    driver = getattr(rt, "driver", None)
    if driver is not None and is_active_timer(rt.config) and rt._stopping and driver.timer_api == "run_time":
        if _context_matches(rt, context_info):
            driver.tick(source="run_time")
        return
    for target in _hook_targets(context_info, agent_id, rt):
        driver = getattr(target, "driver", None)
        if driver is not None and is_active_timer(target.config):
            if driver.timer_api == "run_time":
                driver.tick(source="run_time")
        else:
            target.on_tick_main(context_info)


def on_after_init(context_info, agent_id=None, rt=None):
    for target in _hook_targets(context_info, agent_id, rt):
        hook = getattr(target, "on_after_init", None)
        if hook is not None:
            hook(context_info)


def on_account(context_info, account_info, agent_id=None, rt=None):
    for target in _hook_targets(context_info, agent_id, rt):
        target.on_account(context_info, account_info)


def on_order(context_info, order_info, agent_id=None, rt=None):
    for target in _hook_targets(context_info, agent_id, rt):
        target.on_order(context_info, order_info)


def on_deal(context_info, deal_info, agent_id=None, rt=None):
    for target in _hook_targets(context_info, agent_id, rt):
        target.on_deal(context_info, deal_info)


def on_position(context_info, position_info, agent_id=None, rt=None):
    for target in _hook_targets(context_info, agent_id, rt):
        target.on_position(context_info, position_info)


def on_order_error(context_info, order_args, err_msg, agent_id=None, rt=None):
    for target in _hook_targets(context_info, agent_id, rt):
        target.on_order_error(context_info, order_args, err_msg)
