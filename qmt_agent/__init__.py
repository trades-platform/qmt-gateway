# -*- coding: utf-8 -*-
"""qmt_agent entrypoint: boot(), shutdown_all(), process registry, hooks, and logging (Py3.6, §5.10)."""

import builtins
from collections import OrderedDict, deque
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
from qmt_agent.config import AgentConfig, load_config
from qmt_agent.constants import (
    AGENT_VERSION,
    MSG_ACCOUNT_UPDATE,
    MSG_ORDER_ERROR,
    MSG_ORDER_UPDATE,
    MSG_POSITION_UPDATE,
    MSG_TRADE,
)
from qmt_agent.dispatcher import Dispatcher
from qmt_agent.downloader import DownloadWorker
from qmt_agent.link import AgentLink
from qmt_agent.logsink import MemoryRingHandler, RedactingQueueHandler, SafeRotatingFileHandler, redact_text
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


class _TokenRedactingFilter(logging.Filter):
    """Redacts tokens of ALL active agents in this process and isolates per-agent logger records (Carbon P1-4)."""

    def __init__(self, secret, agent_id=None):
        super(_TokenRedactingFilter, self).__init__()
        self._secret = secret or ""
        self._agent_id = agent_id

    def _active_secrets(self):
        return _collect_active_secrets(self._secret)

    def filter(self, record):
        # Isolate per-agent named loggers so Agent A's file never receives Agent B's records
        if self._agent_id is not None and record.name.startswith("qmt_agent.agent."):
            expected_prefix = "qmt_agent.agent.%s" % self._agent_id
            if record.name != expected_prefix and not record.name.startswith(expected_prefix + "."):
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
    reg = getattr(sys, _REGISTRY_ATTR, None)
    if reg is None:
        reg = {}
        setattr(sys, _REGISTRY_ATTR, reg)
    return reg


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

    def __init__(self):
        self.agent_id = "__qgw_backtest_blocked__"


class _BacktestBlockedRuntime(object):
    """No-op runtime returned by boot() when backtest mode is detected (§3.4)."""

    def __init__(self):
        self.config = _BlockedConfig()
        self.blocked = True

    def start(self):
        pass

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
        self.main_thread_ident = None

        self._quote_subs_lock = threading.Lock()
        self.quote_subs = {}
        self._pump_subs = {}
        self.whole_quote_sub_id = None
        self.whole_quote_codes = []
        self._stopping = False
        self._err_alert_at = -1e9
        self.log = logging.getLogger("qmt_agent.agent.%s" % self.config.agent_id)

        self.link = AgentLink(self)
        self.dispatcher = Dispatcher(self)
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
        self.orphan_subs_reclaimed = 0
        self.orphan_subs_discarded = 0
        self.boot_inline_unsub_us = 0
        self.main_timer = False
        self.main_timer_reused = False
        self.etf_nav_cache = {}
        self.downloader = DownloadWorker(self)
        self._cb_backlog = deque()
        self._cb_dedup = OrderedDict()
        self._cb_dedup_lock = threading.Lock()
        self._reaper = None
        self._started = False

    def _active_secrets(self):
        return _collect_active_secrets(self.config.auth_token)

    def queue_alert(self, code, msg="", level="WARNING", data=None):
        """Emit alert immediately if link is live, otherwise buffer until register_ack (§4.4)."""
        sent = False
        with self.link.emit_lock:
            conn = self.link.current
            live = conn is not None and conn.live and not conn.closed
        if live:
            self.link.emit_alert(code, msg=msg, level=level, data=data)
            sent = True
        if not sent:
            with self._pending_alerts_lock:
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
            or c.trade_callback_mode == "hybrid"
            or c.download_thread == "main"
            or self.orphans_pending()
        )

    def start(self):
        if self._started:
            return
        self._started = True

        iv = self.config.gil_switch_interval_s
        if iv is not None:
            if sys.platform == "win32":
                # CPython win32 condvar.h truncates (DWORD)(us/1000); <1ms becomes 0ms busy-poll storm.
                iv = max(iv, 0.001)
            try:
                sys.setswitchinterval(iv)
            except Exception:
                pass

        self._setup_logging()

        for acc in self.config.accounts:
            try:
                self.backend.set_account(acc["broker_account_id"])
            except Exception:
                self.log.exception("set_account failed for %s", acc["broker_account_id"])

        if self.config.trade_callback_mode == "hybrid":
            try:
                self.backend.set_auto_trade_callback(True)
            except Exception:
                self.log.exception("set_auto_trade_callback(True) failed")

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
                sub_id = self.backend.subscribe_quote(sym, "tick", self.make_single_quote_cb(sym))
                with self._quote_subs_lock:
                    self._pump_subs[sym] = sub_id
            except Exception:
                self.log.exception("bridge pump subscribe failed for %s", sym)

        self.dispatch_thread = threading.Thread(
            target=self._run_dispatch_guarded,
            name="qgw-dispatch-%s" % self.config.agent_id,
            daemon=True,
        )
        self.dispatch_thread.start()
        self.link.start()

    def _run_dispatch_guarded(self):
        try:
            self.dispatcher.run_dispatch_loop()
        except BaseException:
            self.log.exception("qgw-dispatch thread exited abnormally")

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
        self.queue_alert("SANDBOX_FILEIO_DISABLED", msg=err_text, level="WARNING")

    def _setup_logging(self):
        # Step 1: Always set package logger level FIRST (§4.4)
        root_logger = logging.getLogger("qmt_agent")
        root_logger.propagate = False
        root_logger.setLevel(getattr(logging, self.config.log_level, logging.INFO))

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
                self.queue_alert("SANDBOX_FILEIO_DISABLED", msg=self._log_error, level="WARNING")
        else:
            self._log_mode = "memory"
            self._log_error = None

        # Step 4: RedactingQueueHandler + QueueListener
        log_q = queue.Queue(maxsize=10000)
        qh = RedactingQueueHandler(log_q, secrets_fn=self._active_secrets)
        qh.addFilter(_TokenRedactingFilter(self.config.auth_token, agent_id=self.config.agent_id))
        listener = logging.handlers.QueueListener(log_q, *handlers, respect_handler_level=True)
        listener.start()
        root_logger.addHandler(qh)
        with self._log_lock:
            self._log_handler = qh
            self._log_listener = listener
            self._log_file_handler = fh

    def _detach_logging(self):
        """Non-blocking detach on reboot: remove handler, close file handle, wake listener without joining."""
        with self._log_lock:
            listener = self._log_listener
            handler = self._log_handler
            fh = self._log_file_handler
            self._log_handler = None
            self._log_file_handler = None
        if handler is not None:
            try:
                logging.getLogger("qmt_agent").removeHandler(handler)
            except Exception:
                pass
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

    def _close_logging(self):
        """Stop QueueListener and explicitly close RotatingFileHandler (prevents Windows WinError 32)."""
        with self._log_lock:
            listener = self._log_listener
            handler = self._log_handler
            fh = self._log_file_handler
            self._log_listener = None
            self._log_handler = None
            self._log_file_handler = None
        if handler is not None:
            try:
                logging.getLogger("qmt_agent").removeHandler(handler)
            except Exception:
                pass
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
            self._pump_subs.clear()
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
                self.log.debug("release unsubscribe_seq(%s) failed", seq, exc_info=True)
            finally:
                if acquired:
                    self.dispatcher.api_lock.release()
        return left

    def _append_orphans(self, items):
        if not items:
            return
        ctx_ref = self.backend.context_ref()
        with _get_orphan_lock():
            ledger = _get_orphan_ledger()
            lst = ledger.setdefault(self.config.agent_id, [])
            for seq, layer in items:
                lst.append((seq, ctx_ref, layer))
            if len(lst) > ORPHAN_LEDGER_CAP:
                overflow = len(lst) - ORPHAN_LEDGER_CAP
                del lst[:overflow]
                self.orphan_subs_discarded += overflow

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

    def begin_shutdown(self, reason="shutdown", release_deadline=None):
        """Non-blocking shutdown initiation; releases quote subs on M thread within budget (§3.3, §5.10)."""
        if self._stopping:
            return None
        self._stopping = True

        if self.main_thread_ident is not None:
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
        }

    # ---- M-thread guarded callbacks (§5.4, §5.8, §4.5) ----

    def _guard(self, label, fn):
        try:
            fn()
        except Exception as exc:
            now_m = mono()
            if (now_m - self._err_alert_at) >= 1.0:
                self._err_alert_at = now_m
                log.exception("callback %s error: %s", label, exc)
                try:
                    self.link.emit_alert("CALLBACK_ERROR", msg="%s: %s" % (label, str(exc)[:300]))
                except Exception:
                    pass

    def _maybe_drain_bridge(self):
        if self.config.dispatch_mode == "bridge" or self.config.subscribe_thread == "main":
            self._guard("drain_bridge", self.dispatcher.drain_bridge)

    def _hybrid_dedup_seen(self, key):
        if self.config.trade_callback_mode != "hybrid":
            return False
        with self._cb_dedup_lock:
            if key in self._cb_dedup:
                self._cb_dedup.move_to_end(key)
                return True
            self._cb_dedup[key] = True
            while len(self._cb_dedup) > HYBRID_DEDUP_CAP:
                self._cb_dedup.popitem(last=False)
            return False

    def _handle_order(self, order_info, source="hook"):
        norm = normalize_order(
            order_info,
            config=self.config,
            placeholders=self.config.sysid_placeholders,
            include_raw=self.config.normalize_include_raw,
        )
        key = (
            "O",
            norm.get("order_sys_id") or norm.get("remark") or "",
            norm.get("status"),
            norm.get("traded_volume"),
            norm.get("left_volume"),
        )
        if self._hybrid_dedup_seen(key):
            return
        self.link.emit_reliable(MSG_ORDER_UPDATE, norm)

    def _handle_deal(self, deal_info, source="hook"):
        norm = normalize_trade(
            deal_info,
            config=self.config,
            placeholders=self.config.sysid_placeholders,
            include_raw=self.config.normalize_include_raw,
        )
        key = ("D", norm.get("trade_id") or "", norm.get("order_sys_id") or "")
        if self._hybrid_dedup_seen(key):
            return
        self.link.emit_reliable(MSG_TRADE, norm)

    def _handle_order_error(self, order_args, err_msg, source="hook"):
        norm = normalize_order_error(order_args, err_msg, config=self.config)
        key = ("E", norm.get("remark") or "", (norm.get("err_msg") or "")[:120])
        if self._hybrid_dedup_seen(key):
            return
        self.link.emit_reliable(MSG_ORDER_ERROR, norm)

    def _drain_trade_callback_caches(self):
        """Drain QMT callback caches into _cb_backlog and process at most 200 items per tick (§5.5)."""
        acquired = False
        can_drain = True
        if self.config.dispatch_mode == "direct":
            acquired = self.dispatcher.api_lock.acquire(False)
            can_drain = acquired
        if can_drain:
            try:
                for kind in ("order", "deal", "ordererror"):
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
        while self._cb_backlog and processed < HYBRID_TICK_MAX_ITEMS:
            kind, obj = self._cb_backlog.popleft()
            processed += 1
            if kind == "order":
                self._guard("cache_order", lambda o=obj: self._handle_order(o, source="cache"))
            elif kind == "deal":
                self._guard("cache_deal", lambda o=obj: self._handle_deal(o, source="cache"))
            elif kind == "ordererror":
                if isinstance(obj, dict):
                    emsg = obj.get("errMsg")
                    if emsg is None:
                        emsg = obj.get("m_strErrorMsg", "")
                else:
                    emsg = _safe_getattr(obj, "errMsg")
                    if emsg is _MISSING or emsg is None:
                        emsg = _safe_getattr(obj, "m_strErrorMsg")
                    if emsg is _MISSING or emsg is None:
                        emsg = ""
                self._guard("cache_order_error", lambda o=obj, m=emsg: self._handle_order_error(o, m, source="cache"))

    def on_order(self, context_info, order_info):
        self._guard("on_order", lambda: self._handle_order(order_info, source="hook"))
        self._maybe_drain_bridge()

    def on_deal(self, context_info, deal_info):
        self._guard("on_deal", lambda: self._handle_deal(deal_info, source="hook"))
        self._maybe_drain_bridge()

    def on_account(self, context_info, account_info):
        def _work():
            norm = normalize_account(account_info, config=self.config)
            ckey = "acct:%s:%s" % (norm["broker_account_id"], norm["account_type"])
            self.link.emit_state(MSG_ACCOUNT_UPDATE, ckey, norm)
        self._guard("on_account", _work)
        self._maybe_drain_bridge()

    def on_position(self, context_info, position_info):
        def _work():
            norm = normalize_position(position_info, config=self.config)
            ckey = "pos:%s:%s:%s" % (
                norm["broker_account_id"],
                norm.get("account_type") or "",
                norm["symbol"],
            )
            self.link.emit_state(MSG_POSITION_UPDATE, ckey, norm)
        self._guard("on_position", _work)
        self._maybe_drain_bridge()

    def on_order_error(self, context_info, order_args, err_msg):
        self._guard("on_order_error", lambda: self._handle_order_error(order_args, err_msg, source="hook"))
        self._maybe_drain_bridge()

    def on_tick_main(self, context_info):
        """M-thread periodic pipeline: bridge drain, orphan reclaim, hybrid cache, main download, console (§4.5)."""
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
        if self.config.trade_callback_mode == "hybrid":
            self._guard("drain_cb_cache", self._drain_trade_callback_caches)
        if self.config.download_thread == "main" and self.downloader is not None:
            self._guard("download_step", self.downloader.step_main)
        if self.config.log_console_level != "OFF":
            self._guard("pump_console", self.pump_console)

    def make_single_quote_cb(self, symbol):
        def _cb(datas):
            def _work():
                with self._quote_subs_lock:
                    forward = symbol in self.quote_subs
                if not forward:
                    return
                if isinstance(datas, dict):
                    tick = datas.get(symbol)
                    if tick is None and len(datas) == 1:
                        tick = next(iter(datas.values()))
                    if isinstance(tick, dict):
                        row = normalize_quote_row(symbol, tick)
                        if row is not None:
                            self.link.emit_quote_row(symbol, row)
            self._guard("quote_cb", _work)
            self._maybe_drain_bridge()
        return _cb

    def on_whole_quote(self, datas):
        def _work():
            if isinstance(datas, dict) and datas:
                self.link.update_whole_quotes(datas)
        self._guard("whole_quote_cb", _work)
        self._maybe_drain_bridge()


# ---- Strategy-facing module functions (§4.1, §5.10) ----

_LAST_BOOTED_AGENT_ID = None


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


def boot(context_info, config_or_path, api_bundle=None, backend=None, owner_tag=None, x_module=None):
    """Boot an AgentRuntime registered by agent_id in sys._qgw_agents; returns in <5ms (§4.1, §5.10)."""
    global _LAST_BOOTED_AGENT_ID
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
        return _BacktestBlockedRuntime()

    # 2. Resolve config & G namespace
    cfg = _resolve_config(config_or_path)
    g_ns, owner_tag = _split_bundle(api_bundle, owner_tag)

    # 3. Shared 2ms deadline for inline release + orphan reclaim (D-23)
    deadline = mono() + BOOT_INLINE_UNSUB_BUDGET_MS / 1000.0
    t_unsub0 = mono()

    # 4. Stop previous instance for this agent_id (release_deadline fallback for Phase-1 upgrade)
    reg = _get_process_registry()
    old = reg.get(cfg.agent_id)
    if old is not None:
        try:
            old.begin_shutdown("reboot", release_deadline=deadline)
        except TypeError as e:
            if "release_deadline" not in str(e):
                raise
            old.begin_shutdown("reboot")
    unsub_s = mono() - t_unsub0

    # 5. Construct backend via ApiResolver (zero host calls)
    if backend is None:
        resolver = ApiResolver(context_info, g_ns, x_module=x_module, x_enabled=cfg.x_layer_enabled)
        backend = RealQmtBackend(context_info, resolver, g_ns, cfg)
        missing = resolver.missing_required()
    else:
        missing = []

    # 6. Build runtime & register
    rt = AgentRuntime(cfg, backend, missing_api=missing, owner_tag=owner_tag)
    rt.main_thread_ident = threading.get_ident()
    reg[cfg.agent_id] = rt
    _LAST_BOOTED_AGENT_ID = cfg.agent_id

    # 7. Inline orphan reclaim sharing the same 2ms deadline
    t_rc0 = mono()
    rt.reclaim_orphans(deadline=deadline)
    rt.boot_inline_unsub_us = int((unsub_s + (mono() - t_rc0)) * 1000000)

    # 8. Detach old logging outside the 2ms window without joining QueueListener, then start new runtime
    if old is not None:
        detach = getattr(old, "_detach_logging", None)
        if callable(detach):
            detach()
    rt.start()
    _check_account_panel(rt, g_ns)
    return rt


def shutdown(agent_id, reason="qmt_stop"):
    reg = _get_process_registry()
    rt = reg.pop(agent_id, None)
    if rt is not None:
        try:
            rt.begin_shutdown(reason)
        finally:
            _forget_timer(rt)


def shutdown_all(reason="qmt_stop", owner_tag=None):
    reg = _get_process_registry()
    for aid in list(reg.keys()):
        rt = reg.get(aid)
        if rt is None:
            continue
        if owner_tag is not None and rt.owner_tag != owner_tag:
            continue
        reg.pop(aid, None)
        try:
            rt.begin_shutdown(reason)
        finally:
            _forget_timer(rt)


def _active_runtimes(agent_id=None):
    reg = _get_process_registry()
    if agent_id is not None:
        rt = reg.get(agent_id)
        return [rt] if rt is not None else []
    if len(reg) == 1:
        return list(reg.values())
    if _LAST_BOOTED_AGENT_ID in reg:
        return [reg[_LAST_BOOTED_AGENT_ID]]
    return list(reg.values())


def on_tick_main(context_info, agent_id=None):
    if _is_backtest(context_info, fail_closed=False):
        return
    for rt in _active_runtimes(agent_id):
        rt.on_tick_main(context_info)


def on_account(context_info, account_info, agent_id=None):
    if _is_backtest(context_info, fail_closed=False):
        return
    for rt in _active_runtimes(agent_id):
        rt.on_account(context_info, account_info)


def on_order(context_info, order_info, agent_id=None):
    if _is_backtest(context_info, fail_closed=False):
        return
    for rt in _active_runtimes(agent_id):
        rt.on_order(context_info, order_info)


def on_deal(context_info, deal_info, agent_id=None):
    if _is_backtest(context_info, fail_closed=False):
        return
    for rt in _active_runtimes(agent_id):
        rt.on_deal(context_info, deal_info)


def on_position(context_info, position_info, agent_id=None):
    if _is_backtest(context_info, fail_closed=False):
        return
    for rt in _active_runtimes(agent_id):
        rt.on_position(context_info, position_info)


def on_order_error(context_info, order_args, err_msg, agent_id=None):
    if _is_backtest(context_info, fail_closed=False):
        return
    for rt in _active_runtimes(agent_id):
        rt.on_order_error(context_info, order_args, err_msg)
