# -*- coding: utf-8 -*-
"""qmt_agent entrypoint: boot(), shutdown_all(), process registry, hooks, and logging (Py3.6, §5.10)."""

import builtins
import logging
import logging.handlers
import os
import queue
import sys
import threading
import uuid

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
from qmt_agent.link import AgentLink
from qmt_agent.normalize import (
    normalize_account,
    normalize_order,
    normalize_order_error,
    normalize_position,
    normalize_quote_row,
    normalize_trade,
)

log = logging.getLogger("qmt_agent")

_REGISTRY_ATTR = "_qgw_agents"


class _TokenRedactingFilter(logging.Filter):
    """Redacts tokens of ALL active agents in this process and isolates per-agent logger records (Carbon P1-4)."""

    def __init__(self, secret, agent_id=None):
        super(_TokenRedactingFilter, self).__init__()
        self._secret = secret or ""
        self._agent_id = agent_id

    def _active_secrets(self):
        secrets = []
        if self._secret:
            secrets.append(self._secret)
        reg = getattr(sys, _REGISTRY_ATTR, None)
        if isinstance(reg, dict):
            for rt in list(reg.values()):
                tok = getattr(getattr(rt, "config", None), "auth_token", None)
                if tok and tok not in secrets:
                    secrets.append(tok)
        return secrets

    def filter(self, record):
        # Isolate per-agent named loggers so Agent A's file never receives Agent B's records
        if self._agent_id is not None and record.name.startswith("qmt_agent.agent."):
            expected_prefix = "qmt_agent.agent.%s" % self._agent_id
            if record.name != expected_prefix and not record.name.startswith(expected_prefix + "."):
                return False
        secrets = self._active_secrets()
        if secrets:
            if isinstance(record.msg, str):
                for s in secrets:
                    if s in record.msg:
                        record.msg = record.msg.replace(s, "***")
            if record.args:
                new_args = []
                for a in (record.args if isinstance(record.args, tuple) else (record.args,)):
                    if isinstance(a, str):
                        for s in secrets:
                            if s in a:
                                a = a.replace(s, "***")
                    new_args.append(a)
                record.args = tuple(new_args)
        return True


def _get_process_registry():
    reg = getattr(sys, _REGISTRY_ATTR, None)
    if reg is None:
        reg = {}
        setattr(sys, _REGISTRY_ATTR, reg)
    return reg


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

        self._quote_subs_lock = threading.Lock()
        self.quote_subs = {}
        self._pump_subs = {}
        self.whole_quote_sub_id = None
        self._stopping = False
        self._err_alert_at = 0.0
        self.log = logging.getLogger("qmt_agent.agent.%s" % self.config.agent_id)

        self.link = AgentLink(self)
        self.dispatcher = Dispatcher(self)
        self.dispatch_thread = None
        self._log_lock = threading.Lock()
        self._log_listener = None
        self._log_handler = None
        self._log_file_handler = None
        self._reaper = None
        self._started = False

    def snapshot_quote_subs(self):
        """Thread-safe snapshot of Gateway-managed quote subscriptions (excluding pump subs)."""
        with self._quote_subs_lock:
            return sorted(self.quote_subs.keys())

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

        # Register M-thread timer whenever bridge mode OR subscribe_thread == "main" (§5.3)
        if self.config.dispatch_mode == "bridge" or self.config.subscribe_thread == "main":
            try:
                self.backend.register_timer("qgw_bridge_tick", self.config.bridge_timer_period)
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

    def _setup_logging(self):
        if not self.config.log_dir:
            return
        try:
            if not os.path.isdir(self.config.log_dir):
                os.makedirs(self.config.log_dir)
            log_path = os.path.join(self.config.log_dir, "agent_%s.log" % self.config.agent_id)
            log_q = queue.Queue(maxsize=10000)
            qh = logging.handlers.QueueHandler(log_q)
            qh.addFilter(_TokenRedactingFilter(self.config.auth_token, agent_id=self.config.agent_id))
            fh = logging.handlers.RotatingFileHandler(
                log_path,
                maxBytes=50 * 1024 * 1024,
                backupCount=5,
                encoding="utf-8",
            )
            fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
            listener = logging.handlers.QueueListener(log_q, fh, respect_handler_level=True)
            listener.start()
            root_logger = logging.getLogger("qmt_agent")
            root_logger.setLevel(getattr(logging, self.config.log_level, logging.INFO))
            root_logger.addHandler(qh)
            with self._log_lock:
                self._log_handler = qh
                self._log_listener = listener
                self._log_file_handler = fh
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

    def begin_shutdown(self, reason="shutdown"):
        """Non-blocking shutdown initiation (<1ms); spawns qgw-reaper to join threads in background (§5.10)."""
        if self._stopping:
            return None
        self._stopping = True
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
        }

    # ---- M-thread guarded callbacks (§5.4, §5.8) ----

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

    def on_order(self, context_info, order_info):
        def _work():
            norm = normalize_order(
                order_info,
                config=self.config,
                placeholders=self.config.sysid_placeholders,
                include_raw=self.config.normalize_include_raw,
            )
            self.link.emit_reliable(MSG_ORDER_UPDATE, norm)
        self._guard("on_order", _work)
        self._maybe_drain_bridge()

    def on_deal(self, context_info, deal_info):
        def _work():
            norm = normalize_trade(
                deal_info,
                config=self.config,
                placeholders=self.config.sysid_placeholders,
                include_raw=self.config.normalize_include_raw,
            )
            self.link.emit_reliable(MSG_TRADE, norm)
        self._guard("on_deal", _work)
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
        def _work():
            norm = normalize_order_error(order_args, err_msg, config=self.config)
            self.link.emit_reliable(MSG_ORDER_ERROR, norm)
        self._guard("on_order_error", _work)
        self._maybe_drain_bridge()

    def on_tick_main(self, context_info):
        self._maybe_drain_bridge()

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


# ---- Strategy-facing module functions (§5.10) ----

_LAST_BOOTED_AGENT_ID = None


def boot(context_info, config_or_path, api_bundle=None, backend=None, owner_tag=None):
    """Boot an AgentRuntime registered by agent_id in sys._qgw_agents; returns in <5ms (§5.10)."""
    global _LAST_BOOTED_AGENT_ID
    if isinstance(config_or_path, AgentConfig):
        cfg = config_or_path
    elif isinstance(config_or_path, dict):
        cfg = AgentConfig(config_or_path)
    else:
        cfg = load_config(config_or_path)

    reg = _get_process_registry()
    old = reg.get(cfg.agent_id)
    if old is not None:
        # Synchronously release old log file handle before new runtime opens same file (Windows WinError 32)
        old._close_logging()
        old.begin_shutdown("reboot")

    missing = []
    if backend is None:
        api_map = {}
        if isinstance(api_bundle, dict) and "api" in api_bundle and "missing" in api_bundle:
            api_map = api_bundle["api"]
            missing = api_bundle["missing"]
        elif isinstance(api_bundle, dict):
            api_map = api_bundle
        backend = RealQmtBackend(context_info, api_map)

    rt = AgentRuntime(cfg, backend, missing_api=missing, owner_tag=owner_tag)
    reg[cfg.agent_id] = rt
    _LAST_BOOTED_AGENT_ID = cfg.agent_id
    rt.start()
    return rt


def shutdown(agent_id, reason="qmt_stop"):
    reg = _get_process_registry()
    rt = reg.pop(agent_id, None)
    if rt is not None:
        rt.begin_shutdown(reason)


def shutdown_all(reason="qmt_stop", owner_tag=None):
    reg = _get_process_registry()
    for aid in list(reg.keys()):
        rt = reg.get(aid)
        if rt is None:
            continue
        if owner_tag is not None and rt.owner_tag != owner_tag:
            continue
        reg.pop(aid, None)
        rt.begin_shutdown(reason)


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
    for rt in _active_runtimes(agent_id):
        rt.on_tick_main(context_info)


def on_account(context_info, account_info, agent_id=None):
    for rt in _active_runtimes(agent_id):
        rt.on_account(context_info, account_info)


def on_order(context_info, order_info, agent_id=None):
    for rt in _active_runtimes(agent_id):
        rt.on_order(context_info, order_info)


def on_deal(context_info, deal_info, agent_id=None):
    for rt in _active_runtimes(agent_id):
        rt.on_deal(context_info, deal_info)


def on_position(context_info, position_info, agent_id=None):
    for rt in _active_runtimes(agent_id):
        rt.on_position(context_info, position_info)


def on_order_error(context_info, order_args, err_msg, agent_id=None):
    for rt in _active_runtimes(agent_id):
        rt.on_order_error(context_info, order_args, err_msg)
