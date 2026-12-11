# -*- coding: utf-8 -*-
"""Standard-library JSON configuration loader and validator for qmt_agent (§5.12)."""

import json
import logging
import math
import sys

from qmt_agent.compat import parse_gateway_endpoint
from qmt_agent.constants import DEFAULT_MAX_FRAME_BYTES, DEFAULT_SYSID_PLACEHOLDERS

MAX_GATEWAY_FALLBACK_URLS = 8
log = logging.getLogger("qmt_agent.config")


def is_active_timer(config):
    """Whether the timer configuration is in effect, rather than falling back to blocking."""
    return getattr(config, "resident_driver", None) == "timer" and not config.resident_blocking


class AgentConfigError(ValueError):
    pass


class AgentConfig(object):
    __slots__ = (
        "agent_id",
        "provider",
        "gateway_url",
        "scheme",
        "host",
        "port",
        "pipe_name",
        "gateway_fallback_urls",
        "gateway_candidates",
        "auth_token",
        "accounts",
        "codecs",
        "dispatch_mode",
        "subscribe_thread",
        "gil_switch_interval_s",
        "bridge_timer_period",
        "bridge_drain_budget_ms",
        "bridge_pump_symbols",
        "dispatch_slow_ms",
        "dispatch_hang_ms",
        "journal_capacity",
        "hi_max_bytes",
        "max_frame_bytes",
        "max_cells",
        "io_timeout_s",
        "connect_mode",
        "connect_timeout_s",
        "callback_account_filter",
        "readonly_coalesce",
        "register_callback_arg",
        "sysid_placeholders",
        "normalize_include_raw",
        "debug_tracebacks",
        "reconnect_base_s",
        "reconnect_cap_s",
        "reconnect_stable_reset_s",
        "keepalive_idle_ms",
        "keepalive_interval_ms",
        "log_dir",
        "log_level",
        "account_type_in_callbacks",
        "log_ring_capacity",
        "log_console_level",
        "x_layer_enabled",
        "credit_compact_kind",
        "sync_strategy_remark",
        "cancel_precheck",
        "trade_callback_mode",
        "trade_pull_mode",
        "trade_pull_hot_ms",
        "trade_pull_open_ms",
        "trade_pull_idle_ms",
        "trade_pull_gap_grace_s",
        "trade_pull_place_unseen_s",
        "download_thread",
        "download_queue_max",
        "quote_release_budget_ms",
        "resident_blocking",
        "resident_driver",
        "timer_interval_ms",
        "timer_first_delay_ms",
        "tick_budget_ms",
        "tick_heavy_min_ms",
        "global_mthread_cap_ms",
        "handlebar_assist",
        "timer_fallback",
        "timer_fallback_period",
        "allow_blocking_fallback",
        "download_main_interval_s",
        "contention_gap_ms",
        "pump_interval_s",
        "quote_poll_interval_s",
    )

    def __init__(self, data):
        if not isinstance(data, dict):
            raise AgentConfigError("agent config must be a JSON object")

        self.agent_id = _req_str(data, "agent_id")
        self.provider = _req_str(data, "provider")
        self.gateway_url = _req_str(data, "gateway_url")
        try:
            self.scheme, self.host, self.port, self.pipe_name = parse_gateway_endpoint(self.gateway_url)
        except ValueError as exc:
            raise AgentConfigError(str(exc))

        raw_fallbacks = data.get("gateway_fallback_urls", [])
        if not isinstance(raw_fallbacks, list) or len(raw_fallbacks) > MAX_GATEWAY_FALLBACK_URLS:
            raise AgentConfigError(
                "gateway_fallback_urls must be a list of at most %d URLs" % MAX_GATEWAY_FALLBACK_URLS
            )
        # Ordered failover candidates (url, scheme, host, port, pipe_name); index 0 is gateway_url.
        candidates = [(self.gateway_url, self.scheme, self.host, self.port, self.pipe_name)]
        seen = set([_endpoint_key(candidates[0][1:])])
        fallbacks = []
        for item in raw_fallbacks:
            if not isinstance(item, str) or not item.strip():
                raise AgentConfigError("gateway_fallback_urls entries must be non-empty strings")
            url = item.strip()
            try:
                parsed = parse_gateway_endpoint(url)
            except ValueError as exc:
                raise AgentConfigError("gateway_fallback_urls: %s" % exc)
            key = _endpoint_key(parsed)
            if key in seen:
                raise AgentConfigError("gateway_fallback_urls: duplicate gateway URL %r" % (url,))
            seen.add(key)
            fallbacks.append(url)
            candidates.append((url,) + tuple(parsed))
        self.gateway_fallback_urls = fallbacks
        self.gateway_candidates = candidates

        self.auth_token = _req_str(data, "auth_token")
        if len(self.auth_token) < 32:
            raise AgentConfigError("auth_token must be at least 32 characters")

        raw_accounts = data.get("accounts")
        if not isinstance(raw_accounts, list) or not raw_accounts:
            raise AgentConfigError("accounts must be a non-empty list")

        self.account_type_in_callbacks = bool(data.get("account_type_in_callbacks", False))
        parsed_accounts = []
        seen_pairs = set()
        seen_numbers = set()
        for item in raw_accounts:
            if not isinstance(item, dict):
                raise AgentConfigError("account entry must be object")
            baid = _req_str(item, "broker_account_id")
            atype = _req_str(item, "account_type")
            if atype not in ("STOCK", "CREDIT"):
                raise AgentConfigError("invalid account_type: %r" % (atype,))
            pair = (baid, atype)
            if pair in seen_pairs:
                raise AgentConfigError("duplicate account entry: %r" % (pair,))
            seen_pairs.add(pair)
            if baid in seen_numbers and not self.account_type_in_callbacks:
                raise AgentConfigError(
                    "same broker_account_id %r with multiple types requires account_type_in_callbacks=true"
                    % (baid,)
                )
            seen_numbers.add(baid)
            parsed_accounts.append({"broker_account_id": baid, "account_type": atype})
        self.accounts = parsed_accounts

        codecs = data.get("codecs", ["json", "msgpack"])
        if not isinstance(codecs, list) or not codecs:
            raise AgentConfigError("codecs must be a non-empty list")
        for c in codecs:
            if c not in ("json", "msgpack"):
                raise AgentConfigError("unsupported codec: %r" % (c,))
        self.codecs = list(codecs)

        self.dispatch_mode = str(data.get("dispatch_mode", "resident"))
        if self.dispatch_mode not in ("resident", "bridge", "direct"):
            raise AgentConfigError("dispatch_mode must be 'resident', 'bridge' or 'direct'")
        resident = self.dispatch_mode == "resident"

        self.subscribe_thread = str(data.get("subscribe_thread", "main"))
        if self.subscribe_thread not in ("main", "any"):
            raise AgentConfigError("subscribe_thread must be 'main' or 'any'")

        if "gil_switch_interval_s" in data:
            raw_iv = data["gil_switch_interval_s"]
        else:
            # On Windows, CPython condvar.h truncates (DWORD)(us/1000); leaving None preserves safe 5ms default.
            raw_iv = None if sys.platform == "win32" else 0.0005
        if raw_iv is None:
            self.gil_switch_interval_s = None
        else:
            if isinstance(raw_iv, bool):
                raise AgentConfigError("gil_switch_interval_s must be > 0 or null")
            iv = float(raw_iv)
            if not (iv > 0 and math.isfinite(iv)):
                raise AgentConfigError("gil_switch_interval_s must be > 0 or null")
            if sys.platform == "win32":
                # CPython win32 condvar.h truncates (DWORD)(us/1000); <1ms becomes 0ms busy-poll storm.
                iv = max(iv, 0.001)
            self.gil_switch_interval_s = iv

        self.bridge_timer_period = str(data.get("bridge_timer_period", "1nSecond"))
        self.bridge_drain_budget_ms = int(data.get("bridge_drain_budget_ms", 20))
        self.bridge_pump_symbols = list(data.get("bridge_pump_symbols", []))

        self.dispatch_slow_ms = int(data.get("dispatch_slow_ms", 500))
        self.dispatch_hang_ms = int(data.get("dispatch_hang_ms", 10000))
        self.journal_capacity = int(data.get("journal_capacity", 65536))
        self.hi_max_bytes = int(data.get("hi_max_bytes", DEFAULT_MAX_FRAME_BYTES))
        self.max_frame_bytes = int(data.get("max_frame_bytes", DEFAULT_MAX_FRAME_BYTES))
        self.max_cells = int(data.get("max_cells", 2000000))
        self.io_timeout_s = float(data.get("io_timeout_s", 5.0))
        if not math.isfinite(self.io_timeout_s) or self.io_timeout_s <= 0:
            raise AgentConfigError("io_timeout_s must be > 0")

        self.resident_driver = self._parse_driver(data, resident)
        self.resident_blocking = self.resident_driver == "blocking"

        self.connect_mode = data.get("connect_mode", "auto")
        if self.connect_mode not in ("auto", "blocking", "nonblocking"):
            raise AgentConfigError("connect_mode must be 'auto', 'blocking' or 'nonblocking'")
        if self.resident_driver == "timer":
            if self.connect_mode == "blocking":
                raise AgentConfigError("resident_driver=timer requires nonblocking connect_mode")
            self.connect_mode = "nonblocking"
        self.connect_timeout_s = _opt_float(data, "connect_timeout_s", min(1.0, self.io_timeout_s), 0.05, 10.0)
        self.callback_account_filter = data.get("callback_account_filter", "configured")
        if self.callback_account_filter not in ("configured", "all"):
            raise AgentConfigError("callback_account_filter must be 'configured' or 'all'")
        self.readonly_coalesce = _opt_bool(data, "readonly_coalesce", True)
        self.register_callback_arg = data.get("register_callback_arg")
        if self.register_callback_arg is not None and type(self.register_callback_arg) is not int:
            raise AgentConfigError("register_callback_arg must be an int or null")


        placeholders = data.get("sysid_placeholders", list(DEFAULT_SYSID_PLACEHOLDERS))
        self.sysid_placeholders = frozenset(str(x) for x in placeholders)
        self.normalize_include_raw = bool(data.get("normalize_include_raw", False))
        self.debug_tracebacks = bool(data.get("debug_tracebacks", False))

        rec = data.get("reconnect", {})
        if not isinstance(rec, dict):
            raise AgentConfigError("reconnect must be object")
        self.reconnect_base_s = float(rec.get("base_s", 0.2))
        self.reconnect_cap_s = float(rec.get("cap_s", 5.0))
        self.reconnect_stable_reset_s = float(rec.get("stable_reset_s", 10.0))

        ka = data.get("keepalive", {})
        if not isinstance(ka, dict):
            raise AgentConfigError("keepalive must be object")
        self.keepalive_idle_ms = int(ka.get("idle_ms", 10000))
        self.keepalive_interval_ms = int(ka.get("interval_ms", 3000))

        self.log_dir = str(data.get("log_dir", ""))
        self.log_level = str(data.get("log_level", "INFO")).upper()

        self.log_ring_capacity = _opt_int(data, "log_ring_capacity", 1000, 100, 10000)
        lcl = data.get("log_console_level", "WARNING")
        if not isinstance(lcl, str) or lcl.upper() not in ("DEBUG", "INFO", "WARNING", "ERROR", "OFF"):
            raise AgentConfigError("log_console_level must be DEBUG/INFO/WARNING/ERROR/OFF")
        self.log_console_level = lcl.upper()

        self.x_layer_enabled = _opt_bool(data, "x_layer_enabled", False)

        cck = data.get("credit_compact_kind", "COMPACT")
        if not isinstance(cck, str) or not cck.strip() or len(cck.strip()) > 32:
            raise AgentConfigError("credit_compact_kind must be non-empty str <= 32 chars")
        self.credit_compact_kind = cck.strip()

        self.sync_strategy_remark = _opt_bool(data, "sync_strategy_remark", True)

        cp = data.get("cancel_precheck", "on_fail")
        if not isinstance(cp, str) or cp not in ("off", "on_fail"):
            raise AgentConfigError("cancel_precheck must be 'off' or 'on_fail'")
        self.cancel_precheck = cp

        tcm = data.get("trade_callback_mode", "hybrid" if resident and self.resident_driver != "timer" else "hooks")
        if not isinstance(tcm, str) or tcm not in ("hooks", "hybrid", "cache_poll"):
            raise AgentConfigError("trade_callback_mode must be 'hooks', 'hybrid' or 'cache_poll'")
        self.trade_callback_mode = tcm

        # Resident pull-diff (Issue #4): synthesize order/trade events from get_trade_detail_data snapshots.
        tpm = data.get("trade_pull_mode", "auto" if resident else "off")
        if not isinstance(tpm, str) or tpm not in ("off", "auto"):
            raise AgentConfigError("trade_pull_mode must be 'off' or 'auto'")
        self.trade_pull_mode = tpm if resident else "off"
        self.trade_pull_hot_ms = _opt_int(data, "trade_pull_hot_ms", 20, 5, 1000)
        self.trade_pull_open_ms = _opt_int(data, "trade_pull_open_ms", 80, 10, 1000)
        self.trade_pull_idle_ms = _opt_int(data, "trade_pull_idle_ms", 300, 20, 5000)
        self.trade_pull_gap_grace_s = _opt_float(data, "trade_pull_gap_grace_s", 3.0, 0.5, 60.0)
        self.trade_pull_place_unseen_s = _opt_float(data, "trade_pull_place_unseen_s", 10.0, 1.0, 600.0)

        dt = data.get("download_thread", "main" if resident else "worker")
        if not isinstance(dt, str) or dt not in ("worker", "main"):
            raise AgentConfigError("download_thread must be 'worker' or 'main'")
        # Resident mode never spawns qgw-dl: downloads always step inside the pump.
        self.download_thread = "main" if resident else dt

        self.download_queue_max = _opt_int(data, "download_queue_max", 8, 1, 64)
        self.quote_release_budget_ms = _opt_int(data, "quote_release_budget_ms", 20, 1, 200)

        self.timer_interval_ms = _opt_int(data, "timer_interval_ms", 10, 1, 1000)
        self.timer_first_delay_ms = _opt_int(data, "timer_first_delay_ms", 50, 0, 1000)
        self.tick_budget_ms = _opt_int(data, "tick_budget_ms", 5, 1, 50)
        self.tick_heavy_min_ms = _opt_int(
            data, "tick_heavy_min_ms", min(3, self.tick_budget_ms), 0, self.tick_budget_ms
        )
        self.global_mthread_cap_ms = _opt_int(data, "global_mthread_cap_ms", 50, 5, 100)
        self.handlebar_assist = _opt_bool(data, "handlebar_assist", True)
        self.timer_fallback = data.get("timer_fallback", "handlebar")
        if self.timer_fallback not in ("run_time", "handlebar", "none"):
            raise AgentConfigError("timer_fallback must be 'run_time', 'handlebar' or 'none'")
        self.timer_fallback_period = _req_str(
            {"timer_fallback_period": data.get("timer_fallback_period", "1nSecond")}, "timer_fallback_period"
        )
        self.allow_blocking_fallback = _opt_bool(data, "allow_blocking_fallback", False)
        self.download_main_interval_s = _opt_float(data, "download_main_interval_s", 0.5, 0.05, 10)
        self.contention_gap_ms = _opt_int(data, "contention_gap_ms", 250, 20, 5000)
        self.pump_interval_s = _opt_float(data, "pump_interval_s", 0.2, 0.001, 5.0)
        self.quote_poll_interval_s = _opt_float(data, "quote_poll_interval_s", 0.2, 0.001, 60.0)

    @staticmethod
    def _parse_driver(data, resident):
        blocking = _opt_bool(data, "resident_blocking", True)
        if not resident:
            if "resident_driver" in data:
                log.info("resident_driver ignored outside resident dispatch")
            return None
        if "resident_driver" not in data:
            return "blocking" if blocking else "manual"
        driver = data["resident_driver"]
        if driver not in ("blocking", "manual", "timer"):
            raise AgentConfigError("resident_driver must be 'blocking', 'manual' or 'timer'")
        if "resident_blocking" in data:
            if driver == "timer":
                log.info("resident_blocking ignored for timer driver")
            elif (driver == "blocking") != blocking:
                raise AgentConfigError("resident_driver conflicts with resident_blocking")
        return driver

    def unique_account_type_for(self, broker_account_id):
        found = None
        for a in self.accounts:
            if a["broker_account_id"] == broker_account_id:
                if found is not None:
                    return None
                found = a["account_type"]
        return found


def _endpoint_key(parsed):
    """Identity of a parsed (scheme, host, port, pipe_name): scheme/host and Windows pipe names ignore case."""
    scheme, host, port, pipe_name = parsed
    return (scheme.lower(), (host or "").lower(), int(port or 0), pipe_name.casefold() if pipe_name else None)


def _req_str(data, key):
    val = data.get(key)
    if not isinstance(val, str) or not val.strip():
        raise AgentConfigError("missing or empty string field: %s" % key)
    return val.strip()


def _opt_int(data, key, default, lo, hi):
    if key not in data:
        return default
    val = data[key]
    if type(val) is bool or not isinstance(val, int) or val < lo or val > hi:
        raise AgentConfigError("%s must be int in [%d, %d]" % (key, lo, hi))
    return val


def _opt_float(data, key, default, lo, hi):
    if key not in data:
        return default
    val = data[key]
    if type(val) is bool or not isinstance(val, (int, float)):
        raise AgentConfigError("%s must be a number in [%g, %g]" % (key, lo, hi))
    fval = float(val)
    if not (math.isfinite(fval) and lo <= fval <= hi):
        raise AgentConfigError("%s must be a number in [%g, %g]" % (key, lo, hi))
    return fval


def _opt_bool(data, key, default):
    if key not in data:
        return default
    val = data[key]
    if type(val) is not bool:
        raise AgentConfigError("%s must be bool" % key)
    return val


def load_config(path):
    try:
        with open(path, "r", encoding="utf-8-sig") as fh:
            raw = json.load(fh)
    except OSError as exc:
        raise AgentConfigError(
            "config file unreadable (file I/O blocked?); use INLINE_CONFIG dict: %s" % exc
        )
    return AgentConfig(raw)
