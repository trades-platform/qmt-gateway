"""Northbound metric catalog (design D22).

Keys are ``name`` or ``name{k=v,...}`` (labels in catalog order). Label values only come from finite in-code
enumerations or finite configured sets: ``method`` is a static method-table name or ``"_unknown"``, ``code`` is a
known error code, ``"OK"`` or ``"_other"``, ``strategy`` only a configured ``strategy_id``. Client supplied strings
(``hello.sdk``, raw ``m``, XFF, peer addresses) never become part of a key.

Requests are recorded in the gateway's metric registry, by origin. The two request metrics of this catalog are a
projection of those series, kept for existing readers: summed over the origins, with latencies of the last 15 minutes.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
import logging
from types import MappingProxyType

from qmt_gateway.constants import (
    E_BUSY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INVALID_PARAM,
    E_MARKET_CLOSED,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
    E_ORDER_TERMINAL,
    E_PAYLOAD_TOO_LARGE,
    E_UNKNOWN_ACCOUNT,
    E_UNSUPPORTED_QUOTE_LEVEL,
    ERROR_CODE_NUMBERS,
    NB_ERROR_CODE_NUMBERS,
)
from qmt_gateway.northbound.rpc import (
    CODE_CLOSED,
    CODE_DUPLICATE,
    CODE_FLOOD,
    CODE_PARTIAL,
    CODE_REJECTED,
    CODE_UNSENT,
    NB_METHODS,
)
from qmt_gateway.service import MetricsHub
from qmt_gateway.telemetry import N_BUCKETS, OTHER, percentile

log = logging.getLogger("qmt_gateway.northbound.metrics")

UNKNOWN_METHOD = "_unknown"
OTHER_CODE = "_other"
OK_CODE = "OK"

POOLS: tuple[str, ...] = ("local", "remote")
AUTH_FAIL_REASONS: frozenset[str] = frozenset(
    {"bad_frame", "unknown", "proof", "ip", "pin", "timeout", "version", "unauthenticated"}
)
CONN_REJECT_REASONS: frozenset[str] = frozenset(
    {"banned", "max_total", "max_preauth", "max_preauth_listener", "max_per_source", "admission_closed"}
)
FLOOD_KINDS: frozenset[str] = frozenset({"misc_frames", "busy_replies"})
GAP_RESYNC_KINDS: frozenset[str] = frozenset({"epoch", "ahead", "retention", "stale_epoch"})

# name -> label names (in key order). Every key the hub emits is listed here.
METRIC_CATALOG: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "nb_sessions_active": ("pool",),
        "nb_preauth_active": ("pool",),
        "nb_conn_rejected_total": ("pool", "reason"),
        "nb_auth_fail_total": ("reason",),
        "nb_rpc_total": ("method", "code"),
        "nb_rpc_latency_us_p50": ("method",),
        "nb_rpc_latency_us_p99": ("method",),
        "nb_events_sent_total": (),
        "nb_replay_events_total": (),
        "nb_quotes_sent_total": (),
        "nb_quotes_coalesced_total": (),
        "nb_slow_consumer_total": (),
        "nb_event_too_large_total": (),
        "nb_flood_close_total": ("kind",),
        "nb_gap_resync_total": ("kind",),
        "nb_unknown_msg_total": (),
        "nb_unmatched_rpc_resp_total": (),
        "nb_client_lag_events": ("strategy",),
        "nb_lan_wildcard_listener": (),
        "nb_lan_public_listener": (),
    }
)

# Allowed label values; names without an entry take configured ids.
_LABEL_VALUES: Mapping[str, Mapping[str, Collection[str]]] = MappingProxyType(
    {
        "nb_auth_fail_total": {"reason": AUTH_FAIL_REASONS},
        "nb_flood_close_total": {"kind": FLOOD_KINDS},
        "nb_gap_resync_total": {"kind": GAP_RESYNC_KINDS},
    }
)

_REQUEST_CODES: frozenset[str] = frozenset(
    {CODE_CLOSED, CODE_DUPLICATE, CODE_FLOOD, CODE_PARTIAL, CODE_REJECTED, CODE_UNSENT}
)
_KNOWN_CODES: frozenset[str] = frozenset(ERROR_CODE_NUMBERS) | frozenset(NB_ERROR_CODE_NUMBERS) | _REQUEST_CODES

_OUTCOMES: Mapping[str, str] = MappingProxyType(
    {
        OK_CODE: "ok",
        CODE_REJECTED: "negative",
        CODE_DUPLICATE: "negative",
        CODE_PARTIAL: "partial",
        E_BUSY: "busy",
        # The client never got an answer.
        CODE_CLOSED: "closed",
        CODE_UNSENT: "closed",
        CODE_FLOOD: "closed",
    }
)
_CLIENT_ERRORS: frozenset[str] = frozenset(
    {
        E_CONFLICT,
        E_FORBIDDEN,
        E_IDEMPOTENCY_CONFLICT,
        E_INVALID_PARAM,
        E_MARKET_CLOSED,
        E_METHOD_NOT_FOUND,
        E_NOT_FOUND,
        E_ORDER_NOT_FOUND,
        E_ORDER_TERMINAL,
        E_PAYLOAD_TOO_LARGE,
        E_UNKNOWN_ACCOUNT,
        E_UNSUPPORTED_QUOTE_LEVEL,
    }
)


def _outcome(code: str) -> str:
    known = _OUTCOMES.get(code)
    if known is not None:
        return known
    # Risk and allocation limits refuse what the strategy asked for; nothing is wrong with the gateway.
    if code in _CLIENT_ERRORS or code.startswith(("E_RISK_", "E_ALLOC_")):
        return "client_err"
    return "server_err"


def metric_key(name: str, **labels: str) -> str:
    """``name{k=v,...}`` with labels in the order given (callers pass catalog order)."""
    if not labels:
        return name
    return name + "{" + ",".join(f"{k}={v}" for k, v in labels.items()) + "}"


def method_label(method: object) -> str:
    return method if isinstance(method, str) and method in NB_METHODS else UNKNOWN_METHOD


def code_label(code: object) -> str:
    if code is None or code == OK_CODE:
        return OK_CODE
    return code if isinstance(code, str) and code in _KNOWN_CODES else OTHER_CODE


class NbMetrics:
    """Counters and gauges of one northbound hub; ``snapshot()`` adds the projected request metrics."""

    def __init__(self, telemetry: MetricsHub, strategies: Collection[str]) -> None:
        self._telemetry = telemetry
        self._values: dict[str, float] = {}
        registry = telemetry.registry
        methods = frozenset(NB_METHODS) | {UNKNOWN_METHOD}
        self._rpc = registry.counter(
            "nb_rpc_total", ("method", "origin", "code"), {"method": methods, "code": _KNOWN_CODES | {OK_CODE}}
        )
        self._rpc_latency = registry.histogram("nb_rpc_latency_us", ("method", "origin"), {"method": methods})
        self._strategy = registry.counter(
            "nb_strategy_rpc_total",
            ("strategy", "origin", "outcome"),
            {
                "strategy": strategies,
                "outcome": ("ok", "negative", "partial", "busy", "client_err", "server_err", "closed"),
            },
        )
        self._busy = registry.counter(
            "nb_busy_total",
            ("origin", "reason"),
            {"reason": ("rate", "inflight", "agent_busy", "stopping", "other")},
        )
        self._gate_wait = registry.histogram("nb_gate_wait_us", ("gate", "origin"), {"gate": ("light", "heavy")})

    @staticmethod
    def _key(name: str, labels: dict[str, str]) -> str | None:
        """Key within the catalog: a mistake at a call site must cost a label, never the session it happens in."""
        expected = METRIC_CATALOG.get(name)
        if expected is None:
            log.error("metric %s is not in the catalog", name)
            return None
        allowed = _LABEL_VALUES.get(name, {})
        clean: dict[str, str] = {}
        for label in expected:
            value = labels.get(label, OTHER)
            clean[label] = value if label not in allowed or value in allowed[label] else OTHER
        return metric_key(name, **clean)

    def inc(self, name: str, n: float = 1.0, **labels: str) -> None:
        key = self._key(name, labels)
        if key is not None:
            self._values[key] = self._values.get(key, 0.0) + n

    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        key = self._key(name, labels)
        if key is not None:
            self._values[key] = float(value)

    def get(self, name: str, **labels: str) -> float:
        return self._values.get(metric_key(name, **labels), 0.0)

    def observe_rpc(self, method: object, code: str, latency_us: int, *, origin: str, strategy: str | None) -> None:
        """One finished request. Only successful ones have a latency: a fast refusal says nothing about speed."""
        m, c = method_label(method), code_label(code)
        self._rpc.inc(m, origin, c)
        self._strategy.inc(strategy or "", origin, _outcome(code))
        if c == OK_CODE:
            self._rpc_latency.observe(latency_us, m, origin)

    def observe_busy(self, origin: str, reason: object) -> None:
        known = reason if reason in ("rate", "inflight", "agent_busy", "stopping") else "other"
        self._busy.inc(origin, str(known))

    def observe_gate_wait(self, gate: str, origin: str, us: int) -> None:
        self._gate_wait.observe(us, gate, origin)

    def values(self) -> dict[str, float]:
        """Everything but the request metrics."""
        return dict(self._values)

    def snapshot(self) -> dict[str, float]:
        out = self.values()
        for (name, labels), count in self._telemetry.registry.totals().counters.items():
            if name == self._rpc.name:
                method, _origin, code = labels
                key = metric_key(name, method=method_label(method), code=code)
                out[key] = out.get(key, 0.0) + float(count)
        merged: dict[str, list[int]] = {}
        for h in self._telemetry.window_view("15m").histograms:
            if h.name == self._rpc_latency.name:
                total = merged.setdefault(method_label(h.labels["method"]), [0] * N_BUCKETS)
                for i, n in enumerate(h.buckets):
                    total[i] += n
        for method, buckets in merged.items():
            if method == UNKNOWN_METHOD:
                continue
            for pct in (50, 99):
                value = percentile(buckets, pct, min_samples=1)
                if value is not None:
                    out[metric_key(f"nb_rpc_latency_us_p{pct}", method=method)] = float(value)
        return out
