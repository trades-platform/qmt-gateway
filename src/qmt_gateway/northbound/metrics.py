"""Northbound metric catalog (design D22).

Keys are ``name`` or ``name{k=v,...}`` (labels in catalog order). Label values only come from finite in-code
enumerations or finite configured sets: ``method`` is a static method-table name or ``"_unknown"``, ``code`` is a
known error code, ``"OK"`` or ``"_other"``, ``strategy`` only a configured ``strategy_id``. Client supplied strings
(``hello.sdk``, raw ``m``, XFF, peer addresses) never become part of a key.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Mapping
from types import MappingProxyType

from qmt_gateway.constants import ERROR_CODE_NUMBERS, NB_ERROR_CODE_NUMBERS
from qmt_gateway.northbound.rpc import NB_METHODS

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

_KNOWN_CODES: frozenset[str] = frozenset(ERROR_CODE_NUMBERS) | frozenset(NB_ERROR_CODE_NUMBERS)
_LATENCY_WINDOW = 1024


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
    """Counters and gauges of one northbound hub; ``snapshot()`` adds RPC latency percentiles."""

    def __init__(self) -> None:
        self._values: dict[str, float] = {}
        self._latency: dict[str, deque[int]] = {}

    @staticmethod
    def _key(name: str, labels: dict[str, str]) -> str:
        expected = METRIC_CATALOG.get(name)
        if expected is None or tuple(labels) != expected:
            raise ValueError(f"metric {name} with labels {tuple(labels)} is not in the catalog")
        return metric_key(name, **labels)

    def inc(self, name: str, n: float = 1.0, **labels: str) -> None:
        key = self._key(name, labels)
        self._values[key] = self._values.get(key, 0.0) + n

    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        self._values[self._key(name, labels)] = float(value)

    def get(self, name: str, **labels: str) -> float:
        return self._values.get(metric_key(name, **labels), 0.0)

    def observe_rpc(self, method: str, code: str | None, latency_us: int) -> None:
        m = method_label(method)
        self.inc("nb_rpc_total", method=m, code=code_label(code))
        if m == UNKNOWN_METHOD:
            return
        dq = self._latency.get(m)
        if dq is None:
            dq = self._latency[m] = deque(maxlen=_LATENCY_WINDOW)
        dq.append(max(0, int(latency_us)))

    def snapshot(self) -> dict[str, float]:
        out = dict(self._values)
        for m, dq in self._latency.items():
            if not dq:
                continue
            s = sorted(dq)
            out[metric_key("nb_rpc_latency_us_p50", method=m)] = float(s[len(s) // 2])
            out[metric_key("nb_rpc_latency_us_p99", method=m)] = float(s[min(len(s) - 1, int(len(s) * 0.99))])
        return out
