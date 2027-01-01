"""The periodic ``METRICS`` log line: a fixed set of keys for reading a gateway's health from its log alone.

``rpc``, ``ord``, ``cxl`` and ``nb`` contain real calls only. Numbers that cannot be told apart by origin are under
``shared``. Account keys, strategy ids and order ids never appear.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import json
from typing import Any

from qmt_gateway.telemetry import COUNT_SLOT, N_BUCKETS, GaugeKey, Registry, SeriesKey, percentile

_RPC_ERRORS = ("error", "bad_payload", "abandoned", "offline", "busy", "not_sent")


class _Window:
    """Sums over the changes of one interval, leaving out ``diag``."""

    def __init__(
        self,
        registry: Registry,
        counters: Iterable[tuple[SeriesKey, int]],
        histograms: Iterable[tuple[SeriesKey, tuple[int, ...]]],
        gauges: Mapping[GaugeKey, int],
    ) -> None:
        self._counters = [(key[0], registry.labels_of(key), n) for key, n in counters]
        self._histograms = [(key[0], registry.labels_of(key), cell) for key, cell in histograms]
        self._gauges = [(name, dict(labels), value) for (name, labels), value in gauges.items()]

    @staticmethod
    def _match(labels: Mapping[str, str], want: Mapping[str, str | tuple[str, ...]]) -> bool:
        if labels.get("origin") == "diag":
            return False
        return all(
            labels[k] == v if isinstance(v, str) else labels[k] in v
            for k, v in want.items()
        )

    def count(self, metric: str, /, **want: str | tuple[str, ...]) -> int:
        return sum(n for name, labels, n in self._counters if name == metric and self._match(labels, want))

    def gauge(self, metric: str, /, **want: str) -> int | None:
        found = [v for name, labels, v in self._gauges if name == metric and self._match(labels, want)]
        return sum(found) if found else None

    def latency(self, metric: str, /, **want: str) -> tuple[int, list[int]]:
        n, buckets = 0, [0] * N_BUCKETS
        for name, labels, cell in self._histograms:
            if name == metric and self._match(labels, want):
                n += cell[COUNT_SLOT]
                buckets = [a + b for a, b in zip(buckets, cell)]
        return n, buckets


def build_summary(
    registry: Registry,
    counters: Iterable[tuple[SeriesKey, int]],
    histograms: Iterable[tuple[SeriesKey, tuple[int, ...]]],
    gauges: Mapping[GaugeKey, int],
    *,
    seconds: int,
    agents: Iterable[str],
    store: str,
) -> str:
    w = _Window(registry, counters, histograms, gauges)

    def rpc(agent: str) -> dict[str, Any]:
        _n, buckets = w.latency("agent_rpc_latency_us", agent=agent)
        return {
            "n": w.count("agent_rpc_total", agent=agent),
            "ok": w.count("agent_rpc_total", agent=agent, outcome="ok"),
            "negative": w.count("agent_rpc_total", agent=agent, outcome="negative"),
            "partial": w.count("agent_rpc_total", agent=agent, outcome="partial"),
            "timeout": w.count("agent_rpc_total", agent=agent, outcome="timeout"),
            "err": w.count("agent_rpc_total", agent=agent, outcome=_RPC_ERRORS),
            "p50": percentile(buckets, 50),
            "p95": percentile(buckets, 95),
        }

    ack_n, ack = w.latency("order_broker_ack_latency_us")
    obj: dict[str, Any] = {
        "w": seconds,
        "rpc": {agent: rpc(agent) for agent in agents},
        "ord": {
            "submit": w.count("order_submit_total"),
            "ok": w.count("order_submit_total", result="ok"),
            "refused": w.count("order_submit_total", result="refused"),
            "rejected": w.count("order_submit_total", result="rejected"),
            "ack_n": ack_n,
            "ack_p50": percentile(ack, 50),
            "ack_p95": percentile(ack, 95),
            "uncertain": w.count("order_uncertain_total"),
            "unknown": w.gauge("orders_unresolved", kind="unknown"),
            "no_evidence": w.gauge("orders_unconfirmed", field="no_evidence"),
            "pending_sysid": w.gauge("orders_unconfirmed", field="pending_sysid"),
            "oldest_no_evidence_ms": w.gauge("orders_unconfirmed", field="oldest_no_evidence_ms"),
        },
        "cxl": {
            "submit": w.count("cancel_submit_total"),
            "accepted": w.count("cancel_ack_total", result="accepted"),
            "refused": w.count("cancel_ack_total", result=("refused", "uncancellable")),
        },
        "nb": {
            "n": w.count("nb_rpc_total"),
            "busy": w.count("nb_rpc_total", code="E_BUSY"),
            "closed": w.count("nb_rpc_total", code="_closed"),
            "unsent": w.count("nb_rpc_total", code="_unsent"),
        },
        "shared": {
            "gate_waiting": w.gauge("nb_gate_slots", state="waiting"),
            "loop_p99": percentile(w.latency("loop_lag_us")[1], 99),
            "commit_p99": percentile(w.latency("db_commit_us")[1], 99),
            "unmatched": w.count("agent_rpc_unmatched_total"),
            "mixed": w.count("agent_rpc_mixed_total"),
        },
        "store": store,
        "dropped": w.count("metrics_dropped_total"),
    }
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
