"""What needs attention right now: orders with an unknown outcome and orders the broker has not confirmed.

Once a second the open orders are scanned, read-only. The result is not a metric: it follows no window or origin
filter. When the scan fails or falls behind, the result is reported as unavailable, never as "nothing is wrong".
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
import logging
from typing import Final

import msgspec

from qmt_gateway.clock import Clock
from qmt_gateway.core.order_metrics import OrderMetrics, order_origin
from qmt_gateway.domain.enums import OrderState
from qmt_gateway.domain.models import Order
from qmt_gateway.telemetry import GaugeWriter, Registry

log = logging.getLogger("qmt_gateway.core.order_watch")

SCAN_PERIOD_S: Final = 1.0
STALE_AFTER_S: Final = 5.0
MAX_GROUPS: Final = 50


class UnknownGroup(msgspec.Struct, frozen=True):
    account: str  # safe account key
    strategy: str
    origin: str
    count: int
    oldest_age_ms: int
    escalated_from_timeout: int  # the same orders were overdue before their outcome became unknown


class UnknownView(msgspec.Struct, frozen=True):
    count: int | None = None
    oldest_age_ms: int | None = None
    groups: list[UnknownGroup] = []
    groups_truncated: bool = False


class UnconfirmedGroup(msgspec.Struct, frozen=True):
    account: str
    strategy: str
    origin: str
    no_evidence: int
    over_threshold: int
    pending_sysid: int
    oldest_age_ms: int
    inherited: int


class UnconfirmedView(msgspec.Struct, frozen=True):
    """``no_evidence``: the broker has not reported the order at all. ``pending_sysid``: it has, without an order id
    yet, as during the call auction. ``inherited``: dispatched before this process started."""

    threshold_ms: int  # 0 = no threshold
    no_evidence: int | None = None
    over_threshold: int | None = None
    oldest_no_evidence_ms: int | None = None
    pending_sysid: int | None = None
    oldest_pending_sysid_ms: int | None = None
    inherited: int | None = None
    groups: list[UnconfirmedGroup] = []
    groups_truncated: bool = False


class AttentionView(msgspec.Struct, frozen=True):
    as_of_us: int | None  # last successful scan
    available: bool
    unknown: UnknownView
    unconfirmed: UnconfirmedView


@dataclass(slots=True)
class _Tally:
    unknown: int = 0
    unknown_age_ms: int = 0
    escalated: int = 0
    uncertain: int = 0
    no_evidence: int = 0
    no_evidence_age_ms: int = 0
    over_threshold: int = 0
    pending_sysid: int = 0
    pending_age_ms: int = 0
    inherited: int = 0

    def add(self, other: _Tally) -> None:
        self.unknown += other.unknown
        self.escalated += other.escalated
        self.uncertain += other.uncertain
        self.no_evidence += other.no_evidence
        self.over_threshold += other.over_threshold
        self.pending_sysid += other.pending_sysid
        self.inherited += other.inherited
        self.unknown_age_ms = max(self.unknown_age_ms, other.unknown_age_ms)
        self.no_evidence_age_ms = max(self.no_evidence_age_ms, other.no_evidence_age_ms)
        self.pending_age_ms = max(self.pending_age_ms, other.pending_age_ms)


@dataclass(frozen=True, slots=True)
class _Scan:
    as_of_us: int
    mono: float
    groups: Mapping[tuple[str, str, str], _Tally] = field(default_factory=dict)  # (account, strategy, origin)


class OrderWatch:
    def __init__(
        self,
        registry: Registry,
        *,
        clock: Clock,
        open_orders: Callable[[], Iterable[Order]],
        order_metrics: OrderMetrics,
        account_keys: Mapping[str, str],
        threshold_s: int,
    ) -> None:
        self._enabled = registry.enabled
        self._clock = clock
        self._open_orders = open_orders
        self._order_metrics = order_metrics
        self._account_keys = account_keys
        self._threshold_ms = threshold_s * 1000
        self._last: _Scan | None = None
        self._failed = False
        self._next_mono = 0.0
        self._overdue: set[int] = set()  # open orders that have exceeded the threshold
        registry.add_collector(self._collect)

    def tick(self) -> None:
        if not self._enabled or self._clock.mono() < self._next_mono:
            return
        self._next_mono = self._clock.mono() + SCAN_PERIOD_S
        try:
            self._last = self._scan()
            self._failed = False
        except Exception:
            if not self._failed:
                log.exception("open order scan failed; the current state is reported as unavailable")
            self._failed = True

    def _age(self, order: Order, now_mono: float, now_us: int) -> tuple[int, bool]:
        """(milliseconds since dispatch, whether an earlier process dispatched it)"""
        mark = self._order_metrics.place_marks.get(order.order_uid)
        if mark is not None:
            return max(0, round((now_mono - mark.mono) * 1000)), False
        since_us = order.sent_us if order.sent_us is not None else order.created_us
        return max(0, (now_us - since_us) // 1000), True

    def _scan(self) -> _Scan:
        now_mono, now_us = self._clock.mono(), self._clock.now_us()
        groups: dict[tuple[str, str, str], _Tally] = {}
        overdue: set[int] = set()
        for o in self._open_orders():
            was_overdue = o.order_uid in self._overdue
            if was_overdue:
                overdue.add(o.order_uid)
            unknown = o.state is OrderState.UNKNOWN
            unconfirmed = (
                o.state in (OrderState.SUBMITTING, OrderState.SUBMITTED)
                and o.sent_us is not None
                and o.broker_order_id is None
            )
            uncertain = o.recon_flag in ("PROBE", "GRACE")
            if not (unknown or unconfirmed or uncertain):
                continue
            key = (self._account_keys.get(o.account_id, "_other"), o.strategy_id, order_origin(o.strategy_id))
            t = groups.setdefault(key, _Tally())
            t.uncertain += uncertain
            age_ms, inherited = self._age(o, now_mono, now_us)
            if unknown:
                t.unknown += 1
                t.unknown_age_ms = max(t.unknown_age_ms, age_ms)
                t.escalated += was_overdue
            elif unconfirmed:
                t.inherited += inherited
                if o.broker_status is not None or o.order_uid in self._order_metrics.broker_seen:
                    t.pending_sysid += 1
                    t.pending_age_ms = max(t.pending_age_ms, age_ms)
                else:
                    t.no_evidence += 1
                    t.no_evidence_age_ms = max(t.no_evidence_age_ms, age_ms)
                    if 0 < self._threshold_ms <= age_ms:
                        t.over_threshold += 1
                        overdue.add(o.order_uid)
        self._overdue = overdue
        return _Scan(now_us, now_mono, groups)

    def _current(self) -> _Scan | None:
        scan = self._last
        if scan is None or self._failed or self._clock.mono() - scan.mono > STALE_AFTER_S:
            return None
        return scan

    def attention(self) -> AttentionView:
        scan = self._current()
        if scan is None:
            return AttentionView(
                as_of_us=self._last.as_of_us if self._last is not None else None,
                available=False,
                unknown=UnknownView(),
                unconfirmed=UnconfirmedView(threshold_ms=self._threshold_ms),
            )
        total = _Tally()
        unknown: list[UnknownGroup] = []
        unconfirmed: list[UnconfirmedGroup] = []
        for (account, strategy, origin), t in scan.groups.items():
            total.add(t)
            if t.unknown:
                unknown.append(UnknownGroup(account, strategy, origin, t.unknown, t.unknown_age_ms, t.escalated))
            if t.no_evidence or t.pending_sysid:
                unconfirmed.append(
                    UnconfirmedGroup(
                        account,
                        strategy,
                        origin,
                        no_evidence=t.no_evidence,
                        over_threshold=t.over_threshold,
                        pending_sysid=t.pending_sysid,
                        oldest_age_ms=max(t.no_evidence_age_ms, t.pending_age_ms),
                        inherited=t.inherited,
                    )
                )
        unknown.sort(key=lambda g: -g.oldest_age_ms)
        unconfirmed.sort(key=lambda g: -g.oldest_age_ms)
        return AttentionView(
            as_of_us=scan.as_of_us,
            available=True,
            unknown=UnknownView(
                count=total.unknown,
                oldest_age_ms=total.unknown_age_ms if total.unknown else None,
                groups=unknown[:MAX_GROUPS],
                groups_truncated=len(unknown) > MAX_GROUPS,
            ),
            unconfirmed=UnconfirmedView(
                threshold_ms=self._threshold_ms,
                no_evidence=total.no_evidence,
                over_threshold=total.over_threshold,
                oldest_no_evidence_ms=total.no_evidence_age_ms if total.no_evidence else None,
                pending_sysid=total.pending_sysid,
                oldest_pending_sysid_ms=total.pending_age_ms if total.pending_sysid else None,
                inherited=total.inherited,
                groups=unconfirmed[:MAX_GROUPS],
                groups_truncated=len(unconfirmed) > MAX_GROUPS,
            ),
        )

    def _collect(self, out: GaugeWriter) -> None:
        scan = self._current()
        if scan is None:
            return
        by_origin = {"strategy": _Tally(), "diag": _Tally()}
        for (_account, _strategy, origin), t in scan.groups.items():
            by_origin[origin].add(t)
        for origin, t in by_origin.items():
            out.set("orders_unresolved", t.uncertain, origin=origin, kind="uncertain")
            out.set("orders_unresolved", t.unknown, origin=origin, kind="unknown")
            out.set("orders_unconfirmed", t.no_evidence, origin=origin, field="no_evidence")
            out.set("orders_unconfirmed", t.pending_sysid, origin=origin, field="pending_sysid")
            if t.no_evidence:
                out.set("orders_unconfirmed", t.no_evidence_age_ms, origin=origin, field="oldest_no_evidence_ms")
            if t.pending_sysid:
                out.set("orders_unconfirmed", t.pending_age_ms, origin=origin, field="oldest_pending_sysid_ms")
