"""What needs attention right now: orders with an unknown outcome and orders the broker has not confirmed.

Once a second the open orders are scanned, read-only. The result is not a metric: it follows no window or origin
filter. When the scan fails or falls behind, the result is reported as unavailable, never as "nothing is wrong".

Orders without any sign from the broker for too long raise ``ORDER_UNCONFIRMED_TIMEOUT``, per account and origin: once
when it starts, at most once a minute while more orders join, and once when none is left. If one of them ended in
UNKNOWN, that last alert says ``escalated`` and never ``resolved``.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
import logging
from typing import Any, Final

import msgspec

from qmt_gateway.clock import Clock
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.order_metrics import OrderMetrics, order_origin
from qmt_gateway.domain.enums import OrderState
from qmt_gateway.domain.models import Order
from qmt_gateway.telemetry import GaugeWriter, Registry

log = logging.getLogger("qmt_gateway.core.order_watch")

SCAN_PERIOD_S: Final = 1.0
STALE_AFTER_S: Final = 5.0
MAX_GROUPS: Final = 50
ALERT_CODE: Final = "ORDER_UNCONFIRMED_TIMEOUT"
GROWN_PERIOD_S: Final = 60.0
MAX_ALERT_UIDS: Final = 10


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


@dataclass(slots=True)
class _Overdue:
    """Orders of one (account id, origin), as needed for its alert."""

    ages: dict[int, int] = field(default_factory=dict)  # overdue order_uid -> age in ms
    inherited: int = 0
    pending_sysid: int = 0


@dataclass(frozen=True, slots=True)
class _Scan:
    as_of_us: int
    mono: float
    groups: Mapping[tuple[str, str, str], _Tally]  # (account, strategy, origin)
    overdue: Mapping[tuple[str, str], _Overdue]  # (account id, origin)


@dataclass(slots=True)
class _Episode:
    """From the first overdue order of a group until none is left."""

    agent_id: str
    emitted_mono: float
    members: set[int]  # overdue now
    unannounced: set[int] = field(default_factory=set)
    left: dict[str, list[int]] = field(
        default_factory=lambda: {"confirmed": [], "terminal": [], "escalated": []}
    )


class OrderWatch:
    def __init__(
        self,
        registry: Registry,
        *,
        clock: Clock,
        alerts: AlertSink,
        open_orders: Callable[[], Iterable[Order]],
        find_order: Callable[[int], Order | None],
        is_reconciled: Callable[[str], bool],
        order_metrics: OrderMetrics,
        account_keys: Mapping[str, str],
        threshold_s: int,
    ) -> None:
        """``is_reconciled``: whether this process has already asked the broker for all orders of an account."""
        self._enabled = registry.enabled
        self._clock = clock
        self._alerts = alerts
        self._open_orders = open_orders
        self._find_order = find_order
        self._is_reconciled = is_reconciled
        self._order_metrics = order_metrics
        self._account_keys = account_keys
        self._threshold_ms = threshold_s * 1000
        self._last: _Scan | None = None
        self._failed = False
        self._next_mono = 0.0
        self._started_mono = clock.mono()
        self._overdue: set[int] = set()
        self._reported: set[int] = set()  # open orders named in an alert before
        self._episodes: dict[tuple[str, str], _Episode] = {}
        registry.add_collector(self._collect)

    def tick(self) -> None:
        if not self._enabled or self._clock.mono() < self._next_mono:
            return
        self._next_mono = self._clock.mono() + SCAN_PERIOD_S
        try:
            scan = self._last = self._scan()
            for key in {*self._episodes, *scan.overdue}:
                self._update_episode(key, scan)
            self._failed = False
        except Exception:
            if not self._failed:
                log.exception("open order scan failed; the current state is reported as unavailable")
            self._failed = True

    def was_reported(self, order_uid: int) -> bool:
        """Whether an open order has been named in an ``ORDER_UNCONFIRMED_TIMEOUT`` alert."""
        return order_uid in self._reported

    def _is_overdue(self, order: Order, age_ms: int, inherited: bool, now_mono: float) -> bool:
        if self._threshold_ms == 0:
            return False
        if order.order_uid in self._overdue:
            return True  # a wall clock set back does not make an order of an earlier process young again
        if age_ms < self._threshold_ms:
            return False
        # What the broker reported to an earlier process is not stored: first let this one ask, or wait as long.
        return (
            not inherited
            or self._is_reconciled(order.account_id)
            or (now_mono - self._started_mono) * 1000 >= self._threshold_ms
        )

    def _scan(self) -> _Scan:
        now_mono, now_us = self._clock.mono(), self._clock.now_us()
        groups: dict[tuple[str, str, str], _Tally] = {}
        by_account: dict[tuple[str, str], _Overdue] = {}
        overdue: set[int] = set()
        reported: set[int] = set()
        for o in self._open_orders():
            was_reported = o.order_uid in self._reported
            if was_reported:
                reported.add(o.order_uid)
            unknown = o.state is OrderState.UNKNOWN
            unconfirmed = (
                o.state in (OrderState.SUBMITTING, OrderState.SUBMITTED)
                and o.sent_us is not None
                and o.broker_order_id is None
            )
            uncertain = o.recon_flag in ("PROBE", "GRACE")
            if not (unknown or unconfirmed or uncertain):
                continue
            origin = order_origin(o.strategy_id)
            t = groups.setdefault((self._account_keys.get(o.account_id, "_other"), o.strategy_id, origin), _Tally())
            t.uncertain += uncertain
            age_ms, inherited = self._order_metrics.age_ms(o)
            if unknown:
                t.unknown += 1
                t.unknown_age_ms = max(t.unknown_age_ms, age_ms)
                t.escalated += was_reported
            elif unconfirmed:
                t.inherited += inherited
                group = by_account.setdefault((o.account_id, origin), _Overdue())
                if self._order_metrics.has_broker_evidence(o):
                    group.pending_sysid += 1
                    t.pending_sysid += 1
                    t.pending_age_ms = max(t.pending_age_ms, age_ms)
                else:
                    t.no_evidence += 1
                    t.no_evidence_age_ms = max(t.no_evidence_age_ms, age_ms)
                    if self._is_overdue(o, age_ms, inherited, now_mono):
                        t.over_threshold += 1
                        overdue.add(o.order_uid)
                        group.ages[o.order_uid] = age_ms
                        group.inherited += inherited
        self._overdue = overdue
        self._reported = reported
        return _Scan(now_us, now_mono, groups, {key: g for key, g in by_account.items() if g.ages})

    # ---- alert

    def _update_episode(self, key: tuple[str, str], scan: _Scan) -> None:
        now = scan.overdue.get(key) or _Overdue()
        current = set(now.ages)
        ep = self._episodes.get(key)
        if ep is None:
            order = self._find_order(min(current))
            ep = _Episode(order.agent_id if order is not None else "", scan.mono, current)
            self._episodes[key] = ep
            self._emit(key, ep, now, "opened", added=current)
            return
        # Look all of them up first: a failing lookup must leave the episode as it was, for the next scan.
        gone = [(uid, self._find_order(uid)) for uid in sorted(ep.members - current)]
        for uid, order in gone:
            if order is None or order.is_terminal:
                ep.left["terminal"].append(uid)
            elif order.state is OrderState.UNKNOWN:
                ep.left["escalated"].append(uid)
            else:
                ep.left["confirmed"].append(uid)
        ep.unannounced = (ep.unannounced | (current - ep.members)) & current
        ep.members = current
        if not current:
            del self._episodes[key]
            self._emit(key, ep, now, "escalated" if ep.left["escalated"] else "resolved")
        elif ep.unannounced and scan.mono - ep.emitted_mono >= GROWN_PERIOD_S:
            added, ep.unannounced, ep.emitted_mono = ep.unannounced, set(), scan.mono
            self._emit(key, ep, now, "grown", added=added)

    def _emit(
        self, key: tuple[str, str], ep: _Episode, now: _Overdue, state: str, *, added: Collection[int] = ()
    ) -> None:
        account_id, origin = key
        oldest_ms = max(now.ages.values(), default=None)
        data: dict[str, Any] = {
            "state": state,
            "account_id": account_id,
            "agent_id": ep.agent_id,
            "origin": origin,
            "count": len(now.ages),
            "added": len(added),
            "oldest_age_ms": oldest_ms,
            "threshold_ms": self._threshold_ms,
            "inherited": now.inherited,
            "pending_sysid": now.pending_sysid,
        }
        if now.ages:
            self._reported.update(added)
            # New ones first, then the oldest.
            uids = sorted(now.ages, key=lambda uid: (uid not in added, -now.ages[uid], uid))
            msg = (
                f"{len(now.ages)} order(s) on {account_id} without any broker confirmation for over "
                f"{self._threshold_ms // 1000} s ({len(added)} new, oldest {(oldest_ms or 0) / 1000:.0f} s)"
            )
        else:
            left = {reason: len(uids) for reason, uids in ep.left.items()}
            data.update(left)
            uids = ep.left["escalated"] or sorted(uid for group in ep.left.values() for uid in group)
            if state == "escalated":
                msg = f"{left['escalated']} overdue order(s) on {account_id} ended with an unknown outcome"
            else:
                msg = f"no overdue orders left on {account_id}"
            msg += f" ({left['confirmed']} confirmed, {left['terminal']} finished)"
        data["order_uids"] = uids[:MAX_ALERT_UIDS]
        self._alerts.emit(
            ALERT_CODE,
            level="INFO" if state == "resolved" else "ERROR",
            msg=msg,
            data=data,
            notify=True,  # the pace is set here; the notifier's own 5-minute limit would hide a later change
            dedupe_key=f"{ALERT_CODE}:{account_id}:{origin}",
        )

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
