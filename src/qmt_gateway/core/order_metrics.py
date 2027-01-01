"""Order and cancel metrics of the OMS, and the per-process facts they need.

Nothing here may affect trading: every recorder swallows its own failures, and changes of persisted orders are only
reported from ``after_commit_io`` hooks, so a rolled-back transaction is never counted.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
import functools
from typing import Concatenate, Final, ParamSpec

from qmt_gateway.clock import Clock
from qmt_gateway.config import WORKBENCH_STRATEGY_PREFIX
from qmt_gateway.constants import E_INTERNAL
from qmt_gateway.domain.enums import CancelState, OrderState, StateSource
from qmt_gateway.domain.models import Order, OrderSnapshot
from qmt_gateway.errors import ERROR_CODES, GatewayError
from qmt_gateway.telemetry import GaugeWriter, Registry, current_origin

RECON_TRIGGERS: Final = frozenset(
    {
        "register", "eod", "manual", "probe", "periodic", "grace",
        "aseq_gap", "ingest_error", "ingest_error_skip", "retx_overflow",
    }
)  # fmt: skip
CANCEL_SOURCES: Final = frozenset({"CALLER", "KILL", "DISCONNECT", "EVENT", "MANUAL"})

P = ParamSpec("P")


def is_diag_strategy(strategy_id: str) -> bool:
    """Orders of the Workbench probes."""
    return strategy_id.lower().startswith(WORKBENCH_STRATEGY_PREFIX)


def rpc_origin(strategy_id: str) -> str | None:
    """Explicit origin of an RPC made for one order: probe orders stay ``diag`` even when the ticker acts on them."""
    return "diag" if is_diag_strategy(strategy_id) else None


def order_origin(strategy_id: str) -> str:
    return "diag" if is_diag_strategy(strategy_id) else "strategy"


def _guarded(
    fn: Callable[Concatenate[OrderMetrics, P], None],
) -> Callable[Concatenate[OrderMetrics, P], None]:
    @functools.wraps(fn)
    def wrapper(self: OrderMetrics, /, *args: P.args, **kwargs: P.kwargs) -> None:
        try:
            fn(self, *args, **kwargs)
        except Exception:
            self.registry.drop("exception")

    return wrapper


@dataclass(slots=True)
class PlaceMark:
    mono: float  # when the order was handed to the Agent's send queue
    enqueued: bool = False


@dataclass(slots=True)
class CancelTrack:
    """Kept until the order ends, so a resend can never make an ambiguous cancel look like a single one."""

    first_cancel_uid: int
    first_mono: float
    dispatches: int = 1
    accepted: bool = False  # the first cancel, by its own reply


class OrderMetrics:
    def __init__(
        self,
        registry: Registry,
        *,
        clock: Clock,
        account_keys: Mapping[str, str],
        open_orders: Callable[[], Iterable[Order]],
    ) -> None:
        self.registry = registry
        self._clock = clock
        self._account_keys = account_keys
        self._open_orders = open_orders
        # Orders and cancels dispatched by this process only; restored orders have no start time.
        self.place_marks: dict[int, PlaceMark] = {}
        self.cancel_tracks: dict[int, CancelTrack] = {}
        # Open orders the broker has reported without an order id. ``Order.broker_status`` does not tell: a report
        # that changes nothing visible, such as 48 for an order already SUBMITTED, is not stored.
        self.broker_seen: set[int] = set()

        accounts = frozenset(account_keys.values())
        self._submit = registry.counter(
            "order_submit_total",
            ("origin", "result", "code"),
            {"result": ("ok", "dup", "refused", "rejected"), "code": ERROR_CODES | {"OK", "DUPLICATE"}},
        )
        self._local_latency = registry.histogram("order_local_latency_us", ("origin",), {})
        self._ack_latency = registry.histogram(
            "order_broker_ack_latency_us", ("account", "origin"), {"account": accounts}
        )
        self._final = registry.counter(
            "order_final_total",
            ("origin", "state", "by"),
            {"state": frozenset(s.value for s in OrderState if s.is_terminal), "by": [s.value for s in StateSource]},
        )
        self._uncertain = registry.counter(
            "order_uncertain_total",
            ("account", "origin", "reason"),
            {"account": accounts, "reason": ("timeout", "offline", "not_sent")},
        )
        self._repair = registry.counter(
            "recon_repair_total",
            ("account", "origin", "trigger", "kind"),
            {"account": accounts, "trigger": RECON_TRIGGERS, "kind": ("order", "trade")},
        )
        self._cancel_submit = registry.counter(
            "cancel_submit_total",
            ("origin", "source", "result"),
            {"source": CANCEL_SOURCES, "result": ERROR_CODES | {"SENT", "DEFERRED", "DUPLICATE"}},
        )
        self._cancel_ack = registry.counter(
            "cancel_ack_total",
            ("account", "origin", "result"),
            {"account": accounts, "result": ("accepted", "refused", "uncancellable", "timeout", "offline")},
        )
        self._cancel_latency = registry.histogram(
            "cancel_effective_latency_us", ("account", "origin"), {"account": accounts}
        )
        registry.add_collector(self._collect)

    def _account(self, order: Order) -> str:
        return self._account_keys.get(order.account_id, "")

    def age_ms(self, order: Order) -> tuple[int, bool]:
        """(time since dispatch, whether an earlier process dispatched it); only the latter needs the wall clock."""
        mark = self.place_marks.get(order.order_uid)
        if mark is not None:
            return max(0, round((self._clock.mono() - mark.mono) * 1000)), False
        since_us = order.sent_us if order.sent_us is not None else order.created_us
        return max(0, (self._clock.now_us() - since_us) // 1000), True

    def has_broker_evidence(self, order: Order) -> bool:
        """Whether the broker has reported this order at all, be it without an order id."""
        return (
            order.broker_order_id is not None or order.broker_status is not None or order.order_uid in self.broker_seen
        )

    def _elapsed_us(self, since_mono: float) -> int:
        return round((self._clock.mono() - since_mono) * 1_000_000)

    def _collect(self, out: GaugeWriter) -> None:
        counts = {
            (origin, state.value): 0
            for origin in ("strategy", "diag")
            for state in OrderState
            if not state.is_terminal
        }
        for order in self._open_orders():
            counts[(order_origin(order.strategy_id), order.state.value)] += 1
        for (origin, state_value), n in counts.items():
            out.set("orders_open", n, origin=origin, state=state_value)

    # ---- submitting

    @_guarded
    def submitted(self, strategy_id: str, order: OrderSnapshot, *, duplicate: bool, since_mono: float) -> None:
        origin = order_origin(strategy_id)
        if duplicate:
            self._submit.inc(origin, "dup", "DUPLICATE")
        elif order.state is OrderState.REJECTED:
            self._submit.inc(origin, "rejected", order.reject_code or "")
        else:
            self._submit.inc(origin, "ok", "OK")
            self._local_latency.observe(self._elapsed_us(since_mono), origin)

    @_guarded
    def refused(self, strategy_id: str, exc: Exception) -> None:
        self._submit.inc(order_origin(strategy_id), "refused", _error_code(exc))

    @_guarded
    def cancel_submitted(self, strategy_id: str, source: str, state: CancelState, *, duplicate: bool) -> None:
        self._cancel_submit.inc(order_origin(strategy_id), source, "DUPLICATE" if duplicate else state.value)

    @_guarded
    def cancel_refused(self, strategy_id: str | None, source: str, exc: Exception) -> None:
        if strategy_id is None:  # no such order: only the caller tells probes and strategies apart
            origin = "diag" if current_origin() == "diag" else "strategy"
        else:
            origin = order_origin(strategy_id)
        self._cancel_submit.inc(origin, source, _error_code(exc))

    # ---- dispatching and replies

    @_guarded
    def place_dispatching(self, order_uid: int) -> None:
        self.place_marks[order_uid] = PlaceMark(self._clock.mono())

    @_guarded
    def place_enqueued(self, order_uid: int) -> None:
        self.place_marks[order_uid].enqueued = True

    @_guarded
    def uncertain(self, order: Order | None, reason: str) -> None:
        if order is not None:
            self._uncertain.inc(self._account(order), order_origin(order.strategy_id), reason)

    @_guarded
    def cancel_dispatched(self, order_uid: int, cancel_uid: int) -> None:
        track = self.cancel_tracks.get(order_uid)
        if track is None:
            self.cancel_tracks[order_uid] = CancelTrack(cancel_uid, self._clock.mono())
        else:
            track.dispatches += 1

    @_guarded
    def cancel_accepted(self, order_uid: int, cancel_uid: int) -> None:
        track = self.cancel_tracks.get(order_uid)
        if track is not None and track.first_cancel_uid == cancel_uid:
            track.accepted = True

    @_guarded
    def cancel_acked(self, order: Order | None, result: str) -> None:
        if order is not None:
            self._cancel_ack.inc(self._account(order), order_origin(order.strategy_id), result)

    @_guarded
    def reported_without_id(self, order: Order) -> None:
        if not order.is_terminal:
            self.broker_seen.add(order.order_uid)

    # ---- committed order changes

    @_guarded
    def rejected_on_entry(self, order: Order) -> None:
        self._final.inc(order_origin(order.strategy_id), order.state.value, order.state_source.value)

    @_guarded
    def trade_repaired(self, order: Order, trigger: str | None) -> None:
        self._repair.inc(self._account(order), order_origin(order.strategy_id), trigger or "", "trade")

    @_guarded
    def order_committed(self, old: Order, new: Order, *, source: str | None, trigger: str | None) -> None:
        """``source`` is CALLBACK or RECON for broker observations, None for the gateway's own changes."""
        uid = new.order_uid
        origin = order_origin(new.strategy_id)
        account = self._account(new)
        if (
            source == "CALLBACK"
            and old.broker_ack_us is None
            and new.broker_ack_us is not None
            and new.state is not OrderState.REJECTED
        ):
            mark = self.place_marks.get(uid)
            if mark is not None and mark.enqueued:
                self._ack_latency.observe(self._elapsed_us(mark.mono), account, origin)
        if source == "RECON" and (
            (old.state, old.filled_qty, old.broker_order_id) != (new.state, new.filled_qty, new.broker_order_id)
        ):
            self._repair.inc(account, origin, trigger or "", "order")
        if not new.is_terminal:
            return
        self.broker_seen.discard(uid)
        self.place_marks.pop(uid, None)
        track = self.cancel_tracks.pop(uid, None)
        if old.is_terminal:
            return
        self._final.inc(origin, new.state.value, new.state_source.value)
        if new.state is OrderState.CANCELLED:
            if source == "CALLBACK" and track is not None and track.dispatches == 1 and track.accepted:
                self._cancel_latency.observe(self._elapsed_us(track.first_mono), account, origin)
            else:
                self.registry.dropped.inc("unattributed")


def _error_code(exc: Exception) -> str:
    return exc.code if isinstance(exc, GatewayError) else E_INTERNAL
