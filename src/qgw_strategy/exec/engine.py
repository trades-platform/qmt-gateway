"""Core execution policy engine (``ExecutionManager`` / ``ExecEngine``) enforcing invariants I1–I9.

All callbacks run serially on the strategy worker queue (no detached background tasks).
Zero ``qmt_gateway`` imports — depends ONLY on ``qgw_strategy.api`` and ``qgw_strategy.exec.*``.
"""

from __future__ import annotations

import inspect
import secrets
import time
import traceback
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

import msgspec

from qgw_strategy.api import (
    BrokerAdapter,
    ChildOrderView,
    ExecRequest,
    InstrumentView,
    MarketPhase,
    NotLive,
    OrderOutcomeUnknown,
    OrderRef,
    OrderRejected,
    OrderView,
    ParentOrderView,
    ParentRef,
    ParentState,
    QuoteView,
    RiskPausedError,
    Side,
    StrategyLogger,
)
from qgw_strategy.exec.api import (
    ExecLimitError,
    ExecPolicy,
    ExecValidationError,
    FinishState,
)
from qgw_strategy.exec.builtin import BUILTIN_POLICIES
from qgw_strategy.exec.journal import ExecJournalProtocol, MemoryExecJournal
from qgw_strategy.exec.rules import (
    InstrumentClass,
    InstrumentRules,
    align_child_qty,
    clamp_and_round_price,
    instrument_rules,
    is_close_no_cancel_window,
    is_morning_no_cancel_window,
    normalize_instrument,
    trading_day_from_us,
    validate_request_qty,
)

OPEN_ORDER_STATES: frozenset[str] = frozenset(
    {
        "SUBMITTING",
        "SUBMITTED",
        "ACCEPTED",
        "PARTIALLY_FILLED",
        "CANCEL_PENDING",
        "UNKNOWN",
    }
)

_RISK_PAUSE_PREFIXES = ("E_RISK_", "E_PAUSED", "E_GLOBAL_PAUSED", "E_ACCOUNT_PAUSED", "E_STRATEGY_PAUSED")
_NOT_LIVE_CODES = frozenset(
    {"E_TAKEOVER_PENDING", "E_SESSION_CLOSED", "E_SESSION_REPLACED", "E_ACCOUNT_NOT_READY", "E_AGENT_OFFLINE"}
)


class _SilentLogger:
    def debug(self, msg: str, **fields: Any) -> None:
        return None

    def info(self, msg: str, **fields: Any) -> None:
        return None

    def warning(self, msg: str, **fields: Any) -> None:
        return None

    def error(self, msg: str, **fields: Any) -> None:
        return None


class ExecProfileConfig(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Named execution profile mapping to a policy entry and default parameter dict."""

    policy: str
    params: dict[str, Any] = msgspec.field(default_factory=dict)


class ExecConfig(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Execution engine configuration (maps to ``StrategyRevConfig.execution``, doc §6.2)."""

    default_profile: str | None = None
    profiles: dict[str, ExecProfileConfig] = msgspec.field(default_factory=dict)
    on_restart: Literal["cancel", "resume"] = "cancel"
    max_active_parents: int = 20
    max_child_orders_per_parent: int = 20
    max_replaces_per_parent: int = 10
    min_reprice_interval_s: float = 1.0
    max_quote_age_ms: int = 5_000
    max_consecutive_rejects: int = 2
    max_concurrent_children: int = 1
    unknown_poll_interval_s: float = 2.0
    unknown_not_sent_grace_s: float = 10.0


def parse_exec_config(raw: Mapping[str, Any] | None) -> ExecConfig:
    """Strictly validate a raw ``execution`` config dict into ``ExecConfig``."""
    if not raw:
        return ExecConfig()
    try:
        cfg = msgspec.convert(raw, type=ExecConfig, strict=True)
    except msgspec.ValidationError as exc:
        raise ExecValidationError(f"invalid execution config: {exc}") from None
    if cfg.max_active_parents < 1:
        raise ExecValidationError("execution.max_active_parents must be >= 1")
    if cfg.max_child_orders_per_parent < 1:
        raise ExecValidationError("execution.max_child_orders_per_parent must be >= 1")
    if cfg.max_replaces_per_parent < 0:
        raise ExecValidationError("execution.max_replaces_per_parent must be >= 0")
    if cfg.min_reprice_interval_s < 1.0:
        raise ExecValidationError("execution.min_reprice_interval_s must be >= 1.0")
    if cfg.max_quote_age_ms < 0:
        raise ExecValidationError("execution.max_quote_age_ms must be >= 0")
    if cfg.max_consecutive_rejects < 1:
        raise ExecValidationError("execution.max_consecutive_rejects must be >= 1")
    if cfg.max_concurrent_children < 1:
        raise ExecValidationError("execution.max_concurrent_children must be >= 1")
    if cfg.unknown_poll_interval_s <= 0:
        raise ExecValidationError("execution.unknown_poll_interval_s must be > 0")
    if cfg.unknown_not_sent_grace_s < 0:
        raise ExecValidationError("execution.unknown_not_sent_grace_s must be >= 0")
    return cfg


def child_open_qty(child: ChildOrderView) -> int:
    """Compute in-flight open quantity for a child order, accounting for ``unproven_qty`` (I1 & I2)."""
    rem = max(0, child.qty - child.filled_qty)
    if not child.is_terminal or child.state in OPEN_ORDER_STATES:
        return rem
    if child.unproven_qty > 0:
        return min(child.unproven_qty, rem)
    return 0


def child_is_settled(child: ChildOrderView) -> bool:
    """Return ``True`` iff child reached a terminal state AND ``unproven_qty == 0`` (I2)."""
    return child.is_terminal and child.state not in OPEN_ORDER_STATES and child.unproven_qty == 0


def _is_risk_or_not_live_code(code: str | None) -> bool:
    if not code:
        return False
    return code.startswith(_RISK_PAUSE_PREFIXES) or code in _NOT_LIVE_CODES


@dataclass(slots=True)
class _QuoteEntry:
    quote: QuoteView
    recv_us: int


@dataclass(slots=True)
class _ParentRecord:
    parent_id: str
    account: str
    symbol: str
    side: Side
    qty: int
    limit_price_e4: int | None
    policy_entry: str
    policy: ExecPolicy
    params: Any
    rules: InstrumentRules
    instrument: InstrumentView
    tag: str | None
    trading_day: str
    created_us: int
    updated_us: int
    last_tick_us: int
    ttl_budget_ms: int | None
    state: ParentState = "PENDING"
    reason: str | None = None
    ref_price_e4: int | None = None
    active_elapsed_ms: int = 0
    active_rem_us: int = 0
    child_seq: int = 0
    replaces_used: int = 0
    consecutive_rejects: int = 0
    last_child_placed_us: int | None = None
    last_reprice_us: int | None = None
    had_engine_cancel_since_place: bool = False
    awaiting_close: bool = False
    pending_terminal: tuple[ParentState, str] | None = None
    needs_cancel_all: bool = False
    in_broker_call: int = 0
    next_unknown_poll_us: int | None = None

    policy_state: dict[str, Any] = field(default_factory=dict)
    children: dict[str, ChildOrderView] = field(default_factory=dict)
    child_order: list[str] = field(default_factory=list)
    filled_by_cid: dict[str, int] = field(default_factory=dict)
    filled_amount_by_cid: dict[str, int] = field(default_factory=dict)
    engine_cancel_cids: set[str] = field(default_factory=set)
    deferred_cancel_cids: set[str] = field(default_factory=set)
    unknown_cids: set[str] = field(default_factory=set)
    unknown_since_us: dict[str, int] = field(default_factory=dict)
    unknown_seq_epoch: dict[str, str | None] = field(default_factory=dict)
    settled_cids: set[str] = field(default_factory=set)
    timers_us: dict[str, int] = field(default_factory=dict)
    deferred_order_events: list[OrderView] = field(default_factory=list)

    @property
    def is_terminal(self) -> bool:
        return self.state in ("DONE", "CANCELLED", "EXPIRED", "FAILED")

    @property
    def filled_qty(self) -> int:
        return sum(self.filled_by_cid.values())

    @property
    def filled_amount_e4(self) -> int:
        return sum(self.filled_amount_by_cid.values())

    @property
    def open_child_qty(self) -> int:
        return sum(child_open_qty(self.children[cid]) for cid in self.child_order)

    def unsettled_children(self) -> list[ChildOrderView]:
        return [self.children[cid] for cid in self.child_order if not child_is_settled(self.children[cid])]

    def remaining_qty(self) -> int:
        return max(0, self.qty - self.filled_qty - self.open_child_qty)

    def to_view(self) -> ParentOrderView:
        return ParentOrderView(
            parent_id=self.parent_id,
            account=self.account,
            symbol=self.symbol,
            side=self.side,
            qty=self.qty,
            filled_qty=self.filled_qty,
            filled_amount_e4=self.filled_amount_e4,
            open_child_qty=self.open_child_qty,
            state=self.state,
            policy=self.policy_entry,
            limit_price_e4=self.limit_price_e4,
            reason=self.reason,
            children=tuple(self.children[cid] for cid in self.child_order),
            created_us=self.created_us,
            updated_us=self.updated_us,
            ttl_budget_ms=self.ttl_budget_ms,
            active_elapsed_ms=self.active_elapsed_ms,
            replaces_used=self.replaces_used,
        )


class _EnginePolicyContext:
    """Controlled ``PolicyContext`` bound to one parent order (enforces I1–I9)."""

    def __init__(self, mgr: ExecutionManager, rec: _ParentRecord) -> None:
        self._mgr = mgr
        self._rec = rec
        self._parent_snap: ParentOrderView = rec.to_view()

    def refresh(self) -> None:
        self._parent_snap = self._rec.to_view()

    @property
    def parent(self) -> ParentOrderView:
        return self._parent_snap

    @property
    def params(self) -> Any:
        return self._rec.params

    @property
    def state(self) -> dict[str, Any]:
        return self._rec.policy_state

    @property
    def log(self) -> StrategyLogger:
        return self._mgr._log

    def now_us(self) -> int:
        return self._mgr._now_us()

    def market_phase(self) -> MarketPhase:
        return self._mgr._market_phase()

    def quote(self) -> QuoteView | None:
        return self._mgr._fresh_quote(self._rec.symbol)

    def instrument(self) -> InstrumentView:
        return self._rec.instrument

    def remaining_qty(self) -> int:
        return self._rec.remaining_qty()

    async def place_child(self, price_e4: int, qty: int | None = None) -> OrderRef | None:
        ref = await self._mgr._place_child_for_parent(self._rec, price_e4, qty)
        self.refresh()
        return ref

    async def cancel_child(self, ref: OrderRef) -> None:
        await self._mgr._cancel_child_for_parent(self._rec, ref)
        self.refresh()

    async def cancel_all_children(self) -> None:
        await self._mgr._cancel_all_for_parent(self._rec)
        self.refresh()

    def set_timer(self, name: str, delay_s: float) -> None:
        if self._rec.is_terminal or self._rec.state != "WORKING":
            if self._rec.state != "PENDING":
                return
        delay_us = max(0, int(round(delay_s * 1_000_000)))
        self._rec.timers_us[name] = delay_us

    def clear_timer(self, name: str) -> None:
        self._rec.timers_us.pop(name, None)

    def finish(self, state: FinishState, reason: str) -> None:
        self._mgr._request_policy_finish(self._rec, state, reason)
        self.refresh()


OnParentCallback = Callable[[ParentOrderView], Awaitable[None] | None]
QueryOrdersByCidsFn = Callable[[list[str]], Awaitable[list[OrderView]]]


class ExecutionManager:
    """Host-managed parent-order FSM and I1–I9 invariant guard (``ExecEngine``)."""

    def __init__(
        self,
        *,
        broker: BrokerAdapter,
        config: ExecConfig | Mapping[str, Any] | None = None,
        journal: ExecJournalProtocol | None = None,
        now_us_fn: Callable[[], int] | None = None,
        market_phase_fn: Callable[[], MarketPhase] | None = None,
        trading_day_fn: Callable[[], str] | None = None,
        log: StrategyLogger | None = None,
        on_parent_cb: OnParentCallback | None = None,
        policy_registry: Mapping[str, type[ExecPolicy]] | None = None,
        symbol_class_overrides: Mapping[str, InstrumentClass] | None = None,
        query_orders_by_cids_fn: QueryOrdersByCidsFn | None = None,
        seq_epoch_fn: Callable[[], str | None] | None = None,
    ) -> None:
        self._broker = broker
        self._config: ExecConfig = (
            config if isinstance(config, ExecConfig) else parse_exec_config(config)
        )
        self._journal: ExecJournalProtocol = journal if journal is not None else MemoryExecJournal()
        self._now_us_fn = now_us_fn or (lambda: int(time.time() * 1_000_000))
        self._market_phase_fn = market_phase_fn or (lambda: "CONTINUOUS")
        self._trading_day_fn = trading_day_fn
        self._log: StrategyLogger = log if log is not None else _SilentLogger()
        self._on_parent_cb = on_parent_cb
        self._query_orders_by_cids_fn = query_orders_by_cids_fn
        self._seq_epoch_fn = seq_epoch_fn
        self._symbol_overrides = dict(symbol_class_overrides) if symbol_class_overrides else None

        self._policies: dict[str, type[ExecPolicy]] = dict(BUILTIN_POLICIES)
        if policy_registry:
            self._policies.update(policy_registry)

        self._parents: dict[str, _ParentRecord] = {}
        self._cid_to_parent: dict[str, str] = {}
        self._quotes: dict[str, _QuoteEntry] = {}

    # ------------------------------------------------------------------ public API

    @property
    def config(self) -> ExecConfig:
        return self._config

    @property
    def journal(self) -> ExecJournalProtocol:
        return self._journal

    def register_policy(self, entry: str, cls: type[ExecPolicy]) -> None:
        """Register an additional ``ExecPolicy`` class under ``entry``."""
        if not isinstance(cls, type) or not issubclass(cls, ExecPolicy) or inspect.isabstract(cls):
            raise ExecValidationError(f"policy {entry!r} must be a concrete ExecPolicy subclass")
        self._policies[entry] = cls

    def has_active_parents(self) -> bool:
        return any(not p.is_terminal for p in self._parents.values())

    def parents(self, *, active_only: bool = True) -> tuple[ParentOrderView, ...]:
        return tuple(
            p.to_view()
            for p in self._parents.values()
            if (not active_only) or (not p.is_terminal)
        )

    def get_parent(self, parent_id: str) -> ParentOrderView | None:
        rec = self._parents.get(parent_id)
        return rec.to_view() if rec is not None else None

    async def execute(self, req: ExecRequest) -> ParentRef:
        """Validate, journal (I6), pre-check (I8/I9), and launch a new parent execution order."""
        # Idempotency by caller-provided parent_id (§5.1)
        if req.parent_id is not None and req.parent_id in self._parents:
            existing = self._parents[req.parent_id]
            return ParentRef(parent_id=existing.parent_id, account=existing.account)

        # Enforce max_active_parents (I4)
        active_count = sum(1 for p in self._parents.values() if not p.is_terminal)
        if active_count >= self._config.max_active_parents:
            raise ExecLimitError(f"max_active_parents ({self._config.max_active_parents}) reached")

        # Resolve policy entry & strictly validate Params
        policy_entry, policy_cls, validated_params = self._resolve_policy_and_params(req)

        # Validate symbol & quantity per InstrumentClass (I9)
        rules = instrument_rules(req.symbol, overrides=self._symbol_overrides)
        validate_request_qty(rules, req.side, req.qty)

        if req.limit_price_e4 is not None and req.limit_price_e4 <= 0:
            raise ExecValidationError(f"limit_price_e4 must be positive, got {req.limit_price_e4}")
        if req.ttl_s is not None and req.ttl_s <= 0:
            raise ExecValidationError(f"ttl_s must be positive or None, got {req.ttl_s}")

        # Readiness & liveness check (I7)
        if not self._broker.live or not self._broker.account_ready(req.account):
            raise NotLive(f"broker or account {req.account!r} is not live/ready")

        now_us = self._now_us()
        phase = self._market_phase()
        if phase == "CLOSED":
            raise ExecValidationError("market is CLOSED")

        # Fetch instrument detail and check suspension (I3)
        raw_inst = await self._broker.instrument(req.symbol)
        inst = normalize_instrument(raw_inst, rules)
        if inst.suspended:
            raise ExecValidationError(f"instrument {req.symbol} is suspended")

        # Soft allocation & mixed-order pre-check (I8, doc §3.1 & §7.3)
        await self._soft_precheck(req)

        parent_id = req.parent_id if req.parent_id else secrets.token_hex(8)
        tday = self._trading_day(now_us)
        ttl_budget_ms = req.ttl_s * 1_000 if req.ttl_s is not None else None
        ref_px = self._initial_ref_price(req.symbol, req.side)

        rec = _ParentRecord(
            parent_id=parent_id,
            account=req.account,
            symbol=req.symbol,
            side=req.side,
            qty=req.qty,
            limit_price_e4=req.limit_price_e4,
            policy_entry=policy_entry,
            policy=policy_cls(),
            params=validated_params,
            rules=rules,
            instrument=inst,
            tag=req.tag,
            trading_day=tday,
            created_us=now_us,
            updated_us=now_us,
            last_tick_us=now_us,
            ttl_budget_ms=ttl_budget_ms,
            ref_price_e4=ref_px,
        )

        # Persist PARENT_NEW before any broker action (I6)
        self._journal.append_sync(
            {
                "ev": "PARENT_NEW",
                "parent_id": parent_id,
                "account": req.account,
                "symbol": req.symbol,
                "side": req.side,
                "qty": req.qty,
                "limit_price_e4": req.limit_price_e4,
                "policy": policy_entry,
                "params": msgspec.to_builtins(validated_params),
                "ref_price_e4": ref_px,
                "ttl_budget_ms": ttl_budget_ms,
                "trading_day": tday,
                "on_restart": self._config.on_restart,
                "tag": req.tag,
                "ts_us": now_us,
            }
        )
        self._parents[parent_id] = rec

        # If submitted inside 14:57-15:00 close no-cancel window with no open child, expire immediately (§4.2.3)
        if is_close_no_cancel_window(now_us, phase):
            await self._transition(rec, "EXPIRED", "market_close_no_cancel")
            return ParentRef(parent_id=parent_id, account=req.account)

        # Enter policy.on_start()
        await self._run_policy_callback(rec, "on_start", lambda pc: rec.policy.on_start(pc))

        # Transition PENDING -> WORKING if policy did not already finish/suspend/cancel
        if rec.state == "PENDING":
            await self._transition(rec, "WORKING", None)

        return ParentRef(parent_id=parent_id, account=req.account)

    async def cancel_parent(self, ref: ParentRef, reason: str = "strategy") -> None:
        """Cancel an active parent order and wait for all in-flight children to reach terminal + unproven_qty==0."""
        rec = self._parents.get(ref.parent_id)
        if rec is None or rec.is_terminal:
            return
        rec.timers_us.clear()
        rec.pending_terminal = ("CANCELLED", reason)

        if not rec.unsettled_children():
            final_state: ParentState = "DONE" if rec.filled_qty >= rec.qty else "CANCELLED"
            final_reason = "filled" if final_state == "DONE" else reason
            await self._transition(rec, final_state, final_reason)
            return

        if rec.state != "CANCELLING":
            await self._transition(rec, "CANCELLING", reason)
        await self._run_policy_callback(rec, "on_cancel", lambda pc: rec.policy.on_cancel(pc))
        # Ensure engine always cancels any remaining open children even if policy.on_cancel was a no-op
        if not rec.is_terminal and rec.unsettled_children():
            await self._cancel_all_for_parent(rec)

    async def resume_parent(self, ref: ParentRef) -> None:
        """Explicitly resume a ``SUSPENDED`` parent order if safe (not closed, TTL remaining, no unproven/unknown)."""
        rec = self._parents.get(ref.parent_id)
        if rec is None or rec.state != "SUSPENDED":
            return
        now_us = self._now_us()
        phase = self._market_phase()
        if phase == "CLOSED" or is_close_no_cancel_window(now_us, phase):
            await self._handle_close_expiry(rec, now_us, phase)
            return
        if rec.ttl_budget_ms is not None and rec.active_elapsed_ms >= rec.ttl_budget_ms:
            await self._expire_parent(rec, "ttl_exhausted")
            return
        if rec.unknown_cids or any(c.state == "UNKNOWN" or c.unproven_qty > 0 for c in rec.children.values()):
            self._log.warning("cannot resume parent with unknown/unproven children", parent_id=rec.parent_id)
            return
        if rec.filled_qty >= rec.qty and not rec.unsettled_children():
            await self._transition(rec, "DONE", "filled")
            return

        await self._transition(rec, "WORKING", "resumed")
        await self._run_policy_callback(rec, "on_resume", lambda pc: rec.policy.on_resume(pc))

    async def on_quote(self, quote: QuoteView) -> None:
        """Ingest a fresh L1 quote, advance time/phase checks, and notify active parents on ``quote.symbol``."""
        now_us = self._now_us()
        self._quotes[quote.symbol] = _QuoteEntry(quote=quote, recv_us=now_us)
        await self.tick()

        for rec in list(self._parents.values()):
            if rec.symbol != quote.symbol or rec.state != "WORKING":
                continue
            if rec.awaiting_close:
                continue

            async def _call_quote(pc: _EnginePolicyContext, r: _ParentRecord = rec, q: QuoteView = quote) -> None:
                await r.policy.on_quote(pc, q)

            await self._run_policy_callback(rec, "on_quote", _call_quote)

    async def on_order(self, order: OrderView) -> None:
        """Ingest a broker child order update (idempotent fill aggregation, I1/I2/I9 & external cancel checks)."""
        parent_id = self._cid_to_parent.get(order.cid)
        if parent_id is None:
            return
        rec = self._parents.get(parent_id)
        if rec is None:
            return

        # Re-entrancy guard: if broker invoked on_order_cb synchronously INSIDE broker.place/cancel,
        # immediately fold the state/fills so open_child_qty is accurate and defer policy/FSM transitions
        # until the outer broker call finishes.
        if rec.in_broker_call > 0:
            self._apply_order_snapshot(rec, order)
            rec.deferred_order_events.append(order)
            return

        await self._process_order_update(rec, order)

    async def on_resync(self, account: str, reason: str = "resync") -> None:
        """Suspend active parents on disconnect/resync so no timers fire until reconciled (doc §5.2)."""
        for rec in list(self._parents.values()):
            if rec.is_terminal or rec.account != account:
                continue
            if rec.state in ("PENDING", "WORKING"):
                rec.timers_us.clear()
                await self._transition(rec, "SUSPENDED", f"resync:{reason}")

    def _advance_parent_clock(self, rec: _ParentRecord, now_us: int, phase: MarketPhase) -> int:
        """Advance per-parent clock to ``now_us``; returns continuous-auction ``delta_us`` (0 outside CONTINUOUS)."""
        delta_us = max(0, now_us - rec.last_tick_us)
        rec.last_tick_us = now_us
        if phase != "CONTINUOUS" or delta_us <= 0:
            return 0
        total_us = rec.active_rem_us + delta_us
        add_ms, rem_us = divmod(total_us, 1_000)
        rec.active_elapsed_ms += add_ms
        rec.active_rem_us = rem_us
        rec.updated_us = now_us
        return delta_us

    async def tick(self) -> None:
        """Advance continuous-auction TTL budgets, policy timers, close-auction checks, deferred cancels & polls."""
        now_us = self._now_us()
        phase = self._market_phase()

        for rec in list(self._parents.values()):
            if rec.is_terminal:
                continue

            # 1. Poll UNKNOWN child orders every unknown_poll_interval_s regardless of phase (§4.2.4)
            if rec.unknown_cids and rec.next_unknown_poll_us is not None and now_us >= rec.next_unknown_poll_us:
                await self._poll_unknown_children(rec, now_us)
                if rec.is_terminal:
                    continue

            # 2. Market close (15:00 CLOSED) or closing no-cancel auction (14:57-15:00 NO_CANCEL) (§4.2.3)
            if phase == "CLOSED" or is_close_no_cancel_window(now_us, phase):
                rec.last_tick_us = now_us
                await self._handle_close_expiry(rec, now_us, phase)
                continue

            # 3. Flush deferred cancels once we leave morning NO_CANCEL / CALL_AUCTION and enter CONTINUOUS
            if phase == "CONTINUOUS" and rec.deferred_cancel_cids:
                await self._flush_deferred_cancels(rec)
                if rec.is_terminal:
                    continue

            # 4. Continuous-auction budget & timers: ONLY advance when phase == "CONTINUOUS" (§4.2.2)
            delta_us = self._advance_parent_clock(rec, now_us, phase)
            if delta_us <= 0:
                continue

            # Check TTL budget exhaustion
            if rec.ttl_budget_ms is not None and rec.active_elapsed_ms >= rec.ttl_budget_ms:
                await self._expire_parent(rec, "ttl_exhausted")
                continue

            # Advance policy timers ONLY while WORKING
            if rec.state != "WORKING" or not rec.timers_us:
                continue

            due: list[str] = []
            for tname in list(rec.timers_us.keys()):
                rec.timers_us[tname] -= delta_us
                if rec.timers_us[tname] <= 0:
                    due.append(tname)
            for tname in sorted(due):
                rec.timers_us.pop(tname, None)
            for tname in sorted(due):
                if rec.state != "WORKING":
                    break

                async def _call_timer(pc: _EnginePolicyContext, r: _ParentRecord = rec, n: str = tname) -> None:
                    await r.policy.on_timer(pc, n)

                await self._run_policy_callback(rec, f"on_timer:{tname}", _call_timer)

    # ------------------------------------------------------------------ internals: order & policy execution

    def _now_us(self) -> int:
        return self._now_us_fn()

    def _market_phase(self) -> MarketPhase:
        return self._market_phase_fn()

    def _trading_day(self, now_us: int) -> str:
        if self._trading_day_fn is not None:
            d = self._trading_day_fn()
            if d:
                return d
        return trading_day_from_us(now_us)

    def _fresh_quote(self, symbol: str) -> QuoteView | None:
        entry = self._quotes.get(symbol)
        if entry is None:
            return None
        q = entry.quote
        now_us = self._now_us()
        max_age_us = self._config.max_quote_age_ms * 1_000
        ref_ts = q.ts_us if q.ts_us > 0 else entry.recv_us
        if now_us - ref_ts > max_age_us:
            return None
        return q

    def _initial_ref_price(self, symbol: str, side: Side) -> int | None:
        q = self._fresh_quote(symbol)
        if q is None:
            return None
        passive = q.bid1_e4 if side == "BUY" else q.ask1_e4
        if passive is not None and passive > 0:
            return passive
        if q.last_price_e4 > 0:
            return q.last_price_e4
        return None

    def _resolve_policy_and_params(self, req: ExecRequest) -> tuple[str, type[ExecPolicy], Any]:
        policy_entry: str | None = None
        merged_params: dict[str, Any] = {}

        if req.profile is not None:
            prof = self._config.profiles.get(req.profile)
            if prof is None:
                raise ExecValidationError(f"unknown execution profile: {req.profile!r}")
            policy_entry = prof.policy
            merged_params.update(prof.params)

        if req.policy is not None:
            policy_entry = req.policy
        elif policy_entry is None:
            if self._config.default_profile is not None:
                prof = self._config.profiles.get(self._config.default_profile)
                if prof is None:
                    raise ExecValidationError(f"unknown default_profile: {self._config.default_profile!r}")
                policy_entry = prof.policy
                merged_params.update(prof.params)
            elif req.limit_price_e4 is not None:
                policy_entry = "builtin:limit"
            else:
                raise ExecValidationError("no execution policy, profile, or default_profile specified")

        if req.params:
            merged_params.update(req.params)

        policy_cls = self._policies.get(policy_entry)
        if policy_cls is None:
            raise ExecValidationError(f"unknown execution policy: {policy_entry!r}")

        try:
            validated = msgspec.convert(merged_params, type=policy_cls.Params, strict=True)
        except msgspec.ValidationError as exc:
            raise ExecValidationError(f"invalid params for policy {policy_entry!r}: {exc}") from None
        return policy_entry, policy_cls, validated

    async def _soft_precheck(self, req: ExecRequest) -> None:
        # Warn if mixed with direct broker orders on same (account, symbol) (doc §3.1, §7.3)
        try:
            open_ords = await self._broker.open_orders(req.account)
            if any(o.symbol == req.symbol and not o.cid.startswith("ex:") for o in open_ords):
                self._log.warning(
                    "direct broker order coexists with execution parent on same account/symbol",
                    account=req.account,
                    symbol=req.symbol,
                )
        except Exception:
            pass

        if req.side == "SELL":
            positions = await self._broker.positions(req.account)
            pos = next((p for p in positions if p.symbol == req.symbol), None)
            free_sell = pos.free_sellable_qty if pos is not None else 0
            # Subtract remaining unplaced qty of other active SELL parents on same (account, symbol)
            committed_other = sum(
                p.remaining_qty()
                for p in self._parents.values()
                if not p.is_terminal and p.account == req.account and p.symbol == req.symbol and p.side == "SELL"
            )
            if free_sell - committed_other < req.qty:
                raise OrderRejected(
                    "E_ALLOC_QTY",
                    f"insufficient free_sellable_qty ({free_sell - committed_other} < {req.qty})",
                )
            return

        # BUY cash pre-check when asset is ready and an estimated price is available
        asset = await self._broker.asset(req.account)
        if not asset.ready:
            return
        est_px = req.limit_price_e4
        if est_px is None:
            q = self._fresh_quote(req.symbol)
            if q is not None:
                est_px = (q.ask1_e4 if (q.ask1_e4 is not None and q.ask1_e4 > 0) else q.last_price_e4) or None
        if est_px is not None and est_px > 0:
            if asset.free_cash_e4 < est_px * req.qty:
                raise OrderRejected(
                    "E_ALLOC_CASH",
                    f"insufficient free_cash_e4 ({asset.free_cash_e4} < {est_px * req.qty})",
                )

    async def _run_policy_callback(
        self,
        rec: _ParentRecord,
        hook_name: str,
        fn: Callable[[_EnginePolicyContext], Awaitable[None]],
    ) -> None:
        pc = _EnginePolicyContext(self, rec)
        try:
            await fn(pc)
        except Exception as exc:
            self._log.error(
                "execution policy callback failed",
                parent_id=rec.parent_id,
                hook=hook_name,
                error=f"{type(exc).__name__}: {exc}",
                tb=traceback.format_exc(),
            )
            rec.timers_us.clear()
            rec.pending_terminal = ("FAILED", f"policy_error:{type(exc).__name__}")
            rec.needs_cancel_all = True

        # Honor deferred cancel-all requested by synchronous pc.finish() or policy exception
        if rec.needs_cancel_all and not rec.is_terminal:
            rec.needs_cancel_all = False
            if not rec.unsettled_children():
                if rec.pending_terminal is not None:
                    st, rsn = rec.pending_terminal
                    if rec.filled_qty >= rec.qty:
                        await self._transition(rec, "DONE", "filled")
                    else:
                        await self._transition(rec, st, rsn)
            else:
                reason = rec.pending_terminal[1] if rec.pending_terminal else "finish"
                if rec.state != "CANCELLING":
                    await self._transition(rec, "CANCELLING", reason)
                await self._cancel_all_for_parent(rec)
                # Re-check in case synchronous broker cancel settled all children immediately
                if not rec.is_terminal and not rec.unsettled_children() and rec.pending_terminal is not None:
                    st, rsn = rec.pending_terminal
                    if rec.filled_qty >= rec.qty:
                        await self._transition(rec, "DONE", "filled")
                    else:
                        await self._transition(rec, st, rsn)

        self._write_checkpoint(rec)

    def _request_policy_finish(self, rec: _ParentRecord, state: FinishState, reason: str) -> None:
        if rec.is_terminal:
            return
        rec.timers_us.clear()
        if state == "DONE" and rec.filled_qty >= rec.qty and not rec.unsettled_children():
            rec.pending_terminal = ("DONE", reason)
            rec.needs_cancel_all = True
            return
        rec.pending_terminal = (state, reason)
        rec.needs_cancel_all = True

    async def _place_child_for_parent(
        self,
        rec: _ParentRecord,
        raw_price_e4: int,
        requested_qty: int | None,
    ) -> OrderRef | None:
        if rec.is_terminal or rec.state not in ("PENDING", "WORKING"):
            return None

        now_us = self._now_us()
        phase = self._market_phase()
        # Never place inside 14:57-15:00 close auction or CLOSED (§4.2.3)
        if phase == "CLOSED" or is_close_no_cancel_window(now_us, phase) or rec.awaiting_close:
            return None
        # Never place while deferred morning NO_CANCEL cancels are pending
        if rec.deferred_cancel_cids:
            return None

        # I2 & I5: forbid placing while any cancel/unknown/unproven child is in flight or concurrency cap reached
        unsettled = rec.unsettled_children()
        if any(c.state in ("CANCEL_PENDING", "UNKNOWN") or c.unproven_qty > 0 for c in unsettled):
            self._log.warning("place_child blocked by I2 (cancel/unknown/unproven in flight)", parent_id=rec.parent_id)
            return None
        if len(unsettled) >= self._config.max_concurrent_children:
            self._log.warning("place_child blocked by I5 (max_concurrent_children)", parent_id=rec.parent_id)
            return None

        # I1 & I9: compute remaining qty & align per InstrumentClass (sell-only odd lot)
        rem_qty = rec.remaining_qty()
        if rem_qty <= 0:
            return None
        aligned_qty, qty_reason = align_child_qty(rec.rules, rec.side, requested_qty, rem_qty)
        if aligned_qty <= 0:
            if qty_reason == "below_min_buy_qty" and not unsettled:
                await self._transition(rec, "EXPIRED", "below_min_buy_qty")
            else:
                self._log.warning(
                    "place_child qty rejected by I9",
                    parent_id=rec.parent_id,
                    reason=qty_reason,
                    rem_qty=rem_qty,
                )
            return None
        # Hard I1 assertion: filled + open + new <= parent.qty
        assert rec.filled_qty + rec.open_child_qty + aligned_qty <= rec.qty

        # I4: max_child_orders_per_parent & max_replaces_per_parent & min_reprice_interval_s
        if rec.child_seq >= self._config.max_child_orders_per_parent:
            await self._expire_parent(rec, "max_children_reached")
            return None

        is_replace = rec.had_engine_cancel_since_place
        if is_replace:
            if rec.replaces_used + 1 > self._config.max_replaces_per_parent:
                await self._expire_parent(rec, "max_replaces_reached")
                return None
            engine_min_us = int(max(1.0, self._config.min_reprice_interval_s) * 1_000_000)
            if rec.last_child_placed_us is not None and (now_us - rec.last_child_placed_us) < engine_min_us:
                self._log.warning("place_child throttled by min_reprice_interval_s", parent_id=rec.parent_id)
                return None
            pol_min_s = getattr(rec.params, "min_reprice_interval_s", None)
            if (
                rec.last_reprice_us is not None
                and isinstance(pol_min_s, (int, float))
                and pol_min_s > 0
                and (now_us - rec.last_reprice_us) < int(float(pol_min_s) * 1_000_000)
            ):
                self._log.warning("place_child throttled by policy min_reprice_interval_s", parent_id=rec.parent_id)
                return None

        # I3: clamp & round price (suspended, protection limit, slippage cap, limits, tick)
        pol_slip_bp = getattr(rec.params, "max_slippage_bp", None)
        max_slip_bp = int(pol_slip_bp) if isinstance(pol_slip_bp, int) else None
        clamped_px, px_err = clamp_and_round_price(
            rec.side,
            raw_price_e4,
            instrument=rec.instrument,
            rules=rec.rules,
            limit_price_e4=rec.limit_price_e4,
            ref_price_e4=rec.ref_price_e4,
            max_slippage_bp=max_slip_bp,
        )
        if clamped_px is None:
            self._log.warning(
                "place_child rejected by I3 price guard",
                parent_id=rec.parent_id,
                raw_price_e4=raw_price_e4,
                reason=px_err,
            )
            if px_err == "instrument_suspended":
                await self._transition(rec, "SUSPENDED", "instrument_suspended")
            return None

        # Lock ref_price_e4 on first placed child if not already set from initial quote
        if rec.ref_price_e4 is None:
            rec.ref_price_e4 = clamped_px

        # I7: live check
        if not self._broker.live:
            await self._transition(rec, "SUSPENDED", "not_live")
            return None

        # Allocate deterministic CID & journal CHILD BEFORE broker.place (I6)
        seq = rec.child_seq + 1
        cid = f"ex:{rec.parent_id}:{seq:03d}"
        rec.child_seq = seq
        if is_replace:
            rec.replaces_used += 1
            rec.last_reprice_us = now_us
            rec.had_engine_cancel_since_place = False
        rec.last_child_placed_us = now_us
        rec.updated_us = now_us

        child_stub = ChildOrderView(
            order_uid=0,
            account=rec.account,
            cid=cid,
            symbol=rec.symbol,
            side=rec.side,
            qty=aligned_qty,
            price_e4=clamped_px,
            state="SUBMITTING",
            created_us=now_us,
            updated_us=now_us,
            parent_id=rec.parent_id,
            seq=seq,
        )
        rec.children[cid] = child_stub
        rec.child_order.append(cid)
        self._cid_to_parent[cid] = rec.parent_id

        self._journal.append_sync(
            {
                "ev": "CHILD",
                "parent_id": rec.parent_id,
                "cid": cid,
                "seq": seq,
                "qty": aligned_qty,
                "price_e4": clamped_px,
                "ts_us": now_us,
            }
        )

        rec.in_broker_call += 1
        try:
            ref = await self._broker.place(
                rec.account,
                rec.symbol,
                rec.side,
                aligned_qty,
                clamped_px,
                cid=cid,
            )
        except OrderOutcomeUnknown as exc:
            # §4.2.4: keep full qty in-flight as UNKNOWN, suspend immediately, NEVER auto-resubmit!
            err_us = self._now_us()
            rec.children[cid] = ChildOrderView(
                order_uid=0,
                account=rec.account,
                cid=cid,
                symbol=rec.symbol,
                side=rec.side,
                qty=aligned_qty,
                price_e4=clamped_px,
                state="UNKNOWN",
                reject_code=exc.code,
                created_us=now_us,
                updated_us=err_us,
                parent_id=rec.parent_id,
                seq=seq,
            )
            rec.unknown_cids.add(cid)
            rec.unknown_since_us[cid] = err_us
            rec.unknown_seq_epoch[cid] = self._seq_epoch()
            rec.next_unknown_poll_us = err_us + int(self._config.unknown_poll_interval_s * 1_000_000)
            rec.timers_us.clear()
            rec.in_broker_call -= 1
            await self._transition(rec, "SUSPENDED", "unknown_outcome")
            return None
        except NotLive:
            rec.children[cid] = self._rejected_stub(child_stub, "E_NOT_LIVE")
            rec.settled_cids.add(cid)
            rec.timers_us.clear()
            rec.in_broker_call -= 1
            await self._transition(rec, "SUSPENDED", "not_live")
            return None
        except RiskPausedError as exc:
            rec.children[cid] = self._rejected_stub(child_stub, exc.code or "E_RISK_PAUSED")
            rec.settled_cids.add(cid)
            rec.timers_us.clear()
            rec.in_broker_call -= 1
            await self._transition(rec, "SUSPENDED", exc.code or "risk_paused")
            return None
        except OrderRejected as exc:
            rec.children[cid] = self._rejected_stub(child_stub, exc.code or "E_REJECTED")
            rec.settled_cids.add(cid)
            rec.in_broker_call -= 1
            if _is_risk_or_not_live_code(exc.code):
                rec.timers_us.clear()
                await self._transition(rec, "SUSPENDED", exc.code)
                return None
            rec.consecutive_rejects += 1
            if rec.consecutive_rejects >= self._config.max_consecutive_rejects:
                rec.timers_us.clear()
                await self._fail_parent(rec, f"consecutive_rejects:{exc.code}")
            return None
        finally:
            if rec.in_broker_call > 0:
                rec.in_broker_call -= 1

        # Broker accepted synchronously — upgrade stub only if no newer order event already arrived
        cur = rec.children[cid]
        if cur.state == "SUBMITTING":
            rec.children[cid] = ChildOrderView(
                order_uid=ref.order_uid,
                account=cur.account,
                cid=cur.cid,
                symbol=cur.symbol,
                side=cur.side,
                qty=cur.qty,
                price_e4=cur.price_e4,
                state="SUBMITTED",
                filled_qty=cur.filled_qty,
                filled_amount_e4=cur.filled_amount_e4,
                unproven_qty=cur.unproven_qty,
                broker_order_id=cur.broker_order_id,
                created_us=cur.created_us,
                updated_us=self._now_us(),
                parent_id=rec.parent_id,
                seq=cur.seq,
            )
        elif cur.order_uid == 0 and ref.order_uid > 0:
            rec.children[cid] = ChildOrderView(
                order_uid=ref.order_uid,
                account=cur.account,
                cid=cur.cid,
                symbol=cur.symbol,
                side=cur.side,
                qty=cur.qty,
                price_e4=cur.price_e4,
                state=cur.state,
                filled_qty=cur.filled_qty,
                filled_amount_e4=cur.filled_amount_e4,
                unproven_qty=cur.unproven_qty,
                broker_order_id=cur.broker_order_id,
                reject_code=cur.reject_code,
                created_us=cur.created_us,
                updated_us=cur.updated_us,
                parent_id=rec.parent_id,
                seq=cur.seq,
            )
        rec.consecutive_rejects = 0

        await self._drain_deferred_orders(rec)
        return ref

    async def _cancel_child_for_parent(self, rec: _ParentRecord, ref: OrderRef) -> None:
        child = rec.children.get(ref.cid)
        if child is None or child_is_settled(child):
            return

        now_us = self._now_us()
        phase = self._market_phase()
        # §4.2.3: freeze cancel during closing no-cancel auction (14:57-15:00)
        if is_close_no_cancel_window(now_us, phase):
            rec.awaiting_close = True
            return
        # §4.2.3: defer cancel during morning NO_CANCEL / CALL_AUCTION until CONTINUOUS
        if is_morning_no_cancel_window(now_us, phase):
            rec.deferred_cancel_cids.add(child.cid)
            return

        rec.engine_cancel_cids.add(child.cid)
        if not child.is_terminal and child.state != "CANCEL_PENDING":
            rec.children[child.cid] = ChildOrderView(
                order_uid=child.order_uid,
                account=child.account,
                cid=child.cid,
                symbol=child.symbol,
                side=child.side,
                qty=child.qty,
                price_e4=child.price_e4,
                state="CANCEL_PENDING",
                filled_qty=child.filled_qty,
                filled_amount_e4=child.filled_amount_e4,
                unproven_qty=child.unproven_qty,
                broker_order_id=child.broker_order_id,
                created_us=child.created_us,
                updated_us=now_us,
                parent_id=rec.parent_id,
                seq=child.seq,
            )

        rec.in_broker_call += 1
        try:
            await self._broker.cancel(ref)
        except OrderRejected as exc:
            # I2: E_ORDER_TERMINAL means child already finished; wait for terminal on_order to converge!
            if exc.code == "E_ORDER_TERMINAL":
                self._log.debug("cancel hit E_ORDER_TERMINAL; awaiting terminal on_order", cid=ref.cid)
            elif _is_risk_or_not_live_code(exc.code):
                rec.in_broker_call -= 1
                rec.timers_us.clear()
                await self._transition(rec, "SUSPENDED", exc.code)
                return
            else:
                self._log.warning("cancel_child rejected", cid=ref.cid, code=exc.code, detail=exc.msg)
        except NotLive:
            rec.in_broker_call -= 1
            rec.timers_us.clear()
            await self._transition(rec, "SUSPENDED", "not_live")
            return
        except RiskPausedError as exc:
            rec.in_broker_call -= 1
            rec.timers_us.clear()
            await self._transition(rec, "SUSPENDED", exc.code or "risk_paused")
            return
        finally:
            if rec.in_broker_call > 0:
                rec.in_broker_call -= 1

        await self._drain_deferred_orders(rec)

    async def _cancel_all_for_parent(self, rec: _ParentRecord) -> None:
        for child in list(rec.unsettled_children()):
            if child.is_terminal:
                continue  # terminal with unproven_qty > 0: cannot cancel again, wait for settlement
            if child.order_uid <= 0 and child.state in ("SUBMITTING", "UNKNOWN"):
                continue
            await self._cancel_child_for_parent(rec, child.ref)

    async def _flush_deferred_cancels(self, rec: _ParentRecord) -> None:
        pending = list(rec.deferred_cancel_cids)
        rec.deferred_cancel_cids.clear()
        for cid in pending:
            child = rec.children.get(cid)
            if child is not None and not child.is_terminal and child.order_uid > 0:
                await self._cancel_child_for_parent(rec, child.ref)

    def _apply_order_snapshot(self, rec: _ParentRecord, order: OrderView) -> ChildOrderView | None:
        """Fold incoming ``OrderView`` into ``_ParentRecord`` idempotently; returns updated view or None if stale."""
        prev = rec.children.get(order.cid)
        if prev is None:
            return None
        # Ignore duplicate/stale updates once a child is already fully settled
        if order.cid in rec.settled_cids:
            return None

        # Idempotent cumulative fill aggregation (§3.3)
        new_filled = max(rec.filled_by_cid.get(order.cid, 0), order.filled_qty)
        new_amt = max(rec.filled_amount_by_cid.get(order.cid, 0), order.filled_amount_e4)
        rec.filled_by_cid[order.cid] = new_filled
        rec.filled_amount_by_cid[order.cid] = new_amt

        updated = ChildOrderView(
            order_uid=order.order_uid if order.order_uid > 0 else prev.order_uid,
            account=order.account,
            cid=order.cid,
            symbol=order.symbol,
            side=order.side,
            qty=order.qty if order.qty > 0 else prev.qty,
            price_e4=order.price_e4 if order.price_e4 > 0 else prev.price_e4,
            state=order.state,
            filled_qty=new_filled,
            filled_amount_e4=new_amt,
            unproven_qty=order.unproven_qty,
            broker_order_id=order.broker_order_id or prev.broker_order_id,
            reject_code=order.reject_code,
            created_us=prev.created_us or order.created_us,
            updated_us=order.updated_us or self._now_us(),
            parent_id=rec.parent_id,
            seq=prev.seq,
        )
        rec.children[order.cid] = updated
        rec.updated_us = self._now_us()
        if order.state != "UNKNOWN":
            rec.unknown_cids.discard(order.cid)
            rec.unknown_since_us.pop(order.cid, None)
            rec.unknown_seq_epoch.pop(order.cid, None)
            if not rec.unknown_cids:
                rec.next_unknown_poll_us = None
        if order.state in ("ACCEPTED", "PARTIALLY_FILLED", "FILLED"):
            rec.consecutive_rejects = 0
        return updated

    async def _drain_deferred_orders(self, rec: _ParentRecord) -> None:
        while rec.deferred_order_events and rec.in_broker_call == 0:
            ev = rec.deferred_order_events.pop(0)
            await self._process_order_update(rec, ev, already_applied=True)

    async def _process_order_update(
        self,
        rec: _ParentRecord,
        order: OrderView,
        *,
        already_applied: bool = False,
    ) -> None:
        if already_applied:
            child = rec.children.get(order.cid)
            if child is None or order.cid in rec.settled_cids:
                return
        else:
            child = self._apply_order_snapshot(rec, order)
            if child is None:
                return

        if rec.is_terminal:
            if child_is_settled(child):
                rec.settled_cids.add(child.cid)
            return

        settled_now = child_is_settled(child)
        if settled_now:
            rec.settled_cids.add(child.cid)
            rec.deferred_cancel_cids.discard(child.cid)
            if child.state == "CANCELLED" and child.cid in rec.engine_cancel_cids:
                rec.had_engine_cancel_since_place = True

        # 1. Complete fill convergence (works in WORKING, CANCELLING, SUSPENDED, PENDING)
        if rec.filled_qty >= rec.qty and not rec.unsettled_children():
            rec.timers_us.clear()
            await self._transition(rec, "DONE", "filled")
            return

        # 2. If child reached terminal state but unproven_qty > 0, hold & wait for proof (I2)
        if child.is_terminal and child.unproven_qty > 0:
            self._write_checkpoint(rec)
            await self._notify_parent(rec)
            return

        # 3. CANCELLING state convergence once ALL children settled & unproven_qty == 0
        if rec.state == "CANCELLING":
            if not rec.unsettled_children():
                if rec.filled_qty >= rec.qty:
                    await self._transition(rec, "DONE", "filled")
                elif rec.pending_terminal is not None:
                    st, rsn = rec.pending_terminal
                    await self._transition(rec, st, rsn)
                else:
                    await self._transition(rec, "CANCELLED", rec.reason or "cancelled")
            else:
                # If a previously UNKNOWN child resolved to an open OMS order with real uid, cancel it now
                if (
                    not child.is_terminal
                    and child.order_uid > 0
                    and child.cid not in rec.engine_cancel_cids
                    and child.cid not in rec.deferred_cancel_cids
                ):
                    await self._cancel_child_for_parent(rec, child.ref)
                if not rec.is_terminal:
                    self._write_checkpoint(rec)
                    await self._notify_parent(rec)
            return

        # 4. Closing auction convergence (14:57-15:00 / CLOSED) (§4.2.3)
        if rec.awaiting_close or self._market_phase() == "CLOSED":
            if not rec.unsettled_children():
                final_st: ParentState = "DONE" if rec.filled_qty >= rec.qty else "EXPIRED"
                final_rsn = "filled" if final_st == "DONE" else "market_close"
                await self._transition(rec, final_st, final_rsn)
            else:
                self._write_checkpoint(rec)
                await self._notify_parent(rec)
            return

        # 5. External cancel or unexpected expiry while WORKING -> SUSPENDED, NEVER auto-chase! (§4.2.5)
        if settled_now and child.state in ("CANCELLED", "EXPIRED") and child.cid not in rec.engine_cancel_cids:
            rec.timers_us.clear()
            await self._transition(rec, "SUSPENDED", "external_cancel")
            return

        # 6. Async REJECTED handling (§4.2.5)
        if settled_now and child.state == "REJECTED":
            if child.reject_code == "E_NOT_SENT":
                self._write_checkpoint(rec)
                await self._notify_parent(rec)
                return
            if _is_risk_or_not_live_code(child.reject_code):
                rec.timers_us.clear()
                await self._transition(rec, "SUSPENDED", child.reject_code or "risk_paused")
                return
            rec.consecutive_rejects += 1
            if rec.consecutive_rejects >= self._config.max_consecutive_rejects:
                rec.timers_us.clear()
                await self._fail_parent(rec, f"consecutive_rejects:{child.reject_code or 'rejected'}")
                return

        # 7. I9 BUY remainder < min_buy_qty after child settlement -> EXPIRED(below_min_buy_qty)
        if (
            settled_now
            and rec.side == "BUY"
            and not rec.unsettled_children()
            and 0 < rec.remaining_qty() < rec.rules.min_buy_qty
        ):
            rec.timers_us.clear()
            await self._transition(rec, "EXPIRED", "below_min_buy_qty")
            return

        # 8. Notify parent update and dispatch policy.on_child while WORKING
        if rec.state == "WORKING":
            # Sync parent's clock before on_child so any timer set inside on_child starts at now_us
            now_us = self._now_us()
            phase = self._market_phase()
            delta_us = self._advance_parent_clock(rec, now_us, phase)
            if delta_us > 0 and rec.timers_us:
                for tname in list(rec.timers_us.keys()):
                    rec.timers_us[tname] = max(0, rec.timers_us[tname] - delta_us)
            if rec.ttl_budget_ms is not None and rec.active_elapsed_ms >= rec.ttl_budget_ms:
                await self._expire_parent(rec, "ttl_exhausted")
                return
            async def _call_child(
                pc: _EnginePolicyContext,
                r: _ParentRecord = rec,
                ch: ChildOrderView = child,
            ) -> None:
                await r.policy.on_child(pc, ch)

            await self._run_policy_callback(rec, "on_child", _call_child)
            if not rec.is_terminal:
                await self._notify_parent(rec)
        else:
            self._write_checkpoint(rec)
            await self._notify_parent(rec)

    async def _handle_close_expiry(self, rec: _ParentRecord, now_us: int, phase: MarketPhase) -> None:
        """Apply §4.2.3 rules for 14:57-15:00 closing no-cancel auction and 15:00 CLOSED."""
        rec.timers_us.clear()
        unsettled = rec.unsettled_children()

        if is_close_no_cancel_window(now_us, phase):
            if not unsettled:
                final_st: ParentState = "DONE" if rec.filled_qty >= rec.qty else "EXPIRED"
                final_rsn = "filled" if final_st == "DONE" else "market_close_no_cancel"
                await self._transition(rec, final_st, final_rsn)
            else:
                # Freeze cancels & replaces; allow resting child to match in closing auction
                rec.awaiting_close = True
            return

        # phase == "CLOSED"
        if not unsettled:
            final_st = "DONE" if rec.filled_qty >= rec.qty else "EXPIRED"
            final_rsn = "filled" if final_st == "DONE" else "market_close"
            await self._transition(rec, final_st, final_rsn)
        else:
            rec.awaiting_close = True
            rec.pending_terminal = ("EXPIRED", "market_close")

    async def _expire_parent(self, rec: _ParentRecord, reason: str) -> None:
        if rec.is_terminal:
            return
        rec.timers_us.clear()
        rec.pending_terminal = ("EXPIRED", reason)
        if not rec.unsettled_children():
            final_st: ParentState = "DONE" if rec.filled_qty >= rec.qty else "EXPIRED"
            final_rsn = "filled" if final_st == "DONE" else reason
            await self._transition(rec, final_st, final_rsn)
            return
        if rec.state != "CANCELLING":
            await self._transition(rec, "CANCELLING", reason)
        await self._cancel_all_for_parent(rec)

    async def _fail_parent(self, rec: _ParentRecord, reason: str) -> None:
        if rec.is_terminal:
            return
        rec.timers_us.clear()
        rec.pending_terminal = ("FAILED", reason)
        if not rec.unsettled_children():
            final_st: ParentState = "DONE" if rec.filled_qty >= rec.qty else "FAILED"
            final_rsn = "filled" if final_st == "DONE" else reason
            await self._transition(rec, final_st, final_rsn)
            return
        if rec.state != "CANCELLING":
            await self._transition(rec, "CANCELLING", reason)
        await self._cancel_all_for_parent(rec)

    def _seq_epoch(self) -> str | None:
        return self._seq_epoch_fn() if self._seq_epoch_fn is not None else None

    async def _poll_unknown_children(self, rec: _ParentRecord, now_us: int) -> None:
        cids = sorted(rec.unknown_cids)
        rec.next_unknown_poll_us = now_us + int(self._config.unknown_poll_interval_s * 1_000_000)
        try:
            if self._query_orders_by_cids_fn is not None:
                found: list[OrderView] = []
                for i in range(0, len(cids), 100):
                    batch = cids[i : i + 100]
                    found.extend(await self._query_orders_by_cids_fn(batch))
            else:
                all_open = await self._broker.open_orders(rec.account)
                cid_set = set(cids)
                found = [o for o in all_open if o.cid in cid_set]
        except Exception as exc:
            self._log.warning("unknown child poll failed", parent_id=rec.parent_id, error=str(exc))
            return

        for ov in found:
            await self.on_order(ov)

        if self._query_orders_by_cids_fn is None or rec.is_terminal or not rec.unknown_cids:
            return

        # Under same seq_epoch, if a cid is still absent past the grace deadline, treat it as NOT_SENT
        # (terminal REJECTED stub, filled_qty=0) so open_child_qty clears and cancel/close can converge.
        grace_us = int(self._config.unknown_not_sent_grace_s * 1_000_000)
        cur_epoch = self._seq_epoch()
        for cid in sorted(rec.unknown_cids):
            if rec.is_terminal:
                break
            since_us = rec.unknown_since_us.get(cid, now_us)
            if now_us - since_us < grace_us:
                continue
            if self._seq_epoch_fn is not None:
                orig_epoch = rec.unknown_seq_epoch.get(cid)
                if orig_epoch is None or cur_epoch is None or cur_epoch != orig_epoch:
                    continue
            child = rec.children.get(cid)
            if child is None:
                continue
            self._log.info(
                "unknown child absent from OMS past grace deadline; marking NOT_SENT",
                parent_id=rec.parent_id,
                cid=cid,
                elapsed_ms=(now_us - since_us) // 1_000,
            )
            not_sent = OrderView(
                order_uid=child.order_uid,
                account=child.account,
                cid=child.cid,
                symbol=child.symbol,
                side=child.side,
                qty=child.qty,
                price_e4=child.price_e4,
                state="REJECTED",
                filled_qty=0,
                filled_amount_e4=0,
                unproven_qty=0,
                reject_code="E_NOT_SENT",
                created_us=child.created_us,
                updated_us=now_us,
            )
            await self.on_order(not_sent)

    async def _transition(self, rec: _ParentRecord, new_state: ParentState, reason: str | None) -> None:
        if rec.is_terminal:
            return
        now_us = self._now_us()
        rec.state = new_state
        rec.reason = reason
        rec.updated_us = now_us
        if rec.is_terminal:
            rec.timers_us.clear()
            rec.deferred_cancel_cids.clear()
            rec.next_unknown_poll_us = None

        self._journal.append_sync(
            {
                "ev": "PSTATE",
                "parent_id": rec.parent_id,
                "state": new_state,
                "reason": reason,
                "filled_qty": rec.filled_qty,
                "open_child_qty": rec.open_child_qty,
                "active_elapsed_ms": rec.active_elapsed_ms,
                "ts_us": now_us,
            }
        )
        self._write_checkpoint(rec)
        await self._notify_parent(rec)

    def _write_checkpoint(self, rec: _ParentRecord) -> None:
        self._journal.append_sync(
            {
                "ev": "PCKPT",
                "parent_id": rec.parent_id,
                "state": rec.state,
                "reason": rec.reason,
                "filled_by_cid": dict(rec.filled_by_cid),
                "filled_amount_by_cid": dict(rec.filled_amount_by_cid),
                "active_elapsed_ms": rec.active_elapsed_ms,
                "replaces_used": rec.replaces_used,
                "child_seq": rec.child_seq,
                "policy_state": dict(rec.policy_state),
                "ts_us": self._now_us(),
            }
        )

    async def _notify_parent(self, rec: _ParentRecord) -> None:
        if self._on_parent_cb is None:
            return
        r = self._on_parent_cb(rec.to_view())
        if r is not None:
            await r

    @staticmethod
    def _rejected_stub(stub: ChildOrderView, code: str) -> ChildOrderView:
        return ChildOrderView(
            order_uid=stub.order_uid,
            account=stub.account,
            cid=stub.cid,
            symbol=stub.symbol,
            side=stub.side,
            qty=stub.qty,
            price_e4=stub.price_e4,
            state="REJECTED",
            filled_qty=0,
            filled_amount_e4=0,
            unproven_qty=0,
            reject_code=code,
            created_us=stub.created_us,
            updated_us=stub.updated_us,
            parent_id=stub.parent_id,
            seq=stub.seq,
        )


ExecEngine = ExecutionManager

__all__ = [
    "ExecConfig",
    "ExecEngine",
    "ExecProfileConfig",
    "ExecutionManager",
    "OPEN_ORDER_STATES",
    "OnParentCallback",
    "QueryOrdersByCidsFn",
    "child_is_settled",
    "child_open_qty",
    "parse_exec_config",
]
