"""Takeover confirmation registry and order-placement gate (R§5.1, R3 sign-off rule ②, B5).

Maintains in-memory per-strategy takeover state bound to ``(session_id, run_id, takeover_id, round)``
with a single ``t0``-anchored two-phase deadline that reconnect storms NEVER reset or extend:

- ``t0 + grace`` without an active session -> enqueues persistent ``DISCONNECT`` cancel job;
- ``t0 + grace + takeover_timeout_s`` without confirmation -> enqueues persistent ``TAKEOVER`` cancel
  job + CRITICAL alert ``STRATEGY_TAKEOVER_TIMEOUT``.

R3 sign-off rule ② (mandatory validation order):
``confirm_takeover`` validates carrying ``session_id``, managed desired/stop/restart/``run_id``, and
retired ``takeover_id`` rounds FIRST. Any invalid/stale confirmation is rejected WITHOUT revoking the
strategy's currently valid confirmation.
"""

from __future__ import annotations

import hashlib
import logging
import sqlite3
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import E_IDEMPOTENCY_CONFLICT, E_TAKEOVER_PENDING
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.cancel_jobs import enqueue_cancel_job
from qmt_gateway.core.strategy_registry import ConfigGeneration, StrategyRegistry, canonical_json
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork

if TYPE_CHECKING:
    from qmt_gateway.core.event_bus import EventBus
    from qmt_gateway.core.oms import OMS

log = logging.getLogger("qmt_gateway.core.takeover")


@dataclass(frozen=True, slots=True)
class UnresolvedIntentItem:
    """One unresolved client_order_id reported by a strategy during takeover."""

    client_order_id: str
    account_id: str
    symbol: str
    side: str
    qty: int
    price_e4: int


@dataclass(frozen=True, slots=True)
class TakeoverConfirmRequest:
    """Normalized request passed to ``TakeoverRegistry.confirm_takeover``."""

    carrying_session_id: str
    strategy_id: str
    session_id: str
    takeover_id: str
    run_id: str | None = None
    basis: Mapping[str, Any] = field(default_factory=dict)
    adopt_uids: Collection[int] = ()
    unresolved: Sequence[UnresolvedIntentItem] = ()
    unresolved_total: int = 0
    batch_seq: int = 1


@dataclass(frozen=True, slots=True)
class TakeoverConfirmResult:
    """Deterministic result of one ``confirm_takeover`` call."""

    accepted: bool
    reason: str | None
    takeover_id: str
    round: int
    collected_unresolved: int = 0
    unresolved_total: int = 0
    missing_order_uids: tuple[int, ...] = ()
    unresolved_cids: tuple[str, ...] = ()
    replayed: bool = False


@dataclass(frozen=True, slots=True)
class TakeoverDeadlineView:
    """Read-only snapshot of an active takeover deadline for health / shutdown checks."""

    strategy_id: str
    t0_mono: float
    disconnect_deadline_mono: float
    takeover_deadline_mono: float
    disconnect_job_fired: bool
    takeover_job_fired: bool


@dataclass(slots=True)
class _SidTakeoverState:
    active_session_id: str | None = None
    closed_session_ids: set[str] = field(default_factory=set)
    confirmed_session_id: str | None = None
    confirmed_run_id: str | None = None
    confirmed_takeover_id: str | None = None
    confirmed_round: int = 0
    current_round: int = 0
    current_takeover_id: str | None = None
    retired_takeover_ids: set[str] = field(default_factory=set)
    round_params_sha: dict[str, str] = field(default_factory=dict)
    round_batches: dict[str, dict[str, UnresolvedIntentItem]] = field(default_factory=dict)
    round_result: dict[str, TakeoverConfirmResult] = field(default_factory=dict)
    deadline_t0_mono: float | None = None
    deadline_grace_s: float = 0.0
    disconnect_job_fired: bool = False
    takeover_job_fired: bool = False


class TakeoverRegistry:
    """Per-strategy takeover confirmation registry, order gate, and two-phase ``t0`` deadline engine."""

    def __init__(
        self,
        db: Database,
        strategy_registry: StrategyRegistry,
        oms: OMS,
        bus: EventBus,
        *,
        config: GatewayConfig,
        clock: Clock | None = None,
        alerts: AlertSink | None = None,
    ) -> None:
        self.db = db
        self.strategy_registry = strategy_registry
        self.oms = oms
        self.bus = bus
        self.config = config
        self._clock = clock or SystemClock()
        self._alerts = alerts
        self._states: dict[str, _SidTakeoverState] = {}

    def _state(self, sid: str) -> _SidTakeoverState:
        st = self._states.get(sid)
        if st is None:
            st = _SidTakeoverState()
            self._states[sid] = st
        return st

    # ------------------------------------------------------------------ session & config hooks

    def on_session_active(self, sid: str, session_id: str) -> None:
        """Bind a newly activated session; NEVER resets or extends an existing ``t0`` deadline (§5.1).

        If this replaces/supersedes a confirmed session (or an active session) while non-terminal orders
        exist, revoke the old confirmation and ensure ``t0`` is armed (B5-02).
        """
        st = self._state(sid)
        prev_active = st.active_session_id
        had_confirmed = st.confirmed_session_id is not None and st.confirmed_session_id != session_id
        if prev_active is not None and prev_active != session_id:
            st.closed_session_ids.add(prev_active)
        st.closed_session_ids.discard(session_id)
        st.active_session_id = session_id
        if had_confirmed:
            self._revoke_confirmation(st)
        if st.confirmed_takeover_id is None and (
            had_confirmed or (prev_active is not None and prev_active != session_id)
        ):
            pub = self.strategy_registry.generation.published_strategies.get(sid)
            if pub is not None and pub.config.takeover_required and self.oms.open_orders_for(sid):
                self.arm_deadline(sid, grace_s=pub.config.disconnect_grace_ms / 1000.0)

    def on_session_closed(self, sid: str, session_id: str, *, stopping: bool = False) -> None:
        """Detach closed session; arm ``t0`` once if non-terminal orders exist (never extend existing ``t0``)."""
        st = self._state(sid)
        st.closed_session_ids.add(session_id)
        if st.active_session_id == session_id:
            st.active_session_id = None
        if st.confirmed_session_id == session_id:
            self._revoke_confirmation(st)
        if stopping:
            return
        pub = self.strategy_registry.generation.published_strategies.get(sid)
        if pub is None or not pub.config.takeover_required:
            return
        if self.oms.open_orders_for(sid):
            self.arm_deadline(sid, grace_s=pub.config.disconnect_grace_ms / 1000.0)

    def on_generation_published(self, old: ConfigGeneration, new: ConfigGeneration) -> None:
        """Revoke takeover confirmation on effective_rev, credential, stop/restart, or switch_wait (§9.5)."""
        all_sids = set(self._states.keys()) | set(old.strategies.keys()) | set(new.strategies.keys())
        for sid in all_sids:
            st = self._states.get(sid)
            if st is None:
                continue
            old_s = old.strategies.get(sid)
            new_s = new.strategies.get(sid)
            old_pub = old.published_strategies.get(sid)
            new_pub = new.published_strategies.get(sid)
            revoked = (
                new_s is None
                or new_s.state != "ACTIVE"
                or new_s.desired.action in ("stop", "restart", "restart_wait", "switch_wait")
                or (
                    old_s is not None
                    and old_s.desired.desired == "running"
                    and new_s.desired.desired == "stopped"
                )
                or (old_pub is not None and new_pub is None)
                or (
                    old_pub is not None
                    and new_pub is not None
                    and (
                        old_pub.effective_rev != new_pub.effective_rev
                        or old_pub.credential_version != new_pub.credential_version
                    )
                )
                or (old_s is not None and new_s is not None and old_s.desired.run_id != new_s.desired.run_id)
            )
            if revoked:
                self._revoke_confirmation(st)

    def invalidate(self, sid: str) -> None:
        """Explicitly invalidate any active confirmation for ``sid``."""
        st = self._states.get(sid)
        if st is not None:
            self._revoke_confirmation(st)

    def _revoke_confirmation(self, st: _SidTakeoverState) -> None:
        if st.current_takeover_id is not None:
            st.retired_takeover_ids.add(st.current_takeover_id)
            st.current_takeover_id = None
        st.confirmed_session_id = None
        st.confirmed_run_id = None
        st.confirmed_takeover_id = None
        st.confirmed_round = 0

    # ------------------------------------------------------------------ deadlines (unique absolute t0)

    def arm_deadline(self, sid: str, *, grace_s: float | None = None) -> float:
        """Arm the single absolute ``t0`` deadline for ``sid``. If already armed, keeps original ``t0`` unchanged!"""
        st = self._state(sid)
        if st.deadline_t0_mono is not None:
            return st.deadline_t0_mono
        pub = self.strategy_registry.generation.published_strategies.get(sid)
        eff_grace = (
            float(grace_s)
            if grace_s is not None
            else (pub.config.disconnect_grace_ms / 1000.0 if pub is not None else 0.0)
        )
        st.deadline_t0_mono = self._clock.mono()
        st.deadline_grace_s = max(0.0, eff_grace)
        st.disconnect_job_fired = False
        st.takeover_job_fired = False
        return st.deadline_t0_mono

    def arm_startup_deadlines(self) -> None:
        """At Gateway startup, arm ``t0`` for every ``takeover_required`` strategy that has non-terminal orders."""
        startup_grace = (
            float(self.config.northbound.startup_disconnect_grace_s)
            if self.config.northbound is not None
            else 30.0
        )
        for sid, pub in self.strategy_registry.generation.published_strategies.items():
            if not pub.config.takeover_required:
                continue
            if self.oms.open_orders_for(sid):
                self.arm_deadline(sid, grace_s=startup_grace)

    def active_deadlines(self) -> list[TakeoverDeadlineView]:
        timeout_s = float(self.config.strategy_runner.takeover_timeout_s)
        out: list[TakeoverDeadlineView] = []
        for sid in sorted(self._states):
            st = self._states[sid]
            if st.deadline_t0_mono is None:
                continue
            t0 = st.deadline_t0_mono
            out.append(
                TakeoverDeadlineView(
                    strategy_id=sid,
                    t0_mono=t0,
                    disconnect_deadline_mono=t0 + st.deadline_grace_s,
                    takeover_deadline_mono=t0 + st.deadline_grace_s + timeout_s,
                    disconnect_job_fired=st.disconnect_job_fired,
                    takeover_job_fired=st.takeover_job_fired,
                )
            )
        return out

    def tick(self) -> None:
        """Advance two-phase absolute ``t0`` deadlines (safe to call from 100ms ticker)."""
        now_m = self._clock.mono()
        now_us = self._clock.now_us()
        timeout_s = float(self.config.strategy_runner.takeover_timeout_s)
        for sid, st in list(self._states.items()):
            if st.deadline_t0_mono is None:
                continue
            open_orders = self.oms.open_orders_for(sid)
            if not open_orders:
                # All open orders reached terminal: clear deadline cleanly.
                st.deadline_t0_mono = None
                st.disconnect_job_fired = False
                st.takeover_job_fired = False
                continue
            if st.confirmed_takeover_id is not None:
                st.deadline_t0_mono = None
                st.disconnect_job_fired = False
                st.takeover_job_fired = False
                continue

            t0 = st.deadline_t0_mono
            disc_deadline = t0 + st.deadline_grace_s
            takeover_deadline = disc_deadline + timeout_s

            if now_m >= disc_deadline and st.active_session_id is None and not st.disconnect_job_fired:
                st.disconnect_job_fired = True
                if not self.db.safe_mode:
                    with UnitOfWork(self.db) as uow:
                        enqueue_cancel_job(
                            uow,
                            kind="DISCONNECT",
                            scope="STRATEGY",
                            scope_id=sid,
                            actor="system:takeover",
                            now_us=now_us,
                            reason="disconnect_grace_expired",
                        )

            if now_m >= takeover_deadline and st.confirmed_takeover_id is None and not st.takeover_job_fired:
                st.takeover_job_fired = True
                job_id = 0
                if not self.db.safe_mode:
                    with UnitOfWork(self.db) as uow:
                        job_id = enqueue_cancel_job(
                            uow,
                            kind="TAKEOVER",
                            scope="STRATEGY",
                            scope_id=sid,
                            actor="system:takeover",
                            now_us=now_us,
                            reason="takeover_timeout",
                        )
                if self._alerts is not None:
                    self._alerts.emit(
                        "STRATEGY_TAKEOVER_TIMEOUT",
                        level="CRITICAL",
                        msg=f"strategy {sid} failed to confirm takeover within deadline (cancel_job={job_id})",
                        data={
                            "strategy_id": sid,
                            "cancel_job_id": job_id,
                            "open_orders": len(open_orders),
                        },
                    )
                # Clear timer once terminal TAKEOVER cancel job is persisted (cancel job itself blocks shutdown)
                st.deadline_t0_mono = None

    # ------------------------------------------------------------------ R3 sign-off rule ② confirm_takeover

    def confirm_takeover(self, req: TakeoverConfirmRequest) -> TakeoverConfirmResult:
        """Validate and commit a strategy takeover confirmation (R§5.1 + R3 sign-off rule ②)."""
        sid = req.strategy_id
        st = self._state(sid)

        # ---- Mandatory pre-checks (R3 rule ②): NEVER revoke existing valid confirmation on failure! ----

        # 1. Carrying session_id must match request session_id AND the CURRENT active session (B5-02).
        # Late confirms from closed sessions or when no session is active MUST be rejected without revoking!
        if (
            not req.carrying_session_id
            or req.carrying_session_id != req.session_id
            or req.carrying_session_id in st.closed_session_ids
            or st.active_session_id != req.carrying_session_id
        ):
            return TakeoverConfirmResult(
                accepted=False,
                reason="stale_session",
                takeover_id=req.takeover_id,
                round=st.confirmed_round,
            )

        # 2. Managed strategy must have desired=='running', no stop/restart/switch_wait, and matching run_id
        snap = self.strategy_registry.generation.strategies.get(sid)
        if snap is None or snap.state != "ACTIVE" or snap.effective_config is None:
            return TakeoverConfirmResult(
                accepted=False,
                reason="stale_run",
                takeover_id=req.takeover_id,
                round=st.confirmed_round,
            )
        eff_cfg = snap.effective_config
        if eff_cfg.kind == "managed":
            des = snap.desired
            if des.desired != "running" or des.action in ("stop", "restart", "restart_wait", "switch_wait"):
                return TakeoverConfirmResult(
                    accepted=False,
                    reason="stopping",
                    takeover_id=req.takeover_id,
                    round=st.confirmed_round,
                )
            if not req.run_id or req.run_id != des.run_id:
                return TakeoverConfirmResult(
                    accepted=False,
                    reason="stale_run",
                    takeover_id=req.takeover_id,
                    round=st.confirmed_round,
                )
        elif snap.desired.action == "switch_wait":
            return TakeoverConfirmResult(
                accepted=False,
                reason="stopping",
                takeover_id=req.takeover_id,
                round=st.confirmed_round,
            )

        # 3. takeover_id must NOT be an already retired round
        if not req.takeover_id or req.takeover_id in st.retired_takeover_ids:
            return TakeoverConfirmResult(
                accepted=False,
                reason="stale_session",
                takeover_id=req.takeover_id,
                round=st.confirmed_round,
            )

        # ---- Pre-checks all passed: evaluate same-round replay vs legal new round ----
        adopt_sorted = sorted({int(u) for u in req.adopt_uids})
        unresolved_total = max(0, int(req.unresolved_total))
        params_sha = hashlib.sha256(
            canonical_json(
                {
                    "basis": dict(req.basis),
                    "adopt_uids": adopt_sorted,
                    "unresolved_total": unresolved_total,
                }
            ).encode("utf-8")
        ).hexdigest()

        # Pre-evaluate basis & live cancel-job checks BEFORE mutating confirmed state so any unexpected
        # error during DB reads can NEVER leave a currently valid confirmation revoked (B5-01).
        allowed_accounts = frozenset(eff_cfg.allowed_accounts)
        has_cancel_conflict = self._has_live_cancel_job(self.db.conn, sid, allowed_accounts)
        basis_ok = self._validate_basis(self.db.conn, sid, snap.effective_rev, req.basis)

        if req.takeover_id == st.current_takeover_id:
            prev_sha = st.round_params_sha.get(req.takeover_id)
            if prev_sha is not None and prev_sha != params_sha:
                raise GatewayError(
                    E_IDEMPOTENCY_CONFLICT,
                    f"takeover_id {req.takeover_id!r} reused with different parameters",
                    data={"takeover_id": req.takeover_id},
                )
            cached = st.round_result.get(req.takeover_id)
            if cached is not None:
                return replace(cached, replayed=True)
        else:
            # Legal new round: retire prior round & revoke prior confirmation NOW
            if st.current_takeover_id is not None:
                st.retired_takeover_ids.add(st.current_takeover_id)
            st.confirmed_session_id = None
            st.confirmed_run_id = None
            st.confirmed_takeover_id = None
            st.confirmed_round = 0
            st.current_round += 1
            st.current_takeover_id = req.takeover_id
            st.round_params_sha[req.takeover_id] = params_sha
            st.round_batches[req.takeover_id] = {}

        # ---- Multi-batch unresolved cid accumulation ----
        batch_map = st.round_batches[req.takeover_id]
        for item in req.unresolved:
            batch_map[item.client_order_id] = item
        if len(batch_map) < unresolved_total:
            return TakeoverConfirmResult(
                accepted=False,
                reason="collecting",
                takeover_id=req.takeover_id,
                round=st.current_round,
                collected_unresolved=len(batch_map),
                unresolved_total=unresolved_total,
            )

        # ---- Atomic full evaluation ----

        # (a) Mutual exclusion with any active non-DONE cancel_jobs overlapping sid/accounts (B5-03)
        if has_cancel_conflict:
            res = TakeoverConfirmResult(
                accepted=False,
                reason="cancel_in_progress",
                takeover_id=req.takeover_id,
                round=st.current_round,
                collected_unresolved=len(batch_map),
                unresolved_total=unresolved_total,
            )
            st.round_result[req.takeover_id] = res
            return res

        # (b) Basis / watermark validation (owner_version, owner_seq, effective_rev, seq_epoch)
        if not basis_ok:
            res = TakeoverConfirmResult(
                accepted=False,
                reason="stale_basis",
                takeover_id=req.takeover_id,
                round=st.current_round,
                collected_unresolved=len(batch_map),
                unresolved_total=unresolved_total,
            )
            st.round_result[req.takeover_id] = res
            return res

        # (b2) Shared CREDIT §10 takeover gate: refuse while unresolved credit orders/locks or
        # CONFIRM_TAKEOVER blocks exist; confirm_takeover NEVER clears any alloc_credit_block.
        credit_reject = self._check_credit_takeover_gate(sid, allowed_accounts)
        if credit_reject is not None:
            res = TakeoverConfirmResult(
                accepted=False,
                reason=credit_reject,
                takeover_id=req.takeover_id,
                round=st.current_round,
                collected_unresolved=len(batch_map),
                unresolved_total=unresolved_total,
            )
            st.round_result[req.takeover_id] = res
            return res

        # (c) Completeness of non-terminal open orders
        adopted_set = set(adopt_sorted)
        missing = sorted(
            o.order_uid
            for o in self.oms.open_orders_for(sid)
            if o.account_id in allowed_accounts and o.order_uid not in adopted_set
        )
        if missing:
            res = TakeoverConfirmResult(
                accepted=False,
                reason="missing_orders",
                takeover_id=req.takeover_id,
                round=st.current_round,
                collected_unresolved=len(batch_map),
                unresolved_total=unresolved_total,
                missing_order_uids=tuple(missing),
            )
            st.round_result[req.takeover_id] = res
            return res

        # (d) Unresolved client_order_ids verification against orders + intent_checks
        pending_cids = self._check_and_record_unresolved(sid, batch_map)
        if pending_cids:
            res = TakeoverConfirmResult(
                accepted=False,
                reason="unresolved_intents",
                takeover_id=req.takeover_id,
                round=st.current_round,
                collected_unresolved=len(batch_map),
                unresolved_total=unresolved_total,
                unresolved_cids=tuple(sorted(pending_cids)),
            )
            st.round_result[req.takeover_id] = res
            return res

        # (e) All checks passed -> confirm!
        st.confirmed_session_id = req.carrying_session_id
        st.confirmed_run_id = req.run_id
        st.confirmed_takeover_id = req.takeover_id
        st.confirmed_round = st.current_round
        st.deadline_t0_mono = None
        st.disconnect_job_fired = False
        st.takeover_job_fired = False

        # B8-01 (§9.3): automatically advance restorable_rev on confirmed takeover (guarded by run_id for managed!)
        if snap.effective_rev is not None and not self.db.safe_mode:
            try:
                self.strategy_registry.mark_restorable(
                    sid,
                    rev=snap.effective_rev,
                    expected_run_id=req.run_id if eff_cfg.kind == "managed" else None,
                )
            except GatewayError:
                pass

        res = TakeoverConfirmResult(
            accepted=True,
            reason=None,
            takeover_id=req.takeover_id,
            round=st.current_round,
            collected_unresolved=len(batch_map),
            unresolved_total=unresolved_total,
        )
        st.round_result[req.takeover_id] = res
        return res

    # ------------------------------------------------------------------ Order placement gate (§5.1)

    def check_place_gate(
        self,
        sid: str,
        *,
        takeover_id: str | None,
        takeover_round: int | None = None,
    ) -> None:
        """Gate ``OMS.place_order`` for ``takeover_required=true`` strategies (raises ``E_TAKEOVER_PENDING``)."""
        pub = self.strategy_registry.generation.published_strategies.get(sid)
        if pub is None or not pub.config.takeover_required:
            return
        st = self._states.get(sid)
        if (
            st is None
            or st.confirmed_takeover_id is None
            or not takeover_id
            or takeover_id != st.confirmed_takeover_id
            or (takeover_round is not None and takeover_round != st.confirmed_round)
            or (st.active_session_id is not None and st.confirmed_session_id != st.active_session_id)
        ):
            raise GatewayError(
                E_TAKEOVER_PENDING,
                f"strategy {sid} requires valid takeover confirmation before placing orders",
                data={"reason": "takeover_pending", "strategy_id": sid},
            )

    def confirmed_takeover_id(self, sid: str) -> str | None:
        st = self._states.get(sid)
        return None if st is None else st.confirmed_takeover_id

    def is_confirmed(self, sid: str) -> bool:
        return self.confirmed_takeover_id(sid) is not None

    def has_active_session(self, sid: str) -> bool:
        st = self._states.get(sid)
        return st is not None and st.active_session_id is not None

    # ------------------------------------------------------------------ Internal helpers

    def _check_credit_takeover_gate(
        self,
        sid: str,
        allowed_accounts: frozenset[str],
    ) -> str | None:
        """Shared CREDIT §10 takeover gate: block confirm while credit orders/locks or CONFIRM_TAKEOVER blocks exist."""
        from qmt_gateway.core.credit_allocation import check_credit_op_blocks

        alloc_accs = self.strategy_registry.generation.alloc_accounts
        conn = self.db.conn
        for acc_id in sorted(allowed_accounts):
            aa = alloc_accs.get(acc_id)
            if aa is None or aa.account_type != "CREDIT" or aa.state not in ("ENABLING", "ACTIVE", "DISABLING"):
                continue
            lk = conn.execute(
                "SELECT kind FROM alloc_credit_lock WHERE account_id = ?",
                (acc_id,),
            ).fetchone()
            if lk is not None:
                return "credit_lock_held"
            pend_cnt = int(
                conn.execute(
                    "SELECT COUNT(*) FROM orders WHERE account_id = ? AND strategy_id = ? "
                    "AND (credit_phase IN ('WAIT','PARTIAL') OR unproven_qty > 0)",
                    (acc_id, sid),
                ).fetchone()[0]
            )
            if pend_cnt > 0:
                return "credit_pending"
            ok_blk, _msg = check_credit_op_blocks(conn, acc_id, op_name="CONFIRM_TAKEOVER", owner=sid)
            if not ok_blk:
                return "credit_blocked"
        return None

    @staticmethod
    def _has_live_cancel_job(
        conn: sqlite3.Connection,
        sid: str,
        allowed_accounts: frozenset[str],
    ) -> bool:
        """True if an ``OPEN`` cancel job overlaps ``sid`` or its ``allowed_accounts`` (§5.1, §5.2).

        ``WAITING_BROKER`` jobs (only orders without a broker_order_id) never block strategy restart/confirm,
        while broker-id-bearing jobs (incl. FAILED backoff / no-cancel window DEFERRED) stay ``OPEN`` (B5-03).
        """
        rows = conn.execute(
            "SELECT scope, scope_id FROM cancel_jobs WHERE state = 'OPEN'"
        ).fetchall()
        for r in rows:
            scope = str(r[0])
            scope_id = str(r[1])
            if scope == "GLOBAL":
                return True
            if scope == "STRATEGY" and scope_id == sid:
                return True
            if scope == "ACCOUNT" and scope_id in allowed_accounts:
                return True
        return False

    def _validate_basis(
        self,
        conn: sqlite3.Connection,
        sid: str,
        effective_rev: int | None,
        basis: Mapping[str, Any],
    ) -> bool:
        if not basis:
            return True
        try:
            if "effective_rev" in basis and basis["effective_rev"] is not None:
                if effective_rev is None or int(basis["effective_rev"]) != effective_rev:
                    return False
            if "seq_epoch" in basis and basis["seq_epoch"] is not None:
                row = conn.execute("SELECT value FROM meta WHERE key = 'db_uuid'").fetchone()
                cur_epoch = str(row[0]) if row is not None else ""
                if str(basis["seq_epoch"]) != cur_epoch:
                    return False
            if "owner_versions" in basis and isinstance(basis["owner_versions"], Mapping):
                for acc_id, expected_ver in basis["owner_versions"].items():
                    row = conn.execute(
                        "SELECT version FROM alloc_owners WHERE account_id = ? AND owner = ?",
                        (str(acc_id), sid),
                    ).fetchone()
                    if row is None or int(row[0]) != int(expected_ver):
                        return False
            if "owner_version" in basis and basis["owner_version"] is not None:
                acc_id = basis.get("account_id")
                if acc_id is not None:
                    row = conn.execute(
                        "SELECT version FROM alloc_owners WHERE account_id = ? AND owner = ?",
                        (str(acc_id), sid),
                    ).fetchone()
                    if row is None or int(row[0]) != int(basis["owner_version"]):
                        return False
            if "owner_seq" in basis and basis["owner_seq"] is not None:
                val = basis["owner_seq"]
                if isinstance(val, Mapping):
                    for acc_id, exp_seq in val.items():
                        cur_seq = self._max_owner_seq(conn, str(acc_id), sid)
                        if int(exp_seq) < cur_seq:
                            return False
                else:
                    cur_seq = self._max_owner_seq(conn, None, sid)
                    if int(val) < cur_seq:
                        return False
        except (TypeError, ValueError):
            return False
        return True

    @staticmethod
    def _max_owner_seq(conn: sqlite3.Connection, account_id: str | None, sid: str) -> int:
        if account_id is not None:
            row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM account_events WHERE account_id = ? AND owner_strategy_id = ?",
                (account_id, sid),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM account_events WHERE owner_strategy_id = ?",
                (sid,),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def _check_and_record_unresolved(
        self,
        sid: str,
        batch_map: Mapping[str, UnresolvedIntentItem],
    ) -> list[str]:
        if not batch_map:
            return []
        pending: list[str] = []
        to_insert: list[UnresolvedIntentItem] = []
        for cid, item in batch_map.items():
            # Already exists in OMS / orders table -> accounted!
            if (sid, cid) in self.oms.cid_index or self.oms.repo.find_uid_by_cid(sid, cid) is not None:
                continue
            row = self.db.conn.execute(
                "SELECT state FROM intent_checks WHERE strategy_id = ? AND client_order_id = ?",
                (sid, cid),
            ).fetchone()
            if row is not None:
                if str(row[0]) in ("NOT_SENT", "ACCOUNTED"):
                    continue
                pending.append(cid)
            else:
                to_insert.append(item)
                pending.append(cid)

        if to_insert and not self.db.safe_mode:
            now_us = self._clock.now_us()
            epoch_row = self.db.conn.execute("SELECT value FROM meta WHERE key = 'db_uuid'").fetchone()
            seq_epoch = str(epoch_row[0]) if epoch_row is not None else ""
            with UnitOfWork(self.db) as uow:
                for item in to_insert:
                    uow.execute(
                        "INSERT OR IGNORE INTO intent_checks("
                        "strategy_id, client_order_id, seq_epoch, account_id, symbol, side, qty, price_e4, "
                        "state, created_us) VALUES(?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?)",
                        (
                            sid,
                            item.client_order_id,
                            seq_epoch,
                            item.account_id,
                            item.symbol,
                            item.side,
                            item.qty,
                            item.price_e4,
                            now_us,
                        ),
                    )
        return pending
