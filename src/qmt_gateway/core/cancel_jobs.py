"""Persistent cancel-job transactional API, periodic executor, and ``safe_to_shutdown`` evaluator (R§5.2, B5)."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import CancelState
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork

if TYPE_CHECKING:
    from qmt_gateway.core.agent_manager import AgentManager
    from qmt_gateway.core.oms import OMS
    from qmt_gateway.core.strategy_registry import StrategyRegistry
    from qmt_gateway.core.takeover import TakeoverRegistry
    from qmt_gateway.domain.models import Order

log = logging.getLogger("qmt_gateway.core.cancel_jobs")

CancelJobKind = Literal["STOP", "PAUSE", "TAKEOVER", "DISCONNECT"]
CancelJobScope = Literal["GLOBAL", "ACCOUNT", "STRATEGY"]
CancelJobState = Literal["OPEN", "WAITING_BROKER", "DONE"]

CANCEL_JOB_TICK_PERIOD_S: float = 1.0
CANCEL_FAILED_BACKOFF_S: float = 2.0
CANCEL_ACCEPTED_VERIFY_US: int = 30_000_000


@dataclass(frozen=True, slots=True)
class CancelJobRow:
    job_id: int
    kind: CancelJobKind
    scope: CancelJobScope
    scope_id: str
    max_order_uid: int
    state: CancelJobState
    actor: str
    reason: str | None
    created_us: int
    updated_us: int


@dataclass(frozen=True, slots=True)
class ShutdownBlocker:
    """One concrete reason why ``safe_to_shutdown`` is currently False."""

    code: str
    detail: str
    data: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ShutdownReadiness:
    """Result of the 4-condition ``safe_to_shutdown`` check (§5.2)."""

    safe: bool
    blockers: tuple[ShutdownBlocker, ...] = ()


SWITCH_BARRIER_REASON_PREFIX: str = "switch_barrier:"


def format_switch_barrier_reason(cleanup_accounts: frozenset[str], note: str | None = None) -> str:
    base = f"{SWITCH_BARRIER_REASON_PREFIX}{','.join(sorted(cleanup_accounts))}"
    return f"{base}|{note}" if note else base


def parse_switch_barrier_accounts(reason: str | None) -> frozenset[str] | None:
    """If ``reason`` encodes a config-switch barrier account filter, return those accounts; else None."""
    if not reason or not reason.startswith(SWITCH_BARRIER_REASON_PREFIX):
        return None
    head = reason.split("|", 1)[0][len(SWITCH_BARRIER_REASON_PREFIX) :]
    accts = frozenset(a.strip() for a in head.split(",") if a.strip())
    return accts if accts else None


def _merge_job_reason(old_reason: str | None, new_reason: str | None) -> str | None:
    """Merge live cancel-job reasons without narrowing a full STOP into a barrier-scoped STOP."""
    old_accts = parse_switch_barrier_accounts(old_reason)
    new_accts = parse_switch_barrier_accounts(new_reason)
    if old_accts is not None and new_accts is not None:
        return format_switch_barrier_reason(old_accts | new_accts)
    if old_accts is not None and new_accts is None:
        # Full STOP arrived while barrier STOP was live -> widen to ALL accounts
        return new_reason if new_reason is not None else "stop"
    if old_accts is None and new_accts is not None:
        # Existing job already covers all accounts -> keep full scope
        return old_reason
    return new_reason if new_reason is not None else old_reason


def cancel_source_for_job_kind(kind: CancelJobKind) -> str:
    """Map cancel job kind to existing ``cancel_requests.source`` CHECK values (§5.2)."""
    if kind in ("STOP", "PAUSE"):
        return "KILL"
    return "DISCONNECT"


def enqueue_cancel_job(
    uow: UnitOfWork,
    *,
    kind: CancelJobKind,
    scope: CancelJobScope,
    scope_id: str,
    actor: str,
    now_us: int,
    reason: str | None = None,
    max_order_uid: int | None = None,
) -> int:
    """Idempotently insert or reopen a cancel job inside caller's existing ``UnitOfWork`` (no nested UoW).

    If a non-``DONE`` job with the same ``(kind, scope, scope_id)`` already exists, raises
    ``max_order_uid = max(existing, target)`` and sets ``state = 'OPEN'`` (§5.2).
    """
    eff_scope_id = "*" if scope == "GLOBAL" else scope_id
    if max_order_uid is None:
        row = uow.execute("SELECT COALESCE(MAX(order_uid), 0) FROM orders").fetchone()
        target_uid = int(row[0]) if row is not None else 0
    else:
        target_uid = max(0, int(max_order_uid))

    existing = uow.execute(
        "SELECT job_id, max_order_uid, reason FROM cancel_jobs "
        "WHERE kind = ? AND scope = ? AND scope_id = ? AND state <> 'DONE'",
        (kind, scope, eff_scope_id),
    ).fetchone()
    if existing is not None:
        job_id = int(existing[0])
        new_max = max(int(existing[1]), target_uid)
        old_reason = str(existing[2]) if existing[2] is not None else None
        merged_reason = _merge_job_reason(old_reason, reason)
        uow.execute(
            "UPDATE cancel_jobs SET max_order_uid = ?, state = 'OPEN', "
            "reason = ?, updated_us = ? WHERE job_id = ?",
            (new_max, merged_reason, now_us, job_id),
        )
        return job_id

    cur = uow.execute(
        "INSERT INTO cancel_jobs("
        "kind, scope, scope_id, max_order_uid, state, actor, reason, created_us, updated_us) "
        "VALUES(?, ?, ?, ?, 'OPEN', ?, ?, ?, ?)",
        (kind, scope, eff_scope_id, target_uid, actor, reason, now_us, now_us),
    )
    assert cur.lastrowid is not None
    return int(cur.lastrowid)


def list_live_cancel_jobs(conn: sqlite3.Connection) -> list[CancelJobRow]:
    rows = conn.execute(
        "SELECT job_id, kind, scope, scope_id, max_order_uid, state, actor, reason, created_us, updated_us "
        "FROM cancel_jobs WHERE state <> 'DONE' ORDER BY job_id ASC"
    ).fetchall()
    return [
        CancelJobRow(
            job_id=int(r[0]),
            kind=str(r[1]),  # type: ignore[arg-type]
            scope=str(r[2]),  # type: ignore[arg-type]
            scope_id=str(r[3]),
            max_order_uid=int(r[4]),
            state=str(r[5]),  # type: ignore[arg-type]
            actor=str(r[6]),
            reason=str(r[7]) if r[7] is not None else None,
            created_us=int(r[8]),
            updated_us=int(r[9]),
        )
        for r in rows
    ]


class CancelJobExecutor:
    """Periodic executor for persistent ``cancel_jobs`` and 4-condition ``safe_to_shutdown`` evaluator (§5.2)."""

    def __init__(
        self,
        db: Database,
        oms: OMS,
        agents: AgentManager,
        strategy_registry: StrategyRegistry,
        *,
        config: GatewayConfig,
        clock: Clock | None = None,
        takeover: TakeoverRegistry | None = None,
        on_probe_order: Callable[[int], None] | None = None,
    ) -> None:
        self.db = db
        self.oms = oms
        self.agents = agents
        self.strategy_registry = strategy_registry
        self.config = config
        self._clock = clock or SystemClock()
        self._takeover = takeover
        self._on_probe_order = on_probe_order

        self._grace_probe: Callable[[], list[str]] | None = None
        self._runtime_blocker_probe: Callable[[], list[ShutdownBlocker]] | None = None

        self._last_tick_mono: float | None = None
        # order_uid -> (observed_updated_us, backoff_until_mono)
        self._failed_backoff: dict[int, tuple[int, float]] = {}
        # order_uid -> mono timestamp of last 30s ACCEPTED broker verification probe
        self._accepted_probed_mono: dict[int, float] = {}

    def bind_takeover(self, takeover: TakeoverRegistry) -> None:
        self._takeover = takeover

    def bind_probe_hook(self, fn: Callable[[int], None]) -> None:
        self._on_probe_order = fn

    def bind_grace_probe(self, fn: Callable[[], list[str]]) -> None:
        self._grace_probe = fn

    def bind_runtime_blocker_probe(self, fn: Callable[[], list[ShutdownBlocker]]) -> None:
        self._runtime_blocker_probe = fn

    def live_jobs(self) -> list[CancelJobRow]:
        return list_live_cancel_jobs(self.db.conn)

    def enqueue_stop_all(self, *, actor: str, reason: str = "stop_all") -> list[int]:
        """Enqueue ``STOP`` cancel jobs for all running, managed, or ``takeover_required`` sids (incl. stopped!)."""
        now_us = self._clock.now_us()
        gen = self.strategy_registry.generation
        open_by_sid: dict[str, int] = {}
        for o in self.oms.open_orders():
            prev = open_by_sid.get(o.strategy_id, 0)
            if o.order_uid > prev:
                open_by_sid[o.strategy_id] = o.order_uid

        sids_to_cancel: set[str] = set()
        for sid, snap in gen.strategies.items():
            cfg = snap.effective_config or snap.current_config
            is_guarded = cfg is not None and (cfg.kind == "managed" or cfg.takeover_required)
            if sid in open_by_sid and (is_guarded or snap.desired.desired == "running"):
                sids_to_cancel.add(sid)
        # Also include any sid with open orders that is currently in disconnect grace
        if self._grace_probe is not None:
            for sid in self._grace_probe():
                if sid in open_by_sid:
                    sids_to_cancel.add(sid)

        if not sids_to_cancel:
            return []
        job_ids: list[int] = []
        with UnitOfWork(self.db) as uow:
            for sid in sorted(sids_to_cancel):
                jid = enqueue_cancel_job(
                    uow,
                    kind="STOP",
                    scope="STRATEGY",
                    scope_id=sid,
                    actor=actor,
                    now_us=now_us,
                    reason=reason,
                    max_order_uid=open_by_sid[sid],
                )
                job_ids.append(jid)
        return job_ids

    def tick(self, *, force: bool = False) -> None:
        """Advance all non-DONE ``cancel_jobs`` (called by 100ms ticker; rate-limited to 1s)."""
        now_m = self._clock.mono()
        if not force and self._last_tick_mono is not None and (now_m - self._last_tick_mono) < CANCEL_JOB_TICK_PERIOD_S:
            return
        self._last_tick_mono = now_m
        if self.db.safe_mode:
            return

        jobs = list_live_cancel_jobs(self.db.conn)
        if not jobs:
            self._failed_backoff.clear()
            self._accepted_probed_mono.clear()
            return

        now_us = self._clock.now_us()
        per_acct_cap = max(1, int(self.config.strategy_runner.cancel_job_per_sec))
        sent_by_acct: dict[str, int] = {}
        active_uids: set[int] = set()

        for job in jobs:
            targets = self._matching_open_orders(job)
            if not targets:
                self._set_job_state(job.job_id, "DONE", now_us)
                continue

            source = cancel_source_for_job_kind(job.kind)
            ctx = CallerContext.internal(
                f"cancel-job:{job.job_id}:{job.kind}",
                can_trade=True,
                observe_all=True,
            )

            for o in targets:
                active_uids.add(o.order_uid)
                if o.cancel_state in (CancelState.SENT, CancelState.DEFERRED):
                    continue

                if o.cancel_state is CancelState.ACCEPTED:
                    if (now_us - o.updated_us) >= CANCEL_ACCEPTED_VERIFY_US:
                        last_p = self._accepted_probed_mono.get(o.order_uid, -1e9)
                        if (now_m - last_p) >= 30.0:
                            self._accepted_probed_mono[o.order_uid] = now_m
                            if self._on_probe_order is not None:
                                try:
                                    self._on_probe_order(o.order_uid)
                                except Exception:
                                    log.exception("cancel job probe failed for order_uid=%d", o.order_uid)
                            # After probing once, allow a fresh cancel attempt on next pass if still open
                            continue
                        if (now_m - last_p) < 2.0:
                            continue
                        # Still non-terminal after probe -> fall through and retry with fresh cancel request
                    else:
                        continue

                if o.cancel_state is CancelState.FAILED:
                    fb = self._failed_backoff.get(o.order_uid)
                    if fb is None or fb[0] != o.updated_us:
                        # Record 2s backoff from first observation of this failure
                        self._failed_backoff[o.order_uid] = (o.updated_us, now_m + CANCEL_FAILED_BACKOFF_S)
                        continue
                    if now_m < fb[1]:
                        continue
                    # Backoff elapsed -> retry with brand-new cancel (client_cancel_id=None, never stale dedup!)
                    self._failed_backoff.pop(o.order_uid, None)

                used = sent_by_acct.get(o.account_id, 0)
                if used >= per_acct_cap:
                    continue
                sent_by_acct[o.account_id] = used + 1

                try:
                    self.oms.cancel_order(
                        ctx,
                        o.account_id,
                        order_uid=o.order_uid,
                        client_cancel_id=None,
                        source=source,
                    )
                except GatewayError as exc:
                    log.warning(
                        "cancel_job %d failed to cancel order_uid=%d (%s): %s",
                        job.job_id,
                        o.order_uid,
                        exc.code,
                        exc.msg,
                    )

            # Re-evaluate targets after this pass to compute persisted job state
            remaining = self._matching_open_orders(job)
            if not remaining:
                self._set_job_state(job.job_id, "DONE", now_us)
                continue

            new_state = self._classify_job_state(remaining, now_m)
            if new_state != job.state:
                self._set_job_state(job.job_id, new_state, now_us)

        # Prune stale backoff entries for orders no longer tracked
        for uid in list(self._failed_backoff):
            if uid not in active_uids:
                self._failed_backoff.pop(uid, None)
        for uid in list(self._accepted_probed_mono):
            if uid not in active_uids:
                self._accepted_probed_mono.pop(uid, None)

    def _matching_open_orders(self, job: CancelJobRow) -> list[Order]:
        from qmt_gateway.domain.enums import OrderBiz

        barrier_accts = (
            parse_switch_barrier_accounts(job.reason)
            if (job.scope == "STRATEGY" and job.kind == "STOP")
            else None
        )
        out: list[Order] = []
        for o in self.oms.open_orders():
            if o.is_terminal or o.order_uid > job.max_order_uid:
                continue
            # Shared CREDIT §10: cancel ONLY risk-increasing orders (27/33); NEVER cancel or resend 31/32!
            if o.credit_phase is not None and o.biz not in (OrderBiz.MARGIN_BUY, OrderBiz.COLLATERAL_BUY):
                continue
            if job.scope == "GLOBAL":
                out.append(o)
            elif job.scope == "ACCOUNT" and o.account_id == job.scope_id:
                out.append(o)
            elif job.scope == "STRATEGY" and o.strategy_id == job.scope_id:
                if barrier_accts is not None and o.account_id not in barrier_accts:
                    continue
                out.append(o)
        out.sort(key=lambda x: x.order_uid)
        return out

    def _classify_job_state(self, remaining: list[Order], now_m: float) -> CancelJobState:
        """Keep job OPEN while ANY target has a broker_order_id (incl. FAILED backoff / no_cancel_windows).

        ``WAITING_BROKER`` is reserved strictly for when every remaining target lacks a ``broker_order_id``
        (UNKNOWN orders awaiting broker ack, §5.2, B5-03).
        """
        _ = now_m
        for o in remaining:
            if o.broker_order_id is not None:
                return "OPEN"
        return "WAITING_BROKER"

    def _set_job_state(self, job_id: int, state: CancelJobState, now_us: int) -> None:
        with UnitOfWork(self.db) as uow:
            uow.execute(
                "UPDATE cancel_jobs SET state = ?, updated_us = ? WHERE job_id = ?",
                (state, now_us, job_id),
            )

    # ------------------------------------------------------------------ 4-condition safe_to_shutdown (§5.2)

    def safe_to_shutdown(self) -> ShutdownReadiness:
        """Evaluate all 4 sufficient conditions for safe Gateway shutdown (§5.2)."""
        blockers: list[ShutdownBlocker] = []

        # Condition 1: No non-DONE cancel_jobs (OPEN or WAITING_BROKER)
        live = list_live_cancel_jobs(self.db.conn)
        if live:
            blockers.append(
                ShutdownBlocker(
                    code="active_cancel_jobs",
                    detail=f"{len(live)} active cancel job(s) remaining",
                    data={
                        "jobs": [
                            {
                                "job_id": j.job_id,
                                "kind": j.kind,
                                "scope": j.scope,
                                "scope_id": j.scope_id,
                                "state": j.state,
                            }
                            for j in live
                        ]
                    },
                )
            )

        # Condition 2: No non-terminal orders for managed or takeover_required sids (INCLUDING stopped/archived!)
        gen = self.strategy_registry.generation
        guarded_sids: set[str] = set()
        for sid, snap in gen.strategies.items():
            cfg = snap.effective_config or snap.current_config
            if cfg is not None and (cfg.kind == "managed" or cfg.takeover_required):
                guarded_sids.add(sid)

        grace_sids: list[str] = self._grace_probe() if self._grace_probe is not None else []
        guarded_sids.update(grace_sids)

        open_by_sid: dict[str, int] = {}
        for o in self.oms.open_orders():
            if not o.is_terminal and o.strategy_id in guarded_sids:
                open_by_sid[o.strategy_id] = open_by_sid.get(o.strategy_id, 0) + 1
        if open_by_sid:
            blockers.append(
                ShutdownBlocker(
                    code="open_orders",
                    detail=f"{sum(open_by_sid.values())} non-terminal order(s) across {len(open_by_sid)} strategy(s)",
                    data={"by_strategy": dict(sorted(open_by_sid.items()))},
                )
            )

        # Condition 3: No active takeover deadlines or disconnect/startup grace timers
        if self._takeover is not None:
            deadlines = self._takeover.active_deadlines()
            if deadlines:
                blockers.append(
                    ShutdownBlocker(
                        code="takeover_deadline_active",
                        detail=f"{len(deadlines)} strategy(s) awaiting takeover confirmation",
                        data={"strategies": [d.strategy_id for d in deadlines]},
                    )
                )
        if grace_sids:
            blockers.append(
                ShutdownBlocker(
                    code="disconnect_grace_active",
                    detail=f"{len(grace_sids)} strategy(s) in disconnect/startup grace window",
                    data={"strategies": list(grace_sids)},
                )
            )

        # Condition 4: No strategy running/starting/restarting/switch_wait or live runtime/backoff/stagger work
        pending_intents: list[dict[str, Any]] = []
        for sid, snap in sorted(gen.strategies.items()):
            des = snap.desired
            if des.desired == "running" or des.action in ("start", "restart", "restart_wait", "switch_wait", "apply"):
                pending_intents.append({"sid": sid, "desired": des.desired, "action": des.action})
        if pending_intents:
            blockers.append(
                ShutdownBlocker(
                    code="pending_strategy_intent",
                    detail=f"{len(pending_intents)} strategy(s) have active desired/switch intent",
                    data={"strategies": pending_intents},
                )
            )

        # Condition 5 (CREDIT §10): pending WAIT/PARTIAL credit orders or held credit locks
        pending_credit_uids = [
            int(r[0])
            for r in self.db.conn.execute(
                "SELECT order_uid FROM orders WHERE credit_phase IN ('WAIT','PARTIAL') ORDER BY order_uid ASC"
            ).fetchall()
        ]
        credit_locks = [
            {"account_id": str(r[0]), "kind": str(r[1]), "holder_order_uid": r[2]}
            for r in self.db.conn.execute(
                "SELECT account_id, kind, holder_order_uid FROM alloc_credit_lock ORDER BY account_id ASC"
            ).fetchall()
        ]
        if pending_credit_uids or credit_locks:
            blockers.append(
                ShutdownBlocker(
                    code="SHUTDOWN_WITH_CREDIT_PENDING",
                    detail=(
                        f"{len(pending_credit_uids)} unsettled credit order(s) and "
                        f"{len(credit_locks)} active credit lock(s)"
                    ),
                    data={"order_uids": pending_credit_uids, "locks": credit_locks},
                )
            )

        if self._runtime_blocker_probe is not None:
            blockers.extend(self._runtime_blocker_probe())

        return ShutdownReadiness(safe=(len(blockers) == 0), blockers=tuple(blockers))

