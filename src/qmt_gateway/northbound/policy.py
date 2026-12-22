"""Disconnect and startup-grace cancel policy (design D15; doc/design.md §20.10).

One small state machine per strategy (``state(sid)``)::

    idle ──activation──▶ active ──last ACTIVE session closed (normal/revoked, not stopping)──▶ grace | offline
    [*] ──admission opens with in-scope open orders (cancel_on_disconnect)──▶ startup_grace
    grace | startup_grace ──activation entry with now < deadline──▶ active            (timer cancelled)
    grace | startup_grace ──first tick() or activation entry with now >= deadline──▶ decided ──▶ active
    grace | startup_grace ──begin_shutdown()──▶ idle                                  (disarmed, no decision)

The absolute ``clock.mono()`` deadline is the single criterion: whichever of the first ``tick()`` with
``now >= deadline`` and the strategy's next activation entry (``settle_expired`` with the D12 commit-point ``now``,
called before the new session is activated; ``now == deadline`` counts as expired) comes first decides
synchronously, after re-checking that the strategy has no ACTIVE session. The decision calls the synchronous facade
``cancel_orders_on_disconnect`` (frozen order set, restricted ``allowed_accounts`` context, per-order
``existing/sent/deferred/skipped{code}`` read after ``after_commit_io``; it also writes the ``DISCONNECT_CANCEL``
audit row) and raises ``STRATEGY_DISCONNECT_CANCEL``. A decision is irrevocable: later reconnects do not withdraw the
committed cancel intents. Without ``cancel_on_disconnect`` the last close only raises ``STRATEGY_OFFLINE``.
``PREAUTH*`` connections never count as reconnected. ``begin_shutdown`` disarms every timer and suppresses all later
timers, decisions and ``STRATEGY_OFFLINE`` alerts.
"""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import E_INTERNAL
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.session import POLICY_TERMINAL_KINDS
from qmt_gateway.service import ConfigGeneration

if TYPE_CHECKING:
    from qmt_gateway.northbound.session import NbSession
    from qmt_gateway.service import DisconnectCancelReport, GatewayService

log = logging.getLogger("qmt_gateway.northbound.policy")

PolicyState = Literal["idle", "active", "grace", "startup_grace", "offline", "decided"]
GraceKind = Literal["disconnect", "startup"]
DecisionTrigger = Literal["tick", "activation"]

ST_IDLE: PolicyState = "idle"
ST_ACTIVE: PolicyState = "active"
ST_GRACE: PolicyState = "grace"
ST_STARTUP_GRACE: PolicyState = "startup_grace"
ST_OFFLINE: PolicyState = "offline"
ST_DECIDED: PolicyState = "decided"

INTROSPECTION_MAX = 256


@dataclass(frozen=True, slots=True)
class GraceTimer:
    """One armed grace period: ``deadline = armed_mono + grace`` (``clock.mono()`` seconds)."""

    strategy_id: str
    kind: GraceKind
    armed_mono: float
    deadline: float


@dataclass(frozen=True, slots=True)
class DisconnectDecision:
    """One executed expiry decision (``report`` is None when the facade call failed; ``error`` is its code)."""

    strategy_id: str
    kind: GraceKind
    trigger: DecisionTrigger
    deadline: float
    now: float
    report: DisconnectCancelReport | None
    error: str | None = None


class DisconnectPolicy:
    """Grace timers and cancel decisions of the northbound hub (all hooks are synchronous)."""

    def __init__(
        self,
        service: GatewayService,
        cfg: GatewayConfig,
        *,
        is_active: Callable[[str], bool],
        get_generation: Callable[[], ConfigGeneration] | None = None,
    ) -> None:
        self.service = service
        self.cfg = cfg
        self._is_active = is_active
        self._get_generation: Callable[[], ConfigGeneration] = (
            get_generation if get_generation is not None else (lambda: ConfigGeneration.from_legacy_config(cfg))
        )
        self._timers: dict[str, GraceTimer] = {}
        self._states: dict[str, PolicyState] = {}
        self._stopping = False
        self._startup_armed = False
        # Introspection (tests / operations), bounded to the most recent INTROSPECTION_MAX entries: strategy ids decided
        # in order, executed decisions, armed timers.
        self.decisions: deque[str] = deque(maxlen=INTROSPECTION_MAX)
        self.history: deque[DisconnectDecision] = deque(maxlen=INTROSPECTION_MAX)
        self.armed: deque[GraceTimer] = deque(maxlen=INTROSPECTION_MAX)

    @property
    def stopping(self) -> bool:
        return self._stopping

    def deadline(self, sid: str) -> float | None:
        timer = self._timers.get(sid)
        return None if timer is None else timer.deadline

    def timer(self, sid: str) -> GraceTimer | None:
        return self._timers.get(sid)

    def state(self, sid: str) -> PolicyState:
        return self._states.get(sid, ST_IDLE)

    def active_grace_sids(self) -> list[str]:
        """Return strategy IDs currently inside a disconnect or startup grace window."""
        return sorted(self._timers.keys())

    # ---- hooks called by the hub

    def settle_expired(self, sid: str, now: float) -> bool:
        """Activation entry (D9 step 6 ③): called with the D12 commit-point ``now`` before the new session is
        activated. An expired timer (``now >= deadline``) is decided first, an unexpired one is cancelled.
        Returns True when a cancel decision was executed."""
        timer = self._timers.pop(sid, None)
        if timer is None or self._stopping:
            return False
        if now < timer.deadline:
            log.info("disconnect grace cancelled by reconnect strategy=%s kind=%s", sid, timer.kind)
            return False
        if self._is_active(sid):
            log.warning("expired disconnect grace dropped: strategy=%s already has an ACTIVE session", sid)
            return False
        return self._decide(timer, now, "activation")

    def on_session_active(self, sid: str, now: float) -> None:
        self._timers.pop(sid, None)  # settle_expired already consumed it; defensive against a failed settle
        self._states[sid] = ST_ACTIVE

    def on_session_closed(self, session: NbSession, now: float) -> None:
        """Last ACTIVE session of a strategy closed (the hub guarantees terminal_kind normal/revoked, no other ACTIVE
        session and not stopping; re-checked here). Replaced/superseded/server_stop closes never get here."""
        sid = session.strategy_id
        if self._stopping or sid is None or session.terminal_kind not in POLICY_TERMINAL_KINDS:
            return
        if self._is_active(sid):
            return
        st = self._get_generation().published_strategies.get(sid)
        if st is None:
            return
        if not st.cancel_on_disconnect:
            self._states[sid] = ST_OFFLINE
            self._alert(
                "STRATEGY_OFFLINE",
                "WARNING",
                "strategy offline",
                {"strategy_id": sid, "terminal_kind": session.terminal_kind},
            )
            return
        if sid in self._timers:
            return  # one timer per offline period: never re-armed or extended
        self._arm(sid, "disconnect", now, st.disconnect_grace_ms / 1000.0)

    def tick(self, now: float) -> None:
        if self._stopping or not self._timers:
            return
        due = sorted((t for t in self._timers.values() if now >= t.deadline), key=lambda t: (t.deadline, t.strategy_id))
        for timer in due:
            sid = timer.strategy_id
            if self._timers.get(sid) is not timer:
                continue
            del self._timers[sid]
            if self._is_active(sid):
                log.warning("expired disconnect grace dropped: strategy=%s already has an ACTIVE session", sid)
                self._states[sid] = ST_ACTIVE
                continue
            self._decide(timer, now, "tick")

    def begin_shutdown(self) -> None:
        """Stop fence (D20, idempotent): disarm every timer without deciding; later hooks are no-ops."""
        self._stopping = True
        for sid in self._timers:
            self._states[sid] = ST_IDLE
        self._timers.clear()

    def arm_startup_grace(self, now: float) -> None:
        """Called once right before admission opens (``now`` = the admission-open instant): every
        ``cancel_on_disconnect`` strategy with non-terminal orders inside its configured accounts gets
        ``now + startup_disconnect_grace_s``."""
        if self._stopping or self._startup_armed or self.cfg.northbound is None:
            return
        self._startup_armed = True
        scopes = {
            sid: list(st.allowed_accounts)
            for sid, st in self._get_generation().published_strategies.items()
            if st.cancel_on_disconnect
        }
        if not scopes:
            return
        grace = float(self.cfg.northbound.startup_disconnect_grace_s)
        counts = self.service.open_order_counts_by_strategy(scopes)
        for sid in sorted(scopes):
            if counts.get(sid, 0) > 0 and sid not in self._timers and not self._is_active(sid):
                self._arm(sid, "startup", now, grace)

    # ---- internals

    def _arm(self, sid: str, kind: GraceKind, now: float, grace_s: float) -> None:
        timer = GraceTimer(strategy_id=sid, kind=kind, armed_mono=now, deadline=now + grace_s)
        self._timers[sid] = timer
        self._states[sid] = ST_GRACE if kind == "disconnect" else ST_STARTUP_GRACE
        self.armed.append(timer)
        log.info("disconnect grace armed strategy=%s kind=%s grace_ms=%d", sid, kind, round(grace_s * 1000))

    def _decide(self, timer: GraceTimer, now: float, trigger: DecisionTrigger) -> bool:
        """Irrevocable decision; the facade call freezes and classifies the order set in this synchronous segment."""
        sid = timer.strategy_id
        st = self._get_generation().published_strategies.get(sid)
        if st is None:
            return False
        self._states[sid] = ST_DECIDED
        self.decisions.append(sid)
        report: DisconnectCancelReport | None = None
        error: str | None = None
        try:
            report = self.service.cancel_orders_on_disconnect(sid, list(st.allowed_accounts))
        except Exception as exc:
            error = exc.code if isinstance(exc, GatewayError) else E_INTERNAL
            log.exception("disconnect cancel decision failed strategy=%s", sid)
        self.history.append(
            DisconnectDecision(
                strategy_id=sid,
                kind=timer.kind,
                trigger=trigger,
                deadline=timer.deadline,
                now=now,
                report=report,
                error=error,
            )
        )
        base: dict[str, object] = {"strategy_id": sid, "grace": timer.kind}
        if report is None:
            self._alert(
                "STRATEGY_DISCONNECT_CANCEL", "ERROR", "strategy disconnect cancel failed", {**base, "error": error}
            )
            return True
        data = report.data()
        log.warning(
            "disconnect cancel decided strategy=%s kind=%s trigger=%s existing=%d sent=%d deferred=%d skipped=%s",
            sid,
            timer.kind,
            trigger,
            data["existing"],
            data["sent"],
            data["deferred"],
            data["skipped"],
        )
        self._alert("STRATEGY_DISCONNECT_CANCEL", "WARNING", "strategy disconnect cancel", {**base, **data})
        return True

    def _alert(self, code: str, level: str, msg: str, data: dict[str, object]) -> None:
        try:
            self.service.emit_alert(code, level=level, msg=msg, data=dict(data))
        except Exception:
            log.exception("alert emission failed")
