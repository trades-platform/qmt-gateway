"""Per-principal constant-time authentication, flap quarantine and TCP link-churn trackers (§4.4.2, §4.4.4)."""

from __future__ import annotations

import hmac
import secrets
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field

from qmt_gateway.clock import Clock, SystemClock


class Authenticator:
    """Constant-time token verifier keyed by (kind, principal_id) with no shared tokens (INV-15)."""

    def __init__(self, tokens: Mapping[tuple[str, str], str]) -> None:
        self._tokens: dict[tuple[str, str], str] = dict(tokens)
        self._dummy: bytes = secrets.token_bytes(32)

    def verify(self, kind: str, principal_id: str, presented: str) -> bool:
        expected = self._tokens.get((kind, principal_id))
        exp_bytes = expected.encode("utf-8") if expected is not None else self._dummy
        got_bytes = presented.encode("utf-8", "surrogatepass")[:1024]
        ok = hmac.compare_digest(exp_bytes, got_bytes)
        return ok and expected is not None


class FlapTracker:
    """Tracks agent replacements/supersedes and quarantines flapping agents (§4.4.4)."""

    def __init__(
        self,
        *,
        max_replacements: int = 3,
        window_s: float = 30.0,
        quarantine_s: float = 60.0,
        clock: Clock | None = None,
    ) -> None:
        self.max_replacements = max_replacements
        self.window_s = window_s
        self.quarantine_s = quarantine_s
        self._clock = clock or SystemClock()

        self._events: dict[str, deque[float]] = {}
        self._quarantined_until: dict[str, float] = {}

    def quarantine_remaining_ms(self, agent_id: str) -> int:
        now = self._clock.mono()
        until = self._quarantined_until.get(agent_id)
        if until is None:
            return 0
        if now >= until:
            self._quarantined_until.pop(agent_id, None)
            return 0
        return max(1, int((until - now) * 1000))

    def record_replacement(self, agent_id: str) -> bool:
        """Record a replaced/superseded transition. Returns True if quarantine was triggered."""
        now = self._clock.mono()
        dq = self._events.setdefault(agent_id, deque())
        cutoff = now - self.window_s
        while dq and dq[0] < cutoff:
            dq.popleft()
        dq.append(now)
        if len(dq) >= self.max_replacements:
            self._quarantined_until[agent_id] = now + self.quarantine_s
            dq.clear()
            return True
        return False


TCP_LIKE_TRANSPORTS: frozenset[str] = frozenset({"tcp", "zmq+tcp"})
_LINK_LOSS_REASONS: frozenset[str] = frozenset({"eof", "hb_timeout", "unreachable"})


def is_link_loss(transport: str | None, reason: str) -> bool:
    """True if a registered TCP-like link ended by network-level loss (npipe / gateway-initiated closes never count)."""
    if transport not in TCP_LIKE_TRANSPORTS:
        return False
    return reason in _LINK_LOSS_REASONS or reason.startswith("conn_error:")


@dataclass(frozen=True, slots=True)
class ChurnVerdict:
    drops_in_window: int
    emit: bool  # caller emits AGENT_LINK_CHURN now
    suppress_offline: bool  # caller must NOT emit AGENT_OFFLINE for this loss
    # AGENT_OFFLINE coalesced since the previous AGENT_LINK_CHURN (running total while suppressing);
    # drained and reset when AGENT_LINK_CHURN or the next regular AGENT_OFFLINE is emitted.
    suppressed_offline: int


@dataclass(slots=True)
class _ChurnState:
    drops: deque[float] = field(default_factory=deque)
    last_alert_mono: float | None = None
    suppressed_offline: int = 0


class LinkChurnTracker:
    """Register -> short-lived loss churn on TCP-like agent links (suspected QMT utils!isAllowedIP enforcement, #7)."""

    def __init__(
        self,
        *,
        enabled: bool = True,
        threshold: int = 4,
        window_s: float = 180.0,
        short_lived_s: float = 60.0,
        cooldown_s: float = 300.0,
        clock: Clock | None = None,
    ) -> None:
        self.enabled = enabled
        self.threshold = threshold
        self.window_s = window_s
        self.short_lived_s = short_lived_s
        self.cooldown_s = cooldown_s
        self._clock = clock or SystemClock()
        self._states: dict[str, _ChurnState] = {}

    def record_loss(self, agent_id: str, *, lifetime_s: float) -> ChurnVerdict:
        if not self.enabled:
            return ChurnVerdict(drops_in_window=0, emit=False, suppress_offline=False, suppressed_offline=0)
        now = self._clock.mono()
        st = self._states.setdefault(agent_id, _ChurnState())
        cutoff = now - self.window_s
        while st.drops and st.drops[0] < cutoff:
            st.drops.popleft()
        if lifetime_s > self.short_lived_s:
            return self._settle(st, now, len(st.drops))
        st.drops.append(now)
        count = len(st.drops)
        if st.last_alert_mono is not None and (now - st.last_alert_mono) < self.cooldown_s:
            st.suppressed_offline += 1
            return ChurnVerdict(
                drops_in_window=count, emit=False, suppress_offline=True, suppressed_offline=st.suppressed_offline
            )
        if count >= self.threshold:
            st.last_alert_mono = now
            # Alerted drops must not re-trigger after cooldown when cooldown_s <= window_s.
            st.drops.clear()
            reported = st.suppressed_offline
            st.suppressed_offline = 0
            return ChurnVerdict(drops_in_window=count, emit=True, suppress_offline=True, suppressed_offline=reported)
        return self._settle(st, now, count)

    def _settle(self, st: _ChurnState, now: float, count: int) -> ChurnVerdict:
        """Caller emits a regular AGENT_OFFLINE: hand back (and reset) the offline count coalesced so far."""
        if st.last_alert_mono is not None and (now - st.last_alert_mono) >= self.cooldown_s:
            st.last_alert_mono = None
        reported = st.suppressed_offline
        st.suppressed_offline = 0
        return ChurnVerdict(drops_in_window=count, emit=False, suppress_offline=False, suppressed_offline=reported)
