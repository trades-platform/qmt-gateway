"""Per-principal constant-time authentication and flap quarantine tracker (§4.4.2, §4.4.4)."""

from __future__ import annotations

import hmac
import secrets
from collections import deque
from collections.abc import Mapping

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
