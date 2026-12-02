"""Exponential backoff with Full Jitter and handshake stability reset (§3.7)."""

from __future__ import annotations

import random
from collections.abc import Callable


class Backoff:
    """Full-jitter exponential backoff; resets only after stable_reset_s post-handshake."""

    __slots__ = ("base", "cap", "floor", "stable_reset_s", "_rng", "attempt", "_ok_at")

    def __init__(
        self,
        *,
        base: float = 0.2,
        cap: float = 5.0,
        floor: float = 0.05,
        stable_reset_s: float = 10.0,
        rng: Callable[[], float] = random.random,
    ) -> None:
        self.base = base
        self.cap = cap
        self.floor = floor
        self.stable_reset_s = stable_reset_s
        self._rng = rng
        self.attempt: int = 0
        self._ok_at: float | None = None

    def next_delay(self) -> float:
        d = min(self.cap, float(self.base * (2**self.attempt)))
        self.attempt += 1
        return float(max(self.floor, self._rng() * d))

    def delay_for_error(self, code: str, *, retry_after_ms: int | None = None) -> float:
        if code == "E_DUPLICATE_AGENT_INSTANCE":
            return 30.0
        if code == "E_AGENT_QUARANTINED" and retry_after_ms is not None and retry_after_ms > 0:
            return retry_after_ms / 1000.0
        if code == "E_AUTH_FAILED":
            self.force_cap()
            return self.cap
        return self.next_delay()

    def force_cap(self) -> None:
        while self.base * (2**self.attempt) < self.cap:
            self.attempt += 1

    def on_handshake_ok(self, now_mono: float) -> None:
        self._ok_at = now_mono

    def on_disconnect(self) -> None:
        self._ok_at = None

    def maybe_reset(self, now_mono: float) -> bool:
        if self._ok_at is not None and (now_mono - self._ok_at) >= self.stable_reset_s:
            self.attempt = 0
            return True
        return False

    def reset(self) -> None:
        self.attempt = 0
        self._ok_at = None


class MicroBackoff:
    """Small non-jittered backoff for ZMQ writer EAGAIN (0.5ms -> 10ms)."""

    __slots__ = ("_base", "_cap", "_cur")

    def __init__(self, base: float = 0.0005, cap: float = 0.010) -> None:
        self._base = base
        self._cap = cap
        self._cur = base

    def next(self) -> float:
        d = self._cur
        self._cur = min(self._cap, self._cur * 2.0)
        return d

    def reset(self) -> None:
        self._cur = self._base
