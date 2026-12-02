"""Connection limits, preauth flood protection, and auth-fail IP banning (§3.6)."""

from __future__ import annotations

from collections import deque

from qmt_gateway.clock import Clock, SystemClock


class ConnectionLimiter:
    """Tracks total, preauth, per-IP connection counts and temporary auth-failure bans."""

    def __init__(
        self,
        *,
        max_total: int = 256,
        max_preauth: int = 32,
        max_per_ip: int = 16,
        ban_max_failures: int = 5,
        ban_window_s: float = 60.0,
        ban_duration_s: float = 300.0,
        clock: Clock | None = None,
    ) -> None:
        self.max_total = max_total
        self.max_preauth = max_preauth
        self.max_per_ip = max_per_ip
        self.ban_max_failures = ban_max_failures
        self.ban_window_s = ban_window_s
        self.ban_duration_s = ban_duration_s
        self._clock = clock or SystemClock()

        self._total: int = 0
        self._preauth: int = 0
        self._per_ip: dict[str, int] = {}
        self._failures: dict[str, deque[float]] = {}
        self._banned_until: dict[str, float] = {}
        self.rejected_counts: dict[str, int] = {}

    def is_banned(self, ip: str) -> bool:
        now = self._clock.mono()
        until = self._banned_until.get(ip)
        if until is None:
            return False
        if now >= until:
            self._banned_until.pop(ip, None)
            return False
        return True

    def try_accept(self, ip: str) -> tuple[bool, str]:
        """Attempt to admit a new incoming connection. Returns (allowed, reject_reason)."""
        if self.is_banned(ip):
            self._count_reject("banned")
            return False, "banned"
        if self._total >= self.max_total:
            self._count_reject("max_total")
            return False, "max_total"
        if self._preauth >= self.max_preauth:
            self._count_reject("max_preauth")
            return False, "max_preauth"
        if self._per_ip.get(ip, 0) >= self.max_per_ip:
            self._count_reject("max_per_ip")
            return False, "max_per_ip"

        self._total += 1
        self._preauth += 1
        self._per_ip[ip] = self._per_ip.get(ip, 0) + 1
        return True, ""

    def mark_authenticated(self) -> None:
        if self._preauth > 0:
            self._preauth -= 1

    def release(self, ip: str, *, was_authenticated: bool) -> None:
        if self._total > 0:
            self._total -= 1
        if not was_authenticated and self._preauth > 0:
            self._preauth -= 1
        cur = self._per_ip.get(ip, 0)
        if cur <= 1:
            self._per_ip.pop(ip, None)
        else:
            self._per_ip[ip] = cur - 1

    def record_auth_failure(self, ip: str) -> bool:
        """Record an authentication failure (including auth timeout). Returns True if IP is newly banned."""
        now = self._clock.mono()
        dq = self._failures.setdefault(ip, deque())
        cutoff = now - self.ban_window_s
        while dq and dq[0] < cutoff:
            dq.popleft()
        dq.append(now)
        if len(dq) >= self.ban_max_failures:
            self._banned_until[ip] = now + self.ban_duration_s
            dq.clear()
            return True
        return False

    def _count_reject(self, reason: str) -> None:
        self.rejected_counts[reason] = self.rejected_counts.get(reason, 0) + 1

    @property
    def total_connections(self) -> int:
        return self._total

    @property
    def preauth_connections(self) -> int:
        return self._preauth
