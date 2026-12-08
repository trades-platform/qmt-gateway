"""Connection admission: tickets, preauth flood protection and bounded auth-fail banning (§3.6, design D8).

One :class:`ConnectionLimiter` instance is one admission pool (Agent link, northbound ``local``, northbound
``remote``); pools never share state. Every accepted connection owns exactly one :class:`AdmissionTicket` whose
release takes effect exactly once and only decrements the per-source count it actually incremented.
"""

from __future__ import annotations

import ipaddress
from collections import OrderedDict, deque
from dataclasses import dataclass

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.transport.spi import normalize_ip

PURGE_PER_INSERT = 64
PURGE_PER_TICK = 1024
ADMISSION_CLOSED = "admission_closed"


@dataclass(slots=True)
class AdmissionTicket:
    """Per-connection admission record; the connection owner releases it (idempotent)."""

    counted_key: str | None  # key counted for per-source limits and bans; None = trusted-proxy exempt phase
    listener: str | None = None
    authenticated: bool = False
    released: bool = False


class ConnectionLimiter:
    """Tracks total, preauth, per-listener preauth and per-source counts plus bounded auth-failure bans."""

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
        max_preauth_per_listener: int | None = None,
        ipv6_prefix_bucket: bool = False,
        max_tracked_sources: int = 16384,
        per_source_reason: str = "max_per_ip",
    ) -> None:
        self.max_total = max_total
        self.max_preauth = max_preauth
        self.max_per_ip = max_per_ip
        self.ban_max_failures = ban_max_failures
        self.ban_window_s = ban_window_s
        self.ban_duration_s = ban_duration_s
        self.max_preauth_per_listener = max_preauth_per_listener
        self.ipv6_prefix_bucket = ipv6_prefix_bucket
        self.max_tracked_sources = max(1, max_tracked_sources)
        self.per_source_reason = per_source_reason
        self._clock = clock or SystemClock()
        # Admission switch: False rejects every admit()/try_accept() with "admission_closed" (D20 start/stop fence).
        self.admission_open: bool = True

        self._total: int = 0
        self._preauth: int = 0
        self._per_ip: dict[str, int] = {}
        self._preauth_by_listener: dict[str, int] = {}
        # LRU by last update (head = least recently updated failure bucket).
        self._failures: OrderedDict[str, deque[float]] = OrderedDict()
        # Insertion order == expiry order (constant ban duration): head = earliest expiry.
        self._banned_until: OrderedDict[str, float] = OrderedDict()
        self._last_tick_purge: float | None = None
        self.purged_total: int = 0
        self.rejected_counts: dict[str, int] = {}

    # ------------------------------------------------------------------ keys & bans

    def bucket(self, ip_or_key: str) -> str:
        """Source bucket: IPv4-mapped -> IPv4; non-loopback IPv6 -> its /64 when prefix bucketing is enabled."""
        key = normalize_ip(ip_or_key)
        if not self.ipv6_prefix_bucket:
            return key
        try:
            addr = ipaddress.ip_address(key)
        except ValueError:
            return key
        if isinstance(addr, ipaddress.IPv6Address) and not addr.is_loopback:
            return str(ipaddress.IPv6Network(f"{key}/64", strict=False))
        return key

    def is_banned(self, ip: str) -> bool:
        key = self.bucket(ip)
        until = self._banned_until.get(key)
        if until is None:
            return False
        if self._clock.mono() >= until:
            self._banned_until.pop(key, None)
            return False
        return True

    # ------------------------------------------------------------------ ticket API

    def admit(self, key: str, *, exempt: bool = False, listener: str | None = None) -> AdmissionTicket | str:
        """Admit a new connection; returns its ticket or the rejection reason (counted in ``rejected_counts``).

        ``exempt=True`` is only for a peer matched by *this connection's listener* ``proxy.trusted``: it counts
        towards total/preauth/per-listener but skips the ban check and the per-source count."""
        reason = self._admit_check(key, exempt=exempt, listener=listener)
        if reason is not None:
            self._count_reject(reason)
            return reason
        bkey = None if exempt else self.bucket(key)
        self._total += 1
        self._preauth += 1
        if listener is not None:
            self._preauth_by_listener[listener] = self._preauth_by_listener.get(listener, 0) + 1
        if bkey is not None:
            self._per_ip[bkey] = self._per_ip.get(bkey, 0) + 1
        return AdmissionTicket(counted_key=bkey, listener=listener)

    def _admit_check(self, key: str, *, exempt: bool, listener: str | None) -> str | None:
        if not self.admission_open:
            return ADMISSION_CLOSED
        bkey = self.bucket(key)
        if not exempt and self.is_banned(bkey):
            return "banned"
        if self._total >= self.max_total:
            return "max_total"
        if self._preauth >= self.max_preauth:
            return "max_preauth"
        cap = self.max_preauth_per_listener
        if listener is not None and cap is not None and self._preauth_by_listener.get(listener, 0) >= cap:
            return "max_preauth_listener"
        if not exempt and self._per_ip.get(bkey, 0) >= self.max_per_ip:
            return self.per_source_reason
        return None

    def rebind(self, t: AdmissionTicket, new_key: str) -> str | None:
        """Re-key a ticket (trusted-proxy effective IP). None = success; otherwise "banned"/per-source reason.

        Ban and per-source checks run on the new key first; counts change only on success."""
        if t.released:
            return "released"
        bkey = self.bucket(new_key)
        if self.is_banned(bkey):
            return "banned"
        if t.counted_key == bkey:
            return None
        if self._per_ip.get(bkey, 0) >= self.max_per_ip:
            return self.per_source_reason
        self._dec_source(t.counted_key)
        self._per_ip[bkey] = self._per_ip.get(bkey, 0) + 1
        t.counted_key = bkey
        return None

    def mark_authenticated(self, t: AdmissionTicket | None = None) -> None:
        """Leave PREAUTH (idempotent per ticket). ``None`` keeps the Phase 1 untracked behaviour (ZMQ link)."""
        if t is None:
            if self._preauth > 0:
                self._preauth -= 1
            return
        if t.authenticated or t.released:
            return
        t.authenticated = True
        self._dec_preauth(t.listener)

    def release(self, t: AdmissionTicket | str, *, was_authenticated: bool = False) -> None:
        """Release a ticket exactly once. A ``str`` argument is the Phase 1 ``release(ip, was_authenticated=)``."""
        if isinstance(t, str):
            if self._total > 0:
                self._total -= 1
            if not was_authenticated and self._preauth > 0:
                self._preauth -= 1
            self._dec_source(self.bucket(t))
            return
        if t.released:
            return
        t.released = True
        if self._total > 0:
            self._total -= 1
        if not t.authenticated:
            self._dec_preauth(t.listener)
        self._dec_source(t.counted_key)

    def try_accept(self, ip: str) -> tuple[bool, str]:
        """Phase 1 compatibility wrapper (Agent link / ZMQ): admit without a ticket object."""
        res = self.admit(ip)
        if isinstance(res, str):
            return False, res
        return True, ""

    def _dec_preauth(self, listener: str | None) -> None:
        if self._preauth > 0:
            self._preauth -= 1
        if listener is not None:
            cur = self._preauth_by_listener.get(listener, 0)
            if cur <= 1:
                self._preauth_by_listener.pop(listener, None)
            else:
                self._preauth_by_listener[listener] = cur - 1

    def _dec_source(self, key: str | None) -> None:
        if key is None:
            return
        cur = self._per_ip.get(key, 0)
        if cur <= 1:
            self._per_ip.pop(key, None)
        else:
            self._per_ip[key] = cur - 1

    # ------------------------------------------------------------------ failures (bounded, amortized cleanup)

    def record_auth_failure(self, ip: str) -> bool:
        """Record an authentication failure (incl. timeouts). Returns True if the source is newly banned."""
        now = self._clock.mono()
        key = self.bucket(ip)
        self._purge(PURGE_PER_INSERT, now)
        dq = self._failures.get(key)
        if dq is None:
            if len(self._failures) >= self.max_tracked_sources:
                self._failures.popitem(last=False)
            dq = deque()
            self._failures[key] = dq
        else:
            self._failures.move_to_end(key)
        cutoff = now - self.ban_window_s
        while dq and dq[0] < cutoff:
            dq.popleft()
        dq.append(now)
        if len(dq) < self.ban_max_failures:
            return False
        del self._failures[key]
        if key in self._banned_until:
            del self._banned_until[key]
        elif len(self._banned_until) >= self.max_tracked_sources:
            self._banned_until.popitem(last=False)
        self._banned_until[key] = now + self.ban_duration_s
        return True

    def tick(self, now_mono: float | None = None) -> int:
        """Periodic bounded cleanup: at most PURGE_PER_TICK expired entries per second."""
        now = self._clock.mono() if now_mono is None else now_mono
        last = self._last_tick_purge
        if last is not None and now - last < 1.0:
            return 0
        self._last_tick_purge = now
        return self._purge(PURGE_PER_TICK, now)

    def _purge(self, budget: int, now: float) -> int:
        n = 0
        cutoff = now - self.ban_window_s
        failures = self._failures
        while n < budget and failures:
            head = next(iter(failures.values()))
            if head and head[-1] >= cutoff:
                break
            failures.popitem(last=False)
            n += 1
        bans = self._banned_until
        while n < budget and bans:
            if next(iter(bans.values())) > now:
                break
            bans.popitem(last=False)
            n += 1
        self.purged_total += n
        return n

    def _count_reject(self, reason: str) -> None:
        self.rejected_counts[reason] = self.rejected_counts.get(reason, 0) + 1

    # ------------------------------------------------------------------ introspection

    @property
    def total_connections(self) -> int:
        return self._total

    @property
    def preauth_connections(self) -> int:
        return self._preauth

    def preauth_for_listener(self, listener: str) -> int:
        return self._preauth_by_listener.get(listener, 0)

    def source_count(self, key: str) -> int:
        return self._per_ip.get(self.bucket(key), 0)

    @property
    def tracked_failures(self) -> int:
        return len(self._failures)

    @property
    def tracked_bans(self) -> int:
        return len(self._banned_until)
