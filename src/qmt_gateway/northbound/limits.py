"""Northbound rate limits and southbound concurrency gates (design D16).

``core.risk.TokenBucket`` is off limits for the northbound package (import contract), so the hub carries its own
monotonic-clock token bucket here.

* :class:`SessionLimits` (one per ``NbSession``): normal and priority RPC token buckets, normal and priority in-flight
  counters, the non-RPC inbound bucket and the ``E_BUSY`` reply flood gate.
* :class:`SouthboundGate` (two per hub: ``light`` and ``heavy``): global FIFO permits for facade calls that reach an
  Agent. Waits carry a deadline on the hub clock and are resolved by :meth:`SouthboundGate.expire` from the hub
  ``tick()`` (deterministic under ``FakeClock``); a permit is held by the hub-owned task that runs the facade call
  until that call really ends.
"""

from __future__ import annotations

import asyncio
from collections import deque

from qmt_gateway.clock import Clock
from qmt_gateway.config import NbSessionConfig


class TokenBucket:
    """Classic token bucket on an injected monotonic clock (starts full)."""

    __slots__ = ("rate", "burst", "_clock", "_tokens", "_last")

    def __init__(self, rate_per_s: float, burst: float, *, clock: Clock) -> None:
        self.rate = float(rate_per_s)
        self.burst = float(burst)
        self._clock = clock
        self._tokens = float(burst)
        self._last = clock.mono()

    def _refill(self, now: float) -> None:
        elapsed = now - self._last
        if elapsed > 0:
            self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._last = now

    def try_take(self, n: float = 1.0) -> bool:
        self._refill(self._clock.mono())
        if self._tokens < n:
            return False
        self._tokens -= n
        return True

    @property
    def tokens(self) -> float:
        self._refill(self._clock.mono())
        return self._tokens


class SessionLimits:
    """Per-session limit state (one per ``NbSession``).

    In-flight counts requests whose handler has started and not yet answered: a request answered without suspending
    (database reads, trading commands) never occupies a slot, so a burst of cheap requests is limited only by the
    token buckets, while requests waiting for an Agent stay counted until their reply.
    """

    def __init__(self, cfg: NbSessionConfig, clock: Clock) -> None:
        self.cfg = cfg
        # Non-RPC inbound frames (unknown ``t``, surplus ``hb``, unmatched ``rpc_resp``); empty -> ``flood`` close.
        self.misc = TokenBucket(cfg.inbound_misc_rate_per_s, cfg.inbound_misc_burst, clock=clock)
        # ``E_BUSY`` replies generated within 1 s beyond ``rpc_burst`` -> ``flood`` close.
        self.busy_replies = TokenBucket(float(cfg.rpc_burst), float(cfg.rpc_burst), clock=clock)
        self.rpc = TokenBucket(cfg.rpc_rate_per_s, float(cfg.rpc_burst), clock=clock)
        self.priority = TokenBucket(cfg.priority_rate_per_s, float(cfg.priority_burst), clock=clock)
        self.max_inflight = cfg.max_inflight_rpcs
        self.max_inflight_priority = cfg.max_inflight_priority_rpcs
        self.inflight = 0
        self.inflight_priority = 0

    def take_misc(self) -> bool:
        return self.misc.try_take()

    def take_busy_reply(self) -> bool:
        return self.busy_replies.try_take()

    def take_rpc(self, priority: bool) -> bool:
        """One request token from the lane's bucket (``False`` -> ``E_BUSY{rate}``)."""
        return (self.priority if priority else self.rpc).try_take()

    def enter(self, priority: bool) -> bool:
        """Occupy an in-flight slot of the lane (``False`` -> ``E_BUSY{inflight}``; reading is never paused)."""
        if priority:
            if self.inflight_priority >= self.max_inflight_priority:
                return False
            self.inflight_priority += 1
            return True
        if self.inflight >= self.max_inflight:
            return False
        self.inflight += 1
        return True

    def leave(self, priority: bool) -> None:
        if priority:
            self.inflight_priority = max(0, self.inflight_priority - 1)
        else:
            self.inflight = max(0, self.inflight - 1)


class SouthboundGate:
    """Global FIFO concurrency gate (``light`` / ``heavy``) for northbound facade calls that reach an Agent.

    :meth:`release` hands the permit straight to the oldest live waiter, so a permit is never taken over by a newer
    request while older ones wait. Waits end with ``True`` (permit owned), or ``False`` once :meth:`expire` sees the
    waiter's deadline (-> ``E_BUSY{agent_busy}``).
    """

    def __init__(self, name: str, capacity: int) -> None:
        self.name = name
        self.capacity = capacity
        self.in_use = 0
        self.peak = 0
        self._waiters: deque[tuple[float, asyncio.Future[bool]]] = deque()

    @property
    def waiting(self) -> int:
        return sum(1 for _, fut in self._waiters if not fut.done())

    def _prune_head(self) -> None:
        while self._waiters and self._waiters[0][1].done():
            self._waiters.popleft()

    def try_acquire(self) -> bool:
        self._prune_head()
        if self._waiters or self.in_use >= self.capacity:
            return False
        self.in_use += 1
        self.peak = max(self.peak, self.in_use)
        return True

    async def acquire(self, deadline: float) -> bool:
        """Wait for a permit until ``deadline`` (hub monotonic clock, checked by :meth:`expire`)."""
        if self.try_acquire():
            return True
        fut: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        self._waiters.append((deadline, fut))
        try:
            return await fut
        except asyncio.CancelledError:
            if fut.done() and not fut.cancelled() and fut.result():
                self.release()  # the permit was handed over just before the waiter was cancelled
            raise

    def release(self) -> None:
        while self._waiters:
            _, fut = self._waiters.popleft()
            if not fut.done():
                fut.set_result(True)  # ownership moves to the waiter; ``in_use`` is unchanged
                return
        self.in_use = max(0, self.in_use - 1)

    def expire(self, now: float) -> int:
        """Fail every wait whose deadline has passed; returns how many waits ended."""
        n = 0
        for deadline, fut in self._waiters:
            if not fut.done() and now >= deadline:
                fut.set_result(False)
                n += 1
        if n:
            self._waiters = deque(e for e in self._waiters if not e[1].done())
        return n
