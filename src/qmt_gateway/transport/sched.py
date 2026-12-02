"""Dual-priority HI FIFO + LO O(1) coalescing OrderedDict scheduler (§3.9)."""

from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Callable, Iterable


class DualPriorityScheduler:
    """Application-level HI/LO scheduler that eliminates head-of-line blocking."""

    __slots__ = (
        "hi",
        "hi_bytes",
        "hi_max",
        "lo",
        "lo_max_keys",
        "coalesced",
        "lo_evicted",
        "_wake",
    )

    def __init__(
        self,
        hi_max_bytes: int,
        lo_max_keys: int,
        wake: Callable[[], None],
    ) -> None:
        self.hi: deque[bytes] = deque()
        self.hi_bytes: int = 0
        self.hi_max: int = hi_max_bytes
        self.lo: OrderedDict[str, bytes] = OrderedDict()
        self.lo_max_keys: int = lo_max_keys
        self.coalesced: int = 0
        self.lo_evicted: int = 0
        self._wake = wake

    def push_hi(self, frame: bytes) -> bool:
        """Append a HI frame. Returns False if hi_bytes exceeds hi_max (caller closes outside locks)."""
        self.hi.append(frame)
        self.hi_bytes += len(frame)
        self._wake()
        return self.hi_bytes <= self.hi_max

    def push_lo(self, key: str, frame: bytes) -> None:
        """Insert or coalesce in-place preserving queue position; evict oldest key if full."""
        if key in self.lo:
            self.coalesced += 1
        elif len(self.lo) >= self.lo_max_keys:
            if self.lo_max_keys <= 0:
                self.lo_evicted += 1
                return
            self.lo.popitem(last=False)
            self.lo_evicted += 1
        self.lo[key] = frame
        self._wake()

    def drop_lo(self, keys: Iterable[str]) -> int:
        n = 0
        for k in keys:
            if self.lo.pop(k, None) is not None:
                n += 1
        return n

    def clear_lo(self) -> None:
        self.lo.clear()

    def pop_hi(self) -> bytes | None:
        if not self.hi:
            return None
        frame = self.hi.popleft()
        self.hi_bytes -= len(frame)
        return frame

    def pop_lo(self) -> bytes | None:
        if not self.lo:
            return None
        _key, frame = self.lo.popitem(last=False)
        return frame

    def has_hi(self) -> bool:
        return bool(self.hi)

    def has_lo(self) -> bool:
        return bool(self.lo)
