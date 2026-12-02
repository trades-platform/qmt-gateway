"""Injectable clock abstraction for deterministic time and trading-day tests."""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from datetime import date, datetime, timedelta, timezone, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def _resolve_tz(tz_name: str) -> tzinfo:
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        if tz_name in ("Asia/Shanghai", "PRC"):
            return timezone(timedelta(hours=8), name=tz_name)
        if tz_name in ("UTC", "Etc/UTC"):
            return timezone.utc
        raise


class Clock(ABC):
    """Abstract wall/monotonic clock with timezone-aware trading day helper."""

    def __init__(self, tz_name: str = "Asia/Shanghai") -> None:
        self.tz: tzinfo = _resolve_tz(tz_name)

    @abstractmethod
    def now_us(self) -> int:
        """Return Unix timestamp in microseconds (int64)."""

    @abstractmethod
    def mono(self) -> float:
        """Return monotonic seconds (float)."""

    def now_dt(self) -> datetime:
        """Return current timezone-aware datetime."""
        return datetime.fromtimestamp(self.now_us() / 1_000_000, tz=self.tz)

    def trading_date(self) -> date:
        """Return current trading date in configured timezone."""
        return self.now_dt().date()

    def trading_day(self) -> str:
        """Return current trading day as YYYYMMDD string."""
        return self.trading_date().strftime("%Y%m%d")


class SystemClock(Clock):
    """Production clock backed by time.time_ns and time.perf_counter."""

    def now_us(self) -> int:
        return time.time_ns() // 1_000

    def mono(self) -> float:
        return time.perf_counter()


class FakeClock(Clock):
    """Deterministic controllable clock for unit/component/e2e tests."""

    def __init__(
        self,
        *,
        now_us: int | None = None,
        mono: float = 1000.0,
        tz_name: str = "Asia/Shanghai",
    ) -> None:
        super().__init__(tz_name=tz_name)
        if now_us is None:
            # Default: 2026-12-02 09:30:00 Asia/Shanghai
            dt = datetime(2026, 12, 2, 9, 30, 0, tzinfo=self.tz)
            now_us = int(dt.timestamp() * 1_000_000)
        self._now_us = now_us
        self._mono = mono

    def now_us(self) -> int:
        return self._now_us

    def mono(self) -> float:
        return self._mono

    def advance(self, seconds: float) -> None:
        self._now_us += int(round(seconds * 1_000_000))
        self._mono += seconds

    def advance_ms(self, ms: int) -> None:
        self._now_us += ms * 1_000
        self._mono += ms / 1000.0

    def set_dt(self, dt: datetime) -> None:
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=self.tz)
        self._now_us = int(dt.timestamp() * 1_000_000)

    def set_now_us(self, now_us: int) -> None:
        self._now_us = now_us

    def set_mono(self, mono: float) -> None:
        self._mono = mono
