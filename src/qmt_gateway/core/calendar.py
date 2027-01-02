"""Three-state trading calendar and market phase windows (§7.2, B2).

Precedence: weekend (non-trading) > official calendar synced from the exchange (``exchange_calendar``) > direct
Agent ``get_trading_dates(SH, D-14, D)`` query (bypassing RefDataHub's 1h empty-list cache) for days the former does
not cover. Empty list, RPC failure, or only dates strictly earlier than ``D`` evaluate to ``UNKNOWN`` (``None``),
which blocks new orders fail-closed and retries every 60s with a ``CALENDAR_UNKNOWN`` alert.
"""

from __future__ import annotations

import datetime
import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import CalendarConfig
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.exchange_calendar import ExchangeCalendar

log = logging.getLogger("qmt_gateway.core.calendar")

MarketPhase = Literal["PRE_OPEN", "OPEN", "LUNCH_BREAK", "POST_CLOSE", "CLOSED", "UNKNOWN"]


class CalendarRpcCaller(Protocol):
    async def __call__(
        self,
        agent_id: str,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float | None = None,
    ) -> dict[str, Any]: ...

_RANGE_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)-([01]\d|2[0-3]):([0-5]\d)$")
RETRY_UNKNOWN_INTERVAL_S = 60.0
QUERY_LOOKBACK_DAYS = 14
QUERY_TIMEOUT_S = 5.0


@dataclass(frozen=True, slots=True)
class EffectiveCalendar:
    """Snapshot exposed to Rule 0 and future B6 ``get_session_policy`` RPC."""

    trading_day: str
    is_trading_day: bool | None
    order_windows: tuple[str, ...]
    no_cancel_windows: tuple[str, ...]
    ts_us: int


def _parse_windows(ranges: list[str]) -> tuple[tuple[int, int], ...]:
    parsed: list[tuple[int, int]] = []
    for item in ranges:
        m = _RANGE_RE.match(item)
        if not m:
            continue
        start = int(m.group(1)) * 60 + int(m.group(2))
        end = int(m.group(3)) * 60 + int(m.group(4))
        if start < end:
            parsed.append((start, end))
    parsed.sort()
    return tuple(parsed)


def _normalize_date_str(raw: object) -> str | None:
    if isinstance(raw, int):
        s = str(raw)
        if len(s) == 8 and s.isdigit():
            return s
        # Millisecond or second unix timestamp from QMT
        if raw > 1_000_000_000_000:
            dt = datetime.datetime.fromtimestamp(raw / 1000.0, tz=datetime.timezone(datetime.timedelta(hours=8)))
            return dt.strftime("%Y%m%d")
        if raw > 1_000_000_000:
            dt = datetime.datetime.fromtimestamp(raw, tz=datetime.timezone(datetime.timedelta(hours=8)))
            return dt.strftime("%Y%m%d")
        return None
    if isinstance(raw, str):
        digits = raw.strip().replace("-", "").replace("/", "")
        if len(digits) == 8 and digits.isdigit():
            return digits
    return None


class TradingCalendar:
    """Three-state trading calendar: ``True`` (trading day), ``False`` (non-trading), ``None`` (unknown)."""

    def __init__(
        self,
        config: CalendarConfig,
        *,
        clock: Clock | None = None,
        alerts: AlertSink | None = None,
        rpc_caller: CalendarRpcCaller | None = None,
        source_selector: Callable[[], str | None] | None = None,
        spawn: Callable[[Awaitable[Any], str], Any] | None = None,
        should_enforce: Callable[[], bool] | None = None,
        exchange: ExchangeCalendar | None = None,
    ) -> None:
        self.config = config
        self._exchange = exchange
        self._clock = clock or SystemClock()
        self._alerts = alerts
        self._rpc_caller = rpc_caller
        self._source_selector = source_selector
        self._spawn = spawn
        self._should_enforce = should_enforce

        self._order_windows_str: tuple[str, ...] = tuple(config.order_windows)
        self._no_cancel_windows_str: tuple[str, ...] = tuple(config.no_cancel_windows)
        self._order_windows: tuple[tuple[int, int], ...] = _parse_windows(config.order_windows)
        self._no_cancel_windows: tuple[tuple[int, int], ...] = _parse_windows(config.no_cancel_windows)

        # Broker-confirmed trading days (only populated from valid non-empty broker responses, never empty lists!)
        self._confirmed_trading_days: set[str] = set()
        # Days definitively confirmed closed by a broker response containing dates strictly after that day
        self._confirmed_closed_days: set[str] = set()
        self._revision = 0  # goes up with every change of the two sets
        self._next_retry_mono: float = 0.0
        self._refresh_inflight: bool = False
        self._alerted_unknown_days: set[str] = set()

    def bind_agent_bridge(
        self,
        *,
        rpc_caller: CalendarRpcCaller,
        source_selector: Callable[[], str | None],
        spawn: Callable[[Awaitable[Any], str], Any] | None = None,
        should_enforce: Callable[[], bool] | None = None,
    ) -> None:
        self._rpc_caller = rpc_caller
        self._source_selector = source_selector
        self._spawn = spawn
        if should_enforce is not None:
            self._should_enforce = should_enforce

    @property
    def revision(self) -> tuple[int, int]:
        """Changes whenever an answer of ``is_trading_day`` may have changed; for caches built on those answers."""
        return self._revision, self._exchange.revision if self._exchange is not None else 0

    def is_trading_day(self, day: str | None = None) -> bool | None:
        """Synchronous three-state trading-day lookup: True / False / None (unknown)."""
        d = day if day is not None else self._clock.trading_day()
        # 1. Weekends are non-trading days
        try:
            dt = datetime.datetime.strptime(d, "%Y%m%d").date()
        except ValueError:
            return None
        if dt.weekday() >= 5:
            return False
        # 2. The exchange's own calendar decides every day it covers
        official = self._exchange.is_open(d) if self._exchange is not None else None
        if official is not None:
            return official
        # 3. Broker-confirmed knowledge (empty responses are NEVER cached)
        if d in self._confirmed_trading_days:
            return True
        if d in self._confirmed_closed_days:
            return False
        return None

    def is_in_order_window(self, dt: datetime.datetime | None = None) -> bool:
        """Left-closed, right-open order window check (e.g. [09:15, 11:30), [13:00, 15:00))."""
        now = dt if dt is not None else self._clock.now_dt()
        mins = now.hour * 60 + now.minute
        return any(s <= mins < e for s, e in self._order_windows)

    def is_in_no_cancel_window(self, dt: datetime.datetime | None = None) -> bool:
        """Left-closed, right-open no-cancel window check (e.g. [09:20, 09:25), [14:57, 15:00))."""
        now = dt if dt is not None else self._clock.now_dt()
        mins = now.hour * 60 + now.minute
        return any(s <= mins < e for s, e in self._no_cancel_windows)

    def market_phase(self, dt: datetime.datetime | None = None) -> MarketPhase:
        now = dt if dt is not None else self._clock.now_dt()
        day = now.strftime("%Y%m%d")
        td = self.is_trading_day(day)
        if td is None:
            return "UNKNOWN"
        if td is False:
            return "CLOSED"
        if not self._order_windows:
            return "CLOSED"
        mins = now.hour * 60 + now.minute
        if any(s <= mins < e for s, e in self._order_windows):
            return "OPEN"
        first_open = self._order_windows[0][0]
        last_close = self._order_windows[-1][1]
        if mins < first_open:
            return "PRE_OPEN"
        if mins >= last_close:
            return "POST_CLOSE"
        return "LUNCH_BREAK"

    def can_place_order(self, dt: datetime.datetime | None = None) -> tuple[bool, str]:
        """Return ``(allowed, reason)`` for Gateway Rule 0 (`E_MARKET_CLOSED` when False)."""
        now = dt if dt is not None else self._clock.now_dt()
        day = now.strftime("%Y%m%d")
        td = self.is_trading_day(day)
        if td is False:
            return False, f"non-trading day ({day})"
        if td is None:
            return False, f"trading calendar unknown ({day})"
        if not self.is_in_order_window(now):
            return False, f"outside order_windows ({now.strftime('%H:%M')})"
        return True, ""

    def effective_calendar(self, dt: datetime.datetime | None = None) -> EffectiveCalendar:
        now = dt if dt is not None else self._clock.now_dt()
        day = now.strftime("%Y%m%d")
        return EffectiveCalendar(
            trading_day=day,
            is_trading_day=self.is_trading_day(day),
            order_windows=self._order_windows_str,
            no_cancel_windows=self._no_cancel_windows_str,
            ts_us=self._clock.now_us(),
        )

    async def refresh(self, day: str | None = None) -> bool | None:
        """Directly query Agent ``get_trading_dates('SH', D-14, D)`` (never caches empty/failed responses)."""
        d = day if day is not None else self._clock.trading_day()
        known = self.is_trading_day(d)
        if known is not None:
            return known
        if self._rpc_caller is None or self._source_selector is None:
            self._note_unknown(d, "no calendar rpc bridge")
            return None
        agent_id = self._source_selector()
        if not agent_id:
            self._note_unknown(d, "no available agent")
            return None

        target_date = datetime.datetime.strptime(d, "%Y%m%d").date()
        start_d = (target_date - datetime.timedelta(days=QUERY_LOOKBACK_DAYS)).strftime("%Y%m%d")
        self._refresh_inflight = True
        try:
            resp = await self._rpc_caller(
                agent_id,
                "get_trading_dates",
                {"market": "SH", "start_date": start_d, "end_date": d},
                timeout_s=QUERY_TIMEOUT_S,
            )
        except Exception as exc:
            self._note_unknown(d, f"rpc failed: {exc}")
            return None
        finally:
            self._refresh_inflight = False

        raw_dates = resp.get("dates") if isinstance(resp, dict) else None
        if not isinstance(raw_dates, list) or not raw_dates:
            # Never cache an empty list!
            self._note_unknown(d, "empty trading dates returned by broker")
            return None

        parsed: set[str] = set()
        for item in raw_dates:
            norm = _normalize_date_str(item)
            if norm is not None:
                parsed.add(norm)
        if not parsed:
            self._note_unknown(d, "unparseable trading dates returned by broker")
            return None

        max_returned = max(parsed)
        if max_returned < d:
            # Per §7.2: only dates strictly earlier than D -> unknown (retry every 60s + alert).
            self._note_unknown(d, f"latest broker trading date {max_returned} < {d}")
            return None

        if not parsed <= self._confirmed_trading_days:
            self._confirmed_trading_days |= parsed
            self._revision += 1
        if d in parsed:
            return True
        # Broker returned at least one trading date strictly after d, and d is absent -> confirmed holiday/closed.
        if d not in self._confirmed_closed_days:
            self._confirmed_closed_days.add(d)
            self._revision += 1
        return False

    def _note_unknown(self, day: str, reason: str) -> None:
        now_m = self._clock.mono()
        self._next_retry_mono = now_m + RETRY_UNKNOWN_INTERVAL_S
        if self._alerts is not None and day not in self._alerted_unknown_days:
            self._alerted_unknown_days.clear()
            self._alerted_unknown_days.add(day)
            self._alerts.emit(
                "CALENDAR_UNKNOWN",
                level="WARNING",
                msg=f"trading calendar unknown for {day}: {reason}",
                data={"trading_day": day, "reason": reason},
            )

    def tick(self) -> None:
        """Periodic 60s retry when Rule 0 is active, today's status is unknown, and an agent is available."""
        if self._refresh_inflight or self._spawn is None or self._source_selector is None:
            return
        if self._should_enforce is not None and not self._should_enforce():
            return
        if self._exchange is not None and not self._exchange.settled():
            return
        today = self._clock.trading_day()
        if self.is_trading_day(today) is not None:
            return
        if self._source_selector() is None:
            return
        now_m = self._clock.mono()
        if now_m < self._next_retry_mono:
            return
        self._next_retry_mono = now_m + RETRY_UNKNOWN_INTERVAL_S
        self._spawn(self.refresh(today), f"calendar-refresh-{today}")
