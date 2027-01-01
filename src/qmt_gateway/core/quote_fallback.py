"""Cold-standby quote controller: decides when TickFlow replaces QMT quotes and when QMT takes over again.

States: ``OFF`` (not configured), ``IDLE`` -> ``SUSPECT`` (debouncing / verifying) -> ``ACTIVE`` -> ``RECOVERING`` ->
``IDLE``. In ``ACTIVE`` and ``RECOVERING`` the standby source owns the LVC and live orders are refused. The health of
the standby source is deliberately *not* a state: when it fails too, live orders must stay refused.

``tick()`` runs on the Gateway ticker and never blocks; network work happens in at most one supervision task (stall
verification or recovery) and one poll task. No standby request is sent while QMT quotes flow.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.constants import E_BUSY
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.quotes import QuoteHub, decode_quote_row_v1
from qmt_gateway.core.system_settings import TickflowFallbackConfig, TickflowFallbackSettings
from qmt_gateway.core.tickflow import (
    SOURCE_TICKFLOW,
    ConnectionTestResult,
    FallbackQuoteSource,
    ProbeRound,
    QuoteSourceError,
    SourceBatch,
    SourceErrorKind,
)
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.errors import GatewayError
from qmt_gateway.telemetry import internal_context

log = logging.getLogger("qmt_gateway.core.quote_fallback")

STARTUP_GRACE_S = 60.0  # a Gateway restarted intraday must not fail over before its Agents reconnect
VERIFY_COOLDOWN_S = 60.0
STALLED_AGENT_MEMORY_S = 300.0
RECOVERY_CHECK_S = 5.0
MAX_TRANSIENT_BACKOFF_S = 8.0
MAX_RATE_LIMIT_BACKOFF_S = 30.0
MAX_POLL_SYMBOLS = 500
VERIFY_SYMBOLS = 50
FAULT_AFTER_FAILURES = 3
TEST_MIN_INTERVAL_S = 3.0
MEASURE_DEADLINE_S = 60.0
_MAX_CLOCK_AHEAD_MS = 60_000
# Continuous auction only: quotes may legitimately stand still in call auctions and at lunch.
_CONTINUOUS_MINUTES = ((9 * 60 + 30, 11 * 60 + 30), (13 * 60, 14 * 60 + 57))

SourceFactory = Callable[[TickflowFallbackConfig, str], FallbackQuoteSource]


class FallbackState(StrEnum):
    OFF = "OFF"
    IDLE = "IDLE"
    SUSPECT = "SUSPECT"
    ACTIVE = "ACTIVE"
    RECOVERING = "RECOVERING"


_REASON_TEXT = {"link_down": "QMT 断线", "feed_stalled": "QMT 行情停更", "push_stalled": "QMT 行情推送中断"}


@dataclass(frozen=True, slots=True)
class FallbackStatus:
    mode: str  # PRIMARY_QMT | FALLBACK_TICKFLOW
    state: str
    off_reason: str | None
    active_source: str | None  # "tickflow", the serving QMT Agent id, or None when nothing serves quotes
    primary_agent_id: str | None
    reason: str | None
    since_us: int | None
    recover_remaining_ms: int | None
    trade_blocked: bool
    source_health: str  # unknown | ok | degraded | auth_failed
    last_error: str | None
    last_ok_us: int | None
    consecutive_errors: int
    covered: int
    desired: int
    depth_available: bool


@dataclass(frozen=True, slots=True)
class LatencyRun:
    rounds: tuple[ProbeRound, ...]
    wall_us: int
    stop_reason: str | None  # None = all requested rounds were sent


def _lags(old: QuoteSnapshot | None, ref: QuoteSnapshot, min_lag_ms: int) -> bool:
    """``old`` misses trades that ``ref`` shows. Timestamps alone prove nothing: they may just be refresh times."""
    if old is None or ref.exch_ts_ms - old.exch_ts_ms <= min_lag_ms:
        return False
    if old.last_e4 != ref.last_e4:
        return True
    if old.amount_e4 is None or ref.amount_e4 is None:
        return False
    return ref.amount_e4 - old.amount_e4 > max(10_000, old.amount_e4 // 10_000)


class FallbackQuoteController:
    def __init__(
        self,
        quotes: QuoteHub,
        calendar: TradingCalendar,
        alerts: AlertSink,
        *,
        source_factory: SourceFactory,
        is_agent_ready: Callable[[str], bool],
        clock: Clock,
    ) -> None:
        self._quotes = quotes
        self._calendar = calendar
        self._alerts = alerts
        self._source_factory = source_factory
        self._is_agent_ready = is_agent_ready
        self._clock = clock
        self._agents: tuple[str, ...] = tuple(quotes.config.source_agents)

        self._state = FallbackState.OFF
        self._off_reason: str | None = "disabled"
        self._config = TickflowFallbackConfig()
        self._source: FallbackQuoteSource | None = None
        self._closed = False
        self._task: asyncio.Task[None] | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._testing = False
        self._next_test_mono = 0.0

        # Failure detection
        self._started_mono = clock.mono()
        self._seen_ready = False
        self._down_since: float | None = None
        self._stall_src: str | None = None
        self._stall_anchor = clock.mono()
        self._verify_after = 0.0
        self._last_progress: float | None = None
        self._resubscribed = False
        self._stall_reported = False
        self._stalled_agents: dict[str, float] = {}

        # Current standby episode
        self._episode = 0
        self._epoch = 0
        self._reason: str | None = None
        self._since_us: int | None = None
        self._since_mono = 0.0
        self._watermark_ms = 0
        self._stall_symbols: list[str] = []
        self._recover_agent: str | None = None
        self._recover_since = 0.0
        self._next_recovery_check = 0.0
        self._next_poll = 0.0
        self._depth_enabled = True
        self._capacity_reported = False

        # Standby source health
        self._health = "unknown"
        self._last_error: str | None = None
        self._last_ok_us: int | None = None
        self._failures = 0
        self._fault_reported = False

    # ---- Public API ----

    @property
    def standby_active(self) -> bool:
        return self._state in (FallbackState.ACTIVE, FallbackState.RECOVERING)

    def trade_block(self) -> dict[str, Any] | None:
        if not self.standby_active:
            return None
        return {"reason": "quote_standby", "source": SOURCE_TICKFLOW, "since_us": self._since_us}

    def apply_settings(self, settings: TickflowFallbackSettings) -> None:
        """Take over new settings immediately. An ongoing standby episode survives any change except disabling."""
        if self._closed:
            return
        self._config = settings.config
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None
        if not settings.valid:
            off: str | None = "invalid_settings"
        elif not settings.config.enabled:
            off = "disabled"
        elif settings.api_key is None:
            off = "missing_api_key"
        elif not self._agents:
            off = "no_source_agents"
        else:
            off = None
        self._health, self._last_error, self._failures, self._fault_reported = "unknown", None, 0, False
        self._off_reason = off
        self._verify_after = 0.0
        if off is not None or settings.api_key is None:
            self._source = None
            if self.standby_active:
                self._leave_standby(None, [])
                self._emit(
                    "QUOTE_FALLBACK_DISABLED",
                    "WARNING",
                    "备用行情在使用期间被停用，实盘下单限制已解除，QMT 行情可能仍不可用。",
                    notify=True,
                )
            self._state = FallbackState.OFF
            return
        self._source = self._source_factory(settings.config, settings.api_key)
        if self._state is FallbackState.OFF:
            self._state = FallbackState.IDLE
            self._down_since = None
            self._stall_anchor = self._clock.mono()
        self._next_poll = self._clock.mono()

    def tick(self) -> None:
        if self._closed or self._state is FallbackState.OFF:
            return
        now = self._clock.mono()
        ready = [a for a in self._agents if self._is_agent_ready(a)]
        self._seen_ready = self._seen_ready or bool(ready)
        if self.standby_active:
            self._tick_standby(now, ready)
        elif not ready:
            self._tick_link_down(now)
        else:
            self._down_since = None
            self._tick_stall(now)

    async def shutdown(self) -> None:
        self._closed = True
        tasks = [t for t in (self._task, self._poll_task) if t is not None]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def status(self) -> FallbackStatus:
        primary = self._quotes.peek_source_agent()
        remaining: int | None = None
        if self._state is FallbackState.RECOVERING:
            elapsed_ms = round((self._clock.mono() - self._recover_since) * 1000)
            remaining = max(0, self._config.recover_stable_ms - elapsed_ms)
        symbols, desired = self._quotes.standby_symbols(MAX_POLL_SYMBOLS)
        return FallbackStatus(
            mode="FALLBACK_TICKFLOW" if self.standby_active else "PRIMARY_QMT",
            state=self._state.value,
            off_reason=self._off_reason,
            active_source=SOURCE_TICKFLOW if self.standby_active else primary,
            primary_agent_id=primary,
            reason=self._reason,
            since_us=self._since_us,
            recover_remaining_ms=remaining,
            trade_blocked=self.standby_active,
            source_health=self._health,
            last_error=self._last_error,
            last_ok_us=self._last_ok_us,
            consecutive_errors=self._failures,
            covered=len(self._standby_quotes(symbols)) if self.standby_active else 0,
            desired=desired,
            depth_available=self._depth_enabled,
        )

    async def test_connection(self, config: TickflowFallbackConfig, api_key: str, symbol: str) -> ConnectionTestResult:
        """Probe arbitrary settings; changes neither the state nor the LVC."""
        with self._test_slot():
            return await self._source_factory(config, api_key).test_connection(symbol)

    @contextmanager
    def _test_slot(self) -> Iterator[None]:
        """User-triggered requests to the paid API: one test at a time, spaced apart."""
        if self._testing or self._clock.mono() < self._next_test_mono:
            raise GatewayError(
                E_BUSY, "connection test is rate limited", data={"reason": "rate_limited", "retry_after_s": 3}
            )
        self._testing = True
        try:
            yield
        finally:
            self._testing = False
            self._next_test_mono = self._clock.mono() + TEST_MIN_INTERVAL_S

    async def measure_latency(
        self,
        config: TickflowFallbackConfig,
        api_key: str,
        symbols: Sequence[str],
        *,
        rounds: int,
        interval_s: float,
        cancelled: Callable[[], Awaitable[bool]],
    ) -> LatencyRun:
        """Repeat real quote/depth requests; stops early when more requests cannot tell anything new."""
        with self._test_slot():
            source = self._source_factory(config, api_key)
            results: list[ProbeRound] = []
            with_depth, failures = True, 0
            t0 = time.perf_counter()
            stop: str | None = None
            while len(results) < rounds:
                if results:
                    await asyncio.sleep(interval_s)
                if await cancelled():
                    stop = "cancelled"
                    break
                if time.perf_counter() - t0 > MEASURE_DEADLINE_S:
                    stop = "deadline"
                    break
                res = await source.probe(symbols, with_depth=with_depth)
                results.append(res)
                with_depth = with_depth and res.depth_error is not SourceErrorKind.PERMISSION
                failures = failures + 1 if res.quote_error is not None else 0
                if SourceErrorKind.RATE_LIMITED in (res.quote_error, res.depth_error):
                    stop = SourceErrorKind.RATE_LIMITED.value
                elif res.quote_error in (SourceErrorKind.AUTH, SourceErrorKind.PERMISSION):
                    stop = res.quote_error.value
                elif failures >= FAULT_AFTER_FAILURES:
                    stop = "consecutive_failures"
                if stop is not None:
                    break
            return LatencyRun(tuple(results), round((time.perf_counter() - t0) * 1_000_000), stop)

    # ---- Failure detection ----

    def _is_trading_day(self) -> bool:
        td = self._calendar.is_trading_day()
        # The calendar itself comes from QMT, so it stays unknown when QMT is down before the open.
        return td is True or (td is None and self._clock.now_dt().weekday() < 5)

    def _in_order_window(self) -> bool:
        return self._is_trading_day() and self._calendar.is_in_order_window()

    def _in_continuous_auction(self) -> bool:
        now = self._clock.now_dt()
        minutes = now.hour * 60 + now.minute
        return any(s <= minutes < e for s, e in _CONTINUOUS_MINUTES) and self._is_trading_day()

    def _tick_link_down(self, now: float) -> None:
        self._stall_anchor = now
        in_grace = not self._seen_ready and now - self._started_mono < STARTUP_GRACE_S
        if in_grace or not self._in_order_window():
            self._down_since = None
            self._state = FallbackState.IDLE
            return
        if self._down_since is None:
            self._down_since = now
        self._state = FallbackState.SUSPECT
        # "Not ready" also covers account reconciliation, during which quotes may well keep flowing.
        last_push = max((self._quotes.push_progress_mono(a) or 0.0 for a in self._agents), default=0.0)
        if (now - max(self._down_since, last_push)) * 1000 >= self._config.link_down_debounce_ms:
            self._activate("link_down")

    def _tick_stall(self, now: float) -> None:
        src = self._quotes.peek_source_agent()
        watching = src is not None and self._in_continuous_auction() and self._quotes.standby_symbols(1)[1] > 0
        if not watching or src != self._stall_src:
            self._stall_src = src
            self._stall_anchor = now
            self._resubscribed = False
        progress = self._quotes.push_progress_mono(src) if src is not None else None
        if progress != self._last_progress:
            self._last_progress = progress
            self._stall_reported = False
        if progress is not None and (progress - self._stall_anchor) * 1000 > self._config.stall_timeout_ms:
            self._resubscribed = False  # pushes outlasted the single snapshot a new subscription delivers
        quiet_ms = (now - max(self._stall_anchor, progress or 0.0)) * 1000
        if not watching or quiet_ms < self._config.stall_timeout_ms or now < self._verify_after:
            self._state = FallbackState.IDLE
            return
        self._state = FallbackState.SUSPECT
        if src is not None and self._source is not None:
            self._supervise(self._verify_stall(src, self._source))

    async def _verify_stall(self, src: str, source: FallbackQuoteSource) -> None:
        """A silent push stream is only a failure if somebody else can show trades that QMT missed."""
        started = self._clock.mono()

        def still_suspect() -> bool:
            progress = self._quotes.push_progress_mono(src)
            return (
                self._state is FallbackState.SUSPECT
                and self._source is source
                and self._is_agent_ready(src)
                and (progress is None or progress <= started)
            )

        lag_ms = self._min_lag_ms()
        self._stalled_agents = {
            a: t for a, t in self._stalled_agents.items() if started - t < STALLED_AGENT_MEMORY_S
        } | {src: started}
        if await self._quotes.switch_away_from(src, exclude=self._stalled_agents) is not None:
            return

        symbols, _ = self._quotes.standby_symbols(VERIFY_SYMBOLS)
        pushed = self._quotes.last_pushed(src)
        pulled = self._decode(await self._pull(src, symbols) or [])
        if not still_suspect():
            return
        watermark = self._newest_ts([*pushed.values(), *pulled.values()])
        if any(_lags(pushed.get(s), q, lag_ms) for s, q in pulled.items()):
            if self._resubscribed:
                self._activate("push_stalled", watermark_ms=watermark, symbols=symbols)
                return
            self._resubscribed = True
            log.warning("quote pushes of %s stopped while pulls advance; resubscribing", src)
            await self._quotes.resubscribe(src)
            self._stall_anchor = self._clock.mono()
            return

        try:
            batch = await source.fetch(symbols, with_depth=False)
        except QuoteSourceError as exc:
            self._verify_after = self._clock.mono() + VERIFY_COOLDOWN_S
            if self._source is source:
                self._last_error = exc.kind.value
            if still_suspect() and not self._stall_reported:
                self._stall_reported = True
                self._emit(
                    "QUOTE_PRIMARY_STALL_SUSPECTED",
                    "WARNING",
                    "QMT 行情疑似停更，但备用源无法确认，未切换。请人工检查。",
                    notify=True,
                    error=exc.kind.value,
                )
            return
        if not still_suspect():
            return
        if any(_lags(pulled.get(q.symbol) or pushed.get(q.symbol), q, lag_ms) for q in self._usable(batch)):
            self._activate("feed_stalled", watermark_ms=watermark, symbols=symbols)
        else:
            self._verify_after = self._clock.mono() + VERIFY_COOLDOWN_S

    # ---- Standby episode ----

    def _activate(self, reason: str, *, watermark_ms: int = 0, symbols: Iterable[str] = ()) -> None:
        now = self._clock.mono()
        self._episode += 1
        self._reason = reason
        self._since_us = self._clock.now_us()
        self._since_mono = now
        self._watermark_ms = watermark_ms
        self._stall_symbols = list(symbols)
        self._depth_enabled = True
        self._capacity_reported = False
        self._next_poll = now
        self._next_recovery_check = now + RECOVERY_CHECK_S
        # From here on orders are refused; no await separates this from the LVC hand-over.
        self._state = FallbackState.ACTIVE
        self._epoch = self._quotes.begin_standby(SOURCE_TICKFLOW)
        self._emit(
            "QUOTE_FALLBACK_ACTIVATED",
            "ERROR",
            f"QMT 行情中断（{_REASON_TEXT[reason]}），已切换到 TickFlow 备用行情。实盘下单已暂停，撤单不受影响。",
            notify=True,
        )
        self._maybe_poll(now)

    def _leave_standby(self, agent_id: str | None, rows: list[list[Any]]) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None
        self._quotes.end_standby(agent_id, rows)
        self._state = FallbackState.IDLE
        self._reason = None
        self._since_us = None
        self._down_since = None
        self._stall_src = None
        self._stalled_agents.clear()
        self._stall_reported = False

    def _tick_standby(self, now: float, ready: list[str]) -> None:
        self._maybe_poll(now)
        if self._state is FallbackState.RECOVERING:
            agent = self._recover_agent
            if agent is None or agent not in ready:
                self._back_to_active(now)
            elif (now - self._recover_since) * 1000 >= self._config.recover_stable_ms:
                self._supervise(self._complete_recovery(agent, self._episode))
        elif ready and now >= self._next_recovery_check:
            active = self._quotes.active_source_agent_id
            self._supervise(self._check_recovery(sorted(ready, key=lambda a: a != active), self._episode))

    def _back_to_active(self, now: float) -> None:
        self._state = FallbackState.ACTIVE
        self._recover_agent = None
        self._next_recovery_check = now + RECOVERY_CHECK_S

    async def _check_recovery(self, agents: list[str], episode: int) -> None:
        try:
            for agent in agents:
                rows = await self._recovery_rows(agent)
                if self._episode != episode or self._state is not FallbackState.ACTIVE:
                    return
                if rows is not None and self._is_agent_ready(agent):
                    self._state = FallbackState.RECOVERING
                    self._recover_agent = agent
                    self._recover_since = self._clock.mono()
                    return
        finally:
            self._next_recovery_check = self._clock.mono() + RECOVERY_CHECK_S

    async def _complete_recovery(self, agent: str, episode: int) -> None:
        rows: list[list[Any]] | None = None
        try:
            rows = await self._recovery_rows(agent)
        finally:
            if self._episode == episode and self._state is FallbackState.RECOVERING:
                if rows is None or not self._is_agent_ready(agent):
                    self._back_to_active(self._clock.mono())
                else:
                    self._finish_recovery(agent, rows)

    def _finish_recovery(self, agent: str, rows: list[list[Any]]) -> None:
        duration_s = round(self._clock.mono() - self._since_mono)
        self._leave_standby(agent, rows)
        self._emit(
            "QUOTE_FALLBACK_RECOVERED",
            "INFO",
            f"QMT 行情已恢复并稳定，已切回主行情源，实盘下单已恢复。备用时长 {duration_s} 秒。",
            notify=True,
            agent_id=agent,
            duration_s=duration_s,
        )

    async def _recovery_rows(self, agent: str) -> list[list[Any]] | None:
        """Fresh QMT rows proving that ``agent`` can serve quotes again, or ``None``. ``[]`` = proven without rows."""
        wanted, _ = self._quotes.standby_symbols(MAX_POLL_SYMBOLS)
        symbols = wanted or self._stall_symbols
        if not symbols:
            return []
        try:
            if agent == self._quotes.peek_source_agent():
                # Make before break: symbols subscribed during standby are not on the Agent yet.
                await self._quotes.sync_after_ready(agent)
            rows = await self._quotes.pull_ticks(agent, symbols)
        except Exception as exc:
            log.debug("recovery probe of %s failed: %s", agent, exc)
            return None
        progress = self._quotes.push_progress_mono(agent)
        pushed_again = progress is not None and progress > self._since_mono
        if rows is None and not pushed_again:
            return None
        pushed = self._quotes.last_pushed(agent)
        snaps = self._decode(rows) if rows is not None else {s: pushed[s] for s in symbols if s in pushed}
        if not snaps:
            return None
        if self._reason in ("feed_stalled", "push_stalled"):
            if self._newest_ts([*pushed.values(), *snaps.values()]) <= self._watermark_ms:
                return None
        if self._reason == "push_stalled" and wanted and agent == self._stall_src and not pushed_again:
            return None
        if self._in_continuous_auction():
            # Never hand back to a source that is still behind: it would only fail over again.
            lag_ms = self._min_lag_ms()
            if any(_lags(snaps.get(s), q, lag_ms) for s, q in self._standby_quotes(symbols).items()):
                return None
        return rows or []

    # ---- Polling ----

    def _maybe_poll(self, now: float) -> None:
        if (
            self._source is None
            or self._health == "auth_failed"
            or now < self._next_poll
            or (self._poll_task is not None and not self._poll_task.done())
            or not self._in_order_window()
        ):
            return
        symbols, total = self._quotes.standby_symbols(MAX_POLL_SYMBOLS)
        if not symbols:
            return
        if total > len(symbols) and not self._capacity_reported:
            self._capacity_reported = True
            self._emit(
                "QUOTE_FALLBACK_CAPACITY",
                "WARNING",
                f"订阅标的超出备用行情覆盖能力，{total - len(symbols)} 个标的无备用行情。",
            )
        self._next_poll = now + self._poll_interval_s()
        self._poll_task = asyncio.get_running_loop().create_task(
            self._poll(self._source, symbols, self._epoch), name="quote-fallback-poll", context=internal_context()
        )

    def _poll_interval_s(self) -> float:
        # Quotes must be refreshed before the hub considers them stale, whatever quotes.stale_after_ms says.
        cap_ms = max(1_000, self._quotes.config.stale_after_ms * 8 // 10)
        return min(self._config.poll_interval_ms, cap_ms) / 1000.0

    async def _poll(self, source: FallbackQuoteSource, symbols: list[str], epoch: int) -> None:
        try:
            batch = await source.fetch(symbols, with_depth=self._depth_enabled)
        except QuoteSourceError as exc:
            self._on_poll_error(exc)
            return
        except Exception as exc:
            log.exception("standby quote poll failed")
            self._on_poll_error(QuoteSourceError(SourceErrorKind.TRANSIENT, type(exc).__name__))
            return
        # A poll outliving its episode or adapter is cancelled; the epoch check covers everything else.
        self._quotes.ingest_standby(epoch, self._usable(batch))
        if batch.depth_error is not None and batch.depth_error.kind is SourceErrorKind.PERMISSION:
            self._depth_enabled = False
            self._emit(
                "QUOTE_FALLBACK_DEPTH_UNAVAILABLE", "WARNING", "TickFlow 账号没有五档权限，备用期间仅提供最新价。"
            )
        if batch.error is not None:
            self._on_poll_error(batch.error)
            return
        self._last_ok_us = self._clock.now_us()
        self._health, self._last_error, self._failures = "ok", None, 0
        if self._fault_reported:
            self._fault_reported = False
            self._emit("QUOTE_FALLBACK_SOURCE_OK", "INFO", "TickFlow 备用行情已恢复正常。", notify=True)
        if batch.depth_error is not None and batch.depth_error.kind is SourceErrorKind.RATE_LIMITED:
            self._delay_poll(batch.depth_error.retry_after_s or self._poll_interval_s() * 2)

    def _delay_poll(self, delay_s: float) -> None:
        self._next_poll = max(self._next_poll, self._clock.mono() + delay_s)

    def _on_poll_error(self, exc: QuoteSourceError) -> None:
        self._failures += 1
        self._last_error = exc.kind.value
        fatal = exc.kind in (SourceErrorKind.AUTH, SourceErrorKind.PERMISSION)
        self._health = "auth_failed" if fatal else "degraded"
        if exc.kind is SourceErrorKind.RATE_LIMITED:
            backoff = min(MAX_RATE_LIMIT_BACKOFF_S, self._poll_interval_s() * 2.0 ** min(self._failures, 6))
            self._delay_poll(max(backoff, exc.retry_after_s or 0.0))
        elif not fatal:
            self._delay_poll(min(MAX_TRANSIENT_BACKOFF_S, 2.0 ** min(self._failures - 1, 6)))
        if (fatal or self._failures >= FAULT_AFTER_FAILURES) and not self._fault_reported:
            self._fault_reported = True
            hint = "请在系统设置中检查 API Key 与套餐权限。" if fatal else ""
            self._emit(
                "QUOTE_FALLBACK_FAULT",
                "CRITICAL",
                f"TickFlow 备用行情异常（{exc.kind.value}）。{hint}实盘下单仍暂停。",
                notify=True,
                error=exc.kind.value,
            )

    # ---- Helpers ----

    def _min_lag_ms(self) -> int:
        # Below the silence threshold: both sources tick every few seconds, so an equal lag is a coin toss.
        return max(5_000, self._config.stall_timeout_ms // 2)

    def _supervise(self, coro: Coroutine[Any, Any, None]) -> None:
        if self._task is not None and not self._task.done():
            coro.close()
            return

        async def guarded() -> None:
            try:
                await coro
            except Exception:
                log.exception("quote fallback supervision step failed")
                self._verify_after = self._clock.mono() + VERIFY_COOLDOWN_S

        self._task = asyncio.get_running_loop().create_task(
            guarded(), name="quote-fallback-supervise", context=internal_context()
        )

    async def _pull(self, agent: str, symbols: list[str]) -> list[list[Any]] | None:
        try:
            return await self._quotes.pull_ticks(agent, symbols)
        except Exception as exc:
            log.debug("get_full_tick probe of %s failed: %s", agent, exc)
            return None

    def _decode(self, rows: list[list[Any]]) -> dict[str, QuoteSnapshot]:
        now_us = self._clock.now_us()
        snaps = (decode_quote_row_v1(r, now_us) for r in rows)
        return {s.symbol: s for s in snaps if s is not None}

    def _newest_ts(self, quotes: Iterable[QuoteSnapshot]) -> int:
        limit = self._clock.now_us() // 1000 + _MAX_CLOCK_AHEAD_MS
        return max((q.exch_ts_ms for q in quotes if q.exch_ts_ms <= limit), default=0)

    def _usable(self, batch: SourceBatch) -> list[QuoteSnapshot]:
        """Only quotes of today: yesterday's close must not look like a live price."""
        now_ms = self._clock.now_us() // 1000
        midnight = self._clock.now_dt().replace(hour=0, minute=0, second=0, microsecond=0)
        oldest_ms = int(midnight.timestamp() * 1000)
        return [q for q in batch.quotes.values() if oldest_ms <= q.exch_ts_ms <= now_ms + _MAX_CLOCK_AHEAD_MS]

    def _standby_quotes(self, symbols: Iterable[str]) -> Mapping[str, QuoteSnapshot]:
        lvc = self._quotes.lvc
        return {
            s: e.quote for s in symbols if (e := lvc.get(s)) is not None and e.quote.source_epoch == self._epoch
        }

    def _emit(self, code: str, level: str, msg: str, *, notify: bool = False, **data: Any) -> None:
        self._alerts.emit(
            code,
            level=level,
            msg=msg,
            data={"state": self._state.value, "reason": self._reason, "episode": self._episode, **data},
            notify=notify,
        )


__all__ = ["FallbackQuoteController", "FallbackState", "FallbackStatus", "LatencyRun"]
