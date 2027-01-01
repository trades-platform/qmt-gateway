"""FallbackQuoteController: failover, verification of silent stalls, stable recovery, and standby source faults."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
import datetime
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import CalendarConfig, QuotesConfig
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quote_fallback import FallbackQuoteController
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.core.system_settings import TickflowFallbackConfig, TickflowFallbackSettings
from qmt_gateway.core.tickflow import ConnectionTestResult, QuoteSourceError, SourceBatch, SourceErrorKind
from qmt_gateway.domain.models import QuoteSnapshot

X, Y = "600519.SH", "000001.SZ"
CTX = CallerContext.internal("test")


class _FakeSource:
    def __init__(self, kit: _Kit) -> None:
        self.kit = kit

    async def fetch(self, symbols: list[str], *, with_depth: bool) -> SourceBatch:
        self.kit.fetches.append((list(symbols), with_depth))
        if self.kit.source_error is not None:
            raise QuoteSourceError(self.kit.source_error, "boom")
        quotes = {s: self.kit.market_quote(s) for s in symbols}
        return SourceBatch(quotes=quotes, depth_error=self.kit.depth_error)

    async def test_connection(self, symbol: str) -> ConnectionTestResult:
        raise NotImplementedError


class _Kit:
    """QMT Agents and the standby source observe one shared market; faults are injected per Agent."""

    def __init__(self, *agents: str, hour: int = 10, minute: int = 0, open_days: Iterable[str] = ("20261202",)) -> None:
        self.clock = FakeClock()
        self.clock.set_dt(datetime.datetime(2026, 12, 2, hour, minute))
        self.alerts = AlertSink(clock=self.clock)
        self.ready = {a: True for a in agents}
        self.pushing = {a: True for a in agents}  # push stream alive
        self.frozen: dict[str, dict[str, QuoteSnapshot]] = {}  # Agent -> last data it has when its feed stalled
        self.subs: dict[str, set[str]] = {a: set() for a in agents}
        self.rpcs: list[tuple[str, str]] = []
        self.price = 100_000
        self.trading = True  # False: refresh timestamps move, but nothing trades
        self.amount = 10**9
        self.fetches: list[tuple[list[str], bool]] = []
        self.source_error: SourceErrorKind | None = None
        self.depth_error: QuoteSourceError | None = None
        self.hub = QuoteHub(QuotesConfig(source_agents=list(agents), prefill_on_subscribe=False), self.alerts,
                            clock=self.clock)  # fmt: skip
        self.hub.bind_agent_bridge(
            rpc_caller=self._rpc,
            is_agent_ready=lambda a: self.ready[a],
            agent_subs_getter=lambda a: (set(self.subs[a]), False),
            agent_subs_updater=self._update_subs,
            agent_caps_getter=lambda _a: frozenset({"get_full_tick"}),
        )
        calendar = TradingCalendar(CalendarConfig(), clock=self.clock)
        calendar._confirmed_trading_days.update(open_days)
        self.ctl = FallbackQuoteController(
            self.hub, calendar, self.alerts, source_factory=lambda _c, _k: _FakeSource(self),
            is_agent_ready=lambda a: self.ready[a], clock=self.clock,
        )  # fmt: skip
        self.configure()

    def configure(self, *, enabled: bool = True, api_key: str | None = "tf-key-00000001") -> None:
        cfg = TickflowFallbackConfig(enabled=enabled)
        self.ctl.apply_settings(TickflowFallbackSettings(cfg, api_key, 1, None, None))

    def _update_subs(self, a: str, *, added: Any = (), removed: Any = (), whole_active: Any = None) -> None:
        self.subs[a] = (self.subs[a] | set(added)) - set(removed)

    async def _rpc(self, agent: str, method: str, params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
        self.rpcs.append((agent, method))
        if method == "get_full_tick":
            return {"f": 1, "rows": [self._row(agent, s) for s in params["symbols"]], "missing": [], "aseq_at": 1}
        return {"failed": {}, "aseq_at": 1}

    def market_quote(self, sym: str) -> QuoteSnapshot:
        return QuoteSnapshot(
            symbol=sym, level="LEVEL_1", exch_ts_ms=self.clock.now_us() // 1000, recv_us=0, last_e4=self.price,
            amount_e4=self.amount, bid_px_e4=[], bid_vol=[], ask_px_e4=[], ask_vol=[], stale=False,
        )  # fmt: skip

    def _row(self, agent: str, sym: str) -> list[Any]:
        q = self.frozen.get(agent, {}).get(sym) or self.market_quote(sym)
        px = (q.last_e4 or 0) / 10_000
        return [sym, q.exch_ts_ms, px, px, px, px, px, 1, (q.amount_e4 or 0) / 10_000, [px] * 5, [1] * 5, [px] * 5,
                [1] * 5, 0]  # fmt: skip

    def freeze(self, agent: str) -> None:
        self.frozen[agent] = {s: self.market_quote(s) for s in (X, Y)}

    async def lose(self, agent: str) -> None:
        self.ready[agent] = False
        self.subs[agent] = set()
        await self.hub.on_agent_disconnected(agent)

    async def run(self, seconds: float) -> None:
        """Advance in 0.5 s ticks; healthy subscribed Agents push every 3 s."""
        for _ in range(round(seconds * 2)):
            self.clock.advance(0.5)
            if self.clock.now_us() % 3_000_000 == 0:
                if self.trading:
                    self.price += 100
                    self.amount += 10**8
                for a, on in self.pushing.items():
                    if on and self.ready[a] and self.subs[a]:
                        self.hub.ingest_rows(a, [self._row(a, s) for s in sorted(self.subs[a])], self.clock.now_us())
            self.ctl.tick()
            for _ in range(12):
                await asyncio.sleep(0)

    def codes(self, *, notify_only: bool = True) -> list[str]:
        return [a.code for a in self.alerts.recent() if a.notify or not notify_only]

    @property
    def state(self) -> str:
        return self.ctl.status().state


async def test_link_loss_fails_over_and_returns_only_after_stable_and_current_qmt() -> None:
    k = _Kit("q1")
    await k.hub.subscribe(CTX, [X])
    await k.run(120)
    await k.lose("q1")
    await k.run(3)  # short flap
    k.ready["q1"] = True
    await k.hub.sync_after_ready("q1")
    await k.run(60)
    assert k.fetches == [] and k.codes() == [] and k.state == "IDLE"  # cold standby

    await k.lose("q1")
    await k.run(5.5)
    st = k.ctl.status()
    assert (st.mode, st.state, st.reason, st.trade_blocked) == ("FALLBACK_TICKFLOW", "ACTIVE", "link_down", True)
    assert k.ctl.trade_block() is not None and k.codes() == ["QUOTE_FALLBACK_ACTIVATED"]
    assert k.hub.lvc[X].quote.source == "tickflow" and k.hub.lvc[X].stale is False
    await k.hub.subscribe(CTX, [Y])
    await k.run(4)
    assert k.hub.lvc[Y].quote.source == "tickflow"

    # Both feeds down: still no live orders; one fault notification, one when the source is back.
    k.source_error = SourceErrorKind.TRANSIENT
    await k.run(40)
    assert k.ctl.trade_block() is not None and k.ctl.status().source_health == "degraded"
    k.source_error = None
    await k.run(10)
    assert k.codes()[1:] == ["QUOTE_FALLBACK_FAULT", "QUOTE_FALLBACK_SOURCE_OK"]

    # The Agent is back, but its data is still old: not a recovery.
    k.freeze("q1")
    k.ready["q1"] = True
    await k.run(60)
    assert k.state == "ACTIVE"
    k.frozen.clear()
    await k.run(8)
    assert k.state == "RECOVERING" and k.ctl.trade_block() is not None
    await k.lose("q1")
    await k.run(2)
    assert k.state == "ACTIVE" and len(k.codes()) == 3  # same episode: no repeated notification

    k.ready["q1"] = True
    await k.run(20)
    assert k.state == "RECOVERING"
    await k.run(25)
    assert k.state == "IDLE" and k.ctl.trade_block() is None
    assert k.codes()[-1] == "QUOTE_FALLBACK_RECOVERED"
    assert {s: k.hub.lvc[s].quote.source for s in (X, Y)} == {X: "", Y: ""} and not k.hub.lvc[Y].stale
    assert k.subs["q1"] == {X, Y}
    polled = len(k.fetches)
    await k.run(60)
    assert len(k.fetches) == polled and k.state == "IDLE"


async def test_silent_stall_needs_missed_trades_and_recovery_needs_newer_qmt_data() -> None:
    k = _Kit("q1")
    await k.hub.subscribe(CTX, [X])
    await k.run(30)

    # Nothing trades: the standby timestamp is newer, but QMT missed nothing.
    k.trading = False
    k.freeze("q1")
    k.pushing["q1"] = False
    await k.run(100)
    assert k.state == "IDLE" and k.codes() == [] and 1 <= len(k.fetches) <= 2

    # Trades resume but the standby source cannot confirm: warn once, keep trading.
    k.trading = True
    k.source_error = SourceErrorKind.TRANSIENT
    await k.run(180)
    assert k.codes() == ["QUOTE_PRIMARY_STALL_SUSPECTED"] and k.ctl.trade_block() is None

    k.source_error = None
    await k.run(70)
    assert (k.state, k.ctl.status().reason) == ("ACTIVE", "feed_stalled")
    await k.run(60)
    assert k.state == "ACTIVE"  # the Agent is READY all along, which proves nothing

    k.frozen.clear()
    k.pushing["q1"] = True
    await k.run(45)
    assert k.state == "IDLE" and k.codes()[-1] == "QUOTE_FALLBACK_RECOVERED"


async def test_dead_push_stream_is_resubscribed_before_failing_over() -> None:
    k = _Kit("q1")
    await k.hub.subscribe(CTX, [X])
    await k.run(30)
    k.pushing["q1"] = False
    k.rpcs.clear()
    await k.run(20)
    assert ("q1", "unsubscribe_quote") in k.rpcs and ("q1", "subscribe_quote") in k.rpcs
    assert not k.ctl.standby_active and k.fetches == []
    await k.run(20)
    assert (k.state, k.ctl.status().reason) == ("ACTIVE", "push_stalled")
    await k.run(60)
    assert k.state == "ACTIVE"  # pulls work, pushes still do not
    k.pushing["q1"] = True
    await k.run(45)
    assert k.state == "IDLE"


async def test_other_qmt_agent_is_preferred_over_standby() -> None:
    k = _Kit("q1", "q2")
    await k.hub.subscribe(CTX, [X])
    await k.run(30)
    k.freeze("q1")
    k.pushing["q1"] = False
    await k.run(25)
    assert k.hub.active_source_agent_id == "q2" and k.subs == {"q1": set(), "q2": {X}}
    assert k.hub.lvc[X].quote.source == "" and k.hub.lvc[X].stale is False
    assert k.fetches == [] and k.codes() == []

    # Only the stalled one is left, so standby takes over; the returning healthy one ends it although q1 is READY.
    await k.lose("q2")
    await k.run(30)
    assert k.ctl.standby_active and k.hub.active_source_agent_id == "q1"
    k.ready["q2"] = True
    await k.run(45)
    assert k.state == "IDLE" and k.hub.active_source_agent_id == "q2" and k.hub.lvc[X].stale is False


async def test_no_failover_outside_trading_or_right_after_startup() -> None:
    for kw in ({"hour": 11, "minute": 35}, {"hour": 15, "minute": 5}, {"open_days": ()}):
        k = _Kit("q1", **kw)  # type: ignore[arg-type]
        if "open_days" in kw:
            k.clock.set_dt(datetime.datetime(2026, 12, 5, 10, 0))  # Saturday
        await k.hub.subscribe(CTX, [X])
        await k.run(5)
        await k.lose("q1")
        await k.run(120)
        assert k.state == "IDLE" and k.fetches == [], kw

    # Intraday restart: Agents get time to reconnect; an unknown calendar on a weekday does not disable failover.
    k = _Kit("q1", open_days=())
    k.ready["q1"] = False
    await k.run(55)
    assert not k.ctl.standby_active
    await k.run(15)
    assert k.ctl.standby_active


async def test_auth_failure_stops_polling_until_settings_change_and_disabling_ends_standby() -> None:
    k = _Kit("q1")
    await k.hub.subscribe(CTX, [X])
    await k.run(5)
    k.source_error = SourceErrorKind.AUTH
    await k.lose("q1")
    await k.run(60)
    assert len(k.fetches) == 1 and k.ctl.status().source_health == "auth_failed"
    assert k.ctl.trade_block() is not None and k.codes()[-1] == "QUOTE_FALLBACK_FAULT"

    k.source_error = None
    k.depth_error = QuoteSourceError(SourceErrorKind.PERMISSION, "no depth")
    k.configure(api_key="tf-key-00000002")
    await k.run(7)
    assert k.state == "ACTIVE" and k.hub.lvc[X].stale is False
    assert [d for _s, d in k.fetches[1:]] == [True, False, False]  # depth is not requested again
    assert k.codes().count("QUOTE_FALLBACK_ACTIVATED") == 1

    k.configure(enabled=False)
    assert k.state == "OFF" and k.ctl.trade_block() is None and k.hub.standby_source is None
    assert k.hub.lvc[X].stale is True and k.codes()[-1] == "QUOTE_FALLBACK_DISABLED"
    polled = len(k.fetches)
    await k.run(30)
    assert len(k.fetches) == polled
    await k.ctl.shutdown()
