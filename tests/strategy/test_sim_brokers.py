"""``FakeBroker`` / ``PaperBroker`` order lifecycle, trading-day change and ``FakeBroker`` fault injection."""

from __future__ import annotations

from typing import Any

import pytest

from qgw_strategy.api import (
    Bar,
    CorporateActionView,
    FreezeView,
    NotLive,
    OrderNotSent,
    OrderOutcomeUnknown,
    OrderRejected,
    OrderView,
    QueryFailed,
    QuoteView,
    RiskPausedError,
    SessionGeneration,
    UnprovenView,
)
from qgw_strategy.testing import FakeBroker, PaperBroker

ACC = "acc_sim"
SYM = "510300.SH"


def _fake(cash: float = 100_000.0) -> tuple[FakeBroker, list[OrderView]]:
    fb = FakeBroker(initial_cash=cash, auto_fill=False)
    reports: list[OrderView] = []
    fb.on_order_cb = reports.append
    return fb, reports


def _paper(cash: float = 100_000.0, **kw: Any) -> tuple[PaperBroker, list[OrderView]]:
    reports: list[OrderView] = []
    return PaperBroker(accounts=(ACC,), initial_cash=cash, on_order_cb=reports.append, **kw), reports


def _quote(px: float) -> QuoteView:
    return QuoteView(symbol=SYM, last_price=px, bid1=px, ask1=px)


async def test_open_orders_reserve_until_cancel_which_reports_once() -> None:
    for broker, reports in (_fake(10_000.0), _paper(10_000.0)):
        name = type(broker).__name__
        ref = await broker.place(ACC, SYM, "BUY", 2000, price=4.0)
        with pytest.raises(OrderRejected) as no_cash:
            await broker.place(ACC, SYM, "BUY", 1000, price=5.0)
        # 2000 yuan is left, but the resting order's fee is reserved too.
        with pytest.raises(OrderRejected):
            await broker.place(ACC, SYM, "BUY", 1, price=1999.0)
        assert no_cash.value.code == "E_ALLOC_CASH" and reports == [], name

        await broker.cancel(ref)
        await broker.cancel(ref)
        assert [(o.cid, o.state, o.filled_qty) for o in reports] == [(ref.cid, "CANCELLED", 0)], name
        assert (await broker.asset(ACC)).free_cash == 10_000.0, name

        broker._pos.clear()
        await broker.place(ACC, SYM, "BUY", 1000, price=4.0)
        if isinstance(broker, FakeBroker):
            await broker.fill_order(2)
        else:
            await broker.on_quote(_quote(4.0))
        broker.rollover_t_plus_1()
        await broker.place(ACC, SYM, "SELL", 1000, price=5.0)
        with pytest.raises(OrderRejected) as no_qty:
            await broker.place(ACC, SYM, "SELL", 100, price=5.0)
        assert no_qty.value.code == "E_ALLOC_QTY", name


async def test_fake_partial_fills_then_cancel_releases_the_rest() -> None:
    fb, reports = _fake(10_000.0)
    done = await fb.place(ACC, SYM, "BUY", 1000, price=4.0)
    await fb.fill_order(done.order_uid, qty=300)
    with pytest.raises(ValueError):
        await fb.fill_order(done.order_uid, qty=701)
    await fb.fill_order(done.order_uid, qty=700, fill_price=3.9)
    assert [(o.state, o.filled_qty, o.filled_amount) for o in reports] == [
        ("PARTIALLY_FILLED", 300, 1200.0),
        ("FILLED", 1000, 3930.0),
    ]
    assert (await fb.asset(ACC)).cash == pytest.approx(10_000 - 3930 - 3930 * 0.0003)

    cut = await fb.place(ACC, SYM, "BUY", 1000, price=4.0)
    await fb.fill_order(cut.order_uid, qty=400)
    assert (await fb.asset(ACC)).reserved_cash == 2400.0
    await fb.cancel(cut)
    assert (reports[-1].state, reports[-1].filled_qty) == ("CANCELLED", 400)
    asset = await fb.asset(ACC)
    assert asset.reserved_cash == 0.0 and asset.free_cash == asset.cash
    assert (await fb.positions(ACC))[0].total_qty == 1400


async def test_unconfigured_price_tick_is_missing() -> None:
    for broker, _reports in (_fake(), _paper()):
        assert (await broker.instrument(SYM)).price_tick is None


async def test_watermark_follows_orders_and_version_follows_the_ledger() -> None:
    for broker, _reports in (_fake(), _paper()):
        assert await broker.has_order_history(ACC) is False
        first, again = await broker.account_snapshot(ACC), await broker.account_snapshot(ACC)
        assert (first.watermark, first.version) == (again.watermark, again.version)
        ref = await broker.place(ACC, SYM, "BUY", 100, price=4.0)
        placed = await broker.query_open_orders(ACC)
        await broker.cancel(ref)
        by_cid = await broker.query_orders_by_cids(ACC, [ref.cid, "never-sent"])
        snap = await broker.account_snapshot(ACC)
        assert placed.watermark is not None and by_cid.watermark is not None
        assert first.watermark < placed.watermark < by_cid.watermark == snap.watermark
        assert [o.state for o in by_cid.orders] == ["CANCELLED"] and await broker.has_order_history(ACC) is True
        with pytest.raises(ValueError):
            await broker.query_orders_by_cids(ACC, [])

    fb, _ = _fake()
    before = await fb.account_snapshot(ACC)
    fb.set_position(ACC, SYM, total_qty=2000, sellable_qty=2000)
    after = await fb.account_snapshot(ACC)
    assert after.positions[0].total_qty == 2000
    assert after.watermark == before.watermark and after.version != before.version

    fb.set_watermark(ACC, 40)
    assert (await fb.query_open_orders(ACC)).watermark == 40
    fb.watermark_available = False
    assert (await fb.query_open_orders(ACC)).watermark is None


async def test_resync_renews_the_takeover_but_not_the_data_epoch() -> None:
    fb, _ = _fake()
    fb.set_generation(SessionGeneration(seq_epoch="db-1", takeover_id="tk-1", round=4))
    fb.request_resync()
    assert fb.resync_pending and fb.session_generation().round == 4
    with pytest.raises(NotLive):
        await fb.place(ACC, SYM, "BUY", 100, price=4.0)
    fb.complete_resync()
    assert fb.live and fb.session_generation() == SessionGeneration(seq_epoch="db-1", takeover_id="tk-1", round=5)

    resyncs: list[tuple[str, int, str]] = []
    pb, _ = _paper(on_resync_cb=lambda acc, seq, reason: resyncs.append((acc, seq, reason)))
    old = pb.session_generation()
    pb.request_resync()
    assert pb.session_generation().seq_epoch == old.seq_epoch and pb.session_generation() != old
    assert resyncs == [(ACC, 1, "requested")] and _paper()[0].session_generation().seq_epoch != old.seq_epoch


async def test_paper_day_change_is_the_same_for_timer_and_lazy_trigger() -> None:
    outcomes = []
    for timed in (True, False):
        day = ["20261224"]
        pb, reports = _paper(10_000.0, trading_day_fn=lambda d=day: d[0], now_us_fn=lambda: 1)
        await pb.on_quote(_quote(4.0))
        await pb.place(ACC, SYM, "BUY", 1000, price=4.0)
        await pb.place(ACC, SYM, "BUY", 1000, price=3.9)
        assert (await pb.positions(ACC))[0].sellable_qty == 0
        day[0] = "20261225"
        if timed:
            await pb.on_trading_day("20261225")
        assert await pb.open_orders(ACC) == []
        await pb.on_trading_day("20261225")
        assert await pb.on_quote(_quote(3.8)) == [], "expired order must not match the new day"
        assert [o.state for o in reports] == ["FILLED", "EXPIRED"]
        snap = await pb.account_snapshot(ACC)
        assert (snap.trading_day, snap.asset.reserved_cash, snap.positions[0].sellable_qty) == ("20261225", 0.0, 1000)
        outcomes.append((snap, [(o.order_uid, o.state) for o in reports]))
    assert outcomes[0] == outcomes[1]

    # Yesterday's quote is gone: a new order waits for today's.
    pb, _ = _paper(trading_day_fn=lambda d=day: d[0])
    await pb.on_quote(_quote(3.8))
    day[0] = "20261228"
    await pb.place(ACC, SYM, "BUY", 100, price=4.0)
    assert len(await pb.open_orders(ACC)) == 1


async def test_paper_passes_read_only_data_through() -> None:
    action = CorporateActionView(symbol=SYM, ex_day="20261224", bonus_ratio=0.3)
    calls: list[Any] = []

    async def _bars(symbols: Any, period: str, count: int, **kw: Any) -> dict[str, list[Bar]]:
        calls.append(kw)
        return {SYM: []}

    async def _actions(symbol: str, *, start_day: str, end_day: str) -> list[CorporateActionView]:
        calls.append((symbol, start_day, end_day))
        return [action]

    async def _dates(start_day: str, end_day: str) -> list[str]:
        return [start_day, end_day]

    pb, _ = _paper(bars_batch_fn=_bars, corporate_actions_fn=_actions, trading_dates_fn=_dates)
    await pb.bars(SYM, "1d", 1, dividend_type="front_ratio")
    assert await pb.corporate_actions(SYM, start_day="20261201", end_day="20261231") == [action]
    assert await pb.trading_dates("20261225", "20261228") == ["20261225", "20261228"]
    assert calls == [{"dividend_type": "front_ratio"}, (SYM, "20261201", "20261231")]
    with pytest.raises(NotImplementedError):
        await _paper()[0].corporate_actions(SYM, start_day="20261201", end_day="20261231")


async def test_fake_injected_market_and_account_data() -> None:
    fb, reports = _fake()
    raw = Bar(symbol=SYM, period="1d", ts_us=1, open=4.0, high=4.0, low=4.0, close=4.0)
    adjusted = Bar(symbol=SYM, period="1d", ts_us=1, open=2.0, high=2.0, low=2.0, close=2.0)
    fb.set_bars(SYM, "1d", [raw])
    fb.set_bars(SYM, "1d", [adjusted], dividend_type="front_ratio")
    assert await fb.bars(SYM, "1d", 5) == [raw]
    assert await fb.bars_batch([SYM], "1d", 5, dividend_type="front_ratio") == {SYM: [adjusted]}

    split, old = (CorporateActionView(symbol=SYM, ex_day=d, bonus_ratio=1.0) for d in ("20261224", "20251224"))
    fb.set_corporate_actions(SYM, [split, old])
    assert await fb.corporate_actions(SYM, start_day="20261201", end_day="20261231") == [split]
    fb.set_trading_dates(["20261228", "20261225"])
    assert await fb.trading_dates("20261225", "20261231") == ["20261225", "20261228"]

    seen: list[QuoteView] = []
    fb.on_quote_cb = seen.append
    quote = QuoteView(symbol=SYM, last_price=4.0, pre_close=3.9, exch_ts_us=None, recv_ts_us=5)
    await fb.push_quote(quote)
    await fb.subscribe([SYM])
    await fb.push_quote(quote)
    assert seen == [quote]

    fb.set_order_history(ACC, True)
    assert await fb.has_order_history(ACC) is True
    unproven = UnprovenView(order_uid=9, symbol=SYM, side="BUY", qty=500)
    frozen = FreezeView(symbol=SYM, side="SELL", reason="manual")
    fb.set_unproven(ACC, [unproven])
    fb.set_frozen(ACC, [frozen])
    fb.set_ready(ACC, False)
    snap = await fb.account_snapshot(ACC)
    assert (snap.unproven, snap.frozen, snap.ready) == ((unproven,), (frozen,), False)

    fb.set_position(ACC, SYM, total_qty=100, sellable_qty=100)
    with pytest.raises(OrderRejected) as rejected:
        await fb.place(ACC, SYM, "SELL", 100, price=4.0)
    assert rejected.value.code == "E_ALLOC_FROZEN"
    await fb.place(ACC, SYM, "BUY", 100, price=4.0)
    expired = await fb.start_trading_day("20261231")
    assert [o.state for o in expired] == ["EXPIRED"] == [o.state for o in reports]
    assert fb.trading_day() == "20261231"


async def test_fake_place_faults() -> None:
    fb, _ = _fake()

    async def _place(cid: str) -> None:
        await fb.place(ACC, SYM, "BUY", 100, price=4.0, cid=cid)

    async def _found(cid: str) -> bool:
        return bool((await fb.query_orders_by_cids(ACC, [cid])).orders)

    fb.fail_next_place("not_sent")
    with pytest.raises(OrderNotSent):
        await _place("c-unsent")
    fb.fail_next_place("timeout_lost")
    with pytest.raises(OrderOutcomeUnknown) as lost:
        await _place("c-lost")
    assert lost.value.cid == "c-lost" and not await _found("c-lost") and not await _found("c-unsent")

    fb.fail_next_place("timeout_accepted")
    with pytest.raises(OrderOutcomeUnknown):
        await _place("c-accepted")
    assert await _found("c-accepted")

    fb.fail_next_place("timeout_late", after_queries=3)
    with pytest.raises(OrderOutcomeUnknown):
        await _place("c-late")
    assert [o.cid for o in await fb.open_orders(ACC)] == ["c-accepted"]
    assert [await _found("c-late") for _ in range(4)] == [False, False, True, True]

    fb.inject_error = RiskPausedError("E_RISK_PRICE_BAND", "too far")
    with pytest.raises(RiskPausedError) as paused:
        await _place("c-risk")
    assert paused.value.code == "E_RISK_PRICE_BAND"
    fb.inject_error = None
    await _place("c-ok")
    assert await _found("c-ok")


async def test_fake_cancel_faults() -> None:
    fb, reports = _fake()
    ref = await fb.place(ACC, SYM, "BUY", 100, price=4.0)
    fb.fail_next_cancel("rejected")
    with pytest.raises(OrderRejected):
        await fb.cancel(ref)
    fb.fail_next_cancel("timeout_lost")
    with pytest.raises(OrderOutcomeUnknown):
        await fb.cancel(ref)
    assert reports == [] and len(await fb.open_orders(ACC)) == 1
    fb.fail_next_cancel("timeout_accepted")
    with pytest.raises(OrderOutcomeUnknown):
        await fb.cancel(ref)
    assert [o.state for o in reports] == ["CANCELLED"]


async def test_fake_query_failure_and_fill_between_two_reads() -> None:
    fb, _ = _fake()
    ref = await fb.place(ACC, SYM, "BUY", 100, price=4.0)
    fb.fail_next_query("query_open_orders", code="E_AGENT_OFFLINE")
    await fb.account_snapshot(ACC)
    with pytest.raises(QueryFailed) as failed:
        await fb.query_open_orders(ACC)
    assert failed.value.code == "E_AGENT_OFFLINE"

    fb.before_next_query("account_snapshot", lambda: fb.fill_order(ref.order_uid))
    opened = await fb.query_open_orders(ACC)
    snap = await fb.account_snapshot(ACC)
    assert [o.cid for o in opened.orders] == [ref.cid] and snap.positions[0].total_qty == 100
    assert opened.watermark is not None and snap.watermark > opened.watermark


async def test_fake_terminal_order_gains_fills_or_comes_back() -> None:
    fb, reports = _fake()
    ref = await fb.place(ACC, SYM, "BUY", 1000, price=4.0)
    await fb.cancel(ref)
    await fb.late_fill(ref.order_uid, 300)
    assert (reports[-1].state, reports[-1].filled_qty) == ("CANCELLED", 300)
    assert (await fb.positions(ACC))[0].total_qty == 300
    await fb.revive_order(ref.order_uid)
    assert reports[-1].state == "PARTIALLY_FILLED"
    assert [o.order_uid for o in await fb.open_orders(ACC)] == [ref.order_uid]
    assert (await fb.asset(ACC)).reserved_cash == 2800.0
