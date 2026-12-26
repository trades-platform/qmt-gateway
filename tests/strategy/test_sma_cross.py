"""Offline QMT-free strategy unit tests for ``strategies/sma_cross.py`` and ``PaperBroker`` (B7)."""

from __future__ import annotations

import pytest

from qgw_strategy.api import QuoteView, RiskPausedError, StartSnapshot
from qgw_strategy.live import _quote_snapshot_to_view
from qgw_strategy.testing import FakeBroker, PaperBroker, make_test_context
from qmt_gateway.domain.models import QuoteSnapshot
from strategies.sma_cross import SmaCrossParams, SmaCrossStrategy


async def test_sma_cross_golden_death_cross_and_no_duplicate_order() -> None:
    broker = FakeBroker(accounts=("acc_sim",), initial_cash_e4=1_000_000_000, auto_fill=True)
    params = SmaCrossParams(account="acc_sim", symbol="600000.SH", fast_window=2, slow_window=4, qty=100)
    ctx = make_test_context("sma1", params, broker)
    strat = SmaCrossStrategy()
    snap = StartSnapshot(
        mode="live",
        accounts=("acc_sim",),
        orders=(),
        positions={"acc_sim": ()},
        assets={"acc_sim": await broker.asset("acc_sim")},
        restored=False,
        ts_us=ctx.now_us(),
    )
    await strat.on_start(ctx, snap)

    # Declining prices -> prev_fast < prev_slow, then sharp rise -> golden cross -> BUY 100
    for px in (120_000, 110_000, 100_000, 90_000, 130_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 1
    assert broker.placed_orders[0].side == "BUY" and broker.placed_orders[0].qty == 100

    # Further rising prices MUST NOT place duplicate BUY (already holding qty=100)
    for px in (135_000, 140_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 1

    # Next trading day (T+1 rollover -> sellable=100), sharp drop -> death cross -> SELL 100
    broker.rollover_t_plus_1()
    for px in (130_000, 120_000, 90_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 2
    assert broker.placed_orders[1].side == "SELL" and broker.placed_orders[1].qty == 100


async def test_sma_cross_no_duplicate_while_open_order_pending() -> None:
    broker = FakeBroker(accounts=("acc_sim",), initial_cash_e4=1_000_000_000, auto_fill=False)
    params = SmaCrossParams(account="acc_sim", symbol="600000.SH", fast_window=2, slow_window=4, qty=100)
    ctx = make_test_context("sma2", params, broker)
    strat = SmaCrossStrategy()
    snap = StartSnapshot(
        mode="live",
        accounts=("acc_sim",),
        orders=(),
        positions={"acc_sim": ()},
        assets={"acc_sim": await broker.asset("acc_sim")},
        restored=False,
        ts_us=ctx.now_us(),
    )
    await strat.on_start(ctx, snap)

    # Trigger golden cross -> 1 resting BUY order (not filled yet)
    for px in (120_000, 110_000, 100_000, 90_000, 130_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 1

    # Another dip + golden cross while order is still open -> deduplicated!
    for px in (90_000, 80_000, 150_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 1


async def test_sma_cross_risk_paused_exponential_backoff() -> None:
    broker = FakeBroker(accounts=("acc_sim",), initial_cash_e4=1_000_000_000, auto_fill=True)
    broker.inject_error = RiskPausedError("E_RISK_PAUSED", "global pause active")
    params = SmaCrossParams(
        account="acc_sim",
        symbol="600000.SH",
        fast_window=2,
        slow_window=4,
        qty=100,
        backoff_base_us=5_000_000,
        backoff_max_us=60_000_000,
    )
    ctx = make_test_context("sma3", params, broker)
    strat = SmaCrossStrategy()
    snap = StartSnapshot(
        mode="live",
        accounts=("acc_sim",),
        orders=(),
        positions={"acc_sim": ()},
        assets={"acc_sim": await broker.asset("acc_sim")},
        restored=False,
        ts_us=ctx.now_us(),
    )
    await strat.on_start(ctx, snap)

    # First golden cross hits RiskPausedError -> backs off 5s
    for px in (120_000, 110_000, 100_000, 90_000, 130_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert strat._backoff_step == 1
    assert strat._paused_until_us == ctx.now_us() + 5_000_000

    # Within 5s backoff window, even if error clears, another golden cross is suppressed!
    broker.inject_error = None
    broker.advance_us(2_000_000)
    for px in (90_000, 80_000, 140_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 0

    # After backoff elapses, golden cross places order and resets backoff_step to 0!
    broker.advance_us(4_000_000)
    for px in (90_000, 80_000, 150_000):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price_e4=px, ask1_e4=px, bid1_e4=px))
    assert len(broker.placed_orders) == 1
    assert strat._backoff_step == 0


async def test_fake_broker_bars_batch_50_symbol_cap_and_paper_broker_limit_up() -> None:
    fb = FakeBroker()
    with pytest.raises(ValueError, match="at most 50"):
        await fb.bars_batch([f"{600000 + i}.SH" for i in range(51)], "1m", 10)

    pb = PaperBroker(accounts=("acc_p",), initial_cash_e4=1_000_000_000)
    ref = await pb.place("acc_p", "600000.SH", "BUY", 100, 100_000)
    # Limit-up quote (bid1 present, ask1 absent) -> MUST NOT fill!
    filled_lu = await pb.on_quote(QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=None))
    assert filled_lu == []
    assert len(await pb.open_orders("acc_p")) == 1

    # Normal quote with ask1 <= limit price -> fills at ask1!
    filled_ok = await pb.on_quote(QuoteView(symbol="600000.SH", last_price_e4=99_500, bid1_e4=99_400, ask1_e4=99_500))
    assert len(filled_ok) == 1 and filled_ok[0].order_uid == ref.order_uid and filled_ok[0].state == "FILLED"
    pos = await pb.positions("acc_p")
    assert len(pos) == 1 and pos[0].total_qty == 100 and pos[0].sellable_qty == 0  # T+1 enforced!


async def test_paper_broker_fills_at_last_price_without_depth_but_not_at_limit_up() -> None:
    def view(asks: list[int], bids: list[int]) -> QuoteView:
        snap = QuoteSnapshot(
            symbol="600000.SH", level="LEVEL_1", exch_ts_ms=1, recv_us=1, last_e4=99_500, stale=False,
            bid_px_e4=bids, bid_vol=bids, ask_px_e4=asks, ask_vol=asks, source="tickflow",
        )
        return _quote_snapshot_to_view(snap)

    pb = PaperBroker(accounts=("acc_p",), initial_cash_e4=1_000_000_000)
    await pb.place("acc_p", "600000.SH", "BUY", 100, 100_000)
    assert await pb.on_quote(view([0] * 5, [99_500] * 5)) == []  # real empty ask side

    no_depth = view([], [])
    assert (no_depth.bid1_e4, no_depth.ask1_e4, no_depth.source) == (None, None, "tickflow")
    filled = await pb.on_quote(no_depth)
    assert [o.filled_amount_e4 for o in filled] == [99_500 * 100]


async def test_paper_broker_cross_day_t_plus_1_rollover() -> None:
    """B7-04: Shares bought on day D cannot be sold on day D, then roll sellable automatically on day D+1."""
    from qgw_strategy.api import OrderRejected

    day_box = ["20261222"]
    pb = PaperBroker(
        accounts=("acc_p",),
        initial_cash_e4=1_000_000_000,
        trading_day_fn=lambda: day_box[0],
    )
    q = QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_000)
    await pb.on_quote(q)
    await pb.place("acc_p", "600000.SH", "BUY", 100, 100_000)

    # Same day D: sellable_qty == 0 -> SELL rejected E_ALLOC_QTY
    with pytest.raises(OrderRejected) as e_d0:
        await pb.place("acc_p", "600000.SH", "SELL", 100, 100_000)
    assert e_d0.value.code == "E_ALLOC_QTY"

    # Next trading day D+1: T+1 automatically rolls sellable_qty -> 100 -> SELL succeeds and fills!
    day_box[0] = "20261223"
    pos_d1 = await pb.positions("acc_p")
    assert len(pos_d1) == 1 and pos_d1[0].sellable_qty == 100
    s_ref = await pb.place("acc_p", "600000.SH", "SELL", 100, 100_000)
    assert s_ref.order_uid > 0
    assert await pb.positions("acc_p") == []

