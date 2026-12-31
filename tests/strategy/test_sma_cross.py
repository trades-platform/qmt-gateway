"""Offline QMT-free strategy unit tests for ``strategies/sma_cross.py`` and ``PaperBroker`` (B7)."""

from __future__ import annotations

import random
from collections import deque

import pytest

from qgw_strategy import _money
from qgw_strategy.api import InstrumentView, OrderRejected, QuoteView, RiskPausedError, StartSnapshot
from qgw_strategy.live import _quote_snapshot_to_view
from qgw_strategy.testing import FakeBroker, NullLogger, PaperBroker, make_test_context
from qmt_gateway.domain.models import QuoteSnapshot
from strategies.sma_cross import SmaCrossParams, SmaCrossStrategy


async def _start_sma(
    broker: FakeBroker,
    params: SmaCrossParams,
    sid: str = "sma",
) -> tuple[SmaCrossStrategy, object]:
    ctx = make_test_context(sid, params, broker)
    strat = SmaCrossStrategy()
    snap = StartSnapshot(
        mode="live",
        accounts=broker._accounts,
        orders=(),
        positions={a: () for a in broker._accounts},
        assets={a: await broker.asset(a) for a in broker._accounts},
        restored=False,
        ts_us=ctx.now_us(),
    )
    await strat.on_start(ctx, snap)
    return strat, ctx


async def test_sma_cross_golden_death_cross_and_no_duplicate_order() -> None:
    broker = FakeBroker(accounts=("acc_sim",), initial_cash=100_000.0, auto_fill=True)
    params = SmaCrossParams(account="acc_sim", symbol="600000.SH", fast_window=2, slow_window=4, qty=100)
    strat, ctx = await _start_sma(broker, params, "sma1")

    # Declining prices -> prev_fast < prev_slow, then sharp rise -> golden cross -> BUY 100
    for px in (12.0, 11.0, 10.0, 9.0, 13.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 1
    assert broker.placed_orders[0].side == "BUY" and broker.placed_orders[0].qty == 100
    assert broker.placed_orders[0].price == 13.0

    # Further rising prices MUST NOT place duplicate BUY (already holding qty=100)
    for px in (13.5, 14.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 1

    # Next trading day (T+1 rollover -> sellable=100), sharp drop -> death cross -> SELL 100
    broker.rollover_t_plus_1()
    for px in (13.0, 12.0, 9.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 2
    assert broker.placed_orders[1].side == "SELL" and broker.placed_orders[1].qty == 100
    assert broker.placed_orders[1].price == 12.0


async def test_sma_cross_no_duplicate_while_open_order_pending() -> None:
    broker = FakeBroker(accounts=("acc_sim",), initial_cash=100_000.0, auto_fill=False)
    params = SmaCrossParams(account="acc_sim", symbol="600000.SH", fast_window=2, slow_window=4, qty=100)
    strat, ctx = await _start_sma(broker, params, "sma2")

    # Trigger golden cross -> 1 resting BUY order (not filled yet)
    for px in (12.0, 11.0, 10.0, 9.0, 13.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 1

    # Another dip + golden cross while order is still open -> deduplicated!
    for px in (9.0, 8.0, 15.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 1


async def test_sma_cross_risk_paused_exponential_backoff() -> None:
    broker = FakeBroker(accounts=("acc_sim",), initial_cash=100_000.0, auto_fill=True)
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
    strat, ctx = await _start_sma(broker, params, "sma3")

    # First golden cross hits RiskPausedError -> backs off 5s
    for px in (12.0, 11.0, 10.0, 9.0, 13.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert strat._backoff_step == 1
    assert strat._paused_until_us == broker._now_us + 5_000_000

    # Within 5s backoff window, even if error clears, another golden cross is suppressed!
    broker.inject_error = None
    broker.advance_us(2_000_000)
    for px in (9.0, 8.0, 14.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 0

    # After backoff elapses, golden cross places order and resets backoff_step to 0!
    broker.advance_us(4_000_000)
    for px in (9.0, 8.0, 15.0):
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert len(broker.placed_orders) == 1
    assert strat._backoff_step == 0


async def test_fake_broker_bars_batch_50_symbol_cap_and_paper_broker_limit_up() -> None:
    fb = FakeBroker()
    with pytest.raises(ValueError, match="at most 50"):
        await fb.bars_batch([f"{600000 + i}.SH" for i in range(51)], "1m", 10)

    pb = PaperBroker(accounts=("acc_p",), initial_cash=100_000.0)
    ref = await pb.place("acc_p", "600000.SH", "BUY", 100, price=10.0)
    # Limit-up quote (bid1 present, ask1 absent) -> MUST NOT fill!
    filled_lu = await pb.on_quote(QuoteView(symbol="600000.SH", last_price=10.0, bid1=10.0, ask1=None))
    assert filled_lu == []
    assert len(await pb.open_orders("acc_p")) == 1

    # Normal quote with ask1 <= limit price -> fills at ask1!
    filled_ok = await pb.on_quote(QuoteView(symbol="600000.SH", last_price=9.95, bid1=9.94, ask1=9.95))
    assert len(filled_ok) == 1 and filled_ok[0].order_uid == ref.order_uid and filled_ok[0].state == "FILLED"
    pos = await pb.positions("acc_p")
    assert len(pos) == 1 and pos[0].total_qty == 100 and pos[0].sellable_qty == 0  # T+1 enforced!


async def test_paper_broker_fills_at_last_price_without_depth_but_not_at_limit_up() -> None:
    def view(asks: list[int], bids: list[int]) -> QuoteView:
        snap = QuoteSnapshot(
            symbol="600000.SH",
            level="LEVEL_1",
            exch_ts_ms=1,
            recv_us=1,
            last_e4=99_500,
            stale=False,
            bid_px_e4=bids,
            bid_vol=bids,
            ask_px_e4=asks,
            ask_vol=asks,
            source="tickflow",
        )
        return _quote_snapshot_to_view(snap)

    pb = PaperBroker(accounts=("acc_p",), initial_cash=100_000.0)
    await pb.place("acc_p", "600000.SH", "BUY", 100, price=10.0)
    limit_up = view([0] * 5, [99_500] * 5)
    assert limit_up.ask1 == 0.0  # 0.0 != None
    assert await pb.on_quote(limit_up) == []  # real empty ask side

    no_depth = view([], [])
    assert (no_depth.bid1, no_depth.ask1, no_depth.source) == (None, None, "tickflow")
    filled = await pb.on_quote(no_depth)
    assert [o.filled_amount for o in filled] == [995.0]


async def test_paper_broker_cross_day_t_plus_1_rollover() -> None:
    """B7-04: Shares bought on day D cannot be sold on day D, then roll sellable automatically on day D+1."""
    day_box = ["20261222"]
    pb = PaperBroker(
        accounts=("acc_p",),
        initial_cash=100_000.0,
        trading_day_fn=lambda: day_box[0],
    )
    q = QuoteView(symbol="600000.SH", last_price=10.0, bid1=10.0, ask1=10.0)
    await pb.on_quote(q)
    await pb.place("acc_p", "600000.SH", "BUY", 100, price=10.0)

    # Same day D: sellable_qty == 0 -> SELL rejected E_ALLOC_QTY
    with pytest.raises(OrderRejected) as e_d0:
        await pb.place("acc_p", "600000.SH", "SELL", 100, price=10.0)
    assert e_d0.value.code == "E_ALLOC_QTY"

    # Next trading day D+1: sellable_qty -> 100; yesterday's quote is gone, so SELL rests until a new one arrives.
    day_box[0] = "20261223"
    pos_d1 = await pb.positions("acc_p")
    assert len(pos_d1) == 1 and pos_d1[0].sellable_qty == 100
    s_ref = await pb.place("acc_p", "600000.SH", "SELL", 100, price=10.0)
    assert [o.order_uid for o in await pb.open_orders("acc_p")] == [s_ref.order_uid]
    assert [o.state for o in await pb.on_quote(q)] == ["FILLED"]
    assert await pb.positions("acc_p") == []


async def test_offline_brokers_match_pre_migration_golden_baseline_and_reject_negatives() -> None:
    def _e4(val: float) -> int:
        return _money.yuan_to_e4(val, allow_zero=True)

    # Negative cash/cost rejected; zero allowed.
    for bad in (-0.01, -100.0):
        with pytest.raises(ValueError):
            FakeBroker(initial_cash=bad)
        with pytest.raises(ValueError):
            PaperBroker(accounts=("a",), initial_cash=bad)
        with pytest.raises(ValueError):
            FakeBroker().set_position("acc_sim", "600000.SH", total_qty=100, sellable_qty=100, cost=bad)
    fb_zero = FakeBroker(initial_cash=0.0)
    fb_zero.set_position("acc_sim", "600000.SH", total_qty=100, sellable_qty=100, cost=0.0)
    assert (await fb_zero.asset("acc_sim")).cash == 0.0

    def _asset_t(a: object) -> tuple[int, int, int]:
        return (_e4(a.cash), _e4(a.reserved_cash), _e4(a.free_cash))  # type: ignore[attr-defined]

    def _pos_t(p: object) -> tuple[int, int, int, int]:
        return (p.total_qty, p.sellable_qty, _e4(p.cost), _e4(p.cost_price or 0.0))  # type: ignore[attr-defined]

    # Golden baseline captured on pre-migration integer FakeBroker / PaperBroker.
    fb = FakeBroker(accounts=("acc_sim",), initial_cash=100_000.0, commission_bp=3, stamp_tax_bp=5, auto_fill=False)
    r1 = await fb.place("acc_sim", "600000.SH", "BUY", 1000, price=12.345)
    assert _asset_t(await fb.asset("acc_sim")) == (1_000_000_000, 123_450_000, 876_550_000)
    f1 = await fb.fill_order(r1.order_uid, fill_price=12.34)
    assert _e4(f1.filled_amount) == 123_400_000
    assert _asset_t(await fb.asset("acc_sim")) == (876_562_980, 0, 876_562_980)
    assert _pos_t((await fb.positions("acc_sim"))[0]) == (1000, 0, 123_437_020, 123_437)

    fb.rollover_t_plus_1()
    r2 = await fb.place("acc_sim", "600000.SH", "SELL", 400, price=13.0)
    p_open_sell = (await fb.positions("acc_sim"))[0]
    assert (p_open_sell.reserved_sell_qty, p_open_sell.free_sellable_qty) == (400, 600)
    f2 = await fb.fill_order(r2.order_uid, fill_price=13.125)
    assert _e4(f2.filled_amount) == 52_500_000
    assert _asset_t(await fb.asset("acc_sim")) == (929_020_980, 0, 929_020_980)
    assert _pos_t((await fb.positions("acc_sim"))[0]) == (600, 600, 74_062_212, 123_437)

    r3 = await fb.place("acc_sim", "600000.SH", "SELL", 600, price=12.8)
    f3 = await fb.fill_order(r3.order_uid)
    assert _e4(f3.filled_amount) == 76_800_000
    assert _asset_t(await fb.asset("acc_sim")) == (1_005_759_540, 0, 1_005_759_540)
    assert await fb.positions("acc_sim") == []

    day = ["20261222"]
    pb = PaperBroker(
        accounts=("acc_p",), initial_cash=100_000.0, trading_day_fn=lambda: day[0], commission_bp=3, stamp_tax_bp=5
    )
    await pb.place("acc_p", "510300.SH", "BUY", 3900, price=1.268)
    assert _asset_t(await pb.asset("acc_p")) == (1_000_000_000, 49_466_835, 950_533_165)
    assert await pb.on_quote(QuoteView(symbol="510300.SH", last_price=1.268, bid1=1.268, ask1=0.0)) == []
    pf1 = await pb.on_quote(QuoteView(symbol="510300.SH", last_price=1.265, bid1=1.264, ask1=1.265))
    assert _e4(pf1[0].filled_amount) == 49_335_000
    assert _asset_t(await pb.asset("acc_p")) == (950_650_200, 0, 950_650_200)
    assert _pos_t((await pb.positions("acc_p"))[0]) == (3900, 0, 49_349_800, 12_653)

    day[0] = "20261223"
    await pb.place("acc_p", "510300.SH", "SELL", 1500, price=1.31)
    assert await pb.on_quote(QuoteView(symbol="510300.SH", last_price=1.31, bid1=0.0, ask1=1.31)) == []
    pf2 = await pb.on_quote(QuoteView(symbol="510300.SH", last_price=1.315, bid1=1.315, ask1=1.316))
    assert _e4(pf2[0].filled_amount) == 19_725_000
    assert _asset_t(await pb.asset("acc_p")) == (970_359_421, 0, 970_359_421)
    assert _pos_t((await pb.positions("acc_p"))[0]) == (2400, 2400, 30_369_108, 12_653)


async def test_sma_cross_signals_exact_vs_integer_reference_constant_and_long_window() -> None:
    # 1. Random walk signal parity against integer reference implementation.
    rng = random.Random(20261228)
    path_e4 = [100_000]
    for _ in range(250):
        path_e4.append(max(10_000, path_e4[-1] + rng.randint(-1_500, 1_500)))

    ref_q: deque[int] = deque(maxlen=5)
    prev_sign: int | None = None
    expected_signals: list[tuple[int, str]] = []
    for idx, px_e4 in enumerate(path_e4):
        ref_q.append(px_e4)
        if len(ref_q) < 5:
            continue
        diff = sum(list(ref_q)[-3:]) * 5 - sum(ref_q) * 3
        sign = 1 if diff > 0 else (-1 if diff < 0 else 0)
        if prev_sign is not None:
            if prev_sign <= 0 and sign > 0:
                expected_signals.append((idx, "BUY"))
            elif prev_sign >= 0 and sign < 0:
                expected_signals.append((idx, "SELL"))
        prev_sign = sign
    assert len(expected_signals) > 10

    broker = FakeBroker(initial_cash=1_000_000.0, auto_fill=True)
    params = SmaCrossParams(account="acc_sim", symbol="600000.SH", fast_window=3, slow_window=5, qty=100)
    strat, ctx = await _start_sma(broker, params, "sma_ref")
    actual_signals: list[tuple[int, str]] = []
    for idx, px_e4 in enumerate(path_e4):
        # Reset inventory before each step so every crossover can emit an order.
        broker.set_position("acc_sim", "600000.SH", total_qty=100, sellable_qty=100, cost=1000.0)
        if expected_signals and any(i == idx and s == "BUY" for i, s in expected_signals):
            broker._pos.clear()
        before = len(broker.placed_orders)
        px = _money.e4_to_yuan(px_e4)
        await strat.on_quote(ctx, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
        if len(broker.placed_orders) > before:
            actual_signals.append((idx, broker.placed_orders[-1].side))
    assert actual_signals == expected_signals

    # 2. Constant price across 1,000 levels produces zero signals.
    broker_c = FakeBroker(initial_cash=1_000_000.0, auto_fill=True)
    strat_c, ctx_c = await _start_sma(broker_c, params, "sma_const")
    for lvl in range(10_000, 11_000):
        px = _money.e4_to_yuan(lvl)
        strat_c._prices.clear()
        strat_c._prev_sign = None
        for _ in range(7):
            await strat_c.on_quote(ctx_c, QuoteView(symbol="600000.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert broker_c.placed_orders == []

    # 3. 1000/1001 long window detects 0.001 tiny difference as golden cross.
    broker_l = FakeBroker(initial_cash=1_000_000.0, auto_fill=True)
    params_l = SmaCrossParams(account="acc_sim", symbol="510300.SH", fast_window=1000, slow_window=1001, qty=100)
    strat_l, ctx_l = await _start_sma(broker_l, params_l, "sma_long")
    for _ in range(1001):
        await strat_l.on_quote(ctx_l, QuoteView(symbol="510300.SH", last_price=1.0, ask1=1.0, bid1=1.0))  # type: ignore[arg-type]
    await strat_l.on_quote(ctx_l, QuoteView(symbol="510300.SH", last_price=1.001, ask1=1.001, bid1=1.001))  # type: ignore[arg-type]
    assert len(broker_l.placed_orders) == 1 and broker_l.placed_orders[0].side == "BUY"


async def test_sma_cross_pricing_zero_offset_empty_book_and_nonzero_offset_alignment() -> None:
    # 1. Invalid non-finite price_offset fails on_start.
    for bad_off in (float("nan"), float("inf"), float("-inf")):
        fb_bad = FakeBroker()
        with pytest.raises(ValueError, match="price_offset"):
            await _start_sma(
                fb_bad,
                SmaCrossParams(
                    account="acc_sim", symbol="510300.SH", fast_window=2, slow_window=4, price_offset=bad_off
                ),
            )

    # 2. Zero offset submits exact ETF price 1.283 without calling instrument().
    class _FailingInstBroker(FakeBroker):
        def __init__(self) -> None:
            super().__init__(initial_cash=100_000.0, auto_fill=True)
            self.inst_calls = 0
            self.inst_mode: str = "raise"

        async def instrument(self, symbol: str) -> InstrumentView:
            self.inst_calls += 1
            if self.inst_mode == "raise":
                raise RuntimeError("refdata unavailable")
            if self.inst_mode == "none":
                return InstrumentView(symbol=symbol, exchange="SH", price_tick=None)
            return InstrumentView(symbol=symbol, exchange="SH", price_tick=0.001)

    fb0 = _FailingInstBroker()
    p0 = SmaCrossParams(account="acc_sim", symbol="510300.SH", fast_window=2, slow_window=4, qty=100, price_offset=0.0)
    s0, c0 = await _start_sma(fb0, p0, "sma_zero")
    for px in (1.29, 1.26, 1.25, 1.24):
        await s0.on_quote(c0, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    await s0.on_quote(c0, QuoteView(symbol="510300.SH", last_price=1.283, ask1=1.283, bid1=1.282))  # type: ignore[arg-type]
    assert fb0.inst_calls == 0
    assert [o.price for o in fb0.placed_orders] == [1.283]

    # 3. Empty book fallback (0.0 and None) for both zero and non-zero offset.
    for offset, exp_buy, exp_sell in ((0.0, 11.0, 9.0), (0.0015, 11.001, 8.999)):
        for empty_val in (0.0, None):
            fb_e = FakeBroker(initial_cash=100_000.0, auto_fill=True)
            fb_e.set_instrument(InstrumentView(symbol="510300.SH", exchange="SH", price_tick=0.001))
            pe = SmaCrossParams(
                account="acc_sim", symbol="510300.SH", fast_window=2, slow_window=4, qty=100, price_offset=offset
            )
            se, ce = await _start_sma(fb_e, pe, "sma_empty")
            for px in (10.5, 10.4, 10.3, 10.2):
                await se.on_quote(ce, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
            await se.on_quote(ce, QuoteView(symbol="510300.SH", last_price=11.0, ask1=empty_val, bid1=11.0))  # type: ignore[arg-type]
            fb_e.rollover_t_plus_1()
            for px in (10.8, 10.7):
                await se.on_quote(ce, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
            await se.on_quote(ce, QuoteView(symbol="510300.SH", last_price=9.0, ask1=9.0, bid1=empty_val))  # type: ignore[arg-type]
            assert [(o.side, o.price) for o in fb_e.placed_orders] == [("BUY", exp_buy), ("SELL", exp_sell)]

    # 4. Non-zero offset: missing/failing tick skips with warning and recovers once tick is available.
    fb_r = _FailingInstBroker()
    pr = SmaCrossParams(
        account="acc_sim", symbol="510300.SH", fast_window=2, slow_window=4, qty=100, price_offset=0.0015
    )
    sr, cr = await _start_sma(fb_r, pr, "sma_rec")
    for px in (1.30, 1.29, 1.28, 1.27, 1.31):
        await sr.on_quote(cr, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert fb_r.placed_orders == []
    fb_r.inst_mode = "none"
    for px in (1.26, 1.25, 1.35):
        await sr.on_quote(cr, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert fb_r.placed_orders == []
    fb_r.inst_mode = "ok"
    for px in (1.24, 1.23, 1.22, 1.33):
        await sr.on_quote(cr, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
    assert [(o.side, o.price) for o in fb_r.placed_orders] == [("BUY", 1.331)]
    assert isinstance(cr.log, NullLogger) and any(lvl == "WARNING" for lvl, _, _ in cr.log.records)  # type: ignore[attr-defined]

    # 5. Extreme offset (1e308 or pushing price <= 0) warns and skips without crashing.
    for ext_off in (1e308, -100.0):
        fb_x = FakeBroker(initial_cash=100_000.0, auto_fill=True)
        fb_x.set_instrument(InstrumentView(symbol="510300.SH", exchange="SH", price_tick=0.001))
        px_params = SmaCrossParams(
            account="acc_sim", symbol="510300.SH", fast_window=2, slow_window=4, qty=100, price_offset=ext_off
        )
        sx, cx = await _start_sma(fb_x, px_params, "sma_ext")
        for px in (1.30, 1.29, 1.28, 1.27, 1.31):
            await sx.on_quote(cx, QuoteView(symbol="510300.SH", last_price=px, ask1=px, bid1=px))  # type: ignore[arg-type]
        assert fb_x.placed_orders == []
        assert any(lvl == "WARNING" for lvl, _, _ in cx.log.records)  # type: ignore[attr-defined]

