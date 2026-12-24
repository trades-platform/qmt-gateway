"""Comprehensive unit & PaperBroker tests for ``qgw_strategy.exec`` (Phase 1, doc/execution-policy.md)."""

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any

import pytest

from qgw_strategy.api import (
    ChildOrderView,
    Context,
    ExecRequest,
    InstrumentView,
    MarketPhase,
    OrderOutcomeUnknown,
    OrderRejected,
    OrderView,
    Params,
    ParentOrderView,
    QuoteView,
    RiskPausedError,
    StartSnapshot,
    Strategy,
)
from qgw_strategy.exec import (
    ExecConfig,
    ExecJournal,
    ExecLimitError,
    ExecPolicy,
    ExecProfileConfig,
    ExecutionManager,
    ExecValidationError,
    PolicyContext,
)
from qgw_strategy.exec.rules import CST_TZ
from qgw_strategy.testing import FakeBroker, NullLogger, PaperBroker, TestContext

# ------------------------------------------------------------------ Helpers


def _cst_us(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    dt = datetime.datetime(year, month, day, hour, minute, second, tzinfo=CST_TZ)
    return int(dt.timestamp() * 1_000_000)


class _Clock:
    def __init__(self, now_us: int, phase: MarketPhase = "CONTINUOUS") -> None:
        self.now_us = now_us
        self.phase: MarketPhase = phase

    def advance_s(self, seconds: float) -> None:
        self.now_us += int(round(seconds * 1_000_000))


def _make_harness(
    *,
    broker: FakeBroker | None = None,
    clock: _Clock | None = None,
    config: ExecConfig | None = None,
    journal: Any = None,
    policy_registry: dict[str, type[ExecPolicy]] | None = None,
) -> tuple[FakeBroker, _Clock, ExecutionManager, list[ParentOrderView]]:
    clk = clock or _Clock(_cst_us(2026, 12, 24, 10, 0, 0))
    fb = broker or FakeBroker(
        accounts=("acc1",),
        initial_cash_e4=10_000_000_000,
        auto_fill=False,
        defer_cancel=False,
        now_us=clk.now_us,
    )
    events: list[ParentOrderView] = []
    mgr = ExecutionManager(
        broker=fb,
        config=config,
        journal=journal,
        now_us_fn=lambda: clk.now_us,
        market_phase_fn=lambda: clk.phase,
        log=NullLogger(),
        on_parent_cb=lambda p: events.append(p),
        policy_registry=policy_registry,
    )

    async def _on_ord(ov: OrderView) -> None:
        fb.set_now_us(clk.now_us)
        await mgr.on_order(ov)

    fb.on_order_cb = _on_ord
    return fb, clk, mgr, events


# ------------------------------------------------------------------ 1. Passive-then-chase happy paths


async def test_passive_then_chase_buy_happy_path_fake_broker() -> None:
    fb, clk, mgr, events = _make_harness()
    fb.set_instrument(
        InstrumentView(
            symbol="600000.SH",
            exchange="SH",
            price_tick_e4=100,
            down_limit_e4=110_000,
            up_limit_e4=135_000,
        )
    )
    await mgr.on_quote(
        QuoteView(
            symbol="600000.SH",
            last_price_e4=123_100,
            bid1_e4=123_000,
            ask1_e4=123_300,
            ts_us=clk.now_us,
        )
    )

    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=1000,
            limit_price_e4=125_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 10, "max_chases": 2, "max_slippage_bp": 50},
            parent_id="p_happy",
        )
    )
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "WORKING"
    assert len(fb.placed_orders) == 1
    assert fb.placed_orders[0].cid == "ex:p_happy:001"
    assert fb.placed_orders[0].price_e4 == 123_000  # passive bid1
    assert fb.placed_orders[0].qty == 1000

    # Advance 5s: still waiting, no cancel yet
    clk.advance_s(5)
    await mgr.tick()
    assert len(fb.placed_orders) == 1
    assert fb.cancelled_uids == []

    # Refresh quote before 10s so quote remains fresh, advance remaining 5s -> triggers cancel & chase!
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(
            symbol="600000.SH",
            last_price_e4=123_200,
            bid1_e4=123_100,
            ask1_e4=123_300,
            ts_us=clk.now_us,
        )
    )
    assert fb.cancelled_uids == [fb.placed_orders[0].order_uid]
    assert len(fb.placed_orders) == 2
    assert fb.placed_orders[1].cid == "ex:p_happy:002"
    assert fb.placed_orders[1].price_e4 == 123_300  # chased ask1
    assert fb.placed_orders[1].qty == 1000

    # Fill child 2 -> parent DONE
    await fb.fill_order(fb.placed_orders[1].order_uid, fill_price_e4=123_300)
    p_done = mgr.get_parent(ref.parent_id)
    assert p_done is not None
    assert p_done.state == "DONE"
    assert p_done.filled_qty == 1000
    assert p_done.open_child_qty == 0
    assert events[-1].state == "DONE"


async def test_passive_then_chase_sell_with_extra_ticks() -> None:
    fb, clk, mgr, _events = _make_harness()
    fb.set_position("acc1", "600000.SH", total_qty=500, sellable_qty=500)
    fb.set_instrument(
        InstrumentView(
            symbol="600000.SH",
            exchange="SH",
            price_tick_e4=100,
            down_limit_e4=90_000,
            up_limit_e4=110_000,
        )
    )
    await mgr.on_quote(
        QuoteView(
            symbol="600000.SH",
            last_price_e4=100_000,
            bid1_e4=99_900,
            ask1_e4=100_100,
            ts_us=clk.now_us,
        )
    )

    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="SELL",
            qty=500,
            limit_price_e4=99_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "max_chases": 1, "extra_ticks": 1, "max_slippage_bp": 100},
        )
    )
    assert fb.placed_orders[0].price_e4 == 100_100  # passive ask1

    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(
            symbol="600000.SH",
            last_price_e4=100_000,
            bid1_e4=99_900,
            ask1_e4=100_100,
            ts_us=clk.now_us,
        )
    )
    assert len(fb.placed_orders) == 2
    assert fb.placed_orders[1].price_e4 == 99_800  # bid1 (99_900) - 1 tick (100)
    await fb.fill_order(fb.placed_orders[1].order_uid, fill_price_e4=99_800)
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "DONE" and p.filled_qty == 500


async def test_passive_then_chase_paper_broker_end_to_end() -> None:
    """Verify passive_then_chase runs seamlessly on PaperBroker (passive rests -> cancel -> chase fills)."""
    clk = _Clock(_cst_us(2026, 12, 24, 10, 5, 0))
    mgr_box: list[ExecutionManager] = []

    async def _paper_order_cb(ov: OrderView) -> None:
        if mgr_box:
            await mgr_box[0].on_order(ov)

    pb = PaperBroker(
        accounts=("acc_p",),
        initial_cash_e4=10_000_000_000,
        now_us_fn=lambda: clk.now_us,
        trading_day_fn=lambda: "20261224",
        on_order_cb=_paper_order_cb,
    )
    mgr = ExecutionManager(
        broker=pb,
        now_us_fn=lambda: clk.now_us,
        market_phase_fn=lambda: clk.phase,
        log=NullLogger(),
    )
    mgr_box.append(mgr)

    q0 = QuoteView(symbol="600000.SH", last_price_e4=100_100, bid1_e4=100_000, ask1_e4=100_200, ts_us=clk.now_us)
    await pb.on_quote(q0)
    await mgr.on_quote(q0)

    # Passive BUY @ bid1=100_000 < ask1=100_200 -> rests on PaperBroker!
    ref = await mgr.execute(
        ExecRequest(
            account="acc_p",
            symbol="600000.SH",
            side="BUY",
            qty=200,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "max_chases": 2},
        )
    )
    assert len(await pb.open_orders("acc_p")) == 1
    p_mid = mgr.get_parent(ref.parent_id)
    assert p_mid is not None and p_mid.state == "WORKING" and p_mid.filled_qty == 0

    # Advance 5s with fresh quote -> cancels passive order, chases ask1=100_200 -> PaperBroker fills immediately!
    clk.advance_s(5)
    q1 = QuoteView(symbol="600000.SH", last_price_e4=100_100, bid1_e4=100_000, ask1_e4=100_200, ts_us=clk.now_us)
    await pb.on_quote(q1)
    await mgr.on_quote(q1)

    p_done = mgr.get_parent(ref.parent_id)
    assert p_done is not None and p_done.state == "DONE" and p_done.filled_qty == 200
    assert await pb.open_orders("acc_p") == []
    pos = await pb.positions("acc_p")
    assert len(pos) == 1 and pos[0].total_qty == 200 and pos[0].sellable_qty == 0  # T+1 preserved


# ------------------------------------------------------------------ 2. builtin:limit & profile config


async def test_builtin_limit_profile_and_timeout() -> None:
    cfg = ExecConfig(
        default_profile="direct",
        profiles={
            "direct": ExecProfileConfig(policy="builtin:limit", params={"price": "limit", "timeout_s": 10}),
        },
    )
    fb, clk, mgr, _ = _make_harness(config=cfg)
    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=200,
            limit_price_e4=100_000,
        )
    )
    assert len(fb.placed_orders) == 1 and fb.placed_orders[0].price_e4 == 100_000

    # Unknown param must fail strict validation
    with pytest.raises(ExecValidationError):
        await mgr.execute(
            ExecRequest(
                account="acc1",
                symbol="600000.SH",
                side="BUY",
                qty=100,
                limit_price_e4=100_000,
                policy="builtin:limit",
                params={"unknown_knob": 123},
            )
        )

    # Timeout expires resting limit order cleanly
    clk.advance_s(10)
    await mgr.tick()
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "EXPIRED" and p.reason == "limit_timeout"
    assert p.open_child_qty == 0


# ------------------------------------------------------------------ 3. Partial fill during cancel & unproven_qty (I2)


async def test_partial_fill_during_cancel_waits_for_unproven_zero_no_overfill() -> None:
    """Doc §3.4 & §4.1 I2: wait for terminal AND unproven_qty==0 before chasing exact remaining qty."""
    clk = _Clock(_cst_us(2026, 12, 24, 10, 10, 0))
    fb = FakeBroker(
        accounts=("acc1",),
        initial_cash_e4=10_000_000_000,
        auto_fill=False,
        defer_cancel=True,  # cancel transitions to CANCEL_PENDING until explicitly finalized!
        now_us=clk.now_us,
    )
    fb, clk, mgr, _ = _make_harness(broker=fb, clock=clk)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=123_100, bid1_e4=123_000, ask1_e4=123_300, ts_us=clk.now_us)
    )

    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=1000,
            limit_price_e4=125_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 10, "max_chases": 2},
        )
    )
    uid1 = fb.placed_orders[0].order_uid

    # Partial fill 300 while resting
    await fb.partial_fill(uid1, 300, fill_price_e4=123_000)
    p1 = mgr.get_parent(ref.parent_id)
    assert p1 is not None and p1.filled_qty == 300 and p1.open_child_qty == 700

    # Wait 10s -> cancel initiated -> child enters CANCEL_PENDING; MUST NOT place child 2 yet!
    clk.advance_s(10)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=123_200, bid1_e4=123_100, ask1_e4=123_300, ts_us=clk.now_us)
    )
    assert fb.cancelled_uids == [uid1]
    assert len(fb.placed_orders) == 1  # I2: NO replacement during CANCEL_PENDING!

    # Race fill +100 during cancel, broker reports CANCELLED with unproven_qty=600 -> STILL MUST NOT place child 2!
    ov_unproven = await fb.complete_cancel(uid1, extra_fill_qty=100, fill_price_e4=123_000, unproven_qty=600)
    assert ov_unproven.state == "CANCELLED" and ov_unproven.filled_qty == 400 and ov_unproven.unproven_qty == 600
    assert len(fb.placed_orders) == 1  # I2: STILL blocked because unproven_qty > 0!
    p_unp = mgr.get_parent(ref.parent_id)
    assert p_unp is not None and p_unp.filled_qty == 400 and p_unp.open_child_qty == 600

    # Proof arrives: unproven_qty clears to 0 -> NOW child 2 placed for exact remaining 600!
    ov_settled = await fb.settle_unproven(uid1)
    assert len(fb.placed_orders) == 2
    assert fb.placed_orders[1].qty == 600
    assert fb.placed_orders[1].price_e4 == 123_300

    # Replaying settled order update MUST NOT double-count filled_qty
    await mgr.on_order(ov_settled)
    p_mid = mgr.get_parent(ref.parent_id)
    assert p_mid is not None and p_mid.filled_qty == 400 and p_mid.open_child_qty == 600

    # Fill child 2 (600) -> parent DONE with exact filled_qty == 1000
    await fb.fill_order(fb.placed_orders[1].order_uid, fill_price_e4=123_300)
    p_done = mgr.get_parent(ref.parent_id)
    assert p_done is not None and p_done.state == "DONE" and p_done.filled_qty == 1000
    pos = await fb.positions("acc1")
    assert len(pos) == 1 and pos[0].total_qty == 1000  # ZERO overfill!


async def test_cancel_hits_e_order_terminal_waits_for_fill_convergence() -> None:
    """I2: E_ORDER_TERMINAL on cancel() does NOT fail/suspend parent; waits for terminal on_order."""
    fb, clk, mgr, _ = _make_harness()
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_100, ts_us=clk.now_us)
    )
    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    fb.inject_cancel_error = OrderRejected("E_ORDER_TERMINAL", "already filled")
    clk.advance_s(5)
    await mgr.tick()
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "WORKING"  # NOT FAILED or SUSPENDED

    fb.inject_cancel_error = None
    await fb.fill_order(fb.placed_orders[0].order_uid)
    p_done = mgr.get_parent(ref.parent_id)
    assert p_done is not None and p_done.state == "DONE" and p_done.filled_qty == 100


# ------------------------------------------------------------------ 4. STAR/CB/MAIN/ETF lot & sell odd-lot (I9)


async def test_instrument_class_lot_rules_main_star_cb_etf_and_sell_odd_lot() -> None:
    fb, clk, mgr, _ = _make_harness()

    # MAIN: BUY 50 and BUY 150 rejected; SELL 50 (odd lot) allowed!
    with pytest.raises(ExecValidationError, match="min_buy_qty"):
        await mgr.execute(
            ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=50, limit_price_e4=100_000)
        )
    with pytest.raises(ExecValidationError, match="buy_step"):
        await mgr.execute(
            ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=150, limit_price_e4=100_000)
        )
    fb.set_position("acc1", "600000.SH", total_qty=50, sellable_qty=50)
    s_ref = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="SELL", qty=50, limit_price_e4=100_000)
    )
    assert fb.placed_orders[-1].side == "SELL" and fb.placed_orders[-1].qty == 50
    await fb.fill_order(fb.placed_orders[-1].order_uid)
    assert mgr.get_parent(s_ref.parent_id).state == "DONE"  # type: ignore[union-attr]

    # STAR: BUY 199 rejected, BUY 201 allowed (min=200, step=1)
    with pytest.raises(ExecValidationError, match="min_buy_qty"):
        await mgr.execute(
            ExecRequest(account="acc1", symbol="688981.SH", side="BUY", qty=199, limit_price_e4=500_000)
        )
    star_ref = await mgr.execute(
        ExecRequest(account="acc1", symbol="688981.SH", side="BUY", qty=201, limit_price_e4=500_000)
    )
    assert fb.placed_orders[-1].qty == 201
    await fb.fill_order(fb.placed_orders[-1].order_uid)
    assert mgr.get_parent(star_ref.parent_id).state == "DONE"  # type: ignore[union-attr]

    # CB: BUY 15 rejected (step=10), BUY 10 accepted with tick=10 (¥0.001); SELL 7 (odd lot) accepted
    with pytest.raises(ExecValidationError, match="buy_step"):
        await mgr.execute(
            ExecRequest(account="acc1", symbol="113050.SH", side="BUY", qty=15, limit_price_e4=1_200_000)
        )
    cb_ref = await mgr.execute(
        ExecRequest(account="acc1", symbol="113050.SH", side="BUY", qty=10, limit_price_e4=1_200_127)
    )
    assert fb.placed_orders[-1].qty == 10 and fb.placed_orders[-1].price_e4 == 1_200_120  # BUY rounds down to tick=10
    await fb.fill_order(fb.placed_orders[-1].order_uid)
    assert mgr.get_parent(cb_ref.parent_id).state == "DONE"  # type: ignore[union-attr]

    fb.set_position("acc1", "113050.SH", total_qty=7, sellable_qty=7)
    cb_sell = await mgr.execute(
        ExecRequest(account="acc1", symbol="113050.SH", side="SELL", qty=7, limit_price_e4=1_200_123)
    )
    assert fb.placed_orders[-1].qty == 7 and fb.placed_orders[-1].price_e4 == 1_200_130  # SELL rounds up to tick=10
    await fb.fill_order(fb.placed_orders[-1].order_uid)
    assert mgr.get_parent(cb_sell.parent_id).state == "DONE"  # type: ignore[union-attr]

    # ETF: tick=10 (¥0.001), min=100, step=100
    etf_ref = await mgr.execute(
        ExecRequest(account="acc1", symbol="510300.SH", side="BUY", qty=100, limit_price_e4=40_129)
    )
    assert fb.placed_orders[-1].price_e4 == 40_120
    await fb.fill_order(fb.placed_orders[-1].order_uid)
    assert mgr.get_parent(etf_ref.parent_id).state == "DONE"  # type: ignore[union-attr]


async def test_star_buy_partial_fill_below_min_buy_qty_vs_above_and_sell_odd_lot_sweep() -> None:
    """I9: STAR BUY 300 filled 150 -> rem 150 < 200 -> EXPIRED(below_min_buy_qty);
    STAR BUY 300 filled 50 -> rem 250 >= 200 (step=1) -> exact 250;
    STAR SELL 300 filled 150 -> rem 150 odd lot -> sweeps all 150!"""
    fb, clk, mgr, _ = _make_harness()
    await mgr.on_quote(
        QuoteView(symbol="688981.SH", last_price_e4=500_000, bid1_e4=499_900, ask1_e4=500_100, ts_us=clk.now_us)
    )

    # Case A: STAR BUY 300 -> partial fill 150 -> cancel -> rem 150 < 200 -> EXPIRED(below_min_buy_qty)
    r_below = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="688981.SH",
            side="BUY",
            qty=300,
            limit_price_e4=505_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    uid_a = fb.placed_orders[-1].order_uid
    await fb.partial_fill(uid_a, 150)
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="688981.SH", last_price_e4=500_000, bid1_e4=499_900, ask1_e4=500_100, ts_us=clk.now_us)
    )
    p_below = mgr.get_parent(r_below.parent_id)
    assert p_below is not None and p_below.state == "EXPIRED" and p_below.reason == "below_min_buy_qty"
    assert len(p_below.children) == 1  # NO illegal odd-lot buy child placed!

    # Case B: STAR BUY 300 -> partial fill 50 -> cancel -> rem 250 >= 200 (buy_step=1) -> exact 250 chased!
    r_exact = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="688981.SH",
            side="BUY",
            qty=300,
            limit_price_e4=505_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    uid_b = fb.placed_orders[-1].order_uid
    await fb.partial_fill(uid_b, 50)
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="688981.SH", last_price_e4=500_000, bid1_e4=499_900, ask1_e4=500_100, ts_us=clk.now_us)
    )
    p_exact = mgr.get_parent(r_exact.parent_id)
    assert p_exact is not None and len(p_exact.children) == 2 and p_exact.children[1].qty == 250
    await fb.fill_order(p_exact.children[1].order_uid)
    assert mgr.get_parent(r_exact.parent_id).state == "DONE"  # type: ignore[union-attr]

    # Case C: STAR SELL 300 -> partial fill 150 -> cancel -> rem 150 (odd lot) MUST sweep all 150!
    fb.set_position("acc1", "688981.SH", total_qty=300, sellable_qty=300)
    r_sell = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="688981.SH",
            side="SELL",
            qty=300,
            limit_price_e4=495_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    uid_c = fb.placed_orders[-1].order_uid
    await fb.partial_fill(uid_c, 150)
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="688981.SH", last_price_e4=500_000, bid1_e4=499_900, ask1_e4=500_100, ts_us=clk.now_us)
    )
    p_sell = mgr.get_parent(r_sell.parent_id)
    assert p_sell is not None and len(p_sell.children) == 2 and p_sell.children[1].qty == 150
    await fb.fill_order(p_sell.children[1].order_uid)
    assert mgr.get_parent(r_sell.parent_id).state == "DONE"  # type: ignore[union-attr]


# ------------------------------------------------------------------ 5. Limit-up/down, slippage clamping & stale quote


async def test_limit_up_no_zero_price_and_chase_to_limit_and_slippage_clamping() -> None:
    fb, clk, mgr, _ = _make_harness()
    fb.set_instrument(
        InstrumentView(
            symbol="600000.SH",
            exchange="SH",
            price_tick_e4=100,
            down_limit_e4=90_000,
            up_limit_e4=110_000,
        )
    )
    # Limit-up locked quote: bid1=110_000, ask1=None
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=110_000, bid1_e4=110_000, ask1_e4=None, ts_us=clk.now_us)
    )

    # chase_to_limit=False -> after wait & cancel, expires without placing 0-price order!
    r_no = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=110_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "chase_to_limit": False},
        )
    )
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=110_000, bid1_e4=110_000, ask1_e4=None, ts_us=clk.now_us)
    )
    p_no = mgr.get_parent(r_no.parent_id)
    assert p_no is not None and p_no.state == "EXPIRED" and p_no.reason == "limit_locked_no_opposite_quote"
    assert len(p_no.children) == 1 and all(c.price_e4 > 0 for c in p_no.children)

    # chase_to_limit=True -> falls back to up_limit_e4 (110_000)
    r_yes = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=110_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "chase_to_limit": True},
        )
    )
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=110_000, bid1_e4=110_000, ask1_e4=None, ts_us=clk.now_us)
    )
    p_yes = mgr.get_parent(r_yes.parent_id)
    assert p_yes is not None and len(p_yes.children) == 2 and p_yes.children[1].price_e4 == 110_000
    await mgr.cancel_parent(r_yes)

    # Slippage clamping: ref_price=100_000, max_slippage_bp=50 -> cap 100_500 even if ask1 jumps to 105_000!
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_100, ts_us=clk.now_us)
    )
    r_slip = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=108_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "max_slippage_bp": 50},
        )
    )
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=104_000, bid1_e4=103_900, ask1_e4=105_000, ts_us=clk.now_us)
    )
    p_slip = mgr.get_parent(r_slip.parent_id)
    assert p_slip is not None and len(p_slip.children) == 2
    assert p_slip.children[1].price_e4 == 100_500  # strictly clamped to 100_000 * 1.0050!
    await mgr.cancel_parent(r_slip)

    # Limit-down SELL + SELL slippage clamping: bid1=None -> chase_to_limit=False expires;
    # bid1 drops to 95_000 with ref=100_000, max_slippage_bp=50 -> clamped to 99_500!
    fb.set_position("acc1", "600000.SH", total_qty=200, sellable_qty=200)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=90_000, bid1_e4=None, ask1_e4=90_000, ts_us=clk.now_us)
    )
    r_ld = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="SELL",
            qty=100,
            limit_price_e4=90_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "chase_to_limit": False},
        )
    )
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=90_000, bid1_e4=None, ask1_e4=90_000, ts_us=clk.now_us)
    )
    p_ld = mgr.get_parent(r_ld.parent_id)
    assert p_ld is not None and p_ld.state == "EXPIRED" and p_ld.reason == "limit_locked_no_opposite_quote"

    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=99_900, ask1_e4=100_000, ts_us=clk.now_us)
    )
    r_sell_slip = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="SELL",
            qty=100,
            limit_price_e4=90_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5, "max_slippage_bp": 50},
        )
    )
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=95_000, bid1_e4=95_000, ask1_e4=95_100, ts_us=clk.now_us)
    )
    p_sell_slip = mgr.get_parent(r_sell_slip.parent_id)
    assert p_sell_slip is not None and len(p_sell_slip.children) == 2
    assert p_sell_slip.children[1].price_e4 == 99_500  # clamped to 100_000 * (1 - 0.0050)!


async def test_stale_quote_and_suspended_instrument() -> None:
    fb, clk, mgr, _ = _make_harness(config=ExecConfig(max_quote_age_ms=5_000))

    # Suspended instrument rejected upfront (I3)
    fb.set_instrument(InstrumentView(symbol="600001.SH", exchange="SH", suspended=True))
    with pytest.raises(ExecValidationError, match="suspended"):
        await mgr.execute(
            ExecRequest(account="acc1", symbol="600001.SH", side="BUY", qty=100, limit_price_e4=100_000)
        )

    # Stale quote (>5000ms old) with no_quote="fail" -> FAILED immediately, 0 orders placed
    await mgr.on_quote(
        QuoteView(
            symbol="600000.SH",
            last_price_e4=100_000,
            bid1_e4=100_000,
            ask1_e4=100_100,
            ts_us=clk.now_us - 10_000_000,  # 10s stale
        )
    )
    r_fail = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=101_000,
            policy="builtin:passive_then_chase",
            params={"no_quote": "fail"},
        )
    )
    p_fail = mgr.get_parent(r_fail.parent_id)
    assert p_fail is not None and p_fail.state == "FAILED" and p_fail.reason == "no_valid_quote"
    assert len(fb.placed_orders) == 0

    # Stale quote with no_quote="wait" -> places nothing until a fresh quote arrives
    r_wait = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=101_000,
            policy="builtin:passive_then_chase",
            params={"no_quote": "wait"},
        )
    )
    assert len(fb.placed_orders) == 0
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_100, ts_us=clk.now_us)
    )
    assert len(fb.placed_orders) == 1
    assert mgr.get_parent(r_wait.parent_id).state == "WORKING"  # type: ignore[union-attr]


# ------------------------------------------------------------------ 6. Lunch-break TTL pause & continuous budget


async def test_lunch_break_pauses_ttl_budget_and_chase_timer() -> None:
    """§4.2.2: active_elapsed_ms and policy timers ONLY advance during CONTINUOUS, pausing over 11:30-13:00."""
    clk = _Clock(_cst_us(2026, 12, 24, 11, 29, 55), phase="CONTINUOUS")
    fb, clk, mgr, _ = _make_harness(clock=clk)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_200, ts_us=clk.now_us)
    )

    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 10, "max_chases": 2},
            ttl_s=12,  # 12s continuous budget
        )
    )

    # 11:29:55 -> 11:30:00 (+5s CONTINUOUS)
    clk.advance_s(5)
    await mgr.tick()
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.active_elapsed_ms == 5_000 and len(fb.placed_orders) == 1

    # 11:30:00 -> 13:00:00 (+90m MIDDAY_BREAK): MUST NOT advance elapsed budget or fire timer!
    clk.phase = "MIDDAY_BREAK"
    clk.advance_s(90 * 60)
    await mgr.tick()
    p_lunch = mgr.get_parent(ref.parent_id)
    assert p_lunch is not None
    assert p_lunch.state == "WORKING"
    assert p_lunch.active_elapsed_ms == 5_000
    assert len(fb.placed_orders) == 1 and fb.cancelled_uids == []

    # 13:00:00 -> 13:00:05 (+5s CONTINUOUS): total active_elapsed == 10_000ms -> chase fires!
    clk.phase = "CONTINUOUS"
    clk.advance_s(5)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_200, ts_us=clk.now_us)
    )
    p_chase = mgr.get_parent(ref.parent_id)
    assert p_chase is not None and p_chase.active_elapsed_ms == 10_000
    assert len(fb.placed_orders) == 2 and fb.placed_orders[1].price_e4 == 100_200

    # 13:00:05 -> 13:00:07 (+2s CONTINUOUS): active_elapsed == 12_000ms == ttl_budget_ms -> TTL expires!
    clk.advance_s(2)
    await mgr.tick()
    p_exp = mgr.get_parent(ref.parent_id)
    assert p_exp is not None and p_exp.state == "EXPIRED" and p_exp.reason == "ttl_exhausted"
    assert p_exp.active_elapsed_ms == 12_000 and p_exp.open_child_qty == 0


# ------------------------------------------------------------------ 7. 14:57-15:00 close expiry & morning NO_CANCEL


async def test_1457_close_no_cancel_with_and_without_open_child() -> None:
    """§4.2.3: at 14:57 NO_CANCEL, open child is NOT cancelled (awaits close match -> DONE or EXPIRED);
    parent without open child immediately expires with market_close_no_cancel."""
    clk = _Clock(_cst_us(2026, 12, 24, 14, 56, 55), phase="CONTINUOUS")
    fb, clk, mgr, _ = _make_harness(clock=clk)
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_200, ts_us=clk.now_us)
    )

    # Parent A: has a resting child before 14:57
    r_open = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    # Parent B: waiting for quote (no open child)
    r_empty = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="000001.SZ",
            side="BUY",
            qty=100,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"no_quote": "wait"},
        )
    )
    assert len(fb.placed_orders) == 1

    # Enter 14:57:00 closing NO_CANCEL window
    clk.advance_s(5)
    clk.phase = "NO_CANCEL"
    await mgr.tick()

    # Parent B (no open child) immediately expires with market_close_no_cancel
    p_b = mgr.get_parent(r_empty.parent_id)
    assert p_b is not None and p_b.state == "EXPIRED" and p_b.reason == "market_close_no_cancel"

    # Parent A (resting child) is NOT cancelled; chase timer frozen during 14:57-15:00!
    p_a = mgr.get_parent(r_open.parent_id)
    assert p_a is not None and p_a.state == "WORKING"
    assert fb.cancelled_uids == []

    # 15:00:00 CLOSED + broker end-of-day cancel -> Parent A converges to EXPIRED(market_close)
    clk.advance_s(180)
    clk.phase = "CLOSED"
    await mgr.tick()
    assert mgr.get_parent(r_open.parent_id).state == "WORKING"  # type: ignore[union-attr]  # waiting for child terminal
    await fb.external_cancel(fb.placed_orders[0].order_uid)
    p_a_end = mgr.get_parent(r_open.parent_id)
    assert p_a_end is not None and p_a_end.state == "EXPIRED" and p_a_end.reason == "market_close"

    # Sub-case: resting child fills during 14:57-15:00 closing auction -> parent converges to DONE!
    clk2 = _Clock(_cst_us(2026, 12, 24, 14, 56, 55), phase="CONTINUOUS")
    fb2, clk2, mgr2, _ = _make_harness(clock=clk2)
    await mgr2.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_200, ts_us=clk2.now_us)
    )
    r_fill = await mgr2.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    clk2.advance_s(5)
    clk2.phase = "NO_CANCEL"
    await mgr2.tick()
    assert fb2.cancelled_uids == []
    await fb2.fill_order(fb2.placed_orders[0].order_uid)
    p_fill = mgr2.get_parent(r_fill.parent_id)
    assert p_fill is not None and p_fill.state == "DONE" and p_fill.filled_qty == 100


async def test_morning_no_cancel_defers_cancel_until_continuous() -> None:
    """§4.2.3: morning 09:20-09:25 NO_CANCEL defers cancel without double-ordering until CONTINUOUS."""
    clk = _Clock(_cst_us(2026, 12, 24, 9, 19, 55), phase="CONTINUOUS")
    fb, clk, mgr, _ = _make_harness(clock=clk)
    ref = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000)
    )

    # Enter morning 09:22 NO_CANCEL and request cancel_parent
    clk.now_us = _cst_us(2026, 12, 24, 9, 22, 0)
    clk.phase = "NO_CANCEL"
    await mgr.cancel_parent(ref, reason="user")
    assert fb.cancelled_uids == []  # deferred during morning NO_CANCEL
    assert mgr.get_parent(ref.parent_id).state == "CANCELLING"  # type: ignore[union-attr]

    # Enter 09:30 CONTINUOUS -> deferred cancel flushes and parent converges to CANCELLED
    clk.now_us = _cst_us(2026, 12, 24, 9, 30, 0)
    clk.phase = "CONTINUOUS"
    await mgr.tick()
    assert fb.cancelled_uids == [fb.placed_orders[0].order_uid]
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "CANCELLED" and p.reason == "user"


# ------------------------------------------------------------------ 8. Adversarial I1/I2/I4/I5/I6/I7 & SUSPENDED tests


class _GreedyOverfillPolicy(ExecPolicy):
    """Adversarial policy attempting to overbuy 5x parent qty and spawn concurrent children."""

    Params = Params

    async def on_start(self, pc: PolicyContext) -> None:
        await pc.place_child(100_000, qty=5000)  # I1 must cap to parent.qty (200)
        await pc.place_child(100_000, qty=200)  # I5 must block concurrent 2nd child!

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        await pc.place_child(100_000, qty=200)  # I2 must block while CANCEL_PENDING!


class _CancelStormPolicy(ExecPolicy):
    """Adversarial policy attempting unbounded cancel-replace cycles."""

    Params = Params

    async def on_start(self, pc: PolicyContext) -> None:
        await pc.place_child(100_000)
        pc.set_timer("spam", 2.0)

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        await pc.cancel_all_children()

    async def on_child(self, pc: PolicyContext, child: ChildOrderView) -> None:
        if child.is_terminal and pc.remaining_qty() > 0:
            if await pc.place_child(100_000) is not None:
                pc.set_timer("spam", 2.0)


class _CrashingPolicy(ExecPolicy):
    Params = Params

    async def on_start(self, pc: PolicyContext) -> None:
        await pc.place_child(100_000)
        pc.set_timer("boom", 1.0)

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        raise RuntimeError("plugin exploded")


async def test_i1_i2_i5_no_overfill_against_greedy_policy() -> None:
    clk = _Clock(_cst_us(2026, 12, 24, 10, 0, 0))
    fb = FakeBroker(accounts=("acc1",), initial_cash_e4=10_000_000_000, auto_fill=False, defer_cancel=True)
    fb, clk, mgr, _ = _make_harness(
        broker=fb,
        clock=clk,
        policy_registry={"test:greedy": _GreedyOverfillPolicy},
    )
    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=200,
            limit_price_e4=100_000,
            policy="test:greedy",
        )
    )
    assert len(fb.placed_orders) == 1
    assert fb.placed_orders[0].qty == 200  # I1 capped 5000 -> 200, I5 blocked 2nd concurrent order

    # Put child into CANCEL_PENDING via cancel_parent and verify place_child is blocked
    await mgr.cancel_parent(ref)
    assert len(fb.placed_orders) == 1
    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "CANCELLING" and p.open_child_qty == 200


async def test_i4_max_replaces_budget_and_max_active_parents_cap() -> None:
    cfg = ExecConfig(max_replaces_per_parent=2, max_active_parents=1, min_reprice_interval_s=1.0)
    fb, clk, mgr, _ = _make_harness(config=cfg, policy_registry={"test:storm": _CancelStormPolicy})
    ref = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_000,
            policy="test:storm",
        )
    )
    # 2nd concurrent parent blocked by max_active_parents=1
    with pytest.raises(ExecLimitError, match="max_active_parents"):
        await mgr.execute(
            ExecRequest(account="acc1", symbol="000001.SZ", side="BUY", qty=100, limit_price_e4=100_000)
        )

    # Initial child (0 replaces) -> replace #1 -> replace #2 -> replace #3 BLOCKED -> EXPIRED(max_replaces_reached)
    for _ in range(3):
        clk.advance_s(2)
        await mgr.tick()

    p = mgr.get_parent(ref.parent_id)
    assert p is not None and p.state == "EXPIRED" and p.reason == "max_replaces_reached"
    assert p.replaces_used == 2
    assert len(fb.placed_orders) == 3  # 1 initial + 2 replaces


async def test_suspended_on_external_cancel_unknown_outcome_risk_pause_and_not_live() -> None:
    fb, clk, mgr, _ = _make_harness()
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_100, ts_us=clk.now_us)
    )

    # 1) External cancel -> SUSPENDED(external_cancel), never auto-chases; explicit resume works
    r_ext = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_500,
            policy="builtin:passive_then_chase",
            params={"wait_s": 5},
        )
    )
    await fb.external_cancel(fb.placed_orders[-1].order_uid)
    p_ext = mgr.get_parent(r_ext.parent_id)
    assert p_ext is not None and p_ext.state == "SUSPENDED" and p_ext.reason == "external_cancel"
    assert len(fb.placed_orders) == 1  # NO auto-chase!

    await mgr.resume_parent(r_ext)
    p_res = mgr.get_parent(r_ext.parent_id)
    assert p_res is not None and p_res.state == "WORKING" and len(fb.placed_orders) == 2
    await mgr.cancel_parent(r_ext)

    # 2) OrderOutcomeUnknown -> child UNKNOWN holds full qty, parent SUSPENDED(unknown_outcome), NO auto-resubmit!
    fb.inject_error = OrderOutcomeUnknown("E_TIMEOUT", "rpc timeout")
    r_unk = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000)
    )
    fb.inject_error = None
    p_unk = mgr.get_parent(r_unk.parent_id)
    assert p_unk is not None and p_unk.state == "SUSPENDED" and p_unk.reason == "unknown_outcome"
    assert p_unk.open_child_qty == 100 and p_unk.remaining_qty == 0

    # 3) RiskPausedError -> SUSPENDED, never fights risk controls
    fb.inject_error = RiskPausedError("E_RISK_PAUSED", "kill switch")
    r_risk = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000)
    )
    fb.inject_error = None
    p_risk = mgr.get_parent(r_risk.parent_id)
    assert p_risk is not None and p_risk.state == "SUSPENDED" and p_risk.reason == "E_RISK_PAUSED"

    # 4) NotLive during cancel -> SUSPENDED(not_live)
    r_nl = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000)
    )
    fb.set_live(False)
    await mgr.cancel_parent(r_nl)
    p_nl = mgr.get_parent(r_nl.parent_id)
    assert p_nl is not None and p_nl.state == "SUSPENDED" and p_nl.reason == "not_live"
    fb.set_live(True)


async def test_consecutive_rejects_and_policy_exception_fail_safely() -> None:
    fb, clk, mgr, _ = _make_harness(policy_registry={"test:crash": _CrashingPolicy})
    await mgr.on_quote(
        QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_100, ts_us=clk.now_us)
    )

    # Plugin crash cancels open child and transitions parent to FAILED
    r_crash = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_000,
            policy="test:crash",
        )
    )
    clk.advance_s(1)
    await mgr.tick()
    p_crash = mgr.get_parent(r_crash.parent_id)
    assert p_crash is not None and p_crash.state == "FAILED" and p_crash.reason == "policy_error:RuntimeError"
    assert p_crash.open_child_qty == 0

    # 2 consecutive business OrderRejected -> FAILED
    fb.inject_error = OrderRejected("E_PRICE_OUT_OF_RANGE", "bad price")
    r_rej = await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_000,
            policy="builtin:passive_then_chase",
            params={"wait_s": 2},
        )
    )
    # First reject left WORKING; re-quote triggers 2nd reject -> FAILED
    p_rej1 = mgr.get_parent(r_rej.parent_id)
    assert p_rej1 is not None and p_rej1.state == "WORKING"
    # Trigger retry via resume or on_start/timer: for Limit/PassiveThenChase, drive retry by direct place attempt
    await mgr.on_resync("acc1", "test")
    await mgr.resume_parent(r_rej)
    fb.inject_error = None
    p_rej2 = mgr.get_parent(r_rej.parent_id)
    assert p_rej2 is not None and p_rej2.state == "FAILED"
    assert p_rej2.reason == "consecutive_rejects:E_PRICE_OUT_OF_RANGE"


# ------------------------------------------------------------------ 9. Journal durability & Strategy wiring


async def test_file_journal_persistence_idempotency_and_strategy_context_wiring(tmp_path: Path) -> None:
    journal = ExecJournal(tmp_path / "exec.jsonl")
    seen_parents: list[ParentOrderView] = []

    class _DemoStrategy(Strategy):
        Params = Params

        async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None:
            ref = await ctx.execute(
                ExecRequest(
                    account="acc_sim",
                    symbol="600000.SH",
                    side="BUY",
                    qty=100,
                    limit_price_e4=100_000,
                    policy="builtin:limit",
                    parent_id="pid_idem",
                )
            )
            # Duplicate execute with same parent_id returns same ParentRef idempotently
            ref2 = await ctx.execute(
                ExecRequest(
                    account="acc_sim",
                    symbol="600000.SH",
                    side="BUY",
                    qty=100,
                    limit_price_e4=100_000,
                    policy="builtin:limit",
                    parent_id="pid_idem",
                )
            )
            assert ref == ref2

        async def on_parent(self, ctx: Context, parent: ParentOrderView) -> None:
            seen_parents.append(parent)

    fb = FakeBroker(accounts=("acc_sim",), initial_cash_e4=10_000_000_000, auto_fill=True)
    strat = _DemoStrategy()
    ctx_box: list[TestContext] = []

    async def _on_p(p: ParentOrderView) -> None:
        await strat.on_parent(ctx_box[0], p)

    mgr = ExecutionManager(
        broker=fb,
        journal=journal,
        now_us_fn=lambda: fb._now_us,
        market_phase_fn=lambda: "CONTINUOUS",
        log=NullLogger(),
        on_parent_cb=_on_p,
    )
    fb.on_order_cb = mgr.on_order
    ctx = TestContext(strategy_id="demo", params=Params(), broker=fb, exec_manager=mgr)
    ctx_box.append(ctx)

    snap = StartSnapshot(
        mode="live",
        accounts=("acc_sim",),
        orders=(),
        positions={"acc_sim": ()},
        assets={"acc_sim": await fb.asset("acc_sim")},
        restored=False,
        ts_us=ctx.now_us(),
    )
    await strat.on_start(ctx, snap)

    assert len(fb.placed_orders) == 1
    assert fb.placed_orders[0].cid == "ex:pid_idem:001"
    assert ctx.parents(active_only=True) == ()
    all_parents = ctx.parents(active_only=False)
    assert len(all_parents) == 1 and all_parents[0].state == "DONE"
    assert any(p.state == "DONE" for p in seen_parents)

    # Verify durable exec.jsonl records (I6)
    records = journal.load_all()
    evs = [r["ev"] for r in records]
    assert "PARENT_NEW" in evs and "CHILD" in evs and "PSTATE" in evs and "PCKPT" in evs
    assert evs.index("PARENT_NEW") < evs.index("CHILD") < evs.index("PSTATE")


def test_builtin_params_msgspec_json_schema_generation() -> None:
    """Built-in policy Params produce valid JSON Schemas with Chinese metadata for Web ParamsForm."""
    import msgspec

    from qgw_strategy.exec import LimitParams, PassiveThenChaseParams

    s_lim = msgspec.json.schema(LimitParams)
    s_ptc = msgspec.json.schema(PassiveThenChaseParams)
    assert "LimitParams" in s_lim.get("$defs", {})
    assert "PassiveThenChaseParams" in s_ptc.get("$defs", {})
    ptc_props = s_ptc["$defs"]["PassiveThenChaseParams"]["properties"]
    assert ptc_props["wait_s"]["title"] == "挂单等待秒数"
    assert ptc_props["max_slippage_bp"]["maximum"] == 500


async def test_sell_odd_lot_never_split_and_unknown_outcome_poll_resolves() -> None:
    """I9: SELL odd lot is always swept completely even if policy asks for smaller qty;
    §4.2.4: UNKNOWN outcome polls every 2s and converges once broker reports order."""

    class _SplitOddLotPolicy(ExecPolicy):
        Params = Params

        async def on_start(self, pc: PolicyContext) -> None:
            await pc.place_child(100_000, qty=20)  # tries to split 50-share odd lot into 20

    fb, clk, mgr, _ = _make_harness(policy_registry={"test:split_odd": _SplitOddLotPolicy})
    fb.set_position("acc1", "600000.SH", total_qty=50, sellable_qty=50)
    await mgr.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="SELL",
            qty=50,
            limit_price_e4=100_000,
            policy="test:split_odd",
        )
    )
    assert fb.placed_orders[-1].qty == 50  # engine forced full 50-share sweep, never split!

    # OrderOutcomeUnknown resolved via query_orders_by_cids_fn polling on tick()
    polled_cids: list[list[str]] = []
    resolved_orders: list[OrderView] = []

    async def _query_by_cids(cids: list[str]) -> list[OrderView]:
        polled_cids.append(list(cids))
        return list(resolved_orders)

    clk2 = _Clock(_cst_us(2026, 12, 24, 10, 30, 0))
    fb2 = FakeBroker(accounts=("acc1",), initial_cash_e4=10_000_000_000, auto_fill=False, now_us=clk2.now_us)
    mgr2 = ExecutionManager(
        broker=fb2,
        now_us_fn=lambda: clk2.now_us,
        market_phase_fn=lambda: clk2.phase,
        log=NullLogger(),
        query_orders_by_cids_fn=_query_by_cids,
    )
    fb2.inject_error = OrderOutcomeUnknown("E_TIMEOUT", "timeout")
    r_unk = await mgr2.execute(
        ExecRequest(
            account="acc1",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            limit_price_e4=100_000,
            parent_id="p_unk",
        )
    )
    fb2.inject_error = None
    assert mgr2.get_parent("p_unk").state == "SUSPENDED"  # type: ignore[union-attr]

    # Advance 2s -> poll fires and resolves filled child -> parent converges to DONE!
    resolved_orders.append(
        OrderView(
            order_uid=99,
            account="acc1",
            cid="ex:p_unk:001",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            price_e4=100_000,
            state="FILLED",
            filled_qty=100,
            filled_amount_e4=10_000_000,
            unproven_qty=0,
        )
    )
    clk2.advance_s(2.0)
    await mgr2.tick()
    assert polled_cids == [["ex:p_unk:001"]]
    p_done = mgr2.get_parent(r_unk.parent_id)
    assert p_done is not None and p_done.state == "DONE" and p_done.filled_qty == 100


# ------------------------------------------------------------------ 10. E1: Host wiring & OrderOutcomeUnknown


async def test_host_wiring_gateway_broker_unknown_outcome_not_sent_and_terminal_convergence(tmp_path: Path) -> None:
    """E1: Host wires GatewayBroker.query_orders_by_cids + seq_epoch; resolves NOT_SENT, FILLED, CANCELLED & OPEN."""
    from types import SimpleNamespace

    from qmt_gateway.sdk import GatewayError, OrderBiz, OrderState

    from qgw_strategy.exec import MemoryExecJournal
    from qgw_strategy.host import _build_exec_manager
    from qgw_strategy.live import GatewayBroker, IntentLog

    class _FakeSdkClient:
        def __init__(self) -> None:
            self.session_info = SimpleNamespace(seq_epoch="ep-1")
            self.place_error: Exception | None = None
            self.oms_orders: dict[str, Any] = {}
            self.query_calls: list[dict[str, Any]] = []
            self.cancelled_uids: list[int] = []

        async def query_orders(self, **kwargs: Any) -> Any:
            self.query_calls.append(dict(kwargs))
            cids = kwargs.get("client_order_ids") or []
            if cids:
                return SimpleNamespace(orders=[self.oms_orders[c] for c in cids if c in self.oms_orders], as_of={})
            return SimpleNamespace(orders=[], as_of={})

        async def get_instrument_detail(self, *, symbol: str) -> Any:
            return SimpleNamespace(
                detail=SimpleNamespace(
                    symbol=symbol,
                    exchange=symbol.split(".")[-1],
                    name=None,
                    price_tick_e4=100,
                    up_limit_e4=110_000,
                    down_limit_e4=90_000,
                    pre_close_e4=100_000,
                    suspended=False,
                )
            )

        async def get_asset(self, *, account_id: str, with_req_start: bool = True) -> Any:
            return SimpleNamespace(
                stock=SimpleNamespace(available_cash_e4=10_000_000_000, frozen_cash_e4=0, obs_us=1),
                credit=None,
                stale=False,
            )

        async def place_order(self, **kwargs: Any) -> Any:
            if self.place_error is not None:
                raise self.place_error
            raise AssertionError("unexpected place_order without error")

        async def cancel_order(self, *, account_id: str, order_uid: int) -> None:
            self.cancelled_uids.append(order_uid)

    def _oms_snap(
        *,
        uid: int,
        cid: str,
        state: OrderState,
        filled_qty: int = 0,
        unproven_qty: int = 0,
    ) -> Any:
        return SimpleNamespace(
            order_uid=uid,
            account_id="acc1",
            client_order_id=cid,
            symbol="600000.SH",
            side=OrderBiz.BUY,
            qty=100,
            price_e4=100_000,
            state=state,
            filled_qty=filled_qty,
            filled_amount_e4=filled_qty * 100_000,
            unproven_qty=unproven_qty,
            broker_order_id=f"brk-{uid}",
            reject_code=None,
            created_us=1,
            updated_us=2,
        )

    sdk = _FakeSdkClient()
    gbroker = GatewayBroker(client=sdk, strategy_id="s_e1", intent_log=IntentLog(tmp_path / "intents.jsonl"))  # type: ignore[arg-type]
    gbroker.set_confirmed("tk-1", 1)
    clk = _Clock(_cst_us(2026, 12, 24, 10, 0, 0))
    parent_events: list[ParentOrderView] = []

    mgr = _build_exec_manager(
        broker=gbroker,
        exec_cfg=ExecConfig(unknown_poll_interval_s=2.0, unknown_not_sent_grace_s=10.0),
        journal=MemoryExecJournal(),
        now_us_fn=lambda: clk.now_us,
        market_phase_fn=lambda: clk.phase,
        trading_day_fn=lambda: "20261224",
        log=NullLogger(),
        on_parent_cb=lambda p: parent_events.append(p),
    )

    # Batching sanity: >100 cids splits into batches of <=100
    await gbroker.query_orders_by_cids([f"cid:{i}" for i in range(105)])
    assert [len(c["client_order_ids"]) for c in sdk.query_calls[-2:]] == [100, 5]
    assert all(c["strategy_id"] == "s_e1" for c in sdk.query_calls[-2:])

    # Sub-case 1: Never reached OMS -> NOT_SENT after grace -> cancel_parent converges to CANCELLED
    sdk.place_error = GatewayError("E_TIMEOUT", "rpc timeout", data={"outcome": "unknown"})
    r_ns = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="p_ns")
    )
    assert mgr.get_parent("p_ns").state == "SUSPENDED"  # type: ignore[union-attr]
    assert mgr.get_parent("p_ns").open_child_qty == 100  # type: ignore[union-attr]
    await mgr.cancel_parent(r_ns, reason="user")
    assert mgr.get_parent("p_ns").state == "CANCELLING"  # type: ignore[union-attr]

    # Before grace deadline (4s < 10s): still CANCELLING, still open_child_qty == 100
    clk.advance_s(4.0)
    await mgr.tick()
    assert mgr.get_parent("p_ns").state == "CANCELLING"  # type: ignore[union-attr]

    # Past grace deadline (10s total, same seq_epoch): marked NOT_SENT -> CANCELLED, slot freed!
    clk.advance_s(6.0)
    await mgr.tick()
    p_ns = mgr.get_parent("p_ns")
    assert p_ns is not None and p_ns.state == "CANCELLED" and p_ns.open_child_qty == 0
    assert mgr.parents(active_only=True) == ()
    assert parent_events[-1].state == "CANCELLED"

    # Sub-case 2: Never reached OMS + CLOSED -> converges to EXPIRED(market_close)
    r_cls = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="p_cls")
    )
    clk.phase = "CLOSED"
    clk.advance_s(10.0)
    await mgr.tick()
    p_cls = mgr.get_parent(r_cls.parent_id)
    assert p_cls is not None and p_cls.state == "EXPIRED" and p_cls.reason == "market_close"
    assert p_cls.open_child_qty == 0 and p_cls.is_terminal
    clk.phase = "CONTINUOUS"

    # Sub-case 3: seq_epoch rotates -> MUST NOT falsely mark NOT_SENT!
    r_ep = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="p_ep")
    )
    sdk.session_info = SimpleNamespace(seq_epoch="ep-2")
    clk.advance_s(30.0)
    await mgr.tick()
    p_ep = mgr.get_parent(r_ep.parent_id)
    assert p_ep is not None and p_ep.state == "SUSPENDED" and p_ep.open_child_qty == 100
    sdk.oms_orders["ex:p_ep:001"] = _oms_snap(uid=11, cid="ex:p_ep:001", state=OrderState.FILLED, filled_qty=100)
    clk.advance_s(2.0)
    await mgr.tick()
    assert mgr.get_parent("p_ep").state == "DONE"  # type: ignore[union-attr]

    # Sub-case 4: Already-terminal FILLED in OMS -> first 2s poll resolves DONE
    sdk.oms_orders["ex:p_fil:001"] = _oms_snap(uid=22, cid="ex:p_fil:001", state=OrderState.FILLED, filled_qty=100)
    await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="p_fil")
    )
    clk.advance_s(2.0)
    await mgr.tick()
    p_fil = mgr.get_parent("p_fil")
    assert p_fil is not None and p_fil.state == "DONE" and p_fil.filled_qty == 100

    # Sub-case 5: Already-terminal CANCELLED in OMS + cancel_parent -> first 2s poll resolves CANCELLED
    sdk.oms_orders["ex:p_can:001"] = _oms_snap(uid=33, cid="ex:p_can:001", state=OrderState.CANCELLED, filled_qty=0)
    r_can = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="p_can")
    )
    await mgr.cancel_parent(r_can, reason="abort")
    clk.advance_s(2.0)
    await mgr.tick()
    p_can = mgr.get_parent("p_can")
    assert p_can is not None and p_can.state == "CANCELLED" and p_can.open_child_qty == 0

    # Sub-case 6: Still-open ACCEPTED in OMS when cancel_parent already called -> poll cancels real uid -> CANCELLED
    sdk.oms_orders["ex:p_opn:001"] = _oms_snap(uid=77, cid="ex:p_opn:001", state=OrderState.ACCEPTED, filled_qty=0)
    r_opn = await mgr.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="p_opn")
    )
    await mgr.cancel_parent(r_opn, reason="abort_open")
    clk.advance_s(2.0)
    await mgr.tick()
    assert 77 in sdk.cancelled_uids
    await mgr.on_order(
        OrderView(
            order_uid=77,
            account="acc1",
            cid="ex:p_opn:001",
            symbol="600000.SH",
            side="BUY",
            qty=100,
            price_e4=100_000,
            state="CANCELLED",
            filled_qty=0,
            unproven_qty=0,
        )
    )
    p_opn = mgr.get_parent("p_opn")
    assert p_opn is not None and p_opn.state == "CANCELLED" and p_opn.open_child_qty == 0


async def test_host_wiring_fake_and_paper_broker_unknown_outcome_probe_convergence() -> None:
    """E1 probe regression: host wiring for FakeBroker & PaperBroker resolves NOT_SENT on cancel_parent & CLOSED."""
    from qgw_strategy.exec import MemoryExecJournal
    from qgw_strategy.host import _build_exec_manager

    # FakeBroker via _build_exec_manager
    clk = _Clock(_cst_us(2026, 12, 24, 10, 0, 0))
    fb = FakeBroker(accounts=("acc1",), initial_cash_e4=10_000_000_000, auto_fill=False, now_us=clk.now_us)
    mgr_fb = _build_exec_manager(
        broker=fb,
        exec_cfg=ExecConfig(unknown_poll_interval_s=2.0, unknown_not_sent_grace_s=10.0),
        journal=MemoryExecJournal(),
        now_us_fn=lambda: clk.now_us,
        market_phase_fn=lambda: clk.phase,
        trading_day_fn=lambda: "20261224",
        log=NullLogger(),
    )
    fb.inject_error = OrderOutcomeUnknown("E_TIMEOUT", "lost rpc")
    r1 = await mgr_fb.execute(
        ExecRequest(account="acc1", symbol="600000.SH", side="BUY", qty=100, limit_price_e4=100_000, parent_id="fb1")
    )
    fb.inject_error = None
    clk.advance_s(60.0)
    await mgr_fb.tick()
    p1 = mgr_fb.get_parent("fb1")
    assert p1 is not None and p1.state == "SUSPENDED" and p1.open_child_qty == 0
    await mgr_fb.cancel_parent(r1)
    p1_end = mgr_fb.get_parent("fb1")
    assert p1_end is not None and p1_end.state == "CANCELLED" and p1_end.is_terminal
    assert not mgr_fb.has_active_parents()

    # PaperBroker via _build_exec_manager: query_orders_by_cids returns terminal orders too
    pb = PaperBroker(accounts=("acc_p",), initial_cash_e4=10_000_000_000, now_us_fn=lambda: clk.now_us)
    mgr_pb = _build_exec_manager(
        broker=pb,
        exec_cfg=ExecConfig(unknown_poll_interval_s=2.0, unknown_not_sent_grace_s=10.0),
        journal=MemoryExecJournal(),
        now_us_fn=lambda: clk.now_us,
        market_phase_fn=lambda: clk.phase,
        trading_day_fn=lambda: "20261224",
        log=NullLogger(),
    )
    await pb.on_quote(QuoteView(symbol="600000.SH", last_price_e4=100_000, bid1_e4=100_000, ask1_e4=100_000))
    ref_p = await pb.place("acc_p", "600000.SH", "BUY", 100, 100_000, cid="paper-term-1")
    found_pb = await pb.query_orders_by_cids([ref_p.cid, "nonexistent-cid"])
    assert len(found_pb) == 1 and found_pb[0].state == "FILLED"
    assert mgr_pb._query_orders_by_cids_fn == pb.query_orders_by_cids
