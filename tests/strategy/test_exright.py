"""Ex-right evidence, price ratios and the per-symbol tracker of shares due and share merges."""

from __future__ import annotations

import datetime
import json
from fractions import Fraction
from typing import Any

import pytest

from qgw_strategy.api import Bar, CorporateActionView, FreezeView, InstrumentView, QuoteView
from qgw_strategy.testing import FakeBroker, InMemoryStateStore
from strategies._common.exright import (
    STATE_KEY,
    EvidenceMissing,
    ExRightStatus,
    ExRightTracker,
    MergeAck,
    bars_needed,
    classify,
    confirmed_pre_close,
    days_to_check,
    entitled_shares,
    split_by_day,
    theoretical_price,
)

ACC = "acc_sim"
SYM = "510300.SH"
DAYS = [f"202612{d:02d}" for d in (11, 14, 15, 16, 17, 18, 21, 22, 23, 24, 25, 28)]
TODAY = "20261224"
PREV = "20261223"


def _ts(day: str, hour: int = 15) -> int:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    at = datetime.datetime.strptime(day, "%Y%m%d").replace(hour=hour, tzinfo=tz)
    return int(at.timestamp()) * 1_000_000


def _bar(day: str, close: float) -> Bar:
    return Bar(symbol=SYM, period="1d", ts_us=_ts(day), open=close, high=close, low=close, close=close)


def _action(day: str = TODAY, **kw: float) -> CorporateActionView:
    return CorporateActionView(symbol=SYM, ex_day=day, **kw)


class _Desk:
    """A strategy's side of the contract: owns an anchor price and a holding record, saves once per step."""

    def __init__(self, qty: int, *, tick: float = 0.001) -> None:
        self.broker = FakeBroker(now_us=_ts(TODAY, 9))
        self.broker.set_trading_dates(DAYS)
        self.tick = tick
        self.book = qty
        self.anchor = Fraction(4)
        self.saved: dict[str, Any] = {}
        self.quote: QuoteView | None = None
        self.ledger(qty)
        self.restart()

    def restart(self) -> None:
        self.state = InMemoryStateStore(json.loads(json.dumps(self.saved)))
        self.tracker = ExRightTracker(self.state)

    def ledger(self, qty: int, sellable: int | None = None) -> None:
        self.broker.set_position(ACC, SYM, total_qty=qty, sellable_qty=qty if sellable is None else sellable)

    def market(self, prev_close: float, pre_close: float, *, up: float = 1.1, day: str = TODAY) -> None:
        self.broker.set_bars(SYM, "1d", [_bar(d, prev_close) for d in DAYS if d < day])
        self.pre_close(pre_close, up=up, day=day)

    def pre_close(self, pre_close: float, *, up: float = 1.1, day: str = TODAY) -> None:
        self.broker.set_instrument(
            InstrumentView(symbol=SYM, exchange="SH", pre_close=pre_close, up_limit=round(pre_close * up, 3))
        )
        self.quote = QuoteView(symbol=SYM, last_price=pre_close, pre_close=pre_close, exch_ts_us=_ts(day, 9))

    async def check(self, ack: MergeAck | None = None, *, apply: bool = True) -> ExRightStatus:
        snapshot = await self.broker.account_snapshot(ACC)
        status = await self.tracker.check(
            self.broker, SYM, quote=self.quote, tick=self.tick, snapshot=snapshot, book_qty=self.book, ack=ack
        )
        if apply and status.ratio is not None:
            self.anchor *= status.ratio
            self.tracker.mark_applied(SYM, status.ratio)
            status = self.tracker.status(SYM, self.broker.trading_day())
        self.saved = json.loads(json.dumps(dict(self.state.data)))
        return status

    async def next_day(self, day: str, prev_close: float, pre_close: float) -> None:
        await self.broker.start_trading_day(day)
        self.market(prev_close, pre_close, day=day)

    def credit(self, delta: int) -> bool:
        self.book += delta
        self.ledger(self.book)
        settled = self.tracker.absorb(SYM, delta, self.broker.trading_day())
        self.saved = json.loads(json.dumps(dict(self.state.data)))
        return settled


# ------------------------------------------------------------------ pure functions


def test_pre_close_needs_two_agreeing_sources_from_today() -> None:
    inst = InstrumentView(symbol=SYM, exchange="SH", pre_close=3.9)
    good = QuoteView(symbol=SYM, last_price=3.9, pre_close=3.9, exch_ts_us=_ts(TODAY, 9))
    assert confirmed_pre_close(good, inst, TODAY) == 3.9
    bad: list[tuple[QuoteView | None, float | None]] = [
        (None, 3.9),
        (QuoteView(symbol=SYM, last_price=3.9, pre_close=3.9, recv_ts_us=_ts(TODAY, 9), ts_us=_ts(TODAY, 9)), 3.9),
        (QuoteView(symbol=SYM, last_price=3.9, pre_close=3.9, exch_ts_us=_ts(PREV)), 3.9),
        (QuoteView(symbol=SYM, last_price=3.9, exch_ts_us=_ts(TODAY, 9)), 3.9),
        (good, 4.0),
        (good, None),
    ]
    for quote, inst_pre in bad:
        with pytest.raises(EvidenceMissing):
            confirmed_pre_close(quote, InstrumentView(symbol=SYM, exchange="SH", pre_close=inst_pre), TODAY)


def test_classify_by_size_and_direction_of_the_step() -> None:
    limit = Fraction(1, 10)
    for prev, pre, expected in (
        (4.0, 4.0, "none"),
        (4.0, 3.999, "none"),
        (4.0, 4.001, "none"),
        (4.0, 3.9, "drop"),
        (4.0, 3.077, "drop"),
        (4.0, 0.8, "drop"),
        (4.0, 4.04, "conflict"),
        (4.0, 4.4, "conflict"),
        (4.0, 8.0, "merge"),
    ):
        assert classify(prev, pre, 0.001, limit) == expected, f"{prev} -> {pre}"
    assert classify(4.0, 8.0, 0.001, None) == "conflict"  # without a limit price a merge cannot be told apart


def test_theoretical_price_and_entitlement() -> None:
    assert theoretical_price(4.0, _action(cash_per_share=0.1)) == Fraction(39, 10)
    assert theoretical_price(4.0, _action(bonus_ratio=0.5, transfer_ratio=0.5)) == 2
    assert theoretical_price(10.0, _action(allot_ratio=0.3, allot_price=5.0)) == Fraction(115, 13)
    assert entitled_shares(1000, _action(bonus_ratio=0.3)) == 300
    assert entitled_shares(1001, _action(bonus_ratio=0.1, transfer_ratio=0.2)) == 300


def test_days_to_check_and_bar_count() -> None:
    assert days_to_check(DAYS, "", TODAY) == [PREV]
    assert days_to_check(DAYS, PREV, TODAY) == [PREV]
    long_stop = days_to_check(DAYS, "20261214", TODAY)
    assert long_stop[0] == "20261214" and long_stop[-1] == PREV and bars_needed(long_stop) > len(long_stop) == 8
    assert days_to_check(DAYS, "20261220", TODAY)[0] == "20261218"  # last check on a non-trading day
    lagging = [d for d in DAYS if d < PREV]
    for dates, last in ((lagging, ""), ([TODAY], ""), (DAYS, "20261201")):
        with pytest.raises(EvidenceMissing):
            days_to_check(dates, last, TODAY)


def test_split_by_day_gives_each_day_its_own_ratio() -> None:
    days = ["20261218", "20261221", "20261222", "20261223"]
    raw = dict(zip(days, (4.0, 2.0, 2.1, 2.05)))
    # 1:2 split on the 21st; the source may or may not have adjusted for today's dividend of 0.05 yet.
    for later in (1.0, 2.0 / 2.05):
        adjusted = {d: round(p * later, 4) for d, p in zip(days, (2.0, 2.0, 2.1, 2.05))}
        steps = split_by_day(days, raw, adjusted, 0.001)
        assert steps == [("20261221", 4.0, 2.0), ("20261222", 2.0, 2.0), ("20261223", 2.1, 2.1)], later
    for hole in ("20261218", "20261222"):
        with pytest.raises(EvidenceMissing):
            split_by_day(days, {d: p for d, p in raw.items() if d != hole}, raw, 0.001)


# ------------------------------------------------------------------ tracker: ratios below 1


async def test_a_ratio_is_offered_once_across_checks_and_restarts() -> None:
    desk = _Desk(1000)
    desk.market(4.0, 3.9)
    desk.broker.set_corporate_actions(SYM, [_action(cash_per_share=0.1)])
    offered = await desk.check(apply=False)
    assert (offered.ratio, offered.trading) == (Fraction(39, 40), "wait")
    with pytest.raises(ValueError):
        desk.tracker.mark_applied(SYM, Fraction(1, 2))

    desk.restart()  # crashed before applying: still offered
    applied = await desk.check()
    assert (applied.ratio, applied.pending_shares, applied.trading) == (None, 0, "open")
    for _ in range(2):
        desk.restart()
        again = await desk.check()
        assert again.ratio is None and again.trading == "open"
    assert desk.anchor == Fraction(39, 10) and desk.saved[STATE_KEY]["v"] == 1


async def test_no_event_and_waiting_for_evidence() -> None:
    desk = _Desk(1000)
    desk.market(4.0, 4.0)
    assert (await desk.check()).trading == "open" and desk.anchor == 4

    desk = _Desk(1000)
    desk.market(4.0, 2.0)
    good_quote, desk.quote = desk.quote, None
    waiting = await desk.check()
    assert (waiting.trading, waiting.ratio) == ("wait", None) and "exchange time" in waiting.reason
    desk.quote = good_quote
    desk.broker.fail_next_query("bars")
    assert (await desk.check()).trading == "wait"
    desk.broker.set_bars(SYM, "1d", [_bar(d, 4.0) for d in DAYS if d < PREV])
    assert (await desk.check()).trading == "wait"
    desk.market(4.0, 2.0)
    assert (await desk.check(apply=False)).ratio == Fraction(1, 2)


async def test_shares_due_come_only_from_records_that_explain_the_price() -> None:
    cases: list[tuple[float, float, float, int, list[CorporateActionView], int | None]] = [
        (4.0, 3.077, 0.001, 1000, [_action(bonus_ratio=0.3)], 300),
        (1.0, 0.67, 0.01, 10_000, [_action(transfer_ratio=0.5)], 5000),  # not the 4926 that 1/ratio suggests
        (4.0, 2.0, 0.001, 1000, [], None),
        (4.0, 2.0, 0.001, 1000, [_action()], None),  # recorded, but bonus and transfer were left at 0
        (4.0, 2.0, 0.001, 1000, [_action(day=PREV, bonus_ratio=1.0)], None),
        (4.0, 3.9, 0.001, 1000, [_action(cash_per_share=0.1)], 0),
        (4.0, 1.95, 0.001, 1000, [_action(cash_per_share=0.1), _action(bonus_ratio=1.0)], 1000),
    ]
    for prev, pre, tick, qty, actions, expected in cases:
        desk = _Desk(qty, tick=tick)
        desk.market(prev, pre)
        desk.broker.set_corporate_actions(SYM, actions)
        status = await desk.check()
        assert status.pending_shares == expected, f"{prev}->{pre} {actions}"
        assert status.trading == ("no_buy" if expected is None else "open")
        assert desk.anchor == 4 * Fraction(str(pre)) / Fraction(str(prev))


async def test_undetermined_shares_are_looked_up_again_the_next_day() -> None:
    desk = _Desk(1000)
    desk.market(4.0, 2.0)
    assert (await desk.check()).trading == "no_buy"
    desk.broker.set_corporate_actions(SYM, [_action(bonus_ratio=1.0)])
    assert (await desk.check()).trading == "no_buy"
    desk.credit(1000)  # arrives before the record does
    desk.restart()

    desk.broker.fail_next_query("corporate_actions")
    await desk.broker.start_trading_day("20261225")
    desk.market(2.0, 2.0, day="20261225")
    assert (await desk.check()).pending_shares is None
    status = await desk.check()
    assert (status.pending_shares, status.trading) == (0, "open")
    assert desk.anchor == 2


async def test_only_an_exact_credit_settles_shares_due() -> None:
    desk = _Desk(1000)
    desk.market(4.0, 3.077)
    desk.broker.set_corporate_actions(SYM, [_action(bonus_ratio=0.3)])
    assert (await desk.check()).pending_shares == 300
    assert desk.credit(200) is False
    assert desk.tracker.status(SYM, TODAY).pending_shares == 300
    assert desk.credit(-50) is False
    assert desk.credit(300) is True
    assert desk.tracker.status(SYM, TODAY).pending_shares == 0
    assert (await desk.check()).pending_shares == 0

    in_two_parts = _Desk(1000)
    in_two_parts.market(4.0, 3.077)
    in_two_parts.broker.set_corporate_actions(SYM, [_action(bonus_ratio=0.3)])
    await in_two_parts.check()
    assert [in_two_parts.credit(100), in_two_parts.credit(200)] == [False, True]


async def test_credit_booked_before_the_morning_check_still_counts() -> None:
    desk = _Desk(1000)
    desk.broker = FakeBroker(now_us=_ts(PREV, 9))
    desk.broker.set_trading_dates(DAYS)
    desk.ledger(1000)
    desk.market(4.0, 4.0, day=PREV)
    await desk.check()
    desk.credit(500)  # an ordinary transfer after yesterday's check is part of the record holding

    await desk.broker.start_trading_day(TODAY)
    desk.credit(1500)
    desk.market(4.0, 2.0)
    desk.broker.set_corporate_actions(SYM, [_action(bonus_ratio=1.0)])
    assert (await desk.check()).pending_shares == 0


async def test_credited_shares_of_an_earlier_event_are_not_added_twice() -> None:
    # The first split's record is late: its shares arrive that afternoon, both records only the next morning.
    for second, due in ((0.5, 1000), (1.0, 2000)):
        desk = _Desk(1000)
        desk.market(4.0, 2.0)
        assert (await desk.check()).pending_shares is None
        desk.credit(1000)
        await desk.next_day("20261225", 2.0, round(2.0 / (1 + second), 3))
        desk.broker.set_corporate_actions(SYM, [_action(bonus_ratio=1.0), _action("20261225", bonus_ratio=second)])
        assert (await desk.check()).pending_shares == due
        assert desk.credit(due) is True
        assert desk.tracker.status(SYM, "20261225").pending_shares == 0


async def test_transfers_of_unknown_date_limit_by_the_larger_holding() -> None:
    # 500 shares moved in around the record date, first seen on the ex-day morning.
    for arrives in (1500, 1000):  # what the ledger owes if the transfer came before or after the record date
        desk = _Desk(1000)
        desk.market(4.0, 4.0)
        await desk.check()
        await desk.next_day("20261225", 4.0, 2.0)
        desk.credit(500)
        desk.broker.set_corporate_actions(SYM, [_action("20261225", bonus_ratio=1.0)])
        assert (await desk.check()).pending_shares == 1500
        assert desk.credit(arrives) is True, arrives
        assert desk.tracker.status(SYM, "20261225").pending_shares == 0

    # The due shares themselves may show up before the morning check, too.
    early = _Desk(1000)
    early.market(4.0, 4.0)
    await early.check()
    await early.next_day("20261225", 4.0, 2.0)
    early.credit(1000)
    early.broker.set_corporate_actions(SYM, [_action("20261225", bonus_ratio=1.0)])
    assert (await early.check()).pending_shares == 0

    # Two equal bonuses in a row: the first one's shares came before its record did, the second one's after. Read
    # as a transfer, the first arrival would let the first event claim the second one's shares.
    pair = _Desk(1000)
    pair.market(4.0, 4.0)
    await pair.check()
    await pair.next_day("20261225", 4.0, 3.077)
    pair.credit(300)
    assert (await pair.check()).pending_shares is None
    await pair.next_day("20261228", 4.0, 3.077)
    pair.broker.set_corporate_actions(SYM, [_action("20261228", bonus_ratio=0.3)])
    await pair.check()
    pair.credit(390)
    pair.broker.set_trading_dates([*DAYS, "20261229"])
    await pair.next_day("20261229", 4.0, 4.0)
    pair.broker.set_corporate_actions(SYM, [_action(d, bonus_ratio=0.3) for d in ("20261225", "20261228")])
    assert (await pair.check()).pending_shares == 0

    # A credit that already settled one event says nothing about the next.
    await early.next_day("20261228", 2.0, 1.0)
    early.broker.set_corporate_actions(SYM, [_action("20261228", bonus_ratio=1.0)])
    assert (await early.check()).pending_shares == 2000


async def test_transfer_seen_before_the_ex_day_is_never_taken_for_its_shares() -> None:
    # Moved in on the evening of the record date: part of the record holding, even if the amount looks like a credit.
    for moved, bonus, pre_close, due in ((1000, 1.0, 2.0, 2000), (300, 0.3, 3.077, 390), (500, 1.0, 2.0, 1500)):
        desk = _Desk(1000)
        desk.market(4.0, 4.0)
        await desk.check()
        desk.credit(moved)
        await desk.next_day("20261225", 4.0, pre_close)
        desk.broker.set_corporate_actions(SYM, [_action("20261225", bonus_ratio=bonus)])
        assert (await desk.check()).pending_shares == due, moved
        if moved == 500:  # what 1000 shares alone would have been owed
            assert desk.credit(1000) is False
            assert desk.tracker.status(SYM, "20261225").pending_shares == due
        assert desk.credit(due) is True, moved
        assert desk.tracker.status(SYM, "20261225").pending_shares == 0


# ------------------------------------------------------------------ tracker: merges


async def test_merge_waits_for_the_exact_confirmed_holding() -> None:
    ack = MergeAck(TODAY, 5000)
    desk = _Desk(10_000)
    desk.market(4.0, 8.0)
    status = await desk.check()
    assert (status.trading, status.ratio) == ("wait", None)
    assert "first adjust the ledger, then set merge_ack_day" in status.reason
    for qty, sellable, given in (
        (4900, None, ack),
        (5100, None, ack),
        (5000, None, None),
        (5000, None, MergeAck(TODAY, None)),
        (5000, None, MergeAck(PREV, 5000)),
        (5000, 5100, ack),
    ):
        desk.ledger(qty, sellable)
        assert (await desk.check(given)).trading == "wait", f"{qty} {sellable} {given}"
    desk.ledger(5000)
    desk.broker.set_frozen(ACC, [FreezeView(symbol=SYM, side="SELL", reason="merge")])
    assert (await desk.check(ack)).trading == "wait"
    desk.broker.set_frozen(ACC, [])
    assert desk.anchor == 4

    offered = await desk.check(ack, apply=False)
    assert offered.ratio == 2
    desk.restart()  # crashed between levelling and the caller's save
    assert (await desk.check()).trading == "wait"
    assert (await desk.check(ack)).trading == "open" and desk.anchor == 8
    desk.restart()
    assert (await desk.check(ack)).trading == "open" and desk.anchor == 8


async def test_merge_with_nothing_held_or_nothing_left() -> None:
    empty = _Desk(0)
    empty.market(4.0, 8.0)
    assert (await empty.check()).trading == "open" and empty.anchor == 8

    cashed_out = _Desk(300)
    cashed_out.market(4.0, 8.0)
    assert (await cashed_out.check()).trading == "wait"
    cashed_out.ledger(0)
    assert (await cashed_out.check(MergeAck(TODAY, 0))).trading == "open" and cashed_out.anchor == 8


async def test_settled_merge_closes_everything_before_it() -> None:
    # A split still owing shares (or without a record) the day before the merge.
    for records in ([_action(bonus_ratio=1.0)], []):
        desk = _Desk(1000)
        desk.market(4.0, 2.0)
        desk.broker.set_corporate_actions(SYM, records)
        await desk.check()
        await desk.next_day("20261225", 2.0, 8.0)
        assert (await desk.check()).trading == "wait"
        desk.book = 500
        desk.ledger(500)
        status = await desk.check(MergeAck("20261225", 500))
        assert (status.trading, status.pending_shares) == ("open", 0), records

        # Later events count from what is held by then, not from the confirmed quantity.
        desk.book = 2000
        desk.ledger(2000)
        await desk.next_day("20261228", 8.0, 4.0)
        desk.broker.set_corporate_actions(SYM, [_action("20261228", bonus_ratio=1.0)])
        assert (await desk.check()).pending_shares == 2000, records


async def test_merge_is_not_waived_when_shares_moved_in_after_an_empty_check() -> None:
    for absorbed in (True, False):
        desk = await _stopped_since("20261214", 0)
        days = [d for d in DAYS if "20261214" <= d < TODAY]
        _history(desk, {d: 4.0 for d in days}, {d: 4.0 for d in days})
        desk.pre_close(8.0)
        desk.ledger(10_000)
        if absorbed:
            desk.credit(10_000)
        status = await desk.check()
        assert (status.trading, desk.anchor) == ("wait", 4), absorbed
        desk.ledger(5000)
        assert (await desk.check(MergeAck(TODAY, 5000))).trading == "open" and desk.anchor == 8


async def test_merge_settles_when_the_ledger_was_adjusted_before_the_first_check() -> None:
    for undetermined_split in (True, False):
        for absorbed in (True, False):
            desk = _Desk(1000)
            desk.market(4.0, 2.0 if undetermined_split else 4.0)
            await desk.check()
            before = desk.anchor
            await desk.next_day("20261225", 2.0, 8.0)
            if absorbed:
                desk.credit(-500)
            else:
                desk.ledger(500)
            status = await desk.check(MergeAck("20261225", 500))
            case = f"undetermined_split={undetermined_split} absorbed={absorbed}"
            assert (status.trading, status.pending_shares) == ("open", 0), case
            assert desk.anchor == before * 4, case


async def test_small_rise_is_a_conflict_until_confirmed_as_a_merge() -> None:
    desk = _Desk(10_500)
    desk.market(4.0, 4.2)
    assert (await desk.check()).trading == "wait"
    assert (await desk.check(MergeAck(TODAY, 10_000))).trading == "wait"
    desk.ledger(10_000)
    assert (await desk.check(MergeAck(TODAY, 10_000))).trading == "open"
    assert desk.anchor == 4 * Fraction(105, 100)

    corrected = _Desk(1000)
    corrected.market(4.0, 4.04)
    assert (await corrected.check()).trading == "wait"
    corrected.market(4.0, 4.0)
    assert (await corrected.check()).trading == "open" and corrected.anchor == 4


# ------------------------------------------------------------------ tracker: several days, several symbols


async def _stopped_since(day: str, qty: int) -> _Desk:
    desk = _Desk(qty)
    desk.broker = FakeBroker(now_us=_ts(day, 9))
    desk.broker.set_trading_dates(DAYS)
    desk.ledger(qty)
    desk.market(4.0, 4.0, day=day)
    assert (await desk.check()).trading == "open"
    await desk.broker.start_trading_day(TODAY)
    desk.restart()
    return desk


def _history(desk: _Desk, raw: dict[str, float], adjusted: dict[str, float]) -> None:
    desk.broker.set_bars(SYM, "1d", [_bar(d, p) for d, p in raw.items()])
    desk.broker.set_bars(SYM, "1d", [_bar(d, p) for d, p in adjusted.items()], dividend_type="front_ratio")


async def test_events_while_stopped_combine_with_todays() -> None:
    desk = await _stopped_since("20261214", 1000)
    days = [d for d in DAYS if "20261214" <= d < TODAY]
    raw = {d: 4.0 if d < "20261217" else 2.0 for d in days}
    _history(desk, raw, {d: 2.0 for d in days})
    desk.pre_close(1.9)
    desk.broker.set_corporate_actions(SYM, [_action("20261217", bonus_ratio=1.0), _action(cash_per_share=0.1)])
    status = await desk.check()
    assert desk.anchor == Fraction(19, 10)
    assert (status.pending_shares, status.trading) == (1000, "open")

    # The second event is counted on the shares due from the first; one credit may cover both.
    twice = await _stopped_since("20261214", 1000)
    _history(twice, raw, {d: 2.0 for d in days})
    twice.pre_close(1.0)
    twice.broker.set_corporate_actions(SYM, [_action("20261217", bonus_ratio=1.0), _action(bonus_ratio=1.0)])
    assert (await twice.check()).pending_shares == 3000
    assert twice.credit(3000) is True

    # Two events owing 100 shares each: one credit of 100 settles only one of them.
    equal = await _stopped_since("20261214", 1000)
    _history(equal, {d: 4.0 if d < "20261217" else 3.636 for d in days}, {d: 3.636 for d in days})
    equal.pre_close(3.333)
    equal.broker.set_corporate_actions(SYM, [_action("20261217", bonus_ratio=0.1), _action(bonus_ratio=0.091)])
    assert (await equal.check()).pending_shares == 200
    assert equal.credit(100) is True
    assert equal.tracker.status(SYM, TODAY).pending_shares == 100

    gap = await _stopped_since("20261214", 1000)
    _history(gap, {d: p for d, p in raw.items() if d != "20261216"}, {d: 2.0 for d in days})
    gap.pre_close(1.9)
    assert (await gap.check()).trading == "wait" and gap.anchor == 4


async def test_dividend_owing_no_shares_keeps_every_reading_of_an_earlier_split() -> None:
    # 500 shares moved in while stopped, date unknown: the split may owe 1000 or 1500, so the larger one counts.
    desk = await _stopped_since("20261222", 1000)
    desk.ledger(1500)
    _history(desk, {"20261222": 4.0, PREV: 2.0}, {"20261222": 2.0, PREV: 2.0})
    desk.pre_close(1.9)
    desk.broker.set_corporate_actions(SYM, [_action(PREV, bonus_ratio=1.0), _action(cash_per_share=0.1)])
    status = await desk.check()
    assert (status.trading, status.pending_shares) == ("open", 1500)
    assert desk.credit(500) is False
    assert desk.tracker.status(SYM, TODAY).pending_shares == 1500
    assert desk.credit(1500) is True
    assert desk.tracker.status(SYM, TODAY).pending_shares == 0


async def test_step_missing_from_the_adjusted_series_blocks_the_check() -> None:
    days = [d for d in DAYS if "20261214" <= d < TODAY]
    for after in (2.0, 8.0):  # a split or a merge on the 17th that the source has not adjusted for
        desk = await _stopped_since("20261214", 1000)
        raw = {d: 4.0 if d < "20261217" else after for d in days}
        _history(desk, raw, raw)
        desk.pre_close(after)
        status = await desk.check()
        assert (status.trading, status.ratio, desk.anchor) == ("wait", None, 4)

    limit_down = await _stopped_since("20261214", 1000)
    raw = {d: 4.0 if d < "20261217" else 3.6 for d in days}
    _history(limit_down, raw, raw)
    limit_down.pre_close(3.6)
    assert (await limit_down.check()).trading == "open" and limit_down.anchor == 4


async def test_bar_on_a_day_the_calendar_lacks_blocks_the_check() -> None:
    desk = await _stopped_since("20261222", 1000)
    desk.broker.set_trading_dates([d for d in DAYS if d != PREV])
    _history(desk, {"20261222": 4.0, PREV: 3.8}, {"20261222": 4.0, PREV: 3.8})
    desk.pre_close(3.8)  # an ordinary fall yesterday, no event
    status = await desk.check()
    assert (status.trading, status.ratio) == ("wait", None) and PREV in status.reason


async def test_merge_while_stopped_is_not_hidden_by_a_later_drop() -> None:
    desk = await _stopped_since("20261214", 10_000)
    days = [d for d in DAYS if "20261214" <= d < TODAY]
    # 2:1 merge on the 16th (4 -> 8), then a 5.0 dividend on the 21st (8 -> 3): 0.75 overall.
    raw = {d: 4.0 if d < "20261216" else 8.0 if d < "20261221" else 3.0 for d in days}
    _history(desk, raw, {d: 3.0 for d in days})
    desk.pre_close(3.0)
    desk.broker.set_corporate_actions(SYM, [_action("20261221", cash_per_share=5.0)])
    status = await desk.check()
    assert (status.trading, status.ratio) == ("wait", None) and "20261216" in status.reason
    desk.ledger(5000)
    status = await desk.check(MergeAck("20261216", 5000))
    assert (status.trading, status.pending_shares) == ("open", 0) and desk.anchor == 3

    # A split before the merge is held back too: the anchor moves once, when the merge is settled.
    split_first = await _stopped_since("20261214", 1000)
    raw = {d: 4.0 if d < "20261216" else 2.0 if d < "20261221" else 6.0 for d in days}
    _history(split_first, raw, {d: 6.0 for d in days})
    split_first.pre_close(6.0)
    assert (await split_first.check()).ratio is None and split_first.anchor == 4
    split_first.ledger(667)
    status = await split_first.check(MergeAck("20261221", 667))
    assert (status.trading, status.pending_shares) == ("open", 0) and split_first.anchor == 6


async def test_symbols_do_not_affect_each_other_and_unknown_versions_are_refused() -> None:
    desk = _Desk(10_000)
    desk.market(4.0, 8.0)
    assert (await desk.check()).trading == "wait"
    other = "510500.SH"
    desk.broker.set_bars(other, "1d", [_bar(PREV, 2.0)])
    desk.broker.set_instrument(InstrumentView(symbol=other, exchange="SH", pre_close=2.0, up_limit=2.2))
    status = await desk.tracker.check(
        desk.broker,
        other,
        quote=QuoteView(symbol=other, last_price=2.0, pre_close=2.0, exch_ts_us=_ts(TODAY, 9)),
        tick=0.001,
        snapshot=await desk.broker.account_snapshot(ACC),
        book_qty=0,
    )
    assert status.trading == "open"
    assert desk.tracker.absorb(other, 100, TODAY) is False
    assert desk.tracker.status(SYM, TODAY).trading == "wait"
    with pytest.raises(ValueError):
        ExRightTracker(InMemoryStateStore({STATE_KEY: {"v": 99, "symbols": {}}}))
