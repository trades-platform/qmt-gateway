"""Strategy performance: linked returns, segments, windows, calendar buckets, the live step and fingerprints.

Every scenario goes through the real ``OwnerBook`` and ``build_curve``. 2027-01-01 is a holiday; other weekdays trade
unless a test says otherwise. Amounts in the events are yuan, one share costs 10 by default.
"""

from __future__ import annotations

import datetime
import random
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal, localcontext
from typing import Any

import pytest

from qmt_gateway.core.strategy_pnl import JournalRow, OwnerBook, PosFlow, Price, TradingDays, build_curve, shift_day
from qmt_gateway.core.strategy_stats import (
    Basis,
    Bucket,
    Ledger,
    LedgerNow,
    Period,
    Rates,
    Series,
    Window,
    build_series,
    ledger_hash,
    list_breaks,
    make_buckets,
    make_ledger,
    make_rates,
    measure_window,
    member_hash,
    merge_buckets,
    nav_base,
    normalize_range,
    page_buckets,
    pair_legs,
    rate_status,
    window_start,
)

Y = 10_000  # one yuan in e4
TO_DATE = ("today", "month", "year", "total")
# (day, "fund" | "pnl", yuan), (day, "send", yuan, request), (day, "shares", qty), (day, "send_shares", qty, request)
# or (day, "trade", qty, yuan paid)
Event = tuple[Any, ...]


@dataclass
class Market:
    today: str
    closed: bool = True  # today's session is over
    unknown: set[str] = field(default_factory=set)
    holidays: set[str] = field(default_factory=lambda: {"20270101"})
    px: dict[str, int] = field(default_factory=dict)  # day -> yuan
    no_close: set[str] = field(default_factory=set)
    estimated: set[str] = field(default_factory=set)
    estimated_transfers: set[str] = field(default_factory=set)
    unpriced: set[int] = field(default_factory=set)  # jids whose transfer price does not exist
    jid: int = 0

    def __post_init__(self) -> None:
        self.calendar = TradingDays(self._is_open)

    def _is_open(self, day: str) -> bool | None:
        if day in self.unknown:
            return None
        return datetime.date(int(day[:4]), int(day[4:6]), int(day[6:])).weekday() < 5 and day not in self.holidays

    @property
    def closed_date(self) -> str:
        return self.today if self.closed else shift_day(self.today, -1)

    def price(self, day: str) -> int:
        return self.px.get(day, 10) * Y

    def _flow_price(self, f: PosFlow) -> Price | None:
        if f.jid in self.unpriced:
            return None
        return Price(self.price(f.trading_day), f.trading_day in self.estimated_transfers)

    def rows(self, sid: str, events: Iterable[Event], acc: str = "a") -> list[JournalRow]:
        out = []
        for day, what, amount, *rest in events:
            self.jid += 1
            kinds = {"fund": "ADJUST", "shares": "ADJUST", "pnl": "CORP_ACTION", "trade": "FILL"}
            kind = kinds.get(what, "TRANSFER")
            qty = amount if what in ("shares", "send_shares", "trade") else 0
            cash = -rest[0] * Y if what == "trade" else 0 if qty else amount * Y
            request = rest[0] if rest and kind == "TRANSFER" else None
            out.append(JournalRow(self.jid, acc, sid, day, kind, "X" if qty else None, qty, cash, request, 0))
        return out

    def book_ledger(self, sid: str, rows: Sequence[JournalRow], acc: str = "a", basis: Basis = "cash") -> Ledger:
        book = OwnerBook()
        for r in rows:
            book.add(r)
        first = book.first_day
        days = self.calendar.between(first, self.closed_date)[0] if first is not None else []
        curve = build_curve(
            book,
            days,
            close=lambda d, _s: None if d in self.no_close else Price(self.price(d), d in self.estimated),
            flow_price=self._flow_price,
            given_up=lambda _f: True,
        )
        return make_ledger(
            (acc, sid), basis, book, curve, calendar=self.calendar, closed_date=self.closed_date, price=self._flow_price
        )

    def ledger(self, sid: str, *events: Event, acc: str = "a", basis: Basis = "cash") -> Ledger:
        return self.book_ledger(sid, self.rows(sid, events, acc), acc, basis)

    def series(self, *ledgers: Ledger) -> Series:
        pairing = pair_legs(leg for x in ledgers for leg in x.legs)
        return build_series(ledgers, calendar=self.calendar, closed_date=self.closed_date, pairing=pairing)

    def one(self, *events: Event) -> Series:
        return self.series(self.ledger("s", *events))

    def now(self, ledger: Ledger, equity: int | None) -> LedgerNow:
        """Current valuation: lifetime pnl is equity less all external money."""
        flows = sum(leg.amount_e4 for leg in ledger.legs)
        as_of = self.calendar.last_on_or_before(self.today)
        if equity is None:
            return LedgerNow(as_of, None, reason="no_price")
        return LedgerNow(as_of, equity * Y, equity * Y - flows, legs=ledger.legs)

    def rates(self, ledger: Ledger, equity: int | None = None, window: str | None = None) -> Rates:
        s = self.series(ledger)
        return make_rates(s, [self.now(ledger, equity)], measure_window(s, window, self.today))


def _kinds(s: Series) -> list[str]:
    return [p.kind for p in s.points]


def _ppm(x: Decimal | None) -> int | None:
    return None if x is None else round(x * 1_000_000)


def _returns(s: Series) -> list[int | None]:
    return [_ppm(p.r) for p in s.points]


def _to_date(r: Rates) -> list[int | None]:
    return [getattr(r, f"return_{m}_ppm") for m in TO_DATE]


def _annualized(x: Window) -> tuple[int | None, int | None, str | None]:
    return x.annualized_return_ppm, x.annualized_span_days, x.annualized_null_reason


def _by_key(s: Series, period: Period, first: str | None = None, last: str = "20991231") -> dict[str, Bucket]:
    return {b.key: b for b in make_buckets(s, period, first, last)}


# ------------------------------------------------------------------------------------------- steps and segments


def test_money_in_counts_from_the_start_of_the_day_and_money_out_until_its_end() -> None:
    m = Market("20270108")
    d = ("20270104", "20270105")
    assert _returns(m.one((d[0], "fund", 100), (d[1], "pnl", 10), (d[1], "fund", 900)))[1] == 10_000
    paid_out = m.one((d[0], "fund", 100), (d[1], "pnl", 5), (d[1], "fund", -105))
    assert _returns(paid_out)[1] == 50_000 and _kinds(paid_out)[2:] == ["idle"] * 3
    assert measure_window(paid_out, None, m.today).return_ppm == 50_000
    same_day = m.one((d[0], "fund", 1000), (d[0], "pnl", 10), (d[0], "fund", -1010))
    assert _returns(same_day)[0] == 10_000
    cash_only = measure_window(m.one((d[0], "fund", 100)), None, m.today)
    assert (cash_only.days, cash_only.flat_days, cash_only.flow_days) == (5, 5, 1)
    assert cash_only.flags == ["flow_timing_assumed"]


def test_transfer_inside_the_group_cancels_but_is_external_to_each_member() -> None:
    m = Market("20270108")
    a = m.ledger("A", ("20270104", "fund", 100), ("20270105", "pnl", 10), ("20270105", "send", -100, "rq"))
    b = m.ledger("B", ("20270104", "fund", 900), ("20270105", "send", 100, "rq"))
    group = m.series(a, b)
    assert _returns(group)[1] == 10_000 and (group.points[1].inflow_e4, group.points[1].outflow_e4) == (0, 0)
    assert (_returns(m.series(a))[1], _returns(m.series(b))[1]) == (100_000, 0)
    pairing = pair_legs([*a.legs, *b.legs])
    assert pair_legs([*a.legs, *a.legs, *b.legs]) == pairing and len(pairing.peer) == 2

    late = m.ledger("B", ("20270104", "fund", 900), ("20270106", "send", 100, "rq"))
    unequal = m.series(a, late)
    assert [(p.inflow_e4, p.outflow_e4) for p in unequal.points[1:3]] == [(0, 100 * Y), (100 * Y, 0)]
    assert measure_window(unequal, None, m.today).flags == ["flow_timing_assumed", "flow_pairing_mismatch"]
    assert [b.key for b in make_buckets(unequal, "day", None, m.today) if "flow_pairing_mismatch" in b.flags] == [
        "20270105",
        "20270106",
    ]
    one_sided = m.ledger("C", ("20270104", "fund", 100), ("20270105", "send", -40, "other"))
    assert not pair_legs(one_sided.legs).peer and m.series(one_sided).points[1].outflow_e4 == 40 * Y


def test_random_books_keep_identities_transfer_neutrality_and_arrival_order() -> None:
    rng = random.Random(11)
    for _ in range(30):
        m = Market("20270129", no_close={"20270112"} if rng.random() < 0.5 else set())
        m.px = {d: rng.randint(8, 12) for d in m.calendar.between("20270104", "20270129")[0]}
        days = list(m.px)
        events: dict[str, list[Event]] = {s: [("20270104", "fund", 1000), ("20270104", "shares", 20)] for s in "AB"}
        for day in days[1:]:
            sid = rng.choice("AB")
            events[sid].append((day, rng.choice(["pnl", "pnl", "fund"]), rng.randint(-30, 30)))
        plain = m.series(*(m.ledger(s, *e) for s, e in events.items()))
        for i in range(6):
            day, what = rng.choice(days), rng.choice(["send", "send_shares"])
            events["A"].append((day, what, -3, f"rq{i}"))
            events["B"].append((day, what, 3, f"rq{i}"))
        rows = {s: m.rows(s, e) for s, e in events.items()}
        moved = m.series(*(m.book_ledger(s, r) for s, r in rows.items()))
        assert [p.nav for p in moved.points] == [p.nav for p in plain.points]
        for r in rows.values():
            rng.shuffle(r)
        shuffled = m.series(*(m.book_ledger(s, r) for s, r in rows.items()))
        assert (shuffled.points, shuffled.series_rev) == (moved.points, moved.series_rev)

        before, steps = None, moved.points
        for p in steps:
            b, c = (before.equity_e4, before.cum_pnl_e4) if before is not None else (0, 0)
            assert p.equity_e4 - b == p.cum_pnl_e4 - c + p.inflow_e4 - p.outflow_e4
            before = p
        assert sum(p.inflow_e4 for p in steps) == moved.inflow_e4[-1]
        assert sum(p.outflow_e4 for p in steps) == moved.outflow_e4[-1]


def test_withdrawing_everything_and_funding_again_continues_the_lifetime_nav() -> None:
    m = Market("20270212")
    s = m.one(
        ("20270104", "fund", 100), ("20270105", "pnl", -10), ("20270106", "fund", -90),
        ("20270201", "fund", 200), ("20270202", "pnl", 20),
    )  # fmt: skip
    total = measure_window(s, None, m.today)
    assert [g.kind for g in s.segments] == ["inception"]
    assert (total.return_ppm, total.max_drawdown_ppm, total.pnl_e4) == (-10_000, 100_000, 10 * Y)  # signs may differ
    assert s.points[-1].funded_day == "20270201"
    months, year = _by_key(s, "month"), _by_key(s, "year")["2027"]
    assert (months["202701"].return_ppm, months["202701"].pnl_e4) == (-100_000, -10 * Y)
    assert (months["202702"].return_ppm, months["202702"].pnl_e4, months["202702"].partial) == (100_000, 20 * Y, True)
    assert (year.return_ppm, year.pnl_e4) == (-10_000, 10 * Y)

    next_day = m.one(("20270104", "fund", 100), ("20270105", "fund", -100), ("20270106", "fund", 200))
    assert _kinds(next_day)[:3] == ["sample"] * 3 and len(next_day.segments) == 1
    assert next_day.points[-1].funded_day == "20270106"


def test_days_without_capital_give_no_numbers_anywhere() -> None:
    gone = (("20261102", "fund", 100), ("20261103", "pnl", 10), ("20261104", "fund", -110))
    m = Market("20270108")
    s = m.one(*gone, ("20270104", "fund", 100), ("20270105", "pnl", 10))
    december, window = _by_key(s, "month")["202612"], measure_window(s, "20261201", "20261231")
    assert (december.return_ppm, december.reasons, december.pnl_e4, december.days) == (None, ["no_capital"], 0, 0)
    assert (window.return_ppm, window.null_reason, window.pnl_e4) == (None, "no_capital", 0)
    assert (window.max_drawdown_ppm, window.best_day_ppm, window.days) == (None, None, 0)
    assert measure_window(s, None, m.today).return_ppm == 210_000
    m = Market("20261215")
    r = m.rates(m.ledger("s", *gone))
    assert _to_date(r) == [None, None, 100_000, 100_000]
    assert r.nulls == {"today": "no_capital", "month": "no_capital"} and rate_status(r) == ("ok", [])


def test_losing_everything_ends_the_segment_and_the_next_money_keeps_its_first_day() -> None:
    lost = (("20270104", "fund", 100), ("20270105", "pnl", -100))
    m = Market("20270112")
    s = m.one(*lost, ("20270108", "fund", 100), ("20270108", "pnl", 10))
    assert _returns(s)[:5] == [0, -1_000_000, None, None, 100_000] and _kinds(s)[2:4] == ["idle", "idle"]
    assert [(g.kind, g.first_day, g.virtual) for g in s.segments] == [
        ("inception", "20270104", True), ("refunded", "20270108", True),
    ]  # fmt: skip
    assert [_ppm(p.drawdown) for p in s.points[1:5]] == [1_000_000] * 3 + [0]  # sealed: never looks recovered
    assert s.points[-1].funded_day == "20270108"

    total = measure_window(s, None, m.today)
    assert (total.return_ppm, total.start_anchored, total.reasons) == (100_000, False, ["wiped_out"])
    assert (total.effective_from, total.from_kind) == ("20270108", "funding")
    assert (total.pnl_e4, total.pnl_complete) == (-90 * Y, True)
    january = _by_key(s, "month")["202701"]
    assert (january.return_ppm, january.pnl_e4, january.reasons) == (None, -90 * Y, ["wiped_out"])
    assert [asdict(b) for b in list_breaks(s, None, m.today)] == [
        {"day": "20270108", "reason": "wiped_out", "before": True, "kind": "segment"}
    ]
    m.no_close = {"20270107"}  # a day without a close belongs to the segment before it
    bases = {k: nav_base(s, b) for k, b in _by_key(m.one(*lost, ("20270108", "fund", 100)), "day").items()}
    assert [(g.kind if g else None) for g in bases.values()][2:5] == ["inception", "inception", "refunded"]
    assert nav_base(s, january) == s.segments[0]  # where the month starts, not where it ends

    idle_start = measure_window(s, "20270107", m.today)  # the close before it has NAV 0: no division
    assert (idle_start.return_ppm, idle_start.complete, idle_start.from_kind) == (100_000, True, "funding")
    only_idle = measure_window(s, "20270106", "20270107")
    assert (only_idle.return_ppm, only_idle.null_reason) == (None, "no_capital")
    across = measure_window(s, "20270105", m.today)
    assert (across.return_ppm, across.complete, across.reasons) == (100_000, False, ["wiped_out"])
    ends_sealed = measure_window(s, "20270105", "20270107")
    assert (ends_sealed.return_ppm, ends_sealed.worst_day_ppm, ends_sealed.max_drawdown_ppm) == (
        -1_000_000, -1_000_000, 1_000_000,
    )  # fmt: skip


def test_losing_everything_across_a_gap_is_no_invented_day() -> None:
    m = Market("20270108", unknown={"20270106"})
    lost = (("20270104", "fund", 100), ("20270107", "pnl", -100))
    s = m.one(*lost)
    assert _kinds(s) == ["sample", "sample", "bridged", "idle"] and s.points[2].nav == 0
    assert [p.drawdown for p in s.points[2:]] == [1, 1]
    x = measure_window(s, None, m.today)
    assert (x.return_ppm, x.days, x.worst_day_ppm) == (-1_000_000, 2, 0)
    assert (x.max_drawdown_ppm, x.current_drawdown_ppm, x.drawdown_complete) == (None, None, False)
    day = _by_key(s, "day")["20270107"]
    assert (day.return_ppm, day.flags, day.drawdown_ppm) == (None, ["bridged"], 1_000_000)
    assert [asdict(b) for b in list_breaks(s, None, m.today)] == [
        {"day": "20270107", "reason": "calendar_unknown", "from_day": "20270105", "missing_days": 0,
         "span_pnl_e4": -100 * Y, "span_return_ppm": -1_000_000, "kind": "bridge"}
    ]  # fmt: skip
    again = m.one(*lost, ("20270108", "fund", 100), ("20270108", "pnl", 10))
    assert (_returns(again)[-1], again.segments[-1].wiped_out_day) == (100_000, "20270107")


def test_steps_without_a_meaningful_base_break_the_chain() -> None:
    m = Market("20270108")
    s = m.one(("20270104", "fund", 100), ("20270105", "fund", -90), ("20270105", "pnl", -11))
    assert (s.points[1].equity_e4, s.points[1].kind, s.points[1].reason) == (-1 * Y, "break", "negative_equity")
    assert [p.reason for p in s.points[2:]] == ["negative_equity"] * 3  # and as long as it stays negative
    s = m.one(("20270104", "pnl", 5), ("20270106", "pnl", 1))
    assert [(p.kind, p.reason) for p in s.points[:3]] == [("break", "zero_base"), ("sample", None), ("sample", None)]
    with localcontext() as ctx:
        ctx.prec = 5  # results must not depend on the decimal context of the process
        x = measure_window(m.one(("20270104", "fund", 300), ("20270105", "pnl", 100)), None, m.today)
    assert x.return_ppm == 333_333


# ------------------------------------------------------------------------------------------- gaps and the calendar


def test_gap_without_money_moving_is_bridged_and_with_money_moving_is_a_break() -> None:
    m = Market("20270108", px={"20270105": 11, "20270106": 12})
    full = m.one(("20270104", "shares", 10))
    m.no_close = {"20270105"}
    gap = m.one(("20270104", "shares", 10))
    assert (gap.points[1].kind, gap.points[1].missing) == ("bridged", 1)
    assert gap.points[1].nav == full.points[2].nav and gap.points[1].drawdown is None
    broken = m.one(("20270104", "shares", 10), ("20270105", "fund", 50))
    assert (broken.points[1].kind, broken.points[1].reason) == ("break", "gap")

    m = Market("20270108", unknown={"20270106"})  # neither a holiday nor a missing close
    for event, kind in ((("20270107", "pnl", 5), "bridged"), (("20270107", "fund", 5), "break")):
        p = m.one(("20270104", "fund", 100), event).points[2]
        assert (p.day, p.kind, p.reason, p.missing) == ("20270107", kind, "calendar_unknown", 0)


def test_missing_month_end_close_is_not_borrowed_by_either_month() -> None:
    m = Market("20270104", no_close={"20261231"}, px={"20270104": 12})
    f = m.ledger("s", ("20261229", "shares", 10))
    s = m.series(f)
    january = measure_window(s, "20270101", m.today)
    assert (january.return_ppm, january.null_reason, january.pnl_e4) == (None, "gap", None)
    assert january.max_drawdown_ppm is None
    total = measure_window(s, None, m.today)
    assert (total.return_ppm, total.complete, total.bridged_steps, total.missing_days) == (200_000, True, 1, 1)
    assert (total.days_complete, total.drawdown_complete, total.max_drawdown_ppm) == (False, False, None)
    assert total.flags == ["flow_timing_assumed", "gap_bridged"]
    for period, keys in (("month", ("202612", "202701")), ("year", ("2026", "2027"))):
        buckets = _by_key(s, period)  # type: ignore[arg-type]
        assert [(buckets[k].return_ppm, buckets[k].pnl_e4) for k in keys] == [(None, None)] * 2, period
    assert measure_window(s, "20261201", m.today).return_ppm == 200_000
    r = m.rates(f)
    assert _to_date(r) == [None, None, None, 200_000] and rate_status(r) == ("partial", ["gap"])

    m = Market("20270105", no_close={"20261231"}, px={"20270104": 12, "20270105": 15})
    r = m.rates(m.ledger("s", ("20261229", "shares", 10)), window="20270101")
    assert _to_date(r)[:2] == [250_000, 250_000] and r.since_limited == ["month", "year"]
    assert r.since["month"] == r.window.effective_from == "20270104"
    assert (r.window.return_ppm, r.window.from_kind, r.window.complete) == (250_000, "close", False)


def test_missing_first_day_of_a_month_only_affects_that_month() -> None:
    m = Market("20270106", no_close={"20270104"}, px={"20270105": 11, "20270106": 11})
    months = _by_key(m.one(("20261229", "shares", 10)), "month")
    december, january = months["202612"], months["202701"]
    assert (december.return_ppm, december.max_drawdown_ppm, december.reasons) == (0, 0, [])
    assert (january.return_ppm, january.max_drawdown_ppm, january.flags) == (100_000, None, ["gap_bridged"])


def test_window_without_its_end_or_without_any_point_says_so() -> None:
    m = Market("20270303", no_close={"20270301", "20270302", "20270303"})
    s = m.one(("20270201", "shares", 10))
    march = measure_window(s, "20270301", m.today)
    assert (march.return_ppm, march.to_day, march.null_reason) == (None, None, "gap")
    assert _by_key(s, "month")["202703"].return_ppm is None
    assert measure_window(s, "20270306", "20270307").null_reason == "no_closed_day"
    assert measure_window(s, None, "20270129").null_reason == "no_capital"

    m = Market("20270226", no_close={"20270225", "20270226"})
    f = m.ledger("s", ("20270104", "shares", 10))
    x = measure_window(m.series(f), "20270201", m.today)
    assert (x.to_day, x.expected_to_day, x.end_anchored, x.complete) == ("20270224", "20270226", False, False)
    assert (x.return_ppm, x.reasons) == (0, ["gap"])
    february = _by_key(m.series(f), "month")["202702"]
    assert (february.return_ppm, february.ended, february.partial, february.reasons) == (None, True, False, ["gap"])


def test_money_arriving_on_a_day_without_a_close_stays_in_its_own_day_and_month() -> None:
    m = Market("20270105", no_close={"20261231"})
    s = m.one(("20261228", "shares", 10), ("20261231", "fund", 100))
    days, months = _by_key(s, "day"), _by_key(s, "month")
    assert (days["20261231"].kind, days["20261231"].inflow_e4, days["20261231"].equity_e4) == ("gap", 100 * Y, None)
    after = days["20270104"]
    assert (after.inflow_e4, after.return_ppm, after.pnl_e4, after.drawdown_ppm) == (0, None, None, None)
    assert (after.flags, after.reasons) == (["break"], ["gap"])
    assert (months["202612"].inflow_e4, months["202701"].inflow_e4) == (200 * Y, 0)


def test_break_inside_a_month_leaves_the_amount_and_marks_its_estimates() -> None:
    m = Market("20270108", no_close={"20270106"}, px={"20270108": 12}, estimated={"20270108"})
    events = (("20261230", "shares", 10), ("20270106", "fund", 100))
    s = m.one(*events)
    january = _by_key(s, "month")["202701"]
    assert (january.return_ppm, january.max_drawdown_ppm, january.reasons) == (None, None, ["gap"])
    assert (january.pnl_e4, january.equity_e4, january.inflow_e4) == (20 * Y, 220 * Y, 100 * Y)
    assert (january.estimated, january.flags) == (True, ["price_estimated"])
    assert january.days == sum(b.return_ppm is not None for b in _by_key(s, "day", "20270101").values()) == 3
    shortened = measure_window(s, "20270101", m.today)
    assert (shortened.return_ppm, shortened.effective_from, shortened.pnl_e4) == (100_000, "20270107", 20 * Y)
    m.estimated = set()
    assert not _by_key(m.one(*events), "month")["202701"].estimated

    m.px, m.estimated_transfers = {"20270108": 11}, {"20270106"}  # the amount depends on the transfer price alone
    s = m.one(("20261230", "shares", 10), ("20270106", "shares", 5))
    assert (_by_key(s, "month")["202701"].pnl_e4, _by_key(s, "month")["202701"].estimated) == (15 * Y, True)
    assert [_by_key(s, "day")[d].estimated for d in ("20270107", "20270108")] == [True, False]


def test_calendar_knowledge_is_part_of_the_fingerprint() -> None:
    events = (("20270104", "fund", 100), ("20270107", "pnl", 5))
    unknown, holiday = Market("20270108", unknown={"20270106"}), Market("20270108", holidays={"20270106"})
    s1, s2 = unknown.one(*events), holiday.one(*events)
    assert (s1.axis, s1.inflow_e4) == (s2.axis, s2.inflow_e4)
    assert [(p.equity_e4, p.cum_pnl_e4) for p in s1.points] == [(p.equity_e4, p.cum_pnl_e4) for p in s2.points]
    assert [_by_key(s, "day")["20270107"].return_ppm for s in (s1, s2)] == [None, 50_000]
    assert s1.series_rev != s2.series_rev

    unknown, known = Market("20270129", unknown={"20270131"}), Market("20270129")  # later than every point
    s1, s2 = unknown.one(*events), known.one(*events)
    assert [_by_key(s, "month")["202701"].ended for s in (s1, s2)] == [False, True]
    assert s1.series_rev != s2.series_rev
    known.px = {"20270107": 12}  # a price nobody depends on
    assert known.one(*events).series_rev == s2.series_rev


# ------------------------------------------------------------------------------------------- annualized return


def test_annualized_return_raises_the_nav_ratio_to_365_over_the_calendar_span() -> None:
    m = Market("20270104")
    s = m.one(("20251201", "fund", 100), ("20260317", "pnl", 7), ("20261109", "pnl", 6))
    year = measure_window(s, "20260101", "20261231")
    assert (year.from_kind, year.effective_from, year.to_day) == ("close", "20251231", "20261231")
    assert _annualized(year) == (130_000, 365, None) and year.return_ppm == 130_000  # several steps: equal
    m = Market("20270105")
    for gain, expected in ((21, 100_000), (-19, -100_000)):
        s = m.one(("20250106", "fund", 100), ("20260105", "pnl", gain))
        assert _annualized(measure_window(s, None, m.today)) == (expected, 730, None)
    m = Market("20281229")  # the leap day counts, the year stays 365 days
    s = m.one(("20271201", "fund", 100), ("20280301", "pnl", 10))
    assert _annualized(measure_window(s, "20280101", "20281231")) == (100_288, 364, None)


def test_annualized_return_needs_120_days_and_tells_too_short_from_zero() -> None:
    for today, gain, expected in (
        ("20261228", 4, (None, 119, "short_span")),
        ("20261229", 4, (126_704, 120, None)),
        ("20261228", 0, (None, 119, "short_span")),
        ("20261229", 0, (0, 120, None)),
    ):
        m = Market(today)
        ledger = m.ledger("s", ("20260901", "fund", 100), ("20261001", "pnl", gain))
        x = measure_window(m.series(ledger), None, today)
        assert _annualized(x) == expected, (today, gain)
        assert x.reasons == [] and rate_status(m.rates(ledger, 100 + gain)) == ("ok", []), (today, gain)


def test_named_windows_never_cross_the_annualizing_minimum_from_one_day_to_the_next() -> None:
    """Two long holidays move the spans most. A minimum inside one of these bands would make the figure flicker."""
    breaks = [shift_day("20260216", i) for i in range(9)] + [shift_day("20261001", i) for i in range(8)]
    spans: dict[str, set[int | None]] = {"30d": set(), "90d": set(), "1y": set()}
    for i in range(361):
        day = shift_day("20260105", i)
        for closed in (False, True):
            m = Market(day, closed=closed, holidays={"20270101", *breaks})
            s = m.one(("20241202", "fund", 100), ("20250303", "pnl", 5))
            for key, seen in spans.items():
                x = measure_window(s, window_start(key, day), day)
                assert (x.annualized_return_ppm is not None) is (key == "1y"), (day, key)
                seen.add(x.annualized_span_days)
    assert {k: (min(v), max(v)) for k, v in spans.items()} == {  # type: ignore[type-var]
        "30d": (18, 41), "90d": (78, 101), "1y": (353, 367),
    }  # fmt: skip


def test_annualized_return_counts_idle_days_and_ignores_what_lies_between_the_ends() -> None:
    idle = (("20260105", "fund", 100), ("20260430", "fund", -100), ("20261231", "fund", 100), ("20270108", "pnl", 10))
    for kw in ({"unknown": {"20260602"}}, {"holidays": {"20270101", "20260602"}}, {}):
        m = Market("20270108", **kw)  # type: ignore[arg-type]
        s = m.one(*idle)
        x = measure_window(s, None, m.today)
        assert (x.return_ppm, x.days, _annualized(x)) == (100_000, 90, (98_864, 369, None)), kw
        last_year = measure_window(s, window_start("1y", m.today), m.today)
        assert (last_year.return_ppm, _annualized(last_year)) == (100_000, (100_000, 365, None)), kw

    sessions = set(Market("x").calendar.between("20260106", "20260629")[0])
    for name, kw, days in (
        ("unknown date", {"unknown": {"20260310"}}, 125),
        ("holiday", {"holidays": {"20270101", "20260310"}}, 126),
        ("session", {}, 127),
        ("only two closes", {"no_close": sessions}, 1),
    ):
        m = Market("20260630", px={"20260630": 11}, **kw)  # type: ignore[arg-type]
        x = measure_window(m.one(("20260105", "shares", 10)), None, m.today)
        assert (x.days, _annualized(x)) == (days, (217_188, 177, None)), name


def test_annualized_return_keeps_the_tail_of_a_tiny_nav_and_is_exact_after_a_wipe_out() -> None:
    first, span = "20170109", 3650
    m = Market(shift_day(first, span - 1))
    days = m.calendar.between(first, m.today)[0][:35]
    events: list[Event] = [(days[0], "fund", 100), (days[0], "pnl", -90)]
    for day in days[1:]:
        events += [(day, "fund", 90), (day, "pnl", -90)]
    s = m.one(*events)
    x = measure_window(s, None, m.today)
    assert s.points[-1].nav > 0 and (x.return_ppm, x.factor) == (-1_000_000, 0)  # looks like a wipe-out, is none
    assert _annualized(x) == (-999_684, span, None)

    m = Market("20280104")
    s = m.one(("20260105", "fund", 100), ("20260601", "pnl", -100))
    assert s.points[-1].nav == 0 and _annualized(measure_window(s, None, m.today)) == (-1_000_000, 730, None)


def test_annualized_return_follows_a_shortened_start_and_a_stale_end() -> None:
    m = Market("20260930", px={"20260930": 11}, unpriced={1})
    s = m.one(("20260105", "shares", 10))
    for key in ("all", "ytd", "1y"):
        x = measure_window(s, window_start(key, m.today), m.today)
        assert (x.start_anchored, x.reasons, _annualized(x)) == (False, ["rebased"], (138_608, 268, None)), key
    m = Market("20260930", px={"20260929": 11}, no_close={"20260930"})
    x = measure_window(m.one(("20260105", "shares", 10)), None, m.today)
    assert (x.end_anchored, x.to_day, _annualized(x)) == (False, "20260929", (138_608, 268, None))
    m = Market("20270108")  # lost everything, then funded again: only the new segment counts
    s = m.one(("20250102", "fund", 100), ("20250103", "pnl", -100), ("20260105", "fund", 100), ("20270108", "pnl", 10))
    for start, anchored in ((None, False), ("20260101", True)):
        x = measure_window(s, start, m.today)
        assert (x.from_kind, x.start_anchored, _annualized(x)) == ("funding", anchored, (98_864, 369, None)), start


def test_annualized_return_is_empty_with_the_return_and_overflows_on_its_own() -> None:
    m = Market("20260504")
    x = measure_window(m.one(("20260105", "fund", 1), ("20260302", "pnl", 9999)), None, m.today)
    assert (x.return_ppm, x.null_reason, x.reasons) == (9_999_000_000, None, ["overflow"])
    assert _annualized(x) == (None, 120, "overflow")
    s = m.one(("20260105", "fund", 100), ("20260302", "fund", -100))
    assert _annualized(measure_window(s, "20260401", m.today)) == (None, None, "no_capital")


def test_annualized_year_uses_the_nav_ratio_even_where_a_single_step_rounds_the_other_way() -> None:
    """-0.0500005 is a tie: P / D of one step rounds to even, the ratio of the two NAVs is a hair below it."""
    missed = set(Market("x").calendar.between("20260101", "20261230")[0])
    for no_close, steps, return_ppm in ((missed, 1, -50_000), (missed - {"20260630"}, 2, -50_001)):
        m = Market("20261231", px={"20261231": 9}, no_close=no_close)
        s = m.one(("20251231", "fund", 2_900_000), ("20251231", "trade", 100_001, 1_900_010))
        x = measure_window(s, "20260101", "20261231")
        assert (len(s.points) - 1, x.return_ppm) == (steps, return_ppm)
        assert _annualized(x) == (-50_001, 365, None), steps


# ------------------------------------------------------------------------------------------- where a series begins


def test_first_row_on_an_unknown_date_gives_no_first_day_until_the_calendar_proves_it() -> None:
    events = (("20270106", "fund", 100), ("20270106", "pnl", 10))
    m = Market("20270107", unknown={"20270106"})
    f = m.ledger("s", *events)
    s = m.series(f)
    assert (f.state, s.days, s.start_proven) == ("normal", ("20270107",), False)
    assert [(p.kind, p.reason) for p in s.points] == [("break", "calendar_unknown")]
    r = m.rates(f)
    assert _to_date(r) == [None] * 4 and set(r.nulls.values()) == {"calendar_unknown"}
    assert rate_status(r) == ("unavailable", ["calendar_unknown"])
    assert (r.window.pnl_e4, r.window.pnl_complete, r.window.start_anchored) == (10 * Y, True, False)
    day, month = _by_key(s, "day")["20270107"], _by_key(s, "month")["202701"]
    assert (day.return_ppm, day.pnl_e4, day.flags, day.inflow_e4) == (None, None, ["break"], 100 * Y)
    assert (month.return_ppm, month.pnl_e4) == (None, 10 * Y)  # January whichever day it was
    for d, reason in (("20270105", "no_capital"), ("20270106", "calendar_unknown"), ("20270107", "calendar_unknown")):
        x = measure_window(s, d, d)
        assert (x.null_reason, x.pnl_e4, x.start_anchored) == (reason, None, False), d

    holiday = Market("20270107", holidays={"20270106"})
    proven = holiday.one(*events)
    assert (_kinds(proven), _returns(proven), proven.start_proven) == (["sample"], [100_000], True)
    assert (proven.axis, proven.inflow_e4) == (s.axis, s.inflow_e4) and proven.series_rev != s.series_rev
    assert rate_status(holiday.rates(holiday.ledger("s", *events))) == ("ok", [])
    assert _returns(Market("20270107").one(*events)) == [100_000, 0]  # it was a session after all

    m.today = "20270108"
    r = m.rates(m.ledger("s", *events, ("20270108", "pnl", 11)))
    assert _to_date(r) == [100_000] * 4 and r.since_limited == ["month", "year", "total"]
    assert r.since["total"] == "20270107" and rate_status(r) == ("partial", ["calendar_unknown"])


def test_first_step_needs_no_proof_on_a_session_or_after_a_confirmed_weekend() -> None:
    m = Market("20270107", unknown={"20270106"})
    f = m.ledger("s", ("20270107", "fund", 100), ("20270107", "pnl", 3))
    assert _returns(m.series(f)) == [30_000] and rate_status(m.rates(f)) == ("ok", [])
    later = m.series(m.ledger("A", ("20270104", "fund", 100)), m.ledger("B", ("20270106", "fund", 100)))
    assert (later.start_proven, later.points[-1].kind, later.points[-1].reason) == (True, "break", "calendar_unknown")
    weekend = Market("20270111").one(("20270109", "fund", 100), ("20270111", "pnl", 10))
    assert (weekend.days, _returns(weekend)) == (("20270111",), [100_000])


def test_series_that_counts_from_a_replacement_base_only_uses_that_day_as_reference() -> None:
    for today, expected in (("20270104", (None, None, None)), ("20270105", (50_000, 10 * Y, "20270104"))):
        m = Market(today, px={"20270105": 11}, unpriced={1})
        s = m.one(("20270104", "shares", 10), ("20270104", "fund", 100))
        b = _by_key(s, "month")["202701"]
        assert (b.return_ppm, b.pnl_e4, b.effective_from) == expected and b.partial
        assert b.inflow_e4 == 0  # everything up to that close is part of the base
        x = measure_window(s, None, today)
        assert (x.return_ppm, x.complete, x.reasons) == (expected[0], False, ["rebased"])
    assert x.from_kind == "close"

    m = Market("20270108", unpriced={2})  # a member that starts again later moves the start of the whole group
    a = m.ledger("A", ("20270104", "fund", 100), acc="a")
    b2 = m.ledger("B", ("20270106", "shares", 10), acc="a")
    g = m.series(a, b2)
    assert g.days == ("20270106", "20270107", "20270108") and _kinds(g) == ["base", "sample", "sample"]
    r = make_rates(g, [m.now(a, 100), m.now(b2, 100)], measure_window(g, None, m.today))
    assert (r.anchor_kind, r.effective_from) == ("rebased", "20270106")
    assert r.flags == ["price_estimated", "rebased_capital"] and r.since["total"] == "20270106"


def test_amounts_of_two_bases_add_up_like_one_series_over_all_ledgers() -> None:
    rng = random.Random(5)
    fields = ("key", "kind", "from_day", "to_day", "partial", "ended", "pnl_e4", "equity_e4", "inflow_e4", "outflow_e4")
    amounts = gaps = rebased = late = 0
    for _ in range(300):
        m = Market("20270212", closed=rng.random() < 0.5)
        sessions = m.calendar.between("20261221", "20270212")[0]
        m.px = {d: rng.randint(8, 12) for d in sessions}
        m.unknown = {d for d in sessions if rng.random() < 0.03}
        m.estimated = {d for d in sessions if rng.random() < 0.05}
        m.calendar = type(m.calendar)(m._is_open)
        parts, whole = [], []
        for sid, basis in (("A", "cash"), ("B", "credit_limit")):
            m.no_close = {d for d in sessions if rng.random() < 0.08}  # the ledgers hold different stocks
            events: list[Event] = [(rng.choice(sessions[:12]), "fund", 1000)]
            events += [(rng.choice(sessions), rng.choice(("fund", "pnl")), rng.randint(1, 50)) for _ in range(4)]
            events += [(rng.choice(sessions), "shares", 5)] if rng.random() < 0.6 else []
            rows = m.rows(sid, sorted(events, key=lambda e: e[0]))
            m.unpriced = {r.jid for r in rows if r.symbol and rng.random() < 0.5}
            ledgers = [m.book_ledger(sid, rows, basis=b) for b in (basis, "cash")]  # type: ignore[arg-type]
            if ledgers[0].state == "unknown":
                break
            parts.append(m.series(ledgers[0]))
            whole.append(ledgers[1])
        if len(parts) < 2:
            continue
        union = m.series(*whole)
        for period in ("day", "month", "year"):
            first = rng.choice((None, "20270104" if period == "day" else "20270101"))
            got = merge_buckets(parts, period, first, m.today)  # type: ignore[arg-type]
            expected = make_buckets(union, period, first, m.today)  # type: ignore[arg-type]
            assert [[getattr(b, f) for f in fields] for b in got] == [[getattr(b, f) for f in fields] for b in expected]
            for b, e in zip(got, expected, strict=True):
                assert b.return_ppm is b.nav_e6 is b.drawdown_ppm is b.max_drawdown_ppm is None
                assert b.reasons[0] == "mixed_basis" and (b.pnl_e4 is not None or len(b.reasons) > 1)
                assert b.pnl_e4 is None or b.estimated or not e.estimated
                amounts += b.pnl_e4 is not None
                gaps += b.pnl_e4 is None
        rebased += union.rebased
        late += union.rebased and union.start_day != union.axis[0]
    assert amounts > 1000 and gaps > 1000 and rebased > 20 and late


def test_rebased_amounts_of_two_bases_start_at_the_first_common_close() -> None:
    days = ("20270129", "20270201", "20270202")
    for missing, start in ((days[:1], days[1]), (days, None)):
        m = Market(days[-1], unpriced={1})
        credit = m.ledger("B", (days[0], "shares", 10), basis="credit_limit")
        m.no_close = set(missing)
        cash = m.ledger("A", ("20270128", "fund", 500), ("20270128", "trade", 10, 100))
        parts = [m.series(cash), m.series(credit)]
        assert [s.axis[0] for s in parts if s.rebased] == [days[0]]
        got = merge_buckets(parts, "day", None, days[-1])
        assert [(b.key, b.kind, b.partial) for b in got] == (
            [(days[1], "point", True), (days[2], "point", False)] if start else []
        )
        assert merge_buckets(parts, "day", None, days[0]) == []  # a range that ends before the start
        for period, key in (("month", "202702"), ("year", "2027")):  # no bucket for January
            long = merge_buckets(parts, period, None, days[-1])  # type: ignore[arg-type]
            assert [(b.key, b.from_day, b.partial) for b in long] == ([(key, start, True)] if start else [])


def test_late_transfer_price_turning_a_base_into_a_first_day_changes_the_fingerprint() -> None:
    """Axis, values, external money, estimates and calendar are all equal; only the kind of start differs."""
    day = "20270104"

    def group(priced: bool) -> tuple[list[Ledger], Series]:
        m = Market("20270108", estimated_transfers={day} if priced else set(), unpriced=set() if priced else {3, 4})
        rows = [
            *m.rows("A", [(day, "send", 1000, "cash"), (day, "trade", 100, 1000), (day, "send_shares", -100, "pos")]),
            *m.rows("B", [(day, "send_shares", 100, "pos"), (day, "trade", -100, -1000)]),
            *m.rows("C", [(day, "fund", 2000), (day, "send", -1000, "cash"), (day, "trade", 100, 1000)]),
            *m.rows("C", [(day, "trade", -100, -1200)]),
        ]
        ledgers = [m.book_ledger(s, [r for r in rows if r.sid == s]) for s in "ABC"]
        return ledgers, m.series(*ledgers)

    (l1, old), (l2, new) = group(False), group(True)
    assert [x.rebased_day for x in l1] == [day, day, None] and [x.rebased_day for x in l2] == [None] * 3
    for name in ("axis", "days", "inflow_e4", "outflow_e4", "closed_date"):
        assert getattr(old, name) == getattr(new, name), name
    assert [p[:5] for p in old.points] == [p[:5] for p in new.points] and ledger_hash(l1) == ledger_hash(l2)
    assert (old.points[0].kind, new.points[0].kind, _returns(new)[0]) == ("base", "sample", 100_000)
    assert ({p.nav for p in old.points}, {p.nav for p in new.points}) == ({Decimal(1)}, {Decimal("1.1")})
    assert old.series_rev != new.series_rev


# ------------------------------------------------------------------------------------------- drawdown and buckets


def test_drawdown_restarts_with_the_period_while_the_underwater_value_keeps_the_old_high() -> None:
    m = Market("20270108")
    s = m.one(
        ("20261228", "fund", 100), ("20261229", "pnl", 20), ("20261231", "pnl", -20),
        ("20270104", "pnl", -5), ("20270105", "pnl", -5),
    )  # fmt: skip
    january = _by_key(s, "month")["202701"]
    assert (january.return_ppm, january.max_drawdown_ppm, january.drawdown_ppm) == (-100_000, 100_000, 250_000)
    assert measure_window(s, "20270101", m.today).current_drawdown_ppm == 100_000
    total = measure_window(s, None, m.today)
    assert (total.max_drawdown_ppm, total.max_drawdown_e4) == (250_000, 30 * Y)
    assert (total.dd_peak_day, total.dd_trough_day, total.dd_recovered_day) == ("20261230", "20270105", None)


def test_recovery_and_equal_drawdowns_are_not_decided_by_rounding_noise() -> None:
    m = Market("20270112")
    s = m.one(
        ("20270104", "fund", 300), ("20270105", "pnl", -200), ("20270106", "pnl", 200),
        ("20270107", "pnl", -200), ("20270108", "pnl", 200),
    )  # fmt: skip
    assert s.points[2].nav < 1  # (1/3) * 3 with 34 digits
    x = measure_window(s, None, m.today)
    assert (x.dd_trough_day, x.dd_recovered_day, x.current_drawdown_ppm) == ("20270105", "20270106", 0)
    assert (x.up_days, x.flat_days, x.down_days) == (2, 3, 2)


def test_bucket_exists_once_it_has_a_closed_session_and_ends_with_its_last_one() -> None:
    fund = ("20261228", "fund", 100)
    assert list(_by_key(Market("20270104", closed=False).one(fund), "month")) == ["202612"]
    running = _by_key(Market("20270105").one(fund, ("20270105", "pnl", 1)), "month")["202701"]
    assert (running.ended, running.partial, running.return_ppm) == (False, True, 10_000)
    weekend = _by_key(Market("20270130").one(fund), "month")["202701"]  # Friday was the last session of the month
    assert (weekend.ended, weekend.partial) == (True, False)


def test_aligned_buckets_compound_to_the_range_and_their_amounts_add_up() -> None:
    rng = random.Random(7)
    m = Market("20270226")
    events: list[Event] = [("20261102", "fund", 1000)]
    for day in m.calendar.between("20261103", m.today)[0]:
        events.append((day, "pnl", rng.randint(-30, 30)))
        if rng.random() < 0.15:
            events.append((day, "fund", rng.choice((-200, 150, 333))))
    s = m.one(*events)
    whole = measure_window(s, "20261102", m.today)
    assert whole.factor is not None and whole.flow_days > 3
    for period in ("month", "year"):
        buckets = list(_by_key(s, period).values())  # type: ignore[arg-type]
        product = Decimal(1)
        for b in buckets:
            assert b.factor is not None
            product *= b.factor
        assert abs(product - whole.factor) < Decimal("1e-24"), period
        for name in ("pnl_e4", "inflow_e4", "outflow_e4", "days"):
            assert sum(getattr(b, name) for b in buckets) == getattr(whole, name), (period, name)
    assert sum(b.pnl_e4 or 0 for b in _by_key(s, "day").values()) == whole.pnl_e4


def test_estimates_reach_exactly_the_numbers_that_depend_on_them() -> None:
    m = Market("20270108", px={"20270105": 12}, estimated={"20270105"})
    s = m.one(("20270104", "shares", 10))
    days = list(_by_key(s, "day").values())
    assert [b.estimated for b in days] == [False, True, True, False, False]
    assert [b.drawdown_estimated for b in days] == [b.nav_estimated for b in days] == [False] + [True] * 4
    assert days[-1].drawdown_ppm == 166_667  # measured from an estimated high
    assert measure_window(s, "20270106", "20270106").estimated and not measure_window(s, "20270107", m.today).estimated
    january = _by_key(s, "month")["202701"]
    assert january.estimated and january.drawdown_estimated

    m.today, m.closed = "20270111", False
    f = m.ledger("s", ("20270104", "shares", 10))
    r = m.rates(f, 100)
    assert r.live is not None and r.nav_estimated
    assert (r.live.drawdown_ppm, r.live.estimated, r.live.drawdown_estimated) == (166_667, False, True)
    assert r.estimated == ["month", "year", "total", "window"] and rate_status(r) == ("estimated", [])
    suspected = replace(m.now(f, 100), suspected_ex_rights=True)
    r = make_rates(m.series(f), [suspected], r.window)
    assert "suspected_ex_rights" in r.flags and "today" in r.estimated


# ------------------------------------------------------------------------------------------- the live step


def test_first_funding_during_the_session_is_measured_from_a_proven_zero() -> None:
    events = (("20270105", "fund", 100), ("20270105", "pnl", 3))
    m = Market("20270105", closed=False)
    f = m.ledger("s", *events)
    r = m.rates(f, 103)
    assert (f.state, r.live_state, _to_date(r), r.since_limited) == ("fresh", "live", [30_000] * 4, [])
    assert r.live is not None and (r.live.kind, r.live.return_ppm, r.live.pnl_e4) == ("sample", 30_000, 3 * Y)
    assert (r.nulls, rate_status(r)) == ({"window": "no_capital"}, ("ok", []))
    assert (r.anchor_kind, r.effective_from, r.last_funded_day) == ("inception", "20270105", "20270105")
    m = Market("20270105")
    r = m.rates(m.ledger("s", *events), 103)
    assert (r.live_state, r.live, _to_date(r), r.window.return_ppm) == ("closed", None, [30_000] * 4, 30_000)


def test_account_without_rows_never_vetoes_and_history_without_closes_is_never_new() -> None:
    m = Market("20270108")
    a, empty = m.ledger("s", ("20261102", "fund", 100), ("20261103", "pnl", 10)), m.ledger("s", acc="b")
    assert empty.state == "zero" and m.series(a, empty).points == m.series(a).points
    r = m.rates(empty, 0)
    assert (r.live_state, r.live, rate_status(r)) == ("closed", None, ("no_capital", []))
    m.no_close = set(m.calendar.between("20270104", m.today)[0])
    lost = m.ledger("s", ("20270104", "shares", 10))
    assert (lost.state, lost.unknown_reason) == ("unknown", None)
    with pytest.raises(ValueError, match="unknown"):
        m.series(a, lost)
    m = Market("20270107", closed=False, unknown={"20270106"})
    unproven = m.ledger("s", ("20270106", "fund", 100))
    assert (unproven.state, unproven.unknown_reason) == ("unknown", "calendar_unknown")
    assert m.ledger("s", ("20270107", "fund", 100)).state == "fresh"


def test_group_without_a_common_close_is_unavailable_not_zero() -> None:
    m = Market("20270108")
    a, b = m.ledger("A", ("20270104", "fund", 100)), m.ledger("B", ("20270104", "fund", 100))
    early = {d: row for d, row in a.rows.items() if d <= "20270105"}
    late = {d: row for d, row in b.rows.items() if d > "20270105"}
    s = m.series(replace(a, rows=early), replace(b, rows=late))
    r = make_rates(s, [m.now(a, 100), m.now(b, 100)], measure_window(s, None, m.today))
    assert set(r.nulls.values()) == {"no_common_point"} and rate_status(r) == ("unavailable", ["no_common_point"])


def test_every_kind_of_live_step_has_defined_figures() -> None:
    m = Market("20270106", closed=False)
    r = m.rates(m.ledger("s", ("20270104", "fund", 100), ("20270105", "fund", -100)), 0)
    assert r.live is not None and (r.live.kind, r.live.return_ppm, r.live.nav_e6) == ("idle", None, 1_000_000)
    assert r.nulls == {"today": "no_capital"} and rate_status(r) == ("ok", [])

    f = m.ledger("s", ("20270104", "fund", 100))
    r = m.rates(f, -30)
    assert r.live is not None and (r.live.kind, r.live.reason, r.live.nav_e6) == ("break", "negative_equity", None)
    assert _to_date(r) == [None] * 4 and r.nav_e6 is None and r.window.return_ppm == 0
    assert rate_status(r) == ("partial", ["negative_equity"])
    r = m.rates(f, 0)
    assert r.live is not None and _to_date(r) == [-1_000_000] * 4
    assert (r.live.nav_e6, r.live.drawdown_ppm) == (0, 1_000_000)
    r = m.rates(f, None)
    assert (r.live_state, r.live_reason, r.nav_e6, _to_date(r)) == ("unavailable", "no_price", None, [None] * 4)

    lost = (("20270104", "fund", 100), ("20270105", "pnl", -100), ("20270106", "fund", 100))
    r = m.rates(m.ledger("s", *lost), 110)
    assert _to_date(r) == [100_000] * 4 and r.since_limited == ["month", "year", "total"]
    assert (r.anchor_kind, r.since["total"], r.nav_e6) == ("refunded", "20270106", 1_100_000)


def test_live_step_requires_a_running_session_and_a_proven_previous_close() -> None:
    def check(m: Market, *events: Event, equity: int, reason: str) -> Rates:
        r = m.rates(m.ledger("s", *events), equity)
        assert (r.live_state, r.live_reason, r.live, _to_date(r)) == ("unavailable", reason, None, [None] * 4)
        return r

    bought, deposit = ("20270105", "shares", 10), ("20270106", "fund", 100)
    over = Market("20270106", no_close={"20270106"})  # the session is over, only its close is missing
    check(over, bought, equity=110, reason="gap")
    check(over, bought, deposit, equity=210, reason="gap")
    check(Market("20270104", closed=False, no_close={"20261231"}), ("20261229", "shares", 10), equity=110, reason="gap")
    r = check(
        Market("20270107", closed=False, unknown={"20270106"}),
        ("20270104", "fund", 100), ("20270105", "pnl", 10), equity=110, reason="calendar_unknown",
    )  # fmt: skip
    assert (r.window.return_ppm, r.window.to_day, r.window.end_anchored) == (100_000, "20270105", False)
    assert r.window.reasons == ["calendar_unknown"] and rate_status(r)[0] == "partial"

    m = Market("20270106", closed=False)  # before the close the deposit belongs to the live step
    f = m.ledger("s", bought, deposit)
    r = m.rates(f, 210)
    assert r.live is not None and (r.live.return_ppm, r.live.pnl_e4, _to_date(r)[0]) == (50_000, 10 * Y, 50_000)
    with pytest.raises(ArithmeticError):
        make_rates(m.series(f), [replace(m.now(f, 210), legs=())], r.window)
    other_day = replace(m.now(f, 210), as_of_day="20270105")
    mixed = make_rates(m.series(f, m.ledger("t", bought)), [m.now(f, 210), other_day], r.window)
    assert (mixed.as_of_day, mixed.live_reason) == (None, "mixed_as_of_day")


def test_weekend_deposit_is_not_a_sample_of_friday() -> None:
    deposit = ("20270109", "fund", 100)
    for today, closed in (("20270109", False), ("20270109", True), ("20270110", True)):
        m = Market(today, closed=closed)
        r = m.rates(m.ledger("s", deposit), 100)
        assert (r.as_of_day, r.live_state, r.live, _to_date(r)) == ("20270108", "closed", None, [None] * 4), today
        assert set(r.nulls.values()) == {"no_capital"} and rate_status(r) == ("no_capital", [])
    for closed in (False, True):
        m = Market("20270111", closed=closed)
        r = m.rates(m.ledger("s", deposit, ("20270111", "pnl", 3)), 103)
        assert (r.live_state, _to_date(r)) == ("closed" if closed else "live", [30_000] * 4)
    m = Market("20270108", closed=False)  # dated later than the running session: not effective yet
    r = m.rates(m.ledger("s", ("20270111", "fund", 100)), 100)
    assert (r.live_state, r.live, [r.nulls[k] for k in TO_DATE]) == ("closed", None, ["no_capital"] * 4)


def test_to_date_figure_with_a_shortened_start_names_its_first_day() -> None:
    m = Market("20270108")
    lost = (("20261228", "fund", 100), ("20261229", "pnl", -100), ("20261230", "fund", 100), ("20270108", "pnl", 10))
    r = m.rates(m.ledger("s", *lost), window="20270101")
    assert _to_date(r) == [100_000] * 4 and (r.window.return_ppm, r.window.complete) == (100_000, True)
    assert (r.since_limited, r.since) == (["total"], {"total": "20261230"})
    assert rate_status(r) == ("partial", ["wiped_out"])


# ------------------------------------------------------------------------------------------- paging and fingerprints


def test_paging_only_slices_and_equal_intervals_give_equal_numbers() -> None:
    m = Market("20270108")
    s = m.one(
        ("20230309", "fund", 100), ("20250602", "pnl", -100), ("20250603", "fund", 100), ("20270108", "pnl", 10)
    )  # fmt: skip
    every = make_buckets(s, "day", None, m.today)
    page, cursor = page_buckets(every, None, 1000)
    rest, end = page_buckets(every, cursor, 1000)
    assert (len(every), len(page), cursor, end) == (1001, 1000, "20230309", None) and rest + page == every

    m = Market("20270331", no_close={"20270301"})
    months = make_buckets(m.one(("20270104", "shares", 10)), "month", None, m.today)
    assert months[-1].from_day == "20270302" and page_buckets(months, None, 1)[1] == "20270228"

    assert normalize_range("month", "20261215", "20270104", "20270105") == ("20261201", "20270105")
    assert normalize_range("year", "20261215", "20261220", "20270105") == ("20260101", "20261231")
    assert normalize_range("day", None, "20991231", "20270105") == (None, "20270105")
    assert [window_start(k, "20270107") for k in ("all", "ytd", "30d")] == [None, "20270101", "20261209"]

    def figures(x: Window) -> dict[str, Any]:
        return {k: v for k, v in asdict(x).items() if k != "requested_to"}

    m = Market("20270107", closed=False)
    s = m.one(("20230309", "fund", 100), ("20261215", "pnl", 7), ("20270105", "pnl", 3))
    for w in (None, "20261209"):
        listed, looked_back = measure_window(s, w, m.today), measure_window(s, w, m.closed_date)
        assert listed.cap_day == looked_back.cap_day == "20270106" and figures(listed) == figures(looked_back)


def test_fingerprints_follow_members_and_content() -> None:
    m = Market("20270108")
    fund = ("20270104", "fund", 100)
    a, b = m.ledger("A", fund), m.ledger("B", fund)
    credit = m.ledger("C", fund, acc="m", basis="credit_limit")
    assert member_hash(["A", "B"]) == member_hash(["B", "A"]) != member_hash(["A"])
    assert ledger_hash([a]) != ledger_hash([a, b]) == ledger_hash([b, a])
    assert m.series(a).series_rev != m.series(a, b).series_rev == m.series(b, a).series_rev
    with pytest.raises(ValueError, match="basis"):
        m.series(a, credit)
    for ledger, ratio, flags in ((a, 500_000, False), (credit, None, True)):
        s = m.series(ledger)
        half = replace(m.now(ledger, 100), as_of_day="20270111", mv_e4=50 * Y)
        r = make_rates(s, [half], measure_window(s, None, m.today))
        assert r.live is not None and r.live.position_ratio_ppm == ratio
        assert ("credit_limit_basis" in r.flags) is flags


def test_integers_a_browser_cannot_hold_become_null_with_a_reason() -> None:
    m = Market("20270108")
    s = m.one(("20270104", "fund", 10**12), ("20270105", "pnl", 10**12))
    x = measure_window(s, None, m.today)
    assert (x.return_ppm, x.pnl_e4, x.inflow_e4, x.reasons) == (1_000_000, None, None, ["overflow"])
    day = _by_key(s, "day")["20270105"]
    assert (day.return_ppm, day.equity_e4, day.reasons) == (1_000_000, None, ["overflow"])
