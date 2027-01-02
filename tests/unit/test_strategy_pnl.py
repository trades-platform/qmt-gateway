"""Strategy PnL arithmetic: end-of-day attribution, flows, rebasing and trading-day anchors."""

from __future__ import annotations

import random

from qmt_gateway.core.strategy_pnl import (
    Curve,
    JournalRow,
    OwnerBook,
    PosFlow,
    Price,
    TradingDays,
    build_curve,
)

DAYS = ["20261216", "20261217", "20261218", "20261221", "20261222"]  # Wed Thu Fri | Mon Tue


def _row(
    jid: int, day: str, kind: str, *, cash: int = 0, sym: str | None = None, qty: int = 0
) -> JournalRow:
    return JournalRow(jid, "acc", "s1", day, kind, sym, qty, cash, f"r{jid}", 0)


def _curve(
    rows: list[JournalRow],
    closes: dict[tuple[str, str], int],
    flow_px: dict[int, int] | None = None,
    *,
    given_up: bool = False,
) -> Curve:
    book = OwnerBook()
    for r in rows:
        book.add(r)
    marks = flow_px or {}

    def close(day: str, sym: str) -> Price | None:
        px = closes.get((day, sym))
        return Price(px) if px is not None else None

    def flow_price(f: PosFlow) -> Price | None:
        return Price(marks[f.jid]) if f.jid in marks else None

    return build_curve(book, DAYS, close=close, flow_price=flow_price, given_up=lambda _f: given_up)


def _daily(curve: Curve) -> dict[str, int]:
    out, before = {}, 0
    for day, r in sorted(curve.rows.items()):
        out[day] = r.cum_pnl_e4 - before
        before = r.cum_pnl_e4
    return out


def test_late_fill_counts_for_its_own_day() -> None:
    closes = {(d, "A"): px for d, px in zip(DAYS, (10, 10, 12, 13, 13), strict=True)}
    funding = _row(1, DAYS[1], "TRANSFER", cash=100_000)
    next_day_buy = _row(2, DAYS[3], "FILL", sym="A", qty=1000, cash=-12_000)
    late = _row(3, DAYS[2], "FILL", sym="A", qty=1000, cash=-12_000)  # Friday's order, reported on Monday
    curve = _curve([funding, next_day_buy, late], closes)
    assert _daily(curve) == {DAYS[0]: 0, DAYS[1]: 0, DAYS[2]: 0, DAYS[3]: 2_000, DAYS[4]: 0}
    assert (curve.rows[DAYS[2]].jid_upto, curve.rows[DAYS[3]].jid_upto) == (3, 3)


def test_rows_do_not_depend_on_arrival_order_and_days_add_up_to_the_total() -> None:
    rng = random.Random(7)
    for _ in range(50):
        closes = {(d, s): rng.randint(5, 50) for d in DAYS for s in "AB"}
        rows: list[JournalRow] = []
        flow_px: dict[int, int] = {}
        for jid in range(1, 40):
            day, sym, qty = rng.choice(DAYS), rng.choice("AB"), rng.randint(-300, 300)
            kind = rng.choice(["FILL", "TRANSFER", "ADJUST", "CORP_ACTION", "ROLLOVER"])
            if kind == "ROLLOVER":
                rows.append(_row(jid, day, kind, sym=sym))
            elif kind == "FILL":
                rows.append(_row(jid, day, kind, sym=sym, qty=qty, cash=-qty * rng.randint(5, 50)))
            else:
                rows.append(_row(jid, day, kind, sym=sym, qty=qty, cash=rng.randint(-500, 500)))
                flow_px[jid] = rng.randint(5, 50)
        curve = _curve(rows, closes, flow_px)
        shuffled = rows[:]
        rng.shuffle(shuffled)
        assert _curve(shuffled, closes, flow_px).rows == curve.rows

        last = curve.rows[DAYS[-1]]
        flows = sum(
            r.cash_delta_e4 + r.qty_delta * flow_px[r.jid] for r in rows if r.kind in ("TRANSFER", "ADJUST")
        )
        equity = sum(r.cash_delta_e4 for r in rows) + sum(
            r.qty_delta * closes[(DAYS[-1], r.symbol)] for r in rows if r.symbol
        )
        assert sum(_daily(curve).values()) == last.cum_pnl_e4 == equity - flows
        assert sum(r.inflow_e4 - r.outflow_e4 for r in curve.rows.values()) == last.cum_flow_e4


def test_unpriced_history_restarts_the_count_only_after_giving_up() -> None:
    closes = {(d, "A"): px for d, px in zip(DAYS[1:], (10, 11, 12, 13), strict=True)}
    rows = [_row(1, DAYS[0], "ADJUST", sym="A", qty=100), _row(2, DAYS[2], "TRANSFER", cash=500)]
    waiting = _curve(rows, closes)
    assert waiting.rows == {} and [f.jid for f in waiting.unpriced_flows] == [1]

    curve = _curve(rows, closes, given_up=True)
    assert curve.rebased_day == DAYS[1]
    assert _daily(curve) == {DAYS[1]: 0, DAYS[2]: 100, DAYS[3]: 100, DAYS[4]: 100}
    assert curve.rows[DAYS[1]].estimated and not curve.rows[DAYS[2]].estimated


def test_day_without_a_close_has_no_row_and_does_not_disturb_later_days() -> None:
    closes = {(d, "A"): 10 for d in DAYS if d != DAYS[2]}
    curve = _curve([_row(1, DAYS[1], "TRANSFER", sym="A", qty=100)], closes, {1: 8})
    assert curve.missing_closes == {(DAYS[2], "A")}
    assert sorted(curve.rows) == [DAYS[0], DAYS[1], DAYS[3], DAYS[4]]
    assert curve.rows[DAYS[3]].cum_pnl_e4 == 200


def test_anchor_is_the_exact_trading_day_or_unknown() -> None:
    weekend = {"20261219", "20261220"}
    days = TradingDays(lambda d: False if d in weekend else None)
    assert days.prev("20261221") is None
    days.add_fetched(["20261216", "20261218", "20261221"])
    assert days.prev("20261221") == "20261218"
    assert days.prev("20261218") == "20261216"  # the 17th is inside the answered range: a holiday
    assert days.last_on_or_before("20261222") is None  # beyond the answer: never guessed
    assert days.between("20261216", "20261221") == (["20261216", "20261218", "20261221"], True)


def test_changed_calendar_drops_every_remembered_range() -> None:
    known: dict[str, bool] = {"20261228": True, "20261229": False, "20261230": True}
    revision = [0]
    days = TradingDays(known.get, lambda: revision[0])
    assert days.between("20261228", "20261230") == (["20261228", "20261230"], True)
    known["20261228"], known["20261229"] = False, True  # as many days as before, but not the same ones
    revision[0] += 1
    assert days.between("20261228", "20261230") == (["20261229", "20261230"], True)
    assert days.prev("20261230") == "20261229" and days.version == 1

    assert days.between("20261227", "20261231") == (["20261229", "20261230"], False)
    assert days.states("20261227", "20261231") == "?011?"
    days.add_known_open(["20261231"])
    days.add_fetched(["20261227", "20261228"])
    assert days.between("20261227", "20261231") == (["20261227", "20261229", "20261230", "20261231"], True)
    assert days.version == 3
