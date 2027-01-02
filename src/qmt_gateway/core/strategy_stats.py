"""Strategy performance statistics (pure functions: integer e4 amounts, ``Decimal`` ratios, no I/O).

One series covers a fixed set of ``(account, strategy)`` ledgers of one basis. From one closing point ``p`` to the next
point ``t``:

    B, E  equity at p and at t           P  pnl of the step
    I, O  external money in and out      D = B + I, and always E - B = P + I - O

    r = P / D        NAV(t) = NAV(p) * (D + P) / D

Money in counts from the start of the day and money out until its end. That is a convention, not an exact
time-weighted return.

A *segment* is a run of points sharing one NAV base. Withdrawing everything does not end a segment; losing everything
does, and the next money opens a new one. A step that cannot be computed is a break: its end becomes the base of a new
segment. Windows, calendar buckets, to-date figures and the live step all go through ``_measure``, so the same interval
gives the same number everywhere.
"""

from __future__ import annotations

import hashlib
import json
from bisect import bisect_left, bisect_right
from calendar import monthrange
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from itertools import accumulate
from typing import Literal, NamedTuple

from qmt_gateway.core.credit_snapshot import safe_js_int
from qmt_gateway.core.strategy_pnl import Curve, DailyRow, JournalRow, OwnerBook, PosFlow, Price, TradingDays, shift_day

METHOD = "daily_linked_v3"  # part of every fingerprint: change it together with any formula
BENIGN_REASONS: frozenset[str] = frozenset({"no_capital", "no_closed_day"})
CORE_METRICS: tuple[str, ...] = ("today", "month", "year", "total", "window")
# Changing either of them changes a formula, see METHOD. The minimum must stay out of 78-101 and 353-367: these are the
# spans of the 90d and 1y windows, which would otherwise have a figure on some days and none on others.
ANNUALIZE_YEAR_DAYS = 365
ANNUALIZE_MIN_SPAN_DAYS = 120

Key = tuple[str, str]  # (account_id, sid)
Basis = Literal["cash", "credit_limit"]
LedgerState = Literal["zero", "fresh", "normal", "unknown"]
StepKind = Literal["base", "sample", "bridged", "idle", "break"]
SegmentKind = Literal["inception", "refunded", "rebased", "break"]
StartKind = Literal["inception", "funding", "close"]
Period = Literal["day", "month", "year"]
LiveState = Literal["live", "closed", "unavailable"]
FlowPrice = Callable[[PosFlow], Price | None]

_CTX = Context(prec=34, rounding=ROUND_HALF_EVEN)
_WIDE = Context(prec=100, rounding=ROUND_HALF_EVEN)
_ONE, _ZERO = Decimal(1), Decimal(0)
_NAV_STEP = Decimal("1e-18")


def _rounded(x: Decimal) -> Decimal:
    """NAV as compared for highs and recoveries: (1/3) * 3 must count as 1."""
    return x.quantize(_NAV_STEP, context=_WIDE)


def _millionths(x: Decimal) -> int:
    return int((x * 1_000_000).to_integral_value(rounding=ROUND_HALF_EVEN))


# ---------------------------------------------------------------------------------------------------- ledgers


@dataclass(frozen=True, slots=True)
class Leg:
    """One external movement of one ledger, in cash (``symbol`` is None) or in shares at the transfer price."""

    jid: int
    day: str
    kind: str
    key: Key
    request_id: str | None
    symbol: str | None
    raw: int
    amount_e4: int
    estimated: bool = False


def external_legs(rows: Iterable[JournalRow], price: FlowPrice) -> tuple[Leg, ...]:
    """Legs of ``OwnerBook.external`` rows. ``price`` must be the one the curve uses; unpriced shares give no leg."""
    out: list[Leg] = []
    for r in rows:
        key = (r.account_id, r.sid)
        if r.cash_delta_e4:
            out.append(Leg(r.jid, r.trading_day, r.kind, key, r.request_id, None, r.cash_delta_e4, r.cash_delta_e4))
        if r.symbol is not None and r.qty_delta:
            px = price(PosFlow(r.jid, r.trading_day, r.symbol, r.qty_delta, r.request_id, r.ts_us))
            if px is not None:
                amount = r.qty_delta * px.price_e4
                out.append(
                    Leg(r.jid, r.trading_day, r.kind, key, r.request_id, r.symbol, r.qty_delta, amount, px.estimated)
                )
    return tuple(out)


LegId = tuple[int, str | None]  # one row may move both cash and shares


@dataclass(frozen=True, slots=True)
class Pairing:
    """Which transfers between two strategies cancel out, and which look like one but do not balance."""

    peer: Mapping[LegId, Key] = field(default_factory=dict)
    mismatched: Collection[LegId] = frozenset()

    def is_internal(self, leg: Leg, scope: Collection[Key]) -> bool:
        return self.peer.get((leg.jid, leg.symbol)) in scope


def pair_legs(legs: Iterable[Leg]) -> Pairing:
    """Match the two sides of every transfer between strategies. Giving the same leg twice changes nothing."""
    groups: dict[tuple[str, str, str | None], dict[int, Leg]] = {}
    for leg in legs:
        if leg.kind == "TRANSFER" and leg.request_id is not None:
            groups.setdefault((leg.key[0], leg.request_id, leg.symbol), {})[leg.jid] = leg
    peer: dict[LegId, Key] = {}
    mismatched: set[LegId] = set()
    for group in groups.values():
        if len(group) != 2:
            continue
        a, b = group.values()
        if a.key == b.key:
            continue
        ids = (a.jid, a.symbol), (b.jid, b.symbol)
        if a.day == b.day and a.raw + b.raw == 0 and a.amount_e4 + b.amount_e4 == 0:
            peer[ids[0]], peer[ids[1]] = b.key, a.key
        else:
            mismatched.update(ids)
    return Pairing(peer, mismatched)


@dataclass(frozen=True, slots=True)
class Ledger:
    """Daily facts of one ledger.

    ``zero``: no journal row, so every day is a proven zero. ``fresh``: proven that no session has closed since the
    first row. ``normal``: has end-of-day rows. ``unknown``: must be left out of a series; ``unknown_reason`` is set
    when only the calendar is to blame.
    """

    key: Key
    basis: Basis
    state: LedgerState
    first_day: str | None = None
    rebased_day: str | None = None
    rows: Mapping[str, DailyRow] = field(default_factory=dict)
    legs: tuple[Leg, ...] = ()
    unknown_reason: str | None = None


def ledger_state(
    first_day: str, curve: Curve | None, *, calendar: TradingDays, closed_date: str
) -> tuple[LedgerState, str | None]:
    """State of a ledger whose first row is dated ``first_day``, and ``Ledger.unknown_reason``."""
    days, known = calendar.between(first_day, closed_date) if first_day <= closed_date else ([], True)
    if not days:
        return ("fresh", None) if known else ("unknown", "calendar_unknown")
    return ("normal" if curve is not None and curve.rows else "unknown"), None


def make_ledger(
    key: Key,
    basis: Basis,
    book: OwnerBook | None,
    curve: Curve | None,
    *,
    calendar: TradingDays,
    closed_date: str,
    price: FlowPrice,
) -> Ledger:
    """``curve`` is the one built up to ``closed_date``; it may be None while the book has no trading day."""
    first = book.first_day if book is not None else None
    if book is None or first is None:
        return Ledger(key, basis, "zero")
    legs = external_legs(book.external, price)
    state, reason = ledger_state(first, curve, calendar=calendar, closed_date=closed_date)
    if state != "normal" or curve is None:
        return Ledger(key, basis, state, first, legs=legs, unknown_reason=reason)
    return Ledger(key, basis, state, first, curve.rebased_day, curve.rows, legs)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def member_hash(sids: Iterable[str]) -> str:
    return _digest("\n".join(sorted(sids)))


def ledger_hash(ledgers: Iterable[Ledger]) -> str:
    return _digest("\n".join(sorted(f"{x.key[0]}\t{x.key[1]}\t{x.basis}" for x in ledgers)))


def combined_rev(parts: Iterable[Series]) -> str:
    """Fingerprint of several series shown together, one per basis."""
    return _digest("\n".join(sorted(f"{s.basis}\t{s.series_rev}" for s in parts)))


# ---------------------------------------------------------------------------------------------------- series


class Tally(NamedTuple):
    """Running totals over the steps up to a point; differences answer any interval without a scan."""

    estimated: int = 0
    funded: int = 0
    bridged: int = 0
    missing: int = 0
    flow_days: int = 0
    mismatched: int = 0
    inflow_e4: int = 0
    outflow_e4: int = 0


_NO_TALLY = Tally()
_ESTIMATED, _MISMATCHED = Tally._fields.index("estimated"), Tally._fields.index("mismatched")


class Segment(NamedTuple):
    kind: SegmentKind
    first: int  # index of its first point
    first_day: str
    virtual: bool  # NAV is 1 before the step that ends at ``first``; otherwise ``first`` itself is the base
    reason: str | None = None
    wiped_out_day: str | None = None  # refunded: when the previous segment lost everything


class Point(NamedTuple):
    """A day on which every ledger has a value, with the step that ends there."""

    day: str
    equity_e4: int
    cum_pnl_e4: int
    mv_e4: int
    estimated: bool  # the values of this day
    kind: StepKind
    reason: str | None  # why there is no daily return
    adjacent: bool  # the step covers exactly one session
    missing: int  # sessions without a point inside the step
    inflow_e4: int
    outflow_e4: int
    step_estimated: bool
    r: Decimal | None
    nav: Decimal  # exactly 0 once the segment has lost everything
    hwm: Decimal
    drawdown: Decimal | None  # below the high of the current drawdown region
    nav_estimated: bool
    drawdown_estimated: bool
    region: int  # index of the last bridged step of the segment, -1 without one
    wiped_out_day: str | None
    funded_day: str | None  # last step so far that began without equity and brought money in
    tally: Tally


class _Step(NamedTuple):
    day: str
    equity_e4: int
    cum_pnl_e4: int
    mv_e4: int
    estimated: bool
    inflow_e4: int = 0
    outflow_e4: int = 0
    flow_estimated: bool = False
    mismatched: bool = False
    missing: int = 0
    adjacent: bool = True
    calendar_unknown: bool = False


def _base(
    s: _Step, kind: Literal["base", "break"], reason: str, tally: Tally, estimated: bool, funded_day: str | None = None
) -> Point:
    """A point whose close is only a reference: NAV and high restart at 1."""
    inflow, outflow = (s.inflow_e4, s.outflow_e4) if kind == "break" else (0, 0)
    return Point(
        s.day, s.equity_e4, s.cum_pnl_e4, s.mv_e4, s.estimated, kind, reason, s.adjacent and kind == "break", s.missing,
        inflow, outflow, estimated, None, _ONE, _ONE, None, s.estimated, s.estimated, -1, None,
        funded_day, tally,
    )  # fmt: skip


def _advance(p: Point | None, seg: Segment | None, index: int, s: _Step) -> tuple[Point, Segment]:
    """One step from ``p``, or from the virtual zero without it. Closes and the live point both go through here."""
    b = p.equity_e4 if p is not None else 0
    pnl = s.cum_pnl_e4 - (p.cum_pnl_e4 if p is not None else 0)
    base = b + s.inflow_e4
    if s.equity_e4 - b != pnl + s.inflow_e4 - s.outflow_e4:
        raise ArithmeticError(f"E - B != P + I - O on {s.day}")
    has_flow = s.inflow_e4 != 0 or s.outflow_e4 != 0
    estimated = s.estimated or s.flow_estimated or (p is not None and p.estimated)
    seen = p.tally if p is not None else _NO_TALLY

    def tally(funded: bool, bridged: bool) -> Tally:
        return Tally(
            seen.estimated + estimated,
            seen.funded + funded,
            seen.bridged + bridged,
            seen.missing + s.missing,
            seen.flow_days + has_flow,
            seen.mismatched + s.mismatched,
            seen.inflow_e4 + s.inflow_e4,
            seen.outflow_e4 + s.outflow_e4,
        )

    gap = "calendar_unknown" if s.calendar_unknown and not s.missing else "gap"
    broken: str | None = None
    if b < 0 or s.equity_e4 < 0:
        broken = "negative_equity"
    elif not s.adjacent and has_flow:
        broken = gap
    elif base == 0 and pnl != 0:
        broken = "zero_base"
    if broken is not None:
        point = _base(s, "break", broken, tally(False, False), estimated, p.funded_day if p is not None else None)
        return point, Segment("break", index, s.day, False, broken)

    funded = base > 0
    carry = p  # what the segment brings along; None at the start of a segment
    if seg is None:
        seg = Segment("inception", index, s.day, True)
    elif p is not None and p.nav == 0 and funded:
        seg = Segment("refunded", index, s.day, True, "wiped_out", p.wiped_out_day)
        carry = None
    nav, hwm, region, wiped_out_day = _ONE, _ONE, -1, None
    nav_est = dd_est = estimated
    if carry is not None:
        nav, hwm, region, wiped_out_day = carry.nav, carry.hwm, carry.region, carry.wiped_out_day
        nav_est, dd_est = nav_est or carry.nav_estimated, dd_est or carry.drawdown_estimated
    funded_day = p.funded_day if p is not None else None
    if funded and b == 0:
        funded_day = s.day

    kind: StepKind = "idle"
    r: Decimal | None = None
    reason: str | None = None
    if funded:
        r = Decimal(pnl) / Decimal(base)
        kind = "sample" if s.adjacent else "bridged"
        if base + pnl == 0:
            nav, wiped_out_day = _ZERO, s.day
        else:
            nav = nav * (base + pnl) / base
    drawdown: Decimal | None
    if kind == "bridged":
        region, reason = index, gap
    if nav == 0:
        drawdown = _ONE  # whatever the region: the high never restarts at 0, so no later day looks recovered
    elif kind == "bridged":
        hwm, drawdown, dd_est = nav, None, s.estimated
    elif _rounded(nav) >= _rounded(hwm):
        hwm, drawdown = max(hwm, nav), _ZERO
    else:
        drawdown = _ONE - nav / hwm
    point = Point(
        s.day, s.equity_e4, s.cum_pnl_e4, s.mv_e4, s.estimated, kind, reason, s.adjacent, s.missing, s.inflow_e4,
        s.outflow_e4, estimated, r, nav, hwm, drawdown, nav_est, dd_est, region, wiped_out_day,
        funded_day, tally(funded, kind == "bridged"),
    )  # fmt: skip
    return point, seg


@dataclass(frozen=True, slots=True)
class Series:
    """Closing points of one scope. Immutable, so it can be cached with its ``series_rev``."""

    basis: Basis
    keys: frozenset[Key]
    calendar: TradingDays
    closed_date: str
    state_of: Mapping[Key, tuple[LedgerState, str | None]]  # state and journal day of the first row
    rebased: bool  # some ledger counts from a replacement base, so the series has no virtual zero
    first_row_day: str | None  # earliest journal day, when there is a virtual zero
    origin: str | None  # first session on or after it
    start_proven: bool  # every date between the two is a confirmed holiday
    axis: tuple[str, ...]
    inflow_e4: tuple[int, ...]  # running totals per axis day, days without a point included; one longer than ``axis``
    outflow_e4: tuple[int, ...]
    points: tuple[Point, ...]
    days: tuple[str, ...]
    index: Mapping[str, int]
    segments: tuple[Segment, ...]
    segment_at: tuple[int, ...]
    series_rev: str

    @property
    def no_history(self) -> bool:
        """Every ledger is a proven zero at all closes so far."""
        return all(state in ("zero", "fresh") for state, _ in self.state_of.values())

    @property
    def unfunded_before(self) -> str | None:
        """Every session before this day is proven to hold no capital."""
        return self.origin if self.start_proven else self.first_row_day

    @property
    def start_day(self) -> str | None:
        if self.axis and not self.rebased:
            return self.origin
        return self.days[0] if self.days else None


def build_series(
    ledgers: Sequence[Ledger], *, calendar: TradingDays, closed_date: str, pairing: Pairing | None = None
) -> Series:
    """Chain the closes of ``ledgers``. Ledgers in state ``unknown`` have to be excluded by the caller."""
    if len({x.basis for x in ledgers}) != 1 or any(x.state == "unknown" for x in ledgers):
        raise ValueError("a series needs ledgers of one basis, none of them unknown")
    pairing = pairing or Pairing()
    keys = frozenset(x.key for x in ledgers)
    normal = [x for x in ledgers if x.state == "normal"]
    known_days: list[str] = []
    complete = True
    first_row_day: str | None = None
    origin: str | None = None
    start_proven = True
    start = ""
    rebased = [x.rebased_day for x in normal if x.rebased_day is not None]
    if normal:
        first = min(x.first_day or "" for x in normal)
        known_days, complete = calendar.between(first, closed_date)
        start = max(rebased) if rebased else known_days[0]
        if not rebased:
            first_row_day, origin = first, known_days[0]
            start_proven = complete or calendar.between(first, origin)[1]
    offset = bisect_left(known_days, start)
    axis = tuple(known_days[offset:])
    at = {day: i for i, day in enumerate(axis)}

    def effective(day: str) -> str | None:
        i = bisect_left(known_days, day)
        return known_days[i] if i < len(known_days) else None

    n = len(axis)
    day_in, day_out = [0] * n, [0] * n
    leg_estimated, leg_mismatched = [False] * n, [False] * n
    for x in normal:
        for leg in x.legs:
            day = effective(leg.day)
            # None: later than the last close, a live leg. Days up to a rebase are part of the replacement base.
            if day is None or day not in at or (x.rebased_day is not None and day <= x.rebased_day):
                continue
            if pairing.is_internal(leg, keys):
                continue
            i = at[day]
            day_in[i] += max(0, leg.amount_e4)
            day_out[i] += max(0, -leg.amount_e4)
            leg_estimated[i] = leg_estimated[i] or leg.estimated
            leg_mismatched[i] = leg_mismatched[i] or (leg.jid, leg.symbol) in pairing.mismatched

    members = [(x.rows, "" if x.rebased_day is not None else effective(x.first_day or "") or "") for x in normal]
    points: list[Point] = []
    segments: list[Segment] = []
    segment_at: list[int] = []
    last_i = -1
    with localcontext(_CTX):
        for i, day in enumerate(axis):
            closes = [rows.get(day) for rows, begins in members if begins <= day]
            known = [row for row in closes if row is not None]
            if len(known) == len(closes):
                equity = sum([row.equity_e4 for row in known])
                pnl = sum([row.cum_pnl_e4 for row in known])
                mv = sum([row.mv_e4 for row in known])
                estimated = any([row.estimated for row in known])
                p = points[-1] if points else None
                index = len(points)
                if p is None and rebased:
                    step = _Step(day, equity, pnl, mv, estimated)
                    point = _base(step, "base", "rebased", _NO_TALLY, estimated)
                    seg = Segment("rebased", 0, day, False, "rebased")
                else:
                    if p is None:
                        adjacent, unknown = i == 0 and start_proven, not start_proven
                    else:
                        # The previous session is the previous day of the axis, if every date in between is known.
                        unknown = not complete and "?" in calendar.states(axis[i - 1], day)
                        adjacent = not unknown and axis[i - 1] == p.day
                    span = range(last_i + 1, i + 1)
                    step = _Step(
                        day, equity, pnl, mv, estimated,
                        inflow_e4=sum(day_in[j] for j in span),
                        outflow_e4=sum(day_out[j] for j in span),
                        flow_estimated=any(leg_estimated[j] for j in span),
                        mismatched=any(leg_mismatched[j] for j in span),
                        missing=i - last_i - 1,
                        adjacent=adjacent,
                        calendar_unknown=unknown,
                    )  # fmt: skip
                    point, seg = _advance(p, segments[-1] if segments else None, index, step)
                if not segments or segments[-1] is not seg:
                    segments.append(seg)
                points.append(point)
                segment_at.append(len(segments) - 1)
                last_i = i

    if not axis:
        begin: list[object] = ["none"]
    elif rebased:
        begin = ["rebased", axis[0]]
    else:
        begin = ["virtual", first_row_day, start_proven]
    content = [
        METHOD,
        ledgers[0].basis,
        sorted(keys),
        axis,
        [(p.day, p.equity_e4, p.cum_pnl_e4, p.estimated) for p in points],
        [(d, day_in[i], day_out[i]) for i, d in enumerate(axis) if day_in[i] or day_out[i]],
        [d for i, d in enumerate(axis) if leg_estimated[i]],
        [d for i, d in enumerate(axis) if leg_mismatched[i]],
        # A virtual zero makes the first day a step, a replacement base does not; all else can be equal.
        begin,
        # Adjacency, bucket ends and ``ended`` follow from the calendar, up to the end of the current year.
        calendar.states(first_row_day or (axis[0] if axis else closed_date), closed_date[:4] + "1231"),
    ]
    return Series(
        basis=ledgers[0].basis,
        keys=keys,
        calendar=calendar,
        closed_date=closed_date,
        state_of={x.key: (x.state, x.first_day) for x in ledgers},
        rebased=bool(rebased),
        first_row_day=first_row_day,
        origin=origin,
        start_proven=start_proven,
        axis=axis,
        inflow_e4=tuple(accumulate(day_in, initial=0)),
        outflow_e4=tuple(accumulate(day_out, initial=0)),
        points=tuple(points),
        days=tuple(p.day for p in points),
        index={p.day: i for i, p in enumerate(points)},
        segments=tuple(segments),
        segment_at=tuple(segment_at),
        series_rev=_digest(json.dumps(content, separators=(",", ":"))),
    )


# ---------------------------------------------------------------------------------------------------- windows


@dataclass(slots=True)
class Window:
    """Statistics of one interval. Field names follow the HTTP contract, except ``factor``."""

    requested_from: str | None
    requested_to: str
    cap_day: str  # together with ``requested_from`` this decides every figure
    expected_to_day: str | None
    to_day: str | None = None
    null_reason: str | None = None  # why ``return_ppm`` is null
    reasons: list[str] = field(default_factory=list)
    flags: list[str] = field(default_factory=list)
    estimated: bool = False

    return_ppm: int | None = None
    effective_from: str | None = None
    from_kind: StartKind | None = None
    start_anchored: bool = False
    end_anchored: bool = False
    complete: bool = False

    pnl_e4: int | None = None
    pnl_from: str | None = None
    pnl_complete: bool = False
    inflow_e4: int | None = None
    outflow_e4: int | None = None

    days: int = 0
    up_days: int = 0
    flat_days: int = 0
    down_days: int = 0
    best_day_ppm: int | None = None
    worst_day_ppm: int | None = None
    missing_days: int = 0
    bridged_steps: int = 0
    flow_days: int = 0
    days_complete: bool = False

    max_drawdown_ppm: int | None = None
    current_drawdown_ppm: int | None = None
    drawdown_from: str | None = None
    drawdown_complete: bool = False
    dd_peak_day: str | None = None
    dd_trough_day: str | None = None
    dd_recovered_day: str | None = None
    max_drawdown_e4: int | None = None

    # Only ``measure_window`` fills these: buckets and to-date figures have no annualized return.
    annualized_return_ppm: int | None = None
    annualized_span_days: int | None = None  # calendar days the return covers, idle ones included
    annualized_null_reason: str | None = None  # "short_span", "overflow" or the ``null_reason`` of the return

    factor: Decimal | None = None  # 1 + return before rounding, for compounding checks; never sent out

    def _add_reason(self, reason: str) -> None:
        if reason not in self.reasons:
            self.reasons.append(reason)

    def _empty(self, reason: str) -> None:
        self.null_reason = reason
        self._add_reason(reason)


_WINDOW_INTS = (
    "return_ppm", "pnl_e4", "inflow_e4", "outflow_e4", "best_day_ppm", "worst_day_ppm", "max_drawdown_ppm",
    "current_drawdown_ppm", "max_drawdown_e4",
)  # fmt: skip


def _drop_unsafe(obj: object, names: Iterable[str]) -> list[str]:
    """Null every integer a JavaScript client could not represent; returns the names."""
    lost = [n for n in names if (x := getattr(obj, n)) is not None and safe_js_int(x) is None]
    for name in lost:
        setattr(obj, name, None)
    return lost


_FLAGS = (
    "price_estimated", "flow_timing_assumed", "flow_pairing_mismatch", "gap_bridged", "suspected_ex_rights",
    "credit_limit_basis", "rebased_capital",
)  # fmt: skip


def _ordered(flags: Collection[str]) -> list[str]:
    return [f for f in _FLAGS if f in flags]


class _View:
    """A series, optionally extended by the live point without copying it."""

    def __init__(self, series: Series, live: Point | None = None, segment: Segment | None = None) -> None:
        self.s = series
        self.live = live
        self._segment = segment
        self.n = len(series.points) + (live is not None)
        # Without any close the virtual zero lies right before the live day, which the live state has proven.
        newborn = live is not None and not series.axis
        self.virtual_zero = newborn or (bool(series.axis) and not series.rebased)
        self.origin = live.day if newborn and live is not None else series.origin
        self.start_proven = newborn or series.start_proven
        self.unfunded_before = self.origin if newborn else series.unfunded_before

    def point(self, i: int) -> Point:
        return self.live if self.live is not None and i == len(self.s.points) else self.s.points[i]

    def segment(self, i: int) -> Segment:
        if self._segment is not None and i == len(self.s.points):
            return self._segment
        return self.s.segments[self.s.segment_at[i]]

    def tally(self, i: int) -> Tally:
        return self.point(i).tally if i >= 0 else _NO_TALLY

    def last_upto(self, day: str) -> int:
        if self.live is not None and self.live.day <= day:
            return self.n - 1
        return bisect_right(self.s.days, day) - 1

    def previous_close(self, w: str) -> str | None:
        """Last session before ``w``; only asked for when it can be a point at all."""
        if not self.s.axis or w <= self.s.axis[0]:
            return None
        return self.s.calendar.last_on_or_before(shift_day(w, -1))


class _Anchor(NamedTuple):
    before: int  # index of the point before the first step, -1 for the virtual zero of the series
    virtual: bool
    proven: bool  # the window really starts here, nothing was cut off
    reason: str | None


def _anchor(v: _View, w: str | None, ti: int) -> _Anchor:
    """Where the return of a window starts. It never takes in a step that begins before the close preceding ``w``."""
    seg = v.segment(ti)
    base = seg.first - 1 if seg.virtual else seg.first
    if w is None:
        return _Anchor(base, seg.virtual, seg.kind == "inception", seg.reason)
    if seg.first_day >= w:
        if not seg.virtual:
            return _Anchor(base, False, False, seg.reason)
        if seg.kind == "refunded":
            proven, reason = seg.wiped_out_day is not None and seg.wiped_out_day < w, "wiped_out"
        else:
            proven, reason = v.start_proven or w <= (v.s.first_row_day or ""), "calendar_unknown"
        return _Anchor(base, True, proven, None if proven else reason)
    close = v.previous_close(w)
    i = v.s.index.get(close) if close is not None else None
    if i is not None and i >= seg.first:
        return _Anchor(i, False, True, None)
    return _Anchor(bisect_left(v.s.days, w, seg.first), False, False, "calendar_unknown" if close is None else "gap")


def _no_point_reason(v: _View, cap: str, ti: int) -> str:
    """Why a window has no point of its own. Without proof it is never called "no capital"."""
    s = v.s
    if v.n == 0 and s.no_history:
        return "no_capital"
    if v.virtual_zero and v.unfunded_before is not None and v.unfunded_before > cap:
        return "no_capital"
    if ti < 0 and v.virtual_zero and not v.start_proven:
        return "calendar_unknown"
    return "no_common_point" if v.n == 0 else "gap"


def _measure(
    v: _View, w: str | None, u: str, cap: str, expected: str | None, *, strict: bool = False, scan: bool = True
) -> Window:
    """The one place where an interval is turned into numbers.

    ``strict`` is for calendar buckets and today: the start is never shortened. Without ``scan`` the figures that need
    every day of the interval (day statistics, drawdown) are left out and the cost is a few binary searches.
    """
    out = Window(w, u, cap, expected)
    _fill(out, v, strict=strict, scan=scan)
    if out.estimated:
        out.flags.append("price_estimated")
    out.flags = _ordered(out.flags)
    lost = _drop_unsafe(out, _WINDOW_INTS)
    if lost:
        out._add_reason("overflow")
        if "return_ppm" in lost:
            out.null_reason = "overflow"
    return out


def _fill(out: Window, v: _View, *, strict: bool, scan: bool) -> None:
    w, cap, expected = out.requested_from, out.cap_day, out.expected_to_day
    if expected is None:
        out._add_reason("calendar_unknown")
    elif w is not None and expected < w:
        return out._empty("no_closed_day")
    ti = v.last_upto(cap)
    if ti < 0 or (w is not None and v.point(ti).day < w):
        return out._empty(_no_point_reason(v, cap, ti))
    end = v.point(ti)
    out.to_day = end.day
    out.end_anchored = end.day == expected
    if not out.end_anchored and expected is not None:
        out._add_reason("gap")
    anchor = _anchor(v, w, ti)
    out.start_anchored = anchor.proven
    if anchor.reason is not None and not anchor.proven:
        out._add_reason(anchor.reason)
    out.complete = anchor.proven and out.end_anchored
    _fill_amount(out, v, ti, strict=strict)

    # A series that itself begins on a replacement base is the only shortened start a bucket may show.
    if strict and not (out.end_anchored and (anchor.proven or anchor.reason == "rebased")):
        return out._empty(out.reasons[0])
    a = anchor.before
    if not anchor.virtual and a == ti:
        return out._empty(anchor.reason or "gap")  # only a reference: no return, not 0
    seg = v.segment(ti)
    seen, until = v.tally(a), end.tally
    out.effective_from = seg.first_day if anchor.virtual else v.point(a).day
    out.from_kind = ("inception" if seg.kind == "inception" else "funding") if anchor.virtual else "close"
    out.missing_days = until.missing - seen.missing
    out.bridged_steps = until.bridged - seen.bridged
    out.flow_days = until.flow_days - seen.flow_days
    out.days_complete = out.complete and not out.missing_days and not out.bridged_steps
    out.estimated = (
        out.estimated or until.estimated > seen.estimated or (not anchor.virtual and v.point(a).estimated)
    )
    if out.flow_days:
        out.flags.append("flow_timing_assumed")
    if until.mismatched > seen.mismatched:
        out.flags.append("flow_pairing_mismatch")
    if out.bridged_steps:
        out.flags.append("gap_bridged")
    if until.funded == seen.funded:
        return out._empty("no_capital")
    nav_a = _ONE if anchor.virtual else v.point(a).nav
    with localcontext(_CTX):
        # One step is P / D itself, so a day shows the same number as a bucket, as today and as the live step.
        r = end.r if ti - a == 1 and end.r is not None else end.nav / nav_a - 1
        out.factor = _ONE + r
        out.return_ppm = _millionths(r)
        if scan:
            _fill_days(out, v, range(a + 1, ti + 1))
            _fill_drawdown(out, v, a, ti, nav_a)


def _fill_amount(out: Window, v: _View, ti: int, *, strict: bool) -> None:
    """The amount only needs both ends on one cumulative base; a break in between does not matter."""
    s, w, end = v.s, out.requested_from, v.point(ti)
    close = v.previous_close(w) if w is not None else None
    i = s.index.get(close) if close is not None else None
    if v.virtual_zero and (w is None or w <= (v.unfunded_before or "")):
        before, proven = -1, True
    elif i is not None:
        before, proven = i, True
    else:
        before, proven = (0 if w is None else bisect_left(s.days, w)), False
    out.pnl_from = v.origin if before < 0 else v.point(before).day
    begins_inside = s.rebased and w is not None and s.days[0] >= w
    if before == ti or (strict and not (out.end_anchored and (proven or begins_inside))):
        return
    seen = v.tally(before)
    out.pnl_e4 = end.cum_pnl_e4 - (v.point(before).cum_pnl_e4 if before >= 0 else 0)
    out.pnl_complete = proven and out.end_anchored
    out.inflow_e4 = end.tally.inflow_e4 - seen.inflow_e4
    out.outflow_e4 = end.tally.outflow_e4 - seen.outflow_e4
    # It has dependencies of its own and may be the only figure left when there is no return.
    out.estimated = end.tally.estimated > seen.estimated or (before >= 0 and v.point(before).estimated)
    if end.tally.mismatched > seen.mismatched:
        out.flags.append("flow_pairing_mismatch")


def _fill_days(out: Window, v: _View, steps: range) -> None:
    returns = [p.r for p in map(v.point, steps) if p.kind == "sample" and p.r is not None]
    if returns:
        out.days = len(returns)
        out.up_days = sum(r > 0 for r in returns)
        out.down_days = sum(r < 0 for r in returns)
        out.flat_days = out.days - out.up_days - out.down_days
        out.best_day_ppm, out.worst_day_ppm = _millionths(max(returns)), _millionths(min(returns))


def _fill_drawdown(out: Window, v: _View, a: int, ti: int, nav_a: Decimal) -> None:
    """Drawdown from the highs inside the window, never across a bridged gap."""
    start = max(a, v.point(ti).region)
    out.drawdown_complete = out.complete and start == a
    region = [v.point(i) for i in range(start + 1, ti + 1)]
    if not any(p.kind == "sample" for p in region):
        return
    out.drawdown_from = out.effective_from if start == a else v.point(start).day
    high = nav_a if start == a else v.point(start).nav
    high_day = out.drawdown_from
    high_pnl = v.point(start).cum_pnl_e4 if start >= 0 else 0
    worst = current = _ZERO
    worst_pnl = 0
    target = _ZERO  # NAV that ends the worst drawdown
    for p in region:
        nav = _rounded(p.nav)
        if nav >= _rounded(high):
            high, high_day, current = max(high, p.nav), p.day, _ZERO
        else:
            current = _ONE - p.nav / high
            if _rounded(current) > _rounded(worst):
                worst, target = current, _rounded(high)
                out.dd_peak_day, out.dd_trough_day, out.dd_recovered_day = high_day, p.day, None
        if out.dd_trough_day is not None and out.dd_recovered_day is None and nav >= target:
            out.dd_recovered_day = p.day
        high_pnl = max(high_pnl, p.cum_pnl_e4)
        worst_pnl = max(worst_pnl, high_pnl - p.cum_pnl_e4)
    out.max_drawdown_ppm, out.current_drawdown_ppm = _millionths(worst), _millionths(current)
    out.max_drawdown_e4 = worst_pnl


WINDOW_DAYS: Mapping[str, int] = {"1y": 364, "90d": 89, "30d": 29}


def window_start(key: str, today: str) -> str | None:
    """First day of a named window; None for ``all``. Raises KeyError for an unknown name."""
    if key == "all":
        return None
    return today[:4] + "0101" if key == "ytd" else shift_day(today, -WINDOW_DAYS[key])


def measure_window(series: Series, w: str | None, u: str) -> Window:
    """Statistics of ``[w, u]`` on closing points only; ``w`` None means no lower bound."""
    cap = min(u, series.closed_date)
    out = _measure(_View(series), w, u, cap, series.calendar.last_on_or_before(cap))
    _annualize(out, series)
    return out


def _annualize(out: Window, s: Series) -> None:
    """(NAV at the end / NAV at the start) ^ (365 / D) - 1, where D is the calendar span the return really covers.

    Only the two ends count, so neither idle days nor unknown dates in between can change it. It takes the NAVs
    themselves: ``factor`` has lost the digits of a NAV close to 0, and a single step is ``P / D``, which may round to
    another millionth.
    """
    if out.return_ppm is None:
        out.annualized_null_reason = out.null_reason
        return
    assert out.effective_from is not None and out.to_day is not None
    span = (date.fromisoformat(out.to_day) - date.fromisoformat(out.effective_from)).days
    if out.from_kind == "close":
        base = s.points[s.index[out.effective_from]].nav
    else:
        base, span = _ONE, span + 1  # the virtual zero lies before the first day
    out.annualized_span_days = span
    if span < ANNUALIZE_MIN_SPAN_DAYS:
        out.annualized_null_reason = "short_span"
        return
    nav = s.points[s.index[out.to_day]].nav
    with localcontext(_CTX):
        growth = (nav / base) ** (Decimal(ANNUALIZE_YEAR_DAYS) / Decimal(span)) if nav else _ZERO
        out.annualized_return_ppm = _millionths(growth - 1)
    if _drop_unsafe(out, ("annualized_return_ppm",)):
        out.annualized_null_reason = "overflow"
        out._add_reason("overflow")


# ---------------------------------------------------------------------------------------------------- history


@dataclass(slots=True)
class Bucket:
    """One calendar day, month or year. ``finalized`` depends on the account day of the request: the caller adds it."""

    key: str
    start: str  # calendar range of the bucket, for paging
    end: str
    kind: Literal["point", "gap", "bucket"]
    from_day: str | None = None
    to_day: str | None = None
    partial: bool = False
    ended: bool = True
    estimated: bool = False
    nav_estimated: bool = False
    drawdown_estimated: bool = False
    reasons: list[str] = field(default_factory=list)
    flags: list[str] = field(default_factory=list)
    pnl_e4: int | None = None
    return_ppm: int | None = None
    effective_from: str | None = None
    from_kind: StartKind | None = None
    max_drawdown_ppm: int | None = None
    drawdown_ppm: int | None = None
    nav_e6: int | None = None
    equity_e4: int | None = None
    inflow_e4: int | None = 0
    outflow_e4: int | None = 0
    days: int = 0
    factor: Decimal | None = None  # as in ``Window``


_BUCKET_INTS = (
    "pnl_e4", "return_ppm", "max_drawdown_ppm", "drawdown_ppm", "nav_e6", "equity_e4", "inflow_e4", "outflow_e4",
)  # fmt: skip


def _set_close(b: Bucket, p: Point) -> None:
    b.equity_e4 = p.equity_e4
    b.nav_e6, b.nav_estimated = _millionths(p.nav), p.nav_estimated
    if p.drawdown is not None:
        b.drawdown_ppm, b.drawdown_estimated = _millionths(p.drawdown), p.drawdown_estimated


def _day_bucket(s: Series, axis_i: int) -> Bucket:
    day = s.axis[axis_i]
    b = Bucket(day, day, day, "gap", partial=day == s.start_day)
    i = s.index.get(day)
    if i is None:
        b.reasons = ["gap"]
        return b
    p, seg = s.points[i], s.segments[s.segment_at[i]]
    b.kind, b.from_day, b.to_day = "point", day, day
    _set_close(b, p)
    b.estimated = p.step_estimated
    if p.adjacent:
        b.pnl_e4 = p.cum_pnl_e4 - (s.points[i - 1].cum_pnl_e4 if i else 0)
    flags = ["price_estimated"] if p.step_estimated else []
    if p.tally.mismatched > (s.points[i - 1].tally.mismatched if i else 0):
        flags.append("flow_pairing_mismatch")
    if p.kind == "sample" and p.r is not None:
        b.days, b.return_ppm, b.factor = 1, _millionths(p.r), _ONE + p.r
        if p.inflow_e4 or p.outflow_e4:
            flags.append("flow_timing_assumed")
        if seg.virtual and seg.first == i:
            b.effective_from, b.from_kind = day, "inception" if seg.kind == "inception" else "funding"
        else:
            b.effective_from, b.from_kind = s.days[i - 1], "close"
        b.flags = _ordered(flags)
    else:
        reason = p.reason
        if reason is None and not p.adjacent:  # idle after a gap: the same answer as today and as a window of one day
            reason = _measure(_View(s), day, day, day, day, strict=True, scan=False).null_reason
        b.reasons = [reason or "no_capital"]
        b.flags = [p.kind, *_ordered(flags)]
    return b


def _ended(s: Series, hi: str) -> bool:
    """Whether the last session up to ``hi`` is over, as far as the calendar can prove it."""
    if hi <= s.closed_date:
        return True
    rest, known = s.calendar.between(shift_day(s.closed_date, 1), hi)
    return known and not rest


def _long_bucket(s: Series, key: str, lo: str, hi: str) -> Bucket | None:
    """A month or a year: a strict window on the calendar range. None while it has no closed session."""
    cap = min(hi, s.closed_date)
    close = s.calendar.last_on_or_before(cap)
    if close is not None and close < lo:
        return None
    b = Bucket(key, lo, hi, "bucket", ended=_ended(s, hi))
    b.partial = not b.ended or (s.start_day or "") >= lo
    x = _measure(_View(s), lo, hi, cap, close, strict=True)
    b.reasons, b.flags, b.estimated = x.reasons, x.flags, x.estimated
    b.pnl_e4, b.return_ppm, b.factor = x.pnl_e4, x.return_ppm, x.factor
    b.effective_from, b.from_kind = x.effective_from, x.from_kind
    if not x.bridged_steps:
        b.max_drawdown_ppm = x.max_drawdown_ppm
    first, stop = bisect_left(s.days, lo), bisect_right(s.days, hi)
    if first < stop:
        b.from_day, b.to_day = s.days[first], s.days[stop - 1]
        # Every sample that ends in the bucket, whether or not the bucket as a whole has a return.
        b.days = sum(p.kind == "sample" for p in s.points[first:stop])
    i = s.index.get(close) if close is not None else None
    if i is not None:
        _set_close(b, s.points[i])
        if s.points[i].estimated and not b.estimated:
            b.estimated = True
            b.flags = _ordered([*b.flags, "price_estimated"])
    return b


def _period_range(period: Period, day: str) -> tuple[str, str]:
    """Calendar month or year around ``day``."""
    if period == "year":
        return day[:4] + "0101", day[:4] + "1231"
    return day[:6] + "01", f"{day[:6]}{monthrange(int(day[:4]), int(day[4:6]))[1]}"


def _periods(period: Period, day: str, last: str) -> Iterator[tuple[str, str, str]]:
    """(key, first day, last day) of every calendar month or year from the one around ``day`` up to ``last``."""
    start, end = _period_range(period, day)
    while start <= last:
        yield start[:6] if period == "month" else start[:4], start, end
        start, end = _period_range(period, shift_day(end, 1))


def _flows(s: Series, lo: str, hi: str) -> tuple[int, int]:
    """External money is booked on its own day, also when that day has no close."""
    i, j = bisect_left(s.axis, lo), bisect_right(s.axis, hi)
    return s.inflow_e4[j] - s.inflow_e4[i], s.outflow_e4[j] - s.outflow_e4[i]


def make_buckets(series: Series, period: Period, first: str | None, last: str) -> list[Bucket]:
    """Every bucket of ``[first, last]`` in ascending order; months and years are never cut at the edges."""
    s, out = series, []
    begin = s.start_day
    if begin is None:
        return []
    last = min(last, s.closed_date)
    day = max(first or "", begin)
    with localcontext(_CTX):
        if period == "day":
            lo, hi = bisect_left(s.axis, day), bisect_right(s.axis, last)
            out = [_day_bucket(s, i) for i in range(lo, hi)]
        else:
            found = (_long_bucket(s, *span) for span in _periods(period, day, last))
            out = [b for b in found if b is not None]
    for b in out:
        b.inflow_e4, b.outflow_e4 = _flows(s, b.start, b.end)
        if _drop_unsafe(b, _BUCKET_INTS):
            b.reasons = [*b.reasons, "overflow"]
    return out


def merge_buckets(parts: Sequence[Series], period: Period, first: str | None, last: str) -> list[Bucket]:
    """Amounts of series of different basis together, by the rules of one series over all their ledgers.

    Cash equity and credit limits have no common return, so every ratio stays null. ``parts`` share one calendar and
    one ``closed_date``.
    """
    parts = [s for s in parts if s.axis]
    if not parts:
        return []
    calendar, closed = parts[0].calendar, parts[0].closed_date
    last = min(last, closed)
    rebased = [s.axis[0] for s in parts if s.rebased]
    begin = max(rebased) if rebased else min(s.axis[0] for s in parts)
    unfunded_before = None if rebased else min(s.unfunded_before or begin for s in parts)
    axis = sorted({day for s in parts for day in s.axis if day >= begin})
    closes: dict[str, tuple[int, int]] = {}  # day -> (equity, cumulative pnl), where every part has a value
    for day in axis:
        begun = [s for s in parts if s.rebased or s.axis[0] <= day]  # the others are a proven zero on this day
        points = [s.points[i] for s in begun if (i := s.index.get(day)) is not None]
        if len(points) == len(begun):
            closes[day] = sum(p.equity_e4 for p in points), sum(p.cum_pnl_e4 for p in points)
    days = list(closes)
    if rebased and not days:
        return []
    # Money is booked from ``begin`` on, but a replacement base only starts at the first close common to all parts.
    start_day = days[0] if rebased else begin

    def changed(field_i: int, after: str, upto: str) -> bool:
        """Whether a running total of ``Tally`` moved in any part between two days."""
        for s in parts:
            i, j = bisect_right(s.days, after) - 1, bisect_right(s.days, upto) - 1
            if j >= 0 and s.points[j].tally[field_i] != (s.points[i].tally[field_i] if i >= 0 else 0):
                return True
        return False

    def estimated_on(day: str) -> bool:
        return any(s.points[i].estimated for s in parts if (i := s.index.get(day)) is not None)

    def amount_base(lo: str) -> str | None:
        """The close that an amount from ``lo`` on counts from; "" is the zero before all capital."""
        if unfunded_before is not None and lo <= unfunded_before:
            return ""
        return days[0] if rebased and days[0] >= lo else calendar.last_on_or_before(shift_day(lo, -1))

    def bucket(key: str, lo: str, hi: str) -> Bucket | None:
        close = calendar.last_on_or_before(min(hi, closed))
        if close is not None and close < lo:
            return None
        ended = _ended(parts[0], hi)
        b = Bucket(key, lo, hi, "bucket", partial=not ended or start_day >= lo, ended=ended, reasons=["mixed_basis"])
        inside = days[bisect_left(days, lo) : bisect_right(days, hi)]
        if inside:
            b.from_day, b.to_day = inside[0], inside[-1]
        if period == "day":
            b.kind = "point" if inside else "gap"
        flows = [_flows(s, max(lo, begin), hi) for s in parts]
        b.inflow_e4, b.outflow_e4 = sum(i for i, _ in flows), sum(o for _, o in flows)
        if close is None or close not in closes:
            b.reasons.append("calendar_unknown" if close is None else "gap")
            return b
        b.equity_e4, pnl = closes[close]
        b.estimated = estimated_on(close)
        base = amount_base(lo)
        if base is None or base == close or (base and base not in closes):
            b.reasons.append("calendar_unknown" if base is None else "rebased" if base == close else "gap")
            return b
        b.pnl_e4 = pnl - (closes[base][1] if base else 0)
        b.estimated = b.estimated or changed(_ESTIMATED, base, close) or estimated_on(base)
        if changed(_MISMATCHED, base, close):
            b.flags.append("flow_pairing_mismatch")
        return b

    if period == "day":
        spans: Iterable[tuple[str, str, str]] = ((d, d, d) for d in axis if max(first or "", start_day) <= d <= last)
    else:
        spans = _periods(period, max(first or "", start_day), last)
    out = [b for span in spans if (b := bucket(*span)) is not None]
    for b in out:
        if b.estimated:
            b.flags = _ordered([*b.flags, "price_estimated"])
        if _drop_unsafe(b, _BUCKET_INTS):
            b.reasons.append("overflow")
    return out


@dataclass(frozen=True, slots=True)
class SegmentBreak:
    """NAV restarts at 1. ``before``: right before ``day``, whose return counts; otherwise ``day`` is only a base."""

    day: str
    reason: str
    before: bool
    kind: str = "segment"


@dataclass(frozen=True, slots=True)
class GapBridge:
    """A step across missing sessions: NAV goes on, drawdown restarts."""

    day: str
    reason: str
    from_day: str
    missing_days: int
    span_pnl_e4: int | None
    span_return_ppm: int | None
    kind: str = "bridge"


def list_breaks(series: Series, first: str | None, last: str) -> list[SegmentBreak | GapBridge]:
    s = series
    out: list[SegmentBreak | GapBridge] = []
    with localcontext(_CTX):
        for i in range(bisect_left(s.days, first or ""), bisect_right(s.days, last)):
            p, seg = s.points[i], s.segments[s.segment_at[i]]
            if p.kind == "break":
                out.append(SegmentBreak(p.day, p.reason or "gap", False))
            elif seg.kind == "refunded" and seg.first == i:
                out.append(SegmentBreak(p.day, "wiped_out", True))
            elif p.kind == "bridged" and p.r is not None:
                before = s.points[i - 1]
                pnl = safe_js_int(p.cum_pnl_e4 - before.cum_pnl_e4)
                out.append(
                    GapBridge(p.day, p.reason or "gap", before.day, p.missing, pnl, safe_js_int(_millionths(p.r)))
                )
    return out


def normalize_range(period: Period, first: str | None, last: str, closed_date: str) -> tuple[str | None, str]:
    """Widen to whole months or years, then cap at ``closed_date``. ``first`` None means no lower bound."""
    last = min(last, closed_date)
    if period != "day":
        first = _period_range(period, first)[0] if first is not None else None
        last = min(_period_range(period, last)[1], closed_date)
    return first, last


def nav_base(series: Series, b: Bucket) -> Segment | None:
    """The segment whose base the NAV of ``b`` counts from. A bucket without a point still belongs to the one before."""
    s = series
    if not s.points:
        return None
    i = bisect_left(s.days, b.start)
    if i == len(s.days) or s.days[i] > b.end:
        i = max(i - 1, 0)
    return s.segments[s.segment_at[i]]


def page_buckets(buckets: Sequence[Bucket], page_to: str | None, limit: int) -> tuple[list[Bucket], str | None]:
    """The latest ``limit`` buckets starting on or before ``page_to``, and the cursor of the page before them."""
    upto = [b for b in buckets if page_to is None or b.start <= page_to]
    page = upto[-limit:]
    return page, shift_day(page[0].start, -1) if len(upto) > limit else None


# ---------------------------------------------------------------------------------------------------- now


@dataclass(frozen=True, slots=True)
class LedgerNow:
    """Current valuation of one ledger. All ledgers of a request share one clock reading and one set of prices."""

    as_of_day: str | None
    equity_e4: int | None  # None: cannot be valued, see ``reason``
    cum_pnl_e4: int = 0
    mv_e4: int = 0
    estimated: bool = False
    suspected_ex_rights: bool = False
    reason: str | None = None
    legs: Sequence[Leg] = ()  # priced for now; only those dated after the last closing point are used


@dataclass(slots=True)
class Live:
    day: str
    kind: StepKind
    reason: str | None
    pnl_e4: int | None
    return_ppm: int | None
    nav_e6: int | None
    drawdown_ppm: int | None
    position_ratio_ppm: int | None
    estimated: bool
    nav_estimated: bool
    drawdown_estimated: bool


@dataclass(slots=True)
class Rates:
    """To-date figures, the live step and one closing window. ``since_limited`` covers the to-date figures only: the
    window carries its own ``start_anchored`` and ``effective_from``."""

    window: Window
    as_of_day: str | None
    live_state: LiveState
    live_reason: str | None
    flags: list[str] = field(default_factory=list)
    nulls: dict[str, str] = field(default_factory=dict)
    estimated: list[str] = field(default_factory=list)
    since_limited: list[str] = field(default_factory=list)
    since: dict[str, str] = field(default_factory=dict)
    last_close_day: str | None = None
    anchor_kind: SegmentKind | None = None
    effective_from: str | None = None
    last_funded_day: str | None = None
    return_today_ppm: int | None = None
    return_month_ppm: int | None = None
    return_year_ppm: int | None = None
    return_total_ppm: int | None = None
    nav_e6: int | None = None
    nav_estimated: bool = False
    net_capital_e4: int | None = None
    position_ratio_ppm: int | None = None
    live: Live | None = None
    defects: list[str] = field(default_factory=list)  # input of ``rate_status``, not part of the response


def _live_state(s: Series, now: Sequence[LedgerNow]) -> tuple[str | None, LiveState, str | None]:
    """(as_of_day, state, reason). A live step needs a running session and a proven previous close."""
    as_of_days = {x.as_of_day for x in now}
    if len(as_of_days) != 1:
        return None, "unavailable", "mixed_as_of_day"
    (as_of,) = as_of_days
    if as_of is None:
        return None, "unavailable", "calendar_unknown"
    if s.days:
        if s.days[-1] == as_of:
            return as_of, "closed", None
        if as_of <= s.closed_date:
            return as_of, "unavailable", "gap"  # the session is over but its close is missing: never valued as live
        previous = s.calendar.prev(as_of)
        if previous != s.days[-1]:
            return as_of, "unavailable", "calendar_unknown" if previous is None else "gap"
    else:
        if not s.no_history:
            return as_of, "unavailable", "no_common_point"
        not_yet = any(state == "fresh" and (first or "") > as_of for state, first in s.state_of.values())
        if as_of <= s.closed_date or not_yet:
            return as_of, "closed", None  # that close is a proven zero; the money takes effect in a later session
    for x in now:
        if x.equity_e4 is None:
            return as_of, "unavailable", x.reason or "no_price"
    return as_of, "live", None


def _live_view(s: Series, as_of: str, now: Sequence[LedgerNow], pairing: Pairing) -> _View:
    last = s.points[-1] if s.points else None
    legs = [
        leg
        for x in now
        for leg in x.legs
        if (last is None or leg.day > last.day) and not pairing.is_internal(leg, s.keys)
    ]
    step = _Step(
        as_of,
        sum(x.equity_e4 or 0 for x in now),
        sum(x.cum_pnl_e4 for x in now),
        sum(x.mv_e4 for x in now),
        any(x.estimated or x.suspected_ex_rights for x in now),
        inflow_e4=sum(max(0, leg.amount_e4) for leg in legs),
        outflow_e4=sum(max(0, -leg.amount_e4) for leg in legs),
        flow_estimated=any(leg.estimated for leg in legs),
        mismatched=any((leg.jid, leg.symbol) in pairing.mismatched for leg in legs),
    )
    point, segment = _advance(last, s.segments[-1] if s.segments else None, len(s.points), step)
    return _View(s, point, segment)


def _position_ratio(s: Series, p: Point) -> int | None:
    if s.basis != "cash" or p.equity_e4 <= 0:
        return None
    return _millionths(Decimal(p.mv_e4) / Decimal(p.equity_e4))


def _describe_live(s: Series, v: _View, p: Point) -> Live:
    broken = p.kind == "break"
    return Live(
        day=p.day,
        kind=p.kind,
        reason=p.reason,
        pnl_e4=p.cum_pnl_e4 - (s.points[-1].cum_pnl_e4 if s.points else 0),
        return_ppm=_millionths(p.r) if p.r is not None else None,
        nav_e6=None if broken else _millionths(p.nav),
        drawdown_ppm=_millionths(p.drawdown) if p.drawdown is not None else None,
        position_ratio_ppm=_position_ratio(s, p),
        estimated=p.step_estimated,
        nav_estimated=p.nav_estimated and not broken,
        drawdown_estimated=p.drawdown_estimated and p.drawdown is not None,
    )


def make_rates(series: Series, now: Sequence[LedgerNow], window: Window, *, pairing: Pairing | None = None) -> Rates:
    """Everything the strategy list shows for one series.

    ``now`` has one entry per ledger of the series; ``window`` comes from ``measure_window``. ``pairing`` must cover
    the legs in ``now``. Nothing here scans the history, so it can run on every poll.
    """
    s = series
    as_of, state, why = _live_state(s, now)
    out = Rates(window, as_of, state, why)
    flags: set[str] = set()
    with localcontext(_CTX):
        v = _View(s)
        if state == "live" and as_of is not None:
            v = _live_view(s, as_of, now, pairing or Pairing())
        if v.live is not None:
            out.live = _describe_live(s, v, v.live)
            if any(x.suspected_ex_rights for x in now):
                flags.add("suspected_ex_rights")
        if s.points:
            close = s.points[-1]
            out.last_close_day = close.day
            out.net_capital_e4 = close.equity_e4 - close.cum_pnl_e4
            out.position_ratio_ppm = _position_ratio(s, close)
        if s.points or (v.live is not None and v.live.kind != "idle"):
            segment = v.segment(v.n - 1)
            out.anchor_kind, out.effective_from = segment.kind, segment.first_day
            end = v.point(v.n - 1)
            if state != "unavailable" and not (v.live is not None and end.kind == "break"):
                out.nav_e6, out.nav_estimated = _millionths(end.nav), end.nav_estimated
        out.last_funded_day = v.point(v.n - 1).funded_day if v.n else None

        for name in ("today", "month", "year", "total"):
            if why is not None or as_of is None:
                out.nulls[name] = why or "calendar_unknown"
                continue
            if v.n == 0:
                out.nulls[name] = "no_capital"
                continue
            start = {"today": as_of, "month": as_of[:6] + "01", "year": as_of[:4] + "0101", "total": None}[name]
            x = _measure(v, start, as_of, as_of, as_of, strict=name == "today", scan=False)
            if x.return_ppm is None:
                out.nulls[name] = x.null_reason or "gap"
                continue
            flags.update(x.flags)
            setattr(out, f"return_{name}_ppm", x.return_ppm)
            if x.estimated:
                out.estimated.append(name)
            if not x.start_anchored:
                out.since_limited.append(name)
                out.since[name] = x.effective_from or ""
                out.defects += x.reasons
    if window.return_ppm is None:
        out.nulls["window"] = window.null_reason or "gap"
    elif window.estimated:
        out.estimated.append("window")
    if s.basis == "credit_limit":
        flags.add("credit_limit_basis")
    if s.rebased:
        flags.add("rebased_capital")
    out.flags = _ordered(flags)
    lost = _drop_unsafe(out, ("nav_e6", "net_capital_e4", "position_ratio_ppm"))
    if out.live is not None:
        lost += _drop_unsafe(
            out.live, ("pnl_e4", "return_ppm", "nav_e6", "drawdown_ppm", "position_ratio_ppm")
        )
    if lost:
        out.defects.append("overflow")
    return out


def rate_status(rates: Rates, *, members_excluded: bool = False) -> tuple[str, list[str]]:
    """Status and defect reasons of a scope that has a series. Scopes without one are judged by the caller."""
    window = rates.window
    defects = [r for r in rates.nulls.values() if r not in BENIGN_REASONS]
    incomplete = window.return_ppm is not None and not window.complete
    reasons = {*defects, *rates.defects, *(r for r in window.reasons if r not in BENIGN_REASONS)}
    if members_excluded:
        reasons.add("members_excluded")
    if all(name in rates.nulls for name in CORE_METRICS):
        status = "unavailable" if defects else "no_capital"
    elif defects or rates.since_limited or incomplete or members_excluded:
        status = "partial"
    else:
        status = "estimated" if rates.estimated else "ok"
    return status, sorted(reasons)
