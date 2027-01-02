"""Strategy PnL arithmetic (pure functions, integer e4 only).

For one ``(account, strategy)`` ledger, over the journal rows up to a point:

    equity E = cash + sum(qty * price)
    flows  F = sum over TRANSFER / ADJUST rows of cash_delta + qty_delta * market price at that moment
    pnl    C = E - F

STOCK and CREDIT use the same formula. A CREDIT ``cash_e4`` is a buying budget: a margin buy already takes the
principal out of it, so subtracting ``fin_debt_e4`` as well would count the debt twice.

Rows belong to the day in their ``trading_day`` column (a fill: the day of its order), never to a journal id range:
a fill that arrives after the next day has begun still counts for its own day.
"""

from __future__ import annotations

import datetime
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field

EXTERNAL_KINDS: frozenset[str] = frozenset({"TRANSFER", "ADJUST"})
_MAX_DAY_GAP = 40  # longest stretch of calendar days searched for the neighbouring trading day


def shift_day(day: str, delta: int) -> str:
    d = datetime.date(int(day[:4]), int(day[4:6]), int(day[6:8])) + datetime.timedelta(days=delta)
    return d.strftime("%Y%m%d")


class TradingDays:
    """Which dates are trading days, answering ``None`` when that is not known.

    ``override`` is the gateway calendar: configured days, weekends and what the broker confirmed around today. A
    fetched range adds the past, where a weekday the broker left out is a holiday.
    """

    def __init__(self, override: Callable[[str], bool | None]) -> None:
        self._override = override
        self._open: set[str] = set()
        self._lo: str | None = None
        self._hi: str | None = None
        self._ranges: dict[tuple[str, str], list[str]] = {}
        self.version = 0

    def add_known_open(self, days: Iterable[str]) -> None:
        new = set(days) - self._open
        if new:
            self._open |= new
            self.version += 1

    def add_fetched(self, days: Iterable[str]) -> None:
        """Merge one contiguous broker answer; nothing is concluded beyond its first and last day."""
        got = sorted(set(days))
        if not got:
            return
        if self._lo is None or self._hi is None or got[0] > self._hi or got[-1] < self._lo:
            self._lo, self._hi = got[0], got[-1]
        else:
            self._lo, self._hi = min(self._lo, got[0]), max(self._hi, got[-1])
        self._open |= set(got)
        self.version += 1

    def is_trading(self, day: str) -> bool | None:
        known = self._override(day)
        if known is not None:
            return known
        if day in self._open:
            return True
        if self._lo is not None and self._hi is not None and self._lo <= day <= self._hi:
            return False
        return None

    def last_on_or_before(self, day: str) -> str | None:
        """The exact trading day, or None as soon as an unknown date is in the way."""
        for _ in range(_MAX_DAY_GAP):
            known = self.is_trading(day)
            if known is None:
                return None
            if known:
                return day
            day = shift_day(day, -1)
        return None

    def prev(self, day: str) -> str | None:
        return self.last_on_or_before(shift_day(day, -1))

    def between(self, first: str, last: str) -> tuple[list[str], bool]:
        """Known trading days in ``[first, last]`` and whether every date in the range is known."""
        cached = self._ranges.get((first, last))
        if cached is not None:
            return cached, True
        out: list[str] = []
        complete = True
        day = first
        while day <= last:
            known = self.is_trading(day)
            if known:
                out.append(day)
            elif known is None:
                complete = False
            day = shift_day(day, 1)
        if complete:
            if len(self._ranges) >= 256:
                self._ranges.clear()
            self._ranges[(first, last)] = out
        return out, complete


@dataclass(frozen=True, slots=True)
class JournalRow:
    jid: int
    account_id: str
    sid: str
    trading_day: str
    kind: str
    symbol: str | None
    qty_delta: int
    cash_delta_e4: int
    request_id: str | None
    ts_us: int


@dataclass(frozen=True, slots=True)
class PosFlow:
    """Shares moved in or out from outside the strategy; needs the market price of that moment."""

    jid: int
    trading_day: str
    symbol: str
    qty: int
    request_id: str | None
    ts_us: int


@dataclass(slots=True)
class DayActivity:
    cash_e4: int = 0
    cash_in_e4: int = 0
    cash_out_e4: int = 0
    qty: dict[str, int] = field(default_factory=dict)
    flows: list[PosFlow] = field(default_factory=list)
    corp_action_symbols: set[str] = field(default_factory=set)
    max_jid: int = 0


@dataclass(slots=True)
class Holdings:
    cash_e4: int = 0
    qty: dict[str, int] = field(default_factory=dict)

    def apply(self, act: DayActivity) -> None:
        self.cash_e4 += act.cash_e4
        for sym, dq in act.qty.items():
            total = self.qty.get(sym, 0) + dq
            if total:
                self.qty[sym] = total
            else:
                self.qty.pop(sym, None)


class OwnerBook:
    """Journal of one ``(account, strategy)`` summed per trading day."""

    def __init__(self) -> None:
        self.days: dict[str, DayActivity] = {}
        self.now = Holdings()
        self.external: list[JournalRow] = []  # every TRANSFER / ADJUST row that moves something, in arrival order
        self._at: dict[str, tuple[Holdings, int]] = {}  # day -> what every row up to it adds up to

    def add(self, r: JournalRow) -> PosFlow | None:
        """Add one row; returns the position flow it carries, if any."""
        if self._at:
            self._at = {d: v for d, v in self._at.items() if d < r.trading_day}
        act = self.days.setdefault(r.trading_day, DayActivity())
        one = DayActivity(cash_e4=r.cash_delta_e4)
        act.cash_e4 += r.cash_delta_e4
        act.max_jid = max(act.max_jid, r.jid)
        if r.symbol is not None and r.qty_delta != 0:
            act.qty[r.symbol] = act.qty.get(r.symbol, 0) + r.qty_delta
            one.qty[r.symbol] = r.qty_delta
        self.now.apply(one)
        if r.kind == "CORP_ACTION" and r.symbol is not None:
            act.corp_action_symbols.add(r.symbol)
        if r.kind not in EXTERNAL_KINDS:
            return None
        if r.cash_delta_e4 or r.qty_delta:
            self.external.append(r)
        act.cash_in_e4 += max(0, r.cash_delta_e4)
        act.cash_out_e4 += max(0, -r.cash_delta_e4)
        if r.symbol is None or r.qty_delta == 0:
            return None
        flow = PosFlow(r.jid, r.trading_day, r.symbol, r.qty_delta, r.request_id, r.ts_us)
        act.flows.append(flow)
        return flow

    @property
    def first_day(self) -> str | None:
        return min(self.days, default=None)

    def _upto(self, day: str) -> tuple[Holdings, int]:
        got = self._at.get(day)
        if got is None:
            h, jid = Holdings(), 0
            for d, act in self.days.items():
                if d <= day:
                    h.apply(act)
                    jid = max(jid, act.max_jid)
            if len(self._at) >= 16:
                self._at.clear()
            got = self._at[day] = (h, jid)
        return got

    def jid_upto(self, day: str) -> int:
        return self._upto(day)[1]

    def at(self, day: str) -> Holdings:
        """Holdings after every row dated ``day`` or earlier. Shared: do not modify."""
        return self._upto(day)[0]


@dataclass(frozen=True, slots=True)
class Price:
    price_e4: int
    estimated: bool = False


@dataclass(slots=True)
class Valuation:
    value_e4: int = 0
    estimated: bool = False
    missing: set[str] = field(default_factory=set)

    @property
    def ok(self) -> bool:
        return not self.missing


def market_value(qty: dict[str, int], price: Callable[[str], Price | None]) -> Valuation:
    """Value every holding; a symbol without a price is listed in ``missing`` and the sum must not be used."""
    out = Valuation()
    for sym, q in qty.items():
        p = price(sym)
        if p is None:
            out.missing.add(sym)
            continue
        out.value_e4 += q * p.price_e4
        out.estimated = out.estimated or p.estimated
    return out


@dataclass(slots=True)
class FlowTotals:
    inflow_e4: int = 0
    outflow_e4: int = 0
    estimated: bool = False
    unpriced: list[PosFlow] = field(default_factory=list)

    @property
    def net_e4(self) -> int:
        return self.inflow_e4 - self.outflow_e4

    def add(self, act: DayActivity, price: Callable[[PosFlow], Price | None]) -> None:
        self.inflow_e4 += act.cash_in_e4
        self.outflow_e4 += act.cash_out_e4
        for f in act.flows:
            p = price(f)
            if p is None:
                self.unpriced.append(f)
                continue
            mv = f.qty * p.price_e4
            self.inflow_e4 += max(0, mv)
            self.outflow_e4 += max(0, -mv)
            self.estimated = self.estimated or p.estimated


def flows_after(book: OwnerBook, day: str, price: Callable[[PosFlow], Price | None]) -> FlowTotals:
    """External flows dated later than ``day`` (all of them for ``""``)."""
    out = FlowTotals()
    for d, act in book.days.items():
        if d > day:
            out.add(act, price)
    return out


@dataclass(frozen=True, slots=True)
class DailyRow:
    trading_day: str
    equity_e4: int
    cash_e4: int
    mv_e4: int
    cum_flow_e4: int
    cum_pnl_e4: int
    inflow_e4: int
    outflow_e4: int
    jid_upto: int
    estimated: bool


@dataclass(slots=True)
class Curve:
    """End-of-day rows of one ledger up to the last closed trading day."""

    rows: dict[str, DailyRow] = field(default_factory=dict)
    # Set when earlier inflows can never be priced: PnL counts from the close of this day, whose row is 0.
    rebased_day: str | None = None
    flows_estimated: bool = False
    missing_closes: set[tuple[str, str]] = field(default_factory=set)
    unpriced_flows: list[PosFlow] = field(default_factory=list)

    @property
    def last(self) -> DailyRow | None:
        return self.rows[max(self.rows)] if self.rows else None


def build_curve(
    book: OwnerBook,
    trading_days: Sequence[str],
    *,
    close: Callable[[str, str], Price | None],
    flow_price: Callable[[PosFlow], Price | None],
    given_up: Callable[[PosFlow], bool],
) -> Curve:
    """Recompute every end-of-day row from the journal, so late rows and late prices land on their own day.

    ``trading_days`` ascends. Rows dated on a non-trading day belong to the next trading day. A day whose holdings
    cannot all be priced gets no row. ``given_up`` tells that the price of a flow was looked for and does not exist.
    """
    curve = Curve()
    activity = sorted(book.days)
    pos = 0
    held = Holdings()
    cum_flow = 0
    jid_upto = 0
    unpriced: list[PosFlow] = []
    for day in trading_days:
        today = FlowTotals()
        while pos < len(activity) and activity[pos] <= day:
            act = book.days[activity[pos]]
            held.apply(act)
            today.add(act, flow_price)
            jid_upto = max(jid_upto, act.max_jid)
            pos += 1
        cum_flow += today.net_e4
        unpriced += today.unpriced
        curve.flows_estimated = curve.flows_estimated or today.estimated

        def close_of(sym: str, day: str = day) -> Price | None:
            return close(day, sym)

        mv = market_value(held.qty, close_of)
        if not mv.ok:
            curve.missing_closes |= {(day, s) for s in mv.missing}
            continue
        equity = held.cash_e4 + mv.value_e4
        estimated = mv.estimated or today.estimated
        if unpriced:
            if not all(given_up(f) for f in unpriced):
                continue
            unpriced = []
            cum_flow = equity
            estimated = True
            curve.rebased_day = day
            curve.rows.clear()
        curve.rows[day] = DailyRow(
            trading_day=day,
            equity_e4=equity,
            cash_e4=held.cash_e4,
            mv_e4=mv.value_e4,
            cum_flow_e4=cum_flow,
            cum_pnl_e4=equity - cum_flow,
            inflow_e4=today.inflow_e4,
            outflow_e4=today.outflow_e4,
            jid_upto=jid_upto,
            estimated=estimated,
        )
    curve.unpriced_flows = unpriced
    return curve
