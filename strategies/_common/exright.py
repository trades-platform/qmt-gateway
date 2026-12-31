"""Ex-right handling: evidence and price ratios, plus a per-symbol tracker of what is still outstanding.

A price ratio below 1 (dividend, bonus, split, rights) only rescales the strategy's own prices; shares that are due
but not yet in the ledger must count towards buy limits. A ratio above 1 is a share merge: nothing may trade until
the ledger equals the holding the operator confirmed. Ratios come from closes and previous closes only; the data
source's own ex-right factors are never used.
"""

from __future__ import annotations

import datetime
from bisect import bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction
from itertools import accumulate
from typing import Any, Literal

import msgspec

from qgw_strategy.api import (
    AccountSnapshot,
    Bar,
    BrokerAdapter,
    CorporateActionView,
    InstrumentView,
    QueryFailed,
    QuoteView,
    StateStore,
)
from strategies._common.ticks import exact, to_yuan

Kind = Literal["none", "drop", "merge", "conflict"]
Trading = Literal["open", "no_buy", "wait"]

STATE_KEY = "exright"
STATE_VERSION = 1
SPARE_BARS = 10  # room for today's unfinished bar; every trading day to check still needs a bar of its own
CALENDAR_LOOKBACK_DAYS = 30  # longer than any holiday, so the previous trading day is always inside
KEEP_DONE = 50

_EXCHANGE_TZ = datetime.timezone(datetime.timedelta(hours=8))


class EvidenceMissing(Exception):
    """The data needed for today's check is absent or contradictory; wait and retry."""


# ------------------------------------------------------------------ evidence and ratios


def exchange_day(ts_us: int) -> str:
    return datetime.datetime.fromtimestamp(ts_us // 1_000_000, tz=_EXCHANGE_TZ).strftime("%Y%m%d")


def confirmed_pre_close(quote: QuoteView | None, instrument: InstrumentView, trading_day: str) -> float:
    """Today's previous close, once a quote stamped today by the exchange and the instrument agree on it.

    The instrument alone may still carry yesterday's value before the open, which would make yesterday's gain look
    like a dividend.
    """
    if quote is None or quote.exch_ts_us is None:
        raise EvidenceMissing("no quote with an exchange time yet")
    if exchange_day(quote.exch_ts_us) != trading_day:
        raise EvidenceMissing(f"latest quote is from {exchange_day(quote.exch_ts_us)}, not {trading_day}")
    if not quote.pre_close or not instrument.pre_close:
        raise EvidenceMissing("previous close is missing")
    if quote.pre_close != instrument.pre_close:
        raise EvidenceMissing(
            f"previous close differs: quote {quote.pre_close}, instrument {instrument.pre_close}"
        )
    return quote.pre_close


def limit_up_ratio(instrument: InstrumentView) -> Fraction | None:
    if not instrument.up_limit or not instrument.pre_close:
        return None
    return exact(instrument.up_limit) / exact(instrument.pre_close) - 1


def classify(prev_close: float, pre_close: float, tick: float, limit_up: Fraction | None) -> Kind:
    """What the step from yesterday's raw close to today's previous close means."""
    prev, pre = exact(prev_close), exact(pre_close)
    if abs(pre - prev) <= exact(tick):
        return "none"
    if pre < prev:
        return "drop"
    return "merge" if limit_up is not None and pre / prev - 1 > limit_up else "conflict"


def theoretical_price(prev_close: float, action: CorporateActionView) -> Fraction:
    shares = 1 + exact(action.bonus_ratio) + exact(action.transfer_ratio) + exact(action.allot_ratio)
    paid_in = exact(action.allot_price) * exact(action.allot_ratio)
    return (exact(prev_close) - exact(action.cash_per_share) + paid_in) / shares


def new_shares_ratio(action: CorporateActionView) -> Fraction:
    """Shares credited per share held; rights are left out because they must be subscribed."""
    return exact(action.bonus_ratio) + exact(action.transfer_ratio)


def entitled_shares(record_qty: int, action: CorporateActionView) -> int:
    return int(record_qty * new_shares_ratio(action) // 1)


def days_to_check(dates: Sequence[str], last_checked: str, today: str) -> list[str]:
    """Trading days from the last checked one through the previous one; only the latter on a first check.

    The calendar must already contain ``today``. A calendar that lags would name an older day as the previous one,
    and ordinary price moves since then would pass for an ex-right event.
    """
    days = sorted(set(dates))
    if today not in days:
        raise EvidenceMissing(f"trading calendar does not include {today} yet")
    past = days[: days.index(today)]
    if not past:
        raise EvidenceMissing(f"no trading day before {today}")
    if not last_checked:
        return past[-1:]
    start = bisect_right(past, last_checked) - 1
    if start < 0:
        raise EvidenceMissing(f"trading calendar does not reach back to {last_checked}")
    return past[start:]


def bars_needed(days: Sequence[str]) -> int:
    return len(days) + SPARE_BARS


def closes_by_day(bars: Sequence[Bar]) -> dict[str, float]:
    return {exchange_day(b.ts_us): b.close for b in bars if b.ts_us > 0 and b.close > 0}


def require_calendar_covers(days: Sequence[str], raw: Mapping[str, float], today: str) -> None:
    """Refuse a calendar that lacks a day the symbol traded on, which would merge two days' moves into one step."""
    extra = sorted(d for d in raw if days[0] < d < today and d not in days)
    if extra:
        raise EvidenceMissing(f"trading calendar lacks {extra[0]}, which has a daily bar")


def require_within_limit(
    steps: Sequence[tuple[str, float, float]], raw: Mapping[str, float], tick: float, limit: Fraction | None
) -> None:
    """Refuse a close beyond the daily limit from its own previous close: the adjusted series missed an event."""
    for day, _before, pre_close in steps:
        if limit is None:
            raise EvidenceMissing("limit price is missing, so past daily moves cannot be verified")
        if abs(exact(raw[day]) - exact(pre_close)) > exact(pre_close) * limit + exact(tick):
            raise EvidenceMissing(
                f"close {raw[day]} on {day} is beyond the daily limit from {pre_close}: adjusted prices miss an event"
            )


def split_by_day(
    days: Sequence[str], raw: Mapping[str, float], adjusted: Mapping[str, float], tick: float
) -> list[tuple[str, float, float]]:
    """``(day, raw close before it, previous close it opened with)`` for every day after the first.

    Adjusted over raw close is the product of all later ratios, so two neighbours differ by exactly that day's
    ratio, whether or not the source already adjusted for today. Real previous closes are whole ticks; rounding to
    one removes the noise of the adjusted prices.
    """
    out: list[tuple[str, float, float]] = []
    for before, day in zip(days, days[1:], strict=False):
        try:
            implied = exact(adjusted[before]) * exact(raw[day]) / exact(adjusted[day])
        except KeyError as exc:
            raise EvidenceMissing(f"no daily bar for {exc.args[0]}") from None
        ticks = int(implied / exact(tick) + Fraction(1, 2))
        if before not in raw or ticks <= 0:
            raise EvidenceMissing(f"no usable daily bar for {before}")
        out.append((day, raw[before], to_yuan(ticks, tick)))
    return out


# ------------------------------------------------------------------ tracker


class _Event(msgspec.Struct, kw_only=True):
    day: str
    merge: bool
    prev_close: float
    pre_close: float
    book_qty: int  # own holding record when the event was found
    unabsorbed: int = 0  # ledger minus ``book_qty`` at that moment
    # ``deltas[first:last]`` were seen between the previous check and this event. The ledger books an event's shares
    # on its ex-day at the earliest, so only those seen from then on may date from after the record date.
    first: int = 0
    last: int = 0
    new_shares: tuple[int, int] | None = None  # drop: ratio of shares credited per share, None while undetermined
    settled: int | None = None  # drop: shares that arrived, None while still due
    used: list[int] = []  # the ``deltas`` they arrived in
    looked_up: str = ""
    applied: bool = False

    @property
    def ratio(self) -> Fraction:
        return exact(self.pre_close) / exact(self.prev_close)


class _Symbol(msgspec.Struct, kw_only=True):
    checked_day: str = ""
    events: list[_Event] = []
    done: list[str] = []
    deltas: list[tuple[str, int]] = []  # holding changes without a fill, in order: (trading day seen, shares)
    seen: int = 0  # how many of ``deltas`` were already there at the last completed check


class _Document(msgspec.Struct, kw_only=True):
    v: int = STATE_VERSION
    symbols: dict[str, _Symbol] = {}


@dataclass(frozen=True, slots=True)
class MergeAck:
    """Operator's confirmation of a merge: its ex-day and this strategy's resulting holding (0 is valid)."""

    day: str
    qty: int | None


@dataclass(frozen=True, slots=True)
class _Stake:
    """One event under one assumption about which holding changes came before its record date."""

    cut: int  # deltas from here on came after the record date
    record: int
    due: int | None


@dataclass(frozen=True, slots=True)
class ExRightStatus:
    ratio: Fraction | None  # multiply own prices by this, then call ``mark_applied``
    pending_shares: int | None  # due but not in the ledger yet; None while undetermined
    trading: Trading
    reason: str = ""


class ExRightTracker:
    """Tracks ex-right events per symbol. Knows prices and shares, not what the strategy does with them.

    It writes its own state key through ``StateStore.set`` but never saves. The caller applies ``status.ratio`` to
    its own state, calls ``mark_applied`` and saves once, so a restart can neither lose nor repeat a ratio.
    """

    def __init__(self, state: StateStore) -> None:
        self._state = state
        raw = state.get(STATE_KEY)
        if raw is not None and (not isinstance(raw, dict) or raw.get("v") != STATE_VERSION):
            raise ValueError(f"unsupported {STATE_KEY!r} state version")
        self._doc = msgspec.convert(raw, _Document) if raw is not None else _Document()
        self._blocked: dict[str, str] = {}
        # Kept out of the saved state: a merge goes from waiting to done in the caller's single save.
        self._levelled: dict[str, dict[str, int]] = {}  # symbol -> merge day -> confirmed holding

    async def check(
        self,
        broker: BrokerAdapter,
        symbol: str,
        *,
        quote: QuoteView | None,
        tick: float,
        snapshot: AccountSnapshot,
        book_qty: int,
        ack: MergeAck | None = None,
    ) -> ExRightStatus:
        """Bring ``symbol`` up to date. Call before trading each day and again while anything is outstanding.

        ``book_qty`` is the strategy's own holding record: its fills plus every change already passed to
        ``absorb``. Pass known changes to ``absorb`` first; what the ledger shows beyond them is treated as of
        unknown date. Missing data never raises; it shows up as ``trading="wait"``. The caller paces retries.
        """
        st = self._doc.symbols.setdefault(symbol, _Symbol())
        today = broker.trading_day()
        if st.checked_day != today:
            try:
                unabsorbed = _held(snapshot, symbol)[0] - book_qty
                events = await self._find_events(broker, symbol, st, today, quote, tick, book_qty, unabsorbed, ack)
            except (EvidenceMissing, QueryFailed) as exc:
                self._blocked[symbol] = str(exc)
            else:
                st.events.extend(events)
                st.checked_day = today
                st.seen = len(st.deltas)
                self._blocked.pop(symbol, None)
        await self._look_up_shares(broker, symbol, st, today, tick)
        self._match_credits(st)
        self._level(symbol, st, snapshot, ack)
        self._tidy(st)
        self._store()
        return self.status(symbol, today)

    def absorb(self, symbol: str, delta: int, trading_day: str) -> bool:
        """Report a holding change that no fill explains; True if it settled shares that were due.

        Save together with the caller's own holding record, which must include ``delta`` from now on.
        """
        st = self._doc.symbols.setdefault(symbol, _Symbol())
        st.deltas.append((trading_day, delta))
        settled = self._match_credits(st)
        self._tidy(st)
        self._store()
        return settled

    def status(self, symbol: str, trading_day: str) -> ExRightStatus:
        st = self._doc.symbols.get(symbol) or _Symbol()
        offered = self._offered(symbol, st)
        ratio = _product(offered) if offered else None
        pending = self._pending(st)
        waiting = self._open_merge(symbol, st)
        if st.checked_day != trading_day:
            reason = self._blocked.get(symbol, "today's ex-right check has not run")
            return ExRightStatus(ratio, pending, "wait", reason)
        if waiting is not None:
            return ExRightStatus(
                ratio,
                pending,
                "wait",
                f"share merge on {waiting.day}: first adjust the ledger, then set merge_ack_day={waiting.day} and "
                "merge_ack_qty to this strategy's own resulting shares",
            )
        if ratio is not None:
            return ExRightStatus(ratio, pending, "wait", "price ratio not applied yet")
        if pending is None:
            return ExRightStatus(None, None, "no_buy", "shares due are undetermined: no matching corporate action")
        return ExRightStatus(None, pending, "open")

    def mark_applied(self, symbol: str, ratio: Fraction) -> None:
        """Record that the caller scaled its prices by ``ratio``. Save both in the same ``StateStore.save``."""
        st = self._doc.symbols.get(symbol) or _Symbol()
        offered = self._offered(symbol, st)
        if not offered or _product(offered) != ratio:
            raise ValueError(f"{ratio} is not the outstanding price ratio of {symbol}")
        for e in offered:
            e.applied = True
            st.done.append(e.day)
        del st.done[:-KEEP_DONE]
        merges = [e for e in offered if e.merge]
        if merges:
            # The confirmed holding is the new starting point: nothing before the merge is owed any more.
            held = self._levelled[symbol][merges[-1].day]
            st.events = [e for e in st.events if e.day > merges[-1].day]
            st.deltas, st.seen = [], 0
            for e in st.events:
                e.book_qty, e.unabsorbed, e.first, e.last = held, 0, 0, 0
        self._match_credits(st)
        self._tidy(st)
        self._store()

    # ---- internals

    async def _find_events(
        self,
        broker: BrokerAdapter,
        symbol: str,
        st: _Symbol,
        today: str,
        quote: QuoteView | None,
        tick: float,
        book_qty: int,
        unabsorbed: int,
        ack: MergeAck | None,
    ) -> list[_Event]:
        instrument = await broker.instrument(symbol, fresh=True)
        pre_close = confirmed_pre_close(quote, instrument, today)
        since = datetime.datetime.strptime(st.checked_day or today, "%Y%m%d")
        since -= datetime.timedelta(days=CALENDAR_LOOKBACK_DAYS)
        days = days_to_check(await broker.trading_dates(since.strftime("%Y%m%d"), today), st.checked_day, today)
        count = bars_needed(days)
        raw = closes_by_day(await broker.bars(symbol, "1d", count))
        require_calendar_covers(days, raw, today)
        limit_up = limit_up_ratio(instrument)
        steps: list[tuple[str, float, float]] = []
        if len(days) > 1:
            adjusted = closes_by_day(await broker.bars(symbol, "1d", count, dividend_type="front_ratio"))
            steps = split_by_day(days, raw, adjusted, tick)
            # Limit prices are whole ticks themselves, which matters once a split has made the price small.
            limit = None if limit_up is None else limit_up + exact(tick) / exact(pre_close)
            require_within_limit(steps, raw, tick, limit)
        if days[-1] not in raw:
            raise EvidenceMissing(f"no daily bar for {days[-1]}")
        steps.append((today, raw[days[-1]], pre_close))

        known = {e.day for e in st.events} | set(st.done)
        found: list[_Event] = []
        for day, prev, pre in steps:
            kind = classify(prev, pre, tick, limit_up)
            if kind == "none" or day in known:
                continue
            if kind == "conflict":
                if ack is None or ack.day != day or ack.qty is None:
                    raise EvidenceMissing(
                        f"previous close {pre} on {day} is above the close before it, {prev}; if this is a share "
                        f"merge, adjust the ledger, then set merge_ack_day={day} and merge_ack_qty"
                    )
                kind = "merge"
            found.append(
                _Event(
                    day=day,
                    merge=kind == "merge",
                    prev_close=prev,
                    pre_close=pre,
                    book_qty=book_qty,
                    unabsorbed=unabsorbed,
                    first=st.seen,
                    last=len(st.deltas),
                )
            )
        return found

    async def _look_up_shares(
        self, broker: BrokerAdapter, symbol: str, st: _Symbol, today: str, tick: float
    ) -> None:
        wanted = [e for e in st.events if not e.merge and e.new_shares is None and e.looked_up != today]
        if not wanted:
            return
        try:
            actions = await broker.corporate_actions(symbol, start_day=wanted[0].day, end_day=wanted[-1].day)
        except QueryFailed:
            return
        for e in wanted:
            e.looked_up = today  # if still undetermined, ask again on the next trading day
            action = _combined(symbol, e.day, actions)
            if action and abs(theoretical_price(e.prev_close, action) - exact(e.pre_close)) <= exact(tick):
                e.new_shares = new_shares_ratio(action).as_integer_ratio()

    def _level(self, symbol: str, st: _Symbol, snapshot: AccountSnapshot, ack: MergeAck | None) -> None:
        """Settle the first merge if nothing was held, or if the ledger equals the confirmed holding."""
        self._levelled[symbol] = levelled = {}
        i = next((i for i, e in enumerate(st.events) if e.merge), None)
        if i is None:
            return
        merge = st.events[i]
        total, sellable = _held(snapshot, symbol)
        if total == 0 and all(len(w) > i and w[i].record == 0 for w in self._worlds(st)):
            levelled[merge.day] = 0
            return
        if ack is None or ack.day != merge.day or ack.qty is None or ack.qty != total or sellable > total:
            return
        if any(f.symbol == symbol for f in snapshot.frozen):
            return
        levelled[merge.day] = ack.qty

    @staticmethod
    def _worlds(st: _Symbol) -> list[list[_Stake]]:
        """Every consistent reading of when unexplained holding changes happened, one stake per event.

        A reading stops short at the first merge or at the first event whose shares due are undetermined: later
        record holdings depend on it.
        """
        worlds: list[list[_Stake]] = [[]]
        for i, e in enumerate(st.events):
            longer: list[list[_Stake]] = []
            for world in worlds:
                if len(world) < i or (world and world[-1].due is None):
                    longer.append(world)
                    continue
                earlier = st.events[:i]
                earliest = next((k for k in range(e.first, e.last) if st.deltas[k][0] >= e.day), e.last)
                cuts = range(earliest, e.last + (2 if e.unabsorbed else 1))
                if e.settled is not None:
                    # Its date no longer matters, so it must not rule out a reading of the events before it.
                    fixed = max(e.last, world[-1].cut if world else 0)
                    cuts = range(fixed, fixed + 1)
                for cut in cuts:
                    if world and cut < world[-1].cut and earlier[-1].settled is None:
                        continue  # record dates are in order
                    if cut > e.last:
                        book = e.book_qty + e.unabsorbed
                    else:
                        book = e.book_qty - sum(delta for _day, delta in st.deltas[cut : e.last])
                    # Shares owed from earlier events count too, unless the book already contains them by then.
                    owed = sum(stake.due or 0 for stake in world)
                    arrived = sum(st.deltas[k][1] for before in earlier for k in before.used if k < cut)
                    record = max(0, book + owed - arrived)
                    due: int | None = None
                    if e.settled is not None:
                        due = e.settled
                    elif not e.merge and (record == 0 or e.new_shares is not None):
                        due = int(record * Fraction(*(e.new_shares or (0, 1))) // 1)
                    longer.append([*world, _Stake(cut, record, due)])
            worlds = longer
        return worlds

    def _pending(self, st: _Symbol) -> int | None:
        """Shares still due under the reading that owes most, or None while any event is undetermined."""
        totals: list[int] = []
        for world in self._worlds(st):
            if len(world) < len(st.events) or any(stake.due is None for stake in world):
                return None
            totals.append(sum(s.due or 0 for s, e in zip(world, st.events, strict=True) if e.settled is None))
        return max(totals)

    def _match_credits(self, st: _Symbol) -> bool:
        """Settle events whose shares due, under any reading, equal an increase seen since; each counts once."""
        any_settled = False
        while self._match_one(st):
            any_settled = True
        return any_settled

    def _match_one(self, st: _Symbol) -> bool:
        worlds = self._worlds(st)
        open_events: list[int] = []
        for i, e in enumerate(st.events):
            if any(len(w) <= i or w[i].due is None for w in worlds):
                break
            if e.settled is not None:
                continue
            open_events.append(i)
            stakes = {(w[i].due or 0, w[i].cut) for w in worlds}
            if max(stakes)[0] == 0:
                e.settled = 0
                return True
            # The earliest arrival wins, as if matched on the day: a later one may belong to the next event.
            found = [(used[-1], -due, used) for due, cut in stakes if (used := self._arrival(st, cut, due))]
            if found:
                _last, negative_due, e.used = min(found)
                e.settled = -negative_due
                return True
        if len(open_events) > 1:
            for world in worlds:
                dues = [world[i].due or 0 for i in open_events]
                used = self._arrival(st, world[open_events[-1]].cut, sum(dues))
                if used:
                    for i, due in zip(open_events, dues, strict=True):
                        st.events[i].settled = due
                    st.events[open_events[-1]].used = used
                    return True
        return False

    @staticmethod
    def _arrival(st: _Symbol, cut: int, shares: int) -> list[int]:
        """Unused increases from ``cut`` on that make up exactly ``shares``: a single one, or all up to some point."""
        taken = {k for e in st.events for k in e.used}
        gains = [(k, delta) for k, (_day, delta) in enumerate(st.deltas) if k >= cut and delta > 0 and k not in taken]
        single = [k for k, delta in gains if delta == shares][:1]
        if single or shares <= 0:
            return single
        totals = list(accumulate(delta for _k, delta in gains))
        return [k for k, _delta in gains[: totals.index(shares) + 1]] if shares in totals else []

    def _open_merge(self, symbol: str, st: _Symbol) -> _Event | None:
        levelled = self._levelled.get(symbol, {})
        return next((e for e in st.events if e.merge and not e.applied and e.day not in levelled), None)

    def _offered(self, symbol: str, st: _Symbol) -> list[_Event]:
        """Events whose ratio may be applied now; none of them while the first merge among them is unsettled."""
        waiting = self._open_merge(symbol, st)
        ready = [e for e in st.events if not e.applied and (waiting is None or e.day < waiting.day)]
        return ready if waiting is None or any(e.merge for e in ready) else []

    @staticmethod
    def _tidy(st: _Symbol) -> None:
        """Forget finished events, and the holding changes that can no longer matter to a later one."""
        if all(e.applied and e.settled is not None for e in st.events):
            taken = {k for e in st.events for k in e.used}
            st.deltas = [d for k, d in enumerate(st.deltas) if k >= st.seen and k not in taken]
            st.events, st.seen = [], 0

    def _store(self) -> None:
        payload: dict[str, Any] = msgspec.to_builtins(self._doc)
        self._state.set(STATE_KEY, payload)


def _held(snapshot: AccountSnapshot, symbol: str) -> tuple[int, int]:
    held = next((p for p in snapshot.positions if p.symbol == symbol), None)
    return (held.total_qty, held.sellable_qty) if held is not None else (0, 0)


def _product(events: Sequence[_Event]) -> Fraction:
    ratio = Fraction(1)
    for e in events:
        ratio *= e.ratio
    return ratio


def _combined(symbol: str, day: str, actions: Sequence[CorporateActionView]) -> CorporateActionView | None:
    """All records of one ex-day as a single action, or None without any."""
    same = [a for a in actions if a.ex_day == day]
    if len(same) <= 1:
        return same[0] if same else None
    allot = sum((exact(a.allot_ratio) for a in same), Fraction(0))
    paid_in = sum((exact(a.allot_ratio) * exact(a.allot_price) for a in same), Fraction(0))
    return CorporateActionView(
        symbol=symbol,
        ex_day=day,
        cash_per_share=float(sum(exact(a.cash_per_share) for a in same)),
        bonus_ratio=float(sum(exact(a.bonus_ratio) for a in same)),
        transfer_ratio=float(sum(exact(a.transfer_ratio) for a in same)),
        allot_ratio=float(allot),
        allot_price=float(paid_in / allot) if allot else 0.0,
    )
