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
SPARE_BARS = 10  # today's unfinished bar plus days the source may skip while a symbol is suspended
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


def entitled_shares(record_qty: int, action: CorporateActionView) -> int:
    return int(record_qty * (exact(action.bonus_ratio) + exact(action.transfer_ratio)) // 1)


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
    book_qty: int  # own holding when the event was found, without changes seen since the last check
    shares: int | None = None  # drop: shares due, None while undetermined; merge: confirmed holding
    credited: bool = False
    looked_up: str = ""
    applied: bool = False

    @property
    def ratio(self) -> Fraction:
        return exact(self.pre_close) / exact(self.prev_close)


class _Symbol(msgspec.Struct, kw_only=True):
    checked_day: str = ""
    events: list[_Event] = []
    done: list[str] = []
    deltas: list[tuple[str, int]] = []  # holding changes without a fill: (trading day seen, shares)


class _Document(msgspec.Struct, kw_only=True):
    v: int = STATE_VERSION
    symbols: dict[str, _Symbol] = {}


@dataclass(frozen=True, slots=True)
class MergeAck:
    """Operator's confirmation of a merge: its ex-day and this strategy's resulting holding (0 is valid)."""

    day: str
    qty: int | None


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
        self._levelled: dict[str, set[str]] = {}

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
        ``absorb``. Missing data never raises; it shows up as ``trading="wait"``. The caller paces retries.
        """
        st = self._doc.symbols.setdefault(symbol, _Symbol())
        today = broker.trading_day()
        if st.checked_day != today:
            try:
                events = await self._find_events(broker, symbol, st, today, quote, tick, book_qty, ack)
            except (EvidenceMissing, QueryFailed) as exc:
                self._blocked[symbol] = str(exc)
            else:
                st.events.extend(events)
                st.checked_day = today
                self._blocked.pop(symbol, None)
        self._level(symbol, st, snapshot, ack)
        await self._determine_shares(broker, symbol, st, today, tick)
        self._match_credits(st)
        self._tidy(st)
        self._store()
        return self.status(symbol, today)

    def absorb(self, symbol: str, delta: int, trading_day: str) -> bool:
        """Report a holding change that no fill explains; True if it settled shares that were due.

        Save together with the caller's own holding record, which must include ``delta`` from now on.
        """
        st = self._doc.symbols.setdefault(symbol, _Symbol())
        before = sum(e.credited for e in st.events)
        st.deltas.append((trading_day, delta))
        self._match_credits(st)
        settled = sum(e.credited for e in st.events) > before
        self._tidy(st)
        self._store()
        return settled

    def status(self, symbol: str, trading_day: str) -> ExRightStatus:
        st = self._doc.symbols.get(symbol) or _Symbol()
        offered = self._offered(symbol, st)
        ratio = _product(offered) if offered else None
        due = [e.shares for e in st.events if not e.merge and not e.credited]
        pending = None if None in due else sum(q for q in due if q is not None)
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
        last_merge = max((i for i, e in enumerate(offered) if e.merge), default=-1)
        for i, e in enumerate(offered):
            e.applied = True
            st.done.append(e.day)
            if i < last_merge:
                e.credited = True  # the confirmed holding already includes these shares
        if last_merge >= 0:
            st.deltas.clear()
        del st.done[:-KEEP_DONE]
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
        ack: MergeAck | None,
    ) -> list[_Event]:
        instrument = await broker.instrument(symbol, fresh=True)
        pre_close = confirmed_pre_close(quote, instrument, today)
        since = datetime.datetime.strptime(st.checked_day or today, "%Y%m%d")
        since -= datetime.timedelta(days=CALENDAR_LOOKBACK_DAYS)
        days = days_to_check(await broker.trading_dates(since.strftime("%Y%m%d"), today), st.checked_day, today)
        count = bars_needed(days)
        raw = closes_by_day(await broker.bars(symbol, "1d", count))
        steps: list[tuple[str, float, float]] = []
        if len(days) > 1:
            adjusted = closes_by_day(await broker.bars(symbol, "1d", count, dividend_type="front_ratio"))
            steps = split_by_day(days, raw, adjusted, tick)
        if days[-1] not in raw:
            raise EvidenceMissing(f"no daily bar for {days[-1]}")
        steps.append((today, raw[days[-1]], pre_close))

        known = {e.day for e in st.events} | set(st.done)
        unseen = sum(delta for day, delta in st.deltas if day > st.checked_day)
        limit_up = limit_up_ratio(instrument)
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
                _Event(day=day, merge=kind == "merge", prev_close=prev, pre_close=pre, book_qty=book_qty - unseen)
            )
        return found

    def _level(self, symbol: str, st: _Symbol, snapshot: AccountSnapshot, ack: MergeAck | None) -> None:
        held = next((p for p in snapshot.positions if p.symbol == symbol), None)
        total, sellable = (held.total_qty, held.sellable_qty) if held is not None else (0, 0)
        frozen = any(f.symbol == symbol for f in snapshot.frozen)
        before, levelled = self._levelled.get(symbol, set()), set[str]()
        self._levelled[symbol] = levelled
        for i in range(len(st.events)):
            e, record = self._with_record_qty(symbol, st)[i]
            if not e.merge or e.applied:
                continue
            if record == 0:
                e.shares = 0
            elif ack is not None and ack.day == e.day and ack.qty == total and sellable <= total and not frozen:
                e.shares = ack.qty
            else:
                continue
            levelled.add(e.day)
            if e.day not in before:
                for later in st.events[i + 1 :]:
                    later.looked_up = ""  # its record holding is known only now

    def _with_record_qty(self, symbol: str, st: _Symbol) -> list[tuple[_Event, int | None]]:
        """Each event with the shares held going into it, counting earlier ones that are due but not credited."""
        out: list[tuple[_Event, int | None]] = []
        previous: tuple[_Event, int | None] | None = None
        for e in st.events:
            record: int | None = e.book_qty
            if previous is not None:
                before, held = previous
                if before.merge:
                    settled = before.applied or before.day in self._levelled.get(symbol, ())
                    record = before.shares if settled else None
                elif held is None or before.shares is None:
                    record = None
                else:
                    record = held + before.shares + e.book_qty - before.book_qty
            previous = (e, record)
            out.append(previous)
        return out

    async def _determine_shares(
        self, broker: BrokerAdapter, symbol: str, st: _Symbol, today: str, tick: float
    ) -> None:
        open_days = [e.day for e in st.events if not e.merge and e.shares is None and e.looked_up != today]
        if not open_days:
            return
        try:
            actions = await broker.corporate_actions(symbol, start_day=open_days[0], end_day=open_days[-1])
        except QueryFailed:
            return
        for i in range(len(st.events)):
            e, record = self._with_record_qty(symbol, st)[i]
            if e.day not in open_days:
                continue
            action = _combined(symbol, e.day, actions)
            e.looked_up = today  # if still undetermined, ask again on the next trading day
            if action is None or abs(theoretical_price(e.prev_close, action) - exact(e.pre_close)) > exact(tick):
                continue
            if record is not None:
                e.shares = entitled_shares(record, action)

    def _match_credits(self, st: _Symbol) -> None:
        """Settle shares due against increases of exactly that size, each increase counting once."""
        due = [e for e in st.events if not e.merge and not e.credited and e.shares is not None]
        for e in due:
            if e.shares == 0 or self._consume(st, e.day, e.shares or 0):
                e.credited = True
        left = [e for e in due if not e.credited]
        if len(left) > 1 and self._consume(st, left[-1].day, sum(e.shares or 0 for e in left)):
            for e in left:
                e.credited = True

    @staticmethod
    def _consume(st: _Symbol, since: str, shares: int) -> bool:
        gains = [(i, delta) for i, (day, delta) in enumerate(st.deltas) if day >= since and delta > 0]
        used: list[int] = [i for i, delta in gains if delta == shares][:1]
        if not used:
            totals = list(accumulate(delta for _i, delta in gains))
            if shares not in totals:
                return False
            used = [i for i, _delta in gains[: totals.index(shares) + 1]]
        for i in reversed(used):
            del st.deltas[i]
        return True

    def _open_merge(self, symbol: str, st: _Symbol) -> _Event | None:
        levelled = self._levelled.get(symbol, set())
        return next((e for e in st.events if e.merge and not e.applied and e.day not in levelled), None)

    def _offered(self, symbol: str, st: _Symbol) -> list[_Event]:
        """Events whose ratio may be applied now; none of them while the first merge among them is unsettled."""
        waiting = self._open_merge(symbol, st)
        ready = [e for e in st.events if not e.applied and (waiting is None or e.day < waiting.day)]
        return ready if waiting is None or any(e.merge for e in ready) else []

    @staticmethod
    def _tidy(st: _Symbol) -> None:
        # An undetermined event still needs the ones before it to work out its record holding.
        if all(e.merge or e.shares is not None for e in st.events):
            st.events = [e for e in st.events if not (e.applied and (e.merge or e.credited))]
        if not st.events:
            st.deltas = [(day, delta) for day, delta in st.deltas if day > st.checked_day]

    def _store(self) -> None:
        payload: dict[str, Any] = msgspec.to_builtins(self._doc)
        self._state.set(STATE_KEY, payload)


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
