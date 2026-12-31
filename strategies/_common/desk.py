"""Order desk for one symbol on one account: never sends an order twice, never loses or repeats a fill.

Every intent is saved before its order is sent. Each round then reads all open orders, every known order id and the
account at one watermark, settles what changed, and only afterwards allows new orders. An order whose outcome is
unknown blocks the symbol until it is found, or until a later takeover proves that it can no longer arrive.

The desk knows shares and prices, not what the strategy does with them. ``binding`` is the strategy's own data about
an order: kept as plain JSON and handed back with each fill.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, get_args

import msgspec

from qgw_strategy.api import (
    MAX_QUERY_CIDS,
    AccountSnapshot,
    Context,
    InstrumentView,
    NotLive,
    OrderNotSent,
    OrderRef,
    OrderRejected,
    OrderView,
    RiskPausedError,
    SessionGeneration,
    Side,
    StrategyError,
)
from strategies._common.ticks import LOT, exact, to_ticks, to_yuan

HaltReason = Literal["state_missing", "idempotency_conflict", "order_integrity", "invariant", "unproven_order"]
# In order; an intent only ever moves to the right. "void" was given up on or refused, "closed" is in the book.
_State = Literal["planned", "unknown", "working", "cancelling", "ended", "void", "closed"]
_RANK: dict[str, int] = {s: i for i, s in enumerate(get_args(_State))}

INTENTS_KEY = "intents"
BOOK_KEY = "book"
STATE_VERSION = 1

READ_ATTEMPTS = 3  # a fill between two reads is routine and must not pull the orders
RESYNC_AFTER_US = 30_000_000
CANCEL_RETRY_US = 30_000_000
RISK_RETRY_US = 60_000_000
SELF_TRADE_RETRY_US = 600_000_000
UNAVAILABLE_RETRY_US = 10_000_000
MAX_REJECTS_PER_DAY = 3

# The gateway answers these before it looks at the order; they say nothing about the order itself.
_UNAVAILABLE = frozenset({"E_BUSY", "E_AGENT_DEGRADED", "E_SAFE_MODE"})

_PREFIX = re.compile(r"[A-Za-z0-9_.:-]{1,48}")  # order ids allow these characters, 64 in total


class _Unverified(Exception):
    """This round's reads are unusable; nothing may be settled or sent on them."""


# ------------------------------------------------------------------ saved state


class _Intent(msgspec.Struct, kw_only=True):
    cid: str
    side: Side
    qty: int
    price: float
    binding: Any
    day: str  # trading day it was sent on
    sent_us: int
    gen: SessionGeneration
    state: _State = "planned"
    uid: int | None = None  # set once the gateway is known to have the order
    filled: int = 0
    booked: int = 0  # how much of ``filled`` went through ``on_fill`` into the book
    closed_day: str = ""  # day it became void or closed
    unproven: bool = False  # the gateway could not tell how much of it filled, and that is not cleared up yet

    def advance(self, state: _State) -> None:
        if _RANK[state] > _RANK[self.state]:
            self.state = state

    @property
    def is_open(self) -> bool:
        return _RANK[self.state] < _RANK["void"]

    @property
    def unbooked(self) -> int:
        """Signed shares filled but not in the book yet."""
        n = self.filled - self.booked
        return n if self.side == "BUY" else -n


class _Halt(msgspec.Struct, kw_only=True):
    reason: HaltReason
    detail: str
    logged_day: str = ""


class _Pause(msgspec.Struct, kw_only=True):
    code: str
    until_us: int | None  # None: for the rest of the day
    gap: float | None = None  # also needs the order price to be closer to the market than this


class _Intents(msgspec.Struct, kw_only=True):
    seq: int = 0
    orders: list[_Intent] = []


class _Book(msgspec.Struct, kw_only=True):
    qty: int | None = None  # None until the first verified round takes over the ledger's holding
    gen: SessionGeneration | None = None  # takeover under which the open orders were last known to be ours
    day: str = ""
    rejects: dict[str, int] = {}
    pauses: dict[str, _Pause] = {}
    unproven_since: str = ""
    clearing: bool = False  # everything was pulled; no side may trade before all of it has ended
    halt: _Halt | None = None


# ------------------------------------------------------------------ what the strategy sees


@dataclass(frozen=True, slots=True)
class Fill:
    """Shares an order gained since the last report of it."""

    cid: str
    side: Side
    binding: Any
    qty: int  # new shares only
    total: int  # all shares of this order, these included
    late: bool  # the order had already been given up on or closed


@dataclass(frozen=True, slots=True)
class DeskOrder:
    """An order whose fills are not in the book yet."""

    cid: str
    side: Side
    qty: int
    price: float
    filled: int
    binding: Any
    state: str


@dataclass(frozen=True, slots=True)
class Round:
    ready: bool  # orders may be placed until the next round
    reason: str = ""  # what is being waited for
    snapshot: AccountSnapshot | None = None  # None when the reads could not be verified


@dataclass(frozen=True, slots=True)
class Placement:
    cid: str | None  # set if the order may exist at the gateway
    reason: str = ""  # why it was not placed, or that its outcome is unknown


@dataclass(frozen=True, slots=True)
class _Reading:
    gen: SessionGeneration
    day: str
    open: tuple[OrderView, ...]
    known: tuple[OrderView, ...]
    snapshot: AccountSnapshot
    watermarks: frozenset[int | None]

    def same_content(self, other: _Reading) -> bool:
        a, b = (
            msgspec.structs.replace(s, ts_us=0, asset=msgspec.structs.replace(s.asset, ts_us=0))
            for s in (self.snapshot, other.snapshot)
        )
        return (self.open, self.known, a) == (other.open, other.known, b)


@dataclass(slots=True)
class _Cleared:
    gen: SessionGeneration
    day: str
    frozen: frozenset[str]
    used: set[str] = field(default_factory=set)


class Desk:
    """One symbol on one account. Call ``reconcile`` on every order report, timer, start and resync, then ``place``.

    ``on_fill`` runs once an order has ended, and again for shares that turn up later. ``on_drift(shares, day)``
    reports a holding change that no order explains. Both should only update the strategy's own keys in ``ctx.state``:
    the desk saves right after them, so either both sides of a fill survive a crash or neither does.

    ``prefix`` starts every order id. It must be new whenever the state starts empty and differ between desks.
    """

    def __init__(
        self,
        ctx: Context,
        *,
        account: str,
        symbol: str,
        prefix: str,
        on_fill: Callable[[Fill], None],
        on_drift: Callable[[int, str], None],
    ) -> None:
        self._ctx = ctx
        self._broker = ctx.broker
        self._state = ctx.state
        self._log = ctx.log
        self.account = account
        self.symbol = symbol
        self._prefix = _checked_prefix(prefix)
        self._on_fill = on_fill
        self._on_drift = on_drift
        self._id = f"{account}:{symbol}"
        intents, book = self._load(INTENTS_KEY), self._load(BOOK_KEY)
        self._intents = msgspec.convert(intents, _Intents) if intents is not None else _Intents()
        self._book = msgspec.convert(book, _Book) if book is not None else _Book()
        self._saved: tuple[Any, Any] | None = None
        self._cleared: _Cleared | None = None
        self._busy = False
        self._cancel_after: dict[str, int] = {}
        self._said: dict[str, str] = {}

    # ---- read-only views

    @property
    def orders(self) -> list[DeskOrder]:
        return [
            DeskOrder(it.cid, it.side, it.qty, it.price, it.filled, it.binding, it.state)
            for it in self._intents.orders
            if it.is_open
        ]

    @property
    def book_qty(self) -> int:
        """Shares explained by the starting holding, every reported change and all fills seen, booked or not."""
        return (self._book.qty or 0) + sum(it.unbooked for it in self._intents.orders)

    @property
    def halted(self) -> tuple[HaltReason, str] | None:
        halt = self._book.halt
        return (halt.reason, halt.detail) if halt is not None else None

    # ---- actions

    async def reconcile(self) -> Round:
        """Read everything, settle it, and pull the orders if anything has to be waited for."""
        if self._busy:
            # The broker may report an order while a call that caused it is still running.
            return Round(False, "another desk call is still running")
        self._busy = True
        try:
            return await self._reconcile()
        finally:
            self._busy = False

    async def place(
        self,
        side: Side,
        qty: int,
        price: float,
        *,
        tick: float,
        instrument: InstrumentView,
        last_price: float,
        binding: Any = None,
    ) -> Placement:
        """Send one order; at most one per side after each ready round. Halts if the order itself is malformed."""
        if self._busy:
            return Placement(None, "another desk call is still running")
        self._busy = True
        try:
            return await self._place(side, qty, price, tick, instrument, last_price, binding)
        finally:
            self._busy = False

    async def cancel(self, cid: str) -> None:
        """Ask to cancel one order. Its side stays taken until a later round sees it ended."""
        await self._cancel_open([cid])

    async def cancel_all(self) -> None:
        """Ask to cancel every order, for a reason of the strategy's own. No side is ready until all have ended."""
        self._cleared = None
        self._book.clearing = True
        await self._cancel_open([it.cid for it in self._intents.orders if it.is_open])

    async def halt(self, reason: HaltReason, detail: str) -> None:
        """Stop for good: orders are pulled and none is placed until ``reset``. Survives restarts."""
        self._enter_halt(reason, detail)
        self._save()
        await self.cancel_all()

    def reset(self, prefix: str) -> None:
        """Forget everything, a halt included, and take over whatever is held at the next round.

        Orders still open are pulled as unknown to the desk. The caller saves this together with its own new state.
        """
        if prefix == self._prefix:
            raise ValueError("a reset needs a new order id prefix")
        self._prefix = _checked_prefix(prefix)
        self._intents, self._book = _Intents(), _Book()
        self._cleared = None
        self._store()

    # ---- one round

    async def _reconcile(self) -> Round:
        self._cleared = None
        try:
            r = await self._read()
        except (_Unverified, StrategyError, OSError) as exc:
            reason = f"orders and account not verified: {exc}"
            self._note("read", reason)
            self._book.clearing = True
            await self._pull(self._own_refs(it.cid for it in self._intents.orders if it.is_open))
            return Round(False, reason)
        self._note("read", "")

        here = [o for o in r.open if o.symbol == self.symbol and not o.is_terminal]
        waits: list[str] = []
        strays: list[OrderView] = []
        resync = False
        if self._book.halt is None:
            problems = self._problems(r)
            if problems:
                self._enter_halt("order_integrity", "; ".join(problems))
            else:
                waits, resync = self._settle(r)
                states = {it.cid: it.state for it in self._intents.orders}
                strays = [o for o in here if states.get(o.cid, "void") == "void"]
        halt = self._book.halt
        if halt is not None:
            if halt.logged_day != r.day:
                self._log.error("desk is halted", symbol=self.symbol, reason=halt.reason, detail=halt.detail)
                halt.logged_day = r.day
            waits = [f"halted ({halt.reason}): {halt.detail}"]
        if not self._save():
            waits.append("state could not be saved")

        self._note("strays", f"cancelling orders the desk does not manage: {[o.cid for o in strays]}" if strays else "")
        self._note("waits", "; ".join(waits))
        self._book.clearing = self._book.clearing or bool(waits)
        await self._pull(o.ref for o in (here if waits else strays))
        if resync:
            self._ask_resync()
        if waits or strays:
            return Round(False, "; ".join(waits) or "waiting for unmanaged orders to end", r.snapshot)
        frozen = {f.side for f in r.snapshot.frozen if f.symbol == self.symbol}
        both = frozenset({"BUY", "SELL"})
        self._cleared = _Cleared(r.gen, r.day, frozenset(frozen) if frozen <= both else both)
        return Round(True, snapshot=r.snapshot)

    async def _read(self) -> _Reading:
        reason = ""
        for _attempt in range(READ_ATTEMPTS):
            if not self._broker.live:
                raise _Unverified("session is not live")
            r = await self._read_once()
            if None in r.watermarks:
                again = await self._read_once()
                consistent = r.gen == again.gen and r.same_content(again)
                r = again
            else:
                consistent = len(r.watermarks) == 1
            if r.gen != self._broker.session_generation() or not self._broker.live:
                reason = "takeover changed while reading"
            elif not r.snapshot.ready:
                raise _Unverified(f"account is not ready: {r.snapshot.not_ready_reason}")
            elif not consistent:
                reason = "orders changed while reading"
            elif r.snapshot.trading_day != r.day:
                reason = f"account is at {r.snapshot.trading_day}, session at {r.day}"
            elif self._page_missing(r):
                reason = "open orders and orders by id disagree"
            else:
                return r
        raise _Unverified(reason)

    async def _read_once(self) -> _Reading:
        gen, day = self._broker.session_generation(), self._broker.trading_day()
        opened = await self._broker.query_open_orders(self.account)
        marks = {opened.watermark}
        known: list[OrderView] = []
        cids = [it.cid for it in self._intents.orders]
        for i in range(0, len(cids), MAX_QUERY_CIDS):
            batch = await self._broker.query_orders_by_cids(self.account, cids[i : i + MAX_QUERY_CIDS])
            marks.add(batch.watermark)
            known.extend(batch.orders)
        snapshot = await self._broker.account_snapshot(self.account)
        marks.add(snapshot.watermark)
        return _Reading(gen, day, opened.orders, tuple(known), snapshot, frozenset(marks))

    def _page_missing(self, r: _Reading) -> bool:
        ours = {it.cid for it in self._intents.orders}
        listed = {o.cid for o in r.open if not o.is_terminal and o.cid in ours}
        return listed != {o.cid for o in r.known if not o.is_terminal}

    def _problems(self, r: _Reading) -> list[str]:
        """Contradictions with what is already recorded; none of them may be settled."""
        found = {o.cid: o for o in r.known}
        out: list[str] = []
        for it in self._intents.orders:
            o = found.get(it.cid)
            if o is None:
                if self._ledger_gone(it, r.gen):
                    continue
                if it.uid is not None:
                    out.append(f"{it.cid} was seen before and is now missing")
                elif it.is_open and it.gen.seq_epoch != r.gen.seq_epoch:
                    out.append(f"{it.cid} is missing after the gateway's data was restored")
            elif (o.symbol, o.side, o.qty, exact(o.price)) != (self.symbol, it.side, it.qty, exact(it.price)) or (
                it.uid not in (None, o.order_uid)
            ):
                out.append(f"{it.cid} is a different order: {o.side} {o.qty} {o.symbol} at {o.price}")
            elif o.filled_qty < it.filled:
                out.append(f"{it.cid} filled {o.filled_qty}, less than the {it.filled} seen before")
            elif o.filled_qty > it.qty:
                out.append(f"{it.cid} filled {o.filled_qty} of {it.qty}")
            elif not o.is_terminal and it.state in ("ended", "closed"):
                out.append(f"{it.cid} had ended and is open again")
        return out

    def _ledger_gone(self, it: _Intent, gen: SessionGeneration) -> bool:
        """Paper orders live and die with the process, so an earlier run's can neither exist nor fill any more."""
        return self._ctx.mode == "paper" and it.gen.seq_epoch != gen.seq_epoch

    def _settle(self, r: _Reading) -> tuple[list[str], bool]:
        """Bring intents and book up to date; returns what to wait for and whether to ask for a resync."""
        book, day, found = self._book, r.day, {o.cid: o for o in r.known}
        held = sum(p.total_qty for p in r.snapshot.positions if p.symbol == self.symbol)
        if book.qty is None:
            book.qty = held
        if book.day != day:
            book.day, book.rejects, book.pauses = day, {}, {}
        unproven = {u.order_uid for u in r.snapshot.unproven if u.symbol == self.symbol}
        unproven |= {o.order_uid for o in (*r.open, *r.known) if o.symbol == self.symbol and o.unproven_qty > 0}

        for it in self._intents.orders:
            o = found.get(it.cid)
            if o is None:
                if self._ledger_gone(it, r.gen):
                    self._close(it, day)
                elif it.state == "planned":
                    it.advance("unknown")  # the process died between saving and hearing back
                continue
            if it.is_open and o.state == "REJECTED" and it.state != "ended" and it.day == day:
                self._refused(it.side, o.reject_code or "E_QMT_REJECTED", None)
            it.uid, it.filled = o.order_uid, o.filled_qty
            it.advance("ended" if o.is_terminal else "working")
            if o.is_terminal and o.order_uid not in unproven:
                self._close(it, day)

        waits: list[str] = []
        drift = held - self.book_qty
        for it in self._intents.orders:
            if it.uid in unproven:
                it.unproven = True
        cleared = [it for it in self._intents.orders if it.unproven and it.uid not in unproven]
        if cleared and drift:
            # A manual write-off credits the ledger without touching the order's filled quantity. The difference may
            # be this order's own fill, which must not be bought or sold again; only the operator can tell.
            cids = ", ".join(it.cid for it in cleared)
            self._enter_halt("order_integrity", f"{cids} no longer unproven, but {drift} shares are unaccounted for")
            return waits, False
        for it in cleared:
            it.unproven = False
        resync = self._judge_unknown(r.gen, day, drift, bool(unproven))
        lost = [it.cid for it in self._intents.orders if it.state == "unknown"]
        if lost:
            waits.append(f"outcome unknown: {', '.join(lost)}")
        if unproven:
            sent = [it.day for it in self._intents.orders if it.uid in unproven]
            book.unproven_since = min(book.unproven_since or day, day, *sent)
            waits.append(f"unproven orders {sorted(unproven)} since {book.unproven_since}")
            if book.unproven_since < day:
                self._enter_halt("unproven_order", waits[-1])
        else:
            book.unproven_since = ""
        if drift and not lost and not unproven:
            self._log.warning("holding changed without a fill", symbol=self.symbol, shares=drift, book=self.book_qty)
            self._on_drift(drift, day)
            book.qty += drift
            self._store()
        if book.gen != r.gen:
            if any(it.is_open for it in self._intents.orders):
                waits.append("clearing orders from before the reconnect")
            else:
                book.gen = r.gen
        if book.clearing:
            # "working": its id was not known yet when everything was pulled.
            if any(it.state in ("working", "cancelling") for it in self._intents.orders):
                waits.append("cancelled orders have not all ended yet")
            else:
                book.clearing = False
        # Yesterday's finished orders have now been looked at once more.
        self._intents.orders = [
            it
            for it in self._intents.orders
            if it.is_open or it.closed_day >= day or it.unbooked or (it.state == "void" and it.cid in found)
        ]
        return waits, resync

    def _judge_unknown(self, gen: SessionGeneration, day: str, drift: int, unproven: bool) -> bool:
        """Give up on orders that provably never arrived; True if a resync is needed to prove it.

        The gateway refuses requests from before its latest confirmed takeover. An order still missing under a newer
        one can therefore not arrive any more, and an unchanged holding shows that it did not fill before either.
        """
        resync = False
        for it in self._intents.orders:
            if it.state != "unknown":
                continue
            if it.gen == gen or gen.takeover_id is None:
                if self._ctx.now_us() - it.sent_us >= RESYNC_AFTER_US:
                    self._note(it.cid, f"{it.cid} still not found, a new takeover is needed to rule it out")
                    resync = True
            elif drift or unproven:
                self._note(it.cid, f"{it.cid} not found, but the holding is off by {drift} shares", error=True)
            else:
                self._log.warning("giving up on an order that never arrived", symbol=self.symbol, cid=it.cid)
                self._void(it, day)
        return resync

    def _close(self, it: _Intent, day: str) -> None:
        """Hand over the fills not reported yet. Stored fill by fill, so a failing callback affects only its own."""
        late, new = not it.is_open, it.filled - it.booked
        if new:
            if late:
                self._log.warning("fills on a finished order", symbol=self.symbol, cid=it.cid, shares=new)
            self._on_fill(Fill(it.cid, it.side, it.binding, new, it.filled, late))
            self._book.qty = (self._book.qty or 0) + it.unbooked
            it.booked = it.filled
        if it.state != "closed":
            it.advance("closed")
            it.closed_day = day
        self._cancel_after.pop(it.cid, None)
        self._store()

    def _void(self, it: _Intent, day: str) -> None:
        it.advance("void")
        it.closed_day = day

    # ---- placing

    async def _place(
        self,
        side: Side,
        qty: int,
        price: float,
        tick: float,
        instrument: InstrumentView,
        last_price: float,
        binding: Any,
    ) -> Placement:
        c = self._cleared
        if c is None:
            return Placement(None, "no verified round")
        gen, day = self._broker.session_generation(), self._broker.trading_day()
        if not self._broker.live or (gen, day) != (c.gen, c.day):
            self._cleared = None
            return Placement(None, "session or trading day changed since the last round")
        if any(it.state in ("planned", "unknown") for it in self._intents.orders):
            return Placement(None, "the outcome of an order is unknown")
        if side in c.used or any(it.is_open and it.side == side for it in self._intents.orders):
            return Placement(None, f"previous {side} order is not settled yet")
        if side in c.frozen:
            return Placement(None, f"{side} is frozen")
        if self._book.rejects.get(side, 0) >= MAX_REJECTS_PER_DAY:
            return Placement(None, f"{side} was rejected too often today")
        gap = float(abs(exact(price) - exact(last_price)) / exact(last_price)) if last_price > 0 else None
        pause = self._book.pauses.get(side)
        if pause is not None and self._still_paused(pause, gap):
            return Placement(None, f"{side} is paused by {pause.code}")
        broken = self._violation(side, qty, price, tick)
        if broken:
            self._enter_halt("invariant", broken)
            self._save()
            await self._pull(self._own_refs(it.cid for it in self._intents.orders if it.is_open))
            return Placement(None, f"halted: {broken}")
        up, down = instrument.up_limit, instrument.down_limit
        if (up and exact(price) > exact(up)) or (down and exact(price) < exact(down)):
            return Placement(None, f"{price} is outside today's limits {down}..{up}")

        c.used.add(side)
        self._intents.seq += 1
        it = _Intent(
            cid=f"{self._prefix}-{self._intents.seq}",
            side=side,
            qty=qty,
            price=to_yuan(to_ticks(price, tick, "down"), tick),
            binding=msgspec.json.decode(msgspec.json.encode(binding)),  # the same data before and after a restart
            day=day,
            sent_us=self._ctx.now_us(),
            gen=gen,
        )
        self._intents.orders.append(it)
        saved = False
        try:
            saved = self._save()
        finally:
            if not saved:
                self._drop(it)
        if not saved:
            return Placement(None, "intent could not be saved")
        return await self._send(it, gap)

    async def _send(self, it: _Intent, gap: float | None) -> Placement:
        try:
            ref = await self._broker.place(self.account, self.symbol, it.side, it.qty, price=it.price, cid=it.cid)
        except OrderNotSent as exc:
            self._log.warning("order not sent", symbol=self.symbol, cid=it.cid, error=str(exc))
            self._drop(it)
            self._save()
            return Placement(None, "order not sent")
        except (OrderRejected, RiskPausedError) as exc:
            if exc.code == "E_IDEMPOTENCY_CONFLICT":
                self._void(it, it.day)
                self._enter_halt("idempotency_conflict", f"{it.cid} was already used for a different order")
                self._save()
                await self._pull(self._own_refs(o.cid for o in self._intents.orders if o.is_open))
                return Placement(None, "halted: order id conflict")
            self._void(it, it.day)
            self._refused(it.side, exc.code, gap, risk=isinstance(exc, RiskPausedError))
            self._save()
            return Placement(None, f"refused: {exc}")
        except Exception as exc:
            # Whatever went wrong, the request may have got through.
            self._log.warning("order outcome unknown", symbol=self.symbol, cid=it.cid, error=repr(exc))
            it.advance("unknown")
            self._save()
            return Placement(it.cid, "outcome unknown")
        it.uid = ref.order_uid
        it.advance("working")
        self._book.pauses.pop(it.side, None)
        self._save()
        return Placement(it.cid)

    def _violation(self, side: Side, qty: int, price: float, tick: float) -> str:
        """Why no strategy may ever send this order, or an empty string."""
        try:
            aligned = to_ticks(price, tick, "down") == to_ticks(price, tick, "up")
        except ValueError as exc:
            return f"{side} price {price}: {exc}"
        if not aligned:
            return f"{side} price {price} is not a multiple of {tick}"
        if qty <= 0 or qty % LOT:
            return f"{side} quantity {qty} is not in whole lots"
        for it in self._intents.orders:
            if not it.is_open or it.side == side:
                continue
            buy, sell = (price, it.price) if side == "BUY" else (it.price, price)
            if exact(buy) >= exact(sell):
                return f"{side} at {price} would cross {it.cid} at {it.price}"
        return ""

    def _refused(self, side: Side, code: str, gap: float | None, *, risk: bool | None = None) -> None:
        """Hold ``side`` back after a refusal. Only plain rejections count towards the daily maximum."""
        if risk is None:
            risk = code.startswith("E_RISK_") or code.endswith("_PAUSED")
        now, pauses = self._ctx.now_us(), self._book.pauses
        fields = {"symbol": self.symbol, "side": side, "code": code}
        if code == "E_RISK_DAILY_ACTIONS":
            self._log.error("daily order limit used up, stopping for today", **fields)
            pauses["BUY"] = pauses["SELL"] = _Pause(code=code, until_us=None)
        elif code == "E_RISK_SELF_TRADE":
            self._log.error("account does not allow orders on both sides, check its self-trade setting", **fields)
            pauses[side] = _Pause(code=code, until_us=now + SELF_TRADE_RETRY_US)
        elif risk or code == "E_ALLOC_FROZEN":
            self._log.warning("order held back by the gateway", **fields)
            closer = gap if code == "E_RISK_PRICE_BAND" else None
            pauses[side] = _Pause(code=code, until_us=now + RISK_RETRY_US, gap=closer)
        elif code in _UNAVAILABLE:
            self._log.warning("gateway is briefly unavailable", **fields)
            pauses[side] = _Pause(code=code, until_us=now + UNAVAILABLE_RETRY_US)
        else:
            count = self._book.rejects[side] = self._book.rejects.get(side, 0) + 1
            stopped = count >= MAX_REJECTS_PER_DAY
            log = self._log.error if stopped else self._log.warning
            log("order rejected" + (", stopping this side for today" if stopped else ""), count=count, **fields)

    def _still_paused(self, pause: _Pause, gap: float | None) -> bool:
        if pause.until_us is None or self._ctx.now_us() < pause.until_us:
            return True
        return pause.gap is not None and (gap is None or gap >= pause.gap)

    # ---- cancelling, halting, saving

    async def _cancel_open(self, cids: Sequence[str]) -> None:
        if self._busy:
            return
        self._busy = True
        try:
            await self._pull(self._own_refs(cids))
        finally:
            self._busy = False

    def _own_refs(self, cids: Iterable[str]) -> list[OrderRef]:
        wanted = set(cids)
        return [
            OrderRef(account=self.account, cid=it.cid, order_uid=it.uid)
            for it in self._intents.orders
            if it.cid in wanted and it.uid is not None and it.state in ("working", "cancelling")
        ]

    async def _pull(self, refs: Iterable[OrderRef]) -> None:
        """Request cancels, repeated only after a while. Only a later round decides what became of the orders."""
        for ref in refs:
            now = self._ctx.now_us()
            if now < self._cancel_after.get(ref.cid, 0):
                continue
            self._cancel_after[ref.cid] = now + CANCEL_RETRY_US
            for it in self._intents.orders:
                if it.cid == ref.cid:
                    it.advance("cancelling")
            try:
                await self._broker.cancel(ref)
            except NotLive:
                del self._cancel_after[ref.cid]
            except Exception as exc:
                self._log.warning("cancel not confirmed", symbol=self.symbol, cid=ref.cid, error=repr(exc))
        self._save()

    def _enter_halt(self, reason: HaltReason, detail: str) -> None:
        self._cleared = None
        self._log.error("desk halts", symbol=self.symbol, reason=reason, detail=detail)
        self._book.halt = _Halt(reason=reason, detail=detail, logged_day=self._broker.trading_day())

    def _ask_resync(self) -> None:
        """Once is enough: the session is not live until it completes, and no round gets this far before that."""
        try:
            self._broker.request_resync()
        except (StrategyError, NotImplementedError) as exc:
            self._note("resync", f"resync could not be requested: {exc!r}")

    def _drop(self, it: _Intent) -> None:
        self._intents.orders = [o for o in self._intents.orders if o is not it]
        self._store()

    def _note(self, topic: str, text: str, *, error: bool = False) -> None:
        """Log a condition when it starts or changes, not on every round it lasts."""
        if self._said.get(topic, "") == text:
            return
        self._said[topic] = text
        if text:
            (self._log.error if error else self._log.warning)(text, symbol=self.symbol)

    def _load(self, key: str) -> Any:
        raw = self._state.get(key)
        if raw is None:
            return None
        if not isinstance(raw, dict) or raw.get("v") != STATE_VERSION:
            raise ValueError(f"unsupported {key!r} state version")
        return raw["desks"].get(self._id)

    def _store(self) -> None:
        for key, part in ((INTENTS_KEY, self._intents), (BOOK_KEY, self._book)):
            others = (self._state.get(key) or {}).get("desks", {})
            self._state.set(key, {"v": STATE_VERSION, "desks": {**others, self._id: msgspec.to_builtins(part)}})

    def _save(self) -> bool:
        """Save if the desk changed since the last successful save; a failed one is made up for by the next."""
        self._store()
        payload = (self._state.get(INTENTS_KEY), self._state.get(BOOK_KEY))
        if payload == self._saved:
            return True
        try:
            self._state.save()
        except OSError as exc:
            self._log.error("state could not be saved", symbol=self.symbol, error=str(exc))
            return False
        self._saved = payload
        return True


def _checked_prefix(prefix: str) -> str:
    if not _PREFIX.fullmatch(prefix):
        raise ValueError(f"order id prefix {prefix!r} must match {_PREFIX.pattern}")
    return prefix
