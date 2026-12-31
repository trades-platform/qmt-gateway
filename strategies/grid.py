"""Geometric grid: fixed money per rung, one resting order on each side of the current rung.

Only two numbers describe where the grid stands: the anchor price and a coordinate that moves with fills. Shares held
are never turned back into a rung. The desk owns orders and the holding record, the tracker owns ex-right events; this
module builds the grid, decides what to quote and applies the limits that only make sense for a grid.
"""

from __future__ import annotations

import math
import re
import uuid
from collections.abc import Mapping
from copy import deepcopy
from fractions import Fraction
from typing import Annotated, Any, Literal

import msgspec

from qgw_strategy.api import (
    AccountSnapshot,
    Context,
    InstrumentView,
    OrderView,
    Params,
    QueryFailed,
    QuoteView,
    Side,
    StartSnapshot,
    StateStore,
    Strategy,
    Symbol,
    param_meta,
)
from strategies._common.desk import Desk, DeskOrder, Fill
from strategies._common.exright import ExRightTracker, MergeAck, exchange_day
from strategies._common.ticks import LOT, exact, fee_reserve, floor_lot, order_ticks, to_ticks, to_yuan
from strategies._grid.ladder import MICRO, Binding, Ladder, adopted_pct, down_rungs

GRID_KEY = "grid"
DAY_KEY = "day"
HALT_KEY = "halt"
STATE_VERSION = 1

RETRY_US = 60_000_000  # missing data, and re-pricing a base order that the market left behind
QUOTE_GAP_US = 1_000_000  # quotes trigger a round at most this often
SELL_TAX_BP = 5  # stamp duty; ETFs are exempt, but the grid must pay for itself on stocks too
_DAY = re.compile(r"[0-9]{8}")

_SHAPE_FIELDS = (
    "capital_yuan",
    "grid_bp",
    "rung_pct",
    "max_rungs",
    "base_mode",
    "base_pct",
    "max_pos_pct",
    "anchor_price",
)


# ------------------------------------------------------------------ parameters


class GridParams(Params, frozen=True, kw_only=True):
    account: Annotated[
        str, param_meta(title="交易账户", description="网关逻辑账户编号，须已启用分账", group="primary")
    ]
    symbol: Annotated[
        Symbol, param_meta(title="标的证券代码", description="例如 510300.SH", placeholder="510300.SH")
    ]
    capital_yuan: Annotated[
        float,
        param_meta(title="网格本金（元）", description="每格金额与仓位上限按它计算，不随账户权益变化", unit="元", gt=0),
    ]
    base_mode: Annotated[
        Literal["adopt", "buy"],
        param_meta(
            title="初始库存",
            description="接管：把现有持仓当作库存；买入：先补买到底仓比例",
            options=[("adopt", "接管现有持仓"), ("buy", "买入底仓")],
        ),
    ]
    keep_pct: Annotated[
        Annotated[int, msgspec.Meta(ge=0, le=100)] | None,
        param_meta(title="保底仓位（%）", description="卖出后至少保留的仓位；接管时必须填写，可以填 0"),
    ] = None
    grid_bp: Annotated[int, param_meta(title="格距（基点）", description="300 表示 3%", ge=1, le=5000)] = 300
    rung_pct: Annotated[int, param_meta(title="每格金额占本金（%）", ge=1, le=100)] = 5
    base_pct: Annotated[
        int, param_meta(title="底仓占本金（%）", description="仅买入底仓时使用；常用 20 到 35", ge=0, le=100)
    ] = 20
    max_pos_pct: Annotated[
        int, param_meta(title="总持仓上限（%）", description="持仓市值占本金的上限，只限制买入", ge=1, le=100)
    ] = 75
    max_rungs: Annotated[int, param_meta(title="最多格数", description="锚价上下各多少格", ge=1, le=100)] = 25
    anchor_price: Annotated[
        float, param_meta(title="锚价（元）", description="0 表示取建网时的现价", unit="元", ge=0)
    ] = 0.0
    post_band_bp: Annotated[
        int,
        param_meta(
            title="挂出范围（基点）", description="格线距现价不超过此值才挂单；0 表示越线后才下单", ge=0, le=5000
        ),
    ] = 200
    cooldown_s: Annotated[
        int, param_meta(title="同向冷却（秒）", description="有成交的委托结束后，同方向隔多久再下单", ge=0)
    ] = 60
    max_rungs_per_day: Annotated[int, param_meta(title="每侧每日格数上限", ge=1)] = 4
    reset_seq: Annotated[
        int, param_meta(title="重建序号", description="改变网格参数或解除停机时加一，网格随之重建", ge=0)
    ] = 0
    price_tick: Annotated[
        float,
        param_meta(
            title="最小价位（元）",
            description="合约信息缺失时使用；0 表示只用合约值",
            unit="元",
            group="advanced",
            ge=0,
        ),
    ] = 0.0
    reconcile_s: Annotated[
        int, param_meta(title="核对间隔（秒）", group="advanced", ge=1, le=300)
    ] = 5
    merge_ack_day: Annotated[
        str,
        param_meta(
            title="缩股确认：除权日", description="YYYYMMDD；先调整账本，再填写本项与应得股数", group="advanced"
        ),
    ] = ""
    merge_ack_qty: Annotated[
        Annotated[int, msgspec.Meta(ge=0)] | None,
        param_meta(
            title="缩股确认：应得股数",
            description="本策略按正式公告应得的整数股数，不是账户合计；0 是合法值",
            group="advanced",
        ),
    ] = None


def _check_params(p: GridParams) -> None:
    """Combinations the field limits cannot express. Raises ``ValueError`` before anything is read or cancelled."""
    for name in ("capital_yuan", "anchor_price", "price_tick"):
        if not math.isfinite(getattr(p, name)):
            raise ValueError(f"{name} must be finite")
    if p.base_mode == "adopt" and p.keep_pct is None:
        raise ValueError("keep_pct must be filled in when base_mode is 'adopt'; 0 keeps nothing back")
    for name in ("base_pct", "keep_pct"):
        if (getattr(p, name) or 0) > p.max_pos_pct:
            raise ValueError(f"{name} must not exceed max_pos_pct ({p.max_pos_pct})")
    if p.merge_ack_day and not _DAY.fullmatch(p.merge_ack_day):
        raise ValueError("merge_ack_day must look like 20261231")
    amount = _rung_amount(p)
    fees = 2 * exact(fee_reserve(float(amount))) + amount * SELL_TAX_BP / 10_000
    if amount * p.grid_bp / 10_000 <= fees:
        raise ValueError(f"a rung earns no more than the {float(fees):.2f} yuan it costs to buy and sell it")
    if p.anchor_price > 0:
        down = down_rungs(p.max_rungs, p.max_pos_pct, p.base_pct, p.rung_pct) if p.base_mode == "buy" else 0
        _check_lines(_ladder(p, exact(p.anchor_price), down), p.price_tick)


def _check_lines(ladder: Ladder, tick: float) -> None:
    if ladder.rung_qty(ladder.up) < LOT:
        raise ValueError(
            f"{float(ladder.rung_amount):.2f} yuan per rung buys less than one lot at the top line, "
            f"{float(ladder.line(ladder.up)):.4f}"
        )
    low = -max(ladder.down, 1)
    if tick > 0 and ladder.line(low + 1) - ladder.line(low) < exact(tick):
        raise ValueError(f"neighbouring lines near {float(ladder.line(low)):.4f} are closer than one tick, {tick}")


def _rung_amount(p: GridParams) -> Fraction:
    return exact(p.capital_yuan) * p.rung_pct / 100


def _ladder(p: GridParams, anchor: Fraction, down: int) -> Ladder:
    return Ladder(anchor=anchor, grid_bp=p.grid_bp, rung_amount=_rung_amount(p), down=down, up=p.max_rungs)


def _shape(p: GridParams) -> dict[str, Any]:
    return {name: getattr(p, name) for name in _SHAPE_FIELDS}


# ------------------------------------------------------------------ saved state


class _Grid(msgspec.Struct, kw_only=True):
    v: int = STATE_VERSION
    run: str  # part of every order id, new for each build
    reset_seq: int
    account: str
    symbol: str
    shape: dict[str, Any]
    phase: Literal["building", "running", "halted"] = "building"
    tick: float = 0.0
    anchor: tuple[int, int] | None = None  # exact ratio; None until built
    x: int = 0  # coordinate settled so far, in micro-rungs
    down: int = 0
    start_qty: int = 0  # shares held when the grid was built
    base_stopped: bool = False  # the price got a rung above the anchor while building: buy no more base shares
    carry: int | None = None  # holding record of the grid before, to notice shares that came in during the rebuild
    waiting: str = ""


class _Day(msgspec.Struct, kw_only=True):
    v: int = STATE_VERSION
    day: str = ""
    moved: dict[str, int] = {}  # micro-rungs travelled today, by side
    cool_until: dict[str, int] = {}


class _Scratch:
    """State for observe mode: starts as a copy and is never written back."""

    def __init__(self, data: Mapping[str, Any]) -> None:
        self._data = deepcopy(dict(data))

    @property
    def data(self) -> dict[str, Any]:
        return self._data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._data[key] = value

    def save(self) -> None:
        return None


def _load(state: StateStore, key: str) -> Any:
    raw = state.get(key)
    if raw is not None and (not isinstance(raw, dict) or raw.get("v") != STATE_VERSION):
        raise ValueError(f"unsupported {key!r} state version")
    return raw


# ------------------------------------------------------------------ quoting


def leg_price(side: Side, line: int, quote: QuoteView, tick: float, band_bp: int) -> int | None:
    """Price in ticks to quote a grid line at now, or None to stay out of the market.

    A line the market has crossed is taken at the opposite quote, never at a worse price than the line itself. An
    opposite quote of 0 or none (limit up or down) is not a price: such an order waits for the next quote.
    """
    last, price = exact(quote.last_price), line * exact(tick)
    buying = side == "BUY"
    other = quote.ask1 if buying else quote.bid1
    if other is not None and math.isfinite(other) and other > 0:
        best = order_ticks(side, other, tick)
        if best <= line if buying else best >= line:
            return best
    elif last <= price if buying else last >= price:
        return None
    return line if band_bp and abs(price - last) * 10_000 <= band_bp * last else None


# ------------------------------------------------------------------ strategy


class GridStrategy(Strategy):
    """等比网格：每格固定金额，围绕锚价逐格低买高卖，除权后自动缩放继续运行。"""

    Params = GridParams
    two_sided_orders = True

    def __init__(self) -> None:
        self._ctx: Context
        self._p: GridParams
        self._state: StateStore
        self._tracker: ExRightTracker
        self._desk: Desk | None = None
        self._g: _Grid | None = None
        self._day = _Day()
        self._quote: QuoteView | None = None
        self._inst: InstrumentView | None = None
        self._inst_day = ""
        self._inst_next = 0
        self._limits_day = ""
        self._exright_next = 0
        self._base_sent = 0
        self._busy = False
        self._last_round = 0
        self._need_quote = False  # the last round stopped for want of a quote
        self._idle: dict[Side, int] = {}  # lines waiting for the market to come near
        self._lines_logged = False
        self._said: dict[str, str] = {}

    @property
    def waiting(self) -> str:
        """What the strategy is waiting for, or an empty string while it trades."""
        return self._said.get("waiting", "")

    async def on_start(self, ctx: Context, snapshot: StartSnapshot) -> None:
        p: GridParams = ctx.params
        _check_params(p)
        self._ctx, self._p = ctx, p
        self._observing = ctx.mode == "observe"
        self._state = _Scratch(ctx.state.data) if self._observing else ctx.state
        raw, raw_day = _load(self._state, GRID_KEY), _load(self._state, DAY_KEY)
        self._day = msgspec.convert(raw_day, _Day) if raw_day is not None else _Day()
        self._tracker = ExRightTracker(self._state)
        if raw is not None:
            self._resume(msgspec.convert(raw, _Grid))
        await ctx.broker.subscribe([p.symbol])
        ctx.call_every(p.reconcile_s, "grid")
        await self._round()

    async def on_quote(self, ctx: Context, quote: QuoteView) -> None:
        if quote.symbol != self._p.symbol:
            return
        self._quote = quote
        if self._need_quote or (
            ctx.now_us() - self._last_round >= QUOTE_GAP_US
            and self._usable_quote() is not None
            and any(self._price_for(side, line) is not None for side, line in self._idle.items())
        ):
            await self._round()

    async def on_timer(self, ctx: Context, name: str) -> None:
        await self._round()

    async def on_order(self, ctx: Context, order: OrderView) -> None:
        await self._round()

    async def on_resync(self, ctx: Context, account: str, next_seq: int, reason: str) -> None:
        if account == self._p.account:
            await self._round()

    # ---- start, resume, rebuild

    def _resume(self, g: _Grid) -> None:
        p = self._p
        if (g.account, g.symbol) != (p.account, p.symbol):
            raise ValueError(
                f"this strategy's state belongs to {g.symbol} on {g.account}; use a new strategy for "
                f"{p.symbol} on {p.account}"
            )
        if p.reset_seq < g.reset_seq:
            raise ValueError(f"reset_seq went back from {g.reset_seq} to {p.reset_seq}")
        changed = [name for name, value in _shape(p).items() if g.shape.get(name) != value]
        if changed and p.reset_seq == g.reset_seq:
            raise ValueError(f"{', '.join(changed)} changed; raise reset_seq above {g.reset_seq} to rebuild the grid")
        self._g = g
        if not self._observing:
            self._desk = self._open_desk(g)
        if p.reset_seq > g.reset_seq:
            self._rebuild(g)

    def _rebuild(self, old: _Grid) -> None:
        g = self._g = self._new_grid()
        self._ctx.log.warning("rebuilding the grid", symbol=g.symbol, reset_seq=g.reset_seq, last_phase=old.phase)
        if self._desk is not None:
            g.carry = self._desk.book_qty if old.anchor is not None else None
            self._desk.reset(_prefix(g))
        self._state.set(HALT_KEY, None)
        self._store()

    def _new_grid(self) -> _Grid:
        p = self._p
        return _Grid(
            run=uuid.uuid4().hex[:12], reset_seq=p.reset_seq, account=p.account, symbol=p.symbol, shape=_shape(p)
        )

    def _open_desk(self, g: _Grid) -> Desk:
        return Desk(
            self._ctx,
            account=g.account,
            symbol=g.symbol,
            prefix=_prefix(g),
            on_fill=self._on_fill,
            on_drift=self._on_drift,
        )

    async def _first_start(self) -> str:
        """Nothing is saved. A live strategy with past orders has lost its state and must not start over by itself."""
        p, lost = self._p, False
        if self._ctx.mode == "live":
            try:
                lost = await self._ctx.broker.has_order_history(p.account)
            except QueryFailed as exc:
                return f"past orders could not be looked up: {exc}"
        g = self._g = self._new_grid()
        self._store()
        if not self._observing:
            self._desk = self._open_desk(g)
            if lost:
                detail = f"no saved grid, but past orders exist; raise reset_seq above {g.reset_seq} to build a new one"
                await self._desk.halt("state_missing", detail)
        return ""

    # ---- callbacks of desk and tracker: only state, the desk saves right after them

    def _on_fill(self, fill: Fill) -> None:
        g = self._g
        assert g is not None
        if fill.binding["kind"] == "base":
            self._ctx.log.info("base shares bought", symbol=g.symbol, shares=fill.qty)
            return
        leg = msgspec.convert(fill.binding["leg"], Binding)
        step = leg.moved(fill.total) - leg.moved(fill.total - fill.qty)
        g.x += step
        self._day.moved[fill.side] = self._day.moved.get(fill.side, 0) + abs(step)
        self._day.cool_until[fill.side] = self._ctx.now_us() + self._p.cooldown_s * 1_000_000
        self._ctx.log.info(
            "rung settled", symbol=g.symbol, side=fill.side, shares=fill.qty, target=leg.target, position=_rungs(g.x)
        )
        self._store()

    def _on_drift(self, shares: int, day: str) -> None:
        self._tracker.absorb(self._p.symbol, shares, day)

    # ---- one round

    async def _round(self) -> None:
        if self._busy:
            return  # the broker reported an order while a call that caused it is still running
        self._busy = True
        try:
            self._need_quote, self._idle = False, {}
            self._last_round = self._ctx.now_us()
            reason = await self._advance()
        finally:
            self._busy = False
        if self._note("waiting", reason) and self._g is not None:
            self._g.waiting = reason
            self._store()
            self._save()

    async def _advance(self) -> str:
        """Work through the conditions for trading in order; returns the first one not met."""
        if self._g is None:
            blocked = await self._first_start()
            if blocked:
                return blocked
        g = self._g
        assert g is not None
        snapshot = await self._account()
        if isinstance(snapshot, str):
            return snapshot
        day = self._ctx.broker.trading_day()
        if self._day.day != day:
            self._day.day, self._day.moved = day, {}
            self._store()
        held = _held(snapshot, g.symbol)
        if g.carry is not None:
            if held != g.carry:
                self._tracker.absorb(g.symbol, held - g.carry, day)
            g.carry = None
            self._store()

        blocked = await self._resolve_tick(g, day) or await self._check_exright(g, snapshot, day)
        if blocked:
            if self._desk is not None and self._desk.orders:
                await self._desk.cancel_all()
            return blocked
        quote = self._usable_quote()
        if quote is None:
            self._need_quote = True
            return "no current quote"
        if not self._observing and self._ctx.market_phase() != "CONTINUOUS":
            return "outside continuous trading"
        if g.anchor is None:
            self._build(g, quote, held)
        elif self._observing and not self._lines_logged:
            self._log_lines(g, held)
        if g.phase == "building":
            blocked = await self._buy_base(g, snapshot, quote)
            if blocked and not self._observing:
                return blocked
        await self._quote_legs(g, snapshot, quote)
        return self._halted()

    async def _account(self) -> AccountSnapshot | str:
        if self._desk is None:
            return await self._observed_account()
        r = await self._desk.reconcile()
        halted = self._halted()
        if halted or not r.ready or r.snapshot is None:
            return halted or r.reason
        return r.snapshot

    async def _observed_account(self) -> AccountSnapshot | str:
        broker, account = self._ctx.broker, self._p.account
        try:
            asset, positions = await broker.asset(account), await broker.positions(account)
        except QueryFailed as exc:
            return f"account could not be read: {exc}"
        return AccountSnapshot(
            account=account,
            asset=asset,
            positions=tuple(positions),
            unproven=(),
            frozen=(),
            trading_day=broker.trading_day(),
            ready=asset.ready,
            not_ready_reason=asset.not_ready_reason,
            watermark=0,
            version=0,
            ts_us=asset.ts_us,
        )

    def _halted(self) -> str:
        g, halted = self._g, self._desk.halted if self._desk is not None else None
        if g is None or halted is None:
            return ""
        if g.phase != "halted":
            g.phase = "halted"
            self._state.set(
                HALT_KEY, {"v": STATE_VERSION, "reason": halted[0], "detail": halted[1], "reset_seq": g.reset_seq}
            )
            self._store()
            self._save()
        return f"halted ({halted[0]}): {halted[1]}"

    async def _resolve_tick(self, g: _Grid, day: str) -> str:
        p, now = self._p, self._ctx.now_us()
        known = self._inst is not None and self._inst_day == day and _positive(self._inst.price_tick)
        if not known and now >= self._inst_next:
            self._inst_next = now + RETRY_US
            try:
                self._inst, self._inst_day = await self._ctx.broker.instrument(g.symbol, fresh=True), day
            except QueryFailed as exc:
                self._note("instrument", f"instrument could not be read: {exc}")
        if self._inst is None or self._inst_day != day:
            return "instrument details are not available yet"
        listed = self._inst.price_tick if _positive(self._inst.price_tick) else None
        if listed and p.price_tick and exact(listed) != exact(p.price_tick):
            self._note(
                "tick", f"using the instrument's price tick {listed}, not the parameter {p.price_tick}", warn=True
            )
        tick = listed or p.price_tick
        if not tick:
            return "price tick is unknown; fill in price_tick or wait for the instrument to provide it"
        if tick != g.tick:
            g.tick = tick
            self._store()
        return ""

    async def _check_exright(self, g: _Grid, snapshot: AccountSnapshot, day: str) -> str:
        """Today's ex-right check. All of the judgement is the tracker's; the grid only rescales its anchor."""
        p, tracker, now = self._p, self._tracker, self._ctx.now_us()
        status = tracker.status(g.symbol, day)
        quote = self._usable_quote()
        if status.trading == "wait" and (quote is None or quote.exch_ts_us is None):
            self._need_quote = True
            return "no quote with today's exchange time yet"
        # "no_buy" too: the look-up of shares due may have failed. The tracker does not repeat one that succeeded.
        if status.trading != "open" and now >= self._exright_next:
            self._exright_next = now + RETRY_US
            status = await tracker.check(
                self._ctx.broker,
                g.symbol,
                quote=quote,
                tick=g.tick,
                snapshot=snapshot,
                book_qty=self._desk.book_qty if self._desk is not None else _held(snapshot, g.symbol),
                ack=MergeAck(p.merge_ack_day, p.merge_ack_qty) if p.merge_ack_day else None,
            )
            if status.ratio is not None:
                self._rescale(g, status.ratio)
                tracker.mark_applied(g.symbol, status.ratio)
                status = tracker.status(g.symbol, day)
            self._store()
            self._save()
        if status.trading == "wait":
            if self._ctx.market_phase() == "CONTINUOUS" and self._said.get("exright") != day:
                self._said["exright"] = day
                self._ctx.log.error("ex-right check is holding up trading", symbol=g.symbol, reason=status.reason)
            return status.reason
        if self._limits_day != day:
            # The copy read before the check may still carry yesterday's limit prices.
            try:
                self._inst = await self._ctx.broker.instrument(g.symbol, fresh=True)
            except QueryFailed as exc:
                return f"limit prices could not be read: {exc}"
            self._limits_day = day
        return ""

    def _rescale(self, g: _Grid, ratio: Fraction) -> None:
        if g.anchor is None:
            return  # an anchor taken from now on already is at the new price level
        anchor = Fraction(*g.anchor) * ratio
        g.anchor = anchor.as_integer_ratio()
        self._ctx.log.warning(
            "anchor rescaled after an ex-right event",
            symbol=g.symbol,
            ratio=float(ratio),
            anchor=float(anchor),
            keep_shares=math.ceil(self._keep_shares(anchor)),
        )

    # ---- building

    def _build(self, g: _Grid, quote: QuoteView, held: int) -> None:
        p = self._p
        anchor = exact(p.anchor_price) if p.anchor_price > 0 else exact(quote.last_price)
        owned = held + (self._pending() or 0)
        share = Fraction(p.base_pct)
        if p.base_mode == "adopt":
            share = adopted_pct(owned, anchor, exact(p.capital_yuan), p.max_pos_pct)
        down = down_rungs(p.max_rungs, p.max_pos_pct, share, p.rung_pct)
        ladder = _ladder(p, anchor, down)
        _check_lines(ladder, g.tick)
        g.anchor, g.down, g.x, g.start_qty = anchor.as_integer_ratio(), down, 0, held
        g.phase = "running" if p.base_mode == "adopt" else "building"
        self._store()
        self._save()
        self._log_lines(g, held)

    def _log_lines(self, g: _Grid, held: int) -> None:
        """Every line as [rung, price, shares]."""
        self._lines_logged = True
        ladder = self._grid_ladder(g)

        def lines(side: Side, rungs: range) -> list[list[float]]:
            return [[j, to_yuan(ladder.line_ticks(side, j, g.tick), g.tick), ladder.rung_qty(j)] for j in rungs]

        self._ctx.log.info(
            "grid lines",
            symbol=g.symbol,
            anchor=float(ladder.anchor),
            position=_rungs(g.x),
            rung_yuan=float(ladder.rung_amount),
            held=held,
            keep_shares=math.ceil(self._keep_shares(ladder.anchor)),
            buy_lines=lines("BUY", range(-1, -ladder.down - 1, -1)),
            sell_lines=lines("SELL", range(1, ladder.up + 1)),
        )

    async def _buy_base(self, g: _Grid, snapshot: AccountSnapshot, quote: QuoteView) -> str:
        """Buy what is missing of the base, one order at a time; returns "" once the grid may start."""
        p, ladder = self._p, self._grid_ladder(g)
        orders = self._desk.orders if self._desk is not None else []
        above = ladder.line(1)
        pending = self._pending()
        owned = _held(snapshot, g.symbol) + (pending or 0)
        short = floor_lot(exact(p.capital_yuan) * p.base_pct / 100 / ladder.anchor) - owned
        missing = floor_lot(short)
        if exact(quote.last_price) >= above and not g.base_stopped:
            g.base_stopped = True
            self._store()
            self._save()
        if g.base_stopped or missing < LOT:
            if orders:
                await self._cancel(orders[0])
                return "waiting for the base order to end"
            if missing >= LOT:
                self._ctx.log.warning(
                    "price is a rung above the anchor, starting with fewer base shares",
                    symbol=g.symbol,
                    held=owned,
                    missing=missing,
                )
            g.phase = "running"
            self._store()
            self._save()
            return ""
        if orders:
            # Shares that came in since it was sent, such as a late fill of an earlier order, may leave less to buy.
            left, sent_at = orders[0].qty - orders[0].filled, orders[0].price
            if left > short or not self._within_limit(owned, left, exact(sent_at), sent_at):
                await self._cancel(orders[0])
                return "replacing a base order that has become too large"
        if pending is None:
            return "shares due are undetermined, not buying the base"
        ask = quote.ask1
        if ask is None or not _positive(ask) or exact(ask) >= above:
            return "no ask price to buy the base at"
        if orders:
            stale = self._ctx.now_us() - self._base_sent >= RETRY_US
            if stale and exact(ask) > exact(orders[0].price):
                await self._cancel(orders[0])
            return "buying the base"
        price = to_yuan(to_ticks(ask, g.tick, "down"), g.tick)
        qty = min(missing, self._affordable(snapshot, price), self._room(snapshot, quote, price))
        if qty < LOT:
            return "not enough cash or room to buy the base"
        self._base_sent = self._ctx.now_us()
        return await self._send("BUY", qty, price, quote, {"kind": "base"}) or "buying the base"

    # ---- trading

    async def _quote_legs(self, g: _Grid, snapshot: AccountSnapshot, quote: QuoteView) -> None:
        ladder, one_at_a_time = self._grid_ladder(g), self._p.post_band_bp == 0
        orders = {o.side: o for o in self._desk.orders} if self._desk is not None else {}
        if not orders:
            snapped = ladder.snap(g.x)
            if snapped != g.x:
                self._ctx.log.info("remainder below a lot dropped", symbol=g.symbol, position=_rungs(snapped))
                g.x = snapped
                self._store()
        sides: tuple[Side, Side] = ("SELL", "BUY")
        legs = {side: ladder.plan(side, g.x) for side in sides}
        lines = {side: ladder.line_ticks(side, leg.target, g.tick) for side, leg in legs.items() if leg is not None}
        for side, order in orders.items():
            leg = legs[side]
            other: Side = "BUY" if side == "SELL" else "SELL"
            turned = one_at_a_time and other in lines and self._price_for(other, lines[other]) is not None
            # A late fill of an earlier order moves the coordinate under this one: filled up, it could leave the grid.
            end = g.x + msgspec.convert(order.binding["leg"], Binding).moved(order.qty)
            outside = end < -ladder.down * MICRO if side == "BUY" else end > ladder.up * MICRO
            if leg is None or order.binding["leg"]["target"] != leg.target or turned or outside:
                await self._cancel(order)
        for side in sides:
            leg = legs[side]
            if leg is None or side in orders:
                continue
            price = self._price_for(side, lines[side])
            if price is None or (one_at_a_time and orders):
                self._idle[side] = lines[side]
                continue
            yuan = to_yuan(price, g.tick)
            qty = self._leg_qty(g, side, min(leg.full, ladder.rung_qty(leg.target)), yuan, snapshot, quote)
            if isinstance(qty, str):
                self._note(side, f"{side} at {yuan} held back: {qty}")
                continue
            blocked = await self._send(side, qty, yuan, quote, {"kind": "rung", "leg": msgspec.to_builtins(leg)})
            self._note(side, f"{side} at {yuan} not placed: {blocked}" if blocked else "")
            if one_at_a_time:
                return

    def _leg_qty(
        self, g: _Grid, side: Side, full: int, price: float, snapshot: AccountSnapshot, quote: QuoteView
    ) -> int | str:
        """Shares to send for a planned leg, or why it has to wait."""
        # Coordinate steps are cut off to whole micro-rungs, so four rungs in small fills add up to slightly less.
        if self._day.moved.get(side, 0) + 100 >= self._p.max_rungs_per_day * MICRO:
            return "daily rung limit reached"
        if self._ctx.now_us() < self._day.cool_until.get(side, 0):
            return "cooling down"
        if side == "SELL":
            held = next((p for p in snapshot.positions if p.symbol == g.symbol), None)
            if held is None:
                return "no shares to spare"
            spare = floor_lot(held.total_qty - self._keep_shares(self._grid_ladder(g).anchor))
            qty = min(full, floor_lot(held.free_sellable_qty), spare)
            return qty if qty >= LOT else "no shares to spare"
        if self._pending() is None:
            return "shares due are undetermined"
        qty = min(full, self._affordable(snapshot, price))
        if qty < LOT:
            return "not enough cash"
        return qty if qty <= self._room(snapshot, quote, price) else "position limit reached"

    async def _send(self, side: Side, qty: int, price: float, quote: QuoteView, binding: dict[str, Any]) -> str:
        g = self._g
        assert g is not None and self._inst is not None
        if self._desk is None:
            self._note(f"observe {side}", f"would place {side} {qty} at {price}")
            return ""
        placed = await self._desk.place(
            side,
            qty,
            price,
            tick=g.tick,
            instrument=self._inst,
            last_price=quote.last_price,
            binding=binding,
        )
        if placed.cid is not None:
            self._ctx.log.info("order placed", symbol=g.symbol, side=side, qty=qty, price=price, cid=placed.cid)
        return placed.reason

    async def _cancel(self, order: DeskOrder) -> None:
        if self._desk is not None and order.state != "cancelling":
            self._ctx.log.info("cancelling order", symbol=self._p.symbol, side=order.side, cid=order.cid)
        if self._desk is not None:
            await self._desk.cancel(order.cid)

    # ---- small helpers

    def _grid_ladder(self, g: _Grid) -> Ladder:
        assert g.anchor is not None
        return _ladder(self._p, Fraction(*g.anchor), g.down)

    def _keep_shares(self, anchor: Fraction) -> Fraction:
        return exact(self._p.capital_yuan) * (self._p.keep_pct or 0) / 100 / anchor

    def _pending(self) -> int | None:
        return self._tracker.status(self._p.symbol, self._ctx.broker.trading_day()).pending_shares

    def _affordable(self, snapshot: AccountSnapshot, price: float) -> int:
        cash = exact(snapshot.asset.free_cash)
        qty = floor_lot(cash / exact(price))
        while qty > 0 and qty * exact(price) + exact(fee_reserve(qty * price)) > cash:
            qty -= LOT
        return qty

    def _room(self, snapshot: AccountSnapshot, quote: QuoteView, price: float) -> int:
        """Shares that can be added before everything owned, shares still due included, reaches the position limit."""
        worth = max(exact(quote.last_price), exact(price))
        owned = _held(snapshot, self._p.symbol) + (self._pending() or 0)
        qty = floor_lot(self._position_limit() / worth - owned)
        while qty > 0 and not self._within_limit(owned, qty, worth, price):
            qty -= LOT
        return qty

    def _within_limit(self, owned: int, qty: int, worth: Fraction, price: float) -> bool:
        return (owned + qty) * worth + exact(fee_reserve(qty * price)) <= self._position_limit()

    def _position_limit(self) -> Fraction:
        return exact(self._p.capital_yuan) * self._p.max_pos_pct / 100

    def _usable_quote(self) -> QuoteView | None:
        q = self._quote
        if q is None or q.stale or not _positive(q.last_price):
            return None
        return q if exchange_day(q.exch_ts_us or q.ts_us) == self._ctx.broker.trading_day() else None

    def _price_for(self, side: Side, line: int) -> int | None:
        q, g = self._quote, self._g
        if q is None or g is None:
            return None
        return leg_price(side, line, q, g.tick, self._p.post_band_bp)

    def _note(self, topic: str, text: str, *, warn: bool = False) -> bool:
        """Log ``text`` if it differs from what was last said about ``topic``; True if it does."""
        if self._said.get(topic, "") == text:
            return False
        self._said[topic] = text
        if text:
            (self._ctx.log.warning if warn else self._ctx.log.info)(text, symbol=self._p.symbol, about=topic)
        return True

    def _store(self) -> None:
        if self._g is not None:
            self._state.set(GRID_KEY, msgspec.to_builtins(self._g))
        self._state.set(DAY_KEY, msgspec.to_builtins(self._day))

    def _save(self) -> None:
        """A failure needs no handling: the desk sends nothing before a save of everything has succeeded."""
        try:
            self._state.save()
        except OSError as exc:
            self._ctx.log.error("state could not be saved", symbol=self._p.symbol, error=str(exc))


def _prefix(g: _Grid) -> str:
    return f"g-{g.run}"


def _rungs(x: int) -> float:
    return x / MICRO


def _held(snapshot: AccountSnapshot, symbol: str) -> int:
    return sum(p.total_qty for p in snapshot.positions if p.symbol == symbol)


def _positive(value: float | None) -> bool:
    return value is not None and math.isfinite(value) and value > 0
