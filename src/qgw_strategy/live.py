"""Live Gateway adapter — THE ONLY module in ``qgw_strategy`` allowed to import ``qmt_gateway.sdk`` (R§6.1, §8, B7).

Provides:
- ``GenerationVar`` (``contextvars.ContextVar``): binds ``(takeover_id, round)`` captured at signal enqueue time so
  stale callbacks executing after a round change are rejected with ``NotLive``;
- ``LiveClientBridge``: wraps ``GatewayClient`` with fast-fail ``last_end`` polling, ``get_session_policy``,
  paginated ``after_uid`` ascending ``query_orders``, multi-batch ``confirm_takeover`` (``unresolved_total``),
  and transparent unshared (paper/observe) vs ``shared`` (``get_allocation`` + 5s ``owner_version`` poll) switching!
"""

from __future__ import annotations

import asyncio
import contextvars
import datetime
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from qmt_gateway.sdk import (
    ClientHandlers,
    ClientState,
    EndInfo,
    GatewayClient,
    GatewayError,
    GetAllocationResultDTO,
    GetSessionPolicyResultDTO,
    NbEvent,
    OrderBiz,
    OrderSnapshot,
    OrderState,
    PriceType,
    QueryOrdersResultDTO,
    QuoteSnapshot,
    SeqStoreError,
    SeqStoreFailedError,
    SessionInfo,
    TakeoverUnresolvedItemDTO,
)

from qgw_strategy import _money
from qgw_strategy.api import (
    MAX_BARS_BATCH_SYMBOLS,
    MAX_QUERY_CIDS,
    AccountSnapshot,
    AssetView,
    Bar,
    BrokerAdapter,
    CorporateActionView,
    DividendType,
    FreezeView,
    InstrumentView,
    MarketPhase,
    NotLive,
    OrderNotSent,
    OrderOutcomeUnknown,
    OrderQueryResult,
    OrderRef,
    OrderRejected,
    OrderView,
    PositionView,
    QueryFailed,
    QuoteView,
    RiskPausedError,
    SessionGeneration,
    Side,
    StartSnapshot,
    UnprovenView,
)
from qgw_strategy.statedb import IntentRecord

OPEN_ORDER_STATES: tuple[OrderState, ...] = (
    OrderState.SUBMITTING,
    OrderState.SUBMITTED,
    OrderState.ACCEPTED,
    OrderState.PARTIALLY_FILLED,
    OrderState.CANCEL_PENDING,
    OrderState.UNKNOWN,
)

_RISK_PAUSE_PREFIXES = ("E_RISK_", "E_PAUSED", "E_GLOBAL_PAUSED", "E_ACCOUNT_PAUSED", "E_STRATEGY_PAUSED")
_NOT_LIVE_CODES = frozenset(
    {"E_TAKEOVER_PENDING", "E_SESSION_CLOSED", "E_SESSION_REPLACED", "E_ACCOUNT_NOT_READY", "E_AGENT_OFFLINE"}
)

_EXCHANGE_TZ = datetime.timezone(datetime.timedelta(hours=8))
_DAILY_OR_LONGER = frozenset({"1d", "1w", "1mon", "1q", "1hy", "1y"})
_OPEN_ORDERS_READ_ATTEMPTS = 3

# ContextVar set by Host serial worker before invoking strategy callback: (takeover_id, round)
current_generation_var: contextvars.ContextVar[tuple[str, int] | None] = contextvars.ContextVar(
    "qgw_strategy_generation", default=None
)


# ------------------------------------------------------------------ IntentStore protocol


class IntentStore(Protocol):
    def append_sync(self, rec: IntentRecord) -> None: ...
    def load_all(self) -> list[IntentRecord]: ...
    def compact_atomic(self, keep: Sequence[IntentRecord]) -> None: ...


# ------------------------------------------------------------------ Converters


@contextmanager
def _query_errors() -> Iterator[None]:
    try:
        yield
    except GatewayError as exc:
        raise QueryFailed(exc.code, exc.msg) from exc


def _outcome_unknown(exc: GatewayError) -> bool:
    return exc.code == "E_TIMEOUT" or (isinstance(exc.data, Mapping) and exc.data.get("outcome") == "unknown")


def _bar_end_us(raw: Any, period: str) -> int:
    """Bar end time from a table index: ``YYYYMMDD``, ``YYYYMMDDHHMMSS``, epoch ms or epoch us (str or int).

    Returns 0 when unrecognized, including a bare date on an intraday bar, which does not identify the bar.
    """
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        return 0
    digits = str(raw).strip()
    if not (digits.isascii() and digits.isdigit()):
        return 0
    daily = period in _DAILY_OR_LONGER
    try:
        if len(digits) == 8 and daily:
            dt = datetime.datetime.strptime(digits, "%Y%m%d")
        elif len(digits) == 14:
            dt = datetime.datetime.strptime(digits, "%Y%m%d%H%M%S")
        elif len(digits) in (13, 16):
            us = int(digits) * (1000 if len(digits) == 13 else 1)
            if not daily:
                return us
            dt = datetime.datetime.fromtimestamp(us // 1_000_000, tz=_EXCHANGE_TZ)
        else:
            return 0
    except (ValueError, OverflowError, OSError):
        return 0
    dt = dt.replace(tzinfo=_EXCHANGE_TZ)
    if daily:
        dt = dt.replace(hour=15, minute=0, second=0)
    return max(0, int(dt.timestamp()) * 1_000_000)


def _order_snapshot_to_view(o: OrderSnapshot) -> OrderView:
    side: Side = "SELL" if str(o.side.value) == "SELL" else "BUY"
    unproven = int(getattr(o, "unproven_qty", 0) or 0)
    return OrderView(
        order_uid=o.order_uid,
        account=o.account_id,
        cid=o.client_order_id,
        symbol=o.symbol,
        side=side,
        qty=o.qty,
        price=_money.e4_to_yuan(o.price_e4),
        state=o.state.value,
        filled_qty=o.filled_qty,
        filled_amount=_money.e4_to_yuan(o.filled_amount_e4),
        unproven_qty=unproven,
        broker_order_id=o.broker_order_id,
        reject_code=o.reject_code,
        created_us=o.created_us,
        updated_us=o.updated_us,
    )


def _quote_snapshot_to_view(q: QuoteSnapshot) -> QuoteView:
    # No depth ([]) maps to None (match on last price); 0 is a real level, e.g. no asks at limit-up.
    bid1 = q.bid_px_e4[0] if q.bid_px_e4 else None
    ask1 = q.ask_px_e4[0] if q.ask_px_e4 else None
    bid1_vol = q.bid_vol[0] if q.bid_vol else 0
    ask1_vol = q.ask_vol[0] if q.ask_vol else 0
    return QuoteView(
        symbol=q.symbol,
        last_price=_money.e4_to_yuan(q.last_e4 or 0),
        bid1=_money.e4_to_yuan(bid1) if bid1 is not None else None,
        ask1=_money.e4_to_yuan(ask1) if ask1 is not None else None,
        bid1_vol=bid1_vol,
        ask1_vol=ask1_vol,
        volume=q.volume or 0,
        amount=_money.e4_to_yuan(q.amount_e4 or 0),
        ts_us=(q.exch_ts_ms * 1000) if q.exch_ts_ms > 0 else q.recv_us,
        source=q.source or "qmt",
        stale=q.stale,
        pre_close=_money.e4_to_yuan(q.pre_close_e4) if q.pre_close_e4 is not None and q.pre_close_e4 > 0 else None,
        exch_ts_us=q.exch_ts_ms * 1000 if q.exch_ts_ms > 0 else None,
        recv_ts_us=q.recv_us if q.recv_us > 0 else None,
    )


def _open_order_views(page: QueryOrdersResultDTO) -> list[OrderView]:
    views = [_order_snapshot_to_view(o) for o in page.orders]
    return [v for v in views if not v.is_terminal or v.unproven_qty > 0]


def _watermark(page: QueryOrdersResultDTO, account: str) -> int | None:
    as_of = page.as_of.get(account) if page.as_of else None
    return as_of.owner_seq if as_of is not None else None


def _allocation_asset(account: str, dto: GetAllocationResultDTO) -> AssetView:
    return AssetView(
        account=account,
        cash=_money.e4_to_yuan(dto.cash_e4),
        reserved_cash=_money.e4_to_yuan(dto.reserved_cash_e4),
        free_cash=_money.e4_to_yuan(dto.free_cash_e4),
        owner_version=dto.owner_version,
        ready=dto.ready,
        not_ready_reason=dto.not_ready_reason,
        ts_us=dto.ts_us,
    )


def _allocation_positions(account: str, dto: GetAllocationResultDTO) -> list[PositionView]:
    return [
        PositionView(
            account=account,
            symbol=p.symbol,
            total_qty=p.total_qty,
            sellable_qty=p.sellable_qty,
            reserved_sell_qty=p.reserved_sell_qty,
            free_sellable_qty=p.free_sellable_qty,
            cost=_money.e4_to_yuan(p.cost_e4),
            cost_price=_money.e4_to_yuan(p.cost_e4 // p.total_qty) if p.total_qty > 0 else None,
        )
        for p in dto.positions
    ]


def _unshared_asset_to_view(account: str, res: Any) -> AssetView:
    if res.stock is not None:
        avail_c = res.stock.available_cash_e4 or 0
        froz_c = res.stock.frozen_cash_e4 or 0
        return AssetView(
            account=account,
            cash=_money.e4_to_yuan(avail_c + froz_c),
            reserved_cash=_money.e4_to_yuan(froz_c),
            free_cash=_money.e4_to_yuan(avail_c),
            ready=not bool(res.stale),
            ts_us=res.stock.obs_us,
        )
    if res.credit is not None:
        avail_cr = res.credit.available_cash_e4 or 0
        return AssetView(
            account=account,
            cash=_money.e4_to_yuan(avail_cr),
            free_cash=_money.e4_to_yuan(avail_cr),
            ready=not bool(res.stale),
            ts_us=res.credit.obs_us,
        )
    return AssetView(account=account, cash=0.0, ready=False)


def _unshared_positions_to_views(account: str, positions: Sequence[Any]) -> list[PositionView]:
    return [
        PositionView(
            account=account,
            symbol=p.symbol,
            total_qty=p.total_qty,
            sellable_qty=p.available_qty,
            reserved_sell_qty=max(0, p.total_qty - p.available_qty),
            free_sellable_qty=p.available_qty,
            cost=_money.e4_to_yuan(p.cost_price_e4 * p.total_qty) if p.cost_price_e4 is not None else 0.0,
            cost_price=_money.e4_to_yuan(p.cost_price_e4) if p.cost_price_e4 is not None else None,
        )
        for p in positions
    ]


def _parse_hhmm(hhmm: str) -> int:
    hh, mm = hhmm.strip().split(":", 1)
    return int(hh) * 60 + int(mm)


def _in_windows(minutes: int, windows: Sequence[str], *, right_open: bool) -> bool:
    for w_str in windows:
        if "-" not in w_str:
            continue
        s_s, e_s = w_str.split("-", 1)
        s, e = _parse_hhmm(s_s), _parse_hhmm(e_s)
        if right_open:
            if s <= minutes < e:
                return True
        else:
            if s <= minutes <= e:
                return True
    return False


# ------------------------------------------------------------------ Policy snapshot wrapper (zero sdk leak to host!)


@dataclass(frozen=True, slots=True)
class SessionPolicyView:
    cancel_on_disconnect: bool
    disconnect_grace_ms: int
    duplicate_session: str
    takeover_required: bool
    managed: bool
    session_guard: str
    account_modes: Mapping[str, str]  # acc -> "shared" | "none" ("exclusive" only from older gateways)
    account_self_trade: Mapping[str, bool]
    daily_actions_limited: Mapping[str, bool]
    trading_day: str
    is_trading_day: bool | None
    order_windows: tuple[str, ...]
    no_cancel_windows: tuple[str, ...]
    calendar_ts_us: int
    config_rev: int | None
    config: Mapping[str, Any] | None
    account_alloc_states: Mapping[str, str | None] = field(default_factory=dict)  # None from older gateways


@dataclass(frozen=True, slots=True)
class LiveSessionView:
    gateway_id: str
    seq_epoch: str
    session_id: str
    accounts: tuple[str, ...]
    can_trade: bool
    observe_all: bool
    gen: int
    config_rev: int | None = None


@dataclass(frozen=True, slots=True)
class LiveEndView:
    reason: str
    category: str
    code: str | None
    detail: str | None
    field: str | None
    gen: int


@dataclass(frozen=True, slots=True)
class ReconcileOutcome:
    accepted: bool
    reason: str | None
    takeover_id: str
    round: int
    snapshot: StartSnapshot | None
    owner_seqs: Mapping[str, int]
    unresolved_cids: tuple[str, ...] = ()


# ------------------------------------------------------------------ GatewayBroker + LiveClientBridge


class GatewayBroker(BrokerAdapter):
    """Live ``BrokerAdapter`` over ``GatewayClient`` with generation binding and shared-account 5s poller."""

    def __init__(
        self,
        *,
        client: GatewayClient,
        strategy_id: str,
        intent_log: IntentStore,
        on_resync_request: Callable[[], None] | None = None,
    ) -> None:
        self._client = client
        self._on_resync_request = on_resync_request
        self._sid = strategy_id
        self._intent_log = intent_log
        self._live = False
        self._resync_required = False
        self._takeover_id: str | None = None
        self._round: int = 0
        self._confirmed_epoch: str = ""
        self._policy: SessionPolicyView | None = None
        self._alloc_cache: dict[str, GetAllocationResultDTO] = {}
        self._alloc_poll_task: asyncio.Task[None] | None = None
        self._account_ready_map: dict[str, bool] = {}

    @property
    def live(self) -> bool:
        return self._live and not self._resync_required

    @property
    def current_generation(self) -> tuple[str, int] | None:
        if self._takeover_id is None:
            return None
        return (self._takeover_id, self._round)

    @property
    def resync_required(self) -> bool:
        return self._resync_required

    def set_policy(self, pol: SessionPolicyView) -> None:
        self._policy = pol

    def mark_resync_required(self) -> None:
        self._resync_required = True
        self._live = False

    def session_generation(self) -> SessionGeneration:
        # The epoch belongs to the confirmed takeover, so a reconnect in progress never yields a mixed pair.
        if self._takeover_id is not None:
            return SessionGeneration(
                seq_epoch=self._confirmed_epoch, takeover_id=self._takeover_id, round=self._round
            )
        si = self._client.session_info
        return SessionGeneration(seq_epoch=si.seq_epoch if si is not None else "")

    def request_resync(self) -> None:
        if self._on_resync_request is None:
            raise NotImplementedError("request_resync needs a strategy host")
        if self._takeover_id is None:
            raise NotLive("no confirmed takeover to renew")
        self.mark_resync_required()
        self._on_resync_request()

    def set_confirmed(self, takeover_id: str, round_num: int, *, seq_epoch: str) -> None:
        self._takeover_id = takeover_id
        self._round = round_num
        self._confirmed_epoch = seq_epoch
        self._resync_required = False
        self._live = True

    def set_not_live(self) -> None:
        self._live = False

    def update_account_readiness(self, account_id: str, ready: bool) -> None:
        self._account_ready_map[account_id] = ready

    def is_shared_account(self, account_id: str) -> bool:
        if self._policy is None:
            return False
        return self._policy.account_modes.get(account_id) == "shared"

    def is_trading_day(self) -> bool | None:
        return self._policy.is_trading_day if self._policy is not None else None

    def trading_day(self) -> str:
        return self._policy.trading_day if self._policy is not None else time.strftime("%Y%m%d")

    def market_phase(self, now_dt: datetime.datetime | None = None) -> MarketPhase:
        if self._policy is None:
            return "UNKNOWN"
        if self._policy.is_trading_day is None:
            return "UNKNOWN"
        if self._policy.is_trading_day is False:
            return "CLOSED"
        dt = now_dt or datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
        mins = dt.hour * 60 + dt.minute
        if _in_windows(mins, self._policy.no_cancel_windows, right_open=True):
            return "NO_CANCEL"
        if 9 * 60 + 15 <= mins < 9 * 60 + 25:
            return "CALL_AUCTION"
        if _in_windows(mins, self._policy.order_windows, right_open=False):
            return "CONTINUOUS"
        if 11 * 60 + 30 < mins < 13 * 60:
            return "MIDDAY_BREAK"
        if mins < 9 * 60 + 15:
            return "PRE_OPEN"
        return "CLOSED"

    def start_alloc_poller(self, *, interval_s: float = 5.0) -> None:
        """Poll ``get_allocation`` every 5s for shared accounts to refresh local view on ``owner_version`` change."""
        if self._alloc_poll_task is not None and not self._alloc_poll_task.done():
            return
        self._alloc_poll_task = asyncio.get_running_loop().create_task(
            self._poll_alloc_loop(interval_s), name=f"qgw-alloc-poll-{self._sid}"
        )

    async def stop_alloc_poller(self) -> None:
        t = self._alloc_poll_task
        self._alloc_poll_task = None
        if t is not None and not t.done():
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)

    async def _poll_alloc_loop(self, interval_s: float) -> None:
        try:
            while True:
                await asyncio.sleep(interval_s)
                if self._policy is None or self._client.state is not ClientState.LIVE:
                    continue
                for acc, mode in self._policy.account_modes.items():
                    if mode != "shared":
                        continue
                    try:
                        dto = await self._client.get_allocation(account_id=acc)
                        self._alloc_cache[acc] = dto
                    except Exception:
                        pass
        except asyncio.CancelledError:
            pass

    async def place(
        self,
        account: str,
        symbol: str,
        side: Side,
        qty: int,
        *,
        price: float,
        cid: str | None = None,
    ) -> OrderRef:
        if not self._live or self._resync_required:
            raise NotLive("broker not live or awaiting resync")
        ctx_gen = current_generation_var.get()
        cur_gen = self.current_generation
        if ctx_gen is not None and cur_gen is not None and ctx_gen != cur_gen:
            raise NotLive(f"stale generation {ctx_gen} != {cur_gen}")
        try:
            price_e4 = _money.yuan_to_e4(price)
        except ValueError as exc:
            raise OrderRejected("E_INVALID_PARAM", str(exc)) from None

        c = cid or uuid.uuid4().hex
        si = self._client.session_info
        seq_epoch = si.seq_epoch if si is not None else ""
        tday = self._policy.trading_day if self._policy is not None else time.strftime("%Y%m%d")
        # Persist client_order_id + fsync BEFORE sending RPC (§4.2)
        try:
            self._intent_log.append_sync(
                IntentRecord(
                    cid=c,
                    seq_epoch=seq_epoch,
                    trading_day=tday,
                    account_id=account,
                    symbol=symbol,
                    side=side,
                    qty=qty,
                    price_e4=price_e4,
                    ts_us=int(time.time() * 1_000_000),
                )
            )
        except Exception as exc:
            raise OrderNotSent(f"intent not persisted: {exc}", cid=c) from exc
        biz = OrderBiz.BUY if side == "BUY" else OrderBiz.SELL
        try:
            res = await self._client.place_order(
                account_id=account,
                client_order_id=c,
                biz=biz,
                symbol=symbol,
                qty=qty,
                price_type=PriceType.LIMIT,
                price_e4=price_e4,
                takeover_id=self._takeover_id,
                round=self._round if self._takeover_id is not None else None,
            )
        except GatewayError as exc:
            # N2: NEVER map E_TIMEOUT / outcome=='unknown' to OrderRejected (order may have reached broker!)
            if _outcome_unknown(exc):
                raise OrderOutcomeUnknown(exc.code, exc.msg, cid=c) from exc
            if exc.code in _NOT_LIVE_CODES:
                raise NotLive(f"{exc.code}: {exc.msg}") from exc
            if exc.code.startswith(_RISK_PAUSE_PREFIXES):
                raise RiskPausedError(exc.code, exc.msg) from exc
            raise OrderRejected(exc.code, exc.msg) from exc
        if res.order.state is OrderState.REJECTED:
            rc = res.order.reject_code or "E_QMT_REJECTED"
            if rc.startswith(_RISK_PAUSE_PREFIXES):
                raise RiskPausedError(rc, res.order.reject_msg or "")
            raise OrderRejected(rc, res.order.reject_msg or "")
        return OrderRef(account=account, cid=res.order.client_order_id, order_uid=res.order.order_uid)

    async def cancel(self, ref: OrderRef) -> None:
        try:
            await self._client.cancel_order(account_id=ref.account, order_uid=ref.order_uid)
        except GatewayError as exc:
            if _outcome_unknown(exc):
                raise OrderOutcomeUnknown(exc.code, exc.msg, cid=ref.cid) from exc
            if exc.code in _NOT_LIVE_CODES:
                raise NotLive(f"{exc.code}: {exc.msg}") from exc
            raise OrderRejected(exc.code, exc.msg) from exc

    async def open_orders(self, account: str | None = None) -> list[OrderView]:
        """Paginated ``query_orders`` using ascending ``after_uid`` cursor (NEVER ``OFFSET``, §4.2)."""
        with _query_errors():
            orders, _as_of = await self.query_open_orders_paginated(account=account)
        return orders

    async def _open_order_pages(self, account: str | None, page_size: int) -> AsyncIterator[QueryOrdersResultDTO]:
        cursor = 0
        while True:
            page = await self._client.query_orders(
                account_id=account,
                strategy_id=self._sid,
                states=OPEN_ORDER_STATES,
                after_uid=cursor,
                include_unproven=True,
                limit=page_size,
            )
            yield page
            if len(page.orders) < page_size or page.orders[-1].order_uid <= cursor:
                return
            cursor = page.orders[-1].order_uid

    async def query_open_orders_paginated(
        self,
        *,
        account: str | None = None,
        page_size: int = 1000,
    ) -> tuple[list[OrderView], dict[str, tuple[int, int]]]:
        """Ascending ``after_uid`` pagination returning ``(orders, {acc: (owner_seq, ts_us)})`` from first page."""
        out: list[OrderView] = []
        first_as_of: dict[str, tuple[int, int]] = {}
        async for page in self._open_order_pages(account, page_size):
            if not first_as_of and page.as_of:
                first_as_of = {acc: (v.owner_seq, v.ts_us) for acc, v in page.as_of.items()}
            out.extend(_open_order_views(page))
        return out, first_as_of

    async def query_open_orders(self, account: str) -> OrderQueryResult:
        for _attempt in range(_OPEN_ORDERS_READ_ATTEMPTS):
            orders: list[OrderView] = []
            marks: set[int | None] = set()
            with _query_errors():
                async for page in self._open_order_pages(account, 1000):
                    marks.add(_watermark(page, account))
                    orders.extend(_open_order_views(page))
            # Pages at different watermarks are not one consistent read.
            if len(marks) == 1:
                return OrderQueryResult(account=account, orders=tuple(orders), watermark=marks.pop())
        raise QueryFailed("E_UNSTABLE_READ", "open orders kept changing while being paged")

    async def query_orders_by_cids(self, account: str, cids: Sequence[str]) -> OrderQueryResult:
        if not 1 <= len(cids) <= MAX_QUERY_CIDS:
            raise ValueError(f"query_orders_by_cids needs 1 to {MAX_QUERY_CIDS} cids, got {len(cids)}")
        with _query_errors():
            res = await self._client.query_orders(
                account_id=account,
                strategy_id=self._sid,
                client_order_ids=list(cids),
                limit=len(cids),
            )
        return OrderQueryResult(
            account=account,
            orders=tuple(_order_snapshot_to_view(o) for o in res.orders),
            watermark=_watermark(res, account),
        )

    async def has_order_history(self, account: str) -> bool:
        with _query_errors():
            res = await self._client.query_orders(account_id=account, strategy_id=self._sid, limit=1)
        return bool(res.orders)

    async def _allocation(self, account: str) -> GetAllocationResultDTO:
        with _query_errors():
            dto = await self._client.get_allocation(account_id=account)
        self._alloc_cache[account] = dto
        return dto

    async def account_snapshot(self, account: str) -> AccountSnapshot:
        dto = await self._allocation(account)
        return AccountSnapshot(
            account=account,
            asset=_allocation_asset(account, dto),
            positions=tuple(_allocation_positions(account, dto)),
            unproven=tuple(
                UnprovenView(order_uid=u.order_uid, symbol=u.symbol, side=u.side, qty=u.unproven_qty, reason=u.reason)
                for u in dto.unproven
            ),
            frozen=tuple(FreezeView(symbol=f.symbol, side=f.side, reason=f.reason, ts_us=f.ts_us) for f in dto.frozen),
            trading_day=dto.account_day,
            ready=dto.ready,
            not_ready_reason=dto.not_ready_reason,
            watermark=dto.owner_seq,
            version=dto.owner_version,
            ts_us=dto.ts_us,
        )

    async def corporate_actions(self, symbol: str, *, start_day: str, end_day: str) -> list[CorporateActionView]:
        with _query_errors():
            res = await self._client.get_divid_factors(symbol=symbol, start_date=start_day, end_date=end_day)
        return [
            CorporateActionView(
                symbol=symbol,
                ex_day=f.ex_date,
                cash_per_share=_money.e4_to_yuan(f.interest_e4),
                bonus_ratio=f.stock_bonus_bp / 10_000,
                transfer_ratio=f.stock_gift_bp / 10_000,
                allot_ratio=f.allot_num_bp / 10_000,
                allot_price=_money.e4_to_yuan(f.allot_price_e4),
            )
            for f in res.factors
        ]

    async def trading_dates(self, start_day: str, end_day: str) -> list[str]:
        # Shanghai and Shenzhen share one trading calendar.
        with _query_errors():
            res = await self._client.get_trading_dates(market="SH", start_date=start_day, end_date=end_day)
        return sorted(res.dates)

    async def positions(self, account: str) -> list[PositionView]:
        if self.is_shared_account(account):
            return _allocation_positions(account, await self._allocation(account))
        with _query_errors():
            res = await self._client.get_positions(account_id=account, with_req_start=True)
        return _unshared_positions_to_views(account, res.positions)

    async def asset(self, account: str) -> AssetView:
        if self.is_shared_account(account):
            return _allocation_asset(account, await self._allocation(account))
        with _query_errors():
            res = await self._client.get_asset(account_id=account, with_req_start=True)
        return _unshared_asset_to_view(account, res)

    async def bars(
        self, symbol: str, period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> list[Bar]:
        res = await self.bars_batch([symbol], period, count, dividend_type=dividend_type)
        return res.get(symbol, [])

    async def bars_batch(
        self, symbols: Sequence[str], period: str, count: int, *, dividend_type: DividendType = "none"
    ) -> dict[str, list[Bar]]:
        if len(symbols) > MAX_BARS_BATCH_SYMBOLS:
            raise ValueError(f"bars_batch supports at most {MAX_BARS_BATCH_SYMBOLS} symbols")
        if not symbols:
            return {}
        with _query_errors():
            res = await self._client.get_market_data(
                symbols=list(symbols), period=period, count=count, dividend_type=dividend_type
            )
        out: dict[str, list[Bar]] = {}
        for sym in symbols:
            tbl = res.data.get(sym)
            if tbl is None:
                out[sym] = []
                continue
            cols = {c: idx for idx, c in enumerate(tbl.columns)}
            sym_bars: list[Bar] = []
            for r_idx, row in enumerate(tbl.rows):
                def _yuan(col: str) -> float:
                    i = cols.get(col)
                    if i is None or i >= len(row):
                        return 0.0
                    return _money.observed_yuan(row[i])

                def _i(col: str) -> int:
                    i = cols.get(col)
                    if i is None or i >= len(row) or row[i] is None:
                        return 0
                    return int(row[i])

                ts_us = _bar_end_us(tbl.index[r_idx], period) if r_idx < len(tbl.index) else 0
                sym_bars.append(
                    Bar(
                        symbol=sym,
                        period=period,
                        ts_us=ts_us,
                        open=_yuan("open"),
                        high=_yuan("high"),
                        low=_yuan("low"),
                        close=_yuan("close"),
                        volume=_i("volume"),
                        amount=_yuan("amount"),
                    )
                )
            out[sym] = sym_bars
        return out

    async def instrument(self, symbol: str, *, fresh: bool = False) -> InstrumentView:
        with _query_errors():
            if fresh:
                res = await self._client.get_instrument_detail(symbol=symbol, max_age_s=0)
            else:
                res = await self._client.get_instrument_detail(symbol=symbol)
        d = res.detail
        tick = _money.e4_to_yuan(d.price_tick_e4) if (d.price_tick_e4 is not None and d.price_tick_e4 > 0) else None
        return InstrumentView(
            symbol=d.symbol,
            exchange=d.exchange,
            name=d.name,
            price_tick=tick,
            up_limit=_money.e4_to_yuan(d.up_limit_e4) if d.up_limit_e4 is not None else None,
            down_limit=_money.e4_to_yuan(d.down_limit_e4) if d.down_limit_e4 is not None else None,
            pre_close=_money.e4_to_yuan(d.pre_close_e4) if d.pre_close_e4 is not None else None,
            suspended=bool(d.suspended),
        )

    def account_ready(self, account: str) -> bool:
        if account in self._account_ready_map:
            return self._account_ready_map[account] and self.live
        return self.live

    async def subscribe(self, symbols: Sequence[str]) -> None:
        if symbols:
            await self._client.subscribe_quotes(symbols=list(symbols))

    async def unsubscribe(self, symbols: Sequence[str]) -> None:
        if symbols:
            await self._client.unsubscribe_quotes(symbols=list(symbols))


class LiveClientBridge:
    """High-level bridge isolating ``GatewayClient`` from ``qgw_strategy.host``."""

    def __init__(
        self,
        *,
        url: str,
        strategy_id: str,
        secret: str,
        accounts: Sequence[str] | None,
        expected_gateway_id: str | None,
        seq_store_path: Path,
        intent_log: IntentStore,
        on_quote_cb: Callable[[QuoteView], None],
        on_order_event_cb: Callable[[str, int, OrderView], None],
        on_resync_cb: Callable[[str, int, str], None],
        on_account_status_cb: Callable[[str, bool], None],
        on_state_cb: Callable[[str, str | None], None],
        on_resync_request_cb: Callable[[], None] | None = None,
    ) -> None:
        self._sid = strategy_id
        self._intent_log = intent_log
        self._on_quote_cb = on_quote_cb
        self._on_order_event_cb = on_order_event_cb
        self._on_resync_cb = on_resync_cb
        self._on_account_status_cb = on_account_status_cb
        self._on_state_cb = on_state_cb
        self._seq_store_error = False

        # SDK handlers MUST NEVER raise back into SDK consumer (prevents FAILED(handler_error), §4.2 step 6)!
        def _safe_event(ev: NbEvent) -> None:
            try:
                if ev.type == "order_update" and isinstance(ev.payload, OrderSnapshot):
                    if ev.own is None or ev.own == self._sid:
                        self._on_order_event_cb(ev.acc, ev.seq, _order_snapshot_to_view(ev.payload))
            except Exception:
                pass

        def _safe_quote(q: QuoteSnapshot) -> None:
            try:
                self._on_quote_cb(_quote_snapshot_to_view(q))
            except Exception:
                pass

        def _safe_resync(acc: str, next_seq: int, reason: str) -> None:
            try:
                self.broker.mark_resync_required()
                self._on_resync_cb(acc, next_seq, reason)
            except Exception:
                pass

        def _safe_status(st: Any) -> None:
            try:
                is_ready = str(st.readiness.value) == "READY"
                self.broker.update_account_readiness(st.account_id, is_ready)
                self._on_account_status_cb(st.account_id, is_ready)
            except Exception:
                pass

        def _safe_state(state: ClientState, detail: str | None) -> None:
            try:
                if state is not ClientState.LIVE:
                    self.broker.set_not_live()
                self._on_state_cb(state.value, detail)
            except Exception:
                pass

        self._client = GatewayClient(
            url,
            strategy_id,
            secret,
            accounts=list(accounts) if accounts is not None else None,
            expected_gateway_id=expected_gateway_id,
            seq_store_path=seq_store_path.as_posix(),
            initial_replay="live",
            handlers=ClientHandlers(
                on_event=_safe_event,
                on_quote=_safe_quote,
                on_resync=_safe_resync,
                on_account_status=_safe_status,
                on_connection_state=_safe_state,
            ),
        )
        self.broker = GatewayBroker(
            client=self._client,
            strategy_id=strategy_id,
            intent_log=intent_log,
            on_resync_request=on_resync_request_cb,
        )

    @property
    def state(self) -> str:
        return self._client.state.value

    @property
    def failure(self) -> BaseException | None:
        return self._client.failure

    @property
    def is_seq_store_failed(self) -> bool:
        return isinstance(self._client.failure, SeqStoreFailedError)

    @property
    def session_info(self) -> LiveSessionView | None:
        si: SessionInfo | None = self._client.session_info
        if si is None:
            return None
        return LiveSessionView(
            gateway_id=si.gateway_id,
            seq_epoch=si.seq_epoch,
            session_id=si.session_id,
            accounts=si.accounts,
            can_trade=si.can_trade,
            observe_all=si.observe_all,
            gen=si.gen,
            config_rev=si.config_rev,
        )

    @property
    def last_end(self) -> LiveEndView | None:
        le: EndInfo | None = self._client.last_end
        if le is None:
            return None
        return LiveEndView(
            reason=le.reason,
            category=le.category,
            code=le.code,
            detail=le.detail,
            field=le.field,
            gen=le.gen,
        )

    async def start(self) -> None:
        try:
            await self._client.start()
        except SeqStoreError as exc:
            self._seq_store_error = True
            raise RuntimeError(f"seq_store_corrupt: {exc}") from exc

    async def wait_ready(self, *, timeout_s: float = 60.0) -> None:
        await self._client.wait_ready(timeout=timeout_s)

    async def close(self) -> None:
        await self.broker.stop_alloc_poller()
        await self._client.close()

    async def get_session_policy(self, *, with_config: bool = False) -> SessionPolicyView:
        dto: GetSessionPolicyResultDTO = await self._client.get_session_policy(with_config=with_config)
        pol = SessionPolicyView(
            cancel_on_disconnect=dto.cancel_on_disconnect,
            disconnect_grace_ms=dto.disconnect_grace_ms,
            duplicate_session=dto.duplicate_session,
            takeover_required=dto.takeover_required,
            managed=dto.managed,
            session_guard=dto.session_guard,
            account_modes={k: v.mode for k, v in dto.account_modes.items()},
            account_self_trade={k: v.self_trade for k, v in dto.account_modes.items()},
            account_alloc_states={k: v.alloc_state for k, v in dto.account_modes.items()},
            daily_actions_limited=dict(dto.daily_actions_limited),
            trading_day=dto.effective_calendar.trading_day,
            is_trading_day=dto.effective_calendar.is_trading_day,
            order_windows=tuple(dto.effective_calendar.order_windows),
            no_cancel_windows=tuple(dto.effective_calendar.no_cancel_windows),
            calendar_ts_us=dto.effective_calendar.ts_us,
            config_rev=dto.config_rev,
            config=dto.config,
        )
        self.broker.set_policy(pol)
        return pol

    async def cancel_open_orders_cursor(self, *, timeout_s: float = 8.0) -> int:
        """Cancel all open orders via ascending ``after_uid`` pagination within ``timeout_s`` budget (§4.2 step 7)."""
        deadline = time.monotonic() + timeout_s
        cancelled = 0
        try:
            orders, _ = await asyncio.wait_for(
                self.broker.query_open_orders_paginated(),
                timeout=max(0.5, deadline - time.monotonic()),
            )
        except Exception:
            return 0
        for o in orders:
            rem = deadline - time.monotonic()
            if rem <= 0.1:
                break
            if o.is_terminal:
                continue
            try:
                await asyncio.wait_for(
                    self._client.cancel_order(account_id=o.account, order_uid=o.order_uid),
                    timeout=min(2.0, rem),
                )
                cancelled += 1
            except Exception:
                pass
        return cancelled

    async def reconcile_and_confirm_takeover(
        self,
        *,
        policy: SessionPolicyView,
        run_id: str | None,
        on_start_orders: str,
        restored: bool,
        page_size: int = 1000,
    ) -> ReconcileOutcome:
        """Execute §4.2 Step 5 full paginated reconciliation + multi-batch ``confirm_takeover``."""
        si = self._client.session_info
        if si is None:
            raise NotLive("no active session")
        accounts = si.accounts

        # ① Handle pre-existing open orders per on_start_orders (cancel vs adopt; UNKNOWN without sysid reported)
        if on_start_orders == "cancel":
            pre_orders, _ = await self.broker.query_open_orders_paginated(page_size=page_size)
            for o in pre_orders:
                if not o.is_terminal and o.broker_order_id is not None:
                    try:
                        await self._client.cancel_order(account_id=o.account, order_uid=o.order_uid)
                    except GatewayError:
                        pass

        # ② Paginated after_uid=0 ascending query_orders; first page as_of is this round's watermark
        open_orders, as_of = await self.broker.query_open_orders_paginated(page_size=page_size)
        owner_seqs = {acc: as_of[acc][0] for acc in as_of}
        as_of_ts = {acc: as_of[acc][1] for acc in as_of}

        # ③ Verify local stored intent cids in batches of <=100
        intents = self._intent_log.load_all()
        unresolved_dtos: list[TakeoverUnresolvedItemDTO] = []
        keep_intents: list[IntentRecord] = []
        cutoff_us = int(time.time() * 1_000_000) - 7 * 86_400 * 1_000_000

        sent_intents = [r for r in intents if r.state == "SENT" and r.account_id in accounts]
        found_cids: set[str] = set()
        for i in range(0, len(sent_intents), 100):
            batch_cids = [r.cid for r in sent_intents[i : i + 100]]
            q_res = await self._client.query_orders(
                strategy_id=self._sid,
                client_order_ids=batch_cids,
                limit=len(batch_cids),
            )
            for qo in q_res.orders:
                found_cids.add(qo.client_order_id)

        for r in intents:
            if r.state != "SENT":
                if r.ts_us >= cutoff_us:
                    keep_intents.append(r)
                continue
            if r.cid in found_cids:
                if r.ts_us >= cutoff_us:
                    keep_intents.append(r)
                continue
            if r.seq_epoch == si.seq_epoch:
                # Same epoch and absent from Gateway DB -> never reached OMS -> mark ABANDONED
                if r.ts_us >= cutoff_us:
                    keep_intents.append(
                        IntentRecord(
                            cid=r.cid,
                            seq_epoch=r.seq_epoch,
                            trading_day=r.trading_day,
                            account_id=r.account_id,
                            symbol=r.symbol,
                            side=r.side,
                            qty=r.qty,
                            price_e4=r.price_e4,
                            ts_us=r.ts_us,
                            state="ABANDONED",
                        )
                    )
            else:
                # seq_epoch changed -> unresolved intent!
                keep_intents.append(r)
                if r.account_id in accounts:
                    unresolved_dtos.append(
                        TakeoverUnresolvedItemDTO(
                            client_order_id=r.cid,
                            account_id=r.account_id,
                            symbol=r.symbol,
                            side=r.side,
                            qty=max(1, r.qty),
                            price_e4=max(0, r.price_e4),
                        )
                    )

        # ④ Fetch per-account balances & positions (shared -> get_allocation; unshared -> with_req_start)
        assets_map: dict[str, AssetView] = {}
        positions_map: dict[str, tuple[PositionView, ...]] = {}
        owner_versions: dict[str, int] = {}
        for acc in accounts:
            if policy.account_modes.get(acc) == "shared":
                a_view = await self.broker.asset(acc)
                p_views = await self.broker.positions(acc)
                assets_map[acc] = a_view
                positions_map[acc] = tuple(p_views)
                owner_versions[acc] = a_view.owner_version
            else:
                target_ts = as_of_ts.get(acc, 0)
                a_res = await self._client.get_asset(account_id=acc, max_age_ms=0, with_req_start=True)
                p_res = await self._client.get_positions(account_id=acc, max_age_ms=0, with_req_start=True)
                # N4 (§4.2 step 5④): verify snapshot req_start_us > as_of.ts_us when both are present
                if target_ts > 0:
                    for _attempt in range(2):
                        a_ok = a_res.req_start_us is None or a_res.req_start_us > target_ts
                        p_ok = p_res.req_start_us is None or p_res.req_start_us > target_ts
                        if a_ok and p_ok:
                            break
                        await asyncio.sleep(0.05)
                        if not a_ok:
                            a_res = await self._client.get_asset(account_id=acc, max_age_ms=0, with_req_start=True)
                        if not p_ok:
                            p_res = await self._client.get_positions(account_id=acc, max_age_ms=0, with_req_start=True)
                    if (a_res.req_start_us is not None and a_res.req_start_us <= target_ts) or (
                        p_res.req_start_us is not None and p_res.req_start_us <= target_ts
                    ):
                        return ReconcileOutcome(
                            accepted=False,
                            reason="stale_basis",
                            takeover_id="",
                            round=0,
                            snapshot=None,
                            owner_seqs=owner_seqs,
                        )
                assets_map[acc] = _unshared_asset_to_view(acc, a_res)
                positions_map[acc] = tuple(_unshared_positions_to_views(acc, p_res.positions))

        # ⑤ Multi-batch confirm_takeover (<=100 unresolved per batch, exact unresolved_total)
        takeover_id = f"tk-{uuid.uuid4().hex[:16]}"
        basis: dict[str, Any] = {
            "seq_epoch": si.seq_epoch,
            "owner_seq": owner_seqs,
        }
        if policy.config_rev is not None:
            basis["effective_rev"] = policy.config_rev
        if owner_versions:
            basis["owner_versions"] = owner_versions

        adopt_uids = [o.order_uid for o in open_orders if not o.is_terminal]
        total_unres = len(unresolved_dtos)
        batches: list[list[TakeoverUnresolvedItemDTO]] = (
            [unresolved_dtos[i : i + 100] for i in range(0, total_unres, 100)]
            if total_unres > 0
            else [[]]
        )
        last_res = None
        for b_idx, batch in enumerate(batches, start=1):
            last_res = await self._client.confirm_takeover(
                session_id=si.session_id,
                takeover_id=takeover_id,
                run_id=run_id,
                basis=basis,
                adopt_uids=adopt_uids,
                unresolved=batch,
                unresolved_total=total_unres,
                batch_seq=b_idx,
            )
        assert last_res is not None

        if last_res.accepted:
            self._intent_log.compact_atomic(keep_intents)
            self.broker.set_confirmed(takeover_id, last_res.round, seq_epoch=si.seq_epoch)
            snap = StartSnapshot(
                mode="live",
                accounts=accounts,
                orders=tuple(open_orders),
                positions=positions_map,
                assets=assets_map,
                restored=restored,
                ts_us=int(time.time() * 1_000_000),
            )
            return ReconcileOutcome(
                accepted=True,
                reason=None,
                takeover_id=takeover_id,
                round=last_res.round,
                snapshot=snap,
                owner_seqs=owner_seqs,
            )

        return ReconcileOutcome(
            accepted=False,
            reason=last_res.reason,
            takeover_id=takeover_id,
            round=last_res.round,
            snapshot=None,
            owner_seqs=owner_seqs,
            unresolved_cids=tuple(i.client_order_id for i in last_res.intents),
        )


__all__ = [
    "GatewayBroker",
    "IntentRecord",
    "IntentStore",
    "LiveClientBridge",
    "LiveEndView",
    "LiveSessionView",
    "OPEN_ORDER_STATES",
    "ReconcileOutcome",
    "SessionPolicyView",
    "current_generation_var",
]
