"""SDK-side RPC catalog and typed wrappers (design D17/D21).

The table maps each of the 28 northbound business/catalog methods (+ ``sys.ping``) to its params/result DTO
(``domain.nb_wire.RPC_TYPES``) and a timeout class: ``trade`` (``place_order``/``cancel_order``/``cancel_all``,
default 5 s), ``slow`` (``get_market_data``/``download_history_data``/``download_status``, 35 s) and ``query``
(everything else, 15 s).

Outcome semantics of the three trade commands (all have side effects and are **never** re-sent automatically):

* failure before the request entered the send queue (no authenticated session within the call timeout, or the
  transport refused to queue it) → ``GatewayError(E_SESSION_CLOSED, data={"outcome": "not_sent", ...})``;
* no response after it was queued (disconnect, local timeout ``E_TIMEOUT``, caller cancellation) → the result is
  unknown: ``GatewayError(code, data={"outcome": "unknown", ...})`` (cancellation propagates ``CancelledError``);
  ``place_order`` adds ``client_order_id`` and ``cancel_order`` adds ``client_cancel_id`` to ``data``. Late responses
  are dropped by ``id``.

Recovery: ``place_order`` may be retried with the same ``client_order_id`` and identical parameters (idempotent,
``duplicate=true``) or looked up with ``get_order``/``query_orders``; ``cancel_order`` may be retried with the same
``client_cancel_id`` (idempotent). ``cancel_all`` is **not** idempotent: it cancels whatever is open at execution
time, so after an unknown outcome the caller must first ``query_orders`` and then decide deliberately whether to send
it again or to cancel individual orders.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from enum import Enum
from typing import Any, Literal, TypeVar

import msgspec

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.enums import OrderBiz, OrderState, PriceType, QuoteLevel
from qmt_gateway.errors import GatewayError

E = TypeVar("E", bound=Enum)

RpcKind = Literal["trade", "query", "slow"]
TRADE_METHODS: frozenset[str] = frozenset({"place_order", "cancel_order", "cancel_all", "confirm_takeover"})
SLOW_METHODS: frozenset[str] = frozenset({"get_market_data", "download_history_data", "download_status"})
DEFAULT_TIMEOUTS: Mapping[RpcKind, float] = MappingProxyType({"trade": 5.0, "query": 15.0, "slow": 35.0})


@dataclass(frozen=True, slots=True)
class SdkMethod:
    name: str
    params: type[msgspec.Struct]
    result: type[msgspec.Struct]
    kind: RpcKind


def _kind(name: str) -> RpcKind:
    if name in TRADE_METHODS:
        return "trade"
    if name in SLOW_METHODS:
        return "slow"
    return "query"


SDK_METHODS: Mapping[str, SdkMethod] = MappingProxyType(
    {name: SdkMethod(name, p, r, _kind(name)) for name, (p, r) in w.RPC_TYPES.items()}
)


def enum_param(cls: type[E], value: Any, field: str) -> E:
    try:
        return cls(value)
    except ValueError:
        raise GatewayError(E_INVALID_PARAM, "invalid parameter", data={"field": field, "outcome": "not_sent"}) from None


def new_client_key() -> str:
    """``uuid4().hex`` (32 characters, valid for ``client_order_id``/``client_cancel_id``)."""
    return uuid.uuid4().hex


class RpcMethods:
    """Typed wrappers; ``GatewayClient`` implements :meth:`_call`. Every method accepts ``timeout`` (seconds) to
    override the default of its class and raises :class:`~qmt_gateway.errors.GatewayError` on errors."""

    async def _call(
        self,
        method: str,
        params: msgspec.Struct,
        *,
        timeout: float | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> Any:
        raise NotImplementedError

    @staticmethod
    def new_client_order_id() -> str:
        return new_client_key()

    @staticmethod
    def new_client_cancel_id() -> str:
        return new_client_key()

    # ------------------------------------------------------------------ trade (never auto re-sent)

    async def place_order(
        self,
        *,
        account_id: str,
        biz: OrderBiz | str,
        client_order_id: str | None = None,
        symbol: str | None = None,
        qty: int | None = None,
        amount_e4: int | None = None,
        price_type: PriceType | str = PriceType.LIMIT,
        price_e4: int | None = None,
        protect_price_e4: int | None = None,
        tags: Mapping[str, str] | None = None,
        takeover_id: str | None = None,
        round: int | None = None,
        timeout: float | None = None,
    ) -> w.PlaceOrderResultDTO:
        """Place an order. ``client_order_id`` is generated (``uuid4().hex``) before sending when omitted and is
        reported in ``GatewayError.data`` when the outcome is unknown; retrying with the same id and parameters is
        idempotent (``duplicate=true``)."""
        cid = client_order_id if client_order_id is not None else new_client_key()
        params = w.PlaceOrderParams(
            account_id=account_id,
            client_order_id=cid,
            biz=enum_param(OrderBiz, biz, "biz"),
            symbol=symbol,
            qty=qty,
            amount_e4=amount_e4,
            price_type=enum_param(PriceType, price_type, "price_type"),
            price_e4=price_e4,
            protect_price_e4=protect_price_e4,
            tags=dict(tags) if tags is not None else None,
            takeover_id=takeover_id,
            round=round,
        )
        res: w.PlaceOrderResultDTO = await self._call(
            "place_order", params, timeout=timeout, extra={"client_order_id": cid}
        )
        return res

    async def cancel_order(
        self,
        *,
        account_id: str,
        order_uid: int | None = None,
        client_order_id: str | None = None,
        client_cancel_id: str | None = None,
        timeout: float | None = None,
    ) -> w.CancelOrderResultDTO:
        """Cancel one order (exactly one of ``order_uid``/``client_order_id``). ``client_cancel_id`` is generated
        before sending when omitted; retrying with the same ``client_cancel_id`` is idempotent."""
        ccid = client_cancel_id if client_cancel_id is not None else new_client_key()
        params = w.CancelOrderParams(
            account_id=account_id, order_uid=order_uid, client_order_id=client_order_id, client_cancel_id=ccid
        )
        res: w.CancelOrderResultDTO = await self._call(
            "cancel_order", params, timeout=timeout, extra={"client_cancel_id": ccid}
        )
        return res

    async def cancel_all(
        self, *, account_id: str | None = None, symbol: str | None = None, timeout: float | None = None
    ) -> w.CancelAllResultDTO:
        """Cancel every open order in scope at execution time. **Not idempotent**: after an unknown outcome call
        ``query_orders`` first, then decide explicitly whether to send it again or to cancel single orders."""
        res: w.CancelAllResultDTO = await self._call(
            "cancel_all", w.CancelAllParams(account_id=account_id, symbol=symbol), timeout=timeout
        )
        return res

    # ------------------------------------------------------------------ read

    async def get_order(self, *, order_uid: int, timeout: float | None = None) -> w.GetOrderResultDTO:
        res: w.GetOrderResultDTO = await self._call("get_order", w.GetOrderParams(order_uid=order_uid), timeout=timeout)
        return res

    async def query_orders(
        self,
        *,
        account_id: str | None = None,
        strategy_id: str | None = None,
        symbol: str | None = None,
        trading_day: str | None = None,
        states: Sequence[OrderState | str] | None = None,
        limit: int = 100,
        offset: int = 0,
        after_uid: int | None = None,
        client_order_ids: Sequence[str] | None = None,
        include_unproven: bool = False,
        timeout: float | None = None,
    ) -> w.QueryOrdersResultDTO:
        params = w.QueryOrdersParams(
            account_id=account_id,
            strategy_id=strategy_id,
            symbol=symbol,
            trading_day=trading_day,
            states=[enum_param(OrderState, s, "states") for s in states] if states is not None else None,
            limit=limit,
            offset=offset,
            after_uid=after_uid,
            client_order_ids=list(client_order_ids) if client_order_ids is not None else None,
            include_unproven=include_unproven,
        )
        res: w.QueryOrdersResultDTO = await self._call("query_orders", params, timeout=timeout)
        return res

    async def query_trades(
        self,
        *,
        account_id: str | None = None,
        order_uid: int | None = None,
        strategy_id: str | None = None,
        symbol: str | None = None,
        trading_day: str | None = None,
        limit: int = 100,
        offset: int = 0,
        timeout: float | None = None,
    ) -> w.QueryTradesResultDTO:
        params = w.QueryTradesParams(
            account_id=account_id,
            order_uid=order_uid,
            strategy_id=strategy_id,
            symbol=symbol,
            trading_day=trading_day,
            limit=limit,
            offset=offset,
        )
        res: w.QueryTradesResultDTO = await self._call("query_trades", params, timeout=timeout)
        return res

    async def get_asset(
        self,
        *,
        account_id: str,
        max_age_ms: int = 1000,
        with_req_start: bool = False,
        timeout: float | None = None,
    ) -> w.GetAssetResultDTO:
        res: w.GetAssetResultDTO = await self._call(
            "get_asset",
            w.GetAssetParams(account_id=account_id, max_age_ms=max_age_ms, with_req_start=with_req_start),
            timeout=timeout,
        )
        return res

    async def get_positions(
        self,
        *,
        account_id: str,
        max_age_ms: int = 1000,
        with_req_start: bool = False,
        timeout: float | None = None,
    ) -> w.GetPositionsResultDTO:
        res: w.GetPositionsResultDTO = await self._call(
            "get_positions",
            w.GetPositionsParams(account_id=account_id, max_age_ms=max_age_ms, with_req_start=with_req_start),
            timeout=timeout,
        )
        return res

    async def get_debts(
        self, *, account_id: str, max_age_ms: int = 1000, timeout: float | None = None
    ) -> w.GetDebtsResultDTO:
        res: w.GetDebtsResultDTO = await self._call(
            "get_debts", w.GetDebtsParams(account_id=account_id, max_age_ms=max_age_ms), timeout=timeout
        )
        return res

    async def get_account_status(self, *, timeout: float | None = None) -> w.GetAccountStatusResultDTO:
        res: w.GetAccountStatusResultDTO = await self._call(
            "get_account_status", w.GetAccountStatusParams(), timeout=timeout
        )
        return res

    async def read_events(
        self,
        *,
        account_id: str,
        after_seq: int,
        limit: int = 500,
        owner: str | None = None,
        timeout: float | None = None,
    ) -> w.ReadEventsResultDTO:
        params = w.ReadEventsParams(account_id=account_id, after_seq=after_seq, limit=limit, owner=owner)
        res: w.ReadEventsResultDTO = await self._call("read_events", params, timeout=timeout)
        return res

    async def sys_ping(self, *, timeout: float | None = None) -> w.SysPingResultDTO:
        """``sys.ping``."""
        res: w.SysPingResultDTO = await self._call("sys.ping", w.SysPingParams(), timeout=timeout)
        return res

    # ------------------------------------------------------------------ quotes & reference data

    async def get_snapshot(
        self,
        *,
        symbols: Sequence[str],
        level: QuoteLevel | str = QuoteLevel.LEVEL_1,
        fallback: bool = False,
        timeout: float | None = None,
    ) -> w.GetSnapshotResultDTO:
        lvl = enum_param(QuoteLevel, level, "level")
        params = w.GetSnapshotParams(symbols=list(symbols), level=lvl, fallback=fallback)
        res: w.GetSnapshotResultDTO = await self._call("get_snapshot", params, timeout=timeout)
        return res

    async def get_instrument_detail(
        self, *, symbol: str, max_age_s: int = 3600, timeout: float | None = None
    ) -> w.GetInstrumentDetailResultDTO:
        params = w.GetInstrumentDetailParams(symbol=symbol, max_age_s=max_age_s)
        res: w.GetInstrumentDetailResultDTO = await self._call("get_instrument_detail", params, timeout=timeout)
        return res

    async def get_market_data(
        self,
        *,
        symbols: Sequence[str],
        period: str,
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        fields: Sequence[str] | None = None,
        dividend_type: str = "none",
        fill_data: bool = True,
        timeout: float | None = None,
    ) -> w.NbMarketData:
        params = w.GetMarketDataParams(
            symbols=list(symbols),
            period=period,  # type: ignore[arg-type]
            start_time=start_time,
            end_time=end_time,
            count=count,
            fields=list(fields) if fields is not None else None,
            dividend_type=dividend_type,  # type: ignore[arg-type]
            fill_data=fill_data,
        )
        res: w.NbMarketData = await self._call("get_market_data", params, timeout=timeout)
        return res

    async def download_history_data(
        self, *, symbols: Sequence[str], period: str, start_date: str, end_date: str, timeout: float | None = None
    ) -> w.DownloadJobResultDTO:
        params = w.DownloadHistoryDataParams(
            symbols=list(symbols),
            period=period,  # type: ignore[arg-type]
            start_date=start_date,
            end_date=end_date,
        )
        res: w.DownloadJobResultDTO = await self._call("download_history_data", params, timeout=timeout)
        return res

    async def download_status(self, *, job_id: str, timeout: float | None = None) -> w.DownloadJobResultDTO:
        res: w.DownloadJobResultDTO = await self._call(
            "download_status", w.DownloadStatusParams(job_id=job_id), timeout=timeout
        )
        return res

    async def get_etf_info(self, *, symbol: str, timeout: float | None = None) -> w.GetEtfInfoResultDTO:
        res: w.GetEtfInfoResultDTO = await self._call(
            "get_etf_info", w.GetEtfInfoParams(symbol=symbol), timeout=timeout
        )
        return res

    async def get_etf_valuation(
        self, *, symbols: Sequence[str], timeout: float | None = None
    ) -> w.GetEtfValuationResultDTO:
        res: w.GetEtfValuationResultDTO = await self._call(
            "get_etf_valuation", w.GetEtfValuationParams(symbols=list(symbols)), timeout=timeout
        )
        return res

    async def get_bond_info(self, *, symbol: str, timeout: float | None = None) -> w.GetBondInfoResultDTO:
        res: w.GetBondInfoResultDTO = await self._call(
            "get_bond_info", w.GetBondInfoParams(symbol=symbol), timeout=timeout
        )
        return res

    async def get_sector_list(self, *, category: str = "", timeout: float | None = None) -> w.GetSectorListResultDTO:
        res: w.GetSectorListResultDTO = await self._call(
            "get_sector_list", w.GetSectorListParams(category=category), timeout=timeout
        )
        return res

    async def get_sector_stocks(self, *, sector: str, timeout: float | None = None) -> w.GetSectorStocksResultDTO:
        res: w.GetSectorStocksResultDTO = await self._call(
            "get_sector_stocks", w.GetSectorStocksParams(sector=sector), timeout=timeout
        )
        return res

    async def get_divid_factors(
        self, *, symbol: str, start_date: str = "", end_date: str = "", timeout: float | None = None
    ) -> w.GetDividFactorsResultDTO:
        params = w.GetDividFactorsParams(symbol=symbol, start_date=start_date, end_date=end_date)
        res: w.GetDividFactorsResultDTO = await self._call("get_divid_factors", params, timeout=timeout)
        return res

    async def get_trading_dates(
        self, *, market: str, start_date: str, end_date: str, timeout: float | None = None
    ) -> w.GetTradingDatesResultDTO:
        params = w.GetTradingDatesParams(market=market, start_date=start_date, end_date=end_date)
        res: w.GetTradingDatesResultDTO = await self._call("get_trading_dates", params, timeout=timeout)
        return res

    async def get_quote_channel(self, *, timeout: float | None = None) -> w.GetQuoteChannelResultDTO:
        res: w.GetQuoteChannelResultDTO = await self._call(
            "get_quote_channel", w.GetQuoteChannelParams(), timeout=timeout
        )
        return res

    # ------------------------------------------------------------------ account catalog (read-only)

    async def get_account_mappings(
        self,
        *,
        include_revoked: bool = False,
        agent_id: str | None = None,
        timeout: float | None = None,
    ) -> w.GetAccountMappingsResultDTO:
        params = w.GetAccountMappingsParams(include_revoked=include_revoked, agent_id=agent_id)
        res: w.GetAccountMappingsResultDTO = await self._call("get_account_mappings", params, timeout=timeout)
        return res

    async def get_discovered_accounts(
        self,
        *,
        status: Literal["pending", "ignored", "approved", "all"] = "pending",
        agent_id: str | None = None,
        timeout: float | None = None,
    ) -> w.GetDiscoveredAccountsResultDTO:
        params = w.GetDiscoveredAccountsParams(status=status, agent_id=agent_id)
        res: w.GetDiscoveredAccountsResultDTO = await self._call("get_discovered_accounts", params, timeout=timeout)
        return res

    # ------------------------------------------------------------------ strategy runtime & allocation (v3, B6)

    async def get_session_policy(
        self,
        *,
        with_config: bool = False,
        timeout: float | None = None,
    ) -> w.GetSessionPolicyResultDTO:
        params = w.GetSessionPolicyParams(with_config=with_config)
        res: w.GetSessionPolicyResultDTO = await self._call("get_session_policy", params, timeout=timeout)
        return res

    async def get_allocation(
        self,
        *,
        account_id: str,
        owner: str | None = None,
        timeout: float | None = None,
    ) -> w.GetAllocationResultDTO:
        params = w.GetAllocationParams(account_id=account_id, owner=owner)
        res: w.GetAllocationResultDTO = await self._call("get_allocation", params, timeout=timeout)
        return res

    async def confirm_takeover(
        self,
        *,
        session_id: str,
        takeover_id: str,
        run_id: str | None = None,
        basis: Mapping[str, Any] | None = None,
        adopt_uids: Sequence[int] = (),
        unresolved: Sequence[w.TakeoverUnresolvedItemDTO] = (),
        unresolved_total: int = 0,
        batch_seq: int = 1,
        timeout: float | None = None,
    ) -> w.ConfirmTakeoverResultDTO:
        params = w.ConfirmTakeoverParams(
            session_id=session_id,
            takeover_id=takeover_id,
            run_id=run_id,
            basis=dict(basis) if basis is not None else {},
            adopt_uids=list(adopt_uids),
            unresolved=list(unresolved),
            unresolved_total=unresolved_total,
            batch_seq=batch_seq,
        )
        res: w.ConfirmTakeoverResultDTO = await self._call(
            "confirm_takeover", params, timeout=timeout, extra={"takeover_id": takeover_id}
        )
        return res


__all__ = [
    "DEFAULT_TIMEOUTS",
    "RpcKind",
    "RpcMethods",
    "SDK_METHODS",
    "SLOW_METHODS",
    "SdkMethod",
    "TRADE_METHODS",
    "enum_param",
    "new_client_key",
]
