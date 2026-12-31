"""``GatewayReader`` over the northbound SDK. The host creates it; services only see the protocol in ``api``."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Sequence
from typing import Any, TypeVar

from qgw_worker.api import (
    AccountStatus,
    Asset,
    Debt,
    DownloadJob,
    GatewayLogin,
    GatewayQueryError,
    MarketTable,
    Position,
)
from qmt_gateway.sdk import ClientFailedError, GatewayClient, GatewayError

CONNECT_TIMEOUT_S = 10.0
_T = TypeVar("_T")


def _scaled(value_e4: int | None) -> float | None:
    """The gateway sends yuan times 10000, and ratios in basis points."""
    return None if value_e4 is None else value_e4 / 10_000


def _query_error(exc: Exception) -> GatewayQueryError:
    if isinstance(exc, GatewayError):
        reason = exc.data.get("reason") if isinstance(exc.data, dict) else None
        return GatewayQueryError(exc.code, exc.msg, reason=reason)
    return GatewayQueryError("E_SESSION_CLOSED", str(exc) or type(exc).__name__)


class SdkGateway:
    """The client reconnects by itself; one that gave up for good is replaced on the next query."""

    def __init__(self, login: GatewayLogin) -> None:
        self._login = login
        self._client: GatewayClient | None = None
        self._lock = asyncio.Lock()

    @property
    def accounts(self) -> tuple[str, ...]:
        return self._login.accounts

    async def connect(self, timeout: float = CONNECT_TIMEOUT_S) -> None:
        """Wait for the first session, so that a service does not count as running without one."""
        client = await self._usable()
        try:
            await client.wait_ready(timeout=timeout)
        except (GatewayError, ClientFailedError, TimeoutError) as exc:
            raise _query_error(exc) from exc

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def _usable(self) -> GatewayClient:
        async with self._lock:
            if self._client is not None and self._client.failure is not None:
                await self._client.close()
                self._client = None
            if self._client is None:
                login = self._login
                self._client = GatewayClient(
                    login.url,
                    login.strategy_id,
                    login.secret,
                    accounts=login.accounts,
                    expected_gateway_id=login.gateway_id,
                )
                await self._client.start()
            return self._client

    @staticmethod
    async def _ask(call: Awaitable[_T]) -> _T:
        try:
            return await call
        except (GatewayError, ClientFailedError) as exc:
            raise _query_error(exc) from exc

    async def get_account_status(self) -> list[AccountStatus]:
        res = await self._ask((await self._usable()).get_account_status())
        return [
            AccountStatus(
                account_id=a.account_id,
                account_type=str(getattr(a.account_type, "value", a.account_type)),
                readiness=str(getattr(a.readiness, "value", a.readiness)),
            )
            for a in res.accounts
        ]

    async def get_asset(self, account_id: str) -> Asset:
        res = await self._ask((await self._usable()).get_asset(account_id=account_id))
        a = res.credit or res.stock
        if a is None:
            raise GatewayQueryError("E_BAD_FRAME", "the gateway sent no asset")
        credit = res.credit
        ratio_bp = credit.maintenance_ratio_bp if credit is not None else None
        return Asset(
            account_id=a.account_id,
            account_type=a.account_type,
            total_asset=_scaled(a.total_asset_e4),
            available_cash=_scaled(a.available_cash_e4),
            market_value=_scaled(a.market_value_e4),
            net_asset=_scaled(credit.net_asset_e4) if credit is not None else None,
            total_debt=_scaled(credit.total_debt_e4) if credit is not None else None,
            maintenance_ratio=_scaled(ratio_bp),
        )

    async def get_positions(self, account_id: str) -> list[Position]:
        res = await self._ask((await self._usable()).get_positions(account_id=account_id))
        return [
            Position(
                account_id=p.account_id,
                symbol=p.symbol,
                name=p.name,
                total_qty=p.total_qty,
                available_qty=p.available_qty,
                cost_price=_scaled(p.cost_price_e4),
                last_price=_scaled(p.last_price_e4),
                market_value=_scaled(p.market_value_e4),
                unrealized_pnl=_scaled(p.unrealized_pnl_e4),
            )
            for p in res.positions
        ]

    async def get_debts(self, account_id: str) -> list[Debt]:
        res = await self._ask((await self._usable()).get_debts(account_id=account_id))
        return [
            Debt(
                account_id=account_id,
                compact_id=d.compact_id,
                kind=d.kind,
                symbol=d.symbol,
                name=d.name,
                open_date=d.open_date,
                due_date=d.due_date,
                year_rate=_scaled(d.rate_bp),
                remaining_qty=d.remaining_qty,
                remaining_amount=_scaled(d.remaining_amount_e4),
                interest=_scaled(d.interest_e4),
            )
            for d in res.debts
        ]

    async def get_market_data(
        self,
        symbols: Sequence[str],
        period: str,
        *,
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        fields: Sequence[str] | None = None,
        dividend_type: str = "none",
    ) -> dict[str, MarketTable]:
        res = await self._ask(
            (await self._usable()).get_market_data(
                symbols=symbols,
                period=period,
                start_time=start_time,
                end_time=end_time,
                count=count,
                fields=fields,
                dividend_type=dividend_type,
            )
        )
        return {s: MarketTable(columns=t.columns, index=t.index, rows=t.rows) for s, t in res.data.items()}

    async def download_history(
        self, symbols: Sequence[str], period: str, *, start_date: str, end_date: str
    ) -> DownloadJob:
        client = await self._usable()
        res = await self._ask(
            client.download_history_data(symbols=symbols, period=period, start_date=start_date, end_date=end_date)
        )
        return _job(res.job)

    async def download_status(self, job_id: str) -> DownloadJob:
        return _job((await self._ask((await self._usable()).download_status(job_id=job_id))).job)


def _job(job: Any) -> DownloadJob:
    return DownloadJob(job_id=job.job_id, state=job.state, total=job.total, done=job.done, failed=len(job.failed))
