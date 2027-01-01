"""Shared fake link/session/RPC and clock helpers for B-series & shared-allocation component tests."""

from __future__ import annotations

import asyncio
import datetime
from collections.abc import Mapping
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.storage.db import Database, UnitOfWork

TZ_SH = datetime.timezone(datetime.timedelta(hours=8))


def clock_at(hour: int = 10, minute: int = 0, day: int = 22) -> FakeClock:
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=TZ_SH)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


class FakeSession:
    closed: bool = False

    def send(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def close(self, *_args: Any, **_kwargs: Any) -> None:
        self.closed = True


class FakeRpc:
    def __init__(self) -> None:
        self._next_id = 1
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.futures: list[asyncio.Future[dict[str, Any]]] = []

    def has_capacity(self) -> bool:
        return True

    def reserve_req_id(self) -> int:
        rid = self._next_id
        self._next_id += 1
        return rid

    def send_request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float,
        req_id: int | None = None,
        deliver_late: bool = False,
        origin: str | None = None,
    ) -> tuple[int, Any]:
        rid = req_id if req_id is not None else self.reserve_req_id()
        self.sent.append((method, params))
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self.futures.append(fut)
        return rid, fut

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class FakeLink:
    def __init__(
        self,
        agent_id: str = "htsc-01",
        link_epoch: int = 1,
        *,
        instance_id: str = "inst-1",
        rpc: Any | None = None,
    ) -> None:
        self.agent_id = agent_id
        self.instance_id = instance_id
        self.instance_gen = 1
        self.link_epoch = link_epoch
        self.codec = "json"
        self.session = FakeSession()
        self.rpc: Any = rpc if rpc is not None else FakeRpc()

    def p_acc(self, acct: Any) -> dict[str, Any]:
        return {"broker_account_id": acct.broker_account_id, "account_type": acct.account_type.value}


def seed_owner_ledger(
    db: Database,
    account_id: str,
    owner: str,
    *,
    cash_e4: int = 0,
    debt_e4: int = 0,
    positions: Mapping[str, tuple[int, int, int]] | None = None,
) -> None:
    """Add ``(total, sellable, cost_e4)`` / cash / debt deltas with matching ADJUST journal rows.

    Writes the ledger directly, so it can build states the public API refuses (negative or odd-lot balances).
    """
    with UnitOfWork(db) as uow:
        uow.execute(
            "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, fin_debt_e4 = fin_debt_e4 + ?, version = version + 1 "
            "WHERE account_id = ? AND owner = ?",
            (cash_e4, debt_e4, account_id, owner),
        )
        rows: list[tuple[str | None, int, int, int, int, int]] = [(None, 0, 0, cash_e4, debt_e4, 0)]
        for sym, (total, sellable, cost) in (positions or {}).items():
            uow.execute(
                "INSERT INTO alloc_pos(account_id, owner, symbol, total_qty, sellable_qty, cost_e4, updated_us) "
                "VALUES(?, ?, ?, ?, ?, ?, 1) ON CONFLICT(account_id, owner, symbol) DO UPDATE SET "
                "total_qty = total_qty + excluded.total_qty, sellable_qty = sellable_qty + excluded.sellable_qty, "
                "cost_e4 = cost_e4 + excluded.cost_e4",
                (account_id, owner, sym, total, sellable, cost),
            )
            rows.append((sym, total, sellable, 0, 0, cost))
        for row in rows:
            uow.execute(
                "INSERT INTO alloc_journal(account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, "
                "cash_delta_e4, debt_delta_e4, cost_delta_e4, actor, note, ts_us) "
                "VALUES(?, ?, '20261222', 'ADJUST', ?, ?, ?, ?, ?, ?, 'test', 'seed', 1)",
                (account_id, owner, *row),
            )
