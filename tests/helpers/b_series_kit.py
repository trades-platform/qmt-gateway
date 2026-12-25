"""Shared fake link/session/RPC and clock helpers for B-series & shared-allocation component tests."""

from __future__ import annotations

import asyncio
import datetime
from typing import Any

from qmt_gateway.clock import FakeClock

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
