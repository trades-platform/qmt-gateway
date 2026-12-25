"""Shared scripted broker, SDK recorder, and FakeClock helper for northbound E2E suites."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
import itertools
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import (
    MSG_RPC_RESP,
    STATUS_CANCELED,
    STATUS_PART_CANCEL,
    STATUS_PART_SUCC,
    STATUS_REPORTED,
    STATUS_SUCCEEDED,
)
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.sdk import ClientHandlers, ClientState, NbEvent
from qmt_gateway.service import GatewayService
from tests.helpers.nb_harness import STOCK
from tests.helpers.scripted_agent import ScriptedAgent


async def tick_until(clock: FakeClock, pred: Callable[[], bool], step: float = 0.25, timeout: float = 10.0) -> None:
    """Advance an SDK FakeClock in ``step`` increments (letting its timers run) until ``pred()`` holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(0.01)


def event_uid(e: NbEvent) -> int:
    p = e.payload
    order = getattr(p, "order", None)
    return int(getattr(order if order is not None else p, "order_uid"))


class E2eBroker:
    """Scripted counter behind ScriptedAgent supporting place/cancel/fill/query across restarts."""

    def __init__(self, *, sysid_prefix: str = "E2E", trade_prefix: str = "T") -> None:
        self._sysid_prefix = sysid_prefix
        self._trade_prefix = trade_prefix
        self.book: dict[str, dict[str, Any]] = {}
        self.trades: list[dict[str, Any]] = []
        self.places: list[dict[str, Any]] = []
        self.cancels: list[dict[str, Any]] = []
        self.aseq = 0
        self.hold_cancels = False
        self.held: list[str] = []
        self.agent: ScriptedAgent | None = None
        self.svc: GatewayService | None = None
        self._ids = itertools.count(1)

    def handlers(self) -> dict[str, Any]:
        return {
            "place_order": self._place,
            "cancel_order": self._cancel,
            "query_orders": self._query_orders,
            "query_trades": self._query_trades,
        }

    def _day(self) -> str:
        assert self.svc is not None
        return self.svc.clock.trading_day()

    def _push(self, t: str, p: Mapping[str, Any]) -> None:
        assert self.agent is not None
        self.aseq += 1
        self.agent.send(t=t, aseq=self.aseq, p=dict(p))

    def _place(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        self.places.append(p)
        sysid = f"{self._sysid_prefix}{next(self._ids):06d}"
        row = {
            "broker_account_id": p["broker_account_id"],
            "account_type": p["account_type"],
            "order_sys_id": sysid,
            "exchange": "SH",
            "instrument": "600000",
            "symbol": p["symbol"],
            "status": STATUS_REPORTED,
            "price": p["price"],
            "volume": p["volume"],
            "traded_volume": 0,
            "remark": p["broker_tag"],
            "insert_date": self._day(),
        }
        self.book[sysid] = row
        agent.send(t=MSG_RPC_RESP, id=rid, p={"dispatched": True, "broker_tag": p["broker_tag"], "aseq_at": self.aseq})
        self._push("order_update", row)

    def _cancel(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        self.cancels.append(p)
        agent.send(t=MSG_RPC_RESP, id=rid, p={"accepted": True, "aseq_at": self.aseq})
        if self.hold_cancels:
            self.held.append(p["broker_order_id"])
        else:
            self._cancelled(p["broker_order_id"])

    def _cancelled(self, sysid: str) -> None:
        row = self.book[sysid]
        row["status"] = STATUS_PART_CANCEL if row["traded_volume"] else STATUS_CANCELED
        self._push("order_update", row)

    def release_cancels(self) -> None:
        held, self.held = self.held, []
        for sysid in held:
            self._cancelled(sysid)

    def fill(self, sysid: str, qty: int) -> None:
        row = self.book[sysid]
        row["traded_volume"] += qty
        row["status"] = STATUS_SUCCEEDED if row["traded_volume"] == row["volume"] else STATUS_PART_SUCC
        trade = {
            "broker_account_id": row["broker_account_id"],
            "account_type": row["account_type"],
            "trade_id": f"{self._trade_prefix}{next(self._ids):06d}",
            "order_sys_id": sysid,
            "exchange": "SH",
            "instrument": "600000",
            "symbol": row["symbol"],
            "price": row["price"],
            "volume": qty,
            "amount": row["price"] * qty,
            "trade_date": self._day(),
            "remark": row["remark"],
        }
        self.trades.append(trade)
        self._push("trade", trade)
        self._push("order_update", row)

    def cancels_of(self, sysid: str) -> list[dict[str, Any]]:
        return [c for c in self.cancels if c["broker_order_id"] == sysid]

    def _query_orders(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        rows = [dict(r) for r in self.book.values() if r["broker_account_id"] == p["broker_account_id"]]
        agent.send(
            t=MSG_RPC_RESP,
            id=rid,
            p={"orders": rows, "count": len(rows), "total_seen": len(rows), "aseq_at": self.aseq},
        )

    def _query_trades(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        rows = [dict(t) for t in self.trades if t["broker_account_id"] == p["broker_account_id"]]
        agent.send(
            t=MSG_RPC_RESP,
            id=rid,
            p={"trades": rows, "count": len(rows), "total_seen": len(rows), "aseq_at": self.aseq},
        )


class E2eRecorder:
    """Everything one SDK client instance delivered to its handlers."""

    def __init__(self, *, record_quotes: bool = False) -> None:
        self._record_quotes = record_quotes
        self.events: list[NbEvent] = []
        self.quotes: list[QuoteSnapshot] = []
        self.resyncs: list[tuple[str, int, str]] = []
        self.states: list[tuple[ClientState, str | None]] = []

    def handlers(self) -> ClientHandlers:
        if self._record_quotes:
            return ClientHandlers(
                on_event=self.events.append,
                on_quote=self.quotes.append,
                on_resync=lambda acc, seq, reason: self.resyncs.append((acc, seq, reason)),
                on_connection_state=lambda st, detail: self.states.append((st, detail)),
            )
        return ClientHandlers(
            on_event=self.events.append,
            on_resync=lambda acc, seq, reason: self.resyncs.append((acc, seq, reason)),
            on_connection_state=lambda st, detail: self.states.append((st, detail)),
        )

    def seqs(self, acc: str = STOCK) -> list[int]:
        return [e.seq for e in self.events if e.acc == acc]

    def last(self) -> int:
        seqs = self.seqs()
        return seqs[-1] if seqs else 0

    def of(self, uid: int, typ: str | None = None) -> list[NbEvent]:
        return [e for e in self.events if event_uid(e) == uid and (typ is None or e.type == typ)]

    def state_of(self, uid: int) -> str | None:
        snaps = [e.payload for e in self.of(uid, "order_update")]
        return str(getattr(snaps[-1], "state")) if snaps else None

    def acks(self, uid: int, kind: str) -> list[Any]:
        return [e.payload for e in self.of(uid, "ack") if getattr(e.payload, "kind", None) == kind]
