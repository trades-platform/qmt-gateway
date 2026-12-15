"""Helpers for the northbound RPC component tests (tasks §15): scripted Agent replies, order seeding, error checks.

``AgentScript`` wraps a :class:`ScriptedAgent` and installs canned replies for the reference-data / history methods
the hub forwards (``get_market_data``, ``get_instrument_detail``, ``get_etf_info``, sectors, trading dates,
downloads). Any method can be switched to *hold* mode (requests are queued, answered later with :meth:`release`), which
is how tests keep Agent requests "in flight" while the FakeClock stands still.
"""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Callable, Mapping
from typing import Any

from qmt_gateway.constants import MSG_RPC_RESP
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import OrderBiz
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.northbound.errors import NB_ERROR_MESSAGES
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.service import GatewayService
from tests.helpers.nb_client import Frame, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK
from tests.helpers.scripted_agent import ScriptedAgent

Payload = Mapping[str, Any] | Callable[[dict[str, Any]], Mapping[str, Any]]


def market_table(rows: int = 1, cols: int = 2) -> dict[str, Any]:
    return {
        "columns": [f"c{i}" for i in range(cols)],
        "index": [20250101 + i for i in range(rows)],
        "rows": [[float(r + c) for c in range(cols)] for r in range(rows)],
    }


def _market_data(p: dict[str, Any]) -> dict[str, Any]:
    return {"data": {sym: market_table() for sym in p["symbols"]}}


_JOBS = Counter[str]()


def _download(p: dict[str, Any]) -> dict[str, Any]:
    _JOBS["n"] += 1
    return {"job_id": f"job-{_JOBS['n']:04d}", "state": "QUEUED", "total": len(p["symbols"]), "queued_us": 1}


DEFAULT_REPLIES: Mapping[str, Payload] = {
    "query_account": lambda p: {
        "account": {"broker_account_id": p["broker_account_id"], "account_type": p["account_type"]},
        **({"debts": []} if p.get("include_debts") else {}),
        "aseq_at": 0,
    },
    "query_positions": lambda p: {"positions": [], "aseq_at": 0},
    "subscribe_quote": lambda p: {"aseq_at": 0},
    "get_full_tick": lambda p: {"f": 1, "rows": [], "missing": list(p["symbols"])},
    "get_market_data": _market_data,
    "get_instrument_detail": lambda p: {"detail": {"InstrumentName": "TEST", "PriceTick": 0.01}},
    "get_etf_info": lambda p: {"info": {"stocks_count": 3, "nav": 1.2345}},
    "get_sector_list": lambda p: {"sectors": ["SW1", "SW2"]},
    "get_sector_stocks": lambda p: {"sector": p["sector"], "symbols": ["600000.SH", "000001.SZ"]},
    "get_trading_dates": lambda p: {"market": p.get("market", "SH"), "dates": ["20261201", "20261202"]},
    "get_divid_factors": lambda p: {"symbol": p["symbol"], "columns": [], "rows": []},
    "download_history_data": _download,
    "download_status": lambda p: {"job_id": p["job_id"], "state": "DONE", "total": 1, "done": 1, "queued_us": 1},
}


class AgentScript:
    """Canned / held replies on top of a :class:`ScriptedAgent` (requests are recorded in ``agent.rpc_reqs``)."""

    def __init__(self, agent: ScriptedAgent, replies: Mapping[str, Payload] | None = None) -> None:
        self.agent = agent
        self.held: dict[str, deque[tuple[int, dict[str, Any]]]] = {}
        self.answered: Counter[str] = Counter()
        self.max_outstanding = 0
        self._watch: frozenset[str] = frozenset()
        for method, payload in {**DEFAULT_REPLIES, **(replies or {})}.items():
            self.reply(method, payload)

    # ---- observation

    def calls(self, method: str) -> int:
        return sum(1 for _, m, _ in self.agent.rpc_reqs if m == method)

    def params(self, method: str) -> list[dict[str, Any]]:
        return [p for _, m, p in self.agent.rpc_reqs if m == method]

    def outstanding(self, methods: frozenset[str] | None = None) -> int:
        return sum(len(q) for m, q in self.held.items() if methods is None or m in methods)

    def watch(self, methods: frozenset[str]) -> None:
        """Track the peak number of held (unanswered) requests of ``methods`` (:attr:`max_outstanding`)."""
        self._watch = methods
        self.max_outstanding = self.outstanding(methods)

    # ---- behaviour

    def reply(self, method: str, payload: Payload) -> None:
        def handler(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
            body = payload(p) if callable(payload) else payload
            agent.send(t=MSG_RPC_RESP, id=rid, p=dict(body))
            self.answered[method] += 1

        self.agent.handlers[method] = handler

    def fail(self, method: str, code: str, msg: str = "agent side failure with internals 8880001") -> None:
        def handler(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
            agent.send_raw(
                encode_envelope(t=MSG_RPC_RESP, ts_us=1, codec=CODEC_JSON, id=rid, e=ErrorBody(code=code, msg=msg))
            )

        self.agent.handlers[method] = handler

    def hold(self, method: str) -> None:
        q = self.held.setdefault(method, deque())

        def handler(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
            q.append((rid, p))
            if method in self._watch:
                self.max_outstanding = max(self.max_outstanding, self.outstanding(self._watch))

        self.agent.handlers[method] = handler

    def release(self, method: str, payload: Payload | None = None, n: int | None = None) -> int:
        """Answer up to ``n`` held requests of ``method`` (FIFO) with ``payload`` (default canned reply)."""
        q = self.held.get(method, deque())
        body_of = payload if payload is not None else DEFAULT_REPLIES.get(method, {})
        done = 0
        while q and (n is None or done < n):
            rid, p = q.popleft()
            body = body_of(p) if callable(body_of) else body_of
            self.agent.send(t=MSG_RPC_RESP, id=rid, p=dict(body))
            self.answered[method] += 1
            done += 1
        return done


# ---------------------------------------------------------------------------------------------- orders


def strategy_ctx(
    sid: str, accounts: tuple[str, ...], *, can_trade: bool = True, observe_all: bool = False
) -> CallerContext:
    return CallerContext(
        caller_id=f"strategy:{sid}:seed",
        caller_kind="strategy",
        allowed_accounts=frozenset(accounts),
        allowed_owners=frozenset({sid}),
        can_trade=can_trade,
        observe_all=observe_all,
    )


async def seed_order(
    svc: GatewayService, sid: str, cid: str, *, account: str = STOCK, qty: int = 100, symbol: str = "600000.SH"
) -> int:
    """Place an order for ``sid`` directly through the facade (another strategy / account than the session's)."""
    res = await svc.place_order(
        strategy_ctx(sid, (STOCK, CREDIT)),
        PlaceOrderCmd(sid, cid, account, OrderBiz.BUY, symbol, qty=qty, price_e4=100_000),
    )
    return res.order.order_uid


def order_params(cid: str, *, account: str = STOCK, qty: int = 100, **extra: Any) -> dict[str, Any]:
    return {
        "account_id": account,
        "client_order_id": cid,
        "biz": "BUY",
        "symbol": "600000.SH",
        "qty": qty,
        "price_e4": 100_000,
        **extra,
    }


async def place(cli: NbTestClient, cid: str, **kw: Any) -> Frame:
    return await cli.rpc("place_order", order_params(cid, **kw))


# ---------------------------------------------------------------------------------------------- assertions


def assert_error(f: Frame, code: str, data: Any = None) -> None:
    assert f.t == "rpc_resp" and f.p is None, (f.t, repr(f.p)[:200], f.e)
    assert f.e is not None and f.e["code"] == code, f.e
    assert f.e["msg"] == NB_ERROR_MESSAGES[code], f.e
    if data is not None:
        assert f.e.get("data") == data, f.e
