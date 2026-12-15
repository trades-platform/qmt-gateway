"""Scripted Agent for component/e2e tests (extracted from ``test_review_regressions.py``, tasks §2.2).

Connects to the Gateway's Agent link, registers, answers the Agent RPCs the Gateway issues during recovery and
trading (``place_order``, ``cancel_order``, queries, subscriptions) and lets tests inject real
``ack``/``order_update``/``trade`` events with ``send(...)``. Per-method ``handlers`` override the canned replies.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import time
from typing import Any

from qmt_gateway.constants import MSG_REGISTER, MSG_REGISTER_ACK, MSG_RPC_REQ, MSG_RPC_RESP
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.protocol.codec import CODEC_JSON, decode_envelope, decode_payload_dict, encode_envelope
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.registry import create_client
from qmt_gateway.transport.spi import ClientTransport, Prio, TransportOptions

TOK_A = "review_reg_token_a_must_be_at_least_32_characters"
TOK_B = "review_reg_token_b_must_be_at_least_32_characters"

RpcHandler = Callable[["ScriptedAgent", int, dict[str, Any]], None]


async def wait_until(pred: Any, timeout: float = 5.0, interval: float = 0.01) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def reg_payload(
    agent_id: str,
    provider: str,
    token: str,
    accounts: list[dict[str, str]],
    instance_id: str = "inst-1",
) -> dict[str, Any]:
    return {
        "agent_id": agent_id,
        "provider": provider,
        "instance_id": instance_id,
        "auth_token": token,
        "accounts": accounts,
        "codecs": ["json"],
        "agent_version": "1.0.0",
        "py_version": "3.6.8",
        "dispatch_mode": "resident",
        "caps": [],
        "missing_api": [],
        "aseq_head": 0,
        "retx_low_aseq": 0,
        "retx_overflow": False,
        "active_quote_subs": [],
        "whole_quote_active": False,
        "boot_us": 1764630000000000,
        "host": "test-host",
    }


class ScriptedAgent:
    def __init__(self, url: str) -> None:
        self.rx: asyncio.Queue[tuple[Any, str]] = asyncio.Queue()
        self.disconnected = asyncio.Event()
        self.rpc_reqs: list[tuple[int, str, dict[str, Any]]] = []
        # Per-method override: ``handler(agent, req_id, params)`` replaces the canned reply (may answer later/never).
        self.handlers: dict[str, RpcHandler] = {}
        self.last_sid: int | None = None  # envelope ``sid`` (link epoch) of the request being handled
        self.cli: ClientTransport = create_client(url, TransportOptions(), self)

    async def connect(self) -> None:
        await self.cli.connect(2.0)

    def on_frame(self, frame: bytes) -> None:
        env, c = decode_envelope(frame)
        if env.t == MSG_RPC_REQ and env.id is not None and env.m is not None:
            p = decode_payload_dict(env.p, c)
            self.rpc_reqs.append((env.id, env.m, p))
            handler = self.handlers.get(env.m)
            if handler is not None:
                self.last_sid = env.sid
                handler(self, env.id, p)
            elif env.m == "sys.ping":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"pong": True})
            elif env.m == "query_orders":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"orders": [], "count": 0, "total_seen": 0, "aseq_at": 0})
            elif env.m == "query_trades":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"trades": [], "count": 0, "total_seen": 0, "aseq_at": 0})
            elif env.m == "query_positions":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"positions": [], "aseq_at": 0})
            elif env.m == "query_account":
                resp_p: dict[str, Any] = {
                    "account": {
                        "broker_account_id": p["broker_account_id"],
                        "account_type": p["account_type"],
                    },
                    "aseq_at": 0,
                }
                if p.get("include_debts"):
                    resp_p["debts"] = []
                self.send(t=MSG_RPC_RESP, id=env.id, p=resp_p)
            elif env.m == "place_order":
                self.send(
                    t=MSG_RPC_RESP,
                    id=env.id,
                    p={"dispatched": True, "broker_tag": p["broker_tag"], "aseq_at": 0},
                )
            elif env.m == "cancel_order":
                self.send(t=MSG_RPC_RESP, id=env.id, p={"accepted": True, "aseq_at": 0})
            elif env.m in ("subscribe_quote", "unsubscribe_quote", "subscribe_whole_quote"):
                self.send(t=MSG_RPC_RESP, id=env.id, p={"aseq_at": 0})
        self.rx.put_nowait((env, c))

    def on_disconnect(self, reason: str) -> None:
        self.disconnected.set()

    def send(
        self,
        *,
        t: str,
        p: Any = None,
        id: int | None = None,
        aseq: int | None = None,
    ) -> None:
        raw = encode_envelope(t=t, ts_us=1764633600000000, codec=CODEC_JSON, id=id, aseq=aseq, p=p)
        self.cli.send(raw, prio=Prio.HI)

    def send_raw(self, raw: bytes) -> None:
        self.cli.send(raw, prio=Prio.HI)

    async def recv_type(self, expected_t: str, timeout: float = 2.0) -> tuple[Any, str]:
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            rem = max(0.01, deadline - asyncio.get_running_loop().time())
            env, c = await asyncio.wait_for(self.rx.get(), timeout=rem)
            if env.t == expected_t:
                return env, c

    def close(self) -> None:
        self.cli.close("test_done")


async def connect_ready_agent(
    svc: GatewayService,
    agent_id: str = "htsc-01",
    provider: str = "htsc",
    token: str = TOK_A,
    accounts: list[dict[str, str]] | None = None,
    *,
    instance_id: str = "inst-1",
    handlers: dict[str, RpcHandler] | None = None,
) -> ScriptedAgent:
    accts = (
        accounts
        if accounts is not None
        else [
            {"broker_account_id": "8880001", "account_type": "STOCK"},
            {"broker_account_id": "8880002", "account_type": "CREDIT"},
        ]
    )
    cli = ScriptedAgent(svc.bound_addresses[0])
    if handlers:
        cli.handlers.update(handlers)
    await cli.connect()
    cli.send(t=MSG_REGISTER, id=1, p=reg_payload(agent_id, provider, token, accts, instance_id=instance_id))
    await cli.recv_type(MSG_REGISTER_ACK, timeout=5.0)
    logical = [a.account_id for a in svc._app.router.accounts_for_agent(agent_id)]
    await wait_until(lambda: all(svc._app.agents.account_state(a) is AccountReadiness.READY for a in logical))
    return cli
