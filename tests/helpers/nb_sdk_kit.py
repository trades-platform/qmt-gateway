"""Shared helpers of the SDK behaviour tests (``tests/component/test_nb_sdk_{tasks,cursor,backoff,resub}.py``).

* FakeClock driving: :func:`tick_until` advances the clock in small steps while real loopback I/O and the SDK timers
  (which poll a non-``SystemClock`` every 5 ms of real time) run.
* Fake-server scripting: :func:`conn_at` returns the ``i``-th accepted :class:`FakeConn` (indexes are stable, the
  accept queue is never used), :func:`live` connects a client to ``LIVE``.
* Real hub: :func:`hub_client` (``GatewayClient`` on an :class:`NbHarness`, sharing its FakeClock), :func:`emit`
  (commit events through the service event bus as the OMS does), :func:`drop_session` (abrupt server-side reset).
* :class:`Gate`: a blocking point for async handlers.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.sdk import GatewayClient
from qmt_gateway.storage.db import UnitOfWork
from tests.helpers.nb_fake_server import EPOCH_A, STOCK, FakeConn, FakeNbServer, sample_order, sdk_client
from tests.helpers.nb_harness import NbHarness
from tests.helpers.transport_kit import wait_until


async def tick_until(
    clock: FakeClock, pred: Callable[[], bool], *, step: float = 0.25, timeout: float = 10.0, pause: float = 0.01
) -> None:
    """Advance ``clock`` by ``step`` (then yield ``pause`` real seconds) until ``pred()`` holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(pause)


async def advance(clock: FakeClock, seconds: float, *, step: float = 0.1, pause: float = 0.005) -> None:
    """Advance ``clock`` by ``seconds`` in ``step`` increments, yielding to the loop after each step."""
    done = 0.0
    while done < seconds - 1e-9:
        d = min(step, seconds - done)
        clock.advance(d)
        done += d
        await asyncio.sleep(pause)


async def conn_at(srv: FakeNbServer, index: int, *, clock: FakeClock | None = None, timeout: float = 5.0) -> FakeConn:
    """The ``index``-th connection (0-based) of ``srv``; with ``clock`` the backoff is ticked away meanwhile."""
    if clock is not None:
        await tick_until(clock, lambda: len(srv.conns) > index, step=0.5, timeout=timeout)
    else:
        await wait_until(lambda: len(srv.conns) > index, timeout=timeout)
    return srv.conns[index]


async def handshake(
    srv: FakeNbServer, index: int, *, clock: FakeClock | None = None, **ack: Any
) -> tuple[FakeConn, dict[str, Any]]:
    """Wait for connection ``index``, its ``hello`` (proof must be valid) and answer ``hello_ack(**ack)``."""
    conn = await conn_at(srv, index, clock=clock)
    hello = await conn.expect_hello()
    assert conn.proof_ok, "client proof rejected"
    ack.setdefault("seq_epoch", EPOCH_A)
    conn.ack(**ack)
    return conn, hello


async def live(
    srv: FakeNbServer,
    clock: FakeClock,
    *,
    heads: Mapping[str, tuple[int, int]] | None = None,
    ack: Mapping[str, Any] | None = None,
    **kw: Any,
) -> tuple[GatewayClient, FakeConn]:
    """Start a client on ``srv`` (``sdk_client`` keyword arguments) and bring it to ``LIVE`` on a new connection."""
    idx = len(srv.conns)
    cli = sdk_client(srv, clock=clock, **kw)
    await cli.start()
    conn, _hello = await handshake(srv, idx, **dict(ack or {}))
    conn.replay_done_all(heads)
    await asyncio.wait_for(cli.wait_ready(), 5)
    return cli, conn


class Gate:
    """Async blocking point: ``await gate.wait()`` blocks until :meth:`open`; ``entered`` counts arrivals."""

    def __init__(self) -> None:
        self._evt = asyncio.Event()
        self.entered = 0

    async def wait(self) -> None:
        self.entered += 1
        await self._evt.wait()

    def open(self) -> None:
        self._evt.set()

    def close(self) -> None:
        self._evt.clear()


def store_doc(
    accounts: Mapping[str, tuple[str, int]],
    *,
    latest: str = EPOCH_A,
    observe_all: bool = False,
    gateway_id: str = "qgw-fake",
    strategy_id: str = "alpha1",
) -> dict[str, Any]:
    return {
        "v": 1,
        "strategy_id": strategy_id,
        "gateway_id": gateway_id,
        "observe_all": observe_all,
        "latest_epoch": latest,
        "accounts": {acc: {"epoch": e, "seq": s} for acc, (e, s) in accounts.items()},
    }


def write_store(path: Path, doc: Mapping[str, Any]) -> bytes:
    raw = json.dumps(doc).encode()
    path.write_bytes(raw)
    return raw


def read_store(path: Path) -> dict[str, Any]:
    out: dict[str, Any] = json.loads(path.read_bytes())
    return out


# ---------------------------------------------------------------------------------------------- real hub


def hub_client(h: NbHarness, **kw: Any) -> GatewayClient:
    """``GatewayClient`` for ``alpha1`` on the harness listener (shares the harness FakeClock)."""
    sid = kw.pop("strategy_id", "alpha1")
    kw.setdefault("accounts", [STOCK])
    kw.setdefault("clock", h.clock)
    return GatewayClient(h.url(), sid, h.secret(sid), **kw)


def emit(h: NbHarness, acc: str, n: int, *, strategy_id: str = "alpha1") -> None:
    """Commit ``n`` ``order_update`` events of ``strategy_id`` on ``acc`` through the service event bus."""
    app = h.svc._app
    with UnitOfWork(app.db) as uow:
        for _ in range(n):
            app.bus.emit(uow, acc, strategy_id, "order_update", None, sample_order(acc, strategy_id=strategy_id))


def drop_session(h: NbHarness, sid: str = "alpha1") -> None:
    """Abrupt reset of the strategy's ACTIVE session on the server side (no ``bye``)."""
    s = h.session_of(sid)
    assert s is not None, f"no active session for {sid}"
    tr = getattr(s.peer, "_transport", None)
    assert tr is not None
    tr.abort()


__all__ = [
    "Gate",
    "advance",
    "conn_at",
    "drop_session",
    "emit",
    "handshake",
    "hub_client",
    "live",
    "read_store",
    "store_doc",
    "tick_until",
    "write_store",
]
