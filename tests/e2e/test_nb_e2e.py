"""Northbound end-to-end matrix (tasks §22.1–§22.2): T-NB-E2E-01..11.

Real stack per test: ``GatewayService`` + ``start_northbound`` (listeners loaded from YAML through
``load_config_text``) + a scripted broker behind ``tests/helpers/scripted_agent.py`` (acks ``place_order`` with an
``order_update`` under a contract number, fills through reliable ``trade``/``order_update`` callbacks, completes
``cancel_order``, answers the reconciliation queries from its book) + the SDK ``GatewayClient``.

Time: the Gateway runs on its own ``FakeClock`` without ticker (grace periods move only through :meth:`_Gateway.advance`
+ ``tick()``); each SDK client runs on a separate ``FakeClock`` (``_tick_until`` drives backoff and cursor flushes), so
reconnects and grace expiry are deterministic and no real-time sleeps are needed. Gateway restarts stop the
northbound handle and the service and start new ones on the same database file and the same client-facing address
(a fixed port; on Windows a stable relay in front of a fresh port, see ``_RELAY_RESTARTS``).

SDK seams (``ClientHooks.transport_factory``): the ``npipe(Fake)`` leg dials the fake-NPFS pipe listener; off Windows
the SDK refuses ``npipe://`` at construction by design, so it is given a placeholder loopback ``tcp://`` URL that the
factory never dials (plaintext local IPC on both sides: identical SDK code path). :class:`_Tap` wraps the real
transport to lose one RPC response together with the connection (T-NB-E2E-10/11).
"""

from __future__ import annotations

import asyncio
import contextlib
import gc
import itertools
import json
import os
import random
import socket
import ssl
import sys
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    MSG_RPC_RESP,
    NB_SCHEMES,
    STATUS_CANCELED,
    STATUS_PART_CANCEL,
    STATUS_PART_SUCC,
    STATUS_REPORTED,
    STATUS_SUCCEEDED,
)
from qmt_gateway.domain.models import Order
from qmt_gateway.northbound.runtime import NorthboundHandle, start_northbound
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.protocol.codec import decode_envelope
from qmt_gateway.sdk import (
    ClientHandlers,
    ClientState,
    GatewayClient,
    GatewayError,
    NbEvent,
    TlsClientSettings,
)
from qmt_gateway.sdk.client import ClientHooks, TransportFactory
from qmt_gateway.service import GatewayService
from qmt_gateway.transport import registry
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, Endpoint, Prio, SessionSecurity
from qmt_gateway.transport.spi import TransportOptions
from qmt_gateway.transport.tls import CB_TYPE_CERT_SHA256
from tests.agent.fake_npfs import FakeNpfs, FakeServerBackend
from tests.helpers.nb_client import ProxyWsClientTransport
from tests.helpers.nb_harness import STOCK, config_yaml, secret_for
from tests.helpers.pki import PkiMaterial, cert_fingerprint
from tests.helpers.scripted_agent import ScriptedAgent, connect_ready_agent, wait_until

pytestmark = [pytest.mark.e2e]

SID = "alpha1"
COD = "cod1"
GATEWAY_ID = "qgw-test"
PROXY_SECRET = secret_for("e2e-edge-proxy")
FORGED_IP = "203.0.113.66"
NPIPE_CLIENT_PID = 4242
NPIPE_SERVER_PID = 7000
# Large heartbeat window: the SDK FakeClock is advanced through backoffs while the Gateway clock (and its hb) is not.
NB_TIMING: dict[str, Any] = {"hb_interval_ms": 5000, "hb_timeout_ms": 60000, "duplicate_probe_timeout_ms": 6000}
_SEQ = itertools.count(1)
# Windows listeners use SO_EXCLUSIVEADDRUSE, which may refuse to rebind a port while connections the server closed
# linger in TIME_WAIT: there a restarted Gateway listens on a fresh port behind a stable relay (the "network").
_RELAY_RESTARTS = sys.platform == "win32"


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


def _ipv6_loopback() -> bool:
    try:
        s = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    except OSError:
        return False
    try:
        s.bind(("::1", 0))
        return True
    except OSError:
        return False
    finally:
        s.close()


async def _tick_until(clock: FakeClock, pred: Callable[[], bool], step: float = 0.25, timeout: float = 10.0) -> None:
    """Advance an SDK FakeClock in ``step`` increments (letting its timers run) until ``pred()`` holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(0.01)


# ============================================================================================ scripted broker


class _Broker:
    """Counter behind the ScriptedAgent. Survives Gateway restarts (same agent ``instance_id``, ``aseq`` continues):
    ``place_order`` → dispatched + ``order_update{50}`` under a new contract number; :meth:`fill` → ``trade`` +
    ``order_update{55|56}``; ``cancel_order`` → accepted + ``order_update{53|54}`` (with ``hold_cancels`` only
    accepted until :meth:`release_cancels`); ``query_orders/query_trades`` answer from the book (reconciliation after a
    re-register)."""

    def __init__(self) -> None:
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
        sysid = f"E2E{next(self._ids):06d}"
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
            "trade_id": f"T{next(self._ids):06d}",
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


# ============================================================================================ gateway process


class _Gateway:
    """One Gateway "process" (service + Agent link + northbound) that can be stopped and started again on the same
    database file. ``fronts`` are ``(listener index, relay)`` pairs re-pointed to the bound port after every start."""

    def __init__(
        self,
        tmp_path: Path,
        broker: _Broker,
        *,
        listeners: list[Mapping[str, Any]],
        strategies: Mapping[str, Mapping[str, Any]] | None = None,
        northbound: Mapping[str, Any] | None = None,
        fronts: Sequence[tuple[int, _Pump]] = (),
    ) -> None:
        self.db_path = tmp_path / "gateway.db"
        self.text = config_yaml(
            self.db_path,
            strategies=strategies if strategies is not None else {SID: {"allowed_accounts": [STOCK]}},
            listeners=list(listeners),
            northbound={"gateway_id": GATEWAY_ID, **NB_TIMING, **(northbound or {})},
        )
        self.clock = FakeClock()
        self.broker = broker
        self.service: GatewayService | None = None
        self.agent: ScriptedAgent | None = None
        self.handle: NorthboundHandle | None = None
        self.fronts = list(fronts)
        self.starts = 0

    async def start(self) -> None:
        cfg = load_config_text(self.text)
        self.service = await GatewayService.start(
            cfg, clock=self.clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
        )
        self.broker.svc = self.service
        self.agent = await connect_ready_agent(self.service, handlers=self.broker.handlers())
        self.broker.agent = self.agent
        self.handle = await start_northbound(self.service, cfg, run_ticker=False)
        assert self.handle is not None
        for idx, front in self.fronts:
            front.upstream_port = Endpoint.parse(self.handle.bound_addresses[idx]).port
        self.starts += 1

    async def stop(self) -> None:
        if self.handle is not None:
            await self.handle.stop(0.5)
            self.handle = None
        if self.agent is not None:
            self.agent.close()
            self.agent = None
        if self.service is not None:
            await self.service.stop(grace_s=0.2)
            self.service = None

    async def restart(self, *wait_backoff: GatewayClient) -> None:
        await self.stop()
        if wait_backoff:
            # Wait for connected SDK clients to finish receiving bye:server_stop and tearing down
            # (including SeqStore's worker-thread fsync/os.replace) before starting the new Gateway.
            await wait_until(lambda: all(c.state is ClientState.BACKOFF for c in wait_backoff))
        await self.start()

    @property
    def svc(self) -> GatewayService:
        assert self.service is not None
        return self.service

    @property
    def nb(self) -> NorthboundHandle:
        assert self.handle is not None
        return self.handle

    def session(self, sid: str = SID) -> NbSession | None:
        return self.nb.hub.active.get(sid)

    def advance(self, seconds: float) -> None:
        """Gateway time only: FakeClock + one northbound tick (grace timers, heartbeats)."""
        self.clock.advance(seconds)
        self.nb.tick()

    def order(self, uid: int) -> Order:
        o = self.svc._app.oms.get_or_load(uid)
        assert o is not None
        return o

    def sysid(self, uid: int) -> str:
        sysid = self.order(uid).broker_order_id
        assert sysid is not None
        return sysid

    def own_seqs(self, acc: str = STOCK, sid: str = SID) -> list[int]:
        """Ground truth: every stored event of ``sid`` on ``acc`` (what a non-``observe_all`` client must see)."""
        rows = self.svc._app.db.conn.execute(
            "SELECT seq FROM account_events WHERE account_id = ? AND owner_strategy_id = ? ORDER BY seq", (acc, sid)
        ).fetchall()
        return [int(r[0]) for r in rows]

    async def agent_barrier(self) -> None:
        """Round trip on the Agent link (FIFO): every Agent request issued before has reached the counter."""
        await self.svc._app.agents.call_agent("htsc-01", "sys.ping", {}, timeout_s=5.0)

    def cut(self, sid: str = SID) -> None:
        """Drop the strategy's connection from the Gateway side (no ``bye``): the client sees a plain disconnect."""
        s = self.session(sid)
        assert s is not None
        s.peer.close("e2e_cut")


# ============================================================================================ SDK side


class _Recorder:
    """Everything one SDK client instance delivered to its handlers."""

    def __init__(self) -> None:
        self.events: list[NbEvent] = []
        self.resyncs: list[tuple[str, int, str]] = []
        self.states: list[tuple[ClientState, str | None]] = []

    def handlers(self) -> ClientHandlers:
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
        return [e for e in self.events if _uid(e) == uid and (typ is None or e.type == typ)]

    def state_of(self, uid: int) -> str | None:
        snaps = [e.payload for e in self.of(uid, "order_update")]
        return str(getattr(snaps[-1], "state")) if snaps else None

    def acks(self, uid: int, kind: str) -> list[Any]:
        return [e.payload for e in self.of(uid, "ack") if getattr(e.payload, "kind") == kind]


def _uid(e: NbEvent) -> int:
    p = e.payload
    order = getattr(p, "order", None)
    return int(getattr(order if order is not None else p, "order_uid"))


@dataclass
class _Leg:
    """One transport of the matrix: the Gateway listener and how the SDK dials it (``factory`` replaces the SDK's
    transport creation; ``front`` is a relay re-pointed to the listener after every Gateway start)."""

    name: str
    listener: dict[str, Any]
    url: str
    tls: TlsClientSettings | None = None
    factory: TransportFactory | None = None
    check: Callable[[SessionSecurity], None] = lambda sec: None
    front: _Pump | None = None


def _client(
    leg: _Leg,
    store: Path | None,
    rec: _Recorder,
    clock: FakeClock,
    *,
    sid: str = SID,
    factory: TransportFactory | None = None,
) -> GatewayClient:
    return GatewayClient(
        leg.url,
        sid,
        secret_for(sid),
        accounts=[STOCK],
        tls=leg.tls,
        channel_binding="required",
        expected_gateway_id=GATEWAY_ID,
        seq_store_path=str(store) if store is not None else None,
        initial_replay="earliest",
        handlers=rec.handlers(),
        clock=clock,
        rng=random.Random(20261208),
        _hooks=ClientHooks(transport_factory=factory or leg.factory),
    )


async def _live(cli: GatewayClient, clock: FakeClock) -> None:
    await _tick_until(clock, lambda: cli.state is ClientState.LIVE)


def _stored(store: Path, acc: str = STOCK) -> int | None:
    try:
        rec = json.loads(store.read_bytes())["accounts"].get(acc)
    except (OSError, ValueError):
        return None
    return None if rec is None else int(rec["seq"])


async def _place(cli: GatewayClient, gw: _Gateway, rec: _Recorder, qty: int) -> int:
    """``place_order`` through the SDK; returns once the broker's acceptance reached the SDK as an event."""
    res = await cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=qty, price_e4=100_000)
    assert res.duplicate is False and res.ack_seq is not None
    uid = res.order.order_uid
    await wait_until(lambda: rec.state_of(uid) == "ACCEPTED")
    assert [a.accepted for a in rec.acks(uid, "PLACE")] == [True]
    return uid


# ---- transport wrapper (lost responses)


class _TapConn(ClientTransport):
    """One wrapped SDK connection: the SDK's transport, and the handler of the real transport underneath."""

    def __init__(self, tap: _Tap, handler: ClientHandler) -> None:
        self.tap = tap
        self.handler = handler
        self.inner: ClientTransport | None = None
        self.lose_rid: int | None = None
        self.blackhole = False

    async def connect(self, timeout_s: float) -> None:
        assert self.inner is not None
        await self.inner.connect(timeout_s)

    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
        assert self.inner is not None
        with contextlib.suppress(Exception):
            env, _codec = decode_envelope(frame)
            if env.t == "rpc_req" and env.m is not None and env.id is not None:
                self.tap.requests.append(env.m)
                if env.m == self.tap.lose_method:
                    self.tap.lose_method = None
                    self.lose_rid = env.id
        return self.inner.send(frame, prio, coalesce_key)

    def close(self, reason: str) -> None:
        assert self.inner is not None
        self.inner.close(reason)

    @property
    def closed(self) -> bool:
        assert self.inner is not None
        return self.inner.closed

    def security(self) -> SessionSecurity:
        assert self.inner is not None
        return self.inner.security()

    def pause_reading(self) -> None:
        assert self.inner is not None
        self.inner.pause_reading()

    def resume_reading(self) -> None:
        assert self.inner is not None
        self.inner.resume_reading()

    # ClientHandler face of the inner transport
    def on_frame(self, frame: bytes) -> None:
        if self.blackhole:
            return
        if self.lose_rid is not None:
            with contextlib.suppress(Exception):
                env, _codec = decode_envelope(frame)
                if env.t == "rpc_resp" and env.id == self.lose_rid:
                    # The response is lost on the wire and the connection drops right after it.
                    self.tap.lost.append(self.lose_rid)
                    self.blackhole = True
                    asyncio.get_running_loop().call_soon(self.close, "e2e_response_lost")
                    return
        self.handler.on_frame(frame)

    def on_disconnect(self, reason: str) -> None:
        self.handler.on_disconnect(reason)


class _Tap:
    """``ClientHooks.transport_factory`` that wraps the real transport of every SDK connection: records the methods
    of written ``rpc_req`` frames and, once armed with :meth:`lose`, drops the response of the next request of that
    method and closes the connection (the request was executed by the Gateway, the answer never arrives)."""

    def __init__(self, inner: TransportFactory | None = None) -> None:
        self.inner = inner
        self.requests: list[str] = []
        self.lose_method: str | None = None
        self.lost: list[int] = []
        self.conns: list[_TapConn] = []

    def lose(self, method: str) -> None:
        self.lose_method = method

    def factory(self, url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
        conn = _TapConn(self, handler)
        if self.inner is not None:
            conn.inner = self.inner(url, opts, conn)
        else:
            conn.inner = registry.create_client(url, opts, conn, allowed_schemes=NB_SCHEMES)
        self.conns.append(conn)
        return conn


# ---- edge reverse proxy (topology P1) and a cuttable network path


class _Pump:
    """asyncio relay server base: ``upstream_port`` is the Gateway listener it forwards to."""

    def __init__(self, upstream_port: int = 0) -> None:
        self.upstream_port = upstream_port
        self.server: asyncio.Server | None = None
        self.port = 0
        self.tasks: set[asyncio.Task[Any]] = set()
        self.writers: list[asyncio.StreamWriter] = []

    async def _serve(self, host: str, ctx: ssl.SSLContext | None) -> None:
        self.server = await asyncio.start_server(self._accept_wrapper, host, 0, ssl=ctx)
        self.port = int(self.server.sockets[0].getsockname()[1])

    async def _accept_wrapper(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)
        self.writers.append(cw)
        try:
            await self._accept(cr, cw)
        except (ConnectionError, OSError, ssl.SSLError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            cw.close()

    async def _accept(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter) -> None:
        raise NotImplementedError

    @staticmethod
    async def _copy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except (ConnectionError, OSError, ssl.SSLError):
            pass
        finally:
            writer.close()

    async def _relay(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter, ur: asyncio.StreamReader,
                     uw: asyncio.StreamWriter) -> None:  # fmt: skip
        self.writers.append(uw)
        await asyncio.gather(self._copy(cr, uw), self._copy(ur, cw), return_exceptions=True)

    async def close(self) -> None:
        if self.server is not None:
            self.server.close()
        for w in self.writers:
            w.transport.abort()
        for t in list(self.tasks):
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.server is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.server.wait_closed(), 2.0)


class _Edge(_Pump):
    """Same-host edge reverse proxy of topology P1: terminates ``wss`` (TLS 1.3 only, runtime-PKI edge certificate),
    then per request REMOVES every client-supplied forwarding/proxy header, writes a single-item ``X-Forwarded-For``
    with the TCP peer address and injects ``X-QGW-Proxy-Secret`` before forwarding the upgrade to the Gateway's
    loopback ``ws://`` listener; afterwards bytes are pumped both ways."""

    DROP = frozenset({"x-forwarded-for", "forwarded", "x-real-ip", "x-qgw-proxy-secret"})

    def __init__(self, host: str, upstream_port: int, cert: Path, key: Path) -> None:
        super().__init__(upstream_port)
        self.host = host
        self.ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        self.ctx.load_cert_chain(str(cert), str(key))
        self.ctx.set_alpn_protocols(["http/1.1"])
        self.client_heads: list[str] = []
        self.forwarded_heads: list[str] = []
        self.peers: list[str] = []
        self.tls_versions: list[str | None] = []

    async def start(self) -> _Edge:
        await self._serve(self.host, self.ctx)
        return self

    async def _accept(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter) -> None:
        peer_ip = str(cw.get_extra_info("peername")[0])
        ssl_obj = cw.get_extra_info("ssl_object")
        self.tls_versions.append(ssl_obj.version() if ssl_obj is not None else None)
        head = (await cr.readuntil(b"\r\n\r\n")).decode("latin-1")
        self.client_heads.append(head)
        request_line, *lines = head[:-4].split("\r\n")
        kept = [ln for ln in lines if ln.split(":", 1)[0].strip().lower() not in self.DROP]
        out = "\r\n".join([request_line, *kept, f"X-Forwarded-For: {peer_ip}", f"X-QGW-Proxy-Secret: {PROXY_SECRET}"])
        self.forwarded_heads.append(out)
        self.peers.append(peer_ip)
        ur, uw = await asyncio.open_connection("127.0.0.1", self.upstream_port)
        uw.write((out + "\r\n\r\n").encode("latin-1"))
        await self._relay(cr, cw, ur, uw)


class _NetPath(_Pump):
    """Plain TCP relay standing for the network between client and Gateway; :meth:`cut` resets every connection
    (both directions, RST) like a pulled cable, new connections are relayed again afterwards."""

    def __init__(self, upstream_port: int = 0) -> None:
        super().__init__(upstream_port)
        self.pairs: list[tuple[asyncio.StreamWriter, asyncio.StreamWriter]] = []

    async def start(self) -> _NetPath:
        await self._serve("127.0.0.1", None)
        return self

    async def _accept(self, cr: asyncio.StreamReader, cw: asyncio.StreamWriter) -> None:
        ur, uw = await asyncio.open_connection("127.0.0.1", self.upstream_port)
        self.pairs.append((cw, uw))
        await self._relay(cr, cw, ur, uw)

    def cut(self) -> None:
        for cw, uw in self.pairs:
            cw.transport.abort()
            uw.transport.abort()
        self.pairs.clear()


# ============================================================================================ legs


@contextlib.contextmanager
def _fake_npipe(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeNpfs]:
    """Gateway ``npipe://`` listeners on the fake NPFS (registry server factory; restored by ``monkeypatch``)."""
    npfs = FakeNpfs()
    registry._ensure_builtin_registered()
    monkeypatch.setitem(
        registry._SERVERS,
        "npipe",
        lambda ep, opts, handler, limiter, clock: NpipeServerTransport(
            ep,
            opts,
            handler,
            limiter=limiter,
            clock=clock,
            backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=NPIPE_SERVER_PID),
        ),
    )
    yield npfs
    gc.collect()
    npfs.assert_clean()


def _npipe_factory(npfs: FakeNpfs, pipe_url: str) -> TransportFactory:
    def make(url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
        return NpipeClientTransport(
            Endpoint.parse(pipe_url),
            opts,
            handler,
            backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=NPIPE_CLIENT_PID),
        )

    return make


def _tls_listener(pki: PkiMaterial, url: str, **tls: Any) -> dict[str, Any]:
    return {
        "url": url,
        "exposure": "lan",
        "tls": {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key), **tls},
    }


async def _stable_address(listener_tpl: str) -> tuple[str, str, _NetPath | None]:
    """``(listener URL, URL the SDK dials, front)`` for a TCP-family listener that must keep its client-facing address
    across Gateway restarts: one fixed port on POSIX; a stable relay in front of a ``:0`` listener on Windows."""
    if not _RELAY_RESTARTS:
        url = listener_tpl.format(port=_free_port())
        return url, url, None
    front = await _NetPath().start()
    return listener_tpl.format(port=0), listener_tpl.format(port=front.port), front


# ============================================================================================ the story


async def _story(tmp_path: Path, leg: _Leg, *, strategies: Mapping[str, Mapping[str, Any]] | None = None,
                 after_live: Callable[[_Gateway], Any] | None = None) -> None:  # fmt: skip
    """Auth → place_order → fill report (``trade``/``order_update``) → cancel_order → disconnect → events while
    disconnected → reconnect replay (no loss, no duplicate, cursor continuity) → cursor persisted in the store →
    new SDK instance on the same store → Gateway restart on the same database → continue without loss."""
    broker = _Broker()
    fronts = [(0, leg.front)] if leg.front is not None else []
    gw = _Gateway(tmp_path, broker, listeners=[leg.listener], strategies=strategies, fronts=fronts)
    store = tmp_path / "alpha1.seq.json"
    clock = FakeClock()
    rec1, rec2 = _Recorder(), _Recorder()
    c1 = _client(leg, store, rec1, clock)
    c2: GatewayClient | None = None
    try:
        await gw.start()
        # ---- authentication
        await c1.start()
        await _live(c1, clock)
        s = gw.session()
        assert s is not None and s.state is NbState.ACTIVE and s.strategy_id == SID and s.accounts == (STOCK,)
        leg.check(s.security)
        epoch = gw.svc.seq_epoch
        if after_live is not None:
            await after_live(gw)

        # ---- order A: place → broker acceptance → partial fill report → cancel → cancelled (all as live events)
        uid_a = await _place(c1, gw, rec1, 200)
        sys_a = gw.sysid(uid_a)
        gw.broker.fill(sys_a, 100)
        await wait_until(lambda: rec1.state_of(uid_a) == "PARTIALLY_FILLED")
        (trade_a,) = [e.payload for e in rec1.of(uid_a, "trade")]
        assert getattr(trade_a, "qty") == 100
        cres = await c1.cancel_order(account_id=STOCK, order_uid=uid_a)
        await wait_until(lambda: rec1.state_of(uid_a) == "CANCELLED")
        assert [a.cancel_uid for a in rec1.acks(uid_a, "CANCEL")] == [cres.cancel_uid]
        assert len(gw.broker.cancels_of(sys_a)) == 1

        # ---- order B stays open; the connection drops; B is filled while the client is away
        uid_b = await _place(c1, gw, rec1, 300)
        gw.cut()
        await wait_until(lambda: c1.state is ClientState.BACKOFF and gw.session() is None)
        seen = rec1.last()
        assert rec1.seqs() == gw.own_seqs() == list(range(1, seen + 1))
        gw.broker.fill(gw.sysid(uid_b), 300)
        await wait_until(lambda: gw.order(uid_b).state.value == "FILLED")
        missed = [q for q in gw.own_seqs() if q > seen]
        assert len(missed) == 2 and rec1.last() == seen

        # ---- reconnect: hello carries the processed cursor; the missed events are replayed exactly once, in order
        await _live(c1, clock)
        s1 = gw.session()
        assert s1 is not None and s1.last_seq_map == {STOCK: seen} and s1.seq_epoch == epoch
        await wait_until(lambda: rec1.last() == missed[-1])
        assert rec1.seqs() == gw.own_seqs() == list(range(1, missed[-1] + 1))
        assert [e.type for e in rec1.events if e.seq in missed] == ["trade", "order_update"]
        assert rec1.state_of(uid_b) == "FILLED"
        # ---- cursor persisted (periodic flush), then final snapshot on close
        await _tick_until(clock, lambda: _stored(store) == missed[-1])
        await c1.close()
        assert _stored(store) == missed[-1]
        head1 = missed[-1]

        # ---- new SDK instance on the same store: nothing re-delivered, continues at head+1
        c2 = _client(leg, store, rec2, clock)
        await c2.start()
        await _live(c2, clock)
        s1 = gw.session()
        assert s1 is not None and s1.last_seq_map == {STOCK: head1} and s1.seq_epoch == epoch
        assert s1.client_instance_id == c2.client_instance_id != c1.client_instance_id
        uid_c = await _place(c2, gw, rec2, 400)
        assert rec2.seqs()[0] == head1 + 1

        # ---- Gateway restart (same DB file, same listener address); C is filled while the SDK is reconnecting
        head2 = rec2.last()
        await gw.restart(c2)
        assert gw.svc.seq_epoch == epoch and gw.svc.event_cursor(STOCK)[0] == head2
        assert c2.state is ClientState.BACKOFF and rec2.states[-1] == (ClientState.BACKOFF, "bye:server_stop")
        gw.broker.fill(gw.sysid(uid_c), 400)
        await wait_until(lambda: gw.order(uid_c).state.value == "FILLED")
        await _live(c2, clock)
        s2 = gw.session()
        assert s2 is not None and s2.last_seq_map == {STOCK: head2} and s2.seq_epoch == epoch
        leg.check(s2.security)
        await wait_until(lambda: rec2.last() == gw.own_seqs()[-1])
        assert rec2.state_of(uid_c) == "FILLED"
        uid_d = await _place(c2, gw, rec2, 100)
        assert rec2.of(uid_d)[0].seq > head2
        await c2.close()

        # ---- whole story: every event exactly once across both instances and the restart
        total = rec1.seqs() + rec2.seqs()
        assert total == gw.own_seqs() == list(range(1, len(total) + 1))
        assert _stored(store) == total[-1]
        assert rec1.resyncs == rec2.resyncs == []
        assert gw.starts == 2
    finally:
        await c1.close()
        if c2 is not None:
            await c2.close()
        await gw.stop()
        if leg.front is not None:
            await leg.front.close()


# ============================================================================================ T-NB-E2E-01..06


async def test_nb_e2e_01_unix_full_story(tmp_path: Path) -> None:
    if sys.platform == "win32":
        pytest.skip("unix:// is POSIX-only (Windows uses npipe://, T-NB-E2E-02)")
    sock = tmp_path / "nb.sock"

    def check(sec: SessionSecurity) -> None:
        assert sec.transport == "unix" and sec.local_ipc and not sec.encrypted
        assert sec.unix_uid == os.getuid()

    await _story(tmp_path, _Leg("unix", {"url": f"unix://{sock.as_posix()}"}, f"unix://{sock.as_posix()}", check=check))
    assert not sock.exists()


async def test_nb_e2e_02_npipe_fake_full_story(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pipe_url = f"npipe://./pipe/qgw-e2e-{os.getpid()}-{next(_SEQ)}"
    # Off Windows the SDK rejects npipe:// at construction (T-NB-SDK-02): the placeholder is never dialled.
    sdk_url = pipe_url if sys.platform == "win32" else "tcp://127.0.0.1:9"

    def check(sec: SessionSecurity) -> None:
        assert sec.transport == "npipe" and sec.local_ipc and sec.peer_pid == NPIPE_CLIENT_PID

    with _fake_npipe(monkeypatch) as npfs:
        leg = _Leg("npipe", {"url": pipe_url}, sdk_url, factory=_npipe_factory(npfs, pipe_url), check=check)
        await _story(tmp_path, leg)


async def test_nb_e2e_03_tcp_full_story(tmp_path: Path) -> None:
    listener_url, url, front = await _stable_address("tcp://127.0.0.1:{port}")

    def check(sec: SessionSecurity) -> None:
        assert sec.transport == "tcp" and sec.loopback and not sec.encrypted and sec.cb_type == "none"

    await _story(tmp_path, _Leg("tcp", {"url": listener_url}, url, front=front, check=check))


async def test_nb_e2e_04_tls_mtls_full_story(tmp_path: Path, pki: PkiMaterial) -> None:
    listener_url, url, front = await _stable_address("tls://127.0.0.1:{port}")
    client_fp = cert_fingerprint(pki.client_ok_cert)
    listener = _tls_listener(pki, listener_url, client_auth="required", client_ca_file=str(pki.ca_cert))
    tls = TlsClientSettings(
        ca_file=str(pki.ca_cert),
        cert_file=str(pki.client_ok_cert),
        key_file=str(pki.client_ok_key),
        server_cert_sha256=[cert_fingerprint(pki.server_a_cert)],
    )

    def check(sec: SessionSecurity) -> None:
        assert sec.encrypted and sec.tls_version == "TLSv1.3" and sec.cb_type == CB_TYPE_CERT_SHA256
        assert sec.client_cert_sha256 == client_fp

    strategies = {SID: {"allowed_accounts": [STOCK], "tls_client_cert_sha256": [client_fp]}}
    await _story(tmp_path, _Leg("tls", listener, url, tls=tls, front=front, check=check), strategies=strategies)


async def test_nb_e2e_05_proxy_p1_edge_wss_full_story(tmp_path: Path, pki: PkiMaterial) -> None:
    edge_cert, edge_key = pki.issue_server(tmp_path, "qgw-e2e-edge")
    edge_fp = bytes.fromhex(cert_fingerprint(edge_cert))
    gw_port = 0 if _RELAY_RESTARTS else _free_port()  # the edge is re-pointed after each Gateway start anyway
    edge_host = "::1" if _ipv6_loopback() else "127.0.0.1"
    listener = {
        "url": f"ws://127.0.0.1:{gw_port}/qgw",
        "exposure": "lan",
        "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET, "cert_files": [str(edge_cert)]},
    }
    edge = await _Edge(edge_host, gw_port, edge_cert, edge_key).start()
    host = f"[{edge_host}]" if ":" in edge_host else edge_host
    edge_url = f"wss://{host}:{edge.port}/qgw"

    def check(sec: SessionSecurity) -> None:
        # The Gateway's TCP peer is the edge (127.0.0.1); the session address is the edge-observed client address.
        assert sec.proxied and sec.effective_ip == edge_host and sec.client_cert_sha256 is None
        assert sec.cb_type == CB_TYPE_CERT_SHA256 and sec.cb_candidates == (edge_fp,)

    async def forged(gw: _Gateway) -> None:
        """A client forging forwarding headers (and a guessed proxy secret) through the edge: the Gateway still sees
        the real address; ``beta1`` is restricted to exactly that address."""
        headers = (
            ("X-Forwarded-For", FORGED_IP),
            ("X-Forwarded-For", f"{FORGED_IP}, 198.51.100.1"),
            ("Forwarded", f"for={FORGED_IP}"),
            ("X-Real-IP", FORGED_IP),
            ("X-QGW-Proxy-Secret", secret_for("guessed")),
        )

        def make(url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
            return ProxyWsClientTransport(url, opts, handler, raw_headers=headers)

        rec, clock = _Recorder(), FakeClock()
        beta = GatewayClient(
            edge_url, "beta1", secret_for("beta1"), accounts=[STOCK], tls=TlsClientSettings(ca_file=str(pki.ca_cert)),
            clock=clock, handlers=rec.handlers(), _hooks=ClientHooks(transport_factory=make),
        )  # fmt: skip
        try:
            await beta.start()
            await _live(beta, clock)
            sb = gw.session("beta1")
            assert sb is not None and sb.security.effective_ip == edge_host and sb.security.proxied
            client_head, forwarded = edge.client_heads[-1], edge.forwarded_heads[-1]
            assert FORGED_IP in client_head and FORGED_IP not in forwarded
            xff = [ln for ln in forwarded.split("\r\n") if ln.lower().startswith("x-forwarded-for:")]
            assert xff == [f"X-Forwarded-For: {edge_host}"]
            assert forwarded.count(PROXY_SECRET) == 1 and secret_for("guessed") not in forwarded
        finally:
            await beta.close()
        # The edge negotiates TLS 1.3 only: a TLS 1.2-only client never gets an upgrade through.
        tls12 = pki.client_context(alpn=("http/1.1",), max_version=ssl.TLSVersion.TLSv1_2)
        with pytest.raises((ssl.SSLError, ConnectionError)):
            _r, w = await asyncio.open_connection(edge_host, edge.port, ssl=tls12, server_hostname=edge_host)
            w.close()

    strategies: dict[str, dict[str, Any]] = {
        SID: {"allowed_accounts": [STOCK]},
        "beta1": {"allowed_accounts": [STOCK], "can_trade": False,
                  "allowed_ips": [f"{edge_host}/{128 if ':' in edge_host else 32}"]},
    }  # fmt: skip
    tls = TlsClientSettings(ca_file=str(pki.ca_cert))
    await _story(tmp_path, _Leg("proxy", listener, edge_url, tls=tls, front=edge, check=check), strategies=strategies,
                 after_live=forged)  # fmt: skip
    # Every hop of the edge was TLS 1.3 and the SDK never sent the proxy secret itself.
    assert edge.tls_versions and set(edge.tls_versions) == {"TLSv1.3"}
    assert all(PROXY_SECRET not in h for h in edge.client_heads) and set(edge.peers) == {edge_host}


async def test_nb_e2e_06_wss_full_story(tmp_path: Path, pki: PkiMaterial) -> None:
    listener_url, url, front = await _stable_address("wss://127.0.0.1:{port}/qgw")
    tls = TlsClientSettings(ca_file=str(pki.ca_cert))

    def check(sec: SessionSecurity) -> None:
        assert sec.encrypted and sec.tls_version == "TLSv1.3" and not sec.proxied
        assert sec.cb_type == CB_TYPE_CERT_SHA256 and sec.effective_ip == "127.0.0.1"

    await _story(tmp_path, _Leg("wss", _tls_listener(pki, listener_url), url, tls=tls, front=front, check=check))


# ============================================================================================ T-NB-E2E-07..11


def _cancel_rows(gw: _Gateway, uid: int) -> list[tuple[int, str | None, str]]:
    rows = gw.svc._app.db.conn.execute(
        "SELECT cancel_uid, client_cancel_id, source FROM cancel_requests WHERE order_uid = ? ORDER BY cancel_uid",
        (uid,),
    ).fetchall()
    return [(int(r[0]), r[1], str(r[2])) for r in rows]


def _alerts(gw: _Gateway, code: str) -> list[dict[str, Any]]:
    return [dict(a.data or {}) for a in gw.svc._app.alerts.recent(1000) if a.code == code]


async def test_nb_e2e_07_cancel_on_disconnect_wss_cut_grace_cancel_replayed(tmp_path: Path, pki: PkiMaterial) -> None:
    grace_ms = 2000
    broker = _Broker()
    strategies = {COD: {"allowed_accounts": [STOCK], "cancel_on_disconnect": True, "disconnect_grace_ms": grace_ms}}
    net = await _NetPath().start()  # the client's network path to the Gateway's wss listener
    gw = _Gateway(tmp_path, broker, listeners=[_tls_listener(pki, "wss://127.0.0.1:0/qgw")], strategies=strategies,
                  fronts=[(0, net)])  # fmt: skip
    leg = _Leg("wss", {}, f"wss://127.0.0.1:{net.port}/qgw", tls=TlsClientSettings(ca_file=str(pki.ca_cert)))
    store = tmp_path / "cod1.seq.json"
    clock, rec = FakeClock(), _Recorder()
    cli = _client(leg, store, rec, clock, sid=COD)
    try:
        await gw.start()
        await cli.start()
        await _live(cli, clock)
        s = gw.session(COD)
        assert s is not None and s.security.encrypted and s.security.cb_type == CB_TYPE_CERT_SHA256
        uid = await _place(cli, gw, rec, 200)
        sysid = gw.sysid(uid)
        seen = rec.last()

        net.cut()  # the network path dies: both TCP legs reset, no bye, no close_notify
        await wait_until(lambda: gw.session(COD) is None and cli.state is ClientState.BACKOFF)
        assert gw.nb.hub.policy.state(COD) == "grace"
        gw.advance(grace_ms / 1000 - 0.001)
        assert broker.cancels == [] and gw.nb.hub.policy.state(COD) == "grace"
        gw.advance(0.001)  # grace expiry → decision → cancel sent to the counter
        await wait_until(lambda: gw.order(uid).state.value == "CANCELLED")
        assert len(broker.cancels_of(sysid)) == 1
        ((cancel_uid, ccid, source),) = _cancel_rows(gw, uid)
        assert source == "DISCONNECT" and ccid is None
        (decision,) = gw.nb.hub.policy.history
        assert decision.kind == "disconnect" and decision.trigger == "tick" and decision.report is not None
        assert [a["sent"] for a in _alerts(gw, "STRATEGY_DISCONNECT_CANCEL")] == [1]
        assert rec.last() == seen

        await _live(cli, clock)  # reconnect: the cancel ack and the CANCELLED update arrive through replay
        await wait_until(lambda: rec.state_of(uid) == "CANCELLED")
        (ack,) = rec.acks(uid, "CANCEL")
        assert ack.accepted and ack.cancel_uid == cancel_uid and rec.of(uid, "ack")[-1].seq > seen
        assert rec.seqs() == gw.own_seqs(sid=COD) == list(range(1, rec.last() + 1))
        assert len(broker.cancels) == 1 and rec.resyncs == []
    finally:
        await cli.close()
        await gw.stop()
        await net.close()


async def test_nb_e2e_08_gateway_restart_startup_grace_cancel(tmp_path: Path) -> None:
    startup_grace_s = 5
    broker = _Broker()
    listener_url, url, front = await _stable_address("tcp://127.0.0.1:{port}")
    strategies = {COD: {"allowed_accounts": [STOCK], "cancel_on_disconnect": True, "disconnect_grace_ms": 1000}}
    gw = _Gateway(tmp_path, broker, listeners=[{"url": listener_url}], strategies=strategies,
                  northbound={"startup_disconnect_grace_s": startup_grace_s},
                  fronts=[(0, front)] if front is not None else [])  # fmt: skip
    store = tmp_path / "cod1.seq.json"
    clock, rec = FakeClock(), _Recorder()
    cli = _client(_Leg("tcp", {}, url), store, rec, clock, sid=COD)
    try:
        await gw.start()
        await cli.start()
        await _live(cli, clock)
        assert gw.nb.hub.policy.timer(COD) is None  # nothing open at the first start
        uid = await _place(cli, gw, rec, 100)
        sysid = gw.sysid(uid)
        seen = rec.last()

        await gw.restart(cli)  # server_stop never arms the disconnect grace; the new process arms the startup grace
        assert cli.state is ClientState.BACKOFF and broker.cancels == []
        timer = gw.nb.hub.policy.timer(COD)
        assert timer is not None and timer.kind == "startup" and timer.deadline - timer.armed_mono == startup_grace_s
        assert gw.order(uid).state.value == "ACCEPTED"  # survived the restart (reconciled against the counter)
        gw.advance(startup_grace_s - 0.001)
        assert broker.cancels == [] and gw.nb.hub.policy.state(COD) == "startup_grace"
        gw.advance(0.001)
        await wait_until(lambda: gw.order(uid).state.value == "CANCELLED")
        assert len(broker.cancels_of(sysid)) == 1
        assert [r[2] for r in _cancel_rows(gw, uid)] == ["DISCONNECT"]
        (decision,) = gw.nb.hub.policy.history
        assert decision.kind == "startup" and decision.trigger == "tick"

        await _live(cli, clock)
        await wait_until(lambda: rec.state_of(uid) == "CANCELLED")
        assert [a.cancel_uid for a in rec.acks(uid, "CANCEL")] == [_cancel_rows(gw, uid)[0][0]]
        assert rec.of(uid, "ack")[-1].seq > seen
        assert rec.seqs() == gw.own_seqs(sid=COD) == list(range(1, rec.last() + 1))
        assert gw.nb.hub.policy.state(COD) == "active" and len(broker.cancels) == 1
    finally:
        await cli.close()
        await gw.stop()
        if front is not None:
            await front.close()


async def test_nb_e2e_09_full_prune_restart_sdk_continues_seq(tmp_path: Path) -> None:
    broker = _Broker()
    listener_url, url, front = await _stable_address("tcp://127.0.0.1:{port}")
    gw = _Gateway(tmp_path, broker, listeners=[{"url": listener_url}], fronts=[(0, front)] if front is not None else [])
    store = tmp_path / "alpha1.seq.json"
    clock, rec = FakeClock(), _Recorder()
    leg = _Leg("tcp", {}, url)
    cli = _client(leg, store, rec, clock)
    try:
        await gw.start()
        await cli.start()
        await _live(cli, clock)
        uid_a = await _place(cli, gw, rec, 100)
        gw.broker.fill(gw.sysid(uid_a), 100)
        uid_b = await _place(cli, gw, rec, 200)  # still open when the next trading day starts
        await wait_until(lambda: rec.state_of(uid_a) == "FILLED")
        head = rec.last()
        await _tick_until(clock, lambda: _stored(store) == head)

        # Next trading day: prune everything prunable (all but the per-owner watermark row), then restart.
        gw.clock.advance(86_400)
        deleted = await gw.svc._app.bus.prune_before_trading_day(gw.clock.trading_day())
        assert deleted == head - 1 and gw.own_seqs() == [head]
        await gw.restart(cli)
        # The head survived in the watermark row; the restart's reconciliation expires yesterday's open order B as
        # the next event — produced while the SDK is still reconnecting.
        assert cli.state is ClientState.BACKOFF
        assert gw.svc.event_cursor(STOCK) == (head + 1, head) and gw.own_seqs() == [head, head + 1]
        assert gw.order(uid_b).state.value == "EXPIRED"

        await _live(cli, clock)
        s = gw.session()
        assert s is not None and s.last_seq_map == {STOCK: head}
        await wait_until(lambda: rec.state_of(uid_b) == "EXPIRED")
        uid_c = await _place(cli, gw, rec, 100)
        assert [e.seq for e in rec.of(uid_c)] == [head + 2, head + 3]
        assert rec.seqs() == list(range(1, head + 4)) and rec.resyncs == []
        await cli.close()
        assert _stored(store) == head + 3

        # A fresh client without store starting from "earliest" only gets a resync to the retention low (control).
        rec2, clock2 = _Recorder(), FakeClock()
        fresh = _client(leg, None, rec2, clock2)
        try:
            await fresh.start()
            await _live(fresh, clock2)
            assert rec2.resyncs == [(STOCK, head, "server_resync")] and rec2.seqs() == list(range(head, head + 4))
        finally:
            await fresh.close()
    finally:
        await cli.close()
        await gw.stop()
        if front is not None:
            await front.close()


async def test_nb_e2e_10_cancel_all_response_lost_unknown_not_resent(tmp_path: Path) -> None:
    broker = _Broker()
    gw = _Gateway(tmp_path, broker, listeners=[{"url": "tcp://127.0.0.1:0"}])
    tap = _Tap()
    clock, rec = FakeClock(), _Recorder()
    cli: GatewayClient | None = None
    try:
        await gw.start()
        cli = _client(_Leg("tcp", {}, gw.nb.bound_addresses[0]), None, rec, clock, factory=tap.factory)
        await cli.start()
        await _live(cli, clock)
        uid_a = await _place(cli, gw, rec, 100)

        tap.lose("cancel_all")
        with pytest.raises(GatewayError) as ei:
            await cli.cancel_all(account_id=STOCK)
        assert ei.value.data is not None and ei.value.data["outcome"] == "unknown"
        assert len(tap.lost) == 1
        # Executed by the Gateway: A was cancelled at the counter.
        await wait_until(lambda: gw.order(uid_a).state.value == "CANCELLED")
        assert len(broker.cancels_of(gw.sysid(uid_a))) == 1
        await wait_until(lambda: cli.state is ClientState.BACKOFF)

        await _live(cli, clock)
        await wait_until(lambda: rec.state_of(uid_a) == "CANCELLED")  # the caller learns it from the replay
        uid_b = await _place(cli, gw, rec, 100)
        # No automatic resend, however long the client keeps running: B stays open.
        for _ in range(20):
            clock.advance(0.25)
            await asyncio.sleep(0.01)
        await gw.agent_barrier()
        assert cli.state is ClientState.LIVE
        assert tap.requests.count("cancel_all") == 1
        assert gw.order(uid_b).state.value == "ACCEPTED" and broker.cancels_of(gw.sysid(uid_b)) == []
        assert len(broker.cancels) == 1

        res = await cli.cancel_all(account_id=STOCK)  # explicit second call by the caller
        assert [c.order_uid for c in res.cancelled] == [uid_b] and res.cancelled_count == 1
        await wait_until(lambda: rec.state_of(uid_b) == "CANCELLED")
        assert tap.requests.count("cancel_all") == 2 and len(broker.cancels) == 2
        assert len(broker.cancels_of(gw.sysid(uid_b))) == 1
    finally:
        if cli is not None:
            await cli.close()
        await gw.stop()


async def test_nb_e2e_11_cancel_order_retry_same_key_returns_first_cancel_uid(tmp_path: Path) -> None:
    broker = _Broker()
    gw = _Gateway(tmp_path, broker, listeners=[{"url": "tcp://127.0.0.1:0"}])
    tap = _Tap()
    clock, rec = FakeClock(), _Recorder()
    cli: GatewayClient | None = None
    try:
        await gw.start()
        cli = _client(_Leg("tcp", {}, gw.nb.bound_addresses[0]), None, rec, clock, factory=tap.factory)
        await cli.start()
        await _live(cli, clock)
        uid = await _place(cli, gw, rec, 100)
        sysid = gw.sysid(uid)
        ccid = cli.new_client_cancel_id()
        broker.hold_cancels = True  # the counter accepts the cancel but completes it only later: still cancellable

        tap.lose("cancel_order")
        with pytest.raises(GatewayError) as ei:
            await cli.cancel_order(account_id=STOCK, order_uid=uid, client_cancel_id=ccid)
        assert ei.value.data is not None
        assert ei.value.data["outcome"] == "unknown" and ei.value.data["client_cancel_id"] == ccid
        await wait_until(lambda: len(broker.cancels_of(sysid)) == 1)
        ((first_uid, stored_ccid, source),) = _cancel_rows(gw, uid)
        assert stored_ccid == ccid and source == "STRATEGY" and gw.order(uid).state.value != "CANCELLED"
        await wait_until(lambda: cli.state is ClientState.BACKOFF)

        await _live(cli, clock)
        res = await cli.cancel_order(account_id=STOCK, order_uid=uid, client_cancel_id=ccid)  # retry, same key
        assert res.cancel_uid == first_uid and res.order.order_uid == uid
        await gw.agent_barrier()
        assert len(broker.cancels) == 1 and len(_cancel_rows(gw, uid)) == 1  # the counter saw ONE cancel
        assert tap.requests.count("cancel_order") == 2 and len(tap.lost) == 1

        broker.release_cancels()
        await wait_until(lambda: rec.state_of(uid) == "CANCELLED")
        assert [a.cancel_uid for a in rec.acks(uid, "CANCEL")] == [first_uid]
        res2 = await cli.cancel_order(account_id=STOCK, order_uid=uid, client_cancel_id=ccid)  # after completion too
        assert res2.cancel_uid == first_uid
        await gw.agent_barrier()
        assert len(broker.cancels_of(sysid)) == 1 and len(broker.cancels) == 1
    finally:
        if cli is not None:
            await cli.close()
        await gw.stop()
