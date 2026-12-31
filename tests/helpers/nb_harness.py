"""Northbound component-test harness: real ``GatewayService`` + ``ScriptedAgent`` + FakeClock + started hub.

``run_ticker=False`` everywhere: time only moves through :meth:`NbHarness.advance` (``clock.advance_ms`` + one hub
``tick()``), so deadlines, fail delays, heartbeats, probes and grace timers are deterministic.

Usage::

    async with NbHarness(tmp_path) as h:                       # tcp://127.0.0.1:0, strategy "alpha1"
        cli = await h.connect("alpha1")                         # challenge + hello + verified hello_ack
        resp = await cli.rpc("sys.ping")
        h.advance(1000)                                         # FakeClock + tick -> server hb
        await cli.recv_until("hb")

Strategies are ``{sid: {StrategyConfig fields}}`` merged over ``allowed_accounts=[stock, credit]``,
``can_trade=True`` and a deterministic secret (:func:`secret_for`). ``listeners`` are ``NbListenerConfig`` mappings;
``northbound`` overrides top-level northbound keys; ``server_factory`` replaces ``registry.create_server`` (e.g. a
fake-NPFS npipe listener off Windows).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import os
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from types import TracebackType
from typing import Any

import yaml

from qmt_gateway.clock import Clock, FakeClock
from qmt_gateway.config import GatewayConfig, StrategyConfig, load_config_text
from qmt_gateway.core.worker_identity import GatewayLogin
from qmt_gateway.northbound.hub import NorthboundHub, ServerFactory
from qmt_gateway.northbound.runtime import NorthboundHandle
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.protocol import nb_auth
from qmt_gateway.service import GatewayService
from qmt_gateway.transport import registry
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, Endpoint, ServerHandler, ServerTransport
from qmt_gateway.transport.spi import TransportOptions
from qmt_gateway.transport.tls import TlsClientSettings
from tests.agent.fake_npfs import FakeNpfs, FakeServerBackend
from tests.helpers.nb_client import NbTestClient
from tests.helpers.scripted_agent import TOK_A, ScriptedAgent, connect_ready_agent, wait_until

STOCK = "htsc_stock_01"
CREDIT = "htsc_credit_01"
DEFAULT_LISTENERS: tuple[dict[str, Any], ...] = ({"url": "tcp://127.0.0.1:0"},)


def secret_for(sid: str) -> str:
    """Deterministic high-entropy test secret (43 base64url chars, unique per strategy id)."""
    return base64.urlsafe_b64encode(hashlib.sha256(f"qgw-nb-test:{sid}".encode()).digest()).rstrip(b"=").decode()


def config_yaml(
    db_path: Path,
    *,
    strategies: Mapping[str, Mapping[str, Any]] | None = None,
    listeners: list[Mapping[str, Any]] | None = None,
    northbound: Mapping[str, Any] | None = None,
    extra: Mapping[str, Any] | None = None,
) -> str:
    """The harness configuration as YAML text (e.g. for a process entry started in a subprocess)."""
    strats: dict[str, Any] = {}
    for sid, spec in (strategies if strategies is not None else {"alpha1": {}}).items():
        merged: dict[str, Any] = {"secret": secret_for(sid), "allowed_accounts": [STOCK, CREDIT], "can_trade": True}
        merged.update(spec)
        strats[sid] = merged
    nb: dict[str, Any] = {"gateway_id": "qgw-test", "listeners": [dict(x) for x in (listeners or DEFAULT_LISTENERS)]}
    nb.update(northbound or {})
    tree: dict[str, Any] = {
        "node_id": "1",
        "database": {"path": db_path.as_posix()},
        "agent_listen": {"endpoints": ["tcp://127.0.0.1:0"]},
        "agents": {"htsc-01": {"provider": "htsc", "auth_token": TOK_A}},
        "accounts": {
            STOCK: {"agent_id": "htsc-01", "broker_account_id": "8880001", "account_type": "STOCK"},
            CREDIT: {"agent_id": "htsc-01", "broker_account_id": "8880002", "account_type": "CREDIT"},
        },
        "risk": {
            "global": {"orders_per_sec": 5000, "burst": 5000},
            "accounts": {
                STOCK: {"orders_per_sec": 5000, "burst": 5000, "max_open_orders": 5000, "cancels_per_sec": 1000},
                CREDIT: {"orders_per_sec": 5000, "burst": 5000, "max_open_orders": 5000},
            },
        },
        "quotes": {"source_agents": ["htsc-01"]},
        "northbound": nb,
        "strategies": strats,
    }
    for k, v in (extra or {}).items():
        tree[k] = v
    return yaml.safe_dump(tree, sort_keys=False)


def build_config(db_path: Path, **kw: Any) -> GatewayConfig:
    """:func:`config_yaml` (same keyword arguments) loaded through ``load_config_text``."""
    return load_config_text(config_yaml(db_path, **kw))


async def run_python(*args: str, env: Mapping[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    """``python <args>`` with ``src`` importable, run off the event-loop thread (process-entry tests)."""
    repo = Path(__file__).resolve().parent.parent.parent
    full = {**os.environ, **(env or {})}
    full["PYTHONPATH"] = os.pathsep.join(p for p in (str(repo / "src"), full.get("PYTHONPATH", "")) if p)
    return await asyncio.to_thread(
        subprocess.run,
        [sys.executable, *args],
        cwd=str(repo),
        env=full,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


class FakeNpipe:
    """Fake-NPFS ``npipe://`` listener/client pair usable off Windows (``NbHarness(server_factory=...)``)."""

    SERVER_PID = 7000

    def __init__(self) -> None:
        self.npfs = FakeNpfs()

    def server_factory(
        self,
        url: str,
        opts: TransportOptions,
        handler: ServerHandler,
        *,
        limiter: ConnectionLimiter | None = None,
        clock: Clock | None = None,
        allowed_schemes: Any = None,
    ) -> ServerTransport:
        if url.startswith("npipe:"):
            return NpipeServerTransport(
                Endpoint.parse(url),
                opts,
                handler,
                limiter=limiter,
                clock=clock,
                backend_factory=lambda: FakeServerBackend(self.npfs, error_cls=PipeError, pid=self.SERVER_PID),
            )
        return registry.create_server(url, opts, handler, limiter=limiter, clock=clock, allowed_schemes=allowed_schemes)

    def client(self, url: str, handler: ClientHandler, *, pid: int = 4242) -> ClientTransport:
        return NpipeClientTransport(
            Endpoint.parse(url),
            TransportOptions(),
            handler,
            backend_factory=lambda: FakeServerBackend(self.npfs, error_cls=PipeError, pid=pid),
        )


class NbHarness:
    def __init__(
        self,
        tmp_path: Path,
        *,
        strategies: Mapping[str, Mapping[str, Any]] | None = None,
        listeners: list[Mapping[str, Any]] | None = None,
        northbound: Mapping[str, Any] | None = None,
        extra: Mapping[str, Any] | None = None,
        agent: bool = True,
        fail_delay_range: tuple[float, float] | None = None,
        server_factory: ServerFactory | None = None,
        clock: FakeClock | None = None,
    ) -> None:
        self.tmp_path = tmp_path
        self.cfg = build_config(
            tmp_path / "nb.db", strategies=strategies, listeners=listeners, northbound=northbound, extra=extra
        )
        self.clock = clock or FakeClock()
        self.with_agent = agent
        self.fail_delay_range = fail_delay_range
        self.server_factory = server_factory
        self.service: GatewayService | None = None
        self.agent: ScriptedAgent | None = None
        self._handle: NorthboundHandle | None = None
        self.clients: list[NbTestClient] = []

    # ---- lifecycle

    async def __aenter__(self) -> NbHarness:
        await self.start()
        return self

    async def __aexit__(
        self, et: type[BaseException] | None, ev: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.stop()

    async def start(self) -> None:
        self.service = await GatewayService.start(
            self.cfg, clock=self.clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
        )
        try:
            if self.with_agent:
                self.agent = await connect_ready_agent(self.service)
            hub = NorthboundHub(self.service, self.cfg, clock=self.clock)
            if self.server_factory is not None:
                hub.server_factory = self.server_factory
            if self.fail_delay_range is not None:
                hub.fail_delay_range = self.fail_delay_range
            handle = NorthboundHandle(hub, run_ticker=False)
            await handle._start()
            self._handle = handle
        except BaseException:
            await self.stop()
            raise

    async def stop(self) -> None:
        for c in self.clients:
            try:
                c.close()
            except Exception:
                pass
        if self._handle is not None:
            await self._handle.stop(0.5)
            self._handle = None
        if self.agent is not None:
            self.agent.close()
            self.agent = None
        if self.service is not None:
            await self.service.stop(grace_s=0.2)
            self.service = None

    # ---- accessors

    @property
    def handle(self) -> NorthboundHandle:
        assert self._handle is not None, "harness not started"
        return self._handle

    @property
    def hub(self) -> NorthboundHub:
        return self.handle.hub

    @property
    def svc(self) -> GatewayService:
        assert self.service is not None
        return self.service

    def url(self, listener: int = 0) -> str:
        return self.handle.bound_addresses[listener]

    def secret(self, sid: str) -> str:
        return self.cfg.strategies[sid].secret if sid in self.cfg.strategies else secret_for(sid)

    def metrics(self) -> dict[str, float]:
        return self.handle.metrics_snapshot()

    def metric(self, key: str) -> float:
        return self.metrics().get(key, 0.0)

    def session_of(self, sid: str) -> NbSession | None:
        return self.hub.active.get(sid)

    # ---- background workers and strategies of an older database

    def admit_worker(self, worker_id: str = "sync", **access: Any) -> GatewayLogin:
        """What the gateway does when it starts a process whose parameters contain ``gateway_access``."""
        ids = self.svc.worker_identities
        self.svc.spm.bind_nb_url_provider(self.url)  # as the entry points do, once the port is known
        granted = ids.parse_access({"gateway_access": {"accounts": [STOCK], **access}})
        assert granted is not None
        login = ids.prepare(worker_id, granted)
        ids.admit(login, granted)
        return login

    def add_old_strategy(self, sid: str, **spec: Any) -> None:
        """A strategy created before its name became reserved."""
        merged = {"secret": secret_for(sid), "allowed_accounts": [STOCK], "can_trade": True, **spec}
        reg = self.svc.strategy_registry
        reg.seed_legacy_strategies_if_missing({sid: StrategyConfig(**merged)})
        reg.load_from_db()

    # ---- time

    def tick(self) -> None:
        self.handle.tick()

    def advance(self, ms: float) -> None:
        """Advance the FakeClock by ``ms`` and run one hub tick."""
        self.clock.advance(ms / 1000.0)
        self.handle.tick()

    def advance_steps(self, total_ms: float, step_ms: float = 100.0) -> None:
        """Advance in ``step_ms`` increments with a tick after each (emulates the 100 ms ticker)."""
        done = 0.0
        while done < total_ms:
            step = min(step_ms, total_ms - done)
            self.advance(step)
            done += step

    @staticmethod
    async def settle(seconds: float = 0.02) -> None:
        """Let real loopback I/O flow (FakeClock does not move)."""
        await asyncio.sleep(seconds)

    @staticmethod
    async def wait_until(pred: Any, timeout: float = 3.0) -> None:
        await wait_until(pred, timeout=timeout)

    # ---- clients

    def client(
        self,
        listener: int = 0,
        *,
        url: str | None = None,
        opts: TransportOptions | None = None,
        tls: TlsClientSettings | None = None,
        transport: ClientTransport | None = None,
        transport_factory: Callable[[NbTestClient], ClientTransport] | None = None,
    ) -> NbTestClient:
        cli = NbTestClient(
            url or self.url(listener), opts=opts, tls=tls, transport=transport, transport_factory=transport_factory
        )
        self.clients.append(cli)
        return cli

    async def connect(
        self,
        strategy: str = "alpha1",
        *,
        listener: int = 0,
        handshake: bool = True,
        secret: str | None = None,
        opts: TransportOptions | None = None,
        tls: TlsClientSettings | None = None,
        transport: ClientTransport | None = None,
        transport_factory: Callable[[NbTestClient], ClientTransport] | None = None,
        **hello_kw: Any,
    ) -> NbTestClient:
        """Connected client (challenge received); with ``handshake=True`` also authenticated."""
        cli = self.client(listener, opts=opts, tls=tls, transport=transport, transport_factory=transport_factory)
        await cli.connect()
        if handshake:
            await cli.handshake(strategy, secret or self.secret(strategy), **hello_kw)
        return cli

    def session_for(self, cli: NbTestClient) -> NbSession | None:
        """Server-side session of a client, matched by the challenge nonce it received."""
        nonce = (cli.challenge or {}).get("server_nonce")
        for s in self.hub.sessions():
            if s.server_nonce and nb_auth.b64url_encode(s.server_nonce) == nonce:
                return s
        return None

    async def wait_state(self, cli: NbTestClient, *states: NbState, timeout: float = 3.0) -> NbSession:
        """Wait until the client's server-side session is in one of ``states`` (or gone when CLOSED is given)."""
        found: list[NbSession] = []

        def ok() -> bool:
            s = self.session_for(cli)
            if s is None:
                return NbState.CLOSED in states
            found[:] = [s]
            return s.state in states

        await wait_until(ok, timeout=timeout)
        return found[0] if found else None  # type: ignore[return-value]

    async def wait_session(self, sid: str, timeout: float = 3.0) -> NbSession:
        await wait_until(lambda: sid in self.hub.active, timeout=timeout)
        return self.hub.active[sid]
