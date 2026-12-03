"""Scheme-based transport plugin registry (§3.1)."""

from __future__ import annotations

import importlib
import importlib.util
from collections.abc import Callable
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import (
    ClientHandler,
    ClientTransport,
    Endpoint,
    ServerHandler,
    ServerTransport,
    TransportOptions,
)

ServerFactory = Callable[
    [Endpoint, TransportOptions, ServerHandler, ConnectionLimiter | None, Clock | None],
    ServerTransport,
]
ClientFactory = Callable[[Endpoint, TransportOptions, ClientHandler, Clock | None], ClientTransport]

_SERVERS: dict[str, ServerFactory] = {}
_CLIENTS: dict[str, ClientFactory] = {}
_DEFAULTS_LOADED: bool = False


def register_scheme(
    scheme: str,
    server_factory: ServerFactory,
    client_factory: ClientFactory | None = None,
) -> None:
    s = scheme.lower()
    _SERVERS[s] = server_factory
    if client_factory is not None:
        _CLIENTS[s] = client_factory


def _load_zmq_module() -> Any:
    if importlib.util.find_spec("zmq") is None:
        raise ConfigError("pyzmq not installed")
    return importlib.import_module("qmt_gateway.transport.zmq_router")


def _ensure_builtin_registered() -> None:
    global _DEFAULTS_LOADED
    if _DEFAULTS_LOADED:
        return
    _DEFAULTS_LOADED = True

    from qmt_gateway.transport.tcp import TcpClientTransport, TcpServerTransport

    register_scheme(
        "tcp",
        lambda ep, opts, handler, limiter, clock: TcpServerTransport(
            ep, opts, handler, limiter=limiter, clock=clock
        ),
        lambda ep, opts, handler, clock: TcpClientTransport(ep, opts, handler, clock=clock),
    )

    from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport

    # Never clobber a test-injected npipe factory; the default backend raises ConfigError off Windows.
    if "npipe" not in _SERVERS:
        register_scheme(
            "npipe",
            lambda ep, opts, handler, limiter, clock: NpipeServerTransport(
                ep, opts, handler, limiter=limiter, clock=clock
            ),
            lambda ep, opts, handler, clock: NpipeClientTransport(ep, opts, handler, clock=clock),
        )

    if importlib.util.find_spec("zmq") is not None:
        register_scheme(
            "zmq+tcp",
            lambda ep, opts, handler, limiter, clock: _load_zmq_module().ZmqRouterServerTransport(
                ep, opts, handler, limiter=limiter, clock=clock
            ),
            lambda ep, opts, handler, clock: _load_zmq_module().ZmqDealerClientTransport(
                ep, opts, handler, clock=clock
            ),
        )


def create_server(
    url: str,
    opts: TransportOptions,
    handler: ServerHandler,
    *,
    limiter: ConnectionLimiter | None = None,
    clock: Clock | None = None,
) -> ServerTransport:
    _ensure_builtin_registered()
    ep = Endpoint.parse(url)
    factory = _SERVERS.get(ep.scheme)
    if factory is None:
        if ep.scheme.startswith("zmq"):
            raise ConfigError("pyzmq not installed")
        raise ConfigError(f"unsupported transport scheme: {ep.scheme}")
    srv: ServerTransport = factory(ep, opts, handler, limiter, clock)
    return srv


def create_client(
    url: str,
    opts: TransportOptions,
    handler: ClientHandler,
    *,
    clock: Clock | None = None,
) -> ClientTransport:
    _ensure_builtin_registered()
    ep = Endpoint.parse(url)
    factory = _CLIENTS.get(ep.scheme)
    if factory is None:
        if ep.scheme.startswith("zmq"):
            raise ConfigError("pyzmq not installed")
        raise ConfigError(f"unsupported transport scheme: {ep.scheme}")
    cli: ClientTransport = factory(ep, opts, handler, clock)
    return cli
