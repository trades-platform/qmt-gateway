"""Scheme-based transport plugin registry (§3.1)."""

from __future__ import annotations

from collections.abc import Callable, Collection
import importlib
from urllib.parse import urlparse

from qmt_gateway.clock import Clock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import (
    ClientHandler,
    ClientTransport,
    Endpoint,
    QuotePublisher,
    QuoteSubscriber,
    ServerHandler,
    ServerTransport,
    TransportOptions,
    ZmqClientSettings,
    ZmqQuotePublisherSettings,
    is_canonical_loopback_literal,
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


def _ensure_builtin_registered() -> None:
    global _DEFAULTS_LOADED
    if _DEFAULTS_LOADED:
        return
    _DEFAULTS_LOADED = True

    from qmt_gateway.transport.tcp import TcpClientTransport, TcpServerTransport

    for tcp_scheme in ("tcp", "tls"):
        register_scheme(
            tcp_scheme,
            lambda ep, opts, handler, limiter, clock: TcpServerTransport(
                ep, opts, handler, limiter=limiter, clock=clock
            ),
            lambda ep, opts, handler, clock: TcpClientTransport(ep, opts, handler, clock=clock),
        )

    from qmt_gateway.transport.ws import WsClientTransport, WsServerTransport

    for ws_scheme in ("ws", "wss"):
        register_scheme(
            ws_scheme,
            lambda ep, opts, handler, limiter, clock: WsServerTransport(
                ep, opts, handler, limiter=limiter, clock=clock
            ),
            lambda ep, opts, handler, clock: WsClientTransport(ep, opts, handler, clock=clock),
        )

    from qmt_gateway.transport.unix import UnixClientTransport, UnixServerTransport

    register_scheme(
        "unix",
        lambda ep, opts, handler, limiter, clock: UnixServerTransport(
            ep, opts, handler, limiter=limiter, clock=clock
        ),
        lambda ep, opts, handler, clock: UnixClientTransport(ep, opts, handler, clock=clock),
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


def _check_allowed_scheme(url: str, allowed_schemes: Collection[str] | None) -> None:
    """Whitelist check on the raw scheme, before parsing or any dynamic import can happen."""
    if allowed_schemes is None:
        return
    scheme = urlparse(url).scheme.lower()
    if scheme not in allowed_schemes:
        if scheme.startswith("zmq"):
            raise ConfigError("northbound does not support zmq")
        raise ConfigError(f"transport scheme not allowed here: {scheme or '<none>'}")


def _parse(url: str, allowed_schemes: Collection[str] | None) -> Endpoint:
    """Invalid URLs raise ``ConfigError``; whitelisted (northbound) callers get it without the exception chain."""
    try:
        return Endpoint.parse(url)
    except ValueError as exc:
        if allowed_schemes is None:
            raise ConfigError(str(exc)) from exc
        raise ConfigError(str(exc)) from None


def create_server(
    url: str,
    opts: TransportOptions,
    handler: ServerHandler,
    *,
    limiter: ConnectionLimiter | None = None,
    clock: Clock | None = None,
    allowed_schemes: Collection[str] | None = None,
) -> ServerTransport:
    _check_allowed_scheme(url, allowed_schemes)
    _ensure_builtin_registered()
    ep = _parse(url, allowed_schemes)
    if ep.scheme == "zmq+tcp":
        try:
            mod = importlib.import_module("qmt_gateway.transport.zmq_nb")
        except ModuleNotFoundError as exc:
            if (exc.name or "").split(".")[0] == "zmq":
                raise ConfigError(
                    "northbound ZMQ endpoints require optional dependency 'pyzmq' (install extra nb-zmq)"
                ) from None
            raise
        srv: ServerTransport = mod.ZmqSessionServerTransport(ep, opts, handler, limiter=limiter, clock=clock)
        return srv
    factory = _SERVERS.get(ep.scheme)
    if factory is None:
        raise ConfigError(f"unsupported transport scheme: {ep.scheme}")
    srv = factory(ep, opts, handler, limiter, clock)
    return srv


def create_client(
    url: str,
    opts: TransportOptions,
    handler: ClientHandler,
    *,
    clock: Clock | None = None,
    allowed_schemes: Collection[str] | None = None,
) -> ClientTransport:
    _check_allowed_scheme(url, allowed_schemes)
    _ensure_builtin_registered()
    ep = _parse(url, allowed_schemes)
    if allowed_schemes is not None and ep.scheme in ("tcp", "ws") and not is_canonical_loopback_literal(ep.host):
        # Northbound plaintext clients never leave the host (D6).
        raise ConfigError("plaintext northbound clients may only connect to canonical loopback IP literals")
    if ep.scheme == "zmq+tcp":
        if (
            allowed_schemes is not None
            and (opts.zmq_client is None or not opts.zmq_client.server_public_key)
            and not is_canonical_loopback_literal(ep.host)
        ):
            raise ConfigError("plaintext zmq+tcp northbound clients may only connect to canonical loopback IP literals")
        try:
            mod = importlib.import_module("qmt_gateway.transport.zmq_nb")
        except ModuleNotFoundError as exc:
            if (exc.name or "").split(".")[0] == "zmq":
                raise ConfigError(
                    "northbound ZMQ endpoints require optional dependency 'pyzmq' (install extra nb-zmq)"
                ) from None
            raise
        cli: ClientTransport = mod.ZmqClientTransport(ep, opts, handler, clock=clock)
        return cli
    factory = _CLIENTS.get(ep.scheme)
    if factory is None:
        raise ConfigError(f"unsupported transport scheme: {ep.scheme}")
    cli = factory(ep, opts, handler, clock)
    return cli


def create_quote_publisher(
    url: str,
    settings: ZmqQuotePublisherSettings,
    *,
    limiter: ConnectionLimiter | None = None,
    clock: Clock | None = None,
) -> QuotePublisher:
    """Create a ``zmqpub+tcp://`` XPUB quote publisher; loads ``transport.zmq_pubsub`` only on demand."""
    ep = _parse(url, ("zmqpub+tcp",))
    if ep.scheme != "zmqpub+tcp":
        raise ConfigError(f"unsupported quote channel scheme: {ep.scheme}")
    try:
        mod = importlib.import_module("qmt_gateway.transport.zmq_pubsub")
    except ModuleNotFoundError as exc:
        if (exc.name or "").split(".")[0] == "zmq":
            raise ConfigError(
                "northbound ZMQ endpoints require optional dependency 'pyzmq' (install extra nb-zmq)"
            ) from None
        raise
    pub: QuotePublisher = mod.ZmqQuotePublisher(ep, settings, limiter=limiter, clock=clock)
    return pub


def create_quote_subscriber(
    on_message: Callable[[bytes, bytes], None],
    *,
    zmq_client: ZmqClientSettings | None = None,
    max_frame_bytes: int = 1048576,
    reconnect_ivl_ms: int = 200,
) -> QuoteSubscriber:
    """Create a ``SUB`` quote subscriber for SDK split mode; loads ``transport.zmq_pubsub`` only on demand."""
    try:
        mod = importlib.import_module("qmt_gateway.transport.zmq_pubsub")
    except ModuleNotFoundError as exc:
        if (exc.name or "").split(".")[0] == "zmq":
            raise ConfigError(
                "split quote channel requires optional dependency 'pyzmq' (install extra nb-zmq)"
            ) from None
        raise
    sub: QuoteSubscriber = mod.ZmqQuoteSubscriber(
        on_message,
        zmq_client=zmq_client,
        max_frame_bytes=max_frame_bytes,
        reconnect_ivl_ms=reconnect_ivl_ms,
    )
    return sub
