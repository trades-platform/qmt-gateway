"""Public SDK value types: client state, frozen handler signatures, TLS settings and the delivered event (D21)."""

from __future__ import annotations

import os
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Literal

from qmt_gateway.domain.models import AckPayload, OrderSnapshot, QuoteSnapshot, TradeReport
from qmt_gateway.domain.nb_wire import AccountStatusDTO
from qmt_gateway.errors import GatewayError
from qmt_gateway.transport.spi import ZmqClientSettings

MaybeAwaitable = Awaitable[None] | None
ResyncReason = Literal["server_resync", "visibility_changed"]
EventType = Literal["ack", "order_update", "trade"]


class ClientState(StrEnum):
    """Connection state reported through ``on_connection_state`` and ``GatewayClient.state``.

    ``CONNECTING`` (transport, TLS, WS upgrade, ``challenge``) → ``AUTHENTICATING`` (``hello`` sent) → ``REPLAYING``
    (``hello_ack`` verified) → ``LIVE`` (every negotiated account passed its ``replay_done`` check); any session end →
    ``BACKOFF`` → ``CONNECTING``. Terminal: ``REPLACED`` (``bye{E_SESSION_REPLACED, replaced}`` or
    ``bye{E_SESSION_CLOSED, superseded}``), ``FAILED`` (permanent error, including ``bye{event_too_large}``) and
    ``CLOSED`` (``close()`` finished; also the state before ``start()``). A ``bye`` only has these terminal effects
    after ``server_proof`` was verified; before that only ``revoked``/``server_stop`` are honoured (as backoff) and
    any other ``bye`` is a protocol error with ordinary backoff.
    """

    CONNECTING = "CONNECTING"
    AUTHENTICATING = "AUTHENTICATING"
    REPLAYING = "REPLAYING"
    LIVE = "LIVE"
    BACKOFF = "BACKOFF"
    REPLACED = "REPLACED"
    FAILED = "FAILED"
    CLOSED = "CLOSED"


TERMINAL_STATES: frozenset[ClientState] = frozenset({ClientState.REPLACED, ClientState.FAILED, ClientState.CLOSED})


@dataclass(frozen=True, slots=True)
class NbEvent:
    """One account event (``ack`` / ``order_update`` / ``trade``) delivered to ``on_event`` in ``seq`` order."""

    acc: str
    seq: int
    pseq: int
    type: EventType
    ts_us: int
    payload: AckPayload | OrderSnapshot | TradeReport
    own: str | None = None


@dataclass(frozen=True, slots=True)
class ClientHandlers:
    """Frozen handler signatures (all optional). Except ``on_connection_state`` (synchronous, must be fast) every
    handler may be a plain function or return an awaitable.

    Synchronous handlers run directly on the event loop and must return quickly; long work belongs in async handlers
    (they are awaited, so events stay ordered). Any exception raised by a handler other than ``on_connection_state``
    stops the client (``FAILED``, reason ``handler_error``) without advancing the cursor, so the event is delivered
    again after a restart.

    * ``on_event(event)`` — ``NbEvent`` in per-account ``seq`` order (at least once; duplicates ``seq <= cursor``
      are dropped).
    * ``on_resync(account_id, next_seq, reason)`` — always three positional arguments; ``reason`` is
      ``"server_resync"`` (server ``resync{acc, seq=next_seq}``) or ``"visibility_changed"`` (``next_seq`` = stored
      cursor + 1).
    * ``on_quote(quote)`` — latest value per symbol (intermediate quotes may be skipped).
    * ``on_account_status(status)`` — latest ``state_ver`` per account.
    * ``on_connection_state(state, detail)`` — every state change.
    * ``on_subscribe_failed(symbols, error)`` — background re-subscription failed (retried within the session).
    """

    on_event: Callable[[NbEvent], MaybeAwaitable] | None = None
    on_resync: Callable[[str, int, ResyncReason], MaybeAwaitable] | None = None
    on_quote: Callable[[QuoteSnapshot], MaybeAwaitable] | None = None
    on_account_status: Callable[[AccountStatusDTO], MaybeAwaitable] | None = None
    on_connection_state: Callable[[ClientState, str | None], None] | None = None
    on_subscribe_failed: Callable[[list[str], GatewayError], MaybeAwaitable] | None = None


@dataclass(frozen=True, slots=True)
class TlsClientSettings:
    """TLS settings for ``tls://`` and ``wss://``.

    The server is always verified (``CERT_REQUIRED`` + host name check, no opt-out); ``ca_file`` replaces the system
    trust store. ``server_cert_sha256`` lists optional leaf-certificate pins (64 hex digits, colons allowed) that are
    checked in addition to the chain. ``cert_file``/``key_file`` enable mTLS. ``min_version`` is ``"TLSv1_3"``
    (default) or ``"TLSv1_2"`` (ECDHE + AEAD suites only).
    """

    ca_file: str = ""
    cert_file: str = ""
    key_file: str = ""
    server_cert_sha256: Sequence[str] = field(default=())
    min_version: str = "TLSv1_3"

    def __post_init__(self) -> None:
        for name in ("ca_file", "cert_file", "key_file"):
            value = object.__getattribute__(self, name)
            object.__setattr__(self, name, os.fspath(value) if value else "")
        object.__setattr__(self, "server_cert_sha256", tuple(self.server_cert_sha256))


@dataclass(frozen=True, slots=True)
class SessionInfo:
    """Public read-only view of the currently established northbound session (R§6.2 G1)."""

    gateway_id: str
    seq_epoch: str
    session_id: str
    accounts: tuple[str, ...]
    can_trade: bool
    observe_all: bool
    gen: int
    config_rev: int | None = None


@dataclass(frozen=True, slots=True)
class EndInfo:
    """Structured reason for the most recent ended session / handshake failure (R§6.2 G1b)."""

    reason: str
    category: str
    code: str | None = None
    detail: str | None = None
    field: str | None = None
    gen: int = 0
    ts_us: int = 0


__all__ = [
    "ClientHandlers",
    "ClientState",
    "EndInfo",
    "EventType",
    "MaybeAwaitable",
    "NbEvent",
    "ResyncReason",
    "SessionInfo",
    "TERMINAL_STATES",
    "TlsClientSettings",
    "ZmqClientSettings",
]
