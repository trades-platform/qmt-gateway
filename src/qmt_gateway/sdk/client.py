"""``GatewayClient`` — the official async northbound client (design D21, doc §20.11).

Task model (one session generation ``gen`` per connection):

* **Supervisor** (the only owner of generations): connect → handshake → start this generation's tasks → wait for
  ``gen.end_evt`` (set by any task or by the transport) → cancel and join every other task of the generation, fail
  its pending RPCs, drain the cursor writer → no-progress accounting → backoff → next generation. Generation tasks
  only *request* an end (``_end``) and return; nothing ever joins itself.
* **Read router** (transport ``on_frame``, synchronous; per loop turn at least one whole frame, then a yield after
  256 frames or 1 MiB): ``rpc_resp`` → pending future by ``id``; server ``rpc_req{sys.ping}`` → answered at once;
  ``quote``/``account_status`` → latest-value buffers; ``ack``/``order_update``/``trade``/``replay_done``/``resync``/
  ``hb`` → ordered event queue; ``bye`` → session end; unknown ``t`` → ignored. Every inbound frame refreshes
  liveness.
* **Event consumer** (handlers ``on_event``/``on_resync``, cursor/gap checks), **quote** and **status** consumers,
  **hb sender** (every ``hb_interval_ms``, unaffected by read pauses), **liveness monitor** (``hb_timeout_ms``
  without inbound frames → reconnect; suspended while the SDK itself paused reading), **cursor flusher**
  (``seq_flush_interval_ms``) and **re-subscriber** (desired quote set, batches of ≤ 500).
* **Backpressure**: event queue soft limits ``event_queue_max`` items **and** ``event_queue_max_bytes`` frame bytes,
  hard limits twice that. At the soft limit reading pauses only when no client RPC is in flight (resumes at half);
  an in-flight RPC (also one started later, e.g. from a handler) resumes reading at once so its ``rpc_resp`` is
  always read. Above the hard limit the session is reconnected (``client_overflow``) with the unadvanced cursor —
  events are never dropped.
* **Handler context** (detected with ``asyncio.current_task()``): RPCs called from a handler never wait for
  readiness (sent at once when the session is authenticated, otherwise ``GatewayError(E_SESSION_CLOSED,
  outcome="not_sent")``); ``wait_ready()``/``close()``/``wait_closed()`` raise ``SdkUsageError`` there.

Test seams (documented, not part of the stable API): ``clock`` (any :class:`~qmt_gateway.clock.Clock`; with a
non-``SystemClock`` every timer — backoff, flush, hb, liveness, RPC/handshake timeouts — polls the clock every
``ClientHooks.poll_interval_s`` of real time, so ``FakeClock.advance()`` drives them), ``rng`` (jitter) and
``_hooks=ClientHooks(...)`` (cursor-store write hook, transport factory, poll interval).
"""

from __future__ import annotations

import asyncio
import inspect
import ipaddress
import logging
import random
import re
import uuid
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, TypeVar

import msgspec

from qmt_gateway import __version__
from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import (
    E_BAD_FRAME,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_PAYLOAD_TOO_LARGE,
    E_QMT_REJECTED,
    E_SESSION_CLOSED,
    E_SESSION_QUARANTINED,
    E_SESSION_REPLACED,
    E_TIMEOUT,
    E_UNSUPPORTED_QUOTE_LEVEL,
    MSG_ACCOUNT_STATUS,
    MSG_REPLAY_DONE,
    MSG_RESYNC,
    NB_SCHEMES,
)
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.enums import QuoteLevel
from qmt_gateway.domain.models import AckPayload, OrderSnapshot, QuoteSnapshot, TradeReport
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import CODEC_JSON, decode_envelope, encode_envelope
from qmt_gateway.protocol.envelope import Envelope, ErrorBody
from qmt_gateway.protocol.errors import BadFrameError, UnsupportedVersionError
from qmt_gateway.sdk import _conn
from qmt_gateway.sdk.backoff import AuthFail, HandshakeProtocolError, NbBackoff, decode_auth_fail
from qmt_gateway.sdk.cursor import CursorBook, VisibilityMarker
from qmt_gateway.sdk.errors import ClientFailedError, SdkUsageError, SeqStoreError, SeqStoreFailedError
from qmt_gateway.sdk.rpc import DEFAULT_TIMEOUTS, SDK_METHODS, RpcKind, RpcMethods, SdkMethod, enum_param
from qmt_gateway.sdk.seqstore import SeqStore, WriteHook
from qmt_gateway.sdk.types import (
    ClientHandlers,
    ClientState,
    EndInfo,
    NbEvent,
    SessionInfo,
    TlsClientSettings,
    ZmqClientSettings,
)
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, Endpoint, Prio, QuoteSubscriber, TransportOptions
from qmt_gateway.transport.ws import WsClientTransport, WsSettings, validate_client_headers

log = logging.getLogger("qmt_gateway.sdk")

T = TypeVar("T")
TransportFactory = Callable[[str, TransportOptions, ClientHandler], ClientTransport]

ROUTER_FRAMES_PER_TURN = 256
ROUTER_BYTES_PER_TURN = 1 << 20
RESUBSCRIBE_BATCH = 500
STATS_HISTORY = 256
WS_DECODE_CLOSE_CODES = frozenset({1002, 1007, 1009})
DETERMINISTIC_SUB_ERRORS = frozenset({E_INVALID_PARAM, E_FORBIDDEN, E_UNSUPPORTED_QUOTE_LEVEL})
_EVENT_PAYLOADS: Mapping[str, type[msgspec.Struct]] = {
    "ack": AckPayload,
    "order_update": OrderSnapshot,
    "trade": TradeReport,
}
_QUEUED_T = frozenset({"ack", "order_update", "trade", MSG_REPLAY_DONE, MSG_RESYNC, "hb"})
_ERROR_CODE_RE = re.compile(r"E_[A-Z0-9_]{1,62}")
_DECODE_ERRORS = (BadFrameError, msgspec.DecodeError, msgspec.ValidationError, RecursionError, ValueError, TypeError)


@dataclass
class ClientHooks:
    """Test seams. ``store_write_hook(stage)`` runs in the cursor-store writer thread before ``write``/``fsync``/
    ``replace`` (raise ``OSError`` to fail a write, block to slow it down); ``transport_factory(url, opts, handler)``
    replaces ``registry.create_client`` and receives the constructor URL unchanged. The URL is still validated by
    the constructor before the hook can run (``npipe://`` is rejected off Windows, ``unix://`` on Windows), so a fake
    transport for such a scheme (e.g. a fake-NPFS npipe client off Windows) needs a placeholder URL that passes the
    checks, such as ``tcp://127.0.0.1:<port>``, and the factory ignores it. ``poll_interval_s`` is the real-time poll
    period of every timer when the clock is not a ``SystemClock``."""

    store_write_hook: WriteHook | None = None
    transport_factory: TransportFactory | None = None
    quote_subscriber_factory: Callable[[Callable[[bytes, bytes], None]], QuoteSubscriber] | None = None
    poll_interval_s: float = 0.005


@dataclass
class ClientStats:
    """Diagnostics counters (read-only for users and tests). The lists (``session_ends``, ``backoff_delays``,
    ``resubscribe_batches``) keep only the most recent ``STATS_HISTORY`` entries."""

    connect_attempts: int = 0
    handshake_attempts: int = 0
    sessions: int = 0
    session_ends: list[str] = field(default_factory=list)
    backoff_delays: list[float] = field(default_factory=list)
    pauses: int = 0
    hb_sent: int = 0
    pings_answered: int = 0
    late_responses: int = 0
    unknown_frames: int = 0
    events_delivered: int = 0
    resubscribe_batches: list[int] = field(default_factory=list)


def _record(items: list[T], item: T) -> None:
    items.append(item)
    if len(items) > STATS_HISTORY:
        del items[: len(items) - STATS_HISTORY]


class _Waiter:
    """Clock-driven waits: real sleeps for ``SystemClock``, short real-time polling for any other clock."""

    def __init__(self, clock: Clock, poll_s: float) -> None:
        self.clock = clock
        self.real = isinstance(clock, SystemClock)
        self.poll_s = poll_s

    def _step(self, rem: float) -> float:
        return rem if self.real else self.poll_s

    async def sleep_until(self, deadline: float) -> None:
        while True:
            rem = deadline - self.clock.mono()
            if rem <= 0:
                return
            await asyncio.sleep(self._step(rem))

    async def wait_future(self, fut: asyncio.Future[Any], deadline: float | None) -> bool:
        while not fut.done():
            if deadline is None:
                await asyncio.wait({fut})
                break
            rem = deadline - self.clock.mono()
            if rem <= 0:
                return False
            await asyncio.wait({fut}, timeout=self._step(rem))
        return True

    async def wait_event(self, evt: asyncio.Event, deadline: float | None) -> bool:
        if evt.is_set():
            return True
        waiter = asyncio.ensure_future(evt.wait())
        try:
            return await self.wait_future(waiter, deadline)
        finally:
            if not waiter.done():
                waiter.cancel()


@dataclass(slots=True)
class _QItem:
    kind: str
    nbytes: int
    env: Envelope | None = None
    codec: str = CODEC_JSON
    data: Any = None


@dataclass(slots=True)
class _Pending:
    fut: asyncio.Future[tuple[Envelope, str]]
    gen: _Gen
    method: SdkMethod
    extra: dict[str, Any]


class _Gen:
    """State of one connection attempt / session generation."""

    def __init__(self, n: int) -> None:
        self.n = n
        self.transport: ClientTransport | None = None
        self.hs_q: asyncio.Queue[bytes | None] = asyncio.Queue()
        self.established = False
        self.ended = False
        self.end_evt = asyncio.Event()
        self.end_reason = ""
        self.end_detail: str | None = None
        self.end_code: str | None = None
        self.end_field: str | None = None
        self.sent_cursors = False
        self.omitted_cursors = False
        self.internal_retry = False
        self.backoff_kind = "normal"
        self.retry_after_ms = 0
        self.fatal: tuple[str, BaseException | None] | None = None
        self.fatal_detail = ""
        self.bye: w.Bye | None = None
        self.codec = CODEC_JSON
        self.hb_interval_s = 1.0
        self.hb_timeout_s = 10.0
        self.last_rx = 0.0
        self.tasks: list[asyncio.Task[Any]] = []
        self.inbox: deque[bytes] = deque()
        self.turn_n = 0
        self.turn_b = 0
        self.turn_scheduled = False
        self.q: deque[_QItem] = deque()
        self.q_bytes = 0
        self.q_evt = asyncio.Event()
        self.paused = False
        self.inflight = 0
        self.quotes: dict[str, QuoteSnapshot] = {}
        self.quote_evt = asyncio.Event()
        self.status: dict[str, w.AccountStatusDTO] = {}
        self.status_seen: dict[str, int] = {}
        self.status_evt = asyncio.Event()
        self.sub_confirmed: set[str] = set()
        self.sub_wake = asyncio.Event()
        self.live_evt = asyncio.Event()
        self.qch_sub: QuoteSubscriber | None = None
        self.qch_wake = asyncio.Event()
        self.qch_prefix: str = ""
        self.qch_prefix_b: bytes = b""
        self.qch_hb_topic_b: bytes = b""
        self.qch_last_hb: float = 0.0
        self.qch_live_seq: dict[str, int] = {}
        self.qch_last_quote_ts: dict[str, tuple[int, int, int]] = {}
        self.flush_now = asyncio.Event()
        self.decode_failure = False
        self.disconnect_reason: str | None = None

    @property
    def usable(self) -> bool:
        tr = self.transport
        return self.established and not self.ended and tr is not None and not tr.closed


class _GenHandler:
    __slots__ = ("_client", "_gen")

    def __init__(self, client: GatewayClient, gen: _Gen) -> None:
        self._client = client
        self._gen = gen

    def on_frame(self, frame: bytes) -> None:
        self._client._on_frame(self._gen, frame)

    def on_disconnect(self, reason: str) -> None:
        self._client._on_disconnect(self._gen, reason)


def _quote_order_key(q: QuoteSnapshot) -> tuple[int, int, int]:
    """Quote recency; the source epoch leads because clocks of different quote sources are not comparable."""
    return (q.source_epoch, q.exch_ts_ms, q.recv_us)


def _decode_p(raw: Any, codec: str, typ: type[T]) -> T:
    if not isinstance(raw, msgspec.Raw):
        raise BadFrameError("missing payload")
    if codec == CODEC_JSON:
        return msgspec.json.decode(raw, type=typ)
    return msgspec.msgpack.decode(raw, type=typ)


class GatewayClient(RpcMethods):
    """Async northbound client. See the module docstring for the task model and ``doc/design.md`` §20.11.

    ``url``: ``unix``/``npipe``/``tcp``/``ws``/``tls``/``wss`` (plaintext only to canonical loopback literals; the
    unsupported platform scheme fails here with ``ConfigError``). ``secret`` is turned into the derived key ``K``
    immediately and not kept. ``accounts``: negotiated accounts (1–64). ``tls``: :class:`TlsClientSettings` for
    ``tls``/``wss``. ``channel_binding``: ``"required"`` (default; ``tls``/``wss`` abort on ``cb_type=none``) or
    ``"allow_none"``. ``expected_gateway_id``: abort before ``hello`` when the challenge names another gateway.
    ``seq_store_path``: cursor store file (``None`` = memory only). ``initial_replay``: ``"live"`` (default, ``-1``)
    or ``"earliest"`` (``0``) for accounts without a stored cursor. ``ws_headers``: extra WebSocket upgrade headers
    (``ws``/``wss`` only; a sequence of ``(name, value)`` string pairs, token names, no reserved/proxy header, values
    of visible ASCII/SP/HTAB), validated and frozen here and sent with every (re)connection's upgrade request --
    never in ``repr()``, logs or error messages. They precede ``server_proof`` and are not HMAC-protected: on plain
    ``ws://`` send only non-sensitive metadata; reusable edge tokens belong on a verified (preferably pinned)
    ``wss://`` connection, whose TLS checks complete before the upgrade request is written.
    """

    def __init__(
        self,
        url: str,
        strategy_id: str,
        secret: str,
        *,
        accounts: Sequence[str] | None = None,
        tls: TlsClientSettings | None = None,
        zmq: ZmqClientSettings | None = None,
        channel_mode: str = "multiplexed",
        channel_binding: str = "required",
        expected_gateway_id: str | None = None,
        seq_store_path: str | None = None,
        initial_replay: str = "live",
        handlers: ClientHandlers | None = None,
        codecs: Sequence[str] = ("msgpack", "json"),
        max_frame_bytes: int = w.MAX_CLIENT_MAX_FRAME_BYTES,
        event_queue_max: int = 10000,
        event_queue_max_bytes: int = 32 << 20,
        seq_flush_interval_ms: int = 200,
        trade_timeout_s: float = DEFAULT_TIMEOUTS["trade"],
        query_timeout_s: float = DEFAULT_TIMEOUTS["query"],
        market_data_timeout_s: float = DEFAULT_TIMEOUTS["slow"],
        connect_timeout_s: float = 10.0,
        handshake_timeout_s: float = 10.0,
        client_instance_id: str | None = None,
        ws_headers: Sequence[tuple[str, str]] | None = None,
        clock: Clock | None = None,
        rng: random.Random | None = None,
        _hooks: ClientHooks | None = None,
    ) -> None:
        self._ep = _conn.validate_url(url)
        self._url = url
        self._scheme = self._ep.scheme
        headers = validate_client_headers(ws_headers) if ws_headers is not None else ()
        if headers and self._scheme not in ("ws", "wss"):
            raise ConfigError("ws_headers are only valid for ws:// and wss:// URLs")
        self._ws_headers: tuple[tuple[str, str], ...] = headers
        self._strategy_id = strategy_id
        validated_accs = _conn.validate_identity(strategy_id, accounts)
        self._negotiated_accounts: bool = validated_accs is None
        self._accounts: tuple[str, ...] = validated_accs if validated_accs is not None else ()
        if not isinstance(secret, str) or not secret:
            raise ConfigError("secret must be a non-empty string")
        self._key = nb_auth.derive_key(secret)
        del secret
        self._tls = _conn.transport_tls_settings(self._scheme, tls)
        self._zmq_client = _conn.validate_zmq_client(self._scheme, self._ep.host, zmq, channel_mode)
        self._channel_mode = channel_mode
        if channel_binding not in ("required", "allow_none"):
            raise ConfigError("channel_binding must be 'required' or 'allow_none'")
        self._channel_binding = channel_binding
        self._expected_gateway_id = _conn.validate_gateway_id(expected_gateway_id)
        if initial_replay not in ("live", "earliest"):
            raise ConfigError("initial_replay must be 'live' or 'earliest'")
        self._initial_replay = initial_replay
        cods = tuple(codecs)
        if not 1 <= len(cods) <= 2 or len(set(cods)) != len(cods) or not set(cods) <= {"json", "msgpack"}:
            raise ConfigError("codecs must be 1-2 distinct values of json/msgpack")
        self._codecs = cods
        if type(max_frame_bytes) is not int or not (
            w.MIN_CLIENT_MAX_FRAME_BYTES <= max_frame_bytes <= w.MAX_CLIENT_MAX_FRAME_BYTES
        ):
            raise ConfigError("max_frame_bytes must be within [1048576, 33554432]")
        self._max_frame_bytes = max_frame_bytes
        if event_queue_max < 2 or event_queue_max_bytes < 2:
            raise ConfigError("event queue limits must be >= 2")
        self._q_max = event_queue_max
        self._q_max_bytes = event_queue_max_bytes
        if seq_flush_interval_ms <= 0:
            raise ConfigError("seq_flush_interval_ms must be positive")
        self._flush_interval_s = seq_flush_interval_ms / 1000.0
        self._timeouts: dict[RpcKind, float] = {
            "trade": float(trade_timeout_s),
            "query": float(query_timeout_s),
            "slow": float(market_data_timeout_s),
        }
        self._connect_timeout_s = float(connect_timeout_s)
        self._handshake_timeout_s = float(handshake_timeout_s)
        self._instance_id = _conn.validate_instance_id(client_instance_id or uuid.uuid4().hex)
        self._handlers = handlers if handlers is not None else ClientHandlers()
        self._clock: Clock = clock if clock is not None else SystemClock()
        self._rng = rng if rng is not None else random.SystemRandom()
        self._hooks = _hooks if _hooks is not None else ClientHooks()
        self._waiter = _Waiter(self._clock, self._hooks.poll_interval_s)
        self._backoff = NbBackoff(self._rng)
        self._store = SeqStore(seq_store_path, strategy_id, write_hook=self._hooks.store_write_hook)
        self._book = CursorBook(strategy_id, self._accounts, initial_replay=initial_replay)
        self.stats = ClientStats()
        # ---- runtime state
        self._state = ClientState.CLOSED
        self._state_detail: str | None = "not_started"
        self._state_evt = asyncio.Event()
        self._started = False
        self._closing = False
        self._supervisor: asyncio.Task[None] | None = None
        self._close_task: asyncio.Task[None] | None = None
        self._terminal_evt = asyncio.Event()
        self._session_up = asyncio.Event()
        self._failure: BaseException | None = None
        self._gen: _Gen | None = None
        self._gen_n = 0
        self._session_info: SessionInfo | None = None
        self._last_end: EndInfo | None = None
        self._retry_without_cursors = False
        self._next_rid = 1
        self._pending: dict[int, _Pending] = {}
        self._callback_tasks: set[asyncio.Task[Any]] = set()
        self._desired: dict[str, int] = {}
        self._desired_gen = 0
        # symbol -> (generation, alive) of its latest settled desire: a subscribe call that ended without rolling
        # back (success or transient error) or an unsubscribe (alive=False). Pending calls are never recorded, so a
        # rejected call can only fall back to a settled state (one entry per symbol ever used).
        self._settled: dict[str, tuple[int, bool]] = {}
        self._sub_lock = asyncio.Lock()

    def __repr__(self) -> str:
        return f"GatewayClient(url={self._url!r}, strategy_id={self._strategy_id!r}, state={self._state.value})"

    # ================================================================== public properties

    @property
    def state(self) -> ClientState:
        return self._state

    @property
    def state_detail(self) -> str | None:
        return self._state_detail

    @property
    def url(self) -> str:
        return self._url

    @property
    def strategy_id(self) -> str:
        return self._strategy_id

    @property
    def accounts(self) -> tuple[str, ...]:
        return self._accounts

    @property
    def client_instance_id(self) -> str:
        return self._instance_id

    @property
    def cursors(self) -> dict[str, int]:
        """Processed cursor per account of the current/last session (accounts without a cursor are absent)."""
        return dict(self._book.cursor)

    @property
    def failure(self) -> BaseException | None:
        return self._failure

    @property
    def desired_symbols(self) -> list[str]:
        return list(self._desired)

    @property
    def session_info(self) -> SessionInfo | None:
        """Public metadata for the currently established northbound session (None when not established, §6.2 G1)."""
        return self._session_info

    @property
    def last_end(self) -> EndInfo | None:
        """Structured reason for the latest ended session/handshake (not modified by internal cursor retry, §6.2)."""
        return self._last_end

    async def get_session_policy(
        self,
        *,
        with_config: bool = False,
        timeout: float | None = None,
    ) -> w.GetSessionPolicyResultDTO:
        res = await super().get_session_policy(with_config=with_config, timeout=timeout)
        if res.config_rev is not None and self._session_info is not None:
            self._session_info = replace(self._session_info, config_rev=res.config_rev)
        return res

    # ================================================================== lifecycle

    async def start(self) -> None:
        """Lock and load the cursor store, then start the supervisor (returns without waiting for a session)."""
        if self._started or self._closing:
            raise SdkUsageError("start() may be called only once")
        stored = self._store.open()
        if (
            stored is not None
            and self._expected_gateway_id is not None
            and stored.gateway_id != (self._expected_gateway_id)
        ):
            self._store.close()
            raise SeqStoreError("seq store belongs to another gateway_id")
        self._book = CursorBook(self._strategy_id, self._accounts, initial_replay=self._initial_replay, stored=stored)
        self._started = True
        self._set_state(ClientState.CONNECTING, None)
        self._supervisor = asyncio.get_running_loop().create_task(
            self._supervise(), name=f"qgw-sdk-supervisor-{self._strategy_id}"
        )

    async def wait_ready(self, timeout: float | None = None) -> None:
        """Wait until ``LIVE`` (every negotiated account passed its ``replay_done`` check). Raises ``TimeoutError``,
        the terminal failure (``ClientFailedError`` / ``GatewayError(E_SESSION_REPLACED)``) or
        ``GatewayError(E_SESSION_CLOSED)`` after ``close()``; ``SdkUsageError`` inside a handler."""
        self._check_not_in_callback("wait_ready")
        if not self._started:
            raise SdkUsageError("client not started")
        deadline = None if timeout is None else self._clock.mono() + timeout
        while True:
            if self._failure is not None:
                raise self._failure
            if self._closing:
                raise GatewayError(E_SESSION_CLOSED, "client closed")
            if self._state is ClientState.LIVE:
                return
            if not await self._waiter.wait_event(self._state_evt, deadline):
                raise TimeoutError("client not ready within timeout")

    async def wait_closed(self) -> None:
        """Wait until the client stopped: returns after ``close()``; raises the failure after ``FAILED``
        (``ClientFailedError``) or ``REPLACED`` (``GatewayError``). Idempotent."""
        self._check_not_in_callback("wait_closed")
        if not self._started:
            return
        await self._terminal_evt.wait()
        if self._failure is not None:
            raise self._failure

    async def close(self) -> None:
        """Idempotent: stop reconnecting, fail pending calls with ``E_SESSION_CLOSED``, join every task, drain the
        cursor writer, write the final snapshot and release the store lock."""
        self._check_not_in_callback("close")
        if self._close_task is None:
            self._close_task = asyncio.get_running_loop().create_task(self._do_close())
        await asyncio.shield(self._close_task)

    async def _do_close(self) -> None:
        self._closing = True
        self._session_up.set()
        self._pulse()
        sup = self._supervisor
        if sup is not None and not sup.done():
            sup.cancel()
            await asyncio.gather(sup, return_exceptions=True)
        for rid, pend in list(self._pending.items()):
            self._pending.pop(rid, None)
            if not pend.fut.done():
                pend.fut.set_exception(self._closed_error("unknown", pend.extra))
        err: SeqStoreError | None = None
        if self._started:
            try:
                await self._store.drain()
                self._raise_if_store_failed()
                await self._store.write(self._book.snapshot)
            except SeqStoreError as exc:
                err = exc
        self._store.close()
        if err is not None:
            # A persistence failure is never silent, whatever ended the client before (e.g. REPLACED): close()
            # returns, the state is FAILED("seq_store") and wait_closed() raises SeqStoreFailedError.
            log.error("final cursor snapshot could not be written")
            if not isinstance(self._failure, SeqStoreFailedError):
                self._failure = None
            self._enter_failed("seq_store", err)
        else:
            self._set_state(ClientState.CLOSED, None)
        self._terminal_evt.set()

    def _raise_if_store_failed(self) -> None:
        failed = self._store.failed
        if failed is not None:
            raise SeqStoreError(f"seq store write failed ({type(failed).__name__})") from failed

    # ================================================================== state

    def _pulse(self) -> None:
        evt = self._state_evt
        self._state_evt = asyncio.Event()
        evt.set()

    def _set_state(self, state: ClientState, detail: str | None) -> None:
        if state is self._state and detail == self._state_detail:
            return
        self._state = state
        self._state_detail = detail
        self._pulse()
        cb = self._handlers.on_connection_state
        if cb is not None:
            try:
                cb(state, detail)
            except Exception:
                log.exception("on_connection_state handler failed")

    def _check_not_in_callback(self, name: str) -> None:
        if self._in_callback():
            raise SdkUsageError(f"{name}() cannot be called from a handler")

    def _in_callback(self) -> bool:
        try:
            task = asyncio.current_task()
        except RuntimeError:
            return False
        return task is not None and task in self._callback_tasks

    # ================================================================== supervisor

    async def _supervise(self) -> None:
        try:
            while not self._closing:
                gen = self._new_gen()
                try:
                    await self._run_gen(gen)
                finally:
                    await self._teardown(gen)
                if self._closing:
                    return
                if gen.internal_retry:
                    # §9.7 / R7.4 B03: single silent internal retry without cursors — skip BACKOFF & last_end
                    continue
                delay = self._after_session(gen)
                if delay is None or self._failure is not None:
                    return
                _record(self.stats.backoff_delays, delay)
                self._set_state(ClientState.BACKOFF, self._detail(gen))
                await self._waiter.sleep_until(self._clock.mono() + delay)
        except asyncio.CancelledError:
            if not self._closing:
                raise
        except Exception as exc:  # pragma: no cover - defensive: a supervisor bug must not hang users
            log.exception("SDK supervisor crashed")
            self._enter_failed("internal_error", exc)

    def _new_gen(self) -> _Gen:
        self._gen_n += 1
        gen = _Gen(self._gen_n)
        self._gen = gen
        return gen

    @staticmethod
    def _detail(gen: _Gen) -> str:
        return gen.end_reason if not gen.end_detail else f"{gen.end_reason}:{gen.end_detail}"

    def _make_transport(self, gen: _Gen) -> ClientTransport:
        opts = TransportOptions(
            max_frame_bytes=self._max_frame_bytes,
            tls_client=self._tls,
            ws=WsSettings(extra_headers=self._ws_headers) if self._ws_headers else None,
            zmq_client=self._zmq_client,
        )
        handler = _GenHandler(self, gen)
        factory = self._hooks.transport_factory
        if factory is not None:
            return factory(self._url, opts, handler)
        return registry.create_client(self._url, opts, handler, allowed_schemes=NB_SCHEMES)

    async def _run_gen(self, gen: _Gen) -> None:
        self._set_state(ClientState.CONNECTING, None)
        self.stats.connect_attempts += 1
        try:
            transport = self._make_transport(gen)
        except ConfigError as exc:
            self._fail(gen, "config", exc)
            return
        gen.transport = transport
        try:
            await transport.connect(self._connect_timeout_s)
        except ConfigError as exc:
            self._fail(gen, "config", exc)
            return
        except Exception as exc:
            self._end(gen, "connect_failed", type(exc).__name__, force=True)
            return
        if gen.ended:
            return
        deadline = self._clock.mono() + self._handshake_timeout_s
        frame = await self._hs_read(gen, deadline)
        if frame is None:
            return
        try:
            ch = _conn.decode_challenge(frame)
        except HandshakeProtocolError as exc:
            self._end(gen, "protocol", f"challenge: {exc}", force=True)
            return
        if self._expected_gateway_id is not None and ch.gateway_id != self._expected_gateway_id:
            self._end(gen, "gateway_id_mismatch", force=True)
            return
        # The challenge is unauthenticated: a gateway_id that differs from the cursor store is only decided on (as a
        # permanent seq_store failure) after server_proof verified the hello_ack carrying the same id.
        cb_data = b""
        is_curve_session = self._scheme == "zmq+tcp" and self._zmq_client is not None and bool(
            self._zmq_client.server_public_key
        )
        expected_cb = (
            _conn.CB_CERT
            if self._scheme in _conn.TLS_SCHEMES
            else (_conn.CB_CURVE if is_curve_session else _conn.CB_NONE)
        )
        if ch.cb_type == _conn.CB_NONE:
            if expected_cb != _conn.CB_NONE and self._channel_binding == "required":
                self._end(gen, "channel_binding_unavailable", backoff="auth", force=True)
                return
        else:
            cands = transport.security().cb_candidates
            if ch.cb_type != expected_cb or not cands:
                self._end(gen, "protocol", "unexpected cb_type", force=True)
                return
            cb_data = cands[0]
        if not set(ch.codecs) & set(self._codecs):
            self._end(gen, "protocol", "no common codec", force=True)
            return
        omit_cursors = self._retry_without_cursors
        self._retry_without_cursors = False
        gen.omitted_cursors = omit_cursors
        last_seq_map, seq_epoch = self._book.begin_session(omit_cursors=omit_cursors)
        gen.sent_cursors = bool(last_seq_map)
        hello = _conn.build_hello(
            key=self._key,
            challenge=ch,
            cb_data=cb_data,
            strategy_id=self._strategy_id,
            client_instance_id=self._instance_id,
            accounts=None if self._negotiated_accounts else self._accounts,
            last_seq_map=last_seq_map,
            seq_epoch=seq_epoch,
            codecs=self._codecs,
            channel_mode=self._channel_mode,
            max_frame_bytes=self._max_frame_bytes,
            sdk=f"qgw-sdk-py/{__version__}",
            ts_us=self._clock.now_us(),
        )
        self._set_state(ClientState.AUTHENTICATING, None)
        self.stats.handshake_attempts += 1
        transport.send(hello.frame, Prio.HI)
        frame = await self._hs_read(gen, deadline)
        if frame is None:
            return
        t = _conn.frame_type(frame)
        if t == "auth_fail":
            self._on_auth_fail(gen, frame)
            return
        if t == "bye":
            try:
                bye = _conn.decode_handshake_bye(frame)
            except HandshakeProtocolError as exc:
                self._end(gen, "protocol", f"bye: {exc}", force=True)
                return
            self._on_unauthenticated_bye(gen, bye)
            return
        if t != "hello_ack":
            self._end(gen, "protocol", f"unexpected {t or 'frame'} during handshake", force=True)
            return
        try:
            ack = _conn.decode_hello_ack(frame)
            _conn.verify_hello_ack(self._key, hello.t_c, ack, ch)
        except _conn.ServerAuthError:
            self._end(gen, "server_auth_failed", backoff="auth", force=True)
            return
        ack_sorted = sorted(ack.accounts, key=lambda a: a.encode())
        if ack.codec not in self._codecs or (
            not self._negotiated_accounts and ack_sorted != list(self._book.accounts)
        ) or (self._negotiated_accounts and not ack_sorted):
            self._end(gen, "protocol", "hello_ack does not match the request", force=True)
            return
        if self._book.gateway_id is not None and ack.gateway_id != self._book.gateway_id:
            self._fail(gen, "seq_store", SeqStoreError("seq store belongs to another gateway_id"))
            return
        neg_resync: list[tuple[str, int]] = []
        if self._negotiated_accounts:
            self._accounts = tuple(ack_sorted)
            neg_resync = self._book.adopt_negotiated_accounts(ack_sorted, omitted_cursors=gen.omitted_cursors)
        self._establish(gen, ack, neg_resync=neg_resync)
        await gen.end_evt.wait()

    async def _hs_read(self, gen: _Gen, deadline: float) -> bytes | None:
        get = asyncio.ensure_future(gen.hs_q.get())
        try:
            ok = await self._waiter.wait_future(get, deadline)
        finally:
            if not get.done():
                get.cancel()
        if not ok:
            self._end(gen, "handshake_timeout")
            return None
        # A frame received before the transport closed is still evaluated (auth_fail/bye precede the close).
        return get.result()

    def _on_unauthenticated_bye(self, gen: _Gen, bye: w.Bye) -> None:
        """``bye`` before ``server_proof`` was verified: an unproven peer may only cause bounded delays, so only
        ``revoked`` (auth-class backoff) and ``server_stop`` (normal backoff) keep their meaning; ``replaced``,
        ``superseded`` and ``event_too_large`` are treated as a protocol error (normal backoff), never terminal."""
        if bye.reason == "revoked":
            self._end(gen, "bye", bye.reason, backoff="auth", force=True)
        elif bye.reason == "server_stop":
            self._end(gen, "bye", bye.reason, force=True)
        else:
            self._end(gen, "protocol", f"unauthenticated bye {bye.reason}", force=True)

    def _on_auth_fail(self, gen: _Gen, frame: bytes) -> None:
        try:
            af: AuthFail = decode_auth_fail(frame)
        except HandshakeProtocolError as exc:
            self._end(gen, "protocol", f"auth_fail: {exc}", force=True)
            return
        gen.end_code = af.code
        gen.end_field = af.field
        # §9.7 / R7.4 B03: in negotiated mode, when a reconnect carrying last_seq_map fails specifically with
        # E_INVALID_PARAM{field="last_seq_map"}, retry ONCE internally without cursors and WITHOUT updating last_end!
        if (
            self._negotiated_accounts
            and gen.sent_cursors
            and not gen.omitted_cursors
            and af.code == E_INVALID_PARAM
            and af.field == "last_seq_map"
        ):
            gen.internal_retry = True
            self._retry_without_cursors = True
            self._end(gen, "internal_cursor_retry", af.code, force=True)
            return
        if af.code == E_SESSION_QUARANTINED:
            gen.retry_after_ms = af.retry_after_ms or 0
            self._end(gen, "auth_fail", af.code, backoff="quarantine", force=True)
        else:
            self._end(gen, "auth_fail", af.code, backoff="auth", force=True)

    def _ended_behind_hello_ack(self, gen: _Gen) -> None:
        """The transport closed right behind a verified ``hello_ack`` (e.g. ``hello_ack + bye + EOF`` in one read):
        the frames that arrived before the close are still examined so a trailing ``bye`` (``replaced``,
        ``event_too_large``, ``revoked`` ...) decides the outcome instead of a plain transport loss. Other frames
        are not processed: the session never started, its events are replayed by the next one."""
        while not gen.hs_q.empty():
            frame = gen.hs_q.get_nowait()
            if frame is None:
                continue
            try:
                env, codec = decode_envelope(frame, strict_inbound=True)
                if env.t != "bye":
                    continue
                bye = _conn.decode_bye(_decode_p(env.p, codec, dict))
            except (*_DECODE_ERRORS, UnsupportedVersionError, HandshakeProtocolError):
                gen.decode_failure = True
                return
            gen.bye = bye
            self._end(gen, "bye", bye.reason, force=True)
            return

    def _establish(
        self,
        gen: _Gen,
        ack: w.HelloAck,
        *,
        neg_resync: list[tuple[str, int]] | None = None,
    ) -> None:
        if gen.ended:
            self._ended_behind_hello_ack(gen)
            return
        now = self._clock.mono()
        gen.established = True
        gen.codec = ack.codec
        gen.hb_interval_s = ack.hb_interval_ms / 1000.0
        gen.hb_timeout_s = ack.hb_timeout_ms / 1000.0
        gen.last_rx = now
        self.stats.sessions += 1
        self._session_info = SessionInfo(
            gateway_id=ack.gateway_id,
            seq_epoch=ack.seq_epoch,
            session_id=ack.session_id,
            accounts=tuple(sorted(ack.accounts, key=lambda a: a.encode())),
            can_trade=ack.can_trade,
            observe_all=ack.observe_all,
            gen=gen.n,
        )
        marker = self._book.on_hello_ack(
            gateway_id=ack.gateway_id, seq_epoch=ack.seq_epoch, observe_all=ack.observe_all
        )
        self._backoff.on_handshake_ok(now)
        if marker is not None:
            gen.q.append(_QItem("marker", 0, data=marker))
            gen.q_evt.set()
        if neg_resync:
            gen.q.append(_QItem("neg_resync", 0, data=list(neg_resync)))
            gen.q_evt.set()
        self._set_state(ClientState.REPLAYING, None)
        loop = asyncio.get_running_loop()
        name = f"qgw-sdk-{self._strategy_id}-{gen.n}"
        for coro, cb, label in (
            (self._consumer(gen), True, "events"),
            (self._quote_loop(gen), True, "quotes"),
            (self._status_loop(gen), True, "status"),
            (self._resubscribe_loop(gen), True, "resubscribe"),
            (self._hb_loop(gen), False, "hb"),
            (self._liveness_loop(gen), False, "liveness"),
            (self._flush_loop(gen), False, "flush"),
        ):
            task = loop.create_task(coro, name=f"{name}-{label}")
            gen.tasks.append(task)
            if cb:
                self._callback_tasks.add(task)
        if self._channel_mode == "split":
            gen.tasks.append(loop.create_task(self._split_quote_loop(gen), name=f"{name}-split-qch"))
        self._session_up.set()
        while not gen.hs_q.empty():
            f = gen.hs_q.get_nowait()
            if f is not None:
                gen.inbox.append(f)
        if gen.inbox:
            self._schedule_turn(gen)

    def _end(
        self, gen: _Gen, reason: str, detail: str | None = None, *, backoff: str = "normal", force: bool = False
    ) -> None:
        """Request the end of ``gen`` (first request wins); the supervisor does the rest. ``force`` lets a verdict
        derived from a received handshake frame (``auth_fail``, ``bye``, bad ``hello_ack`` ...) replace the plain
        transport close that usually follows it."""
        if gen.ended:
            if force:
                gen.end_reason, gen.end_detail, gen.backoff_kind = reason, detail, backoff
            return
        gen.ended = True
        gen.end_reason = reason
        gen.end_detail = detail
        gen.backoff_kind = backoff
        gen.end_evt.set()
        gen.hs_q.put_nowait(None)
        if gen is self._gen:
            self._session_up.clear()

    def _fail(self, gen: _Gen | None, reason: str, exc: BaseException | None) -> None:
        """Permanent failure: ``gen`` ends and the supervisor enters ``FAILED`` after its teardown."""
        if gen is not None:
            if gen.fatal is None:
                gen.fatal = (reason, exc)
            self._end(gen, "failed", reason, force=True)
        elif self._failure is None and not self._closing:
            self._enter_failed(reason, exc)

    async def _teardown(self, gen: _Gen) -> None:
        if not gen.ended:
            self._end(gen, "closed" if self._closing else "internal")
        self._session_up.clear()
        if gen is self._gen:
            self._session_info = None
        tr = gen.transport
        if tr is not None and not tr.closed:
            tr.close(gen.end_reason or "closed")
        tasks = list(gen.tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for task in tasks:
            self._callback_tasks.discard(task)
        if gen.qch_sub is not None:
            qsub = gen.qch_sub
            gen.qch_sub = None
            try:
                await qsub.close()
            except Exception:
                pass
        for rid, pend in list(self._pending.items()):
            if pend.gen is gen:
                self._pending.pop(rid, None)
                if not pend.fut.done():
                    pend.fut.set_exception(self._closed_error("unknown", pend.extra))
        self._book.decode_failure = gen.decode_failure
        no_progress = self._book.end_session()
        if no_progress is not None and gen.fatal is None:
            gen.fatal = ("no_progress", None)
            gen.fatal_detail = no_progress
        try:
            await self._store.drain()
            # A flush cancelled by this teardown may have failed in its writer thread afterwards.
            self._raise_if_store_failed()
            if self._book.dirty:
                self._book.dirty = False
                await self._store.write(self._book.snapshot)
        except SeqStoreError as exc:
            if gen.fatal is None:
                gen.fatal = ("seq_store", exc)
        if not gen.internal_retry:
            _record(self.stats.session_ends, self._detail(gen))
            if not self._closing:
                end_code = gen.end_code or (gen.bye.code if gen.bye is not None else None)
                self._last_end = EndInfo(
                    reason=self._detail(gen),
                    category=gen.end_reason,
                    code=end_code,
                    detail=gen.end_detail,
                    field=gen.end_field,
                    gen=gen.n,
                    ts_us=self._clock.now_us(),
                )

    def _after_session(self, gen: _Gen) -> float | None:
        """Terminal transition or the backoff delay before the next generation."""
        if gen.fatal is not None:
            reason, exc = gen.fatal
            self._enter_failed(reason, exc, detail=gen.fatal_detail or None)
            return None
        bye = gen.bye
        if bye is not None:
            if bye.code == E_SESSION_REPLACED:
                self._enter_terminal(ClientState.REPLACED, "replaced", GatewayError(E_SESSION_REPLACED, "replaced"))
                return None
            if bye.reason == "superseded":
                self._enter_terminal(ClientState.REPLACED, "superseded", GatewayError(E_SESSION_CLOSED, "superseded"))
                return None
            if bye.code == E_PAYLOAD_TOO_LARGE:
                self._enter_failed("event_too_large", None)
                return None
            if bye.reason == "revoked":
                return self._backoff.auth()
            return self._normal_delay(gen)
        if gen.backoff_kind == "auth":
            return self._backoff.auth()
        if gen.backoff_kind == "quarantine":
            return self._backoff.quarantine(gen.retry_after_ms)
        return self._normal_delay(gen)

    def _normal_delay(self, gen: _Gen) -> float:
        if gen.established:
            self._backoff.maybe_reset(self._clock.mono())
        return self._backoff.normal()

    def _enter_failed(self, reason: str, exc: BaseException | None, *, detail: str | None = None) -> None:
        err = SeqStoreFailedError(detail or "") if reason == "seq_store" else ClientFailedError(reason, detail or "")
        if exc is not None:
            err.__cause__ = exc
        self._enter_terminal(ClientState.FAILED, reason, err)

    def _enter_terminal(self, state: ClientState, detail: str, err: BaseException) -> None:
        if self._failure is None:
            self._failure = err
        self._set_state(state, detail)
        self._session_up.set()
        self._terminal_evt.set()

    # ================================================================== transport callbacks / read router

    def _on_disconnect(self, gen: _Gen, reason: str) -> None:
        if gen.ended:
            return
        # Frames still waiting for their router turn were received before the close (a trailing bye matters).
        while gen.established and gen.inbox and not gen.ended:
            self._route_counted(gen, gen.inbox.popleft())
        if gen.ended:
            return
        gen.disconnect_reason = reason
        tr = gen.transport
        code = tr.peer_close_code if isinstance(tr, WsClientTransport) else None
        if reason == "bad_frame" or (code is not None and code in WS_DECODE_CLOSE_CODES):
            gen.decode_failure = True
        detail = reason if code is None else f"{reason}:{code}"
        self._end(gen, "transport", detail)

    def _on_frame(self, gen: _Gen, frame: bytes) -> None:
        if gen.ended:
            return
        gen.last_rx = self._clock.mono()
        if not gen.established:
            gen.hs_q.put_nowait(frame)
            return
        if gen.inbox or gen.paused or self._turn_exhausted(gen):
            gen.inbox.append(frame)
        else:
            self._route_counted(gen, frame)
        self._schedule_turn(gen)

    @staticmethod
    def _turn_exhausted(gen: _Gen) -> bool:
        return gen.turn_n >= 1 and (gen.turn_n >= ROUTER_FRAMES_PER_TURN or gen.turn_b >= ROUTER_BYTES_PER_TURN)

    def _schedule_turn(self, gen: _Gen) -> None:
        if not gen.turn_scheduled:
            gen.turn_scheduled = True
            asyncio.get_running_loop().call_soon(self._next_turn, gen)

    def _next_turn(self, gen: _Gen) -> None:
        gen.turn_scheduled = False
        gen.turn_n = 0
        gen.turn_b = 0
        # Frames already handed over by the transport also wait while the SDK paused reading (resume reschedules).
        while gen.inbox and not gen.ended and not gen.paused and not self._turn_exhausted(gen):
            self._route_counted(gen, gen.inbox.popleft())
        if gen.inbox and not gen.ended and not gen.paused:
            self._schedule_turn(gen)

    def _route_counted(self, gen: _Gen, frame: bytes) -> None:
        gen.turn_n += 1
        gen.turn_b += len(frame)
        try:
            self._route(gen, frame)
        except Exception:
            log.exception("SDK read router failed")
            self._end(gen, "internal", "router")

    def _decode_failed(self, gen: _Gen, what: str) -> None:
        gen.decode_failure = True
        self._end(gen, "protocol", what)

    def _route(self, gen: _Gen, frame: bytes) -> None:
        # Same strict inbound rules as the handshake and the server side (D18): no duplicate map key at any depth,
        # nesting <= 32, JSON data model only; a violation is a protocol error of the session (reconnect).
        try:
            env, codec = decode_envelope(frame, strict_inbound=True)
        except UnsupportedVersionError:
            self._decode_failed(gen, "unsupported frame version")
            return
        except _DECODE_ERRORS:
            self._decode_failed(gen, "undecodable frame")
            return
        t = env.t
        if t == "rpc_resp":
            self._on_rpc_resp(gen, env, codec)
        elif t == "rpc_req":
            self._on_server_rpc(gen, env)
        elif t in _QUEUED_T:
            self._enqueue_session_frame(gen, env, codec, len(frame))
        elif t == "quote":
            self._on_quote(gen, env, codec)
        elif t == MSG_ACCOUNT_STATUS:
            self._on_status(gen, env, codec)
        elif t == "bye":
            try:
                p: Any = _decode_p(env.p, codec, dict)
                bye = _conn.decode_bye(p)
            except (*_DECODE_ERRORS, HandshakeProtocolError):
                self._decode_failed(gen, "invalid bye")
                return
            self._on_bye(gen, bye)
        else:
            self.stats.unknown_frames += 1

    def _on_bye(self, gen: _Gen, bye: w.Bye) -> None:
        """``bye`` of an authenticated session (its code/reason decide the terminal transition or the backoff)."""
        if gen.ended:
            return
        gen.bye = bye
        self._end(gen, "bye", bye.reason)

    def _on_rpc_resp(self, gen: _Gen, env: Envelope, codec: str) -> None:
        rid = env.id
        pend = self._pending.get(rid) if rid is not None else None
        if pend is None or pend.gen is not gen or pend.fut.done():
            self.stats.late_responses += 1
            return
        del self._pending[rid]  # type: ignore[arg-type]
        pend.fut.set_result((env, codec))

    def _on_server_rpc(self, gen: _Gen, env: Envelope) -> None:
        if env.id is None or gen.transport is None:
            return
        now_us = self._clock.now_us()
        if env.m == "sys.ping":
            frame = encode_envelope(
                t="rpc_resp", ts_us=now_us, codec=gen.codec, id=env.id, p=w.SysPingResultDTO(server_us=now_us)
            )
            self.stats.pings_answered += 1
        else:
            frame = encode_envelope(
                t="rpc_resp",
                ts_us=now_us,
                codec=gen.codec,
                id=env.id,
                e=ErrorBody(code=E_METHOD_NOT_FOUND, msg="method not found"),
            )
        gen.transport.send(frame, Prio.HI)

    def _enqueue_session_frame(self, gen: _Gen, env: Envelope, codec: str, nbytes: int) -> None:
        t = env.t
        data: Any = None
        try:
            if t == "hb":
                data = _decode_p(env.p, codec, w.HbServer)
            else:
                if not isinstance(env.acc, str) or type(env.seq) is not int:
                    raise BadFrameError("missing acc/seq")
                if t == MSG_REPLAY_DONE:
                    data = _decode_p(env.p, codec, w.ReplayDoneP)
                elif t != MSG_RESYNC and type(env.pseq) is not int:
                    raise BadFrameError("missing pseq")
        except _DECODE_ERRORS:
            self._decode_failed(gen, f"invalid {t}")
            return
        gen.q.append(_QItem(t, nbytes, env, codec, data))
        gen.q_bytes += nbytes
        gen.q_evt.set()
        if len(gen.q) > 2 * self._q_max or gen.q_bytes > 2 * self._q_max_bytes:
            self._end(gen, "client_overflow")
            return
        self._update_pause(gen)

    def _on_quote(self, gen: _Gen, env: Envelope, codec: str) -> None:
        try:
            q = _decode_p(env.p, codec, QuoteSnapshot)
        except _DECODE_ERRORS:
            self._decode_failed(gen, "invalid quote")
            return
        if q.symbol not in self._desired:
            return
        gen.quotes[q.symbol] = q
        gen.quote_evt.set()

    def _on_status(self, gen: _Gen, env: Envelope, codec: str) -> None:
        try:
            st = _decode_p(env.p, codec, w.AccountStatusDTO)
        except _DECODE_ERRORS:
            self._decode_failed(gen, "invalid account_status")
            return
        acc = st.account_id
        cur = gen.status.get(acc)
        if cur is not None and cur.state_ver >= st.state_ver:
            return
        if st.state_ver <= gen.status_seen.get(acc, -1):
            return
        gen.status[acc] = st
        gen.status_evt.set()

    # ================================================================== backpressure

    def _update_pause(self, gen: _Gen) -> None:
        tr = gen.transport
        if gen.ended or tr is None:
            return
        if gen.paused:
            if gen.inflight > 0 or (len(gen.q) <= self._q_max // 2 and gen.q_bytes <= self._q_max_bytes // 2):
                gen.paused = False
                tr.resume_reading()
                gen.last_rx = self._clock.mono()
                if gen.inbox:
                    self._schedule_turn(gen)
        elif gen.inflight == 0 and (len(gen.q) >= self._q_max or gen.q_bytes >= self._q_max_bytes):
            gen.paused = True
            self.stats.pauses += 1
            tr.pause_reading()

    def queue_depth(self) -> tuple[int, int, bool]:
        """``(items, frame bytes, reading paused)`` of the current session's event queue (diagnostics)."""
        gen = self._gen
        if gen is None:
            return 0, 0, False
        return len(gen.q), gen.q_bytes, gen.paused

    # ================================================================== generation tasks

    async def _invoke(self, gen: _Gen, fn: Callable[..., Any] | None, *args: Any) -> bool:
        if fn is None:
            return True
        try:
            res = fn(*args)
            if inspect.isawaitable(res):
                await res
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise asyncio.CancelledError() from exc
            log.error("handler raised %s; client stops (FAILED)", type(exc).__name__)
            self._fail(gen, "handler_error", exc)
            return False

    async def _consumer(self, gen: _Gen) -> None:
        while True:
            if not gen.q:
                gen.q_evt.clear()
                await gen.q_evt.wait()
                continue
            item = gen.q.popleft()
            gen.q_bytes -= item.nbytes
            self._update_pause(gen)
            if gen.ended:
                return
            if not await self._process(gen, item):
                return

    async def _process(self, gen: _Gen, item: _QItem) -> bool:
        book = self._book
        h = self._handlers
        kind = item.kind
        if kind == "marker":
            marker: VisibilityMarker = item.data
            for macc, mseq in marker.accounts:
                if not await self._invoke(gen, h.on_resync, macc, mseq + 1, "visibility_changed"):
                    return False
            book.visibility_done(marker)
            gen.flush_now.set()
            return True
        if kind == "neg_resync":
            pairs: list[tuple[str, int]] = item.data
            for macc, mseq in pairs:
                if not await self._invoke(gen, h.on_resync, macc, mseq, "server_resync"):
                    return False
            return True
        env = item.env
        assert env is not None
        if kind == "hb":
            gaps = book.on_hb(item.data.owner_heads, item.data.account_heads)
            if gaps:
                self._end(gen, "gap", f"hb:{gaps[0]}")
                return False
            return True
        acc = env.acc
        seq = env.seq
        assert acc is not None and seq is not None
        if kind == MSG_RESYNC:
            if not book.check_resync(acc, seq):
                self._end(gen, "protocol", f"resync:{acc}")
                return False
            if not await self._invoke(gen, h.on_resync, acc, seq, "server_resync"):
                return False
            book.commit_resync(acc, seq)
            return True
        if kind == MSG_REPLAY_DONE:
            verdict = book.on_replay_done(acc, seq, item.data.owner_head)
            if verdict != "ok":
                self._end(gen, verdict, f"replay_done:{acc}")
                return False
            gen.flush_now.set()
            if book.all_live and self._state is ClientState.REPLAYING:
                self._set_state(ClientState.LIVE, None)
                gen.live_evt.set()
            return True
        pseq = env.pseq if env.pseq is not None else 0
        v = book.check_event(acc, seq, pseq, env.own)
        if v == "drop":
            return True
        if v != "deliver":
            self._end(gen, v, f"{acc}:{seq}")
            return False
        try:
            payload = _decode_p(env.p, item.codec, _EVENT_PAYLOADS[kind])
        except _DECODE_ERRORS:
            self._decode_failed(gen, f"invalid {kind} payload")
            return False
        ev = NbEvent(acc=acc, seq=seq, pseq=pseq, type=kind, ts_us=env.ts_us, payload=payload, own=env.own)  # type: ignore[arg-type]
        if not await self._invoke(gen, h.on_event, ev):
            return False
        book.commit_event(acc, seq, env.own)
        self.stats.events_delivered += 1
        return True

    def _split_topics(self, gen: _Gen) -> list[bytes]:
        topics = [gen.qch_hb_topic_b]
        for sym in list(self._desired):
            topics.append(gen.qch_prefix_b + sym.encode("utf-8") + b"|")
        return topics

    def _wake_quote_channel(self) -> None:
        gen = self._gen
        if gen is not None and not gen.ended:
            if gen.qch_sub is not None:
                gen.qch_sub.set_topics(self._split_topics(gen))
            gen.qch_wake.set()

    def _on_qch_msg(self, gen: _Gen, topic: bytes, payload: bytes) -> None:
        if gen.ended:
            return
        if topic == gen.qch_hb_topic_b:
            gen.qch_last_hb = self._clock.mono()
            return
        if not gen.qch_prefix_b or not topic.startswith(gen.qch_prefix_b):
            return
        try:
            env, codec = decode_envelope(payload, strict_inbound=True)
        except (*_DECODE_ERRORS, UnsupportedVersionError):
            return
        if env.t != "quote":
            return
        try:
            q = _decode_p(env.p, codec, QuoteSnapshot)
        except _DECODE_ERRORS:
            return
        if q.symbol not in self._desired:
            return
        q_ts = _quote_order_key(q)
        prev_ts = gen.qch_last_quote_ts.get(q.symbol)
        if prev_ts is not None and q_ts < prev_ts:
            # Drop stale live quotes so out-of-order delivery cannot regress past a newer snapshot or quote.
            return
        gen.qch_live_seq[q.symbol] = gen.qch_live_seq.get(q.symbol, 0) + 1
        gen.qch_last_quote_ts[q.symbol] = q_ts
        gen.quotes[q.symbol] = q
        gen.quote_evt.set()

    def _normalize_qch_url(self, raw_url: str) -> str:
        """Defense in depth: replace a wildcard host (``0.0.0.0``/``::``) with a family-compatible host."""
        try:
            ep = Endpoint.parse(raw_url)
            addr = ipaddress.ip_address(ep.host)
        except ValueError:
            return raw_url
        if not addr.is_unspecified:
            return raw_url
        want_v6 = isinstance(addr, ipaddress.IPv6Address)
        fallback = self._ep.host if self._ep.host and self._ep.host != "." else ""
        if fallback:
            try:
                faddr = ipaddress.ip_address(fallback)
                if faddr.is_unspecified:
                    fallback = ""
                elif faddr.is_loopback:
                    fallback = "::1" if want_v6 else "127.0.0.1"
            except ValueError:
                pass
        if not fallback:
            fallback = "::1" if want_v6 else "127.0.0.1"
        url_host = f"[{fallback}]" if ":" in fallback else fallback
        return f"{ep.scheme}://{url_host}:{ep.port}"

    async def _backfill_snapshots(
        self,
        gen: _Gen,
        sub_open_seq: Mapping[str, int] | None = None,
        symbols: Sequence[str] | None = None,
    ) -> list[str]:
        """Fetch snapshots in batches; returns still-needed symbols from any failed batch for retry."""
        syms = list(self._desired) if symbols is None else list(symbols)
        if not syms or gen.ended:
            return []
        open_seq = sub_open_seq or {}
        failed: list[str] = []
        for i in range(0, len(syms), RESUBSCRIBE_BATCH):
            batch = [
                s
                for s in syms[i : i + RESUBSCRIBE_BATCH]
                if s in self._desired and gen.qch_live_seq.get(s, 0) == open_seq.get(s, 0)
            ]
            if not batch or gen.ended:
                continue
            snap_live_seq = {s: gen.qch_live_seq.get(s, 0) for s in batch}
            try:
                res: w.GetSnapshotResultDTO = await self._call_on(
                    gen, "get_snapshot", w.GetSnapshotParams(symbols=batch, level=QuoteLevel.LEVEL_1), None, {}
                )
            except GatewayError:
                if gen.ended:
                    return []
                failed.extend(
                    s for s in batch if s in self._desired and gen.qch_live_seq.get(s, 0) == open_seq.get(s, 0)
                )
                continue
            for sym, entry in res.entries.items():
                if entry.q is None or sym not in self._desired:
                    continue
                snap_ts = _quote_order_key(entry.q)
                live_ts = gen.qch_last_quote_ts.get(sym)
                live_seq_now = gen.qch_live_seq.get(sym, 0)
                if live_ts is not None:
                    if snap_ts < live_ts:
                        continue
                    # A live quote arrived on the active SUB before or during get_snapshot: keep the live quote
                    # unless the snapshot is strictly newer.
                    if (live_seq_now != snap_live_seq.get(sym, 0) or live_seq_now > open_seq.get(sym, 0)) and (
                        snap_ts <= live_ts
                    ):
                        continue
                gen.qch_last_quote_ts[sym] = snap_ts
                gen.quotes[sym] = entry.q
                gen.quote_evt.set()
        return failed

    def _make_quote_subscriber(self, gen: _Gen) -> QuoteSubscriber:
        def cb(topic: bytes, payload: bytes) -> None:
            self._on_qch_msg(gen, topic, payload)

        if self._hooks.quote_subscriber_factory is not None:
            return self._hooks.quote_subscriber_factory(cb)
        zmq_for_qch = self._zmq_client
        if zmq_for_qch is not None and self._scheme == "zmq+tcp":
            # On zmq+tcp RPC, server_public_key pins only the ROUTER key; the split quote
            # channel pins quote_server_public_key (if configured) or accepts the key delivered
            # over the authenticated and channel-bound get_quote_channel RPC.
            zmq_for_qch = replace(zmq_for_qch, server_public_key=None)
        return registry.create_quote_subscriber(
            cb, zmq_client=zmq_for_qch, max_frame_bytes=self._max_frame_bytes
        )

    async def _split_quote_loop(self, gen: _Gen) -> None:
        await self._waiter.wait_event(gen.live_evt, None)
        if gen.ended:
            return
        qc: w.GetQuoteChannelResultDTO | None = None
        while not gen.ended and qc is None:
            try:
                qc = await self._call_on(gen, "get_quote_channel", w.GetQuoteChannelParams(), None, {})
            except GatewayError:
                if gen.ended:
                    return
                await self._waiter.sleep_until(self._clock.mono() + 0.1)
        if qc is None or gen.ended:
            return
        qch_url = self._normalize_qch_url(qc.url)
        gen.qch_prefix = qc.topic_prefix
        gen.qch_prefix_b = qc.topic_prefix.encode("utf-8")
        gen.qch_hb_topic_b = qc.hb_topic.encode("utf-8")
        hb_timeout_s = 3.0 * (qc.hb_interval_ms / 1000.0)
        step_s = min(0.05, hb_timeout_s / 3.0)
        retry_delay_s = min(0.1, hb_timeout_s / 3.0)
        pending_backfill: list[str] = []
        backfill_open_seq: dict[str, int] = {}
        backfill_retry_at: float = 0.0
        backfill_delay_s: float = retry_delay_s

        async def _open_sub(*, backfill: bool) -> bool:
            nonlocal pending_backfill, backfill_open_seq, backfill_retry_at, backfill_delay_s
            old = gen.qch_sub
            gen.qch_sub = None
            if old is not None:
                try:
                    await old.close()
                except Exception:
                    pass
            if gen.ended:
                return False
            sub = self._make_quote_subscriber(gen)
            sub_open_seq = dict(gen.qch_live_seq)
            gen.qch_sub = sub
            gen.qch_last_hb = self._clock.mono()
            sub.set_topics(self._split_topics(gen))
            assert qc is not None
            try:
                await sub.connect(qch_url, server_public_key=qc.server_curve_public_key)
            except ConfigError as exc:
                gen.qch_sub = None
                try:
                    await sub.close()
                except Exception:
                    pass
                self._fail(gen, "config", exc)
                return False
            except Exception as exc:
                log.warning("split quote channel connect failed; will retry: %s", exc)
                gen.qch_sub = None
                try:
                    await sub.close()
                except Exception:
                    pass
                return False
            pending_backfill = []
            backfill_open_seq = sub_open_seq
            backfill_delay_s = retry_delay_s
            if backfill and self._desired and not gen.ended:
                pending_backfill = await self._backfill_snapshots(gen, sub_open_seq)
                if pending_backfill:
                    backfill_retry_at = self._clock.mono() + backfill_delay_s
            return True

        connected = await _open_sub(backfill=bool(self._desired))
        while not gen.ended:
            now = self._clock.mono()
            if not connected:
                await self._waiter.sleep_until(now + retry_delay_s)
                if gen.ended:
                    return
                connected = await _open_sub(backfill=True)
                continue
            deadline = gen.qch_last_hb + hb_timeout_s
            if now >= deadline:
                connected = await _open_sub(backfill=True)
                continue
            if pending_backfill:
                pending_backfill = [
                    s
                    for s in pending_backfill
                    if s in self._desired and gen.qch_live_seq.get(s, 0) == backfill_open_seq.get(s, 0)
                ]
                if pending_backfill and now >= backfill_retry_at:
                    pending_backfill = await self._backfill_snapshots(gen, backfill_open_seq, pending_backfill)
                    if pending_backfill:
                        backfill_delay_s = min(hb_timeout_s, backfill_delay_s * 2.0)
                        backfill_retry_at = self._clock.mono() + backfill_delay_s
                    else:
                        backfill_delay_s = retry_delay_s
                    continue
            wait_target = min(deadline, now + step_s)
            if pending_backfill:
                wait_target = min(wait_target, backfill_retry_at)
            await self._waiter.wait_event(gen.qch_wake, wait_target)
            if gen.qch_wake.is_set():
                gen.qch_wake.clear()
                if gen.qch_sub is not None and not gen.ended:
                    gen.qch_sub.set_topics(self._split_topics(gen))

    async def _quote_loop(self, gen: _Gen) -> None:
        while True:
            if not gen.quotes:
                gen.quote_evt.clear()
                await gen.quote_evt.wait()
                continue
            sym = next(iter(gen.quotes))
            q = gen.quotes.pop(sym)
            if sym not in self._desired:
                continue
            if not await self._invoke(gen, self._handlers.on_quote, q):
                return

    async def _status_loop(self, gen: _Gen) -> None:
        while True:
            if not gen.status:
                gen.status_evt.clear()
                await gen.status_evt.wait()
                continue
            acc = next(iter(gen.status))
            st = gen.status.pop(acc)
            gen.status_seen[acc] = max(gen.status_seen.get(acc, -1), st.state_ver)
            if not await self._invoke(gen, self._handlers.on_account_status, st):
                return

    async def _hb_loop(self, gen: _Gen) -> None:
        interval = gen.hb_interval_s
        nxt = self._clock.mono() + interval
        while True:
            await self._waiter.sleep_until(nxt)
            tr = gen.transport
            if gen.ended or tr is None:
                return
            lsm = self._book.hb_last_seq_map()
            frame = encode_envelope(
                t="hb", ts_us=self._clock.now_us(), codec=gen.codec, p=w.HbClient(last_seq_map=lsm or None)
            )
            tr.send(frame, Prio.HI)
            self.stats.hb_sent += 1
            now = self._clock.mono()
            nxt += interval
            if nxt <= now:
                nxt = now + interval

    async def _liveness_loop(self, gen: _Gen) -> None:
        while True:
            now = self._clock.mono()
            if gen.paused:
                await self._waiter.sleep_until(now + min(gen.hb_interval_s, 0.1))
                continue
            deadline = gen.last_rx + gen.hb_timeout_s
            if now >= deadline:
                self._end(gen, "hb_timeout")
                return
            await self._waiter.sleep_until(min(deadline, now + gen.hb_interval_s))

    async def _flush_loop(self, gen: _Gen) -> None:
        while True:
            await self._waiter.wait_event(gen.flush_now, self._clock.mono() + self._flush_interval_s)
            gen.flush_now.clear()
            if not self._book.dirty:
                continue
            self._book.dirty = False
            try:
                await self._store.write(self._book.snapshot)
            except asyncio.CancelledError:
                self._book.dirty = True  # possibly not written: the teardown flush takes over
                raise
            except SeqStoreError as exc:
                self._fail(gen, "seq_store", exc)
                return

    # ================================================================== quotes: desired set + re-subscription

    def _canonical_symbols(self, symbols: Sequence[str]) -> list[str]:
        if isinstance(symbols, str):
            symbols = [symbols]
        out: list[str] = []
        for sym in symbols:
            try:
                canon = normalize_symbol(sym)[0]
            except (GatewayError, TypeError, AttributeError):
                raise GatewayError(
                    E_INVALID_PARAM, "invalid symbol", data={"field": "symbols", "outcome": "not_sent"}
                ) from None
            if canon not in out:
                out.append(canon)
        if not 1 <= len(out) <= RESUBSCRIBE_BATCH:
            raise GatewayError(E_INVALID_PARAM, "invalid symbols", data={"field": "symbols", "outcome": "not_sent"})
        return out

    async def subscribe_quotes(
        self, symbols: Sequence[str], *, level: QuoteLevel | str = QuoteLevel.LEVEL_1, timeout: float | None = None
    ) -> w.SubscribeQuotesResultDTO:
        """Subscribe and add the symbols to the desired set (re-subscribed after every reconnect). Symbols the
        Gateway rejects deterministically (``E_INVALID_PARAM``/``E_FORBIDDEN``/``E_UNSUPPORTED_QUOTE_LEVEL`` or a
        per-symbol ``failed`` entry) fall back to their last settled state: still desired when an earlier completed
        call subscribed them (the Gateway keeps existing subscriptions), otherwise removed -- never revived from
        another still-pending call. Transient errors keep them for background retries."""
        lvl = enum_param(QuoteLevel, level, "level")
        syms = self._canonical_symbols(symbols)
        tracked = lvl is QuoteLevel.LEVEL_1
        g = 0
        sent: list[bool] = []
        res: w.SubscribeQuotesResultDTO
        try:
            async with self._sub_lock:
                if tracked:
                    self._desired_gen += 1
                    g = self._desired_gen
                    for s in syms:
                        self._desired[s] = g
                    self._wake_quote_channel()
                used_gen, res = await self._call_with_gen(
                    "subscribe_quotes", w.SubscribeQuotesParams(symbols=syms, level=lvl), timeout=timeout, sent=sent
                )
                if tracked:
                    if used_gen is self._gen and not used_gen.ended:
                        used_gen.sub_confirmed.update(s for s in res.subscribed if s in self._desired)
                    else:
                        # Answered by a session that ended meanwhile: the current one re-subscribes them itself.
                        self._wake_resubscribe()
        except asyncio.CancelledError:
            if tracked and g:
                if sent:
                    self._settle(syms, g)  # possibly applied by the Gateway: background re-subscription converges
                    self._wake_resubscribe()
                else:
                    self._drop_desired(syms, g)  # never left this process: roll back to the settled state
            raise
        except GatewayError as exc:
            if tracked:
                if exc.code in DETERMINISTIC_SUB_ERRORS:
                    self._drop_desired(syms, g)
                else:
                    self._settle(syms, g)
                    self._wake_resubscribe()
            raise
        if tracked:
            if res.failed:
                self._drop_desired(list(res.failed), g)
            self._settle([s for s in syms if s not in res.failed], g)
            self._wake_quote_channel()
        return res

    def _wake_resubscribe(self) -> None:
        gen = self._gen
        if gen is not None and not gen.ended:
            gen.sub_wake.set()

    def _settle(self, syms: Sequence[str], g: int) -> None:
        """Record the completed (not rolled back) desire of generation ``g``; newer settled states win."""
        for s in syms:
            cur = self._settled.get(s)
            if cur is None or cur[0] < g:
                self._settled[s] = (g, True)

    def _drop_desired(self, syms: Sequence[str], g: int) -> None:
        """Roll back this call's (generation ``g``) entries to the last settled state of each symbol."""
        for s in syms:
            if self._desired.get(s) == g:
                st = self._settled.get(s)
                if st is not None and st[1]:
                    self._desired[s] = st[0]
                else:
                    del self._desired[s]

    async def unsubscribe_quotes(
        self, symbols: Sequence[str], *, level: QuoteLevel | str = QuoteLevel.LEVEL_1, timeout: float | None = None
    ) -> w.UnsubscribeQuotesResultDTO:
        """Remove the symbols from the desired set first (background confirmations or retries can never revive
        them), then unsubscribe under the subscription lock."""
        lvl = enum_param(QuoteLevel, level, "level")
        syms = self._canonical_symbols(symbols)
        if lvl is QuoteLevel.LEVEL_1:
            self._desired_gen += 1
            for s in syms:
                self._desired.pop(s, None)
                self._settled[s] = (self._desired_gen, False)
            gen = self._gen
            if gen is not None:
                for s in syms:
                    gen.quotes.pop(s, None)
                    gen.qch_last_quote_ts.pop(s, None)
                    gen.sub_confirmed.discard(s)
            self._wake_quote_channel()
        async with self._sub_lock:
            res: w.UnsubscribeQuotesResultDTO = await self._call(
                "unsubscribe_quotes", w.UnsubscribeQuotesParams(symbols=syms, level=lvl), timeout=timeout
            )
        return res

    async def _resubscribe_loop(self, gen: _Gen) -> None:
        retry = NbBackoff(self._rng)
        while True:
            todo = [(s, g) for s, g in self._desired.items() if s not in gen.sub_confirmed]
            if not todo:
                gen.sub_wake.clear()
                await gen.sub_wake.wait()
                continue
            failures: list[tuple[list[str], GatewayError]] = []
            for i in range(0, len(todo), RESUBSCRIBE_BATCH):
                batch = todo[i : i + RESUBSCRIBE_BATCH]
                async with self._sub_lock:
                    syms = [s for s, g in batch if self._desired.get(s) == g and s not in gen.sub_confirmed]
                    if not syms:
                        continue
                    self._wake_quote_channel()
                    _record(self.stats.resubscribe_batches, len(syms))
                    try:
                        res: w.SubscribeQuotesResultDTO = await self._call_on(
                            gen, "subscribe_quotes", w.SubscribeQuotesParams(symbols=syms), None, {}
                        )
                    except GatewayError as exc:
                        if gen.ended:
                            return
                        still = [s for s in syms if s in self._desired]
                        if still:
                            failures.append((still, exc))
                        continue
                    # Everything not reported as failed counts as done for this session (no retry spin).
                    gen.sub_confirmed.update(s for s in syms if s not in res.failed and s in self._desired)
                    groups: dict[str, dict[str, str]] = {}
                    for s, reason in res.failed.items():
                        if s in self._desired:
                            code = reason if _ERROR_CODE_RE.fullmatch(reason) else E_QMT_REJECTED
                            groups.setdefault(code, {})[s] = reason
                    for code, failed in groups.items():
                        failures.append(
                            (list(failed), GatewayError(code, "subscription failed", data={"failed": dict(failed)}))
                        )
            for failed_syms, err in failures:
                if not await self._invoke(gen, self._handlers.on_subscribe_failed, failed_syms, err):
                    return
            if failures:
                await self._waiter.sleep_until(self._clock.mono() + retry.normal())

    # ================================================================== RPC

    def _closed_error(self, outcome: str, extra: Mapping[str, Any]) -> GatewayError:
        return GatewayError(E_SESSION_CLOSED, "session closed", data={"outcome": outcome, **extra})

    def _usable_gen(self) -> _Gen | None:
        gen = self._gen
        return gen if gen is not None and gen.usable else None

    async def _call(
        self,
        method: str,
        params: msgspec.Struct,
        *,
        timeout: float | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> Any:
        _gen, res = await self._call_with_gen(method, params, timeout=timeout, extra=extra)
        return res

    async def _call_with_gen(
        self,
        method: str,
        params: msgspec.Struct,
        *,
        timeout: float | None = None,
        extra: Mapping[str, Any] | None = None,
        sent: list[bool] | None = None,
    ) -> tuple[_Gen, Any]:
        """``_call`` that also returns the session generation that carried the request; ``sent`` gets ``True``
        appended once the request entered that session's send queue."""
        spec = SDK_METHODS[method]
        ext = dict(extra or {})
        deadline = self._clock.mono() + (timeout if timeout is not None else self._timeouts[spec.kind])
        if self._in_callback():
            if self._closing or self._failure is not None:
                raise self._closed_error("not_sent", ext)
            gen = self._usable_gen()
            if gen is None:
                raise self._closed_error("not_sent", ext)
        else:
            gen = await self._wait_session(deadline, ext)
        return gen, await self._send_and_wait(gen, spec, params, deadline, ext, sent)

    async def _call_on(
        self, gen: _Gen, method: str, params: msgspec.Struct, timeout: float | None, extra: dict[str, Any]
    ) -> Any:
        """Internal channel bound to one generation (never waits for readiness)."""
        spec = SDK_METHODS[method]
        if not gen.usable:
            raise self._closed_error("not_sent", extra)
        deadline = self._clock.mono() + (timeout if timeout is not None else self._timeouts[spec.kind])
        return await self._send_and_wait(gen, spec, params, deadline, extra)

    async def _wait_session(self, deadline: float, extra: dict[str, Any]) -> _Gen:
        while True:
            if not self._started or self._closing or self._failure is not None:
                raise self._closed_error("not_sent", extra)
            gen = self._usable_gen()
            if gen is not None:
                return gen
            if not await self._waiter.wait_event(self._session_up, deadline):
                # Never sent: E_SESSION_CLOSED{not_sent} for every method (E_TIMEOUT means "sent, outcome unknown").
                raise GatewayError(
                    E_SESSION_CLOSED, "no session within the call timeout", data={"outcome": "not_sent", **extra}
                )
            if self._usable_gen() is None and not (self._closing or self._failure is not None):
                await asyncio.sleep(0)

    async def _send_and_wait(
        self,
        gen: _Gen,
        spec: SdkMethod,
        params: msgspec.Struct,
        deadline: float,
        extra: dict[str, Any],
        sent: list[bool] | None = None,
    ) -> Any:
        tr = gen.transport
        if tr is None or not gen.usable:
            raise self._closed_error("not_sent", extra)
        rid = self._next_rid
        self._next_rid += 1
        try:
            frame = encode_envelope(
                t="rpc_req", ts_us=self._clock.now_us(), codec=gen.codec, id=rid, m=spec.name, p=params
            )
        except (BadFrameError, TypeError, ValueError, msgspec.EncodeError):
            raise GatewayError(E_INVALID_PARAM, "invalid parameter", data={"outcome": "not_sent", **extra}) from None
        fut: asyncio.Future[tuple[Envelope, str]] = asyncio.get_running_loop().create_future()
        pend = _Pending(fut=fut, gen=gen, method=spec, extra=extra)
        self._pending[rid] = pend
        gen.inflight += 1
        try:
            self._update_pause(gen)
            if not tr.send(frame, Prio.HI):
                # Never entered the local send queue (closed, or HI overflow closing as slow_consumer): the request
                # provably did not leave this process.
                raise self._closed_error("not_sent", extra)
            if sent is not None:
                sent.append(True)
            if not await self._waiter.wait_future(fut, deadline):
                raise GatewayError(E_TIMEOUT, "timeout", data={"outcome": "unknown", **extra})
            env, codec = fut.result()
        finally:
            if self._pending.get(rid) is pend:
                del self._pending[rid]
            gen.inflight -= 1
            self._update_pause(gen)
        if env.e is not None:
            data = msgspec.to_builtins(env.e.data) if env.e.data is not None else None
            raise GatewayError(env.e.code, env.e.msg, data=data)
        try:
            return _decode_p(env.p, codec, spec.result)
        except _DECODE_ERRORS:
            raise GatewayError(E_BAD_FRAME, "invalid rpc result", data={"outcome": "unknown", **extra}) from None


__all__ = ["ClientHooks", "ClientStats", "GatewayClient", "TransportFactory"]
