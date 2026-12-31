"""Northbound session object (design D9/D12, doc §20.8).

``PREAUTH → PREAUTH_CONSUMED → {PREAUTH_FAIL_DELAY | PREAUTH_PENDING} → ACTIVE → CLOSED``; one handshake per
connection. The hub owns every ``NbSession`` and all tasks a session runs (RPC calls, replay pump, duplicate-session
probe); ``CLOSED`` cancels them and inbound frames buffered after the close are never processed. ``terminal_kind``
is decided from the session's own fields only (never from the transport close reason).
"""

from __future__ import annotations

import asyncio
import enum
import itertools
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from qmt_gateway.clock import Clock
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.transport.spi import PeerSession, Prio, SessionSecurity

if TYPE_CHECKING:
    from qmt_gateway.northbound.limits import SessionLimits

_GEN = itertools.count(1)

# terminal_kind values (D12/D18). Only "normal" and "revoked" start the disconnect policy (D15).
TK_NORMAL = "normal"
TK_REVOKED = "revoked"
TK_REPLACED = "replaced"
TK_SUPERSEDED = "superseded"
TK_SERVER_STOP = "server_stop"
TK_TIMEOUT = "timeout"
TK_AUTH_FAIL = "auth_fail"
POLICY_TERMINAL_KINDS: frozenset[str] = frozenset({TK_NORMAL, TK_REVOKED})


class NbState(enum.Enum):
    PREAUTH = "PREAUTH"
    PREAUTH_CONSUMED = "PREAUTH_CONSUMED"
    PREAUTH_FAIL_DELAY = "PREAUTH_FAIL_DELAY"
    PREAUTH_PENDING = "PREAUTH_PENDING"
    ACTIVE = "ACTIVE"
    CLOSED = "CLOSED"


PREAUTH_STATES: frozenset[NbState] = frozenset(
    {NbState.PREAUTH, NbState.PREAUTH_CONSUMED, NbState.PREAUTH_FAIL_DELAY, NbState.PREAUTH_PENDING}
)


@dataclass(frozen=True, slots=True)
class NbListenerInfo:
    """Static facts about the listener a session arrived on."""

    url: str
    pool: str  # "local" | "remote"
    index: int = 0


@dataclass(frozen=True, slots=True)
class NbSessionStatus:
    """Read-only view for ``NorthboundHandle.sessions_status()``."""

    session_id: str
    gen: int
    state: str
    strategy_id: str | None
    client_instance_id: str | None
    accounts: tuple[str, ...]
    listener: str
    pool: str
    transport: str
    codec: str
    effective_ip: str | None
    client_cert_sha256: str | None
    accepted_mono: float
    activated_mono: float | None
    terminal_kind: str | None


class NbSession:
    """One northbound connection (loop thread only)."""

    def __init__(
        self,
        peer: PeerSession,
        *,
        listener: NbListenerInfo,
        clock: Clock,
        auth_timeout_s: float,
        limits: SessionLimits,
    ) -> None:
        self.gen: int = next(_GEN)
        self.peer = peer
        self.listener = listener
        self.clock = clock
        self.limits = limits
        self.state: NbState = NbState.PREAUTH
        self.accepted_mono: float = peer.accepted_mono or clock.mono()
        self.deadline: float = self.accepted_mono + auth_timeout_s
        self.security: SessionSecurity = peer.security()
        self.session_id: str = f"s-{secrets.token_hex(8)}"
        # handshake
        self.server_nonce: bytes = b""
        self.auth_fail_recorded: bool = False
        self.t_hello: float | None = None
        self.fail_at: float | None = None
        self.fail_frame: bytes | None = None
        self.fail_code: str | None = None
        self.counted_pending: bool = False  # entered PREAUTH_PENDING at least once (timeouts are not counted)
        # negotiated session parameters (set at activation)
        self.codec: str = CODEC_JSON
        self.strategy_id: str | None = None
        self.client_instance_id: str | None = None
        self.accounts: tuple[str, ...] = ()
        self.can_trade: bool = False
        self.observe_all: bool = False
        self.allow_download: bool = False
        self.is_worker: bool = False  # set once the proof was verified
        self.ctx: CallerContext | None = None
        self.client_max_frame_bytes: int = 33554432
        self.channel_mode: str = "multiplexed"
        self.last_seq_map: dict[str, int] = {}
        self.seq_epoch: str = ""
        self.activated: bool = False
        self.activated_mono: float | None = None
        self.detached: bool = False
        # liveness / heartbeat
        self.last_rx_mono: float = self.accepted_mono
        self.next_hb_mono: float = 0.0
        # close bookkeeping
        self.terminal_kind: str | None = None
        self.close_reason: str | None = None
        # tasks owned by the hub on behalf of this session
        self.rpc_tasks: dict[int, asyncio.Task[Any]] = {}
        self.tasks: set[asyncio.Task[Any]] = set()
        # server -> client RPC (sys.ping liveness probe); separate id space (D18)
        self._next_out_id: int = 0
        self._out_rpc: dict[int, asyncio.Future[bool]] = {}
        self._liveness: list[asyncio.Future[bool]] = []
        # extension slots filled by events/fanout/status/rpc work packages
        self.sink: Any = None
        self.quote_lock: asyncio.Lock = asyncio.Lock()
        self.quote_symbols: set[str] = set()
        self.status_sent_ver: dict[str, int] = {}
        self.extra: dict[str, Any] = {}
        # Run exactly once by mark_closed on every close path (even when no session task ever started).
        self.close_hooks: list[Callable[[NbSession], None]] = []
        # Called synchronously when the transport refuses a HI frame of an open session (hi_queue_max_bytes
        # overflow: the transport closes as slow_consumer), whatever the frame was (rpc_resp, E_BUSY, hb, ...).
        self.on_hi_overflow: Callable[[NbSession], None] | None = None
        # The one close metric counted for this session ("slow_consumer" / "event_too_large"), mutually exclusive.
        self.close_metric: str | None = None

    # ------------------------------------------------------------------ state

    @property
    def closed(self) -> bool:
        return self.state is NbState.CLOSED or self.peer.closed

    @property
    def is_active(self) -> bool:
        return self.state is NbState.ACTIVE and not self.peer.closed

    @property
    def tls_gen(self) -> int | None:
        return self.security.tls_gen

    def status(self) -> NbSessionStatus:
        sec = self.security
        return NbSessionStatus(
            session_id=self.session_id,
            gen=self.gen,
            state=self.state.value,
            strategy_id=self.strategy_id,
            client_instance_id=self.client_instance_id,
            accounts=self.accounts,
            listener=self.listener.url,
            pool=self.listener.pool,
            transport=sec.transport,
            codec=self.codec,
            effective_ip=sec.effective_ip,
            client_cert_sha256=sec.client_cert_sha256,
            accepted_mono=self.accepted_mono,
            activated_mono=self.activated_mono,
            terminal_kind=self.terminal_kind,
        )

    # ------------------------------------------------------------------ outbound

    def encode(
        self,
        t: str,
        *,
        p: Any = None,
        e: ErrorBody | None = None,
        id: int | None = None,
        m: str | None = None,
        acc: str | None = None,
        seq: int | None = None,
        pseq: int | None = None,
        own: str | None = None,
        ts_us: int | None = None,
        codec: str | None = None,
    ) -> bytes:
        return encode_envelope(
            t=t,
            ts_us=self.clock.now_us() if ts_us is None else ts_us,
            codec=self.codec if codec is None else codec,
            id=id,
            m=m,
            acc=acc,
            seq=seq,
            pseq=pseq,
            own=own,
            p=p,
            e=e,
        )

    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
        """Enqueue a frame; ``False`` once the session is CLOSED (or the transport closed/overflowed). A HI frame
        refused by a still-open transport is a ``hi_queue_max_bytes`` overflow: ``on_hi_overflow`` runs at once."""
        if self.state is NbState.CLOSED:
            return False
        was_open = not self.peer.closed
        ok = self.peer.send(frame, prio, coalesce_key)
        if not ok and was_open and prio is Prio.HI and not self._state_closed():
            hook = self.on_hi_overflow
            if hook is not None:
                hook(self)
        return ok

    def _state_closed(self) -> bool:
        """Fresh read of ``state is CLOSED`` (``peer.send`` may close the session synchronously)."""
        return self.state is NbState.CLOSED

    def send_msg(self, t: str, *, prio: Prio = Prio.HI, coalesce_key: str | None = None, **env: Any) -> bool:
        if self.state is NbState.CLOSED or self.peer.closed:
            return False
        return self.send(self.encode(t, **env), prio, coalesce_key)

    # ------------------------------------------------------------------ tasks

    def track(self, task: asyncio.Task[Any]) -> asyncio.Task[Any]:
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    def track_rpc(self, rid: int, task: asyncio.Task[Any]) -> None:
        self.rpc_tasks[rid] = task

        def _done(t: asyncio.Task[Any], rid: int = rid) -> None:
            if self.rpc_tasks.get(rid) is t:
                del self.rpc_tasks[rid]

        task.add_done_callback(_done)

    def all_tasks(self) -> list[asyncio.Task[Any]]:
        return [*self.rpc_tasks.values(), *self.tasks]

    def cancel_tasks(self) -> list[asyncio.Task[Any]]:
        """Cancel every task the hub runs for this session (except the caller's own task)."""
        try:
            current = asyncio.current_task()
        except RuntimeError:
            current = None
        out: list[asyncio.Task[Any]] = []
        for t in self.all_tasks():
            if t is not current and not t.done():
                t.cancel()
                out.append(t)
        return out

    # ------------------------------------------------------------------ liveness & server-initiated RPC

    def note_inbound(self, now: float) -> None:
        """Any inbound frame refreshes liveness and proves the session alive to a pending duplicate probe."""
        self.last_rx_mono = now
        if self._liveness:
            waiters, self._liveness = self._liveness, []
            for fut in waiters:
                if not fut.done():
                    fut.set_result(True)

    def liveness_waiter(self) -> asyncio.Future[bool]:
        fut: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        if self.state is NbState.CLOSED:
            fut.set_result(False)
        else:
            self._liveness.append(fut)
        return fut

    def forget_liveness_waiter(self, fut: asyncio.Future[bool]) -> None:
        """Drop a probe's liveness waiter that is no longer needed (cancelled if still pending)."""
        try:
            self._liveness.remove(fut)
        except ValueError:
            pass
        if not fut.done():
            fut.cancel()

    def next_out_rpc_id(self) -> int:
        self._next_out_id += 1
        return self._next_out_id

    def expect_out_rpc(self, rid: int) -> asyncio.Future[bool]:
        fut: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        self._out_rpc[rid] = fut
        return fut

    def forget_out_rpc(self, rid: int) -> None:
        """Stop expecting an answer (a late ``rpc_resp`` then counts as unmatched)."""
        fut = self._out_rpc.pop(rid, None)
        if fut is not None and not fut.done():
            fut.cancel()

    def resolve_out_rpc(self, rid: int | None) -> bool:
        """Match an inbound ``rpc_resp`` against a server-initiated request; False = unmatched."""
        if rid is None:
            return False
        fut = self._out_rpc.pop(rid, None)
        if fut is None:
            return False
        if not fut.done():
            fut.set_result(True)
        return True

    def _fail_waiters(self) -> None:
        waiters = [*self._liveness, *self._out_rpc.values()]
        self._liveness = []
        self._out_rpc = {}
        for fut in waiters:
            if not fut.done():
                fut.set_result(False)

    # ------------------------------------------------------------------ close

    def mark_closed(self, reason: str, kind: str | None = None) -> None:
        """Synchronous state close: no further inbound processing, tasks cancelled, probe waiters released."""
        if kind is not None and self.terminal_kind is None:
            self.terminal_kind = kind
        if self.close_reason is None:
            self.close_reason = reason
        self.state = NbState.CLOSED
        self.cancel_tasks()
        self._fail_waiters()
        hooks, self.close_hooks = self.close_hooks, []
        for hook in hooks:
            hook(self)

    def close(self, reason: str, *, terminal: bytes | None = None, kind: str | None = None) -> None:
        """Ordered graceful close: ``terminal`` (``auth_fail``/``bye``) is the last HI frame flushed (D4)."""
        self.mark_closed(reason, kind)
        self.peer.close(reason, terminal)


SessionCallback = Callable[[NbSession], None]
