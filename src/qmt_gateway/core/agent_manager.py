"""AgentManager: ServerHandler, PREAUTH gate, per-agent_id duplicate-probe lock, routing & readiness (§4.4, §6.3)."""

from __future__ import annotations

import asyncio
import logging
import math
import random
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import (
    ALL_RPC_METHODS,
    E_AGENT_OFFLINE,
    E_AGENT_QUARANTINED,
    E_AUTH_FAILED,
    E_BAD_FRAME,
    E_DUPLICATE_AGENT_INSTANCE,
    E_FORBIDDEN,
    E_UNAUTHENTICATED,
    E_UNSUPPORTED_VERSION,
    EV_ACK_BATCH,
    MSG_ACCOUNT_UPDATE,
    MSG_ALERT,
    MSG_AUTH_FAIL,
    MSG_BYE,
    MSG_EV_ACK,
    MSG_HB,
    MSG_ORDER_ERROR,
    MSG_ORDER_UPDATE,
    MSG_POSITION_UPDATE,
    MSG_QUOTE,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    MSG_RPC_RESP,
    MSG_TRADE,
)
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.domain.accounts import AccountRef, AccountRouter
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.errors import ERROR_CODES, GatewayError
from qmt_gateway.protocol.codec import (
    CODEC_JSON,
    decode_envelope,
    decode_payload,
    encode_envelope,
    negotiate_codec,
)
from qmt_gateway.protocol.dto import (
    AlertDTO,
    BrokerAccountDTO,
    BrokerPositionDTO,
    EvAckDTO,
    HbAgentDTO,
    HbGatewayDTO,
    QuoteBatchDTO,
    RegisterAckDTO,
    RegisterDTO,
)
from qmt_gateway.protocol.envelope import Envelope, ErrorBody
from qmt_gateway.protocol.errors import BadFrameError, UnsupportedVersionError
from qmt_gateway.protocol.handshake import (
    TCP_LIKE_TRANSPORTS,
    Authenticator,
    ChurnVerdict,
    FlapTracker,
    LinkChurnTracker,
    is_link_loss,
)
from qmt_gateway.protocol.rpc import RpcChannel
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo
from qmt_gateway.telemetry import MIXED_ORIGIN, GaugeWriter, Registry, current_origin, internal_context
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import PeerSession, Prio, ServerHandler

log = logging.getLogger("qmt_gateway.core.agent_manager")

_ENFORCEMENT_HINT = "utils!isAllowedIP"  # QMT TCP enforcement that kills non-whitelisted strategy sockets (#7)
_ALT_TRANSPORT = "npipe://"

ReliableEventHandler = Callable[["AgentLink", Envelope, str], None]
RegisteredCallback = Callable[["AgentLink"], Coroutine[Any, Any, None]]
DisconnectedCallback = Callable[[str], Coroutine[Any, Any, None]]


_RPC_OUTCOMES = (
    "ok", "negative", "partial", "error", "bad_payload", "abandoned", "timeout", "offline", "busy", "not_sent",
)  # fmt: skip


def _payload_outcome(method: str, payload: Mapping[str, Any]) -> str:
    """Whether a readable reply really means success.

    Every Agent method that can refuse, or fail for some items only, inside a normal reply must be listed here.
    """
    if method == "cancel_order":
        return "ok" if payload.get("accepted") else "negative"
    if method == "subscribe_quote" and payload.get("failed"):
        return "partial" if payload.get("subscribed") or payload.get("already") else "negative"
    return "ok"


class _AgentMetrics:
    """Southbound metrics by configured Agent; they outlive the individual connections."""

    def __init__(self, registry: Registry, agent_ids: Iterable[str]) -> None:
        agent = {"agent": frozenset(agent_ids)}
        by_method = {**agent, "method": ALL_RPC_METHODS}
        self.total = registry.counter(
            "agent_rpc_total", ("agent", "method", "origin", "outcome"), {**by_method, "outcome": _RPC_OUTCOMES}
        )
        self.latency = registry.histogram("agent_rpc_latency_us", ("agent", "method", "origin"), by_method)
        self.errors = registry.counter(
            "agent_rpc_error_total", ("agent", "origin", "code"), {**agent, "code": ERROR_CODES}
        )
        self.late = registry.counter(
            "agent_rpc_late_total",
            ("agent", "origin", "disposition"),
            {**agent, "disposition": ("delivered", "expired")},
        )
        self.link = registry.counter(
            "agent_link_total", ("agent", "event"), {**agent, "event": ("registered", "lost", "replaced")}
        )
        self.unmatched = registry.counter("agent_rpc_unmatched_total", ("agent",), agent)
        self.mixed = registry.counter(
            "agent_rpc_mixed_total", ("agent", "method", "outcome"), {**by_method, "outcome": _RPC_OUTCOMES}
        )


class _AgentRpcObserver:
    def __init__(self, metrics: _AgentMetrics, agent_id: str) -> None:
        self._m = metrics
        self._agent = agent_id

    def done(
        self, method: str, origin: str, outcome: str, latency_us: int | None, payload: Mapping[str, Any] | None
    ) -> None:
        if outcome == "ok" and payload is not None:
            outcome = _payload_outcome(method, payload)
        if origin == MIXED_ORIGIN:
            self._m.mixed.inc(self._agent, method, outcome)
            return
        self._m.total.inc(self._agent, method, origin, outcome)
        if outcome == "ok" and latency_us is not None:
            self._m.latency.observe(latency_us, self._agent, method, origin)

    def error_code(self, origin: str, code: str) -> None:
        if origin != MIXED_ORIGIN:
            self._m.errors.inc(self._agent, origin, code)

    def late(self, origin: str, delivered: bool) -> None:
        if origin != MIXED_ORIGIN:
            self._m.late.inc(self._agent, origin, "delivered" if delivered else "expired")

    def unmatched(self) -> None:
        self._m.unmatched.inc(self._agent)


@dataclass(frozen=True, slots=True)
class AccountStatusEvent:
    account_id: str
    agent_id: str
    old_state: AccountReadiness
    new_state: AccountReadiness
    ts_us: int
    reason: str = ""


@dataclass(frozen=True, slots=True)
class AgentStatus:
    agent_id: str
    provider: str
    connected: bool
    instance_id: str | None
    link_epoch: int
    instance_gen: int
    codec: str | None
    degraded: bool
    accounts: dict[str, str]
    last_hb: HbAgentDTO | None
    transport: str | None = None
    remote_ip: str | None = None
    last_hb_us: int | None = None


@dataclass(slots=True)
class _PreauthConn:
    session: PeerSession
    connected_mono: float
    pending: bool = False


@dataclass(slots=True)
class AgentLink:
    """Live authenticated Agent connection."""

    agent_id: str
    provider: str
    instance_id: str
    session_id: str
    link_epoch: int
    instance_gen: int
    codec: str
    session: PeerSession
    rpc: RpcChannel
    ingest_last: int
    active_quote_subs: set[str]
    whole_quote_active: bool
    retx_overflow: bool
    last_rx_mono: float
    last_hb_sent_mono: float
    ev_ack_counter: int = 0
    degraded: bool = False
    latest_hb: HbAgentDTO | None = None
    last_hb_us: int | None = None
    caps: list[str] = field(default_factory=list)
    missing_api: list[str] = field(default_factory=list)
    registered_mono: float = 0.0

    def p_acc(self, acct: AccountRef) -> dict[str, str]:
        return {
            "broker_account_id": acct.broker_account_id,
            "account_type": acct.account_type.value,
        }

    def ack_counter_tick(self, aseq: int, now_us: int) -> None:
        self.ev_ack_counter += 1
        if self.ev_ack_counter >= EV_ACK_BATCH:
            self.ev_ack_counter = 0
            frame = encode_envelope(
                t=MSG_EV_ACK,
                ts_us=now_us,
                codec=self.codec,
                p=EvAckDTO(aseq=aseq),
            )
            self.session.send(frame, prio=Prio.HI)


class AgentManager(ServerHandler):
    """Owns Agent connections, handshake/auth gate, duplicate-probe lock, 4-tuple routing, and readiness."""

    def __init__(
        self,
        config: GatewayConfig,
        router: AccountRouter,
        db: Database,
        repo: GatewayRepo,
        cache: AccountCache,
        quotes: QuoteHub,
        alerts: AlertSink,
        limiter: ConnectionLimiter,
        *,
        clock: Clock | None = None,
        auth_fail_delay_range: tuple[float, float] = (0.2, 0.5),
        telemetry: Registry | None = None,
    ) -> None:
        self.config = config
        self.router = router
        self.db = db
        self.repo = repo
        self.cache = cache
        self.quotes = quotes
        self.alerts = alerts
        self.limiter = limiter
        self._clock = clock or SystemClock()
        self._auth_fail_delay_range = auth_fail_delay_range

        tokens = {("agent", aid): acfg.auth_token for aid, acfg in config.agents.items()}
        self.authenticator = Authenticator(tokens)
        self.flap = FlapTracker(
            max_replacements=config.agent_listen.flap.max_replacements,
            window_s=float(config.agent_listen.flap.window_s),
            quarantine_s=float(config.agent_listen.flap.quarantine_s),
            clock=self._clock,
        )
        lc = config.agent_listen.link_churn
        self.churn = LinkChurnTracker(
            enabled=lc.enabled,
            threshold=lc.threshold,
            window_s=float(lc.window_s),
            short_lived_s=float(lc.short_lived_s),
            cooldown_s=float(lc.cooldown_s),
            clock=self._clock,
        )

        self._preauth: dict[str, _PreauthConn] = {}
        self._links: dict[str, AgentLink] = {}  # agent_id -> active AgentLink
        self._active_by_peer: dict[str, AgentLink] = {}  # peer_id -> active AgentLink
        self._register_locks: dict[str, asyncio.Lock] = {}  # per-agent_id serialization for duplicate probe

        self._readiness: dict[str, AccountReadiness] = {
            a.account_id: AccountReadiness.OFFLINE for a in router.all_accounts()
        }
        self._status_queues: set[asyncio.Queue[AccountStatusEvent]] = set()
        self._bg_tasks: set[asyncio.Task[Any]] = set()

        self._on_reliable_event: ReliableEventHandler | None = None
        self._on_registered: RegisteredCallback | None = None
        self._on_disconnected: DisconnectedCallback | None = None
        self._on_late_rpc: Callable[[AgentLink, int, str, dict[str, Any] | None, ErrorBody | None], None] | None = None
        self._on_account_ready: Callable[[AccountRef], None] | None = None
        self._on_need_recon: Callable[[str, str], None] | None = None

        self._ingest_fail_state: dict[str, tuple[int, int]] = {}  # agent_id -> (aseq, consecutive_fails)
        self.business_frames_total: int = 0
        registry = telemetry if telemetry is not None else Registry()
        self._metrics = _AgentMetrics(registry, config.agents)
        registry.add_collector(self._collect_gauges)

    def bind_handlers(
        self,
        *,
        on_reliable_event: ReliableEventHandler,
        on_registered: RegisteredCallback,
        on_disconnected: DisconnectedCallback | None = None,
        on_late_rpc: Callable[[AgentLink, int, str, dict[str, Any] | None, ErrorBody | None], None] | None = None,
        on_account_ready: Callable[[AccountRef], None] | None = None,
        on_need_recon: Callable[[str, str], None] | None = None,
    ) -> None:
        self._on_reliable_event = on_reliable_event
        self._on_registered = on_registered
        self._on_disconnected = on_disconnected
        self._on_late_rpc = on_late_rpc
        self._on_account_ready = on_account_ready
        self._on_need_recon = on_need_recon

    def _spawn(self, coro: Coroutine[Any, Any, Any], name: str) -> asyncio.Task[Any] | None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            coro.close()
            return None
        if loop.is_closed():
            coro.close()
            return None
        task: asyncio.Task[Any] = loop.create_task(coro, name=name, context=internal_context())
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    def _collect_gauges(self, out: GaugeWriter) -> None:
        now_m, now_us = self._clock.mono(), self._clock.now_us()
        for aid in self.config.agents:
            progress = self.quotes.push_progress_mono(aid)
            if progress is not None:
                out.set("quote_push_age_ms", max(0, int((now_m - progress) * 1000)), agent=aid)
            link = self.current_link(aid)
            out.set("agent_rpc_inflight", link.rpc.inflight_count if link is not None else 0, agent=aid)
            out.set("agent_host", 1 if link is not None else 0, agent=aid, field="connected")
            hb = link.latest_hb if link is not None else None
            if link is None or hb is None:
                continue
            fields = {
                "gil_lag_ms": round(hb.gil_lag_p99_ms) if math.isfinite(hb.gil_lag_p99_ms) else 0,
                "disp_queue": hb.disp_q,
                "disp_busy_ms": hb.disp_busy_ms,
                "retx_len": hb.retx_len,
            }
            if link.last_hb_us is not None:
                fields["hb_age_ms"] = max(0, (now_us - link.last_hb_us) // 1000)
            if hb.last_cb_us > 0:  # 0 = no broker callback since the Agent started
                fields["last_cb_age_s"] = max(0, (now_us - hb.last_cb_us) // 1_000_000)
            for field_name, value in fields.items():
                out.set("agent_host", value, agent=aid, field=field_name)

    # ---- Readiness & Routing ----

    def account_state(self, account_id: str) -> AccountReadiness:
        return self._readiness.get(account_id, AccountReadiness.OFFLINE)

    def set_account_state(self, account_id: str, new_state: AccountReadiness, reason: str = "") -> None:
        old = self._readiness.get(account_id, AccountReadiness.OFFLINE)
        if old is new_state:
            return
        self._readiness[account_id] = new_state
        acct = self.router.by_logical.get(account_id)
        agent_id = acct.agent_id if acct is not None else ""
        ev = AccountStatusEvent(
            account_id=account_id,
            agent_id=agent_id,
            old_state=old,
            new_state=new_state,
            ts_us=self._clock.now_us(),
            reason=reason,
        )
        for q in list(self._status_queues):
            try:
                q.put_nowait(ev)
            except asyncio.QueueFull:
                pass
        if new_state is AccountReadiness.READY and acct is not None and self._on_account_ready is not None:
            self._on_account_ready(acct)

    def is_agent_ready(self, agent_id: str) -> bool:
        link = self._links.get(agent_id)
        if link is None or link.session.closed or link.degraded:
            return False
        accts = self.router.accounts_for_agent(agent_id)
        if not accts:
            return True
        return any(self._readiness.get(a.account_id) is AccountReadiness.READY for a in accts)

    def current_link(self, agent_id: str) -> AgentLink | None:
        link = self._links.get(agent_id)
        if link is not None and link.session.closed:
            return None
        return link

    def link_for(self, acct: AccountRef) -> AgentLink:
        link = self.current_link(acct.agent_id)
        if link is None:
            raise GatewayError(E_AGENT_OFFLINE, f"agent {acct.agent_id} is offline")
        return link

    def route_inbound(self, link: AgentLink, broker_account_id: str, account_type: str | None) -> AccountRef | None:
        acct = self.router.resolve_inbound(link.agent_id, broker_account_id, account_type)
        if acct is None:
            self.alerts.emit(
                "ROUTING_UNRESOLVED",
                level="ERROR",
                msg=f"cannot resolve inbound account ({link.agent_id}, {broker_account_id}, {account_type})",
            )
        return acct

    def agent_quote_subs(self, agent_id: str) -> tuple[set[str], bool]:
        link = self.current_link(agent_id)
        if link is None:
            return set(), False
        return set(link.active_quote_subs), link.whole_quote_active

    def agent_caps(self, agent_id: str) -> frozenset[str]:
        link = self.current_link(agent_id)
        if link is None:
            return frozenset()
        return frozenset(link.caps)

    def update_agent_quote_subs(
        self,
        agent_id: str,
        *,
        added: Iterable[str] = (),
        removed: Iterable[str] = (),
        whole_active: bool | None = None,
    ) -> None:
        link = self.current_link(agent_id)
        if link is None:
            return
        for s in added:
            link.active_quote_subs.add(s)
        for s in removed:
            link.active_quote_subs.discard(s)
        if whole_active is not None:
            link.whole_quote_active = whole_active

    async def call_agent(
        self,
        agent_id: str,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float | None = None,
        origin: str | None = None,
    ) -> dict[str, Any]:
        """``origin`` overrides the origin of the current context for metrics."""
        link = self.current_link(agent_id)
        if link is None:
            self._count_offline(agent_id, method, origin)
            raise GatewayError(E_AGENT_OFFLINE, f"agent {agent_id} is offline")
        t_s = timeout_s if timeout_s is not None else self.config.agent_listen.rpc_timeouts_ms.timeout_s(method)
        return await link.rpc.call(method, params, timeout_s=t_s, origin=origin)

    def _count_offline(self, agent_id: str, method: str, origin: str | None) -> None:
        org = current_origin() if origin is None else origin
        _AgentRpcObserver(self._metrics, agent_id).done(method, org, "offline", None, None)

    async def call_account(
        self,
        acct: AccountRef,
        method: str,
        extra_params: dict[str, Any],
        *,
        timeout_s: float | None = None,
        origin: str | None = None,
    ) -> dict[str, Any]:
        try:
            link = self.link_for(acct)
        except GatewayError:
            self._count_offline(acct.agent_id, method, origin)
            raise
        params = {**link.p_acc(acct), **extra_params}
        t_s = timeout_s if timeout_s is not None else self.config.agent_listen.rpc_timeouts_ms.timeout_s(method)
        return await link.rpc.call(method, params, timeout_s=t_s, origin=origin)

    async def account_status_changes(self) -> AsyncIterator[AccountStatusEvent]:
        q: asyncio.Queue[AccountStatusEvent] = asyncio.Queue(maxsize=1024)
        self._status_queues.add(q)
        try:
            while True:
                yield await q.get()
        finally:
            self._status_queues.discard(q)

    def agents_status(self) -> list[AgentStatus]:
        out: list[AgentStatus] = []
        for aid, acfg in self.config.agents.items():
            link = self.current_link(aid)
            accts_map = {
                a.account_id: self.account_state(a.account_id).value
                for a in self.router.accounts_for_agent(aid)
            }
            out.append(
                AgentStatus(
                    agent_id=aid,
                    provider=acfg.provider,
                    connected=link is not None,
                    instance_id=link.instance_id if link is not None else None,
                    link_epoch=link.link_epoch if link is not None else 0,
                    instance_gen=link.instance_gen if link is not None else 0,
                    codec=link.codec if link is not None else None,
                    degraded=link.degraded if link is not None else False,
                    accounts=accts_map,
                    last_hb=link.latest_hb if link is not None else None,
                    transport=link.session.transport_name if link is not None else None,
                    remote_ip=link.session.remote_ip if link is not None else None,
                    last_hb_us=link.last_hb_us if link is not None else None,
                )
            )
        return out

    # ---- ServerHandler callbacks ----

    def on_connect(self, s: PeerSession) -> None:
        self._preauth[s.peer_id] = _PreauthConn(session=s, connected_mono=self._clock.mono())

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        try:
            link = self._active_by_peer.get(s.peer_id)
            if link is not None:
                self._on_active_frame(link, frame)
                return

            pre = self._preauth.get(s.peer_id)
            if pre is None:
                s.close("unknown_session")
                return
            self._on_preauth_frame(pre, frame)
        except Exception:
            log.exception("unhandled error in AgentManager.on_frame for peer %s", s.peer_id)
            self.alerts.emit(
                "FRAME_HANDLER_ERROR",
                level="ERROR",
                msg=f"unhandled on_frame error on peer {s.peer_id}",
                data={"peer_id": s.peer_id},
            )

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        self._preauth.pop(s.peer_id, None)
        link = self._active_by_peer.pop(s.peer_id, None)
        if link is None:
            return
        link.rpc.fail_all(E_AGENT_OFFLINE, f"agent disconnected: {reason}")
        if self._links.get(link.agent_id) is link:
            self._links.pop(link.agent_id, None)
            self._metrics.link.inc(link.agent_id, "lost")
            for acct in self.router.accounts_for_agent(link.agent_id):
                self.set_account_state(acct.account_id, AccountReadiness.OFFLINE, reason=reason)
            verdict = self._record_link_churn(link, reason)
            if verdict is not None and verdict.emit:
                self._emit_link_churn(link, reason, verdict)
            if verdict is not None and verdict.suppress_offline:
                log.info("agent %s offline (%s); AGENT_OFFLINE coalesced during link churn", link.agent_id, reason)
            else:
                offline_data: dict[str, Any] = {"agent_id": link.agent_id, "reason": reason}
                if verdict is not None and verdict.suppressed_offline > 0:
                    offline_data["suppressed_offline"] = verdict.suppressed_offline
                self.alerts.emit(
                    "AGENT_OFFLINE",
                    msg=f"agent {link.agent_id} offline ({reason})",
                    data=offline_data,
                )
            self._spawn(self.quotes.on_agent_disconnected(link.agent_id), name=f"quote-disc-{link.agent_id}")
            if self._on_disconnected is not None:
                self._spawn(self._on_disconnected(link.agent_id), name=f"agent-disc-{link.agent_id}")

    # ---- PREAUTH Gate & Register ----

    def _send_auth_fail_and_close(
        self,
        s: PeerSession,
        code: str,
        msg: str = "",
        data: Any = None,
        close_reason: str = "auth_failed",
    ) -> None:
        if s.closed:
            return
        frame = encode_envelope(
            t=MSG_AUTH_FAIL,
            ts_us=self._clock.now_us(),
            codec=CODEC_JSON,
            e=ErrorBody(code=code, msg=msg, data=data),
        )
        s.send(frame, prio=Prio.HI)
        # Allow writer to flush auth_fail briefly before closing (or close gracefully)
        s.close(close_reason)

    def _on_preauth_frame(self, pre: _PreauthConn, frame: bytes) -> None:
        s = pre.session
        if pre.pending:
            self._send_auth_fail_and_close(s, E_BAD_FRAME, "duplicate handshake frame")
            return
        try:
            env, codec = decode_envelope(frame)
        except UnsupportedVersionError as exc:
            self._send_auth_fail_and_close(s, E_UNSUPPORTED_VERSION, exc.msg)
            return
        except BadFrameError as exc:
            self._send_auth_fail_and_close(s, E_BAD_FRAME, exc.msg, close_reason="auth_bad_frame")
            return

        if env.t != MSG_REGISTER:
            self._send_auth_fail_and_close(s, E_UNAUTHENTICATED, f"expected register, got {env.t}")
            return

        pre.pending = True
        self._spawn(self._handle_register(pre, env, codec), name=f"reg-{s.peer_id}")

    async def _handle_register(self, pre: _PreauthConn, env: Envelope, codec: str) -> None:
        s = pre.session
        try:
            await self._handle_register_inner(pre, env, codec)
        except asyncio.CancelledError:
            self._preauth.pop(s.peer_id, None)
            if not s.closed and s.peer_id not in self._active_by_peer:
                s.close("cancelled")
            raise
        except Exception:
            log.exception("unexpected error during register for peer %s", s.peer_id)
            self._preauth.pop(s.peer_id, None)
            if not s.closed and s.peer_id not in self._active_by_peer:
                s.close("internal_error")

    async def _handle_register_inner(self, pre: _PreauthConn, env: Envelope, codec: str) -> None:
        s = pre.session
        try:
            reg = decode_payload(env.p, codec, RegisterDTO)
        except BadFrameError as exc:
            self._preauth.pop(s.peer_id, None)
            self._send_auth_fail_and_close(s, E_BAD_FRAME, exc.msg, close_reason="auth_bad_frame")
            return

        # 1. Token authentication (constant-time, bound to agent_id)
        if not self.authenticator.verify("agent", reg.agent_id, reg.auth_token):
            newly_banned = self.limiter.record_auth_failure(s.remote_ip)
            if newly_banned:
                self.alerts.emit("AUTH_FAIL_BAN", msg=f"IP {s.remote_ip} banned after repeated auth failures")
            lo, hi = self._auth_fail_delay_range
            if hi > 0:
                await asyncio.sleep(random.uniform(lo, hi))
            self._preauth.pop(s.peer_id, None)
            self._send_auth_fail_and_close(s, E_AUTH_FAILED, "invalid credentials")
            return

        # 2. Agent configured & provider matches
        ag_cfg = self.config.agents.get(reg.agent_id)
        if ag_cfg is None or ag_cfg.provider != reg.provider:
            self._preauth.pop(s.peer_id, None)
            self._send_auth_fail_and_close(s, E_FORBIDDEN, "unknown agent_id or provider mismatch")
            return

        # 3. Exact physical account set match (§4.4.3)
        reported = {(a.broker_account_id, a.account_type) for a in reg.accounts}
        expected = self.router.expected_physical_set(reg.agent_id)
        if reported != expected:
            missing = [{"broker_account_id": b, "account_type": t} for b, t in sorted(expected - reported)]
            unexpected = [{"broker_account_id": b, "account_type": t} for b, t in sorted(reported - expected)]
            self._preauth.pop(s.peer_id, None)
            self._send_auth_fail_and_close(
                s,
                E_FORBIDDEN,
                "reported account set does not match configuration",
                data={"missing": missing, "unexpected": unexpected},
            )
            return

        # Serialize concurrent registrations for the same agent_id during duplicate probe (§4.4.4)
        reg_lock = self._register_locks.setdefault(reg.agent_id, asyncio.Lock())
        async with reg_lock:
            if s.closed:
                self._preauth.pop(s.peer_id, None)
                return

            # 4. Quarantine check
            rem_ms = self.flap.quarantine_remaining_ms(reg.agent_id)
            if rem_ms > 0:
                self._preauth.pop(s.peer_id, None)
                self._send_auth_fail_and_close(
                    s,
                    E_AGENT_QUARANTINED,
                    "agent is temporarily quarantined due to flapping",
                    data={"retry_after_ms": rem_ms},
                )
                return

            # 5. Duplicate instance probe (§4.4.4)
            old = self._links.get(reg.agent_id)
            if old is not None and not old.session.closed:
                if reg.instance_id == old.instance_id:
                    self._replace_old_link(old, "superseded")
                else:
                    probe_s = self.config.agent_listen.duplicate_probe_timeout_ms / 1000.0
                    alive = False
                    try:
                        await old.rpc.call("sys.ping", {}, timeout_s=probe_s, origin="diag")
                        alive = True
                    except Exception:
                        alive = False

                    if s.closed:
                        self._preauth.pop(s.peer_id, None)
                        return

                    if alive:
                        self._preauth.pop(s.peer_id, None)
                        self.alerts.emit(
                            "AGENT_DUPLICATE",
                            level="CRITICAL",
                            msg=f"duplicate live instance for agent {reg.agent_id}",
                            data={
                                "agent_id": reg.agent_id,
                                "old": old.instance_id,
                                "new": reg.instance_id,
                                "new_ip": s.remote_ip,
                            },
                        )
                        self._send_auth_fail_and_close(
                            s,
                            E_DUPLICATE_AGENT_INSTANCE,
                            "another live instance is already active for this agent_id",
                        )
                        return
                    self._replace_old_link(old, "replaced")

            # Persist register epoch & gen
            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                link_epoch, instance_gen, last_aseq = self.repo.record_agent_register(
                    uow,
                    agent_id=reg.agent_id,
                    provider=reg.provider,
                    instance_id=reg.instance_id,
                    host=reg.host,
                    agent_version=reg.agent_version,
                    py_version=reg.py_version,
                    dispatch_mode=reg.dispatch_mode,
                    now_us=now_us,
                )

            chosen_codec = negotiate_codec(self.config.agent_listen.codec_preference, reg.codecs)
            max_fb = self.config.agent_listen.max_frame_bytes
            s.set_max_frame_bytes(max_fb)
            s.mark_authenticated()
            self._preauth.pop(s.peer_id, None)

            link_ref: list[AgentLink] = []

            def _late_cb(req_id: int, method: str, payload: dict[str, Any] | None, err: ErrorBody | None) -> None:
                if link_ref and self._on_late_rpc is not None:
                    self._on_late_rpc(link_ref[0], req_id, method, payload, err)

            rpc = RpcChannel(
                s,
                link_epoch=link_epoch,
                codec=chosen_codec,
                max_inflight=256,
                clock=self._clock,
                on_late_response=_late_cb,
                observer=_AgentRpcObserver(self._metrics, reg.agent_id),
            )
            now_m = self._clock.mono()
            session_id = f"a-{uuid.uuid4().hex[:8]}"
            link = AgentLink(
                agent_id=reg.agent_id,
                provider=reg.provider,
                instance_id=reg.instance_id,
                session_id=session_id,
                link_epoch=link_epoch,
                instance_gen=instance_gen,
                codec=chosen_codec,
                session=s,
                rpc=rpc,
                ingest_last=last_aseq,
                active_quote_subs=set(reg.active_quote_subs),
                whole_quote_active=reg.whole_quote_active,
                retx_overflow=reg.retx_overflow,
                last_rx_mono=now_m,
                last_hb_sent_mono=now_m,
                caps=list(reg.caps),
                missing_api=list(reg.missing_api),
                registered_mono=now_m,
            )
            link_ref.append(link)

            self._links[reg.agent_id] = link
            self._active_by_peer[s.peer_id] = link
            self._metrics.link.inc(reg.agent_id, "registered")
            self.quotes.on_agent_registered(reg.agent_id)

            # register_ack is always JSON (§4.2)
            ack_frame = encode_envelope(
                t=MSG_REGISTER_ACK,
                ts_us=now_us,
                codec=CODEC_JSON,
                id=env.id,
                p=RegisterAckDTO(
                    session_id=session_id,
                    link_epoch=link_epoch,
                    instance_gen=instance_gen,
                    codec=chosen_codec,
                    last_aseq=last_aseq,
                    hb_interval_ms=self.config.agent_listen.hb_interval_ms,
                    hb_timeout_ms=self.config.agent_listen.hb_timeout_ms,
                    max_frame_bytes=max_fb,
                    server_us=now_us,
                    node_id=self.config.node_id,
                ),
            )
            s.send(ack_frame, prio=Prio.HI)

            if reg.retx_overflow:
                self.alerts.emit(
                    "RETX_OVERFLOW",
                    msg=f"agent {reg.agent_id} reported retx_overflow on register",
                    data={"agent_id": reg.agent_id},
                )

            for acct in self.router.accounts_for_agent(reg.agent_id):
                self.set_account_state(acct.account_id, AccountReadiness.RECONCILING, reason="register")

            if self._on_registered is not None:
                self._spawn(self._on_registered(link), name=f"recon-reg-{reg.agent_id}")

    def _replace_old_link(self, old: AgentLink, reason: str) -> None:
        self._active_by_peer.pop(old.session.peer_id, None)
        if self._links.get(old.agent_id) is old:
            self._links.pop(old.agent_id, None)
        old.rpc.fail_all(E_AGENT_OFFLINE, reason)
        old.session.close(reason)
        self._metrics.link.inc(old.agent_id, "replaced")
        if self.flap.record_replacement(old.agent_id):
            transport = old.session.transport_name
            msg = f"agent {old.agent_id} flapping; quarantined for {self.flap.quarantine_s:g}s"
            data: dict[str, Any] = {
                "agent_id": old.agent_id,
                "transport": transport,
                "remote_ip": old.session.remote_ip,
                "reason": reason,
            }
            if transport in TCP_LIKE_TRANSPORTS:
                msg += (
                    f"（{transport} 链路 {self.flap.window_s:g}s 内被顶替 {self.flap.max_replacements} 次："
                    f"若非人为反复重跑策略，疑似 QMT TCP 执法 {_ENFORCEMENT_HINT} 掐断外连，"
                    f"请确认 Hook 启动器已运行，或改用同机 {_ALT_TRANSPORT} 通道）"
                )
                data["hint"] = _ENFORCEMENT_HINT
                data["alt_transport"] = _ALT_TRANSPORT
            self.alerts.emit("AGENT_FLAPPING", level="CRITICAL", msg=msg, data=data)

    def _record_link_churn(self, link: AgentLink, reason: str) -> ChurnVerdict | None:
        if not is_link_loss(link.session.transport_name, reason):
            return None
        lifetime_s = max(0.0, self._clock.mono() - link.registered_mono)
        return self.churn.record_loss(link.agent_id, lifetime_s=lifetime_s)

    def _emit_link_churn(self, link: AgentLink, reason: str, verdict: ChurnVerdict) -> None:
        transport = link.session.transport_name
        window_s = int(self.churn.window_s)
        short_s = int(self.churn.short_lived_s)
        self.alerts.emit(
            "AGENT_LINK_CHURN",
            level="ERROR",
            msg=(
                f"agent {link.agent_id} 的 {transport} 链路 {window_s}s 内 {verdict.drops_in_window} 次注册后短时断开"
                f"（每次存活≤{short_s}s，最近一次 {reason}），疑似 QMT TCP 执法 {_ENFORCEMENT_HINT} 掐断策略外连："
                f"请确认已用 Hook 启动器启动 QMT（xt*.exe），"
                f"或改用同机 {_ALT_TRANSPORT} 通道（不经 Winsock，不受该校验影响）"
            ),
            data={
                "agent_id": link.agent_id,
                "transport": transport,
                "remote_ip": link.session.remote_ip,
                "drops": verdict.drops_in_window,
                "window_s": window_s,
                "short_lived_s": short_s,
                "last_reason": reason,
                "last_lifetime_ms": int(max(0.0, self._clock.mono() - link.registered_mono) * 1000),
                "link_epoch": link.link_epoch,
                "suppressed_offline": verdict.suppressed_offline,
                "hint": _ENFORCEMENT_HINT,
                "alt_transport": _ALT_TRANSPORT,
            },
        )

    # ---- Active Frame Dispatch ----

    def _on_active_frame(self, link: AgentLink, frame: bytes) -> None:
        link.last_rx_mono = self._clock.mono()
        try:
            env, codec = decode_envelope(frame)
        except (BadFrameError, UnsupportedVersionError) as exc:
            log.warning("bad frame on active agent %s: %s", link.agent_id, exc)
            self.alerts.emit(
                "BAD_FRAME",
                level="WARNING",
                msg=f"bad frame on agent {link.agent_id}: {exc}",
                data={"agent_id": link.agent_id},
            )
            link.session.close("bad_frame")
            return

        self.business_frames_total += 1
        t = env.t
        try:
            if t == MSG_RPC_RESP:
                link.rpc.on_response(env, codec)
            elif t == MSG_HB:
                hb = decode_payload(env.p, codec, HbAgentDTO)
                link.latest_hb = hb
                link.last_hb_us = self._clock.now_us()
                self._handle_agent_hb(link, hb)
            elif t in (MSG_ORDER_UPDATE, MSG_TRADE, MSG_ORDER_ERROR):
                if self._on_reliable_event is not None:
                    self._dispatch_reliable_event(link, env, codec)
            elif t == MSG_ACCOUNT_UPDATE:
                acct_dto = decode_payload(env.p, codec, BrokerAccountDTO)
                acct = self.route_inbound(link, acct_dto.broker_account_id, acct_dto.account_type)
                if acct is not None:
                    self.cache.update_asset(acct, acct_dto, pushed=True)
            elif t == MSG_POSITION_UPDATE:
                pos_dto = decode_payload(env.p, codec, BrokerPositionDTO)
                acct = self.route_inbound(link, pos_dto.broker_account_id, pos_dto.account_type)
                if acct is not None:
                    self.cache.update_position(acct, pos_dto)
            elif t == MSG_QUOTE:
                qbatch = decode_payload(env.p, codec, QuoteBatchDTO)
                self.quotes.on_quote_batch(link.agent_id, qbatch)
            elif t == MSG_ALERT:
                al = decode_payload(env.p, codec, AlertDTO)
                self.alerts.emit(al.code, level=al.level, msg=al.msg, data=al.data)
            elif t == MSG_RPC_REQ and env.m == "sys.ping":
                resp = encode_envelope(
                    t=MSG_RPC_RESP,
                    ts_us=self._clock.now_us(),
                    codec=link.codec,
                    id=env.id,
                    p={"pong": True},
                )
                link.session.send(resp, prio=Prio.HI)
            elif t == MSG_BYE:
                link.session.close("peer_bye")
            elif t == MSG_REGISTER:
                # Second handshake on an active connection is forbidden (§4.4.1)
                link.session.close("duplicate_register")
        except (BadFrameError, UnsupportedVersionError) as exc:
            log.warning("bad payload on active agent %s (t=%s): %s", link.agent_id, t, exc)
            self.alerts.emit(
                "BAD_FRAME",
                level="WARNING",
                msg=f"bad payload on agent {link.agent_id} (t={t}): {exc}",
                data={"agent_id": link.agent_id, "t": t},
            )
            link.session.close("bad_frame")
        except Exception as exc:
            log.exception("error handling active frame (t=%s) from agent %s", t, link.agent_id)
            self.alerts.emit(
                "FRAME_HANDLER_ERROR",
                level="ERROR",
                msg=f"handler error on agent {link.agent_id} (t={t}): {exc}",
                data={"agent_id": link.agent_id, "t": t},
            )

    def _dispatch_reliable_event(self, link: AgentLink, env: Envelope, codec: str) -> None:
        assert self._on_reliable_event is not None
        try:
            self._on_reliable_event(link, env, codec)
            self._ingest_fail_state.pop(link.agent_id, None)
        except (BadFrameError, UnsupportedVersionError):
            # Wire-level malformed payload propagates to _on_active_frame -> close("bad_frame")
            raise
        except Exception as exc:
            # DB/SAFE_MODE/business failure (Opus P0-3): keep connection alive (SAFE_MODE cancels/queries
            # must continue per §7.1), do NOT advance ingest_last, alert CRITICAL, and request recon.
            aseq = env.aseq or 0
            prev_aseq, prev_cnt = self._ingest_fail_state.get(link.agent_id, (-1, 0))
            cnt = prev_cnt + 1 if prev_aseq == aseq else 1
            self._ingest_fail_state[link.agent_id] = (aseq, cnt)
            log.exception(
                "reliable event ingest failed on agent %s (t=%s, aseq=%s, attempt=%d)",
                link.agent_id,
                env.t,
                aseq,
                cnt,
            )
            self.alerts.emit(
                "INGEST_FAILED",
                level="CRITICAL",
                msg=f"reliable event ingest failed on {link.agent_id} (t={env.t}, aseq={aseq}): {exc}",
                data={"agent_id": link.agent_id, "t": env.t, "aseq": aseq, "attempt": cnt},
            )
            if cnt >= 3 and aseq > link.ingest_last:
                # Break poison-pill loop after 3 consecutive failures on the same aseq and force T6 recon
                link.ingest_last = aseq
                self._ingest_fail_state.pop(link.agent_id, None)
                if self._on_need_recon is not None:
                    self._on_need_recon(link.agent_id, "ingest_error_skip")
            elif self._on_need_recon is not None:
                self._on_need_recon(link.agent_id, "ingest_error")

    def _handle_agent_hb(self, link: AgentLink, hb: HbAgentDTO) -> None:
        if hb.retx_overflow and not link.retx_overflow:
            link.retx_overflow = True
            self.alerts.emit(
                "RETX_OVERFLOW",
                msg=f"agent {link.agent_id} retx_overflow reported in hb",
                data={"agent_id": link.agent_id},
            )
            # Trigger T6 full reconciliation on retx_overflow (Opus P2-5)
            if self._on_need_recon is not None:
                self._on_need_recon(link.agent_id, "retx_overflow")
        if hb.degraded != link.degraded:
            link.degraded = hb.degraded
            for acct in self.router.accounts_for_agent(link.agent_id):
                cur = self.account_state(acct.account_id)
                if hb.degraded and cur is AccountReadiness.READY:
                    self.set_account_state(acct.account_id, AccountReadiness.DEGRADED, reason="hb_degraded")
                    self.alerts.emit("AGENT_DEGRADED", msg=f"agent {link.agent_id} degraded")
                elif not hb.degraded and cur is AccountReadiness.DEGRADED:
                    self.set_account_state(acct.account_id, AccountReadiness.READY, reason="hb_recovered")
            if hb.degraded:
                self._spawn(self.quotes.on_agent_degraded(link.agent_id), name=f"quote-deg-{link.agent_id}")
            else:
                # Recovered: re-align remote quote subs / whole-market filter (degrade cleanup may have dropped them)
                self._spawn(self._resync_quotes_after_recovery(link.agent_id), name=f"quote-rec-{link.agent_id}")

    async def _resync_quotes_after_recovery(self, agent_id: str) -> None:
        try:
            await self.quotes.sync_after_ready(agent_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("quote resync after %s recovered from DEGRADED failed: %s", agent_id, exc)
            self.alerts.emit(
                "QUOTE_SYNC_FAILED",
                level="WARNING",
                msg=f"quote sync failed after {agent_id} recovered: {exc}",
                data={"agent_id": agent_id},
            )

    # ---- Periodic Ticker Maintenance (§1.3, §4.5, §4.6) ----

    def tick(self) -> None:
        now_m = self._clock.mono()
        now_us = self._clock.now_us()

        # 1. Preauth timeouts (counts toward auth_fail_ban, §3.6)
        auth_to_s = self.config.agent_listen.auth_timeout_ms / 1000.0
        for peer_id, pre in list(self._preauth.items()):
            if not pre.pending and (now_m - pre.connected_mono) >= auth_to_s:
                self._preauth.pop(peer_id, None)
                newly_banned = self.limiter.record_auth_failure(pre.session.remote_ip)
                if newly_banned:
                    self.alerts.emit("AUTH_FAIL_BAN", msg=f"IP {pre.session.remote_ip} banned on auth timeout")
                pre.session.close("auth_timeout")

        # 2. Active links: RPC timeouts, heartbeat send, heartbeat liveness check
        hb_int_s = self.config.agent_listen.hb_interval_ms / 1000.0
        hb_to_s = self.config.agent_listen.hb_timeout_ms / 1000.0
        for link in list(self._links.values()):
            link.rpc.scan_timeouts(now_m)
            if (now_m - link.last_rx_mono) >= hb_to_s:
                log.warning("agent %s heartbeat timeout", link.agent_id)
                link.session.close("hb_timeout")
                continue
            if (now_m - link.last_hb_sent_mono) >= hb_int_s:
                link.last_hb_sent_mono = now_m
                hb_frame = encode_envelope(
                    t=MSG_HB,
                    ts_us=now_us,
                    codec=link.codec,
                    p=HbGatewayDTO(ack_aseq=link.ingest_last),
                )
                link.session.send(hb_frame, prio=Prio.HI)

    async def shutdown(self) -> None:
        now_us = self._clock.now_us()
        for link in list(self._links.values()):
            bye = encode_envelope(t=MSG_BYE, ts_us=now_us, codec=link.codec)
            link.session.send(bye, prio=Prio.HI)
            link.session.close("gateway_stop")
        for pre in list(self._preauth.values()):
            pre.session.close("gateway_stop")
        if self._bg_tasks:
            for t in list(self._bg_tasks):
                t.cancel()
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)
            self._bg_tasks.clear()
