"""Northbound StrategyHub (design D8/D9/D12/D16/D18/D20, doc §20.8).

The hub is the transport ``ServerHandler`` of every northbound listener (one adapter per listener carries the
listener facts), owns all ``NbSession`` objects and every task run on their behalf, and drives handshake, duplicate
session hand-off, heartbeats and the ordered ``tick()``:

``transports → PREAUTH_FAIL_DELAY → PREAUTH deadlines (+ probe timeouts) → heartbeats/hb_timeout → policy → status
→ limiter cleanup → housekeeping (frame cache, download map) → TLS change detection``; each step is isolated.

Hand-off (D12): the final synchronous segment reads ``now = clock.mono()`` exactly once, evaluates
:meth:`NorthboundHub.admissible` before touching the old session or the flap tracker, and then runs the infallible
:meth:`NorthboundHub.commit_handoff` with that same ``now``.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import random
from collections import deque
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.config import (
    FlapConfig,
    GatewayConfig,
    NbListenerConfig,
    NbQuoteChannelConfig,
    NorthboundConfig,
    StrategyConfig,
)
from qmt_gateway.constants import (
    E_DUPLICATE_SESSION,
    E_PAYLOAD_TOO_LARGE,
    E_SESSION_CLOSED,
    E_SESSION_QUARANTINED,
    E_SESSION_REPLACED,
    MSG_BYE,
    MSG_HB,
    MSG_RPC_REQ,
    MSG_RPC_RESP,
    NB_SCHEMES,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.service import ConfigGeneration, PublishedStrategy, StrategyRegistry, WorkerIdentities
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.northbound.events import EventDelivery, EventFrameEncoder
from qmt_gateway.northbound.fanout import AccountStatusProjector, NbQuoteFanout
from qmt_gateway.northbound.handshake import AuthReject, Handshaker, HelloOk, escape_sid
from qmt_gateway.northbound.limits import SessionLimits
from qmt_gateway.northbound.metrics import POOLS, NbMetrics, metric_key
from qmt_gateway.northbound.policy import DisconnectPolicy
from qmt_gateway.northbound.quote_channel import NbQuoteChannelManager
from qmt_gateway.northbound.rpc import NbRpcDispatcher
from qmt_gateway.northbound.session import (
    POLICY_TERMINAL_KINDS,
    PREAUTH_STATES,
    TK_AUTH_FAIL,
    TK_NORMAL,
    TK_REPLACED,
    TK_REVOKED,
    TK_SERVER_STOP,
    TK_SUPERSEDED,
    TK_TIMEOUT,
    NbListenerInfo,
    NbSession,
    NbSessionStatus,
    NbState,
)
from qmt_gateway.northbound.tlsops import NbTlsOps
from qmt_gateway.protocol.codec import decode_envelope
from qmt_gateway.protocol.errors import ProtocolError
from qmt_gateway.service import GatewayService
from qmt_gateway.telemetry import GaugeWriter
from qmt_gateway.transport import registry
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.spi import (
    PeerSession,
    ServerTransport,
    TransportOptions,
    ZmqServerSettings,
    is_canonical_loopback_literal,
)
from qmt_gateway.transport.tcp import TcpServerTransport
from qmt_gateway.transport.tls import RevokedFingerprints
from qmt_gateway.transport.ws import WsSettings

log = logging.getLogger("qmt_gateway.northbound.hub")

# Transport-initiated closes of a PREAUTH session caused by an oversized/illegal frame count as one failure (D8).
_PREAUTH_VIOLATION_REASONS = frozenset({"bad_frame", "ws_policy", "flood"})
DEFAULT_FAIL_DELAY_RANGE = (0.2, 0.5)
SYS_PING = "sys.ping"
_PLAINTEXT_SCHEMES = frozenset({"tcp", "ws"})
# D6 private/local networks of an ``exposure: lan`` listener (anything else is "public" for the lan warning).
_LAN_PRIVATE_NETS: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...] = tuple(
    ipaddress.ip_network(n)
    for n in (
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "100.64.0.0/10",
        "169.254.0.0/16",
        "127.0.0.0/8",
        "fc00::/7",
        "fe80::/10",
        "::1/128",
    )
)


def _is_lan_private_or_local(addr: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Explicit D6 allow-list (RFC 1918, 100.64/10, link-local, loopback, fc00::/7); IPv4-mapped IPv6 unwrapped.
    Deliberately not ``ipaddress.is_global``/``is_private``: documentation/benchmark ranges such as 203.0.113.0/24
    are neither private nor local here."""
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    return any(addr.version == net.version and addr in net for net in _LAN_PRIVATE_NETS)


def lan_listener_class(lc: NbListenerConfig | NbQuoteChannelConfig) -> str | None:
    """``"wildcard"`` / ``"public"`` for an ``exposure: lan`` listener that deserves the D6 warning, else None."""
    if lc.effective_exposure() != "lan":
        return None
    try:
        addr = ipaddress.ip_address(lc.endpoint().host)
    except ValueError:
        return None
    if addr.is_unspecified:
        return "wildcard"
    return None if _is_lan_private_or_local(addr) else "public"


@dataclass(slots=True)
class NbListener:
    info: NbListenerInfo
    cfg: NbListenerConfig
    limiter: ConnectionLimiter
    srv: ServerTransport

    @property
    def url(self) -> str:
        return self.info.url


class _ListenerHandler:
    """Per-listener ``ServerHandler`` adapter (lets the hub know which listener/pool a peer arrived on)."""

    __slots__ = ("hub", "info")

    def __init__(self, hub: NorthboundHub, info: NbListenerInfo) -> None:
        self.hub = hub
        self.info = info

    def on_connect(self, s: PeerSession) -> None:
        self.hub.on_connect(s, self.info)

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        self.hub.on_frame(s, frame)

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        self.hub.on_disconnect(s, reason)


class NbFlapTracker:
    """``window_s`` / ``max_replacements`` / ``quarantine_s`` per ``strategy_id``; every call takes ``now`` explicitly
    so the hand-off commit segment never reads the clock again (D12)."""

    def __init__(self, cfg: FlapConfig) -> None:
        self.max_replacements = cfg.max_replacements
        self.window_s = float(cfg.window_s)
        self.quarantine_s = float(cfg.quarantine_s)
        self._events: dict[str, deque[float]] = {}
        self._until: dict[str, float] = {}

    def remaining_ms(self, sid: str, now: float) -> int:
        until = self._until.get(sid)
        if until is None:
            return 0
        if now >= until:
            del self._until[sid]
            return 0
        return max(1, int((until - now) * 1000))

    def count(self, sid: str, now: float) -> int:
        dq = self._events.get(sid)
        if not dq:
            return 0
        return sum(1 for t in dq if t >= now - self.window_s)

    def record(self, sid: str, now: float) -> bool:
        """Record one replacement/supersede; True when this record starts a quarantine."""
        dq = self._events.setdefault(sid, deque())
        cutoff = now - self.window_s
        while dq and dq[0] < cutoff:
            dq.popleft()
        dq.append(now)
        if len(dq) >= self.max_replacements:
            dq.clear()
            self._until[sid] = now + self.quarantine_s
            return True
        return False

    def forget(self, sid: str) -> None:
        self._events.pop(sid, None)
        self._until.pop(sid, None)


def build_limiter(nb: NorthboundConfig, pool: str, clock: Clock) -> ConnectionLimiter:
    ban = nb.auth_fail_ban
    if pool == "remote":
        r = nb.limits.remote
        lim = ConnectionLimiter(
            max_total=r.max_total_connections,
            max_preauth=r.max_preauth_connections,
            max_per_ip=r.max_connections_per_source,
            ban_max_failures=ban.max_failures,
            ban_window_s=float(ban.window_s),
            ban_duration_s=float(ban.ban_s),
            clock=clock,
            max_preauth_per_listener=r.max_preauth_per_listener,
            ipv6_prefix_bucket=True,
            max_tracked_sources=ban.max_tracked_sources,
            per_source_reason="max_per_source",
        )
    else:
        loc = nb.limits.local
        lim = ConnectionLimiter(
            max_total=loc.max_total_connections,
            max_preauth=loc.max_preauth_connections,
            max_per_ip=loc.max_connections_per_source,
            ban_max_failures=ban.max_failures,
            ban_window_s=float(ban.window_s),
            ban_duration_s=float(ban.ban_s),
            clock=clock,
            max_tracked_sources=ban.max_tracked_sources,
            per_source_reason="max_per_source",
        )
    lim.admission_open = False
    return lim


def listener_options(
    nb: NorthboundConfig,
    lc: NbListenerConfig,
    *,
    strategies: Mapping[str, StrategyConfig | PublishedStrategy] | None = None,
    listener_index: int = 0,
) -> TransportOptions:
    """Per-listener ``TransportOptions`` (pool limits, unified deadline, budgets, TLS/WS/proxy/unix/ZMQ settings)."""
    pool = lc.pool()
    sess = nb.session
    ban = nb.auth_fail_ban
    tuning = lc.tuning
    lim_total, lim_preauth, lim_source = (
        (
            nb.limits.remote.max_total_connections,
            nb.limits.remote.max_preauth_connections,
            nb.limits.remote.max_connections_per_source,
        )
        if pool == "remote"
        else (
            nb.limits.local.max_total_connections,
            nb.limits.local.max_preauth_connections,
            nb.limits.local.max_connections_per_source,
        )
    )
    scheme = lc.endpoint().scheme
    kw: dict[str, Any] = {}
    if lc.npipe is not None:
        kw.update(
            npipe_backlog=lc.npipe.backlog,
            npipe_buffer_bytes=lc.npipe.buffer_bytes,
            npipe_sddl=lc.npipe.sddl,
            npipe_close_linger_s=lc.npipe.close_linger_ms / 1000.0,
        )
    if tuning is not None:
        kw.update(
            sndbuf=tuning.sndbuf,
            lo_write_watermark=tuning.lo_write_watermark,
            hi_write_watermark=tuning.hi_write_watermark,
        )
    ws: WsSettings | None = None
    if lc.ws is not None:
        ws = lc.ws.to_settings()
    elif scheme in ("ws", "wss"):
        ws = WsSettings()
    zmq_settings: ZmqServerSettings | None = None
    if scheme == "zmq+tcp":
        client_keys: tuple[tuple[str, str], ...] = ()
        if strategies:
            client_keys = tuple((k, sid) for sid, st in strategies.items() for k in st.zmq_curve_public_keys)
        if lc.zmq is not None:
            zmq_settings = lc.zmq.to_settings(
                hb_timeout_ms=nb.hb_timeout_ms,
                client_curve_keys=client_keys,
                listener_id=f"nb-zmq-{listener_index}",
                pool=pool,
            )
        else:
            zmq_settings = ZmqServerSettings(
                hb_timeout_ms=nb.hb_timeout_ms,
                client_curve_keys=client_keys,
                listener_id=f"nb-zmq-{listener_index}",
                pool=pool,
            )
    return TransportOptions(
        max_frame_bytes=nb.max_frame_bytes,
        preauth_max_frame_bytes=nb.preauth_max_frame_bytes,
        hi_queue_max_bytes=sess.hi_queue_max_bytes,
        lo_max_keys=sess.lo_max_keys,
        max_total_connections=lim_total,
        max_preauth_connections=lim_preauth,
        max_connections_per_ip=lim_source,
        auth_fail_ban_max_failures=ban.max_failures,
        auth_fail_ban_window_s=float(ban.window_s),
        auth_fail_ban_s=float(ban.ban_s),
        auth_timeout_ms=nb.auth_timeout_ms,
        inbound_frames_per_turn=sess.inbound_frames_per_turn,
        inbound_bytes_per_turn=sess.inbound_bytes_per_turn,
        close_flush_timeout_ms=sess.close_flush_timeout_ms,
        exposure=lc.effective_exposure(),
        tls=lc.tls.to_settings(float(nb.tls_reload_timeout_s)) if lc.tls is not None else None,
        ws=ws,
        proxy=lc.proxy.to_settings(float(nb.tls_reload_timeout_s)) if lc.proxy is not None else None,
        unix=lc.unix.to_settings() if lc.unix is not None else None,
        zmq=zmq_settings,
        **kw,
    )


ServerFactory = Callable[..., ServerTransport]


class _PublishedStrategies(Collection[str]):
    """Strategy ids of the configuration in force, which changes while the gateway runs."""

    def __init__(self, generation: Callable[[], ConfigGeneration]) -> None:
        self._generation = generation

    def __contains__(self, sid: object) -> bool:
        return sid in self._generation().published_strategies

    def __iter__(self) -> Iterator[str]:
        return iter(self._generation().published_strategies)

    def __len__(self) -> int:
        return len(self._generation().published_strategies)


class NorthboundHub:
    """Sessions, handshake, duplicate-session hand-off, heartbeats and ``tick()`` of the northbound layer."""

    def __init__(self, service: GatewayService, cfg: GatewayConfig, *, clock: Clock | None = None) -> None:
        nb = cfg.northbound
        if nb is None:
            raise ValueError("northbound configuration is missing")
        self.service = service
        self.cfg = cfg
        self.nb_cfg: NorthboundConfig = nb
        self.clock: Clock = clock or service.clock
        self._registry: StrategyRegistry | None = getattr(service, "strategy_registry", None)
        self._fallback_gen: ConfigGeneration | None = (
            None if self._registry is not None else ConfigGeneration.from_legacy_config(cfg)
        )
        self._workers: WorkerIdentities | None = getattr(service, "worker_identities", None)
        self.metrics = NbMetrics(service.telemetry, _PublishedStrategies(self.strategy_generation))
        initial_pub = self.strategy_generation().published_strategies
        loaded_curve_sids = frozenset(sid for sid, st in initial_pub.items() if st.zmq_curve_public_keys)
        qc = nb.quote_channel
        self.handshaker = Handshaker(
            cfg,
            server_codecs=nb.codec_preference,
            quote_channel_enabled=qc is not None,
            quote_channel_requires_curve=qc is not None and (qc.curve is not None or qc.pool() == "remote"),
            get_generation=self.strategy_generation,
            loaded_curve_sids=loaded_curve_sids,
            workers=self._workers,
        )
        self.pools: dict[str, ConnectionLimiter] = {p: build_limiter(nb, p, self.clock) for p in POOLS}
        self.revoked_fps = RevokedFingerprints()
        self.listeners: list[NbListener] = []
        self.active: dict[str, NbSession] = {}
        self.pending: dict[str, NbSession] = {}
        self.flap = NbFlapTracker(nb.flap)
        self.auth_timeout_s = nb.auth_timeout_ms / 1000.0
        self.hb_interval_s = nb.hb_interval_ms / 1000.0
        self.hb_timeout_s = nb.hb_timeout_ms / 1000.0
        self.probe_timeout_s = nb.duplicate_probe_timeout_ms / 1000.0
        self.fail_delay_range: tuple[float, float] = DEFAULT_FAIL_DELAY_RANGE
        self.rng: random.Random = random.SystemRandom()
        self.admission_open_mono: float | None = None
        # Test/extension seam: listener construction (defaults to the whitelisted registry).
        self.server_factory: ServerFactory = registry.create_server
        self._by_peer: dict[PeerSession, NbSession] = {}
        self._probe_timeouts: list[tuple[float, asyncio.Future[bool]]] = []
        # Cancelled-but-unfinished tasks of sessions that already left ``_by_peer`` (``stop()`` awaits them too).
        self._closing_tasks: set[asyncio.Task[Any]] = set()
        self._stopping = False
        # Extension points (see nb_core_interfaces.md).
        self.frame_encoder = EventFrameEncoder(nb.frame_cache_max_bytes)
        self.events = EventDelivery(self)
        self.fanout = NbQuoteFanout(self)
        self.status = AccountStatusProjector(self)
        self.policy = DisconnectPolicy(
            service,
            cfg,
            is_active=self.has_active,
            get_generation=self.strategy_generation,
        )
        self.rpc = NbRpcDispatcher(self)
        self.tls_ops = NbTlsOps(self)
        self.quote_channel: NbQuoteChannelManager | None = (
            NbQuoteChannelManager(
                qc,
                strategies=initial_pub,
                limiter=self.pools[qc.pool()],
                clock=self.clock,
                listener_urls=[lc.url for lc in nb.listeners],
            )
            if qc is not None
            else None
        )
        if self._registry is not None:
            self._registry.subscribe(self._on_generation_swap)
        if self._workers is not None:
            self._workers.subscribe_revoked(self._on_worker_revoked)
        bind_probe = getattr(service, "bind_shutdown_grace_probe", None)
        if callable(bind_probe):
            bind_probe(self.policy.active_grace_sids)

    def strategy_generation(self) -> ConfigGeneration:
        if self._registry is not None:
            return self._registry.generation
        assert self._fallback_gen is not None
        return self._fallback_gen

    def identity_of(self, s: NbSession) -> PublishedStrategy | None:
        """Current configuration of the strategy or background worker behind ``s``."""
        sid = s.strategy_id or ""
        if s.is_worker:
            return self._workers.live.get(sid) if self._workers is not None else None
        return self.strategy_generation().published_strategies.get(sid)

    def _on_worker_revoked(self, sid: str) -> None:
        """The process of a background worker ended: close what is left of its sessions, so that the next process
        neither meets a duplicate nor inherits a quarantine."""
        if self._stopping:
            return
        for s in self.sessions():
            if not s.is_worker or s.strategy_id != sid or s.state is NbState.CLOSED:
                continue
            if s.state is NbState.ACTIVE:
                self.evict(s, TK_REVOKED, self._bye(s, E_SESSION_CLOSED, "revoked"))
            else:
                s.close("revoked", kind=TK_REVOKED)
        self.flap.forget(sid)

    def _on_generation_swap(self, old: ConfigGeneration, new: ConfigGeneration) -> None:
        """Synchronously close active sessions whose ``effective_rev`` or ``credential_version`` changed (§9.5)."""
        if self._stopping:
            return
        for sid, s in list(self.active.items()):
            if s.is_worker:
                continue  # never part of a generation
            old_pub = old.published_strategies.get(sid)
            new_pub = new.published_strategies.get(sid)
            if (
                new_pub is None
                or old_pub is None
                or new_pub.effective_rev != old_pub.effective_rev
                or new_pub.credential_version != old_pub.credential_version
            ):
                self.close_sessions(strategy_id=sid, reason="revoked")

    # ================================================================== listeners & admission

    def build_listeners(self) -> list[NbListener]:
        """Create (not start) every configured listener via ``registry.create_server(..., NB_SCHEMES)``."""
        if self.listeners:
            return self.listeners
        for i, lc in enumerate(self.nb_cfg.listeners):
            # Defence in depth (independent of config validation): never construct a plaintext northbound listener
            # on a non-loopback address, whatever path built the configuration.
            ep = lc.endpoint()
            if ep.scheme in _PLAINTEXT_SCHEMES and not is_canonical_loopback_literal(ep.host):
                raise ConfigError(
                    f"northbound.listeners[{i}].url: plaintext {ep.scheme}:// listeners must bind 127.0.0.0/8 or ::1"
                )
        pub_strategies = self.strategy_generation().published_strategies
        for i, lc in enumerate(self.nb_cfg.listeners):
            pool = lc.pool()
            info = NbListenerInfo(url=lc.url, pool=pool, index=i)
            limiter = self.pools[pool]
            srv = self.server_factory(
                lc.url,
                listener_options(self.nb_cfg, lc, strategies=pub_strategies, listener_index=i),
                _ListenerHandler(self, info),
                limiter=limiter,
                clock=self.clock,
                allowed_schemes=NB_SCHEMES,
            )
            srv.alert_fn = self._transport_alert
            if isinstance(srv, TcpServerTransport):
                srv.is_revoked = self.is_revoked
            self.listeners.append(NbListener(info=info, cfg=lc, limiter=limiter, srv=srv))
        return self.listeners

    def warn_lan_exposure(self) -> None:
        """Startup WARNING (D6) for every ``exposure: lan`` listener/publisher bound to a wildcard or to an address
        outside the private/local networks; the same classification drives the ``nb_lan_wildcard_listener`` and
        ``nb_lan_public_listener`` gauges."""
        targets: list[tuple[str, NbListenerConfig | NbQuoteChannelConfig]] = [
            (lst.url, lst.cfg) for lst in self.listeners
        ]
        if self.quote_channel is not None:
            targets.append((self.quote_channel.cfg.url, self.quote_channel.cfg))
        for url, cfg in targets:
            cls = lan_listener_class(cfg)
            if cls == "wildcard":
                log.warning(
                    "northbound endpoint %s (exposure: lan) binds a wildcard address: it may also be reachable on "
                    "public interfaces",
                    url,
                )
            elif cls == "public":
                log.warning(
                    "northbound endpoint %s (exposure: lan) binds an address outside the private/local networks",
                    url,
                )

    def set_admission(self, open_: bool) -> None:
        for lim in self.pools.values():
            lim.admission_open = open_

    def open_admission(self, now: float) -> None:
        if self._stopping:
            return
        self.admission_open_mono = now
        self.set_admission(True)

    @property
    def bound_addresses(self) -> list[str]:
        return [lst.srv.bound_address for lst in self.listeners]

    @property
    def stopping(self) -> bool:
        return self._stopping

    def is_revoked(self, fingerprint: str) -> bool:
        return fingerprint in self.revoked_fps

    def has_active(self, sid: str) -> bool:
        return sid in self.active

    def _transport_alert(self, code: str, level: str, msg: str, data: dict[str, Any]) -> None:
        self.alert(code, level, msg, data)

    def alert(self, code: str, level: str, msg: str, data: dict[str, Any] | None = None) -> None:
        try:
            self.service.emit_alert(code, level=level, msg=msg, data=data)
        except Exception:
            log.exception("northbound alert emission failed")

    # ================================================================== ServerHandler

    def on_connect(self, peer: PeerSession, listener: NbListenerInfo | None = None) -> None:
        info = listener or NbListenerInfo(url="", pool="local")
        if self._stopping:
            peer.close("server_stop")
            return
        s = NbSession(
            peer,
            listener=info,
            clock=self.clock,
            auth_timeout_s=self.auth_timeout_s,
            limits=SessionLimits(self.nb_cfg.session, self.clock),
        )
        self._by_peer[peer] = s
        s.on_hi_overflow = self._on_hi_overflow
        s.send(self.handshaker.challenge(s))

    def on_frame(self, peer: PeerSession, frame: bytes) -> None:
        s = self._by_peer.get(peer)
        if s is None or s.state is NbState.CLOSED:
            return  # closed sessions never process buffered inbound frames
        now = self.clock.mono()
        try:
            if s.state is NbState.ACTIVE:
                self._on_active_frame(s, frame, now)
            elif s.state is NbState.PREAUTH:
                self._on_preauth_frame(s, frame, now)
            else:
                # Any frame before ACTIVE after the hello was consumed: close, no reply, no second count.
                s.close("bad_frame", kind=TK_AUTH_FAIL if s.state is NbState.PREAUTH_FAIL_DELAY else TK_NORMAL)
        except Exception:
            log.exception("northbound frame handling failed")
            self.close_bad_frame(s)

    def on_disconnect(self, peer: PeerSession, reason: str) -> None:
        s = self._by_peer.pop(peer, None)
        if s is None:
            return
        now = self.clock.mono()
        if not s.activated:
            if s.state is NbState.PREAUTH and reason in _PREAUTH_VIOLATION_REASONS:
                self._record_failure(s, "bad_frame")
            s.mark_closed(reason)
            self._retain_tasks(s)
            return
        if reason == "slow_consumer" and s.close_metric is None:
            s.close_metric = "slow_consumer"  # HI overflow noticed only here: still counted, exactly once
            self.metrics.inc("nb_slow_consumer_total")
        if s.terminal_kind is None:
            s.terminal_kind = TK_NORMAL
        sid = s.strategy_id
        assert sid is not None
        if self.active.get(sid) is s or not s.detached:
            self.detach(s, s.terminal_kind)
        s.mark_closed(reason)
        self._retain_tasks(s)
        if s.is_worker:
            return  # no orders, so neither takeover nor disconnect policy
        if self.active.get(sid) is None:
            on_closed = getattr(self.service, "on_strategy_session_closed", None)
            if callable(on_closed):
                try:
                    on_closed(sid, s.session_id, stopping=self._stopping)
                except Exception:
                    log.exception("takeover session-closed hook failed")
        if self._stopping or s.terminal_kind not in POLICY_TERMINAL_KINDS or self.active.get(sid) is not None:
            return
        try:
            self.policy.on_session_closed(s, now)
        except Exception:
            log.exception("disconnect policy hook failed")

    def _retain_tasks(self, s: NbSession) -> None:
        """Keep the still-unwinding (already cancelled) tasks of a session leaving ``_by_peer`` until they finish."""
        for t in s.all_tasks():
            if not t.done():
                self._closing_tasks.add(t)
                t.add_done_callback(self._closing_tasks.discard)

    # ================================================================== handshake (D9)

    def _on_preauth_frame(self, s: NbSession, frame: bytes, now: float) -> None:
        s.state = NbState.PREAUTH_CONSUMED  # single use: the server nonce is spent from here on
        s.t_hello = now
        hs = self.handshaker
        parsed = hs.parse(frame)
        if isinstance(parsed, AuthReject):
            self._auth_failure(s, parsed, now)
            return
        verified = hs.verify(s, parsed)
        if isinstance(verified, AuthReject):
            self._auth_failure(s, verified, now, sid=parsed.strategy_id)
            return
        strat, t_c = verified
        s.strategy_id = strat.strategy_id
        s.is_worker = strat.is_worker
        s.client_instance_id = parsed.client_instance_id
        ok = hs.authorize(parsed, strat, t_c)
        if isinstance(ok, AuthReject):
            self._reject_now(s, ok)
            return
        sid = strat.strategy_id
        retry_ms = self.flap.remaining_ms(sid, now)
        if retry_ms > 0:
            self._reject_now(s, AuthReject(E_SESSION_QUARANTINED, "quarantined", False, {"retry_after_ms": retry_ms}))
            return
        if self._probe_in_progress(sid):
            self._reject_now(s, AuthReject(E_DUPLICATE_SESSION, "probe_in_progress", False))
            return
        self._on_authenticated(s, ok)

    def _record_failure(self, s: NbSession, reason: str) -> None:
        """Synchronous, at most once per connection: ban accounting of the ticket's counted key + metric."""
        if s.auth_fail_recorded:
            return
        s.auth_fail_recorded = True
        self.metrics.inc("nb_auth_fail_total", reason=reason)
        s.peer.record_auth_failure(f"nb_{reason}")

    def _auth_failure(self, s: NbSession, rej: AuthReject, now: float, *, sid: str | None = None) -> None:
        """Failure path: count first (before any delay), then answer at ``fail_at`` (capped by the deadline)."""
        self._record_failure(s, rej.reason)
        if log.isEnabledFor(logging.DEBUG):
            log.debug("northbound auth failure reason=%s strategy=%s", rej.reason, escape_sid(sid or ""))
        lo, hi = self.fail_delay_range
        s.fail_code = rej.code
        s.fail_frame = self.handshaker.auth_fail(s, rej.code, rej.data)
        s.fail_at = min(now + self.rng.uniform(lo, hi), s.deadline)
        s.state = NbState.PREAUTH_FAIL_DELAY

    def _reject_now(self, s: NbSession, rej: AuthReject) -> None:
        """Authorization/session error after a valid proof: immediate ``auth_fail``, never counted."""
        s.close("auth_fail", terminal=self.handshaker.auth_fail(s, rej.code, rej.data), kind=TK_AUTH_FAIL)

    def admissible(self, s: NbSession, now: float) -> str | None:
        """D12 candidate check (``None`` = admissible); evaluated before any mutation of the old session."""
        if s.closed:
            return "closed"
        if self._stopping:
            return "stopping"
        if now >= s.deadline:
            return "timeout"
        sec = s.security
        holder = sec.tls_holder
        if sec.tls_gen is not None and holder is not None and sec.tls_gen < holder.min_admissible_tls_gen:
            return "revoked"
        fp = sec.client_cert_sha256
        if fp is not None and fp in self.revoked_fps:
            return "revoked"
        return None

    def _reject_candidate(self, s: NbSession, why: str, *, count_timeout: bool) -> None:
        """Close only the candidate; the old session (if any) is untouched and no flap is recorded."""
        if why == "closed":
            return
        if why == "timeout":
            if count_timeout and not s.counted_pending:
                self._record_failure(s, "timeout")
            s.close("auth_timeout", kind=TK_TIMEOUT)
        elif why == "revoked":
            s.close("revoked", terminal=self._bye(s, E_SESSION_CLOSED, "revoked"), kind=TK_REVOKED)
        else:
            s.close("server_stop", terminal=self._bye(s, E_SESSION_CLOSED, "server_stop"), kind=TK_SERVER_STOP)

    def _on_authenticated(self, s: NbSession, ok: HelloOk) -> None:
        sid = ok.strategy.strategy_id
        now = self.clock.mono()  # commit point: the only clock read of this synchronous segment
        old = self.active.get(sid)
        why = self.admissible(s, now)
        if why is not None:
            self._reject_candidate(s, why, count_timeout=old is None)
            return
        if old is None:
            self.commit_handoff(s, ok, None, now)
        elif old.client_instance_id == ok.hello.client_instance_id:
            self.commit_handoff(s, ok, old, now, TK_SUPERSEDED, self._bye(old, E_SESSION_CLOSED, "superseded"))
        elif ok.strategy.cfg.duplicate_session == "replace":
            self.commit_handoff(s, ok, old, now, TK_REPLACED, self._bye(old, E_SESSION_REPLACED, "replaced"))
        else:
            s.state = NbState.PREAUTH_PENDING
            s.counted_pending = True
            self.pending[sid] = s
            # Cleared on every close path, even if the candidate closes before the probe task ever runs.
            s.close_hooks.append(self._clear_pending)
            task = asyncio.get_running_loop().create_task(
                self._probe_then_commit(s, ok, old), name=f"nb-probe-{s.session_id}"
            )
            s.track(task)

    def _clear_pending(self, s: NbSession) -> None:
        """Drop the probe marker of ``s`` (identity-fenced, idempotent)."""
        sid = s.strategy_id
        if sid is not None and self.pending.get(sid) is s:
            del self.pending[sid]

    def _probe_in_progress(self, sid: str) -> bool:
        cur = self.pending.get(sid)
        if cur is None:
            return False
        if cur.closed:  # stale marker of a candidate that is already gone
            self._clear_pending(cur)
            return False
        return True

    async def _probe_then_commit(self, s: NbSession, ok: HelloOk, old: NbSession) -> None:
        sid = ok.strategy.strategy_id
        try:
            alive = await self.probe_liveness(old)
        except Exception:
            log.exception("duplicate-session liveness probe failed; keeping the existing session")
            alive = True
        finally:
            self._clear_pending(s)
        if s.closed:
            return  # not accepted, no failure, no flap
        now = self.clock.mono()  # new commit point after the await
        why = self.admissible(s, now)
        if why is not None:
            self._reject_candidate(s, why, count_timeout=False)
            return
        if not self.handshaker.is_hello_current(ok):
            # Config or credential rotated during probe await: close candidate without counting failure (§9.5).
            self._reject_candidate(s, "revoked", count_timeout=False)
            return
        cur = self.active.get(sid)
        if cur is old and alive:
            self._reject_now(s, AuthReject(E_DUPLICATE_SESSION, "alive", False))
            self.alert(
                "STRATEGY_DUPLICATE",
                "CRITICAL",
                "duplicate strategy session rejected (existing session is alive)",
                {"strategy_id": sid},
            )
        elif cur is old:
            self.commit_handoff(s, ok, old, now, TK_REPLACED, self._bye(old, E_SESSION_REPLACED, "replaced"))
        elif cur is None:
            self.commit_handoff(s, ok, None, now)  # old ended naturally during the probe: no flap
        else:
            self._reject_now(s, AuthReject(E_DUPLICATE_SESSION, "superseded_by_other", False))

    async def probe_liveness(self, old: NbSession) -> bool:
        """Alive = an answer to a server ``sys.ping`` or any inbound frame within ``duplicate_probe_timeout_ms``
        (the timeout is resolved by ``tick()``, so FakeClock drives it). Overridable seam for tests."""
        if old.closed:
            return False
        loop = asyncio.get_running_loop()
        seen = old.liveness_waiter()
        rid = old.next_out_rpc_id()
        answered = old.expect_out_rpc(rid)
        old.send_msg(MSG_RPC_REQ, id=rid, m=SYS_PING, p=w.SysPingParams())
        timeout: asyncio.Future[bool] = loop.create_future()
        entry = (self.clock.mono() + self.probe_timeout_s, timeout)
        self._probe_timeouts.append(entry)
        try:
            await asyncio.wait({seen, answered, timeout}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            if entry in self._probe_timeouts:
                self._probe_timeouts.remove(entry)
            if not timeout.done():
                timeout.cancel()
            alive = any(f.done() and not f.cancelled() and f.result() is True for f in (seen, answered))
            old.forget_out_rpc(rid)
            old.forget_liveness_waiter(seen)
        return alive

    def commit_handoff(
        self,
        new: NbSession,
        ok: HelloOk,
        old: NbSession | None,
        now: float,
        kind: str | None = None,
        terminal: bytes | None = None,
    ) -> None:
        """Infallible commit with the commit-point ``now``: verify config currency -> settle expired grace decision ->
        evict old + record flap -> activate new. No clock read and no deadline re-check in here."""
        if not self.handshaker.is_hello_current(ok):
            self._reject_candidate(new, "revoked", count_timeout=False)
            return
        sid = ok.strategy.strategy_id
        if not new.is_worker:
            try:
                self.policy.settle_expired(sid, now)
            except Exception:
                log.exception("disconnect policy settle failed")
        if old is not None:
            self.evict(old, kind or TK_REPLACED, terminal)
            if self.flap.record(sid, now):
                self.alert(
                    "STRATEGY_FLAPPING",
                    "ERROR",
                    "strategy sessions replaced repeatedly; quarantined",
                    {"strategy_id": sid, "quarantine_s": int(self.flap.quarantine_s)},
                )
        self.activate(new, ok, now)

    def activate(self, s: NbSession, ok: HelloOk, now: float) -> None:
        strat = ok.strategy
        sid = strat.strategy_id
        cfg = strat.cfg
        nb = self.nb_cfg
        s.strategy_id = sid
        s.client_instance_id = ok.hello.client_instance_id
        s.accounts = ok.accounts
        s.can_trade = cfg.can_trade
        s.observe_all = cfg.observe_all
        s.allow_download = cfg.allow_download
        s.client_max_frame_bytes = ok.client_max_frame_bytes
        s.channel_mode = ok.channel_mode
        s.last_seq_map = dict(ok.last_seq_map)
        s.seq_epoch = ok.seq_epoch
        s.ctx = CallerContext(
            caller_id=f"strategy:{sid}:{s.session_id}",
            caller_kind="strategy",
            allowed_accounts=frozenset(ok.accounts),
            allowed_owners=frozenset({sid}),
            can_trade=cfg.can_trade,
            observe_all=cfg.observe_all,
        )
        s.peer.mark_authenticated()
        s.peer.set_max_frame_bytes(nb.max_frame_bytes)
        ack = self.handshaker.hello_ack(
            s,
            ok,
            seq_epoch=self.service.seq_epoch,
            hb_interval_ms=nb.hb_interval_ms,
            hb_timeout_ms=nb.hb_timeout_ms,
            max_frame_bytes=nb.max_frame_bytes,
        )
        s.state = NbState.ACTIVE
        s.activated = True
        s.activated_mono = now
        s.last_rx_mono = now
        s.next_hb_mono = now + self.hb_interval_s
        self.active[sid] = s
        if s.channel_mode == "split" and self.quote_channel is not None:
            self.quote_channel.register_session(s, now)
        s.send(ack)
        s.codec = ok.codec  # every later frame uses the negotiated codec
        if log.isEnabledFor(logging.DEBUG):
            log.debug("northbound session active strategy=%s sdk=%s", escape_sid(sid), escape_sid(ok.hello.sdk or ""))
        for hook in (self.events.attach_all, self.status.on_session_active):
            try:
                hook(s)
            except Exception:
                log.exception("session activation hook failed")
        if s.is_worker:
            return
        try:
            self.policy.on_session_active(sid, now)
        except Exception:
            log.exception("disconnect policy activation hook failed")
        on_active = getattr(self.service, "on_strategy_session_active", None)
        if callable(on_active):
            try:
                on_active(sid, s.session_id)
            except Exception:
                log.exception("takeover session-active hook failed")

    # ================================================================== detach / evict / close

    def _bye(self, s: NbSession, code: str, reason: str, data: w.ByeEventTooLargeData | None = None) -> bytes:
        if (code, reason) not in w.BYE_COMBINATIONS:
            raise ValueError(f"invalid bye combination {code}/{reason}")
        return s.encode(MSG_BYE, p=w.Bye(code=code, reason=reason, data=data))  # type: ignore[arg-type]

    def detach(self, s: NbSession, kind: str = TK_NORMAL, reason: str | None = None) -> None:
        """Synchronous, idempotent state removal (transport stays open): active table, event subscription, quote
        owner, status, in-flight RPC and replay tasks."""
        if s.terminal_kind is None:
            s.terminal_kind = kind
        sid = s.strategy_id
        if sid is not None and self.active.get(sid) is s:
            del self.active[sid]
        s.mark_closed(reason or s.close_reason or kind)
        if not s.activated or s.detached:
            return
        s.detached = True
        for hook in (self.events.detach, self.fanout.on_session_closed, self.status.on_session_closed):
            try:
                hook(s)
            except Exception:
                log.exception("session detach hook failed")

    def evict(self, s: NbSession, kind: str, terminal: bytes | None = None) -> None:
        """Detach, then one final ordered graceful close with ``terminal`` (``bye``) as the last HI frame."""
        self.detach(s, kind, kind)
        s.close(kind, terminal=terminal, kind=kind)

    def _close_active(self, s: NbSession, reason: str, *, terminal: bytes | None = None) -> None:
        if s.activated:
            self.detach(s, TK_NORMAL, reason)
        s.close(reason, terminal=terminal, kind=TK_NORMAL)

    def close_bad_frame(self, s: NbSession) -> None:
        if s.state is NbState.CLOSED:
            return
        self._close_active(s, "bad_frame")

    def close_internal(self, s: NbSession) -> None:
        if s.state is NbState.CLOSED:
            return
        self._close_active(s, "internal_error")

    def close_flood(self, s: NbSession, kind: str) -> None:
        if s.state is NbState.CLOSED:
            return
        self.metrics.inc("nb_flood_close_total", kind=kind)
        self._close_active(s, "flood")

    def _on_hi_overflow(self, s: NbSession) -> None:
        """Any HI frame overflowing ``hi_queue_max_bytes`` (events, ``rpc_resp``, ``E_BUSY``, ``hb``,
        ``account_status``, markers): same slow-consumer close as for events, detached synchronously."""
        if s.activated:
            self.close_slow_consumer(s)

    def close_slow_consumer(self, s: NbSession) -> None:
        if s.state is NbState.CLOSED:
            return
        if s.close_metric is None:
            s.close_metric = "slow_consumer"
            self.metrics.inc("nb_slow_consumer_total")
        self._close_active(s, "slow_consumer")

    def close_event_too_large(self, s: NbSession, acc: str, seq: int) -> None:
        if s.state is NbState.CLOSED:
            return
        if s.close_metric is None:
            s.close_metric = "event_too_large"
            self.metrics.inc("nb_event_too_large_total")
        bye = self._bye(s, E_PAYLOAD_TOO_LARGE, "event_too_large", w.ByeEventTooLargeData(acc=acc, seq=seq))
        self._close_active(s, "event_too_large", terminal=bye)

    # ================================================================== ACTIVE inbound

    def _on_active_frame(self, s: NbSession, frame: bytes, now: float) -> None:
        s.note_inbound(now)
        try:
            env, codec = decode_envelope(frame, strict_inbound=True)
        except ProtocolError:
            self.close_bad_frame(s)
            return
        t = env.t
        if t == MSG_RPC_REQ:
            self.rpc.on_request(s, env, codec)
            return
        if t == MSG_RPC_RESP:
            if s.resolve_out_rpc(env.id):
                return
            self.metrics.inc("nb_unmatched_rpc_resp_total")
        elif t == MSG_HB:
            self.events.on_client_hb(s, env.p, codec)
        else:
            self.metrics.inc("nb_unknown_msg_total")
        if not s.limits.take_misc():
            self.close_flood(s, "misc_frames")

    # ================================================================== tick (D20 order)

    def tick(self, now: float | None = None) -> None:
        if now is None:
            now = self.clock.mono()
        for name, step in (
            ("transports", self._tick_transports),
            ("sessions", self._tick_sessions),
            ("heartbeats", self._tick_heartbeats),
            ("policy", self.policy.tick),
            ("status", self.status.tick),
            ("limiters", self._tick_limiters),
            ("housekeeping", self._tick_housekeeping),
            ("tls", self._tick_tls),
        ):
            try:
                step(now)
            except Exception:
                log.error("northbound tick step %s failed", name, exc_info=True)

    def _tick_transports(self, now: float) -> None:
        for lst in self.listeners:
            try:
                lst.srv.tick(now)
            except Exception:
                log.error("listener tick failed for %s", lst.url, exc_info=True)
        if self.quote_channel is not None:
            try:
                self.quote_channel.tick(now)
            except Exception:
                log.error("quote channel tick failed", exc_info=True)

    def _tick_sessions(self, now: float) -> None:
        for s in list(self._by_peer.values()):
            st = s.state
            if st is NbState.PREAUTH_FAIL_DELAY:
                if s.fail_at is not None and now >= s.fail_at:
                    s.close("auth_fail", terminal=s.fail_frame, kind=TK_AUTH_FAIL)
                continue
            if st in PREAUTH_STATES and now >= s.deadline:
                if st is not NbState.PREAUTH_PENDING and not s.counted_pending:
                    self._record_failure(s, "timeout")
                s.close("auth_timeout", kind=TK_TIMEOUT)
        for entry in list(self._probe_timeouts):
            deadline, fut = entry
            if now >= deadline and not fut.done():
                fut.set_result(False)

    def _tick_heartbeats(self, now: float) -> None:
        for s in list(self.active.values()):
            if s.closed:
                continue
            if now - s.last_rx_mono >= self.hb_timeout_s:
                self._close_active(s, "hb_timeout")
                continue
            if now >= s.next_hb_mono:
                s.send_msg(MSG_HB, p=self.events.hb_payload(s))
                s.next_hb_mono += self.hb_interval_s
                if s.next_hb_mono <= now:
                    s.next_hb_mono = now + self.hb_interval_s

    def _tick_limiters(self, now: float) -> None:
        for lim in self.pools.values():
            lim.tick(now)

    def _tick_housekeeping(self, now: float) -> None:
        self.frame_encoder.housekeeping(now)
        self.rpc.tick(now)  # light/heavy permit waits past their deadline -> E_BUSY{agent_busy}

    def _tick_tls(self, now: float) -> None:
        """TLS material change detection every ``tls_reload_check_s`` (0 = off) → reload of all holders."""
        self.tls_ops.tick(now)

    # ================================================================== shutdown

    def begin_shutdown(self) -> None:
        """Synchronous, idempotent stop fence: admission closed, grace timers disarmed, new RPCs -> E_BUSY."""
        if self._stopping:
            return
        self._stopping = True
        self.set_admission(False)
        try:
            self.policy.begin_shutdown()
        except Exception:
            log.exception("disconnect policy shutdown hook failed")

    async def stop(self, grace_s: float = 2.0) -> None:
        self.begin_shutdown()
        self.service.telemetry.registry.remove_collector(self.collect_gauges)
        if self._registry is not None:
            self._registry.unsubscribe(self._on_generation_swap)
        if self._workers is not None:
            self._workers.unsubscribe_revoked(self._on_worker_revoked)
        await self.tls_ops.stop()
        await self._cancel_owned_tasks()
        try:
            self.fanout.detach()
        except Exception:
            log.exception("quote fan-out detach failed")
        for s in list(self.active.values()):
            self.evict(s, TK_SERVER_STOP, self._bye(s, E_SESSION_CLOSED, "server_stop"))
        for s in list(self._by_peer.values()):
            if s.state is not NbState.CLOSED:
                s.close("server_stop", kind=TK_SERVER_STOP)
        await self._cancel_owned_tasks()  # anything that appeared while the first wait was in progress
        for lst in reversed(self.listeners):
            try:
                await lst.srv.stop(grace_s)
            except Exception:
                log.exception("northbound listener stop failed for %s", lst.url)
        if self.quote_channel is not None:
            try:
                await self.quote_channel.stop(grace_s)
            except Exception:
                log.exception("northbound quote channel stop failed")

    async def _cancel_owned_tasks(self) -> None:
        """Cancel and await every task the hub owns: session tasks (handshake probes, RPCs, replay pumps — also of
        sessions already gone), gated southbound calls and the account-status change consumer."""
        tasks: list[asyncio.Task[Any]] = []
        for s in list(self._by_peer.values()):
            tasks.extend(s.cancel_tasks())
        tasks.extend(t for t in self._closing_tasks if not t.done())
        tasks.extend(self.rpc.cancel_background())
        consumer = self.status.stop()
        if consumer is not None:
            tasks.append(consumer)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    # ================================================================== TLS / revocation operations (D12, tlsops.py)

    async def reload_tls(self, *, revoke_inflight: bool = False) -> dict[str, bool]:
        """Reload every TLS / proxy-certificate holder independently → ``{listener URL: published}``."""
        return await self.tls_ops.reload_tls(revoke_inflight=revoke_inflight)

    def close_sessions(
        self, *, strategy_id: str | None = None, client_cert_sha256: str | None = None, reason: str = "revoked"
    ) -> int:
        return self.tls_ops.close_sessions(
            strategy_id=strategy_id, client_cert_sha256=client_cert_sha256, reason=reason
        )

    def clear_revoked(self, fingerprints: Iterable[str]) -> int:
        return self.tls_ops.clear_revoked(fingerprints)

    # ================================================================== introspection

    def sessions(self) -> list[NbSession]:
        return list(self._by_peer.values())

    def session_for(self, peer: PeerSession) -> NbSession | None:
        return self._by_peer.get(peer)

    def sessions_status(self) -> list[NbSessionStatus]:
        return [s.status() for s in self._by_peer.values()]

    def collect_gauges(self, out: GaugeWriter) -> None:
        """Gate occupancy and everything of the D22 catalog except the request metrics."""
        for gate in self.rpc.gates.values():
            for state, n in (("in_use", gate.in_use), ("waiting", gate.waiting), ("capacity", gate.capacity)):
                out.set("nb_gate_slots", n, gate=gate.name, state=state)
        for key, value in self._with_live_values(self.metrics.values()).items():
            name, _, rest = key.partition("{")
            labels = dict(part.split("=", 1) for part in rest.rstrip("}").split(",")) if rest else {}
            out.set(name, int(value), **labels)

    def metrics_snapshot(self) -> dict[str, float]:
        return self._with_live_values(self.metrics.snapshot())

    def _with_live_values(self, out: dict[str, float]) -> dict[str, float]:
        for pool, lim in self.pools.items():
            for reason, n in lim.rejected_counts.items():
                key = metric_key("nb_conn_rejected_total", pool=pool, reason=reason)
                out[key] = out.get(key, 0.0) + float(n)
            active = sum(1 for s in self._by_peer.values() if s.listener.pool == pool and s.state is NbState.ACTIVE)
            preauth = sum(1 for s in self._by_peer.values() if s.listener.pool == pool and s.state in PREAUTH_STATES)
            out[metric_key("nb_sessions_active", pool=pool)] = float(active)
            out[metric_key("nb_preauth_active", pool=pool)] = float(preauth)
        wildcard = public = 0
        for lst in self.listeners:
            cls = lan_listener_class(lst.cfg)
            wildcard += int(cls == "wildcard")
            public += int(cls == "public")
        if self.quote_channel is not None:
            qcls = lan_listener_class(self.quote_channel.cfg)
            wildcard += int(qcls == "wildcard")
            public += int(qcls == "public")
        out["nb_lan_wildcard_listener"] = float(wildcard)
        out["nb_lan_public_listener"] = float(public)
        out["nb_quotes_coalesced_total"] = float(self.fanout.coalesced_total())
        for lst in self.listeners:
            for key, mval in lst.srv.metrics_snapshot().items():
                out[key] = out.get(key, 0.0) + float(mval)
        if self.quote_channel is not None:
            for key, mval in self.quote_channel.metrics_snapshot().items():
                out[key] = out.get(key, 0.0) + float(mval)
        return out
