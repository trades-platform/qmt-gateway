"""Northbound split quote channel session token registry & heartbeat driver (design Z8/Z10).

Never imports ``zmq`` (T-NB-ZMQ-02): delegates network publishing to ``transport.spi.QuotePublisher``.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
import ipaddress
import secrets
import socket
from typing import TYPE_CHECKING

from qmt_gateway.clock import Clock
from qmt_gateway.config import NbQuoteChannelConfig, StrategyConfig
from qmt_gateway.service import PublishedStrategy
from qmt_gateway.constants import E_QUOTE_SOURCE_UNAVAILABLE, MSG_HB
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol.codec import CODEC_MSGPACK, encode_envelope
from qmt_gateway.transport import registry
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import Endpoint, QuotePublisher, normalize_ip

if TYPE_CHECKING:
    from collections.abc import Mapping


def _matching_non_wildcard(host: str | None, *, want_v6: bool, allow_loopback: bool = True) -> str | None:
    if not host:
        return None
    norm = normalize_ip(host)
    try:
        addr = ipaddress.ip_address(norm)
    except ValueError:
        return None
    if addr.is_unspecified or (not allow_loopback and addr.is_loopback):
        return None
    if want_v6 and isinstance(addr, ipaddress.IPv6Address):
        return str(addr)
    if not want_v6 and isinstance(addr, ipaddress.IPv4Address):
        return str(addr)
    return None


def _probe_route_ip(peer_ip: str | None, *, want_v6: bool, allow_loopback: bool = True) -> str | None:
    cand = _matching_non_wildcard(peer_ip, want_v6=want_v6, allow_loopback=allow_loopback)
    if cand is None:
        return None
    family = socket.AF_INET6 if want_v6 else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_DGRAM)
    try:
        sock.connect((cand, 1))
        local = sock.getsockname()[0]
    except OSError:
        return None
    finally:
        sock.close()
    return _matching_non_wildcard(str(local), want_v6=want_v6, allow_loopback=allow_loopback)


def _probe_host_ip(*, want_v6: bool) -> str | None:
    """Derive a non-loopback local interface IP matching the bound address family without sending packets."""
    probe_targets = (
        ("2001:db8::1", "fd00::1") if want_v6 else ("192.0.2.1", "10.255.255.254", "172.16.0.1", "192.168.0.1")
    )
    for probe_target in probe_targets:
        via_route = _probe_route_ip(probe_target, want_v6=want_v6, allow_loopback=False)
        if via_route is not None:
            return via_route
    family = socket.AF_INET6 if want_v6 else socket.AF_INET
    try:
        infos = socket.getaddrinfo(socket.gethostname(), None, family, socket.SOCK_STREAM)
    except OSError:
        return None
    for info in infos:
        sa = info[4]
        if sa and isinstance(sa[0], str):
            cand = _matching_non_wildcard(sa[0], want_v6=want_v6, allow_loopback=False)
            if cand is not None:
                return cand
    return None


def _advertised_quote_url(
    bound_address: str,
    s: NbSession,
    *,
    listener_urls: Iterable[str] = (),
) -> str:
    """Resolve wildcard bind addresses (``0.0.0.0`` / ``::``) to a concrete reachable host for session ``s``.

    Strictly preserves the bound address family: never returns an IPv6 host for an IPv4 ``0.0.0.0`` bind or an
    IPv4 host for an IPv6 ``::`` bind, never advertises client loopback (``127.0.0.1``/``::1``) to a remote
    session, and never returns a wildcard ``0.0.0.0``/``::`` address unchanged. Raises ``GatewayError``
    (``E_QUOTE_SOURCE_UNAVAILABLE``) when no concrete host in the bound address family can be resolved.
    """
    try:
        ep = Endpoint.parse(bound_address)
        addr = ipaddress.ip_address(ep.host)
    except ValueError:
        return bound_address
    if not addr.is_unspecified:
        return bound_address

    want_v6 = isinstance(addr, ipaddress.IPv6Address)
    is_local = s.security.loopback or s.security.local_ipc

    # 1. Exact local interface IP of the session's socket, matching the bound address family.
    resolved = _matching_non_wildcard(getattr(s.peer, "local_ip", None), want_v6=want_v6, allow_loopback=is_local)
    # 2. Same-family concrete listener host (session's listener first, then any configured northbound listener).
    if resolved is None:
        cand_urls = [s.listener.url, *listener_urls] if s.listener.url else list(listener_urls)
        for u in cand_urls:
            try:
                lep = Endpoint.parse(u)
            except ValueError:
                continue
            resolved = _matching_non_wildcard(lep.host, want_v6=want_v6, allow_loopback=is_local)
            if resolved is not None:
                break
    # 3. Local/IPC session: same-family loopback is reachable on the local host.
    if resolved is None and is_local:
        resolved = "::1" if want_v6 else "127.0.0.1"
    # 4. Remote session: probe OS route toward effective_ip in the bound address family.
    if resolved is None:
        resolved = _probe_route_ip(s.security.effective_ip, want_v6=want_v6, allow_loopback=False)
    # 5. Remote cross-family session: derive this host's non-loopback IP in the bound address family.
    if resolved is None:
        resolved = _probe_host_ip(want_v6=want_v6)
    if resolved is None:
        fam = "IPv6" if want_v6 else "IPv4"
        raise GatewayError(
            E_QUOTE_SOURCE_UNAVAILABLE,
            f"cannot resolve concrete {fam} host for wildcard quote_channel {bound_address}",
        )
    url_host = f"[{resolved}]" if ":" in resolved else resolved
    return f"{ep.scheme}://{url_host}:{ep.port}"


@dataclass(slots=True)
class SessionQuoteChannel:
    """Per-split-session secret topic prefix and active symbol set (never logged)."""

    token: str
    topic_prefix: str
    hb_topic: str
    hb_topic_bytes: bytes
    next_hb_mono: float
    symbols: set[str] = field(default_factory=set)
    topic_by_symbol: dict[str, bytes] = field(default_factory=dict)


class NbQuoteChannelManager:
    """Owns the single ``QuotePublisher`` and per-session split topic tokens."""

    def __init__(
        self,
        cfg: NbQuoteChannelConfig,
        *,
        strategies: Mapping[str, StrategyConfig | PublishedStrategy],
        limiter: ConnectionLimiter,
        clock: Clock,
        publisher: QuotePublisher | None = None,
        listener_urls: Iterable[str] = (),
    ) -> None:
        self.cfg = cfg
        self.clock = clock
        self.hb_interval_ms = cfg.hb_interval_ms
        self.hb_interval_s = cfg.hb_interval_ms / 1000.0
        self._listener_urls: tuple[str, ...] = tuple(listener_urls)
        client_keys = tuple((k, sid) for sid, st in strategies.items() for k in st.zmq_curve_public_keys)
        self.publisher: QuotePublisher = publisher or registry.create_quote_publisher(
            cfg.url,
            cfg.to_settings(client_curve_keys=client_keys),
            limiter=limiter,
            clock=clock,
        )
        self._sessions: dict[NbSession, SessionQuoteChannel] = {}
        self._topics_by_symbol: dict[str, dict[NbSession, bytes]] = {}
        self._started = False

    @property
    def bound_address(self) -> str:
        return self.publisher.bound_address

    async def start(self) -> None:
        if not self._started:
            await self.publisher.start()
            self._started = True

    async def stop(self, grace_s: float = 1.0) -> None:
        for ch in list(self._sessions.values()):
            self.publisher.unregister_token(ch.token)
        self._sessions.clear()
        self._topics_by_symbol.clear()
        if self._started:
            self._started = False
            await self.publisher.stop(grace_s)

    def register_session(self, s: NbSession, now_mono: float) -> SessionQuoteChannel:
        # 128-bit CSPRNG token encoded as unpadded base64url (never logged or placed in metrics).
        token = secrets.token_urlsafe(16).rstrip("=")
        prefix = f"q.{token}."
        hb_topic = f"h.{token}|"
        init_syms = set(s.quote_symbols)
        topic_by_sym = {sym: f"{prefix}{sym}|".encode("utf-8") for sym in init_syms}
        ch = SessionQuoteChannel(
            token=token,
            topic_prefix=prefix,
            hb_topic=hb_topic,
            hb_topic_bytes=hb_topic.encode("utf-8"),
            next_hb_mono=now_mono + self.hb_interval_s,
            symbols=init_syms,
            topic_by_symbol=topic_by_sym,
        )
        self._sessions[s] = ch
        self.publisher.register_token(token, strategy_id=s.strategy_id)
        for sym, tbytes in topic_by_sym.items():
            self._topics_by_symbol.setdefault(sym, {})[s] = tbytes
        return ch

    def describe_for(self, s: NbSession) -> w.GetQuoteChannelResultDTO:
        ch = self._sessions[s]
        return w.GetQuoteChannelResultDTO(
            url=_advertised_quote_url(self.publisher.bound_address, s, listener_urls=self._listener_urls),
            server_curve_public_key=self.publisher.server_public_key,
            topic_prefix=ch.topic_prefix,
            hb_topic=ch.hb_topic,
            codec="msgpack",
            hb_interval_ms=self.hb_interval_ms,
        )

    def subscribe(self, s: NbSession, symbols: Iterable[str]) -> None:
        ch = self._sessions.get(s)
        if ch is not None and not s.closed:
            prefix = ch.topic_prefix
            for sym in symbols:
                if sym not in ch.symbols:
                    ch.symbols.add(sym)
                    tbytes = f"{prefix}{sym}|".encode("utf-8")
                    ch.topic_by_symbol[sym] = tbytes
                    self._topics_by_symbol.setdefault(sym, {})[s] = tbytes

    def unsubscribe(self, s: NbSession, symbols: Iterable[str]) -> None:
        ch = self._sessions.get(s)
        if ch is not None:
            for sym in symbols:
                ch.symbols.discard(sym)
                ch.topic_by_symbol.pop(sym, None)
                m = self._topics_by_symbol.get(sym)
                if m is not None:
                    m.pop(s, None)
                    if not m:
                        del self._topics_by_symbol[sym]

    def on_session_closed(self, s: NbSession) -> None:
        ch = self._sessions.pop(s, None)
        if ch is not None:
            self.publisher.unregister_token(ch.token)
            for sym in ch.symbols:
                m = self._topics_by_symbol.get(sym)
                if m is not None:
                    m.pop(s, None)
                    if not m:
                        del self._topics_by_symbol[sym]

    def publish_quote(self, symbol: str, payload: bytes, sessions: Iterable[NbSession] | None = None) -> int:
        if not self._started or not self._sessions:
            return 0
        m = self._topics_by_symbol.get(symbol)
        if not m:
            return 0
        return self.publisher.publish_many(m.values(), payload)

    def tick(self, now_mono: float) -> None:
        if not self._started or not self._sessions:
            return
        due = [ch for s, ch in self._sessions.items() if not s.closed and now_mono >= ch.next_hb_mono]
        if not due:
            return
        now_us = self.clock.now_us()
        hb_payload = encode_envelope(t=MSG_HB, ts_us=now_us, codec=CODEC_MSGPACK, p={"server_us": now_us})
        for ch in due:
            self.publisher.publish(ch.hb_topic_bytes, hb_payload)
            ch.next_hb_mono += self.hb_interval_s
            if ch.next_hb_mono <= now_mono:
                ch.next_hb_mono = now_mono + self.hb_interval_s

    def metrics_snapshot(self) -> dict[str, int | float]:
        snap = dict(self.publisher.metrics_snapshot())
        snap["nb_qch_active_tokens"] = len(self._sessions)
        return snap
