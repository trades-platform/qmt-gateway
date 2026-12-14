"""Northbound ZMQ XPUB/SUB quote channel transport (design Z8/Z10, §20.12.2).

Imports ``zmq`` exclusively inside ``transport/zmq_nb.py`` and ``transport/zmq_pubsub.py`` (T-NB-ZMQ-02).
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable, Iterable, Mapping
import hashlib
import hmac
import logging
import secrets
from typing import Any
import uuid

import zmq
import zmq.asyncio

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import AdmissionTicket, ConnectionLimiter
from qmt_gateway.transport.spi import (
    Endpoint,
    QuotePublisher,
    QuoteSubscriber,
    ZmqClientSettings,
    ZmqQuotePublisherSettings,
    is_canonical_loopback_literal,
    is_loopback_ip,
)
from qmt_gateway.transport.zmq_nb import (
    ZMQ_SERVER_MONITOR_MASK,
    ZapDomainPolicy,
    _ZMQ_HS_FAILED_EVENTS,
    _LoopZmqHub,
    _configure_zmtp_heartbeat,
    _decode_z85_32,
    _safe_prop,
    acquire_zmq_hub,
    ensure_zmq_loop_supported,
    is_proactor_loop_error,
    load_curve_key,
    peer_ip_for_fd,
    safe_close_socket,
    safe_destroy_context,
    safe_srcfd,
    sync_recv_monitor,
)

log = logging.getLogger("qmt_gateway.transport.zmq_pubsub")
_NOBLOCK = int(zmq.NOBLOCK)
_SNDMORE_NOBLOCK = int(zmq.NOBLOCK | zmq.SNDMORE)


class ZmqQuotePublisher(QuotePublisher):
    """XPUB quote publisher sharing the per-loop Context & ZAP handler."""

    def __init__(
        self,
        ep: Endpoint,
        settings: ZmqQuotePublisherSettings,
        *,
        limiter: ConnectionLimiter | None = None,
        clock: Clock | None = None,
    ) -> None:
        self.ep = ep
        self.settings = settings
        self._clock = clock or SystemClock()
        self.limiter = limiter or ConnectionLimiter(
            max_total=settings.max_subscribers,
            max_preauth=settings.max_subscribers,
            max_per_ip=settings.max_subscribers,
            clock=self._clock,
        )
        self._hub: _LoopZmqHub | None = None
        self._xpub: zmq.asyncio.Socket | None = None
        self._mon: zmq.asyncio.Socket | None = None
        self._mon_fd: int | None = None
        self._mon_loop: asyncio.AbstractEventLoop | None = None
        self._drain_task: asyncio.Task[None] | None = None
        self._bound_address: str = ep.raw
        self._domain = f"{settings.listener_id}-{uuid.uuid4().hex[:8]}"
        self._curve_enabled = bool(settings.public_key_file and settings.secret_key_file)
        self._server_pub_z85: str | None = None
        self._client_keys: dict[str, str] = dict(settings.client_curve_keys)

        # Active split-session token allowlist (XPUB_MANUAL enforces exact full-token prefixes & 1 sub fd/token).
        self._active_tokens: dict[str, str | None] = {}
        self._token_prefixes: dict[bytes, str] = {}
        self._token_hb_topics: dict[bytes, str] = {}
        self._token_owner_fd: dict[str, int] = {}
        self._fd_tokens: dict[int, set[str]] = {}
        self._fd_subs: dict[int, set[bytes]] = {}
        self._sub_counts: dict[bytes, int] = {}
        self._matched_cache: dict[bytes, bool] = {}

        # Ticket lifecycle: ZAP puts fungible per-IP slots in _unbound_slots and issues an HMAC-signed
        # X-Qgw-Ticket carrying (ticket_id, peer_ip); first SUBSCRIBE verifies the token, claims a slot,
        # and binds (SRCFD, ticket_id) with zero unbounded metadata accumulation.
        self._ticket_mac_key: bytes = secrets.token_bytes(32)
        self._unbound_slots: dict[str, deque[tuple[AdmissionTicket, float]]] = {}
        self._fd_tickets: dict[int, tuple[str, AdmissionTicket]] = {}
        self._open_fds: dict[int, tuple[str | None, float]] = {}
        self._hs_failed_pending: int = 0
        self._draining_mon: bool = False

        self.metrics: dict[str, int | float] = {"nb_qch_published_total": 0, "nb_qch_dropped_total": 0}
        self._stopped = False

    @property
    def bound_address(self) -> str:
        return self._bound_address

    @property
    def server_public_key(self) -> str | None:
        return self._server_pub_z85

    @property
    def active_subscribers(self) -> int:
        return self._total_unbound_slots() + len(self._fd_tickets)

    def _total_unbound_slots(self) -> int:
        return sum(len(q) for q in self._unbound_slots.values())

    def _count(self, key: str, n: int = 1) -> None:
        self.metrics[key] = int(self.metrics.get(key, 0)) + n

    def metrics_snapshot(self) -> dict[str, int | float]:
        return dict(self.metrics)

    def register_token(self, token: str, *, strategy_id: str | None = None) -> None:
        self._active_tokens[token] = strategy_id
        self._token_prefixes[f"q.{token}.".encode("ascii")] = token
        self._token_hb_topics[f"h.{token}|".encode("ascii")] = token

    def unregister_token(self, token: str) -> None:
        self._active_tokens.pop(token, None)
        owner_fd = self._token_owner_fd.pop(token, None)
        if owner_fd is not None:
            toks = self._fd_tokens.get(owner_fd)
            if toks is not None:
                toks.discard(token)
                if not toks:
                    self._fd_tokens.pop(owner_fd, None)
        prefix = f"q.{token}.".encode("ascii")
        hb = f"h.{token}|".encode("ascii")
        self._token_prefixes.pop(prefix, None)
        self._token_hb_topics.pop(hb, None)
        dead = [t for t in self._sub_counts if t == hb or t.startswith(prefix)]
        for t in dead:
            self._sub_counts.pop(t, None)
        if dead:
            self._matched_cache.clear()
            dead_set = set(dead)
            for fd, topics in list(self._fd_subs.items()):
                topics.difference_update(dead_set)
                if not topics:
                    self._fd_subs.pop(fd, None)

    def _token_for_allowed_subscription(self, topic: bytes, user_id: str | None, fd_key: int) -> str | None:
        """Return active token iff ``topic`` is an exact allowed prefix for ``user_id`` and not owned by another fd."""
        if not topic or not self._active_tokens:
            return None
        token = self._token_hb_topics.get(topic)
        if token is None:
            if not topic.startswith(b"q."):
                return None
            dot2 = topic.find(b".", 2)
            if dot2 <= 2:
                return None
            prefix = topic[: dot2 + 1]
            token = self._token_prefixes.get(prefix)
            if token is None:
                return None
            rest = topic[dot2 + 1 :]
            if rest and (len(rest) < 2 or not rest.endswith(b"|")):
                return None
        owner = self._active_tokens.get(token)
        if self._curve_enabled and owner is not None and user_id != owner:
            return None
        # Enforce at most 1 live subscriber pipe per session token so XPUB_NODROP=1 never lets a
        # slow subscriber on one pipe stall a second pipe subscribing the same token.
        owner_fd = self._token_owner_fd.get(token)
        if owner_fd is not None and owner_fd != fd_key and (owner_fd == -1 or owner_fd in self._open_fds):
            self._count("nb_qch_rejected_total{reason=duplicate_token_sub}")
            return None
        return token

    def _add_fd_sub(self, fd: int, topic: bytes, token: str) -> None:
        self._token_owner_fd[token] = fd
        self._fd_tokens.setdefault(fd, set()).add(token)
        topics = self._fd_subs.setdefault(fd, set())
        if topic not in topics:
            topics.add(topic)
            self._sub_counts[topic] = self._sub_counts.get(topic, 0) + 1
            self._matched_cache.clear()

    def _remove_fd_sub(self, fd: int, topic: bytes) -> None:
        topics = self._fd_subs.get(fd)
        if topics is None or topic not in topics:
            return
        topics.discard(topic)
        if not topics:
            self._fd_subs.pop(fd, None)
        cnt = self._sub_counts.get(topic, 0)
        if cnt <= 1:
            self._sub_counts.pop(topic, None)
        else:
            self._sub_counts[topic] = cnt - 1
        self._matched_cache.clear()
        # Release token ownership if this fd no longer holds any subscription for that token.
        tok = self._token_hb_topics.get(topic)
        if tok is None and topic.startswith(b"q."):
            dot2 = topic.find(b".", 2)
            if dot2 > 2:
                tok = self._token_prefixes.get(topic[: dot2 + 1])
        if tok is not None and self._token_owner_fd.get(tok) == fd:
            rem = self._fd_subs.get(fd)
            prefix = f"q.{tok}.".encode("ascii")
            hb = f"h.{tok}|".encode("ascii")
            if not rem or not any(t == hb or t.startswith(prefix) for t in rem):
                self._token_owner_fd.pop(tok, None)
                ft = self._fd_tokens.get(fd)
                if ft is not None:
                    ft.discard(tok)
                    if not ft:
                        self._fd_tokens.pop(fd, None)

    def _clear_fd_subs(self, fd: int) -> None:
        owned = self._fd_tokens.pop(fd, None)
        if owned:
            for tok in owned:
                if self._token_owner_fd.get(tok) == fd:
                    self._token_owner_fd.pop(tok, None)
        topics = self._fd_subs.pop(fd, None)
        if not topics:
            return
        for topic in topics:
            cnt = self._sub_counts.get(topic, 0)
            if cnt <= 1:
                self._sub_counts.pop(topic, None)
            else:
                self._sub_counts[topic] = cnt - 1
        self._matched_cache.clear()

    def _is_topic_matched(self, topic: bytes) -> bool:
        sub_counts = self._sub_counts
        if not sub_counts:
            return False
        if topic in sub_counts:
            return True
        if topic.startswith(b"q."):
            dot2 = topic.find(b".", 2)
            if dot2 > 2 and topic[: dot2 + 1] in sub_counts:
                return True
        return False

    async def start(self) -> None:
        if not is_canonical_loopback_literal(self.ep.host) and not self._curve_enabled:
            raise ConfigError("non-loopback quote_channel requires CURVE keypair")

        loop = asyncio.get_running_loop()
        ensure_zmq_loop_supported(loop)
        hub = acquire_zmq_hub(loop)
        self._hub = hub
        sock: zmq.asyncio.Socket | None = None
        mon: zmq.asyncio.Socket | None = None
        try:
            sock = hub.ctx.socket(zmq.XPUB)
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.SNDHWM, self.settings.sndhwm)
            sock.setsockopt(zmq.HANDSHAKE_IVL, 5000)
            _configure_zmtp_heartbeat(
                sock,
                min(self.settings.hb_interval_ms, 2000),
                max(self.settings.hb_interval_ms * 3, 2000),
            )
            sock.setsockopt(zmq.XPUB_VERBOSE, 1)
            if hasattr(zmq, "XPUB_VERBOSER"):
                sock.setsockopt(zmq.XPUB_VERBOSER, 1)
            sock.setsockopt(zmq.XPUB_MANUAL, 1)
            sock.setsockopt(zmq.XPUB_NODROP, 1)
            sock.setsockopt(zmq.ZAP_DOMAIN, self._domain.encode("utf-8"))

            if self._curve_enabled:
                if not zmq.has("curve"):
                    raise ConfigError("libzmq was built without CURVE support")
                assert self.settings.public_key_file and self.settings.secret_key_file
                pub_z85, _ = load_curve_key(
                    self.settings.public_key_file, is_secret=False, label="quote_channel.curve.public_key_file"
                )
                sec_z85, _ = load_curve_key(
                    self.settings.secret_key_file, is_secret=True, label="quote_channel.curve.secret_key_file"
                )
                self._server_pub_z85 = pub_z85
                sock.setsockopt(zmq.CURVE_SERVER, 1)
                sock.setsockopt(zmq.CURVE_PUBLICKEY, pub_z85.encode("ascii"))
                sock.setsockopt(zmq.CURVE_SECRETKEY, sec_z85.encode("ascii"))

            if ":" in self.ep.host:
                sock.setsockopt(zmq.IPV6, 1)

            hub.register_domain(ZapDomainPolicy(domain=self._domain, admit_fn=self._zap_admit))
            bind_host = self.ep.url_host
            if self.ep.port == 0:
                port = sock.bind_to_random_port(f"tcp://{bind_host}")
            else:
                sock.bind(f"tcp://{bind_host}:{self.ep.port}")
                port = self.ep.port
            self._bound_address = f"zmqpub+tcp://{bind_host}:{port}"

            mon = sock.get_monitor_socket(ZMQ_SERVER_MONITOR_MASK)
            mon_fd = int(mon.getsockopt(zmq.FD))
            self._xpub = sock
            self._mon = mon
            self._mon_fd = mon_fd
            self._mon_loop = loop
            loop.add_reader(mon_fd, self._drain_monitor_now)
            self._drain_monitor_now()
            self._drain_task = loop.create_task(self._drain_loop(), name=f"nb-qch-xpub-{self._domain}")
        except BaseException as exc:
            if self._mon_fd is not None:
                try:
                    loop.remove_reader(self._mon_fd)
                except Exception:
                    pass
            self._mon_fd = None
            self._mon_loop = None
            self._mon = None
            self._xpub = None
            hub.unregister_domain(self._domain)
            safe_close_socket(mon)
            safe_close_socket(sock)
            await hub.release()
            self._hub = None
            if is_proactor_loop_error(exc):
                raise ConfigError(
                    "ZMQ transport requires a Selector-compatible event loop (ProactorEventLoop is unsupported)"
                ) from None
            raise

    def _sign_ticket_token(self, ticket_id: str, peer_ip: str) -> str:
        body = f"{ticket_id}|{peer_ip}"
        sig = hmac.new(self._ticket_mac_key, body.encode("ascii"), hashlib.sha256).hexdigest()[:32]
        return f"{sig}.{body}"

    def _verify_ticket_token(self, raw: str | None) -> tuple[str, str] | None:
        if not raw or len(raw) < 34 or raw[32] != ".":
            return None
        sig = raw[:32]
        body = raw[33:]
        expected = hmac.new(self._ticket_mac_key, body.encode("ascii"), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, expected):
            return None
        tid, sep, peer_ip = body.partition("|")
        if not sep or not tid or not peer_ip:
            return None
        return tid, peer_ip

    def _zap_admit(
        self, peer_ip: str, mech: str | None, cli_pub_z85: str | None
    ) -> tuple[bool, str, str, dict[str, str]]:
        self._drain_monitor_now()
        if self._stopped:
            return False, "server_stop", "", {}
        if self.active_subscribers >= self.settings.max_subscribers:
            self._count("nb_qch_rejected_total{reason=max_subscribers}")
            return False, "max_subscribers", "", {}

        if mech == "NULL":
            if self._curve_enabled:
                self._count("nb_qch_rejected_total{reason=curve_required}")
                return False, "curve_required", "", {}
            if not is_loopback_ip(peer_ip):
                self._count("nb_qch_rejected_total{reason=non_loopback_null}")
                return False, "non_loopback_null", "", {}
            res = self.limiter.admit(peer_ip, listener=self._domain)
            if isinstance(res, str):
                self._count(f"nb_qch_rejected_total{{reason={res}}}")
                return False, res, "", {}
            self.limiter.mark_authenticated(res)
            ticket_id = uuid.uuid4().hex
            self._unbound_slots.setdefault(peer_ip, deque()).append((res, self._clock.mono()))
            return True, "OK", "", {"X-Qgw-Ticket": self._sign_ticket_token(ticket_id, peer_ip)}

        if mech == "CURVE":
            res = self.limiter.admit(peer_ip, listener=self._domain)
            if isinstance(res, str):
                self._count(f"nb_qch_rejected_total{{reason={res}}}")
                return False, res, "", {}
            sid = self._client_keys.get(cli_pub_z85 or "")
            if sid is None:
                self.limiter.release(res)
                self._count("nb_qch_rejected_total{reason=unknown_key}")
                return False, "unknown_key", "", {}
            self.limiter.mark_authenticated(res)
            ticket_id = uuid.uuid4().hex
            self._unbound_slots.setdefault(peer_ip, deque()).append((res, self._clock.mono()))
            return True, "OK", sid, {"X-Qgw-Ticket": self._sign_ticket_token(ticket_id, peer_ip)}

        return False, "unsupported_mechanism", "", {}

    def _unbound_open_fds(self) -> int:
        return sum(1 for fd in self._open_fds if fd not in self._fd_tickets)

    def _pop_slot_for_ip(self, ip: str, *, hint_acc: float | None = None) -> AdmissionTicket | None:
        q = self._unbound_slots.get(ip)
        if not q:
            return None
        if len(q) == 1:
            ticket, _acc = q.popleft()
        elif hint_acc is None:
            ticket, _acc = q.popleft()
        else:
            best_idx = len(q) - 1
            best_dist = float("inf")
            for idx, (_t, acc) in enumerate(q):
                dist = abs(acc - hint_acc)
                if dist < best_dist:
                    best_dist = dist
                    best_idx = idx
            ticket, _acc = q[best_idx]
            del q[best_idx]
        if not q:
            self._unbound_slots.pop(ip, None)
        return ticket

    def _reconcile_unbound(self, *, hint_ip: str | None = None, hint_acc: float | None = None) -> None:
        unbound_open = self._unbound_open_fds()
        if unbound_open == 0:
            for ip in list(self._unbound_slots.keys()):
                q = self._unbound_slots.pop(ip, None)
                if q:
                    while q:
                        self.limiter.release(q.popleft()[0])
            return
        while self._total_unbound_slots() > unbound_open:
            if hint_ip is not None and self._unbound_slots.get(hint_ip):
                ticket = self._pop_slot_for_ip(hint_ip, hint_acc=hint_acc)
                if ticket is not None:
                    self.limiter.release(ticket)
                continue
            non_empty = [ip for ip, q in self._unbound_slots.items() if q]
            if len(non_empty) == 1:
                ticket = self._pop_slot_for_ip(non_empty[0], hint_acc=hint_acc)
                if ticket is not None:
                    self.limiter.release(ticket)
                continue
            # Multiple distinct source IPs hold unbound slots while unknown-IP fds stay open:
            # never fall back to stealing another live source's slot.
            break

    def _handle_monitor_event(self, ev: Mapping[str, Any]) -> None:
        etype = ev["event"]
        val = int(ev["value"])
        if etype == zmq.EVENT_ACCEPTED:
            self._open_fds[val] = (peer_ip_for_fd(val, self.ep.host), self._clock.mono())
        elif etype in _ZMQ_HS_FAILED_EVENTS:
            self._hs_failed_pending += 1
        elif etype == zmq.EVENT_DISCONNECTED:
            entry = self._open_fds.pop(val, None)
            self._clear_fd_subs(val)
            bound = self._fd_tickets.pop(val, None)
            if bound is not None:
                self.limiter.release(bound[1])
                self._reconcile_unbound()
                return
            if entry is None:
                return
            peer_ip, fd_acc = entry
            if self._hs_failed_pending > 0:
                self._hs_failed_pending -= 1
                self._reconcile_unbound(hint_ip=peer_ip, hint_acc=fd_acc)
                return
            if peer_ip is not None:
                ticket = self._pop_slot_for_ip(peer_ip, hint_acc=fd_acc)
                if ticket is not None:
                    self.limiter.release(ticket)
                self._reconcile_unbound(hint_ip=peer_ip, hint_acc=fd_acc)
            else:
                self._reconcile_unbound(hint_acc=fd_acc)

    def _drain_monitor_now(self) -> None:
        mon = self._mon
        if mon is None or self._draining_mon:
            return
        self._draining_mon = True
        try:
            while True:
                ev = sync_recv_monitor(mon)
                if ev is None:
                    break
                self._handle_monitor_event(ev)
        finally:
            self._draining_mon = False

    async def _drain_loop(self) -> None:
        sock = self._xpub
        if sock is None:
            return
        try:
            while not self._stopped:
                frame = await sock.recv(copy=False)
                self._drain_monitor_now()
                raw = frame.bytes
                src_fd = safe_srcfd(frame)
                raw_ticket = _safe_prop(frame, "X-Qgw-Ticket")
                user_id = _safe_prop(frame, "User-Id")

                if src_fd is not None and src_fd in self._open_fds and src_fd not in self._fd_tickets:
                    parsed = self._verify_ticket_token(raw_ticket)
                    if parsed is not None:
                        ticket_id, peer_ip = parsed
                        cur_ip, cur_acc = self._open_fds[src_fd]
                        ticket = self._pop_slot_for_ip(peer_ip, hint_acc=cur_acc)
                        if ticket is not None:
                            self._fd_tickets[src_fd] = (ticket_id, ticket)
                            if cur_ip is None:
                                self._open_fds[src_fd] = (peer_ip, cur_acc)
                            self._reconcile_unbound()

                if not raw:
                    continue
                cmd, topic = raw[0], raw[1:]
                fd_key = src_fd if src_fd is not None else -1
                if cmd == 1:
                    if src_fd is not None and src_fd not in self._fd_tickets:
                        continue
                    token = self._token_for_allowed_subscription(topic, user_id, fd_key)
                    if token is not None:
                        try:
                            sock.setsockopt(zmq.SUBSCRIBE, topic)
                        except zmq.ZMQError:
                            continue
                        self._add_fd_sub(fd_key, topic, token)
                elif cmd == 0:
                    self._remove_fd_sub(fd_key, topic)
                    try:
                        sock.setsockopt(zmq.UNSUBSCRIBE, topic)
                    except zmq.ZMQError:
                        pass
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError as exc:
            if exc.errno != zmq.ETERM and not self._stopped:
                log.exception("quote publisher xpub recv error")
        except Exception as exc:
            if not self._stopped and not is_proactor_loop_error(exc):
                log.exception("quote publisher xpub recv unexpected error")

    def publish(self, topic: bytes, payload: bytes) -> bool:
        sock = self._xpub
        if sock is None or self._stopped or not self._is_topic_matched(topic):
            return False
        try:
            zmq.Socket.send(sock, topic, flags=_SNDMORE_NOBLOCK)
            zmq.Socket.send(sock, payload, flags=_NOBLOCK)
            self._count("nb_qch_published_total")
            return True
        except zmq.Again:
            self._count("nb_qch_dropped_total")
            return False
        except zmq.ZMQError:
            return False

    def publish_many(self, topics: Iterable[bytes], payload: bytes) -> int:
        sock = self._xpub
        sub_counts = self._sub_counts
        if sock is None or self._stopped or not sub_counts:
            return 0
        zsend = zmq.Socket.send
        sndmore_nb = _SNDMORE_NOBLOCK
        nb = _NOBLOCK
        cache = self._matched_cache
        cache_get = cache.get
        sent = 0
        dropped = 0
        for topic in topics:
            matched = cache_get(topic)
            if matched is None:
                if topic in sub_counts:
                    matched = True
                else:
                    dot2 = topic.find(b".", 2)
                    matched = dot2 > 2 and topic[: dot2 + 1] in sub_counts
                if len(cache) < 524288:
                    cache[topic] = matched
            if not matched:
                continue
            try:
                zsend(sock, topic, flags=sndmore_nb)
                zsend(sock, payload, flags=nb)
                sent += 1
            except zmq.Again:
                dropped += 1
            except zmq.ZMQError:
                break
        if dropped:
            self._count("nb_qch_dropped_total", dropped)
        if sent:
            self._count("nb_qch_published_total", sent)
        return sent

    async def stop(self, grace_s: float = 1.0) -> None:
        if self._stopped:
            return
        self._stopped = True
        if self._drain_task is not None and not self._drain_task.done():
            self._drain_task.cancel()
            await asyncio.gather(self._drain_task, return_exceptions=True)

        if self._mon_fd is not None and self._mon_loop is not None:
            try:
                self._mon_loop.remove_reader(self._mon_fd)
            except Exception:
                pass
            self._mon_fd = None
            self._mon_loop = None

        for q in self._unbound_slots.values():
            while q:
                self.limiter.release(q.popleft()[0])
        self._unbound_slots.clear()
        for _tid, ticket in list(self._fd_tickets.values()):
            self.limiter.release(ticket)
        self._fd_tickets.clear()
        self._open_fds.clear()
        self._fd_subs.clear()
        self._sub_counts.clear()
        self._matched_cache.clear()
        self._active_tokens.clear()
        self._token_prefixes.clear()
        self._token_hb_topics.clear()
        self._token_owner_fd.clear()
        self._fd_tokens.clear()

        mon, self._mon = self._mon, None
        safe_close_socket(mon)
        xpub, self._xpub = self._xpub, None
        safe_close_socket(xpub)
        if self._hub is not None:
            self._hub.unregister_domain(self._domain)
            await self._hub.release()
            self._hub = None


class ZmqQuoteSubscriber(QuoteSubscriber):
    """SUB client for SDK ``channel_mode='split'`` quote reception."""

    def __init__(
        self,
        on_message: Callable[[bytes, bytes], None],
        *,
        zmq_client: ZmqClientSettings | None = None,
        max_frame_bytes: int = 1048576,
        reconnect_ivl_ms: int = 200,
    ) -> None:
        self._on_message = on_message
        self._zmq_cli = zmq_client or ZmqClientSettings()
        self._max_frame_bytes = max_frame_bytes
        self._reconnect_ivl_ms = reconnect_ivl_ms

        self._ctx: zmq.asyncio.Context | None = None
        self._sub: zmq.asyncio.Socket | None = None
        self._recv_task: asyncio.Task[None] | None = None
        self._topics: set[bytes] = set()
        self._closed = False

    async def connect(self, url: str, *, server_public_key: str | None = None) -> None:
        if self._closed:
            return
        loop = asyncio.get_running_loop()
        ensure_zmq_loop_supported(loop)
        ep = Endpoint.parse(url)
        if ep.scheme != "zmqpub+tcp":
            raise ConfigError(f"unsupported quote channel URL scheme: {ep.scheme}")
        pin_field = (
            "zmq.quote_server_public_key" if self._zmq_cli.quote_server_public_key else "zmq.server_public_key"
        )
        pinned_key = self._zmq_cli.quote_server_public_key or self._zmq_cli.server_public_key
        if pinned_key and server_public_key and pinned_key != server_public_key:
            raise ConfigError(f"quote channel server_public_key does not match configured {pin_field}")
        srv_key = pinned_key or server_public_key
        if not is_canonical_loopback_literal(ep.host) and not srv_key:
            raise ConfigError("non-loopback quote channel requires server_public_key")
        if srv_key:
            srv_key, _ = _decode_z85_32(srv_key, label="quote_channel.server_public_key")

        ctx = zmq.asyncio.Context()
        self._ctx = ctx
        try:
            sock = ctx.socket(zmq.SUB)
            self._sub = sock
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.RCVHWM, self._zmq_cli.rcvhwm)
            sock.setsockopt(zmq.RECONNECT_IVL, self._reconnect_ivl_ms)
            sock.setsockopt(zmq.MAXMSGSIZE, self._max_frame_bytes)

            if srv_key:
                if not zmq.has("curve"):
                    raise ConfigError("libzmq was built without CURVE support")
                if self._zmq_cli.public_key and self._zmq_cli.secret_key:
                    pub_z85, sec_z85 = self._zmq_cli.public_key, self._zmq_cli.secret_key
                elif self._zmq_cli.public_key_file and self._zmq_cli.secret_key_file:
                    pub_z85, _ = load_curve_key(
                        self._zmq_cli.public_key_file, is_secret=False, label="zmq.public_key_file"
                    )
                    sec_z85, _ = load_curve_key(
                        self._zmq_cli.secret_key_file, is_secret=True, label="zmq.secret_key_file"
                    )
                else:
                    pub_b, sec_b = zmq.curve_keypair()
                    pub_z85, sec_z85 = pub_b.decode("ascii"), sec_b.decode("ascii")
                sock.setsockopt(zmq.CURVE_SERVERKEY, srv_key.encode("ascii"))
                sock.setsockopt(zmq.CURVE_PUBLICKEY, pub_z85.encode("ascii"))
                sock.setsockopt(zmq.CURVE_SECRETKEY, sec_z85.encode("ascii"))

            if ":" in ep.host:
                sock.setsockopt(zmq.IPV6, 1)

            for t in self._topics:
                sock.setsockopt(zmq.SUBSCRIBE, t)
            sock.connect(f"tcp://{ep.url_host}:{ep.port}")
            self._recv_task = loop.create_task(self._recv_loop(), name="nb-sdk-qch-sub")
        except BaseException as exc:
            sub, self._sub = self._sub, None
            safe_close_socket(sub)
            c, self._ctx = self._ctx, None
            safe_destroy_context(c)
            if is_proactor_loop_error(exc):
                raise ConfigError(
                    "ZMQ transport requires a Selector-compatible event loop (ProactorEventLoop is unsupported)"
                ) from None
            raise

    def set_topics(self, topics: Iterable[bytes]) -> None:
        desired = set(topics)
        sock = self._sub
        if sock is not None and not self._closed:
            for removed in self._topics - desired:
                try:
                    sock.setsockopt(zmq.UNSUBSCRIBE, removed)
                except zmq.ZMQError:
                    pass
            for added in desired - self._topics:
                try:
                    sock.setsockopt(zmq.SUBSCRIBE, added)
                except zmq.ZMQError:
                    pass
        self._topics = desired

    async def _recv_loop(self) -> None:
        sock = self._sub
        if sock is None:
            return
        try:
            while not self._closed:
                frames = await sock.recv_multipart(copy=False)
                if len(frames) != 2:
                    continue
                topic = frames[0].bytes
                payload = frames[1].bytes
                if payload and len(payload) <= self._max_frame_bytes:
                    self._on_message(topic, payload)
        except asyncio.CancelledError:
            pass
        except zmq.ZMQError as exc:
            if exc.errno != zmq.ETERM and not self._closed:
                log.debug("quote subscriber recv ended: %s", exc)
        except Exception as exc:
            if not self._closed:
                log.debug("quote subscriber recv failed: %s", exc)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        task = self._recv_task
        self._recv_task = None
        if task is not None and not task.done():
            task.cancel()
        sub, self._sub = self._sub, None
        safe_close_socket(sub)
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        ctx, self._ctx = self._ctx, None
        safe_destroy_context(ctx)
