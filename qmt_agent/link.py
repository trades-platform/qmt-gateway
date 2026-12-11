# -*- coding: utf-8 -*-
"""Agent link: connection generations, RetxBuffer(4096), emit_lock ordering, writer & hb (Py3.6, §4.8, §5.2, §5.9)."""

from collections import deque
import logging
import random
import threading

from qmt_agent.codec import CODEC_JSON, CodecError, decode_envelope, encode_envelope, msgpack_available
from qmt_agent.compat import hostname, mono, now_us, py_version_str
from qmt_agent.constants import (
    AGENT_VERSION,
    E_AGENT_QUARANTINED,
    E_AUTH_FAILED,
    E_DUPLICATE_AGENT_INSTANCE,
    MSG_ALERT,
    MSG_AUTH_FAIL,
    MSG_BYE,
    MSG_EV_ACK,
    MSG_HB,
    MSG_QUOTE,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    PREAUTH_MAX_FRAME_BYTES,
    PROTOCOL_VERSION,
    QUOTE_BATCH_MAX_ROWS,
    QUOTE_ROW_FORMAT_V1,
    RETX_BUFFER_CAPACITY,
)
from qmt_agent.framing import ConnectError, TransportClosed
from qmt_agent.normalize import normalize_quote_row
from qmt_agent.sched import ThreadedDualPriorityScheduler
from qmt_agent.transport_npipe import SyncNamedPipeTransport
from qmt_agent.transport_tcp import SyncTcpTransport

log = logging.getLogger("qmt_agent.link")

FAILOVER_THRESHOLD = 3
HANDSHAKE_TIMEOUT_S = 10.0


class AgentBackoff(object):
    __slots__ = ("base", "cap", "floor", "stable_reset_s", "attempt", "_ok_at")

    def __init__(self, base=0.2, cap=5.0, floor=0.05, stable_reset_s=10.0):
        self.base = float(base)
        self.cap = float(cap)
        self.floor = float(floor)
        self.stable_reset_s = float(stable_reset_s)
        self.attempt = 0
        self._ok_at = None

    def next_delay(self):
        d = min(self.cap, self.base * (2 ** self.attempt))
        self.attempt += 1
        return max(self.floor, random.random() * d)

    def delay_for_auth_error(self, code, data=None):
        if code == E_DUPLICATE_AGENT_INSTANCE:
            return 30.0
        if code == E_AGENT_QUARANTINED and isinstance(data, dict):
            ms = data.get("retry_after_ms")
            if isinstance(ms, (int, float)) and ms > 0:
                return float(ms) / 1000.0
        if code == E_AUTH_FAILED:
            while self.base * (2 ** self.attempt) < self.cap:
                self.attempt += 1
            return self.cap
        return self.next_delay()

    def on_handshake_ok(self, now_mono):
        self._ok_at = now_mono

    def on_disconnect(self):
        self._ok_at = None

    def maybe_reset(self, now_mono):
        if self._ok_at is not None and (now_mono - self._ok_at) >= self.stable_reset_s:
            self.attempt = 0


class GatewayFailover(object):
    """Ordered gateway URL failover over (gateway_url + gateway_fallback_urls), driven by transport failures only.

    FAILOVER_THRESHOLD consecutive connect failures or pre-register_ack disconnects rotate to the next candidate
    (wrapping around). The choice is sticky: a healthy link never switches back. A register_ack or any auth_fail
    (E_AUTH_FAILED, E_FORBIDDEN, E_DUPLICATE_AGENT_INSTANCE, E_AGENT_QUARANTINED, ...) proves the endpoint is
    reachable and resets the streak, so business/auth rejections never trigger a failover.

    Only the first pass over the candidates during one outage is a fast switch (``fresh_switch()``): once every
    candidate failed (the whole gateway is down) rotation continues on the normal exponential backoff.
    """

    __slots__ = ("candidates", "idx", "streak", "threshold", "failovers", "last_switch", "switches_since_reachable")

    def __init__(self, candidates, threshold=FAILOVER_THRESHOLD):
        self.candidates = list(candidates)
        self.idx = 0
        self.streak = 0
        self.threshold = max(1, int(threshold))
        self.failovers = 0
        self.last_switch = None
        self.switches_since_reachable = 0

    def current(self):
        return self.candidates[self.idx]

    def current_url(self):
        return self.candidates[self.idx][0]

    def on_reachable(self):
        self.streak = 0
        self.switches_since_reachable = 0

    def fresh_switch(self):
        """True while the last switch went to a candidate not yet tried since the gateway was last reachable."""
        return 0 < self.switches_since_reachable < len(self.candidates)

    def on_failure(self, reason):
        """Count one transport failure; returns (from_url, to_url) when it switches, else None."""
        if len(self.candidates) <= 1:
            return None
        self.streak += 1
        if self.streak < self.threshold:
            return None
        prev = self.candidates[self.idx][0]
        self.idx = (self.idx + 1) % len(self.candidates)
        self.streak = 0
        self.failovers += 1
        self.switches_since_reachable += 1
        nxt = self.candidates[self.idx][0]
        self.last_switch = (prev, nxt, reason)
        return prev, nxt


_AMBIG = object()


def _merge_failover_alert(old_data, new_data):
    """Coalesce buffered TRANSPORT_FAILOVER alerts into one: first ``initial_from``, latest ``from``/``to``."""
    data = dict(new_data)
    if isinstance(old_data, dict):
        data["initial_from"] = old_data.get("initial_from", old_data.get("from"))
        data["switches"] = int(old_data.get("switches", 1)) + int(new_data.get("switches", 1))
    msg = "gateway transport failover %s -> %s (%d switches while offline)" % (
        data["initial_from"],
        data["to"],
        data["switches"],
    )
    return msg, data


class Conn(object):
    """Generational connection container: every connection owns its transport, scheduler, and writer (§5.2)."""

    __slots__ = (
        "gen",
        "transport",
        "sched",
        "sid",
        "live",
        "closed",
        "writer",
        "codec",
        "max_frame_bytes",
        "last_rx_mono",
        "session_id",
        "instance_gen",
        "acked",
        "started_mono",
    )

    def __init__(self, gen, transport, sched, max_frame_bytes):
        self.gen = gen
        self.transport = transport
        self.sched = sched
        self.sid = 0
        self.live = False
        self.closed = False
        self.writer = None
        self.codec = CODEC_JSON
        self.max_frame_bytes = int(max_frame_bytes)
        self.last_rx_mono = mono()
        self.session_id = ""
        self.instance_gen = 0
        self.acked = False
        self.started_mono = self.last_rx_mono


class AgentLink(object):
    """Manages Gateway connection lifecycle, reliable aseq RetxBuffer, LO quotes/state, and heartbeat."""

    def __init__(self, runtime, logger=None):
        self.rt = runtime
        self.log = logger if logger is not None else log
        self.config = runtime.config
        self.emit_lock = threading.Lock()
        self.retx = deque(maxlen=RETX_BUFFER_CAPACITY)
        self.aseq = 0
        self.acked_aseq = 0
        self.retx_overflow = False
        self.current = None
        self._addr_cache = {}
        self._active_transport = None
        self._active_conn = None

        self._gen_seq = 0
        self._stop_ev = threading.Event()
        self._hb_wake = threading.Event()
        self._backoff = AgentBackoff(
            base=self.config.reconnect_base_s,
            cap=self.config.reconnect_cap_s,
            stable_reset_s=self.config.reconnect_stable_reset_s,
        )
        self.failover = GatewayFailover(self.config.gateway_candidates)
        self._hb_interval_s = 1.0
        self._hb_timeout_s = 5.0
        self._last_cb_us = 0
        self._gil_lags = deque(maxlen=60)
        self._gil_alert_at = -1e9
        self._whole_filter_lock = threading.Lock()
        self._whole_filter = None
        self._whole_bare_map = {}
        self._whole_hook_keys = None
        self._bare_key_alert_at = -1e9
        self._auth_fail_code = None
        self._auth_fail_data = None
        self._on_connect_hook = None  # optional test hook
        self.on_whole_row = None  # resident: callback(sym, row, filtered) after bare-map + filter (pump thread)

        self.link_thread = None
        self.hb_thread = None
        self.all_writers = []

    def start(self):
        self.link_thread = threading.Thread(
            target=self._link_loop,
            name="qgw-link-%s" % self.config.agent_id,
            daemon=True,
        )
        self.hb_thread = threading.Thread(
            target=self._hb_loop,
            name="qgw-hb-%s" % self.config.agent_id,
            daemon=True,
        )
        self.link_thread.start()
        self.hb_thread.start()

    def begin_shutdown(self, reason="shutdown"):
        self._stop_ev.set()
        self._hb_wake.set()
        with self.emit_lock:
            conn = self.current
            active_conn = self._active_conn
            active_transport = self._active_transport
            self.current = None
            self._active_conn = None
            self._active_transport = None
            for c in (conn, active_conn):
                if c is not None:
                    c.live = False
                    c.sid = 0
        seen_conns = set()
        seen_transports = set()
        for c in (conn, active_conn):
            if c is not None and id(c) not in seen_conns:
                seen_conns.add(id(c))
                c.closed = True
                seen_transports.add(id(c.transport))
                c.transport.close(reason)
                c.sched.close()
        if active_transport is not None and id(active_transport) not in seen_transports:
            active_transport.close(reason)

    def ensure_link_thread_alive(self):
        """Called by qgw-hb to respawn qgw-link if it ever exited unexpectedly (Carbon P1-5)."""
        if self._stop_ev.is_set():
            return
        t = self.link_thread
        if t is not None and not t.is_alive():
            self.log.error("qgw-link thread died unexpectedly; respawning")
            nt = threading.Thread(
                target=self._link_loop,
                name="qgw-link-%s" % self.config.agent_id,
                daemon=True,
            )
            self.link_thread = nt
            nt.start()

    def aseq_head(self):
        with self.emit_lock:
            return self.aseq

    def is_current_live(self, conn):
        with self.emit_lock:
            return self.current is conn and conn.live and not conn.closed

    def set_whole_quote_filter(self, symbols_or_none):
        with self._whole_filter_lock:
            if symbols_or_none == self._whole_filter:
                return False
            if symbols_or_none is None:
                self._whole_filter = None
                self._whole_bare_map = {}
                self._whole_hook_keys = None
            else:
                filt = set(symbols_or_none)
                self._whole_filter = filt
                bare_map = {}
                for s in filt:
                    if "." in s:
                        b = s.split(".", 1)[0]
                        prev = bare_map.get(b)
                        if prev is None or prev == s:
                            bare_map[b] = s
                        else:
                            bare_map[b] = _AMBIG
                self._whole_bare_map = bare_map
                self._whole_hook_keys = (tuple(sorted(filt)) + tuple(sorted(
                    b for b, sym in bare_map.items() if sym is not _AMBIG and b not in filt
                ))) if len(filt) <= 256 else None
            return True

    def whole_hook_keys(self):
        """None means bulk merge; an empty tuple means no whole quote demand."""
        with self._whole_filter_lock:
            return self._whole_hook_keys

    def drop_quote_lo(self, symbols):
        # Serialized with push_lo (emit_quote_row) under emit_lock; lock order emit_lock -> sched lock.
        keys = ["q:" + s for s in symbols]
        with self.emit_lock:
            conn = self.current
            if conn is not None:
                conn.sched.drop_lo(keys)

    def request_disconnect(self, conn, reason):
        """Disconnect outside any agent lock to prevent emit_lock reentrancy deadlocks (§5.9)."""
        if conn is not None:
            conn.transport.close(reason)

    def emit_reliable(self, etype, payload_dict):
        """Emit reliable event (order_update / trade / order_error) with strict lock order emit_lock -> sched.cv."""
        self._last_cb_us = now_us()
        overflow_conn = None
        with self.emit_lock:
            self.aseq += 1
            seq = self.aseq
            if len(self.retx) == self.retx.maxlen and self.retx[0][0] > self.acked_aseq:
                self.retx_overflow = True
            entry = (seq, etype, payload_dict)
            self.retx.append(entry)
            conn = self.current
            if conn is not None and conn.live and not conn.closed:
                if not conn.sched.push_hi(("ev", entry), 1024):
                    overflow_conn = conn
        if overflow_conn is not None:
            self.request_disconnect(overflow_conn, "hi_overflow")

    def emit_state(self, etype, coalesce_key, payload_dict):
        """Emit LO state update (account_update / position_update); never assigned aseq or retx."""
        self._last_cb_us = now_us()
        with self.emit_lock:
            conn = self.current
            if conn is not None and conn.live and not conn.closed:
                conn.sched.push_lo(coalesce_key, (etype, payload_dict))

    def emit_quote_row(self, symbol, row):
        """Emit LO Level-1 quote row coalesced by symbol."""
        self._last_cb_us = now_us()
        with self.emit_lock:
            conn = self.current
            if conn is not None and conn.live and not conn.closed:
                conn.sched.push_lo("q:" + symbol, ("quote", row))

    def update_whole_quotes(self, data_dict):
        """Fast M-thread whole-market tick handoff (§5.9)."""
        self._last_cb_us = now_us()
        with self.emit_lock:
            conn = self.current
        if conn is not None and conn.live and not conn.closed:
            conn.sched.update_whole_inbox(data_dict)

    def emit_alert(self, code, msg="", level="WARNING", data=None):
        overflow_conn = None
        payload = {"code": code, "level": level, "msg": msg}
        if data is not None:
            payload["data"] = data
        with self.emit_lock:
            conn = self.current
            if conn is not None and conn.live and not conn.closed:
                if not conn.sched.push_hi(("ctrl", MSG_ALERT, payload), 512):
                    overflow_conn = conn
        if overflow_conn is not None:
            self.request_disconnect(overflow_conn, "hi_overflow")

    def enqueue_rpc_resp_bytes(self, conn, raw_bytes):
        """Enqueue pre-encoded rpc_resp bytes using exact byte length for HI backlog accounting (§5.9)."""
        if conn.closed:
            return
        ok = conn.sched.push_hi(("bytes", raw_bytes), len(raw_bytes))
        if not ok:
            self.request_disconnect(conn, "hi_overflow")

    def _make_transport(self):
        cfg = self.config
        _url, scheme, host, port, pipe_name = self.failover.current()
        if scheme == "tcp":
            return SyncTcpTransport(
                host,
                port,
                max_frame_bytes=PREAUTH_MAX_FRAME_BYTES,
                io_timeout_s=cfg.io_timeout_s,
                keepalive_idle_ms=cfg.keepalive_idle_ms,
                keepalive_interval_ms=cfg.keepalive_interval_ms,
                addr_cache=self._addr_cache,
                logger=self.rt.log.getChild("transport_tcp"),
            )
        if scheme == "npipe":
            return SyncNamedPipeTransport(
                pipe_name,
                max_frame_bytes=PREAUTH_MAX_FRAME_BYTES,
                io_timeout_s=cfg.io_timeout_s,
                logger=self.rt.log.getChild("transport_npipe"),
            )
        raise ConnectError("unsupported scheme: %s" % scheme)

    def note_transport_failure(self, reason):
        """Feed GatewayFailover and queue TRANSPORT_FAILOVER on a switch.

        Returns True only for a fast switch (first try of that candidate in this outage): the caller then retries
        at the backoff floor with a reset backoff. Once every candidate failed, rotation keeps the exponential
        backoff growing towards ``reconnect.cap_s`` instead of hammering a gateway that is down.
        """
        switched = self.failover.on_failure(reason)
        if switched is None:
            return False
        prev, nxt = switched
        fast = self.failover.fresh_switch()
        if fast:
            self._backoff.attempt = 0
        self.log.warning("gateway transport failover: %s -> %s (%s)", prev, nxt, reason)
        data = {
            "from": prev,
            "to": nxt,
            "initial_from": prev,
            "reason": str(reason)[:200],
            "failovers": self.failover.failovers,
            "switches": 1,
        }
        self.rt.queue_alert(
            "TRANSPORT_FAILOVER",
            msg="gateway transport failover %s -> %s" % (prev, nxt),
            level="INFO",
            data=data,
            merge=_merge_failover_alert,
        )
        return fast

    def _supported_codecs(self):
        out = []
        for c in self.config.codecs:
            if c == "msgpack" and not msgpack_available():
                continue
            out.append(c)
        if not out:
            out.append("json")
        return out

    def _build_register_envelope(self):
        with self.emit_lock:
            aseq_head = self.aseq
            retx_low = self.retx[0][0] if self.retx else aseq_head
            retx_overflow = self.retx_overflow
        caps = list(self.rt.backend.capabilities())
        if self.config.readonly_coalesce and "readonly_coalesce" not in caps:
            caps.append("readonly_coalesce")
        if (self.config.resident_driver == "timer" and not self.config.resident_blocking
                and "resident_timer" not in caps):
            caps.append("resident_timer")
        if "readonly_ttl" not in caps:
            caps.append("readonly_ttl")
        if msgpack_available() and "msgpack" not in caps:
            caps.append("msgpack")
        if self.config.account_type_in_callbacks and "account_type_in_callbacks" not in caps:
            caps.append("account_type_in_callbacks")
        return {
            "v": PROTOCOL_VERSION,
            "t": MSG_REGISTER,
            "id": 1,
            "ts_us": now_us(),
            "p": {
                "agent_id": self.config.agent_id,
                "provider": self.config.provider,
                "instance_id": self.rt.instance_id,
                "auth_token": self.config.auth_token,
                "accounts": list(self.config.accounts),
                "codecs": self._supported_codecs(),
                "agent_version": AGENT_VERSION,
                "py_version": py_version_str(),
                "dispatch_mode": self.config.dispatch_mode,
                "caps": caps,
                "missing_api": list(self.rt.missing_api),
                "aseq_head": aseq_head,
                "retx_low_aseq": retx_low,
                "retx_overflow": retx_overflow,
                "active_quote_subs": self.rt.snapshot_quote_subs(),
                "whole_quote_active": self.rt.whole_quote_sub_id is not None,
                "boot_us": self.rt.boot_us,
                "host": hostname(),
            },
        }

    def _link_loop(self):
        while not self._stop_ev.is_set():
            with self.emit_lock:
                self.current = None
                self._active_conn = None
                self._active_transport = None
            self._auth_fail_code = None
            self._auth_fail_data = None

            transport = None
            try:
                transport = self._make_transport()
                with self.emit_lock:
                    if self._stop_ev.is_set():
                        break
                    self._active_transport = transport
                transport.connect(timeout_s=min(5.0, self.config.io_timeout_s))
            except ConnectError as exc:
                with self.emit_lock:
                    if self._active_transport is transport:
                        self._active_transport = None
                if transport is not None:
                    transport.close("connect_failed")
                    if self._stop_ev.is_set() and hasattr(transport, "join_io"):
                        transport.join_io(0.5)
                if self._stop_ev.is_set():
                    # Local shutdown interrupted connect(): not a gateway failure.
                    break
                self.log.warning("connect failed: %s", exc)
                if self.note_transport_failure("connect: %s" % exc):
                    delay = self._backoff.floor
                else:
                    delay = self._backoff.next_delay()
                if self._stop_ev.wait(delay):
                    break
                continue
            except Exception as exc:
                with self.emit_lock:
                    if self._active_transport is transport:
                        self._active_transport = None
                if transport is not None:
                    transport.close("connect_error")
                    if self._stop_ev.is_set() and hasattr(transport, "join_io"):
                        transport.join_io(0.5)
                if self._stop_ev.is_set():
                    break
                self.log.exception("unexpected connect error: %s", exc)
                if self.note_transport_failure("connect: %s" % exc):
                    delay = self._backoff.floor
                else:
                    delay = self._backoff.next_delay()
                if self._stop_ev.wait(delay):
                    break
                continue

            self._gen_seq += 1
            gen = self._gen_seq
            sched = ThreadedDualPriorityScheduler(
                hi_max_bytes=self.config.hi_max_bytes,
                lo_max_keys=10000,
            )
            conn = Conn(gen, transport, sched, PREAUTH_MAX_FRAME_BYTES)

            stopping = False
            with self.emit_lock:
                if self._stop_ev.is_set():
                    stopping = True
                    if self._active_transport is transport:
                        self._active_transport = None
                else:
                    self._active_conn = conn
            if stopping:
                conn.closed = True
                transport.close("shutdown")
                sched.close()
                if hasattr(transport, "join_io"):
                    transport.join_io(0.5)
                break

            # Entire post-connect lifecycle inside try/finally so transport is always closed
            # and qgw-link never dies on unexpected errors (Carbon P1-5).
            try:
                reg_bytes = encode_envelope(self._build_register_envelope(), codec=CODEC_JSON)
                conn.sched.push_hi(("bytes", reg_bytes), len(reg_bytes))

                writer = threading.Thread(
                    target=self._writer_loop,
                    args=(conn,),
                    name="qgw-writer-%s-%d" % (self.config.agent_id, gen),
                    daemon=True,
                )
                conn.writer = writer
                self.all_writers.append(writer)
                if len(self.all_writers) > 16:
                    self.all_writers = [w for w in self.all_writers if w.is_alive()]
                writer.start()

                while not self._stop_ev.is_set() and not conn.closed:
                    raw = transport.recv_frame()
                    conn.last_rx_mono = mono()
                    try:
                        env, _codec = decode_envelope(raw)
                    except CodecError as exc:
                        self.log.warning("bad frame from gateway: %s", exc)
                        break

                    mtype = env.get("t")
                    if mtype == MSG_REGISTER_ACK:
                        self._handle_register_ack(conn, env)
                    elif mtype == MSG_AUTH_FAIL:
                        err = env.get("e") or {}
                        self._auth_fail_code = err.get("code", E_AUTH_FAILED)
                        self._auth_fail_data = err.get("data")
                        if self._auth_fail_code == E_DUPLICATE_AGENT_INSTANCE:
                            self.log.critical("duplicate agent instance rejected by gateway: %s", err)
                        else:
                            self.log.error("auth_fail from gateway: %s", err)
                        break
                    elif mtype == MSG_RPC_REQ:
                        self.rt.dispatcher.submit(conn, env)
                    elif mtype == MSG_EV_ACK:
                        p = env.get("p") or {}
                        self._advance_ack(p.get("aseq"))
                    elif mtype == MSG_HB:
                        p = env.get("p") or {}
                        self._advance_ack(p.get("ack_aseq"))
                    elif mtype == MSG_BYE:
                        self.log.info("received bye from gateway")
                        break
            except TransportClosed:
                pass
            except Exception:
                self.log.exception("link reader error on gen=%d", gen)
            finally:
                with self.emit_lock:
                    conn.live = False
                    conn.sid = 0
                    if self.current is conn:
                        self.current = None
                    if self._active_conn is conn:
                        self._active_conn = None
                    if self._active_transport is transport:
                        self._active_transport = None
                conn.closed = True
                transport.close("link_lost")
                sched.close()
                if self._stop_ev.is_set() and conn.writer is not None and conn.writer.is_alive():
                    conn.writer.join(1.0)
                if hasattr(transport, "join_io"):
                    transport.join_io(0.5)
                self.rt.dispatcher.on_conn_lost(gen)
                self._backoff.on_disconnect()

            if self._stop_ev.is_set():
                break
            if self._auth_fail_code is not None:
                self.failover.on_reachable()
                delay = self._backoff.delay_for_auth_error(self._auth_fail_code, self._auth_fail_data)
            elif not conn.acked and self.note_transport_failure("link lost before register_ack"):
                delay = self._backoff.floor
            else:
                delay = self._backoff.next_delay()
            if self._stop_ev.wait(delay):
                break

    def _handle_register_ack(self, conn, env):
        p = env.get("p") or {}
        conn.session_id = str(p.get("session_id", ""))
        conn.instance_gen = int(p.get("instance_gen", 0))
        conn.codec = str(p.get("codec", CODEC_JSON))
        if conn.codec == "msgpack" and not msgpack_available():
            conn.codec = CODEC_JSON
        max_fb = int(p.get("max_frame_bytes", self.config.max_frame_bytes))
        conn.max_frame_bytes = min(max_fb, self.config.max_frame_bytes)
        conn.transport.set_max_frame_bytes(conn.max_frame_bytes)
        self._hb_interval_s = max(0.1, int(p.get("hb_interval_ms", 1000)) / 1000.0)
        self._hb_timeout_s = max(0.5, int(p.get("hb_timeout_ms", 5000)) / 1000.0)

        last_aseq = int(p.get("last_aseq", 0))
        link_epoch = int(p.get("link_epoch", 0))

        # The ack proves this endpoint reachable even if replaying RetxBuffer overflows our own HI queue below:
        # that local overflow must not count as a transport failure (no failover, normal backoff).
        conn.acked = True
        self.failover.on_reachable()
        overflow = False
        with self.emit_lock:
            if last_aseq > self.acked_aseq:
                self.acked_aseq = last_aseq
            for entry in self.retx:
                if entry[0] > last_aseq:
                    if not conn.sched.push_hi(("ev", entry), 1024):
                        overflow = True
                        break
            if not overflow:
                conn.sid = link_epoch
                conn.live = True
                self.current = conn
        if overflow:
            self.request_disconnect(conn, "hi_overflow")
            return
        self._backoff.on_handshake_ok(mono())
        self._hb_wake.set()
        self.rt.flush_pending_alerts()
        if self._on_connect_hook is not None:
            try:
                self._on_connect_hook(conn)
            except Exception:
                pass

    def _advance_ack(self, aseq_val):
        if type(aseq_val) is int and aseq_val > 0:
            with self.emit_lock:
                if aseq_val > self.acked_aseq:
                    self.acked_aseq = aseq_val

    def _safe_encode_reliable(self, seq, etype, payload, codec):
        try:
            return encode_envelope(
                {
                    "v": PROTOCOL_VERSION,
                    "t": etype,
                    "aseq": seq,
                    "ts_us": now_us(),
                    "p": payload,
                },
                codec=codec,
            )
        except Exception as exc:
            # Downgrade un-encodable reliable event to minimal safe payload instead of looping disconnects (Opus P2-7)
            self.log.exception("reliable event encode failed (aseq=%d, t=%s); downgrading", seq, etype)
            safe_p = {}
            if isinstance(payload, dict):
                for k in (
                    "broker_account_id",
                    "account_type",
                    "order_sys_id",
                    "trade_id",
                    "exchange",
                    "instrument",
                    "symbol",
                    "status",
                    "price",
                    "volume",
                    "traded_volume",
                    "remark",
                    "err_msg",
                ):
                    if k in payload and isinstance(payload[k], (type(None), bool, int, float, str)):
                        safe_p[k] = payload[k]
            safe_p["raw"] = {"encode_error": repr(exc)[:300]}
            if etype == "order_error" and "err_msg" not in safe_p:
                safe_p["err_msg"] = "encode_error"
            return encode_envelope(
                {
                    "v": PROTOCOL_VERSION,
                    "t": etype,
                    "aseq": seq,
                    "ts_us": now_us(),
                    "p": safe_p,
                },
                codec=codec,
            )

    def encode_hi_item(self, conn, data):
        """Encode one HI scheduler item ("bytes" | "ev" | "ctrl") into payload bytes (None for unknown tags)."""
        tag = data[0]
        if tag == "bytes":
            return data[1]
        if tag == "ev":
            seq, etype, payload = data[1]
            return self._safe_encode_reliable(seq, etype, payload, conn.codec)
        if tag == "ctrl":
            mtype, payload = data[1], data[2]
            return encode_envelope(
                {"v": PROTOCOL_VERSION, "t": mtype, "ts_us": now_us(), "p": payload},
                codec=conn.codec,
            )
        return None

    def encode_quote_rows(self, conn, rows):
        return encode_envelope(
            {
                "v": PROTOCOL_VERSION,
                "t": MSG_QUOTE,
                "ts_us": now_us(),
                "p": {"f": QUOTE_ROW_FORMAT_V1, "rows": rows},
            },
            codec=conn.codec,
        )

    def encode_state(self, conn, data):
        etype, payload = data
        return encode_envelope(
            {"v": PROTOCOL_VERSION, "t": etype, "ts_us": now_us(), "p": payload},
            codec=conn.codec,
        )

    def _writer_loop(self, conn):
        try:
            while not conn.closed:
                kind, data = conn.sched.pop_next(max_lo_quotes=QUOTE_BATCH_MAX_ROWS, timeout_s=0.5)
                if kind is None:
                    continue
                if kind == "hi":
                    frame = self.encode_hi_item(conn, data)
                    if frame is None:
                        continue
                    conn.transport.send_frame(frame)
                elif kind == "whole":
                    self._flush_whole_batch(conn, data)
                elif kind == "lo_quotes":
                    conn.transport.send_frame(self.encode_quote_rows(conn, data))
                elif kind == "lo_state":
                    conn.transport.send_frame(self.encode_state(conn, data))
        except TransportClosed:
            pass
        except Exception:
            self.log.exception("writer loop error on gen=%d", conn.gen)
            conn.transport.close("writer_error")

    def whole_batch_payloads(self, conn, raw_dict):
        """Filter + normalize a whole-market tick batch into encoded quote payloads (<= 64 rows each)."""
        with self._whole_filter_lock:
            filt = self._whole_filter
            bare_map = self._whole_bare_map
        payloads = []
        rows = []
        for sym, tick in raw_dict.items():
            if "." not in sym:
                mapped = bare_map.get(sym) if bare_map else None
                if mapped is None or mapped is _AMBIG:
                    ambig = mapped is _AMBIG
                    now_m = mono()
                    if (now_m - self._bare_key_alert_at) >= 60.0:
                        self._bare_key_alert_at = now_m
                        self.emit_alert(
                            "WHOLE_QUOTE_BARE_KEY",
                            msg="%s bare whole quote key: %s"
                            % ("ambiguous" if ambig else "unmapped", str(sym)[:32]),
                            level="WARNING",
                            data={"key": str(sym)[:32], "ambiguous": ambig},
                        )
                    continue
                sym = mapped
            if filt is not None and sym not in filt:
                continue
            row = normalize_quote_row(sym, tick)
            if row is not None:
                cb = self.on_whole_row
                if cb is not None:
                    try:
                        cb(sym, row, filt is not None)
                    except Exception:
                        pass
                rows.append(row)
                if len(rows) >= QUOTE_BATCH_MAX_ROWS:
                    payloads.append(self.encode_quote_rows(conn, rows))
                    rows = []
        if rows:
            payloads.append(self.encode_quote_rows(conn, rows))
        return payloads

    def _flush_whole_batch(self, conn, raw_dict):
        for payload in self.whole_batch_payloads(conn, raw_dict):
            conn.transport.send_frame(payload)

    def whole_filter_symbols(self):
        """Explicit whole-quote filter symbols (empty when unfiltered full-market) for resident polling."""
        with self._whole_filter_lock:
            filt = self._whole_filter
        return sorted(filt) if filt else []

    def has_whole_filter(self):
        with self._whole_filter_lock:
            return bool(self._whole_filter)

    def build_hb_payload(self, disp_q, disp_busy_ms, gil_lag_p99_ms, degraded, extra=None):
        """Build the HbAgentDTO payload; caller must hold emit_lock."""
        payload = {
            "aseq_head": self.aseq,
            "retx_len": len(self.retx),
            "retx_overflow": self.retx_overflow,
            "disp_q": disp_q,
            "disp_busy_ms": disp_busy_ms,
            "gil_lag_p99_ms": gil_lag_p99_ms,
            "last_cb_us": self._last_cb_us,
            "mode": self.config.dispatch_mode,
            "degraded": degraded,
        }
        if extra:
            payload.update(extra)
        return payload

    def _gil_lag_p99(self):
        if not self._gil_lags:
            return 0.0
        ordered = sorted(self._gil_lags)
        idx = min(len(ordered) - 1, int(len(ordered) * 0.99))
        return round(ordered[idx], 3)

    def _hb_loop(self):
        while not self._stop_ev.is_set():
            interval = self._hb_interval_s
            t0 = mono()
            woke = self._hb_wake.wait(interval)
            if self._stop_ev.is_set():
                break
            if woke:
                self._hb_wake.clear()
                continue
            now_m = mono()
            lag_ms = max(0.0, (now_m - t0 - interval) * 1000.0)
            self._gil_lags.append(lag_ms)
            p99 = self._gil_lag_p99()
            if p99 > 20.0 and (now_m - self._gil_alert_at) >= 10.0:
                self._gil_alert_at = now_m
                self.emit_alert("GIL_LAG", msg="gil_lag_p99_ms=%.2f" % p99, data={"gil_lag_p99_ms": p99})

            self._backoff.maybe_reset(now_m)

            # Supervise dispatch and link threads (Opus / Carbon P1-5)
            self.rt.ensure_dispatch_thread_alive()
            self.ensure_link_thread_alive()

            slow_info, degraded = self.rt.dispatcher.check_watchdog()
            if slow_info is not None:
                self.emit_alert("DISPATCH_SLOW", msg="slow RPC %s" % slow_info["method"], data=slow_info)

            # Sample dispatcher stats OUTSIDE emit_lock to preserve strict lock order (Opus P2-6)
            disp_q = self.rt.dispatcher.queue_depth()
            disp_busy_ms = self.rt.dispatcher.busy_ms()

            timed_out_conn = None
            overflow_conn = None
            handshake_conn = None
            with self.emit_lock:
                conn = self.current
                if conn is not None and conn.live and not conn.closed:
                    if (now_m - conn.last_rx_mono) >= self._hb_timeout_s:
                        timed_out_conn = conn
                    else:
                        hb_payload = self.build_hb_payload(disp_q, disp_busy_ms, p99, degraded)
                        if not conn.sched.push_hi(("ctrl", MSG_HB, hb_payload), 512):
                            overflow_conn = conn
                pending = self._active_conn
                if pending is not None and not (pending is conn or pending.live or pending.acked or pending.closed):
                    # Connected but no register_ack (silent peer / blackholed stream): recv_frame() alone would
                    # wait forever and never reach the failover; mirrors the resident pump's handshake_timeout.
                    if (now_m - pending.started_mono) >= max(HANDSHAKE_TIMEOUT_S, self.config.io_timeout_s):
                        handshake_conn = pending

            if handshake_conn is not None:
                self.log.warning("gateway handshake timeout on gen=%d", handshake_conn.gen)
                self.request_disconnect(handshake_conn, "handshake_timeout")
            if timed_out_conn is not None:
                self.log.warning("gateway heartbeat timeout on gen=%d", timed_out_conn.gen)
                self.request_disconnect(timed_out_conn, "hb_timeout")
            elif overflow_conn is not None:
                self.request_disconnect(overflow_conn, "hi_overflow")
