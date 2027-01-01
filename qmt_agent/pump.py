# -*- coding: utf-8 -*-
"""Single-thread resident pump for big-QMT ``init()`` (Issue #4 + #5, Python 3.6, zero third-party deps).

Big-QMT only schedules the init thread reliably (host C++ holds the GIL for seconds, starving helper threads),
so everything runs on the resident pump thread that calls run_forever()/pump_once() or timer ticks:

- TCP sends and receives are pure socket calls; select is confined to connect completion. Incremental FrameDecoder,
  non-blocking OutboundBuffer with exact partial-send offsets;
- RPCs execute in place by priority (cancel > place > query > refdata > market data) with anti-starvation budgets;
- trade events: authoritative ``get_*_callback_cache`` drain every tick + opportunistic lock-free hook inbox;
- quotes: opportunistic hook inbox + hook-aware ``get_full_tick`` polling fallback with fingerprint dedup;
- zero self-created threads; process-level generation lease fencing (``sys._qgw_lease``).
"""

from collections import deque
import bisect
import errno
import logging
import threading
import time

from qmt_agent.codec import CODEC_JSON, CodecError, decode_envelope, encode_envelope
from qmt_agent.compat import mono
from qmt_agent.config import is_active_timer
from qmt_agent.constants import (
    E_AUTH_FAILED,
    E_DUPLICATE_AGENT_INSTANCE,
    E_QMT_API_UNAVAILABLE,
    MSG_AUTH_FAIL,
    MSG_BYE,
    MSG_EV_ACK,
    MSG_HB,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    PREAUTH_MAX_FRAME_BYTES,
)
from qmt_agent.driver import BLOCKING, LEAN, TIMER, BlockingDriver, pump_gate
from qmt_agent.framing import FrameDecoder, FrameError, TransportClosed
from qmt_agent.lease import is_lease_active
from qmt_agent.link import HANDSHAKE_TIMEOUT_S, Conn
from qmt_agent.methods import RpcError
from qmt_agent.normalize import normalize_quote_row
from qmt_agent.sched import OutboundBuffer
from qmt_agent.transport_tcp import is_numeric_address

log = logging.getLogger("qmt_agent.pump")

RECV_CHUNK_BYTES = 65536
MAX_RX_BYTES_PER_TICK = 2 * 1024 * 1024
MAX_TX_BYTES_PER_FLUSH = 2 * 1024 * 1024
TX_PENDING_TICK_S = 0.002
HOT_TICK_S = 0.020
WARM_TICK_S = 0.050
HOT_WINDOW_S = 5.0
BURST_OFFSETS_S = (0.015, 0.040, 0.100)
BURST_MAX_PENDING = 32
TRADE_RPCS = frozenset(("place_order", "cancel_order"))
PRIO_HI_MAX_ITEMS = 32
PRIO_HI_BUDGET_S = 0.100
PRIO_MID_MAX_ITEMS = 16
PRIO_MID_BUDGET_S = 0.040
HEAVY_DEFER_S = 0.200
HOOK_INBOX_MAX_PER_TICK = 2000
QUOTE_HOOK_SUPPRESS_S = 2.0
QUOTE_SHARD_SIZE = 100
QUOTE_POLL_BUDGET_S = 0.015
JITTER_WINDOW = 120
JITTER_ALERT_MS = 500.0
JITTER_ALERT_INTERVAL_S = 10.0
DISCONNECTED_SLICE_S = 0.2
CONNECT_POLL_S = 0.01
PREDECESSOR_SETTLE_S = 0.05
DUP_FAST_RETRY_S = 0.5
MAX_RX_BYTES_PER_TICK_TIMER = 256 * 1024
MAX_TX_BYTES_PER_TICK_TIMER = 256 * 1024
TIMER_CACHE_INTERVALS_S = (0.020, 0.050, 0.200)
TIMER_HEAVY_FORCE_S = 0.500
TIMER_TRADE_LIMIT = 100
TIMER_CACHE_LIMIT = 200
BLOCKING_GATE_RETRY_S = 0.005


def _blocking_idle_wait(wait_s):
    time.sleep(min(wait_s, DISCONNECTED_SLICE_S))


class ResidentPump(object):
    """Owns the gateway connection lifecycle and every periodic duty of a resident AgentRuntime."""

    def __init__(self, rt, logger=None):
        self.rt = rt
        self.log = logger if logger is not None else log
        self.link = rt.link
        self.dispatcher = rt.dispatcher
        self.config = rt.config
        self.conn = None
        self.transport = None
        self._connecting = None
        self._connect_deadline = None
        self.decoder = None
        self.conn_started_mono = 0.0
        self.backoff_until = 0.0
        self.next_hb_due = 0.0
        self.next_quote_poll = 0.0
        self.quote_shard_idx = 0
        self.quote_poll_disabled = False
        self.burst_due = []
        self.last_trade_rpc_mono = -1e9
        self.heavy_deferred_seq = None
        self.heavy_deferred_since = 0.0
        self.jitter_ms = deque(maxlen=JITTER_WINDOW)
        self.jitter_alert_at = -1e9
        self.max_rpc_ms = 0.0
        self.ticks = 0
        self.rpcs_executed = 0
        self.rx_bytes = 0
        self.dup_fast_retry_used = False
        self.last_disconnect_reason = None
        self.disconnects = 0
        self.running = False
        self.finalized = False
        self.exit_reason = None
        self.crashes = deque()
        self.gate_skips = 0
        self.reentry_skips = 0
        self.connect_not_before = 0.0
        self._select_missing_warned = False
        self._dns_warned = False
        self._rx_left = None
        self._tx_left = None
        self._timer_deadline = None
        self._timer_lean = False
        self._trade_left = TIMER_TRADE_LIMIT
        self._cache_left = TIMER_CACHE_LIMIT
        self._next_cache_drain = 0.0
        self._rx_eof = None
        self._exit_event = threading.Event()
        self._exit_event.set()

    # ---- lease & lifecycle ----

    def lease_active(self):
        rt = self.rt
        return is_lease_active(rt.config.agent_id, rt.lease_gen, rt)

    def _lease_exit_reason(self):
        return "stopped" if self.rt._stopping else "superseded"

    def wait_exit(self, timeout_s):
        return self._exit_event.wait(timeout_s)

    def run_forever(self):
        return BlockingDriver(self).run_forever()

    def finalize(self):
        BlockingDriver(self).finalize()

    # ---- one pump tick ----

    def pump_once(self, timeout_s=None, idle_on_gate_miss=False):
        """Run one pump tick; ``timeout_s`` caps the receive wait (0.0 = never block). False once lease is lost."""
        with pump_gate(self) as entered:
            if entered:
                return self.step(None, BLOCKING, timeout_s)
        # Only the blocking driver's own loop backs off. Manual and timer callers return immediately.
        if idle_on_gate_miss and self.lease_active():
            _blocking_idle_wait(min(self.config.pump_interval_s, BLOCKING_GATE_RETRY_S))
        return self.lease_active()

    def step(self, deadline, profile, max_wait_s):
        """Advance I/O and host work once. Driver owns the gate and the timer deadline."""
        if not self.lease_active():
            if self.exit_reason is None:
                self.exit_reason = self._lease_exit_reason()
            return False
        self.ticks += 1
        if profile in (TIMER, LEAN):
            return self._step_timer(deadline, profile)
        if profile != BLOCKING:
            raise ValueError("unknown resident pump profile: %r" % (profile,))
        max_wait = self.config.pump_interval_s if max_wait_s is None else max(0.0, float(max_wait_s))

        if self.conn is None and self._connect_due():
            if self.config.connect_mode == "nonblocking":
                self._connect_step()
            else:
                self._try_connect()
            if not self.lease_active():
                return False

        wait_s = self._compute_recv_wait_s(mono(), max_wait)
        if self.conn is not None:
            self._rx(wait_s, True)
        elif wait_s > 0:
            _blocking_idle_wait(wait_s)
        if not self.lease_active():
            return False

        self._process_frames()
        if not self.lease_active():
            return False
        self._check_liveness_and_hb()
        self._flush()
        self._run_rpcs()
        self._drain_trade_events()
        self._drain_hook_quotes()
        self._poll_quotes_fallback()
        # O(1) in-memory: must run every tick, otherwise a deferred heavy RPC would leave alerts pending and
        # _compute_recv_wait_s would spin at 0ms for the whole deferral window.
        self.rt.flush_deferred_alerts()
        if self.dispatcher.peek_resident() is None:
            self.rt.resident_chores()
        self._flush(max_whole_items=256)
        return True

    def _step_timer(self, deadline, profile):
        self._rx_left = MAX_RX_BYTES_PER_TICK_TIMER
        self._tx_left = MAX_TX_BYTES_PER_TICK_TIMER
        self._timer_deadline = deadline
        lean = self._timer_lean = profile == LEAN
        self._trade_left = TIMER_TRADE_LIMIT
        self._cache_left = TIMER_CACHE_LIMIT
        try:
            if self.conn is None and self._connect_due():
                self._connect_step()
            if not self.lease_active():
                return False
            if self.conn is not None:
                self._rx(0.0, False)
            self._process_frames()
            if not self.lease_active():
                return False
            self._check_liveness_and_hb()
            self._flush()
            self._run_timer_rpcs(deadline, lean)
            if not self.lease_active():
                return False
            self._drain_timer_trade(deadline, lean)
            if not lean and mono() < deadline:
                self._drain_hook_quotes(200, min(deadline, mono() + 0.002))
                if mono() < deadline:
                    self._poll_quotes_fallback(deadline, self.rt.driver.throttled)
            self.rt.flush_deferred_alerts()
            if (not lean and mono() < deadline and mono() >= self.rt._hot_until_mono
                    and self.dispatcher.peek_resident() is None):
                self.rt.resident_chores(deadline=deadline, throttled=self.rt.driver.throttled)
            self._flush(max_whole_items=256 if not lean and mono() < deadline else 0)
            return self.lease_active()
        finally:
            self._rx_left = self._tx_left = self._timer_deadline = None
            self._timer_lean = False

    def _run_timer_rpcs(self, deadline, lean):
        disp = self.dispatcher
        hi = mid = heavy = 0
        forced = self.heavy_deferred_seq
        force_due = forced is not None and mono() - self.heavy_deferred_since >= TIMER_HEAVY_FORCE_S
        while self.lease_active():
            item = disp.peek_resident()
            now = mono()
            if item is None:
                self.heavy_deferred_seq = None
                break
            guarantee = item.prio <= 1 and hi == 0
            if not guarantee and not lean and force_due:
                force_due = False
                item = disp.pop_resident(seq=forced)
                self.heavy_deferred_seq = None
                if item is None:
                    continue
            else:
                prio = item.prio
                if prio <= 1:
                    if hi >= (1 if lean else 8) or (hi and now >= deadline):
                        break
                elif not lean and prio == 2:
                    if mid >= 4 or now >= deadline:
                        break
                elif not lean:
                    if heavy:
                        break
                    can_start = (deadline - now >= self.config.tick_heavy_min_ms / 1000.0
                                 and now < deadline and now - self.last_trade_rpc_mono >= HEAVY_DEFER_S)
                    if not can_start:
                        self._note_heavy_deferral(item, now)
                        break
                else:
                    break
                item = disp.pop_resident()
                if item is None:
                    break
            if self.heavy_deferred_seq == item.seq:
                self.heavy_deferred_seq = None
            if not self._execute_rpc(item):
                continue
            prio = item.prio
            hi += prio <= 1
            mid += prio == 2
            heavy += prio >= 3
            if not self.lease_active():
                break
            self._flush()
            if item.spec.name in TRADE_RPCS:
                self._mark_hot(mono(), item)
                self._drain_timer_trade(deadline, lean, inline=True)
                self._rx_poll()
                self._flush()
        if not lean and not heavy and self.heavy_deferred_seq is None:
            pending_heavy = disp.peek_resident(min_prio=3)
            if pending_heavy is not None:
                self._note_heavy_deferral(pending_heavy, mono())

    def _note_heavy_deferral(self, item, now):
        if self.heavy_deferred_seq != item.seq:
            self.heavy_deferred_seq = item.seq
            self.heavy_deferred_since = now

    def _drain_timer_trade(self, deadline, lean, inline=False):
        rt = self.rt
        now = mono()
        while self.burst_due and self.burst_due[0] <= now:
            self.burst_due.pop(0)
        self._trade_left -= rt.process_hook_inbox(self._trade_left, deadline=deadline)
        if not inline and not lean and mono() < deadline:
            rt.process_state_inbox(50, deadline)
        if lean or mono() >= deadline or not self.lease_active():
            return
        if rt.config.trade_callback_mode in ("hybrid", "cache_poll"):
            if self._cache_left and (rt._hook_dirty or rt._cb_backlog or now >= self._next_cache_drain):
                rt._hook_dirty = False
                hot, warm, idle = TIMER_CACHE_INTERVALS_S
                interval = hot if now < rt._hot_until_mono else (warm if rt.has_warm_orders(now) else idle)
                self._next_cache_drain = now + interval
                drained = rt._guard("drain_cb_cache", lambda: rt._drain_trade_callback_caches(
                    max_items=self._cache_left, deadline=deadline
                ))
                if isinstance(drained, int):
                    self._cache_left -= drained
        else:
            rt._hook_dirty = False
        if not inline and mono() < deadline and rt.pull is not None and self.conn is not None and self.conn.live:
            rt._guard("trade_pull", lambda: rt.pull.maybe_pull(max_accounts=1))

    def apply_starvation_credit(self, credit_s):
        """Pause only clocks that measure the pump's own progress."""
        if credit_s <= 0:
            return
        if self._connecting is not None and self._connect_deadline is not None:
            self._connect_deadline += credit_s
            self._connecting.extend_connect_deadline(credit_s)
        conn = self.conn
        if conn is not None:
            if not conn.live:
                self.conn_started_mono += credit_s
            conn.last_rx_mono += credit_s
            if self.decoder is not None and self.decoder.partial_since is not None:
                self.decoder.partial_since += credit_s
            if conn.sched.tx_stalled_since is not None:
                conn.sched.tx_stalled_since += credit_s

    def _connect_due(self):
        pred = self.rt._predecessor_shutdown_mono
        if pred is not None:
            self.rt._predecessor_shutdown_mono = None
            self.connect_not_before = pred + PREDECESSOR_SETTLE_S
        return mono() >= max(self.backoff_until, self.connect_not_before)

    def _warn_hostname(self):
        if self._dns_warned:
            return
        host = self.link.failover.current()[2]
        if not is_numeric_address(host):
            self._dns_warned = True
            self.log.warning("timer TCP hostname resolution may block; use a numeric IP such as 127.0.0.1")

    # ---- connection management ----

    def _try_connect(self):
        link = self.link
        if link._stop_ev.is_set() or not self.lease_active():
            return
        transport = None
        try:
            transport = self._open_transport()
            if transport is None:
                return
            transport.connect(timeout_s=min(1.0, self.config.io_timeout_s))
        except Exception as exc:
            self._connect_failed(transport, exc)
            return
        self._finish_connect(transport)

    def _open_transport(self):
        link = self.link
        transport = link._make_transport()
        with link.emit_lock:
            stopping = link._stop_ev.is_set() or not self.lease_active()
            if not stopping:
                link._active_transport = transport
        if stopping:
            transport.close("shutdown")
            return None
        return transport

    def _connect_step(self):
        """Advance one explicit nonblocking connection attempt, before the existing handshake."""
        transport = self._connecting
        try:
            if transport is None:
                transport = self._open_transport()
                if transport is None:
                    return
                if self._timer_deadline is not None and self.link.failover.current()[1] == "tcp":
                    self._warn_hostname()
                self._connecting = transport
                self._connect_deadline = mono() + self.config.connect_timeout_s
                transport.begin_connect(self._connect_deadline)
            if transport.poll_connect() == "pending":
                return
        except Exception as exc:
            self._connect_failed(transport, exc)
            return
        self._connecting = None
        self._connect_deadline = None
        self._finish_connect(transport)

    def _close_connecting(self, transport, reason):
        self._connecting = None
        self._connect_deadline = None
        with self.link.emit_lock:
            if self.link._active_transport is transport:
                self.link._active_transport = None
        if transport is not None:
            transport.close(reason)

    def _connect_failed(self, transport, exc):
        self._close_connecting(transport, "connect_failed")
        link = self.link
        if link._stop_ev.is_set() or not self.lease_active():
            return
        if getattr(exc, "errno", None) == errno.ENOSYS and not self._select_missing_warned:
            self._select_missing_warned = True
            self.log.critical("TCP nonblocking connect unavailable: select module missing; use npipe://")
        self.log.warning("connect failed: %s", exc)
        if link.note_transport_failure("connect: %s" % exc):
            delay = link._backoff.floor
        else:
            delay = link._backoff.next_delay()
        self.backoff_until = mono() + delay

    def _finish_connect(self, transport):
        link = self.link
        link._gen_seq += 1
        sched = OutboundBuffer(hi_max_bytes=self.config.hi_max_bytes, lo_max_keys=10000)
        conn = Conn(link._gen_seq, transport, sched, PREAUTH_MAX_FRAME_BYTES)
        with link.emit_lock:
            stopping = link._stop_ev.is_set() or not self.lease_active()
            if stopping:
                if link._active_transport is transport:
                    link._active_transport = None
            else:
                link._active_conn = conn
        if stopping:
            conn.closed = True
            transport.close("shutdown")
            sched.reset_owner()
            return
        link._auth_fail_code = None
        link._auth_fail_data = None
        self.conn = conn
        self.transport = transport
        self.decoder = FrameDecoder(PREAUTH_MAX_FRAME_BYTES)
        self._rx_eof = None
        self.conn_started_mono = mono()
        reg_bytes = encode_envelope(link._build_register_envelope(), codec=CODEC_JSON)
        sched.push_hi(("bytes", reg_bytes), len(reg_bytes))
        self._flush()

    def _disconnect(self, reason, quiet=False):
        conn = self.conn
        transport = self.transport
        if conn is None:
            if self._connecting is not None:
                self._close_connecting(self._connecting, reason)
            return
        link = self.link
        self.last_disconnect_reason = reason
        self.disconnects += 1
        with link.emit_lock:
            conn.live = False
            conn.sid = 0
            if link.current is conn:
                link.current = None
            if link._active_conn is conn:
                link._active_conn = None
            if link._active_transport is transport:
                link._active_transport = None
        with self.rt._quote_subs_lock:
            self.rt._whole_latest.clear()
        conn.closed = True
        self.conn = None
        self.transport = None
        self.decoder = None
        self._rx_eof = None
        transport.close(reason)
        conn.sched.reset_owner()
        self.dispatcher.on_conn_lost(conn.gen)
        link._backoff.on_disconnect()
        if quiet:
            return
        code = link._auth_fail_code
        if code is not None:
            link.failover.on_reachable()
            delay = link._backoff.delay_for_auth_error(code, link._auth_fail_data)
            fast_ok = self.rt._replaced_local_predecessor and not self.dup_fast_retry_used
            if code == E_DUPLICATE_AGENT_INSTANCE and fast_ok:
                # Gateway may still see our just-superseded local predecessor: retry fast once, not 30s.
                self.dup_fast_retry_used = True
                delay = DUP_FAST_RETRY_S
        elif not conn.acked and not link._stop_ev.is_set() and link.note_transport_failure(reason):
            delay = link._backoff.floor
        else:
            delay = link._backoff.next_delay()
        self.backoff_until = mono() + delay
        self.log.warning("gateway link gen=%d lost (%s); reconnect in %.2fs", conn.gen, reason, delay)

    # ---- receive path ----

    def _compute_recv_wait_s(self, now, max_wait):
        rt = self.rt
        root = self.dispatcher.peek_resident()
        deadlines = []
        if root is not None:
            if root.prio >= 3 and root.seq == self.heavy_deferred_seq:
                deadlines.append(self.heavy_deferred_since + HEAVY_DEFER_S - now)
            else:
                return 0.0
        if (rt._hook_inbox or rt._hook_quote_inbox or rt._whole_latest
                or rt._cb_backlog or rt._hook_dirty or rt._deferred_alerts):
            return 0.0
        conn = self.conn
        if conn is not None and conn.sched.has_pending():
            base = TX_PENDING_TICK_S
        elif now < rt._hot_until_mono or self.burst_due:
            base = HOT_TICK_S
        elif rt.has_warm_orders(now):
            base = WARM_TICK_S
        else:
            base = self.config.pump_interval_s
        deadlines.append(base)
        if self.burst_due:
            deadlines.append(self.burst_due[0] - now)
        if conn is None:
            if self._connect_deadline is None:
                deadlines.append(max(self.backoff_until, self.connect_not_before) - now)
            else:
                deadlines.append(min(CONNECT_POLL_S, self._connect_deadline - now))
        else:
            if conn.live:
                deadlines.append(self.next_hb_due - now)
                if self._quote_poll_wanted():
                    deadlines.append(self.next_quote_poll - now)
                pull = rt.pull
                if pull is not None:
                    due = pull.next_due()
                    if due is not None:
                        deadlines.append(due - now)
            dec = self.decoder
            if dec is not None and dec.has_partial() and dec.partial_since is not None:
                # Wake in time to enforce partial_frame_timeout even when pump_interval_s > io_timeout_s.
                deadlines.append(dec.partial_since + self.config.io_timeout_s - now)
        dl = rt.downloader
        if root is None and dl is not None:
            # Download steps only run in chores (heap empty); a due step must not force 0ms waits while a heavy
            # RPC is deferred, otherwise the pump would busy-spin for the whole deferral window.
            due = dl.next_main_step_due()
            if due is not None:
                deadlines.append(due - now)
        return max(0.0, min(min(deadlines), max_wait))

    def _record_jitter(self, jitter_ms):
        self.jitter_ms.append(jitter_ms)

    def jitter_p99(self):
        if not self.jitter_ms:
            return 0.0
        ordered = sorted(self.jitter_ms)
        idx = min(len(ordered) - 1, int(len(ordered) * 0.99))
        return round(ordered[idx], 3)

    def _rx(self, wait_s, record_jitter):
        transport = self.transport
        decoder = self.decoder
        t0 = mono()
        timer = self._rx_left is not None
        limit = self._rx_left if timer else MAX_RX_BYTES_PER_TICK
        if not limit:
            return
        try:
            chunk = transport.recv_some(wait_s, min(RECV_CHUNK_BYTES, limit))
        except TransportClosed as exc:
            self._rx_eof = "recv: %s" % exc
            return
        if chunk is None:
            if record_jitter and wait_s > 0:
                self._record_jitter(max(0.0, (mono() - t0 - wait_s) * 1000.0))
            return
        total = len(chunk)
        decoder.feed(chunk)
        while total < limit and (not timer or mono() < self._timer_deadline):
            try:
                size = min(RECV_CHUNK_BYTES, limit - total) if timer else RECV_CHUNK_BYTES
                chunk = transport.recv_some(0.0, size)
            except TransportClosed as exc:
                self._rx_eof = "recv: %s" % exc
                break
            if chunk is None:
                break
            total += len(chunk)
            decoder.feed(chunk)
        if timer:
            self._rx_left -= total
        self.rx_bytes += total
        if self.conn is not None:
            self.conn.last_rx_mono = mono()

    def _rx_poll(self):
        """Fast non-blocking drain between RPCs so a cancel arriving mid-burst can jump the queue."""
        if self.conn is None:
            return
        if self._timer_deadline is not None and mono() >= self._timer_deadline:
            return
        self._rx(0.0, False)
        self._process_frames()

    def _process_frames(self):
        link = self.link
        while self.conn is not None:
            conn = self.conn
            try:
                payload = self.decoder.pop_frame()
            except FrameError as exc:
                self.log.warning("bad frame from gateway: %s", exc)
                self._disconnect("bad_frame")
                return
            if payload is None:
                break
            try:
                env, _codec = decode_envelope(payload)
            except CodecError as exc:
                self.log.warning("bad frame from gateway: %s", exc)
                self._disconnect("bad_frame")
                return
            mtype = env.get("t")
            if mtype == MSG_RPC_REQ:
                if not self.lease_active():
                    # Superseded/stopped: never answer (incl. the gateway's duplicate-probe sys.ping).
                    return
                self.dispatcher.submit(conn, env)
            elif mtype == MSG_REGISTER_ACK:
                link._handle_register_ack(conn, env)
                self.decoder.set_max_frame_bytes(conn.max_frame_bytes)
                if conn.live:
                    now = mono()
                    self.rt._last_emitted_quote_row.clear()
                    self.next_hb_due = now + link._hb_interval_s
                    self.next_quote_poll = now
            elif mtype == MSG_EV_ACK:
                link._advance_ack((env.get("p") or {}).get("aseq"))
            elif mtype == MSG_HB:
                link._advance_ack((env.get("p") or {}).get("ack_aseq"))
            elif mtype == MSG_AUTH_FAIL:
                err = env.get("e") or {}
                link._auth_fail_code = err.get("code", E_AUTH_FAILED)
                link._auth_fail_data = err.get("data")
                if link._auth_fail_code == E_DUPLICATE_AGENT_INSTANCE:
                    self.log.critical("duplicate agent instance rejected by gateway: %s", err)
                else:
                    self.log.error("auth_fail from gateway: %s", err)
                self._disconnect("auth_fail")
                return
            elif mtype == MSG_BYE:
                self.log.info("received bye from gateway")
                self._disconnect("bye")
                return
        if self._rx_eof is not None and self.conn is not None:
            self._disconnect(self._rx_eof)

    # ---- liveness, heartbeat, flush ----

    def _check_liveness_and_hb(self):
        conn = self.conn
        if conn is None:
            return
        now = mono()
        dec = self.decoder
        stalled_for = (now - dec.partial_since) if (dec.has_partial() and dec.partial_since is not None) else 0.0
        if stalled_for >= self.config.io_timeout_s:
            self.log.warning("partial frame stalled %.2fs on gen=%d", stalled_for, conn.gen)
            self._disconnect("partial_frame_timeout")
            return
        if conn.live:
            if (now - conn.last_rx_mono) >= self.link._hb_timeout_s:
                self.log.warning("gateway heartbeat timeout on gen=%d", conn.gen)
                self._disconnect("hb_timeout")
                return
            if now >= self.next_hb_due:
                self._send_hb(conn, now)
        elif (now - self.conn_started_mono) >= max(HANDSHAKE_TIMEOUT_S, self.config.io_timeout_s):
            self._disconnect("handshake_timeout")
            return
        self.link._backoff.maybe_reset(now)

    def _send_hb(self, conn, now):
        link = self.link
        p99 = self.jitter_p99()
        extra = {"pump_jitter_p99_ms": p99}
        timer = is_active_timer(self.config)
        if timer:
            p99, extra = self.rt.driver.hb_metrics()
        disp_q = self.dispatcher.queue_depth()
        busy_ms = int(self.max_rpc_ms)
        ok = True
        with link.emit_lock:
            if link.current is conn and conn.live and not conn.closed:
                payload = link.build_hb_payload(disp_q, busy_ms, p99, False, extra=extra)
                ok = conn.sched.push_hi(("ctrl", MSG_HB, payload), 512)
        self.max_rpc_ms = 0.0
        self.next_hb_due = now + link._hb_interval_s
        if not ok:
            link.request_disconnect(conn, "hi_overflow")
        if not timer and p99 > JITTER_ALERT_MS and (now - self.jitter_alert_at) >= JITTER_ALERT_INTERVAL_S:
            self.jitter_alert_at = now
            link.emit_alert("PUMP_JITTER", msg="pump_jitter_p99_ms=%.2f" % p99, data={"pump_jitter_p99_ms": p99})

    def _flush(self, max_whole_items=0):
        conn = self.conn
        if conn is None or self._tx_left == 0:
            return
        try:
            sent = conn.sched.flush_nonblocking(
                self.transport,
                self.link,
                conn,
                mono(),
                self.config.io_timeout_s,
                MAX_TX_BYTES_PER_FLUSH if self._tx_left is None else self._tx_left,
                max_whole_items=max_whole_items,
                **({"strict_byte_limit": True, "allow_low": not self._timer_lean} if self._tx_left is not None else {}),
            )
            if self._tx_left is not None:
                self._tx_left -= sent
        except TransportClosed as exc:
            self._disconnect("send: %s" % exc)
        except Exception:
            self.log.exception("outbound encode/flush failed on gen=%d", conn.gen)
            self._disconnect("writer_error")

    # ---- RPC execution ----

    def _defer_heavy(self, item, now):
        recent_trade = (now - self.last_trade_rpc_mono) < HEAVY_DEFER_S
        burst_now = bool(self.burst_due) and self.burst_due[0] <= now
        if not (recent_trade or burst_now):
            self.heavy_deferred_seq = None
            return False
        if self.heavy_deferred_seq != item.seq:
            self.heavy_deferred_seq = item.seq
            self.heavy_deferred_since = now
            return True
        return (now - self.heavy_deferred_since) < HEAVY_DEFER_S

    def _mark_hot(self, now, item=None):
        rt = self.rt
        self.last_trade_rpc_mono = now
        if now + HOT_WINDOW_S > rt._hot_until_mono:
            rt._hot_until_mono = now + HOT_WINDOW_S
        for off in BURST_OFFSETS_S:
            bisect.insort(self.burst_due, now + off)
        if len(self.burst_due) > BURST_MAX_PENDING:
            del self.burst_due[: len(self.burst_due) - BURST_MAX_PENDING]
        pull = rt.pull
        if pull is not None:
            pull.on_trade_rpc(item.params if item is not None else None, now, HOT_WINDOW_S)

    def _run_rpcs(self):
        disp = self.dispatcher
        t_start = mono()
        t_mid_start = None
        n_hi = 0
        n_mid = 0
        n_heavy = 0
        while self.lease_active():
            item = disp.peek_resident()
            if item is None:
                break
            prio = item.prio
            now = mono()
            if prio <= 1:
                if n_hi >= PRIO_HI_MAX_ITEMS or (now - t_start) >= PRIO_HI_BUDGET_S:
                    break
            elif prio == 2:
                if t_mid_start is None:
                    t_mid_start = now
                if n_mid >= PRIO_MID_MAX_ITEMS or (now - t_mid_start) >= PRIO_MID_BUDGET_S:
                    break
            else:
                if n_heavy >= 1 or self._defer_heavy(item, now):
                    break
            item = disp.pop_resident()
            if item is None:
                break
            if prio >= 3:
                self.heavy_deferred_seq = None
            if not self._execute_rpc(item):
                continue
            if prio <= 1:
                n_hi += 1
            elif prio == 2:
                n_mid += 1
            else:
                n_heavy += 1
            self._flush()
            if item.spec.name in TRADE_RPCS:
                self._mark_hot(mono(), item)
                self._drain_trade_events(allow_pull=False)
                self._flush()
                self._rx_poll()
                self._flush()

    def _execute_rpc(self, item):
        elapsed_ms = self.dispatcher.execute_resident(item)
        if item.cancelled:
            return False
        self.rpcs_executed += 1
        self.max_rpc_ms = max(self.max_rpc_ms, elapsed_ms)
        if elapsed_ms >= self.config.dispatch_slow_ms:
            self.link.emit_alert(
                "DISPATCH_SLOW",
                msg="slow RPC %s" % item.spec.name,
                data={"method": item.spec.name, "slot": "resident", "elapsed_ms": int(elapsed_ms)},
            )
            self.log.warning("slow rpc %s req_id=%s elapsed=%.1fms", item.spec.name, item.req_id, elapsed_ms)
        return True

    # ---- trade events ----

    def _drain_trade_events(self, allow_pull=True):
        """``allow_pull=False`` (inline after a trade RPC) drains only hook/cache: the pull-diff runs from the
        pump_once() main path on its own timers, never inside the prio-0 RPC loop."""
        rt = self.rt
        now = mono()
        while self.burst_due and self.burst_due[0] <= now:
            self.burst_due.pop(0)
        rt.process_hook_inbox(HOOK_INBOX_MAX_PER_TICK)
        if rt.config.trade_callback_mode in ("hybrid", "cache_poll"):
            rt._hook_dirty = False
            rt._guard("drain_cb_cache", rt._drain_trade_callback_caches)
        else:
            rt._hook_dirty = False
        # Push sources first, then the pull-diff (own timers, paused while the link is not live: no RetxBuffer
        # growth offline; the same instance resumes from its baseline after reconnect, never re-seeds).
        pull = rt.pull
        conn = self.conn
        if allow_pull and pull is not None and conn is not None and conn.live:
            rt._guard("trade_pull", pull.maybe_pull)

    # ---- quotes ----

    def _drain_hook_quotes(self, max_items=HOOK_INBOX_MAX_PER_TICK, deadline=None):
        rt = self.rt
        inbox = rt._hook_quote_inbox
        n = 0
        while inbox and n < max_items and (deadline is None or mono() < deadline):
            try:
                sym, gen, row, t_hook = inbox.popleft()
            except IndexError:
                break
            n += 1
            if sym in rt.quote_subs and rt._quote_gen.get(sym) == gen:
                rt._last_hook_quote_mono[sym] = t_hook
                self.emit_quote_if_changed(sym, row)
        conn = self.conn
        if (conn is not None and conn.live and not conn.closed
                and (deadline is None or mono() < deadline)):
            whole = rt.take_whole_latest(256)
            if whole:
                self.link.update_whole_quotes(whole)

    def emit_quote_if_changed(self, sym, row):
        """Ship ``row`` unless its fingerprint (everything but the symbol) equals the last emitted one."""
        conn = self.conn
        if conn is None or not conn.live:
            return False
        fp = row[1:]
        prev = self.rt._last_emitted_quote_row.get(sym)
        if prev is not None and prev == fp:
            return False
        self.rt._last_emitted_quote_row[sym] = fp
        self.link.emit_quote_row(sym, row)
        return True

    def _quote_poll_wanted(self):
        if self.quote_poll_disabled:
            return False
        rt = self.rt
        return bool(rt.quote_subs) or (rt.whole_quote_sub_id is not None and self.link.has_whole_filter())

    def _poll_quotes_fallback(self, deadline=None, throttled=False):
        conn = self.conn
        if conn is None or not conn.live or self.quote_poll_disabled:
            return
        now = mono()
        if now < self.next_quote_poll:
            return
        self.next_quote_poll = now + self.config.quote_poll_interval_s * (2 if throttled else 1)
        rt = self.rt
        with rt._quote_subs_lock:
            syms = set(rt.quote_subs.keys())
            whole_active = rt.whole_quote_sub_id is not None
        if whole_active:
            syms.update(self.link.whole_filter_symbols())
        if not syms:
            return
        last_hook = rt._last_hook_quote_mono
        cands = [s for s in sorted(syms) if (now - last_hook.get(s, -1e9)) >= QUOTE_HOOK_SUPPRESS_S]
        if not cands:
            return
        n = len(cands)
        start = self.quote_shard_idx % n
        polled = 0
        t0 = mono()
        local_deadline = t0 + QUOTE_POLL_BUDGET_S if deadline is None else min(deadline, t0 + 0.002)
        while polled < n and (deadline is None or mono() < local_deadline):
            take = min(QUOTE_SHARD_SIZE if deadline is None else 25, n - polled)
            batch = [cands[(start + polled + i) % n] for i in range(take)]
            polled += take
            try:
                ticks = rt.backend.get_full_tick(batch)
            except RpcError as exc:
                if exc.code == E_QMT_API_UNAVAILABLE:
                    self.quote_poll_disabled = True
                    self.log.warning("get_full_tick unavailable; quote polling fallback disabled")
                    return
                self.log.debug("get_full_tick poll failed: %s", exc.msg)
                break
            except Exception:
                self.log.debug("get_full_tick poll failed", exc_info=True)
                break
            if isinstance(ticks, dict):
                for sym in batch:
                    tick = ticks.get(sym)
                    if isinstance(tick, dict):
                        row = normalize_quote_row(sym, tick)
                        if row is not None:
                            self.emit_quote_if_changed(sym, row)
            if deadline is not None or mono() >= local_deadline:
                break
        self.quote_shard_idx = (start + polled) % n

    def stats(self):
        return {
            "ticks": self.ticks,
            "rpcs_executed": self.rpcs_executed,
            "pump_jitter_p99_ms": (self.rt.driver.hb_metrics()[0]
                                   if is_active_timer(self.config) else self.jitter_p99()),
            "rx_bytes": self.rx_bytes,
            "running": self.running,
            "connected": self.conn is not None and self.conn.live,
            "disconnects": self.disconnects,
            "last_disconnect_reason": self.last_disconnect_reason,
        }
