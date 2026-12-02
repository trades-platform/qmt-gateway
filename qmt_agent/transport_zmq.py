# -*- coding: utf-8 -*-
"""SyncZmqDealerTransport implementing SyncTransport SPI with socketpair Poller wakeup (Py3.6, §3.8.4).

All libzmq sockets (DEALER, monitor) are strictly owned by the single `qgw-zmq-io` thread.
Cross-thread wakeup uses standard library `socket.socketpair()` polled by `zmq.Poller`.
"""

from collections import deque
import socket
import threading
import uuid

try:
    import zmq as _zmq
    from zmq.utils.monitor import parse_monitor_message as _parse_monitor_message
except ImportError:
    _zmq = None
    _parse_monitor_message = None

from qmt_agent.compat import mono
from qmt_agent.constants import DEFAULT_MAX_FRAME_BYTES, PREAUTH_MAX_FRAME_BYTES
from qmt_agent.framing import ConnectError, TransportClosed
from qmt_agent.transport_tcp import SyncTransport

_ZMQ_SNDHWM = 64
_ZMQ_RCVHWM = 256
_RX_QUEUE_MAX = 4096
_RX_QUEUE_RESUME = 2048


class SyncZmqDealerTransport(SyncTransport):
    """One-shot synchronous ZMQ DEALER transport strictly implementing the 5-method SyncTransport SPI."""

    __slots__ = (
        "_host",
        "_port",
        "_agent_id",
        "routing_id",
        "_max_frame_bytes",
        "_zmq_max_msg_size",
        "_io_timeout_s",
        "_keepalive_idle_ms",
        "_keepalive_interval_ms",
        "_state_lock",
        "_started",
        "_closed",
        "_close_reason",
        "_connected_ev",
        "_connect_error",
        "_slot_cv",
        "_tx_slot",
        "_rx_cv",
        "_rx_queue",
        "_rx_paused",
        "_wake_lock",
        "_wake_tx",
        "_wake_rx",
        "_io_thread",
    )

    def __init__(
        self,
        host,
        port,
        agent_id="agent",
        max_frame_bytes=PREAUTH_MAX_FRAME_BYTES,
        zmq_max_msg_size=DEFAULT_MAX_FRAME_BYTES,
        io_timeout_s=5.0,
        keepalive_idle_ms=10000,
        keepalive_interval_ms=3000,
    ):
        if _zmq is None:
            raise ConnectError("pyzmq is not installed")
        self._host = host
        self._port = int(port)
        self._agent_id = agent_id
        self.routing_id = ("A:%s:%s" % (agent_id, uuid.uuid4().hex[:16])).encode("ascii")
        self._max_frame_bytes = int(max_frame_bytes)
        self._zmq_max_msg_size = int(max(zmq_max_msg_size, max_frame_bytes))
        self._io_timeout_s = float(io_timeout_s)
        self._keepalive_idle_ms = int(keepalive_idle_ms)
        self._keepalive_interval_ms = int(keepalive_interval_ms)

        self._state_lock = threading.Lock()
        self._started = False
        self._closed = False
        self._close_reason = None
        self._connected_ev = threading.Event()
        self._connect_error = None

        self._slot_cv = threading.Condition(threading.Lock())
        self._tx_slot = None

        self._rx_cv = threading.Condition(threading.Lock())
        self._rx_queue = deque()
        self._rx_paused = False

        self._wake_lock = threading.Lock()
        self._wake_tx = None
        self._wake_rx = None
        self._io_thread = None

    def connect(self, timeout_s):
        with self._state_lock:
            if self._started or self._closed:
                raise ConnectError("SyncZmqDealerTransport is one-shot and cannot be reused")
            self._started = True

        try:
            wake_rx, wake_tx = socket.socketpair()
            wake_rx.setblocking(False)
            wake_tx.setblocking(False)
            # Windows socketpair uses AF_INET loopback TCP; disable Nagle to avoid 40-200ms wakeup stalls (Carbon P1-4)
            for ws in (wake_rx, wake_tx):
                try:
                    ws.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass
        except OSError as exc:
            self.close("socketpair_failed")
            raise ConnectError("failed to create wakeup socketpair: %s" % exc)

        with self._wake_lock:
            self._wake_rx = wake_rx
            self._wake_tx = wake_tx

        t = threading.Thread(
            target=self._io_loop,
            name="qgw-zmq-io-%s" % self.routing_id.decode("ascii", "replace")[-6:],
            daemon=True,
        )
        self._io_thread = t
        t.start()

        ok = self._connected_ev.wait(float(timeout_s))
        if not ok or self._connect_error is not None or self._closed:
            err = self._connect_error or ("connect_timeout" if not ok else (self._close_reason or "closed"))
            self.close("connect_failed")
            t.join(1.0)
            raise ConnectError("ZMQ connect failed (%s:%d): %s" % (self._host, self._port, err))

    def set_max_frame_bytes(self, n):
        if n <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self._max_frame_bytes = int(n)

    def _wake_io(self):
        with self._wake_lock:
            tx = self._wake_tx
            if tx is not None:
                try:
                    tx.send(b"\x01")
                except OSError:
                    pass

    def send_frame(self, payload):
        if not isinstance(payload, (bytes, bytearray)):
            raise TransportClosed("payload must be bytes")
        if len(payload) == 0 or len(payload) > self._max_frame_bytes:
            self.close("bad_outbound_frame")
            raise TransportClosed("frame length %d exceeds limit %d" % (len(payload), self._max_frame_bytes))

        deadline = mono() + self._io_timeout_s
        timed_out = False
        with self._slot_cv:
            while not self._closed and self._tx_slot is not None:
                rem = deadline - mono()
                if rem <= 0:
                    timed_out = True
                    break
                self._slot_cv.wait(rem)
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            if not timed_out:
                self._tx_slot = bytes(payload)

        if timed_out:
            self.close("send_timeout")
            raise TransportClosed("send_timeout")

        self._wake_io()

    def recv_frame(self):
        need_resume = False
        with self._rx_cv:
            while not self._closed and not self._rx_queue:
                self._rx_cv.wait()
            if self._rx_queue:
                frame = self._rx_queue.popleft()
                if self._rx_paused and len(self._rx_queue) < _RX_QUEUE_RESUME:
                    self._rx_paused = False
                    need_resume = True
            else:
                raise TransportClosed(self._close_reason or "closed")

        if need_resume:
            self._wake_io()
        # Enforce max_frame_bytes at dequeue time in arrival order (Carbon P1-5: avoids preauth race)
        if len(frame) == 0 or len(frame) > self._max_frame_bytes:
            self.close("bad_frame")
            raise TransportClosed("bad_frame")
        return frame

    def close(self, reason):
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            self._close_reason = reason
        self._connected_ev.set()
        with self._slot_cv:
            self._slot_cv.notify_all()
        with self._rx_cv:
            self._rx_cv.notify_all()
        self._wake_io()

    def join_io(self, timeout_s=0.5):
        t = self._io_thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(float(timeout_s))

    def _drain_wake(self, wake_rx):
        while True:
            try:
                data = wake_rx.recv(1024)
                if not data:
                    break
            except OSError:
                break

    def _io_loop(self):
        ctx = None
        dealer = None
        monitor = None
        wake_rx = self._wake_rx
        try:
            ctx = _zmq.Context()
            ctx.setsockopt(_zmq.LINGER, 0)
            dealer = ctx.socket(_zmq.DEALER)
            dealer.setsockopt(_zmq.ROUTING_ID, self.routing_id)
            dealer.setsockopt(_zmq.RECONNECT_IVL, -1)
            dealer.setsockopt(_zmq.IMMEDIATE, 1)
            dealer.setsockopt(_zmq.SNDHWM, _ZMQ_SNDHWM)
            dealer.setsockopt(_zmq.RCVHWM, _ZMQ_RCVHWM)
            dealer.setsockopt(_zmq.MAXMSGSIZE, self._zmq_max_msg_size)
            dealer.setsockopt(_zmq.LINGER, 0)

            idle_s = max(1, int(self._keepalive_idle_ms // 1000))
            intvl_s = max(1, int(self._keepalive_interval_ms // 1000))
            for opt_name, val in (
                ("HEARTBEAT_IVL", 1000),
                ("HEARTBEAT_TIMEOUT", 5000),
                ("HEARTBEAT_TTL", 10000),
                ("TCP_KEEPALIVE", 1),
                ("TCP_KEEPALIVE_IDLE", idle_s),
                ("TCP_KEEPALIVE_INTVL", intvl_s),
                ("TCP_KEEPALIVE_CNT", 3),
            ):
                opt = getattr(_zmq, opt_name, None)
                if opt is not None:
                    try:
                        dealer.setsockopt(opt, val)
                    except _zmq.ZMQError:
                        pass

            ev_handshake_ok = getattr(_zmq, "EVENT_HANDSHAKE_SUCCEEDED", None)
            ev_connected = getattr(_zmq, "EVENT_CONNECTED", 0)
            ev_disconnected = getattr(_zmq, "EVENT_DISCONNECTED", 0)
            ev_closed = getattr(_zmq, "EVENT_CLOSED", 0)
            ev_fail_no_detail = getattr(_zmq, "EVENT_HANDSHAKE_FAILED_NO_DETAIL", 0)
            ev_fail_proto = getattr(_zmq, "EVENT_HANDSHAKE_FAILED_PROTOCOL", 0)
            ev_fail_auth = getattr(_zmq, "EVENT_HANDSHAKE_FAILED_AUTH", 0)

            ready_event = ev_handshake_ok if ev_handshake_ok is not None else ev_connected
            fail_events = set(
                e for e in (ev_disconnected, ev_closed, ev_fail_no_detail, ev_fail_proto, ev_fail_auth) if e
            )
            monitor_mask = ready_event
            for fe in fail_events:
                monitor_mask |= fe

            monitor = dealer.get_monitor_socket(events=monitor_mask)
            dealer.connect("tcp://%s:%d" % (self._host, self._port))

            poller = _zmq.Poller()
            poller.register(wake_rx, _zmq.POLLIN)
            poller.register(monitor, _zmq.POLLIN)
            dealer_mask = _zmq.POLLIN
            poller.register(dealer, dealer_mask)

            want_pollout = False
            handshake_done = False

            while not self._closed:
                # Try flushing any pending outbound slot first
                if not want_pollout:
                    pending = self._peek_tx_slot()
                    if pending is not None:
                        try:
                            dealer.send(pending, flags=_zmq.NOBLOCK, copy=False)
                            self._clear_tx_slot()
                        except _zmq.Again:
                            want_pollout = True
                        except _zmq.ZMQError as exc:
                            self.close("zmq_send_error:%s" % exc)
                            break

                want_pollin = not self._rx_paused
                desired_mask = (_zmq.POLLIN if want_pollin else 0) | (_zmq.POLLOUT if want_pollout else 0)
                if desired_mask != dealer_mask:
                    if dealer_mask:
                        poller.unregister(dealer)
                    if desired_mask:
                        poller.register(dealer, desired_mask)
                    dealer_mask = desired_mask

                events = dict(poller.poll(timeout=200))

                if wake_rx in events or wake_rx.fileno() in events:
                    self._drain_wake(wake_rx)

                if monitor in events:
                    while True:
                        try:
                            mparts = monitor.recv_multipart(flags=_zmq.NOBLOCK)
                        except _zmq.Again:
                            break
                        evt = _parse_monitor_message(mparts)
                        ev_code = evt.get("event", 0)
                        if ev_code == ready_event and not handshake_done:
                            handshake_done = True
                            self._connected_ev.set()
                        elif ev_code in fail_events:
                            if not handshake_done:
                                self._connect_error = "monitor_event_%s" % ev_code
                            self.close("zmq_monitor_%s" % ev_code)
                            break

                if self._closed:
                    break

                if dealer in events:
                    ev_flags = events[dealer]
                    if ev_flags & _zmq.POLLOUT:
                        pending = self._peek_tx_slot()
                        if pending is not None:
                            try:
                                dealer.send(pending, flags=_zmq.NOBLOCK, copy=False)
                                self._clear_tx_slot()
                                want_pollout = False
                            except _zmq.Again:
                                want_pollout = True
                            except _zmq.ZMQError as exc:
                                self.close("zmq_send_error:%s" % exc)
                                break
                        else:
                            want_pollout = False

                    if ev_flags & _zmq.POLLIN:
                        for _ in range(64):
                            if self._rx_paused:
                                break
                            try:
                                frame = dealer.recv(flags=_zmq.NOBLOCK)
                            except _zmq.Again:
                                break
                            except _zmq.ZMQError as exc:
                                self.close("zmq_recv_error:%s" % exc)
                                break
                            if len(frame) == 0:
                                self.close("bad_frame")
                                break
                            with self._rx_cv:
                                self._rx_queue.append(frame)
                                if len(self._rx_queue) >= _RX_QUEUE_MAX:
                                    self._rx_paused = True
                                self._rx_cv.notify()
        except Exception as exc:
            if not self._connected_ev.is_set():
                self._connect_error = str(exc)
            self.close("zmq_io_exc:%s" % exc)
        finally:
            self.close("zmq_io_exit")
            if dealer is not None:
                try:
                    dealer.disable_monitor()
                except Exception:
                    pass
            if monitor is not None:
                try:
                    monitor.close(linger=0)
                except Exception:
                    pass
            if dealer is not None:
                try:
                    dealer.close(linger=0)
                except Exception:
                    pass
            if ctx is not None:
                try:
                    ctx.destroy(linger=0)
                except Exception:
                    pass
            with self._wake_lock:
                for s in (self._wake_tx, self._wake_rx):
                    if s is not None:
                        try:
                            s.close()
                        except OSError:
                            pass
                self._wake_tx = None
                self._wake_rx = None

    def _peek_tx_slot(self):
        with self._slot_cv:
            return self._tx_slot

    def _clear_tx_slot(self):
        with self._slot_cv:
            self._tx_slot = None
            self._slot_cv.notify_all()
