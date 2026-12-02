# -*- coding: utf-8 -*-
"""SyncTransport SPI and blocking SyncTcpTransport (Python 3.6 compatible, §3.3, §3.5)."""

import socket
import threading

from qmt_agent.constants import PREAUTH_MAX_FRAME_BYTES
from qmt_agent.framing import (
    ConnectError,
    FrameError,
    TransportClosed,
    encode_frame,
    recv_frame,
)
from qmt_agent.sockopts import apply_tcp_sockopts


class SyncTransport(object):
    """Single-connection, one-shot synchronous transport SPI (§3.3).

    - recv_frame: called only by reader thread (qgw-link).
    - send_frame: called only by dedicated writer thread (qgw-writer-<gen>).
    - close: callable from any thread, idempotent, unblocks recv_frame/send_frame.
    """

    def connect(self, timeout_s):
        raise NotImplementedError

    def send_frame(self, payload):
        raise NotImplementedError

    def recv_frame(self):
        raise NotImplementedError

    def close(self, reason):
        raise NotImplementedError

    def set_max_frame_bytes(self, n):
        raise NotImplementedError


class SyncTcpTransport(SyncTransport):
    """Blocking TCP transport obeying §3.5 timeout & cross-thread shutdown rules."""

    __slots__ = (
        "_host",
        "_port",
        "_io_timeout_s",
        "_keepalive_idle_ms",
        "_keepalive_interval_ms",
        "_max_frame_bytes",
        "_close_lock",
        "_sock",
        "_started",
        "_closed",
        "_close_reason",
    )

    def __init__(
        self,
        host,
        port,
        max_frame_bytes=PREAUTH_MAX_FRAME_BYTES,
        io_timeout_s=5.0,
        keepalive_idle_ms=10000,
        keepalive_interval_ms=3000,
    ):
        self._host = host
        self._port = int(port)
        self._io_timeout_s = float(io_timeout_s)
        self._keepalive_idle_ms = int(keepalive_idle_ms)
        self._keepalive_interval_ms = int(keepalive_interval_ms)
        self._max_frame_bytes = int(max_frame_bytes)
        self._close_lock = threading.Lock()
        self._sock = None
        self._started = False
        self._closed = False
        self._close_reason = None

    def connect(self, timeout_s):
        with self._close_lock:
            if self._started or self._closed:
                raise ConnectError("SyncTcpTransport is one-shot and cannot be reused")
            self._started = True

        try:
            sock = socket.create_connection((self._host, self._port), timeout=float(timeout_s))
        except OSError as exc:
            self.close("connect_error")
            raise ConnectError("TCP connect failed (%s:%d): %s" % (self._host, self._port, exc))

        apply_tcp_sockopts(
            sock,
            idle_ms=self._keepalive_idle_ms,
            interval_ms=self._keepalive_interval_ms,
        )
        sock.settimeout(self._io_timeout_s)

        with self._close_lock:
            if self._closed:
                try:
                    sock.close()
                except OSError:
                    pass
                raise ConnectError("closed during connect")
            self._sock = sock

    def set_max_frame_bytes(self, n):
        if n <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self._max_frame_bytes = int(n)

    def send_frame(self, payload):
        sock = self._sock
        if self._closed or sock is None:
            raise TransportClosed(self._close_reason or "closed")
        try:
            framed = encode_frame(payload, max_frame_bytes=self._max_frame_bytes)
        except FrameError as exc:
            self.close("bad_outbound_frame")
            raise TransportClosed(str(exc))

        try:
            sock.sendall(framed)
        except socket.timeout:
            self.close("send_timeout")
            raise TransportClosed("send_timeout")
        except OSError as exc:
            self.close("send_error")
            raise TransportClosed("send error: %s" % exc)

    def recv_frame(self):
        sock = self._sock
        if self._closed or sock is None:
            raise TransportClosed(self._close_reason or "closed")
        try:
            return recv_frame(sock, self._max_frame_bytes, self._is_closed)
        except FrameError as exc:
            self.close("bad_frame")
            raise TransportClosed(str(exc))

    def _is_closed(self):
        return self._closed

    def close(self, reason):
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
            self._close_reason = reason
            sock = self._sock
            self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
