# -*- coding: utf-8 -*-
"""SyncTransport SPI and blocking SyncTcpTransport (Python 3.6 compatible, §3.3, §3.5)."""

import errno
import socket
import threading

from qmt_agent.compat import mono
from qmt_agent.constants import PREAUTH_MAX_FRAME_BYTES
from qmt_agent.framing import (
    ConnectError,
    FrameError,
    TransportClosed,
    encode_frame,
    recv_frame,
)
from qmt_agent.sockopts import apply_tcp_sockopts


# EAGAIN/EWOULDBLOCK/EINTR plus raw Winsock WSAEWOULDBLOCK(10035)/WSAEINTR(10004): a QMT Winsock hook/LSP may
# surface these as plain OSError instead of BlockingIOError/InterruptedError.
_TRANSIENT_ERRNOS = frozenset((errno.EAGAIN, errno.EWOULDBLOCK, errno.EINTR, 10035, 10004))


def is_transient_socket_error(exc):
    if exc.errno in _TRANSIENT_ERRNOS:
        return True
    return getattr(exc, "winerror", None) in (10035, 10004)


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
    """Blocking TCP transport obeying §3.5 timeout & cross-thread shutdown rules.

    The resident pump (Issue #4) drives the same socket single-threaded via recv_some()/send_nonblocking():
    pure ``socket.settimeout`` + one ``recv`` per call, no ``select`` module.
    """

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
        "_cur_timeout",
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
        self._cur_timeout = None

    def connect(self, timeout_s):
        with self._close_lock:
            if self._started or self._closed:
                raise ConnectError("SyncTcpTransport is one-shot and cannot be reused")
            self._started = True

        try:
            infos = socket.getaddrinfo(self._host, self._port, 0, socket.SOCK_STREAM)
        except OSError as exc:
            self.close("connect_error")
            raise ConnectError("TCP resolve failed (%s:%d): %s" % (self._host, self._port, exc))

        if not infos:
            self.close("connect_error")
            raise ConnectError("TCP resolve returned no addresses (%s:%d)" % (self._host, self._port))

        deadline = mono() + float(timeout_s)
        last_exc = None
        connected_sock = None
        for af, socktype, proto, _canonname, sa in infos:
            sock = None
            try:
                rem = max(0.05, deadline - mono())
                sock = socket.socket(af, socktype, proto)
                sock.settimeout(rem)
                # Register self._sock before blocking connect() so cross-thread close() interrupts Windows SYN retries.
                with self._close_lock:
                    if self._closed:
                        try:
                            sock.close()
                        except OSError:
                            pass
                        raise ConnectError("closed during connect")
                    self._sock = sock
                sock.connect(sa)
                connected_sock = sock
                break
            except ConnectError:
                raise
            except OSError as exc:
                last_exc = exc
                with self._close_lock:
                    if self._sock is sock:
                        self._sock = None
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass
                if self._closed:
                    raise ConnectError("closed during connect")

        if connected_sock is None:
            self.close("connect_error")
            raise ConnectError("TCP connect failed (%s:%d): %s" % (self._host, self._port, last_exc))

        try:
            apply_tcp_sockopts(
                connected_sock,
                idle_ms=self._keepalive_idle_ms,
                interval_ms=self._keepalive_interval_ms,
            )
            connected_sock.settimeout(self._io_timeout_s)
            self._cur_timeout = self._io_timeout_s
        except OSError as exc:
            self.close("connect_error")
            raise ConnectError("TCP sockopt failed (%s:%d): %s" % (self._host, self._port, exc))

        with self._close_lock:
            if self._closed:
                try:
                    connected_sock.close()
                except OSError:
                    pass
                raise ConnectError("closed during connect")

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

    def _set_timeout(self, sock, timeout_s):
        if self._cur_timeout != timeout_s:
            sock.settimeout(timeout_s)
            self._cur_timeout = timeout_s

    def recv_some(self, timeout_s, max_bytes=65536):
        """Single recv() bounded by timeout_s (0.0 = non-blocking) for the resident pump.

        Returns bytes on data, None when nothing arrived in time; raises TransportClosed on EOF/error/close.
        """
        sock = self._sock
        if self._closed or sock is None:
            raise TransportClosed(self._close_reason or "closed")
        try:
            self._set_timeout(sock, max(0.0, float(timeout_s)))
            data = sock.recv(int(max_bytes))
        except socket.timeout:
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            return None
        except (BlockingIOError, InterruptedError):
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            return None
        except OSError as exc:
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            if is_transient_socket_error(exc):
                return None
            raise TransportClosed("recv error: %s" % exc)
        if not data:
            raise TransportClosed("eof")
        return data

    def send_nonblocking(self, data):
        """Single non-blocking send(); returns bytes written (0 when the kernel buffer is full)."""
        sock = self._sock
        if self._closed or sock is None:
            raise TransportClosed(self._close_reason or "closed")
        try:
            self._set_timeout(sock, 0.0)
            return sock.send(data)
        except (BlockingIOError, InterruptedError, socket.timeout):
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            return 0
        except OSError as exc:
            if self._closed:
                raise TransportClosed(self._close_reason or "closed")
            if is_transient_socket_error(exc):
                return 0
            raise TransportClosed("send error: %s" % exc)

    def is_closed(self):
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
