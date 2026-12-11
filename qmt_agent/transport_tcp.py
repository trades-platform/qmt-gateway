# -*- coding: utf-8 -*-
"""SyncTransport SPI and blocking SyncTcpTransport (Python 3.6 compatible, §3.3, §3.5)."""

import errno
import logging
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


log = logging.getLogger("qmt_agent.transport_tcp")
_ADDR_TTL_S = 300.0
_CONNECTED_FIRST = frozenset((0, errno.EISCONN, 56, 106, 10056))
_PENDING_FIRST = frozenset((
    errno.EINPROGRESS, errno.EALREADY, errno.EWOULDBLOCK, errno.EAGAIN, errno.EINTR,
    4, 11, 35, 36, 37, 114, 115, 10004, 10035, 10036, 10037,
))


def _numeric_family(host):
    for family in (socket.AF_INET, socket.AF_INET6):
        try:
            socket.inet_pton(family, host)
        except OSError:
            continue
        return family
    return None


def is_numeric_address(host):
    return _numeric_family(host) is not None


def _connect_addresses(host, port, cache):
    family = _numeric_family(host)
    if family is not None:
        addr = (host, port) if family == socket.AF_INET else (host, port, 0, 0)
        return [(family, socket.SOCK_STREAM, 0, "", addr)]
    key = (host, port)
    saved = cache.get(key)
    if saved is not None and saved[0] > mono():
        return saved[1]
    infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    if infos:
        cache[key] = (mono() + _ADDR_TTL_S, infos)
    return infos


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

    def begin_connect(self, deadline_mono):
        raise NotImplementedError

    def poll_connect(self):
        raise NotImplementedError

    def extend_connect_deadline(self, delta_s):
        """Allow a resident pump to credit time spent off the host thread."""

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
    send and receive are pure socket calls. Only nonblocking connect completion
    uses zero-timeout select (P0-11).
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
        "_addr_cache",
        "_connect_deadline",
        "_connect_addrs",
        "_connect_index",
        "_connected",
        "_log",
    )

    def __init__(
        self,
        host,
        port,
        max_frame_bytes=PREAUTH_MAX_FRAME_BYTES,
        io_timeout_s=5.0,
        keepalive_idle_ms=10000,
        keepalive_interval_ms=3000,
        addr_cache=None,
        logger=None,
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
        self._addr_cache = {} if addr_cache is None else addr_cache
        self._connect_deadline = None
        self._connect_addrs = ()
        self._connect_index = 0
        self._connected = False
        self._log = logger if logger is not None else log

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

    def begin_connect(self, deadline_mono):
        with self._close_lock:
            if self._started or self._closed:
                raise ConnectError("SyncTcpTransport is one-shot and cannot be reused")
            self._started = True
            self._connect_deadline = deadline_mono
        try:
            self._connect_addrs = _connect_addresses(self._host, self._port, self._addr_cache)
        except OSError as exc:
            self.close("connect_error")
            raise ConnectError("TCP resolve failed (%s:%d): %s" % (self._host, self._port, exc))
        if not self._connect_addrs:
            self.close("connect_error")
            raise ConnectError("TCP resolve returned no addresses (%s:%d)" % (self._host, self._port))

    def poll_connect(self):
        if self._closed:
            raise ConnectError("closed during connect")
        if self._connected:
            return "connected"
        if self._connect_deadline is None:
            raise ConnectError("begin_connect required")
        af, kind, proto, _name, addr = self._connect_addrs[self._connect_index]
        sock = self._sock
        try:
            if sock is None:
                if mono() >= self._connect_deadline:
                    return self._connect_timeout()
                with self._close_lock:
                    if self._closed:
                        raise ConnectError("closed during connect")
                    sock = self._sock = socket.socket(af, kind, proto)
                sock.setblocking(False)
                rc = sock.connect_ex(addr)
                if rc in _CONNECTED_FIRST:
                    return self._finish_connected(sock)
                if rc not in _PENDING_FIRST:
                    raise OSError(rc, "connect_ex failed")
            if self._poll_inflight(sock) == "connected":
                return self._finish_connected(sock)
            if self._closed:
                raise ConnectError("closed during connect")
            if mono() >= self._connect_deadline:
                return self._connect_timeout()
            return "pending"
        except OSError as exc:
            with self._close_lock:
                if self._closed:
                    raise ConnectError("closed during connect")
                self._sock = None
            if sock is not None:
                sock.close()
            self._connect_index += 1
            if self._connect_index < len(self._connect_addrs):
                return "pending"
            self.close("connect_error")
            code = getattr(exc, "winerror", None) or exc.errno
            error = ConnectError("TCP connect failed (%s:%d): %s" % (self._host, self._port, exc))
            error.errno = code
            raise error

    def _poll_inflight(self, sock):
        try:
            import select
        except ImportError:
            raise OSError(errno.ENOSYS, "select module unavailable")
        try:
            _r, writable, exceptional = select.select([], [sock], [sock], 0)
        except (OSError, ValueError) as exc:
            if self._closed:
                raise ConnectError("closed during connect")
            raise OSError(getattr(exc, "winerror", None) or getattr(exc, "errno", None) or errno.EBADF, str(exc))
        if not writable and not exceptional:
            return "pending"
        error = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        if error:
            raise OSError(error, "connect failed")
        if exceptional and not writable:
            raise OSError(errno.ECONNREFUSED, "connect failed (exceptfds, SO_ERROR=0)")
        return "connected"

    def _connect_timeout(self):
        self.close("connect_timeout")
        raise ConnectError("connect timeout")

    def extend_connect_deadline(self, delta_s):
        if self._connect_deadline is not None:
            self._connect_deadline += max(0.0, delta_s)

    def _finish_connected(self, sock):
        apply_tcp_sockopts(sock, idle_ms=self._keepalive_idle_ms, interval_ms=self._keepalive_interval_ms)
        sock.settimeout(self._io_timeout_s)
        with self._close_lock:
            if self._closed:
                raise ConnectError("closed during connect")
            self._connected = True
            self._cur_timeout = self._io_timeout_s
        self._log.debug("transport=tcp host=%s port=%d connected", self._host, self._port)
        return "connected"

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
