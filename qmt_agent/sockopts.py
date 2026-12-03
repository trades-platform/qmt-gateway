# -*- coding: utf-8 -*-
"""Platform-aware TCP socket options for qmt_agent (Python 3.6 compatible, §3.5)."""

import socket
import sys


_SOCK_BUF_TARGET = 2097152


def _raise_sock_buf(sock, opt, target):
    """Best-effort raise (never lower) SO_SNDBUF/SO_RCVBUF so burst frames don't stall on tiny OS buffers."""
    if not target or target <= 0:
        return
    try:
        cur = sock.getsockopt(socket.SOL_SOCKET, opt)
    except OSError:
        cur = 0
    if cur >= target:
        return
    try:
        sock.setsockopt(socket.SOL_SOCKET, opt, int(target))
    except OSError:
        pass


def apply_tcp_sockopts(sock, idle_ms=10000, interval_ms=3000, cnt=3, sndbuf=_SOCK_BUF_TARGET, rcvbuf=_SOCK_BUF_TARGET):
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass

    _raise_sock_buf(sock, socket.SO_SNDBUF, sndbuf)
    _raise_sock_buf(sock, socket.SO_RCVBUF, rcvbuf)

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        pass

    if sys.platform == "win32":
        sio = getattr(socket, "SIO_KEEPALIVE_VALS", None)
        raw_sock = getattr(sock, "_sock", sock)
        if sio is not None and hasattr(raw_sock, "ioctl"):
            try:
                raw_sock.ioctl(sio, (1, int(idle_ms), int(interval_ms)))
            except (OSError, AttributeError, ValueError):
                pass
    else:
        idle_s = max(1, int(idle_ms // 1000))
        intvl_s = max(1, int(interval_ms // 1000))
        for opt_name, val in (
            ("TCP_KEEPIDLE", idle_s),
            ("TCP_KEEPINTVL", intvl_s),
            ("TCP_KEEPCNT", int(cnt)),
        ):
            opt = getattr(socket, opt_name, None)
            if opt is not None:
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, opt, val)
                except OSError:
                    pass
