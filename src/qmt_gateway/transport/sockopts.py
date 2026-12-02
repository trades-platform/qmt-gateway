"""Platform-aware TCP socket options (TCP_NODELAY, keepalive, TCP_USER_TIMEOUT, §3.5)."""

from __future__ import annotations

import logging
import socket
import sys
from typing import Any

log = logging.getLogger("qmt_gateway.transport.sockopts")


def apply_tcp_sockopts(
    sock: Any,
    *,
    sndbuf: int | None = 256 << 10,
    keepalive_idle_s: int = 10,
    keepalive_intvl_s: int = 3,
    keepalive_cnt: int = 3,
    tcp_user_timeout_ms: int = 15_000,
) -> None:
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError as exc:
        log.debug("failed setting TCP_NODELAY: %s", exc)

    if sndbuf is not None and sndbuf > 0:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, sndbuf)
        except OSError as exc:
            log.debug("failed setting SO_SNDBUF: %s", exc)

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError as exc:
        log.debug("failed setting SO_KEEPALIVE: %s", exc)

    if sys.platform == "win32":
        sio = getattr(socket, "SIO_KEEPALIVE_VALS", None)
        raw_sock = getattr(sock, "_sock", sock)
        if sio is not None and hasattr(raw_sock, "ioctl"):
            try:
                raw_sock.ioctl(sio, (1, keepalive_idle_s * 1000, keepalive_intvl_s * 1000))
            except (OSError, AttributeError, ValueError) as exc:
                log.debug("failed SIO_KEEPALIVE_VALS: %s", exc)
    else:
        for attr, val in (
            ("TCP_KEEPIDLE", keepalive_idle_s),
            ("TCP_KEEPINTVL", keepalive_intvl_s),
            ("TCP_KEEPCNT", keepalive_cnt),
        ):
            opt = getattr(socket, attr, None)
            if opt is not None:
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, opt, val)
                except OSError as exc:
                    log.debug("failed setting %s: %s", attr, exc)

        if sys.platform.startswith("linux"):
            user_timeout = getattr(socket, "TCP_USER_TIMEOUT", 18)
            try:
                sock.setsockopt(socket.IPPROTO_TCP, user_timeout, tcp_user_timeout_ms)
            except OSError as exc:
                log.debug("failed setting TCP_USER_TIMEOUT: %s", exc)


def apply_listen_sockopts(sock: socket.socket) -> None:
    if sys.platform == "win32":
        exclusive = getattr(socket, "SO_EXCLUSIVEADDRUSE", None)
        if exclusive is not None:
            try:
                sock.setsockopt(socket.SOL_SOCKET, exclusive, 1)
            except OSError:
                pass
    else:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        except OSError:
            pass
