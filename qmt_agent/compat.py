# -*- coding: utf-8 -*-
"""Python 3.6 compatibility helpers (zero third-party deps)."""

import math
import socket
import sys
import time
from urllib.parse import urlparse


def now_us():
    return int(time.time() * 1000000)


def mono():
    return time.perf_counter()


def py_version_str():
    return "%d.%d.%d" % (sys.version_info[0], sys.version_info[1], sys.version_info[2])


def hostname():
    try:
        return socket.gethostname()
    except Exception:
        return "unknown"


def is_windows():
    return sys.platform == "win32"


def is_finite_number(val):
    if type(val) is bool:
        return False
    if isinstance(val, int):
        return True
    if isinstance(val, float):
        return math.isfinite(val)
    return False


def has_msgpack():
    try:
        import msgpack  # noqa: F401
        return True
    except ImportError:
        return False


def has_zmq():
    try:
        import zmq  # noqa: F401
        return True
    except ImportError:
        return False


def parse_gateway_url(url):
    """Parse tcp://host:port or zmq+tcp://host:port -> (scheme, host, port)."""
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("tcp", "zmq+tcp"):
        raise ValueError("unsupported gateway_url scheme: %r" % (url,))
    host = parsed.hostname
    port = parsed.port
    if not host or port is None or port <= 0 or port > 65535:
        raise ValueError("invalid host/port in gateway_url: %r" % (url,))
    return scheme, host, int(port)
