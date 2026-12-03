# -*- coding: utf-8 -*-
"""Python 3.6 compatibility helpers (zero third-party deps)."""

import math
import re
import socket
import sys
import time
from urllib.parse import urlparse

from qmt_agent.constants import NPIPE_NAME_PATTERN

_NPIPE_NAME_RE = re.compile(NPIPE_NAME_PATTERN)
_NPIPE_FORBIDDEN_CHARS = frozenset("%?#;@\\")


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


def parse_npipe_name(url):
    """Validate a canonical ``npipe://./pipe/<name>`` URL and return ``<name>`` (local host '.' only)."""
    if not isinstance(url, str):
        raise ValueError("npipe url must be str")
    for ch in url:
        if ord(ch) <= 0x20 or ord(ch) >= 0x7F or ch in _NPIPE_FORBIDDEN_CHARS:
            raise ValueError("invalid character in npipe url %r (canonical form: npipe://./pipe/<name>)" % (url,))
    parsed = urlparse(url)
    if (parsed.scheme or "").lower() != "npipe":
        raise ValueError("not an npipe url: %r" % (url,))
    if parsed.netloc != ".":
        if not parsed.netloc:
            raise ValueError("npipe url requires the local host '.': use npipe://./pipe/<name> (got %r)" % (url,))
        raise ValueError("npipe url host must be '.' (remote pipes are forbidden): %r" % (url,))
    if parsed.params or parsed.query or parsed.fragment:
        raise ValueError("npipe url must not carry params/query/fragment: %r" % (url,))
    path = parsed.path or ""
    if not path.startswith("/pipe/"):
        raise ValueError("npipe url path must be /pipe/<name>: %r" % (url,))
    name = path[len("/pipe/"):]
    if not _NPIPE_NAME_RE.fullmatch(name):
        raise ValueError("invalid npipe name %r (allowed: %s): %r" % (name, NPIPE_NAME_PATTERN, url))
    return name


def parse_gateway_endpoint(url):
    """Parse tcp://host:port, zmq+tcp://host:port or npipe://./pipe/<name> -> (scheme, host, port, pipe_name)."""
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    if scheme == "npipe":
        return "npipe", ".", 0, parse_npipe_name(url)
    if scheme not in ("tcp", "zmq+tcp"):
        raise ValueError("unsupported gateway_url scheme: %r" % (url,))
    host = parsed.hostname
    port = parsed.port
    if not host or port is None or port <= 0 or port > 65535:
        raise ValueError("invalid host/port in gateway_url: %r" % (url,))
    return scheme, host, int(port), None


def parse_gateway_url(url):
    """Parse a gateway URL -> (scheme, host, port); npipe:// yields ("npipe", ".", 0)."""
    scheme, host, port, _pipe_name = parse_gateway_endpoint(url)
    return scheme, host, port
