# -*- coding: utf-8 -*-
"""uint32_be framing for qmt_agent (Python 3.6 compatible, §3.4)."""

import socket
import struct

_LEN = struct.Struct(">I")


class FrameError(Exception):
    pass


class TransportClosed(Exception):
    pass


class ConnectError(Exception):
    pass


def encode_frame(payload, max_frame_bytes=None):
    if not isinstance(payload, (bytes, bytearray)):
        raise FrameError("payload must be bytes")
    n = len(payload)
    if n == 0:
        raise FrameError("empty frame")
    if max_frame_bytes is not None and n > max_frame_bytes:
        raise FrameError("frame size %d exceeds max %d" % (n, max_frame_bytes))
    return _LEN.pack(n) + bytes(payload)


def recv_exact(sock, n, is_closed_fn):
    """Read exactly n bytes into a preallocated bytearray using recv_into.

    Preserves already-received bytes across socket.timeout until closed.
    """
    buf = bytearray(n)
    mv = memoryview(buf)
    pos = 0
    while pos < n:
        if is_closed_fn():
            raise TransportClosed("closed")
        try:
            got = sock.recv_into(mv[pos:], n - pos)
        except socket.timeout:
            if is_closed_fn():
                raise TransportClosed("closed")
            continue
        except OSError as exc:
            raise TransportClosed("recv error: %s" % exc)
        if got == 0:
            raise TransportClosed("eof")
        pos += got
    return bytes(buf)


def recv_frame(sock, max_frame_bytes, is_closed_fn):
    """Read 4-byte big-endian length header, validate bounds, then read payload."""
    hdr = recv_exact(sock, 4, is_closed_fn)
    (length,) = _LEN.unpack(hdr)
    if length == 0 or length > max_frame_bytes:
        raise FrameError("invalid frame length %d (max=%d)" % (length, max_frame_bytes))
    return recv_exact(sock, length, is_closed_fn)
