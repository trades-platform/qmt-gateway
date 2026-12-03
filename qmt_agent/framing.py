# -*- coding: utf-8 -*-
"""uint32_be framing for qmt_agent (Python 3.6 compatible, §3.4)."""

import socket
import struct

from qmt_agent.compat import mono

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


class FrameDecoder(object):
    """Incremental uint32_be frame decoder for the single-thread resident pump (Issue #4).

    Bytes from any number of recv() calls are appended with feed(); complete frames are pulled
    one at a time with pop_frame() so the caller can raise the post-auth frame limit between
    frames (register_ack coalesced with a >64KB RPC frame). Partial frames are carried across
    pump ticks and never block. ``partial_since`` is the monotonic time of the last byte progress
    while an incomplete frame is buffered (None when the buffer is empty).
    """

    __slots__ = ("_buf", "_max_frame_bytes", "partial_since")

    def __init__(self, max_frame_bytes):
        self._buf = bytearray()
        self._max_frame_bytes = int(max_frame_bytes)
        self.partial_since = None

    def set_max_frame_bytes(self, n):
        if n <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self._max_frame_bytes = int(n)

    def feed(self, data, now=None):
        if not data:
            return
        self._buf += data
        self.partial_since = mono() if now is None else now

    def has_partial(self):
        return len(self._buf) > 0

    def buffered(self):
        return len(self._buf)

    def reset(self):
        self._buf = bytearray()
        self.partial_since = None

    def pop_frame(self):
        """Return one complete payload, or None if more bytes are required; raise FrameError on bad length."""
        buf = self._buf
        if len(buf) < 4:
            return None
        (length,) = _LEN.unpack_from(buf, 0)
        if length == 0 or length > self._max_frame_bytes:
            raise FrameError("invalid frame length %d (max=%d)" % (length, self._max_frame_bytes))
        end = 4 + length
        if len(buf) < end:
            return None
        payload = bytes(buf[4:end])
        del buf[:end]
        if not buf:
            self.partial_since = None
        return payload
