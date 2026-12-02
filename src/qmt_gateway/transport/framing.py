"""uint32_be length-prefixed framing with O(1) amortized buffer compaction (§3.4)."""

from __future__ import annotations

import struct

_LEN_STRUCT = struct.Struct(">I")
_COMPACT_THRESHOLD = 65536


class FrameError(Exception):
    """Raised on zero-length or oversized frame header before allocating payload buffer."""


def encode_frame(payload: bytes, *, max_frame_bytes: int | None = None) -> bytes:
    n = len(payload)
    if n == 0:
        raise FrameError("cannot encode empty frame")
    if max_frame_bytes is not None and n > max_frame_bytes:
        raise FrameError(f"frame length {n} exceeds max_frame_bytes {max_frame_bytes}")
    return _LEN_STRUCT.pack(n) + payload


class FrameDecoder:
    """Streaming uint32_be frame decoder with zero payload allocation on bad header."""

    __slots__ = ("_max_frame_bytes", "_buf", "_pos", "_expected_len")

    def __init__(self, max_frame_bytes: int) -> None:
        self._max_frame_bytes = max_frame_bytes
        self._buf = bytearray()
        self._pos = 0
        self._expected_len: int | None = None

    @property
    def max_frame_bytes(self) -> int:
        return self._max_frame_bytes

    def set_max_frame_bytes(self, n: int) -> None:
        if n <= 0:
            raise ValueError("max_frame_bytes must be positive")
        self._max_frame_bytes = n

    def feed(self, data: bytes | bytearray | memoryview) -> list[bytes]:
        """Feed incoming bytes and return zero or more complete frame payloads.

        Validates the 4-byte length header strictly before buffering/allocating
        payload bytes (T-FRM-02).
        """
        frames: list[bytes] = []
        mv = memoryview(data)
        offset = 0
        total = len(mv)

        while offset < total:
            if self._expected_len is None:
                buffered = len(self._buf) - self._pos
                need = 4 - buffered
                if total - offset < need:
                    self._buf.extend(mv[offset:])
                    break
                if buffered == 0:
                    (length,) = _LEN_STRUCT.unpack_from(mv, offset)
                    offset += 4
                else:
                    self._buf.extend(mv[offset : offset + need])
                    offset += need
                    (length,) = _LEN_STRUCT.unpack_from(self._buf, self._pos)
                    self._pos += 4
                if length == 0 or length > self._max_frame_bytes:
                    self.reset()
                    raise FrameError(
                        f"invalid frame length {length} (max={self._max_frame_bytes})"
                    )
                self._expected_len = length

            # Now _expected_len is validated and in [1, max_frame_bytes]
            expected = self._expected_len
            buffered = len(self._buf) - self._pos
            if buffered == 0 and (total - offset) >= expected:
                frames.append(bytes(mv[offset : offset + expected]))
                offset += expected
                self._expected_len = None
            else:
                need = expected - buffered
                take = min(need, total - offset)
                self._buf.extend(mv[offset : offset + take])
                offset += take
                if len(self._buf) - self._pos >= expected:
                    start = self._pos
                    end = start + expected
                    frames.append(bytes(self._buf[start:end]))
                    self._pos = end
                    self._expected_len = None

        if self._pos > 0:
            if self._pos == len(self._buf):
                self._buf.clear()
                self._pos = 0
            elif self._pos >= _COMPACT_THRESHOLD and self._pos * 2 >= len(self._buf):
                del self._buf[: self._pos]
                self._pos = 0

        return frames

    def reset(self) -> None:
        self._buf.clear()
        self._pos = 0
        self._expected_len = None
