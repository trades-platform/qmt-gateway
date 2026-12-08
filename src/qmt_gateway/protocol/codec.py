"""Wire codec sniffing (JSON / MessagePack), negotiation, and hard-rule validation (§4.1, §4.2).

Northbound inbound frames are decoded with ``strict_inbound=True`` (design D18, doc §20.9): nesting depth ≤ 32 and
no duplicate map key at any depth, for JSON and MessagePack alike. Handshake frames use ``decode_json_strict_nodup``.
The Agent link keeps the default ``strict_inbound=False`` behaviour (only recursion was replaced by iteration).
"""

from __future__ import annotations

import itertools
import json
import math
import re
import struct
from collections.abc import Sequence
from typing import Any, TypeVar

import msgspec

from qmt_gateway.constants import PROTOCOL_VERSION
from qmt_gateway.protocol.envelope import Envelope, ErrorBody
from qmt_gateway.protocol.errors import BadFrameError, UnsupportedVersionError

T = TypeVar("T")

CODEC_JSON: str = "json"
CODEC_MSGPACK: str = "msgpack"
SUPPORTED_CODECS: tuple[str, ...] = (CODEC_JSON, CODEC_MSGPACK)
# Maximum container nesting of a northbound frame; the top-level envelope map counts as depth 1.
STRICT_MAX_DEPTH: int = 32

_JSON_ENVELOPE_DECODER = msgspec.json.Decoder(Envelope)
_MSGPACK_ENVELOPE_DECODER = msgspec.msgpack.Decoder(Envelope)
_JSON_ENCODER = msgspec.json.Encoder()
_MSGPACK_ENCODER = msgspec.msgpack.Encoder()


def sniff_codec(frame: bytes) -> str:
    """Detect wire encoding strictly from first byte (§3.4, §4.2).

    0x7B ('{') -> JSON (leading whitespace forbidden).
    0x80..0x8F / 0xDE / 0xDF -> MessagePack map.
    Anything else -> BadFrameError.
    """
    if not frame:
        raise BadFrameError("empty frame")
    b0 = frame[0]
    if b0 == 0x7B:
        return CODEC_JSON
    if (0x80 <= b0 <= 0x8F) or b0 in (0xDE, 0xDF):
        return CODEC_MSGPACK
    raise BadFrameError(f"unsupported frame lead byte: 0x{b0:02x}")


def _check_json_model_value(val: Any) -> bool:
    """Iteratively ensure ``val`` complies with the §4.1 JSON data model subset (no NaN/Inf, no bytes/ext, str keys).

    ``msgspec.Raw`` is accepted as trusted, Gateway-produced JSON (persisted event ``payload_json`` re-used for event
    frames and ``read_events``) and is not inspected; client-supplied bytes never reach the encoder as ``Raw``.
    Returns True when at least one ``Raw`` value was seen.
    """
    has_raw = False
    stack: list[Any] = [val]
    while stack:
        cur = stack.pop()
        if cur is None or isinstance(cur, (bool, int, str)):
            continue
        if isinstance(cur, float):
            if not math.isfinite(cur):
                raise BadFrameError("non-finite float (NaN/Inf) forbidden on wire")
            continue
        if isinstance(cur, msgspec.Raw):
            has_raw = True
            continue
        if isinstance(cur, (bytes, bytearray, memoryview, msgspec.msgpack.Ext)):
            raise BadFrameError(f"forbidden binary/ext type on wire: {type(cur).__name__}")
        if isinstance(cur, list):
            stack.extend(reversed(cur))
            continue
        if isinstance(cur, dict):
            items: list[Any] = []
            for k, v in cur.items():
                if not isinstance(k, str):
                    raise BadFrameError(f"map key must be str, got {type(k).__name__}")
                items.append(v)
            stack.extend(reversed(items))
            continue
        if isinstance(cur, msgspec.Struct):
            stack.extend(getattr(cur, fname) for fname in reversed(cur.__struct_fields__))
            continue
        raise BadFrameError(f"unsupported wire value type: {type(cur).__name__}")
    return has_raw


def encode_envelope(
    *,
    t: str,
    ts_us: int,
    codec: str = CODEC_JSON,
    v: int = PROTOCOL_VERSION,
    id: int | None = None,
    sid: int | None = None,
    m: str | None = None,
    aseq: int | None = None,
    acc: str | None = None,
    seq: int | None = None,
    pseq: int | None = None,
    own: str | None = None,
    p: Any = None,
    e: ErrorBody | None = None,
) -> bytes:
    """Encode an envelope in JSON or MessagePack map format with strict finiteness validation.

    ``own`` is omitted when None. ``p``/``e.data`` may contain trusted JSON ``msgspec.Raw`` values: JSON frames embed
    them verbatim, MessagePack frames transcode them so the result equals encoding the decoded value.
    """
    obj: dict[str, Any] = {"v": v, "t": t, "ts_us": ts_us}
    if id is not None:
        obj["id"] = id
    if sid is not None:
        obj["sid"] = sid
    if m is not None:
        obj["m"] = m
    if aseq is not None:
        obj["aseq"] = aseq
    if acc is not None:
        obj["acc"] = acc
    if seq is not None:
        obj["seq"] = seq
    if pseq is not None:
        obj["pseq"] = pseq
    if own is not None:
        obj["own"] = own
    has_raw = False
    if p is not None:
        has_raw = _check_json_model_value(p)
        obj["p"] = p
    if e is not None:
        if e.data is not None:
            has_raw = _check_json_model_value(e.data) or has_raw
        obj["e"] = e

    if codec == CODEC_JSON:
        raw = _JSON_ENCODER.encode(obj)
        if not raw or raw[0] != 0x7B:
            raise BadFrameError("encoded JSON does not start with '{'")
        return raw
    if codec == CODEC_MSGPACK:
        if has_raw:
            # Trusted Raw values hold JSON text: transcode instead of embedding JSON bytes in a MessagePack frame.
            return _MSGPACK_ENCODER.encode(msgspec.json.decode(_JSON_ENCODER.encode(obj)))
        return _MSGPACK_ENCODER.encode(obj)
    raise BadFrameError(f"unknown codec: {codec}")


def decode_envelope(frame: bytes, *, strict_inbound: bool = False) -> tuple[Envelope, str]:
    """Sniff codec, validate wire hard rules, and decode Envelope with lazy `p`.

    ``strict_inbound=True`` (northbound inbound frames, D18) additionally rejects nesting deeper than
    ``STRICT_MAX_DEPTH`` and duplicate map keys at any depth. In both modes excessive nesting surfaces as
    ``BadFrameError``, never ``RecursionError``.
    """
    codec = sniff_codec(frame)
    try:
        if strict_inbound:
            if codec == CODEC_JSON:
                decode_json_strict_nodup(frame)
                env = _JSON_ENVELOPE_DECODER.decode(frame)
            else:
                _scan_msgpack_strict(frame, STRICT_MAX_DEPTH)
                env = _MSGPACK_ENVELOPE_DECODER.decode(frame)
        elif codec == CODEC_JSON:
            env = _JSON_ENVELOPE_DECODER.decode(frame)
        else:
            # Validate msgpack strictly obeys JSON model (str keys, no ext/bin, no NaN/Inf)
            plain = msgspec.msgpack.decode(frame)
            if not isinstance(plain, dict):
                raise BadFrameError("msgpack top-level must be map")
            _check_json_model_value(plain)
            env = _MSGPACK_ENVELOPE_DECODER.decode(frame)
    except BadFrameError:
        raise
    except msgspec.DecodeError as exc:
        raise BadFrameError(f"decode error ({codec}): {exc}") from exc
    except RecursionError:
        raise BadFrameError(f"frame nesting too deep ({codec})") from None

    if env.v != PROTOCOL_VERSION:
        raise UnsupportedVersionError(env.v)
    return env, codec


class _DuplicateKeyError(ValueError):
    pass


def _pairs_nodup(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out = dict(pairs)
    if len(out) != len(pairs):
        raise _DuplicateKeyError("duplicate key")
    return out


def _reject_constant(name: str) -> Any:
    raise ValueError(f"forbidden JSON constant {name}")


def _parse_finite_float(text: str) -> float:
    val = float(text)
    if not math.isfinite(val):
        raise ValueError("non-finite number")
    return val


# The closing quote is optional so that a match starting at a quote always succeeds: an unterminated string
# swallows the rest of the frame in one pass instead of being retried at every later (escaped) quote, which would
# make the scan quadratic. Such a frame is invalid JSON and is rejected by the parser afterwards.
_JSON_STRING_RE = re.compile(rb'"[^"\\]*(?:\\.[^"\\]*)*"?', re.DOTALL)
_JSON_NON_BRACKET_BYTES = bytes(b for b in range(256) if b not in b"[]{}")
_JSON_DEPTH_DELTA: tuple[int, ...] = tuple(1 if b in b"[{" else -1 if b in b"]}" else 0 for b in range(256))


def _json_depth_prescan(frame: bytes, max_depth: int) -> None:
    """Linear bracket scan outside string literals; rejects nesting deeper than ``max_depth`` before any parse."""
    brackets = _JSON_STRING_RE.sub(b"", frame).translate(None, _JSON_NON_BRACKET_BYTES)
    if max(itertools.accumulate(map(_JSON_DEPTH_DELTA.__getitem__, brackets)), default=0) > max_depth:
        raise BadFrameError(f"JSON nesting deeper than {max_depth}")


def decode_json_strict_nodup(frame: bytes, *, max_depth: int = STRICT_MAX_DEPTH) -> dict[str, Any]:
    """Strictly decode a JSON object frame (northbound handshake frames, D9/D18).

    First a linear pre-scan bounds nesting depth (≤ ``max_depth``), then ``json.loads`` with an
    ``object_pairs_hook`` rejects duplicate keys at any depth. NaN/Infinity, non-finite numbers, invalid UTF-8,
    non-object frames and excessive nesting all raise ``BadFrameError`` (``E_BAD_FRAME``).
    """
    if not frame or frame[0] != 0x7B:
        raise BadFrameError("frame must be a JSON object starting with '{'")
    _json_depth_prescan(frame, max_depth)
    try:
        obj = json.loads(
            bytes(frame).decode("utf-8"),
            object_pairs_hook=_pairs_nodup,
            parse_constant=_reject_constant,
            parse_float=_parse_finite_float,
        )
    except _DuplicateKeyError:
        raise BadFrameError("duplicate JSON object key") from None
    except (UnicodeDecodeError, ValueError):
        raise BadFrameError("invalid JSON frame") from None
    except RecursionError:
        raise BadFrameError("JSON nesting too deep") from None
    if not isinstance(obj, dict):
        raise BadFrameError("frame must be a JSON object")
    return obj


_MP_INT_SIZES: dict[int, int] = {0xCC: 1, 0xCD: 2, 0xCE: 4, 0xCF: 8, 0xD0: 1, 0xD1: 2, 0xD2: 4, 0xD3: 8}


def _scan_msgpack_strict(buf: bytes, max_depth: int) -> None:
    """Single iterative pass over a MessagePack frame (D18).

    Checks: top-level map, nesting ≤ ``max_depth``, str map keys without duplicates at any depth, no bin/ext/reserved
    types, finite floats, declared lengths within the frame and no trailing bytes.
    """
    n = len(buf)
    if n == 0 or not (0x80 <= buf[0] <= 0x8F or buf[0] in (0xDE, 0xDF)):
        raise BadFrameError("msgpack top-level must be map")
    pos = 0
    remaining: list[int] = []  # tokens still expected per open container (maps count keys and values)
    keysets: list[set[bytes] | None] = []
    while True:
        if pos >= n:
            raise BadFrameError("truncated msgpack frame")
        is_key = bool(remaining) and keysets[-1] is not None and remaining[-1] % 2 == 0
        b = buf[pos]
        pos += 1
        count = -1
        is_map = False
        slen = -1
        if b <= 0x7F or b >= 0xE0 or b in (0xC0, 0xC2, 0xC3):
            pass
        elif b <= 0x8F:
            count, is_map = b & 0x0F, True
        elif b <= 0x9F:
            count = b & 0x0F
        elif b <= 0xBF:
            slen = b & 0x1F
        elif b in (0xCA, 0xCB):
            size = 4 if b == 0xCA else 8
            if pos + size > n:
                raise BadFrameError("truncated msgpack frame")
            if not math.isfinite(struct.unpack_from(">f" if size == 4 else ">d", buf, pos)[0]):
                raise BadFrameError("non-finite float (NaN/Inf) forbidden on wire")
            pos += size
        elif b in _MP_INT_SIZES:
            pos += _MP_INT_SIZES[b]
        elif b in (0xD9, 0xDA, 0xDB, 0xDC, 0xDD, 0xDE, 0xDF):
            width = 1 if b == 0xD9 else (2 if b in (0xDA, 0xDC, 0xDE) else 4)
            if pos + width > n:
                raise BadFrameError("truncated msgpack frame")
            length = int.from_bytes(buf[pos : pos + width], "big")
            pos += width
            if b <= 0xDB:
                slen = length
            else:
                count, is_map = length, b >= 0xDE
        else:
            raise BadFrameError(f"forbidden msgpack type 0x{b:02x} (bin/ext/reserved)")
        if pos > n:
            raise BadFrameError("truncated msgpack frame")
        if slen >= 0:
            if pos + slen > n:
                raise BadFrameError("truncated msgpack frame")
            if is_key:
                key = buf[pos : pos + slen]
                seen = keysets[-1]
                assert seen is not None
                if key in seen:
                    raise BadFrameError("duplicate map key")
                seen.add(key)
            pos += slen
        elif is_key:
            raise BadFrameError("map key must be str")
        if count >= 0:
            if len(remaining) + 1 > max_depth:
                raise BadFrameError(f"msgpack nesting deeper than {max_depth}")
            tokens = count * 2 if is_map else count
            if tokens > n - pos:
                raise BadFrameError("msgpack container length exceeds frame")
            if tokens:
                remaining.append(tokens)
                keysets.append(set() if is_map else None)
                continue
        while remaining:
            remaining[-1] -= 1
            if remaining[-1]:
                break
            remaining.pop()
            keysets.pop()
        else:
            if pos != n:
                raise BadFrameError("trailing bytes after msgpack value")
            return


def decode_payload(
    raw: msgspec.Raw | msgspec.UnsetType | None,
    codec: str,
    target_type: type[T],
) -> T:
    """Decode delayed `Envelope.p` into the target DTO Struct or dict."""
    if raw is None or isinstance(raw, msgspec.UnsetType):
        raise BadFrameError("missing payload 'p'")
    try:
        if codec == CODEC_JSON:
            return msgspec.json.decode(raw, type=target_type)
        if codec == CODEC_MSGPACK:
            return msgspec.msgpack.decode(raw, type=target_type)
    except msgspec.DecodeError as exc:
        raise BadFrameError(f"payload decode error ({target_type.__name__}): {exc}") from exc
    raise BadFrameError(f"unknown codec: {codec}")


def decode_payload_dict(raw: msgspec.Raw | msgspec.UnsetType | None, codec: str) -> dict[str, Any]:
    if raw is None or isinstance(raw, msgspec.UnsetType):
        return {}
    try:
        if codec == CODEC_JSON:
            res = msgspec.json.decode(raw, type=dict[str, Any] | None)
        elif codec == CODEC_MSGPACK:
            res = msgspec.msgpack.decode(raw, type=dict[str, Any] | None)
        else:
            raise BadFrameError(f"unknown codec: {codec}")
    except msgspec.DecodeError as exc:
        raise BadFrameError(f"payload dict decode error ({codec}): {exc}") from exc
    return {} if res is None else res


def negotiate_codec(
    server_preference: Sequence[str],
    client_supported: Sequence[str],
) -> str:
    """Select first codec in server_preference supported by client; fallback to json."""
    client_set = set(client_supported)
    for c in server_preference:
        if c in client_set and c in SUPPORTED_CODECS:
            return c
    return CODEC_JSON


def negotiate_codec_strict(
    server_preference: Sequence[str],
    client_supported: Sequence[str],
) -> str | None:
    """Northbound negotiation: first server-preferred codec the client supports, or None (never falls back)."""
    client_set = set(client_supported)
    for c in server_preference:
        if c in client_set and c in SUPPORTED_CODECS:
            return c
    return None
