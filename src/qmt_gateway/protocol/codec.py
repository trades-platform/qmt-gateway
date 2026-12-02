"""Wire codec sniffing (JSON / MessagePack), negotiation, and hard-rule validation (§4.1, §4.2)."""

from __future__ import annotations

import math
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


def _check_json_model_value(val: Any) -> None:
    """Ensure value strictly complies with §4.1 JSON data model subset (no NaN/Inf, no bytes/ext, str keys)."""
    if val is None or isinstance(val, (bool, int, str)):
        return
    if isinstance(val, float):
        if not math.isfinite(val):
            raise BadFrameError("non-finite float (NaN/Inf) forbidden on wire")
        return
    if isinstance(val, (bytes, bytearray, memoryview, msgspec.msgpack.Ext)):
        raise BadFrameError(f"forbidden binary/ext type on wire: {type(val).__name__}")
    if isinstance(val, list):
        for item in val:
            _check_json_model_value(item)
        return
    if isinstance(val, dict):
        for k, v in val.items():
            if not isinstance(k, str):
                raise BadFrameError(f"map key must be str, got {type(k).__name__}")
            _check_json_model_value(v)
        return
    if isinstance(val, msgspec.Struct):
        for fname in val.__struct_fields__:
            _check_json_model_value(getattr(val, fname))
        return
    raise BadFrameError(f"unsupported wire value type: {type(val).__name__}")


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
    p: Any = None,
    e: ErrorBody | None = None,
) -> bytes:
    """Encode an envelope in JSON or MessagePack map format with strict finiteness validation."""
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
    if p is not None:
        _check_json_model_value(p)
        obj["p"] = p
    if e is not None:
        if e.data is not None:
            _check_json_model_value(e.data)
        obj["e"] = e

    if codec == CODEC_JSON:
        raw = _JSON_ENCODER.encode(obj)
        if not raw or raw[0] != 0x7B:
            raise BadFrameError("encoded JSON does not start with '{'")
        return raw
    if codec == CODEC_MSGPACK:
        return _MSGPACK_ENCODER.encode(obj)
    raise BadFrameError(f"unknown codec: {codec}")


def decode_envelope(frame: bytes) -> tuple[Envelope, str]:
    """Sniff codec, validate wire hard rules, and decode Envelope with lazy `p`."""
    codec = sniff_codec(frame)
    try:
        if codec == CODEC_JSON:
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

    if env.v != PROTOCOL_VERSION:
        raise UnsupportedVersionError(env.v)
    return env, codec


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
