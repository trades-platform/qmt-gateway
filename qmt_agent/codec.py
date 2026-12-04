# -*- coding: utf-8 -*-
"""Wire codec for qmt_agent: JSON (stdlib) + optional MessagePack plugin (Py3.6, §4.2, §5.9)."""

import json
import math

try:
    import msgpack as _msgpack
except ImportError:
    _msgpack = None

from qmt_agent.constants import PROTOCOL_VERSION
from qmt_agent.normalize import _DBL_SENTINEL_ABS

CODEC_JSON = "json"
CODEC_MSGPACK = "msgpack"


class CodecError(Exception):
    pass


def msgpack_available():
    return _msgpack is not None


def _json_default(o):
    """Duck-typed fallback serializer without importing pandas/numpy (§5.9, Carbon P1-5)."""
    iso = getattr(o, "isoformat", None)
    if iso is not None:
        s = iso()
        return None if s == "NaT" else s
    # Multi-element numpy arrays expose both .tolist() and .item() (where .item() raises ValueError)
    tolist = getattr(o, "tolist", None)
    if tolist is not None and getattr(o, "ndim", 1) > 0:
        return sanitize_for_wire(tolist())
    item = getattr(o, "item", None)
    if item is not None:
        try:
            v = item()
        except (ValueError, TypeError):
            if tolist is not None:
                return sanitize_for_wire(tolist())
            raise TypeError("not JSON serializable: %s" % type(o).__name__)
        if v is None or isinstance(v, (bool, int, float, str)):
            if isinstance(v, float):
                return _wire_float(v)
            return v
        iso2 = getattr(v, "isoformat", None)
        return iso2() if iso2 is not None else str(v)
    if tolist is not None:
        return sanitize_for_wire(tolist())
    if isinstance(o, (bytes, bytearray)):
        try:
            return bytes(o).decode("gbk")
        except UnicodeDecodeError:
            return bytes(o).decode("latin-1")
    if type(o).__name__ == "datetime64":
        return str(o)
    raise TypeError("not JSON serializable: %s" % type(o).__name__)


def _wire_float(f):
    """NaN/±Inf and host DBL_MAX-class sentinels (|f| >= 1e300, #6) never reach the wire."""
    if not (-_DBL_SENTINEL_ABS < f < _DBL_SENTINEL_ABS):  # NaN compares False; ±Inf is out of range
        return None
    return f


def sanitize_for_wire(obj):
    """Recursively replace non-finite / DBL_MAX-sentinel floats with None and normalize fallback types."""
    if obj is None or type(obj) is bool or isinstance(obj, (int, str)):
        return obj
    if isinstance(obj, float):
        return _wire_float(obj)
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            out[str(k)] = sanitize_for_wire(v)
        return out
    if isinstance(obj, (list, tuple)):
        return [sanitize_for_wire(x) for x in obj]
    return _json_default(obj)


def sniff_codec(frame):
    if not frame:
        raise CodecError("empty frame")
    b0 = frame[0]
    if b0 == 0x7B:
        return CODEC_JSON
    if (0x80 <= b0 <= 0x8F) or b0 in (0xDE, 0xDF):
        return CODEC_MSGPACK
    raise CodecError("invalid lead byte: 0x%02x" % b0)


def _check_decoded_json_model(val):
    if val is None or type(val) is bool or isinstance(val, (int, str)):
        return
    if isinstance(val, float):
        if not math.isfinite(val):
            raise CodecError("non-finite float in wire frame")
        return
    if isinstance(val, list):
        for item in val:
            _check_decoded_json_model(item)
        return
    if isinstance(val, dict):
        for k, v in val.items():
            if not isinstance(k, str):
                raise CodecError("map key must be str")
            _check_decoded_json_model(v)
        return
    raise CodecError("forbidden wire value type: %s" % type(val).__name__)


def encode_envelope(obj, codec=CODEC_JSON):
    """Encode envelope dict into UTF-8 JSON or MessagePack map bytes."""
    clean = sanitize_for_wire(obj)
    if codec == CODEC_JSON:
        raw = json.dumps(
            clean,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
            default=_json_default,
        ).encode("utf-8")
        if not raw or raw[0] != 0x7B:
            raise CodecError("encoded JSON must start with '{'")
        return raw
    if codec == CODEC_MSGPACK:
        if _msgpack is None:
            raise CodecError("msgpack plugin is not installed")
        return _msgpack.packb(clean, use_bin_type=True)
    raise CodecError("unsupported codec: %s" % codec)


def decode_envelope(frame):
    """Decode wire frame by sniffing first byte. Returns (env_dict, codec)."""
    codec = sniff_codec(frame)
    try:
        if codec == CODEC_JSON:
            def _reject_const(c):
                raise CodecError("non-finite JSON constant: %s" % c)
            obj = json.loads(frame.decode("utf-8"), parse_constant=_reject_const)
        else:
            if _msgpack is None:
                raise CodecError("received msgpack frame but msgpack is not installed")
            try:
                obj = _msgpack.unpackb(frame, raw=False, strict_map_key=True)
            except TypeError:
                # Compatibility with older msgpack < 0.6 wheels lacking strict_map_key kwarg (Carbon P1-5)
                obj = _msgpack.unpackb(frame, raw=False)
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError("decode failed (%s): %s" % (codec, exc))

    if not isinstance(obj, dict):
        raise CodecError("envelope top-level must be object/map")
    _check_decoded_json_model(obj)
    if "v" not in obj or "t" not in obj or "ts_us" not in obj:
        raise CodecError("envelope missing required keys v/t/ts_us")
    if type(obj["v"]) is not int or obj["v"] != PROTOCOL_VERSION:
        raise CodecError("unsupported protocol version: %r" % (obj["v"],))
    if not isinstance(obj["t"], str) or not obj["t"]:
        raise CodecError("envelope 't' must be non-empty str")
    if type(obj["ts_us"]) is not int:
        raise CodecError("envelope 'ts_us' must be int")
    return obj, codec
