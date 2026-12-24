"""Northbound reconnect backoff and strict ``auth_fail`` decoding (design D21 "退避").

Only ``Backoff.next_delay()/on_handshake_ok()/maybe_reset()`` of the Agent-link policy are reused (Full Jitter,
base 0.2 s, cap 5 s, reset after 10 s of stable session); ``delay_for_error()`` is never used.

| class | trigger | delay |
|---|---|---|
| normal | transport/protocol errors, gaps, ``hb_timeout``, ``client_overflow``, ``bye{server_stop}``, malformed
  ``auth_fail``, TLS failures, gateway id mismatch | Full Jitter 0.2 s … 5 s |
| auth | ``E_AUTH_FAILED``, ``E_FORBIDDEN``, ``E_DUPLICATE_SESSION``, other counted handshake codes (``E_BAD_FRAME``,
  ``E_UNAUTHENTICATED``, ``E_UNSUPPORTED_VERSION``) and ``E_INVALID_PARAM``, server proof failure, channel binding
  unavailable, ``bye{revoked}`` | 30 s + U(0, 2) s |
| quarantine | ``E_SESSION_QUARANTINED{retry_after_ms}`` (unauthenticated hint) |
  clamp(ms, 1000, 120000)/1000 + U(0, 0.5) s |
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Any

from qmt_gateway.constants import (
    E_AUTH_FAILED,
    E_BAD_FRAME,
    E_DUPLICATE_SESSION,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_SESSION_QUARANTINED,
    E_UNAUTHENTICATED,
    E_UNSUPPORTED_VERSION,
    MSG_AUTH_FAIL,
)
from qmt_gateway.protocol.codec import decode_json_strict_nodup
from qmt_gateway.protocol.errors import BadFrameError
from qmt_gateway.transport.backoff import Backoff

AUTH_CLASS_CODES: frozenset[str] = frozenset(
    {
        E_AUTH_FAILED,
        E_FORBIDDEN,
        E_DUPLICATE_SESSION,
        E_BAD_FRAME,
        E_UNAUTHENTICATED,
        E_UNSUPPORTED_VERSION,
        E_INVALID_PARAM,
    }
)
HANDSHAKE_ERROR_CODES: frozenset[str] = AUTH_CLASS_CODES | {E_SESSION_QUARANTINED}
RETRY_AFTER_MAX_MS = 2**31 - 1
QUARANTINE_MIN_MS = 1000
QUARANTINE_MAX_MS = 120000
AUTH_DELAY_S = 30.0
AUTH_JITTER_S = 2.0
QUARANTINE_JITTER_S = 0.5


class HandshakeProtocolError(Exception):
    """A handshake frame from the server violated the protocol (strict decode failure)."""


@dataclass(frozen=True, slots=True)
class AuthFail:
    code: str
    retry_after_ms: int | None = None
    field: str | None = None


def decode_auth_fail(frame: bytes) -> AuthFail:
    """Strict decode of ``auth_fail`` (JSON, no duplicate keys, known code, valid ``retry_after_ms``)."""
    try:
        obj = decode_json_strict_nodup(frame)
    except BadFrameError:
        raise HandshakeProtocolError("auth_fail is not strict JSON") from None
    if not set(obj) <= {"v", "t", "ts_us", "e"} or type(obj.get("v")) is not int or obj["v"] != 1:
        raise HandshakeProtocolError("bad auth_fail envelope")
    if obj.get("t") != MSG_AUTH_FAIL or type(obj.get("ts_us")) is not int:
        raise HandshakeProtocolError("bad auth_fail envelope")
    e = obj.get("e")
    if not isinstance(e, dict) or not set(e) <= {"code", "msg", "data"}:
        raise HandshakeProtocolError("bad auth_fail error body")
    code = e.get("code")
    if not isinstance(code, str) or code not in HANDSHAKE_ERROR_CODES:
        raise HandshakeProtocolError("unknown auth_fail code")
    if "msg" in e and not isinstance(e["msg"], str):
        raise HandshakeProtocolError("bad auth_fail message")
    data: Any = e.get("data")
    if code == E_SESSION_QUARANTINED:
        if not isinstance(data, dict) or set(data) != {"retry_after_ms"}:
            raise HandshakeProtocolError("bad quarantine data")
        ms = data["retry_after_ms"]
        if type(ms) is not int or not 0 <= ms <= RETRY_AFTER_MAX_MS:
            raise HandshakeProtocolError("bad retry_after_ms")
        return AuthFail(code=code, retry_after_ms=ms)
    if data is not None and not isinstance(data, dict):
        raise HandshakeProtocolError("bad auth_fail data")
    field_val = data.get("field") if isinstance(data, dict) and isinstance(data.get("field"), str) else None
    return AuthFail(code=code, field=field_val)


class NbBackoff:
    """Reconnect delays of one client (see module table); ``rng`` drives every jitter (tests inject a seeded one)."""

    def __init__(self, rng: random.Random) -> None:
        self._rng = rng
        self._b = Backoff(base=0.2, cap=5.0, stable_reset_s=10.0, rng=rng.random)

    def normal(self) -> float:
        return self._b.next_delay()

    def auth(self) -> float:
        return AUTH_DELAY_S + self._rng.uniform(0.0, AUTH_JITTER_S)

    def quarantine(self, retry_after_ms: int) -> float:
        ms = min(max(retry_after_ms, QUARANTINE_MIN_MS), QUARANTINE_MAX_MS)
        return ms / 1000.0 + self._rng.uniform(0.0, QUARANTINE_JITTER_S)

    def on_handshake_ok(self, now_mono: float) -> None:
        self._b.on_handshake_ok(now_mono)

    def maybe_reset(self, now_mono: float) -> bool:
        return self._b.maybe_reset(now_mono)

    @property
    def attempt(self) -> int:
        return self._b.attempt


__all__ = [
    "AUTH_CLASS_CODES",
    "AuthFail",
    "HANDSHAKE_ERROR_CODES",
    "HandshakeProtocolError",
    "NbBackoff",
    "decode_auth_fail",
]
