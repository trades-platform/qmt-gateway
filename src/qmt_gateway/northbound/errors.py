"""Northbound error exit (design D11): fixed message text per code + per-code ``data`` whitelist.

Every error that leaves the hub (``rpc_resp.e``, ``auth_fail.e``) is built by :func:`error_body` /
:func:`body_from_exception`: ``msg`` never carries internal text (account ids, order numbers, stack traces), and
``data`` is rebuilt from the whitelisted shape of ``nb_wire.ERROR_DATA_TYPES`` (codes not listed carry no data).
Texts equal the golden vectors under ``tests/fixtures/wire_golden/northbound/``.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

import msgspec

from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_AGENT_DEGRADED,
    E_AGENT_OFFLINE,
    E_AUTH_FAILED,
    E_BAD_FRAME,
    E_BUSY,
    E_DUPLICATE_SESSION,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
    E_ORDER_TERMINAL,
    E_PAYLOAD_TOO_LARGE,
    E_QUOTE_SOURCE_UNAVAILABLE,
    E_RISK_QUOTE_STANDBY,
    E_SAFE_MODE,
    E_SESSION_CLOSED,
    E_SESSION_QUARANTINED,
    E_SESSION_REPLACED,
    E_TIMEOUT,
    E_UNAUTHENTICATED,
    E_UNKNOWN_ACCOUNT,
    E_UNSUPPORTED_QUOTE_LEVEL,
    E_UNSUPPORTED_VERSION,
    ERROR_CODE_NUMBERS,
    NB_ERROR_CODE_NUMBERS,
)
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.models import OrderSnapshot
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.envelope import ErrorBody

log = logging.getLogger("qmt_gateway.northbound.errors")

_EXPLICIT: dict[str, str] = {
    E_BAD_FRAME: "bad frame",
    E_UNSUPPORTED_VERSION: "unsupported version",
    E_UNAUTHENTICATED: "unauthenticated",
    E_AUTH_FAILED: "authentication failed",
    E_FORBIDDEN: "forbidden",
    E_INVALID_PARAM: "invalid parameter",
    E_METHOD_NOT_FOUND: "method not found",
    E_TIMEOUT: "timeout",
    E_BUSY: "busy",
    E_SESSION_CLOSED: "session closed",
    E_SESSION_REPLACED: "session replaced",
    E_PAYLOAD_TOO_LARGE: "payload too large",
    E_NOT_FOUND: "not found",
    E_INTERNAL: "internal error",
    E_UNKNOWN_ACCOUNT: "unknown account",
    E_AGENT_OFFLINE: "agent offline",
    E_ACCOUNT_NOT_READY: "account not ready",
    E_AGENT_DEGRADED: "agent degraded",
    E_SAFE_MODE: "safe mode",
    E_UNSUPPORTED_QUOTE_LEVEL: "unsupported quote level",
    E_QUOTE_SOURCE_UNAVAILABLE: "quote source unavailable",
    E_IDEMPOTENCY_CONFLICT: "idempotency conflict",
    E_ORDER_NOT_FOUND: "order not found",
    E_ORDER_TERMINAL: "order terminal",
    E_DUPLICATE_SESSION: "duplicate session",
    E_SESSION_QUARANTINED: "session quarantined",
    E_RISK_QUOTE_STANDBY: "live orders are paused while standby quotes are active",
}


# ``E_FORBIDDEN.data.reason`` values that may leave the hub: quote quota (D14), and a background worker asking for
# history while orders may be placed. Other reasons are dropped.
FORBIDDEN_REASONS: frozenset[str] = frozenset({"max_quote_symbols", "market_hours"})


def _derived_text(code: str) -> str:
    return code.removeprefix("E_").lower().replace("_", " ")


# Fixed text for every known code: explicit entries above, the rest derived from the code name itself.
NB_ERROR_MESSAGES: Mapping[str, str] = MappingProxyType(
    {
        **{c: _derived_text(c) for c in (*ERROR_CODE_NUMBERS, *NB_ERROR_CODE_NUMBERS)},
        **_EXPLICIT,
    }
)


def message_for(code: str) -> str:
    return NB_ERROR_MESSAGES.get(code, NB_ERROR_MESSAGES[E_INTERNAL])


def _as_mapping(data: Any) -> Mapping[str, Any] | None:
    if isinstance(data, Mapping):
        return data
    if isinstance(data, msgspec.Struct):
        return {f: getattr(data, f) for f in data.__struct_fields__}
    return None


def _idempotency_data(data: Any) -> w.IdempotencyConflictData:
    if isinstance(data, w.IdempotencyConflictData):
        return data
    if isinstance(data, OrderSnapshot):
        return w.IdempotencyConflictData(reason="conflict", existing=data)
    m = _as_mapping(data)
    if m is not None:
        existing = m.get("existing")
        if m.get("reason", "conflict") == "conflict":
            if isinstance(existing, OrderSnapshot):
                return w.IdempotencyConflictData(reason="conflict", existing=existing)
            uid, cuid = m.get("existing_order_uid"), m.get("cancel_uid")
            if isinstance(uid, int) and isinstance(cuid, int) and uid >= 1 and cuid >= 1:
                return w.IdempotencyConflictData(reason="conflict", existing_order_uid=uid, cancel_uid=cuid)
    # Unknown or out-of-scope shapes reveal nothing (fail closed).
    return w.IdempotencyConflictData(reason="conflict_out_of_scope")


def _convert(code: str, shape: type[msgspec.Struct], data: Any) -> msgspec.Struct | None:
    m = _as_mapping(data)
    if m is None:
        return None
    filtered = {k: v for k, v in m.items() if k in shape.__struct_fields__ and v is not None}
    if code == E_FORBIDDEN and filtered.get("reason") not in FORBIDDEN_REASONS:
        filtered.pop("reason", None)
    if not filtered:
        return None
    try:
        return msgspec.convert(filtered, type=shape, strict=True)
    except (msgspec.ValidationError, TypeError):
        log.debug("dropping non-conforming %s error data", code)
        return None


def sanitize_data(code: str, data: Any) -> msgspec.Struct | None:
    """Rebuild ``data`` from the whitelisted per-code shape; anything not representable is dropped.

    ``E_IDEMPOTENCY_CONFLICT`` always carries a ``reason`` (unknown shapes -> ``conflict_out_of_scope``); ``E_BUSY``
    always carries a ``reason`` (a busy error raised below the hub — Agent link saturation — is ``agent_busy``);
    ``E_FORBIDDEN.reason`` only takes values of :data:`FORBIDDEN_REASONS`.
    """
    shape = w.ERROR_DATA_TYPES.get(code)
    if shape is None:
        return None
    if code == E_IDEMPOTENCY_CONFLICT:
        return _idempotency_data(data)
    out = _convert(code, shape, data) if data is not None else None
    if out is None and code == E_BUSY:
        return w.BusyData(reason="agent_busy")
    return out


def error_body(code: str, data: Any = None) -> ErrorBody:
    """Wire error for ``code`` (unknown codes collapse to ``E_INTERNAL``) with fixed text and sanitized data."""
    if code not in NB_ERROR_MESSAGES:
        code, data = E_INTERNAL, None
    return ErrorBody(code=code, msg=message_for(code), data=sanitize_data(code, data))


def body_from_exception(exc: BaseException) -> ErrorBody:
    """``GatewayError`` keeps its code (+ whitelisted data); everything else is ``E_INTERNAL`` without details."""
    if isinstance(exc, GatewayError):
        return error_body(exc.code, exc.data)
    return error_body(E_INTERNAL)
