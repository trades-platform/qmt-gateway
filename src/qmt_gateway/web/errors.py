"""Error envelope, HTTP status mapping (§4.7), exception handlers, and SPA 404 fallback (§5.3–§5.4)."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.requests import Request
from starlette.responses import FileResponse, Response

from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_AGENT_DEGRADED,
    E_AGENT_OFFLINE,
    E_AUTH_FAILED,
    E_BUSY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_MARKET_CLOSED,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
    E_ORDER_TERMINAL,
    E_PAYLOAD_TOO_LARGE,
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QMT_PERMISSION,
    E_QUOTE_SOURCE_UNAVAILABLE,
    E_RISK_CANCEL_RATE,
    E_RISK_DAILY_ACTIONS,
    E_RISK_PAUSED,
    E_RISK_QUOTE_STANDBY,
    E_RISK_RATE,
    E_SAFE_MODE,
    E_TAKEOVER_PENDING,
    E_TIMEOUT,
    E_TOO_MANY_CONNECTIONS,
    E_UNAUTHENTICATED,
    E_UNKNOWN_ACCOUNT,
    E_UNSUPPORTED_QUOTE_LEVEL,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.web.jsonio import json_response
from qmt_gateway.web.views import ApiError, ErrorEnvelope

log = logging.getLogger("qmt_gateway.web.errors")

HTTP_STATUS: dict[str, int] = {
    E_UNAUTHENTICATED: 401,
    E_AUTH_FAILED: 401,
    E_CONFLICT: 409,
    E_FORBIDDEN: 403,
    E_INVALID_PARAM: 422,
    E_METHOD_NOT_FOUND: 404,
    E_TIMEOUT: 504,
    E_BUSY: 429,
    E_PAYLOAD_TOO_LARGE: 413,
    E_TOO_MANY_CONNECTIONS: 503,
    E_NOT_FOUND: 404,
    E_INTERNAL: 500,
    E_UNKNOWN_ACCOUNT: 404,
    E_AGENT_OFFLINE: 503,
    E_ACCOUNT_NOT_READY: 503,
    E_AGENT_DEGRADED: 503,
    E_SAFE_MODE: 503,
    E_UNSUPPORTED_QUOTE_LEVEL: 400,
    E_QUOTE_SOURCE_UNAVAILABLE: 503,
    E_IDEMPOTENCY_CONFLICT: 409,
    E_ORDER_NOT_FOUND: 404,
    E_ORDER_TERMINAL: 409,
    E_QMT_API_UNAVAILABLE: 501,
    E_QMT_PERMISSION: 403,
    E_QMT_DATA_NOT_READY: 503,
    E_RISK_PAUSED: 409,
    E_RISK_RATE: 429,
    E_RISK_CANCEL_RATE: 429,
    E_MARKET_CLOSED: 409,
    E_TAKEOVER_PENDING: 409,
    E_RISK_DAILY_ACTIONS: 409,
    E_RISK_QUOTE_STANDBY: 409,
}


def error_response(
    code: str,
    msg: str,
    *,
    status_code: int | None = None,
    data: Any = None,
    headers: dict[str, str] | None = None,
) -> Response:
    status = status_code if status_code is not None else HTTP_STATUS.get(code, 400)
    return json_response(
        ErrorEnvelope(error=ApiError(code=code, msg=msg, data=data)),
        status_code=status,
        headers=headers,
    )


def register_error_handlers(app: FastAPI, *, static_root: Path | None) -> None:
    async def _handle_gateway_error(_request: Request, exc: Exception) -> Response:
        assert isinstance(exc, GatewayError)
        return error_response(exc.code, exc.msg, data=exc.data)

    async def _handle_http_exception(request: Request, exc: Exception) -> Response:
        assert isinstance(exc, StarletteHTTPException)
        hdrs = dict(exc.headers) if exc.headers else None
        status = int(exc.status_code)
        detail = str(exc.detail) if exc.detail is not None else "http error"

        if status == 404:
            path = str(request.scope.get("path", request.url.path))
            is_api = path == "/api" or path.startswith("/api/")
            is_assets = path.startswith("/assets/")
            if static_root is not None and not is_api and not is_assets and request.method in ("GET", "HEAD"):
                rel = unquote(path).lstrip("/")
                if rel:
                    try:
                        cand = (static_root / rel).resolve()
                    except OSError:
                        cand = None
                    if cand is not None and cand.is_relative_to(static_root) and cand.is_file():
                        return FileResponse(cand)
                return FileResponse(static_root / "index.html", headers={"Cache-Control": "no-cache"})
            return error_response(E_NOT_FOUND, detail, status_code=404, headers=hdrs)

        if status == 405:
            return error_response(E_METHOD_NOT_FOUND, detail, status_code=405, headers=hdrs)
        if status == 401:
            return error_response(E_UNAUTHENTICATED, detail, status_code=401, headers=hdrs)
        if 400 <= status < 500:
            return error_response(E_INVALID_PARAM, detail, status_code=status, headers=hdrs)
        return error_response(E_INTERNAL, detail, status_code=status, headers=hdrs)

    async def _handle_validation_error(_request: Request, exc: Exception) -> Response:
        assert isinstance(exc, RequestValidationError)
        return error_response(E_INVALID_PARAM, "request validation failed", status_code=422, data=exc.errors())

    async def _handle_unexpected_error(request: Request, exc: Exception) -> Response:
        log.exception("unhandled web error on %s %s", request.method, request.url.path)
        return error_response(E_INTERNAL, "internal error", status_code=500)

    app.add_exception_handler(GatewayError, _handle_gateway_error)
    app.add_exception_handler(StarletteHTTPException, _handle_http_exception)
    app.add_exception_handler(RequestValidationError, _handle_validation_error)
    app.add_exception_handler(Exception, _handle_unexpected_error)
