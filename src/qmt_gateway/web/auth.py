"""Pure ASGI Bearer authentication middleware for /api/* routes (§5.2)."""

from __future__ import annotations

import hmac

import msgspec
from starlette.types import ASGIApp, Receive, Scope, Send

from qmt_gateway.constants import E_AUTH_FAILED, E_UNAUTHENTICATED
from qmt_gateway.web.views import ApiError, ErrorEnvelope


class BearerAuthMiddleware:
    """Validates `Authorization: Bearer <token>` on `/api` and `/api/*` before routing."""

    def __init__(self, app: ASGIApp, *, token: str) -> None:
        self._asgi_app = app
        self._expected = token.encode("utf-8")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._asgi_app(scope, receive, send)
            return

        path = str(scope.get("path", ""))
        if not (path == "/api" or path.startswith("/api/")):
            await self._asgi_app(scope, receive, send)
            return

        auth_val: bytes | None = None
        for k, v in scope.get("headers", ()):
            if k.lower() == b"authorization":
                auth_val = v
                break

        if not auth_val:
            await self._send_unauthorized(send, E_UNAUTHENTICATED, "missing Authorization header")
            return

        parts = auth_val.strip().split(None, 1)
        if len(parts) != 2 or parts[0].lower() != b"bearer":
            await self._send_unauthorized(send, E_AUTH_FAILED, "invalid Authorization header")
            return

        if not hmac.compare_digest(parts[1], self._expected):
            await self._send_unauthorized(send, E_AUTH_FAILED, "invalid bearer token")
            return

        await self._asgi_app(scope, receive, send)

    async def _send_unauthorized(self, send: Send, code: str, msg: str) -> None:
        body = msgspec.json.encode(ErrorEnvelope(error=ApiError(code=code, msg=msg, data=None)))
        await send(
            {
                "type": "http.response.start",
                "status": 401,
                "headers": [
                    (b"content-type", b"application/json; charset=utf-8"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"www-authenticate", b"Bearer"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body, "more_body": False})
