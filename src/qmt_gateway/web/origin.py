"""Pure ASGI middleware that marks the origin of API requests for metrics."""

from __future__ import annotations

from starlette.types import ASGIApp, Receive, Scope, Send

from qmt_gateway.telemetry import reset_origin, set_origin


class OriginMiddleware:
    """``/api/v1/workbench/*`` holds the probes and benchmarks (``diag``); every other API request is ``web``.

    Runs the application in the same task, so handlers and the tasks they start see the origin.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._asgi_app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = str(scope.get("path", ""))
        if scope["type"] != "http" or not path.startswith("/api/"):
            await self._asgi_app(scope, receive, send)
            return
        token = set_origin("diag" if path.startswith("/api/v1/workbench/") else "web")
        try:
            await self._asgi_app(scope, receive, send)
        finally:
            reset_origin(token)
