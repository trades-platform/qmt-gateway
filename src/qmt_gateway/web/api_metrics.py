"""Live metrics endpoint (read-only)."""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.errors import error_response
from qmt_gateway.web.guards import NO_STORE
from qmt_gateway.web.jsonio import json_response


def build_metrics_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_metrics(request: Request) -> Response:
        q = request.query_params
        try:
            body = svc.metrics_view(window=q.get("window", "5m"), origin=q.get("origin", "real"), only=q.get("only"))
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    router.add_api_route("/api/v1/metrics", get_metrics, methods=["GET"], response_model=None)
    return router
