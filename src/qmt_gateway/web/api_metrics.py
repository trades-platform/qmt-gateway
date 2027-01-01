"""Live metrics and their history (read-only)."""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.errors import error_response
from qmt_gateway.web.guards import NO_STORE
from qmt_gateway.web.jsonio import json_response


_LABEL_PREFIX = "l."


def _seconds(request: Request, name: str) -> int:
    raw = request.query_params.get(name, "")
    if not (raw.isascii() and raw.isdigit() and len(raw) <= 12):
        raise GatewayError(E_INVALID_PARAM, f"{name} must be a UTC time in seconds", data={"field": name})
    return int(raw)


def build_metrics_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_metrics(request: Request) -> Response:
        q = request.query_params
        try:
            body = svc.metrics_view(window=q.get("window", "5m"), origin=q.get("origin", "real"), only=q.get("only"))
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    async def get_history(request: Request) -> Response:
        q = request.query_params
        try:
            if not q.get("name"):
                raise GatewayError(E_INVALID_PARAM, "name is required", data={"field": "name"})
            group_by = q.get("group_by")
            body = await svc.metrics_history(
                name=q["name"],
                from_s=_seconds(request, "from"),
                to_s=_seconds(request, "to"),
                step=q.get("step", "5m"),
                epoch=q.get("epoch"),
                origin=q.get("origin", "real"),
                filters={k.removeprefix(_LABEL_PREFIX): v for k, v in q.items() if k.startswith(_LABEL_PREFIX)},
                group_by=None if group_by is None else [label for label in group_by.split(",") if label],
            )
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    router.add_api_route("/api/v1/metrics/history", get_history, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/metrics", get_metrics, methods=["GET"], response_model=None)
    return router
