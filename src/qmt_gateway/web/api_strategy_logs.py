"""Bounded strategy log pagination and SSE streaming endpoints (§7.1, §7.2, B9)."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.guards import NO_STORE
from qmt_gateway.web.jsonio import json_response
from qmt_gateway.web.sse import sse_response


def _parse_stream(raw: str) -> Literal["app", "stderr"]:
    s = raw.strip().lower() or "app"
    if s == "app":
        return "app"
    if s == "stderr":
        return "stderr"
    raise GatewayError(E_INVALID_PARAM, f"invalid log stream: {raw!r}", data={"field": "stream"})


def _parse_direction(raw: str) -> Literal["backward", "forward"]:
    d = raw.strip().lower() or "backward"
    if d == "backward":
        return "backward"
    if d == "forward":
        return "forward"
    raise GatewayError(E_INVALID_PARAM, f"invalid direction: {raw!r}", data={"field": "direction"})


def build_strategy_logs_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_logs(request: Request, sid: str) -> Response:
        qp = request.query_params
        stream = _parse_stream(qp.get("stream", "app"))
        direction = _parse_direction(qp.get("direction", "backward"))
        cursor = qp.get("cursor")
        level = qp.get("level")
        raw_lim = qp.get("limit", "200")
        try:
            limit = int(raw_lim)
        except ValueError as exc:
            raise GatewayError(E_INVALID_PARAM, "limit must be an integer", data={"field": "limit"}) from exc
        page = await svc.read_strategy_logs(
            sid,
            stream=stream,
            cursor=cursor,
            direction=direction,
            limit=limit,
            level=level,
            day=qp.get("day"),
        )
        return json_response(page, status_code=200, headers=NO_STORE)

    async def stream_logs(request: Request, sid: str) -> Response:
        qp = request.query_params
        stream = _parse_stream(qp.get("stream", "app"))
        cursor = qp.get("cursor")
        level = qp.get("level")
        # Synchronous slot reservation & cursor/sid validation -> 404/422/429 before SSE 200!
        events = svc.open_strategy_log_stream(
            sid,
            stream=stream,
            cursor=cursor,
            level=level,
        )
        return sse_response(events)

    router.add_api_route("/api/v1/strategies/{sid}/logs", get_logs, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/logs/stream", stream_logs, methods=["GET"], response_model=None)
    return router
