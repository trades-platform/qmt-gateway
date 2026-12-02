"""Workbench Probe API routes (§6.2)."""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.service import GatewayService
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.order_loop import OrderLoopManager
from qmt_gateway.web.probes import PROBE_CATALOG, run_probe
from qmt_gateway.web.views import ProbeReq, ProbesListResp


def build_probe_router(svc: GatewayService, order_loops: OrderLoopManager) -> APIRouter:
    router = APIRouter()

    async def list_probes(_request: Request) -> Response:
        return json_response(ProbesListResp(probes=list(PROBE_CATALOG)))

    async def execute_probe(request: Request) -> Response:
        req = await read_body(request, ProbeReq)
        resp = await run_probe(svc, req, recent_tags_getter=order_loops.recent_tags_for_agent)
        return json_response(resp, status_code=200)

    router.add_api_route("/api/v1/workbench/probes", list_probes, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/workbench/probe", execute_probe, methods=["POST"], response_model=None)
    return router
