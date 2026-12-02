"""Workbench Order-Loop API routes (§6.3)."""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.order_loop import OrderLoopManager
from qmt_gateway.web.sse import sse_response
from qmt_gateway.web.views import LoopStartReq


def build_order_loop_router(manager: OrderLoopManager) -> APIRouter:
    router = APIRouter()

    async def prefill(request: Request) -> Response:
        account_id = request.query_params.get("account_id", "")
        symbol = request.query_params.get("symbol", "")
        resp = await manager.prefill(account_id, symbol)
        return json_response(resp, status_code=200)

    async def start_loop(request: Request) -> Response:
        req = await read_body(request, LoopStartReq)
        view = await manager.start_loop(req)
        return json_response(view, status_code=201)

    async def get_loop(request: Request) -> Response:
        run_id = str(request.path_params.get("run_id", ""))
        return json_response(manager.get_view(run_id), status_code=200)

    async def stream_loop(request: Request) -> Response:
        run_id = str(request.path_params.get("run_id", ""))
        # Validate run_id exists synchronously before returning StreamingResponse
        manager.get_view(run_id)
        return sse_response(manager.stream_events(run_id))

    async def cancel_loop(request: Request) -> Response:
        run_id = str(request.path_params.get("run_id", ""))
        # Consume optional empty/{} body without failing on empty body
        await request.body()
        view = await manager.cancel_run(run_id)
        return json_response(view, status_code=202)

    router.add_api_route("/api/v1/workbench/order-loop/prefill", prefill, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/workbench/order-loop", start_loop, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/workbench/order-loop/{run_id}", get_loop, methods=["GET"], response_model=None)
    router.add_api_route(
        "/api/v1/workbench/order-loop/{run_id}/stream", stream_loop, methods=["GET"], response_model=None
    )
    router.add_api_route(
        "/api/v1/workbench/order-loop/{run_id}/cancel", cancel_loop, methods=["POST"], response_model=None
    )
    return router
