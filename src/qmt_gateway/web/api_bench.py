"""Workbench Latency Benchmark API routes (§6.4)."""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.web.bench import BenchManager
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.sse import sse_response
from qmt_gateway.web.views import BenchStartReq


def build_bench_router(manager: BenchManager) -> APIRouter:
    router = APIRouter()

    async def start_bench(request: Request) -> Response:
        req = await read_body(request, BenchStartReq)
        view = manager.start_bench(req)
        return json_response(view, status_code=202)

    async def get_bench(request: Request) -> Response:
        bench_id = str(request.path_params.get("bench_id", ""))
        return json_response(manager.get_view(bench_id), status_code=200)

    async def stream_bench(request: Request) -> Response:
        bench_id = str(request.path_params.get("bench_id", ""))
        manager.get_view(bench_id)
        return sse_response(manager.stream_events(bench_id))

    async def abort_bench(request: Request) -> Response:
        bench_id = str(request.path_params.get("bench_id", ""))
        await request.body()
        view = await manager.abort(bench_id)
        return json_response(view, status_code=202)

    router.add_api_route("/api/v1/workbench/bench", start_bench, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/workbench/bench/{bench_id}", get_bench, methods=["GET"], response_model=None)
    router.add_api_route(
        "/api/v1/workbench/bench/{bench_id}/stream", stream_bench, methods=["GET"], response_model=None
    )
    router.add_api_route(
        "/api/v1/workbench/bench/{bench_id}/abort", abort_bench, methods=["POST"], response_model=None
    )
    return router
