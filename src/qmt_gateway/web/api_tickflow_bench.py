"""Workbench connectivity and latency test against the real TickFlow API, using the saved system settings.

Independent of ``BenchManager``: it needs no Agent, because it matters most while QMT is unreachable.
"""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.bench import compute_stats
from qmt_gateway.web.errors import error_response
from qmt_gateway.web.guards import NO_STORE, check_write_headers
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.views import (
    TickflowBenchErrorItem,
    TickflowBenchReq,
    TickflowBenchView,
    TickflowCallStats,
)

MAX_ROUNDS = 20
MAX_SYMBOLS = 20
MIN_INTERVAL_MS, MAX_INTERVAL_MS = 200, 5_000


def _validated_symbols(req: TickflowBenchReq) -> list[str]:
    for field, value, lo, hi in (
        ("rounds", req.rounds, 1, MAX_ROUNDS),
        ("interval_ms", req.interval_ms, MIN_INTERVAL_MS, MAX_INTERVAL_MS),
        ("symbols", len(req.symbols), 1, MAX_SYMBOLS),
    ):
        if not lo <= value <= hi:
            raise GatewayError(E_INVALID_PARAM, f"{field} must be within {lo}..{hi}", data={"field": field})
    return list(dict.fromkeys(normalize_symbol(s)[0] for s in req.symbols))


def build_tickflow_bench_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def run_bench(request: Request) -> Response:
        try:
            if (bad := check_write_headers(request)) is not None:
                return bad
            req = await read_body(request, TickflowBenchReq)
            symbols = _validated_symbols(req)
            started_us = svc.now_us()
            # Closing the page or pressing "stop" ends the run instead of spending the remaining requests.
            run, samples = await svc.measure_tickflow_latency(
                symbols, rounds=req.rounds, interval_ms=req.interval_ms, cancelled=request.is_disconnected
            )
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)

        quotes_us = [r.quote_us for r in run.rounds if r.quote_error is None]
        depth_rounds = [r for r in run.rounds if r.depth_us is not None]
        depth_us = [r.depth_us for r in depth_rounds if r.depth_us is not None and r.depth_error is None]
        errors: list[TickflowBenchErrorItem] = []
        for i, r in enumerate(run.rounds, start=1):
            if r.quote_error is not None:
                errors.append(TickflowBenchErrorItem(i=i, api="quotes", kind=r.quote_error.value))
            if r.depth_error is not None:
                errors.append(TickflowBenchErrorItem(i=i, api="depth", kind=r.depth_error.value))
        return json_response(
            TickflowBenchView(
                symbols=symbols,
                rounds=req.rounds,
                interval_ms=req.interval_ms,
                started_us=started_us,
                wall_us=run.wall_us,
                stop_reason=run.stop_reason,
                quotes=TickflowCallStats(
                    ok_count=len(quotes_us),
                    error_count=len(run.rounds) - len(quotes_us),
                    samples_us=quotes_us,
                    stats=compute_stats(quotes_us, run.wall_us),
                ),
                depth=TickflowCallStats(
                    ok_count=len(depth_us),
                    error_count=len(depth_rounds) - len(depth_us),
                    samples_us=depth_us,
                    stats=compute_stats(depth_us, run.wall_us),
                ),
                errors=errors,
                samples=samples,
            ),
            headers=NO_STORE,
        )

    router.add_api_route("/api/v1/workbench/tickflow-bench", run_bench, methods=["POST"], response_model=None)
    return router
