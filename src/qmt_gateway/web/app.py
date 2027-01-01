"""FastAPI application factory for the Phase 2A Web Workbench (§5.2–§5.5)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from fastapi import FastAPI
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.staticfiles import StaticFiles
from starlette.types import Scope

from qmt_gateway.service import GatewayService
from qmt_gateway.web.api_allocations import build_allocations_router
from qmt_gateway.web.api_bench import build_bench_router
from qmt_gateway.web.api_instruments import build_instruments_router
from qmt_gateway.web.api_metrics import build_metrics_router
from qmt_gateway.web.api_order_loop import build_order_loop_router
from qmt_gateway.web.api_probe import build_probe_router
from qmt_gateway.web.api_restore import build_restore_router
from qmt_gateway.web.api_shell import build_shell_router
from qmt_gateway.web.api_strategies import build_strategies_router
from qmt_gateway.web.api_strategy_config import build_strategy_config_router
from qmt_gateway.web.api_strategy_logs import build_strategy_logs_router
from qmt_gateway.web.api_system_settings import build_system_settings_router
from qmt_gateway.web.api_tickflow_bench import build_tickflow_bench_router
from qmt_gateway.web.api_workers import build_workers_router
from qmt_gateway.web.auth import BearerAuthMiddleware
from qmt_gateway.web.bench import BenchManager
from qmt_gateway.web.errors import register_error_handlers
from qmt_gateway.web.order_loop import OrderLoopManager
from qmt_gateway.web.origin import OriginMiddleware
from qmt_gateway.web.pinger import AgentPinger

_FRONTEND_NOT_BUILT_MSG = "frontend not built: npm --prefix web ci && npm --prefix web run build"


class _ImmutableStaticFiles(StaticFiles):
    async def get_response(self, path: str, scope: Scope) -> Response:
        resp = await super().get_response(path, scope)
        if resp.status_code == 200:
            resp.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        return resp


def default_static_dir() -> Path:
    return Path(__file__).resolve().parents[3] / "web" / "dist"


@dataclass(slots=True)
class WebRuntime:
    """FastAPI application together with its workbench managers."""

    app: FastAPI
    order_loops: OrderLoopManager
    benches: BenchManager
    pinger: AgentPinger


def create_app_runtime(
    svc: GatewayService,
    *,
    token: str,
    static_dir: Path | None = None,
) -> WebRuntime:
    resolved_dir = (static_dir if static_dir is not None else default_static_dir()).resolve()
    static_root: Path | None = resolved_dir if (resolved_dir / "index.html").is_file() else None
    # Two-layer strategy log redaction covers QGW_WEB_TOKEN in every app/test construction (§7.1)
    svc.configure_strategy_logs(extra_secrets=(token,))

    bench_holder: list[BenchManager] = []
    loop_holder: list[OrderLoopManager] = []

    order_loops = OrderLoopManager(
        svc,
        is_agent_benching=lambda aid: bench_holder[0].is_agent_running(aid) if bench_holder else False,
    )
    loop_holder.append(order_loops)

    benches = BenchManager(
        svc,
        is_agent_order_looping=lambda aid: loop_holder[0].is_agent_busy(aid) if loop_holder else False,
    )
    bench_holder.append(benches)

    pinger = AgentPinger(svc, is_agent_benching=benches.is_agent_running)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        pinger.start()
        try:
            yield
        finally:
            await pinger.stop()
            await order_loops.stop()
            await benches.stop()

    app = FastAPI(
        title="qmt-gateway Workbench",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=_lifespan,
    )
    app.state.order_loops = order_loops
    app.state.benches = benches
    app.state.pinger = pinger
    app.add_middleware(OriginMiddleware)
    app.add_middleware(BearerAuthMiddleware, token=token)
    register_error_handlers(app, static_root=static_root)

    app.include_router(build_shell_router(svc, pinger, order_loops, benches))
    app.include_router(build_probe_router(svc, order_loops))
    app.include_router(build_order_loop_router(order_loops))
    app.include_router(build_bench_router(benches))
    app.include_router(build_strategies_router(svc))
    app.include_router(build_strategy_config_router(svc))
    app.include_router(build_strategy_logs_router(svc))
    app.include_router(build_allocations_router(svc))
    app.include_router(build_restore_router(svc))
    app.include_router(build_system_settings_router(svc))
    app.include_router(build_tickflow_bench_router(svc))
    app.include_router(build_workers_router(svc))
    app.include_router(build_instruments_router(svc))
    app.include_router(build_metrics_router(svc))

    if static_root is not None:
        app.mount("/assets", _ImmutableStaticFiles(directory=static_root / "assets", check_dir=False), name="assets")
    else:

        async def _not_built(_request: Request) -> Response:
            return PlainTextResponse(_FRONTEND_NOT_BUILT_MSG, status_code=200)

        app.add_api_route("/", _not_built, methods=["GET"], response_model=None)

    return WebRuntime(app=app, order_loops=order_loops, benches=benches, pinger=pinger)


def create_app(
    svc: GatewayService,
    *,
    token: str,
    static_dir: Path | None = None,
) -> FastAPI:
    return create_app_runtime(svc, token=token, static_dir=static_dir).app
