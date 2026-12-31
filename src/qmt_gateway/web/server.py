"""In-process embedded uvicorn Server running on the Gateway event loop (§5.1)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import uvicorn

from qmt_gateway.service import GatewayService
from qmt_gateway.web.app import create_app_runtime
from qmt_gateway.web.bench import BenchManager
from qmt_gateway.web.order_loop import OrderLoopManager


class EmbeddedServer(uvicorn.Server):
    """uvicorn.Server subclass that delegates signal handling to the host Gateway loop."""

    def install_signal_handlers(self) -> None:
        pass

    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


class WebHandle:
    """Running handle for an embedded Workbench HTTP server."""

    def __init__(
        self,
        server: EmbeddedServer,
        task: asyncio.Task[None],
        host: str,
        port: int,
        *,
        svc: GatewayService | None = None,
        order_loops: OrderLoopManager | None = None,
        benches: BenchManager | None = None,
    ) -> None:
        self._server = server
        self._task = task
        self._svc = svc
        self._order_loops = order_loops
        self._benches = benches
        self.host = host
        self.port = port

    async def stop(self) -> None:
        # Broadcast server_stop to the log SSE streams & abort loops/benches BEFORE uvicorn drains (§7.1).
        if self._svc is not None:
            self._svc.strategy_logs_begin_shutdown()
            self._svc.workers.logs.begin_shutdown()
        if self._order_loops is not None:
            await self._order_loops.stop()
        if self._benches is not None:
            await self._benches.stop()
        self._server.should_exit = True
        if not self._task.done():
            await asyncio.gather(self._task, return_exceptions=True)


async def serve_web(
    svc: GatewayService,
    *,
    host: str = "127.0.0.1",
    port: int = 8780,
    token: str,
    static_dir: Path | None = None,
) -> WebHandle:
    rt = create_app_runtime(svc, token=token, static_dir=static_dir)
    cfg = uvicorn.Config(
        rt.app,
        host=host,
        port=port,
        loop="none",
        lifespan="on",
        access_log=False,
        log_level="warning",
        timeout_graceful_shutdown=3,
    )
    server = EmbeddedServer(cfg)

    async def _serve_guarded() -> None:
        try:
            await server.serve()
        except SystemExit as exc:
            raise RuntimeError(
                f"embedded uvicorn server failed to start on {host}:{port} (exit={exc.code})"
            ) from exc

    task = asyncio.get_running_loop().create_task(_serve_guarded(), name="qgw-web-uvicorn")

    try:
        while not server.started:
            if task.done():
                exc = task.exception()
                if exc is not None:
                    raise exc
                raise RuntimeError("embedded uvicorn server exited before startup completed")
            await asyncio.sleep(0.01)
    except BaseException:
        server.should_exit = True
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        elif not task.cancelled():
            task.exception()
        raise

    actual_port = port
    if server.servers:
        sockets = server.servers[0].sockets
        if sockets:
            actual_port = int(sockets[0].getsockname()[1])

    return WebHandle(
        server,
        task,
        host,
        actual_port,
        svc=svc,
        order_loops=rt.order_loops,
        benches=rt.benches,
    )
