"""Background workers: services, tasks, rule preview, history and logs.

The service, its entry and its parameters are data: nothing here accepts a command, an executable, a working directory
or a path. ``worker-entries`` and ``worker-schedule`` have prefixes of their own because a worker may have any name.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Annotated, Any, Literal, cast

from fastapi import APIRouter
import msgspec
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.guards import (
    NO_STORE,
    IdempotencyCache,
    StrategyRateLimiter,
    check_write_headers,
    int_param,
    params_digest,
)
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.sse import sse_response

MAX_HISTORY_ROWS = 200
MAX_LOG_LINES = 500
_MAX_CURSOR = (1 << 63) - 1

_Label = Annotated[str, msgspec.Meta(min_length=1, max_length=64)]
_Text = Annotated[str, msgspec.Meta(max_length=200)]
_RequestId = Annotated[str, msgspec.Meta(min_length=1, max_length=128)]


class _WriteReq(msgspec.Struct, forbid_unknown_fields=True, kw_only=True):
    request_id: _RequestId | None = None
    actor: _Label = "web:operator"


class _ProcReq(_WriteReq, forbid_unknown_fields=True, kw_only=True):
    expected_proc_id: str | None  # as shown to the user; null if there was no process


class _CreateReq(_WriteReq, forbid_unknown_fields=True, kw_only=True):
    worker_id: str
    entry: str
    params: dict[str, Any] = {}
    env_passthrough: list[str] = []
    display_name: _Label | None = None


class _SaveParamsReq(_WriteReq, forbid_unknown_fields=True, kw_only=True):
    base_rev: int
    params: dict[str, Any]
    env_passthrough: list[str]
    note: _Text | None = None


class _TaskSettings(msgspec.Struct, forbid_unknown_fields=True, kw_only=True):
    """All of them are required: a missing one would silently fall back to its default."""

    triggers: list[dict[str, Any]]
    timeout_s: int
    start_deadline_s: int
    max_attempts: int
    retry_interval_s: int
    params: dict[str, Any]


class _SaveTaskReq(_WriteReq, forbid_unknown_fields=True, kw_only=True):
    base_version: int
    enabled: bool | None = None
    settings: _TaskSettings | None = None


class _PreviewReq(msgspec.Struct, forbid_unknown_fields=True, kw_only=True):
    triggers: list[dict[str, Any]]
    timeout_s: int | None = None


def _choice(request: Request, name: str, *allowed: str) -> str:
    """One of ``allowed``; the first one if absent."""
    raw = request.query_params.get(name) or allowed[0]
    if raw not in allowed:
        raise GatewayError(E_INVALID_PARAM, f"{name} must be one of {', '.join(allowed)}", data={"field": name})
    return raw


def _before(request: Request) -> int | None:
    return int_param(request, "before", 0, lo=0, hi=_MAX_CURSOR) or None


def _log_source(request: Request) -> tuple[Literal["app", "stderr"], str | None]:
    """Stream and run. The lines of a run are found by its times, so day and level do not apply to them."""
    qp = request.query_params
    stream = cast('Literal["app", "stderr"]', _choice(request, "stream", "app", "stderr"))
    run_id = qp.get("run_id") or None
    if run_id is not None:
        given = {"stream": stream != "app", "day": bool(qp.get("day")), "level": bool(qp.get("level"))}
        for name in given:
            if given[name]:
                raise GatewayError(E_INVALID_PARAM, f"{name} cannot be combined with run_id", data={"field": name})
    return stream, run_id


def build_workers_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()
    workers = svc.workers
    idem = IdempotencyCache()
    limiter = StrategyRateLimiter(kind="worker", id_field="worker_id")

    async def write(
        worker_id: str, action: str, req: _WriteReq, call: Callable[[], Awaitable[dict[str, Any]]]
    ) -> Response:
        digest = params_digest(msgspec.to_builtins(req))
        hit = idem.lookup(worker_id, action, req.request_id, digest=digest)
        if hit is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(worker_id)
        body = await call()
        idem.store(worker_id, action, req.request_id, digest=digest, status_code=200, body=body)
        return json_response(body, headers=NO_STORE)

    # ------------------------------------------------------------------ Services

    async def list_entries(_request: Request) -> Response:
        found = await workers.describe_entries()
        return json_response({**found, "env_allowlist": workers.env_allowlist}, headers=NO_STORE)

    async def list_workers(_request: Request) -> Response:
        return json_response(workers.overview(), headers=NO_STORE)

    async def create_worker(request: Request) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreateReq)

        async def call() -> dict[str, Any]:
            view = await workers.create(
                req.worker_id,
                entry=req.entry,
                params=req.params,
                env_passthrough=req.env_passthrough,
                display_name=req.display_name,
                actor=req.actor,
            )
            return view.to_dict()

        return await write(req.worker_id, "create", req, call)

    async def get_worker(_request: Request, worker_id: str) -> Response:
        return json_response(workers.view(worker_id).to_dict(), headers=NO_STORE)

    async def save_params(request: Request, worker_id: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _SaveParamsReq)
        workers.view(worker_id)

        async def call() -> dict[str, Any]:
            view = await workers.save_params(
                worker_id,
                base_rev=req.base_rev,
                params=req.params,
                env_passthrough=req.env_passthrough,
                note=req.note,
                actor=req.actor,
            )
            return view.to_dict()

        return await write(worker_id, "params", req, call)

    def action(name: str) -> Callable[..., Awaitable[Response]]:
        async def handle(request: Request, worker_id: str) -> Response:
            if (bad := check_write_headers(request)) is not None:
                return bad
            req = await read_body(request, _WriteReq, allow_empty=True)
            workers.view(worker_id)

            async def call() -> dict[str, Any]:
                if name == "start":
                    view = workers.start(worker_id, actor=req.actor)
                elif name == "archive":
                    view = workers.archive(worker_id, actor=req.actor)
                else:
                    view = workers.set_paused(worker_id, name == "pause", actor=req.actor)
                return view.to_dict()

            return await write(worker_id, name, req, call)

        return handle

    def process_action(name: str) -> Callable[..., Awaitable[Response]]:
        run = {"stop": workers.stop, "restart": workers.restart, "kill": workers.kill}[name]

        async def handle(request: Request, worker_id: str) -> Response:
            if (bad := check_write_headers(request)) is not None:
                return bad
            req = await read_body(request, _ProcReq)
            workers.view(worker_id)

            async def call() -> dict[str, Any]:
                return run(worker_id, expected_proc_id=req.expected_proc_id, actor=req.actor).to_dict()

            return await write(worker_id, name, req, call)

        return handle

    # ------------------------------------------------------------------ Tasks and runs

    async def preview(request: Request) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _PreviewReq)
        return json_response(workers.preview(req.triggers, timeout_s=req.timeout_s), headers=NO_STORE)

    async def save_task(request: Request, worker_id: str, task: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _SaveTaskReq)
        if req.enabled is None and req.settings is None:
            raise GatewayError(E_INVALID_PARAM, "nothing to change", data={"field": "settings"})
        workers.view(worker_id)

        async def call() -> dict[str, Any]:
            view = await workers.save_task(
                worker_id,
                task,
                base_version=req.base_version,
                enabled=req.enabled,
                settings=msgspec.structs.asdict(req.settings) if req.settings is not None else None,
                actor=req.actor,
            )
            return view.to_dict()

        return await write(worker_id, f"task:{task}", req, call)

    async def run_task(request: Request, worker_id: str, task: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _WriteReq, allow_empty=True)
        workers.view(worker_id)
        limiter.check_and_record(worker_id)
        # Repeated requests are recognized by the stored run, which also works after a restart of the gateway.
        view = workers.run_now(worker_id, task, actor=req.actor, request_id=req.request_id)
        return json_response(view.to_dict(), headers=NO_STORE)

    async def cancel_run(request: Request, worker_id: str, run_id: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _WriteReq, allow_empty=True)
        workers.view(worker_id)

        async def call() -> dict[str, Any]:
            return workers.cancel_run(worker_id, run_id, actor=req.actor).to_dict()

        return await write(worker_id, f"cancel:{run_id}", req, call)

    async def list_runs(request: Request, worker_id: str) -> Response:
        qp = request.query_params
        page = workers.run_history(
            worker_id,
            task=qp.get("task") or None,
            states=[s for s in qp.get("state", "").split(",") if s],
            day=qp.get("day") or None,
            before=_before(request),
            limit=int_param(request, "limit", 50, lo=1, hi=MAX_HISTORY_ROWS),
        )
        return json_response(page, headers=NO_STORE)

    async def list_procs(request: Request, worker_id: str) -> Response:
        limit = int_param(request, "limit", 50, lo=1, hi=MAX_HISTORY_ROWS)
        return json_response(
            workers.proc_history(worker_id, before=_before(request), limit=limit), headers=NO_STORE
        )

    # ------------------------------------------------------------------ Logs

    async def get_logs(request: Request, worker_id: str) -> Response:
        qp = request.query_params
        stream, run_id = _log_source(request)
        direction = cast('Literal["backward", "forward"]', _choice(request, "direction", "backward", "forward"))
        limit = int_param(request, "limit", 200, lo=1, hi=MAX_LOG_LINES)
        cursor = qp.get("cursor")
        if run_id is not None:
            body = await workers.logs.read_run_logs(
                worker_id, run_id, cursor=cursor, direction=direction, limit=limit
            )
        else:
            page = await workers.logs.read_logs(
                worker_id,
                stream=stream,
                cursor=cursor,
                direction=direction,
                limit=limit,
                level=qp.get("level"),
                day=qp.get("day") or None,
            )
            body = page.to_dict(key_name="worker_id")
        return json_response(body, headers=NO_STORE)

    async def stream_logs(request: Request, worker_id: str) -> Response:
        qp = request.query_params
        stream, run_id = _log_source(request)
        # Both reserve the stream before returning, so that a refusal is a plain error response.
        if run_id is not None:
            return sse_response(workers.logs.follow_run(worker_id, run_id, cursor=qp.get("cursor")))
        return sse_response(
            workers.logs.open_log_stream(worker_id, stream=stream, cursor=qp.get("cursor"), level=qp.get("level"))
        )

    base = "/api/v1/workers"
    one = base + "/{worker_id}"
    routes: list[tuple[str, str, Callable[..., Awaitable[Response]]]] = [
        ("GET", "/api/v1/worker-entries", list_entries),
        ("POST", "/api/v1/worker-schedule/preview", preview),
        ("GET", base, list_workers),
        ("POST", base, create_worker),
        ("GET", one, get_worker),
        ("PUT", one + "/params", save_params),
        *(("POST", f"{one}/{name}", action(name)) for name in ("start", "archive", "pause", "resume")),
        *(("POST", f"{one}/{name}", process_action(name)) for name in ("stop", "restart", "kill")),
        ("PUT", one + "/tasks/{task}", save_task),
        ("POST", one + "/tasks/{task}/run", run_task),
        ("GET", one + "/runs", list_runs),
        ("POST", one + "/runs/{run_id}/cancel", cancel_run),
        ("GET", one + "/procs", list_procs),
        ("GET", one + "/logs", get_logs),
        ("GET", one + "/logs/stream", stream_logs),
    ]
    for method, path, handler in routes:
        router.add_api_route(path, handler, methods=[method], response_model=None)
    return router
