"""Strategy runtime control & status REST endpoints (§7.2, B9)."""

from __future__ import annotations

from collections import Counter
from collections.abc import Container, Iterable
from typing import Any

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
    StrategyActionLocks,
    StrategyRateLimiter,
    check_write_headers,
    int_param,
    params_digest,
)
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.views import WORKBENCH_CALLER


class _StartReq(msgspec.Struct, forbid_unknown_fields=True):
    expected_rev: int
    expected_run_id: str | None = None
    target_rev: int | None = None
    request_id: str | None = None
    actor: str = "web:operator"


class _StopReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_sid: str
    expected_rev: int
    expected_run_id: str | None = None
    reason: str = "manual_stop"
    request_id: str | None = None
    actor: str = "web:operator"


class _RestartReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_sid: str
    expected_rev: int
    expected_run_id: str | None = None
    target_rev: int | None = None
    reason: str = "restart"
    request_id: str | None = None
    actor: str = "web:operator"


class _PauseReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_sid: str
    reason: str = "manual_pause"
    cancel_open: bool = False
    request_id: str | None = None
    actor: str = "web:operator"


class _ResumeReq(msgspec.Struct, forbid_unknown_fields=True):
    request_id: str | None = None
    actor: str = "web:operator"


class _RestoreLastRunReq(msgspec.Struct, forbid_unknown_fields=True):
    sids: list[str] | None = None
    request_id: str | None = None
    actor: str = "web:operator"


class _StopAllReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm: str
    reason: str = "stop_all"
    request_id: str | None = None
    actor: str = "web:operator"


MAX_PAGE_ROWS = 500
MAX_PAGE_OFFSET = 1_000_000
MAX_SIDS = 200
MAX_SIDS_CHARS = 8_000


def _bool_param(request: Request, name: str) -> bool:
    raw = request.query_params.get(name, "false").lower()
    if raw not in ("true", "false", "1", "0"):
        raise GatewayError(E_INVALID_PARAM, f"{name} must be true or false", data={"field": name})
    return raw in ("true", "1")


def _sids_param(request: Request, known: Container[str]) -> list[str] | None:
    """The strategies listed in ``sids``: None when it is absent, an empty selection when it is blank.

    A bad list is refused as a whole, because totals of a shortened one would look valid.
    """
    raw = request.query_params.get("sids")
    if not raw:
        return None if raw is None else []

    def refused(reason: str, msg: str, culprits: Iterable[str] = ()) -> GatewayError:
        return GatewayError(
            E_INVALID_PARAM, f"sids {msg}", data={"field": "sids", "reason": reason, "sids": sorted(culprits)}
        )

    if len(raw) > MAX_SIDS_CHARS:
        raise refused("too_long", f"must not exceed {MAX_SIDS_CHARS} characters")
    sids = raw.split(",")
    if "" in sids:
        raise refused("empty_segment", "must not contain an empty strategy id")
    if len(sids) > MAX_SIDS:
        raise refused("too_many", f"must not list more than {MAX_SIDS} strategies")
    if repeated := [sid for sid, n in Counter(sids).items() if n > 1]:
        raise refused("duplicate", "must not repeat a strategy", repeated)
    if unknown := [sid for sid in sids if sid not in known]:
        raise refused("unknown", "must list existing strategies only", unknown)
    return sids


def _proc_view_dict(pv: Any) -> dict[str, Any]:
    return {
        "sid": pv.sid,
        "state": pv.state,
        "run_id": pv.run_id,
        "pid": pv.pid,
        "effective_rev": pv.effective_rev,
        "target_rev": pv.target_rev,
        "restorable_rev": pv.restorable_rev,
        "last_exit_code": pv.last_exit_code,
        "last_reason": pv.last_reason,
        "crash_count_5m": pv.crash_count_5m,
        "backoff_until_mono": pv.backoff_until_mono,
        "job_protected": pv.job_protected,
    }


def build_strategies_router(
    svc: GatewayService,
    *,
    idempotency: IdempotencyCache | None = None,
    rate_limiter: StrategyRateLimiter | None = None,
    action_locks: StrategyActionLocks | None = None,
) -> APIRouter:
    router = APIRouter()
    idem = idempotency if idempotency is not None else IdempotencyCache()
    limiter = rate_limiter if rate_limiter is not None else StrategyRateLimiter()
    locks = action_locks if action_locks is not None else StrategyActionLocks()

    async def list_strategies(_request: Request) -> Response:
        return json_response(svc.list_strategies_summary(), status_code=200, headers=NO_STORE)

    async def get_strategy_status(_request: Request, sid: str) -> Response:
        data = await svc.strategy_full_status(sid)
        return json_response(data, status_code=200, headers=NO_STORE)

    async def get_preflight(request: Request, sid: str) -> Response:
        raw_rev = request.query_params.get("rev")
        try:
            rev = int(raw_rev) if raw_rev is not None else None
        except ValueError as exc:
            raise GatewayError(E_INVALID_PARAM, "rev must be an integer", data={"field": "rev"}) from exc
        return json_response(svc.strategy_preflight(sid, rev=rev), status_code=200, headers=NO_STORE)

    async def get_strategies_pnl(_request: Request) -> Response:
        return json_response(svc.strategies_pnl(), status_code=200, headers=NO_STORE)

    async def get_strategies_performance(request: Request) -> Response:
        # No await between reading the members and the result: both belong to one moment.
        data = svc.strategies_performance(
            window=request.query_params.get("window", "all"),
            sids=_sids_param(request, svc.strategy_registry.generation.strategies),
        )
        return json_response(data, status_code=200, headers=NO_STORE)

    async def get_strategies_performance_history(request: Request) -> Response:
        q = request.query_params
        targets = [name for name in ("sid", "group", "sids") if name in q]
        if len(targets) != 1:
            raise GatewayError(E_INVALID_PARAM, "give exactly one of sid, group and sids", data={"field": "target"})
        account_id = q.get("account_id") or None
        if account_id is not None and targets != ["sid"]:
            raise GatewayError(E_INVALID_PARAM, "account_id needs a sid", data={"field": "account_id"})
        data = svc.strategies_performance_history(
            sid=q.get("sid"),
            group=q.get("group"),
            sids=_sids_param(request, svc.strategy_registry.generation.strategies),
            period=q.get("period", "day"),
            from_day=q.get("from"),
            to_day=q.get("to"),
            page_to=q.get("page_to"),
            basis=q.get("basis"),
            account_id=account_id,
        )
        return json_response(data, status_code=200, headers=NO_STORE)

    async def get_strategy_pnl_daily(request: Request, sid: str) -> Response:
        q = request.query_params
        data = svc.strategy_pnl_daily(
            sid, from_day=q.get("from"), to_day=q.get("to"), account_id=q.get("account_id") or None
        )
        return json_response(data, status_code=200, headers=NO_STORE)

    async def get_strategy_orders(request: Request, sid: str) -> Response:
        q = request.query_params
        page = await svc.strategy_orders(
            WORKBENCH_CALLER,
            sid,
            trading_day=q.get("trading_day"),
            active_only=_bool_param(request, "active_only"),
            account_id=q.get("account_id") or None,
            limit=int_param(request, "limit", 200, lo=1, hi=MAX_PAGE_ROWS),
            offset=int_param(request, "offset", 0, lo=0, hi=MAX_PAGE_OFFSET),
        )
        return json_response(page, status_code=200, headers=NO_STORE)

    async def get_strategy_trades(request: Request, sid: str) -> Response:
        q = request.query_params
        page = await svc.strategy_trades(
            WORKBENCH_CALLER,
            sid,
            trading_day=q.get("trading_day"),
            account_id=q.get("account_id") or None,
            limit=int_param(request, "limit", 200, lo=1, hi=MAX_PAGE_ROWS),
            offset=int_param(request, "offset", 0, lo=0, hi=MAX_PAGE_OFFSET),
        )
        return json_response(page, status_code=200, headers=NO_STORE)

    async def list_cancel_jobs(request: Request) -> Response:
        raw_lim = request.query_params.get("limit", "100")
        try:
            lim = int(raw_lim)
        except ValueError as exc:
            raise GatewayError(E_INVALID_PARAM, "limit must be an integer", data={"field": "limit"}) from exc
        return json_response({"items": svc.list_cancel_jobs(limit=lim)}, status_code=200, headers=NO_STORE)

    async def start_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _StartReq)
        dig = params_digest(
            {
                "sid": sid,
                "expected_rev": req.expected_rev,
                "expected_run_id": req.expected_run_id,
                "target_rev": req.target_rev,
            }
        )
        if (hit := idem.lookup(sid, "start", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(sid)
        with locks.acquire(sid, "start"):
            pv = await svc.start_strategy(
                sid,
                target_rev=req.target_rev,
                expected_rev=req.expected_rev,
                expected_run_id=req.expected_run_id,
                actor=req.actor,
            )
            full = await svc.strategy_full_status(sid)
        body = {**_proc_view_dict(pv), "risk_paused": bool(full["risk_paused"]), "action_rev": full["action_rev"]}
        idem.store(sid, "start", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def stop_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _StopReq)
        if req.confirm_sid != sid:
            raise GatewayError(
                E_INVALID_PARAM,
                f"confirm_sid must match {sid!r}",
                data={"field": "confirm_sid"},
            )
        dig = params_digest(
            {
                "sid": sid,
                "expected_rev": req.expected_rev,
                "expected_run_id": req.expected_run_id,
                "reason": req.reason,
            }
        )
        if (hit := idem.lookup(sid, "stop", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(sid)
        with locks.acquire(sid, "stop"):
            pv = await svc.stop_strategy(
                sid,
                expected_rev=req.expected_rev,
                expected_run_id=req.expected_run_id,
                actor=req.actor,
                reason=req.reason,
            )
        body = _proc_view_dict(pv)
        idem.store(sid, "stop", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def restart_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _RestartReq)
        if req.confirm_sid != sid:
            raise GatewayError(
                E_INVALID_PARAM,
                f"confirm_sid must match {sid!r}",
                data={"field": "confirm_sid"},
            )
        dig = params_digest({
            "sid": sid,
            "expected_rev": req.expected_rev,
            "expected_run_id": req.expected_run_id,
            "target_rev": req.target_rev,
            "reason": req.reason,
        })
        if (hit := idem.lookup(sid, "restart", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(sid)
        with locks.acquire(sid, "restart"):
            pv = await svc.restart_strategy(
                sid,
                target_rev=req.target_rev,
                expected_rev=req.expected_rev,
                expected_run_id=req.expected_run_id,
                actor=req.actor,
                reason=req.reason,
            )
        body = _proc_view_dict(pv)
        idem.store(sid, "restart", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def pause_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _PauseReq)
        if req.confirm_sid != sid:
            raise GatewayError(
                E_INVALID_PARAM,
                f"confirm_sid must match {sid!r}",
                data={"field": "confirm_sid"},
            )
        # Validate strategy exists
        await svc.strategy_full_status(sid)
        dig = params_digest({"sid": sid, "reason": req.reason, "cancel_open": req.cancel_open})
        if (hit := idem.lookup(sid, "pause", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(sid)
        await svc.pause(
            WORKBENCH_CALLER, "STRATEGY", sid, req.reason, cancel_open=req.cancel_open, request_id=req.request_id
        )
        body = {"sid": sid, "paused": True, "reason": req.reason}
        idem.store(sid, "pause", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def resume_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ResumeReq, allow_empty=True)
        await svc.strategy_full_status(sid)
        dig = params_digest({"sid": sid})
        if (hit := idem.lookup(sid, "resume", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(sid)
        await svc.resume(WORKBENCH_CALLER, "STRATEGY", sid, request_id=req.request_id)
        body = {"sid": sid, "paused": False}
        idem.store(sid, "resume", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def restore_last_run(request: Request) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _RestoreLastRunReq, allow_empty=True)
        dig = params_digest({"op": "restore_last_run", "sids": sorted(req.sids) if req.sids is not None else None})
        if (hit := idem.lookup("*", "restore_last_run", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(None)
        started = await svc.restore_last_run(actor=req.actor, sids=req.sids)
        body = {"started": started}
        idem.store("*", "restore_last_run", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def stop_all(request: Request) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _StopAllReq)
        if req.confirm != "STOP-ALL":
            raise GatewayError(
                E_INVALID_PARAM,
                "confirm must equal 'STOP-ALL'",
                data={"field": "confirm"},
            )
        dig = params_digest({"op": "stop_all", "reason": req.reason})
        if (hit := idem.lookup("*", "stop_all", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        limiter.check_and_record(None)
        body = await svc.stop_all_managed_strategies(actor=req.actor, reason=req.reason)
        idem.store("*", "stop_all", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    # Register static paths BEFORE parameterized /{sid}/... paths!
    router.add_api_route("/api/v1/strategies", list_strategies, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/restore-last-run", restore_last_run, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/strategies/stop-all", stop_all, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/cancel-jobs", list_cancel_jobs, methods=["GET"], response_model=None)

    # A strategy may be named "pnl" or "performance", so never add a bare GET /api/v1/strategies/{sid}.
    router.add_api_route("/api/v1/strategies/pnl", get_strategies_pnl, methods=["GET"], response_model=None)
    router.add_api_route(
        "/api/v1/strategies/performance", get_strategies_performance, methods=["GET"], response_model=None
    )
    router.add_api_route(
        "/api/v1/strategies/performance/history",
        get_strategies_performance_history,
        methods=["GET"],
        response_model=None,
    )
    router.add_api_route(
        "/api/v1/strategies/{sid}/pnl/daily", get_strategy_pnl_daily, methods=["GET"], response_model=None
    )
    router.add_api_route("/api/v1/strategies/{sid}/orders", get_strategy_orders, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/trades", get_strategy_trades, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/status", get_strategy_status, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/preflight", get_preflight, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/start", start_strategy, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/stop", stop_strategy, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/restart", restart_strategy, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/pause", pause_strategy, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/resume", resume_strategy, methods=["POST"], response_model=None)
    return router
