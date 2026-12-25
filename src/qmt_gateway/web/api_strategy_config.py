"""DB-backed strategy config CRUD, revisions, credentials, limits, archive & fee schedule endpoints (§9.6–§9.9, B9)."""

from __future__ import annotations

from typing import Any
import uuid

from fastapi import APIRouter
import msgspec
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.guards import NO_STORE, IdempotencyCache, check_write_headers, params_digest
from qmt_gateway.web.jsonio import json_response, read_body


class _CreateStrategyReq(msgspec.Struct, forbid_unknown_fields=True):
    sid: str
    config: dict[str, Any]
    display_name: str | None = None
    request_id: str | None = None
    actor: str = "web:operator"
    publish: bool = False
    note: str | None = None
    initial_allocations: list[dict[str, Any]] | None = None


class _UpdateDisplayNameReq(msgspec.Struct, forbid_unknown_fields=True):
    display_name: str | None = None
    actor: str = "web:operator"


class _SaveConfigReq(msgspec.Struct, forbid_unknown_fields=True):
    config: dict[str, Any]
    expected_config_rev: int
    confirm_sid: str | None = None
    request_id: str | None = None
    actor: str = "web:operator"
    note: str | None = None


class _RollbackReq(msgspec.Struct, forbid_unknown_fields=True):
    from_rev: int
    expected_config_rev: int
    confirm_sid: str | None = None
    request_id: str | None = None
    actor: str = "web:operator"
    note: str | None = None


class _ApplyReq(msgspec.Struct, forbid_unknown_fields=True):
    target_rev: int
    expected_rev: int
    expected_run_id: str | None = None
    confirm_sid: str | None = None
    reason: str | None = None
    request_id: str | None = None
    actor: str = "web:operator"


class _CancelApplyReq(msgspec.Struct, forbid_unknown_fields=True):
    expected_rev: int
    expected_run_id: str | None = None
    actor: str = "web:operator"


class _UpdateLimitsReq(msgspec.Struct, forbid_unknown_fields=True):
    expected_limits_version: int
    max_daily_buy_notional_e4: int | None = None
    max_open_orders: int | None = None
    max_consecutive_rejects: int | None = None
    request_id: str | None = None
    actor: str = "web:operator"


class _UpdateAutoRestoreReq(msgspec.Struct, forbid_unknown_fields=True):
    auto_restore: bool
    expected_auto_restore_version: int
    request_id: str | None = None
    actor: str = "web:operator"


class _IssueCredentialReq(msgspec.Struct, forbid_unknown_fields=True):
    request_id: str
    expected_credential_version: int | None = None
    confirm_sid: str | None = None
    actor: str = "web:operator"


class _RevokeCredentialReq(msgspec.Struct, forbid_unknown_fields=True):
    expected_credential_version: int
    confirm_sid: str
    actor: str = "web:operator"


class _ArchiveReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_sid: str
    expected_rev: int
    expected_run_id: str | None = None
    actor: str = "web:operator"


class _UnarchiveReq(msgspec.Struct, forbid_unknown_fields=True):
    actor: str = "web:operator"


class _CreateFeeScheduleReq(msgspec.Struct, forbid_unknown_fields=True):
    commission_ppm: int = 250
    min_commission_e4: int = 50_000
    stamp_duty_ppm: int = 500
    transfer_fee_ppm: int = 10
    name: str | None = None


def _requires_sid_confirm(old_cfg: dict[str, Any] | None, new_cfg: dict[str, Any]) -> bool:
    """§9.9: changing allowed_accounts, can_trade, mode, or kind requires confirm_sid."""
    if old_cfg is None:
        return False
    for k in ("allowed_accounts", "can_trade", "mode", "kind"):
        if old_cfg.get(k) != new_cfg.get(k):
            return True
    return False


def build_strategy_config_router(
    svc: GatewayService,
    *,
    idempotency: IdempotencyCache | None = None,
) -> APIRouter:
    router = APIRouter()
    idem = idempotency if idempotency is not None else IdempotencyCache()

    async def describe_entries(_request: Request) -> Response:
        data = await svc.describe_strategy_entries()
        return json_response(data, status_code=200, headers=NO_STORE)

    async def create_strategy(request: Request) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreateStrategyReq)
        req_id = req.request_id or f"create:{req.sid}:{uuid.uuid4().hex[:12]}"
        dig_payload: dict[str, Any] = {
            "sid": req.sid,
            "display_name": req.display_name,
            "config": req.config,
            "publish": req.publish,
        }
        if req.initial_allocations:
            dig_payload["initial_allocations"] = req.initial_allocations
        dig = params_digest(dig_payload)
        if (hit := idem.lookup(req.sid, "create", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        body = await svc.create_strategy_web(
            sid=req.sid,
            config=req.config,
            request_id=req_id,
            actor=req.actor,
            publish=req.publish,
            note=req.note,
            display_name=req.display_name,
            initial_allocations=req.initial_allocations,
        )
        idem.store(req.sid, "create", req.request_id, digest=dig, status_code=201, body=body)
        return json_response(body, status_code=201, headers=NO_STORE)

    async def update_display_name(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UpdateDisplayNameReq)
        body = svc.set_strategy_display_name_web(sid, req.display_name, actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def get_config(_request: Request, sid: str) -> Response:
        return json_response(svc.get_strategy_config_web(sid), status_code=200, headers=NO_STORE)

    async def save_config(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _SaveConfigReq)
        cur = svc.get_strategy_config_web(sid)
        if _requires_sid_confirm(cur.get("current_config"), req.config) and req.confirm_sid != sid:
            raise GatewayError(
                E_INVALID_PARAM,
                f"changing accounts/can_trade/mode/kind requires confirm_sid == {sid!r}",
                data={"field": "confirm_sid"},
            )
        req_id = req.request_id or f"save:{sid}:{req.expected_config_rev}:{uuid.uuid4().hex[:10]}"
        dig = params_digest({"sid": sid, "config": req.config, "expected_config_rev": req.expected_config_rev})
        if (hit := idem.lookup(sid, "save_config", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        body = await svc.save_strategy_config_web(
            sid,
            config=req.config,
            expected_config_rev=req.expected_config_rev,
            request_id=req_id,
            actor=req.actor,
            note=req.note,
        )
        idem.store(sid, "save_config", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def list_revisions(_request: Request, sid: str) -> Response:
        return json_response(svc.list_strategy_revisions_web(sid), status_code=200, headers=NO_STORE)

    async def rollback_config(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _RollbackReq)
        req_id = req.request_id or f"rb:{sid}:{req.from_rev}:{req.expected_config_rev}:{uuid.uuid4().hex[:8]}"
        dig = params_digest({"sid": sid, "from_rev": req.from_rev, "expected_config_rev": req.expected_config_rev})
        if (hit := idem.lookup(sid, "rollback", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        body = svc.rollback_strategy_config_web(
            sid,
            from_rev=req.from_rev,
            expected_config_rev=req.expected_config_rev,
            request_id=req_id,
            actor=req.actor,
            note=req.note,
        )
        idem.store(sid, "rollback", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def apply_config(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ApplyReq)
        dig = params_digest({
            "sid": sid,
            "target_rev": req.target_rev,
            "expected_rev": req.expected_rev,
            "expected_run_id": req.expected_run_id,
        })
        if (hit := idem.lookup(sid, "apply", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        body = svc.apply_strategy_config_web(
            sid,
            target_rev=req.target_rev,
            expected_rev=req.expected_rev,
            expected_run_id=req.expected_run_id,
            actor=req.actor,
            reason=req.reason,
            request_id=req.request_id,
        )
        idem.store(sid, "apply", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def cancel_apply(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CancelApplyReq)
        body = svc.cancel_strategy_apply_web(
            sid,
            expected_rev=req.expected_rev,
            expected_run_id=req.expected_run_id,
            actor=req.actor,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def update_limits(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UpdateLimitsReq)
        dig = params_digest({
            "sid": sid,
            "expected_limits_version": req.expected_limits_version,
            "max_daily_buy_notional_e4": req.max_daily_buy_notional_e4,
            "max_open_orders": req.max_open_orders,
            "max_consecutive_rejects": req.max_consecutive_rejects,
        })
        if (hit := idem.lookup(sid, "limits", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        body = svc.update_strategy_limits_web(
            sid,
            max_daily_buy_notional_e4=req.max_daily_buy_notional_e4,
            max_open_orders=req.max_open_orders,
            max_consecutive_rejects=req.max_consecutive_rejects,
            expected_limits_version=req.expected_limits_version,
            actor=req.actor,
            request_id=req.request_id,
        )
        idem.store(sid, "limits", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def update_auto_restore(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UpdateAutoRestoreReq)
        dig = params_digest({
            "sid": sid,
            "auto_restore": req.auto_restore,
            "expected_auto_restore_version": req.expected_auto_restore_version,
        })
        if (hit := idem.lookup(sid, "auto_restore", req.request_id, digest=dig)) is not None:
            return json_response(hit[1], status_code=hit[0], headers=NO_STORE)
        body = svc.update_strategy_auto_restore_web(
            sid,
            auto_restore=req.auto_restore,
            expected_auto_restore_version=req.expected_auto_restore_version,
            actor=req.actor,
            request_id=req.request_id,
        )
        idem.store(sid, "auto_restore", req.request_id, digest=dig, status_code=200, body=body)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def issue_credential(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _IssueCredentialReq)
        if not req.request_id.strip():
            raise GatewayError(E_INVALID_PARAM, "request_id is required", data={"field": "request_id"})
        # Do NOT cache the plaintext secret in the LRU cache — DB alloc_requests handles replay with already_issued!
        body = svc.issue_strategy_credential_web(
            sid,
            expected_credential_version=req.expected_credential_version,
            request_id=req.request_id,
            actor=req.actor,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def revoke_credential(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _RevokeCredentialReq)
        if req.confirm_sid != sid:
            raise GatewayError(E_INVALID_PARAM, f"confirm_sid must match {sid!r}", data={"field": "confirm_sid"})
        body = svc.revoke_strategy_credential_web(
            sid, expected_credential_version=req.expected_credential_version, actor=req.actor
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def archive_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ArchiveReq)
        if req.confirm_sid != sid:
            raise GatewayError(E_INVALID_PARAM, f"confirm_sid must match {sid!r}", data={"field": "confirm_sid"})
        body = svc.archive_strategy_web(
            sid, expected_rev=req.expected_rev, expected_run_id=req.expected_run_id, actor=req.actor
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def unarchive_strategy(request: Request, sid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UnarchiveReq, allow_empty=True)
        body = svc.unarchive_strategy_web(sid, actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def list_fee_schedules(_request: Request) -> Response:
        """Deprecated: kept for backward compatibility; use GET /api/v1/accounts/{acc}/fees."""
        return json_response({"items": svc.list_fee_schedules_web()}, status_code=200, headers=NO_STORE)

    async def create_fee_schedule(request: Request) -> Response:
        """Deprecated: kept for backward compatibility and restore replay; use PUT /api/v1/accounts/{acc}/fees."""
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreateFeeScheduleReq)
        body = svc.create_fee_schedule_web(
            commission_ppm=req.commission_ppm,
            min_commission_e4=req.min_commission_e4,
            stamp_duty_ppm=req.stamp_duty_ppm,
            transfer_fee_ppm=req.transfer_fee_ppm,
            name=req.name,
        )
        return json_response(body, status_code=201, headers=NO_STORE)

    router.add_api_route("/api/v1/strategy-entries", describe_entries, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies", create_strategy, methods=["POST"], response_model=None)
    router.add_api_route(
        "/api/v1/strategies/{sid}/display-name", update_display_name, methods=["PUT"], response_model=None
    )
    router.add_api_route("/api/v1/strategies/{sid}/config", get_config, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/strategies/{sid}/config", save_config, methods=["PUT"], response_model=None)
    router.add_api_route(
        "/api/v1/strategies/{sid}/config/revisions", list_revisions, methods=["GET"], response_model=None
    )
    router.add_api_route(
        "/api/v1/strategies/{sid}/config/rollback", rollback_config, methods=["POST"], response_model=None
    )
    router.add_api_route("/api/v1/strategies/{sid}/config/apply", apply_config, methods=["POST"], response_model=None)
    router.add_api_route(
        "/api/v1/strategies/{sid}/config/apply/cancel", cancel_apply, methods=["POST"], response_model=None
    )
    router.add_api_route("/api/v1/strategies/{sid}/limits", update_limits, methods=["PUT"], response_model=None)
    router.add_api_route(
        "/api/v1/strategies/{sid}/auto-restore", update_auto_restore, methods=["PUT"], response_model=None
    )
    router.add_api_route(
        "/api/v1/strategies/{sid}/credentials", issue_credential, methods=["POST"], response_model=None
    )
    router.add_api_route(
        "/api/v1/strategies/{sid}/credentials/revoke", revoke_credential, methods=["POST"], response_model=None
    )
    router.add_api_route("/api/v1/strategies/{sid}/archive", archive_strategy, methods=["POST"], response_model=None)
    router.add_api_route(
        "/api/v1/strategies/{sid}/unarchive", unarchive_strategy, methods=["POST"], response_model=None
    )
    router.add_api_route("/api/v1/fee-schedules", list_fee_schedules, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/fee-schedules", create_fee_schedule, methods=["POST"], response_model=None)
    return router
