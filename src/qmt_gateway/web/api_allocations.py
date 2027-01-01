"""Shared-account allocation views & operational write endpoints (Shared-Account v2)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter
import msgspec
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.guards import NO_STORE, check_write_headers
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.views import WORKBENCH_CALLER


class _AllocConfigUpdateReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    expected_alloc_config_rev: int
    config: dict[str, Any]
    fee_ver: int | None = None
    actor: str = "web:operator"
    note: str | None = None


class _FeeTierReq(msgspec.Struct, forbid_unknown_fields=True):
    commission_ppm: int
    min_commission_e4: int
    stamp_duty_ppm: int
    transfer_fee_ppm: int


class _FeeTiersReq(msgspec.Struct, forbid_unknown_fields=True):
    stock: _FeeTierReq
    fund: _FeeTierReq
    bond: _FeeTierReq


class _UpdateAccountFeesReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    expected_rev: int
    tiers: _FeeTiersReq
    actor: str = "web:operator"
    note: str | None = None


class _TransferReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    from_owner: str
    to_owner: str
    kind: str | None = None
    amount_e4: int = 0
    symbol: str | None = None
    sellable_qty: int = 0
    locked_qty: int = 0
    cost_e4: int | None = None
    actor: str = "web:operator"
    note: str | None = None


class _AdjustReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    owner: str
    note: str
    symbol: str | None = None
    cash_delta_e4: int = 0
    debt_delta_e4: int = 0
    qty_delta: int = 0
    sellable_delta: int = 0
    cost_delta_e4: int = 0
    actor: str = "web:operator"


class _CorpActionReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    symbol: str
    record_day: str
    bonus_num: int = 0
    bonus_den: int = 1
    dividend_e4_per_share: int = 0
    actor: str = "web:operator"
    note: str = ""


class _ReconcileReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    actor: str = "web:operator"


class _SettleOrderReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    order_uid: int
    manual_qty: int
    manual_amount_e4: int
    note: str
    actor: str = "web:operator"


class _PrecheckReq(msgspec.Struct, forbid_unknown_fields=True):
    members: list[dict[str, Any]] = msgspec.field(default_factory=list)
    config: dict[str, Any] = msgspec.field(default_factory=dict)
    r_min_bp: int | None = None


class _EnableAllocReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    owners: list[str] = msgspec.field(default_factory=list)
    members: list[dict[str, Any]] | None = None
    fee_ver: int | None = None
    config: dict[str, Any] = msgspec.field(default_factory=dict)
    account_day: str | None = None
    actor: str = "web:operator"
    note: str | None = None


class _DisableAllocReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    expected_members_version: int
    confirm_traders: list[str] = msgspec.field(default_factory=list)
    actor: str = "web:operator"


class _CancelEnableReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    expected_members_version: int
    request_id: str | None = None
    actor: str = "web:operator"


class _OwnerOpReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    expected_members_version: int
    sid: str | None = None
    request_id: str | None = None
    actor: str = "web:operator"


class _RetireOwnerReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    expected_members_version: int
    sid: str | None = None
    request_id: str | None = None
    reclaim_owner_version: int | None = None
    actor: str = "web:operator"


def _require_confirm_acc(acc: str, confirm_account_id: str) -> None:
    if confirm_account_id != acc:
        raise GatewayError(
            E_INVALID_PARAM,
            f"confirm_account_id must match {acc!r}",
            data={"field": "confirm_account_id"},
        )


def build_allocations_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_allocations(_request: Request, acc: str) -> Response:
        return json_response(svc.get_account_allocations_web(acc), status_code=200, headers=NO_STORE)

    async def get_account_fees(_request: Request, acc: str) -> Response:
        return json_response(svc.get_account_fees_web(acc), status_code=200, headers=NO_STORE)

    async def update_account_fees(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UpdateAccountFeesReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.update_account_fees_web(
            acc,
            tiers=msgspec.to_builtins(req.tiers),
            expected_rev=req.expected_rev,
            request_id=req.request_id,
            actor=req.actor,
            note=req.note,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def precheck_alloc(request: Request, acc: str) -> Response:
        if request.method == "POST":
            req = await read_body(request, _PrecheckReq)
            pl: dict[str, Any] = {"members": req.members, "config": req.config}
            if req.r_min_bp is not None:
                pl["r_min_bp"] = req.r_min_bp
        else:
            pl = {}
            raw_rmin = request.query_params.get("r_min_bp")
            if raw_rmin:
                try:
                    pl["r_min_bp"] = int(raw_rmin)
                except ValueError as exc:
                    raise GatewayError(E_INVALID_PARAM, "r_min_bp must be integer", data={"field": "r_min_bp"}) from exc
        return json_response(svc.alloc_precheck_web(acc, payload=pl), status_code=200, headers=NO_STORE)

    async def list_config_revisions(_request: Request, acc: str) -> Response:
        return json_response({"items": svc.list_alloc_config_revisions_web(acc)}, status_code=200, headers=NO_STORE)

    async def update_config(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _AllocConfigUpdateReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.update_alloc_config_web(
            acc,
            alloc_cfg=req.config,
            fee_ver=req.fee_ver,
            expected_alloc_config_rev=req.expected_alloc_config_rev,
            request_id=req.request_id,
            actor=req.actor,
            note=req.note,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def transfer(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _TransferReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = await svc.alloc_transfer_web(
            acc,
            payload=msgspec.structs.asdict(req),
            actor=req.actor,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def adjust(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _AdjustReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = await svc.alloc_adjust_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def corp_action(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CorpActionReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = await svc.alloc_corp_action_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def reconcile_account(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ReconcileReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        res = await svc.reconcile(WORKBENCH_CALLER, acc)
        return json_response(
            {
                "account_id": acc,
                "result": res.result,
                "total_orders_seen": res.total_orders_seen,
                "changed_orders": res.changed_orders,
                "total_trades_seen": res.total_trades_seen,
                "new_trades": res.new_trades,
            },
            status_code=200,
            headers=NO_STORE,
        )

    async def settle_order(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _SettleOrderReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = await svc.alloc_settle_order_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def enable_alloc(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _EnableAllocReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_lifecycle_web(acc, op="enable", payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def disable_alloc(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _DisableAllocReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_lifecycle_web(acc, op="disable", payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def cancel_enable(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CancelEnableReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_lifecycle_web(acc, op="cancel_enable", payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def add_owner(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _OwnerOpReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        if not req.sid:
            raise GatewayError(E_INVALID_PARAM, "sid is required", data={"field": "sid"})
        body = svc.alloc_lifecycle_web(acc, op="add_owner", payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def retire_owner(request: Request, acc: str, sid: str | None = None) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _RetireOwnerReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        target_sid = sid or req.sid
        if not target_sid:
            raise GatewayError(E_INVALID_PARAM, "sid is required", data={"field": "sid"})
        payload = msgspec.structs.asdict(req)
        payload["sid"] = target_sid
        body = svc.alloc_lifecycle_web(acc, op="retire_owner", payload=payload, actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def reactivate_owner(request: Request, acc: str, sid: str | None = None) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _OwnerOpReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        target_sid = sid or req.sid
        if not target_sid:
            raise GatewayError(E_INVALID_PARAM, "sid is required", data={"field": "sid"})
        payload = msgspec.structs.asdict(req)
        payload["sid"] = target_sid
        body = svc.alloc_lifecycle_web(acc, op="reactivate_owner", payload=payload, actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    base = "/api/v1/accounts/{acc}/allocations"
    router.add_api_route("/api/v1/accounts/{acc}/fees", get_account_fees, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/accounts/{acc}/fees", update_account_fees, methods=["PUT"], response_model=None)
    router.add_api_route(base, get_allocations, methods=["GET"], response_model=None)
    router.add_api_route(f"{base}/precheck", precheck_alloc, methods=["GET", "POST"], response_model=None)
    router.add_api_route(f"{base}/config/revisions", list_config_revisions, methods=["GET"], response_model=None)
    router.add_api_route(f"{base}/config", update_config, methods=["PUT"], response_model=None)
    router.add_api_route(f"{base}/transfer", transfer, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/adjust", adjust, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/corp-action", corp_action, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/reconcile", reconcile_account, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/settle-order", settle_order, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/enable", enable_alloc, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/disable", disable_alloc, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/cancel-enable", cancel_enable, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/cancel-transition", cancel_enable, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/add-owner", add_owner, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/owners", add_owner, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/retire-owner", retire_owner, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/owners/{{sid}}/retire", retire_owner, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/reactivate-owner", reactivate_owner, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/owners/{{sid}}/reactivate", reactivate_owner, methods=["POST"], response_model=None)
    return router
