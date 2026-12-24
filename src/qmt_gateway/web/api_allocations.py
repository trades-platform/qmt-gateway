"""Shared-account allocation views & 5-step operational write endpoints (alloc §8.1, §9.9, B9)."""

from __future__ import annotations

from typing import Any, Literal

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

_FREEZE_REASONS = frozenset({
    "DRIFT",
    "NEGATIVE",
    "OVERFILL",
    "SETTLE_CONFLICT",
    "ROLLOVER_UNCONFIRMED",
    "MANUAL",
})


class _AllocConfigUpdateReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    expected_alloc_config_rev: int
    fee_ver: int
    config: dict[str, Any]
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


class _UnfreezeReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    symbol: str
    reason: Literal[
        "DRIFT",
        "NEGATIVE",
        "OVERFILL",
        "SETTLE_CONFLICT",
        "ROLLOVER_UNCONFIRMED",
        "MANUAL",
    ]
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


class _EnableAllocReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    owners: list[str]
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


class _CreditLimitTransferReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    from_owner: str
    to_owner: str
    amount_e4: int
    expected_risk_rev: int | None = None
    expected_snapshot_key: str | None = None
    actor: str = "web:operator"
    note: str | None = None


class _CreditUnblockReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    reason: str
    scope_key: str = "*"
    expected_risk_rev: int | None = None
    expected_snapshot_key: str | None = None
    actor: str = "web:operator"
    note: str = ""


class _CreditDebtOwnerReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    new_debt_owner: str | None = None
    expected_risk_rev: int | None = None
    expected_snapshot_key: str | None = None
    actor: str = "web:operator"
    note: str = ""


class _CreditEnableReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    owners: list[str]
    caps: dict[str, Any]
    ack_text: str
    debt_owner: str | None = None
    fee_ver: int | None = None
    config: dict[str, Any] = msgspec.field(default_factory=dict)
    test_mode: dict[str, Any] | None = None
    expected_adopt_ids: list[str] = msgspec.field(default_factory=list)
    account_day: str | None = None
    actor: str = "web:operator"
    note: str | None = None


class _CreditCapsUpdateReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    expected_caps_version: int
    caps: dict[str, Any]
    test_mode: dict[str, Any] | None = None
    actor: str = "web:operator"
    note: str | None = None


class _CreditDisableReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    expected_members_version: int
    confirm_traders: list[str] = msgspec.field(default_factory=list)
    actor: str = "web:operator"


class _CreditFactReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    fact_key: str
    kind: str
    note: str
    order_uid: int | None = None
    corrects_fact_id: int | None = None
    source: dict[str, Any] = msgspec.field(default_factory=dict)
    legs: list[dict[str, Any]] = msgspec.field(default_factory=list)
    new_contract: dict[str, Any] | None = None
    close_contract_key: str | None = None
    expected_risk_rev: int | None = None
    expected_snapshot_key: str | None = None
    actor: str = "web:operator"


class _CreditSettleOrderReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm_account_id: str
    request_id: str
    order_uid: int
    note: str
    fact_key: str | None = None
    source: dict[str, Any] = msgspec.field(default_factory=dict)
    legs: list[dict[str, Any]] = msgspec.field(default_factory=list)
    close_contract_key: str | None = None
    expected_risk_rev: int | None = None
    expected_snapshot_key: str | None = None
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

    async def unfreeze(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UnfreezeReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        if req.reason not in _FREEZE_REASONS:
            raise GatewayError(E_INVALID_PARAM, f"invalid freeze reason: {req.reason!r}", data={"field": "reason"})
        body = await svc.alloc_unfreeze_web(
            acc,
            symbol=req.symbol,
            reason=req.reason,
            request_id=req.request_id,
            actor=req.actor,
            note=req.note,
        )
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
        req = await read_body(request, _OwnerOpReq)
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

    async def credit_contracts(request: Request, acc: str) -> Response:
        owner = request.query_params.get("owner") or None
        include_closed = (request.query_params.get("include_closed") or "").lower() in ("1", "true", "yes")
        items = svc.alloc_credit_contracts_web(acc, owner=owner, include_closed=include_closed)
        return json_response({"items": items}, status_code=200, headers=NO_STORE)

    async def credit_limit_transfer(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditLimitTransferReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_credit_limit_transfer_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_unblock(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditUnblockReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_credit_unblock_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_debt_owner(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditDebtOwnerReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_credit_switch_debt_owner_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_preflight(_request: Request, acc: str) -> Response:
        return json_response(svc.credit_preflight_web(acc), status_code=200, headers=NO_STORE)

    async def credit_enable(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditEnableReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.enable_credit_allocation_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_update_caps(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditCapsUpdateReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.update_credit_caps_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_disable(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditDisableReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.disable_credit_allocation_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_apply_fact(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditFactReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_credit_apply_fact_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    async def credit_settle_order(request: Request, acc: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _CreditSettleOrderReq)
        _require_confirm_acc(acc, req.confirm_account_id)
        body = svc.alloc_credit_settle_order_web(acc, payload=msgspec.structs.asdict(req), actor=req.actor)
        return json_response(body, status_code=200, headers=NO_STORE)

    base = "/api/v1/accounts/{acc}/allocations"
    router.add_api_route(base, get_allocations, methods=["GET"], response_model=None)
    router.add_api_route(f"{base}/config/revisions", list_config_revisions, methods=["GET"], response_model=None)
    router.add_api_route(f"{base}/config", update_config, methods=["PUT"], response_model=None)
    router.add_api_route(f"{base}/transfer", transfer, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/adjust", adjust, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/corp-action", corp_action, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/unfreeze", unfreeze, methods=["POST"], response_model=None)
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
    router.add_api_route(f"{base}/credit/contracts", credit_contracts, methods=["GET"], response_model=None)
    router.add_api_route(f"{base}/credit/limit-transfer", credit_limit_transfer, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/credit/unblock", credit_unblock, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/credit/debt-owner", credit_debt_owner, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/credit/preflight", credit_preflight, methods=["GET"], response_model=None)
    router.add_api_route(f"{base}/credit/enable", credit_enable, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/credit/caps", credit_update_caps, methods=["PUT"], response_model=None)
    router.add_api_route(f"{base}/credit/disable", credit_disable, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/credit/facts", credit_apply_fact, methods=["POST"], response_model=None)
    router.add_api_route(f"{base}/credit/settle-order", credit_settle_order, methods=["POST"], response_model=None)
    return router
