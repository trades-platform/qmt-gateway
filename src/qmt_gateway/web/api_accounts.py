"""Account discovery and mapping approval REST endpoints (Issue #40 §5)."""

from __future__ import annotations

from urllib.parse import urlsplit

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_FORBIDDEN, E_INVALID_PARAM
from qmt_gateway.domain.discovery import (
    ApproveDiscoveredCmd,
    DiscoveryDecisionCmd,
    ModifyMappingCmd,
    RevokeMappingCmd,
)
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.errors import error_response
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.views import (
    WORKBENCH_CALLER,
    AccountMappingsResp,
    ApproveDiscoveredReq,
    AuditListResp,
    DecisionReq,
    ModifyMappingReq,
    RevokeMappingReq,
    account_mapping_to_view,
    approve_result_to_resp,
    audit_to_view,
    discovered_detail_to_resp,
    discovered_to_view,
    discovery_overview_to_resp,
)

_NO_STORE = {"Cache-Control": "no-store"}


def _check_write_headers(request: Request) -> Response | None:
    """Defense-in-depth checks for mutating endpoints: same-origin Origin (when present) and JSON Content-Type."""
    origin = request.headers.get("origin")
    if origin is not None:
        host = (request.headers.get("host") or "").strip().lower()
        origin_netloc = urlsplit(origin.strip()).netloc.lower()
        if not host or not origin_netloc or origin_netloc != host:
            raise GatewayError(E_FORBIDDEN, "cross-origin write request rejected")
    ctype = (request.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
    if ctype != "application/json":
        return error_response(
            E_INVALID_PARAM,
            "Content-Type must be application/json",
            status_code=415,
            headers=_NO_STORE,
        )
    return None


def _client_meta(request: Request) -> tuple[str | None, str | None]:
    ip = request.client.host if request.client is not None else None
    ua = request.headers.get("user-agent")
    return ip, ua


def build_accounts_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def list_discovery(request: Request) -> Response:
        status = request.query_params.get("status", "pending").strip() or "pending"
        agent_raw = request.query_params.get("agent_id", "").strip()
        agent_id = agent_raw if agent_raw else None
        ov = svc.account_discovery_overview(WORKBENCH_CALLER, status=status, agent_id=agent_id)
        return json_response(discovery_overview_to_resp(ov), status_code=200, headers=_NO_STORE)

    async def get_discovery_detail(_request: Request, discovery_id: int) -> Response:
        detail = svc.get_discovered_account(WORKBENCH_CALLER, discovery_id)
        return json_response(discovered_detail_to_resp(detail), status_code=200, headers=_NO_STORE)

    async def approve_discovery(request: Request, discovery_id: int) -> Response:
        if (bad := _check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, ApproveDiscoveredReq)
        client_ip, ua = _client_meta(request)
        cmd = ApproveDiscoveredCmd(
            discovery_id=discovery_id,
            operator=req.operator,
            expected_version=req.expected_version,
            account_id=req.account_id,
            account_type=AccountType(req.account_type),
            confirm_account_type=AccountType(req.confirm_account_type),
            ack_type_mismatch=req.ack_type_mismatch,
            direct_repay_symbol=req.direct_repay_symbol,
            note=req.note,
            client_ip=client_ip,
            user_agent=ua,
        )
        res = await svc.approve_discovered_account(WORKBENCH_CALLER, cmd)
        return json_response(approve_result_to_resp(res), status_code=201, headers=_NO_STORE)

    async def ignore_discovery(request: Request, discovery_id: int) -> Response:
        if (bad := _check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, DecisionReq)
        client_ip, ua = _client_meta(request)
        cmd = DiscoveryDecisionCmd(
            discovery_id=discovery_id,
            operator=req.operator,
            expected_version=req.expected_version,
            note=req.note,
            client_ip=client_ip,
            user_agent=ua,
        )
        item = await svc.ignore_discovered_account(WORKBENCH_CALLER, cmd)
        return json_response(discovered_to_view(item), status_code=200, headers=_NO_STORE)

    async def unignore_discovery(request: Request, discovery_id: int) -> Response:
        if (bad := _check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, DecisionReq)
        client_ip, ua = _client_meta(request)
        cmd = DiscoveryDecisionCmd(
            discovery_id=discovery_id,
            operator=req.operator,
            expected_version=req.expected_version,
            note=req.note,
            client_ip=client_ip,
            user_agent=ua,
        )
        item = await svc.unignore_discovered_account(WORKBENCH_CALLER, cmd)
        return json_response(discovered_to_view(item), status_code=200, headers=_NO_STORE)

    async def list_mappings(_request: Request) -> Response:
        items = svc.list_account_mappings(WORKBENCH_CALLER)
        return json_response(
            AccountMappingsResp(items=[account_mapping_to_view(m) for m in items]),
            status_code=200,
            headers=_NO_STORE,
        )

    async def modify_mapping(request: Request, account_id: str) -> Response:
        if (bad := _check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, ModifyMappingReq)
        client_ip, ua = _client_meta(request)
        cmd = ModifyMappingCmd(
            account_id=account_id,
            operator=req.operator,
            expected_version=req.expected_version,
            account_type=AccountType(req.account_type) if req.account_type is not None else None,
            confirm_account_type=(
                AccountType(req.confirm_account_type) if req.confirm_account_type is not None else None
            ),
            ack_type_change=req.ack_type_change,
            direct_repay_symbol=req.direct_repay_symbol,
            note=req.note,
            client_ip=client_ip,
            user_agent=ua,
        )
        updated = await svc.modify_account_mapping(WORKBENCH_CALLER, cmd)
        return json_response(account_mapping_to_view(updated), status_code=200, headers=_NO_STORE)

    async def revoke_mapping(request: Request, account_id: str) -> Response:
        if (bad := _check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, RevokeMappingReq)
        client_ip, ua = _client_meta(request)
        cmd = RevokeMappingCmd(
            account_id=account_id,
            operator=req.operator,
            expected_version=req.expected_version,
            reason=req.reason,
            client_ip=client_ip,
            user_agent=ua,
        )
        revoked = await svc.revoke_account_mapping(WORKBENCH_CALLER, cmd)
        return json_response(account_mapping_to_view(revoked), status_code=200, headers=_NO_STORE)

    async def list_audit(request: Request) -> Response:
        target_raw = request.query_params.get("target", "").strip()
        target = target_raw if target_raw else None
        limit_raw = request.query_params.get("limit", "100").strip()
        try:
            limit = int(limit_raw)
        except ValueError:
            raise GatewayError(
                E_INVALID_PARAM,
                f"invalid limit: {limit_raw!r}",
                data={"reason": "invalid_limit"},
            ) from None
        entries = svc.account_mapping_audit(WORKBENCH_CALLER, target=target, limit=limit)
        return json_response(
            AuditListResp(items=[audit_to_view(a) for a in entries]),
            status_code=200,
            headers=_NO_STORE,
        )

    router.add_api_route("/api/v1/account-discovery", list_discovery, methods=["GET"], response_model=None)
    router.add_api_route(
        "/api/v1/account-discovery/{discovery_id:int}",
        get_discovery_detail,
        methods=["GET"],
        response_model=None,
    )
    router.add_api_route(
        "/api/v1/account-discovery/{discovery_id:int}/approve",
        approve_discovery,
        methods=["POST"],
        response_model=None,
    )
    router.add_api_route(
        "/api/v1/account-discovery/{discovery_id:int}/ignore",
        ignore_discovery,
        methods=["POST"],
        response_model=None,
    )
    router.add_api_route(
        "/api/v1/account-discovery/{discovery_id:int}/unignore",
        unignore_discovery,
        methods=["POST"],
        response_model=None,
    )
    router.add_api_route("/api/v1/account-mappings", list_mappings, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/account-mappings/audit", list_audit, methods=["GET"], response_model=None)
    router.add_api_route(
        "/api/v1/account-mappings/{account_id}/modify",
        modify_mapping,
        methods=["POST"],
        response_model=None,
    )
    router.add_api_route(
        "/api/v1/account-mappings/{account_id}/revoke",
        revoke_mapping,
        methods=["POST"],
        response_model=None,
    )
    return router
