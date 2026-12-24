"""Restore-lock checklist, item resolution (R3 sign-off rule ①), and unlock endpoints (§5.3, §7.2, B9)."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter
import msgspec
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.service import GatewayService
from qmt_gateway.web.guards import NO_STORE, check_write_headers
from qmt_gateway.web.jsonio import json_response, read_body


class _ResolveItemReq(msgspec.Struct, forbid_unknown_fields=True):
    action: str
    batch_id: str | None = None
    note: str | None = None
    actor: str = "web:operator"


class _ResolveIntentReq(msgspec.Struct, forbid_unknown_fields=True):
    state: str
    note: str | None = None
    actor: str = "web:operator"


class _AckOrphanReq(msgspec.Struct, forbid_unknown_fields=True):
    resolution: Literal["EXTERNAL", "ADJUSTED"] = "EXTERNAL"
    note: str = ""
    actor: str = "web:operator"


class _UnlockReq(msgspec.Struct, forbid_unknown_fields=True):
    confirm: str
    batch_id: str | None = None
    actor: str = "web:operator"


def build_restore_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_status(_request: Request) -> Response:
        return json_response(svc.get_restore_status(), status_code=200, headers=NO_STORE)

    async def resolve_item(request: Request, item_id: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ResolveItemReq)
        body = svc.resolve_restore_item(
            item_id,
            action=req.action,
            actor=req.actor,
            batch_id=req.batch_id,
            note=req.note,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def resolve_op_alias(request: Request, op_id: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ResolveItemReq)
        body = svc.resolve_restore_item(
            f"OP:{op_id}",
            action=req.action,
            actor=req.actor,
            batch_id=req.batch_id,
            note=req.note,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def resolve_intent(request: Request, sid: str, cid: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _ResolveIntentReq)
        body = svc.resolve_restore_intent(
            sid,
            cid,
            state=req.state,
            actor=req.actor,
            note=req.note,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def ack_orphan(request: Request, account_id: str, broker_trade_id: str) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _AckOrphanReq)
        body = svc.acknowledge_restore_orphan(
            account_id,
            broker_trade_id,
            resolution=req.resolution,
            actor=req.actor,
            note=req.note,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    async def unlock(request: Request) -> Response:
        if (bad := check_write_headers(request)) is not None:
            return bad
        req = await read_body(request, _UnlockReq)
        body = svc.unlock_restore(
            confirm=req.confirm,
            actor=req.actor,
            batch_id=req.batch_id,
        )
        return json_response(body, status_code=200, headers=NO_STORE)

    # Primary routes (batch-B9.md) + §7.2 aliases
    router.add_api_route("/api/v1/restore/status", get_status, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/restore", get_status, methods=["GET"], response_model=None)
    router.add_api_route(
        "/api/v1/restore/items/{item_id:path}/resolve", resolve_item, methods=["POST"], response_model=None
    )
    router.add_api_route("/api/v1/restore/ops/{op_id}", resolve_op_alias, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/restore/intents/{sid}/{cid}", resolve_intent, methods=["POST"], response_model=None)
    router.add_api_route(
        "/api/v1/restore/orphans/{account_id}/{broker_trade_id}", ack_orphan, methods=["POST"], response_model=None
    )
    router.add_api_route("/api/v1/restore/unlock", unlock, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/restore/release", unlock, methods=["POST"], response_model=None)
    return router
