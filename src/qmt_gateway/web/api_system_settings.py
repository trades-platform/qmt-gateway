"""System settings endpoints: per-section read and CAS update; stored secrets are only ever reported masked."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter
import msgspec
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.errors import error_response
from qmt_gateway.web.guards import NO_STORE, check_write_headers
from qmt_gateway.web.jsonio import json_response, read_body


class _UpdateSectionReq(msgspec.Struct, forbid_unknown_fields=True):
    expected_version: int
    config: dict[str, Any]
    api_key: str | None = None
    clear_api_key: bool = False
    confirm_disable_active: bool = False
    actor: str = "web:operator"


class _TestSectionReq(msgspec.Struct, forbid_unknown_fields=True):
    base_url: str | None = None
    api_key: str | None = None
    request_timeout_ms: int | None = None
    symbol: str = "600000.SH"


def build_system_settings_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_section(_request: Request, section: str) -> Response:
        try:
            body = svc.get_system_settings_web(section)
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    async def update_section(request: Request, section: str) -> Response:
        try:
            if (bad := check_write_headers(request)) is not None:
                return bad
            req = await read_body(request, _UpdateSectionReq)
            body = svc.update_system_settings_web(
                section,
                config=req.config,
                expected_version=req.expected_version,
                api_key=req.api_key,
                clear_api_key=req.clear_api_key,
                confirm_disable_active=req.confirm_disable_active,
                actor=req.actor,
            )
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    async def get_status(_request: Request, section: str) -> Response:
        try:
            body = svc.get_quote_fallback_status_web(section)
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    async def test_section(request: Request, section: str) -> Response:
        try:
            if (bad := check_write_headers(request)) is not None:
                return bad
            req = await read_body(request, _TestSectionReq)
            body = await svc.test_quote_fallback_web(
                section,
                base_url=req.base_url,
                api_key=req.api_key,
                request_timeout_ms=req.request_timeout_ms,
                symbol=req.symbol,
            )
        except GatewayError as exc:
            return error_response(exc.code, exc.msg, data=exc.data, headers=NO_STORE)
        return json_response(body, headers=NO_STORE)

    router.add_api_route("/api/v1/system-settings/{section}/status", get_status, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/system-settings/{section}/test", test_section, methods=["POST"], response_model=None)
    router.add_api_route("/api/v1/system-settings/{section}", get_section, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/system-settings/{section}", update_section, methods=["PUT"], response_model=None)
    return router
