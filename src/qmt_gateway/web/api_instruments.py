"""Security names shown next to symbols; one batch lookup for every page."""

from __future__ import annotations

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.web.guards import NO_STORE
from qmt_gateway.web.jsonio import json_response

MAX_SYMBOLS = 200
MAX_SYMBOLS_CHARS = 4096


def build_instruments_router(svc: GatewayService) -> APIRouter:
    router = APIRouter()

    async def get_names(request: Request) -> Response:
        raw = request.query_params.get("symbols", "")
        symbols = [s for p in raw.split(",") if (s := p.strip().upper())] if len(raw) <= MAX_SYMBOLS_CHARS else []
        if not 1 <= len(symbols) <= MAX_SYMBOLS:
            raise GatewayError(
                E_INVALID_PARAM,
                f"symbols must list 1 to {MAX_SYMBOLS} codes in at most {MAX_SYMBOLS_CHARS} characters",
                data={"field": "symbols"},
            )
        names, pending = svc.instrument_names(symbols)
        return json_response({"names": names, "pending": pending}, status_code=200, headers=NO_STORE)

    # A future /api/v1/instruments/{symbol} must be registered after this fixed path.
    router.add_api_route("/api/v1/instruments/names", get_names, methods=["GET"], response_model=None)
    return router
