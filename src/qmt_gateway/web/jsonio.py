"""msgspec JSON request decoding and response encoding helpers (§0 D3, §5.2, §5.5)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

import msgspec
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError

T = TypeVar("T")


async def read_body(request: Request, model_type: type[T], *, allow_empty: bool = False) -> T:
    raw = await request.body()
    if not raw or not raw.strip():
        if allow_empty:
            raw = b"{}"
        else:
            raise GatewayError(E_INVALID_PARAM, "empty request body", data={"detail": "request body is required"})
    try:
        return msgspec.json.decode(raw, type=model_type)
    except (msgspec.DecodeError, msgspec.ValidationError, ValueError) as exc:
        raise GatewayError(E_INVALID_PARAM, "invalid request body", data={"detail": str(exc)}) from None


def json_response(
    obj: Any,
    status_code: int = 200,
    headers: Mapping[str, str] | None = None,
) -> Response:
    body = msgspec.json.encode(obj)
    return Response(
        content=body,
        status_code=status_code,
        media_type="application/json; charset=utf-8",
        headers=dict(headers) if headers else None,
    )
