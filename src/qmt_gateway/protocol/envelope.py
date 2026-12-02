"""Unified wire protocol Envelope and ErrorBody (§4.1)."""

from __future__ import annotations

from typing import Any

import msgspec


class ErrorBody(msgspec.Struct, omit_defaults=True):
    code: str
    msg: str = ""
    data: Any = None


class Envelope(msgspec.Struct, omit_defaults=True):
    """Language-neutral map-encoded envelope; unknown fields ignored on decode."""

    v: int
    t: str
    ts_us: int
    id: int | None = None
    sid: int | None = None
    m: str | None = None
    aseq: int | None = None
    acc: str | None = None
    seq: int | None = None
    pseq: int | None = None
    p: msgspec.Raw | msgspec.UnsetType = msgspec.UNSET
    e: ErrorBody | None = None
