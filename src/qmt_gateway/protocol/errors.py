"""Protocol-level error types."""

from __future__ import annotations

from qmt_gateway.constants import E_BAD_FRAME, E_UNSUPPORTED_VERSION
from qmt_gateway.errors import GatewayError


class ProtocolError(GatewayError):
    """Protocol framing, decoding, or version error."""


class BadFrameError(ProtocolError):
    def __init__(self, msg: str = "invalid frame") -> None:
        super().__init__(E_BAD_FRAME, msg)


class UnsupportedVersionError(ProtocolError):
    def __init__(self, version: int) -> None:
        super().__init__(E_UNSUPPORTED_VERSION, f"unsupported protocol version: {version}")
