"""Application-layer plaintext frame capture for secret-leak scans (tasks §2.3, used by ``T-NB-SEC-03``).

Wraps the server side (``PeerSession.send`` / ``ServerHandler.on_frame``) and the client side
(``ClientTransport.send`` / ``ClientHandler.on_frame``) so tests inspect exactly the frames the protocol layers
exchanged, independent of TLS/WebSocket encryption or framing.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from qmt_gateway.transport.spi import ClientHandler, ClientTransport, PeerSession, Prio, ServerHandler


@dataclass
class WireCapture:
    server_sent: list[bytes] = field(default_factory=list)
    server_received: list[bytes] = field(default_factory=list)
    client_sent: list[bytes] = field(default_factory=list)
    client_received: list[bytes] = field(default_factory=list)

    def frames(self) -> list[bytes]:
        return self.server_sent + self.server_received + self.client_sent + self.client_received

    def contains(self, needle: bytes) -> bool:
        return any(needle in f for f in self.frames())

    # ---- server side

    def _wrap_session(self, s: PeerSession) -> None:
        if getattr(s, "_qgw_wire_capture", None) is self:
            return
        orig: Callable[..., bool] = s.send
        sink = self.server_sent

        def send(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            sink.append(bytes(frame))
            return orig(frame, prio, coalesce_key)

        s.send = send  # type: ignore[method-assign]
        s._qgw_wire_capture = self  # type: ignore[attr-defined]

    def wrap_server_handler(self, handler: ServerHandler) -> ServerHandler:
        cap = self

        class _Capturing:
            def on_connect(self, s: PeerSession) -> None:
                cap._wrap_session(s)
                handler.on_connect(s)

            def on_frame(self, s: PeerSession, frame: bytes) -> None:
                cap.server_received.append(bytes(frame))
                handler.on_frame(s, frame)

            def on_disconnect(self, s: PeerSession, reason: str) -> None:
                handler.on_disconnect(s, reason)

        return _Capturing()

    # ---- client side

    def wrap_client_handler(self, handler: ClientHandler) -> ClientHandler:
        cap = self

        class _Capturing:
            def on_frame(self, frame: bytes) -> None:
                cap.client_received.append(bytes(frame))
                handler.on_frame(frame)

            def on_disconnect(self, reason: str) -> None:
                handler.on_disconnect(reason)

        return _Capturing()

    def wrap_client(self, transport: ClientTransport) -> ClientTransport:
        orig: Callable[..., Any] = transport.send
        sink = self.client_sent

        def send(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            sink.append(bytes(frame))
            return bool(orig(frame, prio, coalesce_key))

        transport.send = send  # type: ignore[method-assign]
        return transport
