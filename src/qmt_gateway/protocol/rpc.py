"""Per-connection RPC correlation, timeout scanning, in-flight cap, and late response routing (§4.5)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import (
    E_AGENT_OFFLINE,
    E_BUSY,
    E_TIMEOUT,
    MSG_RPC_REQ,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.codec import CODEC_JSON, decode_payload_dict, encode_envelope
from qmt_gateway.protocol.envelope import Envelope, ErrorBody
from qmt_gateway.transport.spi import PeerSession, Prio

LateResponseCallback = Callable[[int, str, dict[str, Any] | None, ErrorBody | None], None]


@dataclass(slots=True)
class PendingRpc:
    req_id: int
    method: str
    deadline_mono: float
    future: asyncio.Future[dict[str, Any]]
    deliver_late: bool = False


class RpcChannel:
    """Manages outbound RPC requests over a single PeerSession."""

    def __init__(
        self,
        session: PeerSession,
        *,
        link_epoch: int,
        codec: str = CODEC_JSON,
        max_inflight: int = 256,
        clock: Clock | None = None,
        on_late_response: LateResponseCallback | None = None,
        on_timeout: Callable[[str], None] | None = None,
    ) -> None:
        self.session = session
        self.link_epoch = link_epoch
        self.codec = codec
        self.max_inflight = max_inflight
        self._clock = clock or SystemClock()
        self._on_late_response = on_late_response
        self._on_timeout = on_timeout

        self._next_id: int = 1
        self._pending: dict[int, PendingRpc] = {}
        self._late_methods: dict[int, tuple[str, float]] = {}  # req_id -> (method, expire_mono)
        self.late_dropped_total: int = 0
        self.timeouts_by_method: dict[str, int] = {}

    @property
    def inflight_count(self) -> int:
        return len(self._pending)

    def has_capacity(self) -> bool:
        return len(self._pending) < self.max_inflight

    def reserve_req_id(self) -> int:
        rid = self._next_id
        self._next_id += 1
        return rid

    def send_request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float,
        req_id: int | None = None,
        deliver_late: bool = False,
    ) -> tuple[int, asyncio.Future[dict[str, Any]]]:
        """Synchronously register pending RPC and enqueue rpc_req frame.

        Raises ``E_AGENT_OFFLINE`` (pending entry removed, no future returned) when the session reports the frame was
        not enqueued (``send() is False``: closed/closing, or this HI enqueue overflowed ``hi_queue_max_bytes``).
        """
        if self.session.closed:
            raise GatewayError(E_AGENT_OFFLINE, "agent session is closed")
        if len(self._pending) >= self.max_inflight:
            raise GatewayError(E_BUSY, f"inflight RPC limit reached ({self.max_inflight})")

        rid = self.reserve_req_id() if req_id is None else req_id
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        deadline = self._clock.mono() + timeout_s
        self._pending[rid] = PendingRpc(
            req_id=rid,
            method=method,
            deadline_mono=deadline,
            future=fut,
            deliver_late=deliver_late,
        )
        try:
            frame = encode_envelope(
                t=MSG_RPC_REQ,
                ts_us=self._clock.now_us(),
                codec=self.codec,
                id=rid,
                sid=self.link_epoch,
                m=method,
                p=params,
            )
            enqueued = self.session.send(frame, prio=Prio.HI)
        except BaseException:
            self._pending.pop(rid, None)
            raise
        # ``None`` (legacy sessions without a result) counts as enqueued.
        if enqueued is False:
            self._pending.pop(rid, None)
            raise GatewayError(E_AGENT_OFFLINE, "agent session closed before the request was enqueued")
        return rid, fut

    async def call(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float = 5.0,
        deliver_late: bool = False,
    ) -> dict[str, Any]:
        rid, fut = self.send_request(
            method,
            params,
            timeout_s=timeout_s,
            deliver_late=deliver_late,
        )
        # Defense-in-depth fallback (Opus P0-2): never rely exclusively on Ticker scan_timeouts
        grace = min(0.25, max(0.05, timeout_s * 0.2))
        try:
            return await asyncio.wait_for(fut, timeout=timeout_s + grace)
        except asyncio.TimeoutError:
            pending = self._pending.pop(rid, None)
            if pending is not None:
                self.timeouts_by_method[method] = self.timeouts_by_method.get(method, 0) + 1
                if pending.deliver_late:
                    self._late_methods[rid] = (method, self._clock.mono() + 120.0)
                if self._on_timeout is not None:
                    self._on_timeout(method)
            raise GatewayError(E_TIMEOUT, f"RPC {method} timed out") from None

    def on_response(self, env: Envelope, codec: str) -> None:
        if env.id is None:
            return
        pending = self._pending.pop(env.id, None)
        if pending is None:
            late_info = self._late_methods.pop(env.id, None)
            if late_info is not None and self._on_late_response is not None:
                method, _exp = late_info
                payload = decode_payload_dict(env.p, codec) if env.e is None else None
                self._on_late_response(env.id, method, payload, env.e)
            else:
                self.late_dropped_total += 1
            return

        if pending.future.done():
            return
        if env.e is not None:
            pending.future.set_exception(GatewayError(env.e.code, env.e.msg, env.e.data))
        else:
            payload = decode_payload_dict(env.p, codec)
            pending.future.set_result(payload)

    def scan_timeouts(self, now_mono: float | None = None) -> int:
        now = self._clock.mono() if now_mono is None else now_mono
        expired: list[PendingRpc] = [p for p in self._pending.values() if now >= p.deadline_mono]
        for p in expired:
            self._pending.pop(p.req_id, None)
            self.timeouts_by_method[p.method] = self.timeouts_by_method.get(p.method, 0) + 1
            if p.deliver_late:
                self._late_methods[p.req_id] = (p.method, now + 120.0)
            if not p.future.done():
                p.future.set_exception(GatewayError(E_TIMEOUT, f"RPC {p.method} timed out"))
            if self._on_timeout is not None:
                self._on_timeout(p.method)

        if self._late_methods:
            stale_ids = [rid for rid, (_m, exp) in self._late_methods.items() if now >= exp]
            for rid in stale_ids:
                self._late_methods.pop(rid, None)

        return len(expired)

    def fail_all(self, code: str = E_AGENT_OFFLINE, msg: str = "agent disconnected") -> None:
        pending_list = list(self._pending.values())
        self._pending.clear()
        self._late_methods.clear()
        for p in pending_list:
            if not p.future.done():
                p.future.set_exception(GatewayError(code, msg))
