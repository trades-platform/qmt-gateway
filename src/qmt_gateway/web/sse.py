"""Server-Sent Events (SSE) formatting and StreamingResponse helper (§5.5)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import msgspec
from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

SSE_KEEPALIVE_S: float = 15.0


class _GuardedSSEResponse(StreamingResponse):
    """StreamingResponse guaranteeing ``on_close`` runs even if client disconnects before iteration starts (B9-05)."""

    def __init__(self, *args: Any, on_close: Callable[[], None] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._on_close = on_close

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            if self._on_close is not None:
                self._on_close()


def format_sse_event(event: str, payload: Any) -> bytes:
    data = msgspec.json.encode(payload)
    return f"event: {event}\ndata: ".encode("utf-8") + data + b"\n\n"


def sse_response(
    events: AsyncIterator[tuple[str, Any]],
    *,
    keepalive_s: float = SSE_KEEPALIVE_S,
    on_close: Callable[[], None] | None = None,
) -> StreamingResponse:
    release_cb = on_close if on_close is not None else getattr(events, "release", None)

    async def _stream() -> AsyncIterator[bytes]:
        ait = events.__aiter__()

        async def _next_event() -> tuple[str, Any]:
            return await ait.__anext__()

        pending: asyncio.Task[tuple[str, Any]] | None = None
        try:
            while True:
                if pending is None:
                    pending = asyncio.create_task(_next_event())
                done, _ = await asyncio.wait({pending}, timeout=keepalive_s)
                if not done:
                    yield b": hb\n\n"
                    continue
                task = pending
                pending = None
                try:
                    name, payload = task.result()
                except StopAsyncIteration:
                    break
                yield format_sse_event(name, payload)
                if name == "end":
                    break
        except asyncio.CancelledError:
            pass
        finally:
            if pending is not None and not pending.done():
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
            aclose = getattr(ait, "aclose", None)
            if aclose is not None:
                await aclose()
            if callable(release_cb):
                release_cb()

    return _GuardedSSEResponse(
        _stream(),
        media_type="text/event-stream; charset=utf-8",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
        on_close=release_cb if callable(release_cb) else None,
    )
