"""Server-Sent Events (SSE) formatting and StreamingResponse helper (§5.5)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import msgspec
from starlette.responses import StreamingResponse

SSE_KEEPALIVE_S: float = 15.0


def format_sse_event(event: str, payload: Any) -> bytes:
    data = msgspec.json.encode(payload)
    return f"event: {event}\ndata: ".encode("utf-8") + data + b"\n\n"


def sse_response(
    events: AsyncIterator[tuple[str, Any]],
    *,
    keepalive_s: float = SSE_KEEPALIVE_S,
) -> StreamingResponse:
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

    return StreamingResponse(
        _stream(),
        media_type="text/event-stream; charset=utf-8",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )
