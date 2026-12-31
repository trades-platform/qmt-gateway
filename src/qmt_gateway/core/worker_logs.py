"""Logs of the background workers on top of the shared :mod:`qmt_gateway.core.log_reader`.

Two redactors apply to every line: the gateway's own and the one of the service, which knows the variables passed to
that service. The latter is never merged into the gateway's: that one is shared with the strategies.

App lines are parsed before their values are redacted. Replacing text in the raw line would miss secrets that JSON
writes with escapes. stderr has no structure and is redacted as text.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.constants import E_FORBIDDEN, E_NOT_FOUND
from qmt_gateway.core.log_reader import (
    SSE_POLL_INTERVAL_S,
    LogDirection,
    LogPage,
    LogReader,
    LogStream,
    _find_since,
    _first_line_from,
    _safe_list_segments,
    _safe_stat_file,
    parse_cursor,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor

MAX_SSE_WORKERS = 4
# Lines are stamped by the service, the start and end of a run by the gateway.
_RUN_MARGIN_US = 60_000_000


@dataclass(frozen=True, slots=True)
class RunSpan:
    """When a run was executing; ``ended_us`` is ``None`` while it is."""

    run_id: str
    started_us: int | None
    ended_us: int | None


class WorkerLogReader(LogReader):
    """Reads ``<log_root>/<worker_id>/`` by day, level or run and follows it live."""

    def __init__(
        self,
        app_redactor: SecretRedactor,
        *,
        log_root: Path | None,
        validate_worker: Callable[[str], None],
        redactor_of: Callable[[str], SecretRedactor],
        run_span: Callable[[str, str], RunSpan | None],
        clock: Clock,
    ) -> None:
        super().__init__(
            app_redactor,
            log_root=log_root,
            validate_key=validate_worker,
            kind="worker",
            thread_name_prefix="qgw-worker-logs",
            tz=clock.tz,
            max_sse_global=MAX_SSE_WORKERS,
        )
        self._redactor_of = redactor_of
        self._run_span = run_span

    def _redact_line(self, key: str, stream: LogStream, text: str) -> tuple[str, dict[str, Any] | None]:
        own = self._redactor_of(key)
        parsed: dict[str, Any] | None = None
        if stream == "app":
            try:
                obj = json.loads(text)
            except (ValueError, RecursionError):
                obj = None
            if isinstance(obj, dict):
                parsed = own.redact_value(self.redactor.redact_value(obj))
        return own.redact_text(self.redactor.redact_text(text)), parsed

    def _require_run(self, worker_id: str, run_id: str) -> RunSpan:
        self._validate_key(worker_id)
        span = self._run_span(worker_id, run_id)
        if span is None:
            raise GatewayError(E_NOT_FOUND, f"run {run_id!r} not found")
        return span

    async def read_run_logs(
        self,
        worker_id: str,
        run_id: str,
        *,
        cursor: str | None = None,
        direction: LogDirection = "forward",
        limit: int = 200,
    ) -> dict[str, Any]:
        """One page of the lines of a run. ``pruned``: segments from its time were already rotated away."""
        span = self._require_run(worker_id, run_id)
        pair = parse_cursor(cursor)
        try:
            page, pruned = await asyncio.get_running_loop().run_in_executor(
                self._executor, self._read_run_sync, worker_id, span, pair, direction, limit
            )
        except PermissionError as exc:
            raise GatewayError(E_FORBIDDEN, f"permission denied reading logs for {worker_id}") from exc
        return page.to_dict(key_name="worker_id") | {"run_id": run_id, "pruned": pruned}

    def _read_run_sync(
        self, key: str, span: RunSpan, cursor: tuple[int, int] | None, direction: LogDirection, limit: int
    ) -> tuple[LogPage, bool]:
        root, started = self._log_root, span.started_us
        empty = LogPage(key, "app", [], next_cursor=None, prev_cursor=None, has_more=False, truncated=False)
        if started is None:
            return empty, False
        if root is None:
            return empty, True
        first_us: int | None = None
        segs: list[tuple[int, str]] = []
        bounds: dict[int, tuple[int, int | None]] = {}
        for num, name in _safe_list_segments(root, key, "app"):
            try:
                size, _inode = _safe_stat_file(root, key, name)
                if first_us is None:
                    first = _first_line_from(root, key, name, 0, size)
                    first_us = first[1] if first is not None else None
                lo = _find_since(root, key, name, 0, size, started - _RUN_MARGIN_US)
                if lo is None:
                    continue
                hi = None
                if span.ended_us is not None:
                    hi = _find_since(root, key, name, lo[0], size, span.ended_us + _RUN_MARGIN_US)
            except FileNotFoundError:
                continue
            segs.append((num, name))
            bounds[num] = (lo[0], hi[0] if hi is not None else None)
        page = self._read_segments_sync(
            root,
            key,
            segs=segs,
            bounds=bounds,
            stream="app",
            cursor_pair=cursor,
            direction=direction,
            limit=limit,
            min_level_rank=None,
            run_id=span.run_id,
        )
        return page, first_us is None or first_us > started

    def follow_run(
        self,
        worker_id: str,
        run_id: str,
        *,
        cursor: str | None = None,
        poll_interval_s: float = SSE_POLL_INTERVAL_S,
    ) -> AsyncIterator[tuple[str, Any]]:
        """Live lines of a run; ends by itself after the run has."""
        self._require_run(worker_id, run_id)

        def ended() -> bool:
            span = self._run_span(worker_id, run_id)
            return span is None or span.ended_us is not None

        return self.open_log_stream(
            worker_id, cursor=cursor, poll_interval_s=poll_interval_s, run_id=run_id, run_ended=ended
        )


__all__ = ["MAX_SSE_WORKERS", "RunSpan", "WorkerLogReader"]
