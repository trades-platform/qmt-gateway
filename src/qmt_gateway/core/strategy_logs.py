"""Strategy logs and ``status.json`` on top of the shared :mod:`qmt_gateway.core.log_reader` (§7.1, B9).

Invariants (file safety, paging, day lookup and SSE limits are documented in ``log_reader``):
- NEVER calls ``os.kill`` anywhere (status uses active northbound session > ``status.json`` > ``hb_us`` 35s > host).
- Strictly validates ``sid`` (``STRATEGY_ID_RE`` + known in ``strategy_configs`` incl. archived).
- Two-layer secret redaction via Gateway ``SecretRedactor`` (incl. ``QGW_WEB_TOKEN`` configured by ``web/__main__.py``).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
import json
import logging
from pathlib import Path
import socket
from typing import Any
import unicodedata

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import STRATEGY_ID_RE, GatewayConfig
from qmt_gateway.constants import E_NOT_FOUND
from qmt_gateway.core.log_reader import (
    APP_SEG_RE,
    CURSOR_RE,
    MAX_LINES_PER_REQ,
    MAX_RESPONSE_BYTES,
    MAX_SCAN_BYTES,
    MAX_SSE_GLOBAL,
    MAX_SSE_PER_SID,
    STDERR_SEG_RE,
    LogDirection,
    LogEntry,
    LogPage,
    LogReader,
    LogStream,
    parse_cursor,
    parse_day,
    safe_read_slice,
)
from qmt_gateway.core.strategy_registry import StrategyRegistry
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor

log = logging.getLogger("qmt_gateway.core.strategy_logs")

MAX_STATUS_BYTES = 64 * 1024
MAX_REASON_CHARS = 500
HB_STALE_US = 35_000_000  # 35s


# ---------------------------------------------------------------------- Exit reason of a finished run


def clean_reason(text: str, *, max_chars: int = MAX_REASON_CHARS) -> str:
    """One bounded line without control, bidi or surrogate characters."""
    line = " ".join("".join(" " if unicodedata.category(c)[0] == "C" else c for c in text).split())
    return line if len(line) <= max_chars else line[: max_chars - 1] + "…"


def read_exit_reason(
    log_root: Path,
    sid: str,
    *,
    run_id: str,
    exit_code: int,
    redactor: SecretRedactor | None = None,
) -> str | None:
    """Reason that run ``run_id`` left in ``status.json``, or ``None``.

    The file is written by the strategy and kept per strategy, not per run: it only counts when it describes this
    run and this exit code, and its text is untrusted.
    """
    try:
        data, _start, size, _ino = safe_read_slice(log_root, sid, "status.json", offset=0, max_bytes=MAX_STATUS_BYTES)
        if size > MAX_STATUS_BYTES:
            return None
        doc = json.loads(data)
    except (OSError, ValueError, RecursionError):
        return None
    if not isinstance(doc, dict):
        return None
    if (doc.get("run_id"), doc.get("state"), doc.get("exit_code")) != (run_id, "exited", exit_code):
        return None
    reason = doc.get("exit_reason")
    if not isinstance(reason, str):
        return None
    return clean_reason(redactor.redact_text(reason) if redactor is not None else reason) or None


# ---------------------------------------------------------------------- Reader class


class StrategyLogReader(LogReader):
    """Isolated 2-thread bounded reader + SSE slot manager for strategy logs & ``status.json``."""

    def __init__(
        self,
        config: GatewayConfig,
        registry: StrategyRegistry,
        redactor: SecretRedactor,
        *,
        log_root: Path | None,
        clock: Clock | None = None,
    ) -> None:
        super().__init__(
            redactor,
            log_root=log_root,
            validate_key=self._validate_sid,
            kind="strategy",
            thread_name_prefix="qgw-strat-logs",
        )
        self.config = config
        self.registry = registry
        self._clock = clock or SystemClock()
        self._session_probe: Callable[[str], bool] | None = None
        self._hostname = socket.gethostname()

    def bind_session_probe(self, probe: Callable[[str], bool]) -> None:
        """Bind active northbound session check (``sid -> bool``) so ``/status`` never uses ``os.kill``."""
        self._session_probe = probe

    def configure_extra_secrets(self, extra_secrets: Iterable[str]) -> None:
        """Register additional secrets (e.g. ``QGW_WEB_TOKEN`` from ``web/__main__.py``) into the redactor."""
        items = [s for s in extra_secrets if s]
        if items:
            self.redactor.add_secrets(items)

    def _validate_sid(self, sid: str) -> None:
        if not STRATEGY_ID_RE.match(sid) or sid not in self.registry.generation.strategies:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")

    def _read_status_json_sync(self, sid: str) -> tuple[dict[str, Any] | None, str]:
        """Return ``(parsed_status_dict | None, logs_status)`` where ``logs_status`` is
        ``'ok' | 'missing' | 'permission_denied' | 'corrupt'``."""
        root = self._log_root
        if root is None:
            return None, "missing"
        try:
            data, _start, _size, _ino = safe_read_slice(
                root, sid, "status.json", offset=0, max_bytes=MAX_STATUS_BYTES, from_end=False
            )
        except PermissionError:
            return None, "permission_denied"
        except FileNotFoundError:
            return None, "missing"
        try:
            obj = json.loads(data.decode("utf-8", errors="replace"))
        except ValueError:
            return None, "corrupt"
        if not isinstance(obj, dict):
            return None, "corrupt"
        return self.redactor.redact_value(obj), "ok"

    async def read_status(self, sid: str) -> dict[str, Any]:
        """Read strategy host status WITHOUT calling ``os.kill`` (§7.1).

        Priority: active northbound session > ``status.json.state == 'exited'`` > ``hb_us <= 35s`` > ``stale``.
        Permission denied returns ``logs_status='permission_denied'`` (HTTP 200, never 403!).
        """
        self._validate_sid(sid)
        loop = asyncio.get_running_loop()
        status_doc, logs_status = await loop.run_in_executor(self._executor, self._read_status_json_sync, sid)
        connected = bool(self._session_probe(sid)) if self._session_probe is not None else False
        now_us = self._clock.now_us()

        derived_state = "unknown"
        remote_status: str | None = None
        if status_doc is not None:
            doc_host = status_doc.get("host")
            if isinstance(doc_host, str) and doc_host and doc_host != self._hostname:
                remote_status = "remote-mounted"

        if connected:
            derived_state = "running"
        elif status_doc is not None:
            raw_state = str(status_doc.get("state", ""))
            hb_us = status_doc.get("hb_us")
            if raw_state == "exited":
                derived_state = "exited"
            elif isinstance(hb_us, (int, float)) and (now_us - int(hb_us)) <= HB_STALE_US:
                derived_state = "running"
            else:
                derived_state = "stale"
        else:
            if logs_status == "missing":
                derived_state = "stopped"
                remote_status = None

        return {
            "sid": sid,
            "connected": connected,
            "derived_state": derived_state,
            "logs_status": logs_status,
            "remote_status": remote_status,
            "status_file": status_doc,
        }


__all__ = [
    "APP_SEG_RE",
    "CURSOR_RE",
    "HB_STALE_US",
    "MAX_LINES_PER_REQ",
    "MAX_RESPONSE_BYTES",
    "MAX_SCAN_BYTES",
    "MAX_SSE_GLOBAL",
    "MAX_SSE_PER_SID",
    "STDERR_SEG_RE",
    "LogDirection",
    "LogEntry",
    "LogPage",
    "LogStream",
    "StrategyLogReader",
    "parse_cursor",
    "parse_day",
]
