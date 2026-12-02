"""Centralized alert ring buffer and structured logging (§14)."""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from qmt_gateway.clock import Clock, SystemClock

log = logging.getLogger("qmt_gateway.alerts")


@dataclass(frozen=True, slots=True)
class AlertRecord:
    ts_us: int
    code: str
    level: str
    msg: str
    data: dict[str, Any] | None = None


class AlertSink:
    """In-memory bounded alert buffer plus structured logging."""

    def __init__(self, clock: Clock | None = None, maxlen: int = 1000) -> None:
        self._clock = clock or SystemClock()
        self._recent: deque[AlertRecord] = deque(maxlen=maxlen)
        self._hooks: list[Callable[[AlertRecord], None]] = []

    def emit(
        self,
        code: str,
        *,
        level: str = "WARNING",
        msg: str = "",
        data: dict[str, Any] | None = None,
    ) -> AlertRecord:
        rec = AlertRecord(
            ts_us=self._clock.now_us(),
            code=code,
            level=level,
            msg=msg,
            data=dict(data) if data is not None else None,
        )
        self._recent.append(rec)
        lvl = getattr(logging, level.upper(), logging.WARNING)
        log.log(lvl, "ALERT %s: %s %s", code, msg, data or "")
        for hook in list(self._hooks):
            try:
                hook(rec)
            except Exception:
                log.exception("alert hook failed")
        return rec

    def recent(self, limit: int = 100) -> list[AlertRecord]:
        items = list(self._recent)
        return items[-limit:] if limit > 0 else []

    def add_hook(self, fn: Callable[[AlertRecord], None]) -> None:
        self._hooks.append(fn)
