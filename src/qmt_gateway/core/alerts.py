"""Centralized alert ring buffer and structured logging (§14)."""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.redaction import SecretRedactor

log = logging.getLogger("qmt_gateway.alerts")


@dataclass(frozen=True, slots=True)
class AlertRecord:
    ts_us: int
    code: str
    level: str
    msg: str
    data: dict[str, Any] | None = None
    notify: bool = False  # always push to webhooks, bypassing their level filter and cooldown
    dedupe_key: str | None = None  # webhook cooldown key; None = the code alone


class AlertSink:
    """In-memory bounded alert buffer plus structured logging.

    With a `redactor`, `msg` and `data` are recursively redacted before the record is stored, logged or handed to
    hooks, so every read path (`recent()`, `health().recent_alerts`, Workbench) only sees redacted content (D22).
    """

    def __init__(
        self,
        clock: Clock | None = None,
        maxlen: int = 1000,
        *,
        redactor: SecretRedactor | None = None,
    ) -> None:
        self._clock = clock or SystemClock()
        self._redactor = redactor
        self._recent: deque[AlertRecord] = deque(maxlen=maxlen)
        self._hooks: list[Callable[[AlertRecord], None]] = []

    def emit(
        self,
        code: str,
        *,
        level: str = "WARNING",
        msg: str = "",
        data: dict[str, Any] | None = None,
        notify: bool = False,
        dedupe_key: str | None = None,
    ) -> AlertRecord:
        """``notify=True`` is for rare state changes the user must see; the caller is responsible for not repeating.

        ``dedupe_key`` separates alerts of one code that concern different things, such as accounts or symbols.
        """
        red = self._redactor
        if red:
            msg = red.redact_text(msg)
            if data is not None:
                data = red.redact_value(data)
        rec = AlertRecord(
            ts_us=self._clock.now_us(),
            code=code,
            level=level,
            msg=msg,
            data=dict(data) if data is not None else None,
            notify=notify,
            dedupe_key=dedupe_key,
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
