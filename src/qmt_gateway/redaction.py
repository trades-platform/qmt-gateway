"""Final-text secret redaction for log records and alerts (design D22, doc §14).

Sensitive material = every Agent `auth_token`, strategy `secret`, northbound `proxy.secret`, plus the hex and
base64/base64url forms of each strategy's derived key `K = HMAC-SHA256(UTF8(secret), "qgw-nb/1 key")` (D9).

`RedactingLogFilter` operates on the fully formatted text: it renders `msg % args`, the exception traceback and
`stack_info`, replaces every secret with `REDACTED` and writes the result back (`args=None`, `exc_info=None`,
`exc_text`/`stack_info` = redacted text), so arbitrary argument objects, exception messages and stacks are covered.
`LogRedactionInstall` attaches one filter to every handler of the root logger, the `qmt_gateway` package logger,
every existing `qmt_gateway.*` child logger and `logging.lastResort`, records the `(target, filter)` pairs and
removes them idempotently. `refresh_log_redaction()` re-runs every active installation so handlers added later
(e.g. by the Web entry after uvicorn configured logging) get covered too.
"""

from __future__ import annotations

import base64
from collections import deque
from collections.abc import Iterable, Mapping
import logging
import re
import threading
from typing import TYPE_CHECKING, Any

from qmt_gateway.protocol.nb_auth import derive_key

if TYPE_CHECKING:
    from qmt_gateway.config import GatewayConfig

REDACTED = "***"
PKG_LOGGER = "qmt_gateway"
MAX_DYNAMIC_SECRETS = 1024

_MAX_DEPTH = 32
_PLAIN_FORMATTER = logging.Formatter()


def derived_key_forms(secret: str) -> list[str]:
    """Textual forms of the strategy key `K` derived from `secret` (D9): hex (both cases), base64url, base64."""
    k = derive_key(secret)
    hx = k.hex()
    b64u = base64.urlsafe_b64encode(k).decode("ascii")
    b64 = base64.b64encode(k).decode("ascii")
    return [hx, hx.upper(), b64u, b64u.rstrip("="), b64, b64.rstrip("=")]


def config_secrets(cfg: GatewayConfig, *, extra_strategy_secrets: Iterable[str] = ()) -> list[str]:
    """Collect the sensitive material of a gateway config (Agent tokens, strategy secrets + `K`, proxy secrets)."""
    out = list(cfg.secret_values())
    for strat in cfg.strategies.values():
        if strat.secret:
            out.extend(derived_key_forms(strat.secret))
    for sec in extra_strategy_secrets:
        if sec:
            out.append(sec)
            out.extend(derived_key_forms(sec))
    return out


class SecretRedactor:
    """Replaces every occurrence of a secret set with `REDACTED` (longest match first).

    Maintains three disjoint tiers:
    - ``_static``: boot-time host secrets (never evicted);
    - ``_pinned``: active credentials grouped into independent buckets (e.g. external strategy derived keys ``K``,
      system-settings API keys), never evicted by ephemeral churn;
    - ``_dynamic``: bounded FIFO (``MAX_DYNAMIC_SECRETS = 1024``) for managed per-run ephemeral secrets and
      retired credentials (§9.6).
    """

    __slots__ = ("_static", "_pinned_buckets", "_pinned", "_dynamic", "_lock", "_pattern")

    def __init__(self, secrets: Iterable[str]) -> None:
        self._lock = threading.Lock()
        self._static: set[str] = {s for s in secrets if s}
        self._pinned_buckets: dict[str, frozenset[str]] = {}
        self._pinned: frozenset[str] = frozenset()
        self._dynamic: deque[str] = deque()
        self._pattern: re.Pattern[str] | None = None
        self._rebuild_pattern_locked()

    def _rebuild_pattern_locked(self) -> None:
        all_items = self._static | self._pinned | set(self._dynamic)
        uniq = sorted(all_items, key=lambda s: (-len(s), s))
        self._pattern = re.compile("|".join(map(re.escape, uniq))) if uniq else None

    def _push_dynamic_locked(self, items: Iterable[str]) -> bool:
        changed = False
        existing = self._static | self._pinned | set(self._dynamic)
        for s in items:
            if not s or s in existing:
                continue
            if len(self._dynamic) >= MAX_DYNAMIC_SECRETS:
                evicted = self._dynamic.popleft()
                existing.discard(evicted)
            self._dynamic.append(s)
            existing.add(s)
            changed = True
        return changed

    def add_secrets(self, secrets: Iterable[str]) -> None:
        """Add ephemeral/retired secrets into the bounded 1024 FIFO (never evicts static or pinned secrets)."""
        with self._lock:
            if self._push_dynamic_locked(secrets):
                self._rebuild_pattern_locked()

    def set_pinned_secrets(self, bucket: str, secrets: Iterable[str]) -> None:
        """Replace the active pinned secrets owned by ``bucket``; every other bucket is left untouched.

        Removed entries are demoted into the 1024 FIFO so rotated/revoked keys remain redacted while active
        keys can never be evicted by ephemeral per-run secret churn.
        """
        items = frozenset(s for s in secrets if s)
        with self._lock:
            self._pinned_buckets[bucket] = items
            new_pinned = frozenset[str]().union(*self._pinned_buckets.values())
            if new_pinned == self._pinned:
                return
            demoted = self._pinned - new_pinned
            self._pinned = new_pinned
            if demoted:
                self._push_dynamic_locked(sorted(demoted))
            self._rebuild_pattern_locked()

    @classmethod
    def from_config(
        cls,
        cfg: GatewayConfig,
        *,
        extra_secrets: Iterable[str] = (),
        extra_strategy_secrets: Iterable[str] = (),
    ) -> SecretRedactor:
        return cls([*config_secrets(cfg, extra_strategy_secrets=extra_strategy_secrets), *extra_secrets])

    def __bool__(self) -> bool:
        return self._pattern is not None

    def redact_text(self, text: str) -> str:
        pat = self._pattern
        if pat is None or not text:
            return text
        return pat.sub(REDACTED, text)

    def redact_value(self, value: Any) -> Any:
        """Recursively redact strings (including mapping keys) inside dict/list/tuple/set values; any other object
        whose `str()` contains a secret is replaced by its redacted text."""
        if self._pattern is None:
            return value
        return self._redact_value(value, 0)

    def _redact_value(self, value: Any, depth: int) -> Any:
        if isinstance(value, str):
            return self.redact_text(value)
        if value is None or isinstance(value, (bool, int, float)):
            return value
        if depth < _MAX_DEPTH:
            nxt = depth + 1
            if isinstance(value, Mapping):
                return {self._redact_value(k, nxt): self._redact_value(v, nxt) for k, v in value.items()}
            if isinstance(value, list):
                return [self._redact_value(v, nxt) for v in value]
            if isinstance(value, tuple):
                return tuple(self._redact_value(v, nxt) for v in value)
            if isinstance(value, set):
                return {self._redact_value(v, nxt) for v in value}
            if isinstance(value, frozenset):
                return frozenset(self._redact_value(v, nxt) for v in value)
        try:
            text = str(value)
        except Exception:
            return REDACTED
        redacted = self.redact_text(text)
        return value if redacted == text else redacted


class RedactingLogFilter(logging.Filter):
    """Final-text redaction filter (D22); idempotent, so a record may safely pass several instances."""

    def __init__(self, redactor: SecretRedactor) -> None:
        super().__init__()
        self.redactor = redactor

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            self._redact(record)
        except Exception:
            # Never let the original (possibly secret-bearing) material through when rendering fails.
            record.msg = "<log record withheld: redaction failed>"
            record.args = None
            record.exc_info = None
            record.exc_text = None
            record.stack_info = None
        return True

    def _redact(self, record: logging.LogRecord) -> None:
        red = self.redactor.redact_text
        try:
            msg = record.getMessage()
        except Exception:
            msg = f"{record.msg!s} (unformattable args: {record.args!r})"
        exc_text = record.exc_text
        if record.exc_info and not exc_text:
            exc_text = _PLAIN_FORMATTER.formatException(record.exc_info)
        record.msg = red(msg)
        record.args = None
        record.exc_info = None
        record.exc_text = red(exc_text) if exc_text else None
        if record.stack_info:
            record.stack_info = red(record.stack_info)
        if "message" in record.__dict__:
            record.message = record.msg


def _target_handlers(extra_logger_names: Iterable[str]) -> list[logging.Handler]:
    loggers: list[logging.Logger] = [logging.getLogger(), logging.getLogger(PKG_LOGGER)]
    for name, obj in list(logging.Logger.manager.loggerDict.items()):
        if name.startswith(PKG_LOGGER + ".") and isinstance(obj, logging.Logger):
            loggers.append(obj)
    loggers.extend(logging.getLogger(name) for name in extra_logger_names)
    out: list[logging.Handler] = []
    seen: set[int] = set()
    for lg in loggers:
        for h in list(lg.handlers):
            if id(h) not in seen:
                seen.add(id(h))
                out.append(h)
    last = logging.lastResort
    if last is not None and id(last) not in seen:
        out.append(last)
    return out


_REGISTRY_LOCK = threading.Lock()
_ACTIVE: list[LogRedactionInstall] = []
_PROCESS_INSTALL: LogRedactionInstall | None = None


class LogRedactionInstall:
    """One owner's (a `GatewayApp` or a process entry) filter plus the recorded `(target, filter)` pairs."""

    def __init__(self, redactor: SecretRedactor) -> None:
        self.filter = RedactingLogFilter(redactor)
        self._pairs: list[tuple[logging.Handler, RedactingLogFilter]] = []
        self._lock = threading.Lock()

    @property
    def pairs(self) -> list[tuple[logging.Handler, RedactingLogFilter]]:
        with self._lock:
            return list(self._pairs)

    def install(self, extra_logger_names: Iterable[str] = ()) -> int:
        """Attach the filter to every current target handler not yet covered; returns the number newly attached."""
        added = 0
        with self._lock:
            for handler in _target_handlers(extra_logger_names):
                if self.filter in handler.filters:
                    continue
                handler.addFilter(self.filter)
                self._pairs.append((handler, self.filter))
                added += 1
        with _REGISTRY_LOCK:
            if self not in _ACTIVE:
                _ACTIVE.append(self)
        return added

    def uninstall(self) -> None:
        """Remove every recorded pair (idempotent)."""
        with _REGISTRY_LOCK:
            if self in _ACTIVE:
                _ACTIVE.remove(self)
        with self._lock:
            pairs, self._pairs = self._pairs, []
        for target, flt in pairs:
            target.removeFilter(flt)


def refresh_log_redaction(extra_logger_names: Iterable[str] = ()) -> int:
    """Re-install every active installation onto the current handler set (idempotent, D22).

    Entry points call this after a framework configured logging (e.g. uvicorn), so later-added handlers on the
    root, `qmt_gateway.*` and `extra_logger_names` loggers are covered as well.
    """
    names = tuple(extra_logger_names)
    with _REGISTRY_LOCK:
        installs = list(_ACTIVE)
    return sum(inst.install(names) for inst in installs)


def install_process_log_redaction(
    cfg: GatewayConfig,
    *,
    extra_secrets: Iterable[str] = (),
    extra_strategy_secrets: Iterable[str] = (),
) -> LogRedactionInstall:
    """Install the process-level filter of an entry point (kept until process exit, replacing a previous one)."""
    global _PROCESS_INSTALL
    inst = LogRedactionInstall(
        SecretRedactor.from_config(
            cfg,
            extra_secrets=extra_secrets,
            extra_strategy_secrets=extra_strategy_secrets,
        )
    )
    inst.install()
    with _REGISTRY_LOCK:
        previous, _PROCESS_INSTALL = _PROCESS_INSTALL, inst
    if previous is not None:
        previous.uninstall()
    return inst


def register_process_redaction_secrets(secrets: Iterable[str]) -> None:
    """Add dynamic secret strings to every active LogRedactionInstall (including the process-level filter)."""
    items = tuple(s for s in secrets if s)
    if not items:
        return
    with _REGISTRY_LOCK:
        installs = list(_ACTIVE)
    for inst in installs:
        inst.filter.redactor.add_secrets(items)


def set_process_pinned_redaction_secrets(bucket: str, secrets: Iterable[str]) -> None:
    """Update one bucket of pinned active credentials on every active LogRedactionInstall."""
    items = tuple(s for s in secrets if s)
    with _REGISTRY_LOCK:
        installs = list(_ACTIVE)
    for inst in installs:
        inst.filter.redactor.set_pinned_secrets(bucket, items)
