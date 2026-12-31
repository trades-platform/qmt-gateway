"""Shared Web mutation guards: write headers, idempotency LRU, sliding rate limit, per-sid action locks (§7.2, B9)."""

from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Iterator
from contextlib import contextmanager
import hashlib
import json
import time
from typing import Any
from urllib.parse import urlsplit

from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import E_BUSY, E_CONFLICT, E_FORBIDDEN, E_INVALID_PARAM
from qmt_gateway.errors import GatewayError
from qmt_gateway.web.errors import error_response

NO_STORE: dict[str, str] = {"Cache-Control": "no-store"}
_NO_STORE = NO_STORE  # backward-compatible alias


def check_write_headers(request: Request) -> Response | None:
    """Defense-in-depth checks for mutating endpoints: same-origin Origin (when present) and JSON Content-Type."""
    origin = request.headers.get("origin")
    if origin is not None:
        host = (request.headers.get("host") or "").strip().lower()
        origin_netloc = urlsplit(origin.strip()).netloc.lower()
        if not host or not origin_netloc or origin_netloc != host:
            raise GatewayError(E_FORBIDDEN, "cross-origin write request rejected")
    ctype = (request.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
    if ctype != "application/json":
        return error_response(
            E_INVALID_PARAM,
            "Content-Type must be application/json",
            status_code=415,
            headers=NO_STORE,
        )
    return None


_check_write_headers = check_write_headers


def client_meta(request: Request) -> tuple[str | None, str | None]:
    ip = request.client.host if request.client is not None else None
    ua = request.headers.get("user-agent")
    return ip, ua


_client_meta = client_meta


def int_param(request: Request, name: str, default: int, *, lo: int, hi: int) -> int:
    raw = request.query_params.get(name)
    if raw is None:
        return default
    try:
        val = int(raw)
    except ValueError:
        val = lo - 1
    if not lo <= val <= hi:
        raise GatewayError(E_INVALID_PARAM, f"{name} must be an integer from {lo} to {hi}", data={"field": name})
    return val


def params_digest(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class IdempotencyCache:
    """Bounded 10-minute LRU idempotency cache keyed by ``(scope, action, request_id)`` (§7.2)."""

    def __init__(self, *, ttl_s: float = 600.0, max_entries: int = 2048) -> None:
        self._ttl_s = ttl_s
        self._max_entries = max_entries
        self._entries: OrderedDict[tuple[str, str, str], tuple[float, str, int, Any]] = OrderedDict()

    def _evict(self, now: float) -> None:
        cutoff = now - self._ttl_s
        while self._entries:
            k, (ts, _dig, _st, _body) = next(iter(self._entries.items()))
            if ts < cutoff or len(self._entries) > self._max_entries:
                self._entries.pop(k, None)
            else:
                break

    def lookup(
        self,
        scope: str,
        action: str,
        request_id: str | None,
        *,
        digest: str,
    ) -> tuple[int, Any] | None:
        if not request_id:
            return None
        now = time.monotonic()
        self._evict(now)
        key = (scope, action, request_id)
        hit = self._entries.get(key)
        if hit is None:
            return None
        ts, stored_digest, status_code, body = hit
        if now - ts > self._ttl_s:
            self._entries.pop(key, None)
            return None
        if stored_digest != digest:
            raise GatewayError(
                E_CONFLICT,
                f"request_id {request_id!r} already used with different parameters",
                data={"reason": "request_id_reused", "request_id": request_id},
            )
        self._entries.move_to_end(key)
        return status_code, body

    def store(
        self,
        scope: str,
        action: str,
        request_id: str | None,
        *,
        digest: str,
        status_code: int,
        body: Any,
    ) -> None:
        if not request_id:
            return
        now = time.monotonic()
        key = (scope, action, request_id)
        self._entries[key] = (now, digest, status_code, body)
        self._entries.move_to_end(key)
        self._evict(now)


class StrategyRateLimiter:
    """Sliding 60s window rate limiter: 6/min per-sid and 30/min global -> ``429 E_BUSY`` (§7.2)."""

    def __init__(
        self,
        *,
        per_sid_per_min: int = 6,
        global_per_min: int = 30,
        window_s: float = 60.0,
        kind: str = "strategy",
        id_field: str = "sid",
    ) -> None:
        """``kind`` and ``id_field`` name the limited objects in the error."""
        self._kind = kind
        self._id_field = id_field
        self._per_sid = per_sid_per_min
        self._global = global_per_min
        self._window_s = window_s
        self._global_ts: deque[float] = deque()
        self._sid_ts: dict[str, deque[float]] = {}

    def _prune(self, q: deque[float], cutoff: float) -> None:
        while q and q[0] < cutoff:
            q.popleft()

    def check_and_record(self, sid: str | None = None) -> None:
        now = time.monotonic()
        cutoff = now - self._window_s
        self._prune(self._global_ts, cutoff)
        if len(self._global_ts) >= self._global:
            retry_s = max(1, int(self._window_s - (now - self._global_ts[0])))
            raise GatewayError(
                E_BUSY,
                f"global {self._kind} control rate limit exceeded",
                data={"reason": "rate_limited", "scope": "global", "retry_after_s": retry_s},
            )
        if sid is not None:
            sq = self._sid_ts.setdefault(sid, deque())
            self._prune(sq, cutoff)
            if len(sq) >= self._per_sid:
                retry_s = max(1, int(self._window_s - (now - sq[0])))
                raise GatewayError(
                    E_BUSY,
                    f"rate limit exceeded for {self._kind} {sid}",
                    data={
                        "reason": "rate_limited",
                        "scope": self._kind,
                        self._id_field: sid,
                        "retry_after_s": retry_s,
                    },
                )
            sq.append(now)
        self._global_ts.append(now)


class StrategyActionLocks:
    """Per-sid non-blocking action lock (``409 E_CONFLICT{action_in_progress}``; ``stop`` may preempt ``restart``)."""

    def __init__(self) -> None:
        self._active: dict[str, str] = {}

    @contextmanager
    def acquire(self, sid: str, action: str) -> Iterator[None]:
        cur = self._active.get(sid)
        if cur is not None:
            # §7.2: stop may interrupt an in-flight restart
            if not (action == "stop" and cur in ("restart", "restart_wait")):
                raise GatewayError(
                    E_CONFLICT,
                    f"strategy {sid} already has an action in progress ({cur})",
                    data={"reason": "action_in_progress", "action": cur},
                )
        prev = self._active.get(sid)
        self._active[sid] = action
        try:
            yield
        finally:
            if prev is None:
                self._active.pop(sid, None)
            else:
                self._active[sid] = prev


__all__ = [
    "NO_STORE",
    "IdempotencyCache",
    "StrategyActionLocks",
    "StrategyRateLimiter",
    "_NO_STORE",
    "_check_write_headers",
    "_client_meta",
    "check_write_headers",
    "client_meta",
    "int_param",
    "params_digest",
]
