"""Minimal stdlib asyncio HTTPS/1.1 client, for JSON and plain text, for outbound data-source polling.

One verified TLS connection per request, no redirects (credentials in headers must never follow one), and a bounded
response size. Errors carry only the failure category, HTTP status and path: never headers, query or response bodies.
"""

from __future__ import annotations

import asyncio
import json
import ssl
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlencode, urlsplit

MAX_RESPONSE_BYTES = 4 * 1024 * 1024
_MAX_LINE_BYTES = 16 * 1024
_MAX_HEADERS = 100


class HttpJsonError(Exception):
    """``status`` is ``None`` for connection, TLS, timeout and malformed-response failures."""

    def __init__(self, msg: str, *, status: int | None = None, retry_after_s: float | None = None) -> None:
        super().__init__(msg)
        self.status = status
        self.retry_after_s = retry_after_s


def _retry_after(raw: str | None) -> float | None:
    return float(raw) if raw is not None and raw.isascii() and raw.isdigit() and len(raw) <= 6 else None


class HttpsJsonClient:
    def __init__(
        self,
        base_url: str,
        *,
        headers: Mapping[str, str],
        timeout_s: float,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        parts = urlsplit(base_url)
        if parts.scheme != "https" or not parts.hostname:
            raise ValueError("base_url must be an https:// origin")
        self._host = parts.hostname
        self._port = parts.port or 443
        self._netloc = parts.netloc
        self._timeout_s = timeout_s
        # Built up front: loading the CA store would otherwise count towards the first request's latency.
        self._ssl_context = ssl_context if ssl_context is not None else ssl.create_default_context()
        for k, v in headers.items():
            if not (k + v).isascii() or not (k + v).isprintable():
                raise ValueError("invalid header")
        self._headers = dict(headers)

    async def request(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, str] | None = None,
        body: Any = None,
    ) -> Any:
        raw = await self._request(method, path, query, body, accept="application/json")
        try:
            return json.loads(raw)
        except (ValueError, RecursionError):
            raise HttpJsonError(f"{method} {path}: response is not valid JSON") from None

    async def request_text(self, method: str, path: str, *, query: Mapping[str, str] | None = None) -> str:
        """The UTF-8 response as is, apart from a byte order mark."""
        raw = await self._request(method, path, query, None, accept="*/*")
        try:
            return raw.decode("utf-8-sig")
        except UnicodeDecodeError:
            raise HttpJsonError(f"{method} {path}: response is not valid UTF-8") from None

    async def _request(
        self, method: str, path: str, query: Mapping[str, str] | None, body: Any, *, accept: str
    ) -> bytes:
        try:
            async with asyncio.timeout(self._timeout_s):
                status, headers, raw = await self._exchange(method, path, query, body, accept)
        except TimeoutError:
            raise HttpJsonError(f"{method} {path}: timeout") from None
        except (OSError, EOFError, ValueError, asyncio.LimitOverrunError) as exc:
            raise HttpJsonError(f"{method} {path}: {type(exc).__name__}") from None
        if status != 200:
            raise HttpJsonError(
                f"{method} {path}: HTTP {status}",
                status=status,
                retry_after_s=_retry_after(headers.get("retry-after")),
            )
        return raw

    async def _exchange(
        self, method: str, path: str, query: Mapping[str, str] | None, body: Any, accept: str
    ) -> tuple[int, dict[str, str], bytes]:
        target = path + ("?" + urlencode(query) if query else "")
        payload = b"" if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
        lines = [
            f"{method} {target} HTTP/1.1",
            f"Host: {self._netloc}",
            f"Accept: {accept}",
            "Accept-Encoding: identity",
            "Connection: close",
            *(f"{k}: {v}" for k, v in self._headers.items()),
        ]
        if body is not None:
            lines += ["Content-Type: application/json", f"Content-Length: {len(payload)}"]
        reader, writer = await asyncio.open_connection(
            self._host, self._port, ssl=self._ssl_context, limit=_MAX_LINE_BYTES
        )
        try:
            writer.write("\r\n".join(lines).encode("ascii") + b"\r\n\r\n" + payload)
            await writer.drain()
            status = 100
            headers: dict[str, str] = {}
            while 100 <= status < 200:
                status, headers = await self._read_head(reader)
            # Error bodies are irrelevant (and could echo request data), so they are never read.
            return status, headers, await self._read_body(reader, headers) if status == 200 else b""
        finally:
            writer.transport.abort()

    @staticmethod
    async def _read_head(reader: asyncio.StreamReader) -> tuple[int, dict[str, str]]:
        fields = (await reader.readuntil(b"\r\n")).decode("latin-1").split(" ", 2)
        if len(fields) < 2 or not fields[0].startswith("HTTP/1.") or len(fields[1].strip()) != 3:
            raise ValueError("malformed status line")
        status = int(fields[1])
        headers: dict[str, str] = {}
        for _ in range(_MAX_HEADERS):
            line = (await reader.readuntil(b"\r\n")).decode("latin-1").strip()
            if not line:
                return status, headers
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
        raise ValueError("too many headers")

    @staticmethod
    async def _read_body(reader: asyncio.StreamReader, headers: Mapping[str, str]) -> bytes:
        if headers.get("transfer-encoding", "").lower() == "chunked":
            out = bytearray()
            while size := int((await reader.readuntil(b"\r\n")).split(b";", 1)[0], 16):
                if size < 0 or len(out) + size > MAX_RESPONSE_BYTES:
                    raise ValueError("response too large")
                out += await reader.readexactly(size)
                await reader.readexactly(2)
            return bytes(out)
        if "content-length" in headers:
            length = int(headers["content-length"])
            if not 0 <= length <= MAX_RESPONSE_BYTES:
                raise ValueError("response too large")
            return await reader.readexactly(length)
        out = bytearray()
        while chunk := await reader.read(65536):
            out += chunk
            if len(out) > MAX_RESPONSE_BYTES:
                raise ValueError("response too large")
        return bytes(out)
