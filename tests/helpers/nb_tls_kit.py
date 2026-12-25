"""Shared TLS/WS/security test helpers for northbound component suites."""

from __future__ import annotations

import base64
from collections.abc import Sequence
import os
from pathlib import Path
from typing import Any

from qmt_gateway.transport.ws import NB_WS_SUBPROTOCOL
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import NbHarness
from tests.helpers.pki import PkiMaterial


def auth_fails(h: NbHarness, reason: str | None = None) -> float:
    prefix = "nb_auth_fail_total{reason="
    return sum(
        v for k, v in h.metrics().items() if k.startswith(prefix) and (reason is None or k == f"{prefix}{reason}}}")
    )


def harness_alerts(h: NbHarness, code: str) -> list[Any]:
    return [a for a in h.svc.health().recent_alerts if a.code == code]


def cert_fp(pki: PkiMaterial, cert: Path) -> bytes:
    return bytes.fromhex(pki.fingerprint(cert))


async def assert_refused(cli: NbTestClient) -> None:
    """The connection never reaches the hub (refused at accept or during TLS): no ``challenge`` ever arrives."""
    try:
        await cli.connect(timeout=3.0, wait_challenge=False)
    except OSError:
        return
    await cli.wait_closed()
    assert cli.received("challenge") == []


def ws_upgrade_request(
    port: int | None = None,
    headers: Sequence[tuple[str, str]] = (),
    *,
    path: str = "/qgw",
    key: str | None = None,
) -> bytes:
    ws_key = key if key is not None else base64.b64encode(os.urandom(16)).decode("ascii")
    host = f"127.0.0.1:{port}" if port is not None else "127.0.0.1"
    lines = [
        f"GET {path} HTTP/1.1",
        f"Host: {host}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Key: {ws_key}",
        "Sec-WebSocket-Version: 13",
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}",
        *(f"{n}: {v}" for n, v in headers),
    ]
    return ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
