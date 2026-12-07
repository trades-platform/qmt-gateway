"""Component tests for P0-1 uncancellable order probe & HTTP error status mapping (T-P2B-13)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QMT_PERMISSION,
)
from qmt_gateway.service import GatewayService

TOK = "p2b13_agent_secret_token_at_least_32_characters_01"


def _make_gw_cfg(tmp_path: Path) -> Any:
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{(tmp_path / 'gw.db').as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  codec_preference: [json]
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01]
"""
    )


def test_p2b_13_http_error_status_mapping() -> None:
    pytest.importorskip("fastapi")
    from qmt_gateway.web.errors import HTTP_STATUS

    assert HTTP_STATUS[E_QMT_PERMISSION] == 403
    assert HTTP_STATUS[E_QMT_DATA_NOT_READY] == 503
    assert HTTP_STATUS[E_QMT_API_UNAVAILABLE] == 501


async def test_p2b_review_probe_attempts_survives_first_attempt_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Opus P2-6: _probe_order_at_broker_attempts catches attempt-1 exception and executes attempt-2."""
    import qmt_gateway.core.reconciler as recon_mod

    monkeypatch.setattr(recon_mod, "UNCANCELLABLE_PROBE_RETRY_S", 0.01)
    svc = await GatewayService.start(_make_gw_cfg(tmp_path), auth_fail_delay_range=(0.0, 0.01))
    try:
        attempts: list[int] = []

        async def _flaky_probe(uid: int) -> bool:
            attempts.append(uid)
            if len(attempts) == 1:
                raise RuntimeError("transient sqlite lock")
            return True

        monkeypatch.setattr(svc._app.reconciler, "_probe_order_at_broker", _flaky_probe)
        await svc._app.reconciler._probe_order_at_broker_attempts(42)
        assert attempts == [42, 42]
    finally:
        await svc.stop()
