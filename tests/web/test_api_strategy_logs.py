"""Web API tests for strategy log pagination, SSE streaming, redaction, 429 caps & <1s server_stop (§7.1–§7.2, B9)."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import stat
import sys
import time

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.core.strategy_registry import StrategyRevConfig  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.server import serve_web  # noqa: E402

WEB_TOKEN = "b9_logs_web_bearer_token_at_least_32_characters_long"
AGENT_TOKEN = "b9_logs_agent_htsc01_token_at_least_32_characters"


def _make_cfg(tmp_path: Path) -> tuple[object, Path]:
    log_root = tmp_path / "slogs"
    log_root.mkdir(parents=True, exist_ok=True)
    cfg = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "wblogs.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{log_root.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b9-logs"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{(tmp_path / "st").as_posix()}"\n'
    )
    return cfg, log_root


def _seed_strategy(svc: GatewayService, sid: str) -> None:
    svc.strategy_registry.create_strategy(
        sid,
        StrategyRevConfig(
            kind="managed",
            mode="paper",
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_a",),
            can_trade=False,
        ),
        request_id=f"cr-{sid}",
        actor="op",
        publish=True,
    )


async def test_web_logs_endpoints_redaction_bad_cursor_and_permission_denied(tmp_path: Path) -> None:
    cfg, log_root = _make_cfg(tmp_path)
    svc = await GatewayService.start(cfg, run_ticker=False)  # type: ignore[arg-type]
    try:
        _seed_strategy(svc, "s1")
        sdir = log_root / "s1"
        sdir.mkdir()
        (sdir / "app-00000001.jsonl").write_text(
            json.dumps({"ts_us": 1, "level": "INFO", "msg": f"leaked {WEB_TOKEN}"}) + "\n",
            encoding="utf-8",
        )
        app = create_app(svc, token=WEB_TOKEN)
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # Paginated logs redact QGW_WEB_TOKEN & include Cache-Control: no-store
                r = await client.get("/api/v1/strategies/s1/logs?stream=app", headers=hdrs)
                assert r.status_code == 200
                assert r.headers.get("cache-control") == "no-store"
                assert WEB_TOKEN not in r.text
                assert "***" in r.json()["items"][0]["msg"]

                # Invalid cursor -> 422
                r_bad = await client.get("/api/v1/strategies/s1/logs?cursor=not-a-cursor", headers=hdrs)
                assert r_bad.status_code == 422

                # Unknown strategy -> 404
                r_404 = await client.get("/api/v1/strategies/nope/logs", headers=hdrs)
                assert r_404.status_code == 404

                # Permission denied: /status -> 200 with logs_status="permission_denied", /logs -> 403!
                if sys.platform != "win32" and os.geteuid() != 0:
                    st_f = sdir / "status.json"
                    st_f.write_text('{"state":"running","hb_us":1}', encoding="utf-8")
                    os.chmod(st_f, 0)
                    try:
                        r_st = await client.get("/api/v1/strategies/s1/status", headers=hdrs)
                        assert r_st.status_code == 200
                        assert r_st.json()["logs_status"] == "permission_denied"
                    finally:
                        os.chmod(st_f, stat.S_IRUSR | stat.S_IWUSR)

                    os.chmod(sdir, 0)
                    try:
                        r_perm = await client.get("/api/v1/strategies/s1/logs", headers=hdrs)
                        assert r_perm.status_code == 403
                    finally:
                        os.chmod(sdir, 0o700)
    finally:
        await svc.stop(0.2)


async def test_web_sse_server_stop_broadcast_and_under_1s_shutdown(tmp_path: Path) -> None:
    cfg, log_root = _make_cfg(tmp_path)
    svc = await GatewayService.start(cfg, run_ticker=False)  # type: ignore[arg-type]
    try:
        _seed_strategy(svc, "s1")
        sdir = log_root / "s1"
        sdir.mkdir()
        (sdir / "app-00000001.jsonl").write_text(
            json.dumps({"ts_us": 1, "level": "INFO", "msg": "boot"}) + "\n",
            encoding="utf-8",
        )
        web = await serve_web(svc, host="127.0.0.1", port=0, token=WEB_TOKEN)
        base = f"http://127.0.0.1:{web.port}"
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}
        received: list[str] = []
        connected = asyncio.Event()

        async def _consume_sse() -> None:
            async with httpx.AsyncClient(timeout=10.0) as client:
                async with client.stream(
                    "GET", f"{base}/api/v1/strategies/s1/logs/stream?cursor=1:0", headers=hdrs
                ) as resp:
                    assert resp.status_code == 200
                    connected.set()
                    async for line in resp.aiter_lines():
                        if line:
                            received.append(line)

        consumer = asyncio.create_task(_consume_sse())
        await asyncio.wait_for(connected.wait(), timeout=3.0)
        await asyncio.sleep(0.15)

        t0 = time.monotonic()
        await web.stop()
        elapsed = time.monotonic() - t0
        await asyncio.wait_for(consumer, timeout=2.0)

        assert elapsed < 1.0, f"web.stop() took {elapsed:.2f}s (expected < 1s)"
        joined = "\n".join(received)
        assert "event: log" in joined
        assert "event: end" in joined and "server_stop" in joined
    finally:
        await svc.stop(0.2)


async def test_b9_fix1_b905_immediate_disconnect_never_leaks_sse_slots(tmp_path: Path) -> None:
    """B9-05: 8 immediate client disconnects BEFORE first event MUST release all slots so 9th succeeds!"""
    cfg, log_root = _make_cfg(tmp_path)
    svc = await GatewayService.start(cfg, run_ticker=False)  # type: ignore[arg-type]
    try:
        for i in range(1, 6):
            _seed_strategy(svc, f"s{i}")
            (log_root / f"s{i}").mkdir(exist_ok=True)
        app = create_app(svc, token=WEB_TOKEN)

        # Simulate 8 immediate ASGI disconnects right when the StreamingResponse is invoked (before generator runs!)
        for sid in ("s1", "s1", "s2", "s2", "s3", "s3", "s4", "s4"):
            events = svc.open_strategy_log_stream(sid, poll_interval_s=1.0)
            from qmt_gateway.web.sse import sse_response

            resp = sse_response(events)

            async def _recv() -> dict[str, object]:
                return {"type": "http.disconnect"}

            async def _send(_msg: dict[str, object]) -> None:
                return None

            await resp({"type": "http"}, _recv, _send)  # type: ignore[arg-type]

        # Zero leaked slots -> 9th stream on s5 MUST succeed (not 429)!
        assert svc._app.strategy_logs._sse_global == 0
        assert svc._app.strategy_logs._sse_per_sid == {}
        ninth = svc.open_strategy_log_stream("s5", poll_interval_s=0.1)
        await ninth.aclose()  # type: ignore[attr-defined]
        assert svc._app.strategy_logs._sse_global == 0
        _ = app
    finally:
        await svc.stop(0.2)
