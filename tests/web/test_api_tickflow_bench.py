"""Workbench TickFlow latency test: real adapter over a scripted HTTP client; saved settings only."""

from __future__ import annotations

import time
from typing import Any

from qmt_gateway.core.tickflow import TickflowSource
from qmt_gateway.transport.http_json import HttpJsonError
from tests.web.conftest import WorkbenchEnv, web_headers

URL = "/api/v1/workbench/tickflow-bench"
SETTINGS_URL = "/api/v1/system-settings/quote_fallback.tickflow"
KEY = "tfk1_0123456789/abcdef+GHIJ"
A, B = "600519.SH", "000001.SZ"


class _Http:
    """Replaces only the HTTPS client; ``fail`` maps a path to the HTTP status (``None`` = connection error)."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.fail: dict[str, int | None] = {}

    async def request(self, method: str, path: str, *, query: Any = None, body: Any = None) -> Any:
        self.calls.append(path)
        if path in self.fail:
            raise HttpJsonError(f"{method} {path}", status=self.fail[path])
        ts = int(time.time() * 1000)
        if path == "/v1/quotes":
            row = {"last_price": 10.0, "volume": 5_000, "amount": 5_000_000.0, "timestamp": ts}
            return {"data": [{"symbol": s, **row} for s in body["symbols"]]}
        book = {"timestamp": ts, "bid_prices": [9.9], "bid_volumes": [1], "ask_prices": [10.0], "ask_volumes": [1]}
        return {"data": {s: book for s in query["symbols"].split(",")}}


async def _setup(env: WorkbenchEnv) -> _Http:
    http = _Http()
    env.svc._app.quote_fallback._source_factory = lambda cfg, key: TickflowSource(http, batch_size=cfg.batch_size)  # type: ignore[arg-type]
    cfg = (await env.client.get(SETTINGS_URL, headers=web_headers())).json()["config"]
    body = {"expected_version": 0, "config": cfg, "api_key": KEY}
    assert (await env.client.put(SETTINGS_URL, headers=web_headers(), json=body)).status_code == 200
    return http


async def _run(env: WorkbenchEnv, **body: Any) -> Any:
    env.svc._app.quote_fallback._next_test_mono = 0.0
    r = await env.client.post(URL, headers=web_headers(), json={"interval_ms": 200, **body})
    assert r.headers["cache-control"] == "no-store" and KEY not in r.text
    return r


async def test_latency_statistics_with_volume_comparison(wb_env: WorkbenchEnv) -> None:
    http = await _setup(wb_env)
    quotes = wb_env.svc._app.quotes

    async def pull(_agent: str, symbols: list[str]) -> list[list[Any]]:
        return [[A, 1, 10.0, 0, 0, 0, 0, 500_000, 5_000_000.0, [], [], [], [], 0]]

    quotes.peek_source_agent = lambda: "htsc-01"  # type: ignore[method-assign]
    quotes.pull_ticks = pull  # type: ignore[method-assign, assignment]

    r = await _run(wb_env, symbols=[A, B, A.lower()], rounds=3)
    assert r.status_code == 200
    body = r.json()
    assert body["symbols"] == [A, B] and body["stop_reason"] is None and body["errors"] == []
    for part in ("quotes", "depth"):
        assert (body[part]["ok_count"], body[part]["error_count"], body[part]["stats"]["n"]) == (3, 0, 3)
    assert http.calls.count("/v1/quotes") == http.calls.count("/v1/depth/batch") == 3
    first, second = body["samples"]
    assert (first["raw_volume"], first["qmt_volume"], first["bid_px_e4"][0]) == (5_000, 500_000, 99_000)
    assert second["symbol"] == B and second["qmt_volume"] is None
    assert quotes.lvc == {}  # comparison only

    limited = await wb_env.client.post(URL, headers=web_headers(), json={})
    assert limited.status_code == 429 and len(http.calls) == 6


async def test_run_stops_early_instead_of_wasting_requests(wb_env: WorkbenchEnv) -> None:
    http = await _setup(wb_env)
    for fail, stop, quote_calls, depth_calls in (
        ({"/v1/depth/batch": 403}, None, 4, 1),  # no depth permission: quotes go on without it
        ({"/v1/quotes": 401, "/v1/depth/batch": 401}, "auth", 1, 1),
        ({"/v1/depth/batch": 429}, "rate_limited", 1, 1),
        ({"/v1/quotes": None}, "consecutive_failures", 3, 3),
    ):
        http.calls.clear()
        http.fail = fail  # type: ignore[assignment]
        body = (await _run(wb_env, rounds=4)).json()
        assert body["stop_reason"] == stop, fail
        assert (http.calls.count("/v1/quotes"), http.calls.count("/v1/depth/batch")) == (quote_calls, depth_calls), fail
        assert body["quotes"]["ok_count"] + body["quotes"]["error_count"] == quote_calls, fail
    assert body["quotes"]["stats"] is None and body["errors"][0] == {"i": 1, "api": "quotes", "kind": "transient"}


async def test_missing_configuration_and_bad_parameters_send_nothing(wb_env: WorkbenchEnv) -> None:
    missing = await _run(wb_env)
    assert missing.status_code == 422 and missing.json()["error"]["data"]["reason"] == "api_key_required"
    http = await _setup(wb_env)
    for bad in ({"rounds": 21}, {"interval_ms": 0}, {"symbols": []}, {"symbols": ["AAPL"]}):
        assert (await _run(wb_env, **bad)).status_code == 422, bad
    wb_env.svc._app.db.conn.execute("UPDATE system_settings SET value_json = '{\"batch_size\":0}'")
    assert (await _run(wb_env)).json()["error"]["data"]["reason"] == "invalid_settings"
    assert http.calls == []
