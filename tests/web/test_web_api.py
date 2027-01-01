"""ASGI tests for Agent-independent Phase 2A Web Workbench behaviour (T-WEB-01/09, P2-2/8/9, §6 & §9)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import socket
from types import SimpleNamespace
from typing import Any

import pytest

pytestmark = [pytest.mark.web]
pytest.importorskip("fastapi")

import httpx  # noqa: E402

from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.telemetry import current_origin  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.server import serve_web  # noqa: E402
from tests.web.conftest import (  # noqa: E402
    WEB_TOKEN,
    WorkbenchEnv,
    make_web_gw_cfg,
    wait_until,
)
from tests.unit.test_state_machine import _order  # noqa: E402
from qmt_gateway.constants import E_QMT_REJECTED  # noqa: E402
from qmt_gateway.domain.enums import (  # noqa: E402
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import OrderSnapshot  # noqa: E402
from qmt_gateway.web.order_loop import (  # noqa: E402
    STAGE_ORDER,
    OrderLoopManager,
    _LoopRun,
    _pick_order_row,
    _StageState,
)


# ---- T-WEB-01: Envelope, Auth, and Routing Safety ----


async def test_web_01_auth_error_envelope_and_method_handling(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client

    # Unauthenticated /api/* (both valid and unknown paths) -> 401 E_UNAUTHENTICATED
    for path in ("/api/v1/health", "/api/v1/x"):
        r = await c.get(path)
        assert r.status_code == 401
        body = r.json()
        assert set(body.keys()) == {"error"}
        assert set(body["error"].keys()) == {"code", "msg", "data"}
        assert body["error"]["code"] == "E_UNAUTHENTICATED"

    # Wrong bearer token -> 401 E_AUTH_FAILED
    r_bad_tok = await c.get("/api/v1/health", headers={"Authorization": "Bearer wrong_token"})
    assert r_bad_tok.status_code == 401
    assert r_bad_tok.json()["error"]["code"] == "E_AUTH_FAILED"

    # Authenticated unknown /api/* (GET & POST) -> 404 E_NOT_FOUND JSON envelope (NOT index.html, NOT 405!)
    for method in ("GET", "POST"):
        r_404 = await c.request(method, "/api/v1/x", headers=wb_env.auth_headers)
        assert r_404.status_code == 404
        assert r_404.headers["content-type"].startswith("application/json")
        assert r_404.json()["error"]["code"] == "E_NOT_FOUND"

    # Wrong HTTP method on known /api route -> 405 E_METHOD_NOT_FOUND
    r_405 = await c.delete("/api/v1/health", headers=wb_env.auth_headers)
    assert r_405.status_code == 405
    assert r_405.json()["error"]["code"] == "E_METHOD_NOT_FOUND"

    # Malformed request body -> 422 E_INVALID_PARAM
    r_bad_body = await c.post(
        "/api/v1/workbench/probe",
        headers=wb_env.auth_headers,
        content=b"{not-valid-json",
    )
    assert r_bad_body.status_code == 422
    assert r_bad_body.json()["error"]["code"] == "E_INVALID_PARAM"


# ---- T-WEB-09: Static Hosting, SPA Fallback, Path Traversal Guard, and Unbuilt Hint ----


async def test_api_requests_carry_their_metrics_origin(wb_env: WorkbenchEnv) -> None:
    app = create_app(wb_env.svc, token=WEB_TOKEN)
    paths = ("/api/v1/workbench/origin", "/api/v1/origin")
    for path in paths:
        app.add_api_route(path, lambda: current_origin(), methods=["GET"])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        got = [(await c.get(p, headers=wb_env.auth_headers)).json() for p in paths]
    assert got == ["diag", "web"]
    assert current_origin() == "internal"


async def test_metrics_endpoint_separates_real_calls_from_probes(wb_env: WorkbenchEnv) -> None:
    c, hdr, reg = wb_env.client, wb_env.auth_headers, wb_env.svc.telemetry.registry
    assert (await c.get("/api/v1/metrics")).status_code == 401
    for query in ("window=2m", "origin=strategy", "only=counters"):
        r = await c.get(f"/api/v1/metrics?{query}", headers=hdr)
        assert (r.status_code, r.json()["error"]["code"]) == (422, "E_INVALID_PARAM"), query

    calls = reg.counter("t_calls", ("origin",), {})
    lat = reg.histogram("t_lat", ("origin",), {})
    shared = reg.counter("t_shared", (), {})
    shared.inc()
    for origin, n in (("strategy", 3), ("web", 2), ("diag", 20)):
        calls.inc(origin, n=n)
        for _ in range(n):
            lat.observe(900, origin)
    reg.add_collector(lambda w: [w.set("t_gauge", 7), w.set("t_open", 1, origin="diag")] and None)
    wb_env.svc.telemetry._next_snapshot_us = 0
    wb_env.svc.telemetry.tick()

    def of(items: list[dict[str, Any]], name: str) -> dict[str | None, Any]:
        return {x["labels"].get("origin"): x for x in items if x["name"] == name}

    real = {"strategy", "web"}
    for query, origins in (("", real), ("origin=diag", {"diag"}), ("origin=all", real | {"diag"})):
        r = await c.get(f"/api/v1/metrics?{query}", headers=hdr)
        assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
        body = r.json()
        assert set(of(body["counters"], "t_calls")) == set(of(body["histograms"], "t_lat")) == origins, query
        assert of(body["counters"], "t_shared")[None]["delta"] == 1, "shared series ignore the filter"
        assert of(body["gauges"], "t_gauge")[None]["value"] == 7
        assert bool(of(body["gauges"], "t_open")) is ("diag" in origins)
        assert {"t_shared", "t_gauge"} <= set(body["shared_names"]) and "t_calls" not in body["shared_names"]
    body = (await c.get("/api/v1/metrics?window=1m&origin=all", headers=hdr)).json()
    few, many = of(body["histograms"], "t_lat")["web"], of(body["histograms"], "t_lat")["diag"]
    assert (few["p50"], many["p50"], many["p95"], many["p99"]) == (None, 1000, 1000, None)
    assert len(many["buckets"]) == 18 and sum(many["buckets"]) == many["n"] == 20
    assert (body["window_ms"], body["covered_ms"] + body["uncovered_ms"]) == (60_000, 60_000)
    assert body["partial_reasons"] == ["warming_up"]

    only = (await c.get("/api/v1/metrics?only=attention", headers=hdr)).json()
    assert set(only) == {"schema", "server_us", "started_us", "boot_id", "attention", "store"}


async def test_metrics_history_endpoint(wb_env: WorkbenchEnv) -> None:
    c, hdr, hub = wb_env.client, wb_env.auth_headers, wb_env.svc.telemetry
    url = "/api/v1/metrics/history"
    assert (await c.get(f"{url}?name=alert_total&from=0&to=60")).status_code == 401
    await wait_until(lambda: wb_env.svc.metrics_view().store.reason is None)
    hub.registry.counter("t_hist", ("agent", "origin"), {"agent": {"a", "b"}}).inc("a", "strategy", n=3)
    hub.registry.counter("t_hist", ("agent", "origin"), {"agent": {"a", "b"}}).inc("b", "diag", n=4)
    await asyncio.sleep(0.01)
    hub._close_batch(wb_env.svc.now_us(), 0)
    await wait_until(lambda: wb_env.svc.metrics_view().store.last_ok_us is not None)

    now = wb_env.svc.now_us() // 1_000_000
    rng = f"from={now - 600}&to={now + 60}"
    r = await c.get(f"{url}?name=t_hist&{rng}&step=1m", headers=hdr)
    body = r.json()
    assert r.status_code == 200 and body["available"] is True and body["kind"] == "counter"
    assert (body["from"], body["to"]) == (body["t"][0], body["t"][-1] + 60)
    assert len(body["t"]) == len(body["quality"]) == len(body["covered_ms"]) == len(body["series"][0]["delta"])
    assert [(s["labels"], s["total"]) for s in body["series"]] == [({"agent": "a", "origin": "strategy"}, {"delta": 3})]
    merged = (await c.get(f"{url}?name=t_hist&{rng}&origin=all&group_by=", headers=hdr)).json()
    assert [(s["labels"], s["total"]) for s in merged["series"]] == [({}, {"delta": 7})]
    only_b = (await c.get(f"{url}?name=t_hist&{rng}&origin=all&l.agent=b", headers=hdr)).json()
    assert [s["total"]["delta"] for s in only_b["series"]] == [4]

    for query, status, code in (
        (f"name=t_hist&from={now}&to={now}", 422, "E_INVALID_PARAM"),
        (f"name=t_hist&from=x&to={now}", 422, "E_INVALID_PARAM"),
        (f"name=t_hist&{rng}&step=2m", 422, "E_INVALID_PARAM"),
        (f"name=t_hist&{rng}&l.nope=1", 422, "E_INVALID_PARAM"),
        (f"name=t_hist&from={now - 91 * 86400}&to={now}", 422, "E_INVALID_PARAM"),
        (f"name=t_hist&from={now - 86400 * 3}&to={now}&step=1m", 413, "E_PAYLOAD_TOO_LARGE"),
        (f"name=nothing&{rng}", 404, "E_NOT_FOUND"),
        (f"name=t_hist&{rng}&epoch=0123456789abcdef", 404, "E_NOT_FOUND"),
    ):
        r = await c.get(f"{url}?{query}", headers=hdr)
        assert (r.status_code, r.json()["error"]["code"]) == (status, code), query


async def test_web_09_static_spa_fallback_traversal_and_unbuilt_hint(
    wb_env: WorkbenchEnv, tmp_path: Path
) -> None:
    c = wb_env.client

    # SPA fallback for client route
    r_spa = await c.get("/workbench")
    assert r_spa.status_code == 200
    assert "WORKBENCH_SPA" in r_spa.text
    assert r_spa.headers.get("cache-control") == "no-cache"

    # Existing static asset gets immutable cache header
    r_asset = await c.get("/assets/app.js")
    assert r_asset.status_code == 200
    assert "immutable" in r_asset.headers.get("cache-control", "")

    # Missing asset -> JSON 404 E_NOT_FOUND (NOT index.html)
    r_miss = await c.get("/assets/missing.js")
    assert r_miss.status_code == 404
    assert r_miss.headers["content-type"].startswith("application/json")
    assert r_miss.json()["error"]["code"] == "E_NOT_FOUND"

    # Path traversal attempts must NEVER leak repo files
    for bad_path in ("/%2e%2e/%2e%2e/pyproject.toml", "/..%2f..%2fpyproject.toml"):
        r_trav = await c.get(bad_path)
        assert "msgspec" not in r_trav.text
        assert "[project]" not in r_trav.text

    # Unbuilt frontend -> GET / returns text/plain build hint
    empty_dist = tmp_path / "unbuilt_dist"
    empty_dist.mkdir()
    app_unbuilt = create_app(wb_env.svc, token=WEB_TOKEN, static_dir=empty_dist)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_unbuilt), base_url="http://test") as c2:
        r_root = await c2.get("/")
        assert r_root.status_code == 200
        assert r_root.headers["content-type"].startswith("text/plain")
        assert "frontend not built: npm --prefix web ci && npm --prefix web run build" in r_root.text


async def test_web_09_static_svg_icons_served_without_auth(wb_env: WorkbenchEnv, tmp_path: Path) -> None:
    """GET /favicon.svg and /icon.svg serve SVG files from static_dir with 200 and without Bearer auth."""
    public_dir = Path(__file__).resolve().parents[2] / "web" / "public"
    icon_dist = tmp_path / "icon_dist"
    icon_dist.mkdir()
    (icon_dist / "index.html").write_text("<!doctype html><html><body>WORKBENCH_SPA</body></html>", encoding="utf-8")
    for name in ("favicon.svg", "icon.svg"):
        (icon_dist / name).write_bytes((public_dir / name).read_bytes())

    app = create_app(wb_env.svc, token=WEB_TOKEN, static_dir=icon_dist)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        for path in ("/favicon.svg", "/icon.svg"):
            r = await c.get(path)
            assert r.status_code == 200
            assert r.headers["content-type"].startswith("image/svg+xml")
            assert "<svg" in r.text and "</svg>" in r.text
            assert "WORKBENCH_SPA" not in r.text


# ---- Opus Phase 2A Review Regressions (P2-2, P2-8, P2-9) ----


async def test_serve_web_bind_failure_raises_runtime_error_and_stops_service(
    wb_env: WorkbenchEnv, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2-2: Port bind failure must raise RuntimeError (not SystemExit) and __main__._run must still stop svc."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    occupied_port = int(sock.getsockname()[1])
    try:
        with pytest.raises(RuntimeError, match="failed to start"):
            await serve_web(
                wb_env.svc,
                host="127.0.0.1",
                port=occupied_port,
                token=WEB_TOKEN,
                static_dir=wb_env.static_dir,
            )

        # Verify web/__main__._run calls svc.stop() when serve_web fails
        from qmt_gateway.web import __main__ as web_main

        stop_called = False
        orig_stop = GatewayService.stop

        async def _spy_stop(self: GatewayService, *args: Any, **kwargs: Any) -> Any:
            nonlocal stop_called
            stop_called = True
            return await orig_stop(self, *args, **kwargs)

        monkeypatch.setattr(GatewayService, "stop", _spy_stop)
        cfg = make_web_gw_cfg(tmp_path / "p2_2.db")
        with pytest.raises(RuntimeError, match="failed to start"):
            await web_main._run(cfg, host="127.0.0.1", port=occupied_port, token=WEB_TOKEN, static_dir=None)
        assert stop_called is True
    finally:
        sock.close()


# ---- Stage-2 (#9): bench target & K-line / date-range probe parameter validation ----


async def test_s2_probe_and_bench_param_validation(wb_env: WorkbenchEnv) -> None:
    """T-P2B-24, Carbon P2-5.5b: K-line/date-range probe and bench params fail with 422 before any Agent RPC."""
    c = wb_env.client
    hdrs = wb_env.auth_headers

    probes = (await c.get("/api/v1/workbench/probes", headers=hdrs)).json()["probes"]
    kdef = next(p for p in probes if p["id"] == "get_market_data")
    assert kdef["params_hint"] == {"period": "1d", "count": 120, "start_time": "", "end_time": ""}

    async def _probe(probe_id: str, **body: Any) -> httpx.Response:
        return await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={"probe": probe_id, "agent_id": "htsc-01", **body},
        )

    bad_kline: list[dict[str, Any]] = [
        {"start_time": "2026-12-01"},
        {"start_time": "202612011"},
        {"start_time": "20261301"},
        {"start_time": "20261201246000"},
        {"start_time": 20261201},
        {"start_time": "20261202", "end_time": "20261201"},
        {"start_time": "20000101", "end_time": "20261201"},
        {"start_time": "\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff12"},  # full-width digits
        {"start_time": "20261202\n"},
        {"count": -1},
        {"count": 0},
        {"count": 501},
        {"count": True},
    ]
    for bad in bad_kline:
        rb = await _probe("get_market_data", symbol="510300.SH", params={"period": "1d", **bad})
        assert rb.status_code == 422, f"{bad}: {rb.status_code} {rb.text}"
        assert rb.json()["error"]["code"] == "E_INVALID_PARAM"

    # >3660-day range is rejected on divid_factors, trading_dates and download_history
    for probe_id, extra in (
        ("divid_factors", {"symbol": "510300.SH", "params": {"start_date": "20100101", "end_date": "20261202"}}),
        ("trading_dates", {"params": {"market": "SH", "start_date": "20100101", "end_date": "20261202"}}),
        (
            "download_history",
            {"symbol": "510300.SH", "params": {"period": "1d", "start_date": "20100101", "end_date": "20261202"}},
        ),
    ):
        r_422 = await _probe(probe_id, **extra)
        assert r_422.status_code == 422, f"{probe_id} expected 422, got {r_422.status_code}"
        assert r_422.json()["error"]["code"] == "E_INVALID_PARAM"

    # Bench targets that need an account / symbol reject requests without them
    for bad_bench in ({"target": "query_positions"}, {"target": "get_market_data"}):
        r_bad = await c.post(
            "/api/v1/workbench/bench",
            headers=hdrs,
            json={"agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 0, **bad_bench},
        )
        assert r_bad.status_code == 422, f"{bad_bench}: {r_bad.text}"
        assert r_bad.json()["error"]["code"] == "E_INVALID_PARAM"

    # l1_subscribe_300: sector / symbol_count are validated before any quote-source lookup or Agent RPC
    l1_base: dict[str, Any] = {"target": "l1_subscribe_300", "agent_id": "htsc-01", "warmup": 0, "rounds": 20}
    for bad_l1 in (
        {"sector": ""},
        {"sector": "沪深\u0001300"},
        {"sector": "x" * 129},
        {"symbol_count": 0},
        {"symbol_count": 501},
        {"symbol_count": True},
        {"symbol_count": "300"},
    ):
        r_l1 = await c.post("/api/v1/workbench/bench", headers=hdrs, json={**l1_base, **bad_l1})
        assert r_l1.status_code == 422, f"{bad_l1}: {r_l1.text}"
        assert r_l1.json()["error"]["code"] == "E_INVALID_PARAM"
    # Valid params but the configured quote source Agent is offline -> 503, nothing started
    r_src = await c.post("/api/v1/workbench/bench", headers=hdrs, json={**l1_base, "sector": "沪深300"})
    assert r_src.status_code == 503, r_src.text
    assert r_src.json()["error"]["code"] == "E_QUOTE_SOURCE_UNAVAILABLE"
    assert not wb_env.app.state.benches.has_any_running()


# ---- Issue #34: GET /api/v1/debts ----


async def test_web_debts_endpoint_cache_refresh_stale_errors_and_masking(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET /api/v1/debts covers 422/404/STOCK/cache hit/refresh=1/offline STALE/503/504/403 and masks account."""
    from qmt_gateway.constants import (
        E_ACCOUNT_NOT_READY,
        E_AGENT_OFFLINE,
        E_FORBIDDEN,
        E_TIMEOUT,
    )
    from qmt_gateway.domain.enums import AccountReadiness, AccountType
    from qmt_gateway.domain.models import CreditDebt
    from qmt_gateway.errors import GatewayError
    from qmt_gateway.service import AccountInfo

    c = wb_env.client
    hdrs = wb_env.auth_headers

    now_us = 1_796_390_010_000_000
    obs_us = 1_796_390_002_000_000  # 8000 ms old
    raw_stock_id = "8880001"
    raw_credit_id = "8880002"

    debts_rows = [
        CreditDebt(
            compact_id="C1",
            kind="FIN",
            symbol="600000.SH",
            name="浦发银行",
            open_date="20261101",
            due_date="20270501",
            orig_qty=1000,
            remaining_qty=500,
            orig_amount_e4=100_000_000,
            remaining_amount_e4=50_000_000,
            interest_e4=12_345,
            repaid_amount_e4=50_000_000,
            total_interest_e4=24_690,
            repaid_interest_e4=12_345,
            rate_bp=329,
            renewal_status=50,
            defer_times=0,
        ),
        CreditDebt(
            compact_id=None,
            kind="SLO",
            symbol="600000.SH",
            orig_qty=0,
            remaining_qty=0,
            rate_bp=None,
        ),
        CreditDebt(
            compact_id="C3",
            kind="FIN",
            symbol="000001.SZ",
            rate_bp=0,
        ),
    ]

    state: dict[str, Any] = {
        "readiness": AccountReadiness.READY,
        "connected": True,
        "degraded": False,
        "peek": debts_rows,
        "snapshot": (debts_rows, obs_us),
        "get_result": debts_rows,
        "get_error": None,
        "peek_calls": [],
        "get_calls": [],
    }

    monkeypatch.setattr(wb_env.svc, "now_us", lambda: now_us)
    monkeypatch.setattr(
        wb_env.svc,
        "accounts_overview",
        lambda _ctx: [
            AccountInfo(
                account_id="htsc_stock_01",
                agent_id="htsc-01",
                provider="htsc",
                account_type=AccountType.STOCK,
                broker_account_id=raw_stock_id,
                readiness=AccountReadiness.READY,
            ),
            AccountInfo(
                account_id="htsc_credit_01",
                agent_id="htsc-01",
                provider="htsc",
                account_type=AccountType.CREDIT,
                broker_account_id=raw_credit_id,
                readiness=state["readiness"],
            ),
        ],
    )
    monkeypatch.setattr(
        wb_env.svc,
        "agents_status",
        lambda: [
            SimpleNamespace(
                agent_id="htsc-01",
                connected=state["connected"],
                degraded=state["degraded"],
            )
        ],
    )

    def _fake_peek(_ctx: Any, account_id: str, max_age_ms: int) -> list[CreditDebt] | None:
        state["peek_calls"].append((account_id, max_age_ms))
        return state["peek"]

    def _fake_snapshot(_ctx: Any, _account_id: str) -> tuple[list[CreditDebt], int] | None:
        return state["snapshot"]

    async def _fake_get_debts(_ctx: Any, account_id: str, max_age_ms: int = 1000) -> list[CreditDebt]:
        state["get_calls"].append((account_id, max_age_ms))
        if state["get_error"] is not None:
            raise state["get_error"]
        return state["get_result"]

    monkeypatch.setattr(wb_env.svc, "peek_debts", _fake_peek)
    monkeypatch.setattr(wb_env.svc, "debts_snapshot", _fake_snapshot)
    monkeypatch.setattr(wb_env.svc, "get_debts", _fake_get_debts)

    # 1. Missing account_id -> 422; bad refresh flag -> 422; unknown account -> 404
    r_missing = await c.get("/api/v1/debts", headers=hdrs)
    assert r_missing.status_code == 422
    assert r_missing.json()["error"]["code"] == "E_INVALID_PARAM"

    r_bad_ref = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=2", headers=hdrs)
    assert r_bad_ref.status_code == 422
    assert r_bad_ref.json()["error"]["code"] == "E_INVALID_PARAM"

    r_unknown = await c.get("/api/v1/debts?account_id=no_such_acct", headers=hdrs)
    assert r_unknown.status_code == 404
    assert r_unknown.json()["error"]["code"] == "E_UNKNOWN_ACCOUNT"

    # 2. STOCK -> 200 NOT_CREDIT without hitting peek_debts or get_debts, no raw account leak
    r_stock = await c.get("/api/v1/debts?account_id=htsc_stock_01", headers=hdrs)
    assert r_stock.status_code == 200
    assert raw_stock_id not in r_stock.text
    b_stock = r_stock.json()
    assert b_stock["status"] == "NOT_CREDIT"
    assert b_stock["account_type"] == "STOCK"
    assert b_stock["broker_account_mask"] == "****0001"
    assert b_stock["debts"] == []
    assert b_stock["obs_us"] is None and b_stock["age_ms"] is None and b_stock["stale_reason"] is None
    assert state["peek_calls"] == [] and state["get_calls"] == []

    # 3. CREDIT cache hit (online + READY) -> 200 OK, no get_debts RPC, all 17 fields with explicit null & 0
    r_hit = await c.get("/api/v1/debts?account_id=htsc_credit_01", headers=hdrs)
    assert r_hit.status_code == 200
    assert raw_credit_id not in r_hit.text
    b_hit = r_hit.json()
    assert b_hit["status"] == "OK"
    assert b_hit["broker_account_mask"] == "****0002"
    assert b_hit["obs_us"] == obs_us
    assert b_hit["age_ms"] == 8000
    assert b_hit["server_us"] == now_us
    assert b_hit["stale_reason"] is None
    assert state["peek_calls"] == [("htsc_credit_01", 5000)]
    assert state["get_calls"] == []
    assert len(b_hit["debts"]) == 3  # no merging on symbol, no filtering 0-qty SLO row
    assert len(b_hit["debts"][1].keys()) == 17
    assert "rate_bp" in b_hit["debts"][1] and b_hit["debts"][1]["rate_bp"] is None
    assert b_hit["debts"][1]["orig_qty"] == 0 and b_hit["debts"][1]["remaining_qty"] == 0
    assert b_hit["debts"][0]["defer_times"] == 0
    assert b_hit["debts"][2]["rate_bp"] == 0

    # 4. CREDIT cache hit within TTL while Agent is offline -> 200 STALE with E_AGENT_OFFLINE
    state["connected"] = False
    state["readiness"] = AccountReadiness.OFFLINE
    r_hit_off = await c.get("/api/v1/debts?account_id=htsc_credit_01", headers=hdrs)
    assert r_hit_off.status_code == 200
    b_hit_off = r_hit_off.json()
    assert b_hit_off["status"] == "STALE"
    assert b_hit_off["stale_reason"]["code"] == E_AGENT_OFFLINE
    assert b_hit_off["obs_us"] == obs_us and b_hit_off["age_ms"] == 8000
    assert len(b_hit_off["debts"]) == 3

    # Also when account is RECONCILING -> 200 STALE with E_ACCOUNT_NOT_READY on peek, cache miss, AND refresh=1!
    state["connected"] = True
    state["readiness"] = AccountReadiness.RECONCILING
    state["get_calls"].clear()
    r_hit_rec = await c.get("/api/v1/debts?account_id=htsc_credit_01", headers=hdrs)
    assert r_hit_rec.status_code == 200
    assert r_hit_rec.json()["status"] == "STALE"
    assert r_hit_rec.json()["stale_reason"]["code"] == E_ACCOUNT_NOT_READY
    assert len(r_hit_rec.json()["debts"]) == 3

    # D1-1: RECONCILING + refresh=1 and RECONCILING + expired cache MUST NOT call get_debts or return OK/[]
    r_rec_force = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_rec_force.status_code == 200
    assert r_rec_force.json()["status"] == "STALE"
    assert r_rec_force.json()["stale_reason"]["code"] == E_ACCOUNT_NOT_READY
    assert len(r_rec_force.json()["debts"]) == 3
    assert state["get_calls"] == []

    state["peek"] = None
    r_rec_expired = await c.get("/api/v1/debts?account_id=htsc_credit_01", headers=hdrs)
    assert r_rec_expired.status_code == 200
    assert r_rec_expired.json()["status"] == "STALE"
    assert r_rec_expired.json()["stale_reason"]["code"] == E_ACCOUNT_NOT_READY
    assert state["get_calls"] == []

    # D1-1: RECONCILING without snapshot -> 503 E_ACCOUNT_NOT_READY without calling get_debts
    state["snapshot"] = None
    r_rec_503 = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_rec_503.status_code == 503
    assert r_rec_503.json()["error"]["code"] == E_ACCOUNT_NOT_READY
    assert state["get_calls"] == []
    state["snapshot"] = (debts_rows, obs_us)

    # 5. Cache miss (refresh=0) calls get_debts(max_age_ms=5000); refresh=1 calls get_debts(max_age_ms=-1)
    state["readiness"] = AccountReadiness.READY
    state["peek"] = None
    state["get_calls"].clear()
    r_miss = await c.get("/api/v1/debts?account_id=htsc_credit_01", headers=hdrs)
    assert r_miss.status_code == 200 and r_miss.json()["status"] == "OK"
    assert state["get_calls"] == [("htsc_credit_01", 5000)]

    state["peek"] = debts_rows
    state["get_calls"].clear()
    r_force = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_force.status_code == 200 and r_force.json()["status"] == "OK"
    assert state["get_calls"] == [("htsc_credit_01", -1)]

    # D1-1 post-check: if account drops to RECONCILING while get_debts is in flight -> 200 STALE
    async def _degrading_get_debts(_ctx: Any, account_id: str, max_age_ms: int = 1000) -> list[CreditDebt]:
        state["get_calls"].append((account_id, max_age_ms))
        state["readiness"] = AccountReadiness.RECONCILING
        return state["get_result"]

    monkeypatch.setattr(wb_env.svc, "get_debts", _degrading_get_debts)
    r_mid = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_mid.status_code == 200
    assert r_mid.json()["status"] == "STALE"
    assert r_mid.json()["stale_reason"]["code"] == E_ACCOUNT_NOT_READY
    state["readiness"] = AccountReadiness.READY
    monkeypatch.setattr(wb_env.svc, "get_debts", _fake_get_debts)

    # 6. Refresh fails with E_AGENT_OFFLINE: with snapshot -> 200 STALE; without snapshot -> 503
    state["get_error"] = GatewayError(E_AGENT_OFFLINE, "agent offline")
    r_stale = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_stale.status_code == 200
    b_stale = r_stale.json()
    assert b_stale["status"] == "STALE"
    assert b_stale["stale_reason"]["code"] == E_AGENT_OFFLINE
    assert b_stale["obs_us"] == obs_us and b_stale["age_ms"] == 8000
    assert raw_credit_id not in r_stale.text

    state["snapshot"] = None
    r_503 = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_503.status_code == 503
    assert r_503.json()["error"]["code"] == E_AGENT_OFFLINE

    state["get_error"] = GatewayError(E_TIMEOUT, "rpc timeout")
    r_504 = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_504.status_code == 504
    assert r_504.json()["error"]["code"] == E_TIMEOUT

    # 7. Non-fallback error (E_FORBIDDEN) is NEVER degraded even when snapshot exists -> 403
    state["snapshot"] = (debts_rows, obs_us)
    state["get_error"] = GatewayError(E_FORBIDDEN, "account denied")
    r_403 = await c.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=hdrs)
    assert r_403.status_code == 403
    assert r_403.json()["error"]["code"] == E_FORBIDDEN


async def test_service_debts_snapshot_facade_checks_auth_and_account(wb_env: WorkbenchEnv) -> None:
    """GatewayService.debts_snapshot checks caller account authorization before reading AccountCache."""
    from qmt_gateway.constants import E_FORBIDDEN, E_UNKNOWN_ACCOUNT
    from qmt_gateway.core.caller import CallerContext
    from qmt_gateway.domain.models import CreditDebt
    from qmt_gateway.errors import GatewayError
    from qmt_gateway.web.views import WORKBENCH_CALLER

    svc = wb_env.svc
    restricted = CallerContext(
        caller_id="strat:only_stock",
        caller_kind="strategy",
        allowed_accounts=frozenset({"htsc_stock_01"}),
        allowed_owners=frozenset({"s1"}),
        can_trade=False,
        observe_all=False,
    )

    # Unauthorized account fails with E_FORBIDDEN (even before existence check)
    with pytest.raises(GatewayError) as e_forb:
        svc.debts_snapshot(restricted, "htsc_credit_01")
    assert e_forb.value.code == E_FORBIDDEN

    # Unknown account fails with E_UNKNOWN_ACCOUNT
    with pytest.raises(GatewayError) as e_unk:
        svc.debts_snapshot(WORKBENCH_CALLER, "no_such_acct")
    assert e_unk.value.code == E_UNKNOWN_ACCOUNT

    # STOCK -> ([], 0); unfetched CREDIT -> None; populated CREDIT -> (copy, obs_us)
    assert svc.debts_snapshot(WORKBENCH_CALLER, "htsc_stock_01") == ([], 0)
    assert svc.debts_snapshot(WORKBENCH_CALLER, "htsc_credit_01") is None

    row = CreditDebt(compact_id="C9", kind="FIN", symbol="600000.SH", rate_bp=329)
    svc._app.cache.set_snapshot_direct("htsc_credit_01", debts=[row])
    snap = svc.debts_snapshot(WORKBENCH_CALLER, "htsc_credit_01")
    assert snap is not None
    assert snap[0] == [row] and snap[1] > 0


async def test_web_debts_d1_2_agent_legacy_empty_with_debt_preserves_cache_and_returns_stale(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """D1-2 end-to-end: real Agent m_query_account sets debts_degraded=True on legacy_compact/empty_with_debt;
    AccountCache preserves prior snapshot and GET /api/v1/debts?refresh=1 returns 200 STALE + original obs_us."""
    import logging

    from qmt_agent.methods import DEBTS_SRC_LEGACY, m_query_account
    from qmt_gateway.constants import E_AGENT_DEGRADED
    from qmt_gateway.domain.enums import AccountReadiness, AccountType
    from qmt_gateway.domain.models import CreditDebt
    from qmt_gateway.service import AccountInfo

    svc = wb_env.svc
    good = CreditDebt(compact_id="C_GOOD", kind="FIN", symbol="600000.SH", remaining_amount_e4=1_000_000, rate_bp=329)
    svc._app.cache.set_snapshot_direct("htsc_credit_01", debts=[good])
    snap0 = svc._app.cache.debts_snapshot(svc._app.router.get("htsc_credit_01"))
    assert snap0 is not None
    good_obs_us = snap0[1]

    class _LegacyBackend:
        def credit_debts_source(self) -> str:
            return DEBTS_SRC_LEGACY

        def get_trade_detail_data(self, _aid: str, _atype: str, kind: str) -> list[dict[str, Any]]:
            if kind != "ACCOUNT":
                return []
            return [{"broker_account_id": "8880002", "account_type": "CREDIT", "fin_debt": 100.0}]

        def get_credit_debts(self, _aid: str) -> list[Any]:
            return []

        def has_api(self, _name: str) -> bool:
            return False

    fake_rt = SimpleNamespace(
        backend=_LegacyBackend(),
        config=SimpleNamespace(),
        link=SimpleNamespace(aseq_head=lambda: 7),
        log=logging.getLogger("test.d1_2"),
        _credit_debt_notes=set(),
        queue_alert=lambda *_a, **_kw: None,
    )

    async def _agent_rpc(acct: Any, method: str, params: dict[str, Any]) -> dict[str, Any]:
        assert method == "query_account"
        res: dict[str, Any] = m_query_account(
            fake_rt,
            {
                "broker_account_id": acct.broker_account_id,
                "account_type": acct.account_type.value,
                **params,
            },
        )
        return res

    svc._app.cache.set_rpc_caller(_agent_rpc)
    monkeypatch.setattr(
        svc,
        "accounts_overview",
        lambda _ctx: [
            AccountInfo(
                account_id="htsc_credit_01",
                agent_id="htsc-01",
                provider="htsc",
                account_type=AccountType.CREDIT,
                broker_account_id="8880002",
                readiness=AccountReadiness.READY,
            )
        ],
    )
    monkeypatch.setattr(
        svc,
        "agents_status",
        lambda: [SimpleNamespace(agent_id="htsc-01", connected=True, degraded=False)],
    )

    # First AND second forced refresh both return STALE + original good row + unchanged obs_us
    for _ in range(2):
        r = await wb_env.client.get("/api/v1/debts?account_id=htsc_credit_01&refresh=1", headers=wb_env.auth_headers)
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "STALE"
        assert body["stale_reason"]["code"] == E_AGENT_DEGRADED
        assert body["obs_us"] == good_obs_us
        assert [d["compact_id"] for d in body["debts"]] == ["C_GOOD"]


# --- Merged from tests/web/test_order_loop_issue4.py ---

TAG = "Q11YE00002A"


def _snap(**kw: object) -> OrderSnapshot:
    base: dict[str, object] = dict(
        order_uid=2,
        version=3,
        strategy_id="wb",
        client_order_id="cid-2",
        account_id="htsc_stock_01",
        account_type=AccountType.STOCK,
        symbol="600000.SH",
        exchange="SH",
        biz=OrderBiz.BUY,
        risk_class=RiskClass.OPEN_LONG,
        side=Side.BUY,
        price_type=PriceType.LIMIT,
        price_e4=97000,
        qty=100,
        state=OrderState.ACCEPTED,
        state_source=StateSource.BROKER,
        cancel_state=CancelState.NONE,
        filled_qty=0,
        filled_amount_e4=0,
        broker_tag=TAG,
        broker_order_id="136482",
        created_us=1,
        updated_us=2,
    )
    base.update(kw)
    return OrderSnapshot(**base)  # type: ignore[arg-type]


def _run(tag: str = TAG, *, dispatched: bool = True, order: OrderSnapshot | None = None) -> _LoopRun:
    return _LoopRun(
        run_id=f"r-{tag}",
        state="RUNNING",
        account_id="htsc_stock_01",
        agent_id="htsc-01",
        symbol="600000.SH",
        biz="BUY",
        qty=100,
        price_e4=97000,
        auto_cancel=True,
        cancel_delay_ms=0,
        t0_us=1,
        ended_us=None,
        order_uid=2,
        client_order_id="cid-2",
        broker_tag=tag,
        stages={s: _StageState(stage=s) for s in STAGE_ORDER},
        tag_check=None,
        order=order or _snap(broker_tag=tag),
        error=None,
        dispatched=dispatched,
    )


def test_pick_order_row_matches_tag_then_exact_sysid_and_exchange() -> None:
    run = _run()
    sz_same_sysid = {"remark": "OTHER", "order_sys_id": "136482", "exchange": "SZ"}
    sh_tagged = {"remark": TAG.lower(), "order_sys_id": "136482", "exchange": "SH"}
    assert _pick_order_row([sz_same_sysid, sh_tagged], run) is sh_tagged
    # sysid fallback never crosses markets (SH/SZ sysid spaces are independent)
    sh_untagged = {"remark": None, "order_sys_id": "136482", "exchange": "SH"}
    assert _pick_order_row([sz_same_sysid, sh_untagged], run) is sh_untagged
    assert _pick_order_row([sz_same_sysid], run) is None
    assert _pick_order_row([{"remark": "X", "order_sys_id": "999", "exchange": "SH"}], run) is None
    assert _pick_order_row(None, run) is None


def test_recent_tags_skip_synchronous_risk_rejects() -> None:
    mgr = OrderLoopManager(SimpleNamespace(), is_agent_benching=lambda _aid: False)  # type: ignore[arg-type]
    for r in (_run("Q11YE00001C", dispatched=False), _run(TAG)):
        mgr._store_run(r)
    assert mgr.recent_tags_for_agent("htsc-01") == [TAG]


def test_cancel_failed_snapshot_fails_fast_only_after_our_cancel() -> None:
    mgr = OrderLoopManager(SimpleNamespace(), is_agent_benching=lambda _aid: False)  # type: ignore[arg-type]
    run = _run()
    for s in ("PERSISTED", "SUBMITTED", "ACCEPTED", "TAG_VERIFIED"):
        run.mark_done(s, 10)
    failed = _snap(cancel_state=CancelState.FAILED)
    assert mgr._apply_snapshot(run, failed, 20) == "CONTINUE"
    run.mark_done("CANCEL_SENT", 30)
    assert mgr._apply_snapshot(run, _snap(cancel_state=CancelState.SENT), 35) == "CONTINUE"
    assert mgr._apply_snapshot(run, failed, 40) == "STOP_FAILED"
    assert run.stages["CANCELLED"].status == "FAILED"
    assert run.error is not None and run.error.code == E_QMT_REJECTED


async def test_health_counts_only_open_workbench_test_orders(wb_env: WorkbenchEnv) -> None:
    async def count() -> int:
        resp = await wb_env.client.get("/api/v1/health", headers=wb_env.auth_headers)
        return int(resp.json()["open_wb_probe_orders"])

    assert await count() == 0
    orders = wb_env.svc._app.oms.orders
    for uid, (sid, account, state) in enumerate(
        (
            ("wb_probe", "htsc_stock_01", OrderState.ACCEPTED),
            ("wb_probe", "htsc_credit_01", OrderState.UNKNOWN),
            ("wb_probe", "htsc_stock_01", OrderState.CANCELLED),
            ("alpha", "htsc_stock_01", OrderState.ACCEPTED),
        ),
        start=1,
    ):
        order = _order(state=state)
        order.order_uid, order.strategy_id, order.account_id = uid, sid, account
        orders[uid] = order
    try:
        assert await count() == 2
    finally:
        orders.clear()
