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
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.bench import BenchManager  # noqa: E402
from qmt_gateway.web.pinger import AgentPinger  # noqa: E402
from qmt_gateway.web.server import serve_web  # noqa: E402
from qmt_gateway.web.views import BenchStartReq  # noqa: E402
from tests.web.conftest import (  # noqa: E402
    WEB_TOKEN,
    WorkbenchEnv,
    make_web_gw_cfg,
    wait_until,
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


async def test_p2_2_serve_web_bind_failure_raises_runtime_error_and_stops_service(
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

        async def _spy_stop(self: GatewayService) -> None:
            nonlocal stop_called
            stop_called = True
            await orig_stop(self)

        monkeypatch.setattr(GatewayService, "stop", _spy_stop)
        cfg = make_web_gw_cfg(tmp_path / "p2_2.db")
        with pytest.raises(RuntimeError, match="failed to start"):
            await web_main._run(cfg, host="127.0.0.1", port=occupied_port, token=WEB_TOKEN, static_dir=None)
        assert stop_called is True
    finally:
        sock.close()


async def test_p2_8_bench_hb_peak_excludes_hb_before() -> None:
    """P2-8: hb_peak must only track new HBs received during the benchmark, never seeding from hb_before."""
    hb_before = SimpleNamespace(
        aseq_head=1,
        retx_len=0,
        retx_overflow=False,
        disp_q=50,
        disp_busy_ms=500,
        gil_lag_p99_ms=99.0,
        last_cb_us=100,
        mode="resident",
        degraded=False,
    )
    hb_during = SimpleNamespace(
        aseq_head=2,
        retx_len=0,
        retx_overflow=False,
        disp_q=2,
        disp_busy_ms=10,
        gil_lag_p99_ms=1.5,
        last_cb_us=200,
        mode="resident",
        degraded=False,
    )
    state = {"hb": hb_before, "hb_us": 1_000_000, "now_us": 1_000_100, "emit_during": False}

    class _StubSvc:
        def now_us(self) -> int:
            state["now_us"] = int(state["now_us"]) + 100
            return int(state["now_us"])

        def agents_status(self) -> list[Any]:
            return [SimpleNamespace(agent_id="a1", last_hb=state["hb"], last_hb_us=state["hb_us"])]

        async def diag_rpc(self, *_a: Any, **_kw: Any) -> Any:
            if state["emit_during"]:
                state["hb"] = hb_during
                state["hb_us"] = 1_500_000
                state["emit_during"] = False
            return SimpleNamespace(payload={})

    mgr = BenchManager(_StubSvc(), is_agent_order_looping=lambda _aid: False)  # type: ignore[arg-type]

    # Run 1: No new HB during bench -> hb_peak is None (NOT hb_before)
    v1 = mgr.start_bench(BenchStartReq(target="sys.ping", agent_id="a1", warmup=0, rounds=20, interval_ms=0))
    run1 = mgr._runs[v1.bench_id]
    assert run1.task is not None
    # Skip 3s hb_after wait by cancelling nothing — wait for measure to finish, or patch _capture_hb_after
    await asyncio.sleep(0.05)
    # Wait for task (up to HB_AFTER_WAIT_S) or abort after measure finished
    fin1 = await mgr.abort(v1.bench_id)
    assert fin1.hb_before is not None and fin1.hb_before.gil_lag_p99_ms == 99.0
    assert fin1.hb_peak is None

    # Run 2: New HB arrives during bench with smaller values -> hb_peak reflects ONLY the new HB
    state["hb"] = hb_before
    state["hb_us"] = 1_000_000
    state["emit_during"] = True
    v2 = mgr.start_bench(BenchStartReq(target="sys.ping", agent_id="a1", warmup=0, rounds=20, interval_ms=0))
    await asyncio.sleep(0.05)
    fin2 = await mgr.abort(v2.bench_id)
    assert fin2.hb_peak is not None
    assert fin2.hb_peak.gil_lag_p99_ms == 1.5
    assert fin2.hb_peak.disp_busy_ms == 10
    assert fin2.hb_peak.disp_q == 2


async def test_p2_9_pinger_loop_survives_unexpected_exception() -> None:
    """P2-9: AgentPinger._loop must log and survive unexpected exceptions without silently dying."""
    calls = {"status": 0}

    class _FlakySvc:
        def now_us(self) -> int:
            return 1_000_000

        def agents_status(self) -> list[Any]:
            calls["status"] += 1
            if calls["status"] == 1:
                raise RuntimeError("transient agents_status error")
            return [SimpleNamespace(agent_id="htsc-01", connected=True)]

        async def diag_rpc(self, *_a: Any, **_kw: Any) -> Any:
            return SimpleNamespace(payload={})

    pinger = AgentPinger(_FlakySvc(), is_agent_benching=lambda _aid: False, interval_s=0.05)  # type: ignore[arg-type]
    pinger.start()
    try:
        await wait_until(lambda: pinger.get("htsc-01") is not None and bool(pinger.get("htsc-01").ok), timeout=3.0)  # type: ignore[union-attr]
        assert calls["status"] >= 2
    finally:
        await pinger.stop()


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


async def test_sys_info_probe_and_agents_driver_legacy_compat(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """sys.info probe passes resident_driver/driver through and tolerates legacy payloads without them."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    payloads = [
        {
            "agent_id": "htsc-01",
            "agent_version": "2.3.0",
            "py_version": "3.6.8",
            "dispatch_mode": "resident",
            "resident_driver": "blocking",
            "driver": {"kind": "blocking", "ticks": 42},
        },
        {
            "agent_id": "htsc-01",
            "agent_version": "1.0.0",
            "py_version": "3.6.8",
            "dispatch_mode": "bridge",
            "subscribe_thread": "main",
        },
    ]

    async def _fake_diag_rpc(_caller: Any, method: str, *, agent_id: str, **_kw: Any) -> Any:
        assert method == "sys.info"
        assert agent_id == "htsc-01"
        return SimpleNamespace(payload=payloads.pop(0))

    monkeypatch.setattr(wb_env.svc, "diag_rpc", _fake_diag_rpc)

    # Current resident payload: preserves resident_driver and driver
    r_cur = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "sys.info", "agent_id": "htsc-01"},
    )
    assert r_cur.status_code == 200
    body_cur = r_cur.json()
    assert body_cur["status"] == "OK"
    assert body_cur["result"]["resident_driver"] == "blocking"
    assert body_cur["result"]["driver"] == {"kind": "blocking", "ticks": 42}
    assert "subscribe_thread" not in body_cur["result"]
    assert "mode=resident" in body_cur["summary"]

    # Legacy payload without resident_driver: tolerated cleanly
    r_leg = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "sys.info", "agent_id": "htsc-01"},
    )
    assert r_leg.status_code == 200
    body_leg = r_leg.json()
    assert body_leg["status"] == "OK"
    assert "resident_driver" not in body_leg["result"]
    assert body_leg["result"]["dispatch_mode"] == "bridge"
    assert body_leg["result"]["subscribe_thread"] == "main"
    assert "mode=bridge" in body_leg["summary"]

    # /api/v1/agents exposes legacy heartbeat mode and null when no heartbeat is present
    legacy_hb = SimpleNamespace(
        aseq_head=10,
        retx_len=0,
        retx_overflow=False,
        disp_q=0,
        disp_busy_ms=0,
        gil_lag_p99_ms=0.5,
        last_cb_us=100,
        mode="bridge",
        degraded=False,
    )
    monkeypatch.setattr(
        wb_env.svc,
        "agents_status",
        lambda: [
            SimpleNamespace(
                agent_id="htsc-01",
                provider="htsc",
                connected=True,
                degraded=False,
                transport="tcp",
                instance_id="inst-1",
                link_epoch=1,
                instance_gen=1,
                codec="json",
                remote_ip="127.0.0.1",
                accounts={},
                last_hb=legacy_hb,
                last_hb_us=wb_env.svc.now_us(),
            ),
            SimpleNamespace(
                agent_id="htsc-02",
                provider="htsc",
                connected=False,
                degraded=False,
                transport="tcp",
                instance_id=None,
                link_epoch=0,
                instance_gen=0,
                codec=None,
                remote_ip=None,
                accounts={},
                last_hb=None,
                last_hb_us=None,
            ),
        ],
    )
    r_agents = await c.get("/api/v1/agents", headers=hdrs)
    assert r_agents.status_code == 200
    agents = {a["agent_id"]: a for a in r_agents.json()["agents"]}
    assert agents["htsc-01"]["dispatch_mode"] == "bridge"
    assert agents["htsc-01"]["hb"]["mode"] == "bridge"
    assert agents["htsc-02"]["dispatch_mode"] is None
    assert agents["htsc-02"]["hb"] is None


async def test_probe_symbol_name_enrichment_and_skip_when_present() -> None:
    """run_probe backfills missing symbol names via get_instrument_detail and skips RPC when already named."""
    from qmt_gateway.domain.enums import AccountReadiness, AccountType
    from qmt_gateway.domain.models import CreditDebt, DownloadJob, EtfInfo, InstrumentDetail, Position
    from qmt_gateway.service import AccountInfo
    from qmt_gateway.web.probes import run_probe
    from qmt_gateway.web.views import ProbeReq

    detail_calls: list[str] = []
    inst_names = {"510300.SH": "沪深300ETF", "600000.SH": "浦发银行", "000001.SZ": "平安银行"}

    class _ProbeStubSvc:
        def now_us(self) -> int:
            return 1_796_390_000_000_000

        def accounts_overview(self, _ctx: Any) -> list[AccountInfo]:
            return [
                AccountInfo(
                    account_id="acct_credit",
                    agent_id="a1",
                    provider="htsc",
                    account_type=AccountType.CREDIT,
                    broker_account_id="8880002",
                    readiness=AccountReadiness.READY,
                )
            ]

        async def get_instrument_detail(self, _ctx: Any, symbol: str) -> InstrumentDetail:
            detail_calls.append(symbol)
            return InstrumentDetail(symbol=symbol, exchange=symbol.split(".")[1], name=inst_names.get(symbol), raw={})

        async def get_positions(self, _ctx: Any, account_id: str, max_age_ms: int = 1000) -> list[Position]:
            assert max_age_ms == -1
            return [
                Position(
                    account_id=account_id,
                    symbol="510300.SH",
                    name="已有名称",
                    total_qty=100,
                    available_qty=100,
                    obs_us=1,
                ),
                Position(account_id=account_id, symbol="600000.SH", total_qty=200, available_qty=200, obs_us=1),
            ]

        async def get_debts(self, _ctx: Any, _account_id: str, max_age_ms: int = 1000) -> list[CreditDebt]:
            assert max_age_ms == -1
            return [CreditDebt(compact_id="D1", kind="FIN", symbol="000001.SZ")]

        async def get_etf_info(self, _ctx: Any, symbol: str, *, include_stocks: bool = False) -> EtfInfo:
            stocks = {"600000.SH": {"volume": 100}, "510300.SH": {"componentName": "内置名", "volume": 50}}
            return EtfInfo(
                symbol=symbol,
                exchange="SH",
                stocks_count=2,
                constituents_raw={"stocks": stocks} if include_stocks else None,
            )

        async def download_history_data(self, *_a: Any, **_kw: Any) -> DownloadJob:
            return DownloadJob(
                job_id="j1",
                agent_id="a1",
                state="PARTIAL",
                total=2,
                done=2,
                failed=[["000001.SZ", "E_QMT_EXCEPTION", "failed"]],
                queued_us=1,
            )

        async def diag_rpc(self, _ctx: Any, method: str, **_kw: Any) -> Any:
            if method == "query_orders":
                return SimpleNamespace(
                    payload={"orders": [{"symbol": "600000.SH", "price": 10.0}], "count": 1, "total_seen": 1}
                )
            if method == "query_trades":
                return SimpleNamespace(
                    payload={
                        "trades": [{"symbol": "000001.SZ", "price": 11.0, "volume": 100}],
                        "count": 1,
                        "total_seen": 1,
                    }
                )
            if method == "get_sector_stocks":
                return SimpleNamespace(
                    payload={
                        "sector": "沪深300",
                        "symbols": ["510300.SH", "600000.SH"],
                        "names": {"510300.SH": "预填名"},
                    }
                )
            raise AssertionError(f"unexpected diag_rpc {method}")

    svc: Any = _ProbeStubSvc()
    no_tags = lambda _a, _n: []  # noqa: E731

    r_pos = await run_probe(
        svc,
        ProbeReq(probe="query_positions", agent_id="a1", account_id="acct_credit"),
        recent_tags_getter=no_tags,
    )
    assert [p.name for p in r_pos.result["positions"]] == ["已有名称", "浦发银行"]
    assert detail_calls == ["600000.SH"]  # 510300.SH already had name -> 0 extra detail calls

    r_debt = await run_probe(
        svc,
        ProbeReq(probe="query_debts", agent_id="a1", account_id="acct_credit"),
        recent_tags_getter=no_tags,
    )
    assert r_debt.result["debts"][0].name == "平安银行"

    r_ord = await run_probe(
        svc,
        ProbeReq(probe="query_orders", agent_id="a1", account_id="acct_credit"),
        recent_tags_getter=no_tags,
    )
    assert r_ord.result["orders"][0]["name"] == "浦发银行"

    r_trd = await run_probe(
        svc,
        ProbeReq(probe="query_trades", agent_id="a1", account_id="acct_credit"),
        recent_tags_getter=no_tags,
    )
    assert r_trd.result["trades"][0]["name"] == "平安银行"

    r_sec = await run_probe(
        svc,
        ProbeReq(probe="sector_stocks", agent_id="a1", params={"sector": "沪深300"}),
        recent_tags_getter=no_tags,
    )
    assert r_sec.result["names"] == {"510300.SH": "预填名", "600000.SH": "浦发银行"}

    detail_calls.clear()
    r_etf = await run_probe(
        svc,
        ProbeReq(probe="etf_info", agent_id="a1", symbol="510300.SH", params={"include_stocks": True}),
        recent_tags_getter=no_tags,
    )
    assert r_etf.result.constituents_raw["names"] == {"600000.SH": "浦发银行"}
    assert detail_calls == ["600000.SH"]

    r_dl = await run_probe(
        svc,
        ProbeReq(
            probe="download_history",
            agent_id="a1",
            symbol="000001.SZ",
            params={"period": "1d", "start_date": "20261101", "end_date": "20261130"},
        ),
        recent_tags_getter=no_tags,
    )
    assert r_dl.result["names"] == {"000001.SZ": "平安银行"}

