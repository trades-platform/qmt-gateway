"""ASGI integration tests for Phase 2A Web Workbench (T-WEB-01..09, §6 & §9)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import socket
import time
from types import SimpleNamespace
from typing import Any

import pytest

pytestmark = [pytest.mark.web]
pytest.importorskip("fastapi")

import httpx  # noqa: E402

from qmt_gateway.constants import (  # noqa: E402
    E_FORBIDDEN,
    E_METHOD_NOT_FOUND,
    E_QMT_API_UNAVAILABLE,
    E_QMT_EXCEPTION,
    E_RISK_CANCEL_RATE,
)
from qmt_gateway.core.caller import CallerContext  # noqa: E402
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType  # noqa: E402
from qmt_gateway.domain.mapping import PlaceOrderCmd  # noqa: E402
from qmt_gateway.domain.money import conv_value_e4  # noqa: E402
from qmt_gateway.errors import GatewayError  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.bench import BenchManager  # noqa: E402
from qmt_gateway.web.pinger import AgentPinger  # noqa: E402
from qmt_gateway.web.server import serve_web  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER, BenchStartReq  # noqa: E402
from tests.web.conftest import (  # noqa: E402
    WEB_TOKEN,
    WorkbenchEnv,
    make_web_gw_cfg,
    start_demo_agent,
    stop_demo_agent,
    wait_until,
)
from tools.workbench_demo_backend import _in_range, _range_bound, _recent_weekdays  # noqa: E402


def _parse_sse_text(text: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    cur_event = "message"
    data_lines: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.rstrip("\r")
        if line == "":
            if data_lines:
                events.append((cur_event, json.loads("\n".join(data_lines))))
                cur_event = "message"
                data_lines = []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("event:"):
            cur_event = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if data_lines:
        events.append((cur_event, json.loads("\n".join(data_lines))))
    return events


async def _read_sse(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
) -> tuple[httpx.Response, list[tuple[str, dict[str, Any]]]]:
    async with client.stream("GET", url, headers=headers) as resp:
        raw = await resp.aread()
        return resp, _parse_sse_text(raw.decode("utf-8"))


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


# ---- T-WEB-02: Shell Endpoints & Field Parity ----


async def test_web_02_health_agents_accounts_and_key_parity(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers

    r_h = await c.get("/api/v1/health", headers=hdrs)
    assert r_h.status_code == 200
    h = r_h.json()
    assert set(h.keys()) == {
        "ok",
        "safe_mode",
        "safe_mode_reason",
        "node_id",
        "db_uuid",
        "bound_addresses",
        "agents_connected",
        "agents_total",
        "unknown_orders",
        "recent_alerts",
        "server_us",
    }
    assert h["ok"] is True and h["agents_connected"] == 1 and h["agents_total"] == 1

    # Wait <=3s for both hb and pinger sample to populate
    agent_data: dict[str, Any] = {}
    deadline = time.perf_counter() + 3.0
    while time.perf_counter() < deadline:
        r_a = await c.get("/api/v1/agents", headers=hdrs)
        assert r_a.status_code == 200
        agents = r_a.json()["agents"]
        assert len(agents) == 1
        agent_data = agents[0]
        if agent_data["hb"] is not None and agent_data["ping"] is not None:
            break
        await asyncio.sleep(0.05)

    assert set(agent_data.keys()) == {
        "agent_id",
        "provider",
        "connected",
        "status",
        "transport",
        "dispatch_mode",
        "instance_id",
        "link_epoch",
        "instance_gen",
        "codec",
        "remote_ip",
        "accounts",
        "hb",
        "hb_age_ms",
        "ping",
        "busy",
    }
    assert agent_data["transport"] == "tcp"
    assert agent_data["status"] == "ONLINE"
    assert agent_data["hb"] is not None
    assert set(agent_data["hb"].keys()) == {
        "aseq_head",
        "retx_len",
        "retx_overflow",
        "disp_q",
        "disp_busy_ms",
        "gil_lag_p99_ms",
        "last_cb_us",
        "mode",
        "degraded",
        "received_us",
    }
    assert agent_data["ping"] is not None and agent_data["ping"]["ok"] is True
    assert set(agent_data["ping"].keys()) == {
        "last_rtt_us",
        "p50_rtt_us",
        "samples",
        "ok",
        "error_code",
        "ts_us",
    }

    r_acc = await c.get("/api/v1/accounts", headers=hdrs)
    assert r_acc.status_code == 200
    accts = r_acc.json()["accounts"]
    assert len(accts) == 2
    by_id = {a["account_id"]: a for a in accts}
    assert set(by_id["htsc_stock_01"].keys()) == {
        "account_id",
        "agent_id",
        "provider",
        "account_type",
        "broker_account_mask",
        "readiness",
    }
    assert by_id["htsc_stock_01"]["broker_account_mask"] == "****0001"
    assert by_id["htsc_credit_01"]["broker_account_mask"] == "****0002"


# ---- T-WEB-03 & T-P2B-17: 23 Probes (17 Selftest + 6 Manual), Cache Penetration (-1), and diag_rpc Security ----


async def test_web_03_all_12_probes_cache_penetration_and_diag_rpc_guard(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers

    r_list = await c.get("/api/v1/workbench/probes", headers=hdrs)
    assert r_list.status_code == 200
    probes = r_list.json()["probes"]
    assert len(probes) == 23
    expected_23_ids = [
        "sys.ping",
        "sys.info",
        "sys.dispatch_status",
        "query_account",
        "query_positions",
        "query_debts",
        "query_orders",
        "query_trades",
        "get_instrument_detail",
        "get_market_data",
        "quote_snapshot",
        "reconcile",
        "sys.logs",
        "get_full_tick",
        "etf_valuation",
        "etf_info",
        "sector_list",
        "sector_stocks",
        "divid_factors",
        "trading_dates",
        "bond_info",
        "can_cancel_order",
        "download_history",
    ]
    assert [p["id"] for p in probes] == expected_23_ids
    selftest_ids = [p["id"] for p in probes if p["selftest"]]
    assert len(selftest_ids) == 17

    # Spy get_credit_debts on Mock backend to prove max_age_ms=-1 penetrates cache on #4 -> #6
    debt_calls = 0
    orig_get_debts = wb_env.be.get_credit_debts

    def _spy_get_debts(baid: str) -> Any:
        nonlocal debt_calls
        debt_calls += 1
        return orig_get_debts(baid)

    wb_env.be.get_credit_debts = _spy_get_debts  # type: ignore[method-assign]

    # Run all 17 selftest probes on CREDIT account -> all 17 OK
    debt_calls_after_account = 0
    for pid in selftest_ids:
        payload = {
            "probe": pid,
            "agent_id": "htsc-01",
            "account_id": "htsc_credit_01",
            "symbol": "510300.SH",
            "params": None,
        }
        r = await c.post("/api/v1/workbench/probe", headers=hdrs, json=payload)
        assert r.status_code == 200, f"probe {pid} unexpected status {r.status_code}: {r.text}"
        body = r.json()
        assert set(body.keys()) == {
            "probe",
            "status",
            "agent_id",
            "account_id",
            "symbol",
            "started_us",
            "latency_us",
            "steps",
            "summary",
            "result",
            "error",
        }
        assert body["status"] == "OK", f"probe {pid} failed: {body}"
        if pid == "query_account":
            debt_calls_after_account = debt_calls
            assert debt_calls_after_account >= 1
        elif pid == "query_debts":
            # Immediately calling #6 after #4 MUST penetrate cache and invoke backend a 2nd time!
            assert debt_calls == debt_calls_after_account + 1
        elif pid == "get_market_data":
            bars = body["result"]["bars"]
            assert len(bars) > 0
            t_list = [b["t_ms"] for b in bars]
            assert t_list == sorted(set(t_list)), "KBar t_ms must be strictly ascending without duplicates"

    # STOCK account query_debts -> SKIP
    r_skip = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={
            "probe": "query_debts",
            "agent_id": "htsc-01",
            "account_id": "htsc_stock_01",
            "symbol": None,
            "params": None,
        },
    )
    assert r_skip.status_code == 200
    assert r_skip.json()["status"] == "SKIP"

    # GatewayService.diag_rpc security checks
    with pytest.raises(GatewayError) as exc_meth:
        await wb_env.svc.diag_rpc(WORKBENCH_CALLER, "place_order", agent_id="htsc-01")
    assert exc_meth.value.code == E_METHOD_NOT_FOUND

    strat_ctx = CallerContext(
        caller_id="strategy:s1",
        caller_kind="strategy",
        allowed_accounts=None,
        allowed_owners=frozenset({"s1"}),
        can_trade=True,
        observe_all=False,
    )
    with pytest.raises(GatewayError) as exc_forb:
        await wb_env.svc.diag_rpc(strat_ctx, "sys.ping", agent_id="htsc-01")
    assert exc_forb.value.code == E_FORBIDDEN


# ---- T-P2B-17 & T-P2B-19: 23-Probe Contract, 6 Manual Fixtures, and SKIP vs FAIL ----


async def test_p2b_17_workbench_contract_and_6_manual_probes(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers

    # 口径 C: Contract verification
    r_list = await c.get("/api/v1/workbench/probes", headers=hdrs)
    assert r_list.status_code == 200
    probes = r_list.json()["probes"]
    assert len(probes) == 23
    assert sum(1 for p in probes if p["selftest"]) == 17
    non_selftest = {p["id"] for p in probes if not p["selftest"]}
    assert non_selftest == {
        "etf_valuation",
        "etf_info",
        "sector_stocks",
        "bond_info",
        "can_cancel_order",
        "download_history",
    }
    expected_keys = {"id", "label", "scope", "credit_only", "needs_symbol", "selftest", "params_hint"}
    for p in probes:
        assert set(p.keys()) == expected_keys

    # sector_stocks with params=None -> HTTP 422
    r_422 = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "sector_stocks", "agent_id": "htsc-01", "account_id": None, "symbol": None, "params": None},
    )
    assert r_422.status_code == 422
    assert r_422.json()["error"]["code"] == "E_INVALID_PARAM"

    # 口径 B: 6 manual probes with exact fixed inputs (§5.4.6)
    # 1) etf_valuation
    r_ev = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={
            "probe": "etf_valuation",
            "agent_id": "htsc-01",
            "account_id": None,
            "symbol": "510300.SH",
            "params": None,
        },
    )
    assert r_ev.status_code == 200
    b_ev = r_ev.json()
    assert b_ev["status"] == "OK", b_ev
    assert b_ev["result"]["iopv_e4"] == 39876
    assert b_ev["result"]["nav_e4"] == 39810

    # 2) etf_info
    r_ei = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={
            "probe": "etf_info",
            "agent_id": "htsc-01",
            "account_id": None,
            "symbol": "510300.SH",
            "params": {"include_stocks": False},
        },
    )
    assert r_ei.status_code == 200
    b_ei = r_ei.json()
    assert b_ei["status"] == "OK", b_ei
    assert b_ei["result"]["stocks_count"] == 10
    assert "constituents_raw" not in b_ei["result"]

    # 3) sector_stocks
    r_ss = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={
            "probe": "sector_stocks",
            "agent_id": "htsc-01",
            "account_id": None,
            "symbol": None,
            "params": {"sector": "QGW测试"},
        },
    )
    assert r_ss.status_code == 200
    b_ss = r_ss.json()
    assert b_ss["status"] == "OK", b_ss
    assert b_ss["result"]["symbols"] == ["510300.SH", "600000.SH", "000001.SZ"]

    # 4) bond_info
    r_bi = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "bond_info", "agent_id": "htsc-01", "account_id": None, "symbol": "113050.SH", "params": None},
    )
    assert r_bi.status_code == 200
    b_bi = r_bi.json()
    assert b_bi["status"] == "OK", b_bi
    res_bi = b_bi["result"]
    assert res_bi["cb_state"] == "OK"
    assert res_bi["underlying_symbol"] == "600000.SH"
    assert res_bi["conv_value_e4"] == conv_value_e4(
        res_bi["face_value_e4"],
        res_bi["underlying_last_e4"],
        res_bi["conv_price_e4"],
    )

    # 5) can_cancel_order: place resting STOCK limit order -> wait sysid -> probe -> cancel
    wb_env.be.set_auto_match(False)
    order_uid: int | None = None
    try:
        placed = await wb_env.svc.place_order(
            WORKBENCH_CALLER,
            PlaceOrderCmd(
                strategy_id="wb_p2b17",
                client_order_id="cid-p2b17-cco",
                account_id="htsc_stock_01",
                symbol="510300.SH",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=35_850,
                qty=100,
            ),
        )
        order_uid = placed.order.order_uid
        await wait_until(
            lambda: (o := wb_env.svc._app.oms.get_or_load(order_uid)) is not None and o.broker_order_id is not None,
            timeout=5.0,
        )
        o_snap = await wb_env.svc.get_order(WORKBENCH_CALLER, order_uid)
        sysid = o_snap.broker_order_id
        assert sysid is not None

        r_cco = await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={
                "probe": "can_cancel_order",
                "agent_id": "htsc-01",
                "account_id": "htsc_stock_01",
                "symbol": None,
                "params": {"broker_order_id": sysid},
            },
        )
        assert r_cco.status_code == 200
        b_cco = r_cco.json()
        assert b_cco["status"] == "OK", b_cco
        assert b_cco["result"]["cancellable"] is True
    finally:
        if order_uid is not None:
            try:
                await wb_env.svc.cancel_order(WORKBENCH_CALLER, "htsc_stock_01", order_uid=order_uid)
                await wait_until(
                    lambda: (o := wb_env.svc._app.oms.get_or_load(order_uid)) is not None and o.is_terminal,
                    timeout=5.0,
                )
            except Exception:
                pass
        wb_env.be.set_auto_match(True)

    # 6) download_history
    r_dl = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={
            "probe": "download_history",
            "agent_id": "htsc-01",
            "account_id": None,
            "symbol": "510300.SH",
            "params": {"period": "1d", "start_date": "20261101", "end_date": "20261130"},
        },
    )
    assert r_dl.status_code == 200
    b_dl = r_dl.json()
    assert b_dl["status"] == "OK", b_dl
    assert b_dl["result"]["state"] == "SUCCEEDED"


async def test_p2b_19_workbench_skip_on_3108_vs_fail_on_3103(wb_env: WorkbenchEnv) -> None:
    """T-P2B-19 Workbench half: E_QMT_API_UNAVAILABLE(3108) -> SKIP; E_QMT_EXCEPTION(3103) -> FAIL."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    orig_get_sector_list = wb_env.be.get_sector_list
    try:
        from qmt_agent.methods import RpcError

        def _raise_3108(_cat: str) -> Any:
            raise RpcError(E_QMT_API_UNAVAILABLE, "not resolved")

        def _raise_3103(_cat: str) -> Any:
            raise RpcError(E_QMT_EXCEPTION, "no matching signature")

        wb_env.be.get_sector_list = _raise_3108  # type: ignore[method-assign]
        r_skip = await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={"probe": "sector_list", "agent_id": "htsc-01", "account_id": None, "symbol": None, "params": None},
        )
        assert r_skip.status_code == 200
        assert r_skip.json()["status"] == "SKIP"
        assert r_skip.json()["error"]["code"] == E_QMT_API_UNAVAILABLE

        wb_env.be.get_sector_list = _raise_3103  # type: ignore[method-assign]
        r_fail = await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={"probe": "sector_list", "agent_id": "htsc-01", "account_id": None, "symbol": None, "params": None},
        )
        assert r_fail.status_code == 200
        assert r_fail.json()["status"] == "FAIL"
        assert r_fail.json()["error"]["code"] == E_QMT_EXCEPTION
    finally:
        wb_env.be.get_sector_list = orig_get_sector_list  # type: ignore[method-assign]


# ---- T-WEB-04 & T-WEB-08: Order Loop Passed (STOCK, STAR=200, CREDIT MARGIN_BUY) + SSE ----


@pytest.mark.parametrize(
    ("account_id", "symbol", "expected_lot", "biz"),
    [
        ("htsc_stock_01", "510300.SH", 100, "BUY"),
        ("htsc_stock_01", "688981.SH", 200, "BUY"),
        ("htsc_credit_01", "510300.SH", 100, "MARGIN_BUY"),
    ],
)
async def test_web_04_and_08_order_loop_passed_and_sse(
    wb_env: WorkbenchEnv,
    account_id: str,
    symbol: str,
    expected_lot: int,
    biz: str,
) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers

    r_pre = await c.get(
        "/api/v1/workbench/order-loop/prefill",
        params={"account_id": account_id, "symbol": symbol},
        headers=hdrs,
    )
    assert r_pre.status_code == 200
    pre = r_pre.json()
    assert set(pre.keys()) == {
        "account_id",
        "account_type",
        "symbol",
        "name",
        "instrument_class",
        "lot_qty",
        "biz",
        "biz_options",
        "price_type",
        "price_e4",
        "alt_price_e4",
        "tick_e4",
        "down_limit_e4",
        "up_limit_e4",
        "last_e4",
        "bid1_e4",
        "ask1_e4",
        "quote_age_ms",
        "guards",
        "ok",
    }
    assert pre["lot_qty"] == expected_lot
    assert biz in pre["biz_options"]
    assert pre["ok"] is True
    assert pre["price_e4"] is not None

    r_start = await c.post(
        "/api/v1/workbench/order-loop",
        headers=hdrs,
        json={
            "account_id": account_id,
            "symbol": symbol,
            "biz": biz,
            "qty": expected_lot,
            "price_e4": pre["price_e4"],
            "auto_cancel": True,
            "cancel_delay_ms": 50,
            "confirm": account_id,
        },
    )
    assert r_start.status_code == 201
    started = r_start.json()
    assert set(started.keys()) == {
        "run_id",
        "state",
        "account_id",
        "agent_id",
        "symbol",
        "biz",
        "qty",
        "price_e4",
        "auto_cancel",
        "cancel_delay_ms",
        "t0_us",
        "ended_us",
        "order_uid",
        "client_order_id",
        "broker_tag",
        "stages",
        "tag_check",
        "order",
        "error",
    }
    run_id = started["run_id"]

    # T-WEB-08: SSE content-type, events, and server-side close after `end`
    sse_resp, events = await _read_sse(c, f"/api/v1/workbench/order-loop/{run_id}/stream", hdrs)
    assert sse_resp.status_code == 200
    assert sse_resp.headers["content-type"].startswith("text/event-stream")
    assert events[-1][0] == "end"
    final = events[-1][1]
    assert final["state"] == "PASSED"
    assert final["order"]["state"] == "CANCELLED"
    assert final["order"]["filled_qty"] == 0
    assert final["tag_check"] is not None and final["tag_check"]["equal"] is True
    assert set(final["tag_check"].keys()) == {
        "broker_tag",
        "echoed_remark",
        "length_ok",
        "checksum_ok",
        "equal",
        "broker_order_id",
        "segments",
    }

    stages = final["stages"]
    assert len(stages) == 6
    assert all(s["status"] == "DONE" for s in stages)
    at_list = [s["at_us"] for s in stages]
    assert all(t is not None for t in at_list)
    assert at_list == sorted(at_list), f"stage timestamps not monotonic: {at_list}"


# ---- T-WEB-05: Order Loop Safety Guards, Mutex, Sync Risk Reject, Alt Price, Tag Fail ----


async def test_web_05_order_loop_safety_mutex_tag_fail_and_idempotent_cancel(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers

    pre = (
        await c.get(
            "/api/v1/workbench/order-loop/prefill",
            params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
            headers=hdrs,
        )
    ).json()
    assert pre["ok"] is True

    # 1) Guard & param failures -> 422 with guards
    bad_payloads = [
        {
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": 100,
            "price_e4": pre["up_limit_e4"] + 100,
            "auto_cancel": True,
            "cancel_delay_ms": 50,
            "confirm": "htsc_stock_01",
        },
        {
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": 200,  # != lot_qty 100
            "price_e4": pre["price_e4"],
            "auto_cancel": True,
            "cancel_delay_ms": 50,
            "confirm": "htsc_stock_01",
        },
        {
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "MARGIN_BUY",  # invalid on STOCK
            "qty": 100,
            "price_e4": pre["price_e4"],
            "auto_cancel": True,
            "cancel_delay_ms": 50,
            "confirm": "htsc_stock_01",
        },
        {
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": 100,
            "price_e4": pre["price_e4"],
            "auto_cancel": True,
            "cancel_delay_ms": 50,
            "confirm": "wrong_account",
        },
    ]
    for bad in bad_payloads:
        r_bad = await c.post("/api/v1/workbench/order-loop", headers=hdrs, json=bad)
        assert r_bad.status_code == 422
        err = r_bad.json()["error"]
        assert err["code"] == "E_INVALID_PARAM"
        assert isinstance(err["data"]["guards"], list) and len(err["data"]["guards"]) == 7

    # 2) Concurrent double start -> exactly one 201 and one 429, passorder called only once!
    calls_before = len(wb_env.be.passorder_calls)
    good_req = {
        "account_id": "htsc_stock_01",
        "symbol": "510300.SH",
        "biz": "BUY",
        "qty": 100,
        "price_e4": pre["price_e4"],
        "auto_cancel": True,
        "cancel_delay_ms": 80,
        "confirm": "htsc_stock_01",
    }
    r1, r2 = await asyncio.gather(
        c.post("/api/v1/workbench/order-loop", headers=hdrs, json=good_req),
        c.post("/api/v1/workbench/order-loop", headers=hdrs, json=good_req),
    )
    codes = sorted([r1.status_code, r2.status_code])
    assert codes == [201, 429]
    win_resp = r1 if r1.status_code == 201 else r2
    lose_resp = r2 if r1.status_code == 201 else r1
    assert lose_resp.json()["error"]["code"] == "E_BUSY"
    win_id = win_resp.json()["run_id"]
    _, evs_win = await _read_sse(c, f"/api/v1/workbench/order-loop/{win_id}/stream", hdrs)
    assert evs_win[-1][1]["state"] == "PASSED"
    assert len(wb_env.be.passorder_calls) == calls_before + 1

    # Idempotent /cancel on already-finished run -> 202 without error
    r_can_done = await c.post(f"/api/v1/workbench/order-loop/{win_id}/cancel", headers=hdrs, json={})
    assert r_can_done.status_code == 202
    assert r_can_done.json()["state"] == "PASSED"

    # 3) Mutual exclusion: Bench RUNNING blocks OrderLoop (429), and OrderLoop RUNNING blocks Bench (429)
    r_b = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 50},
    )
    assert r_b.status_code == 202
    bid = r_b.json()["bench_id"]
    r_ol_busy = await c.post("/api/v1/workbench/order-loop", headers=hdrs, json=good_req)
    assert r_ol_busy.status_code == 429 and r_ol_busy.json()["error"]["code"] == "E_BUSY"
    r_ab = await c.post(f"/api/v1/workbench/bench/{bid}/abort", headers=hdrs, json={})
    assert r_ab.status_code == 202 and r_ab.json()["state"] == "ABORTED"

    r_ol_hold = await c.post(
        "/api/v1/workbench/order-loop",
        headers=hdrs,
        json={**good_req, "auto_cancel": False},
    )
    assert r_ol_hold.status_code == 201
    hold_id = r_ol_hold.json()["run_id"]
    r_b_busy = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 0},
    )
    assert r_b_busy.status_code == 429 and r_b_busy.json()["error"]["code"] == "E_BUSY"
    await c.post(f"/api/v1/workbench/order-loop/{hold_id}/cancel", headers=hdrs, json={})
    _, evs_hold = await _read_sse(c, f"/api/v1/workbench/order-loop/{hold_id}/stream", hdrs)
    assert evs_hold[-1][1]["state"] == "PASSED"

    # 4) Truncated broker query remark -> TAG_VERIFIED=FAILED, yet CANCELLED=DONE!
    orig_get_td = wb_env.be.get_trade_detail_data

    def _trunc_order_query(baid: str, atype: str, dtype: str) -> Any:
        rows = orig_get_td(baid, atype, dtype)
        if dtype == "ORDER" and rows:
            for obj in rows:
                rem = getattr(obj, "m_strRemark", "")
                if isinstance(rem, str) and len(rem) > 8:
                    setattr(obj, "m_strRemark", rem[:8])
        return rows

    wb_env.be.get_trade_detail_data = _trunc_order_query  # type: ignore[method-assign]
    try:
        r_tag = await c.post("/api/v1/workbench/order-loop", headers=hdrs, json=good_req)
        assert r_tag.status_code == 201
        tid = r_tag.json()["run_id"]
        _, evs_tag = await _read_sse(c, f"/api/v1/workbench/order-loop/{tid}/stream", hdrs)
        fin_tag = evs_tag[-1][1]
        assert fin_tag["state"] == "FAILED"
        st_map = {s["stage"]: s["status"] for s in fin_tag["stages"]}
        assert st_map["TAG_VERIFIED"] == "FAILED"
        assert st_map["CANCEL_SENT"] == "DONE"
        assert st_map["CANCELLED"] == "DONE"
        assert fin_tag["tag_check"]["equal"] is False
        assert fin_tag["tag_check"]["length_ok"] is False
    finally:
        wb_env.be.get_trade_detail_data = orig_get_td  # type: ignore[method-assign]


async def test_web_05_sync_price_band_rejection_and_alt_price_pass(tmp_path: Path) -> None:
    """T-WEB-05 (P0-2 & P0-3): max_price_deviation_bp=500 rejects down_limit+tick synchronously
    (201 FAILED, PERSISTED=FAILED, others SKIPPED), while alt_price_e4 PASSES."""
    svc = await GatewayService.start(
        make_web_gw_cfg(tmp_path / "band.db", max_price_deviation_bp=500),
        auth_fail_delay_range=(0.0, 0.01),
    )
    rt, be = start_demo_agent(svc.bound_addresses[0])
    try:
        await wait_until(
            lambda: all(a.readiness is AccountReadiness.READY for a in svc.accounts_overview(WORKBENCH_CALLER)),
            timeout=10.0,
        )
        app = create_app(svc, token=WEB_TOKEN, static_dir=tmp_path / "no_dist")
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
                pre = (
                    await c.get(
                        "/api/v1/workbench/order-loop/prefill",
                        params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
                        headers=hdrs,
                    )
                ).json()
                assert pre["ok"] is True
                assert pre["price_e4"] is not None and pre["alt_price_e4"] is not None

                # Default price (down_limit + 1 tick, ~-10% from last) -> sync E_RISK_PRICE_BAND
                r_rej = await c.post(
                    "/api/v1/workbench/order-loop",
                    headers=hdrs,
                    json={
                        "account_id": "htsc_stock_01",
                        "symbol": "510300.SH",
                        "biz": "BUY",
                        "qty": pre["lot_qty"],
                        "price_e4": pre["price_e4"],
                        "auto_cancel": True,
                        "cancel_delay_ms": 50,
                        "confirm": "htsc_stock_01",
                    },
                )
                assert r_rej.status_code == 201
                rej = r_rej.json()
                assert rej["state"] == "FAILED"
                assert rej["error"]["code"] == "E_RISK_PRICE_BAND"
                st_map = {s["stage"]: s["status"] for s in rej["stages"]}
                assert st_map["PERSISTED"] == "FAILED"
                for rest in ("SUBMITTED", "ACCEPTED", "TAG_VERIFIED", "CANCEL_SENT", "CANCELLED"):
                    assert st_map[rest] == "SKIPPED"
                assert all(not s["implied"] for s in rej["stages"])

                # Switch to alt_price_e4 (bid1 - 3%, within 5% band & <= 98% bid1) -> PASSED!
                r_alt = await c.post(
                    "/api/v1/workbench/order-loop",
                    headers=hdrs,
                    json={
                        "account_id": "htsc_stock_01",
                        "symbol": "510300.SH",
                        "biz": "BUY",
                        "qty": pre["lot_qty"],
                        "price_e4": pre["alt_price_e4"],
                        "auto_cancel": True,
                        "cancel_delay_ms": 50,
                        "confirm": "htsc_stock_01",
                    },
                )
                assert r_alt.status_code == 201
                alt_id = r_alt.json()["run_id"]
                _, evs_alt = await _read_sse(c, f"/api/v1/workbench/order-loop/{alt_id}/stream", hdrs)
                assert evs_alt[-1][1]["state"] == "PASSED"
    finally:
        await asyncio.to_thread(stop_demo_agent, rt, be)
        await svc.stop()


# ---- T-WEB-06: Cleanup Only Cancels wb_probe Orders ----


async def test_web_06_cleanup_only_cancels_wb_probe(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers
    ctx = CallerContext.internal("alpha-test")

    pre = (
        await c.get(
            "/api/v1/workbench/order-loop/prefill",
            params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
            headers=hdrs,
        )
    ).json()

    # Place a resting order under strategy "alpha1"
    r_alpha = await wb_env.svc.place_order(
        ctx,
        PlaceOrderCmd(
            "alpha1",
            "cid-alpha-keep",
            "htsc_stock_01",
            OrderBiz.BUY,
            "510300.SH",
            qty=100,
            price_type=PriceType.LIMIT,
            price_e4=pre["price_e4"],
        ),
    )
    alpha_uid = r_alpha.order.order_uid
    await wait_until(
        lambda: wb_env.svc.get_order.__name__ != ""
        and any(o["remark"] == r_alpha.order.broker_tag for o in _mock_orders(wb_env)),
        timeout=5.0,
    )
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        st_alpha = (await wb_env.svc.get_order(ctx, alpha_uid)).state
        assert not st_alpha.is_terminal, f"alpha order unexpectedly terminal: {st_alpha}"
        if st_alpha is OrderState.ACCEPTED:
            break
        await asyncio.sleep(0.02)
    assert (await wb_env.svc.get_order(ctx, alpha_uid)).state is OrderState.ACCEPTED

    # Start a resting wb_probe order (auto_cancel=False)
    r_wb = await c.post(
        "/api/v1/workbench/order-loop",
        headers=hdrs,
        json={
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": 100,
            "price_e4": pre["price_e4"],
            "auto_cancel": False,
            "cancel_delay_ms": 0,
            "confirm": "htsc_stock_01",
        },
    )
    assert r_wb.status_code == 201
    wb_uid = r_wb.json()["order_uid"]
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        st_wb = (await wb_env.svc.get_order(ctx, wb_uid)).state
        assert not st_wb.is_terminal, f"wb_probe order unexpectedly terminal: {st_wb}"
        if st_wb is OrderState.ACCEPTED:
            break
        await asyncio.sleep(0.02)
    assert (await wb_env.svc.get_order(ctx, wb_uid)).state is OrderState.ACCEPTED

    # Cleanup MUST cancel wb_probe order and leave alpha1 untouched
    r_cln = await c.post("/api/v1/workbench/cleanup", headers=hdrs, json={"account_id": "htsc_stock_01"})
    assert r_cln.status_code == 200
    cln = r_cln.json()
    assert set(cln.keys()) == {"strategy_id", "cancelled", "skipped"}
    assert cln["strategy_id"] == "wb_probe"
    assert [x["order_uid"] for x in cln["cancelled"]] == [wb_uid]

    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        if (await wb_env.svc.get_order(ctx, wb_uid)).state is OrderState.CANCELLED:
            break
        await asyncio.sleep(0.02)
    assert (await wb_env.svc.get_order(ctx, wb_uid)).state is OrderState.CANCELLED
    assert (await wb_env.svc.get_order(ctx, alpha_uid)).state is OrderState.ACCEPTED


def _mock_orders(wb_env: WorkbenchEnv) -> list[dict[str, Any]]:
    raw = wb_env.be.get_trade_detail_data("8880001", "STOCK", "ORDER")
    return [{"remark": getattr(o, "m_strRemark", "")} for o in raw]


# ---- T-WEB-07 & T-WEB-08: Benchmark DONE, Mutex, Mid-Run SSE Reset Snapshot, and Abort ----


async def test_web_07_and_08_bench_lifecycle_sse_reset_and_abort(wb_env: WorkbenchEnv) -> None:
    c = wb_env.client
    hdrs = wb_env.auth_headers

    # 1) Normal sys.ping warmup=2 rounds=20 -> DONE with 20 samples & exact keys
    r_s = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 2, "rounds": 20, "interval_ms": 0},
    )
    assert r_s.status_code == 202
    bid = r_s.json()["bench_id"]
    sse_resp, evs = await _read_sse(c, f"/api/v1/workbench/bench/{bid}/stream", hdrs)
    assert sse_resp.status_code == 200
    assert sse_resp.headers["content-type"].startswith("text/event-stream")
    assert evs[-1][0] == "end"
    fin = evs[-1][1]
    assert set(fin.keys()) == {
        "bench_id",
        "state",
        "target",
        "agent_id",
        "account_id",
        "symbol",
        "warmup",
        "rounds",
        "interval_ms",
        "started_us",
        "ended_us",
        "wall_us",
        "samples_us",
        "errors",
        "error_count",
        "stats",
        "hb_before",
        "hb_after",
        "hb_after_fresh",
        "hb_peak",
    }
    assert fin["state"] == "DONE"
    assert len(fin["samples_us"]) == 20
    assert fin["stats"] is not None
    assert set(fin["stats"].keys()) == {
        "n",
        "min_us",
        "avg_us",
        "p50_us",
        "p90_us",
        "p95_us",
        "p99_us",
        "max_us",
        "stddev_us",
        "ops_per_s",
    }
    assert fin["stats"]["n"] == 20

    # 2) Slow bench: verify concurrent 429, mid-run SSE first frame reset=True with full samples, and fast abort
    r_slow = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 40},
    )
    assert r_slow.status_code == 202
    slow_id = r_slow.json()["bench_id"]

    # Concurrent second bench -> 429 E_BUSY
    r_dup = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 0},
    )
    assert r_dup.status_code == 429 and r_dup.json()["error"]["code"] == "E_BUSY"

    # Wait until at least 3 samples have been collected, then attach a new SSE subscriber
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        cur = (await c.get(f"/api/v1/workbench/bench/{slow_id}", headers=hdrs)).json()
        if len(cur["samples_us"]) >= 3:
            break
        await asyncio.sleep(0.02)

    first_frame: tuple[str, dict[str, Any]] | None = None
    async with c.stream("GET", f"/api/v1/workbench/bench/{slow_id}/stream", headers=hdrs) as stream_resp:
        assert stream_resp.status_code == 200
        buf = ""
        async for chunk in stream_resp.aiter_text():
            buf += chunk
            parsed = _parse_sse_text(buf)
            if parsed:
                first_frame = parsed[0]
                break
    assert first_frame is not None
    ev_name, prog = first_frame
    assert ev_name == "progress"
    assert set(prog.keys()) == {
        "bench_id",
        "phase",
        "done",
        "total",
        "reset",
        "new_samples_us",
        "error_count",
    }
    assert prog["reset"] is True
    assert prog["phase"] == "MEASURE"
    assert len(prog["new_samples_us"]) == prog["done"]
    assert prog["done"] >= 3

    # 3) Start a fresh slow bench and abort mid-run -> ABORTED within 500ms
    r_ab_start = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 50, "interval_ms": 50},
    )
    assert r_ab_start.status_code == 202
    ab_id = r_ab_start.json()["bench_id"]
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        cur = (await c.get(f"/api/v1/workbench/bench/{ab_id}", headers=hdrs)).json()
        if len(cur["samples_us"]) >= 2:
            break
        await asyncio.sleep(0.02)

    t_ab = time.perf_counter()
    r_ab = await c.post(f"/api/v1/workbench/bench/{ab_id}/abort", headers=hdrs, json={})
    dt_ab = time.perf_counter() - t_ab
    assert r_ab.status_code == 202
    ab_view = r_ab.json()
    assert ab_view["state"] == "ABORTED"
    assert ab_view["hb_after_fresh"] is False
    assert len(ab_view["samples_us"]) >= 2
    assert ab_view["stats"] is not None and ab_view["stats"]["n"] == len(ab_view["samples_us"])
    assert dt_ab < 0.5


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


# ---- Opus Phase 2A Review Regressions (P1-1, P1-2, P2-1..4, P2-6..9) ----


async def test_p1_1_order_loop_safety_cancel_on_verify_tag_exception(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-1: If observer raises an unexpected error (e.g. in _verify_tag), resting order MUST still be cancelled."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    pre = (
        await c.get(
            "/api/v1/workbench/order-loop/prefill",
            params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
            headers=hdrs,
        )
    ).json()

    async def _boom(_run: Any) -> None:
        raise RuntimeError("simulated _verify_tag crash")

    monkeypatch.setattr(wb_env.app.state.order_loops, "_verify_tag", _boom)

    r_start = await c.post(
        "/api/v1/workbench/order-loop",
        headers=hdrs,
        json={
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": pre["lot_qty"],
            "price_e4": pre["price_e4"],
            "auto_cancel": False,
            "cancel_delay_ms": 0,
            "confirm": "htsc_stock_01",
        },
    )
    assert r_start.status_code == 201
    run_id = r_start.json()["run_id"]
    order_uid = r_start.json()["order_uid"]

    _, evs = await _read_sse(c, f"/api/v1/workbench/order-loop/{run_id}/stream", hdrs)
    fin = evs[-1][1]
    assert fin["state"] == "FAILED"
    assert fin["error"]["code"] == "E_INTERNAL"
    st_map = {s["stage"]: s["status"] for s in fin["stages"]}
    assert st_map["CANCEL_SENT"] == "DONE"

    # Wait for broker to confirm cancellation of the resting wb_probe order
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        snap = await wb_env.svc.get_order(WORKBENCH_CALLER, order_uid)
        if snap.state is OrderState.CANCELLED:
            break
        await asyncio.sleep(0.02)
    assert (await wb_env.svc.get_order(WORKBENCH_CALLER, order_uid)).state is OrderState.CANCELLED


async def test_p1_1_order_loop_safety_cancel_on_shutdown_and_stream_eof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-1: Lifespan shutdown (CancelledError) and unexpected event-stream EOF must safety-cancel live orders."""
    svc = await GatewayService.start(make_web_gw_cfg(tmp_path / "p1_1.db"), auth_fail_delay_range=(0.0, 0.01))
    rt, be = start_demo_agent(svc.bound_addresses[0])
    try:
        await wait_until(
            lambda: all(a.readiness is AccountReadiness.READY for a in svc.accounts_overview(WORKBENCH_CALLER)),
            timeout=10.0,
        )
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}

        # Case A: Lifespan shutdown cancels an active auto_cancel=False order loop
        app1 = create_app(svc, token=WEB_TOKEN, static_dir=tmp_path / "no_dist")
        uid_shutdown: int = 0
        async with app1.router.lifespan_context(app1):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app1), base_url="http://test") as c1:
                pre = (
                    await c1.get(
                        "/api/v1/workbench/order-loop/prefill",
                        params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
                        headers=hdrs,
                    )
                ).json()
                r_start = await c1.post(
                    "/api/v1/workbench/order-loop",
                    headers=hdrs,
                    json={
                        "account_id": "htsc_stock_01",
                        "symbol": "510300.SH",
                        "biz": "BUY",
                        "qty": pre["lot_qty"],
                        "price_e4": pre["price_e4"],
                        "auto_cancel": False,
                        "cancel_delay_ms": 0,
                        "confirm": "htsc_stock_01",
                    },
                )
                assert r_start.status_code == 201
                uid_shutdown = r_start.json()["order_uid"]
                deadline = time.perf_counter() + 5.0
                while time.perf_counter() < deadline:
                    if (await svc.get_order(WORKBENCH_CALLER, uid_shutdown)).state is OrderState.ACCEPTED:
                        break
                    await asyncio.sleep(0.02)
                assert (await svc.get_order(WORKBENCH_CALLER, uid_shutdown)).state is OrderState.ACCEPTED
        # After lifespan exit, safety cancel MUST cancel the resting order
        deadline = time.perf_counter() + 5.0
        while time.perf_counter() < deadline:
            if (await svc.get_order(WORKBENCH_CALLER, uid_shutdown)).state is OrderState.CANCELLED:
                break
            await asyncio.sleep(0.02)
        assert (await svc.get_order(WORKBENCH_CALLER, uid_shutdown)).state is OrderState.CANCELLED

        # Case B: Event stream ends early (StopAsyncIteration) -> FAILED + safety cancel (not stuck RUNNING)
        orig_stream = svc.stream_events

        def _short_stream(ctx: Any, account_id: str, *, after_seq: int = 0) -> Any:
            async def _gen() -> Any:
                async for item in orig_stream(ctx, account_id, after_seq=after_seq):
                    yield item
                    payload = getattr(item, "payload", None)
                    if getattr(payload, "state", None) is OrderState.ACCEPTED:
                        return

            return _gen()

        monkeypatch.setattr(svc, "stream_events", _short_stream)
        app2 = create_app(svc, token=WEB_TOKEN, static_dir=tmp_path / "no_dist")
        async with app2.router.lifespan_context(app2):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2), base_url="http://test") as c2:
                r_eof = await c2.post(
                    "/api/v1/workbench/order-loop",
                    headers=hdrs,
                    json={
                        "account_id": "htsc_stock_01",
                        "symbol": "510300.SH",
                        "biz": "BUY",
                        "qty": pre["lot_qty"],
                        "price_e4": pre["price_e4"],
                        "auto_cancel": False,
                        "cancel_delay_ms": 0,
                        "confirm": "htsc_stock_01",
                    },
                )
                assert r_eof.status_code == 201
                eof_id = r_eof.json()["run_id"]
                eof_uid = r_eof.json()["order_uid"]
                _, evs_eof = await _read_sse(c2, f"/api/v1/workbench/order-loop/{eof_id}/stream", hdrs)
                assert evs_eof[-1][0] == "end"
                assert evs_eof[-1][1]["state"] == "FAILED"
                assert evs_eof[-1][1]["error"]["msg"] == "事件流中断"
                deadline = time.perf_counter() + 5.0
                while time.perf_counter() < deadline:
                    if (await svc.get_order(WORKBENCH_CALLER, eof_uid)).state is OrderState.CANCELLED:
                        break
                    await asyncio.sleep(0.02)
                assert (await svc.get_order(WORKBENCH_CALLER, eof_uid)).state is OrderState.CANCELLED
    finally:
        await asyncio.to_thread(stop_demo_agent, rt, be)
        await svc.stop()


async def test_p1_2_web_stop_exits_promptly_with_active_sse_slow_bench(tmp_path: Path) -> None:
    """P1-2: WebHandle.stop() must complete in <=5s even while a real TCP SSE client follows a slow benchmark."""
    svc = await GatewayService.start(make_web_gw_cfg(tmp_path / "p1_2.db"), auth_fail_delay_range=(0.0, 0.01))
    rt, be = start_demo_agent(svc.bound_addresses[0])
    web = None
    try:
        await wait_until(
            lambda: all(a.readiness is AccountReadiness.READY for a in svc.accounts_overview(WORKBENCH_CALLER)),
            timeout=10.0,
        )
        web = await serve_web(svc, host="127.0.0.1", port=0, token=WEB_TOKEN, static_dir=tmp_path / "no_dist")
        base_url = f"http://{web.host}:{web.port}"
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}

        async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as client:
            r_start = await client.post(
                "/api/v1/workbench/bench",
                headers=hdrs,
                json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 50, "interval_ms": 1000},
            )
            assert r_start.status_code == 202
            bid = r_start.json()["bench_id"]

            sse_connected = asyncio.Event()
            received: list[tuple[str, dict[str, Any]]] = []

            async def _follow_sse() -> None:
                async with client.stream("GET", f"/api/v1/workbench/bench/{bid}/stream", headers=hdrs) as resp:
                    assert resp.status_code == 200
                    buf = ""
                    async for chunk in resp.aiter_text():
                        buf += chunk
                        while "\n\n" in buf:
                            frame, buf = buf.split("\n\n", 1)
                            parsed = _parse_sse_text(frame + "\n\n")
                            for ev in parsed:
                                received.append(ev)
                                sse_connected.set()

            sse_task = asyncio.create_task(_follow_sse())
            await asyncio.wait_for(sse_connected.wait(), timeout=5.0)

            t0 = time.perf_counter()
            await asyncio.wait_for(web.stop(), timeout=5.0)
            elapsed = time.perf_counter() - t0
            web = None
            await asyncio.wait_for(sse_task, timeout=5.0)

            assert elapsed <= 5.0
            assert any(name == "end" and payload["state"] == "ABORTED" for name, payload in received)
    finally:
        if web is not None:
            await web.stop()
        await asyncio.to_thread(stop_demo_agent, rt, be)
        await svc.stop()


async def test_p2_1_bench_sse_mid_run_attach_zero_duplicate_samples(wb_env: WorkbenchEnv) -> None:
    """P2-1: Mid-run SSE subscribers (solo and concurrent) must match server samples with zero duplicates."""
    c = wb_env.client
    hdrs = wb_env.auth_headers

    r_start = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 50, "interval_ms": 15},
    )
    assert r_start.status_code == 202
    bid = r_start.json()["bench_id"]

    async def _collect_after(threshold: int) -> tuple[list[int], dict[str, Any]]:
        deadline = time.perf_counter() + 5.0
        while time.perf_counter() < deadline:
            cur = (await c.get(f"/api/v1/workbench/bench/{bid}", headers=hdrs)).json()
            if len(cur["samples_us"]) >= threshold:
                break
            await asyncio.sleep(0.01)
        _, evs = await _read_sse(c, f"/api/v1/workbench/bench/{bid}/stream", hdrs)
        buf: list[int] = []
        fin: dict[str, Any] | None = None
        for ev_name, payload in evs:
            if ev_name == "progress":
                if payload["reset"]:
                    buf = list(payload["new_samples_us"])
                else:
                    buf.extend(payload["new_samples_us"])
            elif ev_name == "end":
                fin = payload
        assert fin is not None
        return buf, fin

    (buf1, fin1), (buf2, fin2) = await asyncio.gather(_collect_after(3), _collect_after(17))
    assert fin1["state"] == "DONE" and fin2["state"] == "DONE"
    assert len(fin1["samples_us"]) == 50
    assert buf1 == fin1["samples_us"]
    assert buf2 == fin2["samples_us"]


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


async def test_p2_3_cancel_endpoint_returns_error_envelope_and_auto_cancel_retries(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2-3: /cancel propagates non-terminal GatewayError envelope; auto-cancel retries cleanly with error=None."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    pre = (
        await c.get(
            "/api/v1/workbench/order-loop/prefill",
            params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
            headers=hdrs,
        )
    ).json()

    orig_cancel = wb_env.svc.cancel_order
    fail_once = True

    async def _flaky_cancel(*args: Any, **kwargs: Any) -> Any:
        nonlocal fail_once
        if fail_once:
            fail_once = False
            raise GatewayError(E_RISK_CANCEL_RATE, "cancel rate limited")
        return await orig_cancel(*args, **kwargs)

    # Case A: Manual /cancel returns 429 JSON error envelope on non-terminal error, then succeeds on retry
    monkeypatch.setattr(wb_env.svc, "cancel_order", _flaky_cancel)
    r_hold = await c.post(
        "/api/v1/workbench/order-loop",
        headers=hdrs,
        json={
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": pre["lot_qty"],
            "price_e4": pre["price_e4"],
            "auto_cancel": False,
            "cancel_delay_ms": 0,
            "confirm": "htsc_stock_01",
        },
    )
    assert r_hold.status_code == 201
    hold_id = r_hold.json()["run_id"]
    hold_uid = r_hold.json()["order_uid"]
    deadline = time.perf_counter() + 5.0
    while time.perf_counter() < deadline:
        if (await wb_env.svc.get_order(WORKBENCH_CALLER, hold_uid)).state is OrderState.ACCEPTED:
            break
        await asyncio.sleep(0.02)

    r_can_err = await c.post(f"/api/v1/workbench/order-loop/{hold_id}/cancel", headers=hdrs, json={})
    assert r_can_err.status_code == 429
    assert r_can_err.json()["error"]["code"] == E_RISK_CANCEL_RATE
    cur_view = (await c.get(f"/api/v1/workbench/order-loop/{hold_id}", headers=hdrs)).json()
    assert {s["stage"]: s["status"] for s in cur_view["stages"]}["CANCEL_SENT"] == "PENDING"

    r_can_ok = await c.post(f"/api/v1/workbench/order-loop/{hold_id}/cancel", headers=hdrs, json={})
    assert r_can_ok.status_code == 202
    _, evs_hold = await _read_sse(c, f"/api/v1/workbench/order-loop/{hold_id}/stream", hdrs)
    assert evs_hold[-1][1]["state"] == "PASSED"
    assert evs_hold[-1][1]["error"] is None

    # Case B: Auto-cancel transient failure retries and ends PASSED with error=None
    fail_once = True
    r_auto = await c.post(
        "/api/v1/workbench/order-loop",
        headers=hdrs,
        json={
            "account_id": "htsc_stock_01",
            "symbol": "510300.SH",
            "biz": "BUY",
            "qty": pre["lot_qty"],
            "price_e4": pre["price_e4"],
            "auto_cancel": True,
            "cancel_delay_ms": 20,
            "confirm": "htsc_stock_01",
        },
    )
    assert r_auto.status_code == 201
    auto_id = r_auto.json()["run_id"]
    _, evs_auto = await _read_sse(c, f"/api/v1/workbench/order-loop/{auto_id}/stream", hdrs)
    fin_auto = evs_auto[-1][1]
    assert fin_auto["state"] == "PASSED"
    assert fin_auto["error"] is None


async def test_p2_4_bench_abort_during_hb_after_preserves_wall_us(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2-4: Aborting during the hb_after wait window must NOT recompute wall_us with the wait duration."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    in_hb_after = asyncio.Event()
    captured_wall_us: list[int | None] = []

    async def _slow_hb_after(run: Any, *, wait_fresh: bool) -> None:
        captured_wall_us.append(run.wall_us)
        in_hb_after.set()
        await asyncio.sleep(2.0)

    monkeypatch.setattr(wb_env.app.state.benches, "_capture_hb_after", _slow_hb_after)

    r_s = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={"target": "sys.ping", "agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 0},
    )
    assert r_s.status_code == 202
    bid = r_s.json()["bench_id"]

    await asyncio.wait_for(in_hb_after.wait(), timeout=5.0)
    await asyncio.sleep(0.25)
    r_ab = await c.post(f"/api/v1/workbench/bench/{bid}/abort", headers=hdrs, json={})
    assert r_ab.status_code == 202
    ab = r_ab.json()
    assert ab["state"] == "ABORTED"
    assert len(captured_wall_us) == 1 and captured_wall_us[0] is not None
    assert ab["wall_us"] == captured_wall_us[0]


async def test_p2_6_temp_quote_subscriptions_unsubscribed_after_probe_and_bench(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P2-6: quote_snapshot probe and lvc_snapshot benchmark must release temporary quote subscriptions."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    unsub_calls: list[list[str]] = []
    orig_unsub = wb_env.svc.unsubscribe_quotes

    async def _spy_unsub(ctx: Any, symbols: list[str], *args: Any, **kwargs: Any) -> list[str]:
        unsub_calls.append(list(symbols))
        return await orig_unsub(ctx, symbols, *args, **kwargs)

    monkeypatch.setattr(wb_env.svc, "unsubscribe_quotes", _spy_unsub)

    r_probe = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "quote_snapshot", "agent_id": "htsc-01", "symbol": "510300.SH"},
    )
    assert r_probe.status_code == 200 and r_probe.json()["status"] == "OK"
    assert ["510300.SH"] in unsub_calls

    unsub_calls.clear()
    r_bench = await c.post(
        "/api/v1/workbench/bench",
        headers=hdrs,
        json={
            "target": "lvc_snapshot",
            "agent_id": "htsc-01",
            "symbol": "510300.SH",
            "warmup": 0,
            "rounds": 20,
            "interval_ms": 0,
        },
    )
    assert r_bench.status_code == 202
    bid = r_bench.json()["bench_id"]
    _, evs = await _read_sse(c, f"/api/v1/workbench/bench/{bid}/stream", hdrs)
    assert evs[-1][1]["state"] == "DONE"
    assert ["510300.SH"] in unsub_calls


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
        mode="direct",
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
        mode="direct",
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


def test_p2_7_demo_static_dir_defaults_to_none() -> None:
    """P2-7: tools/run_workbench_demo.py --static-dir must default to None so REPO_ROOT/web/dist fallback works."""
    from tools import run_workbench_demo

    parsed = run_workbench_demo._parse_args([])
    assert parsed.static_dir is None
    assert (run_workbench_demo.REPO_ROOT / "web" / "dist").name == "dist"


async def test_post_eod_startup_does_not_expire_fresh_order_loop(tmp_path: Path) -> None:
    """Regression: starting GatewayService after recon.eod_time (15:40 CST) must not expire fresh orders."""
    from datetime import datetime, timedelta, timezone

    from qmt_gateway.clock import FakeClock

    post_eod_dt = datetime(2026, 12, 2, 16, 5, 0, tzinfo=timezone(timedelta(hours=8)))
    clock = FakeClock(now_us=int(post_eod_dt.timestamp() * 1_000_000))
    svc = await GatewayService.start(
        make_web_gw_cfg(tmp_path / "post_eod.db"),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
    )
    rt, be = start_demo_agent(svc.bound_addresses[0])
    try:
        await wait_until(
            lambda: all(a.readiness is AccountReadiness.READY for a in svc.accounts_overview(WORKBENCH_CALLER)),
            timeout=10.0,
        )
        app = create_app(svc, token=WEB_TOKEN, static_dir=tmp_path / "no_dist")
        hdrs = {"Authorization": f"Bearer {WEB_TOKEN}"}
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
                pre = (
                    await c.get(
                        "/api/v1/workbench/order-loop/prefill",
                        params={"account_id": "htsc_stock_01", "symbol": "510300.SH"},
                        headers=hdrs,
                    )
                ).json()
                # Hold order > 150ms across ticker cycles while wall time is 16:05 (> 15:40 eod_time)
                r_start = await c.post(
                    "/api/v1/workbench/order-loop",
                    headers=hdrs,
                    json={
                        "account_id": "htsc_stock_01",
                        "symbol": "510300.SH",
                        "biz": "BUY",
                        "qty": pre["lot_qty"],
                        "price_e4": pre["price_e4"],
                        "auto_cancel": True,
                        "cancel_delay_ms": 180,
                        "confirm": "htsc_stock_01",
                    },
                )
                assert r_start.status_code == 201
                run_id = r_start.json()["run_id"]
                _, evs = await _read_sse(c, f"/api/v1/workbench/order-loop/{run_id}/stream", hdrs)
                assert evs[-1][1]["state"] == "PASSED"
    finally:
        await asyncio.to_thread(stop_demo_agent, rt, be)
        await svc.stop()


async def test_p2b_review_stale_quote_probe_old_agent_skip_and_date_range_422(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Carbon P1-3, Opus P2-15, Carbon P2-5.5b: stale LVC prefill, old-agent 2B SKIP, >3660d 422."""
    c = wb_env.client
    hdrs = wb_env.auth_headers

    # 1) Carbon P1-3: 2nd quote_snapshot run with stale LVC & no push ticks succeeds immediately via prefill
    r1 = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "quote_snapshot", "agent_id": "htsc-01", "symbol": "510300.SH"},
    )
    assert r1.status_code == 200 and r1.json()["status"] == "OK"
    assert "510300.SH" in wb_env.svc._app.quotes.lvc
    wb_env.svc._app.quotes.lvc["510300.SH"].stale = True

    t0 = time.perf_counter()
    r2 = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "quote_snapshot", "agent_id": "htsc-01", "symbol": "510300.SH"},
    )
    elapsed_s = time.perf_counter() - t0
    assert r2.status_code == 200 and r2.json()["status"] == "OK"
    assert elapsed_s < 2.0
    assert any(s["name"] == "prefill" for s in r2.json()["steps"])

    # 2) Carbon P2-5.5b: >3660-day range returns HTTP 422 on divid_factors, trading_dates, download_history
    for probe_id, extra in (
        ("divid_factors", {"symbol": "510300.SH", "params": {"start_date": "20100101", "end_date": "20261202"}}),
        ("trading_dates", {"params": {"market": "SH", "start_date": "20100101", "end_date": "20261202"}}),
        (
            "download_history",
            {"symbol": "510300.SH", "params": {"period": "1d", "start_date": "20100101", "end_date": "20261202"}},
        ),
    ):
        resp_422 = await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={"probe": probe_id, "agent_id": "htsc-01", **extra},
        )
        assert resp_422.status_code == 422, f"{probe_id} expected 422, got {resp_422.status_code}"
        assert resp_422.json()["error"]["code"] == "E_INVALID_PARAM"

    # 3) Opus P2-15: E_METHOD_NOT_FOUND from older Agent maps to SKIP for 2B probes (not FAIL)
    async def _raise_not_found(*args: Any, **kwargs: Any) -> Any:
        raise GatewayError(E_METHOD_NOT_FOUND, "old agent method not found")

    monkeypatch.setattr(wb_env.svc, "diag_rpc", _raise_not_found)
    r_skip = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "sys.logs", "agent_id": "htsc-01"},
    )
    assert r_skip.status_code == 200
    assert r_skip.json()["status"] == "SKIP"
    assert r_skip.json()["error"]["code"] == E_METHOD_NOT_FOUND

    # Phase 1 probe still maps E_METHOD_NOT_FOUND to FAIL
    r_fail = await c.post(
        "/api/v1/workbench/probe",
        headers=hdrs,
        json={"probe": "sys.ping", "agent_id": "htsc-01"},
    )
    assert r_fail.status_code == 200
    assert r_fail.json()["status"] == "FAIL"



# ---- Stage-2 (#9): bench targets & K-line probe range params ----


async def test_s2_bench_new_targets(wb_env: WorkbenchEnv) -> None:
    """T-P2B-24: bench query_positions / query_trades (account) and get_market_data (symbol, 1d x 120)."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    for extra in (
        {"target": "query_positions", "account_id": "htsc_stock_01"},
        {"target": "query_trades", "account_id": "htsc_stock_01"},
        {"target": "get_market_data", "symbol": "510300.SH"},
    ):
        r = await c.post(
            "/api/v1/workbench/bench",
            headers=hdrs,
            json={"agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 0, **extra},
        )
        assert r.status_code == 202, f"{extra}: {r.text}"
        _, evs = await _read_sse(c, f"/api/v1/workbench/bench/{r.json()['bench_id']}/stream", hdrs)
        fin = evs[-1][1]
        assert fin["state"] == "DONE", f"{extra}: {fin}"
        assert fin["stats"]["n"] == 20
        assert fin["error_count"] == 0

    for bad in ({"target": "query_positions"}, {"target": "get_market_data"}):
        r_bad = await c.post(
            "/api/v1/workbench/bench",
            headers=hdrs,
            json={"agent_id": "htsc-01", "warmup": 0, "rounds": 20, "interval_ms": 0, **bad},
        )
        assert r_bad.status_code == 422, f"{bad}: {r_bad.text}"
        assert r_bad.json()["error"]["code"] == "E_INVALID_PARAM"


async def test_s2_kline_probe_range_params(wb_env: WorkbenchEnv) -> None:
    """T-P2B-24: K-line probe start_time/end_time validation and range-clipped bars (DemoQmtBackend)."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    sh = timezone(timedelta(hours=8))

    probes = (await c.get("/api/v1/workbench/probes", headers=hdrs)).json()["probes"]
    kdef = next(p for p in probes if p["id"] == "get_market_data")
    assert kdef["params_hint"] == {"period": "1d", "count": 120, "start_time": "", "end_time": ""}

    async def _probe(params: dict[str, Any]) -> httpx.Response:
        return await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={"probe": "get_market_data", "agent_id": "htsc-01", "symbol": "510300.SH", "params": params},
        )

    def _bar_days(body: dict[str, Any]) -> list[str]:
        return [datetime.fromtimestamp(b["t_ms"] / 1000.0, tz=sh).strftime("%Y%m%d") for b in body["result"]["bars"]]

    days = _recent_weekdays(20)
    d5, d8, d10 = (days[i].strftime("%Y%m%d") for i in (5, 8, 10))
    expect_6 = [d.strftime("%Y%m%d") for d in days[5:11]]

    r = await _probe({"period": "1d", "start_time": d5, "end_time": d10, "count": -1})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "OK", body
    assert _bar_days(body) == expect_6
    assert body["result"]["n_bars"] == 6
    assert body["result"]["truncated"] is False
    assert body["result"]["start_time"] == d5 and body["result"]["end_time"] == d10
    assert "[" in body["summary"]

    r3 = await _probe({"period": "1d", "start_time": d5, "end_time": d10, "count": 3})
    assert r3.status_code == 200, r3.text
    assert _bar_days(r3.json()) == [d.strftime("%Y%m%d") for d in days[8:11]]
    assert _bar_days(r3.json())[0] == d8

    d1m = _recent_weekdays(2)[0].strftime("%Y%m%d")
    r1m = await _probe({"period": "1m", "start_time": f"{d1m}100000", "end_time": f"{d1m}101000"})
    assert r1m.status_code == 200, r1m.text
    assert r1m.json()["status"] == "OK"
    assert len(r1m.json()["result"]["bars"]) == 11

    bad_params: list[dict[str, Any]] = [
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
    for bad in bad_params:
        rb = await _probe({"period": "1d", **bad})
        assert rb.status_code == 422, f"{bad}: {rb.status_code} {rb.text}"
        assert rb.json()["error"]["code"] == "E_INVALID_PARAM"

    # 1d with same-day 14-digit bounds keeps that day's bar (sent as YYYYMMDD; demo compares day keys by day).
    r1d14 = await _probe({"period": "1d", "start_time": f"{d5}093000", "end_time": f"{d5}150000"})
    assert r1d14.status_code == 200, r1d14.text
    assert _bar_days(r1d14.json()) == [d5]
    assert r1d14.json()["result"]["start_time"] == d5 and r1d14.json()["result"]["end_time"] == d5

    # Demo host: 8-digit day keys compare by calendar day; bounds accept ASCII digits only.
    assert _in_range("20261202", "20261202093000", "20261202150000") is True
    assert _in_range("20261202093000", "20261202093000", "20261202150000") is True
    assert _in_range("20261202150100", "20261202093000", "20261202150000") is False
    assert _range_bound("\uff12\uff10\uff12\uff16\uff11\uff12\uff10\uff12", is_end=False) is None

    # count: null behaves like an absent count (range -> -1 = whole range, no range -> default 120).
    rn = await _probe({"period": "1d", "start_time": d5, "end_time": d10, "count": None})
    assert rn.status_code == 200, rn.text
    assert rn.json()["result"]["count"] == -1
    assert _bar_days(rn.json()) == expect_6
    rn2 = await _probe({"period": "1d", "count": None})
    assert rn2.status_code == 200, rn2.text
    assert rn2.json()["result"]["count"] == 120


async def test_s2_review_kline_probe_rpc_bounds_and_aligned_truncation(
    wb_env: WorkbenchEnv, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Carbon P1-4/P1-5, Neon P1-2: period-normalized RPC bounds; bars/table truncated from the same source rows."""
    c = wb_env.client
    hdrs = wb_env.auth_headers
    cols = ["time", "open", "high", "low", "close", "volume", "amount"]
    sent: list[dict[str, Any]] = []
    tables: list[dict[str, Any]] = []

    async def _fake_diag_rpc(_ctx: Any, method: str, **kw: Any) -> Any:
        assert method == "get_market_data"
        sent.append(kw["params"])
        tbl = tables.pop(0) if tables else {"columns": cols, "index": [], "rows": []}
        return SimpleNamespace(payload={"data": {kw["params"]["symbols"][0]: tbl}})

    monkeypatch.setattr(wb_env.svc, "diag_rpc", _fake_diag_rpc)

    async def _probe(params: dict[str, Any]) -> dict[str, Any]:
        r = await c.post(
            "/api/v1/workbench/probe",
            headers=hdrs,
            json={"probe": "get_market_data", "agent_id": "htsc-01", "symbol": "510300.SH", "params": params},
        )
        assert r.status_code == 200, r.text
        body: dict[str, Any] = r.json()
        assert body["status"] == "OK", body
        return body

    mixed_1m = {"period": "1m", "start_time": "20261202093000", "end_time": "20261202"}
    for params, want in (
        (mixed_1m, ("20261202093000", "20261202235959")),
        ({"period": "5m", "start_time": "20261202"}, ("20261202000000", "")),
        ({"period": "1d", "start_time": "20261202093000", "end_time": "20261202150000"}, ("20261202", "20261202")),
        ({"period": "1d", "end_time": "20261202"}, ("", "20261202")),
        ({"period": "1d"}, ("", "")),
    ):
        await _probe(params)
        assert (sent[-1]["start_time"], sent[-1]["end_time"]) == want, params
    assert sent[-1]["count"] == 120

    # > PROBE_KLINE_MAX_BARS valid bars, host order descending, dirty rows and a duplicate timestamp.
    base_t, step = 1_700_000_000_000, 60_000
    n_valid = 5003
    rows: list[list[Any]] = [[base_t + k * step, 1.0, 1.0, 1.0, 1.0, 100, 1000.0] for k in range(n_valid)][::-1]
    for pos in (10, 2000, 4000):
        rows.insert(pos, [base_t + 7 * step + 1, None, 1.0, 1.0, 1.0, 1, 1.0])
    rows.append([base_t + (n_valid - 1) * step, 2.0, 2.0, 2.0, 2.0, 200, 2000.0])  # duplicate newest: last wins
    index = [str(r[0]) for r in rows]
    tables.append({"columns": cols, "index": index, "rows": rows})
    res = (await _probe({"period": "1m", "count": 500}))["result"]
    assert res["n_bars"] == n_valid
    assert res["truncated"] is True
    bars, tbl = res["bars"], res["table"]
    assert len(bars) == len(tbl["rows"]) == len(tbl["index"]) == 5000
    assert [b["t_ms"] for b in bars] == [base_t + k * step for k in range(n_valid - 5000, n_valid)]
    assert [r[0] for r in tbl["rows"]] == [b["t_ms"] for b in bars]
    assert tbl["index"] == [str(r[0]) for r in tbl["rows"]]
    assert bars[-1]["c_e4"] == 20_000 and tbl["rows"][-1][4] == 2.0
    assert res["first_t_ms"] == base_t and res["last_t_ms"] == base_t + (n_valid - 1) * step

    # Raw table over the limit but <= limit valid bars: table is still capped and row-aligned with bars.
    good = [[base_t + k * step, 1.0, 1.0, 1.0, 1.0, 1, 1.0] for k in range(4000)]
    junk = [[base_t + k * step + 1, 1.0, 1.0, 1.0, None, 1, 1.0] for k in range(2000)]
    tables.append({"columns": cols, "index": ["x"] * 10, "rows": junk + good})
    body = await _probe({"period": "1m", "count": 500})
    res = body["result"]
    assert res["n_bars"] == 4000
    assert res["truncated"] is True
    assert len(res["bars"]) == len(res["table"]["rows"]) == len(res["table"]["index"]) == 4000
    assert [r[0] for r in res["table"]["rows"]] == [b["t_ms"] for b in res["bars"]]
    assert res["table"]["index"] == [None] * 4000
    assert "4000 bars 1m" in body["summary"] and "原始 6000 行" in body["summary"]
