"""Unit tests for Phase 2B money arithmetic and RefDataHub (T-P2B-11)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import QuotesConfig
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.core.refdata import RefDataHub, _opt_int
from qmt_gateway.domain.money import conv_value_e4, float_to_e8, ratio_bp


def test_p2b_11_money_ratio_bp_float_to_e8_and_conv_value_e4() -> None:
    # ratio_bp: sign, half-away-from-zero rounding, zero/negative base -> None
    assert ratio_bp(100, 0) is None
    assert ratio_bp(100, -10) is None
    assert ratio_bp(0, 10000) == 0
    assert ratio_bp(50, 10000) == 50
    assert ratio_bp(-50, 10000) == -50
    # 0.5 bp rounds away from zero -> +1 / -1
    assert ratio_bp(1, 20000) == 1
    assert ratio_bp(-1, 20000) == -1

    # float_to_e8
    assert float_to_e8(None) is None
    assert float_to_e8(True) is None
    assert float_to_e8(float("nan")) is None
    assert float_to_e8(float("inf")) is None
    assert float_to_e8(1.0215) == 102_150_000
    assert float_to_e8(0) == 0

    # conv_value_e4: None / <=0 -> None, never ZeroDivisionError, pure integer rounding
    assert conv_value_e4(None, 90_000, 85_000) is None
    assert conv_value_e4(1_000_000, None, 85_000) is None
    assert conv_value_e4(1_000_000, 90_000, None) is None
    assert conv_value_e4(0, 90_000, 85_000) is None
    assert conv_value_e4(1_000_000, 0, 85_000) is None
    assert conv_value_e4(1_000_000, 90_000, 0) is None
    assert conv_value_e4(1_000_000, 90_000, -1) is None
    # 100.0000 * 9.0000 / 8.5000 = 105.8823529... -> 1058824
    assert conv_value_e4(1_000_000, 90_000, 85_000) == 1_058_824


async def test_p2b_11_refdata_etf_zero_n_plus_1_divid_dr_none_and_bond_guard() -> None:
    clock = FakeClock()
    clock.set_dt(datetime(2026, 12, 2, 10, 0, 0))
    alerts = AlertSink(clock=clock)
    quotes = QuoteHub(QuotesConfig(source_agents=["htsc-01"]), alerts, clock=clock)

    rpc_calls: list[tuple[str, dict[str, Any]]] = []

    async def _fake_rpc(agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        rpc_calls.append((method, dict(params)))
        if method == "get_etf_iopv":
            items: dict[str, Any] = {}
            for sym in params["symbols"]:
                items[sym] = {
                    "iopv": 4.0000,
                    "tick": [
                        sym,
                        1764639000500,
                        4.0400,
                        4.0000,
                        4.0500,
                        3.9900,
                        4.0000,
                        10000,
                        40400.0,
                        [4.039, 4.038, 4.037, 4.036, 4.035],
                        [100, 100, 100, 100, 100],
                        [4.040, 4.041, 4.042, 4.043, 4.044],
                        [100, 100, 100, 100, 100],
                        0,
                    ],
                    "nav": 3.9600 if params.get("with_nav") else None,
                    "nav_trading_day": "20261201" if params.get("with_nav") else None,
                }
            return {"items": items, "missing": [], "aseq_at": 1}
        if method == "get_divid_factors":
            return {
                "symbol": params["symbol"],
                "columns": [
                    "ex_ts_ms",
                    "ex_date",
                    "interest",
                    "stock_bonus",
                    "stock_gift",
                    "allot_num",
                    "allot_price",
                    "gugai",
                    "dr",
                ],
                "rows": [
                    [1781452800000, "20260615", None, None, None, None, None, None, None],
                    [1781539200000, "20260616", 0.1, 0.2, 0.0, 0.0, 0.0, 0.0, 0.0],
                    [1781625600000, "20260617", 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, -1.0],
                    [1781712000000, "20260618", 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0215],
                ],
                "aseq_at": 1,
            }
        if method == "get_bond_info":
            return {
                "bond": {"face_value": 100.0, "due_date": "20300101"},
                "errors": {},
                "cb": {"conv_price": 8.5, "underlying_symbol": "INVALID_BAD_SYM"},
                "cb_state": "OK",
                "aseq_at": 1,
            }
        raise AssertionError(f"unexpected RPC {method}")

    quotes.bind_agent_bridge(
        rpc_caller=_fake_rpc,
        is_agent_ready=lambda aid: aid == "htsc-01",
        agent_subs_getter=lambda aid: (set(), False),
        agent_caps_getter=lambda aid: frozenset({"get_full_tick"}),
    )
    hub = RefDataHub(
        rpc_caller=_fake_rpc,
        source_selector=quotes.require_source_agent,
        quotes=quotes,
        clock=clock,
        alerts=alerts,
    )

    # 1) 200 ETFs -> EXACTLY 1 get_etf_iopv RPC and 0 get_etf_info RPCs (D-28)
    syms_200 = [f"510{i:03d}.SH" for i in range(200)]
    vals = await hub.etf_valuations(syms_200)
    assert len(vals) == 200
    assert [m for m, _p in rpc_calls] == ["get_etf_iopv"]
    assert rpc_calls[0][1]["with_nav"] is True
    v0 = vals["510000.SH"]
    assert v0.last_e4 == 40400
    assert v0.iopv_e4 == 40000
    assert v0.nav_e4 == 39600
    assert v0.iopv_premium_ratio_bp == 100  # +1.00%
    assert v0.nav_premium_ratio_bp == ratio_bp(40400 - 39600, 39600)

    # Second call on same trading day hits NAV cache -> with_nav=False
    rpc_calls.clear()
    vals2 = await hub.etf_valuations(syms_200)
    assert [m for m, _p in rpc_calls] == ["get_etf_iopv"]
    assert rpc_calls[0][1]["with_nav"] is False
    assert vals2["510000.SH"].nav_e4 == 39600

    # Next trading day clears NAV cache -> with_nav=True again
    clock.set_dt(datetime(2026, 12, 3, 10, 0, 0))
    rpc_calls.clear()
    await hub.etf_valuations(["510000.SH"])
    assert rpc_calls[0][1]["with_nav"] is True

    # 2) DividendFactor: missing/<=0 dr -> dr_e8 is None; missing addends -> 0 (D-27)
    factors = await hub.divid_factors("510300.SH")
    assert len(factors) == 4
    assert factors[0].dr_e8 is None
    assert factors[0].interest_e4 == 0 and factors[0].stock_bonus_bp == 0
    assert factors[1].dr_e8 is None  # dr==0 -> None, never 0!
    assert factors[1].stock_bonus_bp == 2000
    assert factors[2].dr_e8 is None  # dr<0 -> None!
    assert factors[3].dr_e8 == 102_150_000

    # 3) Gateway secondary guard on invalid underlying_symbol -> LOCKED_OR_EMPTY (D-26)
    bd = await hub.bond_info("113050.SH")
    assert bd.cb_state == "LOCKED_OR_EMPTY"
    assert bd.underlying_symbol is None
    assert bd.conv_price_e4 is None
    assert bd.conv_value_e4 is None
    assert bd.conv_premium_ratio_bp is None


def test_s2_opt_int_rejects_sentinels_and_overflow() -> None:
    assert _opt_int(True) is None
    assert _opt_int(float("inf")) is None
    assert _opt_int(float("nan")) is None
    assert _opt_int(1.7976931348623157e308) is None
    assert _opt_int(2**63) is None
    assert _opt_int(-(2**63) - 1) is None
    assert _opt_int(float(2**63)) is None
    assert _opt_int("12") == 12
    assert _opt_int(12.9) == 12
    assert _opt_int(-(2**63)) == -(2**63)
