"""Component tests for RiskEngine, QuoteHub, CallerContext authz, audit log, and signals (T-RSK-*, T-QTE-*, T-SVC-*)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.__main__ import install_shutdown_signals
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_FORBIDDEN,
    E_RISK_BLACKLIST,
    E_RISK_CANCEL_RATE,
    E_RISK_DAILY_BUY,
    E_RISK_EXPOSURE,
    E_RISK_MARGIN_RATIO,
    E_RISK_NO_REF_PRICE,
    E_RISK_NOTIONAL,
    E_RISK_OPEN_ORDERS,
    E_RISK_PAUSED,
    E_RISK_PRICE_BAND,
    E_RISK_QTY,
    E_RISK_RATE,
    E_UNSUPPORTED_QUOTE_LEVEL,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import parse_instrument_detail
from qmt_gateway.domain.enums import OrderBiz, PriceType, QuoteLevel
from qmt_gateway.domain.mapping import PlaceOrderCmd, normalize_and_validate_order
from qmt_gateway.domain.models import CreditAsset, CreditDebt, InstrumentDetail, Position, QuoteSnapshot
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import QuoteBatchDTO
from qmt_gateway.service import GatewayService

TOK = "risk_quote_svc_token_at_least_32_characters_long"


def _risk_cfg(db_path: Path) -> Any:
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  htsc_stock_01:  {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
risk:
  global: {{orders_per_sec: 100, burst: 100, blacklist: ["600999.SH"]}}
  count_buy_to_return_in_daily_buy: false
  accounts:
    htsc_stock_01:
      max_order_qty: 1000
      max_order_notional_yuan: "50000"
      max_daily_buy_notional_yuan: "60000"
      max_gross_exposure_yuan: "80000"
      max_open_orders: 5
      orders_per_sec: 2
      burst: 2
      cancels_per_sec: 1
      max_price_deviation_bp: 500
      market_slippage_bp: 200
      require_position_snapshot: true
    htsc_credit_01:
      max_order_notional_yuan: "100000"
      max_daily_buy_notional_yuan: "50000"
      max_gross_exposure_yuan: "50000"
      min_maintenance_ratio: "1.6"
      orders_per_sec: 100
      burst: 100
      require_position_snapshot: false
quotes:
  source_agents: [htsc-01]
  stale_after_ms: 5000
"""
    )


async def test_rsk_01_to_15_all_rules_buy_to_return_exempt_and_short_mv_fallback(tmp_path: Path) -> None:
    clock = FakeClock()
    svc = await GatewayService.start(_risk_cfg(tmp_path / "rsk.db"), clock=clock, run_ticker=False)
    app = svc._app
    ctx = CallerContext.internal("risk-test")
    stock_acct = app.router.get("htsc_stock_01")
    credit_acct = app.router.get("htsc_credit_01")

    try:
        # Rule 1: Kill Switch -> E_RISK_PAUSED (transient, not persisted)
        await svc.pause(ctx, "ACCOUNT", "htsc_stock_01", "emergency")
        norm_ok = normalize_and_validate_order(
            stock_acct,
            PlaceOrderCmd("s1", "c1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
            app.oms.policy,
        )
        with pytest.raises(GatewayError) as exc1:
            app.risk.check(stock_acct, norm_ok)
        assert exc1.value.code == E_RISK_PAUSED
        await svc.resume(ctx, "ACCOUNT", "htsc_stock_01")

        # Rule 2: Order rate limit (burst=2) -> 3rd raises E_RISK_RATE
        app.cache.set_snapshot_direct("htsc_stock_01", positions=[])
        assert app.risk.check(stock_acct, norm_ok).ok is True
        assert app.risk.check(stock_acct, norm_ok).ok is True
        with pytest.raises(GatewayError) as exc2:
            app.risk.check(stock_acct, norm_ok)
        assert exc2.value.code == E_RISK_RATE
        clock.advance(5.0)  # Refill bucket

        # Rule 3: Blacklist -> decision reject E_RISK_BLACKLIST
        norm_bl = normalize_and_validate_order(
            stock_acct,
            PlaceOrderCmd("s1", "c2", "htsc_stock_01", OrderBiz.BUY, "600999.SH", qty=100, price_e4=100_000),
            app.oms.policy,
        )
        assert app.risk.check(stock_acct, norm_bl).code == E_RISK_BLACKLIST
        clock.advance(5.0)

        # Rule 4: Market order with no ref price -> E_RISK_NO_REF_PRICE
        norm_mkt = normalize_and_validate_order(
            stock_acct,
            PlaceOrderCmd(
                "s1", "c3", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_type=PriceType.SH_BEST5_IOC
            ),
            app.oms.policy,
        )
        assert app.risk.check(stock_acct, norm_mkt).code == E_RISK_NO_REF_PRICE
        clock.advance(5.0)

        # Rule 5: Max qty & max notional
        norm_qty = normalize_and_validate_order(
            stock_acct,
            PlaceOrderCmd("s1", "c4", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=2000, price_e4=10_000),
            app.oms.policy,
        )
        assert app.risk.check(stock_acct, norm_qty).code == E_RISK_QTY
        clock.advance(5.0)

        norm_not = normalize_and_validate_order(
            stock_acct,
            PlaceOrderCmd("s1", "c5", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=1000, price_e4=600_000),
            app.oms.policy,
        )
        assert app.risk.check(stock_acct, norm_not).code == E_RISK_NOTIONAL
        clock.advance(5.0)

        # Rule 6: Price band (limits + deviation from last)
        inst = InstrumentDetail(symbol="600000.SH", exchange="SH", down_limit_e4=90_000, up_limit_e4=110_000, raw={})
        q_snap = QuoteSnapshot(
            symbol="600000.SH",
            level="LEVEL_1",
            exch_ts_ms=1,
            recv_us=1,
            last_e4=100_000,
            bid_px_e4=[0, 0, 0, 0, 0],
            bid_vol=[0, 0, 0, 0, 0],
            ask_px_e4=[0, 0, 0, 0, 0],
            ask_vol=[0, 0, 0, 0, 0],
            stale=False,
        )
        norm_band = normalize_and_validate_order(
            stock_acct,
            PlaceOrderCmd("s1", "c6", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=115_000),
            app.oms.policy,
        )
        assert app.risk.check(stock_acct, norm_band, quote=q_snap, instrument=inst).code == E_RISK_PRICE_BAND
        clock.advance(5.0)

        # Rule 7 & 8 & T-RSK-12: Exposure & daily buy full -> OPEN_LONG rejected, BUY_TO_RETURN & SELL allowed!
        app.cache.set_snapshot_direct(
            "htsc_credit_01",
            asset=CreditAsset(
                account_id="htsc_credit_01",
                account_type="CREDIT",
                maintenance_ratio_bp=20000,
                slo_market_value_e4=500_000_000,
                obs_us=1,
            ),
            positions=[
                Position(
                    account_id="htsc_credit_01",
                    symbol="600000.SH",
                    total_qty=1000,
                    available_qty=1000,
                    market_value_e4=500_000_000,
                    obs_us=1,
                )
            ],
        )
        norm_m_buy = normalize_and_validate_order(
            credit_acct,
            PlaceOrderCmd("s1", "c7", "htsc_credit_01", OrderBiz.MARGIN_BUY, "600000.SH", qty=100, price_e4=100_000),
            app.oms.policy,
        )
        assert app.risk.check(credit_acct, norm_m_buy).code == E_RISK_EXPOSURE

        # BUY_TO_RETURN is REDUCE -> ALLOWED even when exposure is completely full!
        norm_b2r = normalize_and_validate_order(
            credit_acct,
            PlaceOrderCmd("s1", "c8", "htsc_credit_01", OrderBiz.BUY_TO_RETURN, "600000.SH", qty=100, price_e4=100_000),
            app.oms.policy,
        )
        assert app.risk.check(credit_acct, norm_b2r).ok is True

        # Rule 9: Maintenance ratio below 1.6 -> E_RISK_MARGIN_RATIO
        app.cache.set_snapshot_direct(
            "htsc_credit_01",
            asset=CreditAsset(
                account_id="htsc_credit_01",
                account_type="CREDIT",
                maintenance_ratio_bp=15000,
                slo_market_value_e4=0,
                obs_us=1,
            ),
            positions=[],
        )
        assert app.risk.check(credit_acct, norm_m_buy).code == E_RISK_MARGIN_RATIO

        # Rule 10: Max open orders
        from qmt_gateway.core.risk import RiskContrib

        app.risk.state["htsc_stock_01"] = RiskContrib(open_orders=5)
        assert app.risk.check(stock_acct, norm_ok).code == E_RISK_OPEN_ORDERS
        clock.advance(5.0)
        # Rule 7: Daily buy exceeded (max_daily_buy = 600_000_000 e4; 595M + 10M > 600M)
        app.risk.state["htsc_stock_01"] = RiskContrib(day_buy_filled_e4=595_000_000)
        assert app.risk.check(stock_acct, norm_ok).code == E_RISK_DAILY_BUY

        # Rule 11: Cancel rate limit (cancels_per_sec=1, burst=2)
        app.risk.check_cancel_rate("htsc_stock_01")
        app.risk.check_cancel_rate("htsc_stock_01")
        with pytest.raises(GatewayError) as exc_cr:
            app.risk.check_cancel_rate("htsc_stock_01")
        assert exc_cr.value.code == E_RISK_CANCEL_RATE

        # T-RSK-13: short_mv fallback chain
        assert app.cache.short_mv_e4(stock_acct) == 0
        app.cache.set_snapshot_direct(
            "htsc_credit_01",
            asset=CreditAsset(
                account_id="htsc_credit_01",
                account_type="CREDIT",
                slo_market_value_e4=None,
                slo_debt_e4=123_0000,
                obs_us=1,
            ),
            debts=[CreditDebt(kind="SLO", remaining_amount_e4=999_0000)],
        )
        assert app.cache.short_mv_e4(credit_acct) == 123_0000
        app.cache.set_snapshot_direct(
            "htsc_credit_01",
            asset=CreditAsset(
                account_id="htsc_credit_01",
                account_type="CREDIT",
                slo_market_value_e4=None,
                slo_debt_e4=None,
                obs_us=1,
            ),
            debts=[
                CreditDebt(kind="SLO", remaining_amount_e4=999_0000),
                CreditDebt(kind="FIN", remaining_amount_e4=500_0000),
            ],
        )
        assert app.cache.short_mv_e4(credit_acct) == 999_0000
    finally:
        await svc.stop()


async def test_qte_01_04_08_and_svc_02_04_05(tmp_path: Path) -> None:
    clock = FakeClock()
    svc = await GatewayService.start(_risk_cfg(tmp_path / "qte.db"), clock=clock, run_ticker=False)
    app = svc._app
    ctx = CallerContext.internal("qte-test")
    agent_calls: list[str] = []

    async def _spy_rpc(agent_id: str, method: str, params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
        agent_calls.append(method)
        if method == "get_market_data":
            return {
                "data": {
                    "000001.SZ": {
                        "columns": ["time", "lastPrice", "open", "high", "low", "lastClose", "volume", "amount"],
                        "index": ["20261202093000"],
                        "rows": [[1764639000000, 12.5, 12.4, 12.6, 12.3, 12.4, 5000, 62500.0]],
                    }
                }
            }
        return {}

    app.quotes.bind_agent_bridge(
        rpc_caller=_spy_rpc,
        is_agent_ready=lambda aid: aid == "htsc-01",
        agent_subs_getter=lambda aid: (set(), False),
    )

    try:
        # T-QTE-04: LEVEL_2 rejected across ALL 4 quote APIs with 0 Agent calls
        with pytest.raises(GatewayError) as e1:
            await svc.subscribe_quotes(ctx, ["600000.SH"], level=QuoteLevel.LEVEL_2)
        assert e1.value.code == E_UNSUPPORTED_QUOTE_LEVEL

        with pytest.raises(GatewayError) as e2:
            await svc.unsubscribe_quotes(ctx, ["600000.SH"], level=QuoteLevel.LEVEL_2)
        assert e2.value.code == E_UNSUPPORTED_QUOTE_LEVEL

        with pytest.raises(GatewayError) as e3:
            await svc.get_snapshot(ctx, ["600000.SH"], level=QuoteLevel.LEVEL_2)
        assert e3.value.code == E_UNSUPPORTED_QUOTE_LEVEL

        with pytest.raises(GatewayError) as e4:
            async for _ in svc.stream_quotes(ctx, ["600000.SH"], level=QuoteLevel.LEVEL_2):
                pass
        assert e4.value.code == E_UNSUPPORTED_QUOTE_LEVEL
        assert agent_calls == []

        # T-QTE-08: f=1 row decode & unknown f dropped + alerted
        app.quotes.on_quote_batch(
            "htsc-01",
            QuoteBatchDTO(
                f=1,
                rows=[
                    [
                        "600000.SH",
                        1764639000500,
                        10.23,
                        10.1,
                        10.3,
                        10.0,
                        10.1,
                        1000,
                        10230.0,
                        [10.22, 0, 0, 0, 0],
                        [100, 0, 0, 0, 0],
                        [10.23, 0, 0, 0, 0],
                        [200, 0, 0, 0, 0],
                        0,
                    ]
                ],
            ),
        )
        app.quotes.on_quote_batch("htsc-01", QuoteBatchDTO(f=99, rows=[["600000.SH"]]))
        assert app.quotes.unknown_format_drops == 1

        # T-QTE-01: LVC snapshot, age/stale, and fallback query
        snaps = await svc.get_snapshot(ctx, ["600000.SH", "000001.SZ"], fallback=True)
        assert snaps["600000.SH"].quote is not None and snaps["600000.SH"].quote.last_e4 == 102300
        assert snaps["600000.SH"].stale is False
        assert snaps["000001.SZ"].quote is not None and snaps["000001.SZ"].quote.last_e4 == 125000

        clock.advance(10.0)
        snaps_stale = await svc.get_snapshot(ctx, ["600000.SH"])
        assert snaps_stale["600000.SH"].stale is True

        # T-SVC-02: CallerContext authorization checks
        ro_ctx = CallerContext.internal("viewer", allowed_accounts=frozenset({"htsc_stock_01"}), can_trade=False)
        with pytest.raises(GatewayError) as exc_acc:
            await svc.get_asset(ro_ctx, "htsc_credit_01")
        assert exc_acc.value.code == E_FORBIDDEN
        with pytest.raises(GatewayError) as exc_trd:
            await svc.place_order(
                ro_ctx,
                PlaceOrderCmd("s1", "c1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
            )
        assert exc_trd.value.code == E_FORBIDDEN

        # T-SVC-04: Mutating operations write audit_log
        await svc.pause(ctx, "GLOBAL", "*", "check-audit")
        await svc.resume(ctx, "GLOBAL", "*")
        audits = app.repo.list_audit_logs()
        actions = {a["action"] for a in audits}
        assert "RISK_PAUSE" in actions and "RISK_RESUME" in actions

        # T-SVC-05: Signal handler wiring
        stop_ev = asyncio.Event()
        install_shutdown_signals(asyncio.get_running_loop(), stop_ev)
        assert not stop_ev.is_set()
    finally:
        await svc.stop()


def test_parse_instrument_detail_dual_spelling_and_sentinels() -> None:
    """T-P2B-21: FloatVolume/FloatVolumn (official typo) first-valid pick; bool/NaN/DBL_MAX/negative skipped."""
    dbl_max = 1.7976931348623157e308
    raw = {"FloatVolumn": 1.5e9, "TotalVolume": 2_000_000_000, "InstrumentStatus": True}
    d = parse_instrument_detail("600000.SH", raw)
    assert d.float_volume == 1_500_000_000
    assert d.total_volume == 2_000_000_000
    assert d.suspended is None  # bool InstrumentStatus is not an int status code
    assert d.raw == raw
    assert parse_instrument_detail("600000.SH", {"FloatVolume": None, "FloatVolumn": 7}).float_volume == 7
    assert parse_instrument_detail("600000.SH", {"FloatVolume": dbl_max, "FloatVolumn": 9}).float_volume == 9
    assert parse_instrument_detail("600000.SH", {"TotalVolume": -1, "TotalVolumn": "12"}).total_volume == 12
    both = {"FloatVolume": 5, "FloatVolumn": 6}
    d2 = parse_instrument_detail("600000.SH", both)
    assert d2.float_volume == 5
    assert d2.raw == both
    for bad in (True, -1, float("nan"), dbl_max, -dbl_max, "abc", "²", "1.5e9"):
        assert parse_instrument_detail("600000.SH", {"FloatVolume": bad}).float_volume is None, bad
