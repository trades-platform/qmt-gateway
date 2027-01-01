"""Security names: where they come from in the running gateway, and the batch lookup endpoint."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from qmt_gateway.domain.models import ObsKey
from qmt_gateway.protocol.dto import BrokerDebtDTO, BrokerOrderDTO, BrokerPositionDTO, BrokerTradeDTO
from qmt_gateway.storage.db import UnitOfWork
from tests.web.conftest import WorkbenchEnv, web_headers

URL = "/api/v1/instruments/names"
BROKER_ID = "8880001"


def _scripted_qmt(env: WorkbenchEnv, names: dict[str, str]) -> list[str]:
    """One ready Agent that only answers instrument details, with price limits as QMT sends them."""
    app, calls = env.svc._app, []

    async def call(_agent: str, method: str, params: dict[str, Any], **_: Any) -> dict[str, Any]:
        assert method == "get_instrument_detail"
        calls.append(params["symbol"])
        name = names.get(params["symbol"], "")
        return {"detail": {"InstrumentName": name, "UpStopPrice": 11.0, "DownStopPrice": 9.0}}

    app.agents.is_agent_ready = lambda _aid: True  # type: ignore[method-assign]
    app.agents.call_agent = call  # type: ignore[method-assign]
    app.quotes._is_agent_ready = app.agents.is_agent_ready
    app.quotes._rpc_caller = call
    return calls


async def _names(env: WorkbenchEnv, symbols: str) -> Any:
    r = await env.client.get(URL, params={"symbols": symbols}, headers=web_headers())
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    return r.json()


async def test_lookup_asks_qmt_without_touching_the_cache_the_risk_engine_reads(wb_env: WorkbenchEnv) -> None:
    calls = _scripted_qmt(wb_env, {"588000.SH": "科创50ETF"})
    assert await _names(wb_env, " 588000.sh,,junk,588000.SH ") == {"names": {}, "pending": ["588000.SH"]}
    await asyncio.sleep(0.05)
    assert await _names(wb_env, "588000.SH,junk") == {"names": {"588000.SH": "科创50ETF"}, "pending": []}
    assert calls == ["588000.SH"]
    # Its price limits are only valid today, and orders are checked against them without looking at their age.
    assert wb_env.svc._app.quotes.get_cached_instrument("588000.SH") is None


async def test_names_are_learned_from_broker_rows_and_instrument_reads(wb_env: WorkbenchEnv) -> None:
    app = wb_env.svc._app
    stock, credit = app.router.get("htsc_stock_01"), app.router.get("htsc_credit_01")
    row: dict[str, Any] = {"broker_account_id": BROKER_ID, "exchange": "SH"}
    position = {**row, "volume": 100, "can_use_volume": 100}
    app.cache.replace_positions(
        stock, [BrokerPositionDTO(**position, instrument="600000", symbol="600000.SH", name="浦发银行")]
    )
    app.cache.update_position(
        stock, BrokerPositionDTO(**position, instrument="600004", symbol="600004.SH", name="白云机场")
    )
    # Pushed rows often have no name; the one already known must survive.
    app.cache.update_position(stock, BrokerPositionDTO(**position, instrument="600004", symbol="600004.SH"))
    app.cache.replace_debts(credit, [BrokerDebtDTO(compact_id="c1", symbol="600006.SH", name="东风汽车")])
    with UnitOfWork(app.db) as uow:
        order = BrokerOrderDTO(**row, order_sys_id="o1", instrument="600007", symbol="600007.SH", name="中国国贸")
        app.oms.ingest_order(uow, stock, order, ObsKey(1, 1, 0), "RECON")
        trade = BrokerTradeDTO(
            **row, trade_id="t1", price=1.0, volume=100, instrument="600008", symbol="600008.SH", name="首创环保"
        )
        app.oms.ingest_trade(uow, stock, trade, "RECON")
    learned = {
        "600000.SH": "浦发银行",
        "600004.SH": "白云机场",
        "600006.SH": "东风汽车",
        "600007.SH": "中国国贸",
        "600008.SH": "首创环保",
    }
    assert await _names(wb_env, ",".join(learned)) == {"names": learned, "pending": []}

    _scripted_qmt(wb_env, {"600009.SH": "上海机场"})
    await app.quotes.get_instrument_detail("600009.SH")
    assert await _names(wb_env, "600009.SH") == {"names": {"600009.SH": "上海机场"}, "pending": []}


@pytest.mark.parametrize(
    "symbols",
    [None, " , ", ",".join(["600000.SH"] * 201), "600000.SH" + " " * 4096],
    ids=["none", "blank", "many", "long"],
)
async def test_lookup_limits_are_checked_before_duplicates_are_dropped(
    wb_env: WorkbenchEnv, symbols: str | None
) -> None:
    params = {} if symbols is None else {"symbols": symbols}
    r = await wb_env.client.get(URL, params=params, headers=web_headers())
    assert r.status_code == 422
    assert r.json()["error"]["data"] == {"field": "symbols"}
