"""``GatewayBroker`` against a scripted SDK client: wire parameters, unit conversion and exception mapping."""

from __future__ import annotations

import datetime
from collections.abc import Callable
from typing import Any

import msgspec
import pytest

from qgw_strategy.api import (
    BrokerAdapter,
    CorporateActionView,
    FreezeView,
    NotLive,
    OrderNotSent,
    OrderOutcomeUnknown,
    OrderRef,
    OrderRejected,
    QueryFailed,
    StrategyError,
    UnprovenView,
)
from qgw_strategy.live import GatewayBroker, _quote_snapshot_to_view
from qgw_strategy.statedb import StateDbError
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import QuotesConfig
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.models import DividendFactor, OrderSnapshot, QuoteSnapshot
from qmt_gateway.errors import GatewayError
from qmt_gateway.sdk.rpc import RpcMethods

ACC = "acc1"
SYM = "510300.SH"


class _Client(RpcMethods):
    """Real SDK wrappers over a scripted transport; every request must satisfy the wire schema."""

    session_info = None

    def __init__(self, reply: Callable[[str, Any], Any]) -> None:
        self._reply = reply
        self.calls: list[tuple[str, Any]] = []

    async def _call(self, method: str, params: msgspec.Struct, **_kw: Any) -> Any:
        msgspec.convert(msgspec.to_builtins(params), type(params))
        self.calls.append((method, params))
        res = self._reply(method, params)
        if isinstance(res, Exception):
            raise res
        return res


class _Intents:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    def append_sync(self, _rec: Any) -> None:
        if self.error is not None:
            raise self.error


def _broker(reply: Callable[[str, Any], Any], *, intents: _Intents | None = None) -> tuple[GatewayBroker, _Client]:
    client = _Client(reply)
    broker = GatewayBroker(client=client, strategy_id="s1", intent_log=intents or _Intents())  # type: ignore[arg-type]
    return broker, client


def _order(uid: int, *, state: str = "ACCEPTED", filled: int = 0) -> OrderSnapshot:
    return msgspec.convert(
        {
            "order_uid": uid, "version": 1, "strategy_id": "s1", "client_order_id": f"c{uid}", "account_id": ACC,
            "account_type": "STOCK", "symbol": SYM, "exchange": "SH", "biz": "BUY", "risk_class": "OPEN_LONG",
            "side": "BUY", "price_type": "LIMIT", "price_e4": 39_000, "qty": 1000, "state": state,
            "state_source": "BROKER", "cancel_state": "NONE", "filled_qty": filled,
            "filled_amount_e4": filled * 39_000, "broker_tag": "t", "created_us": 1, "updated_us": 2,
        },
        OrderSnapshot,
    )


def _orders(orders: list[OrderSnapshot], seq: int | None = 7) -> w.QueryOrdersResultDTO:
    as_of = {ACC: w.QueryOrdersAsOfDTO(owner_seq=seq, ts_us=1)} if seq is not None else None
    return w.QueryOrdersResultDTO(orders=orders, as_of=as_of)


async def test_broker_with_only_the_original_methods_still_works() -> None:
    async def _bars(_self: Any, symbol: str, period: str, count: int) -> list[Any]:
        return [symbol, period, count]

    methods: dict[str, Any] = {name: lambda self, *a, **k: None for name in BrokerAdapter.__abstractmethods__}
    assert "account_snapshot" not in methods
    custom: Any = type("Custom", (BrokerAdapter,), {**methods, "bars": _bars})()
    assert await custom.bars(SYM, "1d", 3) == [SYM, "1d", 3]
    with pytest.raises(NotImplementedError):
        await custom.account_snapshot(ACC)
    with pytest.raises(NotImplementedError):
        custom.session_generation()


async def test_query_orders_by_cids_includes_terminal_orders_and_checks_arguments() -> None:
    broker, client = _broker(lambda _m, _p: _orders([_order(1, state="FILLED", filled=1000)]))
    res = await broker.query_orders_by_cids(ACC, ["c1", "missing"])
    assert [(o.cid, o.state, o.filled_qty, o.price, o.filled_amount) for o in res.orders] == [
        ("c1", "FILLED", 1000, 3.9, 3900.0)
    ]
    assert res.watermark == 7
    params = client.calls[0][1]
    assert (params.account_id, params.strategy_id, params.client_order_ids, params.states, params.limit) == (
        ACC, "s1", ["c1", "missing"], None, 2,
    )

    for bad in ([], [f"c{i}" for i in range(101)]):
        with pytest.raises(ValueError):
            await broker.query_orders_by_cids(ACC, bad)
    assert len(client.calls) == 1


async def test_query_open_orders_never_mixes_pages_from_different_watermarks() -> None:
    full, tail = [_order(i) for i in range(1, 1001)], [_order(1001)]
    pages = [_orders(full, 7), _orders(tail, 8), _orders(full, 8), _orders(tail, 8)]
    broker, client = _broker(lambda _m, _p: pages.pop(0))
    res = await broker.query_open_orders(ACC)
    assert (len(res.orders), res.watermark) == (1001, 8)
    assert [p.after_uid for _m, p in client.calls] == [0, 1000, 0, 1000]

    seqs = iter(range(100))
    broker, _ = _broker(lambda _m, p: _orders(tail if p.after_uid else full, next(seqs)))
    with pytest.raises(QueryFailed):
        await broker.query_open_orders(ACC)

    broker, _ = _broker(lambda _m, _p: _orders([], None))
    assert (await broker.query_open_orders(ACC)).watermark is None


async def test_order_history_flag_and_query_failures() -> None:
    broker, client = _broker(lambda _m, _p: _orders([], None))
    assert await broker.has_order_history(ACC) is False
    assert (client.calls[0][1].strategy_id, client.calls[0][1].states) == ("s1", None)
    broker, _ = _broker(lambda _m, _p: _orders([_order(1, state="CANCELLED")], None))
    assert await broker.has_order_history(ACC) is True

    broker, _ = _broker(lambda _m, _p: GatewayError("E_TIMEOUT", "timeout", data={"outcome": "unknown"}))
    queries: list[Callable[[], Any]] = [
        lambda: broker.has_order_history(ACC),
        lambda: broker.open_orders(ACC),
        lambda: broker.query_open_orders(ACC),
        lambda: broker.query_orders_by_cids(ACC, ["c1"]),
        lambda: broker.account_snapshot(ACC),
        lambda: broker.positions(ACC),
        lambda: broker.asset(ACC),
        lambda: broker.bars(SYM, "1d", 1),
        lambda: broker.instrument(SYM),
        lambda: broker.corporate_actions(SYM, start_day="20261201", end_day="20261231"),
        lambda: broker.trading_dates("20261201", "20261231"),
    ]
    for i, query in enumerate(queries):
        with pytest.raises(QueryFailed) as err:
            await query()
        assert err.value.code == "E_TIMEOUT" and isinstance(err.value, StrategyError), f"query #{i}"


async def test_account_snapshot_converts_every_allocation_field() -> None:
    dto = w.GetAllocationResultDTO(
        account_id=ACC, owner="s1", owner_version=5, owner_seq=42, ts_us=99, account_day="20261224",
        ready=False, not_ready_reason="snapshot_stale",
        cash_e4=1_000_000, reserved_cash_e4=200_000, free_cash_e4=800_000,
        frozen=[w.AllocFreezeDTO(symbol=SYM, reason="manual", side="SELL", ts_us=3)],
        unproven=[w.AllocUnprovenDTO(order_uid=9, symbol=SYM, side="BUY", unproven_qty=500, reason="lost")],
        positions=[
            w.AllocPositionDTO(
                symbol=SYM, total_qty=1000, sellable_qty=600, reserved_sell_qty=100, free_sellable_qty=500,
                cost_e4=39_000_000,
            )
        ],
    )
    broker, client = _broker(lambda _m, _p: dto)
    snap = await broker.account_snapshot(ACC)
    assert client.calls[0][0] == "get_allocation" and client.calls[0][1].account_id == ACC
    assert (snap.watermark, snap.version, snap.trading_day, snap.ts_us) == (42, 5, "20261224", 99)
    assert (snap.ready, snap.not_ready_reason) == (False, "snapshot_stale")
    assert (snap.asset.cash, snap.asset.reserved_cash, snap.asset.free_cash) == (100.0, 20.0, 80.0)
    pos = snap.positions[0]
    assert (pos.total_qty, pos.sellable_qty, pos.free_sellable_qty, pos.cost_price) == (1000, 600, 500, 3.9)
    assert snap.unproven == (UnprovenView(order_uid=9, symbol=SYM, side="BUY", qty=500, reason="lost"),)
    assert snap.frozen == (FreezeView(symbol=SYM, side="SELL", reason="manual", ts_us=3),)


async def test_corporate_actions_and_trading_dates() -> None:
    factor = DividendFactor(
        ex_date="20261224", ex_ts_ms=1, interest_e4=1_500, allot_price_e4=25_000, stock_bonus_bp=3_000,
        stock_gift_bp=2_000, allot_num_bp=1_000, dr_e8=123,
    )
    replies = {
        "get_divid_factors": w.GetDividFactorsResultDTO(factors=[factor]),
        "get_trading_dates": w.GetTradingDatesResultDTO(dates=["20261228", "20261225"]),
    }
    broker, client = _broker(lambda m, _p: replies[m])
    assert await broker.corporate_actions(SYM, start_day="20261201", end_day="20261231") == [
        CorporateActionView(
            symbol=SYM, ex_day="20261224", cash_per_share=0.15, bonus_ratio=0.3, transfer_ratio=0.2,
            allot_ratio=0.1, allot_price=2.5,
        )
    ]
    assert "dr" not in CorporateActionView.__struct_fields__
    assert await broker.trading_dates("20261225", "20261228") == ["20261225", "20261228"]
    assert [(p.start_date, p.end_date) for _m, p in client.calls] == [
        ("20261201", "20261231"), ("20261225", "20261228"),
    ]
    replies["get_divid_factors"] = w.GetDividFactorsResultDTO(factors=[])
    assert await broker.corporate_actions(SYM, start_day="20261201", end_day="20261231") == []


def test_quote_view_keeps_missing_exchange_time_and_pre_close_empty() -> None:
    def _view(exch_ts_ms: int, pre_close_e4: int | None) -> tuple[Any, ...]:
        q = _quote_snapshot_to_view(
            QuoteSnapshot(
                symbol=SYM, level="LEVEL_1", exch_ts_ms=exch_ts_ms, recv_us=2_000_000, last_e4=39_100,
                pre_close_e4=pre_close_e4, bid_px_e4=[], bid_vol=[], ask_px_e4=[], ask_vol=[], stale=False,
            )
        )
        return q.pre_close, q.exch_ts_us, q.recv_ts_us, q.ts_us

    assert _view(1_000, 39_000) == (3.9, 1_000_000, 2_000_000, 1_000_000)
    assert _view(0, None) == (None, None, 2_000_000, 2_000_000)
    assert _view(0, 0)[0] is None


async def test_place_reports_not_sent_only_when_intent_was_not_persisted() -> None:
    broker, client = _broker(lambda _m, _p: None, intents=_Intents(StateDbError("disk full")))
    broker.set_confirmed("tk-1", 1, seq_epoch="db-1")
    with pytest.raises(OrderNotSent) as not_sent:
        await broker.place(ACC, SYM, "BUY", 100, price=3.9, cid="c1")
    assert not_sent.value.cid == "c1" and client.calls == []

    lost = GatewayError("E_SESSION_CLOSED", "session closed", data={"outcome": "unknown"})
    broker, client = _broker(lambda _m, _p: lost)
    broker.set_confirmed("tk-1", 1, seq_epoch="db-1")
    with pytest.raises(OrderOutcomeUnknown) as unknown:
        await broker.place(ACC, SYM, "BUY", 100, price=3.9, cid="c1")
    assert unknown.value.cid == "c1" and len(client.calls) == 1


async def test_cancel_separates_unknown_outcome_from_rejection() -> None:
    ref = OrderRef(account=ACC, cid="c1", order_uid=1)
    cases: list[tuple[GatewayError, type[Exception]]] = [
        (GatewayError("E_TIMEOUT", "timeout"), OrderOutcomeUnknown),
        (GatewayError("E_SESSION_CLOSED", "lost", data={"outcome": "unknown"}), OrderOutcomeUnknown),
        (GatewayError("E_SESSION_CLOSED", "down", data={"outcome": "not_sent"}), NotLive),
        (GatewayError("E_ORDER_TERMINAL", "done"), OrderRejected),
    ]
    for error, expected in cases:
        broker, _ = _broker(lambda _m, _p, e=error: e)
        with pytest.raises(expected) as err:
            await broker.cancel(ref)
        if expected is OrderOutcomeUnknown:
            assert err.value.cid == "c1"  # type: ignore[attr-defined]


async def test_bar_end_time_for_each_index_format() -> None:
    def _us(*parts: int) -> int:
        tz = datetime.timezone(datetime.timedelta(hours=8))
        return int(datetime.datetime(*parts, tzinfo=tz).timestamp()) * 1_000_000  # type: ignore[arg-type, misc]

    close, minute = _us(2026, 12, 24, 15), _us(2026, 12, 24, 9, 35)
    cases: list[tuple[str, Any, int]] = [
        ("1d", "20261224", close),
        ("1d", 20261224, close),
        ("1d", "20261224000000", close),
        ("1d", _us(2026, 12, 24) // 1000, close),
        ("1m", "20261224093500", minute),
        ("5m", 20261224093500, minute),
        ("5m", minute // 1000, minute),
        ("1m", minute, minute),
        ("1m", 20261224, 0),
        ("1d", "20261340", 0),
        ("1d", 20260230, 0),
        ("5m", "20261224256000", 0),
        ("1d", "n/a", 0),
        ("1d", None, 0),
    ]
    for period, index, expected in cases:
        table = w.NbMarketTable(columns=["close"], index=[index], rows=[[3.9]])
        broker, _ = _broker(lambda _m, _p, t=table: w.NbMarketData(data={SYM: t}))
        bar = (await broker.bars(SYM, period, 1))[0]
        assert (bar.ts_us, bar.close) == (expected, 3.9), f"{period} {index!r}"


async def test_dividend_type_and_fresh_reach_the_gateway() -> None:
    detail = w.GetInstrumentDetailResultDTO(detail=w.NbInstrumentDetail(symbol=SYM, exchange="SH"))
    broker, client = _broker(lambda m, _p: detail if m == "get_instrument_detail" else w.NbMarketData(data={}))
    await broker.bars(SYM, "1d", 5)
    await broker.bars_batch([SYM], "1d", 5, dividend_type="front_ratio")
    await broker.instrument(SYM)
    await broker.instrument(SYM, fresh=True)
    assert [p.dividend_type for _m, p in client.calls[:2]] == ["none", "front_ratio"]
    assert [p.max_age_s for _m, p in client.calls[2:]] == [3600, 0]


async def test_gateway_refetches_instrument_within_one_clock_tick_when_cache_is_refused() -> None:
    clock = FakeClock()
    fetched: list[str] = []

    async def _rpc(_agent: str, method: str, params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
        fetched.append(method)
        return {"detail": {"symbol": params["symbol"], "PreClose": 3.9 + len(fetched) / 10}}

    hub = QuoteHub(QuotesConfig(source_agents=["ag"]), AlertSink(clock=clock), clock=clock)
    hub.bind_agent_bridge(rpc_caller=_rpc, is_agent_ready=lambda _a: True, agent_subs_getter=lambda _a: (set(), False))
    closes = [(await hub.get_instrument_detail(SYM, max_age_s=age)).pre_close_e4 for age in (0, 0, 3600)]
    assert closes == [40_000, 41_000, 41_000] and len(fetched) == 2


async def test_resync_request_blocks_orders_until_a_new_takeover_is_confirmed() -> None:
    requests: list[int] = []
    client = _Client(lambda _m, _p: None)
    broker = GatewayBroker(
        client=client, strategy_id="s1", intent_log=_Intents(),  # type: ignore[arg-type]
        on_resync_request=lambda: requests.append(1),
    )
    with pytest.raises(NotLive):
        broker.request_resync()
    broker.set_confirmed("tk-1", 1, seq_epoch="db-1")
    old = broker.session_generation()
    broker.request_resync()
    assert requests == [1] and broker.session_generation() == old
    with pytest.raises(NotLive):
        await broker.place(ACC, SYM, "BUY", 100, price=3.9)
    assert client.calls == []

    broker.set_confirmed("tk-2", 1, seq_epoch="db-1")
    assert broker.live and broker.session_generation() != old
