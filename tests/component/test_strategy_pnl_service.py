"""Strategy PnL service on the real ledger: prices, sealing, backfill, isolation from trading, and the endpoints."""

from __future__ import annotations

import datetime
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_INTERNAL, STATUS_SUCCEEDED
from qmt_gateway.core import pnl_service
from qmt_gateway.core.exchange_calendar import ExchangeCalendar
from qmt_gateway.core.quotes import LvcEntry
from qmt_gateway.core.strategy_registry import StrategyRevConfig
from qmt_gateway.domain.enums import OrderBiz, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey, Position, QuoteSnapshot
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.web.app import create_app
from tests.component.test_shared_allocation import (
    WEB_TOKEN,
    _caller,
    _headers,
    _make_v2_env,
    _seed_credit_snapshot,
    _seed_stock_snapshot,
)

pytestmark = pytest.mark.trading_days("20261221", "20261222")

FRI, MON, TUE = "20261218", "20261221", "20261222"
SYM = "600519.SH"
YUAN = 10_000


def _at(clock: FakeClock, day: str, hhmm: str) -> None:
    dt = datetime.datetime.strptime(day + hhmm, "%Y%m%d%H:%M").replace(tzinfo=clock.tz)
    seconds = dt.timestamp() - clock.now_us() / 1e6
    assert seconds >= 0
    clock.advance(seconds)


def _quote(app: GatewayApp, clock: FakeClock, price: float, *, sym: str = SYM, pre_close: float | None = None) -> None:
    app.quotes.lvc[sym] = LvcEntry(
        QuoteSnapshot(
            symbol=sym,
            level="L1",
            exch_ts_ms=clock.now_us() // 1000,
            recv_us=clock.now_us(),
            last_e4=round(price * YUAN),
            pre_close_e4=round(pre_close * YUAN) if pre_close is not None else None,
            bid_px_e4=[],
            bid_vol=[],
            ask_px_e4=[],
            ask_vol=[],
            stale=False,
        ),
        updated_us=clock.now_us(),
    )


def _position(clock: FakeClock, qty: int, *, sym: str = SYM, last: float | None = None) -> Position:
    return Position(
        account_id="acc_stock",
        symbol=sym,
        total_qty=qty,
        available_qty=qty,
        cost_price_e4=8 * YUAN,
        last_price_e4=round(last * YUAN) if last is not None else None,
        obs_us=clock.now_us(),
    )


def _enable(svc: GatewayService, acc: str, members: list[dict[str, Any]]) -> None:
    svc.alloc_lifecycle_web(
        acc, op="enable", payload={"request_id": f"en-{acc}", "members": members, "fee_ver": 1}, actor="op"
    )


def _stock_env(tmp_path: Path, *, qty: int = 1000) -> tuple[GatewayApp, FakeClock, GatewayService]:
    """acc_stock shared since Monday 10:00; s1 holds ``qty`` shares that cost 8 each, s2 nothing."""
    app, clock, svc = _make_v2_env(tmp_path)
    app.pnl.days.add_fetched([FRI, MON, TUE])
    app.pnl._spawn = None  # no history unless a test asks for it
    _seed_stock_snapshot(app, clock, positions=[_position(clock, qty)])
    holdings = [{"symbol": SYM, "qty": qty, "sellable_qty": qty, "cost_e4": qty * 8 * YUAN}]
    _enable(svc, "acc_stock", [{"sid": "s1", "cash_e4": 0, "holdings": holdings}, {"sid": "s2", "cash_e4": 0}])
    return app, clock, svc


def _roll(app: GatewayApp, clock: FakeClock, acc: str, day: str) -> None:
    snap = app.cache.build_physical_snapshot(acc)
    assert snap is not None
    app.allocation.rollover_account_day(acc, new_day=day, snap=snap)
    app.strategy_registry.load_from_db()


def _scan(app: GatewayApp, clock: FakeClock) -> None:
    """Let the ticker see new transfers while quotes keep arriving."""
    for _ in range(2):
        clock.advance(6.0)
        for sym, entry in app.quotes.lvc.items():
            app.quotes.lvc[sym] = LvcEntry(entry.quote, updated_us=clock.now_us())
        app.pnl.tick()


def _pnl(app: GatewayApp, sid: str = "s1") -> dict[str, Any]:
    return next(it for it in app.pnl.overview()["items"] if it["sid"] == sid)


def _yuan(item: dict[str, Any], *metrics: str) -> tuple[float | None, ...]:
    return tuple(None if item[f"{m}_e4"] is None else item[f"{m}_e4"] / YUAN for m in metrics)


def _trade(app: GatewayApp, acc: str, biz: OrderBiz, qty: int, price: float, cid: str) -> None:
    res = app.oms.place_order(
        _caller("s1", acc),
        PlaceOrderCmd(
            strategy_id="s1",
            client_order_id=cid,
            account_id=acc,
            symbol=SYM,
            biz=biz,
            price_type=PriceType.LIMIT,
            price_e4=round(price * YUAN),
            qty=qty,
            takeover_id="tk-s1",
        ),
    )
    assert res.order.reject_code is None, res.order.reject_msg
    ref = app.router.get(acc)
    common: dict[str, Any] = {
        "broker_account_id": ref.broker_account_id,
        "order_sys_id": f"SYS-{cid}",
        "exchange": "SH",
        "symbol": SYM,
        "remark": res.order.broker_tag,
    }
    with UnitOfWork(app.db) as uow:
        order = BrokerOrderDTO(**common, status=STATUS_SUCCEEDED, traded_volume=qty, traded_amount=qty * price)
        app.oms.ingest_order(uow, ref, order, ObsKey(1, 2, 0), source="CALLBACK")
    with UnitOfWork(app.db) as uow:
        trade = BrokerTradeDTO(**common, trade_id=f"TR-{cid}", price=price, volume=qty, amount=qty * price)
        app.oms.ingest_trade(uow, ref, trade, source="CALLBACK")


def _rows(app: GatewayApp, sid: str = "s1") -> dict[str, tuple[Any, ...]]:
    return {
        str(r[0]): tuple(r)[1:]
        for r in app.db.conn.execute(
            "SELECT trading_day, cum_pnl_e4, quality, finalized FROM pnl_daily WHERE sid = ? ORDER BY trading_day",
            (sid,),
        )
    }


def test_margin_buy_and_sell_to_repay_never_subtract_the_debt_again(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        app.pnl.days.add_fetched([FRI, MON, TUE])
        _seed_credit_snapshot(app, clock)
        _enable(svc, "acc_credit", [{"sid": "s1", "cash_e4": 100_000 * YUAN}])
        clock.advance(1.0)
        _quote(app, clock, 10.0)
        _trade(app, "acc_credit", OrderBiz.MARGIN_BUY, 1000, 10.0, "c-27")
        own = app.allocation.get_owner("acc_credit", "s1")
        assert own is not None and own.fin_debt_e4 == 10_000 * YUAN
        assert _yuan(_pnl(app), "today", "month", "year", "total") == (-5.1, -5.1, -5.1, -5.1)
        _quote(app, clock, 11.0)
        assert _yuan(_pnl(app), "today", "total") == (994.9, 994.9)
        assert _pnl(app)["basis"] == "credit_limit"

        _at(clock, MON, "15:05")
        _quote(app, clock, 11.0)
        app.pnl.on_eod()
        assert _rows(app) == {MON: (994.9 * YUAN, "OK", 0)}

        _at(clock, TUE, "10:00")
        _seed_credit_snapshot(app, clock)
        _roll(app, clock, "acc_credit", TUE)
        _quote(app, clock, 11.0, pre_close=11.0)
        assert _yuan(_pnl(app), "today", "total") == (0.0, 994.9)
        _trade(app, "acc_credit", OrderBiz.SELL_TO_REPAY, 1000, 11.0, "c-31")
        item = _pnl(app)
        assert _yuan(item, "today", "month", "total") == (-10.61, 984.29, 984.29)
        assert (item["status"], item["as_of_day"], item["since_day"]) == ("ok", TUE, MON)
        app.pnl.on_eod()
        assert _rows(app)[MON][2] == 1  # sealed once the ledger has rolled over
    finally:
        app.db.close()


def test_share_transfers_count_at_market_price_and_both_sides_agree(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        assert _pnl(app)["estimated"] == ["today", "month", "year", "total"]  # not marked yet
        _scan(app, clock)
        assert _yuan(_pnl(app), "today", "total") == (0.0, 0.0)  # by cost it would show +2000
        assert _pnl(app)["estimated"] == []

        _quote(app, clock, 11.0)
        app.allocation.transfer_position(
            "acc_stock", symbol=SYM, from_owner="s1", to_owner="s2", sellable_qty=400,
            request_id="tp", actor="op", has_open_orders=False,
        )  # fmt: skip
        _scan(app, clock)
        _quote(app, clock, 12.0)
        assert _yuan(_pnl(app), "total") == (1_000 + 600.0,)
        assert _yuan(_pnl(app, "s2"), "total") == (400.0,)
        assert app.pnl.overview()["totals"]["total_e4"] == 2_000 * YUAN
        pair = app.db.conn.execute(
            "SELECT m.price_e4, m.mv_e4, m.estimated FROM pnl_flow_marks m JOIN alloc_journal j ON j.jid = m.jid "
            "WHERE j.request_id = 'tp' ORDER BY m.jid"
        ).fetchall()
        assert [tuple(r) for r in pair] == [(11 * YUAN, -4_400 * YUAN, 0), (11 * YUAN, 4_400 * YUAN, 0)]
    finally:
        app.db.close()


def test_replayed_transfer_uses_the_close_of_its_day_instead_of_the_current_price(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO restore_items(batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                "VALUES('b', 'OP', 'replay', 1, 'REDONE', '{}', 0)"
            )
        app.allocation.transfer_position(
            "acc_stock", symbol=SYM, from_owner="s1", to_owner="s2", sellable_qty=400,
            request_id="replay", actor="op", has_open_orders=False,
        )  # fmt: skip
        _scan(app, clock)
        marks = "SELECT price_e4, estimated FROM pnl_flow_marks WHERE jid > 1 ORDER BY jid"
        assert app.db.conn.execute(marks).fetchall() == []
        _at(clock, MON, "15:05")
        _quote(app, clock, 13.0)
        app.pnl.on_eod()
        app.pnl.on_eod()
        assert [tuple(r) for r in app.db.conn.execute(marks)] == [(13 * YUAN, 1), (13 * YUAN, 1)]
        assert _yuan(_pnl(app, "s2"), "total") == (0.0,)
    finally:
        app.db.close()


def test_late_row_rewrites_its_own_sealed_day(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, MON, "15:05")
        _quote(app, clock, 10.5)
        app.pnl.on_eod()
        _at(clock, TUE, "15:05")
        _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000)])
        _roll(app, clock, "acc_stock", TUE)
        _quote(app, clock, 11.0, pre_close=10.5)
        app.pnl.on_eod()
        assert _rows(app) == {MON: (500 * YUAN, "OK", 1), TUE: (1_000 * YUAN, "OK", 0)}

        # Income that belongs to Monday but is only reported now
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO alloc_journal(account_id, owner, trading_day, kind, cash_delta_e4, actor, ts_us) "
                "VALUES('acc_stock', 's1', ?, 'CORP_ACTION', ?, 'op', ?)",
                (MON, -30 * YUAN, clock.now_us()),
            )
        clock.advance(61.0)
        app.pnl.tick()
        assert _rows(app) == {MON: (470 * YUAN, "OK", 1), TUE: (970 * YUAN, "OK", 0)}
        out = app.pnl.daily("s1")
        assert [(r["trading_day"], r["pnl_e4"]) for r in out["rows"]] == [(MON, 470 * YUAN), (TUE, 500 * YUAN)]
        assert _yuan(out["summary"], "today", "total") == (500.0, 970.0)
    finally:
        app.db.close()


def test_ex_rights_day_is_flagged_until_the_corporate_action_is_recorded(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, MON, "15:05")
        _quote(app, clock, 10.0)
        app.pnl.on_eod()
        _at(clock, TUE, "10:00")
        _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000)])
        _roll(app, clock, "acc_stock", TUE)
        _quote(app, clock, 9.0, pre_close=9.0)  # one yuan per share dividend, price adjusted
        item = _pnl(app)
        assert _yuan(item, "today", "total") == (-1000.0, -1000.0)
        assert (item["ex_rights_symbols"], item["status"]) == ([SYM], "estimated")

        app.allocation.apply_corp_action(
            "acc_stock", symbol=SYM, record_day=MON, bonus_num=0, bonus_den=1, dividend_e4_per_share=YUAN,
            request_id="ca", actor="op", note="dividend",
        )  # fmt: skip
        item = _pnl(app)
        assert _yuan(item, "today", "total") == (0.0, 0.0)
        assert (item["ex_rights_symbols"], item["status"]) == ([], "ok")
    finally:
        app.db.close()


def test_price_sources_fall_back_in_order_and_a_missing_price_hides_the_sum(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        item = _pnl(app)
        assert _yuan(item, "today", "month", "year", "total") == (None, None, None, None)
        assert (item["status"], item["missing_symbols"], item["equity_e4"]) == ("unavailable", [SYM], None)
        overview = app.pnl.overview()
        assert overview["totals"]["total_excluded_sids"] == ["s1"]
        assert overview["totals"]["total_e4"] == 0  # s2 holds nothing: a known zero
        assert _pnl(app, "s_excl")["status"] == "not_tracked"

        _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000, last=10.0)])
        _scan(app, clock)
        assert _yuan(_pnl(app), "total") == (0.0,)
        _quote(app, clock, 12.0)
        assert _yuan(_pnl(app), "total") == (2000.0,)  # a fresh quote wins
        clock.advance(100.0)
        assert _yuan(_pnl(app), "total") == (0.0,)  # stale quote: the broker's price again
        _seed_stock_snapshot(app, clock, positions=[])
        item = _pnl(app)
        assert (_yuan(item, "total"), item["status"]) == ((2000.0,), "estimated")
    finally:
        app.db.close()


def test_missing_yesterday_uses_the_quoted_previous_close_without_storing_it(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, TUE, "10:00")  # nothing was running at Monday's close
        _quote(app, clock, 11.5, pre_close=11.0)
        item = _pnl(app)
        assert _yuan(item, "today", "total") == (500.0, 1500.0)
        assert item["estimated"] == ["today"]
        _scan(app, clock)
        assert app.db.conn.execute("SELECT COUNT(*) FROM pnl_marks").fetchone()[0] == 0
        assert app.pnl.daily("s1")["rows"][0]["pnl_e4"] is None

        _quote(app, clock, 11.5)  # no previous close either: Monday's part must not leak into today
        item = _pnl(app)
        assert _yuan(item, "today", "total") == (None, 1500.0)
        assert (item["status"], item["reasons"]) == ("partial", ["backfilling"])

        app.pnl.days = type(app.pnl.days)(lambda _d: None)
        assert _yuan(_pnl(app), "today", "month", "year", "total") == (None, None, None, 1500.0)
        assert "calendar_unknown" in _pnl(app)["reasons"]
    finally:
        app.db.close()


@pytest.mark.parametrize("broker_has_history", [True, False])
async def test_backfill_of_a_ledger_older_than_the_statistics(tmp_path: Path, broker_has_history: bool) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        closes = {MON: 10.0, TUE: 11.0} if broker_has_history else {TUE: 11.0}
        asked: list[tuple[str, str]] = []

        async def fetch_days(start: str, end: str) -> list[str]:
            return [FRI, MON, TUE]

        async def fetch_bars(symbols: list[str], start: str, end: str) -> dict[str, Any]:
            asked.append((start, end))
            days = [d for d in closes if start <= d <= end]
            rows = [[0, closes[d]] for d in days]
            return {s: {"columns": ["time", "close"], "index": days, "rows": rows} for s in symbols}

        app.pnl.bind_agent_bridge(fetch_days=fetch_days, fetch_bars=fetch_bars, spawn=lambda _c, _n: None)
        _at(clock, TUE, "10:00")
        while not app.pnl._pump(1000):
            pass
        await app.pnl.fetch_history()
        assert asked == []  # never while orders can be placed
        assert _pnl(app)["reasons"] == ["no_price"]

        _at(clock, TUE, "15:30")
        await app.pnl.fetch_history()
        assert asked == [(MON, TUE)]
        item = _pnl(app)
        if broker_has_history:
            assert _yuan(item, "today", "total") == (1000.0, 1000.0)
            assert (item["since_day"], item["since_limited"]) == (MON, [])
            assert item["estimated"] == ["month", "year", "total"]
            assert _rows(app) == {MON: (0, "EST", 0), TUE: (1000 * YUAN, "OK", 0)}
        else:
            assert _yuan(item, "today", "total") == (0.0, 0.0)
            assert (item["since_day"], item["since_limited"]) == (TUE, ["today", "month", "year", "total"])
            assert _rows(app) == {TUE: (0, "EST", 0)}
    finally:
        app.db.close()


async def test_broken_statistics_never_touch_orders_rollover_or_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        app.db.conn.execute("DROP TABLE pnl_marks")
        app.db.conn.execute("DROP TABLE pnl_daily")
        backups: list[str] = []
        monkeypatch.setattr(app, "trigger_eod_backup", lambda: backups.append("eod"))
        _at(clock, MON, "15:05")
        _quote(app, clock, 10.0)
        await app.reconciler.run_eod()
        assert backups == ["eod"]
        assert not app.db.in_tx and not app.db.safe_mode
        failures = [a for a in app.alerts.recent(100) if a.code == "STRATEGY_PNL_FAILED"]
        assert len(failures) == 1

        _at(clock, TUE, "10:00")
        _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000)])
        monkeypatch.setattr(app.pnl, "_read_journal", lambda _limit: 1 / 0)
        clock.advance(120.0)
        app.pnl.tick()
        _roll(app, clock, "acc_stock", TUE)
        _trade(app, "acc_stock", OrderBiz.SELL, 100, 10.0, "after-failure")
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
        assert not app.db.safe_mode

        # An existing database gets the missing tables back on the next start, with its journal untouched.
        journal = app.db.conn.execute("SELECT COUNT(*), SUM(jid) FROM alloc_journal").fetchone()
        migrate(app.db, node_id="1")
        assert app.db.conn.execute("SELECT COUNT(*) FROM pnl_marks").fetchone()[0] == 0
        assert app.db.conn.execute("SELECT COUNT(*) FROM pnl_daily").fetchone()[0] == 0
        assert tuple(app.db.conn.execute("SELECT COUNT(*), SUM(jid) FROM alloc_journal").fetchone()) == tuple(journal)
    finally:
        app.db.close()


async def test_pnl_endpoints(tmp_path: Path) -> None:
    app, clock, svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, MON, "15:05")
        _quote(app, clock, 10.5)
        app.pnl.on_eod()
        before = app.db.conn.total_changes
        transport = httpx.ASGITransport(app=create_app(svc, token=WEB_TOKEN))
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as client:
            assert (await client.get("/api/v1/strategies/pnl")).status_code == 401
            r = await client.get("/api/v1/strategies/pnl", headers=_headers())
            assert r.status_code == 200
            assert {it["sid"]: it["status"] for it in r.json()["items"]} == {
                "s1": "ok",
                "s2": "ok",
                "s_excl": "not_tracked",
            }
            assert r.json()["totals"]["today_e4"] == 500 * YUAN

            r = await client.get("/api/v1/strategies/s1/pnl/daily", headers=_headers())
            body = r.json()
            assert body["summary"]["month_e4"] == 500 * YUAN
            assert [(x["trading_day"], x["pnl_e4"], x["inflow_e4"]) for x in body["rows"]] == [
                (MON, 500 * YUAN, 10_000 * YUAN)
            ]
            assert [(f["kind"], f["qty"], f["price_e4"], f["amount_e4"]) for f in body["flows"]] == [
                ("ADJUST", 1000, 10 * YUAN, 10_000 * YUAN)
            ]
            assert {n["code"] for n in body["notes"]} == {"ledger", "capital", "ex_rights"}

            for url, status in (
                ("/api/v1/strategies/nope/pnl/daily", 404),
                ("/api/v1/strategies/s1/pnl/daily?account_id=acc_credit", 404),
                ("/api/v1/strategies/s1/pnl/daily?from=2026-12-21", 422),
                ("/api/v1/strategies/s1/pnl/daily?from=20261222&to=20261221", 422),
            ):
                assert (await client.get(url, headers=_headers())).status_code == status, url
        assert app.db.conn.total_changes == before
    finally:
        app.db.close()


# ---------------------------------------------------------------------------------------------------- performance

GROUPS = {"running": ["s1"], "active": ["s1", "s2"], "all": ["s1", "s2", "s_excl"]}


def _performance(app: GatewayApp, **kwargs: Any) -> dict[str, Any]:
    return app.pnl.performance(groups=GROUPS, **kwargs)


def _perf(out: dict[str, Any], sid: str = "s1") -> dict[str, Any]:
    return next(it["perf"] for it in out["items"] if it["sid"] == sid)


def _returns(perf: dict[str, Any]) -> tuple[int | None, ...]:
    return tuple(perf["rates"][f"return_{m}_ppm"] for m in ("today", "month", "year", "total"))


def _journal(
    app: GatewayApp,
    clock: FakeClock,
    sid: str,
    day: str,
    yuan: int,
    *,
    kind: str = "CORP_ACTION",
    qty: int = 0,
    request_id: str | None = None,
) -> None:
    with UnitOfWork(app.db) as uow:
        uow.execute(
            "INSERT INTO alloc_journal(account_id, owner, trading_day, kind, cash_delta_e4, symbol, qty_delta, "
            "request_id, actor, ts_us) VALUES('acc_stock', ?, ?, ?, ?, ?, ?, ?, 'op', ?)",
            (sid, day, kind, yuan * YUAN, SYM if qty else None, qty, request_id, clock.now_us()),
        )


def _annualized(window: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(window[f"annualized_{name}"] for name in ("return_ppm", "span_days", "null_reason"))


def _count_builds(monkeypatch: pytest.MonkeyPatch, clock: FakeClock | None = None, seconds: float = 0.0) -> list[int]:
    """Number of ledgers in every series built from now on; each build takes ``seconds``."""
    built: list[int] = []
    build = pnl_service.build_series

    def counted(ledgers: Any, **kwargs: Any) -> Any:
        built.append(len(ledgers))
        if clock is not None:
            clock.set_mono(clock.mono() + seconds)
        return build(ledgers, **kwargs)

    monkeypatch.setattr(pnl_service, "build_series", counted)
    return built


def test_returns_go_from_the_first_session_to_a_late_row_like_a_cold_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _quote(app, clock, 10.3)
        out = _performance(app, selected=["s1"])
        perf = _perf(out)
        assert (perf["status"], _returns(perf)) == ("ok", (30_000,) * 4)
        assert (perf["rates"]["live"]["day"], perf["rates"]["window"]["null_reason"]) == (MON, "no_capital")
        assert [it["pnl"] for it in out["items"]] == app.pnl.overview()["items"]
        assert [it["mv_e4"] for it in out["items"]] == [10_300 * YUAN, 0, None]
        assert out["groups"]["selected"]["perf"] == perf
        assert (_perf(out, "s2")["status"], _perf(out, "s_excl")["status"]) == ("no_capital", "not_tracked")
        group = out["groups"]["all"]
        assert (group["untracked_sids"], group["excluded"], _returns(group["perf"])) == (["s_excl"], [], (30_000,) * 4)
        assert (group["pnl"]["total_e4"], group["pnl"]["as_of_day"]) == (300 * YUAN, MON)
        assert group["pnl"]["by_basis"]["cash"]["equity_e4"] == 10_300 * YUAN

        _at(clock, MON, "15:05")
        _quote(app, clock, 10.5)
        assert _perf(_performance(app))["reasons"] == ["backfilling"]  # a closed day is never valued as live
        app.pnl.on_eod()
        assert "not_finalized" in _perf(_performance(app))["rates"]["flags"]
        _at(clock, TUE, "10:00")
        _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000)])
        _quote(app, clock, 10.5, pre_close=10.5)
        built = _count_builds(monkeypatch)
        _roll(app, clock, "acc_stock", TUE)
        assert "not_finalized" not in _perf(_performance(app))["rates"]["flags"] and built == []
        _at(clock, TUE, "15:05")
        _quote(app, clock, 11.0, pre_close=10.5)
        app.pnl.on_eod()
        before = _perf(_performance(app))
        assert _returns(before) == (47_619, 100_000, 100_000, 100_000)
        # Too short to annualize: that is no defect
        assert (before["status"], before["reasons"]) == ("ok", [])
        assert _annualized(before["rates"]["window"]) == (None, 2, "short_span")

        _journal(app, clock, "s1", MON, -30)  # reported only now
        late = _performance(app)
        assert _returns(_perf(late)) == (47_755, 97_000, 97_000, 97_000)
        assert _perf(late)["coverage"]["series_rev"] != before["coverage"]["series_rev"]
        cold = pnl_service.StrategyPnlService(
            app.db, app.strategy_registry, app.cache, app.quotes, app.calendar, app.alerts, clock=clock
        )
        cold.days.add_fetched([FRI, MON, TUE])
        assert cold.performance(groups=GROUPS) == late
    finally:
        app.db.close()


def test_transfer_between_members_does_not_move_the_group(tmp_path: Path) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        for day, before, after in ((MON, 11.0, 12.0), (TUE, 12.0, 13.0)):
            _quote(app, clock, before)
            app.allocation.transfer_position(
                "acc_stock", symbol=SYM, from_owner="s1", to_owner="s2", sellable_qty=400,
                request_id=f"tp-{day}", actor="op", has_open_orders=False,
            )  # fmt: skip
            _scan(app, clock)
            _quote(app, clock, after)
            expected = round((after / (10.0 if day == MON else 12.0) - 1) * 1_000_000)
            live = _performance(app)
            group = live["groups"]["active"]["perf"]
            assert (group["status"], group["rates"]["return_today_ppm"]) == ("ok", expected)
            assert _perf(live, "s1")["rates"]["return_today_ppm"] != expected
            _at(clock, day, "15:05")
            _quote(app, clock, after)
            app.pnl.on_eod()
            group = _performance(app)["groups"]["active"]["perf"]
            assert group["rates"]["return_today_ppm"] == expected  # the close agrees with the live step
            if day == MON:
                _at(clock, TUE, "10:00")
                _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000)])
                _roll(app, clock, "acc_stock", TUE)
        assert group["rates"]["window"]["flow_days"] == 1  # only the initial holdings came from outside
    finally:
        app.db.close()


def test_bases_are_never_mixed_and_a_missing_ledger_only_hides_its_own_basis(tmp_path: Path) -> None:
    app, clock, svc = _stock_env(tmp_path)
    try:
        _seed_credit_snapshot(app, clock)
        _enable(svc, "acc_credit", [{"sid": "s1", "cash_e4": 100_000 * YUAN}])
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _quote(app, clock, 10.5)
        out = _performance(app)
        perf = _perf(out)
        assert (perf["status"], perf["basis"], perf["reasons"]) == ("ok", "mixed", ["mixed_basis"])
        assert perf["rates"] is None and perf["coverage"] is None
        assert {b: _returns(p)[0] for b, p in perf["by_basis"].items()} == {"cash": 50_000, "credit_limit": 0}
        parts = out["groups"]["all"]["perf"]["by_basis"]
        assert {b: p["coverage"]["sids"] for b, p in parts.items()} == {"cash": ["s1", "s2"], "credit_limit": ["s1"]}
        assert "credit_limit_basis" in parts["credit_limit"]["rates"]["flags"]
        by_basis = out["groups"]["all"]["pnl"]["by_basis"]
        assert [by_basis[b]["equity_e4"] for b in ("cash", "credit_limit")] == [10_500 * YUAN, 100_000 * YUAN]

        _at(clock, TUE, "10:00")  # Monday's close of the shares was missed
        _quote(app, clock, 10.5)
        out = _performance(app)
        perf = _perf(out)["by_basis"]
        assert (perf["cash"]["status"], perf["cash"]["reasons"]) == ("unavailable", ["backfilling"])
        assert perf["credit_limit"]["status"] == "ok"
        group = out["groups"]["all"]
        assert group["excluded"] == [{"sid": "s1", "basis": "cash", "reason": "backfilling"}]
        assert group["perf"]["by_basis"]["cash"]["coverage"]["sids"] == ["s2"]
        alone = group["perf"]["by_basis"]["credit_limit"]
        assert (alone["status"], alone["coverage"]) == ("ok", perf["credit_limit"]["coverage"])
        only = _performance(app, selected=["s1"])["groups"]["selected"]["perf"]["by_basis"]["cash"]
        assert (only["status"], only["reasons"]) == ("unavailable", ["members_excluded"])
        assert _performance(app, selected=[])["groups"]["selected"]["perf"]["reasons"] == ["empty"]
    finally:
        app.db.close()


def test_building_stops_at_the_budget_and_goes_on_with_the_next_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)

        def poll() -> tuple[int, list[str]]:
            built.clear()
            out = _performance(app, selected=["s2"])
            perfs = {**{n: g["perf"] for n, g in out["groups"].items()}, **{i["sid"]: i["perf"] for i in out["items"]}}
            waiting = [n for n, p in perfs.items() if p["reasons"] == ["warming"]]
            assert out["warming"] is bool(waiting)
            assert all(perfs[n]["rates"] is None and perfs[n]["coverage"]["series_rev"] is None for n in waiting)
            return len(built), waiting

        built = _count_builds(monkeypatch, clock, seconds=1 / 32)  # 31.25 ms: the second one exceeds 50 ms
        assert poll() == (2, ["all", "selected", "s1", "s2"])
        assert poll() == (2, ["s1", "s2"])
        assert poll() == (2, [])
        assert poll() == (0, []) and poll() == (0, [])

        monkeypatch.undo()
        built = _count_builds(monkeypatch, clock, seconds=1.0)  # slower than the budget: still one per request
        app.pnl._price_version += 1
        assert [poll()[0] for _ in range(5)] == [1, 1, 1, 1, 0]  # s2 has no rows, so no price concerns it
    finally:
        app.db.close()


def test_calendar_knowledge_reaches_curves_and_series(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    wed = "20261223"
    known: dict[str, bool] = {MON: True, wed: True}
    monkeypatch.setattr(ExchangeCalendar, "is_open", lambda _self, day: known.get(day))
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        app.pnl.days.add_fetched([FRI, MON])
        app.pnl._spawn = None
        _seed_stock_snapshot(app, clock)
        _enable(svc, "acc_stock", [{"sid": "s1", "cash_e4": 1_000 * YUAN}, {"sid": "s2", "cash_e4": 0}])
        _at(clock, wed, "15:05")
        _journal(app, clock, "s1", wed, 100)
        before = _perf(_performance(app))  # Tuesday may have been a session, so this is no daily return
        assert (before["status"], _returns(before)) == ("partial", (None, 100_000, 100_000, 100_000))
        assert before["rates"]["nulls"]["today"] == "calendar_unknown"

        known[TUE] = False
        assert app.calendar._exchange is not None
        app.calendar._exchange.revision += 1
        after = _perf(_performance(app))
        assert (after["status"], _returns(after)) == ("ok", (100_000,) * 4)
        assert after["coverage"]["ledger_hash"] == before["coverage"]["ledger_hash"]
        assert after["coverage"]["series_rev"] != before["coverage"]["series_rev"]
    finally:
        app.db.close()


def test_broken_performance_leaves_amounts_and_sealing_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, MON, "15:05")
        _quote(app, clock, 10.5)

        def half_done(index: Any, _books: Any) -> None:
            index._taken = None
            raise KeyError

        with monkeypatch.context() as broken:
            broken.setattr(pnl_service._TransferIndex, "update", half_done)
            app.pnl.on_eod()
            out = _performance(app)
            assert _perf(out)["reasons"] == ["internal_error"]
            assert out["items"][0]["pnl"] == _pnl(app) and out["items"][0]["pnl"]["total_e4"] == 500 * YUAN
            clock.advance(61.0)
            app.pnl.tick()
        assert _rows(app) == {MON: (500 * YUAN, "OK", 0)}
        assert _perf(_performance(app))["status"] == "ok"  # rebuilt from the books

        attempts: list[int] = []

        def fail(ledgers: Any, **_kwargs: Any) -> Any:
            attempts.append(len(ledgers))
            raise ArithmeticError

        app.pnl._price_version += 1
        monkeypatch.setattr(pnl_service, "build_series", fail)
        for _ in range(2):  # the same input is not computed again on every poll
            out = _performance(app)
            assert _perf(out)["reasons"] == ["internal_error"] and _pnl(app)["status"] == "ok"
        assert attempts == [1, 2, 2, 1]  # three groups and s1
        assert [a for a in app.alerts.recent(100) if a.code == "STRATEGY_PNL_FAILED"] == []
    finally:
        app.db.close()


def test_one_request_sees_one_moment_and_tells_loading_from_failing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, _svc = _stock_env(tmp_path)
    try:
        with monkeypatch.context() as loading:
            loading.setattr(app.pnl, "_ready", lambda: False)
            out = _performance(app)
            assert _perf(out)["reasons"] == ["initializing"] and _perf(out)["rates"] is None
            assert out["groups"]["all"]["pnl"]["by_basis"]["cash"]["equity_e4"] is None
        with monkeypatch.context() as failing:
            failing.setattr(app.pnl, "_ready", lambda: 1 / 0)
            with pytest.raises(GatewayError) as err:
                _performance(app)
            assert (err.value.code, err.value.data) == (E_INTERNAL, {"reason": "pnl_read_failed"})

        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, MON, "15:00")
        clock.advance(58.0)
        _quote(app, clock, 10.5)
        first_reading = clock.now_us() + 1_000_000
        read = clock.now_us

        def ticking() -> int:
            clock.advance(1.0)  # Monday counts as closed from 15:01:00, the second reading
            return read()

        monkeypatch.setattr(clock, "now_us", ticking)
        out = _performance(app)
        assert (out["ts_us"], out["closed_date"]) == (first_reading, "20261220")
        assert {g["perf"]["rates"]["live_state"] for n, g in out["groups"].items() if n != "selected"} == {"live"}
        assert app.pnl.overview()["ts_us"] > out["ts_us"]
    finally:
        app.db.close()


# -------------------------------------------------------------------------------------------------------- history

History = Callable[..., Awaitable[dict[str, Any]]]


def _weekdays_open(monkeypatch: pytest.MonkeyPatch, *, unknown: str = "") -> None:
    def is_open(_self: Any, day: str) -> bool | None:
        weekday = datetime.date(int(day[:4]), int(day[4:6]), int(day[6:])).weekday()
        return None if day == unknown else weekday < 5 and day != "20270101"

    monkeypatch.setattr(ExchangeCalendar, "is_open", is_open)


def _empty_env(tmp_path: Path, *extra: str) -> tuple[GatewayApp, FakeClock, GatewayService]:
    """s1, s2 and ``extra`` share acc_stock and own nothing."""
    app, clock, svc = _make_v2_env(tmp_path)
    app.pnl._spawn = None
    config = StrategyRevConfig(
        kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=True, cancel_on_disconnect=True,
        takeover_required=True,
    )  # fmt: skip
    for sid in extra:
        app.strategy_registry.create_strategy(sid, config, request_id=f"cr-{sid}", actor="op", publish=True)
    _seed_stock_snapshot(app, clock)
    _enable(svc, "acc_stock", [{"sid": sid, "cash_e4": 0} for sid in ("s1", "s2", *extra)])
    return app, clock, svc


@asynccontextmanager
async def _history_client(svc: GatewayService) -> AsyncIterator[History]:
    transport = httpx.ASGITransport(app=create_app(svc, token=WEB_TOKEN))
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as client:

        async def get(**params: str) -> dict[str, Any]:
            r = await client.get("/api/v1/strategies/performance/history", params=params, headers=_headers())
            assert (r.status_code, r.headers["cache-control"]) == (200, "no-store"), r.text
            body: dict[str, Any] = r.json()
            return body

        yield get


def _fingerprints(page: dict[str, Any]) -> tuple[Any, ...]:
    return page["coverage"]["ledger_hash"], page["coverage"]["series_rev"]


def _page_tuple(page: dict[str, Any]) -> tuple[Any, ...]:
    return *_fingerprints(page), page["normalized"]["from"], page["normalized"]["to"]


async def _look_back(
    get: History, query: dict[str, str], same: Callable[[dict[str, Any]], tuple[Any, ...]] = _page_tuple
) -> tuple[dict[str, Any], list[dict[str, Any]], int]:
    """The client of the contract: a page that does not belong to the first one voids everything fetched so far.

    Returns the first page, all buckets and how often it had to start again.
    """
    for restarts in range(3):
        first = page = await get(**query)
        buckets: list[dict[str, Any]] = []
        while same(page) == same(first):
            buckets = page["buckets"] + buckets
            if page["next_page_to"] is None:
                return first, buckets, restarts
            page = await get(**query, page_to=page["next_page_to"])
    raise AssertionError("the history kept changing")


async def test_history_pages_share_range_and_breaks_and_join_to_the_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _weekdays_open(monkeypatch)
    app, clock, svc = _empty_env(tmp_path)
    try:
        _at(clock, "20270107", "10:00")
        days = app.pnl.days.between("20200101", "20270106")[0][-1001:]
        for day, yuan, kind in (
            (days[0], 100, "ADJUST"), (days[500], -100, "CORP_ACTION"), (days[501], 100, "ADJUST"),
            (days[-1], 10, "CORP_ACTION"),
        ):  # fmt: skip
            _journal(app, clock, "s1", day, yuan, kind=kind)
        query = {"sid": "s1", "from": "all", "to": "20270107"}
        async with _history_client(svc) as get:
            first, buckets, restarts = await _look_back(get, query)
            assert (len(first["buckets"]), first["truncated"], restarts) == (1000, True, 0)
            assert first["next_page_to"] == days[0]
            assert first["breaks"] == [{"day": days[501], "reason": "wiped_out", "before": True, "kind": "segment"}]
            assert first["page"] == {
                "from": days[1], "to": days[-1], "nav_base": {"day": days[0], "kind": "inception"},
            }  # fmt: skip
            second = await get(**query, page_to=first["next_page_to"])
            assert [b["key"] for b in second["buckets"]] == [days[0]] and second["next_page_to"] is None
            assert second["request"] == {"from": "all", "to": "20270107", "page_to": days[0]}
            for name in ("range", "breaks", "coverage", "normalized", "series_start", "live"):
                assert second[name] == first[name], name
            with monkeypatch.context() as unpaged:
                unpaged.setattr(pnl_service, "PAGE_LIMITS", {"day": 5000})
                whole = await get(**query)
            assert buckets == whole["buckets"] and [b["key"] for b in buckets] == days

            # The same interval as in the list, although the list asks up to today and today is not over.
            listed = _performance(app)
            window = _perf(listed)["rates"]["window"]
            assert _perf(listed)["coverage"] == first["coverage"]
            assert first["range"] == {**window, "key": "custom", "requested_to": "20270106"}
            assert (window["requested_to"], window["cap_day"]) == ("20270107", "20270106")
            assert (first["range"]["return_ppm"], first["range"]["reasons"]) == (100_000, ["wiped_out"])
            annualized = _annualized(window)
            assert annualized[0] is not None and annualized == _annualized(first["range"])
            last_year = await get(sid="s1")
            assert last_year["request"]["from"] == "20260106" and last_year["range"]["effective_from"] == "20260105"

            # Today belongs to the answer only when the request reaches it, not because a month was widened.
            assert first["live"]["day"] == "20270107" and last_year["live"] is not None
            month = await get(sid="s1", period="month", **{"from": "20261215", "to": "20270105"})
            assert month["request"] == {"from": "20261215", "to": "20270105", "page_to": None}
            assert month["normalized"] == {"from": "20261201", "to": "20270106"}
            assert month["live_state"] == "live" and month["live"] is None
            assert [(b["key"], b["partial"], b["return_ppm"]) for b in month["buckets"]] == [
                ("202612", False, 0), ("202701", True, 100_000),
            ]  # fmt: skip
            assert month["page"]["to"] == "20270106"

            # Annualized figures stand on closes: what happens today only moves the live step.
            _journal(app, clock, "s1", "20270107", 5, kind="CORP_ACTION")
            moved = _performance(app, selected=["s1"])
            assert _perf(moved)["rates"]["live"]["pnl_e4"] == 5 * YUAN != first["live"]["pnl_e4"]
            assert _annualized(_perf(moved)["rates"]["window"]) == annualized
            assert _annualized(moved["groups"]["selected"]["perf"]["rates"]["window"]) == annualized
    finally:
        app.db.close()


async def test_history_pages_fetched_across_the_close_are_told_apart_by_the_normalized_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _weekdays_open(monkeypatch, unknown="20270107")
    app, clock, svc = _empty_env(tmp_path)
    try:
        _journal(app, clock, "s1", "20070103", 100, kind="ADJUST")
        _journal(app, clock, "s1", "20270106", 10)
        _at(clock, "20270107", "15:00")
        query = {"sid": "s1", "period": "month", "from": "all", "to": "20270107"}
        async with _history_client(svc) as get:

            async def crossing(**params: str) -> dict[str, Any]:
                page = await get(**params)
                if not app.pnl._is_closed("20270107"):
                    clock.advance(61.0)
                return page

            settled = await get(**{**query, "to": "20261231"})
            first = await crossing(**query)
            second = await get(**query, page_to=first["next_page_to"])
            assert (len(first["buckets"]), first["next_page_to"], len(second["buckets"])) == (240, "20070131", 1)
            assert (first["buckets"][-1]["return_ppm"], first["range"]["complete"]) == (100_000, True)
            assert _fingerprints(first) == _fingerprints(second)
            assert (first["normalized"]["to"], second["normalized"]["to"]) == ("20270106", "20270107")
            assert (second["range"]["complete"], second["range"]["reasons"]) == (False, ["calendar_unknown"])
            # The close changed nothing for a range that ends before it.
            after = await get(**{**query, "to": "20261231"})
            assert _page_tuple(after) == _page_tuple(settled)
            assert all(after[name] == settled[name] for name in ("buckets", "range", "breaks"))

            with monkeypatch.context() as unpaged:
                unpaged.setattr(pnl_service, "PAGE_LIMITS", {"month": 5000})
                whole = await get(**query)
            january = whole["buckets"][-1]
            assert (len(whole["buckets"]), january["return_ppm"], january["pnl_e4"]) == (241, None, None)
            assert second["buckets"] + first["buckets"] != whole["buckets"]  # what comparing fingerprints alone accepts

            replies = [first]  # the page from before the close, then the service as it is now

            async def replay(**params: str) -> dict[str, Any]:
                return replies.pop() if replies else await get(**params)

            head, buckets, restarts = await _look_back(replay, query)
            assert (restarts, buckets, head["range"]) == (1, whole["buckets"], whole["range"])
            replies = [first]
            _, stale, restarts = await _look_back(replay, query, _fingerprints)
            assert restarts == 0 and stale[-1]["return_ppm"] == 100_000
    finally:
        app.db.close()


async def test_late_transfer_price_between_two_pages_makes_the_client_start_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _weekdays_open(monkeypatch)
    app, clock, svc = _empty_env(tmp_path, "s3")
    try:
        _at(clock, "20270108", "15:05")
        day = app.pnl.days.between("20200101", "20270108")[0][-1001]
        # s3 receives 2000 and passes 1000 to s1; s1 buys shares with it and passes them to s2, which sells them.
        # s3 earns 200 on shares of its own. The transfer of the shares has no price and nobody can tell it.
        _journal(app, clock, "s3", day, 2000, kind="ADJUST")
        _journal(app, clock, "s3", day, -1000, kind="TRANSFER", request_id="cash")
        _journal(app, clock, "s1", day, 1000, kind="TRANSFER", request_id="cash")
        _journal(app, clock, "s1", day, -1000, qty=100)
        _journal(app, clock, "s1", day, 0, kind="TRANSFER", qty=-100, request_id="shares")
        _journal(app, clock, "s2", day, 0, kind="TRANSFER", qty=100, request_id="shares")
        _journal(app, clock, "s2", day, 1000, qty=-100)
        _journal(app, clock, "s3", day, 200)
        app.pnl._asked[(day, SYM)] = clock.mono()
        query = {"sids": "s3,s1,s2", "from": "all", "to": "20270108"}
        async with _history_client(svc) as get:
            calls: list[str | None] = []

            async def repriced(**params: str) -> dict[str, Any]:
                page = await get(**params)
                calls.append(params.get("page_to"))
                if len(calls) == 1:
                    app.pnl._store_closes([(day, SYM, 10 * YUAN, "BAR1D")])
                return page

            old = await get(**query)
            assert (old["series_start"], old["range"]["return_ppm"]) == ({"day": day, "kind": "rebased"}, 0)
            head, buckets, restarts = await _look_back(repriced, query)
            assert (restarts, calls) == (1, [None, day, None, day])
            assert (head["series_start"], head["range"]["return_ppm"]) == ({"day": day, "kind": "inception"}, 100_000)
            assert head["coverage"]["ledger_hash"] == old["coverage"]["ledger_hash"]
            assert head["normalized"] == old["normalized"]
            assert head["coverage"]["series_rev"] != old["coverage"]["series_rev"]
            assert len(buckets) == 1001 and {b["nav_e6"] for b in buckets} == {1_100_000}
            with monkeypatch.context() as unpaged:
                unpaged.setattr(pnl_service, "PAGE_LIMITS", {"day": 5000})
                assert buckets == (await get(**query))["buckets"]
    finally:
        app.db.close()


async def test_history_of_two_bases_gives_amounts_only_and_shares_the_series_of_the_list(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, clock, svc = _stock_env(tmp_path)
    try:
        _seed_credit_snapshot(app, clock)
        _enable(svc, "acc_credit", [{"sid": "s1", "cash_e4": 100_000 * YUAN}])
        _quote(app, clock, 10.0)
        _scan(app, clock)
        _at(clock, MON, "15:05")
        _quote(app, clock, 10.5)
        app.pnl.on_eod()
        listed = svc.strategies_performance()
        built = _count_builds(monkeypatch)
        async with _history_client(svc) as get:
            both = await get(sid="s1")
            assert (both["status"], both["basis"], both["reasons"]) == ("ok", "mixed", ["mixed_basis"])
            assert (both["basis_available"], both["range"], both["live"]) == (["cash", "credit_limit"], None, None)
            (bucket,) = both["buckets"]
            assert {k: v for k, v in bucket.items() if k.endswith("_e4")} == {
                "pnl_e4": 500 * YUAN, "equity_e4": 110_500 * YUAN, "inflow_e4": 110_000 * YUAN, "outflow_e4": 0,
            }  # fmt: skip
            assert all(bucket[k] is None for k in ("return_ppm", "nav_e6", "drawdown_ppm", "max_drawdown_ppm", "days"))
            assert both["page"] == {"from": MON, "to": MON, "nav_base": None} and both["breaks"] == []

            parts = _perf(listed)["by_basis"]
            assert [_annualized(p["rates"]["window"]) for p in parts.values()] == [(None, 1, "short_span")] * 2
            for query in ({"sid": "s1", "basis": "cash"}, {"sid": "s1", "account_id": "acc_stock"}):
                one = await get(**query)
                assert (one["basis"], one["coverage"]) == ("cash", parts["cash"]["coverage"]), query
                assert one["buckets"][0]["return_ppm"] == one["range"]["return_ppm"] == 50_000
                assert one["buckets"][0]["finalized"] is False  # the account is still on Monday
            assert both["coverage"]["ledger_count"] == 2
            assert both["coverage"]["series_rev"] not in [p["coverage"]["series_rev"] for p in parts.values()]
            assert (await get(group="running"))["target"]["key"] == "running"
            svc.strategies_performance()
            assert built == []  # neither the history nor the list had to build a series of its own
            assert (await get(sids="s1"))["target"]["key"] == "selected" and len(built) == 2
            svc.strategies_performance(sids=["s1"])
            assert len(built) == 2
            built.clear()

            app.pnl._price_version += 1
            monkeypatch.setattr(pnl_service, "BUILD_BUDGET_MS", 0.0)
            assert (await get(group="all"))["status"] == "ok" and len(built) == 2  # no budget, no warming

            _at(clock, TUE, "10:00")
            _seed_stock_snapshot(app, clock, positions=[_position(clock, 1000)])
            _roll(app, clock, "acc_stock", TUE)
            assert (await get(sid="s1", basis="cash"))["buckets"][0]["finalized"] is True

            _at(clock, TUE, "15:05")  # no close for Tuesday and then none at all: the shares cannot be valued
            app.pnl._marks.clear()
            app.pnl._price_version += 1
            half = await get(sid="s1")
            assert (half["status"], half["basis"]) == ("unavailable", "mixed")
            assert half["target"]["excluded"] == [{"sid": "s1", "basis": "cash", "reason": "backfilling"}]
            assert half["coverage"]["ledger_count"] == 1 and half["buckets"][-1]["equity_e4"] == 100_000 * YUAN
            none = await get(sid="s1", account_id="acc_stock")
            assert (none["status"], none["reasons"]) == ("unavailable", ["backfilling"])
            assert none["coverage"] is none["page"] is none["range"] is none["basis"] is None
            assert (none["buckets"], none["basis_available"]) == ([], [])

            def fail(*_args: Any, **_kwargs: Any) -> Any:
                raise ArithmeticError

            monkeypatch.setattr(pnl_service, "make_buckets", fail)
            broken = await get(sid="s1", basis="credit_limit")
            assert (broken["status"], broken["reasons"], broken["buckets"]) == ("unavailable", ["internal_error"], [])
    finally:
        app.db.close()
