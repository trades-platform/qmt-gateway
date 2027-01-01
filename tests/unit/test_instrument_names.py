"""Security name book: sources, freshness, bounded lookups and its own small transactions."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.core.instrument_names import InstrumentNames, clean_name
from qmt_gateway.storage.db import Database
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.telemetry import current_origin, reset_origin, set_origin

ETF, STOCK, REPO = "588000.SH", "600519.SH", "204001.SH"


class _Env:
    """A real database and a scripted QMT; ``answers`` maps a symbol to its name or to the error to raise."""

    def __init__(self, db: Database) -> None:
        self.db = db
        self.clock = FakeClock()
        self.agent: str | None = "ag"
        self.answers: dict[str, Any] = {}
        self.calls: list[str] = []
        self.origins: list[str] = []
        self.max_concurrent = 0
        self._concurrent = 0
        self.names = self.reopen()

    def reopen(self) -> InstrumentNames:
        self.names = InstrumentNames(
            self.db, clock=self.clock, pick_agent=lambda: self.agent, call_agent=self._call
        )
        return self.names

    async def _call(self, agent_id: str, method: str, params: dict[str, Any]) -> dict[str, Any]:
        assert (agent_id, method) == ("ag", "get_instrument_detail")
        self.calls.append(params["symbol"])
        self.origins.append(current_origin())
        self._concurrent += 1
        self.max_concurrent = max(self.max_concurrent, self._concurrent)
        try:
            await asyncio.sleep(0)
            answer = self.answers.get(params["symbol"], "")
            if isinstance(answer, Exception):
                raise answer
            return {"detail": {"InstrumentName": answer}}
        finally:
            self._concurrent -= 1

    async def ask(self, *symbols: str) -> tuple[dict[str, str], list[str]]:
        """Look up, let the background requests finish, look up again."""
        self.names.lookup(symbols)
        while self.names._tasks:
            await asyncio.gather(*self.names._tasks)
        return self.names.lookup(symbols)


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[_Env]:
    db = Database(tmp_path / "g.db")
    migrate(db, node_id="1")
    e = _Env(db)
    yield e
    await e.names.shutdown()
    db.close()


async def test_broker_name_shows_at_once_and_is_replaced_by_the_qmt_name(env: _Env) -> None:
    env.answers[ETF] = "科创50 ETF"
    env.names.observe(ETF, "科创50")
    assert env.names.lookup([ETF]) == ({ETF: "科创50"}, [ETF])
    assert await env.ask(ETF) == ({ETF: "科创50ETF"}, [])
    env.names.observe(ETF, "券商简称")
    assert env.names.lookup([ETF]) == ({ETF: "科创50ETF"}, [])
    assert env.calls == [ETF]


async def test_background_lookup_is_not_charged_to_the_page_that_triggered_it(env: _Env) -> None:
    token = set_origin("web")
    try:
        await env.ask(STOCK)
    finally:
        reset_origin(token)
    assert env.origins == ["internal"]


async def test_empty_qmt_answer_keeps_the_broker_name_and_is_not_repeated_for_ten_minutes(env: _Env) -> None:
    env.names.observe(REPO, "GC001")
    assert await env.ask(REPO, STOCK) == ({REPO: "GC001"}, [])
    env.clock.advance(599)
    await env.ask(REPO, STOCK)
    assert env.calls == [REPO, STOCK]
    env.clock.advance(2)
    await env.ask(REPO, STOCK)
    assert env.calls == [REPO, STOCK] * 2


@pytest.mark.parametrize("fetched, later_s", [((8, 50), 26 * 60), ((9, 30), 6 * 3600)])
async def test_old_name_shows_while_it_is_refreshed_once(env: _Env, fetched: tuple[int, int], later_s: float) -> None:
    env.clock._now_us = int(datetime(2026, 12, 2, *fetched, tzinfo=env.clock.tz).timestamp() * 1_000_000)
    env.answers[STOCK] = "海润光伏"
    await env.ask(STOCK)
    env.answers[STOCK] = "＊ST海润"
    env.clock.advance(later_s - 120)
    assert env.names.lookup([STOCK]) == ({STOCK: "海润光伏"}, [])
    env.clock.advance(120)
    assert env.names.lookup([STOCK]) == ({STOCK: "海润光伏"}, [STOCK])
    assert await env.ask(STOCK) == ({STOCK: "*ST海润"}, [])
    assert len(env.calls) == 2


async def test_offline_lookup_waits_for_an_agent_and_failures_back_off(env: _Env) -> None:
    env.agent = None
    assert await env.ask(STOCK) == ({}, [STOCK])
    assert env.calls == []
    env.agent = "ag"
    env.answers[STOCK] = RuntimeError("link lost")
    assert await env.ask(STOCK) == ({}, [STOCK])
    await env.ask(STOCK)
    assert len(env.calls) == 1
    env.clock.advance(61)
    env.answers[STOCK] = "贵州茅台"
    assert await env.ask(STOCK) == ({STOCK: "贵州茅台"}, [])


async def test_many_unknown_symbols_stay_bounded_and_untradable_ones_are_never_asked(env: _Env) -> None:
    env.names.observe("430047.BJ", "诺思兰德")
    assert await env.ask("430047.BJ", "junk") == ({"430047.BJ": "诺思兰德"}, [])
    assert env.calls == []
    many = [f"{i:06d}.SZ" for i in range(1000)]
    _, pending = env.names.lookup(many)
    assert pending == many
    while env.names._tasks:
        await asyncio.gather(*env.names._tasks)
    assert len(env.calls) == 512 and env.max_concurrent == 4


async def test_names_are_stored_in_throttled_transactions_that_never_enter_safe_mode(env: _Env) -> None:
    begun: list[str] = []
    env.db.conn.set_trace_callback(lambda sql: begun.append(sql) if sql.startswith("BEGIN") else None)
    for i in range(50):  # 100 ms ticker for five seconds
        env.names.observe(STOCK, f"名称{i}")
        env.names.tick()
        env.clock.advance_ms(99)
    assert len(begun) == 1
    env.db.conn.set_trace_callback(None)

    env.db.conn.execute("ALTER TABLE instrument_names RENAME TO hidden")
    env.clock.advance(5)
    env.names.tick()
    assert not env.db.safe_mode and not env.db.in_tx
    env.db.conn.execute("ALTER TABLE hidden RENAME TO instrument_names")
    env.clock.advance(61)
    env.names.tick()
    env.agent = None
    assert env.reopen().lookup([STOCK])[0] == {STOCK: "名称49"}


async def test_shutdown_cancels_requests_and_keeps_names_for_an_offline_restart(env: _Env) -> None:
    async def hang(*_: Any) -> dict[str, Any]:
        await asyncio.Event().wait()
        raise AssertionError

    env.names.observe(ETF, "科创50")
    env.names._call_agent = hang
    env.names.lookup([STOCK])
    await asyncio.sleep(0)
    await env.names.shutdown()
    assert not env.names._tasks
    assert env.names.lookup([STOCK]) == ({}, [STOCK])
    assert not env.names._tasks

    env.agent = None
    assert env.reopen().lookup([ETF]) == ({ETF: "科创50"}, [])


async def test_names_work_in_memory_without_the_table(env: _Env) -> None:
    env.db.conn.execute("DROP TABLE instrument_names")
    names = env.reopen()
    names.observe(ETF, "科创50")
    names.tick()
    assert names.lookup([ETF])[0] == {ETF: "科创50"}
    assert not env.db.safe_mode


@pytest.mark.parametrize(
    "raw, want",
    [
        ("五 粮 液", "五粮液"),
        ("万  科Ａ", "万科A"),
        ("  ", None),
        ("乱\ufffd码", None),
        ("坏\x07名", None),
        ("长" * 33, None),
        (None, None),
    ],
)
def test_clean_name(raw: Any, want: str | None) -> None:
    assert clean_name(raw) == want
