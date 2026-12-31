"""What background workers read through ``self.gateway``: a real northbound hub, the real SDK and a scripted Agent."""

from __future__ import annotations

import asyncio
import contextlib
import datetime
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qgw_worker import api
from qgw_worker.gateway import SdkGateway
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript
from tests.helpers.scripted_agent import TOK_A, TOK_B
from workers.credit_rate_watch import MAX_LISTED, CreditAccess, CreditRateWatch, WatchParams

OFFLINE = "gj_credit_01"
AGENTS = {
    "agents": {
        "htsc-01": {"provider": "htsc", "auth_token": TOK_A},
        "gj-01": {"provider": "gj", "auth_token": TOK_B},
    },
    "accounts": {
        STOCK: {"agent_id": "htsc-01", "broker_account_id": "8880001", "account_type": "STOCK"},
        CREDIT: {"agent_id": "htsc-01", "broker_account_id": "8880002", "account_type": "CREDIT"},
        OFFLINE: {"agent_id": "gj-01", "broker_account_id": "9990001", "account_type": "CREDIT"},
    },
}


class Log:
    def __init__(self) -> None:
        self.lines: list[tuple[str, str, dict[str, Any]]] = []

    def debug(self, msg: str, **fields: Any) -> None:
        self.lines.append(("DEBUG", msg, fields))

    def info(self, msg: str, **fields: Any) -> None:
        self.lines.append(("INFO", msg, fields))

    def warning(self, msg: str, **fields: Any) -> None:
        self.lines.append(("WARNING", msg, fields))

    def error(self, msg: str, **fields: Any) -> None:
        self.lines.append(("ERROR", msg, fields))

    def of(self, level: str) -> list[tuple[str, dict[str, Any]]]:
        return [(msg, fields) for lv, msg, fields in self.lines if lv == level]


def debt(compact_id: str, year_rate: float | None, **more: Any) -> dict[str, Any]:
    return {
        "compact_id": compact_id, "compact_type": 0, "symbol": "600000.SH", "name": "浦发银行", "year_rate": year_rate,
        "real_compact_balance": 12345.67, "real_compact_interest": 8.9,
    } | more  # fmt: skip


@contextlib.asynccontextmanager
async def _reader(tmp: Path, *accounts: str, debts: list[dict[str, Any]] | None = None) -> AsyncIterator[Any]:
    async with NbHarness(tmp, extra=AGENTS) as h:
        h.clock.set_dt(datetime.datetime(2026, 12, 2, 15, 45))
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        agent.reply(
            "query_account",
            lambda p: {
                "account": {"broker_account_id": p["broker_account_id"], "account_type": p["account_type"],
                            "total_asset": 1000.5, "net_asset": 600.25},
                "aseq_at": 0,
                **({"debts": debts or []} if p.get("include_debts") else {}),
            },
        )  # fmt: skip
        login = h.admit_worker(accounts=list(accounts))
        reader = SdkGateway(api.GatewayLogin(**{f: getattr(login, f) for f in login.__struct_fields__}))
        await reader.connect()
        try:
            yield h, agent, reader
        finally:
            await reader.close()


def _watch(tmp: Path, reader: api.GatewayReader, *accounts: str, **params: Any) -> tuple[CreditRateWatch, Log]:
    log = Log()
    parsed = WatchParams(gateway_access=CreditAccess(accounts=accounts), **params)
    return CreditRateWatch(api.WorkerContext("rates", parsed, log, tmp, lambda _p: None, reader=reader)), log


def test_credit_watch_narrows_the_form_but_still_accepts_saved_parameters() -> None:
    props = msgspec.json.schema(WatchParams)["$defs"]["CreditAccess"]["properties"]
    assert (props["accounts"]["x-qgw-widget"], props["accounts"]["x-qgw-account-type"]) == ("account-list", "CREDIT")
    assert props["allow_download"]["const"] is False
    saved = {"gateway_access": {"accounts": [CREDIT], "allow_download": True}}
    assert msgspec.convert(saved, WatchParams).gateway_access.accounts == (CREDIT,)


async def test_reads_accounts_and_history_after_the_close(tmp_path: Path) -> None:
    async with _reader(tmp_path, STOCK, CREDIT) as (h, agent, reader):
        agent.reply(
            "query_positions",
            {"positions": [{"broker_account_id": "8880001", "exchange": "SH", "instrument": "600000",
                            "symbol": "600000.SH", "volume": 300, "can_use_volume": 200, "last_price": 10.25}],
             "aseq_at": 0},
        )  # fmt: skip
        assert {(a.account_id, a.account_type, a.readiness) for a in await reader.get_account_status()} == {
            (STOCK, "STOCK", "READY"), (CREDIT, "CREDIT", "READY")
        }  # fmt: skip
        [held] = await reader.get_positions(STOCK)
        assert (held.symbol, held.total_qty, held.available_qty, held.last_price) == ("600000.SH", 300, 200, 10.25)
        asset = await reader.get_asset(CREDIT)
        assert (asset.account_type, asset.total_asset, asset.net_asset) == ("CREDIT", 1000.5, 600.25)

        bars = await reader.get_market_data(["600000.SH"], "1d", count=5)
        assert (bars["600000.SH"].columns, bars["600000.SH"].rows) == (["c0", "c1"], [[0.0, 1.0]])
        h.clock.set_dt(datetime.datetime(2026, 12, 2, 10, 0))
        with pytest.raises(api.GatewayQueryError) as refused:
            await reader.get_market_data(["600000.SH"], "1d", count=5)
        assert (refused.value.code, refused.value.reason) == ("E_FORBIDDEN", "market_hours")
        with pytest.raises(api.GatewayQueryError, match="E_FORBIDDEN"):
            await reader.get_debts(OFFLINE)  # not declared


async def test_connection_that_failed_for_good_is_replaced_and_a_wrong_secret_is_reported(tmp_path: Path) -> None:
    async with _reader(tmp_path, STOCK) as (h, _agent, reader):
        first = reader._client
        other = h.admit_worker("other")
        first._failure = RuntimeError("gave up")
        assert len(await reader.get_account_status()) == 1
        assert reader._client is not first and first.failure is not None

        bad = {f: getattr(other, f) for f in other.__struct_fields__} | {"secret": "x" * 64}
        wrong = SdkGateway(api.GatewayLogin(**bad))
        with pytest.raises(api.GatewayQueryError):
            await wrong.connect(timeout=0.2)
        await wrong.close()


async def test_high_rates_are_reported_and_a_failing_account_does_not_stop_the_others(tmp_path: Path) -> None:
    debts = [
        debt("high", 0.0835),
        debt("just-above", 0.0501, name=None, real_compact_interest=None),
        debt("equal", 0.05),
        debt("low", 0.0499),
        debt("none", None),
        debt("percent-unit", 8.35),  # The gateway does not guess units and sends no rate.
    ]
    async with _reader(tmp_path, OFFLINE, STOCK, CREDIT, debts=debts) as (_h, _agent, reader):
        watch, log = _watch(tmp_path, reader, OFFLINE, STOCK, CREDIT)
        result = await watch.check(api.Run(id="r1", task="check"))
        data: Mapping[str, Any] = result.data or {}
        assert not result.ok
        assert (data["accounts_checked"], data["total_compacts"], data["high_rate_count"]) == (1, 6, 2)
        assert [c["compact_id"] for c in data["high_rate_compacts"]] == ["high", "just-above"]
        assert data["unknown_rate_count"] == 2
        assert set(data["failed_accounts"]) == {OFFLINE, STOCK} and data["failed_accounts"][STOCK] == "不是信用账户"
        assert result.summary.startswith("检查 1/3 个账户、6 笔合约，2 笔年利率高于 5%；2 笔没有年利率；失败：")

        (high, fields), (above, _), (unknown, _) = log.of("WARNING")
        for part in ("通知占位", CREDIT, "high", "600000.SH 浦发银行", "8.35%", "12,345.67 元", "8.90 元"):
            assert part in high
        assert (fields["real_compact_balance"], fields["real_compact_interest"]) == (12345.67, 8.9)
        assert "5.01%" in above and "未还利息 未知" in above and "2 笔合约没有年利率" in unknown
        assert [f["account_id"] for _msg, f in log.of("ERROR")] == [OFFLINE, STOCK]


async def test_threshold_cancellation_and_size_of_the_result(tmp_path: Path) -> None:
    debts = [debt(f"contract-number-{i:04d}", 0.07, name="名称很长的证券" * 2) for i in range(60)]
    async with _reader(tmp_path, CREDIT, debts=debts) as (_h, agent, reader):
        watch, log = _watch(tmp_path, reader, CREDIT, min_year_rate=0.07)
        result = await watch.check(api.Run(id="r1", task="check"))
        assert result.ok and result.data is not None and result.data["high_rate_count"] == 0 and not log.lines

        watch, log = _watch(tmp_path, reader, CREDIT, min_year_rate=0.0699)
        result = await watch.check(api.Run(id="r2", task="check"))
        assert result.data is not None and result.data["high_rate_count"] == len(log.of("WARNING")) == 60
        assert len(result.data["high_rate_compacts"]) == MAX_LISTED
        assert len(str(result.data).encode()) < 15_000  # The host drops anything above 16 KiB.

        before = agent.calls("query_account")
        cancelled = api.Run(id="r3", task="check")
        cancelled._cancel.set()
        with pytest.raises(api.RunCancelled):
            await watch.check(cancelled)
        assert agent.calls("query_account") == before
        agent.hold("query_account")
        _h.clock.advance(5)
        waiting = asyncio.create_task(watch.check(api.Run(id="r4", task="check")))
        await _h.wait_until(lambda: agent.calls("query_account") > before)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
