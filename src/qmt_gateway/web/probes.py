"""Workbench 12 connectivity & diagnostic probes (§6.2)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta, timezone, tzinfo
import logging
import time
from typing import Any
import uuid
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from qmt_gateway.constants import E_INVALID_PARAM, E_TIMEOUT
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import SnapshotEntry, parse_instrument_detail
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.domain.models import CreditAsset, StockAsset
from qmt_gateway.domain.money import float_to_e4
from qmt_gateway.domain.symbols import classify_symbol, default_tick_e4, normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import AccountInfo, GatewayService
from qmt_gateway.web.views import (
    WORKBENCH_CALLER,
    ApiError,
    KBar,
    ProbeDef,
    ProbeReq,
    ProbeResp,
    ProbeStep,
)

FIRST_TICK_TIMEOUT_S: float = 4.5
FIRST_TICK_POLL_S: float = 0.05
VALID_KLINE_PERIODS: frozenset[str] = frozenset({"1d", "5m", "1m"})

log = logging.getLogger("qmt_gateway.web.probes")


def make_temp_quote_caller(scope: str) -> CallerContext:
    """Create a unique per-operation admin CallerContext for ref-counted quote subscriptions."""
    return CallerContext(
        caller_id=f"web:workbench:{scope}:{uuid.uuid4().hex[:8]}",
        caller_kind="admin",
        allowed_accounts=None,
        allowed_owners=None,
        can_trade=True,
        observe_all=True,
    )


async def unsubscribe_quote_quietly(
    svc: GatewayService,
    symbol: str,
    *,
    caller: CallerContext = WORKBENCH_CALLER,
) -> None:
    try:
        await svc.unsubscribe_quotes(caller, [symbol])
    except Exception:
        log.debug("best-effort workbench unsubscribe_quotes(%s) failed", symbol, exc_info=True)


def _shanghai_tz() -> tzinfo:
    try:
        return ZoneInfo("Asia/Shanghai")
    except ZoneInfoNotFoundError:
        return timezone(timedelta(hours=8), name="Asia/Shanghai")


_SHANGHAI_TZ: tzinfo = _shanghai_tz()

PROBE_CATALOG: tuple[ProbeDef, ...] = (
    ProbeDef(id="sys.ping", label="链路心跳", scope="agent", credit_only=False, needs_symbol=False, selftest=True),
    ProbeDef(id="sys.info", label="Agent 信息", scope="agent", credit_only=False, needs_symbol=False, selftest=True),
    ProbeDef(
        id="sys.dispatch_status", label="分发日志", scope="agent", credit_only=False, needs_symbol=False, selftest=True
    ),
    ProbeDef(
        id="query_account",
        label="资金（普通/两融）",
        scope="account",
        credit_only=False,
        needs_symbol=False,
        selftest=True,
    ),
    ProbeDef(id="query_positions", label="持仓", scope="account", credit_only=False, needs_symbol=False, selftest=True),
    ProbeDef(id="query_debts", label="两融负债", scope="account", credit_only=True, needs_symbol=False, selftest=True),
    ProbeDef(
        id="query_orders", label="柜台委托", scope="account", credit_only=False, needs_symbol=False, selftest=True
    ),
    ProbeDef(
        id="query_trades", label="柜台成交", scope="account", credit_only=False, needs_symbol=False, selftest=True
    ),
    ProbeDef(
        id="get_instrument_detail",
        label="合约详情",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=True,
    ),
    ProbeDef(id="get_market_data", label="K 线", scope="symbol", credit_only=False, needs_symbol=True, selftest=True),
    ProbeDef(
        id="quote_snapshot", label="订阅+L1 五档", scope="symbol", credit_only=False, needs_symbol=True, selftest=True
    ),
    ProbeDef(id="reconcile", label="对账", scope="account", credit_only=False, needs_symbol=False, selftest=True),
)

_PROBE_BY_ID: dict[str, ProbeDef] = {p.id: p for p in PROBE_CATALOG}


def _parse_bar_time_ms(raw_time: Any, raw_index: Any) -> int | None:
    if raw_time is not None and not isinstance(raw_time, bool):
        try:
            val = int(float(raw_time))
            if val > 0:
                return val
        except (TypeError, ValueError):
            pass
    if raw_index is None:
        return None
    s = str(raw_index).strip()
    if not s:
        return None
    digits = "".join(ch for ch in s if ch.isdigit())
    try:
        if len(digits) == 8:
            dt = datetime(int(digits[0:4]), int(digits[4:6]), int(digits[6:8]), 15, 0, 0, tzinfo=_SHANGHAI_TZ)
            return int(dt.timestamp() * 1000)
        if len(digits) >= 14:
            dt = datetime(
                int(digits[0:4]),
                int(digits[4:6]),
                int(digits[6:8]),
                int(digits[8:10]),
                int(digits[10:12]),
                int(digits[12:14]),
                tzinfo=_SHANGHAI_TZ,
            )
            return int(dt.timestamp() * 1000)
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_SHANGHAI_TZ)
        return int(dt.timestamp() * 1000)
    except ValueError:
        return None


def parse_kline_bars(table: dict[str, Any]) -> list[KBar]:
    """Convert Agent dataframe_to_table dict to strictly ascending, deduplicated KBar list (§6.2)."""
    cols = [str(c) for c in (table.get("columns") or [])]
    index = list(table.get("index") or [])
    rows = list(table.get("rows") or [])
    col_idx = {name: i for i, name in enumerate(cols)}

    t_col = col_idx.get("time")
    o_col = col_idx.get("open")
    h_col = col_idx.get("high")
    l_col = col_idx.get("low")
    c_col = col_idx.get("close")
    v_col = col_idx.get("volume")
    a_col = col_idx.get("amount")

    if o_col is None or h_col is None or l_col is None or c_col is None:
        return []

    by_t: dict[int, KBar] = {}
    for row_i, row in enumerate(rows):
        if not isinstance(row, list):
            continue
        raw_t = row[t_col] if (t_col is not None and t_col < len(row)) else None
        raw_idx = index[row_i] if row_i < len(index) else None
        t_ms = _parse_bar_time_ms(raw_t, raw_idx)
        if t_ms is None:
            continue
        o_e4 = float_to_e4(row[o_col]) if o_col < len(row) else None
        h_e4 = float_to_e4(row[h_col]) if h_col < len(row) else None
        l_e4 = float_to_e4(row[l_col]) if l_col < len(row) else None
        c_e4 = float_to_e4(row[c_col]) if c_col < len(row) else None
        if o_e4 is None or h_e4 is None or l_e4 is None or c_e4 is None:
            continue
        raw_v = row[v_col] if (v_col is not None and v_col < len(row)) else None
        try:
            vol = int(raw_v) if (raw_v is not None and not isinstance(raw_v, bool)) else 0
        except (TypeError, ValueError):
            vol = 0
        a_e4 = float_to_e4(row[a_col]) if (a_col is not None and a_col < len(row)) else None
        by_t[t_ms] = KBar(t_ms=t_ms, o_e4=o_e4, h_e4=h_e4, l_e4=l_e4, c_e4=c_e4, v=vol, a_e4=a_e4)

    return [by_t[t] for t in sorted(by_t)]


async def wait_fresh_quote(
    svc: GatewayService,
    symbol: str,
    *,
    timeout_s: float = FIRST_TICK_TIMEOUT_S,
    caller: CallerContext | None = None,
    auto_unsubscribe: bool = True,
) -> tuple[str | None, list[str], SnapshotEntry, int, int]:
    """Subscribe to symbol and poll get_snapshot every 50ms until fresh quote arrives (<=4500ms).

    When ``auto_unsubscribe`` is True (default), releases the temporary subscription upon
    completion or timeout so QuoteHub's linger timer can reclaim it.
    """
    sub_caller = caller or make_temp_quote_caller("quote")
    t_sub = time.perf_counter_ns()
    sub_res = await svc.subscribe_quotes(sub_caller, [symbol])
    sub_us = max(1, (time.perf_counter_ns() - t_sub) // 1_000)

    try:
        t_tick = time.perf_counter_ns()
        deadline = time.perf_counter() + timeout_s
        while True:
            snaps = await svc.get_snapshot(sub_caller, [symbol])
            entry = snaps.get(symbol)
            if entry is not None and entry.quote is not None and not entry.stale:
                tick_us = max(1, (time.perf_counter_ns() - t_tick) // 1_000)
                return sub_res.source_agent_id, list(sub_res.subscribed), entry, sub_us, tick_us
            rem = deadline - time.perf_counter()
            if rem <= 0:
                raise GatewayError(E_TIMEOUT, f"no fresh quote tick for {symbol} within {int(timeout_s * 1000)}ms")
            await asyncio.sleep(min(FIRST_TICK_POLL_S, rem))
    finally:
        if auto_unsubscribe:
            await unsubscribe_quote_quietly(svc, symbol, caller=sub_caller)


def _resolve_account(svc: GatewayService, agent_id: str, account_id: str | None) -> AccountInfo:
    if not account_id:
        raise GatewayError(E_INVALID_PARAM, "account_id is required for this probe")
    by_id = {a.account_id: a for a in svc.accounts_overview(WORKBENCH_CALLER)}
    acct = by_id.get(account_id)
    if acct is None or acct.agent_id != agent_id:
        raise GatewayError(E_INVALID_PARAM, f"account_id {account_id!r} does not belong to agent {agent_id!r}")
    return acct


async def run_probe(
    svc: GatewayService,
    req: ProbeReq,
    *,
    recent_tags_getter: Callable[[str, int], list[str]],
) -> ProbeResp:
    pdef = _PROBE_BY_ID.get(req.probe)
    if pdef is None:
        raise GatewayError(E_INVALID_PARAM, f"unknown probe: {req.probe!r}")
    if not req.agent_id:
        raise GatewayError(E_INVALID_PARAM, "agent_id is required")

    acct: AccountInfo | None = None
    if pdef.scope == "account":
        acct = _resolve_account(svc, req.agent_id, req.account_id)
    elif req.account_id is not None:
        acct = _resolve_account(svc, req.agent_id, req.account_id)

    canon_sym: str | None = None
    if pdef.needs_symbol:
        if not req.symbol:
            raise GatewayError(E_INVALID_PARAM, f"probe {req.probe!r} requires symbol")
        canon_sym, _, _ = normalize_symbol(req.symbol)
    elif req.symbol:
        canon_sym, _, _ = normalize_symbol(req.symbol)

    params = req.params or {}
    # Pre-validate probe-specific params as 422 before calling GatewayService
    if req.probe == "sys.dispatch_status":
        raw_keys = params.get("keys")
        if raw_keys is not None and (
            not isinstance(raw_keys, list) or not all(isinstance(k, str) for k in raw_keys)
        ):
            raise GatewayError(E_INVALID_PARAM, "params.keys must be a list of strings")
    elif req.probe == "get_market_data":
        period = str(params.get("period", "1d"))
        if period not in VALID_KLINE_PERIODS:
            raise GatewayError(E_INVALID_PARAM, f"invalid period {period!r}; expected one of 1d/5m/1m")
        raw_count = params.get("count", 120)
        if isinstance(raw_count, bool) or not isinstance(raw_count, int) or not (1 <= raw_count <= 500):
            raise GatewayError(E_INVALID_PARAM, "params.count must be integer in 1..500")

    started_us = svc.now_us()
    steps: list[ProbeStep] = []

    if req.probe == "query_debts" and acct is not None and acct.account_type is AccountType.STOCK:
        return ProbeResp(
            probe=req.probe,
            status="SKIP",
            agent_id=req.agent_id,
            account_id=acct.account_id,
            symbol=canon_sym,
            started_us=started_us,
            latency_us=0,
            steps=[],
            summary="普通账户无两融负债",
            result=None,
            error=None,
        )

    t_all = time.perf_counter_ns()
    try:
        result: Any
        summary: str

        if req.probe == "sys.ping":
            res = await svc.diag_rpc(WORKBENCH_CALLER, "sys.ping", agent_id=req.agent_id)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="sys.ping", latency_us=dur))
            inst = str(res.payload.get("instance_id", ""))[:8]
            aseq = res.payload.get("aseq_at", 0)
            result = res.payload
            summary = f"pong instance={inst} aseq={aseq}"

        elif req.probe == "sys.info":
            res = await svc.diag_rpc(WORKBENCH_CALLER, "sys.info", agent_id=req.agent_id)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="sys.info", latency_us=dur))
            result = res.payload
            summary = (
                f"v{res.payload.get('agent_version', '?')} "
                f"py{res.payload.get('py_version', '?')} "
                f"mode={res.payload.get('dispatch_mode', '?')}"
            )

        elif req.probe == "sys.dispatch_status":
            keys = params.get("keys")
            if keys is None:
                keys = recent_tags_getter(req.agent_id, 10)
            res = await svc.diag_rpc(
                WORKBENCH_CALLER, "sys.dispatch_status", agent_id=req.agent_id, params={"keys": list(keys)}
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="sys.dispatch_status", latency_us=dur))
            result = res.payload
            entries = res.payload.get("entries") or {}
            summary = f"entries={len(entries)} evicted={res.payload.get('evicted', 0)}"

        elif req.probe == "query_account":
            assert acct is not None
            asset = await svc.get_asset(WORKBENCH_CALLER, acct.account_id, max_age_ms=-1)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="query_account", latency_us=dur))
            result = asset
            summary = _summarize_asset(asset)

        elif req.probe == "query_positions":
            assert acct is not None
            positions = await svc.get_positions(WORKBENCH_CALLER, acct.account_id, max_age_ms=-1)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="query_positions", latency_us=dur))
            result = {"positions": positions}
            summary = f"{len(positions)} positions"

        elif req.probe == "query_debts":
            assert acct is not None
            debts = await svc.get_debts(WORKBENCH_CALLER, acct.account_id, max_age_ms=-1)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="query_debts", latency_us=dur))
            result = {"debts": debts}
            summary = f"{len(debts)} debts"

        elif req.probe == "query_orders":
            assert acct is not None
            res = await svc.diag_rpc(
                WORKBENCH_CALLER, "query_orders", agent_id=req.agent_id, account_id=acct.account_id, params={}
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="query_orders", latency_us=dur))
            raw_orders = res.payload.get("orders") or []
            enriched_orders: list[dict[str, Any]] = []
            for item in raw_orders:
                if isinstance(item, dict):
                    row = dict(item)
                    row["price_e4"] = float_to_e4(row.get("price"))
                    row["traded_price_e4"] = float_to_e4(row.get("traded_price"))
                    row["traded_amount_e4"] = float_to_e4(row.get("traded_amount"))
                    enriched_orders.append(row)
            count = int(res.payload.get("count", len(enriched_orders)))
            total_seen = int(res.payload.get("total_seen", len(enriched_orders)))
            result = {"count": count, "total_seen": total_seen, "orders": enriched_orders}
            summary = f"{count} orders (seen {total_seen})"

        elif req.probe == "query_trades":
            assert acct is not None
            res = await svc.diag_rpc(
                WORKBENCH_CALLER, "query_trades", agent_id=req.agent_id, account_id=acct.account_id, params={}
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="query_trades", latency_us=dur))
            raw_trades = res.payload.get("trades") or []
            enriched_trades: list[dict[str, Any]] = []
            for item in raw_trades:
                if isinstance(item, dict):
                    row = dict(item)
                    row["price_e4"] = float_to_e4(row.get("price"))
                    row["amount_e4"] = float_to_e4(row.get("amount"))
                    row["commission_e4"] = float_to_e4(row.get("commission"))
                    enriched_trades.append(row)
            count = int(res.payload.get("count", len(enriched_trades)))
            total_seen = int(res.payload.get("total_seen", len(enriched_trades)))
            result = {"count": count, "total_seen": total_seen, "trades": enriched_trades}
            summary = f"{count} trades (seen {total_seen})"

        elif req.probe == "get_instrument_detail":
            assert canon_sym is not None
            res = await svc.diag_rpc(
                WORKBENCH_CALLER, "get_instrument_detail", agent_id=req.agent_id, params={"symbol": canon_sym}
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="get_instrument_detail", latency_us=dur))
            detail = parse_instrument_detail(canon_sym, res.payload.get("detail") or {})
            result = detail
            summary = f"{detail.symbol} {detail.name or ''} class={detail.instrument_class or '?'}".strip()

        elif req.probe == "get_market_data":
            assert canon_sym is not None
            period = str(params.get("period", "1d"))
            count = int(params.get("count", 120))
            res = await svc.diag_rpc(
                WORKBENCH_CALLER,
                "get_market_data",
                agent_id=req.agent_id,
                params={
                    "symbols": [canon_sym],
                    "period": period,
                    "count": count,
                    "fields": ["time", "open", "high", "low", "close", "volume", "amount"],
                },
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="get_market_data", latency_us=dur))
            data_map = res.payload.get("data") or {}
            table = data_map.get(canon_sym) or {"columns": [], "index": [], "rows": []}
            bars = parse_kline_bars(table)
            tick_e4 = default_tick_e4(classify_symbol(canon_sym))
            result = {
                "symbol": canon_sym,
                "period": period,
                "tick_e4": tick_e4,
                "bars": bars,
                "table": table,
            }
            summary = f"{len(bars)} bars {period}"

        elif req.probe == "quote_snapshot":
            assert canon_sym is not None
            src_agent, subscribed, entry, sub_us, tick_us = await wait_fresh_quote(svc, canon_sym)
            steps.append(ProbeStep(name="subscribe", latency_us=sub_us))
            steps.append(ProbeStep(name="first_tick", latency_us=tick_us))
            result = {
                "subscribed": subscribed,
                "source_agent_id": src_agent,
                "first_tick_ms": round(tick_us / 1000.0, 2),
                "entry": {
                    "quote": entry.quote,
                    "age_ms": entry.age_ms,
                    "stale": entry.stale,
                },
            }
            last_str = (
                f"{entry.quote.last_e4 / 10000:.3f}"
                if (entry.quote and entry.quote.last_e4 is not None)
                else "--"
            )
            summary = f"{canon_sym} last={last_str} first_tick={tick_us / 1000.0:.1f}ms"

        elif req.probe == "reconcile":
            assert acct is not None
            rec = await svc.reconcile(WORKBENCH_CALLER, acct.account_id)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="reconcile", latency_us=dur))
            result = rec
            summary = f"{rec.result} orders={rec.total_orders_seen} changed={rec.changed_orders}"

        else:
            raise GatewayError(E_INVALID_PARAM, f"unhandled probe: {req.probe!r}")

        total_us = sum(s.latency_us for s in steps) if steps else max(1, (time.perf_counter_ns() - t_all) // 1_000)
        return ProbeResp(
            probe=req.probe,
            status="OK",
            agent_id=req.agent_id,
            account_id=acct.account_id if acct is not None else None,
            symbol=canon_sym,
            started_us=started_us,
            latency_us=total_us,
            steps=steps,
            summary=summary,
            result=result,
            error=None,
        )

    except GatewayError as exc:
        dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
        return ProbeResp(
            probe=req.probe,
            status="FAIL",
            agent_id=req.agent_id,
            account_id=acct.account_id if acct is not None else None,
            symbol=canon_sym,
            started_us=started_us,
            latency_us=dur,
            steps=steps,
            summary=f"{exc.code}: {exc.msg}",
            result=None,
            error=ApiError(code=exc.code, msg=exc.msg, data=exc.data),
        )


def _summarize_asset(asset: StockAsset | CreditAsset) -> str:
    if isinstance(asset, CreditAsset):
        mr = f"{asset.maintenance_ratio_bp / 100:.2f}%" if asset.maintenance_ratio_bp is not None else "--"
        net = f"{asset.net_asset_e4 / 10000:,.2f}" if asset.net_asset_e4 is not None else "--"
        return f"CREDIT 维保 {mr} 净资产 {net}"
    tot = f"{asset.total_asset_e4 / 10000:,.2f}" if asset.total_asset_e4 is not None else "--"
    cash = f"{asset.available_cash_e4 / 10000:,.2f}" if asset.available_cash_e4 is not None else "--"
    return f"STOCK 总资产 {tot} 可用 {cash}"
