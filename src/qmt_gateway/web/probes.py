"""Workbench 23 connectivity & diagnostic probes (17 selftest + 6 manual, §5.4, §6.2)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta, timezone, tzinfo
import logging
import math
import re
import time
from typing import Any
import uuid
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import msgspec

from qmt_gateway.constants import (
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QMT_EXCEPTION,
    E_QMT_PERMISSION,
    E_QUOTE_SOURCE_UNAVAILABLE,
    E_TIMEOUT,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.quotes import SnapshotEntry, decode_quote_row_v1, parse_instrument_detail
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.domain.models import CreditAsset, StockAsset
from qmt_gateway.domain.money import INT64_MAX, INT64_MIN, float_to_e4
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
VALID_LOG_LEVELS: frozenset[str] = frozenset({"DEBUG", "INFO", "WARNING", "ERROR"})
VALID_DL_PERIODS: frozenset[str] = frozenset({"tick", "1m", "5m", "1d"})
VALID_MARKETS: frozenset[str] = frozenset({"SH", "SZ"})
PROBE_SKIP_CODES: frozenset[str] = frozenset(
    {E_QMT_PERMISSION, E_QMT_DATA_NOT_READY, E_QMT_API_UNAVAILABLE}
)
_P2B_PROBE_IDS: frozenset[str] = frozenset(
    {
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
    }
)
_MAX_DATE_RANGE_DAYS: int = 3660
_DATE8_RE = re.compile(r"^\d{8}$")
_KLINE_TIME_RE = re.compile(r"^(?:[0-9]{8}|[0-9]{14})\Z")  # ASCII only: \d would admit full-width digits
_MAX_BAR_TIME_MS: float = 32503680000000.0  # 3000-01-01T00:00:00Z; rejects DBL_MAX-class sentinels as epoch ms
_INT64_MAX_F: float = float(INT64_MAX)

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

KLINE_FIELDS: tuple[str, ...] = ("time", "open", "high", "low", "close", "volume", "amount")
DEFAULT_KLINE_PERIOD: str = "1d"
DEFAULT_KLINE_COUNT: int = 120
MAX_KLINE_COUNT: int = 500
PROBE_KLINE_MAX_BARS: int = 5000


def kline_rpc_params(
    symbol: str,
    *,
    period: str = DEFAULT_KLINE_PERIOD,
    count: int = DEFAULT_KLINE_COUNT,
    start_time: str = "",
    end_time: str = "",
) -> dict[str, Any]:
    """Agent `get_market_data` RPC params shared by the K-line probe and the bench target (§5.7)."""
    return {
        "symbols": [symbol],
        "period": period,
        "start_time": start_time,
        "end_time": end_time,
        "count": count,
        "fields": list(KLINE_FIELDS),
    }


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
    ProbeDef(
        id="get_market_data",
        label="K 线",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=True,
        params_hint={"period": DEFAULT_KLINE_PERIOD, "count": DEFAULT_KLINE_COUNT, "start_time": "", "end_time": ""},
    ),
    ProbeDef(
        id="quote_snapshot", label="订阅+L1 五档", scope="symbol", credit_only=False, needs_symbol=True, selftest=True
    ),
    ProbeDef(id="reconcile", label="对账", scope="account", credit_only=False, needs_symbol=False, selftest=True),
    # Phase 2B probes (#13..#23; 5 selftest + 6 manual = 17 selftest / 23 total)
    ProbeDef(
        id="sys.logs",
        label="Agent 内存日志",
        scope="agent",
        credit_only=False,
        needs_symbol=False,
        selftest=True,
        params_hint={"limit": 100, "min_level": "INFO", "since_seq": 0},
    ),
    ProbeDef(
        id="get_full_tick",
        label="主动快照",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=True,
        params_hint=None,
    ),
    ProbeDef(
        id="etf_valuation",
        label="ETF IOPV / 双口径溢价",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=False,
        params_hint=None,
    ),
    ProbeDef(
        id="etf_info",
        label="ETF 申赎清单",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=False,
        params_hint={"include_stocks": False},
    ),
    ProbeDef(
        id="sector_list",
        label="板块列表",
        scope="agent",
        credit_only=False,
        needs_symbol=False,
        selftest=True,
        params_hint={"category": ""},
    ),
    ProbeDef(
        id="sector_stocks",
        label="板块成份",
        scope="agent",
        credit_only=False,
        needs_symbol=False,
        selftest=False,
        params_hint={"sector": "沪深300"},
    ),
    ProbeDef(
        id="divid_factors",
        label="除权因子",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=True,
        params_hint={"start_date": "", "end_date": ""},
    ),
    ProbeDef(
        id="trading_dates",
        label="交易日历",
        scope="agent",
        credit_only=False,
        needs_symbol=False,
        selftest=True,
        params_hint={"market": "SH", "start_date": "", "end_date": ""},
    ),
    ProbeDef(
        id="bond_info",
        label="债券 / 转债",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=False,
        params_hint=None,
    ),
    ProbeDef(
        id="can_cancel_order",
        label="可撤预检",
        scope="account",
        credit_only=False,
        needs_symbol=False,
        selftest=False,
        params_hint={"broker_order_id": ""},
    ),
    ProbeDef(
        id="download_history",
        label="补历史数据",
        scope="symbol",
        credit_only=False,
        needs_symbol=True,
        selftest=False,
        params_hint={"period": "1d", "start_date": "", "end_date": ""},
    ),
)

_PROBE_BY_ID: dict[str, ProbeDef] = {p.id: p for p in PROBE_CATALOG}


def _parse_bar_time_ms(raw_time: Any, raw_index: Any) -> int | None:
    if raw_time is not None and not isinstance(raw_time, bool):
        try:
            fv = float(raw_time)
        except (TypeError, ValueError, OverflowError):
            fv = math.nan
        # Guard before int(): NaN/Inf raise, DBL_MAX would become a 309-digit "timestamp".
        if math.isfinite(fv) and 0.0 < fv < _MAX_BAR_TIME_MS:
            val = int(fv)
            if val > 0:
                return val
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


def _bar_volume(raw_v: Any) -> int:
    """Bar volume as int64; None/bool/NaN/Inf/DBL_MAX-class/unparsable -> 0 (never a 309-digit int)."""
    if raw_v is None or isinstance(raw_v, bool):
        return 0
    if isinstance(raw_v, float) and not (math.isfinite(raw_v) and -_INT64_MAX_F <= raw_v <= _INT64_MAX_F):
        return 0
    try:
        iv = int(raw_v)
    except (TypeError, ValueError, OverflowError):
        return 0
    return iv if INT64_MIN <= iv <= INT64_MAX else 0


def _kline_bound(raw: Any, field_name: str, *, is_end: bool) -> str | None:
    """Validate '' | YYYYMMDD | YYYYMMDDHHMMSS (None -> ''); return the inclusive 14-digit bound or None if empty."""
    if raw is None:
        raw = ""
    if not isinstance(raw, str):
        raise GatewayError(E_INVALID_PARAM, f"params.{field_name} must be '' | YYYYMMDD | YYYYMMDDHHMMSS")
    if raw == "":
        return None
    if not _KLINE_TIME_RE.match(raw):
        raise GatewayError(E_INVALID_PARAM, f"params.{field_name} must be '' | YYYYMMDD | YYYYMMDDHHMMSS")
    try:
        if len(raw) == 8:
            datetime(int(raw[0:4]), int(raw[4:6]), int(raw[6:8]))
            return raw + ("235959" if is_end else "000000")
        datetime(int(raw[0:4]), int(raw[4:6]), int(raw[6:8]), int(raw[8:10]), int(raw[10:12]), int(raw[12:14]))
        return raw
    except ValueError as exc:
        raise GatewayError(E_INVALID_PARAM, f"params.{field_name} invalid calendar date/time: {raw!r}") from exc


def _fmt_bar_ts(t_ms: int, period: str) -> str:
    dt = datetime.fromtimestamp(t_ms / 1000.0, tz=_SHANGHAI_TZ)
    return dt.strftime("%Y%m%d" if period == "1d" else "%Y%m%d %H:%M")


def parse_kline_bars(table: dict[str, Any]) -> list[KBar]:
    """Convert Agent dataframe_to_table dict to strictly ascending, deduplicated KBar list (§6.2)."""
    return [bar for bar, _ in _parse_kline_bars_indexed(table)]


def _parse_kline_bars_indexed(table: dict[str, Any]) -> list[tuple[KBar, int]]:
    """parse_kline_bars plus each surviving bar's source row number (last duplicate wins)."""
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

    by_t: dict[int, tuple[KBar, int]] = {}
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
        vol = _bar_volume(raw_v)
        a_e4 = float_to_e4(row[a_col]) if (a_col is not None and a_col < len(row)) else None
        by_t[t_ms] = (KBar(t_ms=t_ms, o_e4=o_e4, h_e4=h_e4, l_e4=l_e4, c_e4=c_e4, v=vol, a_e4=a_e4), row_i)

    return [by_t[t] for t in sorted(by_t)]


async def wait_fresh_quote(
    svc: GatewayService,
    symbol: str,
    *,
    timeout_s: float = FIRST_TICK_TIMEOUT_S,
    caller: CallerContext | None = None,
    auto_unsubscribe: bool = True,
    prefill: bool = False,
    steps_out: list[ProbeStep] | None = None,
) -> tuple[str | None, list[str], SnapshotEntry, int, int]:
    """Subscribe to symbol and poll get_snapshot every 50ms until fresh quote arrives (<=4500ms).

    When ``prefill`` is True, attempts an initial get_snapshot(..., fallback=True) round first.
    When ``auto_unsubscribe`` is True (default), releases the temporary subscription upon
    completion or timeout so QuoteHub's linger timer can reclaim it.
    """
    sub_caller = caller or make_temp_quote_caller("quote")
    t_sub = time.perf_counter_ns()
    sub_res = await svc.subscribe_quotes(sub_caller, [symbol])
    sub_us = max(1, (time.perf_counter_ns() - t_sub) // 1_000)
    if steps_out is not None:
        steps_out.append(ProbeStep(name="subscribe", latency_us=sub_us))

    try:
        t_tick = time.perf_counter_ns()
        if prefill:
            try:
                snaps = await svc.get_snapshot(sub_caller, [symbol], fallback=True)
                entry = snaps.get(symbol)
                if entry is None or entry.quote is None or entry.stale:
                    await svc.fetch_ticks(sub_caller, [symbol])
                    snaps = await svc.get_snapshot(sub_caller, [symbol])
                    entry = snaps.get(symbol)
                if entry is not None and entry.quote is not None and not entry.stale:
                    tick_us = max(1, (time.perf_counter_ns() - t_tick) // 1_000)
                    if steps_out is not None:
                        steps_out.append(ProbeStep(name="prefill", latency_us=tick_us))
                    return sub_res.source_agent_id, list(sub_res.subscribed), entry, sub_us, tick_us
            except Exception:
                log.debug("wait_fresh_quote prefill failed for %s; falling back to poll", symbol, exc_info=True)

        deadline = time.perf_counter() + timeout_s
        while True:
            snaps = await svc.get_snapshot(sub_caller, [symbol])
            entry = snaps.get(symbol)
            if entry is not None and entry.quote is not None and not entry.stale:
                tick_us = max(1, (time.perf_counter_ns() - t_tick) // 1_000)
                if steps_out is not None:
                    steps_out.append(ProbeStep(name="first_tick", latency_us=tick_us))
                return sub_res.source_agent_id, list(sub_res.subscribed), entry, sub_us, tick_us
            rem = deadline - time.perf_counter()
            if rem <= 0:
                raise GatewayError(E_TIMEOUT, f"no fresh quote tick for {symbol} within {int(timeout_s * 1000)}ms")
            await asyncio.sleep(min(FIRST_TICK_POLL_S, rem))
    finally:
        if auto_unsubscribe:
            await unsubscribe_quote_quietly(svc, symbol, caller=sub_caller)


def _parse_date8(raw: Any, field_name: str) -> date:
    if not isinstance(raw, str) or not _DATE8_RE.match(raw):
        raise GatewayError(E_INVALID_PARAM, f"params.{field_name} must be YYYYMMDD")
    try:
        return date(int(raw[0:4]), int(raw[4:6]), int(raw[6:8]))
    except ValueError as exc:
        raise GatewayError(E_INVALID_PARAM, f"params.{field_name} invalid calendar date: {raw!r}") from exc


def _has_ctrl_char(s: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in s)


_NAME_LOOKUP_CONCURRENCY: int = 16
_NAME_LOOKUP_CAP: int = 500
_ETF_CODE_KEYS: tuple[str, ...] = ("symbol", "code", "stock_code", "componentCode", "stockCode")
_ETF_NAME_KEYS: tuple[str, ...] = ("componentName", "name", "stockName")


def _canon_or_none(raw_sym: Any) -> str | None:
    if not isinstance(raw_sym, str) or not raw_sym.strip():
        return None
    try:
        canon, _, _ = normalize_symbol(raw_sym)
        return canon
    except GatewayError:
        return None


def _row_symbol(row: dict[str, Any]) -> str | None:
    sym = row.get("symbol")
    if isinstance(sym, str) and sym.strip():
        return sym.strip()
    inst = row.get("instrument")
    exch = row.get("exchange")
    if isinstance(inst, str) and inst.strip() and isinstance(exch, str) and exch.strip():
        return f"{inst.strip()}.{exch.strip()}"
    return None


def _etf_missing_constituent_symbols(constituents_raw: dict[str, Any]) -> list[str]:
    existing = constituents_raw.get("names")
    known_names = existing if isinstance(existing, dict) else {}
    stocks = constituents_raw.get("stocks")
    out: list[str] = []
    seen: set[str] = set()

    def _add(raw_code: Any) -> None:
        canon = _canon_or_none(raw_code)
        if canon is None or canon in seen:
            return
        if isinstance(known_names.get(canon), str) and known_names[canon].strip():
            return
        seen.add(canon)
        out.append(canon)

    if isinstance(stocks, dict):
        for k, v in stocks.items():
            if isinstance(v, dict) and any(isinstance(v.get(nk), str) and v[nk].strip() for nk in _ETF_NAME_KEYS):
                continue
            _add(k)
    elif isinstance(stocks, list):
        for item in stocks:
            if isinstance(item, str):
                _add(item)
            elif isinstance(item, dict):
                if any(isinstance(item.get(nk), str) and item[nk].strip() for nk in _ETF_NAME_KEYS):
                    continue
                for ck in _ETF_CODE_KEYS:
                    if isinstance(item.get(ck), str) and item[ck].strip():
                        _add(item[ck])
                        break
    return out


async def _lookup_one_name(
    svc: GatewayService,
    agent_id: str,
    canon_sym: str,
    sem: asyncio.Semaphore,
) -> tuple[str, str | None]:
    async with sem:
        try:
            detail = await svc.get_instrument_detail(WORKBENCH_CALLER, canon_sym)
            if detail.name:
                return canon_sym, detail.name
        except GatewayError as exc:
            if exc.code != E_QUOTE_SOURCE_UNAVAILABLE:
                return canon_sym, None
        except Exception:
            return canon_sym, None

        try:
            res = await svc.diag_rpc(
                WORKBENCH_CALLER,
                "get_instrument_detail",
                agent_id=agent_id,
                params={"symbol": canon_sym},
            )
            detail = parse_instrument_detail(canon_sym, res.payload.get("detail") or {})
            return canon_sym, detail.name or None
        except Exception:
            return canon_sym, None


async def _resolve_symbol_names(
    svc: GatewayService,
    agent_id: str,
    symbols: Iterable[str],
) -> dict[str, str]:
    """Best-effort batch name lookup for canonical/raw symbols missing names; never raises."""
    todo: list[str] = []
    seen: set[str] = set()
    for raw in symbols:
        canon = _canon_or_none(raw)
        if canon is not None and canon not in seen:
            seen.add(canon)
            todo.append(canon)
            if len(todo) >= _NAME_LOOKUP_CAP:
                break
    if not todo:
        return {}
    sem = asyncio.Semaphore(_NAME_LOOKUP_CONCURRENCY)
    pairs = await asyncio.gather(*(_lookup_one_name(svc, agent_id, s, sem) for s in todo))
    return {sym: nm for sym, nm in pairs if nm}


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
    # Pre-validate probe-specific params as 422 before calling GatewayService (§5.4.3)
    today_sh = datetime.now(tz=_SHANGHAI_TZ).date()
    default_start_str = (today_sh - timedelta(days=30)).strftime("%Y%m%d")
    default_end_str = today_sh.strftime("%Y%m%d")

    validated_p: dict[str, Any] = {}
    if req.probe == "sys.dispatch_status":
        raw_keys = params.get("keys")
        if raw_keys is not None and (
            not isinstance(raw_keys, list) or not all(isinstance(k, str) for k in raw_keys)
        ):
            raise GatewayError(E_INVALID_PARAM, "params.keys must be a list of strings")
    elif req.probe == "get_market_data":
        period = str(params.get("period", DEFAULT_KLINE_PERIOD))
        if period not in VALID_KLINE_PERIODS:
            raise GatewayError(E_INVALID_PARAM, f"invalid period {period!r}; expected one of 1d/5m/1m")
        # NB: never `params.get(...) or ""` — that would silently accept 0; `_kline_bound` maps only None -> "".
        raw_st = params.get("start_time", "")
        raw_et = params.get("end_time", "")
        lo = _kline_bound(raw_st, "start_time", is_end=False)
        hi = _kline_bound(raw_et, "end_time", is_end=True)
        has_range = lo is not None or hi is not None
        if lo is not None and hi is not None:
            if hi < lo:
                raise GatewayError(E_INVALID_PARAM, "params.end_time must be >= start_time")
            k_d0 = date(int(lo[0:4]), int(lo[4:6]), int(lo[6:8]))
            k_d1 = date(int(hi[0:4]), int(hi[4:6]), int(hi[6:8]))
            if (k_d1 - k_d0).days > _MAX_DATE_RANGE_DAYS:
                raise GatewayError(E_INVALID_PARAM, f"date range exceeds {_MAX_DATE_RANGE_DAYS} days")
        raw_count = params.get("count")
        if raw_count is None:  # absent or JSON null
            raw_count = -1 if has_range else DEFAULT_KLINE_COUNT
        if isinstance(raw_count, bool) or not isinstance(raw_count, int):
            raise GatewayError(E_INVALID_PARAM, "params.count must be integer")
        if has_range:
            if not (raw_count == -1 or 1 <= raw_count <= MAX_KLINE_COUNT):
                raise GatewayError(
                    E_INVALID_PARAM, "params.count must be -1 or integer in 1..500 when start_time/end_time is set"
                )
        elif not (1 <= raw_count <= MAX_KLINE_COUNT):
            raise GatewayError(E_INVALID_PARAM, "params.count must be integer in 1..500")
        # Normalize bounds per period: QMT parses minute-bar bounds as 14 digits (a bare YYYYMMDD end would mean
        # 00:00:00 and drop the whole session), while day-bar keys are YYYYMMDD (a 14-digit start would drop the day).
        validated_p = {
            "period": period,
            "count": raw_count,
            "start_time": "" if lo is None else (lo[:8] if period == "1d" else lo),
            "end_time": "" if hi is None else (hi[:8] if period == "1d" else hi),
        }
    elif req.probe == "sys.logs":
        raw_limit = params.get("limit", 100)
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or not (1 <= raw_limit <= 500):
            raise GatewayError(E_INVALID_PARAM, "params.limit must be int in 1..500")
        raw_lvl = params.get("min_level", "INFO")
        if not isinstance(raw_lvl, str) or raw_lvl not in VALID_LOG_LEVELS:
            raise GatewayError(E_INVALID_PARAM, "params.min_level must be DEBUG/INFO/WARNING/ERROR")
        raw_since = params.get("since_seq", 0)
        if isinstance(raw_since, bool) or not isinstance(raw_since, int) or raw_since < 0:
            raise GatewayError(E_INVALID_PARAM, "params.since_seq must be int >= 0")
        validated_p = {"limit": raw_limit, "min_level": raw_lvl, "since_seq": raw_since}
    elif req.probe == "sector_list":
        raw_cat = params.get("category", "")
        if not isinstance(raw_cat, str) or len(raw_cat) > 64:
            raise GatewayError(E_INVALID_PARAM, "params.category must be str <= 64 chars")
        validated_p = {"category": raw_cat}
    elif req.probe == "sector_stocks":
        raw_sec = params.get("sector")
        if not isinstance(raw_sec, str) or not (1 <= len(raw_sec) <= 128) or _has_ctrl_char(raw_sec):
            raise GatewayError(E_INVALID_PARAM, "params.sector is required (1..128 chars, no control chars)")
        validated_p = {"sector": raw_sec}
    elif req.probe == "divid_factors":
        raw_s = params.get("start_date", "")
        raw_e = params.get("end_date", "")
        if not isinstance(raw_s, str) or not isinstance(raw_e, str):
            raise GatewayError(E_INVALID_PARAM, "params.start_date/end_date must be str")
        d0 = _parse_date8(raw_s, "start_date") if raw_s else None
        d1 = _parse_date8(raw_e, "end_date") if raw_e else None
        if d0 is not None and d1 is not None:
            if d1 < d0:
                raise GatewayError(E_INVALID_PARAM, "params.end_date must be >= start_date")
            if (d1 - d0).days > _MAX_DATE_RANGE_DAYS:
                raise GatewayError(E_INVALID_PARAM, f"date range exceeds {_MAX_DATE_RANGE_DAYS} days")
        validated_p = {"start_date": raw_s or None, "end_date": raw_e or None}
    elif req.probe == "trading_dates":
        raw_mkt = params.get("market", "SH")
        if not isinstance(raw_mkt, str) or raw_mkt not in VALID_MARKETS:
            raise GatewayError(E_INVALID_PARAM, "params.market must be SH or SZ")
        raw_s = params.get("start_date") or default_start_str
        raw_e = params.get("end_date") or default_end_str
        d0 = _parse_date8(raw_s, "start_date")
        d1 = _parse_date8(raw_e, "end_date")
        if d1 < d0:
            raise GatewayError(E_INVALID_PARAM, "params.end_date must be >= start_date")
        if (d1 - d0).days > _MAX_DATE_RANGE_DAYS:
            raise GatewayError(E_INVALID_PARAM, f"date range exceeds {_MAX_DATE_RANGE_DAYS} days")
        validated_p = {"market": raw_mkt, "start_date": raw_s, "end_date": raw_e}
    elif req.probe == "etf_info":
        raw_inc = params.get("include_stocks", False)
        if not isinstance(raw_inc, bool):
            raise GatewayError(E_INVALID_PARAM, "params.include_stocks must be bool")
        validated_p = {"include_stocks": raw_inc}
    elif req.probe == "can_cancel_order":
        raw_oid = params.get("broker_order_id")
        if not isinstance(raw_oid, str) or not raw_oid.strip() or len(raw_oid) > 64:
            raise GatewayError(E_INVALID_PARAM, "params.broker_order_id is required (1..64 chars)")
        validated_p = {"broker_order_id": raw_oid.strip()}
    elif req.probe == "download_history":
        raw_per = params.get("period", "1d")
        if not isinstance(raw_per, str) or raw_per not in VALID_DL_PERIODS:
            raise GatewayError(E_INVALID_PARAM, "params.period must be tick/1m/5m/1d")
        raw_s = params.get("start_date") or default_start_str
        raw_e = params.get("end_date", "")
        if not isinstance(raw_e, str):
            raise GatewayError(E_INVALID_PARAM, "params.end_date must be str")
        d0 = _parse_date8(raw_s, "start_date")
        if raw_e:
            d1 = _parse_date8(raw_e, "end_date")
            if d1 < d0:
                raise GatewayError(E_INVALID_PARAM, "params.end_date must be >= start_date")
            if (d1 - d0).days > _MAX_DATE_RANGE_DAYS:
                raise GatewayError(E_INVALID_PARAM, f"date range exceeds {_MAX_DATE_RANGE_DAYS} days")
        validated_p = {"period": raw_per, "start_date": raw_s, "end_date": raw_e}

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
            missing_pos_syms = [p.symbol for p in positions if not p.name and p.symbol]
            if missing_pos_syms:
                pos_names = await _resolve_symbol_names(svc, req.agent_id, missing_pos_syms)
                if pos_names:
                    positions = [
                        msgspec.structs.replace(p, name=pos_names[p.symbol])
                        if (not p.name and p.symbol in pos_names)
                        else p
                        for p in positions
                    ]
            result = {"positions": positions}
            summary = f"{len(positions)} positions"

        elif req.probe == "query_debts":
            assert acct is not None
            debts = await svc.get_debts(WORKBENCH_CALLER, acct.account_id, max_age_ms=-1)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="query_debts", latency_us=dur))
            missing_debt_syms = [d.symbol for d in debts if not d.name and d.symbol]
            if missing_debt_syms:
                debt_names = await _resolve_symbol_names(svc, req.agent_id, missing_debt_syms)
                if debt_names:
                    debts = [
                        msgspec.structs.replace(d, name=debt_names[canon])
                        if (not d.name and d.symbol and (canon := _canon_or_none(d.symbol)) and canon in debt_names)
                        else d
                        for d in debts
                    ]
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
            missing_order_syms: list[str] = []
            for item in raw_orders:
                if isinstance(item, dict):
                    row = dict(item)
                    row["price_e4"] = float_to_e4(row.get("price"))
                    row["traded_price_e4"] = float_to_e4(row.get("traded_price"))
                    row["traded_amount_e4"] = float_to_e4(row.get("traded_amount"))
                    if not row.get("name"):
                        rsym = _row_symbol(row)
                        if rsym:
                            missing_order_syms.append(rsym)
                    enriched_orders.append(row)
            if missing_order_syms:
                order_names = await _resolve_symbol_names(svc, req.agent_id, missing_order_syms)
                if order_names:
                    for row in enriched_orders:
                        if not row.get("name"):
                            canon = _canon_or_none(_row_symbol(row))
                            if canon and canon in order_names:
                                row["name"] = order_names[canon]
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
            missing_trade_syms: list[str] = []
            for item in raw_trades:
                if isinstance(item, dict):
                    row = dict(item)
                    row["price_e4"] = float_to_e4(row.get("price"))
                    row["amount_e4"] = float_to_e4(row.get("amount"))
                    row["commission_e4"] = float_to_e4(row.get("commission"))
                    if not row.get("name"):
                        rsym = _row_symbol(row)
                        if rsym:
                            missing_trade_syms.append(rsym)
                    enriched_trades.append(row)
            if missing_trade_syms:
                trade_names = await _resolve_symbol_names(svc, req.agent_id, missing_trade_syms)
                if trade_names:
                    for row in enriched_trades:
                        if not row.get("name"):
                            canon = _canon_or_none(_row_symbol(row))
                            if canon and canon in trade_names:
                                row["name"] = trade_names[canon]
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
            period = str(validated_p["period"])
            count = int(validated_p["count"])
            st = str(validated_p["start_time"])
            et = str(validated_p["end_time"])
            res = await svc.diag_rpc(
                WORKBENCH_CALLER,
                "get_market_data",
                agent_id=req.agent_id,
                params=kline_rpc_params(canon_sym, period=period, count=count, start_time=st, end_time=et),
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="get_market_data", latency_us=dur))
            data_map = res.payload.get("data") or {}
            table = data_map.get(canon_sym) or {"columns": [], "index": [], "rows": []}
            indexed = _parse_kline_bars_indexed(table)
            bars_all = [bar for bar, _ in indexed]
            n_total = len(indexed)
            raw_index = list(table.get("index") or [])
            raw_rows = list(table.get("rows") or [])
            truncated = n_total > PROBE_KLINE_MAX_BARS or len(raw_rows) > PROBE_KLINE_MAX_BARS
            table_out: dict[str, Any] = table
            bars = bars_all
            if truncated:
                # bars and table rows come from the same kept source rows, so both views stay row-aligned.
                kept = indexed[-PROBE_KLINE_MAX_BARS:]
                bars = [bar for bar, _ in kept]
                table_out = {
                    "columns": list(table.get("columns") or []),
                    "index": [raw_index[i] if i < len(raw_index) else None for _, i in kept] if raw_index else [],
                    "rows": [raw_rows[i] for _, i in kept],
                }
            result = {
                "symbol": canon_sym,
                "period": period,
                "tick_e4": default_tick_e4(classify_symbol(canon_sym)),
                "start_time": st,
                "end_time": et,
                "count": count,
                "n_bars": n_total,
                "truncated": truncated,
                "first_t_ms": bars_all[0].t_ms if bars_all else None,
                "last_t_ms": bars_all[-1].t_ms if bars_all else None,
                "bars": bars,
                "table": table_out,
            }
            if st or et:
                span = (
                    f"{_fmt_bar_ts(bars_all[0].t_ms, period)}..{_fmt_bar_ts(bars_all[-1].t_ms, period)}"
                    if bars_all
                    else f"{st or '-'}..{et or '-'}"
                )
                summary = f"{n_total} bars {period} [{span}]"
            else:
                summary = f"{n_total} bars {period}"
            if n_total > PROBE_KLINE_MAX_BARS:
                summary += f" (显示最近 {PROBE_KLINE_MAX_BARS})"
            elif truncated:
                summary += f" (原始 {len(raw_rows)} 行，表格仅保留有效 K 线)"

        elif req.probe == "quote_snapshot":
            assert canon_sym is not None
            prefill = "get_full_tick" in svc.agent_caps(WORKBENCH_CALLER)
            src_agent, subscribed, entry, sub_us, tick_us = await wait_fresh_quote(
                svc, canon_sym, prefill=prefill, steps_out=steps
            )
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

        elif req.probe == "sys.logs":
            res = await svc.diag_rpc(WORKBENCH_CALLER, "sys.logs", agent_id=req.agent_id, params=validated_p)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="sys.logs", latency_us=dur))
            result = res.payload
            recs = res.payload.get("records") or []
            summary = (
                f"{len(recs)} records next_seq={res.payload.get('next_seq', 0)} "
                f"mode={res.payload.get('log_mode', '?')}"
            )

        elif req.probe == "get_full_tick":
            assert canon_sym is not None
            res = await svc.diag_rpc(
                WORKBENCH_CALLER, "get_full_tick", agent_id=req.agent_id, params={"symbols": [canon_sym]}
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="get_full_tick", latency_us=dur))
            missing = res.payload.get("missing") or []
            rows = res.payload.get("rows") or []
            raw_row = rows[0] if rows else None
            quote = (
                decode_quote_row_v1(raw_row, svc.now_us())
                if (raw_row is not None and canon_sym not in missing)
                else None
            )
            if quote is None:
                raise GatewayError(E_QMT_DATA_NOT_READY, f"full tick not ready for {canon_sym}")
            result = {"row": raw_row, "quote": quote}
            last_str = f"{quote.last_e4 / 10000:.3f}" if quote.last_e4 is not None else "--"
            summary = f"{canon_sym} last={last_str} tick={dur / 1000.0:.1f}ms"

        elif req.probe == "etf_valuation":
            assert canon_sym is not None
            val = await svc.get_etf_iopv(WORKBENCH_CALLER, canon_sym)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="etf_valuation", latency_us=dur))
            result = val
            iopv_s = f"{val.iopv_e4 / 10000:.4f}" if val.iopv_e4 is not None else "--"
            ip_s = f"{val.iopv_premium_ratio_bp / 100:+.2f}%" if val.iopv_premium_ratio_bp is not None else "--"
            np_s = f"{val.nav_premium_ratio_bp / 100:+.2f}%" if val.nav_premium_ratio_bp is not None else "--"
            summary = f"{canon_sym} IOPV={iopv_s} 折溢(IOPV/NAV)={ip_s}/{np_s}"

        elif req.probe == "etf_info":
            assert canon_sym is not None
            inc_stocks = bool(validated_p["include_stocks"])
            info = await svc.get_etf_info(WORKBENCH_CALLER, canon_sym, include_stocks=inc_stocks)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="etf_info", latency_us=dur))
            if inc_stocks and isinstance(info.constituents_raw, dict):
                missing_etf_syms = _etf_missing_constituent_symbols(info.constituents_raw)
                if missing_etf_syms:
                    etf_names = await _resolve_symbol_names(svc, req.agent_id, missing_etf_syms)
                    if etf_names:
                        merged_etf_names: dict[str, str] = {}
                        prev_names = info.constituents_raw.get("names")
                        if isinstance(prev_names, dict):
                            merged_etf_names.update(
                                {str(k): str(v) for k, v in prev_names.items() if isinstance(v, str) and v}
                            )
                        merged_etf_names.update(etf_names)
                        info = msgspec.structs.replace(
                            info,
                            constituents_raw={**info.constituents_raw, "names": merged_etf_names},
                        )
            result = info
            nav_s = f"{info.nav_e4 / 10000:.4f}" if info.nav_e4 is not None else "--"
            summary = f"{canon_sym} nav={nav_s} stocks={info.stocks_count}"

        elif req.probe == "sector_list":
            res = await svc.diag_rpc(WORKBENCH_CALLER, "get_sector_list", agent_id=req.agent_id, params=validated_p)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="sector_list", latency_us=dur))
            result = res.payload
            secs = res.payload.get("sectors") or []
            summary = f"{len(secs)} sectors"

        elif req.probe == "sector_stocks":
            res = await svc.diag_rpc(WORKBENCH_CALLER, "get_sector_stocks", agent_id=req.agent_id, params=validated_p)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="sector_stocks", latency_us=dur))
            sec_payload = dict(res.payload)
            syms = [str(s) for s in (sec_payload.get("symbols") or [])]
            raw_sec_names = sec_payload.get("names")
            sec_names: dict[str, str] = (
                {str(k): str(v) for k, v in raw_sec_names.items() if isinstance(v, str) and v}
                if isinstance(raw_sec_names, dict)
                else {}
            )
            missing_sec_syms = [s for s in syms if s not in sec_names]
            if missing_sec_syms:
                sec_names.update(await _resolve_symbol_names(svc, req.agent_id, missing_sec_syms))
            if sec_names:
                sec_payload["names"] = sec_names
            result = sec_payload
            summary = f"{validated_p['sector']} {len(syms)} symbols"

        elif req.probe == "divid_factors":
            assert canon_sym is not None
            factors = await svc.get_divid_factors(
                WORKBENCH_CALLER,
                canon_sym,
                start_date=validated_p["start_date"],
                end_date=validated_p["end_date"],
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="divid_factors", latency_us=dur))
            result = {"symbol": canon_sym, "factors": factors}
            summary = f"{canon_sym} {len(factors)} factors"

        elif req.probe == "trading_dates":
            dates = await svc.get_trading_dates(
                WORKBENCH_CALLER,
                validated_p["market"],
                validated_p["start_date"],
                validated_p["end_date"],
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="trading_dates", latency_us=dur))
            result = {"market": validated_p["market"], "dates": dates}
            summary = f"{validated_p['market']} {len(dates)} trading dates"

        elif req.probe == "bond_info":
            assert canon_sym is not None
            bd = await svc.get_bond_info(WORKBENCH_CALLER, canon_sym)
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="bond_info", latency_us=dur))
            result = bd
            prem_s = f"{bd.conv_premium_ratio_bp / 100:+.2f}%" if bd.conv_premium_ratio_bp is not None else "--"
            summary = f"{canon_sym} cb={bd.cb_state} 转股溢价={prem_s}"

        elif req.probe == "can_cancel_order":
            assert acct is not None
            res = await svc.diag_rpc(
                WORKBENCH_CALLER,
                "can_cancel_order",
                agent_id=req.agent_id,
                account_id=acct.account_id,
                params=validated_p,
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="can_cancel_order", latency_us=dur))
            result = res.payload
            summary = f"order={validated_p['broker_order_id']} cancellable={res.payload.get('cancellable')}"

        elif req.probe == "download_history":
            assert canon_sym is not None
            job = await svc.download_history_data(
                WORKBENCH_CALLER,
                [canon_sym],
                validated_p["period"],
                validated_p["start_date"],
                validated_p["end_date"],
                agent_id=req.agent_id,
                wait_s=10.0,
            )
            dur = max(1, (time.perf_counter_ns() - t_all) // 1_000)
            steps.append(ProbeStep(name="download_history", latency_us=dur))
            failed_syms = [str(entry[0]) for entry in job.failed if entry and entry[0]]
            failed_names = await _resolve_symbol_names(svc, req.agent_id, failed_syms) if failed_syms else {}
            if job.state == "FAILED":
                err_data: dict[str, Any] = {"failed": job.failed}
                if failed_names:
                    err_data["names"] = failed_names
                raise GatewayError(E_QMT_EXCEPTION, f"download job {job.job_id} failed", data=err_data)
            result = {**msgspec.to_builtins(job), "names": failed_names} if failed_names else job
            summary = f"{job.state} {job.done}/{job.total}"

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
        is_skip = exc.code in PROBE_SKIP_CODES or (
            exc.code == E_METHOD_NOT_FOUND and req.probe in _P2B_PROBE_IDS
        )
        status_val: Any = "SKIP" if is_skip else "FAIL"
        return ProbeResp(
            probe=req.probe,
            status=status_val,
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
