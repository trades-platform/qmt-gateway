"""Reference data hub: ETF valuations/PCF, sectors, dividend factors, trading dates, bond/CB valuation (§5.3.4)."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Awaitable, Callable
import math
from typing import Any

import msgspec

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import E_INVALID_PARAM, E_QMT_DATA_NOT_READY
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.quotes import QuoteHub, decode_quote_row_v1
from qmt_gateway.domain.models import BondDetail, DividendFactor, EtfInfo, EtfValuation
from qmt_gateway.domain.money import INT64_MAX, INT64_MIN, conv_value_e4, float_to_e4, float_to_e8, ratio_bp
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import (
    BondInfoRespDTO,
    EtfInfoRespDTO,
    EtfIopvRespDTO,
    SectorListRespDTO,
    SectorStocksRespDTO,
    TableRespDTO,
    TradingDatesRespDTO,
)

RpcCaller = Callable[[str, str, dict[str, Any]], Awaitable[dict[str, Any]]]
SourceSelector = Callable[[], str]

_NAV_CACHE_MAX = 4096
_TRADING_DATES_LRU_MAX = 64
_TRADING_DATES_TTL_S = 3600.0
_ETF_IOPV_CHUNK = 200
_CB_DEFAULT_FACE_VALUE_E4: int = 1_000_000  # SH/SZ convertible & exchangeable bonds: statutory face value 100 CNY
_INT64_MAX_F: float = float(INT64_MAX)


def _opt_int(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, float) and not (math.isfinite(v) and -_INT64_MAX_F <= v <= _INT64_MAX_F):
        return None
    try:
        iv = int(v)
    except (TypeError, ValueError, OverflowError):
        return None
    return iv if INT64_MIN <= iv <= INT64_MAX else None


def _opt_pos_int(v: Any) -> int | None:
    iv = _opt_int(v)
    return iv if iv is not None and iv > 0 else None


def _opt_str(v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s if s else None


def _opt_bool(v: Any) -> bool | None:
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    iv = _opt_int(v)
    return (iv != 0) if iv is not None else None


def _max_cash_ratio_bp(val: Any) -> int | None:
    if val is None or isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    fv = float(val)
    if not math.isfinite(fv) or fv < 0:
        return None
    if fv <= 1.0:
        return int(round(fv * 10_000.0))
    if fv <= 100.0:
        return int(round(fv * 100.0))
    return None


class RefDataHub:
    """Async reference-data & valuation coordinator (zero threading imports, T-STA-03)."""

    def __init__(
        self,
        *,
        rpc_caller: RpcCaller,
        source_selector: SourceSelector,
        quotes: QuoteHub,
        clock: Clock | None = None,
        alerts: AlertSink | None = None,
    ) -> None:
        self._rpc = rpc_caller
        self._source_selector = source_selector
        self._quotes = quotes
        self._clock = clock or SystemClock()
        self._alerts = alerts

        self._cache_day: str = self._clock.trading_day()
        self._nav_cache: dict[tuple[str, str], tuple[int | None, str | None]] = {}
        self._etf_info_cache: dict[tuple[str, str], EtfInfo] = {}
        self._bond_static_cache: dict[tuple[str, str], BondInfoRespDTO] = {}
        self._trading_dates_cache: OrderedDict[tuple[str, str, str], tuple[float, list[str]]] = OrderedDict()

    def _ensure_day_caches(self) -> str:
        day = self._clock.trading_day()
        if day != self._cache_day:
            self._nav_cache.clear()
            self._etf_info_cache.clear()
            self._bond_static_cache.clear()
            self._cache_day = day
        return day

    def _build_etf_valuation(
        self,
        sym: str,
        *,
        iopv_raw: float | None,
        tick_row: list[Any] | None,
        nav_e4: int | None,
        nav_day: str | None,
        recv_us: int,
    ) -> EtfValuation:
        snap = decode_quote_row_v1(tick_row, recv_us) if tick_row else None
        last_e4 = snap.last_e4 if snap is not None else None
        iopv_e4 = float_to_e4(iopv_raw)
        live = last_e4 is not None and last_e4 > 0
        iopv_prem = ratio_bp(last_e4 - iopv_e4, iopv_e4) if (live and last_e4 is not None and iopv_e4) else None
        nav_prem = ratio_bp(last_e4 - nav_e4, nav_e4) if (live and last_e4 is not None and nav_e4) else None
        return EtfValuation(
            symbol=sym,
            exch_ts_ms=snap.exch_ts_ms if snap is not None else 0,
            recv_us=recv_us,
            last_e4=last_e4,
            iopv_e4=iopv_e4,
            nav_e4=nav_e4,
            iopv_premium_ratio_bp=iopv_prem,
            nav_premium_ratio_bp=nav_prem,
            nav_trading_day=nav_day,
        )

    async def etf_valuations(self, symbols: list[str]) -> dict[str, EtfValuation]:
        """Batch ETF IOPV & dual-basis premium valuations (D-28: 200 ETFs = 1 get_etf_iopv RPC, 0 get_etf_info)."""
        if not symbols:
            raise GatewayError(E_INVALID_PARAM, "symbols must not be empty")
        canon: list[str] = []
        seen: set[str] = set()
        for s in symbols:
            c, _, _ = normalize_symbol(s)
            if c not in seen:
                seen.add(c)
                canon.append(c)

        day = self._ensure_day_caches()
        src = self._source_selector()
        out: dict[str, EtfValuation] = {}

        for i in range(0, len(canon), _ETF_IOPV_CHUNK):
            chunk = canon[i : i + _ETF_IOPV_CHUNK]
            with_nav = any((s, day) not in self._nav_cache for s in chunk)
            raw = await self._rpc(
                src,
                "get_etf_iopv",
                {"symbols": chunk, "with_tick": True, "with_nav": with_nav},
            )
            dto = msgspec.convert(raw, EtfIopvRespDTO, strict=False)
            recv_us = self._clock.now_us()
            tick_rows = [it.tick for it in dto.items.values() if it.tick]
            if tick_rows:
                self._quotes.ingest_rows(src, tick_rows, recv_us, pulled=True)
            if len(self._nav_cache) > _NAV_CACHE_MAX:
                self._nav_cache.clear()
            for sym, it in dto.items.items():
                if with_nav and it.nav is not None:
                    self._nav_cache[(sym, day)] = (float_to_e4(it.nav), it.nav_trading_day)
                nav_e4, nav_day = self._nav_cache.get((sym, day), (None, None))
                out[sym] = self._build_etf_valuation(
                    sym,
                    iopv_raw=it.iopv,
                    tick_row=it.tick,
                    nav_e4=nav_e4,
                    nav_day=nav_day,
                    recv_us=recv_us,
                )
        return out

    async def etf_valuation_single(self, symbol: str) -> EtfValuation:
        """Single-ETF valuation raising Agent per-symbol error code directly (§5.3.7)."""
        canon, _, _ = normalize_symbol(symbol)
        day = self._ensure_day_caches()
        src = self._source_selector()
        with_nav = (canon, day) not in self._nav_cache
        raw = await self._rpc(
            src,
            "get_etf_iopv",
            {"symbols": [canon], "with_tick": True, "with_nav": with_nav},
        )
        dto = msgspec.convert(raw, EtfIopvRespDTO, strict=False)
        if dto.errors and canon in dto.errors:
            raise GatewayError(dto.errors[canon], f"get_etf_iopv failed for {canon}")
        it = dto.items.get(canon)
        if it is None:
            raise GatewayError(E_QMT_DATA_NOT_READY, f"ETF IOPV unavailable for {canon}")
        recv_us = self._clock.now_us()
        if it.tick:
            self._quotes.ingest_rows(src, [it.tick], recv_us, pulled=True)
        if with_nav and it.nav is not None:
            if len(self._nav_cache) > _NAV_CACHE_MAX:
                self._nav_cache.clear()
            self._nav_cache[(canon, day)] = (float_to_e4(it.nav), it.nav_trading_day)
        nav_e4, nav_day = self._nav_cache.get((canon, day), (None, None))
        return self._build_etf_valuation(
            canon,
            iopv_raw=it.iopv,
            tick_row=it.tick,
            nav_e4=nav_e4,
            nav_day=nav_day,
            recv_us=recv_us,
        )

    def peek_etf_info(self, symbol: str) -> EtfInfo | None:
        """The intraday-cached ``etf_info(symbol, include_stocks=False)`` result, or ``None`` (no Agent request)."""
        canon, _, _ = normalize_symbol(symbol)
        day = self._ensure_day_caches()
        return self._etf_info_cache.get((canon, day))

    async def etf_info(self, symbol: str, *, include_stocks: bool = False) -> EtfInfo:
        canon, _, exch = normalize_symbol(symbol)
        day = self._ensure_day_caches()
        if not include_stocks:
            cached = self._etf_info_cache.get((canon, day))
            if cached is not None:
                return cached
        src = self._source_selector()
        raw = await self._rpc(src, "get_etf_info", {"symbol": canon, "include_stocks": include_stocks})
        dto = msgspec.convert(raw, EtfInfoRespDTO, strict=False)
        info = dto.info
        constituents_raw: dict[str, Any] | None = None
        if include_stocks:
            constituents_raw = {"stocks": info.get("stocks", {})}
            raw_names = info.get("stock_names")
            if isinstance(raw_names, dict) and raw_names:
                clean_names = {
                    str(k): str(v) for k, v in raw_names.items() if isinstance(v, str) and v
                }
                if clean_names:
                    constituents_raw["names"] = clean_names
        model = EtfInfo(
            symbol=canon,
            exchange=exch,
            stocks_count=_opt_int(info.get("stocks_count")) or 0,
            pr_code=_opt_str(info.get("pr_code")),
            pre_trading_day=_opt_str(info.get("pre_trading_day")),
            nav_e4=float_to_e4(info.get("nav")),
            nav_per_cu_e4=float_to_e4(info.get("nav_per_cu")),
            cash_balance_e4=float_to_e4(info.get("cash_balance")),
            est_cash_e4=float_to_e4(info.get("ecc")),
            max_cash_ratio_bp=_max_cash_ratio_bp(info.get("max_cash_ratio")),
            report_unit_qty=_opt_int(info.get("report_unit")),
            creation_limit_qty=_opt_int(info.get("creation_limit")),
            redemption_limit_qty=_opt_int(info.get("redemption_limit")),
            enable_creation=_opt_bool(info.get("enable_creation")),
            enable_redemption=_opt_bool(info.get("enable_redemption")),
            constituents_raw=constituents_raw,
        )
        if not include_stocks:
            self._etf_info_cache[(canon, day)] = model
        return model

    async def sectors(self, category: str = "") -> list[str]:
        src = self._source_selector()
        raw = await self._rpc(src, "get_sector_list", {"category": category})
        dto = msgspec.convert(raw, SectorListRespDTO, strict=False)
        return list(dto.sectors)

    async def sector_symbols(self, sector: str) -> list[str]:
        src = self._source_selector()
        raw = await self._rpc(src, "get_sector_stocks", {"sector": sector})
        dto = msgspec.convert(raw, SectorStocksRespDTO, strict=False)
        return list(dto.symbols)

    async def divid_factors(
        self,
        symbol: str,
        start: str | None = None,
        end: str | None = None,
    ) -> list[DividendFactor]:
        canon, _, _ = normalize_symbol(symbol)
        src = self._source_selector()
        params: dict[str, Any] = {"symbol": canon}
        if start:
            params["start_date"] = start
        if end:
            params["end_date"] = end
        raw = await self._rpc(src, "get_divid_factors", params)
        dto = msgspec.convert(raw, TableRespDTO, strict=False)
        col_idx = {c: i for i, c in enumerate(dto.columns)}

        def _cell(row: list[Any], name: str) -> Any:
            idx = col_idx.get(name)
            return row[idx] if (idx is not None and idx < len(row)) else None

        out: list[DividendFactor] = []
        for r in dto.rows:
            ex_date = _opt_str(_cell(r, "ex_date")) or ""
            ex_ts_ms = _opt_int(_cell(r, "ex_ts_ms")) or 0
            dr = float_to_e8(_cell(r, "dr"))
            dr_e8 = dr if (dr is not None and dr > 0) else None
            out.append(
                DividendFactor(
                    ex_date=ex_date,
                    ex_ts_ms=ex_ts_ms,
                    interest_e4=float_to_e4(_cell(r, "interest")) or 0,
                    allot_price_e4=float_to_e4(_cell(r, "allot_price")) or 0,
                    stock_bonus_bp=float_to_e4(_cell(r, "stock_bonus")) or 0,
                    stock_gift_bp=float_to_e4(_cell(r, "stock_gift")) or 0,
                    allot_num_bp=float_to_e4(_cell(r, "allot_num")) or 0,
                    dr_e8=dr_e8,
                    gugai_e8=float_to_e8(_cell(r, "gugai")),
                )
            )
        return out

    async def trading_dates(self, market: str, start: str, end: str) -> list[str]:
        mkt = market.strip().upper()
        key = (mkt, start, end)
        now_m = self._clock.mono()
        cached = self._trading_dates_cache.get(key)
        if cached is not None and (now_m - cached[0]) < _TRADING_DATES_TTL_S:
            self._trading_dates_cache.move_to_end(key)
            return list(cached[1])
        src = self._source_selector()
        raw = await self._rpc(
            src,
            "get_trading_dates",
            {"market": mkt, "start_date": start, "end_date": end, "count": -1},
        )
        dto = msgspec.convert(raw, TradingDatesRespDTO, strict=False)
        dates = list(dto.dates)
        self._trading_dates_cache[key] = (now_m, dates)
        self._trading_dates_cache.move_to_end(key)
        while len(self._trading_dates_cache) > _TRADING_DATES_LRU_MAX:
            self._trading_dates_cache.popitem(last=False)
        return list(dates)

    async def bond_info(self, symbol: str) -> BondDetail:
        """Fetch bond static info (cached by day) and compute real-time convertible valuation (D-26, §5.3.4)."""
        canon, _, exch = normalize_symbol(symbol)
        day = self._ensure_day_caches()
        dto = self._bond_static_cache.get((canon, day))
        fetched_fresh = False
        if dto is None:
            src = self._source_selector()
            raw = await self._rpc(
                src,
                "get_bond_info",
                {"symbol": canon, "include_cb": True, "strict_cb": False},
            )
            dto = msgspec.convert(raw, BondInfoRespDTO, strict=False)
            fetched_fresh = True

        bond = dto.bond
        face_value_e4 = float_to_e4(bond.get("face_value"))
        if face_value_e4 is not None and face_value_e4 <= 0:
            face_value_e4 = None  # old-Agent -1.0 sentinel guard (#6-5)
        issue_price_e4 = float_to_e4(bond.get("issue_price"))
        if issue_price_e4 is not None and issue_price_e4 <= 0:
            issue_price_e4 = None
        payments_per_year = _opt_pos_int(bond.get("payments_per_year"))
        circulation = _opt_pos_int(bond.get("circulation"))
        # Old Agents ship simulation sentinels (-1/0/DBL_MAX) without field errors: never cache them for the day.
        sentinel_hit = any(
            bond.get(key) is not None and cleaned is None
            for key, cleaned in (
                ("face_value", face_value_e4),
                ("issue_price", issue_price_e4),
                ("payments_per_year", payments_per_year),
                ("circulation", circulation),
            )
        )

        cb_state = dto.cb_state
        conv_price_e4: int | None = None
        under: str | None = None
        if cb_state == "OK" and dto.cb is not None:
            conv_price_e4 = float_to_e4(dto.cb.conv_price)
            try:
                under = normalize_symbol(dto.cb.underlying_symbol or "")[0]
            except GatewayError:
                under = None
            if under is None or conv_price_e4 is None or conv_price_e4 <= 0:
                cb_state = "LOCKED_OR_EMPTY"
                conv_price_e4 = None
                under = None

        if fetched_fresh and cb_state in ("OK", "SKIPPED") and not dto.errors and not sentinel_hit:
            self._bond_static_cache[(canon, day)] = dto

        bond_last_e4: int | None = None
        underlying_last_e4: int | None = None
        cval_e4: int | None = None
        premium_bp: int | None = None
        if cb_state == "OK" and under is not None:
            snaps = await self._quotes.fetch_ticks([canon, under])
            bond_last_e4 = snaps[canon].last_e4 if canon in snaps else None
            underlying_last_e4 = snaps[under].last_e4 if under in snaps else None
            face_for_val = face_value_e4 if face_value_e4 is not None else _CB_DEFAULT_FACE_VALUE_E4
            cval_e4 = conv_value_e4(face_for_val, underlying_last_e4, conv_price_e4)
            if cval_e4 is not None and bond_last_e4 is not None and bond_last_e4 > 0:
                premium_bp = ratio_bp(bond_last_e4 - cval_e4, cval_e4)

        return BondDetail(
            symbol=canon,
            exchange=exch,
            obs_us=self._clock.now_us(),
            cb_state=cb_state,
            face_value_e4=face_value_e4,
            issue_price_e4=issue_price_e4,
            conv_price_e4=conv_price_e4,
            bond_last_e4=bond_last_e4,
            underlying_last_e4=underlying_last_e4,
            conv_value_e4=cval_e4,
            conv_premium_ratio_bp=premium_bp,
            due_date=_opt_str(bond.get("due_date")),
            ipo_date=_opt_str(bond.get("ipo_date")),
            rating=_opt_str(bond.get("rating")),
            bond_type=_opt_str(bond.get("bond_type")),
            industry=_opt_str(bond.get("industry")),
            exch_city=_opt_str(bond.get("exch_city")),
            underlying_symbol=under,
            payments_per_year=payments_per_year,
            circulation=circulation,
            is_municipal=_opt_bool(bond.get("is_municipal")),
            field_errors=dict(dto.errors) if dto.errors else None,
        )
