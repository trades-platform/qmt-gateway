"""DemoQmtBackend: deterministic multi-symbol K-line & live L1 5-level quote simulator (§8)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone, tzinfo
import hashlib
import random
import threading
import time
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from qmt_agent.mock_backend import MockQmtBackend, _FakeDataFrame


def _shanghai_tz() -> tzinfo:
    try:
        return ZoneInfo("Asia/Shanghai")
    except ZoneInfoNotFoundError:
        return timezone(timedelta(hours=8), name="Asia/Shanghai")


_SH_TZ: tzinfo = _shanghai_tz()


@dataclass(frozen=True, slots=True)
class DemoSymbolSpec:
    symbol: str
    name: str
    inst_class: str
    tick: float
    pre_close: float
    down_limit: float
    up_limit: float

    @property
    def dp(self) -> int:
        return 3 if self.tick < 0.01 else 2


DEMO_SYMBOLS: tuple[DemoSymbolSpec, ...] = (
    DemoSymbolSpec("510300.SH", "沪深300ETF", "ETF", 0.001, 3.982, 3.584, 4.380),
    DemoSymbolSpec("159915.SZ", "创业板ETF", "ETF", 0.001, 2.150, 1.935, 2.365),
    DemoSymbolSpec("600519.SH", "贵州茅台", "MAIN", 0.01, 1680.00, 1512.00, 1848.00),
    DemoSymbolSpec("600000.SH", "浦发银行", "MAIN", 0.01, 10.20, 9.18, 11.22),
    DemoSymbolSpec("000001.SZ", "平安银行", "MAIN", 0.01, 11.50, 10.35, 12.65),
    DemoSymbolSpec("688981.SH", "中芯国际", "STAR", 0.01, 88.00, 70.40, 105.60),
)

DEMO_SYMBOL_MAP: dict[str, DemoSymbolSpec] = {s.symbol: s for s in DEMO_SYMBOLS}

_DEMO_POSITIONS: dict[tuple[str, str], list[tuple[str, int]]] = {
    ("8880001", "STOCK"): [("600519.SH", 300), ("510300.SH", 10_000)],
    ("8880002", "CREDIT"): [("600000.SH", 20_000), ("510300.SH", 50_000)],
    ("6660001", "STOCK"): [("000001.SZ", 5_000), ("159915.SZ", 20_000)],
}


_DEMO_RANGE_DEPTH: int = 500  # emulated "local cache" depth when start_time/end_time is set (1d≈2y, 1m≈2 days, #9)


def _range_bound(raw: str, *, is_end: bool) -> str | None:
    s = (raw or "").strip()
    if not (s.isascii() and s.isdigit()):
        return None
    if len(s) == 8:
        return s + ("235959" if is_end else "000000")
    if len(s) == 14:
        return s
    return None


def _in_range(idx: str, lo: str | None, hi: str | None) -> bool:
    """Inclusive [lo, hi] clip; 8-digit day-bar keys compare by calendar day so a 14-digit bound keeps that day."""
    if len(idx) == 8:
        return (lo is None or idx >= lo[:8]) and (hi is None or idx <= hi[:8])
    return (lo is None or idx >= lo) and (hi is None or idx <= hi)


def _round_tick(price: float, tick: float, dp: int) -> float:
    steps = round(price / tick)
    return round(max(tick, steps * tick), dp)


def _recent_weekdays(n: int, *, anchor: date | None = None) -> list[date]:
    cur = anchor or datetime.now(tz=_SH_TZ).date()
    days: list[date] = []
    while len(days) < n:
        if cur.weekday() < 5:
            days.append(cur)
        cur -= timedelta(days=1)
    days.reverse()
    return days


def _trading_minute_slots(step_min: int) -> list[tuple[int, int]]:
    slots: list[tuple[int, int]] = []
    # Morning 09:30..11:30
    cur_h, cur_m = 9, 30
    while (cur_h, cur_m) <= (11, 30):
        slots.append((cur_h, cur_m))
        cur_m += step_min
        if cur_m >= 60:
            cur_h += cur_m // 60
            cur_m %= 60
    # Afternoon 13:01..15:00 (or 13:05..15:00 for 5m)
    cur_h, cur_m = 13, step_min
    while (cur_h, cur_m) <= (15, 0):
        slots.append((cur_h, cur_m))
        cur_m += step_min
        if cur_m >= 60:
            cur_h += cur_m // 60
            cur_m %= 60
    return slots


def _recent_intraday_times(n: int, step_min: int) -> list[datetime]:
    slots = _trading_minute_slots(step_min)
    days_needed = max(1, (n + len(slots) - 1) // len(slots) + 1)
    days = _recent_weekdays(days_needed)
    all_dt: list[datetime] = []
    for d in days:
        for hh, mm in slots:
            all_dt.append(datetime(d.year, d.month, d.day, hh, mm, 0, tzinfo=_SH_TZ))
    return all_dt[-n:]


class DemoQmtBackend(MockQmtBackend):
    """MockQmtBackend preloaded with realistic demo symbols, positions, deterministic K-lines, and live ticks."""

    def __init__(
        self,
        accounts: list[dict[str, str]] | None = None,
        *,
        bridge_tick_interval_s: float = 0.02,
        seed: int = 20261202,
        tick_ms: int = 500,
    ) -> None:
        super().__init__(accounts=accounts, bridge_tick_interval_s=bridge_tick_interval_s)
        self._seed = int(seed)
        self._tick_ms = max(20, int(tick_ms))
        self._tick_rng = random.Random(self._seed ^ 0x5A5A)
        self._day_stats: dict[str, dict[str, float]] = {}
        self._quote_stop_ev = threading.Event()
        self._quote_thread: threading.Thread | None = None

        for spec in DEMO_SYMBOLS:
            self.set_instrument(
                spec.symbol,
                {
                    "InstrumentName": spec.name,
                    "PriceTick": spec.tick,
                    "UpStopPrice": spec.up_limit,
                    "DownStopPrice": spec.down_limit,
                    "PreClose": spec.pre_close,
                    "FloatVolume": 500_000_000,
                    "TotalVolume": 1_000_000_000,
                    "OpenDate": "20120528",
                    "InstrumentStatus": 0,
                },
            )
            ask = round(spec.pre_close + spec.tick, spec.dp)
            self.set_price(spec.symbol, spec.pre_close, bid=spec.pre_close, ask=ask)
            self._day_stats[spec.symbol] = {
                "open": spec.pre_close,
                "high": spec.pre_close,
                "low": spec.pre_close,
                "volume": 100_000.0,
                "amount": round(100_000.0 * spec.pre_close, 2),
            }

        for acc in accounts or []:
            key = (acc["broker_account_id"], acc["account_type"])
            for sym, qty in _DEMO_POSITIONS.get(key, ()):
                px = DEMO_SYMBOL_MAP[sym].pre_close
                self.set_position(key[0], key[1], sym, qty, qty, last_price=px)

        # Phase 2B Workbench fixed reference-data fixtures (§5.4.6)
        prev_days = _recent_weekdays(2)
        prev_day_str = (
            prev_days[0].strftime("%Y%m%d") if len(prev_days) >= 2 else datetime.now(tz=_SH_TZ).strftime("%Y%m%d")
        )
        etf_stocks = [
            "600519.SH",
            "600000.SH",
            "000001.SZ",
            "601318.SH",
            "600036.SH",
            "000858.SZ",
            "600276.SH",
            "601166.SH",
            "000333.SZ",
            "300750.SZ",
        ]
        self.set_etf("510300.SH", iopv=3.9876, nav=3.9810, pre_trading_day=prev_day_str, stocks=etf_stocks)
        self.set_sector("QGW测试", ["510300.SH", "600000.SH", "000001.SZ"])
        self.set_bond(
            "113050.SH",
            fields={
                "face_value": 100.0,
                "issue_price": 100.0,
                "due_date": 20300101,
                "ipo_date": 20240101,
                "rating": "AA+",
                "bond_type": "可转债",
                "industry": "银行",
                "payments_per_year": 1,
                "circulation": 1000000000,
                "exch_city": "上海",
                "is_municipal": False,
                "market": "SH",
            },
            # Intentionally bare 6-digit stockCode to exercise _cb_underlying market suffix completion (D-26)
            cb={"bondConvPrice": 8.5, "stockCode": "600000"},
        )
        self.set_price("113050.SH", 125.0, bid=124.99, ask=125.01)
        self.set_price("600000.SH", 9.0, bid=8.99, ask=9.01)
        self.set_divid(
            "510300.SH",
            [
                {
                    "ex_date": "20260615",
                    "interest": 0.085,
                    "stockBonus": 0.0,
                    "stockGift": 0.0,
                    "allotNum": 0.0,
                    "allotPrice": 0.0,
                    "gugai": 0.0,
                    "dr": 1.0215,
                }
            ],
        )
        self.set_holidays([])
        self.set_download_latency(0.0)

    def start_quote_feeder(self) -> None:
        if self._quote_thread is not None and self._quote_thread.is_alive():
            return
        self._quote_stop_ev.clear()
        t = threading.Thread(target=self._quote_loop, name="demo-quote-feeder", daemon=True)
        self._quote_thread = t
        t.start()

    def stop(self) -> None:
        self._quote_stop_ev.set()
        if self._quote_thread is not None and self._quote_thread.is_alive():
            self._quote_thread.join(2.0)
        super().stop()

    def _quote_loop(self) -> None:
        interval_s = self._tick_ms / 1000.0
        while not self._quote_stop_ev.wait(interval_s):
            self.step_quotes_once()

    def step_quotes_once(self) -> None:
        """Advance subscribed symbols by ±0..2 ticks and push full 5-level ticks."""
        with self._lock:
            subs = {sym for _sid, (sym, _cb) in self._quote_subs.items()}
            if self._whole_subs:
                subs |= set(DEMO_SYMBOL_MAP.keys())

        now_ms = int(time.time() * 1000)
        for sym in sorted(subs):
            spec = DEMO_SYMBOL_MAP.get(sym)
            with self._lock:
                cur_last = self._mock_px.get(sym, {}).get("last", spec.pre_close if spec else 10.0)
            tick = spec.tick if spec is not None else 0.01
            dp = spec.dp if spec is not None else 2
            pre_close = spec.pre_close if spec is not None else cur_last
            lo_bound = round((spec.down_limit if spec else cur_last * 0.9) + 5 * tick, dp)
            hi_bound = round((spec.up_limit if spec else cur_last * 1.1) - 5 * tick, dp)

            delta_ticks = self._tick_rng.randint(-2, 2)
            new_last = _round_tick(cur_last + delta_ticks * tick, tick, dp)
            if lo_bound <= hi_bound:
                new_last = max(lo_bound, min(hi_bound, new_last))
            ask1 = round(new_last + tick, dp)
            self.set_price(sym, new_last, bid=new_last, ask=ask1)

            st = self._day_stats.setdefault(
                sym,
                {"open": pre_close, "high": new_last, "low": new_last, "volume": 100_000.0, "amount": 0.0},
            )
            st["high"] = max(st["high"], new_last)
            st["low"] = min(st["low"], new_last)
            add_vol = self._tick_rng.randint(1, 30) * 100
            st["volume"] += add_vol
            st["amount"] = round(st["amount"] + add_vol * new_last, 2)

            bid_px = [round(max(tick, new_last - i * tick), dp) for i in range(5)]
            ask_px = [round(ask1 + i * tick, dp) for i in range(5)]
            bid_vol = [self._tick_rng.randint(1, 80) * 100 for _ in range(5)]
            ask_vol = [self._tick_rng.randint(1, 80) * 100 for _ in range(5)]

            self.push_tick(
                sym,
                {
                    "time": now_ms,
                    "lastPrice": new_last,
                    "open": st["open"],
                    "high": st["high"],
                    "low": st["low"],
                    "lastClose": pre_close,
                    "volume": int(st["volume"]),
                    "amount": st["amount"],
                    "bidPrice": bid_px,
                    "bidVol": bid_vol,
                    "askPrice": ask_px,
                    "askVol": ask_vol,
                    "stockStatus": 0,
                },
            )

    def get_market_data(
        self,
        fields: list[str] | None,
        symbols: list[str],
        period: str,
        start_time: str,
        end_time: str,
        count: int,
        dividend_type: str,
        fill_data: bool,
    ) -> dict[str, Any]:
        cols = list(fields) if fields else ["time", "open", "high", "low", "close", "volume", "amount"]
        lo = _range_bound(start_time, is_end=False)
        hi = _range_bound(end_time, is_end=True)
        ranged = lo is not None or hi is not None
        # Ranged: synthesize a fixed-depth "local cache", clip to [lo, hi], then keep the last `count` (host semantics).
        n = _DEMO_RANGE_DEPTH if ranged else (count if count and count > 0 else 120)
        out: dict[str, Any] = {}

        for sym in symbols:
            spec = DEMO_SYMBOL_MAP.get(sym)
            with self._lock:
                cur_px = self._mock_px.get(sym, {}).get("last", spec.pre_close if spec else 10.0)
            tick = spec.tick if spec is not None else 0.01
            dp = spec.dp if spec is not None else 2
            anchor_close = spec.pre_close if spec is not None else cur_px

            if period == "tick":
                now_dt = datetime.now(tz=_SH_TZ)
                now_ms = int(now_dt.timestamp() * 1000)
                idx = [now_dt.strftime("%Y%m%d%H%M%S")]
                row = []
                for c in cols:
                    if c == "time":
                        row.append(now_ms)
                    elif c in ("open", "high", "low", "close", "lastPrice", "lastClose"):
                        row.append(cur_px)
                    elif c == "volume":
                        row.append(1000)
                    elif c == "amount":
                        row.append(round(1000 * cur_px, 2))
                    else:
                        row.append(0.0)
                out[sym] = _FakeDataFrame(cols, idx, [row])
                continue

            if period == "1d":
                dts = [datetime(d.year, d.month, d.day, 15, 0, 0, tzinfo=_SH_TZ) for d in _recent_weekdays(n)]
                idx = [dt.strftime("%Y%m%d") for dt in dts]
            elif period == "5m":
                dts = _recent_intraday_times(n, 5)
                idx = [dt.strftime("%Y%m%d%H%M%S") for dt in dts]
            else:
                dts = _recent_intraday_times(n, 1)
                idx = [dt.strftime("%Y%m%d%H%M%S") for dt in dts]

            digest = hashlib.sha256(f"{self._seed}:{sym}:{period}".encode("utf-8")).digest()
            rng = random.Random(int.from_bytes(digest[:8], "big"))

            if not dts:
                out[sym] = _FakeDataFrame(cols, [], [])
                continue

            # Walk backward from anchor_close so the final bar closes exactly at pre_close
            closes = [0.0] * len(dts)
            closes[-1] = anchor_close
            max_step_ticks = max(2, int(round((anchor_close * 0.012) / tick)))
            for i in range(len(dts) - 2, -1, -1):
                step = rng.randint(-max_step_ticks, max_step_ticks)
                prev = _round_tick(closes[i + 1] - step * tick, tick, dp)
                closes[i] = max(round(anchor_close * 0.5, dp), min(round(anchor_close * 1.5, dp), prev))

            rows: list[list[Any]] = []
            for i, dt in enumerate(dts):
                c_px = closes[i]
                o_px = closes[i - 1] if i > 0 else _round_tick(c_px + rng.randint(-2, 2) * tick, tick, dp)
                spread_hi = rng.randint(0, max(1, max_step_ticks // 2)) * tick
                spread_lo = rng.randint(0, max(1, max_step_ticks // 2)) * tick
                h_px = _round_tick(max(o_px, c_px) + spread_hi, tick, dp)
                l_px = _round_tick(max(tick, min(o_px, c_px) - spread_lo), tick, dp)
                vol = rng.randint(50, 2000) * 100
                amt = round(vol * ((o_px + c_px) / 2.0), 2)
                t_ms = int(dt.timestamp() * 1000)

                row = []
                for col in cols:
                    if col == "time":
                        row.append(t_ms)
                    elif col == "open":
                        row.append(o_px)
                    elif col == "high":
                        row.append(h_px)
                    elif col == "low":
                        row.append(l_px)
                    elif col == "close":
                        row.append(c_px)
                    elif col == "volume":
                        row.append(vol)
                    elif col == "amount":
                        row.append(amt)
                    else:
                        row.append(0.0)
                rows.append(row)

            if ranged:
                keep = [i for i, k in enumerate(idx) if _in_range(k, lo, hi)]
                if count and count > 0:
                    keep = keep[-count:]
                idx = [idx[i] for i in keep]
                rows = [rows[i] for i in keep]

            out[sym] = _FakeDataFrame(cols, idx, rows)
        return out
