"""Official trading calendar, synced from the Shenzhen Stock Exchange and cached in the ``meta`` table.

All A-share exchanges share one calendar. The exchange answers one month per request: every day with ``jybz`` "1"
(trading day) or "0" (closed), or an empty list as long as the month is not announced. Nothing is taken over that does
not look like a complete month, so a changed interface or placeholder data leaves the cache as it was.

A sync reads the current month first, then what is missing of this year and, from November on, of the next. The current
month is read again every day at 06:00, because the exchange may still change it. If any of this fails, the calendar the
Hong Kong exchange publishes for Stock Connect fills what is still missing. It never replaces a cached month: its file
may be older and not know a closure announced at short notice. Writes use a transaction of their own:
``UnitOfWork`` is avoided on purpose, its failed COMMIT puts the whole gateway into SAFE_MODE.
"""

from __future__ import annotations

import asyncio
import calendar
import csv
import datetime
import json
import logging
import sqlite3
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.storage.db import Database
from qmt_gateway.telemetry import internal_context
from qmt_gateway.transport.http_json import HttpJsonError, HttpsJsonClient

log = logging.getLogger("qmt_gateway.core.exchange_calendar")

BASE_URL = "https://www.szse.cn"
MONTH_PATH = "/api/report/exchange/onepersistenthour/monthList"
REQUEST_TIMEOUT_S = 5.0
HKEX_BASE_URL = "https://www.hkex.com.hk"
HKEX_YEAR_PATH = (
    "/-/media/HKEX-Market/Mutual-Market/Stock-Connect/Reference-Materials/"
    "Trading-Hour,-Trading-and-Settlement-Calendar/{year}-Calendar_csv_e.csv"
)
HKEX_TIMEOUT_S = 10.0
HKEX_REUSE_S = 60.0  # long enough for one sync, and shorter than any retry
META_KEY = "trading_calendar"
REFRESH_HOUR = 6
NEXT_YEAR_FROM_MONTH = 11
FIRST_SYNC_WAIT_S = 30.0
RETRY_S = 3600.0
RETRY_UNCOVERED_S = 300.0  # while not even the current month is known
SAVE_RETRY_S = 60.0

# Always closed when on a weekday; placeholder data usually has every weekday open.
_FIXED_HOLIDAYS = frozenset({"01-01", "05-01", "10-01", "10-02", "10-03"})
_MIN_OPEN_PER_MONTH = 10
_CLOSED_WEEKDAYS_PER_YEAR = range(10, 31)  # 16 to 23 from 2005 to 2027

FetchMonth = Callable[[str], Awaitable[Any]]  # "YYYY-MM" -> decoded response


class CalendarDataError(ValueError):
    """The exchange answered with something that cannot be its calendar."""


def szse_fetcher() -> FetchMonth:
    client: HttpsJsonClient | None = None

    async def fetch(month: str) -> Any:
        nonlocal client
        if client is None:
            client = HttpsJsonClient(BASE_URL, headers={}, timeout_s=REQUEST_TIMEOUT_S)
        return await client.request("GET", MONTH_PATH, query={"month": month})

    return fetch


def parse_hkex_year(text: str) -> dict[str, list[dict[str, str]]]:
    """Days by month, in the form of the Shenzhen exchange, out of a file that lists the weekdays of one year.

    Mainland markets are open where their column is blank; closures are worded differently ("Holiday",
    "Non-trading Day^"). Lines end with a lone carriage return.
    """
    rows = csv.reader(text.splitlines())
    for header in rows:
        names = [name.strip() for name in header]
        if "Date" in names and "Shanghai & Shenzhen" in names:
            break
    else:
        raise CalendarDataError("HKEX: no column for Shanghai & Shenzhen")
    day_at, state_at = names.index("Date"), names.index("Shanghai & Shenzhen")
    months: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        if not any(row):
            continue
        if len(row) != len(names):  # A cut-off line must not pass for a blank, open day.
            raise CalendarDataError("HKEX: malformed line")
        day = row[day_at].strip()
        months.setdefault(day[:7], []).append({"jyrq": day, "jybz": "0" if row[state_at].strip() else "1"})
    if not months:
        raise CalendarDataError("HKEX: no days")
    return months


def hkex_fetcher() -> FetchMonth:
    """Answers like :func:`szse_fetcher`; the months of a year come from one download."""
    client: HttpsJsonClient | None = None
    latest: tuple[str, float, dict[str, list[dict[str, str]]]] | None = None  # year, good until, months

    async def fetch(month: str) -> Any:
        nonlocal client, latest
        year, now = month[:4], asyncio.get_running_loop().time()
        if latest is None or latest[0] != year or now >= latest[1]:
            if client is None:
                client = HttpsJsonClient(HKEX_BASE_URL, headers={}, timeout_s=HKEX_TIMEOUT_S)
            try:
                months = parse_hkex_year(await client.request_text("GET", HKEX_YEAR_PATH.format(year=year)))
            except HttpJsonError as exc:
                if exc.status != 404:
                    raise
                months = {}  # not announced yet
            latest = (year, now + HKEX_REUSE_S, months)
        return {"data": latest[2].get(month, [])}

    return fetch


def _dates(month: str) -> list[datetime.date]:
    year, mon = int(month[:4]), int(month[5:])
    return [datetime.date(year, mon, d) for d in range(1, calendar.monthrange(year, mon)[1] + 1)]


def _check_month(month: str, flags: str) -> str:
    dates = _dates(month)
    if len(flags) != len(dates) or set(flags) - {"0", "1"}:
        raise CalendarDataError(f"{month}: malformed")
    for date, flag in zip(dates, flags, strict=True):
        if flag == "1" and (date.weekday() >= 5 or f"{date:%m-%d}" in _FIXED_HOLIDAYS):
            raise CalendarDataError(f"{date}: cannot be a trading day")
    if flags.count("1") < _MIN_OPEN_PER_MONTH:
        raise CalendarDataError(f"{month}: only {flags.count('1')} trading days")
    return flags


def parse_month(raw: Any, month: str) -> str | None:
    """One "0"/"1" per day of ``month``; ``None`` if it is not announced yet. Only weekend days may be left out."""
    rows = raw.get("data") if isinstance(raw, dict) else None
    if not isinstance(rows, list):
        raise CalendarDataError(f"{month}: no list of days")
    if not rows:
        return None
    given: dict[str, str] = {}
    for row in rows:
        day, flag = (row.get("jyrq"), row.get("jybz")) if isinstance(row, dict) else (None, None)
        if not isinstance(day, str) or not isinstance(flag, str) or flag not in ("0", "1") or day in given:
            raise CalendarDataError(f"{month}: malformed day")
        given[day] = flag
    flags = ""
    for date in _dates(month):
        found = given.pop(date.isoformat(), "0" if date.weekday() >= 5 else None)
        if found is None:
            raise CalendarDataError(f"{date}: missing")
        flags += found
    if given:
        raise CalendarDataError(f"{month}: contains other days")
    return _check_month(month, flags)


def _check_year(year: int, months: Mapping[str, str]) -> None:
    closed = sum(
        flag == "0" and date.weekday() < 5
        for month, flags in months.items()
        for date, flag in zip(_dates(month), flags, strict=True)
    )
    if closed not in _CLOSED_WEEKDAYS_PER_YEAR:
        raise CalendarDataError(f"{year}: {closed} weekdays closed")


class ExchangeCalendar:
    """Answers from memory; ``tick`` starts a sync when one is due. ``fetch=None`` never goes online."""

    def __init__(
        self,
        db: Database,
        *,
        clock: Clock,
        fetch: FetchMonth | None,
        backup_fetch: FetchMonth | None = None,
        first_sync_wait_s: float = FIRST_SYNC_WAIT_S,
    ) -> None:
        self.on_change: Callable[[], None] = lambda: None
        self.revision = 0  # goes up whenever an answer of ``is_open`` may have changed
        self._db = db
        self._clock = clock
        self._fetch = fetch
        self._backup_fetch = backup_fetch
        self._first_sync_wait_s = first_sync_wait_s
        self._months = self._load()  # "YYYY-MM" -> flags
        self._unsaved = False
        self._next_save_m = 0.0
        self._task: asyncio.Task[None] | None = None
        self._started_m: float | None = None
        self._first_done = False
        self._next_try_m = 0.0
        self._synced_day: datetime.date | None = None
        self._warned_day: datetime.date | None = None

    def is_open(self, day: str) -> bool | None:
        """Whether ``day`` (a valid ``YYYYMMDD``) is a trading day; ``None`` if its month is not cached."""
        flags = self._months.get(f"{day[:4]}-{day[4:6]}")
        return None if flags is None else flags[int(day[6:]) - 1] == "1"

    def settled(self) -> bool:
        """False only during the first moments, while the first answer about the current month is still expected."""
        if self._fetch is None or self._first_done:
            return True
        return self._started_m is not None and self._clock.mono() - self._started_m >= self._first_sync_wait_s

    def tick(self) -> None:
        now_m = self._clock.mono()
        if self._started_m is None:
            self._started_m = now_m
        if self._unsaved and now_m >= self._next_save_m:
            self._save()
        if self._fetch is None or now_m < self._next_try_m or (self._task is not None and not self._task.done()):
            return
        now = self._clock.now_dt()
        if self._synced_day != self._sync_day(now) or f"{now:%Y-%m}" not in self._months:
            self._task = asyncio.get_running_loop().create_task(
                self.sync(), name="exchange-calendar-sync", context=internal_context()
            )

    async def shutdown(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    # ------------------------------------------------------------------ Sync

    @staticmethod
    def _sync_day(now: datetime.datetime) -> datetime.date:
        """The day whose 06:00 refresh was the latest one due."""
        return (now - datetime.timedelta(hours=REFRESH_HOUR)).date()

    async def sync(self) -> None:
        """Never raises: whatever goes wrong is logged and tried again later, and the cache stays valid."""
        now = self._clock.now_dt()
        month, sync_day = f"{now:%Y-%m}", self._sync_day(now)
        errors: list[str] = []
        for name, fetch in (("SZSE", self._fetch), ("HKEX", self._backup_fetch)):
            if fetch is None:
                continue
            try:
                if fetch is self._fetch or month not in self._months:
                    flags = parse_month(await fetch(month), month)
                    if flags is None:
                        raise CalendarDataError(f"{month}: empty")
                    self._store({month: flags})
                self._first_done = True
                await self._complete_year(now.year, fetch)
                if now.month >= NEXT_YEAR_FROM_MONTH:
                    await self._complete_year(now.year + 1, fetch, announced=False)
                break
            except Exception as exc:
                errors.append(f"{name}: {type(exc).__name__}: {exc}")
        self._first_done = True
        if not errors:
            self._synced_day = sync_day
            return
        covered = month in self._months
        self._next_try_m = self._clock.mono() + (RETRY_S if covered else RETRY_UNCOVERED_S)
        level = logging.DEBUG if self._warned_day == sync_day else logging.WARNING
        self._warned_day = sync_day
        state = "this month is known anyway" if covered else "asking the broker instead"
        log.log(level, "syncing the trading calendar failed, %s: %s", state, "; ".join(errors))

    async def _complete_year(self, year: int, fetch: FetchMonth, *, announced: bool = True) -> None:
        """Add the missing months, all or none: only a whole year shows whether its holidays are in."""
        names = [f"{year}-{m:02}" for m in range(1, 13)]
        months = {name: self._months[name] for name in names if name in self._months}
        missing = [name for name in names if name not in months]
        if not missing:
            return
        for name in missing:
            flags = parse_month(await fetch(name), name)
            if flags is None:
                if announced:
                    raise CalendarDataError(f"{name}: empty")
                return
            months[name] = flags
        _check_year(year, months)
        self._store({name: months[name] for name in missing})

    # ------------------------------------------------------------------ Cache

    def _store(self, months: Mapping[str, str]) -> None:
        if all(self._months.get(name) == flags for name, flags in months.items()):
            return
        oldest = f"{self._clock.now_dt().year - 1}-01"
        self._months = {name: flags for name, flags in (self._months | dict(months)).items() if name >= oldest}
        self.revision += 1
        log.info("trading calendar updated: %s to %s", min(months), max(months))
        self._save()
        self.on_change()

    def _save(self) -> None:
        self._unsaved = True
        self._next_save_m = self._clock.mono() + SAVE_RETRY_S
        if self._db.in_tx or self._db.safe_mode:
            return
        conn = self._db.conn
        self._db.in_tx = True
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (META_KEY, json.dumps(self._months, sort_keys=True)),
            )
            conn.execute("COMMIT")
            self._unsaved = False
        except sqlite3.Error as exc:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            log.warning("the trading calendar could not be stored, trying again: %s", exc)
        finally:
            self._db.in_tx = False

    def _load(self) -> dict[str, str]:
        try:
            row = self._db.conn.execute("SELECT value FROM meta WHERE key = ?", (META_KEY,)).fetchone()
            return {} if row is None else {name: _check_month(name, f) for name, f in json.loads(row[0]).items()}
        except (sqlite3.Error, ValueError, TypeError, AttributeError) as exc:
            log.warning("the stored trading calendar is unusable and will be fetched again: %s", exc)
            return {}
