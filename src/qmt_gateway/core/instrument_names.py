"""Security names for display, learned from broker rows and asked from QMT on demand.

Names are read and written here only. They must never be fetched through ``QuoteHub.get_instrument_detail``: that fills
the instrument cache whose price limits the risk engine reads without checking their age.
"""

from __future__ import annotations

import asyncio
import logging
import re
import sqlite3
import unicodedata
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from itertools import islice
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.storage.db import Database
from qmt_gateway.telemetry import internal_context

log = logging.getLogger("qmt_gateway.core.instrument_names")

INSTRUMENT = "INSTRUMENT"  # from QMT instrument data; wins over any broker name
BROKER = "BROKER"  # from a position, order, trade or debt row

NameSink = Callable[..., object]  # InstrumentNames.observe(symbol, name, source=BROKER)

_KEY_RE = re.compile(r"[0-9A-Z]{1,16}\.[A-Z]{2,4}")  # broker rows may carry codes the gateway does not trade
_QUERY_RE = re.compile(r"[0-9]{6}\.(SH|SZ)")
_TTL_US = 6 * 3600 * 1_000_000
_NOT_FOUND_S = 600.0
_FAILED_S = 60.0
_FLUSH_S = 5.0
_FLUSH_RETRY_S = 60.0
_WORKERS = 4
_MAX_QUEUE = 512
_MAX_HOLD = 4096
_MAX_NAMES = 50_000
_FLUSH_ROWS = 500


def clean_name(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    s = "".join(unicodedata.normalize("NFKC", raw).split())
    return s if s and len(s) <= 32 and "\ufffd" not in s and s.isprintable() else None


@dataclass(frozen=True, slots=True)
class _Row:
    name: str
    source: str
    updated_us: int


class InstrumentNames:
    """In-memory name book with its own small transactions: a failed write never enters SAFE_MODE."""

    def __init__(
        self,
        db: Database,
        *,
        clock: Clock,
        pick_agent: Callable[[], str | None],
        call_agent: Callable[[str, str, dict[str, Any]], Awaitable[dict[str, Any]]],
    ) -> None:
        self._db = db
        self._clock = clock
        self._pick_agent = pick_agent
        self._call_agent = call_agent
        self._rows: dict[str, _Row] = {}
        self._dirty: set[str] = set()
        self._queue: deque[str] = deque()
        self._busy: set[str] = set()  # queued or being asked
        self._hold: dict[str, tuple[float, bool]] = {}  # symbol -> (until_mono, worth asking again)
        self._tasks: set[asyncio.Task[None]] = set()
        self._next_flush = 0.0
        self._closed = False
        try:
            for s, n, src, us in db.conn.execute("SELECT symbol, name, source, updated_us FROM instrument_names"):
                self._rows[str(s)] = _Row(str(n), str(src), int(us))
            self._persist = True
        except sqlite3.Error:
            log.exception("instrument names cannot be stored; keeping them in memory only")
            self._persist = False

    def _fresh(self, row: _Row) -> bool:
        """A name read before 09:15 is asked for again after it, so renames and ST/XD/DR marks show the same day."""
        now = self._clock.now_us()
        opened = int(self._clock.now_dt().replace(hour=9, minute=15, second=0, microsecond=0).timestamp()) * 1_000_000
        return row.source == INSTRUMENT and now - row.updated_us < _TTL_US and not row.updated_us < opened <= now

    def observe(self, symbol: str | None, name: str | None, source: str = BROKER) -> bool:
        """Learn a name. Called inside trading transactions: memory only, never raises."""
        clean = clean_name(name)
        sym = symbol.strip().upper() if symbol else ""
        if clean is None or not _KEY_RE.fullmatch(sym):
            return False
        row = self._rows.get(sym)
        if row is None and len(self._rows) >= _MAX_NAMES:
            return False
        if row is not None:
            if source == BROKER and (row.source == INSTRUMENT or row.name == clean):
                return True
            if row.name == clean and self._fresh(row):
                return True
        self._rows[sym] = _Row(clean, source, self._clock.now_us())
        self._dirty.add(sym)
        return True

    def lookup(self, symbols: Iterable[str]) -> tuple[dict[str, str], list[str]]:
        """Known names, and the symbols worth asking for again soon. Never waits for an Agent."""
        names: dict[str, str] = {}
        pending: list[str] = []
        agent_up = not self._closed and self._pick_agent() is not None
        now_m = self._clock.mono()
        for sym in dict.fromkeys(symbols):
            row = self._rows.get(sym)
            if row is not None:
                names[sym] = row.name
                if self._fresh(row):
                    continue
            if not _QUERY_RE.fullmatch(sym):
                continue
            until, again = self._hold.get(sym, (0.0, True))
            if sym in self._busy:
                pending.append(sym)
            elif until > now_m:
                if again and row is None:
                    pending.append(sym)
            elif agent_up and len(self._busy) < _MAX_QUEUE:
                self._busy.add(sym)
                self._queue.append(sym)
                pending.append(sym)
            elif row is None:
                pending.append(sym)
        while self._queue and len(self._tasks) < min(_WORKERS, len(self._busy)):
            t = asyncio.get_running_loop().create_task(
                self._drain(), name="instrument-names", context=internal_context()
            )
            self._tasks.add(t)
            t.add_done_callback(self._tasks.discard)
        return names, pending

    async def _drain(self) -> None:
        while self._queue:
            sym = self._queue.popleft()
            try:
                agent = self._pick_agent()
                if agent is None:
                    continue
                res = await self._call_agent(agent, "get_instrument_detail", {"symbol": sym})
                detail = res.get("detail")
                name = detail.get("InstrumentName") if isinstance(detail, dict) else None
                found = self.observe(sym, name, INSTRUMENT)
                self._set_hold(sym, None if found else (_NOT_FOUND_S, False))
            except Exception as exc:
                log.debug("name lookup for %s failed: %s", sym, exc)
                self._set_hold(sym, (_FAILED_S, True))
            finally:
                self._busy.discard(sym)

    def _set_hold(self, sym: str, hold: tuple[float, bool] | None) -> None:
        self._hold.pop(sym, None)
        if hold is not None:
            if len(self._hold) >= _MAX_HOLD:
                del self._hold[next(iter(self._hold))]
            self._hold[sym] = (self._clock.mono() + hold[0], hold[1])

    def tick(self) -> None:
        if self._dirty and self._clock.mono() >= self._next_flush:
            self._flush()

    def _flush(self) -> None:
        """Not a ``UnitOfWork``, whose failed commit would put the gateway into SAFE_MODE."""
        if not self._persist or self._db.in_tx or self._db.safe_mode:
            return
        batch = list(islice(self._dirty, _FLUSH_ROWS))
        conn = self._db.conn
        self._db.in_tx = True
        self._next_flush = self._clock.mono() + _FLUSH_S
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                "INSERT INTO instrument_names(symbol, name, source, updated_us) VALUES(?, ?, ?, ?) "
                "ON CONFLICT(symbol) DO UPDATE SET "
                "name = excluded.name, source = excluded.source, updated_us = excluded.updated_us",
                [(s, r.name, r.source, r.updated_us) for s in batch for r in (self._rows[s],)],
            )
            conn.execute("COMMIT")
            self._dirty.difference_update(batch)
        except sqlite3.Error:
            self._next_flush = self._clock.mono() + _FLUSH_RETRY_S
            log.exception("storing instrument names failed")
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            except sqlite3.Error:
                log.exception("rollback failed")
        finally:
            self._db.in_tx = False

    async def shutdown(self) -> None:
        """Never raises: an error here would cost the clean-stop marker and with it automatic strategy restore."""
        self._closed = True
        self._queue.clear()
        tasks = list(self._tasks)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self._dirty:
            self._flush()
