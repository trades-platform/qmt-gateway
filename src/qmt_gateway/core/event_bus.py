"""Account seq allocator, persistent event bus, and lockless catch-up replay -> LIVE stream (§7.6, §7.7)."""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from typing import Literal, Protocol

import msgspec

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import E_BUSY
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.models import AckPayload, OrderSnapshot, TradeReport
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo, StoredEventRow

RING_MAXLEN: int = 50_000
REPLAY_BATCH_SIZE: int = 500


@dataclass(frozen=True, slots=True)
class EventRecord:
    account_id: str
    seq: int
    pseq: int
    owner_strategy_id: str | None
    type: str
    order_uid: int | None
    ts_us: int
    payload: AckPayload | OrderSnapshot | TradeReport


@dataclass(frozen=True, slots=True)
class StreamMarker:
    kind: Literal["replay_done", "resync"]
    account_id: str
    seq: int


@dataclass(slots=True)
class StoredEvent:
    account_id: str
    seq: int
    pseq: int
    owner_strategy_id: str | None
    type: str
    order_uid: int | None
    trading_day: str
    ts_us: int
    payload_json: str

    def to_record(self) -> EventRecord:
        payload: AckPayload | OrderSnapshot | TradeReport
        if self.type == "ack":
            payload = msgspec.json.decode(self.payload_json, type=AckPayload)
        elif self.type == "order_update":
            payload = msgspec.json.decode(self.payload_json, type=OrderSnapshot)
        elif self.type == "trade":
            payload = msgspec.json.decode(self.payload_json, type=TradeReport)
        else:
            raise ValueError(f"unknown event type: {self.type}")
        return EventRecord(
            account_id=self.account_id,
            seq=self.seq,
            pseq=self.pseq,
            owner_strategy_id=self.owner_strategy_id,
            type=self.type,
            order_uid=self.order_uid,
            ts_us=self.ts_us,
            payload=payload,
        )


@dataclass(slots=True)
class StreamState:
    mode: Literal["REPLAYING", "LIVE"] = "REPLAYING"
    cursor: int = 0


class EventSubscriber(Protocol):
    subscriber_id: str

    def can_see(self, ev: StoredEvent) -> bool: ...
    def stream(self, account_id: str) -> StreamState: ...
    def is_live(self, account_id: str) -> bool: ...
    def deliver(self, ev: StoredEvent) -> bool: ...
    def deliver_marker(self, kind: Literal["replay_done", "resync"], account_id: str, seq: int) -> None: ...
    def on_detach(self, reason: str) -> None: ...
    async def wait_capacity(self) -> None: ...


class QueueEventSubscriber:
    """Bounded async queue subscriber backing GatewayService.stream_events() (§10)."""

    def __init__(
        self,
        subscriber_id: str,
        ctx: CallerContext,
        *,
        maxsize: int = 10_000,
    ) -> None:
        self.subscriber_id = subscriber_id
        self.ctx = ctx
        self.maxsize = maxsize
        self._streams: dict[str, StreamState] = {}
        self._queue: deque[EventRecord | StreamMarker] = deque()
        self._wake = asyncio.Event()
        self._capacity_wake = asyncio.Event()
        self._capacity_wake.set()
        self._closed: bool = False
        self._close_error: GatewayError | None = None

    def can_see(self, ev: StoredEvent) -> bool:
        return self.ctx.can_see_owner(ev.owner_strategy_id)

    def stream(self, account_id: str) -> StreamState:
        st = self._streams.get(account_id)
        if st is None:
            st = StreamState()
            self._streams[account_id] = st
        return st

    def is_live(self, account_id: str) -> bool:
        st = self._streams.get(account_id)
        return st is not None and st.mode == "LIVE"

    def deliver(self, ev: StoredEvent) -> bool:
        if self._closed:
            return False
        if len(self._queue) >= self.maxsize:
            return False
        self._queue.append(ev.to_record())
        if len(self._queue) >= max(1, self.maxsize // 2):
            self._capacity_wake.clear()
        self._wake.set()
        return True

    def deliver_marker(self, kind: Literal["replay_done", "resync"], account_id: str, seq: int) -> None:
        if self._closed:
            return
        self._queue.append(StreamMarker(kind=kind, account_id=account_id, seq=seq))
        self._wake.set()

    def on_detach(self, reason: str) -> None:
        self._closed = True
        if reason == "overflow":
            self._close_error = GatewayError(E_BUSY, "event subscriber queue overflow")
        self._wake.set()
        self._capacity_wake.set()

    async def wait_capacity(self) -> None:
        if self._closed:
            return
        if len(self._queue) < max(1, self.maxsize // 2):
            await asyncio.sleep(0)
            return
        await self._capacity_wake.wait()

    async def next_item(self) -> EventRecord | StreamMarker | None:
        while True:
            if self._queue:
                item = self._queue.popleft()
                if len(self._queue) < max(1, self.maxsize // 2):
                    self._capacity_wake.set()
                return item
            if self._closed:
                if self._close_error is not None:
                    raise self._close_error
                return None
            self._wake.clear()
            await self._wake.wait()

    def close(self) -> None:
        self._closed = True
        self._wake.set()
        self._capacity_wake.set()


class EventBus:
    """Single-loop per-account strict +1 seq event bus with atomic catch-up replay (§7.6, §7.7)."""

    def __init__(self, db: Database, repo: GatewayRepo, clock: Clock | None = None) -> None:
        self.db = db
        self.repo = repo
        self._clock = clock or SystemClock()

        self.head: dict[str, int] = {}
        self.owner_last: dict[tuple[str, str | None], int] = {}
        self.retention_low: dict[str, int] = {}
        self.ring: dict[str, deque[StoredEvent]] = {}
        self.subs: dict[str, set[EventSubscriber]] = {}

    def load_from_db(self) -> None:
        head, owner_last, retention_low = self.repo.load_event_heads()
        self.head = head
        self.owner_last = owner_last
        self.retention_low = retention_low
        self.ring.clear()

    def _ring_for(self, account_id: str) -> deque[StoredEvent]:
        r = self.ring.get(account_id)
        if r is None:
            r = deque(maxlen=RING_MAXLEN)
            self.ring[account_id] = r
        return r

    def emit(
        self,
        uow: UnitOfWork,
        account_id: str,
        owner_strategy_id: str | None,
        etype: str,
        order_uid: int | None,
        payload: AckPayload | OrderSnapshot | TradeReport,
    ) -> StoredEvent:
        """Allocate strict +1 seq inside UoW, persist payload_json, rollback-safe, fan out after commit."""
        prev_head = self.head.get(account_id, 0)
        prev_owner = self.owner_last.get((account_id, owner_strategy_id), 0)
        seq = prev_head + 1
        ts_us = self._clock.now_us()
        tday = self._clock.trading_day()
        text = msgspec.json.encode(payload).decode("utf-8")

        uow.execute(
            "INSERT INTO account_events("
            "account_id, seq, owner_strategy_id, owner_prev_seq, type, order_uid, trading_day, ts_us, payload_json"
            ") VALUES(?,?,?,?,?,?,?,?,?)",
            (account_id, seq, owner_strategy_id, prev_owner, etype, order_uid, tday, ts_us, text),
        )
        self.head[account_id] = seq
        self.owner_last[(account_id, owner_strategy_id)] = seq
        had_low = account_id in self.retention_low
        if not had_low:
            self.retention_low[account_id] = seq

        uow.on_rollback(lambda: self._restore(account_id, owner_strategy_id, prev_head, prev_owner, had_low))
        ev = StoredEvent(
            account_id=account_id,
            seq=seq,
            pseq=prev_owner,
            owner_strategy_id=owner_strategy_id,
            type=etype,
            order_uid=order_uid,
            trading_day=tday,
            ts_us=ts_us,
            payload_json=text,
        )
        uow.after_commit_state(lambda: self._ring_for(account_id).append(ev))
        uow.after_commit_io(lambda: self._publish(ev))
        return ev

    def _restore(
        self,
        account_id: str,
        owner_strategy_id: str | None,
        prev_head: int,
        prev_owner: int,
        had_low: bool,
    ) -> None:
        if prev_head == 0:
            self.head.pop(account_id, None)
        else:
            self.head[account_id] = prev_head
        if prev_owner == 0:
            self.owner_last.pop((account_id, owner_strategy_id), None)
        else:
            self.owner_last[(account_id, owner_strategy_id)] = prev_owner
        if not had_low:
            self.retention_low.pop(account_id, None)

    def _publish(self, ev: StoredEvent) -> None:
        for sub in list(self.subs.get(ev.account_id, ())):
            if sub.can_see(ev) and sub.is_live(ev.account_id):
                if not sub.deliver(ev):
                    self.detach(sub, reason="overflow")

    def detach(self, sub: EventSubscriber, reason: str = "closed") -> None:
        for sset in self.subs.values():
            sset.discard(sub)
        sub.on_detach(reason)

    def read_range(
        self,
        account_id: str,
        lo_seq: int,
        hi_seq: int,
        *,
        viewer: EventSubscriber | None = None,
        ctx: CallerContext | None = None,
        owner: str | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        if lo_seq > hi_seq:
            return []
        ring = self.ring.get(account_id)
        if (
            ring
            and ring[0].seq <= lo_seq
            and ring[-1].seq >= hi_seq
            and len(ring) == (ring[-1].seq - ring[0].seq + 1)
        ):
            out: list[StoredEvent] = []
            for ev in ring:
                if ev.seq < lo_seq:
                    continue
                if ev.seq > hi_seq:
                    break
                if owner is not None and ev.owner_strategy_id != owner:
                    continue
                if viewer is not None and not viewer.can_see(ev):
                    continue
                if ctx is not None and not ctx.can_see_owner(ev.owner_strategy_id):
                    continue
                out.append(ev)
                if limit is not None and len(out) >= limit:
                    break
            return out

        rows: list[StoredEventRow] = self.repo.read_events_range(
            account_id, lo_seq, hi_seq, owner=owner, limit=None if (viewer or ctx) else limit
        )
        out = []
        for r in rows:
            ev = StoredEvent(
                account_id=r.account_id,
                seq=r.seq,
                pseq=r.owner_prev_seq,
                owner_strategy_id=r.owner_strategy_id,
                type=r.type,
                order_uid=r.order_uid,
                trading_day=r.trading_day,
                ts_us=r.ts_us,
                payload_json=r.payload_json,
            )
            if viewer is not None and not viewer.can_see(ev):
                continue
            if ctx is not None and not ctx.can_see_owner(ev.owner_strategy_id):
                continue
            out.append(ev)
            if limit is not None and len(out) >= limit:
                break
        return out

    def read_events(
        self,
        ctx: CallerContext,
        account_id: str,
        after_seq: int,
        *,
        limit: int = 500,
        owner: str | None = None,
    ) -> list[EventRecord]:
        ctx.check_account(account_id)
        head = self.head.get(account_id, 0)
        if after_seq >= head or limit <= 0:
            return []
        events = self.read_range(
            account_id,
            max(1, after_seq + 1),
            head,
            ctx=ctx,
            owner=owner,
            limit=limit,
        )
        return [ev.to_record() for ev in events]

    async def attach(self, sub: EventSubscriber, account_id: str, after_seq: int) -> None:
        """Lockless catch-up replay -> atomic LIVE transition (§7.7)."""
        self.subs.setdefault(account_id, set()).add(sub)
        st = sub.stream(account_id)

        if after_seq < 0:
            head = self.head.get(account_id, 0)
            st.cursor = head
            st.mode = "LIVE"
            sub.deliver_marker("replay_done", account_id, head)
            return

        st.mode = "REPLAYING"
        st.cursor = after_seq
        ret_low = self.retention_low.get(account_id, 1)
        if self.head.get(account_id, 0) > 0 and (after_seq + 1) < ret_low:
            sub.deliver_marker("resync", account_id, ret_low)
            st.cursor = ret_low - 1

        while True:
            if sub not in self.subs.get(account_id, ()):
                return
            head = self.head.get(account_id, 0)
            if st.cursor >= head:
                st.mode = "LIVE"
                sub.deliver_marker("replay_done", account_id, head)
                return
            hi = min(head, st.cursor + REPLAY_BATCH_SIZE)
            for ev in self.read_range(account_id, st.cursor + 1, hi, viewer=sub):
                if not sub.deliver(ev):
                    self.detach(sub, reason="overflow")
                    return
            st.cursor = hi
            await sub.wait_capacity()

    async def prune_before_trading_day(self, cutoff_trading_day: str, batch_size: int = 5000) -> int:
        """Batched event retention pruning yielding between transactions (§7.11)."""
        deleted_total = 0
        while True:
            with UnitOfWork(self.db) as uow:
                n = self.repo.prune_old_events_batch(uow, cutoff_trading_day, batch_size=batch_size)
            deleted_total += n
            if n < batch_size:
                break
            await asyncio.sleep(0)
        if deleted_total > 0:
            _head, _owner_last, ret_low = self.repo.load_event_heads()
            self.retention_low = ret_low
            # Also drop pruned entries from memory rings
            for acc, r in self.ring.items():
                low = ret_low.get(acc)
                if low is None:
                    r.clear()
                else:
                    while r and r[0].seq < low:
                        r.popleft()
        return deleted_total
