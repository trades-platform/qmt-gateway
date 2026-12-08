"""Strategy event delivery (design D13, doc §7.7/§20.9): frame cache, per-session sink, epoch table, replay pump.

* :class:`EventFrameEncoder` — the hub-wide ``(acc, seq, codec) -> frame`` LRU bounded by encoded bytes
  (``northbound.frame_cache_max_bytes``): the same event is encoded once per codec and every session receives the
  identical bytes (``ts_us`` = the event's commit time, ``own`` omitted for owner-less events).
* :class:`StrategyEventSink` — the ``EventSubscriber`` of one ACTIVE session: HI delivery, ``event_too_large`` /
  ``slow_consumer`` closes (at most one close metric per session), ``replay_done``/``resync`` markers, replay flow
  control and the LIVE-only ``hb`` heads.
* :class:`EventDelivery` — the per-account epoch/cursor decision and ``begin_attach`` of every negotiated account in
  the ``hello_ack`` loop turn, the single round-robin replay pump per session, the server ``hb`` payload and the
  client-``hb`` lag gauge.
"""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from typing import TYPE_CHECKING, Literal

import msgspec

from qmt_gateway.constants import MSG_REPLAY_DONE, MSG_RESYNC
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.event_bus import StoredEvent, StreamState
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.errors import GatewayError, SessionClosed
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.transport.spi import Prio

if TYPE_CHECKING:
    from qmt_gateway.northbound.hub import NorthboundHub

log = logging.getLogger("qmt_gateway.northbound.events")

ResyncKind = Literal["epoch", "ahead", "retention", "stale_epoch"]
FrameKey = tuple[str, int, str]


class EventFrameEncoder:
    """Hub-wide event frame cache: ``(acc, seq, codec) -> bytes`` LRU bounded by the sum of cached frame bytes.

    JSON frames splice the persisted ``payload_json`` verbatim as ``msgspec.Raw``; MessagePack frames transcode it
    (decoded once, re-encoded). Seq values are never reused within one process (strict +1, committed events only), so
    a key always maps to the same bytes. A frame larger than the whole budget is returned but not cached."""

    def __init__(self, max_bytes: int) -> None:
        self.max_bytes = max_bytes
        self.total_bytes = 0
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self._lru: OrderedDict[FrameKey, bytes] = OrderedDict()

    def __len__(self) -> int:
        return len(self._lru)

    def __contains__(self, key: object) -> bool:
        return key in self._lru

    @staticmethod
    def encode(ev: StoredEvent, codec: str) -> bytes:
        return encode_envelope(
            t=ev.type,
            ts_us=ev.ts_us,
            codec=codec,
            acc=ev.account_id,
            seq=ev.seq,
            pseq=ev.pseq,
            own=ev.owner_strategy_id,
            p=msgspec.Raw(ev.payload_json.encode("utf-8")),
        )

    def frame_for(self, ev: StoredEvent, codec: str) -> bytes:
        key = (ev.account_id, ev.seq, codec)
        lru = self._lru
        frame = lru.get(key)
        if frame is not None:
            lru.move_to_end(key)
            self.hits += 1
            return frame
        self.misses += 1
        frame = self.encode(ev, codec)
        size = len(frame)
        if size <= self.max_bytes:
            lru[key] = frame
            self.total_bytes += size
            while self.total_bytes > self.max_bytes:
                _old, dropped = lru.popitem(last=False)
                self.total_bytes -= len(dropped)
                self.evictions += 1
        return frame

    def housekeeping(self, now: float) -> None:
        """Eviction is inline (byte budget enforced on every insert); nothing is time-based."""
        return None


class StrategyEventSink:
    """``EventSubscriber`` of one ACTIVE session; every delivery is a HI frame on that session."""

    def __init__(self, hub: NorthboundHub, session: NbSession) -> None:
        assert session.ctx is not None and session.strategy_id is not None
        self.hub = hub
        self.session = session
        self.subscriber_id = f"nb:{session.strategy_id}:{session.session_id}"
        self._ctx = session.ctx
        self._sid = session.strategy_id
        self._codec = session.codec
        self._streams: dict[str, StreamState] = {}
        self.replaying: list[str] = []
        self.detached = False
        self._last: tuple[str, int, bytes] | None = None

    # ---- EventSubscriber protocol

    @property
    def ctx(self) -> CallerContext:
        return self._ctx

    def can_see(self, ev: StoredEvent) -> bool:
        return self._ctx.can_see_owner(ev.owner_strategy_id)

    def stream(self, account_id: str) -> StreamState:
        st = self._streams.get(account_id)
        if st is None:
            st = self._streams[account_id] = StreamState()
        return st

    def is_live(self, account_id: str) -> bool:
        st = self._streams.get(account_id)
        return st is not None and st.mode == "LIVE"

    def frame_for(self, ev: StoredEvent) -> bytes:
        # One-entry memo: the replay sizes a frame (pre-send byte budget) right before delivering it, which must not
        # encode twice even when the frame is too large for the shared cache.
        last = self._last
        if last is not None and last[0] == ev.account_id and last[1] == ev.seq:
            return last[2]
        frame = self.hub.frame_encoder.frame_for(ev, self._codec)
        self._last = (ev.account_id, ev.seq, frame)
        return frame

    def frame_size(self, ev: StoredEvent) -> int:
        return len(self.frame_for(ev))

    def deliver(self, ev: StoredEvent) -> bool:
        """Enqueue one event frame on HI. ``False`` always comes with the session already closing (closed peer,
        ``event_too_large``, HI overflow → ``slow_consumer``, encoding failure → ``internal_error``)."""
        s = self.session
        if s.closed:
            return False
        try:
            frame = self.frame_for(ev)
        except Exception:
            log.exception("event frame encoding failed (account event seq=%d)", ev.seq)
            self.hub.close_internal(s)
            return False
        if len(frame) > s.client_max_frame_bytes:
            self.hub.close_event_too_large(s, ev.account_id, ev.seq)
            return False
        replay = not self.is_live(ev.account_id)
        if not s.send(frame, Prio.HI):
            self.hub.close_slow_consumer(s)
            return False
        self.hub.metrics.inc("nb_replay_events_total" if replay else "nb_events_sent_total")
        return True

    def deliver_marker(self, kind: Literal["replay_done", "resync"], account_id: str, seq: int) -> None:
        s = self.session
        if kind == "replay_done":
            # Read in the same synchronous step as the bus read ``head`` (HI barrier, D13).
            owner_head = self.hub.service.owner_head(account_id, self._sid)
            s.send_msg(MSG_REPLAY_DONE, acc=account_id, seq=seq, p=w.ReplayDoneP(owner_head=owner_head))
        else:
            self.hub.metrics.inc("nb_gap_resync_total", kind="retention")
            s.send_msg(MSG_RESYNC, acc=account_id, seq=seq)

    def on_detach(self, reason: str) -> None:
        self.detached = True
        # A session that is already closing (event_too_large, HI overflow, peer gone) is not counted again.
        if reason == "overflow" and not self.session.closed:
            self.hub.close_slow_consumer(self.session)

    async def wait_capacity(self) -> None:
        """Replay flow control: wait until the HI backlog is below ``replay_hi_watermark_bytes`` (always yields)."""
        try:
            await self.session.peer.wait_hi_below(self.hub.nb_cfg.session.replay_hi_watermark_bytes)
        except SessionClosed:
            await asyncio.sleep(0)

    # ---- hb heads (LIVE accounts only)

    def owner_heads(self) -> dict[str, int]:
        svc = self.hub.service
        return {acc: svc.owner_head(acc, self._sid) for acc in self.session.accounts if self.is_live(acc)}

    def account_heads(self) -> dict[str, int]:
        svc = self.hub.service
        return {acc: svc.event_cursor(acc).head for acc in self.session.accounts if self.is_live(acc)}


class EventDelivery:
    """Hub-side D13 logic: same-turn attach of every account at ``hello_ack``, replay pump, detach on close."""

    def __init__(self, hub: NorthboundHub) -> None:
        self.hub = hub

    @staticmethod
    def resync_kind(n: int, head: int, client_epoch: str, server_epoch: str) -> ResyncKind | None:
        """Epoch/cursor table for ``N`` not in ``{-1, 0}``: the reason for ``resync{head+1}``, ``None`` = resume
        from ``N``. A foreign epoch takes precedence over ``N > head`` (the cursor is meaningless there)."""
        if n == -2:
            return "stale_epoch"
        if client_epoch == "" or client_epoch != server_epoch:
            return "epoch"
        if n > head:
            return "ahead"
        return None

    def attach_all(self, s: NbSession) -> None:
        """Synchronous (no await): decide and ``begin_attach`` every negotiated account in the hello_ack turn."""
        hub = self.hub
        svc = hub.service
        assert s.ctx is not None
        sink = StrategyEventSink(hub, s)
        s.sink = sink
        epoch = svc.seq_epoch
        for acc in s.accounts:
            n = s.last_seq_map.get(acc, -1)
            try:
                if n in (-1, 0):
                    # -1: live only (replay_done{head}); 0: earliest of the current epoch whatever E says
                    # (resync{retention_low} first when the bound is above 1).
                    state = svc.attach_event_subscriber_sync(s.ctx, sink, acc, n)
                else:
                    head = svc.event_cursor(acc).head
                    kind = self.resync_kind(n, head, s.seq_epoch, epoch)
                    if kind is not None:
                        s.ctx.check_account(acc)
                        hub.metrics.inc("nb_gap_resync_total", kind=kind)
                        s.send_msg(MSG_RESYNC, acc=acc, seq=head + 1)
                        state = svc.attach_event_subscriber_sync(s.ctx, sink, acc, -1)
                    else:
                        state = svc.attach_event_subscriber_sync(s.ctx, sink, acc, n)
            except GatewayError as exc:
                log.warning("event attach for session %s account failed: %s", s.session_id, exc.code)
                continue
            if state == "replaying":
                sink.replaying.append(acc)
        if sink.replaying:
            s.track(asyncio.get_running_loop().create_task(self._pump(s, sink), name=f"nb-replay-{s.session_id}"))

    async def _pump(self, s: NbSession, sink: StrategyEventSink) -> None:
        """The session's single replay task: one batch (``<= 500`` rows, ``replay_batch_max_bytes`` checked before
        sending) per replaying account in turn, each followed by ``wait_capacity()``."""
        svc = self.hub.service
        max_bytes = self.hub.nb_cfg.session.replay_batch_max_bytes
        try:
            while sink.replaying and not s.closed:
                for acc in list(sink.replaying):
                    if s.closed:
                        return
                    state = await svc.continue_event_replay(
                        sink, acc, max_batches=1, max_bytes=max_bytes, frame_size=sink.frame_size
                    )
                    if state != "replaying":
                        sink.replaying.remove(acc)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("event replay pump failed for session %s", s.session_id)
            self.hub.close_internal(s)

    def detach(self, s: NbSession) -> None:
        sink = s.sink
        if isinstance(sink, StrategyEventSink) and not sink.detached:
            sink.detached = True
            self.hub.service.detach_event_subscriber(sink, reason="closed")

    def hb_payload(self, s: NbSession) -> w.HbServer:
        sink = s.sink
        if not isinstance(sink, StrategyEventSink):
            return w.HbServer(owner_heads={}, account_heads={} if s.observe_all else None)
        return w.HbServer(
            owner_heads=sink.owner_heads(),
            account_heads=sink.account_heads() if s.observe_all else None,
        )

    def on_client_hb(self, s: NbSession, p: msgspec.Raw | msgspec.UnsetType | None, codec: str) -> None:
        """Client ``hb{last_seq_map?}`` → gauge ``nb_client_lag_events{strategy}`` (metrics only, D18/D22).

        Lag = sum over the session's LIVE accounts reported with a cursor ``N >= 0`` of ``max(0, H - N)``, where
        ``H`` is the highest seq the client can have processed: the account head for ``observe_all`` sessions,
        otherwise the strategy's own last seq. A malformed or cursor-less ``hb`` leaves the gauge unchanged."""
        sink = s.sink
        if not isinstance(p, msgspec.Raw) or not isinstance(sink, StrategyEventSink) or s.strategy_id is None:
            return
        try:
            if codec == CODEC_JSON:
                hb = msgspec.json.decode(p, type=w.HbClient, strict=True)
            else:
                hb = msgspec.msgpack.decode(p, type=w.HbClient, strict=True)
        except (msgspec.ValidationError, msgspec.DecodeError):
            return
        if not hb.last_seq_map:
            return
        svc = self.hub.service
        lag = 0
        for acc, n in hb.last_seq_map.items():
            if n < 0 or acc not in s.accounts or not sink.is_live(acc):
                continue
            head = svc.event_cursor(acc).head if s.observe_all else svc.owner_head(acc, s.strategy_id)
            lag += max(0, head - n)
        self.hub.metrics.set_gauge("nb_client_lag_events", lag, strategy=s.strategy_id)
