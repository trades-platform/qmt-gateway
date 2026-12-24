"""Quote fan-out and account-status projection (design D14, D16, D18, D20; doc §9 and §20.9 "行情与账户状态").

``NbQuoteFanout`` is the hub's single ``QuoteSink``. QuoteHub calls :meth:`NbQuoteFanout.on_quote` once per LVC
update; the fan-out filters by its own ``symbol -> sessions`` index (only what each session subscribed through it),
encodes the ``quote`` frame once per codec and queues it LO under the merge key ``q:<symbol>``. Subscriptions are owned
by the session (``ctx.caller_id = "strategy:<sid>:<session_id>"``) and changed only under ``session.quote_lock``:

* subscribe: ``LEVEL_2`` rejected → normalize/de-duplicate → quota reservation (``max_quote_symbols`` over subscribed ∪
  in-flight reservations) → lock → facade ``subscribe_quotes(..., rollback_failed=True)`` → index; a subscribe that
  completes after the session closed is released again;
* unsubscribe: lock → remove from the index → ``drop_lo(q:*)`` → local release (``unsubscribe_quotes``) → response
  (the upstream unsubscribe runs later from QuoteHub's ``tick()`` after the linger);
* close: index removal + synchronous ``release_quote_caller``.

``AccountStatusProjector`` keeps the latest value of every account with a hub-monotonic ``state_ver`` (never the wall
clock). A single consumer task of ``account_status_changes()`` and a periodic full re-read every
``account_status_reconcile_s`` re-read ``accounts_overview`` (notification contents are never trusted). ``tick()`` sends
each session at most one HI ``account_status`` per account whose ``state_ver`` advanced past the session's ``sent_ver``,
and every ``account_status_refresh_s`` it resends the current value of all of the session's accounts.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from qmt_gateway.constants import (
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_UNSUPPORTED_QUOTE_LEVEL,
    MSG_ACCOUNT_STATUS,
    MSG_QUOTE,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.enums import AccountReadiness, AccountType, QuoteLevel
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol.codec import encode_envelope
from qmt_gateway.transport.spi import Prio

if TYPE_CHECKING:
    from qmt_gateway.northbound.hub import NorthboundHub

log = logging.getLogger("qmt_gateway.northbound.fanout")

QUOTE_KEY_PREFIX = "q:"
# Reserved for K-line pushes (Issue #10): ``t="bar"`` merged under ``b:<period>:<symbol>``; unused in this release.
RESERVED_BAR_MSG_TYPE = "bar"
RESERVED_BAR_KEY_PREFIX = "b:"
# Construction upper bounds (D14): LO memory per session <= lo_max_keys x QUOTE_FRAME_MAX_BYTES.
QUOTE_FRAME_MAX_BYTES = 4096
ACCOUNT_STATUS_FRAME_MAX_BYTES = 1024
QUOTA_REASON = "max_quote_symbols"

# Wraps only the facade call that may reach the Agent (e.g. the RPC layer's ``light`` semaphore, D16).
SouthboundCall = Callable[[Callable[[], Awaitable[Any]]], Awaitable[Any]]

_REFRESH_AT = "qte.status_refresh_at"


def quote_key(symbol: str) -> str:
    return QUOTE_KEY_PREFIX + symbol


def check_level(level: QuoteLevel) -> None:
    """Only ``LEVEL_1`` is served; ``LEVEL_2`` is rejected before any state change or Agent call."""
    if level is not QuoteLevel.LEVEL_1:
        raise GatewayError(E_UNSUPPORTED_QUOTE_LEVEL, "unsupported quote level")


def normalize_symbols(symbols: Iterable[str]) -> list[str]:
    """Canonical, de-duplicated (order kept); an invalid symbol -> ``E_INVALID_PARAM{field:"symbols"}``."""
    out: list[str] = []
    seen: set[str] = set()
    for sym in symbols:
        try:
            canon = normalize_symbol(sym)[0]
        except GatewayError:
            raise GatewayError(E_INVALID_PARAM, "invalid symbol", data={"field": "symbols"}) from None
        if canon not in seen:
            seen.add(canon)
            out.append(canon)
    return out


def encode_quote_frame(snapshot: QuoteSnapshot, codec: str, ts_us: int) -> bytes | None:
    """The LO ``quote`` frame, or ``None`` when it cannot be encoded within ``QUOTE_FRAME_MAX_BYTES``."""
    try:
        frame = encode_envelope(t=MSG_QUOTE, ts_us=ts_us, codec=codec, p=snapshot)
    except Exception:
        return None
    return frame if len(frame) <= QUOTE_FRAME_MAX_BYTES else None


def _empty_subscribe_result() -> w.SubscribeQuotesResultDTO:
    return w.SubscribeQuotesResultDTO(subscribed=[], newly_subscribed=[], failed={})


class QuoteReservation:
    """Quota units of one pending ``subscribe_quotes`` (normalized symbols); :meth:`release` is idempotent."""

    __slots__ = ("_fanout", "_released", "level", "session", "symbols")

    def __init__(self, fanout: NbQuoteFanout, session: NbSession, symbols: tuple[str, ...], level: QuoteLevel) -> None:
        self._fanout = fanout
        self._released = False
        self.session = session
        self.symbols = symbols
        self.level = level

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._fanout._unreserve(self.session, self.symbols)


class NbQuoteFanout:
    """The single hub ``QuoteSink`` plus the per-session subscription lifecycle (D14)."""

    def __init__(self, hub: NorthboundHub) -> None:
        self.hub = hub
        self._index: dict[str, set[NbSession]] = {}
        self._mux_index: dict[str, set[NbSession]] = {}
        self._split_index: dict[str, set[NbSession]] = {}
        # session -> symbol -> number of pending subscribe calls reserving it
        self._reserved: dict[NbSession, dict[str, int]] = {}
        self._attached = False
        self._ctx = CallerContext.internal("nb-quote-fanout", can_trade=False)
        self._coalesced_closed = 0
        self.unsendable_total = 0

    # ---- lifecycle (runtime start/stop, D20 step ④: both facade hooks)

    def attach(self) -> None:
        """Attach the hub ``QuoteSink`` and start the account-status change consumer (idempotent)."""
        if not self._attached:
            self.hub.service.attach_quote_sink(self._ctx, self)
            self._attached = True
        self.hub.status.start()

    def detach(self) -> None:
        self.hub.status.stop()
        if self._attached:
            self._attached = False
            self.hub.service.detach_quote_sink(self)

    # ---- QuoteSink protocol

    def on_quote(self, snapshot: QuoteSnapshot) -> None:
        sym = snapshot.symbol
        mux_sessions = self._mux_index.get(sym)
        has_split = bool(self._split_index.get(sym))
        if not mux_sessions and not has_split:
            return
        try:
            self._fan_out(snapshot, tuple(mux_sessions) if mux_sessions else (), has_split)
        except Exception:
            # Never propagate into QuoteHub's ingest loop (other sinks, the Agent link's frame handler).
            log.exception("northbound quote fan-out failed")

    def _fan_out(
        self,
        snapshot: QuoteSnapshot,
        mux_sessions: tuple[NbSession, ...],
        has_split: bool,
    ) -> None:
        key = quote_key(snapshot.symbol)
        ts_us = self.hub.clock.now_us()
        frames: dict[str, bytes | None] = {}
        sent = 0
        for s in mux_sessions:
            if s.closed:
                continue
            codec = s.codec
            if codec in frames:
                frame = frames[codec]
            else:
                frame = frames[codec] = encode_quote_frame(snapshot, codec, ts_us)
                if frame is None:
                    self._note_unsendable()
            if frame is not None and s.send(frame, Prio.LO, key):
                sent += 1
        if has_split and self.hub.quote_channel is not None:
            if "msgpack" in frames:
                mp_frame = frames["msgpack"]
            else:
                mp_frame = frames["msgpack"] = encode_quote_frame(snapshot, "msgpack", ts_us)
                if mp_frame is None:
                    self._note_unsendable()
            if mp_frame is not None:
                sent += self.hub.quote_channel.publish_quote(snapshot.symbol, mp_frame)
        if sent:
            self.hub.metrics.inc("nb_quotes_sent_total", sent)

    def _note_unsendable(self) -> None:
        self.unsendable_total += 1
        n = self.unsendable_total
        if n & (n - 1) == 0:  # 1, 2, 4, 8, ...: bounded logging under a broken upstream
            log.warning("quote not pushed: frame not encodable within %d bytes (total %d)", QUOTE_FRAME_MAX_BYTES, n)

    def drop(self, symbols: Iterable[str]) -> int:
        """QuoteHub ``1 -> 0`` notification: no session can still be indexed for an unowned symbol (no-op)."""
        return 0

    def close(self) -> None:
        return None

    # ---- index

    def _index_add(self, s: NbSession, symbols: Iterable[str]) -> None:
        target = self._split_index if s.channel_mode == "split" else self._mux_index
        for sym in symbols:
            self._index.setdefault(sym, set()).add(s)
            target.setdefault(sym, set()).add(s)
            s.quote_symbols.add(sym)

    def _index_remove(self, s: NbSession, symbols: Iterable[str]) -> list[str]:
        target = self._split_index if s.channel_mode == "split" else self._mux_index
        removed: list[str] = []
        for sym in symbols:
            peers = self._index.get(sym)
            if peers is not None:
                peers.discard(s)
                if not peers:
                    del self._index[sym]
            tpeers = target.get(sym)
            if tpeers is not None:
                tpeers.discard(s)
                if not tpeers:
                    del target[sym]
            if sym in s.quote_symbols:
                s.quote_symbols.discard(sym)
                removed.append(sym)
        return removed

    def sessions_for(self, symbol: str) -> frozenset[NbSession]:
        return frozenset(self._index.get(symbol, ()))

    # ---- quota (D14 "配额预留", D16)

    def quota_limit(self, s: NbSession) -> int:
        strat = self.hub.strategy_generation().published_strategies.get(s.strategy_id or "")
        return strat.max_quote_symbols if strat is not None else 0

    def quota_used(self, s: NbSession) -> int:
        """Distinct symbols counted against ``max_quote_symbols``: subscribed ∪ reserved by pending subscribes."""
        held = self._reserved.get(s, {})
        return len(s.quote_symbols) + sum(1 for sym in held if sym not in s.quote_symbols)

    def reserve(self, s: NbSession, symbols: Iterable[str], level: QuoteLevel = QuoteLevel.LEVEL_1) -> QuoteReservation:
        """Synchronous admission of one ``subscribe_quotes``: level, normalization and quota (no Agent call).

        Raises ``E_UNSUPPORTED_QUOTE_LEVEL`` / ``E_INVALID_PARAM{field:"symbols"}`` /
        ``E_FORBIDDEN{reason:"max_quote_symbols"}``; existing subscriptions are never touched.
        """
        check_level(level)
        syms = normalize_symbols(symbols)
        held = self._reserved.get(s, {})
        extra = sum(1 for sym in syms if sym not in s.quote_symbols and sym not in held)
        if self.quota_used(s) + extra > self.quota_limit(s):
            raise GatewayError(E_FORBIDDEN, "quote symbol quota exceeded", data={"reason": QUOTA_REASON})
        counts = self._reserved.setdefault(s, {})
        for sym in syms:
            counts[sym] = counts.get(sym, 0) + 1
        return QuoteReservation(self, s, tuple(syms), level)

    def _unreserve(self, s: NbSession, symbols: Iterable[str]) -> None:
        counts = self._reserved.get(s)
        if counts is None:
            return
        for sym in symbols:
            n = counts.get(sym, 0) - 1
            if n > 0:
                counts[sym] = n
            else:
                counts.pop(sym, None)
        if not counts:
            del self._reserved[s]

    # ---- per-session entry points (rpc.py)

    async def subscribe(
        self,
        s: NbSession,
        symbols: Iterable[str],
        level: QuoteLevel = QuoteLevel.LEVEL_1,
        *,
        call: SouthboundCall | None = None,
        reservation: QuoteReservation | None = None,
    ) -> w.SubscribeQuotesResultDTO:
        """``subscribe_quotes``; ``call`` wraps only the facade call (not the wait for the session lock).

        With ``reservation`` (from :meth:`reserve`, e.g. taken by the RPC layer) its symbols and level are used and it
        is released here; the session lock is taken in the caller's task, so requests keep their arrival order.
        """
        res = reservation if reservation is not None else self.reserve(s, symbols, level)
        try:
            async with s.quote_lock:
                return await self._subscribe_locked(s, res, call)
        finally:
            res.release()

    async def _subscribe_locked(
        self, s: NbSession, res: QuoteReservation, call: SouthboundCall | None
    ) -> w.SubscribeQuotesResultDTO:
        ctx = s.ctx
        if s.closed or ctx is None:
            return _empty_subscribe_result()
        svc = self.hub.service
        syms = list(res.symbols)
        level = res.level
        try:
            if call is None:
                out = await svc.subscribe_quotes(ctx, syms, level, prefill=True, rollback_failed=True)
            else:
                out = await call(lambda: svc.subscribe_quotes(ctx, syms, level, prefill=True, rollback_failed=True))
        finally:
            if s.closed:
                # Completed (or failed) after the close already released the owner: nothing may stay held.
                svc.release_quote_caller(ctx)
        if s.closed:
            return _empty_subscribe_result()
        self._index_add(s, out.subscribed)
        if s.channel_mode == "split" and self.hub.quote_channel is not None:
            self.hub.quote_channel.subscribe(s, out.subscribed)
        return w.SubscribeQuotesResultDTO(
            subscribed=list(out.subscribed),
            newly_subscribed=list(out.newly_subscribed),
            failed=dict(out.failed),
        )

    async def unsubscribe(
        self, s: NbSession, symbols: Iterable[str], level: QuoteLevel = QuoteLevel.LEVEL_1
    ) -> w.UnsubscribeQuotesResultDTO:
        """``unsubscribe_quotes``: index → ``drop_lo`` → local release; the response follows (D14 ①–④)."""
        check_level(level)
        syms = normalize_symbols(symbols)
        async with s.quote_lock:
            ctx = s.ctx
            if s.closed or ctx is None:
                return w.UnsubscribeQuotesResultDTO(unsubscribed=[])
            self._index_remove(s, syms)
            if s.channel_mode == "split" and self.hub.quote_channel is not None:
                self.hub.quote_channel.unsubscribe(s, syms)
            s.peer.drop_lo([quote_key(sym) for sym in syms])
            released = await self.hub.service.unsubscribe_quotes(ctx, syms, level)
            return w.UnsubscribeQuotesResultDTO(unsubscribed=list(released))

    def on_session_closed(self, s: NbSession) -> None:
        self._index_remove(s, tuple(s.quote_symbols))
        if self.hub.quote_channel is not None:
            self.hub.quote_channel.on_session_closed(s)
        self._reserved.pop(s, None)
        self._coalesced_closed += self._coalesced_of(s)
        if s.ctx is not None:
            self.hub.service.release_quote_caller(s.ctx)

    # ---- metrics

    @staticmethod
    def _coalesced_of(s: NbSession) -> int:
        try:
            return s.peer.stats().coalesced_total
        except Exception:
            return 0

    def coalesced_total(self) -> int:
        """``nb_quotes_coalesced_total``: LO quote frames replaced by a newer one before being written."""
        return self._coalesced_closed + sum(self._coalesced_of(s) for s in self.hub.active.values() if not s.detached)


@dataclass(slots=True)
class _AccountState:
    readiness: AccountReadiness
    account_type: AccountType
    state_ver: int
    observed_us: int  # display-only (``ts_us``); never used to order states

    def dto(self, account_id: str) -> w.AccountStatusDTO:
        return w.AccountStatusDTO(
            account_id=account_id,
            account_type=self.account_type,
            readiness=self.readiness,
            state_ver=self.state_ver,
            ts_us=self.observed_us,
        )


class AccountStatusProjector:
    """Latest-value projection of account readiness with a hub-monotonic ``state_ver`` (D14 账户状态)."""

    def __init__(self, hub: NorthboundHub) -> None:
        self.hub = hub
        nb = hub.nb_cfg
        self.reconcile_s = float(nb.account_status_reconcile_s)
        self.refresh_s = float(nb.account_status_refresh_s)
        self._state: dict[str, _AccountState] = {}
        self._ctx = CallerContext.internal("nb-account-status", can_trade=False)
        self._consumer: asyncio.Task[None] | None = None
        self._running = False
        self._next_reconcile: float | None = None
        self.notifications = 0
        self.reconciles = 0

    # ---- lifecycle (started/stopped together with the quote sink)

    def start(self) -> None:
        self._running = True
        self._ensure_consumer()

    def stop(self) -> asyncio.Task[None] | None:
        """Stop the change consumer; returns the cancelled task (``hub.stop()`` awaits it) or ``None``."""
        self._running = False
        t, self._consumer = self._consumer, None
        if t is not None and not t.done():
            t.cancel()
            return t
        return None

    def _ensure_consumer(self) -> None:
        t = self._consumer
        if t is not None:
            if not t.done():
                return
            if not t.cancelled() and (exc := t.exception()) is not None:
                log.error("account status change consumer failed; restarting", exc_info=exc)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._consumer = loop.create_task(self._consume(), name="nb-account-status-changes")

    async def _consume(self) -> None:
        async for ev in self.hub.service.account_status_changes():
            self.notifications += 1
            try:
                self.reread((ev.account_id,))
            except Exception:
                log.exception("account status re-read failed")

    # ---- projection

    def reread(self, accounts: Iterable[str] | None = None) -> list[str]:
        """Re-read the current values (all accounts when ``None``); ``state_ver += 1`` for each changed one."""
        want = None if accounts is None else frozenset(accounts)
        now_us = self.hub.clock.now_us()
        changed: list[str] = []
        for info in self.hub.service.accounts_overview(self._ctx):
            acc = info.account_id
            if want is not None and acc not in want:
                continue
            st = self._state.get(acc)
            if st is None:
                self._state[acc] = _AccountState(info.readiness, info.account_type, 1, now_us)
            elif st.readiness != info.readiness or st.account_type != info.account_type:
                st.readiness = info.readiness
                st.account_type = info.account_type
                st.state_ver += 1
                st.observed_us = now_us
            else:
                continue
            changed.append(acc)
        return changed

    def current(self, account_id: str) -> w.AccountStatusDTO | None:
        st = self._state.get(account_id)
        return None if st is None else st.dto(account_id)

    def snapshot(self, accounts: Iterable[str]) -> list[w.AccountStatusDTO]:
        """Current values for ``accounts`` (re-read first); ``get_account_status`` and the post-``hello_ack`` push."""
        accs = sorted(set(accounts))
        self.reread(accs)
        return [st.dto(acc) for acc in accs if (st := self._state.get(acc)) is not None]

    # ---- delivery

    def _send(self, s: NbSession, acc: str, st: _AccountState) -> None:
        if s.send_msg(MSG_ACCOUNT_STATUS, p=st.dto(acc)):
            s.status_sent_ver[acc] = st.state_ver

    def on_session_active(self, s: NbSession) -> None:
        base = s.activated_mono if s.activated_mono is not None else self.hub.clock.mono()
        s.extra[_REFRESH_AT] = base + self.refresh_s
        self.reread(s.accounts)
        for acc in s.accounts:
            st = self._state.get(acc)
            if st is not None:
                self._send(s, acc, st)

    def tick(self, now: float) -> None:
        if self._running:
            self._ensure_consumer()
        if self._next_reconcile is None or now >= self._next_reconcile:
            self._next_reconcile = now + self.reconcile_s
            self.reconciles += 1
            try:
                self.reread()
            except Exception:
                log.exception("account status reconcile failed")  # sending the known state still proceeds
        for s in tuple(self.hub.active.values()):
            if s.closed:
                continue
            refresh_at = s.extra.get(_REFRESH_AT)
            due = isinstance(refresh_at, float) and now >= refresh_at
            for acc in s.accounts:
                st = self._state.get(acc)
                if st is not None and (due or st.state_ver > s.status_sent_ver.get(acc, 0)):
                    self._send(s, acc, st)
            if due:
                assert isinstance(refresh_at, float)
                nxt = refresh_at + self.refresh_s
                s.extra[_REFRESH_AT] = nxt if nxt > now else now + self.refresh_s

    def on_session_closed(self, s: NbSession) -> None:
        s.status_sent_ver.clear()
        s.extra.pop(_REFRESH_AT, None)
