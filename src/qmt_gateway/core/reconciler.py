"""Reconciliation loop: register barrier, D1..D7 table, GRACE, incremental short-circuit, EOD (§7.9, §7.11)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from functools import partial
from typing import Any

import msgspec

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import (
    E_DEADLINE_EXCEEDED,
    E_EOD_EXPIRED,
    E_NOT_DELIVERED,
    E_QMT_EXCEPTION,
    E_RECON_NOT_FOUND_EOD,
    JOURNAL_DEADLINE,
    JOURNAL_DISPATCHING,
    JOURNAL_DONE_ERR,
    JOURNAL_DROPPED_STALE,
    JOURNAL_RECEIVED,
    JOURNAL_STALE,
)
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.agent_manager import AgentLink, AgentManager
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import AllocationEngine
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.event_bus import EventBus
from qmt_gateway.core.oms import OMS, broker_order_digest
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.core.strategy_registry import StrategyRegistry
from qmt_gateway.domain.accounts import AccountRef, AccountRouter
from qmt_gateway.domain.broker_tag import parse_tag
from qmt_gateway.domain.enums import AccountReadiness, AccountType, CancelState, OrderState, StateSource
from qmt_gateway.domain.models import ObsKey, Order, order_rem_qty
from qmt_gateway.domain.state_machine import clean_sysid
from qmt_gateway.domain.symbols import normalize_exchange
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO, DispatchStatusDTO, DispatchStatusEntryDTO
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo

log = logging.getLogger("qmt_gateway.core.reconciler")
RECON_BATCH_SIZE: int = 500
DISPATCH_STATUS_CHUNK_SIZE: int = 2000
ONLY_TAGS_CHUNK_SIZE: int = 1000
UNCANCELLABLE_PROBE_RETRY_S: float = 3.0
UNCANCELLABLE_PROBE_MAX_ATTEMPTS: int = 2


@dataclass(frozen=True, slots=True)
class ReconResult:
    account_id: str
    trigger: str
    query_seq: int
    total_orders_seen: int
    changed_orders: int
    total_trades_seen: int
    new_trades: int
    result: str


def _chunks(items: Sequence[Any], size: int) -> list[Sequence[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def _parse_hhmm_minutes(text: str) -> int:
    hh, mm = text.split(":")
    return int(hh) * 60 + int(mm)


class Reconciler:
    """Drives T1..T7 reconciliation, persistent GRACE windows, EOD finalization, and day rollover."""

    def __init__(
        self,
        config: GatewayConfig,
        router: AccountRouter,
        db: Database,
        repo: GatewayRepo,
        bus: EventBus,
        oms: OMS,
        agents: AgentManager,
        cache: AccountCache,
        quotes: QuoteHub,
        alerts: AlertSink,
        *,
        clock: Clock | None = None,
    ) -> None:
        self.config = config
        self.router = router
        self.db = db
        self.repo = repo
        self.bus = bus
        self.oms = oms
        self.agents = agents
        self.cache = cache
        self.quotes = quotes
        self.alerts = alerts
        self._clock = clock or SystemClock()
        self.allocation: AllocationEngine | None = None
        self.strategy_registry: StrategyRegistry | None = None
        self.calendar: TradingCalendar | None = None
        self._on_eod_complete: Callable[[], Any] | None = None
        self._last_alloc_snap_mono: dict[str, float] = {}
        self._alloc_snap_inflight: set[str] = set()
        self.reconciled_accounts: set[str] = set()

        self._query_seq: int = 0
        self._account_locks: dict[str, asyncio.Lock] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._broker_probe_inflight: set[int] = set()
        self._last_periodic_mono: float = self._clock.mono()
        self._last_grace_mono: dict[str, float] = {}
        self._last_grace_miss_us: dict[int, int] = {}
        self._deferred_stuck_alerted: set[int] = set()
        self._last_eod_day: str | None = None
        self._pending_eod_passed_alert_day: str | None = None
        self._last_rollover_day: str = self._clock.trading_day()
        self._last_checkpoint_mono: float = self._clock.mono()

        self.runs_total: dict[tuple[str, str], int] = {}
        self.last_changed_items: int = 0
        self.last_query_params: list[dict[str, Any]] = []
        self._prev_credit_debts: dict[str, tuple[Any, ...]] = {}

        self._trading_windows: list[tuple[int, int]] = []
        for rng in config.recon.trading_hours:
            s_part, e_part = rng.split("-")
            self._trading_windows.append((_parse_hhmm_minutes(s_part), _parse_hhmm_minutes(e_part)))
        self._eod_minutes = _parse_hhmm_minutes(config.recon.eod_time)
        self._rollover_minutes = _parse_hhmm_minutes(config.recon.day_rollover_time)
        init_dt = self._clock.now_dt()
        if init_dt.hour * 60 + init_dt.minute >= self._eod_minutes:
            self._last_eod_day = init_dt.strftime("%Y%m%d")
        # Lambda (not a bound method) so a patched ``request_order_probe`` is honoured.
        oms.bind_cancel_verifier(spawn=self._spawn, probe=lambda uid: self.request_order_probe(uid))

    def bind_allocation(
        self,
        allocation: AllocationEngine,
        strategy_registry: StrategyRegistry,
        calendar: TradingCalendar,
    ) -> None:
        self.allocation = allocation
        self.strategy_registry = strategy_registry
        self.calendar = calendar

    def _eod_cutoff_us(self, day_dt: date) -> int:
        hh, mm = divmod(self._eod_minutes, 60)
        cutoff = datetime(day_dt.year, day_dt.month, day_dt.day, hh, mm, 0, tzinfo=self._clock.tz)
        return int(cutoff.timestamp() * 1_000_000)

    def load_from_db(self) -> None:
        self._query_seq = self.repo.max_obs_qseq()
        dt = self._clock.now_dt()
        today = dt.strftime("%Y%m%d")
        now_mins = dt.hour * 60 + dt.minute
        if now_mins >= self._eod_minutes:
            cutoff_us = self._eod_cutoff_us(dt.date())
            has_pre_eod_open = any(
                o.trading_day < today or o.created_us <= cutoff_us
                for acct in self.router.all_accounts()
                for o in self.oms.open_orders(acct.account_id)
            )
            self._last_eod_day = None if has_pre_eod_open else today
            # N3: defer post-EOD boot warning until first tick() so failed-bind CLI keeps clean stderr
            if self._last_eod_day == today and self._is_eod_backup_day(dt, today):
                self._pending_eod_passed_alert_day = today

    def next_query_seq(self) -> int:
        self._query_seq += 1
        return self._query_seq

    def _spawn(self, coro: Any, name: str) -> asyncio.Task[Any]:
        t = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        return t

    async def on_agent_registered(self, link: AgentLink) -> None:
        """T1 reconciliation for all accounts hosted by a newly registered Agent (with retry backoff)."""
        accts = self.router.accounts_for_agent(link.agent_id)
        for acct in accts:
            self._spawn(self._reconcile_register_with_retry(acct, link), name=f"t1-{acct.account_id}")

    async def _reconcile_register_with_retry(self, acct: AccountRef, link: AgentLink) -> None:
        delay = 1.0
        failures = 0
        while True:
            if self.agents.current_link(acct.agent_id) is not link or link.session.closed:
                return
            try:
                await self.reconcile(acct, "register")
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failures += 1
                log.warning("register recon failed for %s (attempt %d): %s", acct.account_id, failures, exc)
                if failures == 3:
                    self.alerts.emit(
                        "RECON_FAILED",
                        level="ERROR",
                        msg=f"register recon failed 3 times for {acct.account_id}: {exc}",
                        data={"account_id": acct.account_id},
                    )
                await asyncio.sleep(delay)
                delay = min(30.0, delay * 2.0)

    def request_agent_recon(self, agent_id: str, trigger: str) -> None:
        for acct in self.router.accounts_for_agent(agent_id):
            self._spawn(self._safe_reconcile(acct, trigger), name=f"recon-{trigger}-{acct.account_id}")

    def request_place_timeout_probe(self, order: Order) -> None:
        """T7: lightweight sys.dispatch_status probe on place_order RPC timeout."""
        self._spawn(self._probe_single_order(order.order_uid), name=f"t7-probe-{order.order_uid}")

    def request_order_probe(self, order_uid: int) -> None:
        """P0-1: probe a sysid-known order at the broker after an uncancellable cancel failure."""
        if order_uid in self._broker_probe_inflight:
            return
        self._broker_probe_inflight.add(order_uid)
        task = self._spawn(self._probe_order_at_broker_attempts(order_uid), name=f"cancel-probe-{order_uid}")

        def _done(_t: asyncio.Task[Any]) -> None:
            self._broker_probe_inflight.discard(order_uid)

        task.add_done_callback(_done)

    async def _probe_order_at_broker_attempts(self, order_uid: int) -> None:
        for attempt in range(UNCANCELLABLE_PROBE_MAX_ATTEMPTS):
            if attempt:
                await asyncio.sleep(UNCANCELLABLE_PROBE_RETRY_S)
            try:
                done = await self._probe_order_at_broker(order_uid)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("cancel probe attempt %d for order %d failed: %s", attempt + 1, order_uid, exc)
                done = False
            if done:
                return

    async def _probe_order_at_broker(self, order_uid: int) -> bool:
        """Return True when no further probing is needed (terminal, unknown, or no sysid)."""
        o = self.oms.get_or_load(order_uid)
        if o is None or o.is_terminal or not o.broker_order_id:
            return True
        acct = self.router.get(o.account_id)
        lock = self._account_locks.setdefault(acct.account_id, asyncio.Lock())
        async with lock:
            link = self.agents.current_link(acct.agent_id)
            if link is None or link.session.closed:
                return True
            sysids = [o.broker_order_id]
            qo: dict[str, Any] = {**link.p_acc(acct), "only_sysids": sysids}
            qt: dict[str, Any] = {**link.p_acc(acct), "only_sysids": sysids}
            self.last_query_params.append({"trigger": "cancel_probe", "method": "query_orders", "params": qo})
            if len(self.last_query_params) > 64:
                del self.last_query_params[:32]
            timeouts = self.config.agent_listen.rpc_timeouts_ms
            try:
                orders_resp = await link.rpc.call("query_orders", qo, timeout_s=timeouts.timeout_s("query_orders"))
                trades_resp = await link.rpc.call("query_trades", qt, timeout_s=timeouts.timeout_s("query_trades"))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("cancel probe for order %d failed: %s", order_uid, exc)
                return False
            if self.agents.current_link(acct.agent_id) is not link:
                return False
            want = o.broker_order_id

            def _same(sysid: str | None, exch: str | None) -> bool:
                return clean_sysid(sysid) == want and (normalize_exchange(exch) or o.exchange) == o.exchange

            raw_orders = [
                b
                for b in (msgspec.convert(x, BrokerOrderDTO, strict=False) for x in orders_resp.get("orders", []))
                if _same(b.order_sys_id, b.exchange)
            ]
            raw_trades = [
                t
                for t in (msgspec.convert(x, BrokerTradeDTO, strict=False) for x in trades_resp.get("trades", []))
                if _same(t.order_sys_id, t.exchange)
            ]
            obs = ObsKey(link.instance_gen, int(orders_resp.get("aseq_at", link.ingest_last)), self.next_query_seq())
            with UnitOfWork(self.db) as uow:
                for t in raw_trades:
                    self.oms.ingest_trade(uow, acct, t, "RECON")
                for b in raw_orders:
                    self.oms.ingest_order(uow, acct, b, obs, "RECON")
        fresh = self.oms.get_or_load(order_uid)
        return fresh is None or fresh.is_terminal

    async def _probe_single_order(self, order_uid: int) -> None:
        o = self.oms.get_or_load(order_uid)
        if o is None or o.is_terminal or o.broker_order_id is not None:
            return
        acct = self.router.get(o.account_id)
        link = self.agents.current_link(acct.agent_id)
        if link is None:
            return
        try:
            raw_js = await link.rpc.call("sys.dispatch_status", {"keys": [o.broker_tag]}, timeout_s=1.0)
            js = msgspec.convert(raw_js, DispatchStatusDTO, strict=False)
        except Exception:
            return
        obs = ObsKey(link.instance_gen, int(raw_js.get("aseq_at", link.ingest_last)), self.next_query_seq())
        with UnitOfWork(self.db) as uow:
            fresh = self.oms.reload_in_uow(uow, order_uid)
            if fresh is not None and not fresh.is_terminal and fresh.broker_order_id is None:
                self._decide_dangling(uow, acct, fresh, js, link, obs)

    async def _safe_reconcile(self, acct: AccountRef, trigger: str) -> None:
        try:
            await self.reconcile(acct, trigger)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("recon %s failed for %s: %s", trigger, acct.account_id, exc)

    def _grace_orders(self, account_id: str, *, uow: UnitOfWork | None = None) -> list[Order]:
        return [
            o
            for o in self.oms.open_orders(account_id, uow=uow)
            if o.broker_order_id is None and o.recon_flag == "GRACE"
        ]

    async def _fetch_dispatch_status_chunked(
        self,
        link: AgentLink,
        keys: list[str],
    ) -> DispatchStatusDTO:
        """Query sys.dispatch_status in <=2000-key chunks and merge results (Opus P1-4)."""
        timeout_s = self.config.agent_listen.rpc_timeouts_ms.timeout_s("default")
        merged_entries: dict[str, DispatchStatusEntryDTO] = {}
        max_evicted = 0
        instance_id = link.instance_id
        boot_us = 0
        first = True
        for chunk in _chunks(keys, DISPATCH_STATUS_CHUNK_SIZE):
            raw_js = await link.rpc.call(
                "sys.dispatch_status",
                {"keys": list(chunk)},
                timeout_s=timeout_s,
            )
            dto = msgspec.convert(raw_js, DispatchStatusDTO, strict=False)
            if first:
                instance_id = dto.instance_id
                boot_us = dto.boot_us
                first = False
            if dto.evicted > max_evicted:
                max_evicted = dto.evicted
            merged_entries.update(dto.entries)
        return DispatchStatusDTO(
            instance_id=instance_id,
            evicted=max_evicted,
            boot_us=boot_us,
            entries=merged_entries,
        )

    async def _query_orders_trades_chunked(
        self,
        link: AgentLink,
        acct: AccountRef,
        trigger: str,
        *,
        only_tags: list[str] | None,
    ) -> tuple[list[BrokerOrderDTO], list[BrokerTradeDTO], int]:
        """Query orders & trades, chunking only_tags in <=1000-tag batches (Opus P1-4)."""
        qo_timeout = self.config.agent_listen.rpc_timeouts_ms.timeout_s("query_orders")
        qt_timeout = self.config.agent_listen.rpc_timeouts_ms.timeout_s("query_trades")
        if only_tags is None:
            qo_params = {**link.p_acc(acct)}
            qt_params = {**link.p_acc(acct)}
            self.last_query_params.append({"trigger": trigger, "method": "query_orders", "params": qo_params})
            if len(self.last_query_params) > 64:
                del self.last_query_params[:32]
            orders_resp = await link.rpc.call("query_orders", qo_params, timeout_s=qo_timeout)
            trades_resp = await link.rpc.call("query_trades", qt_params, timeout_s=qt_timeout)
            aseq_at = int(orders_resp.get("aseq_at", 0))
            raw_orders = [msgspec.convert(x, BrokerOrderDTO, strict=False) for x in orders_resp.get("orders", [])]
            raw_trades = [msgspec.convert(x, BrokerTradeDTO, strict=False) for x in trades_resp.get("trades", [])]
            return raw_orders, raw_trades, aseq_at

        raw_orders = []
        raw_trades = []
        first_aseq_at: int | None = None
        for tag_chunk in _chunks(only_tags, ONLY_TAGS_CHUNK_SIZE):
            chunk_list = list(tag_chunk)
            qo_params_c: dict[str, Any] = {**link.p_acc(acct), "only_tags": chunk_list}
            qt_params_c: dict[str, Any] = {**link.p_acc(acct), "only_tags": chunk_list}
            self.last_query_params.append({"trigger": trigger, "method": "query_orders", "params": qo_params_c})
            if len(self.last_query_params) > 64:
                del self.last_query_params[:32]
            orders_resp = await link.rpc.call("query_orders", qo_params_c, timeout_s=qo_timeout)
            trades_resp = await link.rpc.call("query_trades", qt_params_c, timeout_s=qt_timeout)
            if first_aseq_at is None:
                first_aseq_at = int(orders_resp.get("aseq_at", 0))
            raw_orders.extend(
                msgspec.convert(x, BrokerOrderDTO, strict=False) for x in orders_resp.get("orders", [])
            )
            raw_trades.extend(
                msgspec.convert(x, BrokerTradeDTO, strict=False) for x in trades_resp.get("trades", [])
            )
        return raw_orders, raw_trades, (first_aseq_at or 0)

    async def reconcile(
        self,
        acct: AccountRef,
        trigger: str,
        *,
        eod_cutoff_us: int | None = None,
    ) -> ReconResult:
        """Execute §7.9.3 full or grace reconciliation for one account."""
        lock = self._account_locks.setdefault(acct.account_id, asyncio.Lock())
        async with lock:
            return await self._reconcile_locked(acct, trigger, eod_cutoff_us=eod_cutoff_us)

    async def _reconcile_locked(
        self,
        acct: AccountRef,
        trigger: str,
        *,
        eod_cutoff_us: int | None = None,
    ) -> ReconResult:
        started_us = self._clock.now_us()
        link = self.agents.link_for(acct)
        full = trigger != "grace"

        dangling = [
            o
            for o in self.oms.open_orders(acct.account_id)
            if o.broker_order_id is None
            and o.state in (OrderState.SUBMITTING, OrderState.SUBMITTED, OrderState.UNKNOWN)
        ]

        js: DispatchStatusDTO | None = None
        if dangling:
            js = await self._fetch_dispatch_status_chunked(link, [o.broker_tag for o in dangling])

        only_tags: list[str] | None = None
        if not full:
            grace_tags = [o.broker_tag for o in self._grace_orders(acct.account_id)]
            if not grace_tags:
                return ReconResult(acct.account_id, trigger, self._query_seq, 0, 0, 0, 0, "SKIPPED")
            only_tags = grace_tags

        raw_orders, raw_trades, aseq_at = await self._query_orders_trades_chunked(
            link, acct, trigger, only_tags=only_tags
        )

        qseq = self.next_query_seq()
        obs = ObsKey(link.instance_gen, aseq_at, qseq)
        today = self._clock.trading_day()

        # O(1) incremental short-circuit (§7.9.3)
        new_trades: list[BrokerTradeDTO] = []
        for t in raw_trades:
            tday = t.trade_date if (t.trade_date and len(t.trade_date) == 8) else today
            exch = normalize_exchange(t.exchange) or "NA"
            sysid = clean_sysid(t.order_sys_id) or ""
            tkey = (acct.account_id, tday, exch, t.trade_id, sysid)
            if tkey not in self.oms.seen_trades:
                new_trades.append(t)

        chg_orders: list[BrokerOrderDTO] = []
        for b in raw_orders:
            b_sysid = clean_sysid(b.order_sys_id)
            if b_sysid is None:
                chg_orders.append(b)
                continue
            tday = b.insert_date if (b.insert_date and len(b.insert_date) == 8) else today
            exch = normalize_exchange(b.exchange) or "NA"
            okey = (acct.account_id, tday, exch, b_sysid)
            if self.oms.order_digests.get(okey) != broker_order_digest(b):
                chg_orders.append(b)

        self.last_changed_items = len(new_trades) + len(chg_orders)
        matched_uids: set[int] = set()

        for batch in _chunks(new_trades, RECON_BATCH_SIZE):
            with UnitOfWork(self.db) as uow:
                for t in batch:
                    self.oms.ingest_trade(uow, acct, t, "RECON")
            await asyncio.sleep(0)

        for batch in _chunks(chg_orders, RECON_BATCH_SIZE):
            with UnitOfWork(self.db) as uow:
                for b in batch:
                    self.oms.ingest_order(uow, acct, b, obs, "RECON", matched_uids=matched_uids)
            await asyncio.sleep(0)

        # Final reconciliation UoW: tag floor, dangling decisions, GRACE progression, missing check, EOD
        with UnitOfWork(self.db) as uow:
            if full:
                self._raise_tag_floor(uow, raw_orders)
            just_entered_grace: set[int] = set()
            for o in dangling:
                if o.order_uid in matched_uids:
                    continue
                fresh = self.oms.reload_in_uow(uow, o.order_uid)
                if fresh is not None and fresh.broker_order_id is None and not fresh.is_terminal:
                    entered = self._decide_dangling(uow, acct, fresh, js, link, obs)
                    if entered:
                        just_entered_grace.add(fresh.order_uid)
            if just_entered_grace:
                self._last_grace_mono[acct.account_id] = self._clock.mono()
            self._advance_grace(
                uow,
                acct,
                js,
                link,
                obs,
                trigger=trigger,
                matched_uids=matched_uids,
                skip_uids=just_entered_grace,
            )
            if full:
                self._flag_missing_known(uow, acct, raw_orders)
                # Finalize prior-day non-terminal orders on any successful full recon (§7.11 N-N1)
                self._finalize_prior_days(uow, acct, today, raw_orders=raw_orders)
            if trigger == "eod":
                self._eod_finalize(uow, acct, today, cutoff_us=eod_cutoff_us, raw_orders=raw_orders)
            self.repo.insert_recon_run(
                uow,
                account_id=acct.account_id,
                trigger=trigger,
                query_seq=qseq,
                started_us=started_us,
                finished_us=self._clock.now_us(),
                result="OK",
                stats={
                    "total_orders": len(raw_orders),
                    "changed_orders": len(chg_orders),
                    "total_trades": len(raw_trades),
                    "new_trades": len(new_trades),
                },
            )

        if full:
            try:
                await self.cache.refresh(acct, link_epoch=link.link_epoch, instance_id=link.instance_id)
                if acct.account_type is AccountType.CREDIT:
                    # X1: capture real T1/T2 + compacts + cash sandwich for ALL CREDIT accounts (incl. DISABLED/no-gate)
                    await self._record_credit_sandwich_t2(
                        acct,
                        link=link,
                        t1_orders=raw_orders,
                        t1_trades=raw_trades,
                        t1_us=started_us,
                    )
                self._run_alloc_post_snapshot_checks(
                    acct, today, raw_orders=raw_orders, raw_trades=raw_trades
                )
            except Exception as exc:
                log.warning("cache refresh failed during recon for %s: %s", acct.account_id, exc)

        # Discard stale recon tail if link was replaced mid-reconciliation (§7.9.3)
        if self.agents.current_link(acct.agent_id) is not link:
            self.runs_total[(trigger, "STALE")] = self.runs_total.get((trigger, "STALE"), 0) + 1
            return ReconResult(
                acct.account_id,
                trigger,
                qseq,
                len(raw_orders),
                len(chg_orders),
                len(raw_trades),
                len(new_trades),
                "STALE",
            )

        if full:
            self.reconciled_accounts.add(acct.account_id)

        if trigger == "register":
            target_state = AccountReadiness.DEGRADED if link.degraded else AccountReadiness.READY
            # READY hook, ahead of flush_deferred_cancels_for_account: verify SENT cancels inherited from a
            # previous process now that the broker's real order states are synced (D15).
            try:
                self.oms.verify_sent_cancels(acct.account_id)
            except Exception:
                log.exception("SENT cancel verification failed for %s", acct.account_id)
            self.agents.set_account_state(acct.account_id, target_state, reason="register_recon_ok")
            try:
                await self.quotes.sync_after_ready(link.agent_id)
            except Exception as exc:
                log.warning("quote sync_after_ready failed for %s: %s", link.agent_id, exc)
                self.alerts.emit(
                    "QUOTE_SYNC_FAILED",
                    level="WARNING",
                    msg=f"quote sync failed after ready for {link.agent_id}: {exc}",
                    data={"agent_id": link.agent_id, "account_id": acct.account_id},
                )

        self.runs_total[(trigger, "OK")] = self.runs_total.get((trigger, "OK"), 0) + 1
        return ReconResult(
            acct.account_id, trigger, qseq, len(raw_orders), len(chg_orders), len(raw_trades), len(new_trades), "OK"
        )

    def _raise_tag_floor(self, uow: UnitOfWork, broker_orders: list[BrokerOrderDTO]) -> None:
        """Raise tag_alloc counter above max broker-observed tag for this node/day (§6.6)."""
        max_by_day: dict[str, int] = {}
        prefix = self.config.orders.broker_tag_prefix
        node_id = self.config.node_id
        for b in broker_orders:
            parsed = parse_tag(b.remark, prefix, node_id=node_id)
            if parsed is None:
                continue
            day_str = parsed.trading_date.strftime("%Y%m%d")
            if parsed.counter > max_by_day.get(day_str, 0):
                max_by_day[day_str] = parsed.counter
        for day_str, max_c in max_by_day.items():
            self.repo.raise_tag_floor(uow, node_id, day_str, max_c + 1)

    def _decide_dangling(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        o: Order,
        js: DispatchStatusDTO | None,
        link: AgentLink,
        obs: ObsKey,
    ) -> bool:
        """Apply §7.9.4 D1..D7 decision table to an unclaimed non-terminal order. Returns True if entered GRACE."""
        if o.recon_flag == "GRACE" or o.state is OrderState.UNKNOWN:
            return False  # Already in GRACE or UNKNOWN

        same = o.agent_instance_id == link.instance_id
        entry = js.entries.get(o.broker_tag) if js is not None else None
        evicted = js.evicted if js is not None else 1
        now_us = self._clock.now_us()

        # D1: same instance, not in journal, evicted == 0 -> provably never executed
        if same and entry is None and evicted == 0:
            self._reject_dangling(uow, o, E_NOT_DELIVERED, "not found in same-instance dispatch journal")
            return False
        # D2: STALE / DROPPED_STALE
        if same and entry is not None and entry.state in (JOURNAL_STALE, JOURNAL_DROPPED_STALE):
            self._reject_dangling(uow, o, E_NOT_DELIVERED, f"agent journal state={entry.state}")
            return False
        # D3: DEADLINE
        if same and entry is not None and entry.state == JOURNAL_DEADLINE:
            self._reject_dangling(uow, o, E_DEADLINE_EXCEEDED, entry.err_msg or "agent TTL exceeded")
            return False
        # D4: DONE_ERR
        if same and entry is not None and entry.state == JOURNAL_DONE_ERR:
            self._reject_dangling(
                uow,
                o,
                entry.err_code or E_QMT_EXCEPTION,
                entry.err_msg or "passorder failed on agent",
            )
            return False
        # D5: RECEIVED / DISPATCHING -> keep waiting, do NOT enter grace; schedule 1s re-probe
        if same and entry is not None and entry.state in (JOURNAL_RECEIVED, JOURNAL_DISPATCHING):
            uid = o.order_uid
            uow.after_commit_io(lambda: self._schedule_delayed_probe(uid, 1.0))
            return False

        # D6 (same & DONE_OK) or D7 (not same or evicted > 0) -> enter persistent GRACE (§7.9.5)
        n = o.evolve()
        n.recon_flag = "GRACE"
        n.grace_enter_gen = obs.instance_gen
        n.grace_enter_aseq = obs.aseq
        base_us = max(now_us, o.dispatched_us or o.sent_us or now_us)
        n.grace_deadline_us = base_us + self.config.recon.grace_ms * 1000
        n.grace_misses = 0
        n.updated_us = now_us
        self.oms._commit_order_change(uow, o, n, emit_update=False)
        uow.after_commit_state(partial(self._last_grace_miss_us.__setitem__, n.order_uid, now_us))
        return True

    def _reject_dangling(self, uow: UnitOfWork, old: Order, code: str, msg: str) -> None:
        now_us = self._clock.now_us()
        n = old.evolve()
        n.set_state(OrderState.REJECTED, StateSource.GATEWAY, now_us=now_us)
        n.reject_code = code
        n.reject_msg = msg
        n.recon_flag = None
        n.unproven_qty = 0
        n.unproven_reason = None
        n.version = old.version + 1
        n.updated_us = now_us
        self.oms._commit_order_change(uow, old, n, emit_update=True)

    def _schedule_delayed_probe(self, order_uid: int, delay_s: float) -> None:
        async def _later() -> None:
            await asyncio.sleep(delay_s)
            await self._probe_single_order(order_uid)

        self._spawn(_later(), name=f"d5-probe-{order_uid}")

    def _advance_grace(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        js: DispatchStatusDTO | None,
        link: AgentLink,
        obs: ObsKey,
        *,
        trigger: str = "grace",
        matched_uids: set[int] | None = None,
        skip_uids: set[int] | None = None,
    ) -> None:
        """Advance persistent GRACE counters and promote to UNKNOWN only when all 4 gates hold (§7.9.5)."""
        now_us = self._clock.now_us()
        min_interval_us = self.config.recon.requery_ms * 1000
        for o in list(self._grace_orders(acct.account_id, uow=uow)):
            if skip_uids is not None and o.order_uid in skip_uids:
                continue
            fresh = self.oms.reload_in_uow(uow, o.order_uid)
            if fresh is None or fresh.is_terminal or fresh.broker_order_id is not None or fresh.recon_flag != "GRACE":
                continue

            # Opus P1-2: broker returned this order by tag (e.g. status 48/49 with sysid="0") -> clear GRACE!
            if matched_uids is not None and fresh.order_uid in matched_uids:
                n_hit = fresh.evolve()
                n_hit.recon_flag = None
                n_hit.grace_misses = 0
                n_hit.grace_deadline_us = None
                n_hit.grace_enter_gen = None
                n_hit.grace_enter_aseq = None
                n_hit.updated_us = now_us
                self.oms._commit_order_change(uow, fresh, n_hit, emit_update=False)
                continue

            # Only count miss on explicit T3 grace trigger or once >= requery_ms has elapsed (Opus P1-2)
            if fresh.grace_enter_gen is not None and fresh.grace_enter_aseq is not None:
                last_miss_us = self._last_grace_miss_us.get(fresh.order_uid, fresh.updated_us)
                if trigger != "grace" and (now_us - last_miss_us) < min_interval_us:
                    continue

                entry_pair = (fresh.grace_enter_gen, fresh.grace_enter_aseq)
                cur_pair = (obs.instance_gen, obs.aseq)
                n = fresh.evolve()
                n.grace_misses = fresh.grace_misses + 1
                n.updated_us = now_us

                same = fresh.agent_instance_id == link.instance_id
                j_entry = js.entries.get(fresh.broker_tag) if js is not None else None
                still_in_flight = (
                    same
                    and j_entry is not None
                    and j_entry.state in (JOURNAL_RECEIVED, JOURNAL_DISPATCHING)
                )

                cond1 = (fresh.grace_deadline_us is not None) and (now_us >= fresh.grace_deadline_us)
                cond2 = n.grace_misses >= self.config.recon.confirm_queries
                cond3 = not still_in_flight
                cond4 = cur_pair >= entry_pair

                if cond1 and cond2 and cond3 and cond4:
                    n.set_state(OrderState.UNKNOWN, StateSource.GATEWAY, now_us=now_us)
                    n.recon_flag = "NOT_FOUND"
                    n.version = fresh.version + 1
                    self.oms._commit_order_change(uow, fresh, n, emit_update=True)
                    uid = n.order_uid
                    uow.after_commit_io(
                        partial(
                            self.alerts.emit,
                            "ORDER_UNKNOWN",
                            level="ERROR",
                            msg=f"order {uid} not found at broker after grace period -> UNKNOWN",
                            data={"order_uid": uid, "account_id": acct.account_id},
                        )
                    )
                else:
                    self.oms._commit_order_change(uow, fresh, n, emit_update=False)
                uow.after_commit_state(partial(self._last_grace_miss_us.__setitem__, fresh.order_uid, now_us))

    def _flag_missing_known(self, uow: UnitOfWork, acct: AccountRef, raw_orders: list[BrokerOrderDTO]) -> None:
        seen_sysids: set[tuple[str, str]] = set()
        for b in raw_orders:
            sid = clean_sysid(b.order_sys_id)
            exch = normalize_exchange(b.exchange) or "NA"
            if sid is not None:
                seen_sysids.add((exch, sid))
        today = self._clock.trading_day()
        for o in self.oms.open_orders(acct.account_id, uow=uow):
            if o.trading_day != today or o.broker_order_id is None:
                continue
            if (o.exchange, o.broker_order_id) not in seen_sysids and o.recon_flag != "SUSPECT":
                n = o.evolve()
                n.recon_flag = "SUSPECT"
                n.updated_us = self._clock.now_us()
                self.oms._commit_order_change(uow, o, n, emit_update=False)
                uow.after_commit_io(
                    partial(
                        self.alerts.emit,
                        "ORDER_SUSPECT",
                        msg=f"known order {n.order_uid} missing from broker query_orders",
                        data={"order_uid": n.order_uid},
                    )
                )

    def _raw_orders_seen_with_vol(
        self,
        raw_orders: list[BrokerOrderDTO] | None,
        *,
        default_day: str,
    ) -> tuple[set[tuple[str, str, str]], set[str]]:
        """Extract orders returned by this full query WITH an explicit ``traded_volume`` (incl. 0, §4.2).

        Keys broker sysids by ``(order_day, exchange, sysid)`` because exchange order IDs repeat across days.
        """
        sysids: set[tuple[str, str, str]] = set()
        tags: set[str] = set()
        if not raw_orders:
            return sysids, tags
        prefix = self.config.orders.broker_tag_prefix
        for b in raw_orders:
            if b.traded_volume is None:
                continue
            sid = clean_sysid(b.order_sys_id)
            exch = normalize_exchange(b.exchange) or "NA"
            order_day = b.insert_date if (b.insert_date and len(b.insert_date) == 8) else default_day
            if sid is not None:
                sysids.add((order_day, exch, sid))
            parsed = parse_tag(b.remark, prefix)
            if parsed is not None:
                tags.add(parsed.raw)
        return sysids, tags

    def _finalize_prior_days(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        today: str,
        *,
        raw_orders: list[BrokerOrderDTO] | None = None,
    ) -> None:
        """Finalize any non-terminal orders from prior trading days on successful full recon (§7.11)."""
        now_us = self._clock.now_us()
        seen_sysids, seen_tags = self._raw_orders_seen_with_vol(raw_orders, default_day=today)
        for o in list(self.oms.open_orders(acct.account_id, uow=uow)):
            if o.trading_day < today:
                seen = (
                    (o.broker_order_id is not None and (o.trading_day, o.exchange, o.broker_order_id) in seen_sysids)
                    or (o.broker_tag in seen_tags)
                )
                self._expire_order_eod(uow, o, now_us, seen_with_vol=seen)

    def _eod_finalize(
        self,
        uow: UnitOfWork,
        acct: AccountRef,
        today: str,
        *,
        cutoff_us: int | None = None,
        raw_orders: list[BrokerOrderDTO] | None = None,
    ) -> None:
        """T4 EOD finalization (executed ONLY when full query succeeded, §7.11)."""
        now_us = self._clock.now_us()
        seen_sysids, seen_tags = self._raw_orders_seen_with_vol(raw_orders, default_day=today)
        for o in list(self.oms.open_orders(acct.account_id, uow=uow)):
            if o.trading_day < today or (
                o.trading_day == today and (cutoff_us is None or o.created_us <= cutoff_us)
            ):
                seen = (
                    (o.broker_order_id is not None and (o.trading_day, o.exchange, o.broker_order_id) in seen_sysids)
                    or (o.broker_tag in seen_tags)
                )
                self._expire_order_eod(uow, o, now_us, seen_with_vol=seen)
        orphans = self.repo.count_orphan_trades(acct.account_id, today)
        if orphans > 0:
            uow.after_commit_io(
                partial(
                    self.alerts.emit,
                    "ORPHAN_TRADE_EOD",
                    level="ERROR",
                    msg=f"{orphans} orphan trade(s) remain at EOD on {acct.account_id}",
                    data={"account_id": acct.account_id, "count": orphans},
                )
            )

    def _expire_order_eod(
        self,
        uow: UnitOfWork,
        old: Order,
        now_us: int,
        *,
        seen_with_vol: bool = False,
    ) -> None:
        n = old.evolve()
        code = E_RECON_NOT_FOUND_EOD if old.state is OrderState.UNKNOWN else E_EOD_EXPIRED
        n.set_state(OrderState.EXPIRED, StateSource.GATEWAY, now_us=now_us)
        n.reject_code = code
        n.reject_msg = "expired at end-of-day reconciliation"
        # §4.2 rows 4-5: only cleared if this full raw query returned the order with explicit traded_volume
        if old.state is not OrderState.UNKNOWN and seen_with_vol:
            n.unproven_qty = 0
            n.unproven_reason = None
        else:
            rem = order_rem_qty(n)
            n.unproven_qty = rem
            n.unproven_reason = "EXPIRED_UNSEEN" if rem > 0 else None
        n.version = old.version + 1
        n.updated_us = now_us
        self.oms._commit_order_change(uow, old, n, emit_update=True)

    # ---- Scheduled Ticker Checks (T2, T3, T4, Rollover, WAL Checkpoint) ----

    def _run_alloc_post_snapshot_checks(
        self,
        acct: AccountRef,
        today: str,
        *,
        raw_orders: list[BrokerOrderDTO] | None = None,
        raw_trades: list[BrokerTradeDTO] | None = None,
    ) -> None:
        """After a complete snapshot refresh on an ACTIVE shared account: rollover, drift, and CREDIT checks."""
        if self.allocation is None or self.strategy_registry is None:
            return
        aa = self.strategy_registry.generation.alloc_accounts.get(acct.account_id)
        if aa is None or aa.state != "ACTIVE":
            return
        phys_snap = self.cache.build_physical_snapshot(acct.account_id)
        if phys_snap is None:
            return
        self._last_alloc_snap_mono[acct.account_id] = self._clock.mono()
        # §7.2: only advance account_day when today is a confirmed trading day AND fresh full snapshot obtained
        if aa.account_day < today and self.calendar is not None and self.calendar.is_trading_day(today) is True:
            try:
                self.allocation.rollover_account_day(acct.account_id, new_day=today, snap=phys_snap)
                self.strategy_registry.load_from_db(raise_on_shared_mismatch=False)
            except Exception as exc:
                log.warning("allocation rollover failed for %s: %s", acct.account_id, exc)
        try:
            self.allocation.evaluate_drift(acct.account_id, phys_snap)
        except Exception as exc:
            log.warning("allocation drift evaluation failed for %s: %s", acct.account_id, exc)
        if aa.account_type == "CREDIT":
            try:
                self._run_credit_post_snapshot_checks(
                    acct, today=today, raw_orders=raw_orders or [], raw_trades=raw_trades or []
                )
            except Exception as exc:
                log.warning("credit post-snapshot checks failed for %s: %s", acct.account_id, exc)

    def _run_credit_post_snapshot_checks(
        self,
        acct: AccountRef,
        *,
        today: str,
        raw_orders: list[BrokerOrderDTO],
        raw_trades: list[BrokerTradeDTO],
    ) -> None:
        """Run shared-CREDIT external activity, SLO, DEBT_DRIFT, and QUOTA_DRIFT checks (ACTIVE CREDIT only)."""
        from qmt_gateway.core.credit_allocation import (
            derive_credit_unassigned,
            load_acknowledged_credit_externals,
            load_credit_gate,
            record_credit_block_in_uow,
        )
        from qmt_gateway.core.credit_snapshot import (
            _CREDIT_SLO_OPS,
            _contains_forced_liq_marker,
            compute_own_cash_e4,
            detect_credit_external_signals,
        )

        aid = acct.account_id
        gate = load_credit_gate(self.db.conn, aid)
        if gate is None or not gate.caps.credit_enabled:
            return
        now_us = self._clock.now_us()
        link = self.agents.current_link(acct.agent_id)
        t1_dig, t2_dig, t2_us, flow_cutoff_us, flow_gap = self.cache.get_credit_sandwich_evidence(aid)
        snap_res = self.cache.build_credit_snapshot(
            acct,
            caps=gate.caps,
            expected_link_epoch=link.link_epoch if link is not None else None,
            expected_instance_id=link.instance_id if link is not None else None,
            t1_digest=t1_dig,
            t2_digest=t2_dig,
            t2_us=t2_us,
            flow_cutoff_us=flow_cutoff_us,
            flow_gap=flow_gap,
        )
        # E3: run SA-4 single-flight fact projector FIRST on VALID snapshot so legitimate newly opened (27)
        # and repaid/closed (31/32) contracts are projected BEFORE external-signal & DEBT_DRIFT checks.
        # Isolated in its own try/except (R1 H1) so a projection error NEVER skips security/drift checks.
        if snap_res.ready and snap_res.snapshot is not None and self.strategy_registry is not None:
            aa_c = self.strategy_registry.generation.alloc_accounts.get(aid)
            if aa_c is not None and aa_c.state == "ACTIVE":
                try:
                    from qmt_gateway.core.credit_facts import project_credit_facts_for_account

                    project_credit_facts_for_account(
                        self.db,
                        account_id=aid,
                        today=today,
                        snap=snap_res.snapshot,
                        schedule=aa_c.fee_schedule,
                        oms=self.oms,
                        now_us=now_us,
                    )
                except Exception as exc:
                    log.warning("credit fact projection failed for %s: %s", aid, exc)
        cur_asset, cur_debts_ev, _req_us, _deg, _bad, _ph = self.cache.credit_snapshot_inputs(aid)
        cur_debts = tuple(ev.debt for ev in cur_debts_ev)
        prev_debts = self._prev_credit_debts.get(aid, ())
        known_tags = frozenset(o.broker_tag for o in self.oms.orders.values() if o.account_id == aid and o.broker_tag)
        ack_order_ids, ack_trade_ids = load_acknowledged_credit_externals(self.db.conn, aid, today)
        eff_orders = [
            o
            for o in raw_orders
            if (clean_sysid(o.order_sys_id) or "") not in ack_order_ids
            or (o.broker_op_type if o.broker_op_type is not None else o.op_type) in _CREDIT_SLO_OPS
            or _contains_forced_liq_marker(o.op_name, o.cancel_info, o.remark) is not None
        ]
        eff_trades = [
            t
            for t in raw_trades
            if t.trade_id not in ack_trade_ids
            or (t.broker_op_type if t.broker_op_type is not None else t.op_type) in _CREDIT_SLO_OPS
            or _contains_forced_liq_marker(t.op_name, t.remark) is not None
        ]
        known_open_ids = frozenset(
            str(r[0])
            for r in self.db.conn.execute(
                "SELECT contract_key FROM alloc_fin_contract WHERE account_id = ?",
                (aid,),
            ).fetchall()
        )
        known_closed_ids = frozenset(
            str(r[0])
            for r in self.db.conn.execute(
                "SELECT contract_key FROM alloc_fin_contract WHERE account_id = ? AND state = 'CLOSED'",
                (aid,),
            ).fetchall()
        )
        signals = detect_credit_external_signals(
            aid,
            orders=eff_orders,
            trades=eff_trades,
            known_broker_tags=known_tags,
            prev_debts=prev_debts,
            cur_debts=cur_debts,
            known_open_fact_ids=known_open_ids,
            known_close_or_renew_ids=known_closed_ids,
            asset=cur_asset,
        )
        all_signals = list(snap_res.signals) + list(signals)

        blocks_to_write: list[tuple[str, str, str, str, str]] = []
        for sig in all_signals:
            if sig.kind == "SLO_DEBT_PRESENT":
                blocks_to_write.append(("SLO_PRESENT", "*", "MANUAL", '["TRADE"]', f"slo:{now_us}"))
            elif sig.kind == "FORCED_LIQUIDATION":
                blocks_to_write.append(
                    ("FORCED_LIQUIDATION", "*", "MANUAL", '["TRADE","TRANSFER_OUT","LIMIT_IN"]', f"fliq:{now_us}")
                )
            elif sig.kind in (
                "EXTERNAL_CREDIT_ACTIVITY",
                "NET_ZERO_DEBT_SWAP",
                "UNEXPLAINED_CONTRACT_DISAPPEARANCE",
            ):
                blocks_to_write.append(("EXTERNAL_ACTIVITY", "*", "MANUAL", '["TRADE"]', f"ext:{sig.kind}:{now_us}"))

        if snap_res.ready and snap_res.snapshot is not None:
            snap = snap_res.snapshot
            self._prev_credit_debts[aid] = snap.debts
            own_rows = self.db.conn.execute(
                "SELECT cash_e4, fin_limit_e4 FROM alloc_owners WHERE account_id = ?",
                (aid,),
            ).fetchall()
            proj_open = {
                str(r[0])
                for r in self.db.conn.execute(
                    "SELECT contract_key FROM alloc_fin_contract WHERE account_id = ? AND state <> 'CLOSED'",
                    (aid,),
                ).fetchall()
            }
            u_view = derive_credit_unassigned(
                own_cash_e4=compute_own_cash_e4(snap.asset, gate.caps, now_us=now_us),
                owner_cash_e4s=[int(r[0]) for r in own_rows],
                fin_quota_max_e4=snap.asset.fin_quota_max_e4,
                owner_limit_e4s=[int(r[1]) for r in own_rows],
                external_contracts=(),
                broker_open_compact_ids=snap.open_compact_ids,
                projected_open_compact_ids=proj_open,
            )
            if u_view.missing_broker_contracts:
                blocks_to_write.append(
                    (
                        "DEBT_DRIFT",
                        "*",
                        "MANUAL",
                        '["TRADE"]',
                        f"missing:{','.join(u_view.missing_broker_contracts)}",
                    )
                )
            if u_view.u_limit_e4 is not None and u_view.u_limit_e4 < 0:
                blocks_to_write.append(
                    ("QUOTA_DRIFT", "*", "TRANSIENT", '["LIMIT_IN","27"]', f"u_limit:{u_view.u_limit_e4}")
                )

        if blocks_to_write:
            with UnitOfWork(self.db) as uow:
                for reason, scope_key, severity, ops_json, ev_key in blocks_to_write:
                    record_credit_block_in_uow(
                        uow,
                        account_id=aid,
                        reason=reason,
                        scope_key=scope_key,
                        severity=severity,
                        blocked_ops_json=ops_json,
                        evidence_key=ev_key,
                        actor="system:reconciler",
                        ts_us=now_us,
                    )

    async def _refresh_alloc_snapshot(self, acct: AccountRef) -> None:
        """Periodic snapshot refresh + post-snapshot drift/rollover for an ACTIVE shared account (§6.1)."""
        aid = acct.account_id
        if aid in self._alloc_snap_inflight:
            return
        self._alloc_snap_inflight.add(aid)
        try:
            async with self._account_locks.setdefault(aid, asyncio.Lock()):
                if self.agents.account_state(aid) is not AccountReadiness.READY:
                    return
                link = self.agents.current_link(acct.agent_id)
                if link is None or link.session.closed:
                    return
                t1_orders: list[BrokerOrderDTO] = []
                t1_trades: list[BrokerTradeDTO] = []
                t1_us = self._clock.now_us()
                if acct.account_type is AccountType.CREDIT:
                    t1_orders, t1_trades, _ = await self._query_orders_trades_chunked(
                        link, acct, "credit_t1", only_tags=None
                    )
                await self.cache.refresh(acct, link_epoch=link.link_epoch, instance_id=link.instance_id)
                if acct.account_type is AccountType.CREDIT:
                    await self._record_credit_sandwich_t2(
                        acct,
                        link=link,
                        t1_orders=t1_orders,
                        t1_trades=t1_trades,
                        t1_us=t1_us,
                    )
                self._run_alloc_post_snapshot_checks(
                    acct, self._clock.trading_day(), raw_orders=t1_orders, raw_trades=t1_trades
                )
        except Exception as exc:
            log.warning("shared-account snapshot refresh failed for %s: %s", aid, exc)
        finally:
            self._alloc_snap_inflight.discard(aid)

    def _is_credit_shared_enabled(self, account_id: str) -> bool:
        from qmt_gateway.core.credit_allocation import load_credit_gate

        gate = load_credit_gate(self.db.conn, account_id)
        return gate is not None and gate.caps.credit_enabled

    async def _record_credit_sandwich_t2(
        self,
        acct: AccountRef,
        *,
        link: AgentLink,
        t1_orders: list[BrokerOrderDTO],
        t1_trades: list[BrokerTradeDTO],
        t1_us: int,
    ) -> None:
        """Capture real T2 orders+trades+compacts+cash digest for ALL CREDIT accounts (X1, C1, SA-2).

        - Uninitialized / DISABLED / no-gate CREDIT accounts: record evidence & cutoff in memory ONLY
          (never writes ``alloc_credit_gate`` or ``alloc_credit_block``; unblocks preflight liveness!).
        - Active gated CREDIT accounts (``credit_enabled=true``): monotonically advance ``flow_wm_json``
          and ``snapshot_key`` ONLY on VALID matched sandwich under ``flow_mode='snapshot_diff'``.
        """
        import json as _json

        from qmt_gateway.core.account_cache import compute_credit_sandwich_digest, compute_credit_snapshot_key
        from qmt_gateway.core.credit_allocation import load_credit_gate, record_credit_block_in_uow
        from qmt_gateway.core.strategy_registry import canonical_json

        aid = acct.account_id
        asset1, debts1, req_start_us, degraded1, bad_rows1, placeholder1 = self.cache.credit_snapshot_inputs(aid)
        snap1_complete = (
            asset1 is not None
            and req_start_us > 0
            and not degraded1
            and bad_rows1 == 0
            and not placeholder1
            and t1_us <= req_start_us
        )

        t1_dig = compute_credit_sandwich_digest(t1_orders, t1_trades, asset=asset1, debts=debts1)
        t2_orders, t2_trades, _ = await self._query_orders_trades_chunked(
            link, acct, "credit_t2", only_tags=None
        )
        asset2, debts2, t2_acc_ok = await self.cache.query_credit_t2_account_raw(acct)
        t2_us = self._clock.now_us()
        t2_dig = compute_credit_sandwich_digest(
            t2_orders,
            t2_trades,
            asset=asset2 if t2_acc_ok else None,
            debts=debts2 if t2_acc_ok else None,
        )
        matched = snap1_complete and t2_acc_ok and (t1_dig == t2_dig) and (req_start_us <= t2_us)

        gate = load_credit_gate(self.db.conn, aid)
        if gate is None or not gate.caps.credit_enabled:
            # X1: memory-only sandwich evidence for DISABLED / uninitialized CREDIT accounts (preflight!)
            self.cache.record_credit_sandwich_evidence(
                aid,
                t1_digest=t1_dig,
                t2_digest=t2_dig,
                t1_us=t1_us,
                t2_us=t2_us,
                flow_cutoff_us=t2_us if matched else None,
                flow_gap=not matched,
                link_epoch=link.link_epoch,
                instance_id=link.instance_id,
            )
            return

        # Active gated CREDIT account: check existing monotonic flow watermark
        prev_cutoff_us: int | None = None
        wm_row = self.db.conn.execute(
            "SELECT flow_wm_json FROM alloc_credit_gate WHERE account_id = ?",
            (aid,),
        ).fetchone()
        if wm_row is not None and wm_row[0]:
            try:
                wm_obj = _json.loads(str(wm_row[0]))
                raw_cut = wm_obj.get("cutoff_us") if isinstance(wm_obj, dict) else None
                if isinstance(raw_cut, int) and not isinstance(raw_cut, bool):
                    prev_cutoff_us = raw_cut
            except Exception:
                prev_cutoff_us = None

        flow_mode = gate.caps.active_flow_mode(t2_us)
        if not matched:
            self.cache.record_credit_sandwich_evidence(
                aid,
                t1_digest=t1_dig,
                t2_digest=t2_dig,
                t1_us=t1_us,
                t2_us=t2_us,
                flow_cutoff_us=prev_cutoff_us,
                flow_gap=(not snap1_complete or not t2_acc_ok),
                link_epoch=link.link_epoch,
                instance_id=link.instance_id,
            )
            return

        if flow_mode != "snapshot_diff":
            self.cache.record_credit_sandwich_evidence(
                aid,
                t1_digest=t1_dig,
                t2_digest=t2_dig,
                t1_us=t1_us,
                t2_us=t2_us,
                flow_cutoff_us=prev_cutoff_us,
                flow_gap=prev_cutoff_us is None or prev_cutoff_us < t2_us,
                link_epoch=link.link_epoch,
                instance_id=link.instance_id,
            )
            return

        # Monotonicity guard: NEVER move cutoff_us backwards
        if prev_cutoff_us is not None and t2_us < prev_cutoff_us:
            self.cache.record_credit_sandwich_evidence(
                aid,
                t1_digest=t1_dig,
                t2_digest=t2_dig,
                t1_us=t1_us,
                t2_us=t2_us,
                flow_cutoff_us=prev_cutoff_us,
                flow_gap=True,
                link_epoch=link.link_epoch,
                instance_id=link.instance_id,
            )
            with UnitOfWork(self.db) as uow:
                record_credit_block_in_uow(
                    uow,
                    account_id=aid,
                    reason="FLOW_GAP",
                    scope_key="*",
                    severity="TRANSIENT",
                    blocked_ops_json='["TRADE"]',
                    evidence_key=f"cutoff_regression:{t2_us}<{prev_cutoff_us}",
                    actor="system:reconciler",
                    ts_us=self._clock.now_us(),
                )
            return

        self.cache.record_credit_sandwich_evidence(
            aid,
            t1_digest=t1_dig,
            t2_digest=t2_dig,
            t1_us=t1_us,
            t2_us=t2_us,
            flow_cutoff_us=t2_us,
            flow_gap=False,
            link_epoch=link.link_epoch,
            instance_id=link.instance_id,
        )
        snap_res = self.cache.build_credit_snapshot(
            acct,
            caps=gate.caps,
            expected_link_epoch=link.link_epoch,
            expected_instance_id=link.instance_id,
            t1_digest=t1_dig,
            t2_digest=t2_dig,
            t2_us=t2_us,
            flow_cutoff_us=t2_us,
            flow_gap=False,
        )
        if snap_res.ready:
            wm_payload = {
                "mode": "snapshot_diff",
                "cutoff_us": t2_us,
                "caps_version": gate.caps_version,
                "streams": {
                    "orders_trades": t2_us,
                    "compacts": req_start_us,
                    "cash": None,
                },
            }
            new_snap_key = compute_credit_snapshot_key(t2_dig, req_start_us, link.link_epoch, link.instance_id)
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE alloc_credit_gate SET flow_wm_json = ?, snapshot_key = ? "
                    "WHERE account_id = ? AND caps_version = ?",
                    (canonical_json(wm_payload), new_snap_key, aid, gate.caps_version),
                )

    def _in_trading_hours(self) -> bool:
        dt = self._clock.now_dt()
        mins = dt.hour * 60 + dt.minute
        return any(s <= mins <= e for s, e in self._trading_windows)

    def bind_eod_backup_hook(self, fn: Callable[[], Any]) -> None:
        """Bind a non-blocking callback invoked after EOD reconciliation completes (§5.3, B11a)."""
        self._on_eod_complete = fn

    def _is_eod_backup_day(self, dt: Any, today: str) -> bool:
        """N3: Only run EOD auto-backup on trading days (skip weekends/confirmed holidays)."""
        if self.calendar is not None:
            is_td = self.calendar.is_trading_day(today)
            if is_td is not None:
                return is_td
        return int(dt.weekday()) < 5

    async def run_eod(self, *, scheduled: bool = False) -> None:
        """Run T4 EOD reconciliation across all accounts with offline guard (N-N1)."""
        cutoff_us = self._eod_cutoff_us(self._clock.trading_date()) if scheduled else None
        for acct in self.router.all_accounts():
            readiness = self.agents.account_state(acct.account_id)
            if readiness is not AccountReadiness.READY:
                self.alerts.emit(
                    "EOD_RECON_SKIPPED_OFFLINE",
                    level="WARNING",
                    msg=f"EOD recon skipped for {acct.account_id} (state={readiness.value})",
                    data={"account_id": acct.account_id, "state": readiness.value},
                )
                continue
            try:
                await self.reconcile(acct, "eod", eod_cutoff_us=cutoff_us)
            except Exception as exc:
                self.alerts.emit(
                    "EOD_RECON_SKIPPED_OFFLINE",
                    level="ERROR",
                    msg=f"EOD recon failed for {acct.account_id}: {exc}",
                    data={"account_id": acct.account_id},
                )
        if self._on_eod_complete is not None:
            dt = self._clock.now_dt()
            today = dt.strftime("%Y%m%d")
            if self._is_eod_backup_day(dt, today):
                try:
                    self._on_eod_complete()
                except Exception:
                    log.exception("EOD post-hook (auto-backup) failed")

    async def run_day_rollover(self) -> None:
        """Day rollover: rotate risk day, shrink hot caches, prune retained events, TRUNCATE WAL (§7.11)."""
        new_today = self._clock.trading_day()
        self._last_rollover_day = new_today
        self.oms.clear_day_caches(new_today)
        cutoff_date = self._clock.trading_date() - timedelta(days=self.config.database.event_retention_days)
        cutoff_day = cutoff_date.strftime("%Y%m%d")
        await self.bus.prune_before_trading_day(cutoff_day, batch_size=5000)
        self.db.checkpoint("TRUNCATE")

    def tick(self) -> None:
        now_m = self._clock.mono()
        dt = self._clock.now_dt()
        today = dt.strftime("%Y%m%d")
        now_mins = dt.hour * 60 + dt.minute

        if self._pending_eod_passed_alert_day is not None:
            passed_day = self._pending_eod_passed_alert_day
            self._pending_eod_passed_alert_day = None
            self.alerts.emit(
                "EOD_WINDOW_PASSED_ON_BOOT",
                level="WARNING",
                msg=(
                    f"gateway started after EOD time ({self.config.recon.eod_time}) on {passed_day}; "
                    "scheduled EOD reconciliation and auto-backup will not run automatically today"
                ),
                data={"trading_day": passed_day, "eod_time": self.config.recon.eod_time},
            )

        # 1 s cancel maintenance: failed reverts, DEFERRED retry, SENT verification (D15)
        try:
            self.oms.cancel_tick()
        except Exception:
            log.exception("cancel maintenance tick failed")

        # T3: GRACE follow-up queries every requery_ms
        req_s = self.config.recon.requery_ms / 1000.0
        for acct in self.router.all_accounts():
            if self.agents.account_state(acct.account_id) not in (AccountReadiness.READY, AccountReadiness.DEGRADED):
                continue
            if self._grace_orders(acct.account_id):
                last_g = self._last_grace_mono.get(acct.account_id, -1e9)
                if (now_m - last_g) >= req_s:
                    self._last_grace_mono[acct.account_id] = now_m
                    self._spawn(self._safe_reconcile(acct, "grace"), name=f"t3-grace-{acct.account_id}")

        # Shared-account snapshot refresh & drift confirmation every snapshot_refresh_s (§6.1, B4-01)
        if self.allocation is not None and self.strategy_registry is not None:
            alloc_accts = self.strategy_registry.generation.alloc_accounts
            for acct in self.router.all_accounts():
                aa = alloc_accts.get(acct.account_id)
                if aa is None or aa.state != "ACTIVE":
                    continue
                if self.agents.account_state(acct.account_id) is not AccountReadiness.READY:
                    continue
                if acct.account_id in self._alloc_snap_inflight:
                    continue
                refresh_s = float(aa.config.snapshot_refresh_s)
                last_s = self._last_alloc_snap_mono.get(acct.account_id, -1e9)
                if (now_m - last_s) >= refresh_s:
                    self._last_alloc_snap_mono[acct.account_id] = now_m
                    self._spawn(self._refresh_alloc_snapshot(acct), name=f"alloc-snap-{acct.account_id}")

        # T2: Periodic reconciliation during trading hours
        if self._in_trading_hours() and (now_m - self._last_periodic_mono) >= self.config.recon.periodic_s:
            self._last_periodic_mono = now_m
            for acct in self.router.all_accounts():
                if self.agents.account_state(acct.account_id) is AccountReadiness.READY:
                    self._spawn(self._safe_reconcile(acct, "periodic"), name=f"t2-per-{acct.account_id}")

        # T4: EOD reconciliation (defer if any account is actively in register RECONCILING)
        if now_mins >= self._eod_minutes and self._last_eod_day != today:
            any_reconciling = any(
                self.agents.account_state(a.account_id) is AccountReadiness.RECONCILING
                for a in self.router.all_accounts()
            )
            if not any_reconciling:
                self._last_eod_day = today
                self._spawn(self.run_eod(scheduled=True), name=f"t4-eod-{today}")

        # Day rollover
        if today != self._last_rollover_day and now_mins >= self._rollover_minutes:
            self._last_rollover_day = today
            self._spawn(self.run_day_rollover(), name=f"rollover-{today}")

        # Alert if any DEFERRED cancel remains stuck on a READY/DEGRADED account (Opus P0-4)
        now_us = self._clock.now_us()
        stuck_us = max(30_000, self.config.recon.grace_ms) * 1000
        active_deferred: set[int] = set()
        for o in self.oms.open_orders():
            if o.cancel_state is CancelState.DEFERRED:
                active_deferred.add(o.order_uid)
                if (
                    o.order_uid not in self._deferred_stuck_alerted
                    and (now_us - o.updated_us) >= stuck_us
                    and self.agents.account_state(o.account_id)
                    in (AccountReadiness.READY, AccountReadiness.DEGRADED)
                ):
                    self._deferred_stuck_alerted.add(o.order_uid)
                    self.alerts.emit(
                        "CANCEL_DEFERRED_STUCK",
                        level="WARNING",
                        msg=f"order {o.order_uid} cancel stuck in DEFERRED for >{stuck_us // 1_000_000}s",
                        data={"order_uid": o.order_uid, "account_id": o.account_id},
                    )
        self._deferred_stuck_alerted &= active_deferred

        # Idle WAL PASSIVE checkpoint every 60s
        if (now_m - self._last_checkpoint_mono) >= 60.0:
            self._last_checkpoint_mono = now_m
            try:
                self.db.checkpoint("PASSIVE")
            except Exception:
                log.exception("periodic WAL checkpoint failed")

    async def shutdown(self) -> None:
        if self._tasks:
            for t in list(self._tasks):
                t.cancel()
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
            self._tasks.clear()
