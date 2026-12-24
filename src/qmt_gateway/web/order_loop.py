"""Controlled 1-lot order-and-cancel closed-loop verification manager (§6.3)."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
import logging
import time
from typing import Literal
import uuid

from qmt_gateway.constants import (
    E_BUSY,
    E_FORBIDDEN,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_ORDER_TERMINAL,
    E_QMT_REJECTED,
    E_TIMEOUT,
    E_UNKNOWN_ACCOUNT,
)
from qmt_gateway.core.event_bus import EventRecord, StreamMarker
from qmt_gateway.core.quotes import SnapshotEntry
from qmt_gateway.domain.broker_tag import parse_tag
from qmt_gateway.domain.enums import (
    AccountReadiness,
    AccountType,
    CancelState,
    InstrumentClass,
    OrderBiz,
    OrderState,
    PriceType,
)
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import AckPayload, InstrumentDetail, OrderSnapshot, TradeReport
from qmt_gateway.domain.symbols import classify_symbol, default_tick_e4, normalize_exchange, normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import AccountInfo, GatewayService
from qmt_gateway.web.probes import wait_fresh_quote
from qmt_gateway.web.views import (
    WORKBENCH_CALLER,
    WORKBENCH_STRATEGY_ID,
    ApiError,
    Guard,
    LoopStartReq,
    LoopView,
    PrefillResp,
    StageView,
    TagCheck,
    TagSegments,
)

log = logging.getLogger("qmt_gateway.web.order_loop")

STAGE_ORDER: tuple[str, ...] = (
    "PERSISTED",
    "SUBMITTED",
    "ACCEPTED",
    "TAG_VERIFIED",
    "CANCEL_SENT",
    "CANCELLED",
)

_PROGRESSION_STATES: frozenset[OrderState] = frozenset(
    {
        OrderState.SUBMITTED,
        OrderState.ACCEPTED,
        OrderState.PARTIALLY_FILLED,
        OrderState.CANCEL_PENDING,
        OrderState.FILLED,
    }
)
_POST_SUBMITTED_PROGRESSION: frozenset[OrderState] = _PROGRESSION_STATES - {OrderState.SUBMITTED}

ACCEPT_TIMEOUT_S: float = 10.0
CANCEL_CONFIRM_TIMEOUT_S: float = 10.0
CANCEL_RETRY_INTERVAL_S: float = 0.5
MANUAL_HANG_MAX_S: float = 120.0
MAX_RETAINED_RUNS: int = 20


def lot_qty_for_class(inst_class: InstrumentClass) -> int:
    if inst_class is InstrumentClass.STAR:
        return 200
    if inst_class is InstrumentClass.CB:
        return 10
    return 100


def biz_options_for_account(account_type: AccountType) -> list[str]:
    if account_type is AccountType.CREDIT:
        return [OrderBiz.COLLATERAL_BUY.value, OrderBiz.MARGIN_BUY.value]
    return [OrderBiz.BUY.value]


def compute_alt_price_e4(
    *,
    last_e4: int | None,
    bid1_e4: int | None,
    tick_e4: int | None,
    down_limit_e4: int | None,
) -> int | None:
    if (
        last_e4 is None
        or last_e4 <= 0
        or bid1_e4 is None
        or bid1_e4 <= 0
        or tick_e4 is None
        or tick_e4 <= 0
        or down_limit_e4 is None
    ):
        return None
    raw = min((last_e4 * 97) // 100, (bid1_e4 * 98) // 100)
    floored = raw - (raw % tick_e4)
    if floored < down_limit_e4 or floored <= 0:
        return None
    return floored


def evaluate_guards(
    *,
    acct: AccountInfo,
    instrument: InstrumentDetail | None,
    tick_e4: int | None,
    down_limit_e4: int | None,
    up_limit_e4: int | None,
    entry: SnapshotEntry | None,
    bid1_e4: int | None,
    price_e4: int | None,
) -> list[Guard]:
    g_ready = acct.readiness is AccountReadiness.READY
    g_not_susp = instrument is not None and instrument.suspended is not True
    g_limits = (
        down_limit_e4 is not None
        and up_limit_e4 is not None
        and tick_e4 is not None
        and tick_e4 > 0
        and 0 < down_limit_e4 < up_limit_e4
    )
    g_quote = entry is not None and entry.quote is not None and not entry.stale
    g_tick = price_e4 is not None and price_e4 > 0 and tick_e4 is not None and tick_e4 > 0 and (price_e4 % tick_e4 == 0)
    g_band = (
        price_e4 is not None
        and down_limit_e4 is not None
        and up_limit_e4 is not None
        and down_limit_e4 <= price_e4 <= up_limit_e4
    )
    g_below = price_e4 is not None and bid1_e4 is not None and bid1_e4 > 0 and (price_e4 * 100 <= bid1_e4 * 98)

    return [
        Guard(id="G_ACCOUNT_READY", ok=g_ready, msg="账户 READY" if g_ready else f"账户状态 {acct.readiness.value}"),
        Guard(
            id="G_NOT_SUSPENDED",
            ok=g_not_susp,
            msg="未停牌" if g_not_susp else ("无法获取合约状态" if instrument is None else "标的停牌"),
        ),
        Guard(id="G_LIMITS_KNOWN", ok=g_limits, msg="涨跌停与最小变动价已知" if g_limits else "缺少涨跌停或 tick"),
        Guard(id="G_QUOTE_FRESH", ok=g_quote, msg="L1 行情有效" if g_quote else "无新鲜 L1 行情"),
        Guard(id="G_TICK_ALIGNED", ok=g_tick, msg="价格符合最小变动单位" if g_tick else "价格未按 tick 对齐"),
        Guard(id="G_PRICE_BAND", ok=g_band, msg="价格位于跌停至涨停区间" if g_band else "价格超出涨跌停区间"),
        Guard(id="G_BELOW_BID", ok=g_below, msg="价格 ≤ 买一×98%" if g_below else "价格高于买一×98% 或无买一价"),
    ]


def _pick_order_row(orders: object, run: _LoopRun) -> dict[str, object] | None:
    """Agent query_orders row that is really this run's order (Issue #4 P2): remark == tag, else the exact
    (order_sys_id, exchange); SH and SZ sysid spaces are independent, so never blindly take ``orders[0]``."""
    if not isinstance(orders, list):
        return None
    tag = run.broker_tag.upper()
    sysid = run.order.broker_order_id
    exch = normalize_exchange(run.order.exchange)

    def _exch_ok(row: dict[str, object]) -> bool:
        row_exch = row.get("exchange")
        rex = normalize_exchange(row_exch) if isinstance(row_exch, str) else None
        return exch is None or rex is None or rex == exch

    rows = [r for r in orders if isinstance(r, dict)]
    for r in rows:
        rem = r.get("remark")
        if isinstance(rem, str) and rem.strip().upper() == tag and _exch_ok(r):
            return r
    if sysid:
        for r in rows:
            sid = r.get("order_sys_id")
            if sid is not None and str(sid) == sysid and _exch_ok(r):
                return r
    return None


@dataclass(slots=True)
class _StageState:
    stage: str
    status: Literal["PENDING", "DONE", "FAILED", "SKIPPED"] = "PENDING"
    at_us: int | None = None
    t_us: int | None = None
    dt_us: int | None = None
    implied: bool = False
    detail: str | None = None

    def view(self) -> StageView:
        return StageView(
            stage=self.stage,
            status=self.status,
            at_us=self.at_us,
            t_us=self.t_us,
            dt_us=self.dt_us,
            implied=self.implied,
            detail=self.detail,
        )


@dataclass(slots=True)
class _LoopRun:
    run_id: str
    state: Literal["RUNNING", "PASSED", "FAILED", "ABORTED"]
    account_id: str
    agent_id: str
    symbol: str
    biz: str
    qty: int
    price_e4: int
    auto_cancel: bool
    cancel_delay_ms: int
    t0_us: int
    ended_us: int | None
    order_uid: int
    client_order_id: str
    broker_tag: str
    stages: dict[str, _StageState]
    tag_check: TagCheck | None
    order: OrderSnapshot
    error: ApiError | None
    task: asyncio.Task[None] | None = None
    cancel_requested_ev: asyncio.Event = field(default_factory=asyncio.Event)
    subscribers: set[asyncio.Queue[tuple[str, LoopView]]] = field(default_factory=set)
    # False for synchronous gateway risk rejections: the tag never reached the Agent/broker (Issue #4 P2).
    dispatched: bool = False

    def view(self) -> LoopView:
        return LoopView(
            run_id=self.run_id,
            state=self.state,
            account_id=self.account_id,
            agent_id=self.agent_id,
            symbol=self.symbol,
            biz=self.biz,
            qty=self.qty,
            price_e4=self.price_e4,
            auto_cancel=self.auto_cancel,
            cancel_delay_ms=self.cancel_delay_ms,
            t0_us=self.t0_us,
            ended_us=self.ended_us,
            order_uid=self.order_uid,
            client_order_id=self.client_order_id,
            broker_tag=self.broker_tag,
            stages=[self.stages[s].view() for s in STAGE_ORDER],
            tag_check=self.tag_check,
            order=self.order,
            error=self.error,
        )

    def last_done_us(self) -> int:
        last = self.t0_us
        for s in STAGE_ORDER:
            st = self.stages[s]
            if st.status == "DONE" and st.at_us is not None:
                last = max(last, st.at_us)
        return last

    def mark_done(
        self,
        stage: str,
        at_us: int,
        *,
        implied: bool = False,
        detail: str | None = None,
    ) -> None:
        st = self.stages[stage]
        if st.status != "PENDING":
            return
        prev_done = self.last_done_us()
        clamped = max(at_us, prev_done)
        st.status = "DONE"
        st.at_us = clamped
        st.t_us = max(0, clamped - self.t0_us)
        st.dt_us = max(0, clamped - prev_done)
        st.implied = implied
        st.detail = detail

    def mark_failed(
        self,
        stage: str,
        at_us: int,
        detail: str,
        *,
        skip_following: bool = True,
    ) -> None:
        st = self.stages[stage]
        if st.status == "PENDING":
            prev_done = self.last_done_us()
            clamped = max(at_us, prev_done)
            st.status = "FAILED"
            st.at_us = clamped
            st.t_us = max(0, clamped - self.t0_us)
            st.dt_us = max(0, clamped - prev_done)
            st.implied = False
            st.detail = detail
        if skip_following:
            seen = False
            for s in STAGE_ORDER:
                if s == stage:
                    seen = True
                    continue
                if seen and self.stages[s].status == "PENDING":
                    self.stages[s].status = "SKIPPED"

    def first_pending_stage(self) -> str:
        for s in STAGE_ORDER:
            if self.stages[s].status == "PENDING":
                return s
        return "CANCELLED"

    def publish(self, event: str) -> None:
        v = self.view()
        for q in list(self.subscribers):
            try:
                q.put_nowait((event, v))
            except asyncio.QueueFull:
                pass


class OrderLoopManager:
    """Manages prefill, guarded 1-lot order loops, SSE fan-out, and mutual exclusion."""

    def __init__(
        self,
        svc: GatewayService,
        *,
        is_agent_benching: Callable[[str], bool],
    ) -> None:
        self._svc = svc
        self._is_agent_benching = is_agent_benching
        self._starting: set[str] = set()
        self._runs: OrderedDict[str, _LoopRun] = OrderedDict()

    def is_agent_busy(self, agent_id: str) -> bool:
        if any(r.agent_id == agent_id and r.state == "RUNNING" for r in self._runs.values()):
            return True
        if self._starting:
            by_id = {a.account_id: a for a in self._svc.accounts_overview(WORKBENCH_CALLER)}
            for acc_id in self._starting:
                a = by_id.get(acc_id)
                if a is not None and a.agent_id == agent_id:
                    return True
        return False

    def recent_tags_for_agent(self, agent_id: str, limit: int = 10) -> list[str]:
        tags: list[str] = []
        for run in reversed(self._runs.values()):
            if run.agent_id == agent_id and run.dispatched:
                tags.append(run.broker_tag)
                if len(tags) >= limit:
                    break
        return tags

    def get_view(self, run_id: str) -> LoopView:
        run = self._runs.get(run_id)
        if run is None:
            raise GatewayError(E_NOT_FOUND, f"order loop run {run_id!r} not found")
        return run.view()

    async def stop(self) -> None:
        tasks: list[asyncio.Task[None]] = []
        for run in list(self._runs.values()):
            if run.task is not None and not run.task.done():
                run.task.cancel()
                tasks.append(run.task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for run in list(self._runs.values()):
            if run.state == "RUNNING":
                await self._safety_cancel(run)
                self._finish(run, "ABORTED")

    def _lookup_account(self, account_id: str) -> AccountInfo:
        if not account_id:
            raise GatewayError(E_INVALID_PARAM, "account_id is required")
        for a in self._svc.accounts_overview(WORKBENCH_CALLER):
            if a.account_id == account_id:
                return a
        raise GatewayError(E_UNKNOWN_ACCOUNT, f"unknown account_id: {account_id}")

    async def _gather_prefill_inputs(
        self, acct: AccountInfo, canon_sym: str
    ) -> tuple[InstrumentDetail | None, InstrumentClass, int, int | None, int | None, int | None, SnapshotEntry | None]:
        cls = classify_symbol(canon_sym)
        lot_qty = lot_qty_for_class(cls)
        instrument: InstrumentDetail | None = None
        try:
            instrument = await self._svc.get_instrument_detail(WORKBENCH_CALLER, canon_sym, max_age_s=60)
        except GatewayError:
            instrument = None

        tick_e4 = (
            instrument.price_tick_e4
            if (instrument is not None and instrument.price_tick_e4 is not None and instrument.price_tick_e4 > 0)
            else default_tick_e4(cls)
        )
        down_limit_e4 = instrument.down_limit_e4 if instrument is not None else None
        up_limit_e4 = instrument.up_limit_e4 if instrument is not None else None

        entry: SnapshotEntry | None = None
        try:
            _, _, entry, _, _ = await wait_fresh_quote(self._svc, canon_sym)
        except GatewayError:
            snaps = await self._svc.get_snapshot(WORKBENCH_CALLER, [canon_sym])
            entry = snaps.get(canon_sym)

        return instrument, cls, lot_qty, tick_e4, down_limit_e4, up_limit_e4, entry

    async def prefill(self, account_id: str, symbol: str) -> PrefillResp:
        acct = self._lookup_account(account_id)
        if self._svc.is_workbench_account_forbidden(account_id):
            raise GatewayError(
                E_FORBIDDEN,
                f"workbench order loop is forbidden on shared or exclusive account {account_id}",
            )
        if not symbol:
            raise GatewayError(E_INVALID_PARAM, "symbol is required")
        canon_sym, _, _ = normalize_symbol(symbol)

        instrument, cls, lot_qty, tick_e4, down_limit_e4, up_limit_e4, entry = await self._gather_prefill_inputs(
            acct, canon_sym
        )
        q = entry.quote if entry is not None else None
        last_e4 = q.last_e4 if q is not None else None
        bid1_e4 = q.bid_px_e4[0] if (q is not None and q.bid_px_e4 and q.bid_px_e4[0] > 0) else None
        ask1_e4 = q.ask_px_e4[0] if (q is not None and q.ask_px_e4 and q.ask_px_e4[0] > 0) else None
        quote_age_ms = entry.age_ms if entry is not None else None

        price_e4 = (down_limit_e4 + tick_e4) if (down_limit_e4 is not None and tick_e4 is not None) else None
        alt_price_e4 = compute_alt_price_e4(
            last_e4=last_e4,
            bid1_e4=bid1_e4,
            tick_e4=tick_e4,
            down_limit_e4=down_limit_e4,
        )
        guards = evaluate_guards(
            acct=acct,
            instrument=instrument,
            tick_e4=tick_e4,
            down_limit_e4=down_limit_e4,
            up_limit_e4=up_limit_e4,
            entry=entry,
            bid1_e4=bid1_e4,
            price_e4=price_e4,
        )
        biz_opts = biz_options_for_account(acct.account_type)
        acct_type_lit: Literal["STOCK", "CREDIT"] = "CREDIT" if acct.account_type is AccountType.CREDIT else "STOCK"
        return PrefillResp(
            account_id=acct.account_id,
            account_type=acct_type_lit,
            symbol=canon_sym,
            name=instrument.name if instrument is not None else None,
            instrument_class=cls.value,
            lot_qty=lot_qty,
            biz=biz_opts[0],
            biz_options=biz_opts,
            price_type=PriceType.LIMIT.value,
            price_e4=price_e4,
            alt_price_e4=alt_price_e4,
            tick_e4=tick_e4,
            down_limit_e4=down_limit_e4,
            up_limit_e4=up_limit_e4,
            last_e4=last_e4,
            bid1_e4=bid1_e4,
            ask1_e4=ask1_e4,
            quote_age_ms=quote_age_ms,
            guards=guards,
            ok=all(g.ok for g in guards),
        )

    async def start_loop(self, req: LoopStartReq) -> LoopView:
        # Step 1: Atomic synchronous reservation BEFORE any await (P1-3)
        acct = self._lookup_account(req.account_id)
        if self._svc.is_workbench_account_forbidden(req.account_id):
            raise GatewayError(
                E_FORBIDDEN,
                f"workbench order loop is forbidden on shared or exclusive account {req.account_id}",
            )
        if req.account_id in self._starting:
            raise GatewayError(E_BUSY, f"order loop already starting on account {req.account_id}")
        if any(r.account_id == req.account_id and r.state == "RUNNING" for r in self._runs.values()):
            raise GatewayError(E_BUSY, f"order loop already running on account {req.account_id}")
        if self._is_agent_benching(acct.agent_id):
            raise GatewayError(E_BUSY, f"benchmark is currently running on agent {acct.agent_id}")

        self._starting.add(req.account_id)
        try:
            if not req.symbol:
                raise GatewayError(E_INVALID_PARAM, "symbol is required")
            canon_sym, _, _ = normalize_symbol(req.symbol)
            instrument, cls, lot_qty, tick_e4, down_limit_e4, up_limit_e4, entry = await self._gather_prefill_inputs(
                acct, canon_sym
            )
            q = entry.quote if entry is not None else None
            bid1_e4 = q.bid_px_e4[0] if (q is not None and q.bid_px_e4 and q.bid_px_e4[0] > 0) else None

            guards = evaluate_guards(
                acct=acct,
                instrument=instrument,
                tick_e4=tick_e4,
                down_limit_e4=down_limit_e4,
                up_limit_e4=up_limit_e4,
                entry=entry,
                bid1_e4=bid1_e4,
                price_e4=req.price_e4,
            )
            biz_opts = biz_options_for_account(acct.account_type)
            reasons: list[str] = []
            if req.qty != lot_qty:
                reasons.append(f"qty must equal 1 lot ({lot_qty})")
            if req.biz not in biz_opts:
                reasons.append(f"biz {req.biz!r} not allowed for {acct.account_type.value}")
            if req.confirm != req.account_id:
                reasons.append("confirm must match account_id")
            if not (0 <= req.cancel_delay_ms <= 10_000):
                reasons.append("cancel_delay_ms must be in 0..10000")
            if not all(g.ok for g in guards):
                reasons.append("one or more safety guards failed")
            if reasons:
                raise GatewayError(
                    E_INVALID_PARAM,
                    "; ".join(reasons),
                    data={"guards": guards},
                )

            run_id = uuid.uuid4().hex[:12]
            client_order_id = f"wb-{run_id}"
            t0_us = self._svc.now_us()
            cmd = PlaceOrderCmd(
                strategy_id=WORKBENCH_STRATEGY_ID,
                client_order_id=client_order_id,
                account_id=req.account_id,
                biz=OrderBiz(req.biz),
                symbol=canon_sym,
                qty=req.qty,
                price_type=PriceType.LIMIT,
                price_e4=req.price_e4,
                tags={"src": "workbench"},
            )
            place_res = await self._svc.place_order(WORKBENCH_CALLER, cmd)

            stages = {s: _StageState(stage=s) for s in STAGE_ORDER}
            snap = place_res.order

            # Step 4 (P0-2): Synchronous risk rejection -> immediate FAILED run, no stream observation
            if snap.state is OrderState.REJECTED:
                at_us = max(t0_us, self._svc.now_us())
                run = _LoopRun(
                    run_id=run_id,
                    state="FAILED",
                    account_id=acct.account_id,
                    agent_id=acct.agent_id,
                    symbol=canon_sym,
                    biz=req.biz,
                    qty=req.qty,
                    price_e4=req.price_e4,
                    auto_cancel=req.auto_cancel,
                    cancel_delay_ms=req.cancel_delay_ms,
                    t0_us=t0_us,
                    ended_us=at_us,
                    order_uid=snap.order_uid,
                    client_order_id=client_order_id,
                    broker_tag=snap.broker_tag,
                    stages=stages,
                    tag_check=None,
                    order=snap,
                    error=ApiError(
                        code=snap.reject_code or E_QMT_REJECTED,
                        msg=snap.reject_msg or "网关风控拒单",
                        data=None,
                    ),
                )
                run.mark_failed("PERSISTED", at_us, "网关风控拒单", skip_following=True)
                self._store_run(run)
                return run.view()

            run = _LoopRun(
                run_id=run_id,
                state="RUNNING",
                account_id=acct.account_id,
                agent_id=acct.agent_id,
                symbol=canon_sym,
                biz=req.biz,
                qty=req.qty,
                price_e4=req.price_e4,
                auto_cancel=req.auto_cancel,
                cancel_delay_ms=req.cancel_delay_ms,
                t0_us=t0_us,
                ended_us=None,
                order_uid=snap.order_uid,
                client_order_id=client_order_id,
                broker_tag=snap.broker_tag,
                stages=stages,
                tag_check=None,
                order=snap,
                error=None,
            )
            run.dispatched = True
            run.mark_done("PERSISTED", max(t0_us, snap.created_us))
            self._store_run(run)
            after_seq = max(0, (place_res.ack_seq or 1) - 1)
            run.task = asyncio.get_running_loop().create_task(
                self._observe_run(run, after_seq=after_seq),
                name=f"wb-loop-{run_id}",
            )
            return run.view()
        finally:
            self._starting.discard(req.account_id)

    def _store_run(self, run: _LoopRun) -> None:
        self._runs[run.run_id] = run
        while len(self._runs) > MAX_RETAINED_RUNS:
            # Prefer evicting oldest non-running run
            evict_id = next((rid for rid, r in self._runs.items() if r.state != "RUNNING"), None)
            if evict_id is None:
                break
            self._runs.pop(evict_id, None)

    async def cancel_run(self, run_id: str) -> LoopView:
        run = self._runs.get(run_id)
        if run is None:
            raise GatewayError(E_NOT_FOUND, f"order loop run {run_id!r} not found")
        if run.state != "RUNNING":
            return run.view()
        await self._issue_cancel(run, raise_on_error=True)
        run.cancel_requested_ev.set()
        return run.view()

    async def stream_events(self, run_id: str) -> AsyncIterator[tuple[str, LoopView]]:
        run = self._runs.get(run_id)
        if run is None:
            raise GatewayError(E_NOT_FOUND, f"order loop run {run_id!r} not found")
        if run.state != "RUNNING":
            yield ("end", run.view())
            return

        q: asyncio.Queue[tuple[str, LoopView]] = asyncio.Queue(maxsize=256)
        run.subscribers.add(q)
        try:
            yield ("loop", run.view())
            if run.state != "RUNNING":
                yield ("end", run.view())
                return
            while True:
                ev_name, view = await q.get()
                yield (ev_name, view)
                if ev_name == "end":
                    return
        finally:
            run.subscribers.discard(q)

    async def _issue_cancel(
        self,
        run: _LoopRun,
        *,
        raise_on_error: bool = False,
        record_error: bool = True,
    ) -> tuple[bool, ApiError | None]:
        if run.stages["CANCEL_SENT"].status == "DONE":
            return True, None
        try:
            await self._svc.cancel_order(WORKBENCH_CALLER, run.account_id, order_uid=run.order_uid)
        except GatewayError as exc:
            if exc.code != E_ORDER_TERMINAL:
                log.warning("workbench cancel_order failed on %s: %s", run.run_id, exc)
                if raise_on_error:
                    raise
                err = ApiError(code=exc.code, msg=exc.msg, data=exc.data)
                if record_error and run.error is None:
                    run.error = err
                return False, err
        run.mark_done("CANCEL_SENT", self._svc.now_us())
        run.publish("loop")
        return True, None

    async def _safety_cancel(self, run: _LoopRun) -> None:
        """Best-effort cancel fallback whenever observer exits abnormally with a live order (§6.3.4)."""
        if run.order.state.is_terminal or run.stages["CANCEL_SENT"].status == "DONE":
            return
        try:
            await self._issue_cancel(run, raise_on_error=False, record_error=True)
        except Exception:
            log.exception("workbench safety cancel failed on %s", run.run_id)

    async def _verify_tag(self, run: _LoopRun) -> None:
        tag = run.broker_tag
        segments = TagSegments(
            prefix=tag[0:1],
            node_id=tag[1:2],
            day=tag[2:5],
            counter=tag[5:10],
            check=tag[10:11],
        )
        echoed: str | None = None
        echoed_sysid: str | None = run.order.broker_order_id
        try:
            res = await self._svc.diag_rpc(
                WORKBENCH_CALLER,
                "query_orders",
                agent_id=run.agent_id,
                account_id=run.account_id,
                params={"only_tags": [tag]},
            )
            orders = res.payload.get("orders") or []
            if not orders and run.order.broker_order_id:
                res2 = await self._svc.diag_rpc(
                    WORKBENCH_CALLER,
                    "query_orders",
                    agent_id=run.agent_id,
                    account_id=run.account_id,
                    params={"only_sysids": [run.order.broker_order_id]},
                )
                orders = res2.payload.get("orders") or []
            row = _pick_order_row(orders, run)
            if row is not None:
                raw_rem = row.get("remark")
                echoed = str(raw_rem) if raw_rem is not None else None
                raw_sid = row.get("order_sys_id")
                if raw_sid is not None:
                    echoed_sysid = str(raw_sid)
        except GatewayError as exc:
            run.tag_check = TagCheck(
                broker_tag=tag,
                echoed_remark=None,
                length_ok=False,
                checksum_ok=False,
                equal=False,
                broker_order_id=echoed_sysid,
                segments=segments,
            )
            run.mark_failed(
                "TAG_VERIFIED",
                self._svc.now_us(),
                f"query_orders failed: {exc.code}",
                skip_following=False,
            )
            if run.error is None:
                run.error = ApiError(code=exc.code, msg=exc.msg, data=exc.data)
            run.publish("loop")
            return

        norm_echo = echoed.strip().upper() if echoed is not None else ""
        length_ok = echoed is not None and len(echoed.strip()) == len(tag)
        checksum_ok = bool(tag) and parse_tag(echoed, prefix=tag[0]) is not None
        equal = echoed is not None and norm_echo == tag
        run.tag_check = TagCheck(
            broker_tag=tag,
            echoed_remark=echoed,
            length_ok=length_ok,
            checksum_ok=checksum_ok,
            equal=equal,
            broker_order_id=echoed_sysid,
            segments=segments,
        )
        if equal and checksum_ok:
            run.mark_done("TAG_VERIFIED", self._svc.now_us())
        else:
            run.mark_failed(
                "TAG_VERIFIED",
                self._svc.now_us(),
                f"remark mismatch: expected={tag}, echoed={echoed!r}",
                skip_following=False,
            )
            if run.error is None:
                run.error = ApiError(
                    code=E_INVALID_PARAM,
                    msg=f"broker_tag verification failed: echoed={echoed!r}",
                    data=None,
                )
        run.publish("loop")

    async def _observe_run(self, run: _LoopRun, *, after_seq: int) -> None:
        t0_mono = time.perf_counter()
        cancel_due_mono: float | None = None
        cancel_sent_mono: float | None = None
        cancel_retry_start_mono: float | None = None
        last_cancel_err: ApiError | None = None
        tag_checked = False

        stream = self._svc.stream_events(WORKBENCH_CALLER, run.account_id, after_seq=after_seq)
        ait = stream.__aiter__()

        async def _next_item() -> EventRecord | StreamMarker:
            return await ait.__anext__()

        next_task: asyncio.Task[EventRecord | StreamMarker] | None = None
        cancel_ev_task: asyncio.Task[bool] | None = None

        try:
            while run.state == "RUNNING":
                now_m = time.perf_counter()
                # Check deadlines
                if run.stages["ACCEPTED"].status == "PENDING" and (now_m - t0_mono) >= ACCEPT_TIMEOUT_S:
                    stage_fail = run.first_pending_stage()
                    run.mark_failed(stage_fail, self._svc.now_us(), "10s 内未获得柜台受理", skip_following=False)
                    run.error = ApiError(code=E_TIMEOUT, msg="10s 内未获得柜台受理", data=None)
                    await self._safety_cancel(run)
                    self._finish(run, "FAILED")
                    return

                if cancel_due_mono is not None and cancel_sent_mono is None and now_m >= cancel_due_mono:
                    sent, cancel_err = await self._issue_cancel(run, raise_on_error=False, record_error=False)
                    if sent:
                        cancel_sent_mono = time.perf_counter()
                        cancel_retry_start_mono = None
                        last_cancel_err = None
                        if run.order.state is OrderState.CANCELLED:
                            run.mark_done("CANCELLED", self._svc.now_us())
                            self._finalize_on_cancelled(run)
                            return
                    else:
                        if cancel_retry_start_mono is None:
                            cancel_retry_start_mono = now_m
                        if cancel_err is not None:
                            last_cancel_err = cancel_err
                        if (now_m - cancel_retry_start_mono) >= CANCEL_CONFIRM_TIMEOUT_S:
                            detail = last_cancel_err.msg if last_cancel_err is not None else "撤单重试超时"
                            run.mark_failed("CANCEL_SENT", self._svc.now_us(), detail, skip_following=True)
                            if run.error is None:
                                run.error = last_cancel_err or ApiError(code=E_TIMEOUT, msg=detail, data=None)
                            self._finish(run, "FAILED")
                            return
                        cancel_due_mono = now_m + CANCEL_RETRY_INTERVAL_S

                if cancel_sent_mono is not None and (now_m - cancel_sent_mono) >= CANCEL_CONFIRM_TIMEOUT_S:
                    run.mark_failed("CANCELLED", self._svc.now_us(), "请在大 QMT 客户端手工核对撤单")
                    if run.error is None:
                        run.error = ApiError(code=E_TIMEOUT, msg="请在大 QMT 客户端手工核对撤单", data=None)
                    self._finish(run, "FAILED")
                    return

                # Compute next wake timeout
                waits: list[float] = []
                if run.stages["ACCEPTED"].status == "PENDING":
                    waits.append(max(0.01, t0_mono + ACCEPT_TIMEOUT_S - now_m))
                if cancel_due_mono is not None and cancel_sent_mono is None:
                    waits.append(max(0.01, cancel_due_mono - now_m))
                if cancel_sent_mono is not None:
                    waits.append(max(0.01, cancel_sent_mono + CANCEL_CONFIRM_TIMEOUT_S - now_m))
                timeout = min(waits) if waits else 1.0

                if next_task is None:
                    next_task = asyncio.create_task(_next_item())
                wait_set: set[asyncio.Task[object]] = {next_task}
                if cancel_sent_mono is None and not run.cancel_requested_ev.is_set():
                    if cancel_ev_task is None:
                        cancel_ev_task = asyncio.create_task(run.cancel_requested_ev.wait())
                    wait_set.add(cancel_ev_task)

                done, _ = await asyncio.wait(wait_set, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    continue

                if cancel_ev_task is not None and cancel_ev_task in done:
                    cancel_ev_task = None
                    if cancel_sent_mono is None and run.stages["CANCEL_SENT"].status == "DONE":
                        cancel_sent_mono = time.perf_counter()
                        cancel_retry_start_mono = None
                        last_cancel_err = None

                if next_task not in done:
                    continue

                t_done = next_task
                next_task = None
                try:
                    item = t_done.result()
                except StopAsyncIteration:
                    run.mark_failed(
                        run.first_pending_stage(),
                        self._svc.now_us(),
                        "事件流中断",
                        skip_following=False,
                    )
                    if run.error is None:
                        run.error = ApiError(code=E_INTERNAL, msg="事件流中断", data=None)
                    await self._safety_cancel(run)
                    self._finish(run, "FAILED")
                    return

                if isinstance(item, StreamMarker):
                    if item.kind == "resync":
                        fresh = await self._svc.get_order(WORKBENCH_CALLER, run.order_uid)
                        run.order = fresh
                        ev_res = self._apply_snapshot(run, fresh, self._svc.now_us())
                        if ev_res == "STOP_FAILED":
                            await self._safety_cancel(run)
                            self._finish(run, "FAILED")
                            return
                        if ev_res == "STOP_CANCELLED":
                            self._finalize_on_cancelled(run)
                            return
                    continue

                if item.order_uid != run.order_uid:
                    continue

                if item.type == "ack" and isinstance(item.payload, AckPayload):
                    if item.payload.kind == "PLACE" and run.stages["PERSISTED"].status == "DONE":
                        ps = run.stages["PERSISTED"]
                        ps.at_us = max(run.t0_us, item.ts_us)
                        ps.t_us = max(0, ps.at_us - run.t0_us)
                        ps.dt_us = ps.t_us
                    run.order = item.payload.order
                    ev_res = self._apply_snapshot(run, item.payload.order, item.ts_us)
                elif item.type == "order_update" and isinstance(item.payload, OrderSnapshot):
                    run.order = item.payload
                    ev_res = self._apply_snapshot(run, item.payload, item.ts_us)
                elif item.type == "trade" and isinstance(item.payload, TradeReport):
                    try:
                        run.order = await self._svc.get_order(WORKBENCH_CALLER, run.order_uid)
                    except GatewayError:
                        pass
                    stage_fail = run.first_pending_stage()
                    run.mark_failed(stage_fail, item.ts_us, "意外成交", skip_following=False)
                    if run.error is None:
                        run.error = ApiError(code=E_ORDER_TERMINAL, msg="意外成交", data=None)
                    ev_res = "UNEXPECTED_FILL"
                else:
                    continue

                run.publish("loop")

                if ev_res == "STOP_FAILED":
                    await self._safety_cancel(run)
                    self._finish(run, "FAILED")
                    return

                if ev_res == "STOP_CANCELLED":
                    self._finalize_on_cancelled(run)
                    return

                if ev_res == "UNEXPECTED_FILL":
                    await self._safety_cancel(run)
                    self._finish(run, "FAILED")
                    return

                if not tag_checked and run.stages["ACCEPTED"].status == "DONE":
                    tag_checked = True
                    await self._verify_tag(run)
                    if run.stages["CANCEL_SENT"].status == "DONE":
                        cancel_sent_mono = time.perf_counter()
                    elif run.auto_cancel:
                        cancel_due_mono = time.perf_counter() + (run.cancel_delay_ms / 1000.0)
                    else:
                        cancel_due_mono = time.perf_counter() + MANUAL_HANG_MAX_S

        except asyncio.CancelledError:
            await self._safety_cancel(run)
            self._finish(run, "ABORTED")
        except Exception:
            log.exception("order loop observer failed on %s", run.run_id)
            if run.state == "RUNNING":
                run.mark_failed(
                    run.first_pending_stage(),
                    self._svc.now_us(),
                    "internal observer error",
                    skip_following=False,
                )
                if run.error is None:
                    run.error = ApiError(code=E_INTERNAL, msg="internal observer error", data=None)
                await self._safety_cancel(run)
                self._finish(run, "FAILED")
        finally:
            if run.state == "RUNNING":
                run.mark_failed(
                    run.first_pending_stage(),
                    self._svc.now_us(),
                    "观测循环意外退出",
                    skip_following=False,
                )
                if run.error is None:
                    run.error = ApiError(code=E_INTERNAL, msg="观测循环意外退出", data=None)
                await self._safety_cancel(run)
                self._finish(run, "FAILED")
            for t in (next_task, cancel_ev_task):
                if t is not None and not t.done():
                    t.cancel()
                    await asyncio.gather(t, return_exceptions=True)
            aclose = getattr(ait, "aclose", None)
            if aclose is not None:
                await aclose()

    def _apply_snapshot(self, run: _LoopRun, snap: OrderSnapshot, ev_ts_us: int) -> str:
        st = snap.state
        if st in _PROGRESSION_STATES:
            if run.stages["SUBMITTED"].status == "PENDING":
                if st in _POST_SUBMITTED_PROGRESSION and snap.broker_order_id:
                    run.mark_done("SUBMITTED", ev_ts_us, implied=True)
                    run.mark_done("ACCEPTED", ev_ts_us, implied=False)
                else:
                    run.mark_done("SUBMITTED", ev_ts_us, implied=False)
            elif (
                run.stages["ACCEPTED"].status == "PENDING"
                and st in _POST_SUBMITTED_PROGRESSION
                and snap.broker_order_id
            ):
                run.mark_done("ACCEPTED", ev_ts_us, implied=False)

            if st in (OrderState.PARTIALLY_FILLED, OrderState.FILLED) or snap.filled_qty > 0:
                run.mark_failed(run.first_pending_stage(), ev_ts_us, "意外成交", skip_following=False)
                if run.error is None:
                    run.error = ApiError(code=E_ORDER_TERMINAL, msg="意外成交", data=None)
                return "UNEXPECTED_FILL"
            if run.stages["CANCEL_SENT"].status == "DONE" and snap.cancel_state is CancelState.FAILED:
                # Broker refused our cancel (accepted=False or 51 -> 50 revert): fail fast, not after the 10s timeout.
                detail = "柜台拒绝撤单，请在大 QMT 客户端手工核对"
                run.mark_failed("CANCELLED", ev_ts_us, detail, skip_following=True)
                if run.error is None:
                    run.error = ApiError(code=E_QMT_REJECTED, msg=detail, data=None)
                return "STOP_FAILED"
            return "CONTINUE"

        # Terminal non-cancel states (REJECTED, EXPIRED): NEVER used for implied stage progression (P0-2)
        if st in (OrderState.REJECTED, OrderState.EXPIRED):
            detail = f"{snap.reject_code or st.value}: {snap.reject_msg or ''}".strip(": ")
            run.mark_failed(run.first_pending_stage(), ev_ts_us, detail, skip_following=True)
            run.error = ApiError(
                code=snap.reject_code or E_QMT_REJECTED,
                msg=snap.reject_msg or st.value,
                data=None,
            )
            return "STOP_FAILED"

        if st is OrderState.UNKNOWN:
            run.mark_failed(run.first_pending_stage(), ev_ts_us, "订单悬空，请对账或一键撤单", skip_following=False)
            if run.error is None:
                run.error = ApiError(code=E_TIMEOUT, msg="订单悬空，请对账或一键撤单", data=None)
            return "STOP_FAILED"

        if st is OrderState.CANCELLED:
            if run.stages["CANCEL_SENT"].status != "DONE":
                run.mark_failed(run.first_pending_stage(), ev_ts_us, "外部撤单", skip_following=True)
                run.error = ApiError(code=E_ORDER_TERMINAL, msg="外部撤单", data=None)
                return "STOP_FAILED"
            run.mark_done("CANCELLED", ev_ts_us, implied=False)
            return "STOP_CANCELLED"

        return "CONTINUE"

    def _finalize_on_cancelled(self, run: _LoopRun) -> None:
        all_done = all(run.stages[s].status == "DONE" for s in STAGE_ORDER)
        passed = all_done and run.order.state is OrderState.CANCELLED and run.order.filled_qty == 0
        if passed:
            run.error = None
        self._finish(run, "PASSED" if passed else "FAILED")

    def _finish(self, run: _LoopRun, final_state: Literal["PASSED", "FAILED", "ABORTED"]) -> None:
        if run.state != "RUNNING":
            return
        run.state = final_state
        run.ended_us = self._svc.now_us()
        run.publish("end")
