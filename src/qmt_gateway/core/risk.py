"""Centralized RiskEngine with _e4 fixed-point accumulators, pure delta updates, and Kill Switch (§8)."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
import hashlib
import json
from typing import Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import AccountRiskConfig, RiskConfig
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_AGENT_DEGRADED,
    E_AGENT_OFFLINE,
    E_ALLOC_FROZEN,
    E_ALLOC_QTY,
    E_BUSY,
    E_DEADLINE_EXCEEDED,
    E_MANUAL_RESOLVED,
    E_MARKET_CLOSED,
    E_NOT_DELIVERED,
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_RISK_BLACKLIST,
    E_RISK_CANCEL_RATE,
    E_RISK_DAILY_ACTIONS,
    E_RISK_DAILY_BUY,
    E_RISK_EXPOSURE,
    E_RISK_MARGIN_RATIO,
    E_RISK_NO_REF_PRICE,
    E_RISK_NOTIONAL,
    E_RISK_OPEN_ORDERS,
    E_RISK_PAUSED,
    E_RISK_PRICE_BAND,
    E_RISK_QTY,
    E_RISK_RATE,
    E_RISK_SELF_TRADE,
    E_SAFE_MODE,
    E_TIMEOUT,
)
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import CASH_SYMBOL, AllocationEngine
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.cancel_jobs import enqueue_cancel_job
from qmt_gateway.core.ops_journal import OpsJournal
from qmt_gateway.core.strategy_registry import StrategyLimitsSnapshot, StrategyRegistry
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import OrderBiz, OrderState, PriceType, RiskClass, Side
from qmt_gateway.domain.mapping import NormalizedOrder
from qmt_gateway.domain.models import (
    InstrumentDetail,
    Order,
    QuoteSnapshot,
    order_eff_amount_e4,
    order_open_qty,
)
from qmt_gateway.domain.money import (
    apply_slippage_buy_e4,
    apply_slippage_sell_e4,
    notional_e4,
    ratio_str_to_bp,
    to_e4,
)
from qmt_gateway.domain.symbols import sanitize_limit_prices
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo, RiskSwitchRow

BREAKER_MARK_REJECTED: int = 1
BREAKER_MARK_CLEARED: int = 2
_SELF_TRADE_RANK: dict[str, int] = {"off": 0, "reject_crossable": 1, "reject_any": 2}
_SELF_TRADE_BY_RANK: tuple[str, str, str] = ("off", "reject_crossable", "reject_any")
_ACCEPTED_OR_FILLED_STATES = frozenset({OrderState.ACCEPTED, OrderState.PARTIALLY_FILLED, OrderState.FILLED})
_NON_ACCEPTED_STATES = frozenset(
    {OrderState.SUBMITTING, OrderState.SUBMITTED, OrderState.UNKNOWN, OrderState.REJECTED}
)
# Infrastructure/transient delivery/availability rejects and explicit operator manual resolves never trip the breaker.
_BREAKER_EXCLUDED_REJECT_CODES: frozenset[str] = frozenset(
    {
        E_NOT_DELIVERED,
        E_BUSY,
        E_DEADLINE_EXCEEDED,
        E_TIMEOUT,
        E_AGENT_OFFLINE,
        E_ACCOUNT_NOT_READY,
        E_AGENT_DEGRADED,
        E_SAFE_MODE,
        E_QMT_API_UNAVAILABLE,
        E_QMT_DATA_NOT_READY,
        E_MANUAL_RESOLVED,
    }
)


@dataclass(frozen=True, slots=True)
class RiskContrib:
    """Pure int64 _e4 contribution of a single order to account risk accumulators (§8.1)."""

    open_long_e4: int = 0
    open_short_e4: int = 0
    day_buy_open_e4: int = 0
    day_buy_filled_e4: int = 0
    open_orders: int = 0

    def __add__(self, other: RiskContrib) -> RiskContrib:
        return RiskContrib(
            open_long_e4=self.open_long_e4 + other.open_long_e4,
            open_short_e4=self.open_short_e4 + other.open_short_e4,
            day_buy_open_e4=self.day_buy_open_e4 + other.day_buy_open_e4,
            day_buy_filled_e4=self.day_buy_filled_e4 + other.day_buy_filled_e4,
            open_orders=self.open_orders + other.open_orders,
        )

    def __sub__(self, other: RiskContrib) -> RiskContrib:
        return RiskContrib(
            open_long_e4=self.open_long_e4 - other.open_long_e4,
            open_short_e4=self.open_short_e4 - other.open_short_e4,
            day_buy_open_e4=self.day_buy_open_e4 - other.day_buy_open_e4,
            day_buy_filled_e4=self.day_buy_filled_e4 - other.day_buy_filled_e4,
            open_orders=self.open_orders - other.open_orders,
        )


ZERO_CONTRIB = RiskContrib()

_BASE_DAILY_BUY_BIZ = frozenset({OrderBiz.BUY, OrderBiz.COLLATERAL_BUY, OrderBiz.MARGIN_BUY})
_EXT_DAILY_BUY_BIZ = _BASE_DAILY_BUY_BIZ | {OrderBiz.BUY_TO_RETURN}


def order_risk_contrib(
    order: Order | None,
    today: str,
    *,
    count_buy_to_return_in_daily_buy: bool = False,
) -> RiskContrib:
    """Pure total function mapping an Order to its RiskContrib (UNKNOWN counts as live/open; §4.1 conservative)."""
    if order is None:
        return ZERO_CONTRIB
    live = not order.is_terminal
    ref_px = order.ref_price_e4 or 0
    open_q = order_open_qty(order)
    rem_open_e4 = ref_px * open_q
    daily_set = _EXT_DAILY_BUY_BIZ if count_buy_to_return_in_daily_buy else _BASE_DAILY_BUY_BIZ
    daily = (order.biz in daily_set) and (order.trading_day == today)
    return RiskContrib(
        open_long_e4=rem_open_e4 if (live and order.risk_class is RiskClass.OPEN_LONG) else 0,
        open_short_e4=rem_open_e4 if (live and order.risk_class is RiskClass.OPEN_SHORT) else 0,
        day_buy_open_e4=rem_open_e4 if daily else 0,
        day_buy_filled_e4=order_eff_amount_e4(order) if daily else 0,
        open_orders=1 if live else 0,
    )


class TokenBucket:
    """Lazy-refill rate limiter (zero timers)."""

    __slots__ = ("rate", "burst", "_tokens", "_last_mono")

    def __init__(self, rate: float, burst: int, now_mono: float) -> None:
        self.rate = float(rate)
        self.burst = max(1, int(burst))
        self._tokens = float(self.burst)
        self._last_mono = now_mono

    def allow(self, now_mono: float, cost: float = 1.0) -> bool:
        if self.rate <= 0:
            return True
        elapsed = max(0.0, now_mono - self._last_mono)
        self._last_mono = now_mono
        self._tokens = min(float(self.burst), self._tokens + elapsed * self.rate)
        if self._tokens >= cost:
            self._tokens -= cost
            return True
        return False


@dataclass(frozen=True, slots=True)
class RiskDecision:
    ok: bool
    ref_price_e4: int | None = None
    notional_e4: int = 0
    code: str | None = None
    msg: str = ""
    credit_decision: Any | None = None


@dataclass(frozen=True, slots=True)
class CompiledAccountRisk:
    max_order_qty: int | None
    max_order_notional_e4: int | None
    max_daily_buy_notional_e4: int | None
    max_gross_exposure_e4: int | None
    max_open_orders: int | None
    orders_per_sec: float
    burst: int
    cancels_per_sec: float
    max_price_deviation_bp: int | None
    market_slippage_bp: int
    min_maintenance_ratio_bp: int | None
    require_position_snapshot: bool
    blacklist: frozenset[str]
    warn_daily_actions: int | None = None
    max_daily_actions: int | None = None
    warn_cancel_ratio_pct: int | None = None


def _compile_account_risk(cfg: AccountRiskConfig) -> CompiledAccountRisk:
    return CompiledAccountRisk(
        max_order_qty=cfg.max_order_qty,
        max_order_notional_e4=to_e4(cfg.max_order_notional_yuan) if cfg.max_order_notional_yuan is not None else None,
        max_daily_buy_notional_e4=(
            to_e4(cfg.max_daily_buy_notional_yuan) if cfg.max_daily_buy_notional_yuan is not None else None
        ),
        max_gross_exposure_e4=(
            to_e4(cfg.max_gross_exposure_yuan) if cfg.max_gross_exposure_yuan is not None else None
        ),
        max_open_orders=cfg.max_open_orders,
        orders_per_sec=cfg.orders_per_sec,
        burst=cfg.burst,
        cancels_per_sec=cfg.cancels_per_sec,
        max_price_deviation_bp=cfg.max_price_deviation_bp,
        market_slippage_bp=cfg.market_slippage_bp,
        min_maintenance_ratio_bp=(
            ratio_str_to_bp(cfg.min_maintenance_ratio) if cfg.min_maintenance_ratio is not None else None
        ),
        require_position_snapshot=cfg.require_position_snapshot,
        blacklist=frozenset(s.upper() for s in cfg.blacklist),
        warn_daily_actions=cfg.warn_daily_actions,
        max_daily_actions=cfg.max_daily_actions,
        warn_cancel_ratio_pct=cfg.warn_cancel_ratio_pct,
    )


class RiskEngine:
    """Pre-trade risk checks, pure-delta accumulators, rate limiters, self-trade interlock,
    daily action counters, strategy reject breaker, and persisted Kill Switch (§8, alloc §6)."""

    def __init__(
        self,
        config: RiskConfig,
        db: Database,
        repo: GatewayRepo,
        cache: AccountCache,
        *,
        clock: Clock | None = None,
        strategy_registry: StrategyRegistry | None = None,
        calendar: TradingCalendar | None = None,
        alerts: AlertSink | None = None,
        allocation: AllocationEngine | None = None,
        ops_journal: OpsJournal | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.repo = repo
        self.cache = cache
        self._clock = clock or SystemClock()
        self._strategy_registry = strategy_registry
        self._calendar = calendar
        self._alerts = alerts
        self._allocation = allocation
        self._ops_journal = ops_journal
        self._credit_admission_checker: Callable[[AccountRef, NormalizedOrder, QuoteSnapshot | None], Any] | None = (
            None
        )

        self.today: str = self._clock.trading_day()
        self.count_buy_to_return_in_daily_buy: bool = config.count_buy_to_return_in_daily_buy
        self.global_blacklist: frozenset[str] = frozenset(s.upper() for s in config.global_cfg.blacklist)
        self._acct_cfg: dict[str, CompiledAccountRisk] = {
            acc_id: _compile_account_risk(rc) for acc_id, rc in config.accounts.items()
        }
        self._default_acct_cfg = _compile_account_risk(AccountRiskConfig())

        # Control groups for Rule 6a self-trade interlock: empty config => all accounts share one group
        self._has_explicit_control_groups: bool = bool(config.self_trade.control_groups)
        self._control_group_by_acct: dict[str, frozenset[str]] = {}
        for grp in config.self_trade.control_groups:
            fgrp = frozenset(grp)
            for acc_id in fgrp:
                self._control_group_by_acct[acc_id] = fgrp

        # Pure-delta accumulators keyed by account_id and by strategy_id (cross-account)
        self.state: dict[str, RiskContrib] = {}
        self.strategy_state: dict[str, RiskContrib] = {}
        # Live non-terminal order index for Rule 6a self-trade interlock: (acct, sym, side) -> {uid: (pt, px_e4)}
        self._open_side_index: dict[tuple[str, str, Side], dict[int, tuple[PriceType, int]]] = {}
        self._open_order_loc: dict[int, tuple[str, str, Side]] = {}

        # Persisted Kill Switch: (scope, scope_id) -> RiskSwitchRow
        self.switches: dict[tuple[str, str], RiskSwitchRow] = {}
        # Persisted daily actions & reject breaker counts for self.today
        self.daily_actions: dict[tuple[str, str], int] = {}
        self.breaker_counts: dict[str, int] = {}
        self._daily_action_warned: set[tuple[str, str]] = set()
        self._cancel_ratio_warned: set[tuple[str, str]] = set()

        # Lazy rate limit buckets
        now_m = self._clock.mono()
        self._global_order_bucket = TokenBucket(config.global_cfg.orders_per_sec, config.global_cfg.burst, now_m)
        self._acct_order_buckets: dict[str, TokenBucket] = {}
        self._owner_order_buckets: dict[tuple[str, str], TokenBucket] = {}
        self._acct_cancel_buckets: dict[str, TokenBucket] = {}

    def bind_dependencies(
        self,
        *,
        strategy_registry: StrategyRegistry | None = None,
        calendar: TradingCalendar | None = None,
        alerts: AlertSink | None = None,
        allocation: AllocationEngine | None = None,
        ops_journal: OpsJournal | None = None,
    ) -> None:
        if strategy_registry is not None:
            self._strategy_registry = strategy_registry
        if calendar is not None:
            self._calendar = calendar
        if alerts is not None:
            self._alerts = alerts
        if allocation is not None:
            self._allocation = allocation
        if ops_journal is not None:
            self._ops_journal = ops_journal

    def bind_credit_admission_checker(
        self,
        checker: Callable[[AccountRef, NormalizedOrder, QuoteSnapshot | None], Any],
    ) -> None:
        self._credit_admission_checker = checker

    def load_switches_from_db(self) -> None:
        self.switches.clear()
        for row in self.repo.load_risk_switches():
            self.switches[(row.scope, row.scope_id)] = row
        self.load_counters_from_db(self.today)

    def load_counters_from_db(self, trading_day: str | None = None) -> None:
        day = trading_day if trading_day is not None else self.today
        self.daily_actions = self.repo.load_daily_actions(day)
        self.breaker_counts = self.repo.load_strategy_breakers(day)

    def _index_open_side(self, order: Order) -> None:
        uid = order.order_uid
        prev_loc = self._open_order_loc.pop(uid, None)
        if prev_loc is not None:
            bucket = self._open_side_index.get(prev_loc)
            if bucket is not None:
                bucket.pop(uid, None)
                if not bucket:
                    del self._open_side_index[prev_loc]
        if (not order.is_terminal) and order.symbol and order.side in (Side.BUY, Side.SELL):
            loc = (order.account_id, order.symbol, order.side)
            self._open_side_index.setdefault(loc, {})[uid] = (order.price_type, order.price_e4)
            self._open_order_loc[uid] = loc

    def rebuild_from_orders(self, orders: Iterable[Order], today: str | None = None) -> None:
        day_changed = today is not None and today != self.today
        if today is not None:
            self.today = today
        self.state.clear()
        self.strategy_state.clear()
        self._open_side_index.clear()
        self._open_order_loc.clear()
        for o in orders:
            contrib = order_risk_contrib(
                o,
                self.today,
                count_buy_to_return_in_daily_buy=self.count_buy_to_return_in_daily_buy,
            )
            self.state[o.account_id] = self.state.get(o.account_id, ZERO_CONTRIB) + contrib
            self.strategy_state[o.strategy_id] = self.strategy_state.get(o.strategy_id, ZERO_CONTRIB) + contrib
            self._index_open_side(o)
        if day_changed:
            self._daily_action_warned.clear()
            self._cancel_ratio_warned.clear()
            self.load_counters_from_db(self.today)

    def apply_delta(self, old: Order | None, new: Order) -> None:
        """Called strictly in UnitOfWork.after_commit_state (zero drift)."""
        c_new = order_risk_contrib(
            new, self.today, count_buy_to_return_in_daily_buy=self.count_buy_to_return_in_daily_buy
        )
        c_old = order_risk_contrib(
            old, self.today, count_buy_to_return_in_daily_buy=self.count_buy_to_return_in_daily_buy
        )
        delta = c_new - c_old
        self.state[new.account_id] = self.state.get(new.account_id, ZERO_CONTRIB) + delta
        self.strategy_state[new.strategy_id] = self.strategy_state.get(new.strategy_id, ZERO_CONTRIB) + delta
        self._index_open_side(new)

    def get_contrib(self, account_id: str) -> RiskContrib:
        return self.state.get(account_id, ZERO_CONTRIB)

    def get_strategy_contrib(self, strategy_id: str) -> RiskContrib:
        return self.strategy_state.get(strategy_id, ZERO_CONTRIB)

    def daily_action_counts(self, account_id: str) -> tuple[int, int]:
        """Return ``(place_count, cancel_count)`` for ``account_id`` on ``self.today``."""
        return (
            self.daily_actions.get((account_id, "PLACE"), 0),
            self.daily_actions.get((account_id, "CANCEL"), 0),
        )

    def daily_action_total(self, account_id: str) -> int:
        p, c = self.daily_action_counts(account_id)
        return p + c

    def record_daily_action(
        self,
        uow: UnitOfWork,
        account_id: str,
        kind: Literal["PLACE", "CANCEL"],
    ) -> int:
        """Persist +1 into ``account_daily_actions`` inside caller's UoW (before dispatch to Agent, §6.3)."""
        day = self.today
        new_n = self.repo.increment_daily_action(uow, account_id, day, kind)
        rc = self._acct_cfg.get(account_id, self._default_acct_cfg)

        def _after_state() -> None:
            if self.today == day:
                self.daily_actions[(account_id, kind)] = new_n

        uow.after_commit_state(_after_state)

        def _after_io() -> None:
            if self._alerts is None or self.today != day:
                return
            places, cancels = self.daily_action_counts(account_id)
            total = places + cancels
            if (
                rc.warn_daily_actions is not None
                and total >= rc.warn_daily_actions
                and (account_id, day) not in self._daily_action_warned
            ):
                self._daily_action_warned.add((account_id, day))
                self._alerts.emit(
                    "DAILY_ACTIONS_WARN",
                    level="WARNING",
                    msg=f"account {account_id} daily actions reached {total} (warn={rc.warn_daily_actions})",
                    data={"account_id": account_id, "total": total, "places": places, "cancels": cancels},
                )
            if (
                kind == "CANCEL"
                and rc.warn_cancel_ratio_pct is not None
                and places > 0
                and cancels * 100 >= places * rc.warn_cancel_ratio_pct
                and (account_id, day) not in self._cancel_ratio_warned
            ):
                self._cancel_ratio_warned.add((account_id, day))
                self._alerts.emit(
                    "CANCEL_RATIO_WARN",
                    level="WARNING",
                    msg=f"account {account_id} cancel ratio {cancels}/{places} reached {rc.warn_cancel_ratio_pct}%",
                    data={"account_id": account_id, "places": places, "cancels": cancels},
                )

        uow.after_commit_io(_after_io)
        return new_n

    def _strategy_limits(self, strategy_id: str) -> StrategyLimitsSnapshot | None:
        if self._strategy_registry is None:
            return None
        snap = self._strategy_registry.generation.strategies.get(strategy_id)
        return snap.limits if snap is not None else None

    def _is_shared_account(self, account_id: str) -> bool:
        if self._strategy_registry is None:
            return False
        aa = self._strategy_registry.generation.alloc_accounts.get(account_id)
        return aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING")

    def _account_self_trade_mode(self, account_id: str) -> str:
        if self._strategy_registry is not None:
            aa = self._strategy_registry.generation.alloc_accounts.get(account_id)
            if aa is not None and aa.state in ("ENABLING", "ACTIVE", "DISABLING"):
                return aa.config.self_trade
        return self.config.self_trade.mode

    def _self_trade_peer_accounts(self, account_id: str) -> set[str]:
        if not self._has_explicit_control_groups:
            peers = {acc for (acc, _sym, _side) in self._open_side_index}
            peers.add(account_id)
            return peers
        grp = self._control_group_by_acct.get(account_id)
        return set(grp) if grp is not None else {account_id}

    def _check_self_trade(self, account_id: str, norm: NormalizedOrder) -> str | None:
        """Rule 6a: cross-account self-trade interlock across ``control_groups`` (§6.2)."""
        if norm.side not in (Side.BUY, Side.SELL) or not norm.symbol:
            return None
        opp_side = Side.SELL if norm.side is Side.BUY else Side.BUY
        my_rank = _SELF_TRADE_RANK.get(self._account_self_trade_mode(account_id), 0)
        for peer in self._self_trade_peer_accounts(account_id):
            opp_orders = self._open_side_index.get((peer, norm.symbol, opp_side))
            if not opp_orders:
                continue
            peer_rank = _SELF_TRADE_RANK.get(self._account_self_trade_mode(peer), 0)
            eff_mode = _SELF_TRADE_BY_RANK[max(my_rank, peer_rank)]
            if eff_mode == "off":
                continue
            if eff_mode == "reject_any":
                return (
                    f"self-trade blocked (reject_any): opposite {opp_side.value} order open on {peer} for {norm.symbol}"
                )
            # reject_crossable: any market order on either side, or buy_px >= sell_px
            for opp_pt, opp_px in opp_orders.values():
                if norm.price_type is not PriceType.LIMIT or opp_pt is not PriceType.LIMIT:
                    return (
                        f"self-trade blocked (reject_crossable/market): opposite {opp_side.value} "
                        f"order open on {peer} for {norm.symbol}"
                    )
                if norm.side is Side.BUY and norm.price_e4 >= opp_px:
                    return (
                        f"self-trade blocked (reject_crossable): BUY {norm.price_e4} >= SELL {opp_px} "
                        f"on {peer} for {norm.symbol}"
                    )
                if norm.side is Side.SELL and opp_px >= norm.price_e4:
                    return (
                        f"self-trade blocked (reject_crossable): BUY {opp_px} >= SELL {norm.price_e4} "
                        f"on {peer} for {norm.symbol}"
                    )
        return None

    def trip_strategy_breaker_in_uow(
        self,
        uow: UnitOfWork,
        *,
        strategy_id: str,
        consecutive: int,
        threshold: int,
        now_us: int,
        trigger_order_uid: int | None = None,
    ) -> int:
        """Atomically pause STRATEGY + enqueue PAUSE cancel job + audit/alloc_requests inside caller's UoW (§6.3)."""
        reason = "STRATEGY_REJECT_STORM"
        self.set_switch(
            uow,
            scope="STRATEGY",
            scope_id=strategy_id,
            paused=True,
            reason=reason,
            actor="system:breaker",
        )
        job_id = enqueue_cancel_job(
            uow,
            kind="PAUSE",
            scope="STRATEGY",
            scope_id=strategy_id,
            actor="system:breaker",
            reason=reason,
            now_us=now_us,
        )
        detail = {
            "strategy_id": strategy_id,
            "consecutive": consecutive,
            "threshold": threshold,
            "cancel_job_id": job_id,
            "trigger_order_uid": trigger_order_uid,
        }
        detail_json = json.dumps(detail, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        req_id = f"auto-breaker:{strategy_id}:{self.today}:{now_us}:{trigger_order_uid or 0}"
        self.repo.insert_alloc_request_or_ignore(
            uow,
            request_id=req_id,
            op="AUTO_PAUSE_BREAKER",
            params_sha256=hashlib.sha256(detail_json.encode("utf-8")).hexdigest(),
            result_json=detail_json,
            actor="system:breaker",
            ts_us=now_us,
        )
        self.repo.insert_audit(
            uow,
            now_us=now_us,
            actor="system:breaker",
            action="STRATEGY_REJECT_STORM",
            target=f"STRATEGY:{strategy_id}",
            detail=detail,
        )
        if self._ops_journal is not None:
            oj = self._ops_journal
            uow.after_commit_io(
                lambda: oj.write_auto_committed(
                    request_id=req_id,
                    op="AUTO_PAUSE_BREAKER",
                    actor="system:breaker",
                    result=detail,
                    ts_us=now_us,
                )
            )
        if self._alerts is not None:
            alerts = self._alerts
            uow.after_commit_io(
                lambda: alerts.emit(
                    "STRATEGY_REJECT_STORM",
                    level="CRITICAL",
                    msg=(
                        f"strategy {strategy_id} auto-paused after {consecutive} consecutive rejects "
                        f"(threshold={threshold}, cancel_job={job_id})"
                    ),
                    data=detail,
                )
            )
        return job_id

    def on_order_committed_in_uow(self, uow: UnitOfWork, order: Order) -> bool:
        """Update persistent ``strategy_breaker`` & ``orders.breaker_mark`` inside caller's existing UoW (§6.3).

        Returns True if this call tripped the reject-storm breaker.
        """
        day = self.today
        if order.trading_day != day:
            return False
        sid = order.strategy_id
        now_us = self._clock.now_us()

        # Bit 2: order accepted by broker (incl. first seen as CANCELLED with broker_order_id, excl.
        # SUBMITTING/SUBMITTED/UNKNOWN/REJECTED) or filled -> reset once per uid (B2 R2 carry-over)
        accepted_by_broker = (
            order.state in _ACCEPTED_OR_FILLED_STATES
            or order.filled_qty > 0
            or (order.state not in _NON_ACCEPTED_STATES and order.broker_order_id is not None)
        )
        if accepted_by_broker and (order.breaker_mark & BREAKER_MARK_CLEARED) == 0:
            order.breaker_mark |= BREAKER_MARK_CLEARED
            uow.execute(
                "UPDATE orders SET breaker_mark = ? WHERE order_uid = ?",
                (order.breaker_mark, order.order_uid),
            )
            self.repo.upsert_strategy_breaker(uow, sid, day, 0, now_us)
            uow.after_commit_state(lambda: self.breaker_counts.__setitem__(sid, 0) if self.today == day else None)
            return False

        # Bit 1: strategy/business reject -> increment consecutive reject counter at most once per uid
        # Transient/infrastructure rejects (E_NOT_DELIVERED, E_BUSY, E_DEADLINE_EXCEEDED, offline/not-ready) and
        # operator E_MANUAL_RESOLVED are excluded from tripping the strategy reject breaker.
        if (
            order.state is OrderState.REJECTED
            and order.reject_code not in _BREAKER_EXCLUDED_REJECT_CODES
            and (order.breaker_mark & BREAKER_MARK_REJECTED) == 0
        ):
            order.breaker_mark |= BREAKER_MARK_REJECTED
            uow.execute(
                "UPDATE orders SET breaker_mark = ? WHERE order_uid = ?",
                (order.breaker_mark, order.order_uid),
            )
            prev = self.repo.read_strategy_breaker_in_uow(uow, sid, day)
            new_cnt = prev + 1
            self.repo.upsert_strategy_breaker(uow, sid, day, new_cnt, now_us)
            uow.after_commit_state(lambda: self.breaker_counts.__setitem__(sid, new_cnt) if self.today == day else None)
            lim = self._strategy_limits(sid)
            if lim is not None and lim.max_consecutive_rejects is not None and new_cnt >= lim.max_consecutive_rejects:
                self.trip_strategy_breaker_in_uow(
                    uow,
                    strategy_id=sid,
                    consecutive=new_cnt,
                    threshold=lim.max_consecutive_rejects,
                    now_us=now_us,
                    trigger_order_uid=order.order_uid,
                )
                return True
        return False

    def check_breaker_on_limit_change_in_uow(
        self,
        uow: UnitOfWork,
        strategy_id: str,
        new_max_consecutive_rejects: int | None,
    ) -> bool:
        """If ``consecutive >= new_max_consecutive_rejects`` on limit update, trip breaker in same UoW (§9.5)."""
        if new_max_consecutive_rejects is None:
            return False
        cur = self.repo.read_strategy_breaker_in_uow(uow, strategy_id, self.today)
        if cur >= new_max_consecutive_rejects:
            self.trip_strategy_breaker_in_uow(
                uow,
                strategy_id=strategy_id,
                consecutive=cur,
                threshold=new_max_consecutive_rejects,
                now_us=self._clock.now_us(),
            )
            return True
        return False

    def is_paused(self, account_id: str, owner_strategy_id: str) -> tuple[bool, str]:
        for scope, sid in (
            ("GLOBAL", "*"),
            ("ACCOUNT", account_id),
            ("STRATEGY", owner_strategy_id),
        ):
            sw = self.switches.get((scope, sid))
            if sw is not None and sw.paused:
                return True, f"{scope}:{sid} paused ({sw.reason or ''})"
        return False, ""

    def set_switch(
        self,
        uow: UnitOfWork,
        *,
        scope: str,
        scope_id: str,
        paused: bool,
        reason: str | None,
        actor: str,
    ) -> RiskSwitchRow:
        if scope not in ("GLOBAL", "ACCOUNT", "STRATEGY"):
            raise GatewayError("E_INVALID_PARAM", f"invalid risk switch scope: {scope}")
        eff_id = "*" if scope == "GLOBAL" else scope_id
        now_us = self._clock.now_us()
        self.repo.upsert_risk_switch(
            uow,
            scope=scope,
            scope_id=eff_id,
            paused=paused,
            reason=reason,
            actor=actor,
            now_us=now_us,
        )
        row = RiskSwitchRow(scope=scope, scope_id=eff_id, paused=paused, reason=reason, actor=actor, ts_us=now_us)
        uow.after_commit_state(lambda: self.switches.__setitem__((scope, eff_id), row))
        # §6.3: resume(STRATEGY) resets ONLY that strategy's reject-breaker counter; other scopes leave it intact.
        if scope == "STRATEGY" and not paused:
            day = self.today
            self.repo.upsert_strategy_breaker(uow, eff_id, day, 0, now_us)
            uow.after_commit_state(
                lambda: self.breaker_counts.__setitem__(eff_id, 0) if self.today == day else None
            )
        return row

    def check_cancel_rate(self, account_id: str) -> None:
        """Rule 11: cancel rate limit (transient -> raises E_RISK_CANCEL_RATE, never blocked by Kill Switch)."""
        rc = self._acct_cfg.get(account_id, self._default_acct_cfg)
        now_m = self._clock.mono()
        bucket = self._acct_cancel_buckets.get(account_id)
        if bucket is None:
            burst = max(1, int(rc.cancels_per_sec * 2))
            bucket = TokenBucket(rc.cancels_per_sec, burst, now_m)
            self._acct_cancel_buckets[account_id] = bucket
        if not bucket.allow(now_m):
            raise GatewayError(E_RISK_CANCEL_RATE, f"cancel rate limit exceeded on {account_id}")

    def check(
        self,
        acct: AccountRef,
        norm: NormalizedOrder,
        *,
        quote: QuoteSnapshot | None = None,
        instrument: InstrumentDetail | None = None,
    ) -> RiskDecision:
        """Execute Rule 0 + §8.2 rules 1..10 (+ 6a self-trade & per-strategy limits) in exact order.

        Rules 0-2 raise GatewayError directly (transient, not persisted, never increment breaker).
        Rules 3-10 (+ 6a) return RiskDecision(ok=False, code=...) for persisted REJECTED + ack.
        """
        rc = self._acct_cfg.get(acct.account_id, self._default_acct_cfg)

        # Rule 0a: Trading session guard (enforce or shared account -> E_MARKET_CLOSED 4017, never blocks cancels)
        if self.config.session_guard == "enforce" or self._is_shared_account(acct.account_id):
            if self._calendar is None:
                raise GatewayError(E_MARKET_CLOSED, "trading calendar unavailable")
            allowed, cal_reason = self._calendar.can_place_order()
            if not allowed:
                raise GatewayError(E_MARKET_CLOSED, cal_reason)

        # Rule 0b: Account daily actions cap (PLACE + CANCEL; cancels are never blocked -> E_RISK_DAILY_ACTIONS 4019)
        if rc.max_daily_actions is not None and self.daily_action_total(acct.account_id) >= rc.max_daily_actions:
            raise GatewayError(
                E_RISK_DAILY_ACTIONS,
                f"account {acct.account_id} daily actions cap reached ({rc.max_daily_actions})",
            )

        # Rule 1: Kill Switch (GLOBAL / ACCOUNT / STRATEGY)
        paused, pause_reason = self.is_paused(acct.account_id, norm.strategy_id)
        if paused:
            raise GatewayError(E_RISK_PAUSED, pause_reason)

        # Rule 2: Order rate limit (global + account + owner)
        now_m = self._clock.mono()
        if not self._global_order_bucket.allow(now_m):
            raise GatewayError(E_RISK_RATE, "global order rate limit exceeded")
        acct_b = self._acct_order_buckets.get(acct.account_id)
        if acct_b is None:
            acct_b = TokenBucket(rc.orders_per_sec, rc.burst, now_m)
            self._acct_order_buckets[acct.account_id] = acct_b
        if not acct_b.allow(now_m):
            raise GatewayError(E_RISK_RATE, f"account order rate limit exceeded: {acct.account_id}")
        owner_key = (acct.account_id, norm.strategy_id)
        owner_b = self._owner_order_buckets.get(owner_key)
        if owner_b is None:
            owner_b = TokenBucket(rc.orders_per_sec, rc.burst, now_m)
            self._owner_order_buckets[owner_key] = owner_b
        if not owner_b.allow(now_m):
            raise GatewayError(E_RISK_RATE, f"owner order rate limit exceeded: {norm.strategy_id}")

        # Shared CREDIT admission gate MUST run BEFORE the NON_TRADE early return (§7) so
        # DIRECT_REPAY(32) can NEVER bypass credit blocks, lock, owner 4D, headroom, or maint ratio checks.
        credit_dec: Any | None = None
        is_shared_credit_active = False
        if self._strategy_registry is not None:
            aa_pre = self._strategy_registry.generation.alloc_accounts.get(acct.account_id)
            if aa_pre is not None and aa_pre.account_type == "CREDIT" and aa_pre.state == "ACTIVE":
                is_shared_credit_active = True
                # Preserve HEAD allocation.py:590 alloc_freeze check (incl. RESTORE_DEFERRED) before NON_TRADE & 6c
                if self._allocation is not None:
                    if norm.biz is OrderBiz.DIRECT_REPAY:
                        frozen_cash = self._allocation.effective_frozen_sides(acct.account_id, CASH_SYMBOL)
                        if frozen_cash:
                            return RiskDecision(
                                ok=False,
                                ref_price_e4=0,
                                notional_e4=norm.amount_e4 or 0,
                                code=E_ALLOC_FROZEN,
                                msg=f"allocation frozen for {acct.account_id}/{CASH_SYMBOL} (DIRECT_REPAY)",
                            )
                    elif norm.side in self._allocation.effective_frozen_sides(acct.account_id, norm.symbol):
                        return RiskDecision(
                            ok=False,
                            ref_price_e4=0,
                            notional_e4=norm.price_e4 * norm.qty,
                            code=E_ALLOC_FROZEN,
                            msg=f"allocation frozen for {acct.account_id}/{norm.symbol} ({norm.side.value})",
                        )
                if self._credit_admission_checker is None:
                    return RiskDecision(
                        ok=False,
                        ref_price_e4=0,
                        notional_e4=norm.amount_e4 or 0,
                        code=E_ACCOUNT_NOT_READY,
                        msg="shared CREDIT admission checker not bound",
                    )
                credit_dec = self._credit_admission_checker(acct, norm, quote)
                if credit_dec is None or not credit_dec.ok:
                    return RiskDecision(
                        ok=False,
                        ref_price_e4=0,
                        notional_e4=norm.amount_e4 or (norm.price_e4 * norm.qty),
                        code=credit_dec.code if credit_dec is not None else E_ACCOUNT_NOT_READY,
                        msg=(credit_dec.msg or "credit admission rejected")
                        if credit_dec is not None
                        else "credit admission rejected",
                        credit_decision=credit_dec,
                    )

        # NON_TRADE (RETURN_STOCK, DIRECT_REPAY): governed only by pause switch (rule 1) and
        # rate limit (rule 2) on non-shared accounts, and additionally by credit admission above on shared CREDIT.
        if norm.risk_class is RiskClass.NON_TRADE:
            return RiskDecision(
                ok=True,
                ref_price_e4=0,
                notional_e4=norm.amount_e4 or 0,
                credit_decision=credit_dec,
            )

        # Rule 3: Symbol blacklist (global U account)
        if norm.symbol in self.global_blacklist or norm.symbol in rc.blacklist:
            return RiskDecision(ok=False, code=E_RISK_BLACKLIST, msg=f"{norm.symbol} is blacklisted")

        # Rule 4: Reference price determination
        down_lim, up_lim = (
            sanitize_limit_prices(instrument.down_limit_e4, instrument.up_limit_e4)
            if instrument is not None
            else (None, None)
        )
        ref_px = self._resolve_ref_price_e4(norm, quote=quote, down_limit_e4=down_lim, up_limit_e4=up_lim, rc=rc)
        if ref_px is None or ref_px <= 0:
            return RiskDecision(ok=False, code=E_RISK_NO_REF_PRICE, msg=f"no reference price for {norm.symbol}")

        ord_notional = notional_e4(ref_px, norm.qty)

        # Rule 5: Max single order qty & notional
        if rc.max_order_qty is not None and norm.qty > rc.max_order_qty:
            return RiskDecision(
                ok=False,
                ref_price_e4=ref_px,
                notional_e4=ord_notional,
                code=E_RISK_QTY,
                msg=f"qty {norm.qty} > max_order_qty {rc.max_order_qty}",
            )
        if rc.max_order_notional_e4 is not None and ord_notional > rc.max_order_notional_e4:
            return RiskDecision(
                ok=False,
                ref_price_e4=ref_px,
                notional_e4=ord_notional,
                code=E_RISK_NOTIONAL,
                msg=f"notional_e4 {ord_notional} > max {rc.max_order_notional_e4}",
            )

        # Rule 6: Price band (LIMIT orders)
        if norm.price_type is PriceType.LIMIT:
            if down_lim is not None and up_lim is not None:
                if norm.price_e4 < down_lim or norm.price_e4 > up_lim:
                    return RiskDecision(
                        ok=False,
                        ref_price_e4=ref_px,
                        notional_e4=ord_notional,
                        code=E_RISK_PRICE_BAND,
                        msg=f"price_e4 {norm.price_e4} outside [{down_lim}, {up_lim}]",
                    )
            if rc.max_price_deviation_bp is not None and quote is not None and quote.last_e4 and quote.last_e4 > 0:
                diff = abs(norm.price_e4 - quote.last_e4)
                if diff * 10_000 > quote.last_e4 * rc.max_price_deviation_bp:
                    return RiskDecision(
                        ok=False,
                        ref_price_e4=ref_px,
                        notional_e4=ord_notional,
                        code=E_RISK_PRICE_BAND,
                        msg=f"price deviation exceeds {rc.max_price_deviation_bp}bp from last_e4={quote.last_e4}",
                    )

        # Rule 6a: Self-trade interlock across control_groups (E_RISK_SELF_TRADE 4016)
        st_reason = self._check_self_trade(acct.account_id, norm)
        if st_reason is not None:
            return RiskDecision(
                ok=False,
                ref_price_e4=ref_px,
                notional_e4=ord_notional,
                code=E_RISK_SELF_TRADE,
                msg=st_reason,
            )

        # Rules 6b & 6c: Shared-account allocation freeze, cash/sellable balance, and odd-lot check (§6.2)
        if self._allocation is not None and self._strategy_registry is not None:
            aa = self._strategy_registry.generation.alloc_accounts.get(acct.account_id)
            if aa is not None and aa.state == "ACTIVE":
                phys_qty = self.cache.position_total_qty(acct.account_id, norm.symbol)
                if is_shared_credit_active:
                    # §7: 6b replaced by §5.3 credit admission above; keep 6c odd-lot check for 34/31 only
                    if norm.biz in (OrderBiz.COLLATERAL_SELL, OrderBiz.SELL_TO_REPAY):
                        rem = norm.qty % 100
                        if rem != 0 and phys_qty is not None and rem != (phys_qty % 100):
                            return RiskDecision(
                                ok=False,
                                ref_price_e4=ref_px,
                                notional_e4=ord_notional,
                                code=E_ALLOC_QTY,
                                msg=f"odd-lot sell {rem} must match physical account odd-lot {phys_qty % 100}",
                            )
                else:
                    alloc_ok, alloc_code, alloc_msg = self._allocation.check_pretrade(
                        account_id=acct.account_id,
                        owner=norm.strategy_id,
                        symbol=norm.symbol,
                        side=norm.side,
                        qty=norm.qty,
                        ref_price_e4=ref_px,
                        fee_ver=aa.fee_ver,
                        phys_total_qty=phys_qty,
                    )
                    if not alloc_ok:
                        return RiskDecision(
                            ok=False,
                            ref_price_e4=ref_px,
                            notional_e4=ord_notional,
                            code=alloc_code,
                            msg=alloc_msg,
                        )

        cur = self.state.get(acct.account_id, ZERO_CONTRIB)
        s_cur = self.strategy_state.get(norm.strategy_id, ZERO_CONTRIB)
        s_lim = self._strategy_limits(norm.strategy_id)

        # Rule 7: Daily buy notional (account limit + hot per-strategy cross-account limit)
        daily_set = _EXT_DAILY_BUY_BIZ if self.count_buy_to_return_in_daily_buy else _BASE_DAILY_BUY_BIZ
        if norm.biz in daily_set:
            if rc.max_daily_buy_notional_e4 is not None:
                projected_daily = cur.day_buy_filled_e4 + cur.day_buy_open_e4 + ord_notional
                if projected_daily > rc.max_daily_buy_notional_e4:
                    return RiskDecision(
                        ok=False,
                        ref_price_e4=ref_px,
                        notional_e4=ord_notional,
                        code=E_RISK_DAILY_BUY,
                        msg=f"daily buy {projected_daily} > max {rc.max_daily_buy_notional_e4}",
                    )
            if s_lim is not None and s_lim.max_daily_buy_notional_e4 is not None:
                proj_strat_daily = s_cur.day_buy_filled_e4 + s_cur.day_buy_open_e4 + ord_notional
                if proj_strat_daily > s_lim.max_daily_buy_notional_e4:
                    return RiskDecision(
                        ok=False,
                        ref_price_e4=ref_px,
                        notional_e4=ord_notional,
                        code=E_RISK_DAILY_BUY,
                        msg=f"strategy daily buy {proj_strat_daily} > max {s_lim.max_daily_buy_notional_e4}",
                    )

        # Rule 8: Gross exposure (OPEN_LONG U OPEN_SHORT only; REDUCE incl. BUY_TO_RETURN always exempt!)
        if norm.risk_class in (RiskClass.OPEN_LONG, RiskClass.OPEN_SHORT) and rc.max_gross_exposure_e4 is not None:
            if rc.require_position_snapshot and not self.cache.has_position_snapshot(acct.account_id):
                return RiskDecision(
                    ok=False,
                    ref_price_e4=ref_px,
                    notional_e4=ord_notional,
                    code=E_RISK_EXPOSURE,
                    msg="position snapshot required for gross exposure check",
                )
            long_mv = self.cache.long_mv_e4(acct.account_id)
            short_mv = self.cache.short_mv_e4(acct)
            projected_exp = long_mv + short_mv + cur.open_long_e4 + cur.open_short_e4 + ord_notional
            if projected_exp > rc.max_gross_exposure_e4:
                return RiskDecision(
                    ok=False,
                    ref_price_e4=ref_px,
                    notional_e4=ord_notional,
                    code=E_RISK_EXPOSURE,
                    msg=f"gross exposure {projected_exp} > max {rc.max_gross_exposure_e4}",
                )

        # Rule 9: Credit maintenance ratio (MARGIN_BUY, SHORT_SELL)
        if norm.biz in (OrderBiz.MARGIN_BUY, OrderBiz.SHORT_SELL) and rc.min_maintenance_ratio_bp is not None:
            ratio_bp = self.cache.maintenance_ratio_bp(acct.account_id)
            if ratio_bp is None or ratio_bp < rc.min_maintenance_ratio_bp:
                return RiskDecision(
                    ok=False,
                    ref_price_e4=ref_px,
                    notional_e4=ord_notional,
                    code=E_RISK_MARGIN_RATIO,
                    msg=f"maintenance_ratio_bp {ratio_bp} < min {rc.min_maintenance_ratio_bp}",
                )

        # Rule 10: Max open orders (account limit + hot per-strategy cross-account limit)
        if rc.max_open_orders is not None and (cur.open_orders + 1) > rc.max_open_orders:
            return RiskDecision(
                ok=False,
                ref_price_e4=ref_px,
                notional_e4=ord_notional,
                code=E_RISK_OPEN_ORDERS,
                msg=f"open_orders {cur.open_orders + 1} > max {rc.max_open_orders}",
            )
        if s_lim is not None and s_lim.max_open_orders is not None and (s_cur.open_orders + 1) > s_lim.max_open_orders:
            return RiskDecision(
                ok=False,
                ref_price_e4=ref_px,
                notional_e4=ord_notional,
                code=E_RISK_OPEN_ORDERS,
                msg=f"strategy open_orders {s_cur.open_orders + 1} > max {s_lim.max_open_orders}",
            )

        return RiskDecision(ok=True, ref_price_e4=ref_px, notional_e4=ord_notional, credit_decision=credit_dec)

    @staticmethod
    def _resolve_ref_price_e4(
        norm: NormalizedOrder,
        *,
        quote: QuoteSnapshot | None,
        down_limit_e4: int | None,
        up_limit_e4: int | None,
        rc: CompiledAccountRisk,
    ) -> int | None:
        if norm.price_type is PriceType.LIMIT:
            return norm.price_e4

        if norm.side is Side.BUY:
            if norm.protect_price_e4 is not None and norm.protect_price_e4 > 0:
                return norm.protect_price_e4
            if up_limit_e4 is not None and up_limit_e4 > 0:
                return up_limit_e4
            if quote is not None:
                if quote.ask_px_e4 and quote.ask_px_e4[0] > 0:
                    return apply_slippage_buy_e4(quote.ask_px_e4[0], rc.market_slippage_bp)
                if quote.last_e4 is not None and quote.last_e4 > 0:
                    return apply_slippage_buy_e4(quote.last_e4, rc.market_slippage_bp)
            return None

        # SELL side market order
        if norm.protect_price_e4 is not None and norm.protect_price_e4 > 0:
            return norm.protect_price_e4
        if quote is not None:
            if quote.last_e4 is not None and quote.last_e4 > 0:
                return apply_slippage_sell_e4(quote.last_e4, rc.market_slippage_bp)
            if quote.bid_px_e4 and quote.bid_px_e4[0] > 0:
                return apply_slippage_sell_e4(quote.bid_px_e4[0], rc.market_slippage_bp)
        if down_limit_e4 is not None and down_limit_e4 > 0:
            return down_limit_e4
        return None
