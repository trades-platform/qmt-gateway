"""Centralized RiskEngine with _e4 fixed-point accumulators, pure delta updates, and Kill Switch (§8)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import AccountRiskConfig, RiskConfig
from qmt_gateway.constants import (
    E_RISK_BLACKLIST,
    E_RISK_CANCEL_RATE,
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
)
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import OrderBiz, PriceType, RiskClass, Side
from qmt_gateway.domain.mapping import NormalizedOrder
from qmt_gateway.domain.models import InstrumentDetail, Order, QuoteSnapshot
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
    """Pure function mapping an Order to its RiskContrib (UNKNOWN counts as live/open)."""
    if order is None:
        return ZERO_CONTRIB
    live = not order.is_terminal
    rem = (order.ref_price_e4 or 0) * max(0, order.qty - order.filled_qty) if live else 0
    daily_set = _EXT_DAILY_BUY_BIZ if count_buy_to_return_in_daily_buy else _BASE_DAILY_BUY_BIZ
    daily = (order.biz in daily_set) and (order.trading_day == today)
    return RiskContrib(
        open_long_e4=rem if order.risk_class is RiskClass.OPEN_LONG else 0,
        open_short_e4=rem if order.risk_class is RiskClass.OPEN_SHORT else 0,
        day_buy_open_e4=rem if daily else 0,
        day_buy_filled_e4=order.filled_amount_e4 if daily else 0,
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
    )


class RiskEngine:
    """Pre-trade risk checks, pure-delta accumulators, rate limiters, and persisted Kill Switch (§8)."""

    def __init__(
        self,
        config: RiskConfig,
        db: Database,
        repo: GatewayRepo,
        cache: AccountCache,
        *,
        clock: Clock | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.repo = repo
        self.cache = cache
        self._clock = clock or SystemClock()

        self.today: str = self._clock.trading_day()
        self.count_buy_to_return_in_daily_buy: bool = config.count_buy_to_return_in_daily_buy
        self.global_blacklist: frozenset[str] = frozenset(s.upper() for s in config.global_cfg.blacklist)
        self._acct_cfg: dict[str, CompiledAccountRisk] = {
            acc_id: _compile_account_risk(rc) for acc_id, rc in config.accounts.items()
        }
        self._default_acct_cfg = _compile_account_risk(AccountRiskConfig())

        # Pure-delta accumulators keyed by account_id
        self.state: dict[str, RiskContrib] = {}

        # Persisted Kill Switch: (scope, scope_id) -> RiskSwitchRow
        self.switches: dict[tuple[str, str], RiskSwitchRow] = {}

        # Lazy rate limit buckets
        now_m = self._clock.mono()
        self._global_order_bucket = TokenBucket(config.global_cfg.orders_per_sec, config.global_cfg.burst, now_m)
        self._acct_order_buckets: dict[str, TokenBucket] = {}
        self._owner_order_buckets: dict[tuple[str, str], TokenBucket] = {}
        self._acct_cancel_buckets: dict[str, TokenBucket] = {}

    def load_switches_from_db(self) -> None:
        self.switches.clear()
        for row in self.repo.load_risk_switches():
            self.switches[(row.scope, row.scope_id)] = row

    def rebuild_from_orders(self, orders: Iterable[Order], today: str | None = None) -> None:
        if today is not None:
            self.today = today
        self.state.clear()
        for o in orders:
            cur = self.state.get(o.account_id, ZERO_CONTRIB)
            self.state[o.account_id] = cur + order_risk_contrib(
                o,
                self.today,
                count_buy_to_return_in_daily_buy=self.count_buy_to_return_in_daily_buy,
            )

    def apply_delta(self, old: Order | None, new: Order) -> None:
        """Called strictly in UnitOfWork.after_commit_state (zero drift)."""
        cur = self.state.get(new.account_id, ZERO_CONTRIB)
        c_new = order_risk_contrib(
            new, self.today, count_buy_to_return_in_daily_buy=self.count_buy_to_return_in_daily_buy
        )
        c_old = order_risk_contrib(
            old, self.today, count_buy_to_return_in_daily_buy=self.count_buy_to_return_in_daily_buy
        )
        self.state[new.account_id] = cur + (c_new - c_old)

    def get_contrib(self, account_id: str) -> RiskContrib:
        return self.state.get(account_id, ZERO_CONTRIB)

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
        """Execute §8.2 rules 1..10 in exact order.

        Rules 1-2 raise GatewayError directly (transient, not persisted).
        Rules 3-10 return RiskDecision(ok=False, code=...) for persisted REJECTED + ack.
        """
        rc = self._acct_cfg.get(acct.account_id, self._default_acct_cfg)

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

        # NON_TRADE (RETURN_STOCK, DIRECT_REPAY): governed only by pause switch (rule 1) and
        # rate limit (rule 2), exempting rule 10 (max_open_orders) so repay/return stock is never
        # blocked when open orders are at cap (PM ruling on Opus P2-11).
        if norm.risk_class is RiskClass.NON_TRADE:
            return RiskDecision(ok=True, ref_price_e4=0, notional_e4=norm.amount_e4 or 0)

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

        cur = self.state.get(acct.account_id, ZERO_CONTRIB)

        # Rule 7: Daily buy notional (DAILY_BUY set; REDUCE/BUY_TO_RETURN exempt unless configured)
        daily_set = _EXT_DAILY_BUY_BIZ if self.count_buy_to_return_in_daily_buy else _BASE_DAILY_BUY_BIZ
        if norm.biz in daily_set and rc.max_daily_buy_notional_e4 is not None:
            projected_daily = cur.day_buy_filled_e4 + cur.day_buy_open_e4 + ord_notional
            if projected_daily > rc.max_daily_buy_notional_e4:
                return RiskDecision(
                    ok=False,
                    ref_price_e4=ref_px,
                    notional_e4=ord_notional,
                    code=E_RISK_DAILY_BUY,
                    msg=f"daily buy {projected_daily} > max {rc.max_daily_buy_notional_e4}",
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

        # Rule 10: Max open orders
        if rc.max_open_orders is not None and (cur.open_orders + 1) > rc.max_open_orders:
            return RiskDecision(
                ok=False,
                ref_price_e4=ref_px,
                notional_e4=ord_notional,
                code=E_RISK_OPEN_ORDERS,
                msg=f"open_orders {cur.open_orders + 1} > max {rc.max_open_orders}",
            )

        return RiskDecision(ok=True, ref_price_e4=ref_px, notional_e4=ord_notional)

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
