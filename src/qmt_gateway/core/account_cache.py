"""Account asset, position, and credit-debt cache with short-mv fallback chain (§6.8, §8.1)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
import functools
import hashlib
import json
from typing import Any, TypeVar

import msgspec

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import E_AGENT_DEGRADED
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.credit_snapshot import (
    CreditCapabilities,
    CreditDebtEvidence,
    CreditSnapshotResult,
    validate_credit_snapshot,
)
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.domain.models import CreditAsset, CreditDebt, Position, StockAsset
from qmt_gateway.domain.money import float_ratio_to_bp, float_to_e4
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import BrokerAccountDTO, BrokerDebtDTO, BrokerPositionDTO

AgentRpcCaller = Callable[[AccountRef, str, dict[str, Any]], Awaitable[dict[str, Any]]]

_T = TypeVar("_T")


@dataclass(slots=True)
class _AccountCacheEntry:
    asset: StockAsset | CreditAsset | None = None
    asset_obs_us: int = 0
    asset_req_start_us: int = 0
    asset_link_epoch: int | None = None
    asset_instance_id: str | None = None
    asset_is_placeholder: bool = False
    positions: dict[str, Position] = field(default_factory=dict)
    positions_obs_us: int = 0
    positions_req_start_us: int = 0
    positions_link_epoch: int | None = None
    positions_instance_id: str | None = None
    has_position_snapshot: bool = False
    full_snapshot_req_start_us: int = 0
    full_snapshot_link_epoch: int | None = None
    full_snapshot_instance_id: str | None = None
    full_snapshot_trading_day: str = ""
    debts: list[CreditDebt] = field(default_factory=list)
    debts_evidence: list[CreditDebtEvidence] = field(default_factory=list)
    debts_obs_us: int = 0
    debts_req_start_us: int = 0
    debts_link_epoch: int | None = None
    debts_degraded: bool = False
    debts_bad_row_count: int = 0
    debts_source: str | None = None
    debts_closed_ids: tuple[str, ...] = ()
    # Real T1/T2 sandwich digest & flow cutoff evidence (C1/C4a/E2: never fabricated; None => fail-closed BLOCK)
    sandwich_t1_digest: str | None = None
    sandwich_t2_digest: str | None = None
    sandwich_t1_us: int | None = None
    sandwich_t2_us: int | None = None
    sandwich_link_epoch: int | None = None
    sandwich_instance_id: str | None = None
    flow_cutoff_us: int | None = None
    flow_gap: bool = False


def compute_credit_snapshot_key(
    t2_digest: str,
    req_start_us: int,
    link_epoch: int | None,
    instance_id: str | None,
) -> str:
    """Deterministic 32-char snapshot_key written to ``alloc_credit_gate`` on VALID refresh (SA-2)."""
    raw = f"{t2_digest}|{req_start_us}|{link_epoch}|{instance_id or ''}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def compute_credit_sandwich_digest(
    orders: Sequence[Any],
    trades: Sequence[Any],
    *,
    asset: Any | None = None,
    debts: Sequence[Any] | None = None,
) -> str:
    """Compute deterministic SHA-256 digest of real broker orders, trades, and non-price-moving cash/debts (C1).

    STRICTLY EXCLUDES price-moving fields (``total_asset``, ``market_value``, ``maintenance_ratio``,
    ``available_margin``, ``fin_quota_available``) so intraday price ticks NEVER cause infinite RETRY.
    """

    def _get(obj: Any, key: str) -> Any:
        if isinstance(obj, dict):
            return obj.get(key)
        return getattr(obj, key, None)

    def _to_e4_opt(val: Any) -> int | None:
        if val is None:
            return None
        if isinstance(val, int) and not isinstance(val, bool):
            return val
        if isinstance(val, float):
            return float_to_e4(val)
        return None

    o_rows = sorted(
        (
            str(_get(o, "order_sys_id") or ""),
            str(_get(o, "status") if _get(o, "status") is not None else ""),
            str(_get(o, "traded_volume") if _get(o, "traded_volume") is not None else ""),
            str(_get(o, "traded_amount") if _get(o, "traded_amount") is not None else ""),
            str(_get(o, "remark") or ""),
            str(_get(o, "broker_op_type") if _get(o, "broker_op_type") is not None else (_get(o, "op_type") or "")),
        )
        for o in orders
    )
    t_rows = sorted(
        (
            str(_get(t, "trade_id") or ""),
            str(_get(t, "order_sys_id") or ""),
            str(_get(t, "volume") if _get(t, "volume") is not None else ""),
            str(_get(t, "amount") if _get(t, "amount") is not None else ""),
            str(_get(t, "price") if _get(t, "price") is not None else ""),
            str(_get(t, "broker_op_type") if _get(t, "broker_op_type") is not None else (_get(t, "op_type") or "")),
        )
        for t in trades
    )
    payload: dict[str, Any] = {"orders": o_rows, "trades": t_rows}

    if asset is not None:
        # C1: strictly non-price-moving cash & liability fields ONLY
        if isinstance(asset, CreditAsset):
            avail_e4 = asset.available_cash_e4
            froz_e4 = asset.frozen_cash_e4
            fin_d_e4 = asset.fin_debt_e4
            tot_d_e4 = asset.total_debt_e4
        else:
            avail_e4 = _to_e4_opt(
                _get(asset, "available_cash_e4")
                if _get(asset, "available_cash_e4") is not None
                else _get(asset, "available")
            )
            froz_e4 = _to_e4_opt(
                _get(asset, "frozen_cash_e4") if _get(asset, "frozen_cash_e4") is not None else _get(asset, "frozen")
            )
            fin_d_e4 = _to_e4_opt(
                _get(asset, "fin_debt_e4") if _get(asset, "fin_debt_e4") is not None else _get(asset, "fin_debt")
            )
            tot_d_e4 = _to_e4_opt(
                _get(asset, "total_debt_e4") if _get(asset, "total_debt_e4") is not None else _get(asset, "total_debt")
            )
        payload["cash_debt"] = [avail_e4, froz_e4, fin_d_e4, tot_d_e4]

    if debts is not None:
        # C1: strictly (compact_id, remaining_amount_e4, interest_e4, status)
        d_rows = []
        for d in debts:
            if isinstance(d, CreditDebtEvidence):
                cid = str(d.debt.compact_id or "")
                rem_e4 = d.debt.remaining_amount_e4
                int_e4 = d.debt.interest_e4
                st = d.compact_status
            elif isinstance(d, CreditDebt):
                cid = str(d.compact_id or "")
                rem_e4 = d.remaining_amount_e4
                int_e4 = d.interest_e4
                st = None
            else:
                cid = str(_get(d, "compact_id") or "")
                rem_raw = _get(d, "remaining_amount_e4")
                if rem_raw is None:
                    rem_raw = _get(d, "real_compact_balance")
                if rem_raw is None:
                    rem_raw = _get(d, "remaining_amount")
                int_raw = _get(d, "interest_e4")
                if int_raw is None:
                    int_raw = _get(d, "real_compact_interest")
                if int_raw is None:
                    int_raw = _get(d, "interest")
                rem_e4 = _to_e4_opt(rem_raw)
                int_e4 = _to_e4_opt(int_raw)
                st = _get(d, "compact_status")
            d_rows.append((cid, rem_e4, int_e4, str(st) if st is not None else ""))
        d_rows.sort()
        payload["compacts"] = d_rows

    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def broker_position_to_domain(acct: AccountRef, dto: BrokerPositionDTO, obs_us: int) -> Position:
    total = int(dto.volume)
    avail = int(dto.can_use_volume)
    yest = dto.yesterday_volume
    today_qty = max(0, total - yest) if yest is not None else None
    cost_e4 = float_to_e4(dto.position_cost if dto.position_cost is not None else dto.open_price)
    last_e4 = float_to_e4(dto.last_price)
    mv_e4 = float_to_e4(dto.market_value)
    if mv_e4 is None and last_e4 is not None:
        mv_e4 = last_e4 * total
    return Position(
        account_id=acct.account_id,
        symbol=dto.symbol,
        name=dto.name,
        total_qty=total,
        available_qty=avail,
        frozen_qty=dto.frozen_volume,
        yesterday_qty=yest,
        today_qty=today_qty,
        on_road_qty=dto.on_road_volume,
        cost_price_e4=cost_e4,
        last_price_e4=last_e4,
        market_value_e4=mv_e4,
        unrealized_pnl_e4=float_to_e4(dto.position_profit),
        obs_us=obs_us,
    )


def broker_account_to_domain(acct: AccountRef, dto: BrokerAccountDTO, obs_us: int) -> StockAsset | CreditAsset:
    if acct.account_type is AccountType.CREDIT:
        return CreditAsset(
            account_id=acct.account_id,
            account_type="CREDIT",
            total_asset_e4=float_to_e4(dto.total_asset),
            available_cash_e4=float_to_e4(dto.available),
            frozen_cash_e4=float_to_e4(dto.frozen),
            market_value_e4=float_to_e4(dto.market_value),
            net_asset_e4=float_to_e4(dto.net_asset),
            total_debt_e4=float_to_e4(dto.total_debt),
            fin_debt_e4=float_to_e4(dto.fin_debt),
            slo_debt_e4=float_to_e4(dto.slo_debt),
            slo_market_value_e4=float_to_e4(dto.slo_market_value),
            maintenance_ratio_bp=float_ratio_to_bp(dto.maintenance_ratio, scale=acct.maintenance_ratio_scale),
            available_margin_e4=float_to_e4(dto.available_margin),
            fin_quota_max_e4=float_to_e4(dto.fin_quota_max),
            fin_quota_available_e4=float_to_e4(dto.fin_quota_enable),
            fin_quota_used_e4=float_to_e4(dto.fin_quota_used),
            slo_quota_max_e4=float_to_e4(dto.slo_quota_max),
            slo_quota_available_e4=float_to_e4(dto.slo_quota_enable),
            slo_quota_used_e4=float_to_e4(dto.slo_quota_used),
            slo_sell_balance_e4=float_to_e4(dto.slo_sell_balance),
            used_slo_sell_balance_e4=float_to_e4(dto.used_slo_sell_balance),
            surplus_slo_sell_balance_e4=float_to_e4(dto.surplus_slo_sell_balance),
            collateral_buy_available_e4=float_to_e4(dto.assure_enbuy_balance),
            fin_fee_e4=float_to_e4(dto.fin_fee),
            slo_fee_e4=float_to_e4(dto.slo_fee),
            fin_interest_e4=float_to_e4(dto.fin_interest),
            slo_interest_e4=float_to_e4(dto.slo_interest),
            withdrawable_e4=float_to_e4(dto.withdrawable),
            obs_us=obs_us,
        )
    return StockAsset(
        account_id=acct.account_id,
        account_type="STOCK",
        total_asset_e4=float_to_e4(dto.total_asset),
        available_cash_e4=float_to_e4(dto.available),
        frozen_cash_e4=float_to_e4(dto.frozen),
        market_value_e4=float_to_e4(dto.market_value),
        withdrawable_e4=float_to_e4(dto.withdrawable),
        position_pnl_e4=float_to_e4(dto.position_profit),
        obs_us=obs_us,
    )


_SLO_COMPACT_TYPES = frozenset({1, 49, "1"})
_FIN_COMPACT_TYPES = frozenset({0, 48, "0"})
_MAX_YEAR_RATE = 1.0
_RENEWAL_STATUS_MAX = 255
_DEFER_TIMES_MAX = 999


def _year_rate_to_bp(v: float | None) -> int | None:
    """Annual rate fraction (0.0329) -> bp (329); negative / >100% / NaN / sentinel -> None (never guess units)."""
    if v is None or isinstance(v, bool) or not (0.0 <= v <= _MAX_YEAR_RATE):
        return None
    return float_ratio_to_bp(v)


def _bounded(v: int | None, hi: int) -> int | None:
    return v if v is not None and not isinstance(v, bool) and 0 <= v <= hi else None


def broker_debt_to_domain(
    dto: BrokerDebtDTO,
    *,
    alerts: AlertSink | None = None,
    account_id: str | None = None,
) -> CreditDebt:
    ct: Any = dto.compact_type
    if ct in _SLO_COMPACT_TYPES:
        kind = "SLO"
    elif ct in _FIN_COMPACT_TYPES:
        kind = "FIN"
    else:
        kind = "FIN"
        if alerts is not None:
            alerts.emit(
                "UNKNOWN_DEBT_KIND",
                level="WARNING",
                msg=f"unknown credit debt compact_type={ct!r} on {account_id or ''}; defaulting to FIN",
                data={"account_id": account_id, "compact_type": ct, "compact_id": dto.compact_id},
            )
    return CreditDebt(
        compact_id=dto.compact_id,
        kind=kind,
        symbol=dto.symbol,
        name=dto.name,
        open_date=dto.open_date,
        due_date=dto.due_date,
        orig_qty=dto.business_vol,
        remaining_qty=dto.real_compact_vol,
        orig_amount_e4=float_to_e4(dto.business_balance),
        remaining_amount_e4=float_to_e4(dto.real_compact_balance),
        interest_e4=float_to_e4(dto.real_compact_interest),
        repaid_amount_e4=float_to_e4(dto.repaid_balance),
        total_interest_e4=float_to_e4(dto.business_interest),
        repaid_interest_e4=float_to_e4(dto.repaid_interest),
        rate_bp=_year_rate_to_bp(dto.year_rate),
        renewal_status=_bounded(dto.renewal_status, _RENEWAL_STATUS_MAX),
        defer_times=_bounded(dto.defer_times, _DEFER_TIMES_MAX),
    )


class AccountCache:
    """In-memory account asset/position/debt snapshot cache updated by state notices and queries."""

    def __init__(self, clock: Clock | None = None, alerts: AlertSink | None = None) -> None:
        self._clock = clock or SystemClock()
        self._alerts = alerts
        self._entries: dict[str, _AccountCacheEntry] = {}
        self._rpc_caller: AgentRpcCaller | None = None
        self._link_epoch_lookup: Callable[[str], int | None] | None = None
        # (account_id, kind) -> cache-owned refresh task shared by every concurrent caller (single-flight).
        self._inflight: dict[tuple[str, str], asyncio.Task[Any]] = {}

    def set_rpc_caller(
        self,
        caller: AgentRpcCaller,
        *,
        link_epoch_lookup: Callable[[str], int | None] | None = None,
    ) -> None:
        self._rpc_caller = caller
        if link_epoch_lookup is not None:
            self._link_epoch_lookup = link_epoch_lookup

    def _current_link_epoch(self, agent_id: str) -> int | None:
        return self._link_epoch_lookup(agent_id) if self._link_epoch_lookup is not None else None

    async def _single_flight(self, account_id: str, kind: str, fetch: Callable[[], Awaitable[_T]]) -> _T:
        """Coalesce concurrent refreshes of one ``(account_id, kind)`` into one Agent request.

        The request runs in a cache-owned task; each caller awaits it through ``asyncio.shield`` so a cancelled or
        timed-out caller never cancels the shared request for the others.
        """
        key = (account_id, kind)
        task = self._inflight.get(key)
        if task is None:

            async def _run() -> _T:
                return await fetch()

            task = asyncio.get_running_loop().create_task(_run(), name=f"account-refresh-{kind}-{account_id}")
            self._inflight[key] = task
            task.add_done_callback(functools.partial(self._refresh_done, key))
        result: _T = await asyncio.shield(task)
        return result

    def _refresh_done(self, key: tuple[str, str], task: asyncio.Task[Any]) -> None:
        if self._inflight.get(key) is task:
            del self._inflight[key]
        if not task.cancelled():
            task.exception()  # retrieved here: every waiter may have left before the request finished

    def _entry(self, account_id: str) -> _AccountCacheEntry:
        e = self._entries.get(account_id)
        if e is None:
            e = _AccountCacheEntry()
            self._entries[account_id] = e
        return e

    def update_asset(self, acct: AccountRef, dto: BrokerAccountDTO) -> StockAsset | CreditAsset:
        obs_us = self._clock.now_us()
        asset = broker_account_to_domain(acct, dto, obs_us)
        e = self._entry(acct.account_id)
        e.asset = asset
        e.asset_obs_us = obs_us
        return asset

    def update_position(self, acct: AccountRef, dto: BrokerPositionDTO) -> Position:
        obs_us = self._clock.now_us()
        pos = broker_position_to_domain(acct, dto, obs_us)
        e = self._entry(acct.account_id)
        e.positions[pos.symbol] = pos
        e.positions_obs_us = obs_us
        e.has_position_snapshot = True
        return pos

    def replace_positions(self, acct: AccountRef, dtos: list[BrokerPositionDTO]) -> list[Position]:
        obs_us = self._clock.now_us()
        e = self._entry(acct.account_id)
        new_map: dict[str, Position] = {}
        for dto in dtos:
            pos = broker_position_to_domain(acct, dto, obs_us)
            new_map[pos.symbol] = pos
        e.positions = new_map
        e.positions_obs_us = obs_us
        e.has_position_snapshot = True
        return list(new_map.values())

    def replace_debts(self, acct: AccountRef, dtos: list[BrokerDebtDTO]) -> list[CreditDebt]:
        obs_us = self._clock.now_us()
        e = self._entry(acct.account_id)
        domain_rows: list[CreditDebt] = []
        ev_rows: list[CreditDebtEvidence] = []
        for d in dtos:
            dom = broker_debt_to_domain(d, alerts=self._alerts, account_id=acct.account_id)
            ct_raw = (
                d.compact_type
                if isinstance(d.compact_type, int) and not isinstance(d.compact_type, bool)
                else None
            )
            domain_rows.append(dom)
            ev_rows.append(
                CreditDebtEvidence(
                    debt=dom,
                    compact_type_raw=ct_raw,
                    compact_status=d.compact_status,
                )
            )
        e.debts = domain_rows
        e.debts_evidence = ev_rows
        e.debts_obs_us = obs_us
        e.debts_degraded = False
        e.debts_bad_row_count = 0
        return list(e.debts)

    def set_snapshot_direct(
        self,
        account_id: str,
        *,
        asset: StockAsset | CreditAsset | None = None,
        positions: list[Position] | None = None,
        debts: list[CreditDebt] | None = None,
        debts_evidence: list[CreditDebtEvidence] | None = None,
        req_start_us: int | None = None,
        link_epoch: int | None = None,
        instance_id: str | None = None,
        asset_is_placeholder: bool = False,
        debts_degraded: bool = False,
        debts_bad_row_count: int = 0,
        debts_source: str | None = None,
        debts_closed_ids: tuple[str, ...] = (),
    ) -> None:
        obs_us = self._clock.now_us()
        start_us = req_start_us if req_start_us is not None else obs_us
        e = self._entry(account_id)
        if asset is not None:
            e.asset = asset
            e.asset_obs_us = obs_us
            e.asset_req_start_us = start_us
            e.asset_link_epoch = link_epoch
            e.asset_instance_id = instance_id
            e.asset_is_placeholder = asset_is_placeholder
        if positions is not None:
            e.positions = {p.symbol: p for p in positions}
            e.positions_obs_us = obs_us
            e.positions_req_start_us = start_us
            e.positions_link_epoch = link_epoch
            e.positions_instance_id = instance_id
            e.has_position_snapshot = True
        if (
            asset is not None
            and positions is not None
            and not asset_is_placeholder
            and not debts_degraded
            and debts_bad_row_count == 0
        ):
            e.full_snapshot_req_start_us = start_us
            e.full_snapshot_link_epoch = link_epoch
            e.full_snapshot_instance_id = instance_id
            e.full_snapshot_trading_day = self._clock.trading_day()
        if debts is not None:
            e.debts = list(debts)
            e.debts_evidence = (
                list(debts_evidence)
                if debts_evidence is not None
                else [
                    CreditDebtEvidence(
                        debt=d,
                        compact_type_raw=0 if d.kind == "FIN" else 1,
                    )
                    for d in debts
                ]
            )
            e.debts_obs_us = obs_us
            e.debts_req_start_us = start_us
            e.debts_link_epoch = link_epoch
        e.debts_degraded = debts_degraded
        e.debts_bad_row_count = debts_bad_row_count
        if debts_source is not None:
            e.debts_source = debts_source
        if debts_closed_ids:
            e.debts_closed_ids = tuple(debts_closed_ids)

    def has_position_snapshot(self, account_id: str) -> bool:
        e = self._entries.get(account_id)
        return e is not None and e.has_position_snapshot

    def position_total_qty(self, account_id: str, symbol: str) -> int | None:
        e = self._entries.get(account_id)
        if e is None or not e.has_position_snapshot:
            return None
        p = e.positions.get(symbol)
        return p.total_qty if p is not None else 0

    def asset_req_start_us(self, account_id: str) -> int:
        e = self._entries.get(account_id)
        return e.asset_req_start_us if e is not None else 0

    def positions_req_start_us(self, account_id: str) -> int:
        e = self._entries.get(account_id)
        return e.positions_req_start_us if e is not None else 0

    def full_snapshot_req_start_us(self, account_id: str) -> int:
        e = self._entries.get(account_id)
        return e.full_snapshot_req_start_us if e is not None else 0

    def has_complete_snapshot(
        self,
        account_id: str,
        *,
        link_epoch: int | None = None,
        max_age_us: int | None = None,
    ) -> bool:
        """True iff both asset & positions were fetched in a complete snapshot matching link_epoch and max_age_us."""
        e = self._entries.get(account_id)
        if e is None or e.asset is None or not e.has_position_snapshot or e.full_snapshot_req_start_us <= 0:
            return False
        if (
            link_epoch is not None
            and e.full_snapshot_link_epoch is not None
            and e.full_snapshot_link_epoch != link_epoch
        ):
            return False
        if max_age_us is not None:
            age_us = self._clock.now_us() - e.full_snapshot_req_start_us
            if age_us > max_age_us:
                return False
        return True

    def build_physical_snapshot(self, account_id: str) -> Any | None:
        """Build an ``allocation.PhysicalSnapshot`` from the latest complete snapshot (None if incomplete)."""
        from qmt_gateway.core.allocation import PhysicalPosition, PhysicalSnapshot

        e = self._entries.get(account_id)
        if e is None or e.asset is None or not e.has_position_snapshot or e.full_snapshot_req_start_us <= 0:
            return None
        avail_cash: int | None = e.asset.available_cash_e4
        frozen_cash: int | None = (
            e.asset.frozen_cash_e4 if isinstance(e.asset, (StockAsset, CreditAsset)) else None
        )
        pos_map = {
            sym: PhysicalPosition(
                symbol=sym,
                total_qty=p.total_qty,
                available_qty=p.available_qty,
                cost_price_e4=p.cost_price_e4,
            )
            for sym, p in e.positions.items()
        }
        return PhysicalSnapshot(
            account_id=account_id,
            req_start_us=e.full_snapshot_req_start_us,
            available_cash_e4=avail_cash,
            frozen_cash_e4=frozen_cash,
            positions=pos_map,
        )

    def record_credit_sandwich_evidence(
        self,
        account_id: str,
        *,
        t1_digest: str | None,
        t2_digest: str | None,
        t1_us: int | None = None,
        t2_us: int | None,
        flow_cutoff_us: int | None,
        flow_gap: bool = False,
        link_epoch: int | None = None,
        instance_id: str | None = None,
    ) -> None:
        """Record real T1/T2 sandwich digest and flow watermark cutoff captured around a CREDIT snapshot refresh."""
        e = self._entry(account_id)
        e.sandwich_t1_digest = t1_digest
        e.sandwich_t2_digest = t2_digest
        e.sandwich_t1_us = t1_us
        e.sandwich_t2_us = t2_us
        e.sandwich_link_epoch = link_epoch if link_epoch is not None else e.full_snapshot_link_epoch
        e.sandwich_instance_id = instance_id if instance_id is not None else e.full_snapshot_instance_id
        e.flow_cutoff_us = flow_cutoff_us
        e.flow_gap = flow_gap

    def get_credit_sandwich_evidence(
        self, account_id: str
    ) -> tuple[str | None, str | None, int | None, int | None, bool]:
        """Return ``(t1_digest, t2_digest, t2_us, flow_cutoff_us, flow_gap)`` bound to the current snapshot gen."""
        e = self._entries.get(account_id)
        if e is None or e.full_snapshot_req_start_us <= 0:
            return None, None, None, None, False
        if (
            e.sandwich_link_epoch != e.full_snapshot_link_epoch
            or e.sandwich_instance_id != e.full_snapshot_instance_id
            or e.sandwich_t2_us is None
            or e.sandwich_t2_us < e.full_snapshot_req_start_us
            or (e.sandwich_t1_us is not None and e.sandwich_t1_us > e.full_snapshot_req_start_us)
        ):
            return None, None, None, None, False
        return e.sandwich_t1_digest, e.sandwich_t2_digest, e.sandwich_t2_us, e.flow_cutoff_us, e.flow_gap

    def credit_snapshot_inputs(
        self, account_id: str
    ) -> tuple[CreditAsset | None, tuple[CreditDebtEvidence, ...], int, bool, int, bool]:
        """Return ``(asset, debts_ev, full_req_start_us, debts_degraded, bad_row_count, asset_is_placeholder)``."""
        e = self._entries.get(account_id)
        if e is None:
            return None, (), 0, True, 0, True
        ca = e.asset if isinstance(e.asset, CreditAsset) else None
        return (
            ca,
            tuple(e.debts_evidence),
            e.full_snapshot_req_start_us,
            e.debts_degraded,
            e.debts_bad_row_count,
            e.asset_is_placeholder,
        )

    async def query_credit_t2_account_raw(
        self, acct: AccountRef
    ) -> tuple[CreditAsset | None, list[CreditDebtEvidence] | None, bool]:
        """Read-only T2 ``query_account(include_debts=True)`` for C1 compact+cash check (never mutates cache)."""
        if self._rpc_caller is None:
            return None, None, False
        res = await self._rpc_caller(acct, "query_account", {"include_debts": True})
        if not isinstance(res, dict) or "account" not in res or bool(res.get("account_placeholder")):
            return None, None, False
        if bool(res.get("debts_degraded")) or not isinstance(res.get("debts"), list):
            return None, None, False
        dto_acc = msgspec.convert(res["account"], BrokerAccountDTO, strict=False)
        dom_acc = broker_account_to_domain(acct, dto_acc, self._clock.now_us())
        if not isinstance(dom_acc, CreditAsset):
            return None, None, False
        debts_out: list[CreditDebtEvidence] = []
        for raw_row in res["debts"]:
            try:
                dto_d = msgspec.convert(raw_row, BrokerDebtDTO, strict=False)
            except (msgspec.ValidationError, msgspec.DecodeError, TypeError, ValueError):
                return None, None, False
            debts_out.append(
                CreditDebtEvidence(
                    debt=broker_debt_to_domain(dto_d),
                    compact_type_raw=dto_d.compact_type,
                    compact_status=dto_d.compact_status,
                )
            )
        return dom_acc, debts_out, True

    def build_credit_snapshot(
        self,
        acct: AccountRef,
        *,
        caps: CreditCapabilities | None = None,
        expected_link_epoch: int | None = None,
        expected_instance_id: str | None = None,
        prev_open_compact_ids: frozenset[str] = frozenset(),
        close_or_renew_fact_ids: frozenset[str] = frozenset(),
        t1_digest: Any | None = None,
        t2_digest: Any | None = None,
        t2_us: int | None = None,
        flow_cutoff_us: int | None = None,
        flow_gap: bool = False,
        max_age_us: int | None = None,
    ) -> CreditSnapshotResult:
        """Build and Q1-Q7 validate a ``CreditSnapshot`` from the latest cached CREDIT evidence (C1)."""
        e = self._entries.get(acct.account_id)
        if e is None:
            return validate_credit_snapshot(
                acct,
                asset=None,
                positions=None,
                debts=None,
                req_start_us=0,
                trading_day="",
                expected_trading_day=self._clock.trading_day(),
                link_epoch=None,
                expected_link_epoch=expected_link_epoch,
                instance_id=None,
                expected_instance_id=expected_instance_id,
                caps=caps,
                now_us=self._clock.now_us(),
                max_age_us=max_age_us,
            )
        credit_asset = e.asset if isinstance(e.asset, CreditAsset) else None
        debts_ev: list[CreditDebtEvidence] | None = e.debts_evidence if e.debts_obs_us > 0 else None
        mixed_gen = (
            e.asset_link_epoch != e.positions_link_epoch
            or (
                e.asset_instance_id is not None
                and e.positions_instance_id is not None
                and e.asset_instance_id != e.positions_instance_id
            )
        )
        eff_inst = None if mixed_gen else e.full_snapshot_instance_id
        eff_exp_inst = expected_instance_id
        if mixed_gen and eff_exp_inst is None:
            eff_exp_inst = e.asset_instance_id or e.positions_instance_id or "<mixed>"
        return validate_credit_snapshot(
            acct,
            asset=credit_asset,
            positions=e.positions if e.has_position_snapshot else None,
            debts=debts_ev,
            req_start_us=e.full_snapshot_req_start_us,
            trading_day=e.full_snapshot_trading_day,
            expected_trading_day=self._clock.trading_day(),
            link_epoch=None if mixed_gen else e.full_snapshot_link_epoch,
            expected_link_epoch=expected_link_epoch,
            instance_id=eff_inst,
            expected_instance_id=eff_exp_inst,
            asset_is_placeholder=e.asset_is_placeholder,
            debts_degraded=e.debts_degraded,
            debts_bad_row_count=e.debts_bad_row_count,
            debts_source=e.debts_source,
            closed_compact_ids=e.debts_closed_ids,
            prev_open_compact_ids=prev_open_compact_ids,
            close_or_renew_fact_ids=close_or_renew_fact_ids,
            t1_digest=t1_digest,
            t2_digest=t2_digest,
            t2_us=t2_us,
            flow_cutoff_us=flow_cutoff_us,
            flow_gap=flow_gap,
            caps=caps,
            now_us=self._clock.now_us(),
            max_age_us=max_age_us,
        )

    def long_mv_e4(self, account_id: str) -> int:
        e = self._entries.get(account_id)
        if e is None:
            return 0
        return sum(p.market_value_e4 or 0 for p in e.positions.values())

    def short_mv_e4(self, acct: AccountRef) -> int:
        """Compute short market value using §8.1 fallback chain."""
        if acct.account_type is AccountType.STOCK:
            return 0
        e = self._entries.get(acct.account_id)
        if e is None:
            return 0
        if isinstance(e.asset, CreditAsset):
            if e.asset.slo_market_value_e4 is not None:
                return e.asset.slo_market_value_e4
            if e.asset.slo_debt_e4 is not None:
                return e.asset.slo_debt_e4
        if e.debts:
            return sum(d.remaining_amount_e4 or 0 for d in e.debts if d.kind == "SLO")
        return 0

    def maintenance_ratio_bp(self, account_id: str) -> int | None:
        e = self._entries.get(account_id)
        if e is not None and isinstance(e.asset, CreditAsset):
            return e.asset.maintenance_ratio_bp
        return None

    def _convert_debts(self, acct: AccountRef, res: dict[str, Any]) -> list[BrokerDebtDTO]:
        if not isinstance(res, dict):
            raise GatewayError(
                E_AGENT_DEGRADED,
                f"agent query_account returned invalid payload for {acct.account_id}",
            )
        if res.get("debts_degraded"):
            raise GatewayError(
                E_AGENT_DEGRADED,
                f"agent reported degraded credit debts for {acct.account_id}",
            )
        raw_debts = res.get("debts")
        if not isinstance(raw_debts, list):
            raise GatewayError(
                E_AGENT_DEGRADED,
                f"agent query_account response missing debts list for {acct.account_id}",
            )
        try:
            return [msgspec.convert(d, BrokerDebtDTO, strict=False) for d in raw_debts]
        except (msgspec.ValidationError, msgspec.DecodeError, TypeError, ValueError) as exc:
            raise GatewayError(
                E_AGENT_DEGRADED,
                f"agent returned malformed debt row for {acct.account_id}: {exc}",
            ) from None

    async def refresh(
        self,
        acct: AccountRef,
        *,
        link_epoch: int | None = None,
        instance_id: str | None = None,
    ) -> None:
        if self._rpc_caller is None:
            return
        include_debts = acct.account_type is AccountType.CREDIT
        e = self._entry(acct.account_id)
        if include_debts:
            # Invalidate prior sandwich evidence so a new snapshot never reuses stale digests/cutoffs
            e.sandwich_t1_digest = None
            e.sandwich_t2_digest = None
            e.sandwich_t1_us = None
            e.sandwich_t2_us = None
            e.sandwich_link_epoch = None
            e.sandwich_instance_id = None
            e.flow_cutoff_us = None
            e.flow_gap = False
        asset_start = self._clock.now_us()
        asset_epoch = link_epoch if link_epoch is not None else self._current_link_epoch(acct.agent_id)
        res_acc = await self._rpc_caller(acct, "query_account", {"include_debts": include_debts})
        got_asset = False
        is_placeholder = bool(isinstance(res_acc, dict) and res_acc.get("account_placeholder"))
        if isinstance(res_acc, dict) and "account" in res_acc:
            dto_acc = msgspec.convert(res_acc["account"], BrokerAccountDTO, strict=False)
            self.update_asset(acct, dto_acc)
            e.asset_req_start_us = asset_start
            e.asset_link_epoch = asset_epoch
            e.asset_instance_id = instance_id
            e.asset_is_placeholder = is_placeholder
            got_asset = True

        debts_ok = not include_debts
        if include_debts:
            raw_src = res_acc.get("debts_source") if isinstance(res_acc, dict) else None
            e.debts_source = str(raw_src) if isinstance(raw_src, str) else None
            raw_closed = res_acc.get("debts_closed_ids") if isinstance(res_acc, dict) else None
            e.debts_closed_ids = (
                tuple(str(cid) for cid in raw_closed if isinstance(cid, str) and cid.strip())
                if isinstance(raw_closed, list)
                else ()
            )
            degraded = not isinstance(res_acc, dict) or bool(res_acc.get("debts_degraded"))
            raw_debts = res_acc.get("debts") if isinstance(res_acc, dict) else None
            if degraded or not isinstance(raw_debts, list):
                # C1: debt degradation / missing debts MUST NOT advance full_snapshot_req_start_us
                # and MUST preserve any previously cached good debts snapshot.
                e.debts_degraded = True
                e.debts_bad_row_count = 0
                debts_ok = False
            else:
                converted: list[BrokerDebtDTO] = []
                bad_rows = 0
                for raw_row in raw_debts:
                    try:
                        converted.append(msgspec.convert(raw_row, BrokerDebtDTO, strict=False))
                    except (msgspec.ValidationError, msgspec.DecodeError, TypeError, ValueError):
                        bad_rows += 1
                if bad_rows > 0:
                    # Q3: any bad row invalidates the entire batch — never silently drop bad rows!
                    e.debts_degraded = True
                    e.debts_bad_row_count = bad_rows
                    debts_ok = False
                else:
                    self.replace_debts(acct, converted)
                    e.debts_req_start_us = asset_start
                    e.debts_link_epoch = asset_epoch
                    debts_ok = True

        pos_start = self._clock.now_us()
        pos_epoch = link_epoch if link_epoch is not None else self._current_link_epoch(acct.agent_id)
        res_pos = await self._rpc_caller(acct, "query_positions", {})
        pos_dtos = [msgspec.convert(p, BrokerPositionDTO, strict=False) for p in res_pos.get("positions", [])]
        self.replace_positions(acct, pos_dtos)
        e.positions_req_start_us = pos_start
        e.positions_link_epoch = pos_epoch
        e.positions_instance_id = instance_id
        same_gen = (e.asset_link_epoch == pos_epoch) and (e.asset_instance_id == instance_id)
        if got_asset and not is_placeholder and debts_ok and same_gen:
            e.full_snapshot_req_start_us = min(asset_start, pos_start)
            e.full_snapshot_link_epoch = pos_epoch
            e.full_snapshot_instance_id = instance_id
            e.full_snapshot_trading_day = self._clock.trading_day()

    async def _fetch_asset(self, acct: AccountRef) -> None:
        assert self._rpc_caller is not None
        req_start = self._clock.now_us()
        link_ep = self._current_link_epoch(acct.agent_id)
        res = await self._rpc_caller(
            acct,
            "query_account",
            {"include_debts": acct.account_type is AccountType.CREDIT},
        )
        dto = msgspec.convert(res["account"], BrokerAccountDTO, strict=False)
        self.update_asset(acct, dto)
        e = self._entry(acct.account_id)
        e.asset_req_start_us = req_start
        e.asset_is_placeholder = bool(res.get("account_placeholder"))
        if link_ep is not None:
            e.asset_link_epoch = link_ep
        if acct.account_type is AccountType.CREDIT:
            if res.get("debts_degraded") or not isinstance(res.get("debts"), list):
                e.debts_degraded = True
            else:
                converted: list[BrokerDebtDTO] = []
                bad_rows = 0
                for raw_row in res["debts"]:
                    try:
                        converted.append(msgspec.convert(raw_row, BrokerDebtDTO, strict=False))
                    except (msgspec.ValidationError, msgspec.DecodeError, TypeError, ValueError):
                        bad_rows += 1
                if bad_rows > 0:
                    e.debts_degraded = True
                    e.debts_bad_row_count = bad_rows
                else:
                    self.replace_debts(acct, converted)

    async def _fetch_positions(self, acct: AccountRef) -> list[Position]:
        assert self._rpc_caller is not None
        req_start = self._clock.now_us()
        link_ep = self._current_link_epoch(acct.agent_id)
        res = await self._rpc_caller(acct, "query_positions", {})
        pos_dtos = [msgspec.convert(p, BrokerPositionDTO, strict=False) for p in res.get("positions", [])]
        out = self.replace_positions(acct, pos_dtos)
        e = self._entry(acct.account_id)
        e.positions_req_start_us = req_start
        if link_ep is not None:
            e.positions_link_epoch = link_ep
        return out

    async def _fetch_debts(self, acct: AccountRef) -> list[CreditDebt]:
        assert self._rpc_caller is not None
        res = await self._rpc_caller(acct, "query_account", {"include_debts": True})
        if isinstance(res, dict) and isinstance(res.get("account"), dict):
            dto = msgspec.convert(res["account"], BrokerAccountDTO, strict=False)
            self.update_asset(acct, dto)
        debt_dtos = self._convert_debts(acct, res)
        return self.replace_debts(acct, debt_dtos)

    def _age_ms(self, obs_us: int) -> int:
        return (self._clock.now_us() - obs_us) // 1000

    def peek_asset(self, acct: AccountRef, max_age_ms: int) -> StockAsset | CreditAsset | None:
        """The asset ``get_asset(acct, max_age_ms)`` would return without an Agent request, else ``None``."""
        e = self._entries.get(acct.account_id)
        if e is None or e.asset is None or self._age_ms(e.asset_obs_us) > max_age_ms:
            return None
        return e.asset

    def peek_positions(self, acct: AccountRef, max_age_ms: int) -> list[Position] | None:
        """The positions ``get_positions(acct, max_age_ms)`` would return without an Agent request, else ``None``."""
        e = self._entries.get(acct.account_id)
        if e is None or not e.has_position_snapshot or self._age_ms(e.positions_obs_us) > max_age_ms:
            return None
        return list(e.positions.values())

    def peek_debts(self, acct: AccountRef, max_age_ms: int) -> list[CreditDebt] | None:
        """The debts ``get_debts(acct, max_age_ms)`` would return without an Agent request, else ``None``."""
        if acct.account_type is not AccountType.CREDIT:
            return []
        e = self._entries.get(acct.account_id)
        if e is None or e.debts_obs_us == 0 or self._age_ms(e.debts_obs_us) > max_age_ms:
            return None
        return list(e.debts)

    def debts_snapshot(self, acct: AccountRef) -> tuple[list[CreditDebt], int] | None:
        """Return the last cached ``(debts_copy, obs_us)`` regardless of TTL.

        ``STOCK`` accounts return ``([], 0)``; ``CREDIT`` accounts that have never been fetched return ``None``.
        """
        if acct.account_type is not AccountType.CREDIT:
            return ([], 0)
        e = self._entries.get(acct.account_id)
        if e is None or e.debts_obs_us == 0:
            return None
        return (list(e.debts), e.debts_obs_us)

    async def get_asset(self, acct: AccountRef, max_age_ms: int = 1000) -> StockAsset | CreditAsset:
        e = self._entry(acct.account_id)
        age_ms = (self._clock.now_us() - e.asset_obs_us) // 1000 if e.asset is not None else max_age_ms + 1
        if e.asset is None or age_ms > max_age_ms:
            if self._rpc_caller is not None:
                await self._single_flight(acct.account_id, "asset", functools.partial(self._fetch_asset, acct))
        if e.asset is None:
            obs = self._clock.now_us()
            return (
                CreditAsset(account_id=acct.account_id, account_type="CREDIT", obs_us=obs)
                if acct.account_type is AccountType.CREDIT
                else StockAsset(account_id=acct.account_id, account_type="STOCK", obs_us=obs)
            )
        return e.asset

    async def get_positions(self, acct: AccountRef, max_age_ms: int = 1000) -> list[Position]:
        e = self._entry(acct.account_id)
        age_ms = (self._clock.now_us() - e.positions_obs_us) // 1000 if e.has_position_snapshot else max_age_ms + 1
        if not e.has_position_snapshot or age_ms > max_age_ms:
            if self._rpc_caller is not None:
                rows = await self._single_flight(
                    acct.account_id, "positions", functools.partial(self._fetch_positions, acct)
                )
                return list(rows)
        return list(e.positions.values())

    async def get_debts(self, acct: AccountRef, max_age_ms: int = 1000) -> list[CreditDebt]:
        if acct.account_type is not AccountType.CREDIT:
            return []
        e = self._entry(acct.account_id)
        age_ms = (self._clock.now_us() - e.debts_obs_us) // 1000 if e.debts_obs_us > 0 else max_age_ms + 1
        if e.debts_obs_us == 0 or age_ms > max_age_ms:
            if self._rpc_caller is not None:
                debts = await self._single_flight(acct.account_id, "debts", functools.partial(self._fetch_debts, acct))
                return list(debts)
        return list(e.debts)
