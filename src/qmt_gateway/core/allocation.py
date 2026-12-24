"""Single-UoW deterministic integer shared-account allocation engine (INV-12/INV-13/INV-19, B3).

Core invariants:
1. Reservations are pure total functions of ``Order`` fields + immutable ``FeeSchedule(order.fee_ver)``
   (never reading mutable ``alloc_order_posted.fee_e4``).
2. Realized ledger mutations occur exclusively in three UoW classes:
   (a) ``post_order_change_in_uow`` / ``settle_order``; (b) ``rollover_account_day``;
   (c) ``transfer_*`` / ``adjust_ledger`` / ``apply_corp_action``.
3. ``UNASSIGNED`` is derived on demand and never persisted; negative owner balances are isolated as
   deficits and never masked by netting against positive claims.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import (
    E_ALLOC_CASH,
    E_ALLOC_FROZEN,
    E_ALLOC_QTY,
    E_CONFLICT,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_SAFE_MODE,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, canonical_json
from qmt_gateway.domain.enums import AccountType, OrderBiz, Side, StateSource
from qmt_gateway.domain.models import (
    Order,
    fee_est_e4,
    order_eff_amount_e4,
    order_eff_qty,
    order_filled_qty,
    order_open_qty,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo

log = logging.getLogger("qmt_gateway.core.allocation")

UNASSIGNED_OWNER = "UNASSIGNED"
CASH_SYMBOL = "*"
LOT_SIZE = 100

FreezeReason = Literal["DRIFT", "NEGATIVE", "OVERFILL", "SETTLE_CONFLICT", "ROLLOVER_UNCONFIRMED", "MANUAL"]
FreezeSide = Literal["BUY", "SELL", "BOTH"]


# ------------------------------------------------------------------------------------- pure formulas (INV-13)


@dataclass(frozen=True, slots=True)
class OrderReserve:
    """Pure reservation of one shared-account order derived solely from Order + FeeSchedule."""

    cash_e4: int = 0
    sell_qty: int = 0

    def __add__(self, other: OrderReserve) -> OrderReserve:
        return OrderReserve(self.cash_e4 + other.cash_e4, self.sell_qty + other.sell_qty)

    def __sub__(self, other: OrderReserve) -> OrderReserve:
        return OrderReserve(self.cash_e4 - other.cash_e4, self.sell_qty - other.sell_qty)


ZERO_RESERVE = OrderReserve()


def fee_for_schedule(side: Side, amount_e4: int, schedule: FeeSchedule) -> int:
    """Deterministic integer fee using an immutable ``FeeSchedule`` snapshot (§4.1)."""
    return fee_est_e4(
        side,
        amount_e4,
        commission_ppm=schedule.commission_ppm,
        min_commission_e4=schedule.min_commission_e4,
        stamp_duty_ppm=schedule.stamp_duty_ppm,
        transfer_fee_ppm=schedule.transfer_fee_ppm,
    )


def cost_out_e4(cost_e4: int, dq: int, total_before: int) -> int:
    """Deterministic proportional cost transfer on sell / outbound position transfer (§5)."""
    if total_before <= 0 or dq <= 0:
        return 0
    if dq >= total_before:
        return cost_e4
    return (cost_e4 * dq) // total_before


def order_reserve(order: Order | None, schedule: FeeSchedule | None) -> OrderReserve:
    """Pure total function computing cash / sellable reservation from Order fields + immutable FeeSchedule (§4.1).

    Never reads mutable ``alloc_order_posted``; includes overnight ``unproven_qty > 0`` via ``order_open_qty``.
    """
    if order is None or order.fee_ver is None:
        return ZERO_RESERVE
    open_q = order_open_qty(order)
    if open_q <= 0:
        return ZERO_RESERVE
    if order.side is Side.SELL:
        return OrderReserve(cash_e4=0, sell_qty=open_q)
    if order.side is Side.BUY:
        ref_px = order.ref_price_e4 or 0
        if schedule is not None:
            full_fee = fee_for_schedule(Side.BUY, ref_px * order.qty, schedule)
            eff_fee = fee_for_schedule(Side.BUY, order_eff_amount_e4(order), schedule)
            rem_fee = max(0, full_fee - eff_fee)
        else:
            rem_fee = 0
        return OrderReserve(cash_e4=ref_px * open_q + rem_fee, sell_qty=0)
    return ZERO_RESERVE


# ------------------------------------------------------------------------------------- ledger & snapshot DTOs


@dataclass(frozen=True, slots=True)
class OwnerLedger:
    account_id: str
    owner: str
    state: str
    trade_suspended: bool
    cash_e4: int
    version: int
    updated_us: int


@dataclass(frozen=True, slots=True)
class PosLedger:
    account_id: str
    owner: str
    symbol: str
    total_qty: int
    sellable_qty: int
    cost_e4: int
    pos_epoch: int
    updated_us: int


@dataclass(frozen=True, slots=True)
class FreezeRow:
    account_id: str
    symbol: str
    reason: FreezeReason
    side: FreezeSide
    actor: str
    ts_us: int


@dataclass(frozen=True, slots=True)
class PhysicalPosition:
    symbol: str
    total_qty: int
    available_qty: int
    cost_price_e4: int | None = None


@dataclass(frozen=True, slots=True)
class PhysicalSnapshot:
    account_id: str
    req_start_us: int
    available_cash_e4: int | None
    frozen_cash_e4: int | None
    positions: Mapping[str, PhysicalPosition] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True, slots=True)
class UnassignedView:
    """Real-time derived UNASSIGNED equity and isolated deficits (never persisted, §7.1)."""

    claims_cash_e4: int
    deficit_cash_e4: int
    phys_cash_e4: int | None
    u_cash_e4: int | None
    claims_qty: Mapping[str, int]
    claims_sell: Mapping[str, int]
    deficit_qty: Mapping[str, int]
    u_qty: Mapping[str, int]
    u_sell: Mapping[str, int]
    u_locked: Mapping[str, int]


@dataclass(frozen=True, slots=True)
class PostResult:
    posted: bool = False
    dq: int = 0
    da: int = 0
    df: int = 0
    freezes_added: tuple[tuple[str, FreezeReason, FreezeSide], ...] = ()
    overdraft: bool = False


@dataclass(frozen=True, slots=True)
class DriftResult:
    skipped_stale: bool = False
    cash_unknown: bool = False
    cash_warn_tolerance: bool = False
    drifted_dims: tuple[str, ...] = ()
    freezes_written: tuple[tuple[str, FreezeSide], ...] = ()


@dataclass(frozen=True, slots=True)
class SelfAuditReport:
    ok: bool
    failures: tuple[str, ...] = ()


def derive_unassigned(
    owners: Iterable[OwnerLedger],
    positions: Iterable[PosLedger],
    snap: PhysicalSnapshot,
    *,
    cash_formula: str | None = None,
) -> UnassignedView:
    """Derive ``UNASSIGNED`` and positive claims / isolated deficits (§7.1).

    Negative owner balances are isolated into ``deficit_*`` and NEVER net against positive claims.
    STOCK branch (``cash_formula is None`` or ``"available_plus_frozen"``) uses ``avail + frozen`` unchanged;
    CREDIT may pass ``cash_formula="available"`` per verified VC-1 (``None`` cash fields stay fail-closed).
    """
    claims_cash = 0
    deficit_cash = 0
    for o in owners:
        if o.cash_e4 >= 0:
            claims_cash += o.cash_e4
        else:
            deficit_cash += -o.cash_e4

    claims_qty: dict[str, int] = {}
    claims_sell: dict[str, int] = {}
    deficit_qty: dict[str, int] = {}
    for p in positions:
        sym = p.symbol
        if p.total_qty >= 0:
            claims_qty[sym] = claims_qty.get(sym, 0) + p.total_qty
        else:
            deficit_qty[sym] = deficit_qty.get(sym, 0) + (-p.total_qty)
            claims_qty.setdefault(sym, 0)
        if p.sellable_qty >= 0:
            claims_sell[sym] = claims_sell.get(sym, 0) + p.sellable_qty
        else:
            claims_sell.setdefault(sym, 0)

    phys_cash: int | None
    u_cash: int | None
    if cash_formula == "available":
        if snap.available_cash_e4 is not None:
            phys_cash = snap.available_cash_e4
            u_cash = phys_cash - claims_cash
        else:
            phys_cash = None
            u_cash = None
    elif snap.available_cash_e4 is not None and snap.frozen_cash_e4 is not None:
        phys_cash = snap.available_cash_e4 + snap.frozen_cash_e4
        u_cash = phys_cash - claims_cash
    else:
        phys_cash = None
        u_cash = None

    all_syms = sorted(set(snap.positions.keys()) | set(claims_qty.keys()) | set(claims_sell.keys()))
    u_qty: dict[str, int] = {}
    u_sell: dict[str, int] = {}
    u_locked: dict[str, int] = {}
    for sym in all_syms:
        p_phys = snap.positions.get(sym)
        ptot = p_phys.total_qty if p_phys is not None else 0
        pavail = p_phys.available_qty if p_phys is not None else 0
        cq = claims_qty.get(sym, 0)
        cs = claims_sell.get(sym, 0)
        uq = ptot - cq
        us = min(uq, pavail - cs)
        ul = min(uq, (ptot - pavail) - (cq - cs))
        u_qty[sym] = uq
        u_sell[sym] = us
        u_locked[sym] = ul

    return UnassignedView(
        claims_cash_e4=claims_cash,
        deficit_cash_e4=deficit_cash,
        phys_cash_e4=phys_cash,
        u_cash_e4=u_cash,
        claims_qty=MappingProxyType(claims_qty),
        claims_sell=MappingProxyType(claims_sell),
        deficit_qty=MappingProxyType(deficit_qty),
        u_qty=MappingProxyType(u_qty),
        u_sell=MappingProxyType(u_sell),
        u_locked=MappingProxyType(u_locked),
    )


def _params_digest(params: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(dict(params)).encode("utf-8")).hexdigest()


def _is_valid_lot_transfer(qty: int, source_total: int) -> bool:
    """Whole lots (multiple of 100) OR includes ALL odd-lot shares of the source (§8.1)."""
    if qty <= 0:
        return False
    rem = qty % LOT_SIZE
    if rem == 0:
        return True
    return source_total >= 0 and rem == (source_total % LOT_SIZE)


# ------------------------------------------------------------------------------------- engine


class AllocationEngine:
    """Single-UoW shared-account allocation ledger, pure-delta reservation tracker, and 5-check self-audit."""

    def __init__(
        self,
        db: Database,
        repo: GatewayRepo,
        *,
        clock: Clock | None = None,
        alerts: AlertSink | None = None,
    ) -> None:
        self.db = db
        self.repo = repo
        self._clock = clock or SystemClock()
        self._alerts = alerts

        # Immutable fee schedule cache: fee_ver -> FeeSchedule
        self._fee_schedules: dict[int, FeeSchedule] = {}
        # Pure-delta in-memory reservation accumulators (updated strictly in after_commit_state)
        self._cash_reserve: dict[tuple[str, str], int] = {}  # (account_id, owner) -> cash_e4
        self._sell_reserve: dict[tuple[str, str, str], int] = {}  # (account_id, owner, symbol) -> qty
        # Drift consecutive hit counters & temporary memory restrictions: (account_id, symbol) -> count
        self._drift_runs: dict[tuple[str, str], int] = {}
        self._temp_restricted: set[tuple[str, str, FreezeSide]] = set()
        # Optional hook invoked in after_commit_state when settle_order commits (keeps OMS/Risk in sync)
        self._on_order_settled: Callable[[Order, Order], None] | None = None

    def bind_order_settled_hook(self, fn: Callable[[Order, Order], None]) -> None:
        self._on_order_settled = fn

    # ------------------------------------------------------------------ fee schedule lookup

    def get_fee_schedule(self, fee_ver: int, conn: sqlite3.Connection | None = None) -> FeeSchedule | None:
        cached = self._fee_schedules.get(fee_ver)
        if cached is not None:
            return cached
        c = conn if conn is not None else self.db.conn
        row = c.execute("SELECT params_json FROM alloc_fee_schedules WHERE fee_ver = ?", (fee_ver,)).fetchone()
        if row is None:
            return None
        sched = FeeSchedule.from_row(fee_ver, str(row[0]))
        self._fee_schedules[fee_ver] = sched
        return sched

    def require_fee_schedule(self, fee_ver: int, conn: sqlite3.Connection | None = None) -> FeeSchedule:
        sched = self.get_fee_schedule(fee_ver, conn=conn)
        if sched is None:
            self.db.enter_safe_mode(f"alloc_missing_fee_schedule: fee_ver={fee_ver}")
            raise GatewayError(E_SAFE_MODE, f"missing immutable fee schedule fee_ver={fee_ver}")
        return sched

    # ------------------------------------------------------------------ pure-delta reservations (zero drift)

    def rebuild_reserves_from_orders(self, orders: Iterable[Order]) -> None:
        """Rebuild all cash & sellable reservations from scratch (matches incremental deltas identically)."""
        self._cash_reserve.clear()
        self._sell_reserve.clear()
        for o in orders:
            if o.fee_ver is None:
                continue
            sched = self.get_fee_schedule(o.fee_ver)
            res = order_reserve(o, sched)
            if res.cash_e4:
                k = (o.account_id, o.strategy_id)
                self._cash_reserve[k] = self._cash_reserve.get(k, 0) + res.cash_e4
            if res.sell_qty:
                ks = (o.account_id, o.strategy_id, o.symbol)
                self._sell_reserve[ks] = self._sell_reserve.get(ks, 0) + res.sell_qty

    def apply_order_reserve_delta(self, old: Order | None, new: Order) -> None:
        """Incremental pure-function reservation update (called strictly in ``after_commit_state``)."""
        if new.fee_ver is None and (old is None or old.fee_ver is None):
            return
        old_sched = self.get_fee_schedule(old.fee_ver) if (old is not None and old.fee_ver is not None) else None
        new_sched = self.get_fee_schedule(new.fee_ver) if new.fee_ver is not None else None
        r_old = order_reserve(old, old_sched)
        r_new = order_reserve(new, new_sched)
        delta = r_new - r_old
        if delta.cash_e4:
            k = (new.account_id, new.strategy_id)
            v = self._cash_reserve.get(k, 0) + delta.cash_e4
            if v == 0:
                self._cash_reserve.pop(k, None)
            else:
                self._cash_reserve[k] = v
        if delta.sell_qty:
            ks = (new.account_id, new.strategy_id, new.symbol)
            vs = self._sell_reserve.get(ks, 0) + delta.sell_qty
            if vs == 0:
                self._sell_reserve.pop(ks, None)
            else:
                self._sell_reserve[ks] = vs

    def reserved_cash_e4(self, account_id: str, owner: str) -> int:
        return self._cash_reserve.get((account_id, owner), 0)

    def reserved_sell_qty(self, account_id: str, owner: str, symbol: str) -> int:
        return self._sell_reserve.get((account_id, owner, symbol), 0)

    def total_open_buy_reserve_e4(self, account_id: str) -> int:
        return sum(v for (acc, _own), v in self._cash_reserve.items() if acc == account_id)

    def total_open_sell_reserve_by_symbol(self, account_id: str) -> dict[str, int]:
        out: dict[str, int] = {}
        for (acc, _own, sym), v in self._sell_reserve.items():
            if acc == account_id and v > 0:
                out[sym] = out.get(sym, 0) + v
        return out

    # ------------------------------------------------------------------ ledger reads & freeze helpers

    def _require_writable(self) -> None:
        if self.db.safe_mode:
            raise GatewayError(E_SAFE_MODE, "database is in SAFE_MODE; allocation writes refused")

    def read_account_meta(self, conn: sqlite3.Connection, account_id: str) -> tuple[str, int, int, AllocConfig]:
        """Return ``(account_day, last_post_us, fee_ver, AllocConfig)`` for ``account_id``."""
        row = conn.execute(
            "SELECT a.account_day, a.last_post_us, r.fee_ver, r.config_json "
            "FROM alloc_accounts a "
            "JOIN alloc_config_revs r ON a.account_id = r.account_id AND a.config_rev = r.rev "
            "WHERE a.account_id = ?",
            (account_id,),
        ).fetchone()
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"shared account {account_id} not found")
        return str(row[0]), int(row[1]), int(row[2]), AllocConfig.from_json(str(row[3]))

    def list_owners(self, account_id: str, conn: sqlite3.Connection | None = None) -> list[OwnerLedger]:
        c = conn if conn is not None else self.db.conn
        rows = c.execute(
            "SELECT account_id, owner, state, trade_suspended, cash_e4, version, updated_us "
            "FROM alloc_owners WHERE account_id = ? ORDER BY owner ASC",
            (account_id,),
        ).fetchall()
        return [
            OwnerLedger(
                account_id=str(r[0]),
                owner=str(r[1]),
                state=str(r[2]),
                trade_suspended=bool(int(r[3])),
                cash_e4=int(r[4]),
                version=int(r[5]),
                updated_us=int(r[6]),
            )
            for r in rows
        ]

    def get_owner(self, account_id: str, owner: str, conn: sqlite3.Connection | None = None) -> OwnerLedger | None:
        c = conn if conn is not None else self.db.conn
        r = c.execute(
            "SELECT account_id, owner, state, trade_suspended, cash_e4, version, updated_us "
            "FROM alloc_owners WHERE account_id = ? AND owner = ?",
            (account_id, owner),
        ).fetchone()
        if r is None:
            return None
        return OwnerLedger(str(r[0]), str(r[1]), str(r[2]), bool(int(r[3])), int(r[4]), int(r[5]), int(r[6]))

    def list_positions(
        self,
        account_id: str,
        *,
        owner: str | None = None,
        symbol: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> list[PosLedger]:
        c = conn if conn is not None else self.db.conn
        clauses = ["account_id = ?"]
        params: list[Any] = [account_id]
        if owner is not None:
            clauses.append("owner = ?")
            params.append(owner)
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol)
        rows = c.execute(
            f"SELECT account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us "
            f"FROM alloc_pos WHERE {' AND '.join(clauses)} ORDER BY owner ASC, symbol ASC",
            params,
        ).fetchall()
        return [
            PosLedger(str(r[0]), str(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6]), int(r[7]))
            for r in rows
        ]

    def get_pos(
        self, account_id: str, owner: str, symbol: str, conn: sqlite3.Connection | None = None
    ) -> PosLedger | None:
        c = conn if conn is not None else self.db.conn
        r = c.execute(
            "SELECT account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us "
            "FROM alloc_pos WHERE account_id = ? AND owner = ? AND symbol = ?",
            (account_id, owner, symbol),
        ).fetchone()
        if r is None:
            return None
        return PosLedger(str(r[0]), str(r[1]), str(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6]), int(r[7]))

    def list_freezes(
        self,
        account_id: str,
        *,
        symbol: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> list[FreezeRow]:
        c = conn if conn is not None else self.db.conn
        if symbol is not None:
            rows = c.execute(
                "SELECT account_id, symbol, reason, side, actor, ts_us FROM alloc_freeze "
                "WHERE account_id = ? AND symbol = ? ORDER BY reason ASC",
                (account_id, symbol),
            ).fetchall()
        else:
            rows = c.execute(
                "SELECT account_id, symbol, reason, side, actor, ts_us FROM alloc_freeze "
                "WHERE account_id = ? ORDER BY symbol ASC, reason ASC",
                (account_id,),
            ).fetchall()
        return [
            FreezeRow(str(r[0]), str(r[1]), r[2], r[3], str(r[4]), int(r[5]))
            for r in rows
        ]

    def effective_frozen_sides(
        self, account_id: str, symbol: str, conn: sqlite3.Connection | None = None
    ) -> frozenset[Side]:
        """Union of frozen sides across ALL reasons on ``(account_id, symbol)`` plus cash ``'*'`` for BUY."""
        blocked: set[Side] = set()
        for f in self.list_freezes(account_id, symbol=symbol, conn=conn):
            if f.side in ("BUY", "BOTH"):
                blocked.add(Side.BUY)
            if f.side in ("SELL", "BOTH"):
                blocked.add(Side.SELL)
        if symbol != CASH_SYMBOL:
            for f in self.list_freezes(account_id, symbol=CASH_SYMBOL, conn=conn):
                if f.side in ("BUY", "BOTH"):
                    blocked.add(Side.BUY)
        for (acc, sym, fside) in self._temp_restricted:
            if acc != account_id:
                continue
            if sym == symbol:
                if fside in ("BUY", "BOTH"):
                    blocked.add(Side.BUY)
                if fside in ("SELL", "BOTH"):
                    blocked.add(Side.SELL)
            elif sym == CASH_SYMBOL and fside in ("BUY", "BOTH"):
                blocked.add(Side.BUY)
        return frozenset(blocked)

    def add_freeze_in_uow(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        symbol: str,
        reason: FreezeReason,
        side: FreezeSide,
        actor: str,
        now_us: int,
    ) -> None:
        """Idempotent freeze write (``ON CONFLICT DO NOTHING``; never rolls back broker facts, §5)."""
        uow.execute(
            "INSERT INTO alloc_freeze(account_id, symbol, reason, side, actor, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?) ON CONFLICT(account_id, symbol, reason) DO NOTHING",
            (account_id, symbol, reason, side, actor, now_us),
        )

    # ------------------------------------------------------------------ pre-trade 6b & 6c check (§6.2)

    def check_pretrade(
        self,
        *,
        account_id: str,
        owner: str,
        symbol: str,
        side: Side,
        qty: int,
        ref_price_e4: int,
        fee_ver: int,
        phys_total_qty: int | None = None,
    ) -> tuple[bool, str | None, str]:
        """Rules 6b (freeze, cash, sellable) and 6c (odd-lot sell) for shared accounts (§6.2)."""
        if side in self.effective_frozen_sides(account_id, symbol):
            return False, E_ALLOC_FROZEN, f"allocation frozen for {account_id}/{symbol} ({side.value})"

        own = self.get_owner(account_id, owner)
        if own is None:
            return False, E_ALLOC_FROZEN, f"owner {owner} not found on shared account {account_id}"

        if side is Side.BUY:
            sched = self.require_fee_schedule(fee_ver)
            need_e4 = ref_price_e4 * qty + fee_for_schedule(Side.BUY, ref_price_e4 * qty, sched)
            free_e4 = own.cash_e4 - self.reserved_cash_e4(account_id, owner)
            if free_e4 < need_e4:
                return False, E_ALLOC_CASH, f"insufficient alloc cash: free={free_e4} < need={need_e4}"
            return True, None, ""

        if side is Side.SELL:
            pos = self.get_pos(account_id, owner, symbol)
            sellable = pos.sellable_qty if pos is not None else 0
            free_sell = sellable - self.reserved_sell_qty(account_id, owner, symbol)
            if free_sell < qty:
                return False, E_ALLOC_QTY, f"insufficient alloc sellable: free={free_sell} < qty={qty}"
            # Rule 6c: odd-lot sell must equal physical account's entire odd-lot shares
            rem = qty % LOT_SIZE
            if rem != 0 and phys_total_qty is not None and rem != (phys_total_qty % LOT_SIZE):
                return (
                    False,
                    E_ALLOC_QTY,
                    f"odd-lot sell {rem} must match physical account odd-lot {phys_total_qty % LOT_SIZE}",
                )
            return True, None, ""

        return False, E_INVALID_PARAM, f"unsupported side {side.value} on shared account"

    # ------------------------------------------------------------------ single-UoW order posting (§5)

    def init_order_posted_in_uow(self, uow: UnitOfWork, order_uid: int) -> None:
        """Create zero ``alloc_order_posted`` row atomically with shared-account order placement (§3.3)."""
        uow.execute(
            "INSERT OR IGNORE INTO alloc_order_posted(order_uid, fill_qty, principal_e4, fee_e4, pos_epoch) "
            "VALUES(?, 0, 0, 0, 0)",
            (order_uid,),
        )

    def _ensure_pos_row_in_uow(
        self, uow: UnitOfWork, account_id: str, owner: str, symbol: str, now_us: int
    ) -> PosLedger:
        pos = self.get_pos(account_id, owner, symbol, conn=self.db.conn)
        if pos is not None:
            return pos
        uow.execute(
            "INSERT INTO alloc_pos(account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
            "VALUES(?, ?, ?, 0, 0, 0, 0, ?)",
            (account_id, owner, symbol, now_us),
        )
        return PosLedger(account_id, owner, symbol, 0, 0, 0, 0, now_us)

    def post_order_change_in_uow(
        self,
        uow: UnitOfWork,
        order: Order,
        *,
        now_us: int,
        trade_date: str | None = None,
        actor: str = "system:fill",
        broker_final_complete: bool = False,
    ) -> PostResult:
        """Post incremental realized fill / manual-write-off deltas in caller's existing UoW (§5).

        ``broker_final_complete=True`` must be passed ONLY on a broker terminal order report carrying an
        explicit final traded volume (never by ``settle_order`` itself or by a partial late trade, §4.2).
        """
        if order.fee_ver is None:
            return PostResult()
        if order.biz is OrderBiz.DIRECT_REPAY:
            return PostResult()

        sched = self.require_fee_schedule(order.fee_ver, conn=self.db.conn)
        self.init_order_posted_in_uow(uow, order.order_uid)
        p_row = uow.execute(
            "SELECT fill_qty, principal_e4, fee_e4, pos_epoch, net_generated_e4 "
            "FROM alloc_order_posted WHERE order_uid = ?",
            (order.order_uid,),
        ).fetchone()
        assert p_row is not None
        posted_qty = int(p_row[0])
        posted_princ = int(p_row[1])
        posted_fee = int(p_row[2])
        posted_epoch = int(p_row[3])
        posted_net_gen = int(p_row[4])

        q = order_eff_qty(order)
        a = order_eff_amount_e4(order)
        f = fee_for_schedule(order.side, a, sched)
        dq = q - posted_qty
        da = a - posted_princ
        df = f - posted_fee

        freezes_added: list[tuple[str, FreezeReason, FreezeSide]] = []
        overdraft = False
        posted_any = False
        new_net_gen = posted_net_gen

        if dq != 0 or da != 0 or df != 0:
            posted_any = True
            acct_day, _lp, _fv, _acfg = self.read_account_meta(self.db.conn, order.account_id)
            own = self.get_owner(order.account_id, order.strategy_id, conn=self.db.conn)
            if own is None:
                raise GatewayError(
                    E_SAFE_MODE, f"alloc_owners row missing for ({order.account_id}, {order.strategy_id})"
                )
            pos = self._ensure_pos_row_in_uow(uow, order.account_id, order.strategy_id, order.symbol, now_us)
            orig_total = pos.total_qty
            new_posted_epoch = posted_epoch

            qty_delta = 0
            sellable_delta = 0
            cash_delta_e4 = 0
            cost_delta_e4 = 0

            if order.side is Side.BUY:
                qty_delta = dq
                if order.biz is OrderBiz.MARGIN_BUY:
                    from qmt_gateway.core.credit_allocation import parse_credit_terms

                    fm, _mb = parse_credit_terms(order.credit_terms_json)
                    cash_delta_e4 = 0 if fm == "FINANCED" else -df
                else:
                    cash_delta_e4 = -(da + df)
                if trade_date and len(trade_date) == 8 and trade_date != order.trading_day:
                    # §5: mismatched trade_date -> do NOT credit sellable_qty; freeze SELL until rollover confirmed
                    sellable_delta = 0
                    self.add_freeze_in_uow(
                        uow,
                        account_id=order.account_id,
                        symbol=order.symbol,
                        reason="ROLLOVER_UNCONFIRMED",
                        side="SELL",
                        actor=actor,
                        now_us=now_us,
                    )
                    freezes_added.append((order.symbol, "ROLLOVER_UNCONFIRMED", "SELL"))
                elif order.trading_day < acct_day:
                    sellable_delta = dq

                if dq != 0:
                    cost_delta_e4 = da + df
                    new_posted_epoch = pos.pos_epoch
                else:
                    # dq == 0 (late reprice / fee adjustment): only adjust cost if position has NOT closed out
                    cost_delta_e4 = (da + df) if posted_epoch == pos.pos_epoch else 0

            elif order.side is Side.SELL:
                qty_delta = -dq
                sellable_delta = -dq
                if order.biz is OrderBiz.SELL_TO_REPAY:
                    from qmt_gateway.core.credit_allocation import compute_sell_to_repay_fill_legs

                    dc, dnet, _old_f, _new_f = compute_sell_to_repay_fill_legs(posted_princ, a, sched)
                    cash_delta_e4 = dc
                    new_net_gen = posted_net_gen + dnet
                else:
                    cash_delta_e4 = da - df
                if dq != 0:
                    cost_delta_e4 = -cost_out_e4(pos.cost_e4, dq, orig_total)
                    new_posted_epoch = pos.pos_epoch
                else:
                    cost_delta_e4 = 0

            new_total = orig_total + qty_delta
            new_sellable = pos.sellable_qty + sellable_delta
            new_cost = pos.cost_e4 + cost_delta_e4
            new_pos_epoch = pos.pos_epoch

            # Zero cost whenever resulting position is <= 0 (no residual cost on zero/negative rows);
            # bump pos_epoch whenever total crosses from positive to <= 0.
            if new_total <= 0:
                cost_delta_e4 = -pos.cost_e4
                new_cost = 0
                if orig_total > 0:
                    new_pos_epoch = pos.pos_epoch + 1

            new_cash = own.cash_e4 + cash_delta_e4

            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = ?, version = version + 1, updated_us = ? "
                "WHERE account_id = ? AND owner = ?",
                (new_cash, now_us, order.account_id, order.strategy_id),
            )
            uow.execute(
                "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, cost_e4 = ?, pos_epoch = ?, updated_us = ? "
                "WHERE account_id = ? AND owner = ? AND symbol = ?",
                (
                    new_total,
                    new_sellable,
                    new_cost,
                    new_pos_epoch,
                    now_us,
                    order.account_id,
                    order.strategy_id,
                    order.symbol,
                ),
            )
            uow.execute(
                "UPDATE alloc_order_posted "
                "SET fill_qty = ?, principal_e4 = ?, fee_e4 = ?, pos_epoch = ?, net_generated_e4 = ? "
                "WHERE order_uid = ?",
                (q, a, f, new_posted_epoch, new_net_gen, order.order_uid),
            )
            if order.biz is OrderBiz.SELL_TO_REPAY:
                pend_row = uow.execute(
                    "SELECT COALESCE(SUM(pending_delta_e4), 0) FROM alloc_credit_leg WHERE order_uid = ?",
                    (order.order_uid,),
                ).fetchone()
                sum_pend = int(pend_row[0]) if pend_row is not None else 0
                if new_net_gen + sum_pend < 0:
                    from qmt_gateway.core.credit_allocation import record_credit_block_in_uow

                    record_credit_block_in_uow(
                        uow,
                        account_id=order.account_id,
                        reason="REPAY_CONFLICT",
                        scope_key=f"order:{order.order_uid}",
                        severity="MANUAL",
                        blocked_ops_json='["TRADE"]',
                        evidence_key=f"p_o_negative:{order.order_uid}",
                        actor=actor,
                        ts_us=now_us,
                    )
            if order.account_type is AccountType.CREDIT and own.state == "RETIRED":
                from qmt_gateway.core.credit_allocation import record_credit_block_in_uow

                record_credit_block_in_uow(
                    uow,
                    account_id=order.account_id,
                    reason="EXTERNAL_ACTIVITY",
                    scope_key=f"owner:{order.strategy_id}",
                    severity="MANUAL",
                    blocked_ops_json='["TRADE"]',
                    evidence_key=f"retired_owner_fill:{order.order_uid}",
                    actor=actor,
                    ts_us=now_us,
                )
            uow.execute(
                "UPDATE alloc_accounts SET last_post_us = ? WHERE account_id = ?",
                (now_us, order.account_id),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, "
                "qty_delta, sellable_delta, cash_delta_e4, cost_delta_e4, "
                "fill_qty_delta, principal_delta_e4, fee_delta_e4, "
                "order_uid, request_id, actor, note, ts_us) "
                "VALUES(?, ?, ?, 'FILL', ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL, ?)",
                (
                    order.account_id,
                    order.strategy_id,
                    order.trading_day,
                    order.symbol,
                    qty_delta,
                    sellable_delta,
                    cash_delta_e4,
                    cost_delta_e4,
                    dq,
                    da,
                    df,
                    order.order_uid,
                    actor,
                    now_us,
                ),
            )

            # Anomaly protections (idempotent freezes; never roll back broker facts)
            if new_total < 0 or new_sellable < 0:
                self.add_freeze_in_uow(
                    uow,
                    account_id=order.account_id,
                    symbol=order.symbol,
                    reason="NEGATIVE",
                    side="SELL",
                    actor=actor,
                    now_us=now_us,
                )
                freezes_added.append((order.symbol, "NEGATIVE", "SELL"))

            if new_cash < 0:
                overdraft = True
                self.add_freeze_in_uow(
                    uow,
                    account_id=order.account_id,
                    symbol=CASH_SYMBOL,
                    reason="NEGATIVE",
                    side="BUY",
                    actor=actor,
                    now_us=now_us,
                )
                freezes_added.append((CASH_SYMBOL, "NEGATIVE", "BUY"))
                if self._alerts is not None:
                    alerts = self._alerts
                    acc_id, sid_ref = order.account_id, order.strategy_id
                    uow.after_commit_io(
                        lambda: alerts.emit(
                            "ALLOC_OVERDRAFT",
                            level="CRITICAL",
                            msg=f"shared account {acc_id} owner {sid_ref} cash overdraft ({new_cash})",
                            data={"account_id": acc_id, "owner": sid_ref, "cash_e4": new_cash},
                        )
                    )

        if q > order.qty and order.qty > 0:
            self.add_freeze_in_uow(
                uow,
                account_id=order.account_id,
                symbol=order.symbol,
                reason="OVERFILL",
                side="BOTH",
                actor=actor,
                now_us=now_us,
            )
            freezes_added.append((order.symbol, "OVERFILL", "BOTH"))

        # §4.2: ONLY on an explicit complete broker terminal volume < manual write-off qty -> SETTLE_CONFLICT(BOTH)
        if (
            broker_final_complete
            and order.manual_qty > 0
            and order.is_terminal
            and order.state_source is StateSource.BROKER
            and order.unproven_qty == 0
            and order_filled_qty(order) < order.manual_qty
        ):
            self.add_freeze_in_uow(
                uow,
                account_id=order.account_id,
                symbol=order.symbol,
                reason="SETTLE_CONFLICT",
                side="BOTH",
                actor=actor,
                now_us=now_us,
            )
            freezes_added.append((order.symbol, "SETTLE_CONFLICT", "BOTH"))

        return PostResult(
            posted=posted_any,
            dq=dq,
            da=da,
            df=df,
            freezes_added=tuple(freezes_added),
            overdraft=overdraft,
        )

    # ------------------------------------------------------------------ idempotency header (offline replay!)

    def _check_idempotency(
        self,
        conn: sqlite3.Connection,
        *,
        request_id: str,
        op: str,
        params_sha256: str,
    ) -> dict[str, Any] | None:
        row = conn.execute(
            "SELECT op, params_sha256, result_json FROM alloc_requests WHERE request_id = ?",
            (request_id,),
        ).fetchone()
        if row is None:
            return None
        if str(row[0]) != op or str(row[1]) != params_sha256:
            raise GatewayError(
                E_CONFLICT,
                f"request_id {request_id} reused with different operation or parameters",
                data={"reason": "request_id_reused"},
            )
        parsed = json.loads(str(row[2]))
        assert isinstance(parsed, dict)
        return parsed

    def _record_request_and_audit_in_uow(
        self,
        uow: UnitOfWork,
        *,
        request_id: str,
        op: str,
        params_sha256: str,
        result: dict[str, Any],
        actor: str,
        target: str,
        now_us: int,
    ) -> None:
        res_json = canonical_json(result)
        uow.execute(
            "INSERT INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (request_id, op, params_sha256, res_json, actor, now_us),
        )
        self.repo.insert_audit(
            uow,
            now_us=now_us,
            actor=actor,
            action=f"ALLOC_{op}",
            target=target,
            detail=result,
        )

    # ------------------------------------------------------------------ manual write-off settle_order (§4.2)

    def settle_order(
        self,
        order_uid: int,
        *,
        manual_qty: int,
        manual_amount_e4: int,
        request_id: str,
        actor: str,
        note: str,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Manual write-off separating ``manual_qty``/``manual_amount_e4`` from broker counts (§4.2)."""
        self._require_writable()
        if not note.strip():
            raise GatewayError(E_INVALID_PARAM, "note is required for settle_order", data={"field": "note"})
        if manual_qty < 0 or manual_amount_e4 < 0:
            raise GatewayError(E_INVALID_PARAM, "manual_qty and manual_amount_e4 must be non-negative")

        params_sha = _params_digest(
            {
                "order_uid": order_uid,
                "manual_qty": manual_qty,
                "manual_amount_e4": manual_amount_e4,
                "note": note.strip(),
            }
        )
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="SETTLE_ORDER", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="SETTLE_ORDER", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            old = self.repo.get_order(order_uid)
            if old is None:
                raise GatewayError(E_NOT_FOUND, f"order {order_uid} not found")
            if old.account_type is AccountType.CREDIT or old.credit_phase is not None:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"generic settle_order is forbidden on shared CREDIT order {order_uid}; "
                    "append MANUAL_EVIDENCE fact instead",
                    data={"order_uid": order_uid, "reason": "credit_settle_order_forbidden"},
                )
            if old.fee_ver is None:
                raise GatewayError(E_INVALID_PARAM, f"order {order_uid} is not a shared-account order")
            if manual_qty < old.manual_qty or manual_amount_e4 < old.manual_amount_e4:
                raise GatewayError(E_CONFLICT, "manual write-off values cannot decrease")

            new = old.evolve()
            new.manual_qty = manual_qty
            new.manual_amount_e4 = manual_amount_e4
            new.unproven_qty = 0
            new.unproven_reason = None
            new.version = old.version + 1
            new.updated_us = ts_us

            self.repo.update_order(uow, new, expected_version=old.version)
            post_res = self.post_order_change_in_uow(uow, new, now_us=ts_us, actor=actor)
            result: dict[str, Any] = {
                "order_uid": order_uid,
                "manual_qty": manual_qty,
                "manual_amount_e4": manual_amount_e4,
                "dq": post_res.dq,
                "da": post_res.da,
                "df": post_res.df,
                "version": new.version,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="SETTLE_ORDER",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{new.account_id}:{order_uid}",
                now_us=ts_us,
            )
            def _post_settle() -> None:
                if self._on_order_settled is not None:
                    self._on_order_settled(old, new)
                self.apply_order_reserve_delta(old, new)

            uow.after_commit_state(_post_settle)
        return result

    # ------------------------------------------------------------------ drift evaluation & explicit unfreeze (§7.1)

    def evaluate_drift(
        self,
        account_id: str,
        snap: PhysicalSnapshot,
        *,
        now_us: int | None = None,
    ) -> DriftResult:
        """Compare physical snapshot against derived claims; persist DRIFT freeze after ``drift_confirm_runs``."""
        acct_day, last_post_us, _fv, acfg = self.read_account_meta(self.db.conn, account_id)
        _ = acct_day
        if snap.req_start_us <= last_post_us:
            return DriftResult(skipped_stale=True)

        ts_us = now_us if now_us is not None else self._clock.now_us()
        owners = self.list_owners(account_id)
        positions = self.list_positions(account_id)
        # A2: STOCK uses avail+frozen unchanged; CREDIT uses verified caps.cash_formula (None => unknown cash)
        at_row = self.db.conn.execute(
            "SELECT account_type FROM alloc_accounts WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        eff_cf: str | None = None
        credit_cf_missing = False
        if at_row is not None and str(at_row[0]) == "CREDIT":
            from qmt_gateway.core.credit_allocation import load_credit_gate

            gate = load_credit_gate(self.db.conn, account_id)
            eff_cf = gate.caps.active_cash_formula(ts_us) if gate is not None else None
            if eff_cf is None:
                credit_cf_missing = True
        if credit_cf_missing:
            uv = derive_unassigned(
                owners,
                positions,
                PhysicalSnapshot(
                    account_id=snap.account_id,
                    req_start_us=snap.req_start_us,
                    available_cash_e4=None,
                    frozen_cash_e4=None,
                    positions=snap.positions,
                ),
            )
        else:
            uv = derive_unassigned(owners, positions, snap, cash_formula=eff_cf)
        open_buy_res = self.total_open_buy_reserve_e4(account_id)
        open_sell_by_sym = self.total_open_sell_reserve_by_symbol(account_id)
        tol = acfg.cash_drift_tolerance_e4

        cash_unknown = uv.phys_cash_e4 is None
        cash_warn_tol = False
        drifted: list[tuple[str, FreezeSide]] = []

        if cash_unknown:
            self._temp_restricted.add((account_id, CASH_SYMBOL, "BUY"))
        else:
            assert uv.phys_cash_e4 is not None and uv.u_cash_e4 is not None
            self._temp_restricted.discard((account_id, CASH_SYMBOL, "BUY"))
            if uv.phys_cash_e4 + open_buy_res < uv.claims_cash_e4 - tol:
                drifted.append((CASH_SYMBOL, "BUY"))
            else:
                self._drift_runs.pop((account_id, CASH_SYMBOL), None)
                if -tol <= uv.u_cash_e4 < 0:
                    cash_warn_tol = True
                    if self._alerts is not None:
                        self._alerts.emit(
                            "ALLOC_CASH_DRIFT_WARN",
                            level="WARNING",
                            msg=f"shared account {account_id} U_cash={uv.u_cash_e4} within tolerance -{tol}",
                            data={"account_id": account_id, "u_cash_e4": uv.u_cash_e4, "tol_e4": tol},
                        )

        all_syms = sorted(set(uv.claims_qty.keys()) | set(uv.claims_sell.keys()) | set(snap.positions.keys()))
        for sym in all_syms:
            p_phys = snap.positions.get(sym)
            ptot = p_phys.total_qty if p_phys is not None else 0
            pavail = p_phys.available_qty if p_phys is not None else 0
            osell = open_sell_by_sym.get(sym, 0)
            qty_bad = (ptot + osell) < uv.claims_qty.get(sym, 0)
            sell_bad = (pavail + osell) < uv.claims_sell.get(sym, 0)
            if qty_bad or sell_bad:
                drifted.append((sym, "BOTH" if qty_bad else "SELL"))
            else:
                self._drift_runs.pop((account_id, sym), None)
                self._temp_restricted.discard((account_id, sym, "SELL"))
                self._temp_restricted.discard((account_id, sym, "BOTH"))

        freezes_written: list[tuple[str, FreezeSide]] = []
        to_persist: list[tuple[str, FreezeSide]] = []
        for sym, fside in drifted:
            key = (account_id, sym)
            cnt = self._drift_runs.get(key, 0) + 1
            self._drift_runs[key] = cnt
            self._temp_restricted.add((account_id, sym, fside))
            if cnt >= acfg.drift_confirm_runs:
                to_persist.append((sym, fside))

        if to_persist and not self.db.safe_mode:
            with UnitOfWork(self.db) as uow:
                for sym, fside in to_persist:
                    self.add_freeze_in_uow(
                        uow,
                        account_id=account_id,
                        symbol=sym,
                        reason="DRIFT",
                        side=fside,
                        actor="system:drift",
                        now_us=ts_us,
                    )
                    freezes_written.append((sym, fside))
                if self._alerts is not None:
                    alerts = self._alerts
                    dims = [s for s, _ in to_persist]
                    uow.after_commit_io(
                        lambda: alerts.emit(
                            "ALLOC_DRIFT_FREEZE",
                            level="CRITICAL",
                            msg=f"shared account {account_id} DRIFT freeze triggered on {dims}",
                            data={"account_id": account_id, "dimensions": dims},
                        )
                    )

        return DriftResult(
            skipped_stale=False,
            cash_unknown=cash_unknown,
            cash_warn_tolerance=cash_warn_tol,
            drifted_dims=tuple(s for s, _ in drifted),
            freezes_written=tuple(freezes_written),
        )

    def unfreeze(
        self,
        account_id: str,
        *,
        symbol: str,
        reason: FreezeReason,
        snap: PhysicalSnapshot | None,
        request_id: str,
        actor: str,
        note: str = "",
        has_open_orders: bool = True,
        has_unproven: bool = True,
        has_orphans: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Explicit per-reason unfreeze requiring ALL §7.1 sufficient healthy conditions (no auto-unfreeze)."""
        self._require_writable()
        params_sha = _params_digest({"account_id": account_id, "symbol": symbol, "reason": reason, "note": note})
        replay = self._check_idempotency(self.db.conn, request_id=request_id, op="UNFREEZE", params_sha256=params_sha)
        if replay is not None:
            return replay

        if snap is None:
            raise GatewayError(E_INVALID_PARAM, "fresh physical snapshot is required to unfreeze")

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="UNFREEZE", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            _day, last_post_us, _fv, acfg = self.read_account_meta(self.db.conn, account_id)
            if snap.req_start_us <= last_post_us:
                raise GatewayError(E_CONFLICT, "snapshot is stale relative to last_post_us")
            if has_open_orders:
                raise GatewayError(E_CONFLICT, "cannot unfreeze while non-terminal orders exist on dimension")
            if has_unproven:
                raise GatewayError(E_CONFLICT, "cannot unfreeze while unproven_qty exists on dimension")
            if has_orphans:
                raise GatewayError(E_CONFLICT, "cannot unfreeze while unclaimed ORPHAN trades exist")

            owners = self.list_owners(account_id, conn=self.db.conn)
            positions = self.list_positions(account_id, conn=self.db.conn)
            uv = derive_unassigned(owners, positions, snap)

            if symbol == CASH_SYMBOL:
                if any(o.cash_e4 < 0 for o in owners):
                    raise GatewayError(E_CONFLICT, "cannot unfreeze cash while negative owner cash exists")
                if uv.phys_cash_e4 is None:
                    raise GatewayError(E_CONFLICT, "cannot unfreeze cash while physical cash is unknown")
                if uv.phys_cash_e4 < uv.claims_cash_e4 - acfg.cash_drift_tolerance_e4:
                    raise GatewayError(E_CONFLICT, "physical cash is below claims minus tolerance")
            else:
                sym_pos = [p for p in positions if p.symbol == symbol]
                if any(p.total_qty < 0 or p.sellable_qty < 0 for p in sym_pos):
                    raise GatewayError(E_CONFLICT, f"cannot unfreeze {symbol} while negative position rows exist")
                p_phys = snap.positions.get(symbol)
                ptot = p_phys.total_qty if p_phys is not None else 0
                pavail = p_phys.available_qty if p_phys is not None else 0
                if ptot < uv.claims_qty.get(symbol, 0) or pavail < uv.claims_sell.get(symbol, 0):
                    raise GatewayError(E_CONFLICT, f"physical position of {symbol} is below ledger claims")

            cur = uow.execute(
                "DELETE FROM alloc_freeze WHERE account_id = ? AND symbol = ? AND reason = ?",
                (account_id, symbol, reason),
            )
            if cur.rowcount != 1:
                raise GatewayError(E_NOT_FOUND, f"freeze ({account_id}, {symbol}, {reason}) not found")

            result = {"account_id": account_id, "symbol": symbol, "reason": reason, "unfrozen": True}
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="UNFREEZE",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{symbol}:{reason}",
                now_us=ts_us,
            )
            uow.after_commit_state(lambda: self._drift_runs.pop((account_id, symbol), None))
        return result

    # ------------------------------------------------------------------ transfers, ADJUST, CORP_ACTION (§8.1)

    def transfer_cash(
        self,
        account_id: str,
        *,
        from_owner: str,
        to_owner: str,
        amount_e4: int,
        request_id: str,
        actor: str,
        snap: PhysicalSnapshot | None = None,
        note: str | None = None,
        has_orphans: bool = True,
        has_unproven_cash: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Cash transfer between UNASSIGNED and owners or between two owners (§8.1)."""
        self._require_writable()
        if amount_e4 <= 0 or from_owner == to_owner:
            raise GatewayError(E_INVALID_PARAM, "amount_e4 must be > 0 and from_owner != to_owner")

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "amount_e4": amount_e4,
                "note": note,
            }
        )
        # Step 1 (§8.1): check alloc_requests idempotency BEFORE requiring snapshot (offline replay!)
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="TRANSFER_CASH", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="TRANSFER_CASH", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            acct_day, last_post_us, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)

            if from_owner == UNASSIGNED_OWNER:
                if snap is None or snap.req_start_us <= last_post_us:
                    raise GatewayError(
                        E_CONFLICT, "fresh physical snapshot required for UNASSIGNED -> owner cash transfer"
                    )
                if has_orphans or has_unproven_cash:
                    raise GatewayError(E_CONFLICT, "cannot claim UNASSIGNED cash with orphans or unproven cash orders")
                owners = self.list_owners(account_id, conn=self.db.conn)
                at_in = uow.execute(
                    "SELECT account_type FROM alloc_accounts WHERE account_id = ?",
                    (account_id,),
                ).fetchone()
                eff_cash_formula: str | None = None
                if at_in is not None and str(at_in[0]) == "CREDIT":
                    from qmt_gateway.core.credit_allocation import load_credit_gate

                    gate_in = load_credit_gate(self.db.conn, account_id)
                    eff_cash_formula = gate_in.caps.active_cash_formula(ts_us) if gate_in is not None else None
                    if eff_cash_formula is None:
                        raise GatewayError(
                            E_CONFLICT,
                            "CREDIT cash_formula capability is unverified; cannot compute UNASSIGNED cash",
                        )
                uv = derive_unassigned(owners, (), snap, cash_formula=eff_cash_formula)
                if uv.u_cash_e4 is None or snap.available_cash_e4 is None:
                    raise GatewayError(E_CONFLICT, "physical cash is unknown")
                sum_free_owners = sum(
                    max(0, o.cash_e4 - self.reserved_cash_e4(account_id, o.owner)) for o in owners
                )
                cap = min(uv.u_cash_e4, snap.available_cash_e4 - sum_free_owners)
                if amount_e4 > cap:
                    raise GatewayError(
                        E_ALLOC_CASH,
                        f"transfer {amount_e4} exceeds UNASSIGNED cash cap {cap}",
                        data={"cap_e4": cap, "u_cash_e4": uv.u_cash_e4},
                    )
            else:
                src = self.get_owner(account_id, from_owner, conn=self.db.conn)
                if src is None:
                    raise GatewayError(E_NOT_FOUND, f"owner {from_owner} not found on {account_id}")
                free_src = src.cash_e4 - self.reserved_cash_e4(account_id, from_owner)
                if amount_e4 > free_src:
                    raise GatewayError(E_ALLOC_CASH, f"transfer {amount_e4} exceeds free cash {free_src}")
                at_row = uow.execute(
                    "SELECT account_type FROM alloc_accounts WHERE account_id = ?",
                    (account_id,),
                ).fetchone()
                if at_row is not None and str(at_row[0]) == "CREDIT":
                    from qmt_gateway.core.credit_allocation import verify_credit_cash_out_cover

                    verify_credit_cash_out_cover(
                        self.db.conn,
                        account_id=account_id,
                        owner=from_owner,
                        cash_out_e4=amount_e4,
                        op_name="TRANSFER_OUT",
                    )

            if to_owner != UNASSIGNED_OWNER:
                dst = self.get_owner(account_id, to_owner, conn=self.db.conn)
                if dst is None:
                    raise GatewayError(E_NOT_FOUND, f"owner {to_owner} not found on {account_id}")

            if from_owner != UNASSIGNED_OWNER:
                uow.execute(
                    "UPDATE alloc_owners SET cash_e4 = cash_e4 - ?, version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (amount_e4, ts_us, account_id, from_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, cash_delta_e4, request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'TRANSFER', NULL, ?, ?, ?, ?, ?)",
                    (account_id, from_owner, acct_day, -amount_e4, request_id, actor, note, ts_us),
                )
            if to_owner != UNASSIGNED_OWNER:
                uow.execute(
                    "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (amount_e4, ts_us, account_id, to_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, cash_delta_e4, request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'TRANSFER', NULL, ?, ?, ?, ?, ?)",
                    (account_id, to_owner, acct_day, amount_e4, request_id, actor, note, ts_us),
                )

            result = {
                "account_id": account_id,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "amount_e4": amount_e4,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="TRANSFER_CASH",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:cash",
                now_us=ts_us,
            )
        return result

    def transfer_position(
        self,
        account_id: str,
        *,
        symbol: str,
        from_owner: str,
        to_owner: str,
        sellable_qty: int,
        locked_qty: int = 0,
        request_id: str,
        actor: str,
        snap: PhysicalSnapshot | None = None,
        cost_e4: int | None = None,
        note: str | None = None,
        has_open_orders: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Position transfer between UNASSIGNED and owners or between two owners with pos_epoch conservation (§8.1)."""
        self._require_writable()
        total_xfer = sellable_qty + locked_qty
        if sellable_qty < 0 or locked_qty < 0 or total_xfer <= 0 or from_owner == to_owner:
            raise GatewayError(E_INVALID_PARAM, "invalid transfer quantities or owners")

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "symbol": symbol,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "sellable_qty": sellable_qty,
                "locked_qty": locked_qty,
                "cost_e4": cost_e4,
                "note": note,
            }
        )
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="TRANSFER_POS", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="TRANSFER_POS", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            if has_open_orders:
                raise GatewayError(E_CONFLICT, f"cannot transfer {symbol} while non-terminal orders exist")

            acct_day, last_post_us, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            moved_cost_e4: int

            if from_owner == UNASSIGNED_OWNER:
                if snap is None or snap.req_start_us <= last_post_us:
                    raise GatewayError(E_CONFLICT, "fresh physical snapshot required for UNASSIGNED -> owner transfer")
                owners = self.list_owners(account_id, conn=self.db.conn)
                positions = self.list_positions(account_id, symbol=symbol, conn=self.db.conn)
                uv = derive_unassigned(owners, positions, snap)
                uq = uv.u_qty.get(symbol, 0)
                us = uv.u_sell.get(symbol, 0)
                ul = uv.u_locked.get(symbol, 0)
                if (sellable_qty > 0 and sellable_qty > us) or (locked_qty > 0 and locked_qty > ul) or total_xfer > uq:
                    raise GatewayError(
                        E_ALLOC_QTY,
                        f"UNASSIGNED transfer ({sellable_qty}+{locked_qty}) exceeds caps "
                        f"(U_sell={us}, U_locked={ul}, U_qty={uq})",
                    )
                if not _is_valid_lot_transfer(total_xfer, uq):
                    raise GatewayError(E_ALLOC_QTY, "odd-lot transfer must include all odd-lot shares of UNASSIGNED")
                if cost_e4 is not None:
                    if cost_e4 < 0:
                        raise GatewayError(E_INVALID_PARAM, "cost_e4 must be non-negative")
                    moved_cost_e4 = cost_e4
                else:
                    p_phys = snap.positions.get(symbol)
                    if p_phys is None or p_phys.cost_price_e4 is None or p_phys.cost_price_e4 < 0:
                        raise GatewayError(E_INVALID_PARAM, "cost_e4 or broker cost_price_e4 is required")
                    moved_cost_e4 = p_phys.cost_price_e4 * total_xfer
            else:
                src_pos = self.get_pos(account_id, from_owner, symbol, conn=self.db.conn)
                if src_pos is None:
                    raise GatewayError(E_ALLOC_QTY, f"owner {from_owner} has no position in {symbol}")
                at_row_p = uow.execute(
                    "SELECT account_type FROM alloc_accounts WHERE account_id = ?",
                    (account_id,),
                ).fetchone()
                if at_row_p is not None and str(at_row_p[0]) == "CREDIT":
                    from qmt_gateway.core.credit_allocation import verify_credit_cash_out_cover

                    verify_credit_cash_out_cover(
                        self.db.conn,
                        account_id=account_id,
                        owner=from_owner,
                        cash_out_e4=0,
                        op_name="TRANSFER_OUT",
                    )
                pos_total_cap = max(0, src_pos.total_qty)
                free_sell = max(0, src_pos.sellable_qty - self.reserved_sell_qty(account_id, from_owner, symbol))
                src_locked = max(0, min(pos_total_cap, src_pos.total_qty - max(0, src_pos.sellable_qty)))
                if sellable_qty > free_sell or locked_qty > src_locked or total_xfer > pos_total_cap:
                    raise GatewayError(
                        E_ALLOC_QTY,
                        f"transfer ({sellable_qty}+{locked_qty}) exceeds available "
                        f"({free_sell}+{src_locked}, total={pos_total_cap})",
                    )
                if not _is_valid_lot_transfer(total_xfer, src_pos.total_qty):
                    raise GatewayError(E_ALLOC_QTY, "odd-lot transfer must include all odd-lot shares of source owner")
                moved_cost_e4 = cost_out_e4(src_pos.cost_e4, total_xfer, src_pos.total_qty)

            if to_owner != UNASSIGNED_OWNER and self.get_owner(account_id, to_owner, conn=self.db.conn) is None:
                raise GatewayError(E_NOT_FOUND, f"owner {to_owner} not found on {account_id}")

            # Apply outbound mutation with pos_epoch closeout bump!
            if from_owner != UNASSIGNED_OWNER:
                src_pos = self.get_pos(account_id, from_owner, symbol, conn=self.db.conn)
                assert src_pos is not None
                new_tot = src_pos.total_qty - total_xfer
                new_sell = src_pos.sellable_qty - sellable_qty
                new_cost = src_pos.cost_e4 - moved_cost_e4
                new_epoch = src_pos.pos_epoch
                out_cost_delta = -moved_cost_e4
                if src_pos.total_qty > 0 and new_tot <= 0:
                    out_cost_delta = -src_pos.cost_e4
                    moved_cost_e4 = src_pos.cost_e4
                    new_cost = 0
                    new_epoch = src_pos.pos_epoch + 1
                uow.execute(
                    "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, cost_e4 = ?, pos_epoch = ?, updated_us = ? "
                    "WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (new_tot, new_sell, new_cost, new_epoch, ts_us, account_id, from_owner, symbol),
                )
                uow.execute(
                    "UPDATE alloc_owners SET version = version + 1, updated_us = ? WHERE account_id = ? AND owner = ?",
                    (ts_us, account_id, from_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                    "request_id, actor, note, ts_us) VALUES(?, ?, ?, 'TRANSFER', ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        account_id,
                        from_owner,
                        acct_day,
                        symbol,
                        -total_xfer,
                        -sellable_qty,
                        out_cost_delta,
                        request_id,
                        actor,
                        note,
                        ts_us,
                    ),
                )

            # Apply inbound mutation (zero residual cost if resulting total_qty <= 0!)
            if to_owner != UNASSIGNED_OWNER:
                dst_pos = self._ensure_pos_row_in_uow(uow, account_id, to_owner, symbol, ts_us)
                dst_new_tot = dst_pos.total_qty + total_xfer
                dst_new_sell = dst_pos.sellable_qty + sellable_qty
                if dst_new_tot <= 0:
                    in_cost_delta = -dst_pos.cost_e4
                    dst_new_cost = 0
                else:
                    in_cost_delta = moved_cost_e4
                    dst_new_cost = dst_pos.cost_e4 + moved_cost_e4
                uow.execute(
                    "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, "
                    "cost_e4 = ?, updated_us = ? WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (dst_new_tot, dst_new_sell, dst_new_cost, ts_us, account_id, to_owner, symbol),
                )
                uow.execute(
                    "UPDATE alloc_owners SET version = version + 1, updated_us = ? WHERE account_id = ? AND owner = ?",
                    (ts_us, account_id, to_owner),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                    "request_id, actor, note, ts_us) VALUES(?, ?, ?, 'TRANSFER', ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        account_id,
                        to_owner,
                        acct_day,
                        symbol,
                        total_xfer,
                        sellable_qty,
                        in_cost_delta,
                        request_id,
                        actor,
                        note,
                        ts_us,
                    ),
                )

            result = {
                "account_id": account_id,
                "symbol": symbol,
                "from_owner": from_owner,
                "to_owner": to_owner,
                "sellable_qty": sellable_qty,
                "locked_qty": locked_qty,
                "cost_e4": moved_cost_e4,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="TRANSFER_POS",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{symbol}",
                now_us=ts_us,
            )
        return result

    def adjust_ledger(
        self,
        account_id: str,
        *,
        owner: str,
        symbol: str | None = None,
        cash_delta_e4: int = 0,
        qty_delta: int = 0,
        sellable_delta: int = 0,
        cost_delta_e4: int = 0,
        request_id: str,
        actor: str,
        note: str,
        snap: PhysicalSnapshot | None = None,
        has_open_orders: bool = True,
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Explicit operator ADJUST with positive-claim U_* caps and special 'locked -> sellable' rule (§8.1)."""
        self._require_writable()
        if not note.strip():
            raise GatewayError(E_INVALID_PARAM, "note is required for ADJUST", data={"field": "note"})
        if cash_delta_e4 == 0 and qty_delta == 0 and sellable_delta == 0 and cost_delta_e4 == 0:
            raise GatewayError(E_INVALID_PARAM, "ADJUST requires at least one non-zero delta")
        has_pos_delta = qty_delta != 0 or sellable_delta != 0 or cost_delta_e4 != 0
        if has_pos_delta and not symbol:
            raise GatewayError(E_INVALID_PARAM, "symbol is required for position ADJUST")
        # B3-03: cash-only ADJUST always stores symbol=NULL so startup self-audit check 1 never sees orphan pos rows.
        eff_symbol: str | None = symbol if has_pos_delta else None

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "owner": owner,
                "symbol": eff_symbol,
                "cash_delta_e4": cash_delta_e4,
                "qty_delta": qty_delta,
                "sellable_delta": sellable_delta,
                "cost_delta_e4": cost_delta_e4,
                "note": note.strip(),
            }
        )
        replay = self._check_idempotency(self.db.conn, request_id=request_id, op="ADJUST", params_sha256=params_sha)
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="ADJUST", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            acct_day, last_post_us, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            own = self.get_owner(account_id, owner, conn=self.db.conn)
            if own is None:
                raise GatewayError(E_NOT_FOUND, f"owner {owner} not found on {account_id}")

            owners = self.list_owners(account_id, conn=self.db.conn)
            positions = self.list_positions(account_id, symbol=eff_symbol, conn=self.db.conn) if eff_symbol else []
            uv = derive_unassigned(owners, positions, snap) if snap is not None else None

            # B3-02: cap positive-claim increase max(0, new) - max(0, old) so negative rows can repair back to 0!
            if cash_delta_e4 > 0:
                cash_claim_inc = max(0, own.cash_e4 + cash_delta_e4) - max(0, own.cash_e4)
                if cash_claim_inc > 0:
                    if snap is None or snap.req_start_us <= last_post_us or uv is None or uv.u_cash_e4 is None:
                        raise GatewayError(E_CONFLICT, "fresh physical snapshot required for positive cash ADJUST")
                    if cash_claim_inc > uv.u_cash_e4:
                        raise GatewayError(
                            E_ALLOC_CASH,
                            f"cash ADJUST positive-claim increase +{cash_claim_inc} exceeds U_cash {uv.u_cash_e4}",
                        )
            elif cash_delta_e4 < 0:
                if own.cash_e4 < 0:
                    raise GatewayError(
                        E_ALLOC_CASH, "negative cash ADJUST cannot make a negative balance more negative"
                    )
                free_c = own.cash_e4 - self.reserved_cash_e4(account_id, owner)
                if -cash_delta_e4 > free_c:
                    raise GatewayError(E_ALLOC_CASH, f"cash ADJUST {cash_delta_e4} exceeds free cash {free_c}")

            at_row_adj = uow.execute(
                "SELECT account_type FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if at_row_adj is not None and str(at_row_adj[0]) == "CREDIT":
                from qmt_gateway.core.credit_allocation import verify_credit_cash_out_cover

                verify_credit_cash_out_cover(
                    self.db.conn,
                    account_id=account_id,
                    owner=owner,
                    cash_out_e4=(-cash_delta_e4 if cash_delta_e4 < 0 else 0),
                    op_name="ADJUST",
                )

            # Position validation
            eff_cost_delta = cost_delta_e4
            if eff_symbol is not None:
                pos = self._ensure_pos_row_in_uow(uow, account_id, owner, eff_symbol, ts_us)
                is_locked_to_sellable = qty_delta == 0 and sellable_delta > 0 and cost_delta_e4 == 0
                new_tot = pos.total_qty + qty_delta
                new_sell = pos.sellable_qty + sellable_delta

                if is_locked_to_sellable:
                    # §8.1: exempt from U_qty cap; capped by min(own locked, phys.available - claims_sell)
                    if has_open_orders:
                        raise GatewayError(E_CONFLICT, f"cannot unlock {eff_symbol} while non-terminal orders exist")
                    if snap is None or snap.req_start_us <= last_post_us or uv is None:
                        raise GatewayError(E_CONFLICT, "fresh physical snapshot required for locked->sellable ADJUST")
                    own_locked = max(0, min(max(0, pos.total_qty), pos.total_qty - max(0, pos.sellable_qty)))
                    p_phys = snap.positions.get(eff_symbol)
                    pavail = p_phys.available_qty if p_phys is not None else 0
                    phys_net_sell = pavail - uv.claims_sell.get(eff_symbol, 0)
                    cap = min(own_locked, phys_net_sell)
                    sell_claim_inc = max(0, new_sell) - max(0, pos.sellable_qty)
                    if sell_claim_inc > cap:
                        raise GatewayError(
                            E_ALLOC_QTY,
                            f"locked->sellable ADJUST {sellable_delta} exceeds cap {cap} "
                            f"(own_locked={own_locked}, phys_net_sell={phys_net_sell})",
                        )
                else:
                    qty_claim_inc = max(0, new_tot) - max(0, pos.total_qty)
                    sell_claim_inc = max(0, new_sell) - max(0, pos.sellable_qty)
                    old_locked_claim = max(0, pos.total_qty) - max(0, pos.sellable_qty)
                    new_locked_claim = max(0, new_tot) - max(0, new_sell)
                    locked_claim_inc = new_locked_claim - old_locked_claim
                    # B3 R2 carry-over: when ADJUST only lowers sellable (e.g. repairing ROLLOVER_UNCONFIRMED),
                    # total claim does not grow; cap locked claim check by min(locked_claim_inc, max(0, qty_claim_inc)).
                    eff_locked_claim_inc = min(locked_claim_inc, max(0, qty_claim_inc))

                    if qty_claim_inc > 0 or sell_claim_inc > 0 or eff_locked_claim_inc > 0:
                        if snap is None or snap.req_start_us <= last_post_us or uv is None:
                            raise GatewayError(E_CONFLICT, "fresh snapshot required for positive position ADJUST")
                        if qty_claim_inc > 0 and qty_claim_inc > uv.u_qty.get(eff_symbol, 0):
                            raise GatewayError(E_ALLOC_QTY, f"qty ADJUST claim increase +{qty_claim_inc} exceeds U_qty")
                        if sell_claim_inc > 0 and sell_claim_inc > uv.u_sell.get(eff_symbol, 0):
                            raise GatewayError(
                                E_ALLOC_QTY, f"sellable ADJUST claim increase +{sell_claim_inc} exceeds U_sell"
                            )
                        if eff_locked_claim_inc > 0 and eff_locked_claim_inc > uv.u_locked.get(eff_symbol, 0):
                            raise GatewayError(
                                E_ALLOC_QTY, f"locked ADJUST claim increase +{eff_locked_claim_inc} exceeds U_locked"
                            )
                    if qty_delta < 0:
                        if pos.total_qty < 0:
                            raise GatewayError(E_ALLOC_QTY, "negative qty ADJUST cannot worsen a negative position")
                        if new_tot < 0:
                            raise GatewayError(E_ALLOC_QTY, "negative qty ADJUST exceeds position total_qty")
                    if sellable_delta < 0:
                        if pos.sellable_qty < 0:
                            raise GatewayError(E_ALLOC_QTY, "negative sellable ADJUST cannot worsen negative sellable")
                        free_s = pos.sellable_qty - self.reserved_sell_qty(account_id, owner, eff_symbol)
                        if -sellable_delta > free_s:
                            raise GatewayError(
                                E_ALLOC_QTY, f"sellable ADJUST {sellable_delta} exceeds free sellable {free_s}"
                            )

                if new_sell > new_tot and new_tot >= 0:
                    raise GatewayError(E_INVALID_PARAM, "sellable_qty cannot exceed total_qty")
                new_cost = pos.cost_e4 + eff_cost_delta
                new_epoch = pos.pos_epoch
                if new_tot <= 0:
                    eff_cost_delta = -pos.cost_e4
                    new_cost = 0
                    if pos.total_qty > 0:
                        new_epoch = pos.pos_epoch + 1

                uow.execute(
                    "UPDATE alloc_pos SET total_qty = ?, sellable_qty = ?, cost_e4 = ?, pos_epoch = ?, updated_us = ? "
                    "WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (new_tot, new_sell, new_cost, new_epoch, ts_us, account_id, owner, eff_symbol),
                )

            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                "WHERE account_id = ? AND owner = ?",
                (cash_delta_e4, ts_us, account_id, owner),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cash_delta_e4, "
                "cost_delta_e4, request_id, actor, note, ts_us) "
                "VALUES(?, ?, ?, 'ADJUST', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    account_id,
                    owner,
                    acct_day,
                    eff_symbol,
                    qty_delta,
                    sellable_delta,
                    cash_delta_e4,
                    eff_cost_delta,
                    request_id,
                    actor,
                    note.strip(),
                    ts_us,
                ),
            )

            result = {
                "account_id": account_id,
                "owner": owner,
                "symbol": eff_symbol,
                "cash_delta_e4": cash_delta_e4,
                "qty_delta": qty_delta,
                "sellable_delta": sellable_delta,
                "cost_delta_e4": eff_cost_delta,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="ADJUST",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{owner}:{eff_symbol or '*'}",
                now_us=ts_us,
            )
        return result

    def apply_corp_action(
        self,
        account_id: str,
        *,
        symbol: str,
        record_day: str,
        bonus_num: int = 0,
        bonus_den: int = 1,
        dividend_e4_per_share: int = 0,
        request_id: str,
        actor: str,
        note: str = "",
        now_us: int | None = None,
    ) -> dict[str, Any]:
        """Proportional corporate action distribution by record-date EOD positions from journal (§8.1)."""
        self._require_writable()
        if bonus_num < 0 or bonus_den <= 0 or dividend_e4_per_share < 0:
            raise GatewayError(E_INVALID_PARAM, "invalid corporate action parameters")
        if bonus_num == 0 and dividend_e4_per_share == 0:
            raise GatewayError(E_INVALID_PARAM, "CORP_ACTION requires non-zero bonus or dividend")

        params_sha = _params_digest(
            {
                "account_id": account_id,
                "symbol": symbol,
                "record_day": record_day,
                "bonus_num": bonus_num,
                "bonus_den": bonus_den,
                "dividend_e4_per_share": dividend_e4_per_share,
                "note": note,
            }
        )
        replay = self._check_idempotency(
            self.db.conn, request_id=request_id, op="CORP_ACTION", params_sha256=params_sha
        )
        if replay is not None:
            return replay

        ts_us = now_us if now_us is not None else self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            replay2 = self._check_idempotency(
                self.db.conn, request_id=request_id, op="CORP_ACTION", params_sha256=params_sha
            )
            if replay2 is not None:
                return replay2

            acct_day, _lp, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            if len(record_day) != 8 or not record_day.isdigit() or record_day >= acct_day:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"record_day {record_day!r} must be a YYYYMMDD date strictly earlier than account_day {acct_day}",
                    data={"field": "record_day"},
                )
            min_day_row = uow.execute(
                "SELECT MIN(COALESCE(o.trading_day, j.trading_day)) "
                "FROM alloc_journal j LEFT JOIN orders o ON j.order_uid = o.order_uid "
                "WHERE j.account_id = ?",
                (account_id,),
            ).fetchone()
            if min_day_row is None or min_day_row[0] is None or str(min_day_row[0]) > record_day:
                raise GatewayError(
                    E_CONFLICT,
                    f"CORP_ACTION disabled: journal history starts after record_day {record_day}",
                )

            # Recompute record-day EOD positions per owner strictly from alloc_journal (attributing FILLs by order day)
            rec_rows = uow.execute(
                "SELECT j.owner, SUM(j.qty_delta) "
                "FROM alloc_journal j LEFT JOIN orders o ON j.order_uid = o.order_uid "
                "WHERE j.account_id = ? AND j.symbol = ? AND COALESCE(o.trading_day, j.trading_day) <= ? "
                "GROUP BY j.owner ORDER BY j.owner ASC",
                (account_id, symbol, record_day),
            ).fetchall()

            distributed: dict[str, dict[str, int]] = {}
            for r in rec_rows:
                own_id = str(r[0])
                rec_qty = int(r[1] or 0)
                if rec_qty <= 0:
                    continue
                add_qty = (rec_qty * bonus_num) // bonus_den if bonus_num > 0 else 0
                add_cash = rec_qty * dividend_e4_per_share if dividend_e4_per_share > 0 else 0
                if add_qty == 0 and add_cash == 0:
                    continue
                if add_qty > 0:
                    self._ensure_pos_row_in_uow(uow, account_id, own_id, symbol, ts_us)
                    uow.execute(
                        "UPDATE alloc_pos SET total_qty = total_qty + ?, sellable_qty = sellable_qty + ?, "
                        "updated_us = ? WHERE account_id = ? AND owner = ? AND symbol = ?",
                        (add_qty, add_qty, ts_us, account_id, own_id, symbol),
                    )
                uow.execute(
                    "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (add_cash, ts_us, account_id, own_id),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cash_delta_e4, "
                    "cost_delta_e4, request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'CORP_ACTION', ?, ?, ?, ?, 0, ?, ?, ?, ?)",
                    (
                        account_id,
                        own_id,
                        acct_day,
                        symbol,
                        add_qty,
                        add_qty,
                        add_cash,
                        request_id,
                        actor,
                        note or f"record_day={record_day}",
                        ts_us,
                    ),
                )
                distributed[own_id] = {"record_qty": rec_qty, "bonus_qty": add_qty, "cash_e4": add_cash}

            result = {
                "account_id": account_id,
                "symbol": symbol,
                "record_day": record_day,
                "distributed": distributed,
            }
            self._record_request_and_audit_in_uow(
                uow,
                request_id=request_id,
                op="CORP_ACTION",
                params_sha256=params_sha,
                result=result,
                actor=actor,
                target=f"{account_id}:{symbol}",
                now_us=ts_us,
            )
        return result

    # ------------------------------------------------------------------ day rollover (§7.2)

    def rollover_account_day(
        self,
        account_id: str,
        *,
        new_day: str,
        snap: PhysicalSnapshot,
        actor: str = "system:rollover",
        now_us: int | None = None,
    ) -> int:
        """Advance ``alloc_accounts.account_day`` to ``new_day``, writing per-position ROLLOVER journal rows (§7.2)."""
        self._require_writable()
        ts_us = now_us if now_us is not None else self._clock.now_us()
        rolled_rows = 0
        with UnitOfWork(self.db) as uow:
            cur_day, last_post_us, _fv, _acfg = self.read_account_meta(self.db.conn, account_id)
            if new_day <= cur_day:
                return 0
            if snap.req_start_us <= last_post_us:
                raise GatewayError(E_CONFLICT, "fresh physical snapshot required for account_day rollover")

            acct_type_row = uow.execute(
                "SELECT account_type FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if acct_type_row is not None and str(acct_type_row[0]) == "CREDIT":
                from qmt_gateway.core.credit_allocation import rollover_credit_account_day_in_uow

                return rollover_credit_account_day_in_uow(
                    uow,
                    account_id=account_id,
                    cur_day=cur_day,
                    new_day=new_day,
                    snap=snap,
                    actor=actor,
                    ts_us=ts_us,
                )

            positions = self.list_positions(account_id, conn=self.db.conn)
            claims_sell_after: dict[str, int] = {}
            for p in positions:
                if p.sellable_qty != p.total_qty:
                    s_delta = p.total_qty - p.sellable_qty
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, sellable_delta, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ROLLOVER', ?, ?, ?, ?, ?)",
                        (account_id, p.owner, new_day, p.symbol, s_delta, actor, f"{cur_day}->{new_day}", ts_us),
                    )
                    uow.execute(
                        "UPDATE alloc_pos SET sellable_qty = total_qty, updated_us = ? "
                        "WHERE account_id = ? AND owner = ? AND symbol = ?",
                        (ts_us, account_id, p.owner, p.symbol),
                    )
                    uow.execute(
                        "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (ts_us, account_id, p.owner),
                    )
                    rolled_rows += 1
                if p.total_qty > 0:
                    claims_sell_after[p.symbol] = claims_sell_after.get(p.symbol, 0) + p.total_qty

            # Freeze SELL if broker physical available_qty is insufficient after T+1 unlock
            for sym, need_sell in claims_sell_after.items():
                p_phys = snap.positions.get(sym)
                pavail = p_phys.available_qty if p_phys is not None else 0
                if pavail < need_sell:
                    self.add_freeze_in_uow(
                        uow,
                        account_id=account_id,
                        symbol=sym,
                        reason="ROLLOVER_UNCONFIRMED",
                        side="SELL",
                        actor=actor,
                        now_us=ts_us,
                    )

            uow.execute(
                "UPDATE alloc_accounts SET account_day = ? WHERE account_id = ?",
                (new_day, account_id),
            )
        return rolled_rows

    # ------------------------------------------------------------------ 5-check startup self-audit (INV-19, §8.2)

    def run_self_audit(self, *, enter_safe_mode_on_failure: bool = True) -> SelfAuditReport:
        """Execute all 5 INV-19 startup self-audit checks (§8.2); mismatch enters SAFE_MODE."""
        c = self.db.conn
        failures: list[str] = []

        # ---- Check 1: Ledger (alloc_owners / alloc_pos) == SUM(alloc_journal) [+ SUM(alloc_credit_leg)] ----
        owner_cash: dict[tuple[str, str], int] = {
            (str(r[0]), str(r[1])): int(r[2])
            for r in c.execute("SELECT account_id, owner, cash_e4 FROM alloc_owners")
        }
        jrn_cash: dict[tuple[str, str], int] = {
            (str(r[0]), str(r[1])): int(r[2] or 0)
            for r in c.execute(
                "SELECT account_id, owner, SUM(cash_delta_e4) FROM alloc_journal GROUP BY account_id, owner"
            )
        }
        credit_leg_cash: dict[tuple[str, str], int] = {
            (str(r[0]), str(r[1])): int(r[2] or 0)
            for r in c.execute(
                "SELECT account_id, owner, SUM(cash_delta_e4) FROM alloc_credit_leg "
                "WHERE owner IS NOT NULL GROUP BY account_id, owner"
            )
        }
        for key in sorted(set(owner_cash) | set(jrn_cash) | set(credit_leg_cash)):
            expected_cash = jrn_cash.get(key, 0) + credit_leg_cash.get(key, 0)
            if key not in owner_cash:
                failures.append(f"check1: journal/credit owner {key} missing from alloc_owners")
            elif owner_cash[key] != expected_cash:
                failures.append(
                    f"check1: alloc_owners{key}.cash_e4={owner_cash[key]} != ledger_sum={expected_cash}"
                )

        pos_map: dict[tuple[str, str, str], tuple[int, int, int]] = {
            (str(r[0]), str(r[1]), str(r[2])): (int(r[3]), int(r[4]), int(r[5]))
            for r in c.execute("SELECT account_id, owner, symbol, total_qty, sellable_qty, cost_e4 FROM alloc_pos")
        }
        jrn_pos: dict[tuple[str, str, str], tuple[int, int, int]] = {
            (str(r[0]), str(r[1]), str(r[2])): (int(r[3] or 0), int(r[4] or 0), int(r[5] or 0))
            for r in c.execute(
                "SELECT account_id, owner, symbol, SUM(qty_delta), SUM(sellable_delta), SUM(cost_delta_e4) "
                "FROM alloc_journal WHERE symbol IS NOT NULL GROUP BY account_id, owner, symbol"
            )
        }
        for pkey in sorted(set(pos_map) | set(jrn_pos)):
            if pkey not in pos_map:
                failures.append(f"check1: journal pos {pkey} missing from alloc_pos")
            elif pos_map[pkey] != jrn_pos.get(pkey, (0, 0, 0)):
                failures.append(
                    f"check1: alloc_pos{pkey}={pos_map[pkey]} != journal_sum={jrn_pos.get(pkey, (0, 0, 0))}"
                )

        # ---- Check 2: alloc_order_posted == SUM(alloc_journal FILL deltas) ----
        posted_map: dict[int, tuple[int, int, int]] = {
            int(r[0]): (int(r[1]), int(r[2]), int(r[3]))
            for r in c.execute("SELECT order_uid, fill_qty, principal_e4, fee_e4 FROM alloc_order_posted")
        }
        jrn_fill_map: dict[int, tuple[int, int, int]] = {
            int(r[0]): (int(r[1] or 0), int(r[2] or 0), int(r[3] or 0))
            for r in c.execute(
                "SELECT order_uid, SUM(fill_qty_delta), SUM(principal_delta_e4), SUM(fee_delta_e4) "
                "FROM alloc_journal WHERE kind = 'FILL' GROUP BY order_uid"
            )
        }
        for uid in sorted(set(posted_map) | set(jrn_fill_map)):
            if posted_map.get(uid, (0, 0, 0)) != jrn_fill_map.get(uid, (0, 0, 0)):
                failures.append(
                    f"check2: order {uid} posted={posted_map.get(uid)} != journal_fill_sum={jrn_fill_map.get(uid)}"
                )

        # ---- Check 3 & Check 5: alloc_order_posted <-> orders (fee_ver IS NOT NULL) ----
        alloc_order_rows = c.execute("SELECT * FROM orders WHERE fee_ver IS NOT NULL ORDER BY order_uid ASC").fetchall()
        alloc_uids: set[int] = set()
        from qmt_gateway.storage.repos import _row_to_order

        for r in alloc_order_rows:
            o = _row_to_order(r)
            alloc_uids.add(o.order_uid)
            if o.order_uid not in posted_map:
                failures.append(f"check5: alloc order {o.order_uid} missing from alloc_order_posted")
                continue
            assert o.fee_ver is not None
            sched = self.get_fee_schedule(o.fee_ver, conn=c)
            if sched is None:
                failures.append(f"check3: order {o.order_uid} references missing fee_ver={o.fee_ver}")
                continue
            exp_q = order_eff_qty(o)
            exp_a = order_eff_amount_e4(o)
            exp_f = fee_for_schedule(o.side, exp_a, sched)
            if posted_map[o.order_uid] != (exp_q, exp_a, exp_f):
                failures.append(
                    f"check3: order {o.order_uid} posted={posted_map[o.order_uid]} != expected={(exp_q, exp_a, exp_f)}"
                )

        for uid, vals in sorted(posted_map.items()):
            if uid not in alloc_uids:
                failures.append(f"check5: orphan alloc_order_posted row for non-alloc order_uid={uid}")
            if vals != (0, 0, 0) and uid not in jrn_fill_map:
                failures.append(f"check5: non-zero alloc_order_posted order_uid={uid} has no FILL journal row")

        for uid in sorted(jrn_fill_map):
            if uid not in alloc_uids:
                failures.append(f"check5: FILL journal row references non-alloc order_uid={uid}")

        # ---- Check 4: FILL intra-row identity (STOCK BUY/SELL + CREDIT 33/27/34/31) ----
        order_meta: dict[int, tuple[str, str, str | None]] = {
            int(r[0]): (str(r[1]), str(r[2]), str(r[3]) if r[3] is not None else None)
            for r in c.execute("SELECT order_uid, side, biz, credit_terms_json FROM orders WHERE fee_ver IS NOT NULL")
        }
        posted_net_gen: dict[int, int] = {
            int(r[0]): int(r[1])
            for r in c.execute("SELECT order_uid, net_generated_e4 FROM alloc_order_posted")
        }
        sell_repay_jrn_totals: dict[int, tuple[int, int, int]] = {}
        for r in c.execute(
            "SELECT jid, order_uid, qty_delta, cash_delta_e4, fill_qty_delta, principal_delta_e4, fee_delta_e4 "
            "FROM alloc_journal WHERE kind = 'FILL'"
        ):
            jid = int(r[0])
            uid = int(r[1])
            q_d, c_d, fq_d, pr_d, f_d = int(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6])
            meta_row = order_meta.get(uid)
            if meta_row is None:
                failures.append(f"check4: FILL jid={jid} references unknown alloc order {uid}")
                continue
            side_s, biz_s, terms_s = meta_row
            if biz_s == "MARGIN_BUY":
                fee_mode = "CASH"
                if terms_s:
                    try:
                        tm = json.loads(terms_s)
                        if isinstance(tm, dict) and tm.get("fee_mode") == "FINANCED":
                            fee_mode = "FINANCED"
                    except ValueError:
                        pass
                exp_c = 0 if fee_mode == "FINANCED" else -f_d
                if c_d != exp_c or q_d != fq_d:
                    failures.append(f"check4: MARGIN_BUY FILL jid={jid} identity mismatch (cash={c_d} vs {exp_c})")
            elif biz_s == "SELL_TO_REPAY":
                if q_d != -fq_d:
                    failures.append(f"check4: SELL_TO_REPAY FILL jid={jid} qty mismatch ({q_d} vs -{fq_d})")
                prev_c, prev_pr, prev_f = sell_repay_jrn_totals.get(uid, (0, 0, 0))
                sell_repay_jrn_totals[uid] = (prev_c + c_d, prev_pr + pr_d, prev_f + f_d)
            elif side_s == "BUY":
                if c_d != -(pr_d + f_d) or q_d != fq_d:
                    failures.append(
                        f"check4: BUY FILL jid={jid} identity mismatch "
                        f"(cash={c_d} vs -{pr_d}+{f_d}, qty={q_d} vs {fq_d})"
                    )
            elif side_s == "SELL":
                if c_d != (pr_d - f_d) or q_d != -fq_d:
                    failures.append(
                        f"check4: SELL FILL jid={jid} identity mismatch "
                        f"(cash={c_d} vs {pr_d}-{f_d}, qty={q_d} vs -{fq_d})"
                    )
            else:
                failures.append(f"check4: FILL jid={jid} invalid order side {side_s!r}")

        for uid, (sum_c, sum_pr, sum_f) in sorted(sell_repay_jrn_totals.items()):
            net_total = sum_pr - sum_f
            net_gen = posted_net_gen.get(uid, 0)
            if sum_c + net_gen != net_total or sum_c != min(0, net_total) or net_gen != max(0, net_total):
                failures.append(
                    f"check4: SELL_TO_REPAY order {uid} two-leg mismatch "
                    f"(cash={sum_c}, net_gen={net_gen}, net={net_total})"
                )

        # ---- CREDIT checks 1..8 (§6.4, no-op on STOCK-only DBs) ----
        from qmt_gateway.core.credit_allocation import run_credit_self_audit

        failures.extend(run_credit_self_audit(c))

        ok = not failures
        if not ok and enter_safe_mode_on_failure:
            self.db.enter_safe_mode(f"alloc_ledger_mismatch: {failures[0]}")
        return SelfAuditReport(ok=ok, failures=tuple(failures))
