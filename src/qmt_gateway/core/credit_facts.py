"""Deterministic single-flight CREDIT fact projector (R7.5-C rev5, Batch E3, SA-4).

Pure attribution rules (zero float arithmetic, zero rate_bp guessing):
- ``COLLATERAL_BUY(33)`` / ``COLLATERAL_SELL(34)``: broker-terminal with zero unproven qty & zero price gap
  auto-finalize via ``FINAL`` (including backfilling pre-existing ``WAIT`` orders from E1/E2).
- ``MARGIN_BUY(27)`` (under ORDER lock): separate existing-contract interest growth (``INTEREST_ACCRUE``) from new
  FIN compact attribution (``OPEN`` + ``FINAL`` when H=0) and same-order partial-fill principal increases on a
  contract already opened by the held order; ambiguous/multi-compact -> ``CONTRACT_DISPUTED``.
- ``SELL_TO_REPAY(31)`` / ``DIRECT_REPAY(32)`` (under ORDER lock): same-day unambiguous principal/interest
  decreases -> ``REPAY`` (+ ``FINAL`` once settleable); cross-day interest accrual or ambiguous deltas ->
  ``CONTRACT_DISPUTED`` / ``REPAY_CONFLICT`` (keep lock; resolved via audited operator APIs).
- ``DIRECT_REPAY(32)`` is NEVER auto-finalized on zero-fill/timeout/broker-terminal without explicit proof.
- Unlocked period: pure interest increase -> ``INTEREST_ACCRUE``; principal change / interest drop / new compact ->
  ``EXTERNAL_ACTIVITY`` block.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass, field
import sqlite3
from typing import Any

from qmt_gateway.core.credit_allocation import (
    CreditLedgerEngine,
    CreditLegSpec,
    compute_credit_order_metrics,
    is_credit_order_settleable,
    load_credit_gate,
    parse_credit_terms,
    record_credit_block_in_uow,
)
from qmt_gateway.core.credit_snapshot import CreditSnapshot
from qmt_gateway.core.strategy_registry import FeeSchedule
from qmt_gateway.domain.enums import OrderBiz, StateSource
from qmt_gateway.domain.models import CreditDebt, Order, order_eff_qty
from qmt_gateway.storage.db import Database, UnitOfWork


@dataclass(frozen=True, slots=True)
class ProjectedContract:
    """Active (non-CLOSED) row from ``alloc_fin_contract``."""

    contract_key: str
    owner: str | None
    symbol: str
    open_day: str | None
    due_day: str | None
    state: str
    principal_e4: int
    interest_e4: int
    fee_e4: int
    margin_bp: int | None
    version: int = 0


@dataclass(frozen=True, slots=True)
class CreditProjectionAction:
    """Single deterministic ledger fact or block emitted by ``derive_credit_facts``."""

    kind: str  # "FINAL" | "OPEN" | "REPAY" | "INTEREST_ACCRUE" | "BLOCK"
    fact_key: str = ""
    order_uid: int | None = None
    source: Mapping[str, Any] = field(default_factory=dict)
    legs: tuple[CreditLegSpec, ...] = ()
    new_contract: Mapping[str, Any] | None = None
    close_contract_keys: tuple[str, ...] = ()
    settle_order: bool = False
    block: tuple[str, str, str, str, str] | None = None  # (reason, scope_key, severity, blocked_ops_json, ev_key)


def derive_credit_facts(
    *,
    account_id: str,
    today: str,
    snapshot_key: str,
    unsettled_orders: Sequence[Order],
    schedule: FeeSchedule,
    pending_net_by_uid: Mapping[int, int],
    projected_contracts: Mapping[str, ProjectedContract],
    broker_debts: Sequence[CreditDebt],
    lock_holder_uid: int | None,
    lock_opened_contracts: AbstractSet[str] = frozenset(),
) -> list[CreditProjectionAction]:
    """Pure SA-4 credit fact derivation from a VALID CreditSnapshot + DB projection state."""
    actions: list[CreditProjectionAction] = []

    # 1. Backfill & auto-FINAL all broker-terminal settleable 33/34 orders (WAIT/PARTIAL)
    for o in unsettled_orders:
        if o.account_id != account_id or o.credit_phase not in ("WAIT", "PARTIAL"):
            continue
        if o.biz not in (OrderBiz.COLLATERAL_BUY, OrderBiz.COLLATERAL_SELL):
            continue
        if o.state_source is not StateSource.BROKER:
            continue
        fm, _mb = parse_credit_terms(o.credit_terms_json)
        ok_settle, _why = is_credit_order_settleable(o, schedule, fee_mode=fm)
        if ok_settle:
            actions.append(
                CreditProjectionAction(
                    kind="FINAL",
                    fact_key=f"auto_final:{o.order_uid}",
                    order_uid=o.order_uid,
                    source={"auto_collateral_final": True, "biz": o.biz.value, "snapshot_key": snapshot_key},
                    legs=(),
                    settle_order=True,
                )
            )

    broker_by_key: dict[str, CreditDebt] = {
        d.compact_id: d for d in broker_debts if d.compact_id is not None and d.compact_id.strip()
    }
    new_compacts = [d for cid, d in broker_by_key.items() if cid not in projected_contracts]

    # Precompute per-existing-contract (dp, di, cur_p, cur_i)
    deltas: dict[str, tuple[int, int, int, int]] = {}
    for cid, pc in projected_contracts.items():
        bd = broker_by_key.get(cid)
        cur_p = bd.remaining_amount_e4 if (bd is not None and bd.remaining_amount_e4 is not None) else 0
        cur_i = bd.interest_e4 if (bd is not None and bd.interest_e4 is not None) else 0
        deltas[cid] = (cur_p - pc.principal_e4, cur_i - pc.interest_e4, cur_p, cur_i)

    orders_by_uid = {o.order_uid: o for o in unsettled_orders if o.account_id == account_id}
    lock_order = orders_by_uid.get(lock_holder_uid) if lock_holder_uid is not None else None

    # 2. Unlocked state: only pure interest growth is auto-projected; any other change -> EXTERNAL_ACTIVITY
    if lock_order is None:
        if new_compacts:
            actions.append(
                CreditProjectionAction(
                    kind="BLOCK",
                    block=(
                        "EXTERNAL_ACTIVITY",
                        "*",
                        "MANUAL",
                        '["TRADE"]',
                        f"unlocked_new_compact:{new_compacts[0].compact_id}",
                    ),
                )
            )
        for cid, (dp, di, _cur_p, cur_i) in sorted(deltas.items()):
            pc = projected_contracts[cid]
            if dp == 0 and di > 0:
                actions.append(
                    CreditProjectionAction(
                        kind="INTEREST_ACCRUE",
                        fact_key=f"auto_interest:{cid}:v{pc.version}:{cur_i}",
                        order_uid=None,
                        source={
                            "contract_key": cid,
                            "prev_interest_e4": pc.interest_e4,
                            "interest_e4": cur_i,
                            "interest_delta_e4": di,
                        },
                        legs=(CreditLegSpec(contract_key=cid, owner=pc.owner, interest_delta_e4=di),),
                    )
                )
            elif dp != 0 or di < 0:
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "EXTERNAL_ACTIVITY",
                            "*",
                            "MANUAL",
                            '["TRADE"]',
                            f"unlocked_contract_delta:{cid}:dp={dp}:di={di}",
                        ),
                    )
                )
        return actions

    # 3. Single-flight ORDER lock held by 27 / 31 / 32
    fm, mb = parse_credit_terms(lock_order.credit_terms_json)
    uid = lock_order.order_uid

    if lock_order.biz is OrderBiz.MARGIN_BUY:
        metrics = compute_credit_order_metrics(
            lock_order, schedule, fee_mode=fm, proved_financed_e4=lock_order.proved_financed_e4
        )
        proved_fin_after = lock_order.proved_financed_e4
        proved_qty_after = lock_order.proved_financed_qty
        rem_h = metrics.h_e4
        existing_27_inc = False

        # Separate existing-contract pure interest growth from 27's principal attribution (Open Q#3 + H2 partial fills)
        for cid, (dp, di, cur_p, cur_i) in sorted(deltas.items()):
            pc = projected_contracts[cid]
            if dp == 0 and di > 0:
                actions.append(
                    CreditProjectionAction(
                        kind="INTEREST_ACCRUE",
                        fact_key=f"auto_interest:{cid}:v{pc.version}:{cur_i}",
                        order_uid=None,
                        source={
                            "contract_key": cid,
                            "prev_interest_e4": pc.interest_e4,
                            "interest_e4": cur_i,
                            "interest_delta_e4": di,
                        },
                        legs=(CreditLegSpec(contract_key=cid, owner=pc.owner, interest_delta_e4=di),),
                    )
                )
            elif (
                dp > 0
                and di == 0
                and cid in lock_opened_contracts
                and pc.owner == lock_order.strategy_id
                and pc.open_day == lock_order.trading_day
                and pc.symbol.upper() == lock_order.symbol.upper()
                and dp <= rem_h
            ):
                add_qty = max(0, order_eff_qty(lock_order) - proved_qty_after)
                actions.append(
                    CreditProjectionAction(
                        kind="OPEN",
                        fact_key=f"auto_open_inc:{uid}:{cid}:{cur_p}",
                        order_uid=uid,
                        source={
                            "contract_key": cid,
                            "prev_principal_e4": pc.principal_e4,
                            "principal_e4": cur_p,
                            "principal_delta_e4": dp,
                        },
                        legs=(
                            CreditLegSpec(
                                contract_key=cid,
                                owner=lock_order.strategy_id,
                                order_uid=uid,
                                principal_delta_e4=dp,
                                financed_delta_e4=dp,
                                financed_qty_delta=add_qty,
                            ),
                        ),
                    )
                )
                proved_fin_after += dp
                proved_qty_after += add_qty
                rem_h -= dp
                existing_27_inc = True
            elif dp != 0 or di < 0:
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "CONTRACT_DISPUTED",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"27_existing_contract_delta:{cid}:dp={dp}:di={di}",
                        ),
                    )
                )
                return actions

        fin_new = [d for d in new_compacts if d.kind == "FIN"]
        if len(fin_new) > 1 or (existing_27_inc and fin_new):
            actions.append(
                CreditProjectionAction(
                    kind="BLOCK",
                    block=(
                        "CONTRACT_DISPUTED",
                        f"order:{uid}",
                        "MANUAL",
                        '["TRADE"]',
                        f"27_multi_new_compacts:{len(fin_new)}",
                    ),
                )
            )
            return actions

        if len(fin_new) == 1:
            d = fin_new[0]
            assert d.compact_id is not None
            rem = d.remaining_amount_e4 if d.remaining_amount_e4 is not None else 0
            sym_ok = (d.symbol is None) or (d.symbol.upper() == lock_order.symbol.upper())
            day_ok = (d.open_date is None) or (d.open_date == lock_order.trading_day)
            if (not sym_ok) or (not day_ok) or rem <= 0 or rem > rem_h:
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "CONTRACT_DISPUTED",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"27_compact_mismatch:{d.compact_id}:rem={rem}:h={rem_h}",
                        ),
                    )
                )
                return actions

            add_qty = max(0, order_eff_qty(lock_order) - proved_qty_after)
            actions.append(
                CreditProjectionAction(
                    kind="OPEN",
                    fact_key=f"auto_open:{uid}:{d.compact_id}",
                    order_uid=uid,
                    source={
                        "contract_key": d.compact_id,
                        "principal_e4": rem,
                        "snapshot_key": snapshot_key,
                    },
                    new_contract={
                        "contract_key": d.compact_id,
                        "owner": lock_order.strategy_id,
                        "symbol": lock_order.symbol,
                        "open_day": d.open_date or lock_order.trading_day,
                        "due_day": d.due_date,
                        "margin_bp": mb,
                    },
                    legs=(
                        CreditLegSpec(
                            contract_key=d.compact_id,
                            owner=lock_order.strategy_id,
                            order_uid=uid,
                            principal_delta_e4=rem,
                            financed_delta_e4=rem,
                            financed_qty_delta=add_qty,
                        ),
                    ),
                )
            )
            proved_fin_after += rem
            ok_after, _ = is_credit_order_settleable(
                lock_order,
                schedule,
                fee_mode=fm,
                proved_financed_e4=proved_fin_after,
            )
            if lock_order.state_source is StateSource.BROKER and ok_after:
                actions.append(
                    CreditProjectionAction(
                        kind="FINAL",
                        fact_key=f"auto_final:{uid}",
                        order_uid=uid,
                        source={"auto_27_final": True, "snapshot_key": snapshot_key},
                        legs=(),
                        settle_order=True,
                    )
                )
            return actions

        # Zero new compacts: if already fully proved (incl. partial-fill continuation above) & terminal, finalize
        ok_now, _ = is_credit_order_settleable(
            lock_order, schedule, fee_mode=fm, proved_financed_e4=proved_fin_after
        )
        if lock_order.state_source is StateSource.BROKER and ok_now:
            actions.append(
                CreditProjectionAction(
                    kind="FINAL",
                    fact_key=f"auto_final:{uid}",
                    order_uid=uid,
                    source={"auto_27_final": True, "snapshot_key": snapshot_key},
                    legs=(),
                    settle_order=True,
                )
            )
        return actions

    if lock_order.biz in (OrderBiz.SELL_TO_REPAY, OrderBiz.DIRECT_REPAY):
        if new_compacts:
            actions.append(
                CreditProjectionAction(
                    kind="BLOCK",
                    block=(
                        "REPAY_CONFLICT",
                        f"order:{uid}",
                        "MANUAL",
                        '["TRADE"]',
                        f"repay_lock_new_compact:{new_compacts[0].compact_id}",
                    ),
                )
            )
            return actions

        # Check all existing contracts owned by lock_order.strategy_id (and reject cross-day interest ambiguity!)
        repay_legs: list[CreditLegSpec] = []
        close_keys: list[str] = []
        repaid_total = 0
        for cid, (dp, di, cur_p, cur_i) in sorted(deltas.items()):
            pc = projected_contracts[cid]
            if dp == 0 and di == 0:
                continue
            if pc.owner != lock_order.strategy_id:
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "REPAY_CONFLICT",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"repay_other_owner_contract:{cid}",
                        ),
                    )
                )
                return actions
            if dp > 0:
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "REPAY_CONFLICT",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"repay_principal_increase:{cid}:dp={dp}",
                        ),
                    )
                )
                return actions
            if di > 0:
                # Open Q#3: NEVER guess interest via rate_bp; interest growth under repay lock -> DISPUTED
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "CONTRACT_DISPUTED",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"repay_interest_accrued_under_lock:{cid}:di={di}:day={today}vs{lock_order.trading_day}",
                        ),
                    )
                )
                return actions

            # dp <= 0 and di <= 0 with at least one strict decrease
            if today != lock_order.trading_day:
                # Cross-day repayment delta under lock is fail-closed DISPUTED for operator review (Open Q#3)
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "CONTRACT_DISPUTED",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"repay_cross_day_delta:{cid}:{lock_order.trading_day}->{today}",
                        ),
                    )
                )
                return actions

            leg_repaid = -(dp + di)
            repaid_total += leg_repaid
            if lock_order.biz is OrderBiz.SELL_TO_REPAY:
                repay_legs.append(
                    CreditLegSpec(
                        contract_key=cid,
                        owner=lock_order.strategy_id,
                        order_uid=uid,
                        principal_delta_e4=dp,
                        interest_delta_e4=di,
                        pending_delta_e4=-leg_repaid,
                    )
                )
            else:
                repay_legs.append(
                    CreditLegSpec(
                        contract_key=cid,
                        owner=lock_order.strategy_id,
                        order_uid=uid,
                        principal_delta_e4=dp,
                        interest_delta_e4=di,
                        cash_delta_e4=-leg_repaid,
                        debit_delta_e4=leg_repaid,
                    )
                )
            if cur_p == 0 and cur_i == 0 and pc.fee_e4 == 0:
                close_keys.append(cid)

        if lock_order.biz is OrderBiz.SELL_TO_REPAY:
            p_o = pending_net_by_uid.get(uid, 0)
            if repaid_total > p_o:
                actions.append(
                    CreditProjectionAction(
                        kind="BLOCK",
                        block=(
                            "REPAY_CONFLICT",
                            f"order:{uid}",
                            "MANUAL",
                            '["TRADE"]',
                            f"31_repaid_exceeds_pending:{repaid_total}>{p_o}",
                        ),
                    )
                )
                return actions
            if repaid_total > 0:
                actions.append(
                    CreditProjectionAction(
                        kind="REPAY",
                        fact_key=f"auto_repay:{uid}:{snapshot_key}",
                        order_uid=uid,
                        source={"repaid_e4": repaid_total, "snapshot_key": snapshot_key},
                        legs=tuple(repay_legs),
                        close_contract_keys=tuple(close_keys),
                    )
                )
            p_o_after = p_o - repaid_total
            ok_31, _ = is_credit_order_settleable(
                lock_order, schedule, fee_mode=fm, pending_net_e4=p_o_after
            )
            if lock_order.state_source is StateSource.BROKER and ok_31:
                actions.append(
                    CreditProjectionAction(
                        kind="FINAL",
                        fact_key=f"auto_final:{uid}",
                        order_uid=uid,
                        source={"auto_31_final": True, "snapshot_key": snapshot_key},
                        legs=(),
                        settle_order=True,
                    )
                )
            return actions

        # DIRECT_REPAY (32): NEVER auto-settle without full compact debit proof!
        amt = lock_order.amount_e4 or 0
        rem_unproved = amt - lock_order.proved_debit_e4 - lock_order.proved_not_exec_e4
        if repaid_total > rem_unproved:
            actions.append(
                CreditProjectionAction(
                    kind="BLOCK",
                    block=(
                        "REPAY_CONFLICT",
                        f"order:{uid}",
                        "MANUAL",
                        '["TRADE"]',
                        f"32_repaid_exceeds_amount:{repaid_total}>{rem_unproved}",
                    ),
                )
            )
            return actions
        if repaid_total > 0:
            actions.append(
                CreditProjectionAction(
                    kind="REPAY",
                    fact_key=f"auto_repay:{uid}:{snapshot_key}",
                    order_uid=uid,
                    source={"repaid_e4": repaid_total, "snapshot_key": snapshot_key},
                    legs=tuple(repay_legs),
                    close_contract_keys=tuple(close_keys),
                )
            )
        proved_debit_after = lock_order.proved_debit_e4 + repaid_total
        if amt > 0 and proved_debit_after + lock_order.proved_not_exec_e4 == amt:
            actions.append(
                CreditProjectionAction(
                    kind="FINAL",
                    fact_key=f"auto_final:{uid}",
                    order_uid=uid,
                    source={"auto_32_final": True, "snapshot_key": snapshot_key},
                    legs=(),
                    settle_order=True,
                )
            )

    return actions


def _load_projected_contracts(conn: sqlite3.Connection, account_id: str) -> dict[str, ProjectedContract]:
    out: dict[str, ProjectedContract] = {}
    for r in conn.execute(
        "SELECT contract_key, owner, symbol, open_day, due_day, state, "
        "principal_e4, interest_e4, fee_e4, margin_bp, version "
        "FROM alloc_fin_contract WHERE account_id = ? AND state <> 'CLOSED'",
        (account_id,),
    ).fetchall():
        ck = str(r[0])
        out[ck] = ProjectedContract(
            contract_key=ck,
            owner=str(r[1]) if r[1] is not None else None,
            symbol=str(r[2]),
            open_day=str(r[3]) if r[3] is not None else None,
            due_day=str(r[4]) if r[4] is not None else None,
            state=str(r[5]),
            principal_e4=int(r[6]),
            interest_e4=int(r[7]),
            fee_e4=int(r[8]),
            margin_bp=int(r[9]) if r[9] is not None else None,
            version=int(r[10]),
        )
    return out


def project_credit_facts_for_account(
    db: Database,
    *,
    account_id: str,
    today: str,
    snap: CreditSnapshot,
    schedule: FeeSchedule,
    oms: Any,
    now_us: int,
) -> list[CreditProjectionAction]:
    """Run SA-4 fact derivation and commit all emitted facts/blocks inside ONE ``UnitOfWork``."""
    conn = db.conn
    gate = load_credit_gate(conn, account_id)
    if gate is None or not gate.caps.credit_enabled or not gate.caps.s1_open(now_us):
        return []

    snap_key = gate.snapshot_key or f"t2:{snap.t2_us}"
    unsettled_uids = [
        int(r[0])
        for r in conn.execute(
            "SELECT order_uid FROM orders WHERE account_id = ? AND credit_phase IN ('WAIT','PARTIAL') "
            "ORDER BY order_uid ASC",
            (account_id,),
        ).fetchall()
    ]
    unsettled: list[Order] = []
    for uid in unsettled_uids:
        o = oms.repo.get_order(uid)
        if o is not None:
            unsettled.append(o)

    pending_net_by_uid: dict[int, int] = {}
    for o in unsettled:
        if o.biz is OrderBiz.SELL_TO_REPAY:
            p_row = conn.execute(
                "SELECT COALESCE(net_generated_e4, 0) FROM alloc_order_posted WHERE order_uid = ?",
                (o.order_uid,),
            ).fetchone()
            net_gen = int(p_row[0]) if p_row is not None else 0
            l_row = conn.execute(
                "SELECT COALESCE(SUM(pending_delta_e4), 0) FROM alloc_credit_leg WHERE order_uid = ?",
                (o.order_uid,),
            ).fetchone()
            sum_pend = int(l_row[0]) if l_row is not None else 0
            pending_net_by_uid[o.order_uid] = net_gen + sum_pend

    lk_row = conn.execute(
        "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
        (account_id,),
    ).fetchone()
    if lk_row is not None and str(lk_row[0]) == "ADMIN":
        return []  # Do not contend with an active ADMIN operation
    lock_holder_uid = (
        int(lk_row[1]) if (lk_row is not None and str(lk_row[0]) == "ORDER" and lk_row[1] is not None) else None
    )

    lock_opened_contracts: frozenset[str] = frozenset()
    if lock_holder_uid is not None:
        lock_opened_contracts = frozenset(
            str(r[0])
            for r in conn.execute(
                "SELECT DISTINCT l.contract_key "
                "FROM alloc_credit_leg l "
                "JOIN alloc_credit_fact f ON f.fact_id = l.fact_id "
                "WHERE l.account_id = ? AND l.order_uid = ? AND f.kind = 'OPEN' "
                "AND l.contract_key IS NOT NULL",
                (account_id, lock_holder_uid),
            ).fetchall()
        )

    projected = _load_projected_contracts(conn, account_id)
    actions = derive_credit_facts(
        account_id=account_id,
        today=today,
        snapshot_key=snap_key,
        unsettled_orders=unsettled,
        schedule=schedule,
        pending_net_by_uid=pending_net_by_uid,
        projected_contracts=projected,
        broker_debts=snap.debts,
        lock_holder_uid=lock_holder_uid,
        lock_opened_contracts=lock_opened_contracts,
    )
    if not actions:
        return []

    ledger = CreditLedgerEngine(db)
    touched_uids: set[int] = set()
    with UnitOfWork(db) as uow:
        for act in actions:
            if act.kind == "BLOCK" and act.block is not None:
                b_reason, b_scope, b_sev, b_ops, b_ev = act.block
                record_credit_block_in_uow(
                    uow,
                    account_id=account_id,
                    reason=b_reason,
                    scope_key=b_scope,
                    severity=b_sev,
                    blocked_ops_json=b_ops,
                    evidence_key=b_ev,
                    actor="system:credit_projector",
                    ts_us=now_us,
                )
            else:
                ledger.apply_credit_fact_uow(
                    uow,
                    account_id=account_id,
                    fact_key=act.fact_key,
                    kind=act.kind,
                    source=act.source,
                    legs=act.legs,
                    order_uid=act.order_uid,
                    new_contract=act.new_contract,
                    close_contract_keys=act.close_contract_keys,
                    settle_order=act.settle_order,
                    actor="system:credit_projector",
                    ts_us=now_us,
                )
                if act.order_uid is not None:
                    touched_uids.add(act.order_uid)

        reloaded: list[Order] = []
        for uid in sorted(touched_uids):
            fresh = oms.repo.get_order(uid)
            if fresh is not None:
                reloaded.append(fresh)
        if reloaded:
            def _reindex() -> None:
                for ro in reloaded:
                    oms._index_order(ro)

            uow.after_commit_state(_reindex)

    return actions


__all__ = [
    "CreditProjectionAction",
    "ProjectedContract",
    "derive_credit_facts",
    "project_credit_facts_for_account",
]
