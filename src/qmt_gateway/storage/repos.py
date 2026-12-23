"""SQLite repositories for agents, accounts, orders, trades, cancels, events, risk, recon, audit."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import msgspec

from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import (
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import Order, TradeReport
from qmt_gateway.errors import ConfigError
from qmt_gateway.storage.db import Database, UnitOfWork


@dataclass(slots=True)
class AgentRow:
    agent_id: str
    provider: str
    link_epoch: int
    instance_gen: int
    last_instance_id: str | None
    last_register_us: int | None
    host: str | None
    agent_version: str | None
    py_version: str | None
    dispatch_mode: str | None


@dataclass(slots=True)
class CancelRequestRow:
    cancel_uid: int
    order_uid: int
    strategy_id: str | None
    client_cancel_id: str | None
    source: str
    state: str
    err_code: str | None
    err_msg: str | None
    created_us: int
    updated_us: int


CANCEL_TARGET_PREFIX: str = "cancel_target:"


@dataclass(slots=True)
class RiskSwitchRow:
    scope: str
    scope_id: str
    paused: bool
    reason: str | None
    actor: str | None
    ts_us: int


@dataclass(slots=True)
class StoredEventRow:
    account_id: str
    seq: int
    owner_strategy_id: str | None
    owner_prev_seq: int
    type: str
    order_uid: int | None
    trading_day: str
    ts_us: int
    payload_json: str


@dataclass(slots=True)
class DiscoveredAccountRow:
    discovery_id: int
    agent_id: str
    provider: str
    broker_account_id: str
    reported_types: str
    status: str
    version: int
    first_seen_us: int
    last_reported_us: int
    report_count: int
    last_instance_id: str | None
    decided_us: int | None
    decided_by: str | None
    decision_note: str | None


@dataclass(slots=True)
class AccountMappingRow:
    mapping_id: int
    account_id: str
    agent_id: str
    broker_account_id: str
    account_type: str
    direct_repay_symbol: str
    state: str
    version: int
    discovery_id: int | None
    created_us: int
    created_by: str
    updated_us: int
    updated_by: str


@dataclass(slots=True)
class AccountHistoryRow:
    account_id: str
    provider: str
    agent_id: str
    broker_account_id: str
    account_type: str
    enabled: bool


# ---- Event retention / seq-epoch guard metadata (D13; zero DDL: keys in the existing `meta` table) ----

EV_LOW_PREFIX: str = "ev_low:"
SEQ_HEAD_PREFIX: str = "seq_head:"
SEQ_GUARD_KEY: str = "nb_seq_guard"
SEQ_GUARD_MISMATCH_MSG: str = "event sequence guard mismatch: run tools/rotate_seq_epoch.py"


@dataclass(slots=True)
class EventPruneBatch:
    deleted: int
    ev_low: dict[str, int]  # accounts whose persisted retention lower bound was written in this batch


@dataclass(frozen=True, slots=True)
class SeqGuardViolation:
    account_id: str
    check: str  # "G1" | "G2" | "G3"
    detail: str


def _upsert_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def read_meta_prefixed(conn: sqlite3.Connection, prefix: str) -> dict[str, str]:
    """``{suffix: value}`` for every ``meta`` key starting with ``prefix`` (PK range scan, no LIKE wildcards)."""
    upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
    rows = conn.execute("SELECT key, value FROM meta WHERE key >= ? AND key < ?", (prefix, upper)).fetchall()
    return {str(r[0])[len(prefix) :]: str(r[1]) for r in rows}


def parse_seq_head(value: str) -> tuple[int, int] | None:
    seq_s, sep, ts_s = value.partition(":")
    if not sep:
        return None
    try:
        return int(seq_s), int(ts_s)
    except ValueError:
        return None


def _parse_int(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except ValueError:
        return None


def event_head_rows(conn: sqlite3.Connection) -> dict[str, tuple[int, int, int]]:
    """``{account_id: (head_seq, head_ts_us, min_seq)}`` for every account that has event rows."""
    rows = conn.execute(
        "SELECT h.account_id, h.max_seq, h.min_seq, e.ts_us FROM ("
        "SELECT account_id, MAX(seq) AS max_seq, MIN(seq) AS min_seq FROM account_events GROUP BY account_id"
        ") h JOIN account_events e ON e.account_id = h.account_id AND e.seq = h.max_seq"
    ).fetchall()
    return {str(r[0]): (int(r[1]), int(r[3]), int(r[2])) for r in rows}


def count_events_in(conn: sqlite3.Connection, account_id: str, lo_seq: int, hi_seq: int) -> int:
    if lo_seq > hi_seq:
        return 0
    row = conn.execute(
        "SELECT COUNT(*) FROM account_events WHERE account_id = ? AND seq >= ? AND seq <= ?",
        (account_id, lo_seq, hi_seq),
    ).fetchone()
    return int(row[0]) if row is not None else 0


def check_seq_guard(conn: sqlite3.Connection) -> list[SeqGuardViolation]:
    """Startup/rotation guard (D13) for every account with a ``seq_head``/``ev_low`` key.

    G1: the ``seq_head`` row still exists with the recorded ``ts_us`` and ``head >= seq_g``;
    G2: ``ev_low <= head + 1``; G3: ``[ev_low, head]`` is contiguous (``ev_low`` falls back to ``MIN(seq)``).
    """
    heads = event_head_rows(conn)
    seq_heads = read_meta_prefixed(conn, SEQ_HEAD_PREFIX)
    ev_lows = read_meta_prefixed(conn, EV_LOW_PREFIX)
    out: list[SeqGuardViolation] = []
    for acc in sorted(set(seq_heads) | set(ev_lows)):
        head, _head_ts, min_seq = heads.get(acc, (0, 0, 0))
        raw_guard = seq_heads.get(acc)
        if raw_guard is not None:
            parsed = parse_seq_head(raw_guard)
            if parsed is None:
                out.append(SeqGuardViolation(acc, "G1", f"malformed seq_head {raw_guard!r}"))
            else:
                seq_g, ts_g = parsed
                row = conn.execute(
                    "SELECT ts_us FROM account_events WHERE account_id = ? AND seq = ?", (acc, seq_g)
                ).fetchone()
                if row is None:
                    out.append(SeqGuardViolation(acc, "G1", f"guard row seq={seq_g} is missing"))
                elif int(row[0]) != ts_g:
                    out.append(SeqGuardViolation(acc, "G1", f"guard row seq={seq_g} has a different ts_us"))
                elif head < seq_g:
                    out.append(SeqGuardViolation(acc, "G1", f"head {head} < guard seq {seq_g}"))
        raw_low = ev_lows.get(acc)
        low = _parse_int(raw_low) if raw_low is not None else (min_seq if head > 0 else None)
        if raw_low is not None and (low is None or low < 1):
            out.append(SeqGuardViolation(acc, "G2", f"malformed ev_low {raw_low!r}"))
            continue
        if low is None:
            continue
        if low > head + 1:
            out.append(SeqGuardViolation(acc, "G2", f"ev_low {low} > head + 1 = {head + 1}"))
            continue
        if count_events_in(conn, acc, low, head) != head - low + 1:
            out.append(SeqGuardViolation(acc, "G3", f"seq range [{low}, {head}] is not contiguous"))
    return out


def rewrite_seq_guard(conn: sqlite3.Connection) -> None:
    """Re-point every ``seq_head:<acc>`` at the current head row (deleting keys of accounts without events) and
    mark the database as guarded. The caller owns the surrounding transaction."""
    heads = event_head_rows(conn)
    current = read_meta_prefixed(conn, SEQ_HEAD_PREFIX)
    for acc, (head, head_ts, _min_seq) in heads.items():
        value = f"{head}:{head_ts}"
        if current.get(acc) != value:
            _upsert_meta(conn, SEQ_HEAD_PREFIX + acc, value)
    for acc in current:
        if acc not in heads:
            conn.execute("DELETE FROM meta WHERE key = ?", (SEQ_HEAD_PREFIX + acc,))
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (SEQ_GUARD_KEY,)).fetchone()
    if row is None or str(row[0]) != "1":
        _upsert_meta(conn, SEQ_GUARD_KEY, "1")


def _row_to_order(row: sqlite3.Row) -> Order:
    tags_raw = row["tags_json"]
    tags: dict[str, str] | None = json.loads(tags_raw) if tags_raw else None
    return Order(
        order_uid=int(row["order_uid"]),
        strategy_id=str(row["strategy_id"]),
        client_order_id=str(row["client_order_id"]),
        account_id=str(row["account_id"]),
        account_type=AccountType(row["account_type"]),
        trading_day=str(row["trading_day"]),
        exchange=str(row["exchange"]),
        symbol=str(row["symbol"]),
        biz=OrderBiz(row["biz"]),
        risk_class=RiskClass(row["risk_class"]),
        side=Side(row["side"]),
        price_type=PriceType(row["price_type"]),
        price_e4=int(row["price_e4"]),
        protect_price_e4=int(row["protect_price_e4"]) if row["protect_price_e4"] is not None else None,
        qty=int(row["qty"]),
        amount_e4=int(row["amount_e4"]) if row["amount_e4"] is not None else None,
        op_type=int(row["op_type"]),
        order_type=int(row["order_type"]),
        pr_type=int(row["pr_type"]),
        ref_price_e4=int(row["ref_price_e4"]) if row["ref_price_e4"] is not None else None,
        notional_e4=int(row["notional_e4"]),
        broker_tag=str(row["broker_tag"]),
        broker_order_id=str(row["broker_order_id"]) if row["broker_order_id"] is not None else None,
        state=OrderState(row["state"]),
        state_source=StateSource(row["state_source"]),
        broker_status=int(row["broker_status"]) if row["broker_status"] is not None else None,
        filled_qty=int(row["filled_qty"]),
        filled_amount_e4=int(row["filled_amount_e4"]),
        avg_price_e4=int(row["avg_price_e4"]) if row["avg_price_e4"] is not None else None,
        status_filled_qty=int(row["status_filled_qty"]),
        status_filled_amount_e4=int(row["status_filled_amount_e4"]),
        trade_qty_sum=int(row["trade_qty_sum"]),
        trade_amount_sum_e4=int(row["trade_amount_sum_e4"]),
        cancel_state=CancelState(row["cancel_state"]),
        reject_code=str(row["reject_code"]) if row["reject_code"] is not None else None,
        reject_msg=str(row["reject_msg"]) if row["reject_msg"] is not None else None,
        recon_flag=str(row["recon_flag"]) if row["recon_flag"] is not None else None,
        grace_enter_gen=int(row["grace_enter_gen"]) if row["grace_enter_gen"] is not None else None,
        grace_enter_aseq=int(row["grace_enter_aseq"]) if row["grace_enter_aseq"] is not None else None,
        grace_deadline_us=int(row["grace_deadline_us"]) if row["grace_deadline_us"] is not None else None,
        grace_misses=int(row["grace_misses"]),
        req_fingerprint=str(row["req_fingerprint"]),
        agent_id=str(row["agent_id"]),
        agent_instance_id=str(row["agent_instance_id"]) if row["agent_instance_id"] is not None else None,
        link_epoch=int(row["link_epoch"]) if row["link_epoch"] is not None else None,
        agent_req_id=int(row["agent_req_id"]) if row["agent_req_id"] is not None else None,
        last_obs_gen=int(row["last_obs_gen"]),
        last_obs_aseq=int(row["last_obs_aseq"]),
        last_obs_qseq=int(row["last_obs_qseq"]),
        ack_seq=int(row["ack_seq"]) if row["ack_seq"] is not None else None,
        tags=tags,
        created_us=int(row["created_us"]),
        sent_us=int(row["sent_us"]) if row["sent_us"] is not None else None,
        dispatched_us=int(row["dispatched_us"]) if row["dispatched_us"] is not None else None,
        broker_ack_us=int(row["broker_ack_us"]) if row["broker_ack_us"] is not None else None,
        updated_us=int(row["updated_us"]),
        terminal_us=int(row["terminal_us"]) if row["terminal_us"] is not None else None,
        version=int(row["version"]),
        unpriced_qty=int(row["unpriced_qty"]),
        unproven_qty=int(row["unproven_qty"]),
        unproven_reason=str(row["unproven_reason"]) if row["unproven_reason"] is not None else None,
        manual_qty=int(row["manual_qty"]),
        manual_amount_e4=int(row["manual_amount_e4"]),
        fee_ver=int(row["fee_ver"]) if row["fee_ver"] is not None else None,
        breaker_mark=int(row["breaker_mark"]),
        credit_terms_json=str(row["credit_terms_json"]) if row["credit_terms_json"] is not None else None,
        credit_phase=str(row["credit_phase"]) if row["credit_phase"] is not None else None,
        settle_fact_id=int(row["settle_fact_id"]) if row["settle_fact_id"] is not None else None,
        proved_debit_e4=int(row["proved_debit_e4"]),
        proved_not_exec_e4=int(row["proved_not_exec_e4"]),
        proved_financed_e4=int(row["proved_financed_e4"]),
        proved_financed_qty=int(row["proved_financed_qty"]),
    )


class GatewayRepo:
    """Unified repository for all Gateway SQLite tables."""

    def __init__(self, db: Database) -> None:
        self.db = db

    # ---- Agents & Accounts (§6.3, §7.10) ----

    def sync_agents_and_accounts(
        self,
        agents: Mapping[str, str],  # agent_id -> provider
        accounts: Iterable[AccountRef],
        *,
        now_us: int,
        allow_account_remap: bool = False,
        actor: str = "system:startup",
    ) -> None:
        acct_list = list(accounts)
        with UnitOfWork(self.db) as uow:
            for agent_id, provider in agents.items():
                row = uow.execute(
                    "SELECT provider FROM agents WHERE agent_id = ?",
                    (agent_id,),
                ).fetchone()
                if row is None:
                    uow.execute(
                        "INSERT INTO agents(agent_id, provider) VALUES(?, ?)",
                        (agent_id, provider),
                    )
                elif str(row["provider"]) != provider:
                    if not allow_account_remap:
                        raise ConfigError(
                            f"agent {agent_id} provider changed from {row['provider']} to {provider}; "
                            f"pass --allow-account-remap to permit"
                        )
                    uow.execute(
                        "UPDATE agents SET provider = ? WHERE agent_id = ?",
                        (provider, agent_id),
                    )
                    self.insert_audit(
                        uow,
                        now_us=now_us,
                        actor=actor,
                        action="AGENT_PROVIDER_REMAP",
                        target=agent_id,
                        detail={"old_provider": row["provider"], "new_provider": provider},
                    )

            existing_rows = uow.execute(
                "SELECT account_id, provider, agent_id, broker_account_id, account_type, enabled FROM accounts"
            ).fetchall()
            existing_map = {str(r["account_id"]): r for r in existing_rows}
            configured_ids = {a.account_id for a in acct_list}

            for acct in acct_list:
                prev = existing_map.get(acct.account_id)
                if prev is None:
                    uow.execute(
                        "INSERT INTO accounts(account_id, provider, agent_id, broker_account_id, "
                        "account_type, enabled, created_us, updated_us) VALUES(?, ?, ?, ?, ?, 1, ?, ?)",
                        (
                            acct.account_id,
                            acct.provider,
                            acct.agent_id,
                            acct.broker_account_id,
                            acct.account_type.value,
                            now_us,
                            now_us,
                        ),
                    )
                else:
                    old_tuple = (
                        str(prev["provider"]),
                        str(prev["agent_id"]),
                        str(prev["broker_account_id"]),
                        str(prev["account_type"]),
                    )
                    new_tuple = (
                        acct.provider,
                        acct.agent_id,
                        acct.broker_account_id,
                        acct.account_type.value,
                    )
                    if old_tuple != new_tuple:
                        if not allow_account_remap:
                            raise ConfigError(
                                f"account {acct.account_id} 4-tuple changed {old_tuple} -> {new_tuple}; "
                                f"refusing startup without --allow-account-remap"
                            )
                        uow.execute(
                            "UPDATE accounts SET provider=?, agent_id=?, broker_account_id=?, "
                            "account_type=?, enabled=1, updated_us=? WHERE account_id=?",
                            (
                                acct.provider,
                                acct.agent_id,
                                acct.broker_account_id,
                                acct.account_type.value,
                                now_us,
                                acct.account_id,
                            ),
                        )
                        self.insert_audit(
                            uow,
                            now_us=now_us,
                            actor=actor,
                            action="ACCOUNT_REMAP",
                            target=acct.account_id,
                            detail={"old": list(old_tuple), "new": list(new_tuple)},
                        )
                    elif int(prev["enabled"]) != 1:
                        uow.execute(
                            "UPDATE accounts SET enabled = 1, updated_us = ? WHERE account_id = ?",
                            (now_us, acct.account_id),
                        )

            for old_id, prev in existing_map.items():
                if old_id not in configured_ids and int(prev["enabled"]) != 0:
                    uow.execute(
                        "UPDATE accounts SET enabled = 0, updated_us = ? WHERE account_id = ?",
                        (now_us, old_id),
                    )

    def get_agent(self, agent_id: str) -> AgentRow | None:
        row = self.db.conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,)).fetchone()
        if row is None:
            return None
        return AgentRow(
            agent_id=str(row["agent_id"]),
            provider=str(row["provider"]),
            link_epoch=int(row["link_epoch"]),
            instance_gen=int(row["instance_gen"]),
            last_instance_id=str(row["last_instance_id"]) if row["last_instance_id"] is not None else None,
            last_register_us=int(row["last_register_us"]) if row["last_register_us"] is not None else None,
            host=str(row["host"]) if row["host"] is not None else None,
            agent_version=str(row["agent_version"]) if row["agent_version"] is not None else None,
            py_version=str(row["py_version"]) if row["py_version"] is not None else None,
            dispatch_mode=str(row["dispatch_mode"]) if row["dispatch_mode"] is not None else None,
        )

    def record_agent_register(
        self,
        uow: UnitOfWork,
        *,
        agent_id: str,
        provider: str,
        instance_id: str,
        host: str | None,
        agent_version: str | None,
        py_version: str | None,
        dispatch_mode: str | None,
        now_us: int,
    ) -> tuple[int, int, int]:
        """Persist incremented link_epoch & instance_gen; return (link_epoch, instance_gen, last_aseq)."""
        row = uow.execute(
            "SELECT link_epoch, instance_gen, last_instance_id FROM agents WHERE agent_id = ?",
            (agent_id,),
        ).fetchone()
        if row is None:
            link_epoch = 1
            instance_gen = 1
            uow.execute(
                "INSERT INTO agents(agent_id, provider, link_epoch, instance_gen, last_instance_id, "
                "last_register_us, host, agent_version, py_version, dispatch_mode) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    agent_id,
                    provider,
                    link_epoch,
                    instance_gen,
                    instance_id,
                    now_us,
                    host,
                    agent_version,
                    py_version,
                    dispatch_mode,
                ),
            )
        else:
            link_epoch = int(row["link_epoch"]) + 1
            prev_inst = str(row["last_instance_id"]) if row["last_instance_id"] is not None else None
            # Check if this instance_id has already been seen in agent_ingest
            ing = uow.execute(
                "SELECT instance_gen, last_aseq FROM agent_ingest WHERE agent_id = ? AND instance_id = ?",
                (agent_id, instance_id),
            ).fetchone()
            if ing is not None:
                instance_gen = int(ing["instance_gen"])
            elif prev_inst == instance_id:
                instance_gen = int(row["instance_gen"])
            else:
                instance_gen = int(row["instance_gen"]) + 1
            uow.execute(
                "UPDATE agents SET link_epoch=?, instance_gen=?, last_instance_id=?, last_register_us=?, "
                "host=?, agent_version=?, py_version=?, dispatch_mode=? WHERE agent_id=?",
                (
                    link_epoch,
                    instance_gen,
                    instance_id,
                    now_us,
                    host,
                    agent_version,
                    py_version,
                    dispatch_mode,
                    agent_id,
                ),
            )

        ing_row = uow.execute(
            "SELECT last_aseq FROM agent_ingest WHERE agent_id = ? AND instance_id = ?",
            (agent_id, instance_id),
        ).fetchone()
        if ing_row is None:
            last_aseq = 0
            uow.execute(
                "INSERT INTO agent_ingest(agent_id, instance_id, instance_gen, last_aseq, updated_us) "
                "VALUES(?, ?, ?, 0, ?)",
                (agent_id, instance_id, instance_gen, now_us),
            )
        else:
            last_aseq = int(ing_row["last_aseq"])
        return link_epoch, instance_gen, last_aseq

    def set_ingest_aseq(
        self,
        uow: UnitOfWork,
        agent_id: str,
        instance_id: str,
        instance_gen: int,
        last_aseq: int,
        now_us: int,
    ) -> None:
        uow.execute(
            "INSERT INTO agent_ingest(agent_id, instance_id, instance_gen, last_aseq, updated_us) "
            "VALUES(?, ?, ?, ?, ?) "
            "ON CONFLICT(agent_id, instance_id) DO UPDATE SET "
            "last_aseq=excluded.last_aseq, updated_us=excluded.updated_us",
            (agent_id, instance_id, instance_gen, last_aseq, now_us),
        )

    # ---- Tag Allocator (§6.6) ----

    def allocate_tag_counter(self, uow: UnitOfWork, node_id: str, trading_day: str) -> int:
        row = uow.execute(
            "SELECT next_counter FROM tag_alloc WHERE node_id = ? AND trading_day = ?",
            (node_id, trading_day),
        ).fetchone()
        if row is None:
            counter = 1
            uow.execute(
                "INSERT INTO tag_alloc(node_id, trading_day, next_counter) VALUES(?, ?, 2)",
                (node_id, trading_day),
            )
        else:
            counter = int(row["next_counter"])
            uow.execute(
                "UPDATE tag_alloc SET next_counter = ? WHERE node_id = ? AND trading_day = ?",
                (counter + 1, node_id, trading_day),
            )
        return counter

    def raise_tag_floor(self, uow: UnitOfWork, node_id: str, trading_day: str, min_next: int) -> None:
        row = uow.execute(
            "SELECT next_counter FROM tag_alloc WHERE node_id = ? AND trading_day = ?",
            (node_id, trading_day),
        ).fetchone()
        if row is None:
            uow.execute(
                "INSERT INTO tag_alloc(node_id, trading_day, next_counter) VALUES(?, ?, ?)",
                (node_id, trading_day, max(1, min_next)),
            )
        elif int(row["next_counter"]) < min_next:
            uow.execute(
                "UPDATE tag_alloc SET next_counter = ? WHERE node_id = ? AND trading_day = ?",
                (min_next, node_id, trading_day),
            )

    # ---- Orders ----

    def insert_order(self, uow: UnitOfWork, order: Order) -> int:
        tags_json = msgspec.json.encode(order.tags).decode("utf-8") if order.tags is not None else None
        cur = uow.execute(
            """
            INSERT INTO orders(
                strategy_id, client_order_id, account_id, account_type, trading_day,
                exchange, symbol, biz, risk_class, side, price_type,
                price_e4, protect_price_e4, qty, amount_e4,
                op_type, order_type, pr_type, ref_price_e4, notional_e4,
                broker_tag, broker_order_id, state, state_source, broker_status,
                filled_qty, filled_amount_e4, avg_price_e4,
                status_filled_qty, status_filled_amount_e4,
                trade_qty_sum, trade_amount_sum_e4,
                cancel_state, reject_code, reject_msg, recon_flag,
                grace_enter_gen, grace_enter_aseq, grace_deadline_us, grace_misses,
                req_fingerprint, agent_id, agent_instance_id, link_epoch, agent_req_id,
                last_obs_gen, last_obs_aseq, last_obs_qseq,
                ack_seq, tags_json, created_us, sent_us, dispatched_us,
                broker_ack_us, updated_us, terminal_us, version,
                unpriced_qty, unproven_qty, unproven_reason,
                manual_qty, manual_amount_e4, fee_ver, breaker_mark,
                credit_terms_json, credit_phase, settle_fact_id,
                proved_debit_e4, proved_not_exec_e4, proved_financed_e4, proved_financed_qty
            ) VALUES (
                ?,?,?,?,?,
                ?,?,?,?,?,?,
                ?,?,?,?,
                ?,?,?,?,?,
                ?,?,?,?,?,
                ?,?,?,
                ?,?,
                ?,?,
                ?,?,?,?,
                ?,?,?,?,
                ?,?,?,?,?,
                ?,?,?,
                ?,?,?,?,?,
                ?,?,?,?,
                ?,?,?,
                ?,?,?,?,
                ?,?,?,
                ?,?,?,?
            )
            """,
            (
                order.strategy_id,
                order.client_order_id,
                order.account_id,
                order.account_type.value,
                order.trading_day,
                order.exchange,
                order.symbol,
                order.biz.value,
                order.risk_class.value,
                order.side.value,
                order.price_type.value,
                order.price_e4,
                order.protect_price_e4,
                order.qty,
                order.amount_e4,
                order.op_type,
                order.order_type,
                order.pr_type,
                order.ref_price_e4,
                order.notional_e4,
                order.broker_tag,
                order.broker_order_id,
                order.state.value,
                order.state_source.value,
                order.broker_status,
                order.filled_qty,
                order.filled_amount_e4,
                order.avg_price_e4,
                order.status_filled_qty,
                order.status_filled_amount_e4,
                order.trade_qty_sum,
                order.trade_amount_sum_e4,
                order.cancel_state.value,
                order.reject_code,
                order.reject_msg,
                order.recon_flag,
                order.grace_enter_gen,
                order.grace_enter_aseq,
                order.grace_deadline_us,
                order.grace_misses,
                order.req_fingerprint,
                order.agent_id,
                order.agent_instance_id,
                order.link_epoch,
                order.agent_req_id,
                order.last_obs_gen,
                order.last_obs_aseq,
                order.last_obs_qseq,
                order.ack_seq,
                tags_json,
                order.created_us,
                order.sent_us,
                order.dispatched_us,
                order.broker_ack_us,
                order.updated_us,
                order.terminal_us,
                order.version,
                order.unpriced_qty,
                order.unproven_qty,
                order.unproven_reason,
                order.manual_qty,
                order.manual_amount_e4,
                order.fee_ver,
                order.breaker_mark,
                order.credit_terms_json,
                order.credit_phase,
                order.settle_fact_id,
                order.proved_debit_e4,
                order.proved_not_exec_e4,
                order.proved_financed_e4,
                order.proved_financed_qty,
            ),
        )
        uid = int(cur.lastrowid or 0)
        order.order_uid = uid
        return uid

    def update_order(self, uow: UnitOfWork, order: Order, *, expected_version: int | None = None) -> None:
        exp_v = order.version if expected_version is None else expected_version
        cur = uow.execute(
            """
            UPDATE orders SET
                broker_order_id=?, state=?, state_source=?, broker_status=?,
                filled_qty=?, filled_amount_e4=?, avg_price_e4=?,
                status_filled_qty=?, status_filled_amount_e4=?,
                trade_qty_sum=?, trade_amount_sum_e4=?,
                cancel_state=?, reject_code=?, reject_msg=?, recon_flag=?,
                grace_enter_gen=?, grace_enter_aseq=?, grace_deadline_us=?, grace_misses=?,
                last_obs_gen=?, last_obs_aseq=?, last_obs_qseq=?,
                ack_seq=?, sent_us=?, dispatched_us=?, broker_ack_us=?,
                updated_us=?, terminal_us=?, version=?,
                unpriced_qty=?, unproven_qty=?, unproven_reason=?,
                manual_qty=?, manual_amount_e4=?, breaker_mark=?
            WHERE order_uid=? AND version=?
            """,
            (
                order.broker_order_id,
                order.state.value,
                order.state_source.value,
                order.broker_status,
                order.filled_qty,
                order.filled_amount_e4,
                order.avg_price_e4,
                order.status_filled_qty,
                order.status_filled_amount_e4,
                order.trade_qty_sum,
                order.trade_amount_sum_e4,
                order.cancel_state.value,
                order.reject_code,
                order.reject_msg,
                order.recon_flag,
                order.grace_enter_gen,
                order.grace_enter_aseq,
                order.grace_deadline_us,
                order.grace_misses,
                order.last_obs_gen,
                order.last_obs_aseq,
                order.last_obs_qseq,
                order.ack_seq,
                order.sent_us,
                order.dispatched_us,
                order.broker_ack_us,
                order.updated_us,
                order.terminal_us,
                order.version,
                order.unpriced_qty,
                order.unproven_qty,
                order.unproven_reason,
                order.manual_qty,
                order.manual_amount_e4,
                order.breaker_mark,
                order.order_uid,
                exp_v,
            ),
        )
        if cur.rowcount != 1:
            raise RuntimeError(
                f"optimistic concurrency conflict on order_uid={order.order_uid}: "
                f"expected version={exp_v}, target version={order.version}, rowcount={cur.rowcount}"
            )

    def set_ack_seq(self, uow: UnitOfWork, order_uid: int, ack_seq: int) -> None:
        uow.execute("UPDATE orders SET ack_seq = ? WHERE order_uid = ?", (ack_seq, order_uid))

    def get_order(self, order_uid: int) -> Order | None:
        row = self.db.conn.execute("SELECT * FROM orders WHERE order_uid = ?", (order_uid,)).fetchone()
        return _row_to_order(row) if row is not None else None

    def find_uid_by_cid(self, strategy_id: str, client_order_id: str) -> int | None:
        row = self.db.conn.execute(
            "SELECT order_uid FROM orders WHERE strategy_id = ? AND client_order_id = ?",
            (strategy_id, client_order_id),
        ).fetchone()
        return int(row["order_uid"]) if row is not None else None

    def find_uid_by_broker(
        self,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_order_id: str,
    ) -> int | None:
        row = self.db.conn.execute(
            "SELECT order_uid FROM orders "
            "WHERE account_id = ? AND trading_day = ? AND exchange = ? AND broker_order_id = ?",
            (account_id, trading_day, exchange, broker_order_id),
        ).fetchone()
        return int(row["order_uid"]) if row is not None else None

    def find_uid_by_tag(self, broker_tag: str) -> int | None:
        row = self.db.conn.execute(
            "SELECT order_uid FROM orders WHERE broker_tag = ?",
            (broker_tag,),
        ).fetchone()
        return int(row["order_uid"]) if row is not None else None

    def load_active_and_day_orders(self, trading_day: str) -> list[Order]:
        rows = self.db.conn.execute(
            "SELECT * FROM orders "
            "WHERE trading_day = ? "
            "   OR state NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED') "
            "   OR (unproven_qty > 0 AND fee_ver IS NOT NULL) "
            "   OR credit_phase IN ('WAIT','PARTIAL') "
            "ORDER BY order_uid ASC",
            (trading_day,),
        ).fetchall()
        return [_row_to_order(r) for r in rows]

    def max_obs_qseq(self) -> int:
        row = self.db.conn.execute("SELECT COALESCE(MAX(last_obs_qseq), 0) FROM orders").fetchone()
        return int(row[0]) if row is not None else 0

    def query_orders(
        self,
        *,
        account_id: str | None = None,
        strategy_id: str | None = None,
        symbol: str | None = None,
        trading_day: str | None = None,
        states: Iterable[str] | None = None,
        limit: int = 500,
        offset: int = 0,
        account_ids: Iterable[str] | None = None,
        strategy_ids: Iterable[str] | None = None,
        after_uid: int | None = None,
        client_order_ids: Iterable[str] | None = None,
        include_unproven: bool = False,
    ) -> list[Order]:
        """``account_ids``/``strategy_ids`` push caller scope into SQL (``IN``) so it applies before LIMIT/OFFSET;
        an empty collection matches nothing. When ``after_uid`` or ``client_order_ids`` is provided, orders are
        returned in ascending ``order_uid`` order; otherwise legacy descending order is preserved."""
        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("account_id = ?")
            params.append(account_id)
        if strategy_id is not None:
            clauses.append("strategy_id = ?")
            params.append(strategy_id)
        for column, values in (("account_id", account_ids), ("strategy_id", strategy_ids)):
            if values is None:
                continue
            vals = sorted(set(values))
            if not vals:
                return []
            clauses.append(f"{column} IN ({','.join('?' for _ in vals)})")
            params.extend(vals)
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol)
        if trading_day is not None:
            clauses.append("trading_day = ?")
            params.append(trading_day)
        if states is not None:
            st_list = list(states)
            if st_list:
                placeholders = ",".join("?" for _ in st_list)
                if include_unproven:
                    clauses.append(f"(state IN ({placeholders}) OR unproven_qty > 0)")
                else:
                    clauses.append(f"state IN ({placeholders})")
                params.extend(st_list)
        if after_uid is not None:
            clauses.append("order_uid > ?")
            params.append(after_uid)
        if client_order_ids is not None:
            cids = list(dict.fromkeys(client_order_ids))
            if not cids:
                return []
            clauses.append(f"client_order_id IN ({','.join('?' for _ in cids)})")
            params.extend(cids)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if after_uid is not None or client_order_ids is not None:
            sql = f"SELECT * FROM orders {where} ORDER BY order_uid ASC LIMIT ?"
            params.append(limit)
        else:
            sql = f"SELECT * FROM orders {where} ORDER BY order_uid DESC LIMIT ? OFFSET ?"
            params.extend([limit, offset])
        rows = self.db.conn.execute(sql, params).fetchall()
        return [_row_to_order(r) for r in rows]

    # ---- Trades ----

    def insert_trade_or_ignore(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_trade_id: str,
        broker_order_id: str,
        order_uid: int | None,
        link_state: str,
        symbol: str,
        side: Side | None,
        biz: OrderBiz | None,
        price_e4: int,
        qty: int,
        amount_e4: int,
        commission_e4: int | None,
        remark: str | None,
        trade_time: str | None,
        source: str,
        recv_us: int,
    ) -> int | None:
        cur = uow.execute(
            """
            INSERT OR IGNORE INTO trades(
                account_id, trading_day, exchange, broker_trade_id, broker_order_id,
                order_uid, link_state, symbol, side, biz,
                price_e4, qty, amount_e4, commission_e4, remark, trade_time, source, recv_us
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                account_id,
                trading_day,
                exchange,
                broker_trade_id,
                broker_order_id,
                order_uid,
                link_state,
                symbol,
                side.value if side is not None else None,
                biz.value if biz is not None else None,
                price_e4,
                qty,
                amount_e4,
                commission_e4,
                remark,
                trade_time,
                source,
                recv_us,
            ),
        )
        if cur.rowcount == 0:
            return None
        return int(cur.lastrowid or 0)

    def reprice_trade_if_unpriced(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_trade_id: str,
        broker_order_id: str,
        price_e4: int,
        amount_e4: int,
    ) -> sqlite3.Row | None:
        """Conditional ``unpriced -> priced`` update (at most once per trade key, §4.2).

        Returns the updated trade row ONLY when ``rowcount == 1`` (prevents double-crediting across restarts).
        """
        if price_e4 <= 0 and amount_e4 <= 0:
            return None
        cur = uow.execute(
            "UPDATE trades SET price_e4 = ?, amount_e4 = ? "
            "WHERE account_id = ? AND trading_day = ? AND exchange = ? "
            "  AND broker_trade_id = ? AND broker_order_id = ? "
            "  AND price_e4 = 0 AND amount_e4 = 0",
            (price_e4, amount_e4, account_id, trading_day, exchange, broker_trade_id, broker_order_id),
        )
        if cur.rowcount != 1:
            return None
        row: sqlite3.Row | None = uow.execute(
            "SELECT * FROM trades WHERE account_id = ? AND trading_day = ? AND exchange = ? "
            "AND broker_trade_id = ? AND broker_order_id = ?",
            (account_id, trading_day, exchange, broker_trade_id, broker_order_id),
        ).fetchone()
        return row

    def find_orphan_trades(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_order_id: str,
    ) -> list[sqlite3.Row]:
        return list(
            uow.execute(
                "SELECT * FROM trades WHERE account_id=? AND trading_day=? AND exchange=? "
                "AND broker_order_id=? AND link_state='ORPHAN' ORDER BY trade_uid ASC",
                (account_id, trading_day, exchange, broker_order_id),
            ).fetchall()
        )

    def link_orphan_trade(
        self,
        uow: UnitOfWork,
        trade_uid: int,
        order_uid: int,
        side: Side,
        biz: OrderBiz,
    ) -> None:
        uow.execute(
            "UPDATE trades SET order_uid=?, link_state='LINKED', side=?, biz=? WHERE trade_uid=?",
            (order_uid, side.value, biz.value, trade_uid),
        )

    def mark_orphan_trades_external(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_order_id: str,
    ) -> int:
        cur = uow.execute(
            "UPDATE trades SET link_state='EXTERNAL' "
            "WHERE account_id=? AND trading_day=? AND exchange=? AND broker_order_id=? AND link_state='ORPHAN'",
            (account_id, trading_day, exchange, broker_order_id),
        )
        return int(cur.rowcount or 0)

    def has_external_order(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_order_id: str,
    ) -> bool:
        row = uow.execute(
            "SELECT 1 FROM broker_orders_external "
            "WHERE account_id=? AND trading_day=? AND exchange=? AND broker_order_id=? LIMIT 1",
            (account_id, trading_day, exchange, broker_order_id),
        ).fetchone()
        return row is not None

    def count_orphan_trades(self, account_id: str, trading_day: str) -> int:
        row = self.db.conn.execute(
            "SELECT COUNT(*) FROM trades WHERE account_id=? AND trading_day=? AND link_state='ORPHAN'",
            (account_id, trading_day),
        ).fetchone()
        return int(row[0]) if row is not None else 0

    def query_trades(
        self,
        *,
        account_id: str | None = None,
        order_uid: int | None = None,
        strategy_id: str | None = None,
        symbol: str | None = None,
        trading_day: str | None = None,
        limit: int = 500,
        offset: int = 0,
        account_ids: Iterable[str] | None = None,
        strategy_ids: Iterable[str] | None = None,
        linked_only: bool = False,
    ) -> list[TradeReport]:
        """``account_ids``/``strategy_ids`` (owner of the linked order) are pushed into SQL before LIMIT/OFFSET (an
        empty collection matches nothing); ``linked_only`` drops trades not linked to a Gateway order."""
        clauses: list[str] = []
        params: list[Any] = []
        if account_id is not None:
            clauses.append("t.account_id = ?")
            params.append(account_id)
        if order_uid is not None:
            clauses.append("t.order_uid = ?")
            params.append(order_uid)
        if strategy_id is not None:
            clauses.append("o.strategy_id = ?")
            params.append(strategy_id)
        for column, values in (("t.account_id", account_ids), ("o.strategy_id", strategy_ids)):
            if values is None:
                continue
            vals = sorted(set(values))
            if not vals:
                return []
            clauses.append(f"{column} IN ({','.join('?' for _ in vals)})")
            params.extend(vals)
        if linked_only:
            clauses.append("t.order_uid IS NOT NULL")
        if symbol is not None:
            clauses.append("t.symbol = ?")
            params.append(symbol)
        if trading_day is not None:
            clauses.append("t.trading_day = ?")
            params.append(trading_day)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            "SELECT t.*, o.strategy_id AS ord_strategy_id, o.client_order_id AS ord_cid "
            f"FROM trades t LEFT JOIN orders o ON t.order_uid = o.order_uid {where} "
            "ORDER BY t.trade_uid DESC LIMIT ? OFFSET ?"
        )
        params.extend([limit, offset])
        rows = self.db.conn.execute(sql, params).fetchall()
        out: list[TradeReport] = []
        for r in rows:
            out.append(
                TradeReport(
                    trade_uid=int(r["trade_uid"]),
                    order_uid=int(r["order_uid"]) if r["order_uid"] is not None else None,
                    strategy_id=str(r["ord_strategy_id"]) if r["ord_strategy_id"] is not None else None,
                    client_order_id=str(r["ord_cid"]) if r["ord_cid"] is not None else None,
                    account_id=str(r["account_id"]),
                    symbol=str(r["symbol"]),
                    exchange=str(r["exchange"]),
                    trading_day=str(r["trading_day"]),
                    side=Side(r["side"]) if r["side"] is not None else None,
                    biz=OrderBiz(r["biz"]) if r["biz"] is not None else None,
                    price_e4=int(r["price_e4"]),
                    qty=int(r["qty"]),
                    amount_e4=int(r["amount_e4"]),
                    commission_e4=int(r["commission_e4"]) if r["commission_e4"] is not None else None,
                    broker_trade_id=str(r["broker_trade_id"]),
                    broker_order_id=str(r["broker_order_id"]),
                    trade_time=str(r["trade_time"]) if r["trade_time"] is not None else None,
                    source=str(r["source"]),
                    recv_us=int(r["recv_us"]),
                )
            )
        return out

    # ---- Cancel Requests ----

    def find_cancel_by_idem(self, strategy_id: str, client_cancel_id: str) -> CancelRequestRow | None:
        row = self.db.conn.execute(
            "SELECT * FROM cancel_requests WHERE strategy_id=? AND client_cancel_id=?",
            (strategy_id, client_cancel_id),
        ).fetchone()
        return self._row_to_cancel(row) if row is not None else None

    def insert_cancel_request(
        self,
        uow: UnitOfWork,
        *,
        order_uid: int,
        strategy_id: str | None,
        client_cancel_id: str | None,
        source: str,
        state: str,
        now_us: int,
    ) -> int:
        cur = uow.execute(
            "INSERT INTO cancel_requests("
            "order_uid, strategy_id, client_cancel_id, source, state, created_us, updated_us"
            ") VALUES(?, ?, ?, ?, ?, ?, ?)",
            (order_uid, strategy_id, client_cancel_id, source, state, now_us, now_us),
        )
        return int(cur.lastrowid or 0)

    def update_cancel_request(
        self,
        uow: UnitOfWork,
        cancel_uid: int,
        *,
        state: str,
        err_code: str | None = None,
        err_msg: str | None = None,
        now_us: int,
    ) -> None:
        uow.execute(
            "UPDATE cancel_requests SET state=?, err_code=?, err_msg=?, updated_us=? WHERE cancel_uid=?",
            (state, err_code, err_msg, now_us, cancel_uid),
        )

    def list_deferred_cancels(self, order_uid: int) -> list[CancelRequestRow]:
        rows = self.db.conn.execute(
            "SELECT * FROM cancel_requests WHERE order_uid=? AND state='DEFERRED' ORDER BY cancel_uid ASC",
            (order_uid,),
        ).fetchall()
        return [self._row_to_cancel(r) for r in rows]

    def get_cancel_request(self, cancel_uid: int) -> CancelRequestRow | None:
        row = self.db.conn.execute("SELECT * FROM cancel_requests WHERE cancel_uid=?", (cancel_uid,)).fetchone()
        return self._row_to_cancel(row) if row is not None else None

    def list_cancels_in_state(self, state: str) -> list[CancelRequestRow]:
        rows = self.db.conn.execute(
            "SELECT * FROM cancel_requests WHERE state=? ORDER BY cancel_uid ASC",
            (state,),
        ).fetchall()
        return [self._row_to_cancel(r) for r in rows]

    def has_newer_cancel_request(self, order_uid: int, cancel_uid: int) -> bool:
        row = self.db.conn.execute(
            "SELECT 1 FROM cancel_requests WHERE order_uid=? AND cancel_uid>? LIMIT 1",
            (order_uid, cancel_uid),
        ).fetchone()
        return row is not None

    # Delivery-target anchor of a SENT cancel (D15; zero DDL): meta('cancel_target:<cancel_uid>') =
    # "<instance_id>:<instance_gen>", written in the UoW that sets SENT and deleted in the UoW that leaves SENT.

    def set_cancel_target(self, uow: UnitOfWork, cancel_uid: int, target: str) -> None:
        uow.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (f"{CANCEL_TARGET_PREFIX}{cancel_uid}", target),
        )

    def delete_cancel_target(self, uow: UnitOfWork, cancel_uid: int) -> None:
        uow.execute("DELETE FROM meta WHERE key = ?", (f"{CANCEL_TARGET_PREFIX}{cancel_uid}",))

    def get_cancel_target(self, cancel_uid: int) -> str | None:
        row = self.db.conn.execute(
            "SELECT value FROM meta WHERE key = ?", (f"{CANCEL_TARGET_PREFIX}{cancel_uid}",)
        ).fetchone()
        return str(row[0]) if row is not None else None

    @staticmethod
    def _row_to_cancel(row: sqlite3.Row) -> CancelRequestRow:
        return CancelRequestRow(
            cancel_uid=int(row["cancel_uid"]),
            order_uid=int(row["order_uid"]),
            strategy_id=str(row["strategy_id"]) if row["strategy_id"] is not None else None,
            client_cancel_id=str(row["client_cancel_id"]) if row["client_cancel_id"] is not None else None,
            source=str(row["source"]),
            state=str(row["state"]),
            err_code=str(row["err_code"]) if row["err_code"] is not None else None,
            err_msg=str(row["err_msg"]) if row["err_msg"] is not None else None,
            created_us=int(row["created_us"]),
            updated_us=int(row["updated_us"]),
        )

    # ---- External Broker Orders ----

    def upsert_external_order(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trading_day: str,
        exchange: str,
        broker_order_id: str,
        symbol: str | None,
        remark: str | None,
        status: int | None,
        volume: int | None,
        traded_volume: int | None,
        price_e4: int | None,
        op_name: str | None,
        conflict: bool,
        last_obs_json: str,
        now_us: int,
    ) -> None:
        uow.execute(
            """
            INSERT INTO broker_orders_external(
                account_id, trading_day, exchange, broker_order_id,
                symbol, remark, status, volume, traded_volume, price_e4,
                op_name, conflict, last_obs_json, updated_us
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(account_id, trading_day, exchange, broker_order_id) DO UPDATE SET
                symbol=excluded.symbol,
                remark=excluded.remark,
                status=excluded.status,
                volume=excluded.volume,
                traded_volume=excluded.traded_volume,
                price_e4=excluded.price_e4,
                op_name=excluded.op_name,
                conflict=MAX(broker_orders_external.conflict, excluded.conflict),
                last_obs_json=excluded.last_obs_json,
                updated_us=excluded.updated_us
            """,
            (
                account_id,
                trading_day,
                exchange,
                broker_order_id,
                symbol,
                remark,
                status,
                volume,
                traded_volume,
                price_e4,
                op_name,
                1 if conflict else 0,
                last_obs_json,
                now_us,
            ),
        )

    def list_external_orders(self, account_id: str, trading_day: str | None = None) -> list[dict[str, Any]]:
        if trading_day is not None:
            rows = self.db.conn.execute(
                "SELECT * FROM broker_orders_external WHERE account_id=? AND trading_day=?",
                (account_id, trading_day),
            ).fetchall()
        else:
            rows = self.db.conn.execute(
                "SELECT * FROM broker_orders_external WHERE account_id=?",
                (account_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    # ---- Account Events ----

    def load_event_heads(self) -> tuple[dict[str, int], dict[tuple[str, str | None], int], dict[str, int]]:
        """Heads and owner watermarks from the (never pruned) watermark rows; ``retention_low`` prefers the
        persisted ``meta('ev_low:<acc>')`` and falls back to ``MIN(seq)``."""
        head: dict[str, int] = {}
        retention_low: dict[str, int] = {}
        for r in self.db.conn.execute(
            "SELECT account_id, MAX(seq) AS max_seq, MIN(seq) AS min_seq FROM account_events GROUP BY account_id"
        ).fetchall():
            acc = str(r["account_id"])
            head[acc] = int(r["max_seq"])
            retention_low[acc] = int(r["min_seq"])
        for acc, raw in read_meta_prefixed(self.db.conn, EV_LOW_PREFIX).items():
            low = _parse_int(raw)
            if low is not None and low >= 1:
                retention_low[acc] = low

        owner_last: dict[tuple[str, str | None], int] = {}
        for r in self.db.conn.execute(
            "SELECT account_id, owner_strategy_id, MAX(seq) AS max_seq "
            "FROM account_events GROUP BY account_id, owner_strategy_id"
        ).fetchall():
            owner = str(r["owner_strategy_id"]) if r["owner_strategy_id"] is not None else None
            owner_last[(str(r["account_id"]), owner)] = int(r["max_seq"])
        return head, owner_last, retention_low

    def verify_and_refresh_seq_guard(self) -> list[SeqGuardViolation]:
        """Startup epoch guard (D13): first open initialises the guard; later opens verify G1–G3 and, only when
        all pass, re-point ``seq_head:*`` at the current heads. Returns the violations (nothing written then)."""
        conn = self.db.conn
        if conn.execute("SELECT 1 FROM meta WHERE key = ?", (SEQ_GUARD_KEY,)).fetchone() is not None:
            violations = check_seq_guard(conn)
            if violations:
                return violations
        with UnitOfWork(self.db):
            rewrite_seq_guard(conn)
        return []

    def upsert_seq_head(self, uow: UnitOfWork, account_id: str, seq: int, ts_us: int) -> None:
        _upsert_meta(uow.db.conn, SEQ_HEAD_PREFIX + account_id, f"{seq}:{ts_us}")

    def read_events_range(
        self,
        account_id: str,
        lo_seq: int,
        hi_seq: int,
        *,
        owner: str | None = None,
        owners: frozenset[str] | None = None,
        exclude_null_owner: bool = False,
        limit: int | None = None,
    ) -> list[StoredEventRow]:
        """Rows in ``[lo_seq, hi_seq]`` ascending; ``owners``/``exclude_null_owner`` push visibility into SQL so
        ``limit`` bounds the rows materialised."""
        params: list[Any] = [account_id, lo_seq, hi_seq]
        owner_clause = ""
        if owner is not None:
            owner_clause = " AND owner_strategy_id = ?"
            params.append(owner)
        if owners is not None:
            if not owners:
                return []
            owner_clause += f" AND owner_strategy_id IN ({','.join('?' * len(owners))})"
            params.extend(sorted(owners))
        if exclude_null_owner:
            owner_clause += " AND owner_strategy_id IS NOT NULL"
        limit_clause = ""
        if limit is not None:
            limit_clause = " LIMIT ?"
            params.append(limit)
        rows = self.db.conn.execute(
            f"SELECT account_id, seq, owner_strategy_id, owner_prev_seq, type, order_uid, "
            f"trading_day, ts_us, payload_json FROM account_events "
            f"WHERE account_id = ? AND seq >= ? AND seq <= ?{owner_clause} ORDER BY seq ASC{limit_clause}",
            params,
        ).fetchall()
        return [
            StoredEventRow(
                account_id=str(r["account_id"]),
                seq=int(r["seq"]),
                owner_strategy_id=str(r["owner_strategy_id"]) if r["owner_strategy_id"] is not None else None,
                owner_prev_seq=int(r["owner_prev_seq"]),
                type=str(r["type"]),
                order_uid=int(r["order_uid"]) if r["order_uid"] is not None else None,
                trading_day=str(r["trading_day"]),
                ts_us=int(r["ts_us"]),
                payload_json=str(r["payload_json"]),
            )
            for r in rows
        ]

    def prune_old_events_batch(
        self, uow: UnitOfWork, cutoff_trading_day: str, batch_size: int = 5000
    ) -> EventPruneBatch:
        """Delete up to ``batch_size`` events older than the cutoff, never a watermark row (the max-``seq`` row of
        each ``(account_id, owner_strategy_id)``), and persist ``ev_low:<acc> = max(old, maxdel + 1)`` in the
        same transaction (D13)."""
        rows = uow.execute(
            """
            SELECT e.account_id, e.seq FROM account_events e
            WHERE e.trading_day < ?
              AND e.seq < (
                SELECT MAX(w.seq) FROM account_events w
                WHERE w.account_id = e.account_id AND w.owner_strategy_id IS e.owner_strategy_id
              )
            ORDER BY e.trading_day ASC, e.account_id ASC, e.seq ASC
            LIMIT ?
            """,
            (cutoff_trading_day, batch_size),
        ).fetchall()
        if not rows:
            return EventPruneBatch(deleted=0, ev_low={})
        keys = [(str(r[0]), int(r[1])) for r in rows]
        max_deleted: dict[str, int] = {}
        for acc, seq in keys:
            if seq > max_deleted.get(acc, 0):
                max_deleted[acc] = seq
        uow.db.conn.executemany("DELETE FROM account_events WHERE account_id = ? AND seq = ?", keys)
        new_lows: dict[str, int] = {}
        for acc, maxdel in max_deleted.items():
            row = uow.execute("SELECT value FROM meta WHERE key = ?", (EV_LOW_PREFIX + acc,)).fetchone()
            old = _parse_int(str(row[0])) if row is not None else None
            low = max(old or 0, maxdel + 1)
            if old != low:
                _upsert_meta(uow.db.conn, EV_LOW_PREFIX + acc, str(low))
            new_lows[acc] = low
        return EventPruneBatch(deleted=len(keys), ev_low=new_lows)

    # ---- Risk Switches ----

    def load_risk_switches(self) -> list[RiskSwitchRow]:
        rows = self.db.conn.execute("SELECT * FROM risk_switches").fetchall()
        return [
            RiskSwitchRow(
                scope=str(r["scope"]),
                scope_id=str(r["scope_id"]),
                paused=bool(int(r["paused"])),
                reason=str(r["reason"]) if r["reason"] is not None else None,
                actor=str(r["actor"]) if r["actor"] is not None else None,
                ts_us=int(r["ts_us"]),
            )
            for r in rows
        ]

    def upsert_risk_switch(
        self,
        uow: UnitOfWork,
        *,
        scope: str,
        scope_id: str,
        paused: bool,
        reason: str | None,
        actor: str,
        now_us: int,
    ) -> None:
        uow.execute(
            """
            INSERT INTO risk_switches(scope, scope_id, paused, reason, actor, ts_us)
            VALUES(?, ?, ?, ?, ?, ?)
            ON CONFLICT(scope, scope_id) DO UPDATE SET
                paused=excluded.paused,
                reason=excluded.reason,
                actor=excluded.actor,
                ts_us=excluded.ts_us
            """,
            (scope, scope_id, 1 if paused else 0, reason, actor, now_us),
        )

    # ---- Daily Actions & Strategy Reject Breaker (§6.3, B2) ----

    def increment_daily_action(
        self,
        uow: UnitOfWork,
        account_id: str,
        trading_day: str,
        kind: str,
    ) -> int:
        uow.execute(
            "INSERT INTO account_daily_actions(account_id, trading_day, kind, n) VALUES(?, ?, ?, 1) "
            "ON CONFLICT(account_id, trading_day, kind) DO UPDATE SET n = n + 1",
            (account_id, trading_day, kind),
        )
        row = uow.execute(
            "SELECT n FROM account_daily_actions WHERE account_id = ? AND trading_day = ? AND kind = ?",
            (account_id, trading_day, kind),
        ).fetchone()
        return int(row[0]) if row is not None else 1

    def load_daily_actions(self, trading_day: str) -> dict[tuple[str, str], int]:
        if (
            self.db.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_daily_actions'"
            ).fetchone()
            is None
        ):
            return {}
        rows = self.db.conn.execute(
            "SELECT account_id, kind, n FROM account_daily_actions WHERE trading_day = ?",
            (trading_day,),
        ).fetchall()
        return {(str(r["account_id"]), str(r["kind"])): int(r["n"]) for r in rows}

    def load_strategy_breakers(self, trading_day: str) -> dict[str, int]:
        if (
            self.db.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='strategy_breaker'"
            ).fetchone()
            is None
        ):
            return {}
        rows = self.db.conn.execute(
            "SELECT strategy_id, consecutive FROM strategy_breaker WHERE trading_day = ?",
            (trading_day,),
        ).fetchall()
        return {str(r["strategy_id"]): int(r["consecutive"]) for r in rows}

    def read_strategy_breaker_in_uow(self, uow: UnitOfWork, strategy_id: str, trading_day: str) -> int:
        row = uow.execute(
            "SELECT trading_day, consecutive FROM strategy_breaker WHERE strategy_id = ?",
            (strategy_id,),
        ).fetchone()
        if row is None or str(row["trading_day"]) != trading_day:
            return 0
        return int(row["consecutive"])

    def upsert_strategy_breaker(
        self,
        uow: UnitOfWork,
        strategy_id: str,
        trading_day: str,
        consecutive: int,
        now_us: int,
    ) -> None:
        uow.execute(
            "INSERT INTO strategy_breaker(strategy_id, trading_day, consecutive, updated_us) VALUES(?, ?, ?, ?) "
            "ON CONFLICT(strategy_id) DO UPDATE SET "
            "trading_day = excluded.trading_day, consecutive = excluded.consecutive, updated_us = excluded.updated_us",
            (strategy_id, trading_day, consecutive, now_us),
        )

    def insert_alloc_request_or_ignore(
        self,
        uow: UnitOfWork,
        *,
        request_id: str,
        op: str,
        params_sha256: str,
        result_json: str,
        actor: str,
        ts_us: int,
    ) -> None:
        uow.execute(
            "INSERT OR IGNORE INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (request_id, op, params_sha256, result_json, actor, ts_us),
        )

    # ---- Recon Runs & Audit Log ----

    def insert_recon_run(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        trigger: str,
        query_seq: int | None,
        started_us: int,
        finished_us: int | None,
        result: str,
        stats: Mapping[str, Any] | None = None,
    ) -> int:
        stats_json = msgspec.json.encode(dict(stats)).decode("utf-8") if stats is not None else None
        cur = uow.execute(
            "INSERT INTO recon_runs(account_id, trigger, query_seq, started_us, finished_us, result, stats_json) "
            "VALUES(?,?,?,?,?,?,?)",
            (account_id, trigger, query_seq, started_us, finished_us, result, stats_json),
        )
        return int(cur.lastrowid or 0)

    def insert_audit(
        self,
        uow: UnitOfWork,
        *,
        now_us: int,
        actor: str,
        action: str,
        target: str | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> int:
        detail_json = msgspec.json.encode(dict(detail)).decode("utf-8") if detail is not None else None
        cur = uow.execute(
            "INSERT INTO audit_log(ts_us, actor, action, target, detail_json) VALUES(?,?,?,?,?)",
            (now_us, actor, action, target, detail_json),
        )
        return int(cur.lastrowid or 0)

    def list_audit_logs(
        self,
        limit: int = 100,
        *,
        target: str | None = None,
        actions: Iterable[str] | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if target is not None:
            clauses.append("target = ?")
            params.append(target)
        if actions is not None:
            acts = sorted(set(actions))
            if not acts:
                return []
            clauses.append(f"action IN ({','.join('?' for _ in acts)})")
            params.extend(acts)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        rows = self.db.conn.execute(
            f"SELECT * FROM audit_log {where} ORDER BY id DESC LIMIT ?",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- Accounts History & Counts (Issue #40 D12 / §2.6) ----

    @staticmethod
    def _row_to_account_history(r: sqlite3.Row) -> AccountHistoryRow:
        return AccountHistoryRow(
            account_id=str(r["account_id"]),
            provider=str(r["provider"]),
            agent_id=str(r["agent_id"]),
            broker_account_id=str(r["broker_account_id"]),
            account_type=str(r["account_type"]),
            enabled=bool(int(r["enabled"])),
        )

    def get_account_history(self, account_id: str) -> AccountHistoryRow | None:
        r = self.db.conn.execute(
            "SELECT account_id, provider, agent_id, broker_account_id, account_type, enabled "
            "FROM accounts WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        return self._row_to_account_history(r) if r is not None else None

    def find_account_history_by_physical(
        self, provider: str, broker_account_id: str, account_type: str
    ) -> AccountHistoryRow | None:
        r = self.db.conn.execute(
            "SELECT account_id, provider, agent_id, broker_account_id, account_type, enabled "
            "FROM accounts WHERE provider = ? AND broker_account_id = ? AND account_type = ?",
            (provider, broker_account_id, account_type),
        ).fetchone()
        return self._row_to_account_history(r) if r is not None else None

    def list_account_history_by_provider_broker(
        self, provider: str, broker_account_id: str
    ) -> list[AccountHistoryRow]:
        rows = self.db.conn.execute(
            "SELECT account_id, provider, agent_id, broker_account_id, account_type, enabled "
            "FROM accounts WHERE provider = ? AND broker_account_id = ? ORDER BY account_id ASC",
            (provider, broker_account_id),
        ).fetchall()
        return [self._row_to_account_history(r) for r in rows]

    def count_orders_for_account(self, account_id: str) -> int:
        r = self.db.conn.execute(
            "SELECT COUNT(*) FROM orders WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        return int(r[0]) if r is not None else 0

    def count_open_orders_for_account(self, account_id: str) -> int:
        r = self.db.conn.execute(
            "SELECT COUNT(*) FROM orders WHERE account_id = ? "
            "AND state NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED')",
            (account_id,),
        ).fetchone()
        return int(r[0]) if r is not None else 0

    def count_trades_for_account(self, account_id: str) -> int:
        r = self.db.conn.execute(
            "SELECT COUNT(*) FROM trades WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        return int(r[0]) if r is not None else 0

    # ---- Discovered Accounts & Account Mappings Overlay (Issue #40) ----

    @staticmethod
    def _row_to_discovered(r: sqlite3.Row) -> DiscoveredAccountRow:
        return DiscoveredAccountRow(
            discovery_id=int(r["discovery_id"]),
            agent_id=str(r["agent_id"]),
            provider=str(r["provider"]),
            broker_account_id=str(r["broker_account_id"]),
            reported_types=str(r["reported_types"]),
            status=str(r["status"]),
            version=int(r["version"]),
            first_seen_us=int(r["first_seen_us"]),
            last_reported_us=int(r["last_reported_us"]),
            report_count=int(r["report_count"]),
            last_instance_id=str(r["last_instance_id"]) if r["last_instance_id"] is not None else None,
            decided_us=int(r["decided_us"]) if r["decided_us"] is not None else None,
            decided_by=str(r["decided_by"]) if r["decided_by"] is not None else None,
            decision_note=str(r["decision_note"]) if r["decision_note"] is not None else None,
        )

    @staticmethod
    def _row_to_mapping(r: sqlite3.Row) -> AccountMappingRow:
        return AccountMappingRow(
            mapping_id=int(r["mapping_id"]),
            account_id=str(r["account_id"]),
            agent_id=str(r["agent_id"]),
            broker_account_id=str(r["broker_account_id"]),
            account_type=str(r["account_type"]),
            direct_repay_symbol=str(r["direct_repay_symbol"]),
            state=str(r["state"]),
            version=int(r["version"]),
            discovery_id=int(r["discovery_id"]) if r["discovery_id"] is not None else None,
            created_us=int(r["created_us"]),
            created_by=str(r["created_by"]),
            updated_us=int(r["updated_us"]),
            updated_by=str(r["updated_by"]),
        )

    def count_discovered_for_agent(self, agent_id: str) -> int:
        r = self.db.conn.execute(
            "SELECT COUNT(*) FROM discovered_accounts WHERE agent_id = ?",
            (agent_id,),
        ).fetchone()
        return int(r[0]) if r is not None else 0

    def get_discovered_by_key(self, agent_id: str, broker_account_id: str) -> DiscoveredAccountRow | None:
        r = self.db.conn.execute(
            "SELECT * FROM discovered_accounts WHERE agent_id = ? AND broker_account_id = ?",
            (agent_id, broker_account_id),
        ).fetchone()
        return self._row_to_discovered(r) if r is not None else None

    def get_discovered(self, discovery_id: int) -> DiscoveredAccountRow | None:
        r = self.db.conn.execute(
            "SELECT * FROM discovered_accounts WHERE discovery_id = ?",
            (discovery_id,),
        ).fetchone()
        return self._row_to_discovered(r) if r is not None else None

    def list_discovered(
        self,
        *,
        status: str | None = None,
        agent_id: str | None = None,
    ) -> list[DiscoveredAccountRow]:
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        if agent_id is not None:
            clauses.append("agent_id = ?")
            params.append(agent_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self.db.conn.execute(
            f"SELECT * FROM discovered_accounts {where} ORDER BY agent_id ASC, broker_account_id ASC",
            params,
        ).fetchall()
        return [self._row_to_discovered(r) for r in rows]

    def upsert_discovered_account(
        self,
        uow: UnitOfWork,
        *,
        agent_id: str,
        provider: str,
        broker_account_id: str,
        reported_types: str,
        instance_id: str,
        now_us: int,
    ) -> bool:
        """Insert or refresh unverified metadata; NEVER modifies status, version, or decided_* columns.

        Returns True iff a brand-new row was inserted.
        """
        existing = uow.execute(
            "SELECT discovery_id FROM discovered_accounts WHERE agent_id = ? AND broker_account_id = ?",
            (agent_id, broker_account_id),
        ).fetchone()
        uow.execute(
            """
            INSERT INTO discovered_accounts(
                agent_id, provider, broker_account_id,
                reported_types,
                status, version, first_seen_us, last_reported_us, report_count, last_instance_id
            ) VALUES (?, ?, ?, ?, 'PENDING', 1, ?, ?, 1, ?)
            ON CONFLICT(agent_id, broker_account_id) DO UPDATE SET
                provider = excluded.provider,
                reported_types = excluded.reported_types,
                last_reported_us = excluded.last_reported_us,
                report_count = discovered_accounts.report_count + 1,
                last_instance_id = excluded.last_instance_id
            """,
            (
                agent_id,
                provider,
                broker_account_id,
                reported_types,
                now_us,
                now_us,
                instance_id,
            ),
        )
        return existing is None

    def update_discovered_decision(
        self,
        uow: UnitOfWork,
        discovery_id: int,
        *,
        expected_version: int,
        new_status: str,
        decided_by: str,
        decision_note: str | None,
        now_us: int,
    ) -> bool:
        cur = uow.execute(
            """
            UPDATE discovered_accounts
            SET status = ?, version = version + 1, decided_us = ?, decided_by = ?, decision_note = ?
            WHERE discovery_id = ? AND version = ?
            """,
            (new_status, now_us, decided_by, decision_note, discovery_id, expected_version),
        )
        return cur.rowcount == 1

    def reset_discovered_to_pending(
        self,
        uow: UnitOfWork,
        discovery_id: int,
        *,
        decided_by: str,
        decision_note: str | None,
        now_us: int,
    ) -> None:
        uow.execute(
            """
            UPDATE discovered_accounts
            SET status = 'PENDING', version = version + 1, decided_us = ?, decided_by = ?, decision_note = ?
            WHERE discovery_id = ?
            """,
            (now_us, decided_by, decision_note, discovery_id),
        )

    def insert_account_mapping(
        self,
        uow: UnitOfWork,
        *,
        account_id: str,
        agent_id: str,
        broker_account_id: str,
        account_type: str,
        direct_repay_symbol: str,
        discovery_id: int | None,
        actor: str,
        now_us: int,
    ) -> int:
        cur = uow.execute(
            """
            INSERT INTO account_mappings(
                account_id, agent_id, broker_account_id, account_type, direct_repay_symbol,
                state, version, discovery_id, created_us, created_by, updated_us, updated_by
            ) VALUES (?, ?, ?, ?, ?, 'ACTIVE', 1, ?, ?, ?, ?, ?)
            """,
            (
                account_id,
                agent_id,
                broker_account_id,
                account_type,
                direct_repay_symbol,
                discovery_id,
                now_us,
                actor,
                now_us,
                actor,
            ),
        )
        return int(cur.lastrowid or 0)

    def update_account_mapping(
        self,
        uow: UnitOfWork,
        mapping_id: int,
        *,
        expected_version: int,
        account_type: str,
        direct_repay_symbol: str,
        actor: str,
        now_us: int,
    ) -> bool:
        cur = uow.execute(
            """
            UPDATE account_mappings
            SET account_type = ?, direct_repay_symbol = ?, version = version + 1,
                updated_us = ?, updated_by = ?
            WHERE mapping_id = ? AND state = 'ACTIVE' AND version = ?
            """,
            (account_type, direct_repay_symbol, now_us, actor, mapping_id, expected_version),
        )
        return cur.rowcount == 1

    def revoke_account_mapping(
        self,
        uow: UnitOfWork,
        mapping_id: int,
        *,
        expected_version: int,
        actor: str,
        now_us: int,
    ) -> bool:
        cur = uow.execute(
            """
            UPDATE account_mappings
            SET state = 'REVOKED', version = version + 1, updated_us = ?, updated_by = ?
            WHERE mapping_id = ? AND state = 'ACTIVE' AND version = ?
            """,
            (now_us, actor, mapping_id, expected_version),
        )
        return cur.rowcount == 1

    def get_active_account_mapping(self, account_id: str) -> AccountMappingRow | None:
        r = self.db.conn.execute(
            "SELECT * FROM account_mappings WHERE account_id = ? AND state = 'ACTIVE'",
            (account_id,),
        ).fetchone()
        return self._row_to_mapping(r) if r is not None else None

    def get_account_mapping(self, mapping_id: int) -> AccountMappingRow | None:
        r = self.db.conn.execute(
            "SELECT * FROM account_mappings WHERE mapping_id = ?",
            (mapping_id,),
        ).fetchone()
        return self._row_to_mapping(r) if r is not None else None

    def list_account_mappings(self, *, state: str | None = None) -> list[AccountMappingRow]:
        if state is not None:
            rows = self.db.conn.execute(
                "SELECT * FROM account_mappings WHERE state = ? ORDER BY account_id ASC, mapping_id DESC",
                (state,),
            ).fetchall()
        else:
            rows = self.db.conn.execute(
                "SELECT * FROM account_mappings ORDER BY account_id ASC, mapping_id DESC"
            ).fetchall()
        return [self._row_to_mapping(r) for r in rows]
