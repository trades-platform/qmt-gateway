"""Restore-lock workflow manager with persistent checklist and R3 sign-off rule ① (§5.3, B9).

R3 Sign-Off Rule ①:
- While ``meta.restore_pending`` is set, the actual DB ``risk_switches(GLOBAL, '*')`` MUST stay paused,
  and ordinary ``resume('GLOBAL', '*')`` MUST raise ``409 E_CONFLICT{reason: 'restore_pending'}``.
- Any ``REDO`` of a ``GLOBAL`` pause/resume entry from ``ops-journal.jsonl`` ONLY updates
  ``meta.restore_target_global`` (persisted in the SAME SQLite ``UnitOfWork`` as ``alloc_requests`` and
  ``restore_items`` progress), never lifting the restore lock prematurely.
- On ``POST /api/v1/restore/unlock`` (with ``confirm == 'RESTORE-OK'``), the final ``meta.restore_target_global``
  state is atomically written to ``risk_switches(GLOBAL, '*')`` — NEVER blindly overwritten by the backup's
  old ``meta.restore_prev_global``!
"""

from __future__ import annotations

from collections.abc import Callable, Collection
import hashlib
import json
import logging
import sqlite3
from typing import Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import E_CONFLICT, E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import AllocationEngine
from qmt_gateway.core.backup import RESTORE_CONFIRM_PHRASE
from qmt_gateway.core.ops_journal import OpsJournal
from qmt_gateway.core.reconciler import Reconciler
from qmt_gateway.core.risk import RiskEngine
from qmt_gateway.core.strategy_registry import (
    AllocConfig,
    StrategyRegistry,
    StrategyRevConfig,
    canonical_json,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo

log = logging.getLogger("qmt_gateway.core.restore")

_CREDENTIAL_OPS = frozenset({"issue_credential", "ISSUE_CREDENTIAL", "rotate_credential", "revoke_credential"})
_GLOBAL_PAUSE_OPS = frozenset({"pause", "RISK_PAUSE", "global_pause"})
_GLOBAL_RESUME_OPS = frozenset({"resume", "RISK_RESUME", "global_resume"})


def _read_meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return str(row[0]) if row is not None and row[0] is not None else None


def _upsert_meta(uow: UnitOfWork, key: str, value: str) -> None:
    uow.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def _params_sha256(params: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(params).encode("utf-8")).hexdigest()


def _journaled_alloc_config(raw: Any) -> AllocConfig:
    """Rebuild a journaled config; keys missing from old entries keep the defaults of their time, not today's."""
    return AllocConfig.from_json(canonical_json({"schema": AllocConfig().schema, **dict(raw or {})}))


def _reclaim_facts(raw: Any) -> list[tuple[str, int, str]]:
    """Comparable ``(account, cash, positions)`` rows; a retire result is one object, an archive result a list."""
    items = raw if isinstance(raw, list) else [raw]
    return sorted(
        (str(i.get("account_id")), int(i.get("cash_e4") or 0), canonical_json({"p": i.get("positions") or []}))
        for i in items
    )


class RestoreManager:
    """Manages restore-lock initialization, checklist resolution, and R3 rule ① unlock."""

    def __init__(
        self,
        db: Database,
        repo: GatewayRepo,
        risk: RiskEngine,
        strategy_registry: StrategyRegistry,
        allocation: AllocationEngine,
        ops_journal: OpsJournal | None,
        alerts: AlertSink,
        *,
        reconciler: Reconciler | None = None,
        cache: AccountCache | None = None,
        configured_accounts: Collection[str] = (),
        on_unlocked: Callable[[], None] | None = None,
        clock: Clock | None = None,
    ) -> None:
        self.db = db
        self.repo = repo
        self.risk = risk
        self.strategy_registry = strategy_registry
        self.allocation = allocation
        self.ops_journal = ops_journal
        self.alerts = alerts
        self.reconciler = reconciler
        self.cache = cache
        self._configured_accounts: frozenset[str] = frozenset(configured_accounts)
        self._on_unlocked = on_unlocked
        self._clock = clock or SystemClock()
        self.batch_mismatch: bool = False
        self.batch_mismatch_reason: str | None = None

    # ------------------------------------------------------------------ Startup initialization

    def on_gateway_startup(self) -> None:
        """Initialize or verify persistent restore batch when ``meta.restore_pending`` is present (§5.3)."""
        pending = _read_meta(self.db.conn, "restore_pending")
        if not pending:
            return
        if self.db.safe_mode:
            return

        target_raw = _read_meta(self.db.conn, "restore_target_global")
        if target_raw is not None:
            self._verify_batch_consistency(pending, target_raw, emit_alert=True)
            return

        # First boot under restore lock: initialize restore_target_global + restore_items in ONE UoW!
        prev_raw = _read_meta(self.db.conn, "restore_prev_global")
        prev_obj: dict[str, Any] = {}
        if prev_raw:
            try:
                parsed = json.loads(prev_raw)
                if isinstance(parsed, dict):
                    prev_obj = parsed
            except ValueError:
                prev_obj = {}

        target_obj = {
            "batch_id": pending,
            "paused": bool(prev_obj.get("paused", False)),
            "reason": prev_obj.get("reason"),
            "actor": prev_obj.get("actor"),
        }

        missing_ops = self._collect_missing_ops()
        now_us = self._clock.now_us()

        with UnitOfWork(self.db) as uow:
            _upsert_meta(uow, "restore_target_global", canonical_json(target_obj))

            published_in_ops: set[str] = set()
            for ord_idx, op_entry in enumerate(missing_ops, start=1):
                req_id = str(op_entry["request_id"])
                params = op_entry.get("params") or {}
                if isinstance(params, dict) and params.get("sid"):
                    if str(op_entry.get("op", "")) in ("publish", "publish_revision", "create_strategy"):
                        published_in_ops.add(str(params["sid"]))
                uow.execute(
                    "INSERT OR IGNORE INTO restore_items("
                    "batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                    "VALUES(?, 'OP', ?, ?, 'OPEN', ?, ?)",
                    (pending, req_id, ord_idx, canonical_json(op_entry), now_us),
                )

            # PARTICIPANT & CREDENTIAL items for existing non-archived strategies
            gen = self.strategy_registry.generation
            p_ord = 1
            c_ord = 1
            for sid in sorted(gen.strategies):
                snap = gen.strategies[sid]
                if snap.state != "ACTIVE":
                    continue
                cfg = snap.effective_config or snap.current_config
                snap_kind = cfg.kind if cfg is not None else "unmanaged_sdk"
                if snap.restorable_rev is not None or sid in published_in_ops:
                    uow.execute(
                        "INSERT OR IGNORE INTO restore_items("
                        "batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                        "VALUES(?, 'PARTICIPANT', ?, ?, 'OPEN', ?, ?)",
                        (
                            pending,
                            sid,
                            p_ord,
                            canonical_json(
                                {
                                    "sid": sid,
                                    "kind": snap_kind,
                                    "effective_rev": snap.effective_rev,
                                    "restorable_rev": snap.restorable_rev,
                                }
                            ),
                            now_us,
                        ),
                    )
                    p_ord += 1
                if snap_kind in ("external_host", "unmanaged_sdk"):
                    cred_row = uow.execute(
                        "SELECT state, version FROM strategy_credentials WHERE sid = ?", (sid,)
                    ).fetchone()
                    if cred_row is None or str(cred_row[0]) != "ACTIVE":
                        uow.execute(
                            "INSERT OR IGNORE INTO restore_items("
                            "batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                            "VALUES(?, 'CREDENTIAL', ?, ?, 'OPEN', ?, ?)",
                            (
                                pending,
                                sid,
                                c_ord,
                                canonical_json(
                                    {
                                        "sid": sid,
                                        "kind": snap_kind,
                                        "credential_version": int(cred_row[1]) if cred_row is not None else None,
                                    }
                                ),
                                now_us,
                            ),
                        )
                        c_ord += 1

    def _collect_missing_ops(self) -> list[dict[str, Any]]:
        """Read ``ops-journal.jsonl`` in order and return entries whose ``request_id`` is missing from DB."""
        if self.ops_journal is None:
            return []
        entries = self.ops_journal.read_entries(emit_alerts=True)
        if not entries:
            return []
        by_req: dict[str, dict[str, Any]] = {}
        order: list[str] = []
        for rec in entries:
            req_id = str(rec.get("request_id") or "")
            if not req_id:
                continue
            phase = str(rec.get("phase") or "")
            raw_params = rec.get("params") if isinstance(rec.get("params"), dict) else None
            raw_result = rec.get("result") if isinstance(rec.get("result"), dict) else None
            if req_id not in by_req:
                order.append(req_id)
                by_req[req_id] = {
                    "request_id": req_id,
                    "op": str(rec.get("op") or ""),
                    "actor": str(rec.get("actor") or ""),
                    "params": dict(raw_params or raw_result or {}),
                    "phase": phase,
                    "ts_us": int(rec.get("ts_us") or 0),
                }
                if raw_result is not None:
                    by_req[req_id]["result"] = dict(raw_result)
            else:
                cur = by_req[req_id]
                # B9-03: once a request_id reached 'committed', NEVER let a later 'aborted'/'intent' override it!
                if cur["phase"] != "committed":
                    cur["phase"] = phase
                if raw_params:
                    cur["params"] = dict(raw_params)
                if raw_result is not None:
                    cur["result"] = dict(raw_result)
                    if not cur["params"]:
                        cur["params"] = dict(raw_result)

        missing: list[dict[str, Any]] = []
        for req_id in order:
            item = by_req[req_id]
            if item["phase"] == "aborted":
                continue
            if item["op"] in _CREDENTIAL_OPS:
                continue
            row = self.db.conn.execute(
                "SELECT 1 FROM alloc_requests WHERE request_id = ?", (req_id,)
            ).fetchone()
            if row is None:
                missing.append(item)
        return missing

    def _verify_batch_consistency(
        self,
        pending: str,
        target_raw: str | None,
        *,
        conn: sqlite3.Connection | None = None,
        emit_alert: bool = False,
    ) -> dict[str, Any]:
        c = conn if conn is not None else self.db.conn
        bad_reason: str | None = None
        target_obj: dict[str, Any] = {}
        if not target_raw:
            bad_reason = "missing restore_target_global"
        else:
            try:
                parsed = json.loads(target_raw)
                if not isinstance(parsed, dict) or parsed.get("batch_id") != pending:
                    got_bid = parsed.get("batch_id") if isinstance(parsed, dict) else None
                    bad_reason = f"restore_target_global.batch_id={got_bid!r} != restore_pending={pending!r}"
                else:
                    target_obj = parsed
            except ValueError:
                bad_reason = "corrupt restore_target_global JSON"

        if bad_reason is None:
            foreign = c.execute(
                "SELECT DISTINCT batch_id FROM restore_items WHERE state = 'OPEN' AND batch_id != ?",
                (pending,),
            ).fetchall()
            if foreign:
                bad_reason = f"open restore_items belong to foreign batch {[str(r[0]) for r in foreign]}"

        if bad_reason is not None:
            self.batch_mismatch = True
            self.batch_mismatch_reason = bad_reason
            if emit_alert:
                self.alerts.emit(
                    "RESTORE_BATCH_MISMATCH",
                    level="CRITICAL",
                    msg=f"restore batch consistency check failed: {bad_reason}",
                    data={"restore_pending": pending, "reason": bad_reason},
                )
            return {}
        self.batch_mismatch = False
        self.batch_mismatch_reason = None
        return target_obj

    # ------------------------------------------------------------------ Helpers

    def is_restore_pending(self) -> bool:
        return _read_meta(self.db.conn, "restore_pending") is not None

    def current_batch_id(self) -> str | None:
        return _read_meta(self.db.conn, "restore_pending")

    def _require_batch_ready(self, *, expected_batch_id: str | None = None) -> tuple[str, dict[str, Any]]:
        pending = _read_meta(self.db.conn, "restore_pending")
        if not pending:
            raise GatewayError(E_CONFLICT, "gateway is not in restore_pending state", data={"reason": "not_restoring"})
        if expected_batch_id is not None and expected_batch_id != pending:
            raise GatewayError(
                E_CONFLICT,
                f"batch_id mismatch: expected {pending!r}, got {expected_batch_id!r}",
                data={"reason": "batch_mismatch", "expected_batch_id": pending},
            )
        target_raw = _read_meta(self.db.conn, "restore_target_global")
        target = self._verify_batch_consistency(pending, target_raw, emit_alert=True)
        if self.batch_mismatch:
            raise GatewayError(
                E_CONFLICT,
                f"restore batch mismatch: {self.batch_mismatch_reason}",
                data={"reason": "batch_mismatch", "detail": self.batch_mismatch_reason},
            )
        return pending, target

    # ------------------------------------------------------------------ Status query

    def get_status(self) -> dict[str, Any]:
        conn = self.db.conn
        pending = _read_meta(conn, "restore_pending")
        prev_raw = _read_meta(conn, "restore_prev_global")
        target_raw = _read_meta(conn, "restore_target_global")
        prev_obj = json.loads(prev_raw) if prev_raw else None
        target_obj = json.loads(target_raw) if target_raw else None
        if pending:
            self._verify_batch_consistency(pending, target_raw, emit_alert=False)

        items: list[dict[str, Any]] = []
        if pending:
            rows = conn.execute(
                "SELECT batch_id, kind, item_key, ord, state, detail_json, actor, note, updated_us "
                "FROM restore_items WHERE batch_id = ? ORDER BY kind, ord",
                (pending,),
            ).fetchall()
            for r in rows:
                kind = str(r[1])
                ikey = str(r[2])
                items.append(
                    {
                        "id": f"{kind}:{ikey}",
                        "batch_id": str(r[0]),
                        "kind": kind,
                        "item_key": ikey,
                        "ord": int(r[3]),
                        "state": str(r[4]),
                        "detail": json.loads(str(r[5])),
                        "actor": r[6],
                        "note": r[7],
                        "updated_us": int(r[8]),
                    }
                )

        intent_rows = conn.execute(
            "SELECT strategy_id, client_order_id, seq_epoch, account_id, symbol, side, qty, price_e4, "
            "state, actor, note, created_us, resolved_us FROM intent_checks ORDER BY created_us, strategy_id"
        ).fetchall()
        intents = [
            {
                "strategy_id": str(r[0]),
                "client_order_id": str(r[1]),
                "seq_epoch": str(r[2]),
                "account_id": str(r[3]),
                "symbol": str(r[4]),
                "side": str(r[5]),
                "qty": int(r[6]),
                "price_e4": int(r[7]),
                "state": str(r[8]),
                "actor": r[9],
                "note": r[10],
                "created_us": int(r[11]),
                "resolved_us": int(r[12]) if r[12] is not None else None,
            }
            for r in intent_rows
        ]

        g_sw = self.risk.switches.get(("GLOBAL", "*"))
        audit_rep = self.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        open_items = sum(1 for it in items if it["state"] == "OPEN")
        open_intents = sum(1 for it in intents if it["state"] == "OPEN")
        reconciled = self.reconciler.reconciled_accounts if self.reconciler is not None else frozenset()
        unreconciled_accounts = sorted(self._configured_accounts - reconciled)
        orphan_rows = conn.execute(
            "SELECT account_id, broker_trade_id, trading_day, symbol, side, qty, price_e4, amount_e4 "
            "FROM trades WHERE link_state = 'ORPHAN' ORDER BY trading_day, account_id, broker_trade_id"
        ).fetchall()
        orphans = [
            {
                "account_id": str(r[0]),
                "broker_trade_id": str(r[1]),
                "trading_day": str(r[2]),
                "symbol": str(r[3]),
                "side": str(r[4]),
                "qty": int(r[5]),
                "price_e4": int(r[6]),
                "amount_e4": int(r[7]),
            }
            for r in orphan_rows
        ]
        orphan_count = len(orphans)

        return {
            "restore_pending": pending is not None,
            "batch_id": pending,
            "batch_mismatch": self.batch_mismatch,
            "batch_mismatch_reason": self.batch_mismatch_reason,
            "actual_global_paused": bool(g_sw.paused) if g_sw is not None else False,
            "actual_global_reason": g_sw.reason if g_sw is not None else None,
            "restore_prev_global": prev_obj,
            "restore_target_global": target_obj,
            "self_audit_ok": audit_rep.ok,
            "self_audit_errors": list(audit_rep.failures),
            "unreconciled_accounts": unreconciled_accounts,
            "unresolved_orphans_count": orphan_count,
            "orphans": orphans,
            "open_items_count": open_items,
            "open_intents_count": open_intents,
            "can_unlock": (
                pending is not None
                and not self.batch_mismatch
                and audit_rep.ok
                and not unreconciled_accounts
                and orphan_count == 0
                and open_items == 0
                and open_intents == 0
            ),
            "items": items,
            "intents": intents,
        }

    # ------------------------------------------------------------------ Resolve item (REDO / SKIP / REISSUE / CONFIRM)

    def _parse_item_ref(self, item_id: str, pending: str) -> tuple[str, str]:
        if ":" in item_id:
            kind, key = item_id.split(":", 1)
            if kind in ("OP", "PARTICIPANT", "CREDENTIAL"):
                return kind, key
        # Fallback: look up by item_key across kinds in current batch
        rows = self.db.conn.execute(
            "SELECT kind, item_key FROM restore_items WHERE batch_id = ? AND item_key = ?",
            (pending, item_id),
        ).fetchall()
        if len(rows) == 1:
            return str(rows[0][0]), str(rows[0][1])
        if len(rows) > 1:
            raise GatewayError(
                E_INVALID_PARAM,
                f"ambiguous item id {item_id!r}; use '<KIND>:<item_key>'",
                data={"field": "item_id"},
            )
        raise GatewayError(E_NOT_FOUND, f"restore item {item_id!r} not found")

    def resolve_item(
        self,
        item_id: str,
        *,
        action: str,
        actor: str,
        batch_id: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        """Resolve a single ``restore_items`` row (REDO/SKIP/DISCARD/CONFIRM/NA/DEFERRED/REISSUE)."""
        if self.db.safe_mode:
            raise GatewayError(E_CONFLICT, "gateway is in SAFE_MODE", data={"reason": "safe_mode"})
        pending, target_obj = self._require_batch_ready(expected_batch_id=batch_id)
        kind, item_key = self._parse_item_ref(item_id, pending)
        act = action.strip().upper()
        now_us = self._clock.now_us()

        row = self.db.conn.execute(
            "SELECT ord, state, detail_json FROM restore_items WHERE batch_id = ? AND kind = ? AND item_key = ?",
            (pending, kind, item_key),
        ).fetchone()
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"restore item {kind}:{item_key} not found")
        ord_num = int(row[0])
        cur_state = str(row[1])
        detail: dict[str, Any] = json.loads(str(row[2]))
        if cur_state != "OPEN":
            raise GatewayError(
                E_CONFLICT,
                f"restore item {kind}:{item_key} already resolved ({cur_state})",
                data={"reason": "already_resolved", "state": cur_state},
            )

        if kind == "OP":
            # §5.3: OP items MUST be resolved strictly in original log order!
            earlier = self.db.conn.execute(
                "SELECT item_key FROM restore_items "
                "WHERE batch_id = ? AND kind = 'OP' AND ord < ? AND state = 'OPEN' LIMIT 1",
                (pending, ord_num),
            ).fetchone()
            if earlier is not None:
                raise GatewayError(
                    E_CONFLICT,
                    f"must resolve earlier OP item {earlier[0]!r} first",
                    data={"reason": "out_of_order", "blocking_item": str(earlier[0])},
                )
            if act in ("SKIP", "DISCARD"):
                with UnitOfWork(self.db) as uow:
                    self._reverify_batch_in_uow(uow, pending)
                    uow.execute(
                        "INSERT OR IGNORE INTO alloc_requests("
                        "request_id, op, params_sha256, result_json, actor, ts_us) "
                        "VALUES(?, 'DISCARDED', ?, ?, ?, ?)",
                        (
                            item_key,
                            _params_sha256(detail.get("params") or {}),
                            canonical_json({"discarded": True, "batch_id": pending, "note": note}),
                            actor,
                            now_us,
                        ),
                    )
                    uow.execute(
                        "UPDATE restore_items SET state = 'DISCARDED', actor = ?, note = ?, updated_us = ? "
                        "WHERE batch_id = ? AND kind = 'OP' AND item_key = ? AND state = 'OPEN'",
                        (actor, note, now_us, pending, item_key),
                    )
                    self.repo.insert_audit(
                        uow,
                        now_us=now_us,
                        actor=actor,
                        action="RESTORE_OP_DISCARD",
                        target=item_key,
                        detail={"batch_id": pending, "op": detail.get("op"), "note": note},
                    )
                return {"id": f"OP:{item_key}", "state": "DISCARDED", "batch_id": pending}

            if act == "REDO":
                return self._redo_op(pending, item_key, detail, target_obj, actor=actor, note=note, now_us=now_us)

            raise GatewayError(
                E_INVALID_PARAM,
                f"invalid action {action!r} for OP item (expected REDO or SKIP/DISCARD)",
                data={"field": "action"},
            )

        if kind == "PARTICIPANT":
            state_map = {
                "CONFIRM": "CONFIRMED",
                "CONFIRMED": "CONFIRMED",
                "NA": "NA",
                "DEFERRED": "DEFERRED",
                "SKIP": "NA",
            }
            new_state = state_map.get(act)
            if new_state is None:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"invalid action {action!r} for PARTICIPANT item",
                    data={"field": "action"},
                )
            with UnitOfWork(self.db) as uow:
                self._reverify_batch_in_uow(uow, pending)
                uow.execute(
                    "UPDATE restore_items SET state = ?, actor = ?, note = ?, updated_us = ? "
                    "WHERE batch_id = ? AND kind = 'PARTICIPANT' AND item_key = ? AND state = 'OPEN'",
                    (new_state, actor, note, now_us, pending, item_key),
                )
                self.repo.insert_audit(
                    uow,
                    now_us=now_us,
                    actor=actor,
                    action="RESTORE_PARTICIPANT",
                    target=item_key,
                    detail={"batch_id": pending, "state": new_state, "note": note},
                )
            return {"id": f"PARTICIPANT:{item_key}", "state": new_state, "batch_id": pending}

        if kind == "CREDENTIAL":
            if act == "REISSUE":
                snap = self.strategy_registry.generation.strategies.get(item_key)
                if snap is None or snap.state != "ACTIVE":
                    raise GatewayError(E_NOT_FOUND, f"strategy {item_key!r} not active")
                cur_cred_ver = snap.credential.version if snap.credential is not None else None
                secret, new_ver = self.strategy_registry.issue_credential(
                    item_key, expected_credential_version=cur_cred_ver, actor=actor
                )
                with UnitOfWork(self.db) as uow:
                    self._reverify_batch_in_uow(uow, pending)
                    uow.execute(
                        "UPDATE restore_items SET state = 'CONFIRMED', actor = ?, note = ?, updated_us = ? "
                        "WHERE batch_id = ? AND kind = 'CREDENTIAL' AND item_key = ? AND state = 'OPEN'",
                        (actor, note, now_us, pending, item_key),
                    )
                    self.repo.insert_audit(
                        uow,
                        now_us=now_us,
                        actor=actor,
                        action="RESTORE_CREDENTIAL_REISSUE",
                        target=item_key,
                        detail={"batch_id": pending, "credential_version": new_ver, "note": note},
                    )
                return {
                    "id": f"CREDENTIAL:{item_key}",
                    "state": "CONFIRMED",
                    "batch_id": pending,
                    "credential_version": new_ver,
                    "secret": secret,
                }
            if act in ("DEFERRED", "SKIP", "NA"):
                new_state = "DEFERRED" if act == "DEFERRED" else "NA"
                with UnitOfWork(self.db) as uow:
                    self._reverify_batch_in_uow(uow, pending)
                    uow.execute(
                        "UPDATE restore_items SET state = ?, actor = ?, note = ?, updated_us = ? "
                        "WHERE batch_id = ? AND kind = 'CREDENTIAL' AND item_key = ? AND state = 'OPEN'",
                        (new_state, actor, note, now_us, pending, item_key),
                    )
                    self.repo.insert_audit(
                        uow,
                        now_us=now_us,
                        actor=actor,
                        action="RESTORE_CREDENTIAL_DEFER",
                        target=item_key,
                        detail={"batch_id": pending, "state": new_state, "note": note},
                    )
                return {"id": f"CREDENTIAL:{item_key}", "state": new_state, "batch_id": pending}
            raise GatewayError(
                E_INVALID_PARAM,
                f"invalid action {action!r} for CREDENTIAL item (expected REISSUE or DEFERRED)",
                data={"field": "action"},
            )

        raise GatewayError(E_INVALID_PARAM, f"unknown restore item kind {kind!r}")

    def _reverify_batch_in_uow(self, uow: UnitOfWork, expected_batch_id: str) -> dict[str, Any]:
        _ = uow
        conn = self.db.conn
        pending = _read_meta(conn, "restore_pending")
        if pending != expected_batch_id:
            raise GatewayError(
                E_CONFLICT,
                "restore batch changed concurrently",
                data={"reason": "batch_mismatch"},
            )
        target_raw = _read_meta(conn, "restore_target_global")
        target = self._verify_batch_consistency(pending, target_raw, conn=conn, emit_alert=True)
        if self.batch_mismatch:
            raise GatewayError(
                E_CONFLICT,
                f"restore batch mismatch: {self.batch_mismatch_reason}",
                data={"reason": "batch_mismatch"},
            )
        return target

    def _redo_op(
        self,
        pending: str,
        req_id: str,
        detail: dict[str, Any],
        _target_obj: dict[str, Any],
        *,
        actor: str,
        note: str | None,
        now_us: int,
    ) -> dict[str, Any]:
        """Replay a missing journal operation atomically inside ONE UoW (with R3 rule ① for GLOBAL switches!)."""
        op = str(detail.get("op") or "")
        params = dict(detail.get("params") or {})
        scope = str(params.get("scope") or "").upper()
        scope_id = str(params.get("scope_id") or "")

        is_global_pause = op in _GLOBAL_PAUSE_OPS and (scope == "GLOBAL" or op == "global_pause")
        is_global_resume = op in _GLOBAL_RESUME_OPS and (scope == "GLOBAL" or op == "global_resume")

        # N2: Delegate allocation / lifecycle / rollback ops that own their own atomic UoW + alloc_requests row!
        delegated_ops = {
            "TRANSFER_CASH",
            "TRANSFER_POS",
            "ADJUST",
            "CORP_ACTION",
            "UNFREEZE",
            "rollback_revision",
            "update_account_fees",
            "update_alloc_config",
            "alloc_enable",
            "alloc_disable",
            "alloc_cancel_enable",
            "alloc_add_owner",
            "alloc_retire_owner",
            "alloc_reactivate_owner",
            "archive_strategy",
            "unarchive_strategy",
            "cancel_config_switch",
            "create_fee_schedule",
        }
        if op in delegated_ops:
            return self._redo_delegated_op(
                pending, req_id, op, params, detail=detail, actor=actor, note=note, now_us=now_us
            )

        with UnitOfWork(self.db) as uow:
            cur_target = self._reverify_batch_in_uow(uow, pending)
            # Idempotency check inside UoW
            existing = uow.execute(
                "SELECT 1 FROM alloc_requests WHERE request_id = ?", (req_id,)
            ).fetchone()
            if existing is not None:
                uow.execute(
                    "UPDATE restore_items SET state = 'REDONE', actor = ?, note = ?, updated_us = ? "
                    "WHERE batch_id = ? AND kind = 'OP' AND item_key = ? AND state = 'OPEN'",
                    (actor, note, now_us, pending, req_id),
                )
                return {"id": f"OP:{req_id}", "state": "REDONE", "batch_id": pending, "already_applied": True}

            redo_result: dict[str, Any] = {"op": op, "redone": True}

            # ---- MANDATORY R3 sign-off rule ①: GLOBAL pause/resume ONLY updates meta.restore_target_global! ----
            if is_global_pause or is_global_resume:
                new_target = {
                    "batch_id": pending,
                    "paused": True if is_global_pause else False,
                    "reason": params.get("reason") if is_global_pause else None,
                    "actor": str(detail.get("actor") or actor),
                }
                _upsert_meta(uow, "restore_target_global", canonical_json(new_target))
                redo_result["restore_target_global"] = new_target
            elif op in _GLOBAL_PAUSE_OPS and scope in ("ACCOUNT", "STRATEGY"):
                self.risk.set_switch(
                    uow,
                    scope=scope,
                    scope_id=scope_id,
                    paused=True,
                    reason=str(params.get("reason") or "restored_pause"),
                    actor=str(detail.get("actor") or actor),
                )
            elif op in _GLOBAL_RESUME_OPS and scope in ("ACCOUNT", "STRATEGY"):
                self.risk.set_switch(
                    uow,
                    scope=scope,
                    scope_id=scope_id,
                    paused=False,
                    reason=None,
                    actor=str(detail.get("actor") or actor),
                )
            elif op in ("publish", "publish_revision"):
                sid = str(params["sid"])
                rev = int(params["rev"])
                # Verify rev exists, ONLY update effective_rev (NEVER bump restorable_rev, §5.3!)
                self.strategy_registry._load_rev_cfg_in_uow(uow, sid, rev)
                uow.execute(
                    "UPDATE strategy_configs SET effective_rev = ?, updated_us = ? WHERE sid = ?",
                    (rev, now_us, sid),
                )
                self.strategy_registry.stage_publish(uow)
                redo_result["sid"] = sid
                redo_result["effective_rev"] = rev
            elif op == "ready":
                sid = str(params["sid"])
                rev = int(params["rev"])
                s_row = uow.execute(
                    "SELECT effective_rev FROM strategy_configs WHERE sid = ?", (sid,)
                ).fetchone()
                if s_row is None or s_row[0] is None or int(s_row[0]) != rev:
                    raise GatewayError(
                        E_CONFLICT,
                        f"cannot redo ready for {sid} rev={rev}: effective_rev does not match",
                        data={"reason": "rev_mismatch"},
                    )
                uow.execute(
                    "UPDATE strategy_configs SET restorable_rev = ?, updated_us = ? WHERE sid = ?",
                    (rev, now_us, sid),
                )
                self.strategy_registry.stage_publish(uow)
                redo_result["sid"] = sid
                redo_result["restorable_rev"] = rev
            elif op == "create_strategy":
                sid = str(params["sid"])
                raw_dn = params.get("display_name")
                dn = str(raw_dn).strip() or None if isinstance(raw_dn, str) else None
                cfg_obj = params["config"]
                rev_cfg = StrategyRevConfig.from_json(
                    canonical_json(cfg_obj) if isinstance(cfg_obj, dict) else str(cfg_obj)
                )
                eff_rev = 1 if params.get("publish") else None
                rest_rev = 1 if (params.get("publish") and rev_cfg.kind == "unmanaged_sdk") else None
                uow.execute(
                    "INSERT INTO strategy_configs("
                    "sid, sid_norm, display_name, state, current_rev, effective_rev, restorable_rev, "
                    "auto_restore, auto_restore_version, created_us, updated_us) "
                    "VALUES(?, ?, ?, 'ACTIVE', 1, ?, ?, 0, 1, ?, ?)",
                    (sid, sid.lower(), dn, eff_rev, rest_rev, now_us, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_config_revs("
                    "sid, rev, kind, config_json, request_id, actor, note, created_us) "
                    "VALUES(?, 1, ?, ?, ?, ?, ?, ?)",
                    (sid, rev_cfg.kind, rev_cfg.to_json(), req_id, actor, "restore_redo", now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_limits("
                    "sid, max_daily_buy_notional_e4, max_open_orders, max_consecutive_rejects, "
                    "version, actor, updated_us) VALUES(?, NULL, NULL, NULL, 1, ?, ?)",
                    (sid, actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_desired("
                    "sid, desired, action, action_rev, target_rev, run_id, reason, actor, updated_us) "
                    "VALUES(?, 'stopped', 'none', 0, NULL, NULL, NULL, ?, ?)",
                    (sid, actor, now_us),
                )
                raw_init_allocs = params.get("initial_allocations") or []
                if isinstance(raw_init_allocs, list):
                    for alloc_d in raw_init_allocs:
                        if not isinstance(alloc_d, dict):
                            continue
                        acc = str(alloc_d.get("account_id") or "").strip()
                        if not acc:
                            continue
                        a_row = uow.execute(
                            "SELECT state, account_day FROM alloc_accounts WHERE account_id = ?",
                            (acc,),
                        ).fetchone()
                        if a_row is None or str(a_row["state"]) != "ACTIVE":
                            raise GatewayError(
                                E_CONFLICT,
                                f"cannot redo create_strategy initial allocation: {acc} is not ACTIVE",
                                data={"reason": "account_not_active_shared", "account_id": acc},
                            )
                        acct_day = str(a_row["account_day"])
                        uow.execute(
                            "UPDATE alloc_accounts SET members_version = members_version + 1 "
                            "WHERE account_id = ? AND state = 'ACTIVE'",
                            (acc,),
                        )
                        uow.execute(
                            "INSERT INTO alloc_owners("
                            "account_id, owner, state, trade_suspended, cash_e4, version, updated_us) "
                            "VALUES(?, ?, 'ACTIVE', 0, 0, 0, ?)",
                            (acc, sid, now_us),
                        )
                        cash_e4 = int(alloc_d.get("cash_e4", 0))
                        if cash_e4 > 0:
                            uow.execute(
                                "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, "
                                "updated_us = ? WHERE account_id = ? AND owner = ?",
                                (cash_e4, now_us, acc, sid),
                            )
                            uow.execute(
                                "INSERT INTO alloc_journal("
                                "account_id, owner, trading_day, kind, symbol, cash_delta_e4, "
                                "request_id, actor, note, ts_us) "
                                "VALUES(?, ?, ?, 'ADJUST', NULL, ?, ?, ?, ?, ?)",
                                (acc, sid, acct_day, cash_e4, req_id, actor, note or "restore_redo", now_us),
                            )
                        phys_snap_r = self.cache.build_physical_snapshot(acc) if self.cache is not None else None
                        phys_pos_r = phys_snap_r.positions if phys_snap_r is not None else {}
                        for h_d in alloc_d.get("holdings") or []:
                            if not isinstance(h_d, dict):
                                continue
                            sym = str(h_d.get("symbol") or "").strip().upper()
                            hq = int(h_d.get("qty", 0))
                            hs = int(h_d.get("sellable_qty", hq))
                            if not sym or hq <= 0:
                                continue
                            hc = h_d.get("cost_e4")
                            if hc is None and sym in phys_pos_r:
                                cp = getattr(phys_pos_r[sym], "cost_price_e4", None)
                                hc = (int(cp) * hq) if (isinstance(cp, int) and cp >= 0) else 0
                            eff_cost = int(hc) if hc is not None else 0
                            uow.execute(
                                "INSERT INTO alloc_pos("
                                "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                                "VALUES(?, ?, ?, ?, ?, ?, 0, ?) "
                                "ON CONFLICT(account_id, owner, symbol) DO UPDATE SET "
                                "total_qty = total_qty + excluded.total_qty, "
                                "sellable_qty = sellable_qty + excluded.sellable_qty, "
                                "cost_e4 = cost_e4 + excluded.cost_e4, updated_us = excluded.updated_us",
                                (acc, sid, sym, hq, hs, eff_cost, now_us),
                            )
                            uow.execute(
                                "INSERT INTO alloc_journal("
                                "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, "
                                "cost_delta_e4, request_id, actor, note, ts_us) "
                                "VALUES(?, ?, ?, 'ADJUST', ?, ?, ?, ?, ?, ?, ?, ?)",
                                (
                                    acc,
                                    sid,
                                    acct_day,
                                    sym,
                                    hq,
                                    hs,
                                    eff_cost,
                                    req_id,
                                    actor,
                                    note or "restore_redo",
                                    now_us,
                                ),
                            )
                            uow.execute(
                                "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                                "WHERE account_id = ? AND owner = ?",
                                (now_us, acc, sid),
                            )
                # Append PARTICIPANT & CREDENTIAL items in the SAME UoW (§5.3)!
                max_p = int(
                    uow.execute(
                        "SELECT COALESCE(MAX(ord), 0) FROM restore_items WHERE batch_id = ? AND kind = 'PARTICIPANT'",
                        (pending,),
                    ).fetchone()[0]
                )
                uow.execute(
                    "INSERT OR IGNORE INTO restore_items("
                    "batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                    "VALUES(?, 'PARTICIPANT', ?, ?, 'OPEN', ?, ?)",
                    (pending, sid, max_p + 1, canonical_json({"sid": sid, "kind": rev_cfg.kind}), now_us),
                )
                if rev_cfg.kind in ("external_host", "unmanaged_sdk"):
                    max_c = int(
                        uow.execute(
                            "SELECT COALESCE(MAX(ord), 0) FROM restore_items "
                            "WHERE batch_id = ? AND kind = 'CREDENTIAL'",
                            (pending,),
                        ).fetchone()[0]
                    )
                    uow.execute(
                        "INSERT OR IGNORE INTO restore_items("
                        "batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                        "VALUES(?, 'CREDENTIAL', ?, ?, 'OPEN', ?, ?)",
                        (
                            pending,
                            sid,
                            max_c + 1,
                            canonical_json({"sid": sid, "kind": rev_cfg.kind}),
                            now_us,
                        ),
                    )
                self.strategy_registry.stage_publish(uow)
            elif op == "save_config_revision":
                sid = str(params["sid"])
                rev = int(params["rev"])
                s_row = uow.execute(
                    "SELECT current_rev FROM strategy_configs WHERE sid = ?", (sid,)
                ).fetchone()
                if s_row is None or int(s_row[0]) + 1 != rev:
                    raise GatewayError(
                        E_CONFLICT,
                        f"redo config rev {rev} != current_rev + 1; manual reconciliation required",
                        data={"reason": "rev_sequence_gap"},
                    )
                cfg_obj = params["config"]
                rev_cfg = StrategyRevConfig.from_json(
                    canonical_json(cfg_obj) if isinstance(cfg_obj, dict) else str(cfg_obj)
                )
                uow.execute(
                    "INSERT INTO strategy_config_revs("
                    "sid, rev, kind, config_json, request_id, actor, note, created_us) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                    (sid, rev, rev_cfg.kind, rev_cfg.to_json(), req_id, actor, "restore_redo", now_us),
                )
                uow.execute(
                    "UPDATE strategy_configs SET current_rev = ?, updated_us = ? WHERE sid = ?",
                    (rev, now_us, sid),
                )
                self.strategy_registry.stage_publish(uow)
            elif op == "update_limits":
                sid = str(params["sid"])
                uow.execute(
                    "UPDATE strategy_limits SET max_daily_buy_notional_e4 = ?, max_open_orders = ?, "
                    "max_consecutive_rejects = ?, version = version + 1, actor = ?, updated_us = ? WHERE sid = ?",
                    (
                        params.get("max_daily_buy_notional_e4"),
                        params.get("max_open_orders"),
                        params.get("max_consecutive_rejects"),
                        actor,
                        now_us,
                        sid,
                    ),
                )
                self.strategy_registry.stage_publish(uow)
            elif op == "update_auto_restore":
                sid = str(params["sid"])
                uow.execute(
                    "UPDATE strategy_configs SET auto_restore = ?, auto_restore_version = auto_restore_version + 1, "
                    "updated_us = ? WHERE sid = ?",
                    (1 if params.get("auto_restore") else 0, now_us, sid),
                )
                self.strategy_registry.stage_publish(uow)
            else:
                # Non-automatically-replayable ops require explicit operator handling (or SKIP/DISCARD)
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"operation {op!r} cannot be auto-redone; apply manually and DISCARD this item",
                    data={"reason": "manual_redo_required", "op": op},
                )

            uow.execute(
                "INSERT INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
                "VALUES(?, ?, ?, ?, ?, ?)",
                (req_id, op, _params_sha256(params), canonical_json(redo_result), actor, now_us),
            )
            uow.execute(
                "UPDATE restore_items SET state = 'REDONE', actor = ?, note = ?, updated_us = ? "
                "WHERE batch_id = ? AND kind = 'OP' AND item_key = ? AND state = 'OPEN'",
                (actor, note, now_us, pending, req_id),
            )
            self.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="RESTORE_OP_REDO",
                target=req_id,
                detail={"batch_id": pending, "op": op, "note": note, "result": redo_result},
            )
            _ = cur_target
        return {"id": f"OP:{req_id}", "state": "REDONE", "batch_id": pending, "result": redo_result}

    def _redo_delegated_op(
        self,
        pending: str,
        req_id: str,
        op: str,
        params: dict[str, Any],
        *,
        detail: dict[str, Any] | None = None,
        actor: str,
        note: str | None,
        now_us: int,
    ) -> dict[str, Any]:
        """N2: Replay transfer, adjust, corp-action, unfreeze, rollback, archive, and alloc lifecycle ops."""
        existing = self.db.conn.execute(
            "SELECT 1 FROM alloc_requests WHERE request_id = ?", (req_id,)
        ).fetchone()
        redo_result: dict[str, Any] = {"op": op, "redone": True}
        if existing is None:
            reg = self.strategy_registry
            alloc = self.allocation
            acc = str(params.get("account_id") or "")
            phys_snap = self.cache.build_physical_snapshot(acc) if (self.cache is not None and acc) else None
            credit_snap = self.cache.build_credit_read_snapshot(acc) if (self.cache is not None and acc) else None

            if op == "TRANSFER_CASH":
                redo_result = alloc.transfer_cash(
                    acc,
                    from_owner=str(params["from_owner"]),
                    to_owner=str(params["to_owner"]),
                    amount_e4=int(params["amount_e4"]),
                    request_id=req_id,
                    actor=actor,
                    snap=phys_snap,
                    credit_snap=credit_snap,
                    note=params.get("note"),
                    has_orphans=False,
                    has_unproven_cash=False,
                    now_us=now_us,
                )
            elif op == "TRANSFER_POS":
                redo_result = alloc.transfer_position(
                    acc,
                    symbol=str(params["symbol"]),
                    from_owner=str(params["from_owner"]),
                    to_owner=str(params["to_owner"]),
                    sellable_qty=int(params["sellable_qty"]),
                    locked_qty=int(params.get("locked_qty", 0)),
                    request_id=req_id,
                    actor=actor,
                    snap=phys_snap,
                    cost_e4=int(params["cost_e4"]) if params.get("cost_e4") is not None else None,
                    note=params.get("note"),
                    has_open_orders=False,
                    now_us=now_us,
                )
            elif op == "ADJUST":
                redo_result = alloc.adjust_ledger(
                    acc,
                    owner=str(params["owner"]),
                    symbol=str(params["symbol"]) if params.get("symbol") else None,
                    cash_delta_e4=int(params.get("cash_delta_e4", 0)),
                    debt_delta_e4=int(params.get("debt_delta_e4", 0)),
                    qty_delta=int(params.get("qty_delta", 0)),
                    sellable_delta=int(params.get("sellable_delta", 0)),
                    cost_delta_e4=int(params.get("cost_delta_e4", 0)),
                    request_id=req_id,
                    actor=actor,
                    note=str(params.get("note") or note or "restore_redo"),
                    snap=phys_snap,
                    credit_snap=credit_snap,
                    has_open_orders=False,
                    now_us=now_us,
                )
            elif op == "CORP_ACTION":
                redo_result = alloc.apply_corp_action(
                    acc,
                    symbol=str(params["symbol"]),
                    record_day=str(params["record_day"]),
                    bonus_num=int(params.get("bonus_num", 0)),
                    bonus_den=int(params.get("bonus_den", 1)),
                    dividend_e4_per_share=int(params.get("dividend_e4_per_share", 0)),
                    request_id=req_id,
                    actor=actor,
                    note=str(params.get("note") or "restore_redo"),
                    now_us=now_us,
                )
            elif op == "UNFREEZE":
                redo_result = {"account_id": acc, "unfrozen": True, "deprecated": True}
            elif op == "rollback_revision":
                sid = str(params["sid"])
                snap = reg.generation.strategies.get(sid)
                exp_rev = int(params.get("expected_config_rev", snap.current_rev if snap is not None else 0))
                new_rev = reg.rollback_revision(
                    sid,
                    from_rev=int(params["from_rev"]),
                    expected_config_rev=exp_rev,
                    request_id=req_id,
                    actor=actor,
                    note=note or "restore_redo",
                )
                redo_result = {"sid": sid, "current_rev": new_rev}
            elif op == "update_account_fees":
                fee_snap = reg.update_account_fees(
                    acc,
                    tiers=dict(params.get("tiers") or {}),
                    expected_rev=int(params["expected_rev"]),
                    request_id=req_id,
                    actor=actor,
                    note="restore_redo",
                )
                redo_result = {"account_id": acc, "rev": fee_snap.rev, "source": fee_snap.source}
            elif op == "update_alloc_config":
                aa = reg.generation.alloc_accounts.get(acc)
                exp_crev = int(params.get("expected_alloc_config_rev", aa.config_rev if aa is not None else 0))
                cfg_obj = _journaled_alloc_config(params.get("alloc_cfg"))
                raw_fv = params.get("fee_ver")
                fv_opt = int(raw_fv) if raw_fv is not None else None
                new_crev = reg.update_alloc_config(
                    acc,
                    cfg_obj,
                    fee_ver=fv_opt,
                    expected_alloc_config_rev=exp_crev,
                    request_id=req_id,
                    actor=actor,
                    note="restore_redo",
                )
                redo_result = {"account_id": acc, "config_rev": new_crev}
            elif op == "alloc_enable":
                cfg_obj = _journaled_alloc_config(params.get("config"))
                raw_en_fv = params.get("fee_ver")
                fv_en = int(raw_en_fv) if raw_en_fv is not None else None
                aa_res = reg.enable_allocation(
                    acc,
                    owners=[str(s) for s in (params.get("owners") or [])],
                    alloc_cfg=cfg_obj,
                    fee_ver=fv_en,
                    account_day=str(params.get("account_day") or self._clock.trading_day()),
                    request_id=req_id,
                    actor=actor,
                    note="restore_redo",
                )
                redo_result = {"account_id": acc, "state": aa_res.state}
            elif op == "alloc_disable":
                aa = reg.generation.alloc_accounts.get(acc)
                mv = aa.members_version if aa is not None else int(params.get("expected_members_version", 1))
                new_mv = reg.disable_allocation(
                    acc,
                    expected_members_version=mv,
                    confirm_traders=[str(s) for s in (params.get("confirm_traders") or [])],
                    request_id=req_id,
                    actor=actor,
                )
                redo_result = {"account_id": acc, "state": "DISABLED", "members_version": new_mv}
            elif op == "alloc_cancel_enable":
                aa = reg.generation.alloc_accounts.get(acc)
                mv = aa.members_version if aa is not None else int(params.get("expected_members_version", 1))
                aa_res = reg.cancel_enable_allocation(acc, expected_members_version=mv, request_id=req_id, actor=actor)
                redo_result = {"account_id": acc, "state": aa_res.state}
            elif op == "alloc_add_owner":
                aa = reg.generation.alloc_accounts.get(acc)
                mv = aa.members_version if aa is not None else int(params.get("expected_members_version", 1))
                new_mv = reg.add_alloc_owner(
                    acc, str(params["sid"]), expected_members_version=mv, request_id=req_id, actor=actor
                )
                redo_result = {"account_id": acc, "sid": str(params["sid"]), "members_version": new_mv}
            elif op == "alloc_retire_owner":
                aa = reg.generation.alloc_accounts.get(acc)
                mv = aa.members_version if aa is not None else int(params.get("expected_members_version", 1))
                sid = str(params["sid"])
                owner_guard: int | None = None
                if params.get("reclaim_owner_version") is not None:
                    owner_guard = reg.owner_exit_versions(sid, acc).get(acc)
                    if owner_guard is None:
                        raise GatewayError(
                            E_CONFLICT,
                            f"owner {sid} is not an ACTIVE owner of {acc}",
                            data={"reason": "not_active_owner", "account_id": acc},
                        )
                new_mv = reg.retire_alloc_owner(
                    acc,
                    sid,
                    expected_members_version=mv,
                    request_id=req_id,
                    actor=actor,
                    reclaim_owner_version=owner_guard,
                )
                redo_result = {"account_id": acc, "sid": sid, "members_version": new_mv}
                if owner_guard is not None:
                    redo_result["reclaimed"] = self._committed_reclaim(req_id)
            elif op == "alloc_reactivate_owner":
                aa = reg.generation.alloc_accounts.get(acc)
                mv = aa.members_version if aa is not None else int(params.get("expected_members_version", 1))
                new_mv = reg.reactivate_alloc_owner(
                    acc, str(params["sid"]), expected_members_version=mv, request_id=req_id, actor=actor
                )
                redo_result = {"account_id": acc, "sid": str(params["sid"]), "members_version": new_mv}
            elif op == "archive_strategy":
                sid = str(params["sid"])
                snap = reg.generation.strategies.get(sid)
                exp_arev = snap.desired.action_rev if snap is not None else int(params.get("expected_rev", 0))
                authorized = params.get("reclaim_owner_versions")
                owner_guards: dict[str, int] | None = None
                if authorized is not None:
                    # Reclaim today's balances, but never on an account the operator did not authorize.
                    owner_guards = reg.owner_exit_versions(sid)
                    if not set(owner_guards) <= set(authorized):
                        raise GatewayError(
                            E_CONFLICT,
                            f"strategy {sid} owns shared accounts outside the journaled archive authorization",
                            data={
                                "reason": "reclaim_accounts_mismatch",
                                "expected": sorted(authorized),
                                "actual": sorted(owner_guards),
                            },
                        )
                reg.archive_strategy(
                    sid,
                    expected_rev=exp_arev,
                    expected_run_id=None,
                    actor=actor,
                    request_id=req_id,
                    reclaim_owner_versions=owner_guards,
                )
                redo_result = {"sid": sid, "state": "ARCHIVED"}
                if owner_guards is not None:
                    redo_result["reclaimed"] = self._committed_reclaim(req_id)
            elif op == "unarchive_strategy":
                sid = str(params["sid"])
                reg.unarchive_strategy(sid, request_id=req_id, actor=actor)
                redo_result = {"sid": sid, "state": "ACTIVE"}
            elif op == "cancel_config_switch":
                sid = str(params["sid"])
                snap = reg.generation.strategies.get(sid)
                if snap is not None and snap.desired.action == "switch_wait":
                    reg.cancel_config_switch(
                        sid,
                        expected_action_rev=snap.desired.action_rev,
                        expected_run_id=snap.desired.run_id,
                        actor=actor,
                        request_id=req_id,
                    )
                redo_result = {"sid": sid, "action": "none"}
            elif op == "create_fee_schedule":
                raw_name = params.get("name")
                fs = reg.get_or_create_fee_schedule(
                    commission_ppm=int(params.get("commission_ppm", 250)),
                    min_commission_e4=int(params.get("min_commission_e4", 50_000)),
                    stamp_duty_ppm=int(params.get("stamp_duty_ppm", 500)),
                    transfer_fee_ppm=int(params.get("transfer_fee_ppm", 10)),
                    name=raw_name if isinstance(raw_name, str) else None,
                    request_id=req_id,
                    actor=actor,
                )
                # N1: verify REDO produced the exact journaled fee_ver (never silently run another rate!)
                raw_res = (detail or {}).get("result")
                expected_fv = raw_res.get("fee_ver") if isinstance(raw_res, dict) else None
                if expected_fv is not None and fs.fee_ver != int(expected_fv):
                    raise GatewayError(
                        E_CONFLICT,
                        f"fee_schedule REDO produced fee_ver={fs.fee_ver}, expected journaled fee_ver={expected_fv}",
                        data={
                            "reason": "fee_ver_mismatch",
                            "expected_fee_ver": int(expected_fv),
                            "actual_fee_ver": fs.fee_ver,
                        },
                    )
                redo_result = {"fee_ver": fs.fee_ver, "name": fs.name, "params": fs.params_dict()}

        audit_detail: dict[str, Any] = {"batch_id": pending, "op": op, "note": note, "result": redo_result}
        if "reclaimed" in redo_result:
            raw_result = (detail or {}).get("result")
            journaled = raw_result.get("reclaimed") if isinstance(raw_result, dict) else None
            if journaled is None or _reclaim_facts(journaled) != _reclaim_facts(redo_result["reclaimed"]):
                audit_detail["journaled_reclaimed"] = journaled

        with UnitOfWork(self.db) as uow:
            self._reverify_batch_in_uow(uow, pending)
            uow.execute(
                "UPDATE restore_items SET state = 'REDONE', actor = ?, note = ?, updated_us = ? "
                "WHERE batch_id = ? AND kind = 'OP' AND item_key = ? AND state = 'OPEN'",
                (actor, note, now_us, pending, req_id),
            )
            self.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="RESTORE_OP_REDO",
                target=req_id,
                detail=audit_detail,
            )
        return {"id": f"OP:{req_id}", "state": "REDONE", "batch_id": pending, "result": redo_result}

    def _committed_reclaim(self, req_id: str) -> Any:
        row = self.db.conn.execute(
            "SELECT result_json FROM alloc_requests WHERE request_id = ?", (req_id,)
        ).fetchone()
        return json.loads(str(row[0])).get("reclaimed")

    # ------------------------------------------------------------------ Resolve intent_checks (§5.3 step 4)

    def resolve_intent(
        self,
        sid: str,
        client_order_id: str,
        *,
        state: str,
        actor: str,
        note: str | None = None,
    ) -> dict[str, Any]:
        st = state.strip().upper()
        if st not in ("NOT_SENT", "ACCOUNTED"):
            raise GatewayError(
                E_INVALID_PARAM,
                "intent resolution state must be NOT_SENT or ACCOUNTED",
                data={"field": "state"},
            )
        now_us = self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE intent_checks SET state = ?, actor = ?, note = ?, resolved_us = ? "
                "WHERE strategy_id = ? AND client_order_id = ?",
                (st, actor, note, now_us, sid, client_order_id),
            )
            if cur.rowcount != 1:
                raise GatewayError(E_NOT_FOUND, f"intent_check ({sid}, {client_order_id}) not found")
            self.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="RESTORE_INTENT_RESOLVE",
                target=f"{sid}:{client_order_id}",
                detail={"state": st, "note": note},
            )
        return {"strategy_id": sid, "client_order_id": client_order_id, "state": st}

    # ------------------------------------------------------------------ Acknowledge historical ORPHAN (B9 R2 N4)

    def acknowledge_orphan(
        self,
        account_id: str,
        broker_trade_id: str,
        *,
        resolution: Literal["EXTERNAL", "ADJUSTED"] = "EXTERNAL",
        actor: str,
        note: str,
    ) -> dict[str, Any]:
        """Explicitly acknowledge/resolve an ORPHAN trade with an audit record during an active restore batch (N2)."""
        if self.db.safe_mode:
            raise GatewayError(E_CONFLICT, "gateway is in SAFE_MODE", data={"reason": "safe_mode"})
        # N2: require an active restore batch so live unlinked fills are never prematurely marked EXTERNAL!
        self._require_batch_ready()
        if resolution not in ("EXTERNAL", "ADJUSTED"):
            raise GatewayError(
                E_INVALID_PARAM,
                "resolution must be EXTERNAL or ADJUSTED",
                data={"field": "resolution"},
            )
        if not note.strip():
            raise GatewayError(
                E_INVALID_PARAM,
                "note is required to acknowledge an ORPHAN trade",
                data={"field": "note"},
            )
        now_us = self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE trades SET link_state = 'EXTERNAL' "
                "WHERE account_id = ? AND broker_trade_id = ? AND link_state = 'ORPHAN'",
                (account_id, broker_trade_id),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_NOT_FOUND,
                    f"unresolved ORPHAN trade ({account_id}, {broker_trade_id}) not found",
                )
            self.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="RESTORE_ORPHAN_ACK",
                target=f"{account_id}:{broker_trade_id}",
                detail={"resolution": resolution, "note": note.strip()},
            )
        return {
            "account_id": account_id,
            "broker_trade_id": broker_trade_id,
            "link_state": "EXTERNAL",
            "resolution": resolution,
        }

    # ------------------------------------------------------------------ Unlock (R3 rule ① atomic apply!)

    def unlock(
        self,
        *,
        confirm: str,
        actor: str,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        """Release restore lock when all checklist items pass, applying final ``meta.restore_target_global`` (R3 ①)."""
        if self.db.safe_mode:
            raise GatewayError(E_CONFLICT, "gateway is in SAFE_MODE", data={"reason": "safe_mode"})
        if confirm != RESTORE_CONFIRM_PHRASE:
            raise GatewayError(
                E_INVALID_PARAM,
                f"confirm must equal {RESTORE_CONFIRM_PHRASE!r}",
                data={"field": "confirm"},
            )
        pending, _target_obj = self._require_batch_ready(expected_batch_id=batch_id)

        # Checklist gate 1a: every configured account MUST have completed full reconciliation since boot (B9-04)
        reconciled = self.reconciler.reconciled_accounts if self.reconciler is not None else frozenset()
        unreconciled = sorted(self._configured_accounts - reconciled)
        if unreconciled:
            raise GatewayError(
                E_CONFLICT,
                f"accounts not yet reconciled since boot: {unreconciled}",
                data={"reason": "accounts_unreconciled", "accounts": unreconciled},
            )

        # Checklist gate 1b: 5-check allocation self-audit MUST pass
        audit_rep = self.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        if not audit_rep.ok:
            raise GatewayError(
                E_CONFLICT,
                "allocation 5-check self-audit failed; cannot unlock restore",
                data={"reason": "self_audit_failed", "errors": list(audit_rep.failures)},
            )

        now_us = self._clock.now_us()
        with UnitOfWork(self.db) as uow:
            target = self._reverify_batch_in_uow(uow, pending)

            # Checklist gate 2: zero unresolved ORPHAN trades (B9-04)
            orphan_cnt = int(
                uow.execute("SELECT COUNT(*) FROM trades WHERE link_state = 'ORPHAN'").fetchone()[0]
            )
            if orphan_cnt > 0:
                raise GatewayError(
                    E_CONFLICT,
                    f"{orphan_cnt} unresolved ORPHAN trade(s) remain",
                    data={"reason": "unresolved_orphans", "count": orphan_cnt},
                )

            # Checklist gate 2: zero OPEN restore_items
            open_cnt = int(
                uow.execute(
                    "SELECT COUNT(*) FROM restore_items WHERE batch_id = ? AND state = 'OPEN'",
                    (pending,),
                ).fetchone()[0]
            )
            if open_cnt > 0:
                raise GatewayError(
                    E_CONFLICT,
                    f"{open_cnt} restore checklist items are still OPEN",
                    data={"reason": "open_restore_items", "count": open_cnt},
                )

            # Checklist gate 3: zero OPEN intent_checks
            open_intents = int(
                uow.execute("SELECT COUNT(*) FROM intent_checks WHERE state = 'OPEN'").fetchone()[0]
            )
            if open_intents > 0:
                raise GatewayError(
                    E_CONFLICT,
                    f"{open_intents} unresolved intent_checks remain OPEN",
                    data={"reason": "open_intent_checks", "count": open_intents},
                )

            # Apply DEFERRED strategy pauses (§5.3 step 5 & 6)
            deferred_rows = uow.execute(
                "SELECT DISTINCT item_key FROM restore_items "
                "WHERE batch_id = ? AND kind IN ('PARTICIPANT', 'CREDENTIAL') AND state = 'DEFERRED'",
                (pending,),
            ).fetchall()
            deferred_sids = [str(r[0]) for r in deferred_rows]
            for d_sid in deferred_sids:
                self.risk.set_switch(
                    uow,
                    scope="STRATEGY",
                    scope_id=d_sid,
                    paused=True,
                    reason="RESTORE_DEFERRED",
                    actor=actor,
                )

            # MANDATORY R3 sign-off rule ①: apply FINAL restore_target_global (NEVER old restore_prev_global!)
            final_paused = bool(target.get("paused", False))
            final_reason = target.get("reason") if final_paused else None
            final_actor = str(target.get("actor") or actor)
            self.risk.set_switch(
                uow,
                scope="GLOBAL",
                scope_id="*",
                paused=final_paused,
                reason=final_reason,
                actor=final_actor,
            )

            # Clear restore lock metadata atomically in the SAME UoW
            uow.execute(
                "DELETE FROM meta WHERE key IN "
                "('restore_pending', 'restore_prev_global', 'restore_target_global')"
            )
            self.repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="RESTORE_UNLOCK",
                target=pending,
                detail={
                    "batch_id": pending,
                    "final_global_paused": final_paused,
                    "final_global_reason": final_reason,
                    "deferred_strategies": deferred_sids,
                },
            )
            uow.after_commit_state(self.risk.load_switches_from_db)

        if self._on_unlocked is not None:
            try:
                self._on_unlocked()
            except Exception:
                log.exception("post-unlock hook failed")

        return {
            "unlocked": True,
            "batch_id": pending,
            "global_paused": final_paused,
            "global_reason": final_reason,
            "deferred_strategies": deferred_sids,
        }


__all__ = ["AllocConfig", "RestoreManager"]
