"""Out-of-DB append-only operational journal (``ops-journal.jsonl``, POSIX 0600, §5.3, B4).

Manual operational writes follow the 5-step flow:
1. ``write_intent`` BEFORE opening the SQLite ``UnitOfWork`` (flushed + fsynced; write failure refuses op);
2. ``write_outcome(..., phase="committed" | "aborted")`` after commit/rollback.

Automatic system events (e.g. reject-storm auto-pause inside a broker-fact UoW) use the documented
automatic-path exception: the business UoW persists ``alloc_requests`` + ``audit_log`` and calls
``write_auto_committed`` in ``after_commit_io`` (logging CRITICAL on I/O failure without rolling back
broker facts; reconciled from ``audit_log`` / ``alloc_requests`` on next normal boot).
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.strategy_registry import canonical_json
from qmt_gateway.storage.fs_perms import check_dir_permissions, ensure_private_dir, tighten_file_permissions

log = logging.getLogger("qmt_gateway.core.ops_journal")

JournalPhase = Literal["intent", "committed", "aborted"]


class OpsJournalError(RuntimeError):
    """Raised when an operational journal intent cannot be durably written/fsynced."""


class OpsJournal:
    """Append-only JSONL operational journal stored outside SQLite (typically in ``backup_dir``)."""

    def __init__(
        self,
        path: str | Path,
        *,
        clock: Clock | None = None,
        alerts: AlertSink | None = None,
    ) -> None:
        self.path = Path(path)
        self._clock = clock or SystemClock()
        self._alerts = alerts

    def _append_line(self, record: Mapping[str, Any]) -> None:
        line = (canonical_json(dict(record)) + "\n").encode("utf-8")
        try:
            ensure_private_dir(self.path.parent)
            warn = check_dir_permissions(self.path.parent)
            if warn is not None:
                log.warning("%s", warn)
            flags = os.O_RDWR | os.O_CREAT | os.O_APPEND
            if sys.platform == "win32":
                flags |= os.O_BINARY
            fd = os.open(self.path, flags, 0o600)
            try:
                payload = line
                if os.fstat(fd).st_size > 0:
                    os.lseek(fd, -1, os.SEEK_END)
                    if os.read(fd, 1) != b"\n":
                        payload = b"\n" + line
                view = memoryview(payload)
                written = 0
                while written < len(payload):
                    n = os.write(fd, view[written:])
                    if n <= 0:
                        raise OSError("short write to ops-journal.jsonl")
                    written += n
                os.fsync(fd)
            finally:
                os.close(fd)
            tighten_file_permissions(self.path, strict=False)
        except OSError as exc:
            raise OpsJournalError(f"failed to append ops journal {self.path.name}: {exc}") from exc

    def write_intent(
        self,
        *,
        request_id: str,
        op: str,
        actor: str,
        params: Mapping[str, Any],
        ts_us: int | None = None,
    ) -> None:
        """Append ``phase='intent'`` and fsync BEFORE opening the DB transaction (failure refuses manual op)."""
        self._append_line(
            {
                "phase": "intent",
                "request_id": request_id,
                "op": op,
                "actor": actor,
                "params": dict(params),
                "ts_us": ts_us if ts_us is not None else self._clock.now_us(),
            }
        )

    def write_outcome(
        self,
        *,
        request_id: str,
        op: str,
        phase: Literal["committed", "aborted"],
        actor: str,
        result: Mapping[str, Any] | None = None,
        error: str | None = None,
        ts_us: int | None = None,
    ) -> None:
        """Append ``phase='committed'`` or ``'aborted'`` after UoW completes."""
        rec: dict[str, Any] = {
            "phase": phase,
            "request_id": request_id,
            "op": op,
            "actor": actor,
            "ts_us": ts_us if ts_us is not None else self._clock.now_us(),
        }
        if result is not None:
            rec["result"] = dict(result)
        if error is not None:
            rec["error"] = error
        self._append_line(rec)

    def write_auto_committed(
        self,
        *,
        request_id: str,
        op: str,
        actor: str,
        result: Mapping[str, Any],
        params: Mapping[str, Any] | None = None,
        ts_us: int | None = None,
    ) -> bool:
        """Automatic-path exception (§5.3): called in ``after_commit_io``; never raises into business UoW."""
        rec: dict[str, Any] = {
            "phase": "committed",
            "auto": True,
            "request_id": request_id,
            "op": op,
            "actor": actor,
            "result": dict(result),
            "ts_us": ts_us if ts_us is not None else self._clock.now_us(),
        }
        if params is not None:
            rec["params"] = dict(params)
        try:
            self._append_line(rec)
            return True
        except OpsJournalError:
            log.critical("automatic ops-journal write failed for request_id=%s op=%s", request_id, op, exc_info=True)
            return False

    def read_entries(self, *, emit_alerts: bool = False) -> list[dict[str, Any]]:
        if not self.path.is_file():
            return []
        try:
            raw_bytes = self.path.read_bytes()
        except OSError as exc:
            log.error("failed to read ops journal %s: %s", self.path.name, exc)
            if emit_alerts and self._alerts is not None:
                self._alerts.emit(
                    "OPS_JOURNAL_READ_ERROR",
                    level="ERROR",
                    msg=f"failed to read ops journal {self.path.name}: {exc}",
                    data={"path": str(self.path)},
                )
            return []
        raw_lines = raw_bytes.splitlines()
        total = len(raw_lines)
        entries: list[dict[str, Any]] = []
        for idx, raw_line in enumerate(raw_lines, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                obj = json.loads(stripped.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                is_tail = idx == total
                log.error(
                    "ignoring corrupt ops-journal line %d/%d in %s: %s",
                    idx,
                    total,
                    self.path.name,
                    exc,
                )
                if emit_alerts and self._alerts is not None:
                    self._alerts.emit(
                        "OPS_JOURNAL_CORRUPT_LINE",
                        level="ERROR",
                        msg=f"ops journal {self.path.name} has corrupt line {idx}/{total} (tolerated)",
                        data={"path": str(self.path), "line": idx, "total_lines": total, "is_tail": is_tail},
                    )
                continue
            if isinstance(obj, dict):
                entries.append(obj)
            else:
                log.error("ignoring non-object ops-journal line %d/%d in %s", idx, total, self.path.name)
                if emit_alerts and self._alerts is not None:
                    self._alerts.emit(
                        "OPS_JOURNAL_CORRUPT_LINE",
                        level="ERROR",
                        msg=f"ops journal {self.path.name} has non-object line {idx}/{total} (tolerated)",
                        data={"path": str(self.path), "line": idx, "total_lines": total, "is_tail": idx == total},
                    )
        return entries

    def reconcile_unresolved_intents(self, conn: sqlite3.Connection) -> int:
        """On normal startup (no ``meta.restore_pending``):
        1. Backfill outcomes for dangling ``intent`` lines;
        2. Backfill missing automatic system events (e.g. ``AUTO_PAUSE_BREAKER``) from DB (§5.3).
        Never aborts Gateway boot on torn/corrupt journal lines or transient I/O errors.
        """
        pending_row = conn.execute("SELECT value FROM meta WHERE key = 'restore_pending'").fetchone()
        if pending_row is not None:
            return 0  # Under restore lock, leave unresolved intents for operator verification

        entries = self.read_entries(emit_alerts=True)
        intents: dict[str, dict[str, Any]] = {}
        resolved: set[str] = set()
        for e in entries:
            rid = str(e.get("request_id", ""))
            phase = str(e.get("phase", ""))
            if not rid:
                continue
            if phase == "intent":
                intents[rid] = e
            elif phase in ("committed", "aborted"):
                resolved.add(rid)

        reconciled = 0
        for rid, intent in intents.items():
            if rid in resolved:
                continue
            row = conn.execute("SELECT result_json FROM alloc_requests WHERE request_id = ?", (rid,)).fetchone()
            op = str(intent.get("op", ""))
            actor = str(intent.get("actor", "system:reconcile"))
            try:
                if row is not None:
                    res_obj = json.loads(str(row[0]))
                    self.write_outcome(
                        request_id=rid,
                        op=op,
                        phase="committed",
                        actor=actor,
                        result=res_obj if isinstance(res_obj, dict) else {"raw": res_obj},
                    )
                else:
                    self.write_outcome(
                        request_id=rid,
                        op=op,
                        phase="aborted",
                        actor=actor,
                        error="reconciled_missing_from_db",
                    )
                resolved.add(rid)
                reconciled += 1
            except OpsJournalError:
                log.critical("failed to reconcile ops-journal intent request_id=%s", rid, exc_info=True)
                if self._alerts is not None:
                    self._alerts.emit(
                        "OPS_JOURNAL_WRITE_FAILED",
                        level="CRITICAL",
                        msg=f"failed to reconcile ops-journal intent {rid}",
                        data={"request_id": rid, "op": op},
                    )

        # §5.3 automatic-path backfill: persist missing AUTO_* events from alloc_requests
        covered_breaker_keys: set[tuple[int, str]] = set()
        auto_rows = conn.execute(
            "SELECT request_id, op, result_json, actor, ts_us "
            "FROM alloc_requests WHERE op LIKE 'AUTO_%' ORDER BY ts_us ASC, request_id ASC"
        ).fetchall()
        for arow in auto_rows:
            rid = str(arow[0])
            op = str(arow[1])
            raw_res = str(arow[2])
            actor = str(arow[3])
            ts_us = int(arow[4])
            try:
                parsed = json.loads(raw_res)
                res_dict: dict[str, Any] = parsed if isinstance(parsed, dict) else {"raw": parsed}
            except json.JSONDecodeError:
                res_dict = {"raw": raw_res}
            if op == "AUTO_PAUSE_BREAKER" and "strategy_id" in res_dict:
                covered_breaker_keys.add((ts_us, str(res_dict["strategy_id"])))
            if rid in resolved:
                continue
            if self.write_auto_committed(
                request_id=rid,
                op=op,
                actor=actor,
                result=res_dict,
                ts_us=ts_us,
            ):
                resolved.add(rid)
                reconciled += 1

        # Fallback: backfill any audit_log STRATEGY_REJECT_STORM row lacking a matching alloc_requests row
        audit_rows = conn.execute(
            "SELECT id, ts_us, actor, target, detail_json "
            "FROM audit_log WHERE action = 'STRATEGY_REJECT_STORM' ORDER BY ts_us ASC, id ASC"
        ).fetchall()
        for au in audit_rows:
            aid = int(au[0])
            ts_us = int(au[1])
            actor = str(au[2])
            target = str(au[3] or "")
            raw_det = str(au[4] or "{}")
            sid = target.split(":", 1)[1] if target.startswith("STRATEGY:") else target
            if (ts_us, sid) in covered_breaker_keys:
                continue
            rid = f"auto-audit:{aid}"
            if rid in resolved:
                continue
            try:
                parsed = json.loads(raw_det)
                det_dict: dict[str, Any] = parsed if isinstance(parsed, dict) else {"raw": parsed}
            except json.JSONDecodeError:
                det_dict = {"raw": raw_det}
            if self.write_auto_committed(
                request_id=rid,
                op="AUTO_PAUSE_BREAKER",
                actor=actor,
                result=det_dict,
                ts_us=ts_us,
            ):
                resolved.add(rid)
                reconciled += 1

        return reconciled
