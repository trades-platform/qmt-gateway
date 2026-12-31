"""Background workers: their processes, when their tasks run, and what is reported about them.

Everything here runs on the gateway's event loop: ``tick()`` every 100 ms, events from the processes and calls from
the user. The state in memory leads; the database keeps what must survive a restart. Blocking work happens in threads:
processes and pipes in ``worker_pipe``, validating parameters in ``_run_tool``.

A failure of a worker, or of storing its records, never reaches trading: records use ``WorkerStore``'s own
transaction, and results that could not be stored are kept and written later.

A process the gateway ends is ``STOPPING`` until it is known to be gone; only then may the next one start.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial
from operator import methodcaller
from pathlib import Path
from typing import Any, Literal, NamedTuple, get_args

import msgspec

from qmt_gateway.clock import Clock
from qmt_gateway.config import (
    GatewayConfig,
    ResolvedWorkerRunner,
    is_windows_reserved_sid,
    normalize_strategy_id,
)
from qmt_gateway.constants import E_BUSY, E_CONFLICT, E_INVALID_PARAM, E_NOT_FOUND, E_SAFE_MODE
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.childproc import (
    POSIX_BASE_ENV_KEYS,
    WIN_BASE_ENV_KEYS,
    backoff_delay_s,
    kill_process_tree,
    note_crash,
    reap_process_group,
    spawn_process,
)
from qmt_gateway.core.log_reader import parse_day
from qmt_gateway.core.winjob import WindowsProcessJob
from qmt_gateway.core.worker_identity import (
    GatewayAccess,
    GatewayLogin,
    IdentityRefused,
    WorkerIdentities,
    declared_access,
)
from qmt_gateway.core.worker_logs import RunSpan, WorkerLogReader
from qmt_gateway.core.worker_pipe import MAX_DOWN_BYTES, Launcher, LaunchSpec, PipeLauncher, ProcEvents, WorkerLink
from qmt_gateway.core.worker_schedule import (
    CalendarLookup,
    Due,
    EodRule,
    Fire,
    Preview,
    Schedule,
    dump_rules,
    needs_calendar,
    parse_rules,
    summarize,
)
from qmt_gateway.core.worker_store import (
    RunSource,
    RunState,
    WorkerProcRow,
    WorkerRevRow,
    WorkerRow,
    WorkerRunRow,
    WorkerStore,
    WorkerTaskRow,
    WorkerTx,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor

log = logging.getLogger("qmt_gateway.core.worker_manager")

ProcState = Literal["STOPPED", "STARTING", "RUNNING", "UNHEALTHY", "STOPPING", "BACKOFF", "FAILED"]
AfterStop = Literal["stop", "restart", "recover"]
StartReason = Literal["user", "boot", "recover"]
_Op = Callable[[WorkerTx], Any]

MAX_WORKERS = 16
MAX_TASKS = 32
MAX_PARALLEL = 8
MAX_ENV_NAMES = 64
MAX_PARAMS_BYTES = 64 * 1024
MIN_SECRET_CHARS = 8

HEARTBEAT_LOST_S = 30.0
LOOP_BLOCKED_S = 60.0
UNHEALTHY_ALERT_S = 60.0
STDERR_CHECK_S = 60.0
START_WITHIN_S = 15.0
START_REPLY_S = 5.0
CANCEL_WAIT_S = 10.0
STORE_HOLD_S = 60.0
BOOT_SPACING_S = 1.0
TOOL_TIMEOUT_S = 15.0
_KILL_RETRY_S = 5.0
_REAP_WAIT_S = 3.0
_SCHED_PERIOD_S = 1.0
_CATCH_UP_GAP_US = 60_000_000

RUNS_KEPT_PER_TASK = 2000
_PRUNE_BATCH = 500
_PRUNE_PERIOD_S = 600.0
FAILED_ALERT_EVERY_US = 86_400_000_000

EXIT_CONFIG = 2
EXIT_LOCKED = 4
_OPEN_STATES: tuple[RunState, ...] = ("QUEUED", "RUNNING", "CANCELLING")
_US = 1_000_000

WORKER_ID_RE = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,60}")
ENTRY_RE = re.compile(r"workers\.[a-z][a-z0-9_]*:[A-Za-z][A-Za-z0-9_]*")
_ENV_REF_RE = re.compile(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")

# Why a run was interrupted, by why its process ended.
_INTERRUPTED_BY = {
    "user_stop": "service_stopped",
    "user_restart": "service_restarted",
    "gateway_stop": "gateway_stopped",
}
# Skips the user caused or already knows about from the service itself.
_QUIET_SKIPS = frozenset(
    {
        "superseded",
        "service_failed",
        "service_stopped",
        "rule_changed",
        "task_disabled",
        "sched_paused",
        "task_missing",
        "restored",
    }
)


# ---------------------------------------------------------------------- Stored configuration


class ServiceConfig(msgspec.Struct, frozen=True, kw_only=True):
    """``worker_revs.config_json``."""

    entry: str
    params: dict[str, Any] = {}
    env_passthrough: list[str] = []


class TaskSettings(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """What the user edits. ``retry_interval_s`` is unrelated to ``worker_runner.backoff_s`` of the process."""

    triggers: list[dict[str, Any]] = []
    timeout_s: int = 1800
    start_deadline_s: int = 600
    max_attempts: int = 1
    retry_interval_s: int = 60
    params: dict[str, Any] = {}


class TaskConfig(TaskSettings, frozen=True, kw_only=True):
    """``worker_tasks.config_json``: the settings and what the service code last declared."""

    title: str = ""
    missing: bool = False

    def settings(self) -> dict[str, Any]:
        return {k: v for k, v in msgspec.structs.asdict(self).items() if k in TaskSettings.__struct_fields__}


_SETTING_LIMITS = {
    "timeout_s": (10, 86_400),
    "start_deadline_s": (60, 86_400),
    "max_attempts": (1, 5),
    "retry_interval_s": (1, 86_400),
}


def _invalid(field_name: str, msg: str) -> GatewayError:
    return GatewayError(E_INVALID_PARAM, f"{field_name}: {msg}", data={"field": field_name})


def _conflict(reason: str, msg: str) -> GatewayError:
    return GatewayError(E_CONFLICT, msg, data={"reason": reason})


def _json(value: Any) -> str:
    return msgspec.json.encode(value).decode("utf-8")


def parse_task_settings(raw: Mapping[str, Any]) -> TaskSettings:
    try:
        out = msgspec.convert(dict(raw), TaskSettings)
    except msgspec.ValidationError as exc:
        raise GatewayError(E_INVALID_PARAM, str(exc), data={"field": "settings"}) from None
    values = msgspec.structs.asdict(out)
    for name, (lo, hi) in _SETTING_LIMITS.items():
        if not lo <= values[name] <= hi:
            raise _invalid(name, f"must be {lo} to {hi}")
    if len(_json(out.params)) > MAX_PARAMS_BYTES:
        raise _invalid("params", f"larger than {MAX_PARAMS_BYTES} bytes")
    return msgspec.structs.replace(out, triggers=dump_rules(parse_rules(out.triggers)))


def _env_refs(value: Any) -> set[str]:
    """Names of all ``${ENV:NAME}`` references inside ``value``."""
    if isinstance(value, str):
        m = _ENV_REF_RE.fullmatch(value)
        return {m.group(1)} if m is not None else set()
    items = value.values() if isinstance(value, Mapping) else value if isinstance(value, list) else ()
    return {name for item in items for name in _env_refs(item)}


def _env_names(cfg: ServiceConfig) -> list[str]:
    return sorted({*cfg.env_passthrough, *_env_refs(cfg.params)})


# ---------------------------------------------------------------------- Control messages from the service


class _CodeTask(msgspec.Struct):
    name: str
    title: str = ""
    triggers: list[Any] = []


class _Ready(msgspec.Struct, tag_field="type", tag="ready"):
    tasks: list[_CodeTask] = []
    max_parallel: int = 1


class _Heartbeat(msgspec.Struct, tag_field="type", tag="hb"):
    lag_ms: int = 0
    rss_bytes: int | None = None


class _Started(msgspec.Struct, tag_field="type", tag="started"):
    run_id: str


class _Progress(msgspec.Struct, tag_field="type", tag="progress"):
    run_id: str
    message: str = ""
    current: float | None = None
    total: float | None = None


class _Finished(msgspec.Struct, tag_field="type", tag="finished"):
    run_id: str
    status: Literal["succeeded", "failed", "cancelled"]
    summary: str | None = None
    error: str | None = None
    data: Any = None
    data_dropped: bool | None = None


class _Expired(msgspec.Struct, tag_field="type", tag="expired"):
    run_id: str
    reason: str = ""


class _Health(msgspec.Struct, tag_field="type", tag="health"):
    ok: bool
    reason: str | None = None


class _Fatal(msgspec.Struct, tag_field="type", tag="fatal"):
    code: int
    reason: str = ""


_UP: msgspec.json.Decoder[
    _Ready | _Heartbeat | _Started | _Progress | _Finished | _Expired | _Health | _Fatal
] = msgspec.json.Decoder(_Ready | _Heartbeat | _Started | _Progress | _Finished | _Expired | _Health | _Fatal)


# ---------------------------------------------------------------------- State in memory


@dataclass(eq=False, slots=True)
class _Proc:
    proc_id: str
    rev: int
    actor: str
    started_us: int
    started_m: float
    config_line: bytes = field(repr=False)  # may contain the gateway secret
    identity: str | None = None  # northbound name, if the service may connect to the gateway
    link: WorkerLink | None = None
    ready_us: int | None = None
    max_parallel: int = 1
    hb_m: float = 0.0
    lag_s: float = 0.0
    rss_bytes: int | None = None
    problem: str | None = None  # reported by the service itself
    unresponsive_m: float | None = None
    unhealthy_m: float | None = None
    stderr_checked_m: float = 0.0
    fatal: str | None = None
    bad_messages: int = 0
    after: AfterStop | None = None  # set once the gateway ends the process
    stop_reason: str | None = None
    kill_at: float | None = None


@dataclass(eq=False, slots=True)
class _Active:
    row: WorkerRunRow
    timeout_s: int
    start_by_m: float
    timeout_m: float | None = None
    cancel_m: float | None = None
    progress: dict[str, Any] | None = None


@dataclass(eq=False, slots=True)
class _Task:
    row: WorkerTaskRow
    cfg: TaskConfig
    schedule: Schedule
    cursors: tuple[int, ...]
    active: _Active | None = None
    queued: WorkerRunRow | None = None
    skip: WorkerRunRow | None = None  # the newest record, if later skips may be added to it
    last: WorkerRunRow | None = None  # ended last
    next: Fire | None = None
    next_day: datetime.date | None = None  # when ``next`` was computed; None: compute again
    waiting_calendar: bool = False
    failed_alert_us: int | None = None  # set while the task counts as failing
    skip_alert_day: datetime.date | None = None
    assumed_day: str | None = None  # last day taken for a trading day without knowing, to log it once

    @property
    def name(self) -> str:
        return self.row.task


@dataclass(eq=False, slots=True)
class _Service:
    row: WorkerRow
    saved: ServiceConfig  # of the current revision, which need not be the running one
    redactor: SecretRedactor = field(default_factory=lambda: SecretRedactor(()))
    tasks: dict[str, _Task] = field(default_factory=dict)
    state: ProcState = "STOPPED"
    reason: str | None = None
    detail: str | None = None
    proc: _Proc | None = None
    boot_pending: bool = False
    backoff_m: float | None = None
    failures: int = 0
    crashes: deque[float] = field(default_factory=deque)
    alerted: str | None = None  # code of the alert whose end must be reported

    @property
    def id(self) -> str:
        return self.row.worker_id


@dataclass(frozen=True, slots=True)
class _EodDone:
    """A task to be run because the end-of-day reconciliation is over."""

    worker_id: str
    task: str
    slot_us: int  # midnight, which makes it unique for the day
    at_us: int
    failed_accounts: tuple[str, ...]


class _Skipped(NamedTuple):
    slot_us: int
    last_slot_us: int
    times: int
    reason: str
    source: RunSource
    has_times: bool


# ---------------------------------------------------------------------- What callers see


def _failed_accounts(run: WorkerRunRow) -> dict[str, Any]:
    """What an ``EVENT`` run was told; kept in the record to survive a restart of the gateway and retries."""
    if run.source != "EVENT" or not run.result_json:
        return {}
    known = msgspec.json.decode(run.result_json).get("failed_accounts")
    return {"failed_accounts": known} if known else {}


def _run_dict(run: WorkerRunRow) -> dict[str, Any]:
    out = {k: v for k, v in msgspec.structs.asdict(run).items() if k not in ("seq", "result_json", "request_id")}
    return out | {"result": msgspec.json.decode(run.result_json) if run.result_json else None}


@dataclass(frozen=True, slots=True)
class RunView:
    run: WorkerRunRow
    progress: dict[str, Any] | None = None
    cancel_unanswered: bool = False  # only a restart of the service can end it
    waits_for: str | None = None  # why a queued run has not started
    blocked_by: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return _run_dict(self.run) | {
            "progress": self.progress,
            "cancel_unanswered": self.cancel_unanswered,
            "waits_for": self.waits_for,
            "blocked_by": self.blocked_by,
        }


@dataclass(frozen=True, slots=True)
class TaskView:
    task: str
    title: str
    enabled: bool
    missing: bool
    version: int
    settings: dict[str, Any]
    rule_texts: tuple[str, ...]
    next_fire_us: int | None
    next_confirmed: bool
    waiting_calendar_until_us: int | None
    active: RunView | None
    queued: RunView | None
    last: WorkerRunRow | None

    def to_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self.__slots__} | {
            "active": self.active.to_dict() if self.active is not None else None,
            "queued": self.queued.to_dict() if self.queued is not None else None,
            "last": _run_dict(self.last) if self.last is not None else None,
        }


@dataclass(frozen=True, slots=True)
class WorkerView:
    worker_id: str
    display_name: str | None
    archived: bool
    desired: str
    state: ProcState
    reason: str | None
    detail: str | None
    proc_id: str | None
    pid: int | None
    rss_bytes: int | None  # of the service process alone, as of its last heartbeat
    started_us: int | None
    ready_us: int | None
    restart_in_s: float | None
    crashes: int
    bad_messages: int
    max_parallel: int | None
    entry: str
    params: dict[str, Any]  # secrets only as ``${ENV:NAME}``
    env_passthrough: list[str]
    gateway_access: GatewayAccess | None  # as in ``params``; None: does not read from the gateway
    current_rev: int
    effective_rev: int | None
    unapplied_changes: bool
    sched_paused: bool
    tasks: tuple[TaskView, ...]

    def to_dict(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in self.__slots__} | {
            "gateway_access": msgspec.structs.asdict(self.gateway_access) if self.gateway_access is not None else None,
            "tasks": [task.to_dict() for task in self.tasks],
        }


# ---------------------------------------------------------------------- Manager


class WorkerManager:
    """Owns all background workers of the gateway; the web layer reaches it as ``GatewayService.workers``."""

    def __init__(
        self,
        config: GatewayConfig,
        store: WorkerStore,
        alerts: AlertSink,
        app_redactor: SecretRedactor,
        *,
        runner: ResolvedWorkerRunner,
        is_trading_day: CalendarLookup,
        clock: Clock,
        workers_dir: Path | None = None,
        launcher: Launcher | None = None,
        identities: WorkerIdentities | None = None,
        calendar_settled: Callable[[], bool] = lambda: True,
    ) -> None:
        self.store = store
        self.runner = runner
        self.workers_dir = workers_dir or Path("workers")
        self.heartbeat_s = 5.0
        self._cfg = config.worker_runner
        # A worker must not hold up the end of the gateway longer than a strategy may.
        self._shutdown_grace_s = float(min(self._cfg.stop_grace_s, config.strategy_runner.stop_grace_s))
        self._alerts = alerts
        self._is_trading_day = is_trading_day
        self._calendar_settled = calendar_settled
        self._clock = clock
        self._identities = identities or WorkerIdentities(config)
        self._launcher: Launcher = launcher or PipeLauncher(job_required=self._cfg.windows_job == "required")
        # Apart from the launcher, so that service code stuck while being imported cannot hold up starts and stops.
        self._tool_executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="qgw-worker-check")
        self._tools: set[tuple[subprocess.Popen[bytes], WindowsProcessJob]] = set()

        self._services: dict[str, _Service] = {}
        self._eod_done: list[_EodDone] = []
        self._serving = False
        self._locked = False
        self._unlock_wanted = False
        self._stopping = False
        self._closed = False
        self._unsaved: list[_Op] = []
        self._hold_until_m = 0.0
        self._next_sched_m = 0.0
        self._next_boot_m = 0.0
        self._last_sched_us = 0
        self._catch_up_before_us = 0
        self._prune_queue: deque[tuple[str, str]] = deque()
        self._next_prune_m = 0.0

        self.logs = WorkerLogReader(
            app_redactor,
            log_root=runner.log_root,
            validate_worker=self._require_known,
            redactor_of=lambda worker_id: self._require(worker_id).redactor,
            run_span=self._run_span,
            clock=clock,
        )

    # ------------------------------------------------------------------ Gateway lifecycle

    @property
    def env_allowlist(self) -> list[str]:
        """Names, never values, of the variables a service may be given."""
        return list(self._cfg.env_allowlist)

    @property
    def unavailable_reason(self) -> str | None:
        if not self.runner.enabled:
            return self.runner.reason
        return None if self.store.available else "store_unavailable"

    def on_gateway_startup(self, *, restore_pending: bool) -> None:
        """Load everything and close what the previous gateway left open. Never keeps the gateway from starting."""
        self._locked = restore_pending
        if not self.store.available:
            self._alerts.emit(
                "WORKER_STORE_FAILED",
                level="ERROR",
                msg=f"background workers are unavailable: {self.store.problem}",
                data={"reason": "store_unavailable"},
            )
            return
        try:
            self._load()
        except (sqlite3.Error, msgspec.MsgspecError, GatewayError) as exc:
            log.exception("loading background workers failed")
            self._services.clear()
            self.store.problem = f"cannot be loaded: {type(exc).__name__}"

    def _load(self) -> None:
        now_us = self._clock.now_us()
        self._last_sched_us = self._catch_up_before_us = now_us
        for row in self.store.workers():
            svc = _Service(row=row, saved=self._service_config(row.worker_id, row.current_rev))
            svc.boot_pending = row.state == "ACTIVE" and row.desired == "running"
            self._learn_secrets(svc, svc.saved)
            if row.effective_rev is not None:
                self._learn_secrets(svc, self._service_config(row.worker_id, row.effective_rev))
            for task_row in self.store.tasks(row.worker_id):
                task = self._make_task(task_row, now_us)
                newest = next(iter(self.store.runs(row.worker_id, task=task.name, limit=1)), None)
                if newest is not None and newest.state == "SKIPPED" and newest.skip_count > 0:
                    task.skip = newest
                verdicts: tuple[RunState, ...] = ("SUCCEEDED", "FAILED", "TIMED_OUT")
                for run in self.store.runs(row.worker_id, task=task.name, states=verdicts, limit=1):
                    if run.state != "SUCCEEDED" and run.source != "MANUAL":  # So that its recovery is reported.
                        task.failed_alert_us = run.finished_us
                verdicts += ("CANCELLED", "INTERRUPTED")
                task.last = next(iter(self.store.runs(row.worker_id, task=task.name, states=verdicts, limit=1)), None)
                svc.tasks[task.name] = task
            self._services[row.worker_id] = svc

        for proc in self.store.open_procs():
            self._record(
                methodcaller("update_proc", proc.proc_id, exited_us=now_us, exit_reason="gateway_crashed")
            )
        # Waiting runs first: a run that is closed here may only be retried if nothing else is waiting.
        for run in sorted(self.store.open_runs(), key=lambda r: r.state != "QUEUED"):
            owner = self._services.get(run.worker_id)
            known = owner.tasks.get(run.task) if owner is not None else None
            if owner is None or known is None:
                self._record(self._closing(run, "INTERRUPTED", "gateway_crashed")[1])
            elif run.state != "QUEUED":
                self._end(owner, known, run, "INTERRUPTED", "gateway_crashed")
            elif self._locked:
                self._end(owner, known, run, "SKIPPED", "restored")
            else:
                known.queued = run
                if run.attempt > 1:  # Not failed for good yet.
                    known.failed_alert_us = None

    def allow_start(self) -> None:
        """The gateway serves requests now; ``tick()`` starts the workers that should run, one per second."""
        self._serving = True

    def on_restore_unlocked(self) -> None:
        """Start afresh from now: nothing planned before the unlock runs. Needs no event loop."""
        self._unlock_wanted = True
        try:
            self._unlock()
        except Exception:
            log.exception("unlocking background workers failed; trying again")

    def _unlock(self) -> None:
        if not (self._locked and self._unlock_wanted):
            return
        if self.unavailable_reason is None:
            now_us = self._clock.now_us()
            tasks = [(svc, task) for svc in self._services.values() for task in svc.tasks.values()]
            ops: list[_Op] = []
            for svc, task in tasks:
                if task.queued is not None:
                    ops.append(self._closing(task.queued, "SKIPPED", "restored")[1])
                ops.append(methodcaller("set_cursors", svc.id, task.name, self._cursors_at(task.schedule, now_us)))
            if not self._try(*ops):
                return
            for _svc, task in tasks:
                task.queued = None
                self._move_cursors(task, self._cursors_at(task.schedule, now_us))
        self._locked = False

    def begin_shutdown(self) -> None:
        """Synchronous fence: from here on nothing is started or dispatched, and log streams end."""
        self._stopping = True
        self.logs.begin_shutdown()

    async def stop_all(self, *, grace_s: float | None = None) -> tuple[str, ...]:
        """Stop every process. Returns what went wrong, which must not count as a failed gateway shutdown."""
        self.begin_shutdown()
        problems: list[str] = []
        try:
            grace = self._shutdown_grace_s if grace_s is None else min(grace_s, self._shutdown_grace_s)
            for svc in self._services.values():
                if svc.proc is not None:
                    self._stop_proc(svc, "stop", "gateway_stop", grace_s=grace)
                elif svc.state == "BACKOFF":
                    self._set_state(svc, "STOPPED", "gateway_stopped")
            await self._wait_exits(grace)
            for svc in self._services.values():
                if svc.proc is not None:
                    problems.append(f"worker_force_killed:{svc.id}")
                    self._kill(svc.proc)
            await self._wait_exits(_REAP_WAIT_S)
            for svc in self._services.values():
                if svc.proc is not None:
                    problems.append(f"worker_reap_timeout:{svc.id}")
                    if svc.proc.link is not None:
                        svc.proc.link.abandon()
                    self._exited(svc, svc.proc, None)
            self._flush()
        except Exception as exc:
            log.exception("error stopping background workers")
            problems.append(f"worker_stop:{type(exc).__name__}")
        if problems:
            log.warning("background workers did not stop cleanly: %s", ", ".join(problems))
        return tuple(problems)

    async def _wait_exits(self, timeout_s: float) -> None:
        # Real time: the injected clock may stand still.
        deadline = time.monotonic() + timeout_s
        while any(svc.proc is not None for svc in self._services.values()) and time.monotonic() < deadline:
            await asyncio.sleep(0.02)

    def close(self) -> None:
        """Release threads after :meth:`stop_all`; safe to repeat."""
        if self._closed:
            return
        self._closed = True
        self.begin_shutdown()
        self.logs.close()
        for proc, job in list(self._tools):
            kill_process_tree(proc, job)
        self._tool_executor.shutdown(wait=False, cancel_futures=True)
        self._launcher.close()

    # ------------------------------------------------------------------ Probes for the gateway

    def needs_calendar(self) -> bool:
        """Whether an enabled task depends on trading days, so the calendar must be kept up to date."""
        return self.unavailable_reason is None and any(
            task.row.enabled and not task.cfg.missing and any(map(needs_calendar, task.schedule.rules))
            for svc in self._services.values()
            if svc.row.state == "ACTIVE"
            for task in svc.tasks.values()
        )

    def on_calendar_changed(self) -> None:
        for svc in self._services.values():
            for task in svc.tasks.values():
                task.next_day = None

    def counts(self) -> dict[str, int]:
        return {
            "expected": sum(svc.row.desired == "running" for svc in self._services.values()),
            "running": sum(svc.state in ("RUNNING", "UNHEALTHY") for svc in self._services.values()),
        }

    def shutdown_notices(self) -> list[dict[str, Any]]:
        """Not a reason to keep the gateway running, but worth telling before it is stopped."""
        live = sorted(svc.id for svc in self._services.values() if svc.proc is not None)
        if not live:
            return []
        return [
            {
                "code": "background_workers_running",
                "detail": f"{len(live)} background worker(s) will be stopped as well",
                "data": {"workers": live},
            }
        ]

    def on_eod_reconciled(self, day: str, reconciled: Sequence[str], failed: Sequence[str]) -> None:
        """The end-of-day reconciliation of ``day`` (``YYYYMMDD``) is over. One account that never comes online must
        not keep the tasks from running, so they are told about it instead."""
        trading = self._is_trading_day(day)
        if not reconciled or trading is False:
            return
        if self._locked or self._stopping or self.unavailable_reason is not None:
            return
        midnight = datetime.datetime.strptime(day, "%Y%m%d").replace(tzinfo=self._clock.tz)
        slot_us, at_us = int(midnight.timestamp()) * _US, self._clock.now_us()
        done = [
            _EodDone(svc.id, task.name, slot_us, at_us, tuple(failed))
            for svc in self._services.values()
            for task in svc.tasks.values()
            if self._after_eod(svc, task)
        ]
        if done and trading is None:
            log.warning("it is not known whether %s is a trading day; background tasks treat it as one", day)
        self._eod_done += done

    # ------------------------------------------------------------------ Ticker

    def tick(self) -> None:
        """Called every 100 ms. Never blocks."""
        if self._locked and self._unlock_wanted and not self._stopping:
            self._unlock()
        if not self._services:
            return
        now_m = self._clock.mono()
        for svc in list(self._services.values()):
            try:
                self._tick_proc(svc, now_m)
            except Exception:
                log.exception("background worker %s: process check failed", svc.id)
        if self._stopping or self.unavailable_reason is not None:
            return
        if now_m >= self._hold_until_m:
            self._flush()
        if not self._writable(now_m):
            return
        self._start_waiting(now_m)
        if now_m < self._next_sched_m:
            return
        self._next_sched_m = now_m + _SCHED_PERIOD_S
        now_us = self._clock.now_us()
        if now_us - self._last_sched_us > _CATCH_UP_GAP_US:  # The host slept, or the clock was moved.
            self._catch_up_before_us = now_us
        self._last_sched_us = now_us
        try:
            self._fire_eod(now_us)
        except Exception:
            log.exception("background workers: starting tasks after the reconciliation failed")
        for svc in list(self._services.values()):
            try:
                for task in svc.tasks.values():
                    self._expire_queued(svc, task, now_us)
                    self._fire(svc, task, now_us)
                self._dispatch(svc)
            except Exception:
                log.exception("background worker %s: scheduling failed", svc.id)
        self._prune(now_m, now_us)

    def _writable(self, now_m: float) -> bool:
        """Whether anything may be started or dispatched: it has to be recorded first."""
        return not (
            self._stopping or self._locked or self.store.safe_mode or self._unsaved or now_m < self._hold_until_m
        )

    def _start_waiting(self, now_m: float) -> None:
        for svc in list(self._services.values()):
            why: StartReason
            if svc.state == "BACKOFF" and svc.backoff_m is not None and now_m >= svc.backoff_m:
                why = "recover"
            elif svc.boot_pending and self._serving and now_m >= self._next_boot_m:
                self._next_boot_m = now_m + BOOT_SPACING_S
                why = "boot"
            else:
                continue
            try:
                self._begin(svc, svc.row, why, "system")
            except Exception as exc:
                log.exception("background worker %s cannot be started", svc.id)
                svc.boot_pending = False
                svc.backoff_m = None
                self._give_up(svc, "start_error", type(exc).__name__)

    def _tick_proc(self, svc: _Service, now_m: float) -> None:
        proc = svc.proc
        if proc is None:
            return
        if proc.kill_at is not None and now_m >= proc.kill_at:
            log.warning("background worker %s did not stop in time; killing it", svc.id)
            self._kill(proc)
        if proc.after is None and svc.state == "STARTING":
            if now_m - proc.started_m >= self._cfg.start_timeout_s:
                self._stop_proc(svc, "recover", "start_timeout", force=True)
            return
        if proc.after is None:
            self._tick_health(svc, proc, now_m)
        if proc.after is None:
            self._tick_runs(svc, proc, now_m)
        if proc.after is None and now_m - proc.stderr_checked_m >= STDERR_CHECK_S:
            proc.stderr_checked_m = now_m
            if proc.link is not None and proc.link.stderr_bytes() > self._cfg.stderr_max_mb * 1024 * 1024:
                self._stop_proc(svc, "recover", "stderr_flood")

    def _tick_health(self, svc: _Service, proc: _Proc, now_m: float) -> None:
        reason: str | None = None
        if now_m - proc.hb_m >= HEARTBEAT_LOST_S:
            reason = "no_heartbeat"
        elif proc.lag_s > LOOP_BLOCKED_S:
            reason = "loop_blocked"
        if reason is None:
            proc.unresponsive_m = None
            reason = "self_reported" if proc.problem is not None else None
        else:
            if proc.unresponsive_m is None:
                proc.unresponsive_m = now_m
            limit = self._cfg.unresponsive_restart_s
            if limit and now_m - proc.unresponsive_m >= limit:
                self._stop_proc(svc, "recover", "unresponsive", force=True)
                return
        if reason is None:
            if svc.state == "UNHEALTHY":
                proc.unhealthy_m = None
                self._set_state(svc, "RUNNING")
                self._recovered(svc)
                self._dispatch(svc)
            return
        self._set_state(svc, "UNHEALTHY", reason, proc.problem if reason == "self_reported" else None)
        if proc.unhealthy_m is None:
            proc.unhealthy_m = now_m
        if svc.alerted is None and now_m - proc.unhealthy_m >= UNHEALTHY_ALERT_S:
            svc.alerted = "WORKER_UNHEALTHY"
            self._alert(svc, "WORKER_UNHEALTHY", "ERROR", f"is unhealthy ({self._why(svc)})", reason=reason)

    # ------------------------------------------------------------------ Storage

    def _record(self, *ops: _Op) -> None:
        """Store what already happened. If that fails it is kept and written later, in order."""
        self._unsaved.extend(ops)
        if self._clock.mono() >= self._hold_until_m:
            self._flush()

    def _flush(self) -> bool:
        if not self._unsaved:
            return True
        if self.store.safe_mode:
            return False
        ops = self._unsaved
        try:
            try:
                with self.store.tx() as tx:
                    for op in ops:
                        op(tx)
            except sqlite3.IntegrityError:
                # One record that can never be written must not hold back all others.
                for op in ops:
                    try:
                        with self.store.tx() as tx:
                            op(tx)
                    except sqlite3.IntegrityError:
                        log.exception("background worker record dropped")
        except sqlite3.Error as exc:
            self._store_failed(exc)
            return False
        self._unsaved = []
        return True

    def _commit(self, *ops: _Op) -> None:
        """Store something before doing it; raises if that is impossible."""
        if self.store.safe_mode:
            raise GatewayError(E_SAFE_MODE, "gateway is in SAFE_MODE", data={"reason": "safe_mode"})
        failed = GatewayError(E_BUSY, "background worker records cannot be stored", data={"reason": "store_failed"})
        if not self._flush():
            raise failed
        try:
            with self.store.tx() as tx:
                for op in ops:
                    op(tx)
        except sqlite3.IntegrityError:
            raise
        except sqlite3.Error as exc:
            self._store_failed(exc)
            raise failed from exc

    def _try(self, *ops: _Op) -> bool:
        if self._clock.mono() < self._hold_until_m:
            return False
        try:
            self._commit(*ops)
        except GatewayError:
            return False
        return True

    def _store_failed(self, exc: Exception) -> None:
        self._hold_until_m = self._clock.mono() + STORE_HOLD_S
        log.error("storing background worker records failed; nothing is dispatched for %d s", STORE_HOLD_S)
        self._alerts.emit(
            "WORKER_STORE_FAILED",
            level="ERROR",
            msg=f"background worker records cannot be stored; new runs wait {STORE_HOLD_S:.0f} s: {exc}",
            data={"error": type(exc).__name__},
        )

    def _service_config(self, worker_id: str, rev: int) -> ServiceConfig:
        row = self.store.rev(worker_id, rev)
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"worker {worker_id!r} has no revision {rev}")
        return msgspec.json.decode(row.config_json, type=ServiceConfig)

    # ------------------------------------------------------------------ Secrets and alerts

    def _learn_secrets(self, svc: _Service, cfg: ServiceConfig) -> None:
        """Short values are ordinary settings such as ``DEBUG=1``; redacting them would garble every log line."""
        values = (os.environ.get(name, "") for name in _env_names(cfg))
        svc.redactor.add_secrets(v for v in values if len(v) >= MIN_SECRET_CHARS)

    def _alert(
        self,
        svc: _Service,
        code: str,
        level: str,
        what: str,
        *,
        task: str | None = None,
        notify: bool = False,
        **data: Any,
    ) -> None:
        name = f"background worker {svc.id}" + (f", task {task}" if task is not None else "")
        info = {"worker_id": svc.id, **({"task": task} if task is not None else {}), **data}
        self._alerts.emit(
            code,
            level=level,
            msg=svc.redactor.redact_text(f"{name} {what}"),
            data=svc.redactor.redact_value(info),
            notify=notify,
            dedupe_key=":".join((code, svc.id, *([task] if task is not None else []))),
        )

    def _recovered(self, svc: _Service) -> None:
        if svc.alerted is not None:
            before, svc.alerted = svc.alerted, None
            self._alert(svc, "WORKER_RECOVERED", "INFO", "is running normally again", notify=True, after=before)

    @staticmethod
    def _why(svc: _Service) -> str:
        return ": ".join(part for part in (svc.reason, svc.detail) if part)

    # ------------------------------------------------------------------ Process state machine

    def _set_state(self, svc: _Service, state: ProcState, reason: str | None = None, detail: str | None = None) -> None:
        if svc.state != state:
            log.info("background worker %s: %s -> %s%s", svc.id, svc.state, state, f" ({reason})" if reason else "")
        svc.state, svc.reason, svc.detail = state, reason, detail

    def _begin(self, svc: _Service, row: WorkerRow, why: StartReason, actor: str, *ops: _Op) -> None:
        """Start a process for ``row``, storing ``ops`` with its record. For the user it raises if that fails."""
        assert svc.proc is None and row.effective_rev is not None
        cfg = self._service_config(svc.id, row.effective_rev)
        proc_id = uuid.uuid4().hex
        failure, problem = "config_error", self._config_problem(cfg)
        access: GatewayAccess | None = None
        login: GatewayLogin | None = None
        line = b""
        if problem is None:
            try:
                access = self._identities.parse_access(cfg.params)
                login = self._identities.prepare(svc.id, access) if access is not None else None
            except GatewayError as exc:
                problem = exc.msg
            except IdentityRefused as exc:
                failure, problem = exc.reason, str(exc)
        if problem is None:
            line = self._config_line(svc.id, proc_id, cfg, login)
        if len(line) > MAX_DOWN_BYTES:
            problem = f"parameters exceed {MAX_DOWN_BYTES} bytes"
        now_us = self._clock.now_us()
        if problem is None:
            proc_row = WorkerProcRow(
                proc_id=proc_id, worker_id=svc.id, rev=row.effective_rev, start_reason=why, actor=actor,
                started_us=now_us,
            )  # fmt: skip
            ops = (*ops, methodcaller("insert", proc_row))
        if why == "user":
            self._commit(*ops)
        elif not self._try(*ops):
            return
        svc.row = row
        svc.boot_pending = False
        svc.backoff_m = None
        if login is not None and access is not None and problem is None:
            # Before the variables: the redactor drops its oldest entries, which must not be those.
            svc.redactor.set_pinned_secrets("gateway", login.secret_forms())
            self._identities.admit(login, access)
        self._learn_secrets(svc, cfg)
        if problem is not None:
            self._give_up(svc, failure, problem)
            return
        now_m = self._clock.mono()
        proc = _Proc(
            proc_id=proc_id, rev=row.effective_rev, actor=actor, started_us=now_us, started_m=now_m,
            config_line=line, hb_m=now_m, stderr_checked_m=now_m,
            identity=login.strategy_id if login is not None else None,
        )  # fmt: skip
        svc.proc = proc
        self._set_state(svc, "STARTING", why)
        assert self.runner.log_root is not None
        spec = LaunchSpec(
            worker_id=svc.id,
            argv=self._argv("run", svc.id),
            env=self._base_env() | {n: os.environ[n] for n in _env_names(cfg) if n in os.environ},
            log_root=self.runner.log_root,
        )
        events = ProcEvents(
            spawned=partial(self._spawned, svc, proc),
            failed=partial(self._spawn_failed, svc, proc),
            line=partial(self._line, svc, proc),
            exited=partial(self._exited, svc, proc),
        )
        try:
            self._launcher.launch(spec, events)
        except RuntimeError as exc:
            self._spawn_failed(svc, proc, str(exc))

    def _config_problem(self, cfg: ServiceConfig) -> str | None:
        """What can be told before starting; the service itself checks the entry and the parameters."""
        if ENTRY_RE.fullmatch(cfg.entry) is None:
            return "entry must match workers.<module>:<Class>"
        for name in _env_names(cfg):
            if name not in self._cfg.env_allowlist:
                return f"environment variable {name} is not in worker_runner.env_allowlist"
        for name in sorted(_env_refs(cfg.params)):
            if name not in os.environ:
                return f"environment variable {name} is not set"
        return None

    def _config_line(self, worker_id: str, proc_id: str, cfg: ServiceConfig, login: GatewayLogin | None) -> bytes:
        assert self.runner.state_root is not None and self.runner.log_root is not None
        return self._encode(
            "config",
            proc_id=proc_id,
            entry=cfg.entry,
            params=cfg.params,
            env_passthrough=_env_names(cfg),
            state_dir=str((self.runner.state_root / worker_id).resolve()),
            log_dir=str((self.runner.log_root / worker_id).resolve()),
            tz=self.runner.timezone,
            stop_grace_s=self._shutdown_grace_s,
            hb_interval_s=self.heartbeat_s,
            log_segment_mb=self._cfg.log_segment_mb,
            log_max_segments=self._cfg.log_max_segments,
            gateway=login,  # Not in the environment, which child processes of the service would inherit.
        )

    @staticmethod
    def _encode(kind: str, **fields: Any) -> bytes:
        return msgspec.json.encode({"type": kind, **fields}) + b"\n"

    def _argv(self, *command: str) -> list[str]:
        python = self._cfg.python.strip() or sys.executable
        return [python, "-m", "qgw_worker", *command, "--workers-dir", str(self.workers_dir.resolve())]

    @staticmethod
    def _base_env() -> dict[str, str]:
        keys = WIN_BASE_ENV_KEYS if sys.platform == "win32" else POSIX_BASE_ENV_KEYS
        env = {key: os.environ[key] for key in keys if key in os.environ}
        return env | {"PYTHONUNBUFFERED": "1", "PYTHONIOENCODING": "utf-8"}

    def _spawned(self, svc: _Service, proc: _Proc, link: WorkerLink) -> None:
        if svc.proc is not proc:  # Given up during the shutdown.
            link.abandon()
            link.kill()
            return
        proc.link = link
        self._record(methodcaller("update_proc", proc.proc_id, pid=link.pid))
        if proc.after is not None or self._stopping:  # Changed while the process was being created.
            self._stop_proc(svc, "stop" if self._stopping else proc.after or "stop", "gateway_stop", force=True)
        else:
            link.send(proc.config_line)

    def _spawn_failed(self, svc: _Service, proc: _Proc, error: str) -> None:
        proc.fatal = error
        self._exited(svc, proc, None, spawn_failed=True)

    def _stop_proc(
        self, svc: _Service, after: AfterStop, reason: str, *, force: bool = False, grace_s: float | None = None
    ) -> None:
        """End the process; ``after`` says what follows, and the latest request wins."""
        proc = svc.proc
        assert proc is not None
        first = proc.after is None
        proc.after = after
        if first:
            proc.stop_reason = reason
            self._set_state(svc, "STOPPING", reason)
        if force:
            self._kill(proc)
        elif first:
            # Closing stdin would make the service kill itself, so it stays open until the process is gone. If the
            # message cannot be queued, the service does not read and the grace period decides.
            proc.kill_at = self._clock.mono() + (self._cfg.stop_grace_s if grace_s is None else grace_s)
            if proc.link is not None:
                proc.link.send(self._encode("stop"))

    def _kill(self, proc: _Proc) -> None:
        proc.kill_at = self._clock.mono() + _KILL_RETRY_S
        if proc.link is not None:  # Otherwise ``_spawned`` does it.
            proc.link.kill()

    def _exited(self, svc: _Service, proc: _Proc, code: int | None, *, spawn_failed: bool = False) -> None:
        if svc.proc is not proc:
            return
        svc.proc = None
        if proc.identity is not None:
            self._identities.revoke(proc.identity)
        why, detail = proc.stop_reason, None
        if why is None:
            names = {0: "exited", EXIT_CONFIG: "config_error", EXIT_LOCKED: "locked"}
            why = "spawn_failed" if spawn_failed else names.get(code or 0, "crashed")
            detail = svc.redactor.redact_text(proc.fatal) if proc.fatal else f"exit code {code}"
        elif why == "task_stuck":
            detail = svc.detail
        self._record(
            methodcaller(
                "update_proc",
                proc.proc_id,
                exited_us=self._clock.now_us(),
                exit_code=code,
                exit_reason=f"{why}: {detail}" if detail else why,
            )
        )
        for task in svc.tasks.values():
            if task.active is not None:
                self._interrupt(svc, task, task.active.row, why)

        if self._stopping:
            self._set_state(svc, "STOPPED", "gateway_stopped")
        elif proc.after == "stop":
            self._set_state(svc, "STOPPED", "user_stop")
        elif proc.after == "restart":
            # As after a crash if it cannot be started right now, but without a delay.
            self._set_state(svc, "BACKOFF", why)
            svc.backoff_m = self._clock.mono()
            if self._writable(svc.backoff_m):
                self._begin_quietly(svc, proc.actor)
        elif why == "config_error":
            self._give_up(svc, why, detail)
        else:
            self._note_crash(svc, proc, why, detail)

    def _begin_quietly(self, svc: _Service, actor: str) -> None:
        try:
            self._begin(svc, svc.row, "user", actor)
        except GatewayError as exc:
            log.warning("background worker %s: restart postponed: %s", svc.id, exc.msg)

    def _interrupt(self, svc: _Service, task: _Task, run: WorkerRunRow, why: str) -> None:
        """The process of ``run`` is gone."""
        cancelled = run.state == "CANCELLING" and why in ("user_stop", "user_restart", "task_stuck")
        if cancelled and run.reason == "timeout":
            self._end(svc, task, run, "TIMED_OUT", "timeout")
        elif cancelled:
            self._end(svc, task, run, "CANCELLED", run.reason)
        else:
            crashed = why in ("crashed", "exited", "config_error", "locked")
            reason = "service_crashed" if crashed else _INTERRUPTED_BY.get(why, f"service_{why}")
            self._end(svc, task, run, "INTERRUPTED", reason)

    def _note_crash(self, svc: _Service, proc: _Proc, why: str, detail: str | None) -> None:
        now_m = self._clock.mono()
        window_s = float(self._cfg.crash_loop.window_s)
        if proc.ready_us is not None and now_m - proc.started_m >= window_s:
            svc.failures = 0
        svc.failures += 1
        if note_crash(svc.crashes, now_m, window_s) >= self._cfg.crash_loop.max_crashes:
            self._give_up(svc, "crash_loop", ": ".join(part for part in (why, detail) if part))
            return
        delay_s = backoff_delay_s(self._cfg.backoff_s, svc.failures)
        svc.backoff_m = now_m + delay_s
        self._set_state(svc, "BACKOFF", why, detail)
        self._alert(
            svc, "WORKER_CRASHED", "WARNING", f"ended unexpectedly ({self._why(svc)}); restarting in {delay_s:.0f} s",
            reason=why, proc_id=proc.proc_id,
        )  # fmt: skip

    def _give_up(self, svc: _Service, reason: str, detail: str | None) -> None:
        """No more automatic starts. ``desired`` stays, so the next gateway start tries again."""
        self._set_state(svc, "FAILED", reason, detail)
        for task in svc.tasks.values():
            if task.queued is not None:
                self._end(svc, task, task.queued, "SKIPPED", "service_failed")
        svc.alerted = "WORKER_FAILED"
        self._alert(svc, "WORKER_FAILED", "CRITICAL", f"failed and stays down ({self._why(svc)})", reason=reason)

    # ------------------------------------------------------------------ Messages from the service

    def _line(self, svc: _Service, proc: _Proc, line: bytes) -> None:
        if svc.proc is not proc:
            return
        try:
            msg = _UP.decode(line)
        except (msgspec.MsgspecError, UnicodeDecodeError, RecursionError):
            proc.bad_messages += 1
            return
        if isinstance(msg, _Heartbeat):
            proc.hb_m = self._clock.mono()
            proc.lag_s = msg.lag_ms / 1000.0
            proc.rss_bytes = msg.rss_bytes
        elif isinstance(msg, _Ready):
            self._on_ready(svc, proc, msg)
        elif isinstance(msg, _Health):
            proc.problem = None if msg.ok else svc.redactor.redact_text(msg.reason or "unspecified")
        elif isinstance(msg, _Fatal):
            proc.fatal = msg.reason
        else:
            task = next(
                (t for t in svc.tasks.values() if t.active is not None and t.active.row.run_id == msg.run_id), None
            )
            if task is None or task.active is None:
                if isinstance(msg, _Started) and proc.link is not None:
                    # Already recorded as not started, so it must not go on.
                    proc.bad_messages += 1
                    log.warning("background worker %s: run %s started too late; cancelling it", svc.id, msg.run_id)
                    proc.link.send(self._encode("cancel", run_id=msg.run_id))
            elif isinstance(msg, _Started):
                self._on_started(svc, proc, task.active)
            elif isinstance(msg, _Progress):
                task.active.progress = svc.redactor.redact_value(
                    {"message": msg.message, "current": msg.current, "total": msg.total}
                )
            elif isinstance(msg, _Finished):
                self._on_finished(svc, proc, task, task.active.row, msg)
                self._dispatch(svc)
            elif task.active.row.started_us is None:
                self._not_started(svc, task, task.active.row)
                self._dispatch(svc)

    def _on_ready(self, svc: _Service, proc: _Proc, msg: _Ready) -> None:
        if proc.ready_us is not None or proc.after is not None:
            return
        proc.ready_us = self._clock.now_us()
        proc.hb_m = self._clock.mono()
        proc.max_parallel = max(1, min(msg.max_parallel, MAX_PARALLEL))
        self._record(methodcaller("update_proc", proc.proc_id, ready_us=proc.ready_us))
        self._set_state(svc, "RUNNING")
        self._sync_tasks(svc, msg.tasks[:MAX_TASKS])
        self._recovered(svc)
        self._dispatch(svc)

    def _sync_tasks(self, svc: _Service, declared: list[_CodeTask]) -> None:
        """Bring the task list in line with the code. New tasks are disabled, vanished ones keep their history."""
        now_us = self._clock.now_us()
        for code in declared:
            task = svc.tasks.get(code.name)
            if task is None:
                row = self._new_task_row(svc.id, code, "system", now_us)
                self._record(methodcaller("insert", row))
                svc.tasks[code.name] = self._make_task(row, now_us)
            elif task.cfg.missing or task.cfg.title != code.title:
                if task.cfg.missing:
                    self._reset_cursors(svc, task, now_us)
                self._declare(svc, task, title=code.title, missing=False)
        names = {code.name for code in declared}
        for task in svc.tasks.values():
            if task.name in names or task.cfg.missing:
                continue
            self._declare(svc, task, title=task.cfg.title, missing=True)
            if task.queued is not None:
                self._end(svc, task, task.queued, "SKIPPED", "task_missing")
            self._alert(
                svc, "WORKER_TASK_MISSING", "WARNING", "is no longer in the service code and will not run",
                task=task.name,
            )  # fmt: skip

    def _declare(self, svc: _Service, task: _Task, *, title: str, missing: bool) -> None:
        task.cfg = msgspec.structs.replace(task.cfg, title=title, missing=missing)
        text = _json(task.cfg)
        task.row = msgspec.structs.replace(task.row, config_json=text)
        task.next_day = None
        self._record(methodcaller("set_task_config", svc.id, task.name, text))

    # ------------------------------------------------------------------ Tasks

    def _new_task_row(self, worker_id: str, code: _CodeTask, actor: str, now_us: int) -> WorkerTaskRow:
        try:
            triggers = dump_rules(parse_rules(code.triggers))
        except GatewayError as exc:
            log.warning("background worker %s: default rules of task %s ignored: %s", worker_id, code.name, exc.msg)
            triggers = []
        return WorkerTaskRow(
            worker_id=worker_id,
            task=code.name,
            config_json=_json(TaskConfig(triggers=triggers, title=code.title)),
            cursors_json=_json([now_us] * len(triggers)),
            actor=actor,
            updated_us=now_us,
        )

    def _make_task(self, row: WorkerTaskRow, now_us: int) -> _Task:
        cfg = msgspec.json.decode(row.config_json, type=TaskConfig)
        schedule = Schedule(parse_rules(cfg.triggers), self._clock.tz)
        cursors = tuple(msgspec.json.decode(row.cursors_json, type=list[int]))
        if len(cursors) != len(schedule.rules):
            cursors = self._cursors_at(schedule, now_us)
        return _Task(row=row, cfg=cfg, schedule=schedule, cursors=cursors)

    @staticmethod
    def _cursors_at(schedule: Schedule, now_us: int) -> tuple[int, ...]:
        return (now_us,) * len(schedule.rules)

    @staticmethod
    def _move_cursors(task: _Task, cursors: tuple[int, ...]) -> None:
        task.cursors = cursors
        task.next_day = None
        task.waiting_calendar = False

    def _reset_cursors(self, svc: _Service, task: _Task, now_us: int) -> None:
        cursors = self._cursors_at(task.schedule, now_us)
        self._record(methodcaller("set_cursors", svc.id, task.name, cursors))
        self._move_cursors(task, cursors)

    @staticmethod
    def _scheduled(svc: _Service, task: _Task) -> bool:
        """Whether the user wants the task to run on its own."""
        return (
            svc.row.desired == "running"
            and not svc.row.sched_paused
            and task.row.enabled
            and not task.cfg.missing
        )

    def _next_fire(self, svc: _Service, task: _Task, now_us: int) -> Fire | None:
        if not self._scheduled(svc, task):
            task.next_day = None
            return None
        today = task.schedule.local_day(now_us)
        if task.next_day != today:
            task.next = task.schedule.next_fire(task.cursors, self._is_trading_day)
            task.next_day = today
        return task.next

    def _fire(self, svc: _Service, task: _Task, now_us: int) -> None:
        """Record every time that has come, and queue at most one of them."""
        fire = self._next_fire(svc, task, now_us)
        if fire is None or now_us < fire.slot_us:
            return
        assumed: set[str] = set()

        def trading_day(day: str) -> bool | None:
            """Almost every weekday is one, so an unknown day counts as one: ``trading`` runs, ``closed`` does not."""
            known = self._is_trading_day(day)
            if known is None and self._calendar_settled():
                assumed.add(day)
                return True
            return known

        ev = task.schedule.evaluate(
            task.cursors,
            now_us,
            start_deadline_s=task.cfg.start_deadline_s,
            is_trading_day=trading_day,
            recorded=partial(self.store.slot_recorded, svc.id, task.name),
        )
        if ev.due is None and not ev.skips and ev.cursors == task.cursors:
            task.waiting_calendar = ev.waiting_calendar
            return

        skips = [_Skipped(s.slot_us, s.last_slot_us, s.count, s.reason, s.source, s.has_times) for s in ev.skips]
        ops: list[_Op] = []
        replaced: WorkerRunRow | None = None
        run: WorkerRunRow | None = None
        if ev.due is not None:
            refused = self._refusal(svc, task, ev.due)
            if refused is not None:
                slot = ev.due.slot_us
                skips.append(_Skipped(slot, slot, 1, refused, ev.due.source, ev.due.source == "TIMES"))
            else:
                if task.queued is not None:
                    replaced, op = self._closing(task.queued, "SKIPPED", "superseded")
                    ops.append(op)
                run = WorkerRunRow(
                    run_id=uuid.uuid4().hex, worker_id=svc.id, task=task.name, task_version=task.row.version,
                    source=ev.due.source, state="QUEUED", slot_us=ev.due.slot_us, not_before_us=ev.due.slot_us,
                    deadline_us=ev.due.deadline_us, queued_us=now_us, actor="system",
                    catch_up=ev.due.slot_us < self._catch_up_before_us,
                )  # fmt: skip
        chain, skip_ops = self._skip_records(svc, task, sorted(skips), now_us)
        ops += skip_ops
        if run is not None:
            ops.append(methodcaller("insert", run))
        ops.append(methodcaller("set_cursors", svc.id, task.name, ev.cursors))
        try:
            if not self._try(*ops):
                return
        except sqlite3.IntegrityError:
            log.exception("background worker %s: a time of task %s is already recorded", svc.id, task.name)
            if self._try(methodcaller("set_cursors", svc.id, task.name, ev.cursors)):
                self._move_cursors(task, ev.cursors)
            return

        self._move_cursors(task, ev.cursors)
        task.waiting_calendar = ev.waiting_calendar
        if assumed and task.assumed_day != max(assumed):
            task.assumed_day = max(assumed)
            log.warning(
                "background worker %s: it is not known whether %s is a trading day; task %s treats it as one",
                svc.id, task.assumed_day, task.name,
            )  # fmt: skip
        task.skip = None if run is not None else chain
        if run is not None:
            task.queued = run
        if replaced is not None:
            self._judge(svc, task, replaced)
        for skip in skips:
            if skip.reason == "calendar_unknown" or (skip.has_times and skip.reason == "missed"):
                self._alert_skipped(svc, task, skip.reason, skip.slot_us)

    def _after_eod(self, svc: _Service, task: _Task) -> bool:
        return self._scheduled(svc, task) and any(isinstance(rule, EodRule) for rule in task.schedule.rules)

    def _fire_eod(self, now_us: int) -> None:
        """Queue what :meth:`on_eod_reconciled` announced, at most once a day. Like a fixed time it waits for the
        previous run and replaces a waiting one; what cannot be stored yet is tried again."""
        waiting, self._eod_done = self._eod_done, []
        for i, ev in enumerate(waiting):
            svc = self._services[ev.worker_id]
            task = svc.tasks[ev.task]
            if not self._after_eod(svc, task) or self.store.slot_recorded(svc.id, task.name, ev.slot_us, event=True):
                continue
            deadline_us = ev.at_us + task.cfg.start_deadline_s * _US
            refused = "service_failed" if svc.state == "FAILED" else "missed" if now_us >= deadline_us else None
            told = {"failed_accounts": ev.failed_accounts} if ev.failed_accounts else None
            run = WorkerRunRow(
                run_id=uuid.uuid4().hex, worker_id=svc.id, task=task.name, task_version=task.row.version,
                source="EVENT", state="QUEUED" if refused is None else "SKIPPED", reason=refused, slot_us=ev.slot_us,
                not_before_us=ev.at_us, deadline_us=deadline_us, queued_us=now_us, actor="system",
                finished_us=None if refused is None else now_us, result_json=_json(told) if told else None,
            )  # fmt: skip
            ops: list[_Op] = [methodcaller("insert", run)]
            replaced: WorkerRunRow | None = None
            if refused is None and task.queued is not None:
                replaced, op = self._closing(task.queued, "SKIPPED", "superseded")
                ops.insert(0, op)
            if not self._try(*ops):
                self._eod_done += waiting[i:]
                return
            task.skip = None
            if refused is None:
                task.queued = run
            else:
                self._judge(svc, task, run)
            if replaced is not None:
                self._judge(svc, task, replaced)
            self._dispatch(svc)  # Before a fixed time of this very second would replace it.

    @staticmethod
    def _refusal(svc: _Service, task: _Task, due: Due) -> str | None:
        """Why a due time is passed over at once instead of being queued."""
        if svc.state == "FAILED":
            return "service_failed"
        waiting_retry = task.queued is not None and task.queued.attempt > 1
        if due.source == "TIMES" or waiting_retry:
            return None
        if task.active is not None:
            return "busy"
        return "already_queued" if task.queued is not None else None

    def _skip_records(
        self, svc: _Service, task: _Task, skips: Sequence[_Skipped], now_us: int
    ) -> tuple[WorkerRunRow | None, list[_Op]]:
        """Add to the previous record while the reason and the day stay the same."""
        chain = task.skip
        ops: list[_Op] = []
        day = task.schedule.local_day
        for s in skips:
            if chain is not None and chain.reason == s.reason and day(chain.last_slot_us or 0) == day(s.slot_us):
                changes = {
                    "skip_count": chain.skip_count + s.times, "last_slot_us": s.last_slot_us, "finished_us": now_us
                }  # fmt: skip
                chain = msgspec.structs.replace(chain, **changes)
                ops.append(methodcaller("update_run", chain.run_id, expect=("SKIPPED",), **changes))
                continue
            chain = WorkerRunRow(
                run_id=uuid.uuid4().hex, worker_id=svc.id, task=task.name, task_version=task.row.version,
                source=s.source, state="SKIPPED", reason=s.reason, slot_us=s.slot_us, last_slot_us=s.last_slot_us,
                skip_count=s.times, not_before_us=s.slot_us, deadline_us=s.slot_us, queued_us=now_us,
                finished_us=now_us, actor="system",
            )  # fmt: skip
            ops.append(methodcaller("insert", chain))
        return chain, ops

    def _blocked(self, svc: _Service, task: _Task) -> tuple[str, tuple[str, ...]] | None:
        """What keeps the queued run of ``task`` from starting, and the tasks responsible for it."""
        if svc.state != "RUNNING" or svc.proc is None:
            return "service_unavailable", ()
        if task.active is not None:
            return "busy", (task.name,)
        running = tuple(t.name for t in svc.tasks.values() if t.active is not None)
        if len(running) >= svc.proc.max_parallel:
            return "parallel_limit", running
        return None

    def _expire_queued(self, svc: _Service, task: _Task, now_us: int) -> None:
        run = task.queued
        if run is not None and now_us >= run.deadline_us:
            blocked = self._blocked(svc, task)
            self._end(svc, task, run, "SKIPPED", blocked[0] if blocked is not None else "not_dispatched")

    def _dispatch(self, svc: _Service) -> None:
        """Start queued runs, the one waiting longest first, as far as the service allows."""
        proc = svc.proc
        if svc.state != "RUNNING" or proc is None or proc.link is None:
            return
        now_us = self._clock.now_us()
        waiting = [t for t in svc.tasks.values() if t.queued is not None and t.queued.not_before_us <= now_us]
        for task in sorted(waiting, key=lambda t: t.queued.not_before_us if t.queued is not None else 0):
            run = task.queued
            if run is None or now_us >= run.deadline_us or self._blocked(svc, task) is not None:
                continue
            if not self._writable(self._clock.mono()) or not self._try(
                methodcaller("update_run", run.run_id, expect=("QUEUED",), state="RUNNING", proc_id=proc.proc_id)
            ):
                return
            task.queued = None
            task.active = _Active(
                row=msgspec.structs.replace(run, state="RUNNING", proc_id=proc.proc_id),
                timeout_s=task.cfg.timeout_s,
                start_by_m=self._clock.mono() + START_WITHIN_S + START_REPLY_S,
            )
            # Not queued means the service stopped reading; the run then ends like one that was never answered.
            proc.link.send(
                self._encode(
                    "run",
                    run_id=run.run_id,
                    task=task.name,
                    slot_us=run.slot_us,
                    source=run.source,
                    attempt=run.attempt,
                    catch_up=run.catch_up,
                    params=task.cfg.params,
                    start_before_us=now_us + int(START_WITHIN_S * _US),
                    **_failed_accounts(run),
                )
            )

    def _on_started(self, svc: _Service, proc: _Proc, active: _Active) -> None:
        if active.row.started_us is not None:
            return
        now_us = self._clock.now_us()
        active.row = msgspec.structs.replace(active.row, started_us=now_us)
        active.timeout_m = self._clock.mono() + active.timeout_s
        self._record(methodcaller("update_run", active.row.run_id, expect=_OPEN_STATES, started_us=now_us))
        if active.row.state == "CANCELLING" and proc.link is not None:
            # The first request may have arrived before the run existed.
            active.cancel_m = self._clock.mono()
            proc.link.send(self._encode("cancel", run_id=active.row.run_id))

    def _not_started(self, svc: _Service, task: _Task, run: WorkerRunRow) -> None:
        if run.state == "CANCELLING":
            self._end(svc, task, run, "CANCELLED", "cancelled_before_start")
        else:
            self._end(svc, task, run, "SKIPPED", "dispatch_timeout")

    def _on_finished(self, svc: _Service, proc: _Proc, task: _Task, run: WorkerRunRow, msg: _Finished) -> None:
        result = {
            key: svc.redactor.redact_value(value)
            for key, value in (
                ("summary", msg.summary), ("error", msg.error), ("data", msg.data), ("data_dropped", msg.data_dropped)
            )
            if value is not None
        }  # fmt: skip
        if msg.status == "succeeded":
            self._end(svc, task, run, "SUCCEEDED", None, result)
        elif run.state == "CANCELLING":
            state: RunState = "TIMED_OUT" if run.reason == "timeout" else "CANCELLED"
            self._end(svc, task, run, state, run.reason, result)
        elif msg.status == "failed":
            self._end(svc, task, run, "FAILED", None, result)
        else:  # Cancelled by the service because it is stopping.
            why = proc.stop_reason or "crashed"
            self._interrupt(svc, task, run, why)

    def _tick_runs(self, svc: _Service, proc: _Proc, now_m: float) -> None:
        for task in svc.tasks.values():
            active = task.active
            if active is None:
                continue
            if active.row.started_us is None:
                if now_m >= active.start_by_m:
                    self._not_started(svc, task, active.row)
            elif active.timeout_m is not None and now_m >= active.timeout_m:
                if active.row.state == "RUNNING":
                    self._cancel_active(svc, proc, active, "timeout")
                elif active.cancel_m is not None and now_m >= active.cancel_m + CANCEL_WAIT_S:
                    log.warning("background worker %s: task %s does not end; restarting", svc.id, task.name)
                    self._stop_proc(svc, "recover", "task_stuck", force=True)
                    svc.detail = task.name
                    return

    def _cancel_active(self, svc: _Service, proc: _Proc, active: _Active, reason: str, *ops: _Op) -> None:
        active.row = msgspec.structs.replace(active.row, state="CANCELLING", reason=reason)
        active.cancel_m = self._clock.mono()
        self._record(
            methodcaller("update_run", active.row.run_id, expect=("RUNNING",), state="CANCELLING", reason=reason), *ops
        )
        if proc.link is not None:
            proc.link.send(self._encode("cancel", run_id=active.row.run_id))

    # ------------------------------------------------------------------ End of a run

    def _closing(
        self, run: WorkerRunRow, state: RunState, reason: str | None, result: Mapping[str, Any] | None = None
    ) -> tuple[WorkerRunRow, _Op]:
        changes: dict[str, Any] = {"state": state, "reason": reason, "finished_us": self._clock.now_us()}
        if result:
            changes["result_json"] = _json({**_failed_accounts(run), **result})
        return (
            msgspec.structs.replace(run, **changes),
            methodcaller("update_run", run.run_id, expect=_OPEN_STATES, **changes),
        )

    def _end(
        self,
        svc: _Service,
        task: _Task,
        run: WorkerRunRow,
        state: RunState,
        reason: str | None,
        result: Mapping[str, Any] | None = None,
    ) -> None:
        """Close ``run``; a retry is recorded with it, so that a crash in between cannot lose it."""
        done, op = self._closing(run, state, reason, result)
        if task.active is not None and task.active.row.run_id == run.run_id:
            task.active = None
        if task.queued is not None and task.queued.run_id == run.run_id:
            task.queued = None
        # Whatever ended it in the end, a run the user gave up is neither retried nor a failure.
        given_up = run.state == "CANCELLING" and run.reason == "user_cancel"
        retry = None if given_up else self._retry_of(svc, task, done)
        self._record(op, *([methodcaller("insert", retry)] if retry is not None else []))
        if state != "SKIPPED":
            task.last = done
        if retry is not None:
            task.queued = retry
            task.skip = None
        elif not self._locked and (not given_up or state == "SUCCEEDED"):
            self._judge(svc, task, done)

    def _retry_of(self, svc: _Service, task: _Task, done: WorkerRunRow) -> WorkerRunRow | None:
        if (
            done.source == "MANUAL"
            or done.state not in ("FAILED", "TIMED_OUT", "INTERRUPTED")
            or done.reason == "service_stopped"
            or done.attempt >= task.cfg.max_attempts
            or task.queued is not None
            or self._locked
            or not self._scheduled(svc, task)
        ):
            return None
        now_us = self._clock.now_us()
        not_before_us = now_us + task.cfg.retry_interval_s * _US
        told = _failed_accounts(done)
        return msgspec.structs.replace(
            done, run_id=uuid.uuid4().hex, seq=None, state="QUEUED", attempt=done.attempt + 1, reason=None,
            task_version=task.row.version, proc_id=None, not_before_us=not_before_us,
            deadline_us=not_before_us + task.cfg.start_deadline_s * _US, queued_us=now_us, started_us=None,
            finished_us=None, result_json=_json(told) if told else None,
        )  # fmt: skip

    def _judge(self, svc: _Service, task: _Task, done: WorkerRunRow) -> None:
        """Alert about a run that ended for good."""
        if done.state == "SUCCEEDED":
            if task.failed_alert_us is not None:
                task.failed_alert_us = None
                self._alert(
                    svc, "WORKER_RECOVERED", "INFO", "succeeded again", task=task.name, notify=True,
                    after="WORKER_TASK_FAILED",
                )  # fmt: skip
            return
        if done.source == "MANUAL" or done.state == "CANCELLED":
            return
        if done.state == "SKIPPED":
            # The end of a waiting retry means that its time failed for good, unless the user ended it.
            if done.reason in _QUIET_SKIPS and not (done.reason == "superseded" and done.attempt > 1):
                return
            if done.attempt == 1:
                if done.source in ("TIMES", "EVENT"):
                    self._alert_skipped(svc, task, done.reason or "", done.slot_us or 0, event=done.source == "EVENT")
                return
        elif done.reason in ("service_stopped", "service_restarted"):
            return
        elif done.attempt < task.cfg.max_attempts and not self._scheduled(svc, task):
            return
        now_us = self._clock.now_us()
        if task.failed_alert_us is not None and 0 <= now_us - task.failed_alert_us < FAILED_ALERT_EVERY_US:
            return
        task.failed_alert_us = now_us
        # If a retry never started, the attempt before it tells what went wrong.
        made = done if done.state != "SKIPPED" or task.last is None else task.last
        error = msgspec.json.decode(made.result_json).get("error") if made.result_json else None
        no_retry = f"; no further attempt ({done.reason})" if made is not done else ""
        self._alert(
            svc, "WORKER_TASK_FAILED", "ERROR",
            f"failed after {made.attempt} attempt(s): {error or made.reason or made.state}{no_retry}",
            task=task.name, run_id=made.run_id, state=made.state, reason=done.reason, slot_us=done.slot_us,
        )  # fmt: skip

    def _alert_skipped(
        self, svc: _Service, task: _Task, reason: str, slot_us: int, *, event: bool = False
    ) -> None:
        today = task.schedule.local_day(self._clock.now_us())
        if svc.state == "FAILED" or task.skip_alert_day == today:
            return
        task.skip_alert_day = today
        planned = datetime.datetime.fromtimestamp(slot_us // _US, self._clock.tz)
        when = f"{planned:at %Y-%m-%d %H:%M:%S}" if not event else f"{planned:after the reconciliation of %Y-%m-%d}"
        self._alert(
            svc, "WORKER_TASK_SKIPPED", "WARNING", f"did not run {when} ({reason})",
            task=task.name, reason=reason, slot_us=slot_us,
        )  # fmt: skip

    def _prune(self, now_m: float, now_us: int) -> None:
        """Delete old run records, one small batch per second."""
        if not self._prune_queue:
            if now_m < self._next_prune_m:
                return
            self._next_prune_m = now_m + _PRUNE_PERIOD_S
            self._prune_queue.extend((svc.id, name) for svc in self._services.values() for name in svc.tasks)
            return
        worker_id, task = self._prune_queue[0]
        deleted = 0

        def prune(tx: WorkerTx) -> None:
            nonlocal deleted
            deleted = tx.prune_runs(
                worker_id,
                task,
                keep=RUNS_KEPT_PER_TASK,
                older_than_us=now_us - self._cfg.runs_retention_days * 86_400 * _US,
                limit=_PRUNE_BATCH,
            )

        if self._try(prune) and deleted < _PRUNE_BATCH:
            self._prune_queue.popleft()

    # ------------------------------------------------------------------ User operations

    def _require(self, worker_id: str) -> _Service:
        svc = self._services.get(worker_id)
        if svc is None:
            raise GatewayError(E_NOT_FOUND, f"background worker {worker_id!r} not found")
        return svc

    def _require_known(self, worker_id: str) -> None:
        self._require(worker_id)

    def _require_task(self, svc: _Service, task: str) -> _Task:
        found = svc.tasks.get(task)
        if found is None:
            raise GatewayError(E_NOT_FOUND, f"background worker {svc.id!r} has no task {task!r}")
        return found

    def _require_usable(self) -> None:
        """Starting and dispatching must be possible right now."""
        if (reason := self.unavailable_reason) is not None:
            raise _conflict(reason, f"background workers are unavailable: {reason}")
        if self._stopping:
            raise _conflict("shutting_down", "gateway is shutting down")
        if self._locked:
            raise _conflict("restore_pending", "gateway is locked until the restored backup is confirmed")
        if self.store.safe_mode:
            raise GatewayError(E_SAFE_MODE, "gateway is in SAFE_MODE", data={"reason": "safe_mode"})

    @staticmethod
    def _require_proc(svc: _Service, expected_proc_id: str | None) -> None:
        current = svc.proc.proc_id if svc.proc is not None else None
        if current != expected_proc_id:
            raise GatewayError(
                E_CONFLICT,
                f"background worker {svc.id!r} has another process by now",
                data={"reason": "stale_proc", "proc_id": current},
            )

    def _audit(self, actor: str, action: str, target: str, **detail: Any) -> _Op:
        return methodcaller(
            "audit", now_us=self._clock.now_us(), actor=actor, action=action, target=target, detail=detail
        )

    def start(self, worker_id: str, *, actor: str) -> WorkerView:
        svc = self._require(worker_id)
        self._require_usable()
        if svc.row.state != "ACTIVE":
            raise _conflict("archived", f"background worker {worker_id!r} is archived")
        if svc.state not in ("STOPPED", "BACKOFF", "FAILED"):
            raise _conflict("already_active", f"background worker {worker_id!r} is {svc.state}")
        now_us = self._clock.now_us()
        changes = {"desired": "running", "effective_rev": svc.row.current_rev, "updated_us": now_us}
        ops: list[_Op] = [methodcaller("update_worker", worker_id, **changes)]
        # Nothing was planned while the user had it stopped. After a crash or a restart, times were merely missed.
        fresh = [(t, self._cursors_at(t.schedule, now_us)) for t in svc.tasks.values()]
        if svc.row.desired == "running":
            fresh = []
        ops += [methodcaller("set_cursors", worker_id, task.name, cursors) for task, cursors in fresh]
        ops.append(self._audit(actor, "WORKER_START", worker_id, rev=svc.row.current_rev))
        svc.crashes.clear()
        svc.failures = 0
        self._begin(svc, msgspec.structs.replace(svc.row, **changes), "user", actor, *ops)
        for task, cursors in fresh:
            self._move_cursors(task, cursors)
        return self.view(worker_id)

    def stop(self, worker_id: str, *, expected_proc_id: str | None, actor: str) -> WorkerView:
        """Stop for good. Works even if it cannot be stored right now."""
        svc = self._require(worker_id)
        self._require_proc(svc, expected_proc_id)
        if svc.row.desired == "stopped":
            return self.view(worker_id)
        changes = {"desired": "stopped", "updated_us": self._clock.now_us()}
        self._record(
            methodcaller("update_worker", worker_id, **changes),
            self._audit(actor, "WORKER_STOP", worker_id, proc_id=expected_proc_id),
        )
        svc.row = msgspec.structs.replace(svc.row, **changes)
        svc.boot_pending = False
        svc.backoff_m = None
        svc.alerted = None
        for task in svc.tasks.values():
            if task.queued is not None:
                self._end(svc, task, task.queued, "SKIPPED", "service_stopped")
        if svc.proc is not None:
            self._stop_proc(svc, "stop", "user_stop")
        else:
            self._set_state(svc, "STOPPED", "user_stop")
        return self.view(worker_id)

    def restart(self, worker_id: str, *, expected_proc_id: str | None, actor: str) -> WorkerView:
        """Stop, then start with the parameters saved last."""
        svc = self._require(worker_id)
        if svc.proc is None:
            raise _conflict("not_running", f"background worker {worker_id!r} has no process; start it instead")
        self._require_proc(svc, expected_proc_id)
        self._require_usable()
        if svc.state == "STOPPING":
            raise _conflict("already_active", f"background worker {worker_id!r} is STOPPING")
        changes = {"effective_rev": svc.row.current_rev, "updated_us": self._clock.now_us()}
        self._commit(
            methodcaller("update_worker", worker_id, **changes),
            self._audit(actor, "WORKER_RESTART", worker_id, proc_id=expected_proc_id, rev=svc.row.current_rev),
        )
        svc.row = msgspec.structs.replace(svc.row, **changes)
        svc.crashes.clear()
        svc.failures = 0
        svc.proc.actor = actor
        self._stop_proc(svc, "restart", "user_restart")
        return self.view(worker_id)

    def kill(self, worker_id: str, *, expected_proc_id: str | None, actor: str) -> WorkerView:
        """Do not wait for the grace period any longer."""
        svc = self._require(worker_id)
        self._require_proc(svc, expected_proc_id)
        if svc.proc is None or svc.state != "STOPPING":
            raise _conflict("not_stopping", f"background worker {worker_id!r} is not stopping")
        self._record(self._audit(actor, "WORKER_KILL", worker_id, proc_id=expected_proc_id))
        self._kill(svc.proc)
        return self.view(worker_id)

    def run_now(self, worker_id: str, task: str, *, actor: str, request_id: str | None = None) -> RunView:
        """Run once, independent of the rules. The same ``request_id`` never leads to a second run."""
        svc = self._require(worker_id)
        found = self._require_task(svc, task)
        if request_id is not None and self.store.available:
            known = self.store.run_by_request(request_id)
            if known is not None:
                if (known.worker_id, known.task) != (worker_id, task):
                    raise _conflict("request_id_reused", "request_id was already used for another run")
                return self.run_view(known.run_id)
        self._require_usable()
        if svc.state != "RUNNING":
            raise _conflict("service_not_running", f"background worker {worker_id!r} is {svc.state}")
        if found.cfg.missing:
            raise _conflict("task_missing", f"task {task!r} is no longer in the service code")
        if found.active is not None:
            raise _conflict("busy", f"task {task!r} is still running")
        waiting = found.queued
        if waiting is not None and waiting.attempt == 1:
            raise _conflict("already_queued", f"task {task!r} is already waiting to run")
        now_us = self._clock.now_us()
        run = WorkerRunRow(
            run_id=uuid.uuid4().hex, worker_id=worker_id, task=task, task_version=found.row.version,
            source="MANUAL", state="QUEUED", not_before_us=now_us,
            deadline_us=now_us + found.cfg.start_deadline_s * _US, queued_us=now_us, actor=actor,
            request_id=request_id,
        )  # fmt: skip
        replaced = self._closing(waiting, "SKIPPED", "superseded") if waiting is not None else None
        self._commit(
            *([replaced[1]] if replaced is not None else []),
            methodcaller("insert", run),
            self._audit(actor, "WORKER_RUN", f"{worker_id}/{task}", run_id=run.run_id),
        )
        found.queued = run
        found.skip = None
        if replaced is not None:
            self._judge(svc, found, replaced[0])
        self._dispatch(svc)
        return self.run_view(run.run_id)

    def cancel_run(self, worker_id: str, run_id: str, *, actor: str) -> RunView:
        svc = self._require(worker_id)
        audit = self._audit(actor, "WORKER_RUN_CANCEL", f"{worker_id}/{run_id}")
        for task in svc.tasks.values():
            if task.queued is not None and task.queued.run_id == run_id:
                self._record(audit)
                self._end(svc, task, task.queued, "CANCELLED", "user_cancel")
                return self.run_view(run_id)
            if task.active is not None and task.active.row.run_id == run_id and svc.proc is not None:
                if task.active.row.state == "RUNNING":
                    self._cancel_active(svc, svc.proc, task.active, "user_cancel", audit)
                return self.run_view(run_id)
        if self.run_view(run_id).run.worker_id != worker_id:
            raise GatewayError(E_NOT_FOUND, f"run {run_id!r} not found")
        raise _conflict("run_ended", f"run {run_id!r} has already ended")

    async def save_task(
        self,
        worker_id: str,
        task: str,
        *,
        base_version: int,
        actor: str,
        enabled: bool | None = None,
        settings: Mapping[str, Any] | None = None,
    ) -> TaskView:
        """Change rules, limits, parameters or whether the task is enabled. Applies at once, without a restart."""
        svc = self._require(worker_id)
        found = self._require_task(svc, task)
        new = parse_task_settings(settings) if settings is not None else None
        if new is not None and new.params != found.cfg.params:
            await self._check(
                {"entry": svc.saved.entry, "tasks": {task: new.params}, "env_passthrough": _env_names(svc.saved)}
            )
        self._require_active(svc)
        now_us = self._clock.now_us()
        old = found.cfg
        cfg = TaskConfig(**msgspec.structs.asdict(new), title=old.title, missing=old.missing) if new else old
        turn_on = found.row.enabled if enabled is None else enabled
        if turn_on and not found.row.enabled and old.missing:
            raise _conflict("task_missing", f"task {task!r} is no longer in the service code")
        schedule = Schedule(parse_rules(cfg.triggers), self._clock.tz)
        rules_changed = cfg.triggers != old.triggers
        if rules_changed:
            schedule.require_reachable(now_us, self._is_trading_day)
        cursors = found.cursors
        if rules_changed or turn_on != found.row.enabled:
            cursors = self._cursors_at(schedule, now_us)
        changes: dict[str, Any] = {
            "enabled": turn_on, "config_json": _json(cfg), "cursors_json": _json(cursors), "actor": actor,
            "updated_us": now_us,
        }  # fmt: skip
        self._commit(
            methodcaller("update_task", worker_id, task, base_version=base_version, **changes),
            self._audit(
                actor, "WORKER_TASK_SAVE", f"{worker_id}/{task}",
                before=self._audited(found.row.enabled, old), after=self._audited(turn_on, cfg),
            ),
        )  # fmt: skip
        found.row = msgspec.structs.replace(found.row, version=base_version + 1, **changes)
        found.cfg, found.schedule = cfg, schedule
        self._move_cursors(found, cursors)
        if rules_changed or not turn_on:
            self._drop_planned(svc, found, "rule_changed" if turn_on else "task_disabled")
        return self._task_view(svc, found)

    @staticmethod
    def _audited(enabled: bool, cfg: TaskConfig) -> dict[str, Any]:
        return {"enabled": enabled} | cfg.settings()

    def _drop_planned(self, svc: _Service, task: _Task, reason: str) -> None:
        if task.queued is not None and task.queued.source != "MANUAL":
            self._end(svc, task, task.queued, "SKIPPED", reason)

    def set_paused(self, worker_id: str, paused: bool, *, actor: str) -> WorkerView:
        """Pause or resume the rules of all tasks. The process and manual runs are not affected."""
        svc = self._require(worker_id)
        self._require_active(svc)
        if svc.row.sched_paused == paused:
            return self.view(worker_id)
        now_us = self._clock.now_us()
        changes = {"sched_paused": paused, "updated_us": now_us}
        self._commit(
            methodcaller("update_worker", worker_id, **changes),
            self._audit(actor, "WORKER_PAUSE" if paused else "WORKER_RESUME", worker_id),
        )
        svc.row = msgspec.structs.replace(svc.row, **changes)
        for task in svc.tasks.values():
            if paused:
                self._drop_planned(svc, task, "sched_paused")
            else:
                self._reset_cursors(svc, task, now_us)
        return self.view(worker_id)

    async def save_params(
        self,
        worker_id: str,
        *,
        base_rev: int,
        params: Mapping[str, Any],
        env_passthrough: Sequence[str],
        actor: str,
        note: str | None = None,
    ) -> WorkerView:
        """Store a new revision; it takes effect when the user starts or restarts the service."""
        svc = self._require(worker_id)
        cfg = await self._checked_config(svc.saved.entry, params, env_passthrough)
        self._require_active(svc)
        now_us = self._clock.now_us()
        self._commit(
            methodcaller(
                "save_rev", worker_id, base_rev=base_rev, config_json=_json(cfg), actor=actor, now_us=now_us, note=note
            ),
            self._audit(
                actor, "WORKER_SAVE", worker_id,
                before=msgspec.to_builtins(svc.saved), after=msgspec.to_builtins(cfg),
            ),
        )  # fmt: skip
        svc.saved = cfg
        svc.row = msgspec.structs.replace(svc.row, current_rev=base_rev + 1, updated_us=now_us)
        self._learn_secrets(svc, cfg)
        return self.view(worker_id)

    async def create(
        self,
        worker_id: str,
        *,
        entry: str,
        params: Mapping[str, Any],
        env_passthrough: Sequence[str] = (),
        display_name: str | None = None,
        actor: str,
    ) -> WorkerView:
        """Add a stopped service with all its tasks disabled."""
        if WORKER_ID_RE.fullmatch(worker_id) is None or is_windows_reserved_sid(worker_id):
            raise _invalid("worker_id", "must be 1 to 61 letters, digits, '_', '.' or '-', starting with a letter")
        if ENTRY_RE.fullmatch(entry) is None:
            raise _invalid("entry", "must match workers.<module>:<Class>")
        self._require_usable()
        described = (await self.describe_entries())["entries"].get(entry)
        if described is None:
            raise _invalid("entry", f"{entry} is not an available entry")
        cfg = await self._checked_config(entry, params, env_passthrough)
        self._require_usable()
        norm = normalize_strategy_id(worker_id)
        if any(svc.row.worker_id_norm == norm for svc in self._services.values()):
            raise _conflict("exists", f"background worker {worker_id!r} already exists")
        if sum(svc.row.state == "ACTIVE" for svc in self._services.values()) >= MAX_WORKERS:
            raise _conflict("too_many_workers", f"at most {MAX_WORKERS} background workers")
        now_us = self._clock.now_us()
        row = WorkerRow(
            worker_id=worker_id, worker_id_norm=norm, current_rev=1, created_us=now_us, updated_us=now_us,
            display_name=display_name,
        )  # fmt: skip
        tasks = [
            self._new_task_row(worker_id, code, actor, now_us)
            for code in msgspec.convert(described["tasks"], list[_CodeTask])
        ]
        rev = WorkerRevRow(worker_id=worker_id, rev=1, config_json=_json(cfg), actor=actor, created_us=now_us)
        self._commit(
            *(methodcaller("insert", item) for item in (row, rev, *tasks)),
            self._audit(actor, "WORKER_CREATE", worker_id, config=msgspec.to_builtins(cfg)),
        )
        svc = _Service(row=row, saved=cfg)
        svc.tasks = {task.task: self._make_task(task, now_us) for task in tasks}
        self._learn_secrets(svc, cfg)
        self._services[worker_id] = svc
        return self.view(worker_id)

    def archive(self, worker_id: str, *, actor: str) -> WorkerView:
        """Retire a stopped service. Its id stays taken; history and logs stay readable."""
        svc = self._require(worker_id)
        self._require_active(svc)
        if svc.proc is not None or svc.state != "STOPPED" or svc.row.desired != "stopped":
            raise _conflict("not_stopped", f"background worker {worker_id!r} must be stopped first")
        changes = {"state": "ARCHIVED", "updated_us": self._clock.now_us()}
        self._commit(
            methodcaller("update_worker", worker_id, **changes), self._audit(actor, "WORKER_ARCHIVE", worker_id)
        )
        svc.row = msgspec.structs.replace(svc.row, **changes)
        return self.view(worker_id)

    @staticmethod
    def _require_active(svc: _Service) -> None:
        if svc.row.state != "ACTIVE":
            raise _conflict("archived", f"background worker {svc.id!r} is archived")

    # ------------------------------------------------------------------ Entries and validation

    async def describe_entries(self) -> dict[str, Any]:
        """``{"entries": {...}, "errors": {...}}`` of the files under ``workers/``."""
        code, out, err = await self._tool("describe", b"")
        if code != 0 or not isinstance(out, dict) or "entries" not in out:
            raise GatewayError(E_INVALID_PARAM, f"listing the available workers failed (exit {code}): {err}")
        return out

    async def _checked_config(
        self, entry: str, params: Mapping[str, Any], env_passthrough: Sequence[str]
    ) -> ServiceConfig:
        cfg = ServiceConfig(entry=entry, params=dict(params), env_passthrough=sorted(set(env_passthrough)))
        names = _env_names(cfg)
        refused = [name for name in names if name not in self._cfg.env_allowlist]
        if refused:
            raise _invalid("env_passthrough", f"{refused[0]} is not in worker_runner.env_allowlist")
        if len(names) > MAX_ENV_NAMES:
            raise _invalid("env_passthrough", f"at most {MAX_ENV_NAMES} variables")
        if len(_json(cfg.params)) > MAX_PARAMS_BYTES:
            raise _invalid("params", f"larger than {MAX_PARAMS_BYTES} bytes")
        self._identities.parse_access(cfg.params)
        await self._check({"entry": entry, "params": cfg.params, "env_passthrough": names})
        return cfg

    async def _check(self, request: Mapping[str, Any]) -> None:
        """Validate parameters against the types the service code declares, in a process without any secret."""
        code, out, err = await self._tool("check", msgspec.json.encode(request))
        if isinstance(out, dict) and out.get("ok") is True and code == 0:
            return
        if isinstance(out, dict) and "error" in out:
            raise GatewayError(E_INVALID_PARAM, str(out["error"]), data={"field": out.get("field") or "params"})
        raise GatewayError(
            E_INVALID_PARAM, f"validating the parameters failed (exit {code}): {err}", data={"field": "params"}
        )

    async def _tool(self, command: str, payload: bytes) -> tuple[int, Any, str]:
        if self._closed or self._stopping:
            raise _conflict("shutting_down", "gateway is shutting down")
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(self._tool_executor, self._run_tool, self._argv(command), payload)
        except subprocess.TimeoutExpired:
            raise GatewayError(
                E_INVALID_PARAM,
                f"service code did not finish loading within {TOOL_TIMEOUT_S:.0f} s",
                data={"field": "entry", "reason": "check_timeout"},
            ) from None
        except OSError as exc:
            raise GatewayError(E_INVALID_PARAM, f"cannot start the worker runtime: {exc}") from exc

    def _run_tool(self, argv: list[str], payload: bytes) -> tuple[int, Any, str]:
        """Blocking. Whatever happens, the process and its children are gone afterwards."""
        with tempfile.TemporaryFile() as err:
            proc, job = spawn_process(
                argv,
                env=self._base_env(),
                stderr_fd=os.dup(err.fileno()),
                stdout_pipe=True,
                job_required=False,
                name="qgw_worker",
                logger=log,
            )
            self._tools.add((proc, job))
            try:
                if self._closed:
                    raise _conflict("shutting_down", "gateway is shutting down")
                out, _ = proc.communicate(payload, timeout=TOOL_TIMEOUT_S)
            finally:
                self._tools.discard((proc, job))
                if proc.poll() is None:
                    kill_process_tree(proc, job)
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=_REAP_WAIT_S)
                reap_process_group(proc.pid)
                job.close()
                if proc.stdout is not None:
                    proc.stdout.close()
            err.seek(max(0, err.seek(0, os.SEEK_END) - 1000))
            tail = err.read().decode("utf-8", "replace").strip()
        try:
            parsed = json.loads(out)
        except ValueError:
            parsed = None
        return proc.returncode, parsed, tail[-300:]

    # ------------------------------------------------------------------ Views

    def _run_span(self, worker_id: str, run_id: str) -> RunSpan | None:
        try:
            run = self.run_view(run_id).run
        except GatewayError:
            return None
        if run.worker_id != worker_id:
            return None
        ended = None if run.state in _OPEN_STATES else run.finished_us
        return RunSpan(run_id, run.started_us, ended)

    def run_view(self, run_id: str) -> RunView:
        for svc in self._services.values():
            for task in svc.tasks.values():
                if task.queued is not None and task.queued.run_id == run_id:
                    return self._queued_view(svc, task, task.queued)
                if task.active is not None and task.active.row.run_id == run_id:
                    return self._active_view(task.active)
                if task.last is not None and task.last.run_id == run_id:
                    return RunView(task.last)
        row = self.store.run(run_id)
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"run {run_id!r} not found")
        return RunView(row)

    def _active_view(self, active: _Active) -> RunView:
        unanswered = (
            active.row.state == "CANCELLING"
            and active.row.started_us is not None
            and active.cancel_m is not None
            and self._clock.mono() - active.cancel_m >= CANCEL_WAIT_S
        )
        return RunView(active.row, progress=active.progress, cancel_unanswered=unanswered)

    def _queued_view(self, svc: _Service, task: _Task, run: WorkerRunRow) -> RunView:
        if self._clock.now_us() < run.not_before_us:
            return RunView(run, waits_for="retry")
        reason, tasks = self._blocked(svc, task) or (None, ())
        return RunView(run, waits_for=reason, blocked_by=tasks)

    def _task_view(self, svc: _Service, task: _Task) -> TaskView:
        now_us = self._clock.now_us()
        fire = self._next_fire(svc, task, now_us)
        waiting_until = None
        if fire is not None and task.waiting_calendar:
            waiting_until = task.schedule.waiting_until(
                task.cursors, now_us, start_deadline_s=task.cfg.start_deadline_s, is_trading_day=self._is_trading_day
            )
        return TaskView(
            task=task.name,
            title=task.cfg.title or task.name,
            enabled=task.row.enabled,
            missing=task.cfg.missing,
            version=task.row.version,
            settings=task.cfg.settings(),
            rule_texts=tuple(summarize(rule) for rule in task.schedule.rules),
            next_fire_us=fire.slot_us if fire is not None else None,
            next_confirmed=fire is None or fire.confirmed,
            waiting_calendar_until_us=waiting_until,
            active=self._active_view(task.active) if task.active is not None else None,
            queued=self._queued_view(svc, task, task.queued) if task.queued is not None else None,
            last=task.last,
        )

    def view(self, worker_id: str) -> WorkerView:
        svc = self._require(worker_id)
        proc, row = svc.proc, svc.row
        now_m = self._clock.mono()
        window_s = self._cfg.crash_loop.window_s
        dropped = proc.bad_messages + (proc.link.dropped if proc.link is not None else 0) if proc is not None else 0
        return WorkerView(
            worker_id=worker_id,
            display_name=row.display_name,
            archived=row.state == "ARCHIVED",
            desired=row.desired,
            state=svc.state,
            reason=svc.reason,
            detail=svc.detail,
            proc_id=proc.proc_id if proc is not None else None,
            pid=proc.link.pid if proc is not None and proc.link is not None else None,
            rss_bytes=proc.rss_bytes if proc is not None else None,
            started_us=proc.started_us if proc is not None else None,
            ready_us=proc.ready_us if proc is not None else None,
            restart_in_s=max(0.0, svc.backoff_m - now_m) if svc.backoff_m is not None else None,
            crashes=sum(now_m - at <= window_s for at in svc.crashes),
            bad_messages=dropped,
            max_parallel=proc.max_parallel if proc is not None and proc.ready_us is not None else None,
            entry=svc.saved.entry,
            params=svc.saved.params,
            env_passthrough=svc.saved.env_passthrough,
            gateway_access=declared_access(svc.saved.params),
            current_rev=row.current_rev,
            effective_rev=row.effective_rev,
            unapplied_changes=row.effective_rev is not None and row.effective_rev != row.current_rev,
            sched_paused=row.sched_paused,
            tasks=tuple(self._task_view(svc, task) for task in svc.tasks.values()),
        )

    def views(self) -> list[WorkerView]:
        return [self.view(worker_id) for worker_id in sorted(self._services)]

    def overview(self) -> dict[str, Any]:
        """All services, and what the user must know to understand why nothing starts or fires."""
        now_us = self._clock.now_us()
        today = datetime.datetime.fromtimestamp(now_us // _US, self._clock.tz).strftime("%Y%m%d")
        return {
            "available": self.unavailable_reason is None,
            "unavailable_reason": self.unavailable_reason,
            "restore_pending": self._locked,
            "now_us": now_us,
            "timezone": self.runner.timezone,
            "calendar": {
                "day": today,
                "trading_day": self._is_trading_day(today),
            },
            "items": [view.to_dict() for view in self.views()],
        }

    def preview(self, triggers: Sequence[Any], *, timeout_s: int | None = None) -> Preview:
        """What the rules would do, computed as for real; rejects what saving would reject. Stores nothing."""
        schedule = Schedule(parse_rules(triggers), self._clock.tz)
        now_us = self._clock.now_us()
        schedule.require_reachable(now_us, self._is_trading_day)
        return schedule.preview(now_us, self._is_trading_day, timeout_s=timeout_s)

    def run_history(
        self,
        worker_id: str,
        *,
        task: str | None = None,
        states: Sequence[str] = (),
        day: str | None = None,
        before: int | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        """Newest first; ``next_before`` continues after this page and is not moved by new runs.

        ``day`` (``YYYYMMDD``) is the day of the planned time, or of the request for a manual run.
        """
        self._require(worker_id)
        if unknown := set(states) - set(get_args(RunState)):
            raise _invalid("state", f"unknown state {sorted(unknown)[0]!r}")
        from_us = to_us = None
        if parse_day(day) is not None and day is not None:
            midnight = datetime.datetime.strptime(day, "%Y%m%d").replace(tzinfo=self._clock.tz)
            from_us = int(midnight.timestamp()) * _US
            to_us = int((midnight + datetime.timedelta(days=1)).timestamp()) * _US
        rows = self.store.runs(
            worker_id,
            task=task,
            states=[state for state in get_args(RunState) if state in states],
            from_us=from_us,
            to_us=to_us,
            before_seq=before,
            limit=limit + 1,
        )
        page = rows[:limit]
        return {
            # Open runs from memory, which knows more about them.
            "items": [
                (self.run_view(row.run_id) if row.state in _OPEN_STATES else RunView(row)).to_dict() for row in page
            ],
            "next_before": page[-1].seq if len(rows) > limit else None,
        }

    def proc_history(self, worker_id: str, *, before: int | None = None, limit: int = 50) -> dict[str, Any]:
        """Starts and ends of the process, newest first; continue with ``next_before``."""
        self._require(worker_id)
        rows = self.store.procs(worker_id, before_us=before, limit=limit + 1)
        page = rows[:limit]
        return {
            "items": [msgspec.structs.asdict(row) for row in page],
            "next_before": page[-1].started_us if len(rows) > limit else None,
        }


__all__ = [
    "ProcState",
    "RunView",
    "ServiceConfig",
    "TaskSettings",
    "TaskView",
    "WorkerManager",
    "WorkerView",
    "parse_task_settings",
]
