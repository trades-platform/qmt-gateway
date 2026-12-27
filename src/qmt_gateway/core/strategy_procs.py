"""Gateway built-in StrategyProcessManager (SPM, R§2, B8).

Architecture note:
SPM deliberately uses ``subprocess.Popen`` + a dedicated 2-thread ``ThreadPoolExecutor`` + per-run
config-writer and ``wait()`` daemon threads (NOT ``asyncio.create_subprocess_exec``). When ZMQ
endpoints are enabled on Windows, Gateway switches to ``WindowsSelectorEventLoopPolicy``
(``qmt_gateway/__main__.py``), which does NOT support ``asyncio.create_subprocess_exec``.

Strict zero-import boundary (enforced by ``import-linter`` contract ``gateway-no-strategy``):
this module NEVER imports ``qgw_strategy`` or ``strategies``; it only spawns the string command
``[python, "-m", "qgw_strategy", "run", sid, "--managed", "--log-dir", L, "--state-dir", S]``.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import os
import re
import signal
import stat
import subprocess
import sys
import time
import uuid
from collections import deque
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Literal

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import GatewayConfig, ResolvedStrategyRunner
from qmt_gateway.constants import E_CONFLICT, E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.cancel_jobs import ShutdownBlocker, enqueue_cancel_job
from qmt_gateway.core.live_preflight import PreflightFacts, PreflightReport, run_live_preflight
from qmt_gateway.core.strategy_logs import clean_reason, read_exit_reason
from qmt_gateway.core.strategy_registry import (
    StrategyRegistry,
    StrategyRevConfig,
    canonical_json,
    is_restricted_switch,
    restricted_switch_cleanup_accounts,
    validate_strategy_rev_config,
)
from qmt_gateway.core.takeover import TakeoverRegistry
from qmt_gateway.core.winjob import WindowsProcessJob, WinJobError
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo
from qmt_gateway.transport.spi import Endpoint, is_canonical_loopback_literal

log = logging.getLogger("qmt_gateway.core.strategy_procs")

ProcState = Literal["STOPPED", "STARTING", "RUNNING", "STOPPING", "RESTART_WAIT", "BACKOFF", "FAILED"]

MAX_CONFIG_LINE_BYTES = 256 * 1024
DEFAULT_CONFIG_TIMEOUT_S = 10.0
STDERR_MAX_FILES = 10
STDERR_CHECK_PERIOD_S = 60.0
PREFLIGHT_BLOCKED = "preflight_blocked"

_STDERR_RE = re.compile(r"^stderr-(\d{8})\.log$")
_POSIX_BASE_ENV_KEYS = ("PATH", "HOME", "LANG", "TZ")
_WIN_BASE_ENV_KEYS = ("SYSTEMROOT", "PATH", "TEMP", "TMP", "USERPROFILE", "PATHEXT")


@dataclass(frozen=True, slots=True)
class StopReport:
    """Aggregated shutdown health returned by ``spm.stop_all()`` and ``GatewayApp.stop()`` (§2.3)."""

    ok: bool
    errors: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class StrategyProcView:
    """Read-only runtime status snapshot for one strategy."""

    sid: str
    state: ProcState
    run_id: str | None
    pid: int | None
    effective_rev: int | None
    target_rev: int | None
    restorable_rev: int | None
    last_exit_code: int | None = None
    last_reason: str | None = None
    crash_count_5m: int = 0
    backoff_until_mono: float | None = None
    job_protected: bool = False
    stderr_path: str | None = None


@dataclass(frozen=True, slots=True)
class StrategyCheckResult:
    """Canonical symbols of a checked config and of the config it replaces."""

    symbols: frozenset[str] = frozenset()
    # None: the replaced config's entry no longer loads, so its symbols are unknown.
    previous_symbols: frozenset[str] | None = frozenset()


def _last_json_object(text: str) -> dict[str, Any] | None:
    """Parse the last line of ``text``; anything a strategy printed on import comes before it."""
    try:
        obj = json.loads(text.strip().split("\n")[-1])
    except ValueError:
        return None
    return obj if isinstance(obj, dict) else None


def _canonical_symbols(items: Any) -> frozenset[str]:
    """Codes from ``check`` output. Older configs may hold ``600519.sh``; codes that could never trade are skipped."""
    out: set[str] = set()
    for item in items:
        for raw in item["values"]:
            try:
                out.add(normalize_symbol(str(raw))[0])
            except GatewayError:
                continue
    return frozenset(out)


@dataclass(slots=True)
class _ActiveRun:
    sid: str
    run_id: str
    action_rev: int
    config_rev: int
    ephemeral_ver: int
    proc: subprocess.Popen[bytes]
    stderr_path: Path
    job: WindowsProcessJob
    started_mono: float
    stopping: bool = False
    kill_deadline_mono: float | None = None
    config_delivered: bool = False
    exited: bool = False
    exit_code: int | None = None


@dataclass(slots=True)
class _SidRuntime:
    state: ProcState = "STOPPED"
    active_run: _ActiveRun | None = None
    last_exit_code: int | None = None
    last_reason: str | None = None
    last_stderr_path: Path | None = None
    crashes: deque[float] = field(default_factory=deque)
    backoff_timer: asyncio.TimerHandle | None = None
    backoff_until_mono: float | None = None
    backoff_action_rev: int = -1
    backoff_target_rev: int | None = None


def select_local_nb_url(urls: Sequence[str]) -> str | None:
    """Pick the first local northbound listener URL (loopback ``tcp://``, ``unix://``, or ``npipe://``, B8-02)."""
    for raw in urls:
        try:
            ep = Endpoint.parse(raw)
        except ValueError:
            continue
        if ep.scheme in ("unix", "npipe"):
            return raw
        if ep.scheme == "tcp" and is_canonical_loopback_literal(ep.host):
            return raw
    return None


def is_widening_revision(
    current_cfg: StrategyRevConfig | None,
    candidate_cfg: StrategyRevConfig,
) -> bool:
    """True if restoring ``candidate_cfg`` would widen permissions relative to ``current_cfg`` (§9.3)."""
    if current_cfg is None:
        return False
    if candidate_cfg.kind != current_cfg.kind:
        return True
    if candidate_cfg.can_trade and not current_cfg.can_trade:
        return True
    if candidate_cfg.observe_all and not current_cfg.observe_all:
        return True
    if set(candidate_cfg.allowed_accounts) - set(current_cfg.allowed_accounts):
        return True
    return False


def _verify_no_symlink_components(root: Path, target_dir: Path) -> None:
    """Refuse symlinked ``root`` or ``target_dir`` (component-by-component ``lstat`` check, §2.2)."""
    root_res = root.resolve()
    cur = root
    if cur.exists() and stat.S_ISLNK(os.lstat(cur).st_mode):
        raise GatewayError(E_INVALID_PARAM, f"symlink refused for strategy log root: {cur}")
    try:
        rel = target_dir.relative_to(root)
    except ValueError:
        raise GatewayError(E_INVALID_PARAM, "strategy log dir escapes log root") from None
    walk = root
    for part in rel.parts:
        walk = walk / part
        if walk.exists() or os.path.lexists(walk):
            st = os.lstat(walk)
            if stat.S_ISLNK(st.st_mode):
                raise GatewayError(E_INVALID_PARAM, f"symlink refused at {walk}")
            if not stat.S_ISDIR(st.st_mode):
                raise GatewayError(E_INVALID_PARAM, f"non-directory component at {walk}")
    if target_dir.exists():
        real_t = target_dir.resolve()
        if real_t != root_res and root_res not in real_t.parents:
            raise GatewayError(E_INVALID_PARAM, f"resolved log dir escapes root: {target_dir}")


def _open_exclusive_stderr(log_root: Path, sid: str, *, max_files: int = STDERR_MAX_FILES) -> tuple[int, Path]:
    """Safely create exclusive ``stderr-NNNNNNNN.log`` under ``log_root/<sid>/`` (no symlink follow, 0o640)."""
    log_root.mkdir(parents=True, exist_ok=True)
    sid_dir = log_root / sid
    _verify_no_symlink_components(log_root, sid_dir)
    sid_dir.mkdir(exist_ok=True)
    _verify_no_symlink_components(log_root, sid_dir)

    existing: list[tuple[int, Path]] = []
    for p in sid_dir.iterdir():
        m = _STDERR_RE.fullmatch(p.name)
        if m is not None and not os.path.islink(p) and p.is_file():
            existing.append((int(m.group(1)), p))
    existing.sort(key=lambda t: t[0])
    nxt = (existing[-1][0] + 1) if existing else 1

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND
    if sys.platform == "win32":
        flags |= os.O_BINARY
    else:
        flags |= getattr(os, "O_NOFOLLOW", 0)

    while True:
        cand = sid_dir / f"stderr-{nxt:08d}.log"
        try:
            fd = os.open(cand, flags, 0o640)
            if sys.platform != "win32":
                os.fchmod(fd, 0o640)
            break
        except FileExistsError:
            nxt += 1

    all_files = existing + [(nxt, cand)]
    if len(all_files) > max_files:
        for _n, old_p in all_files[: len(all_files) - max_files]:
            try:
                old_p.unlink(missing_ok=True)
            except OSError:
                pass
    return fd, cand


def _kill_process_tree(proc: subprocess.Popen[bytes], job: WindowsProcessJob) -> None:
    """Force-kill child and descendants FIRST (unblocks any blocked stdin writer!), then close stdin."""
    if sys.platform == "win32":
        if job.active:
            try:
                job.terminate(1)
            except OSError:
                pass
        try:
            proc.kill()
        except OSError:
            pass
    else:
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except OSError:
                pass
    try:
        if proc.stdin is not None:
            try:
                proc.stdin.close()
            except (OSError, ValueError):
                pass
    except Exception:
        pass


def _write_stop_command_sync(stdin: IO[bytes] | None, mode: str) -> None:
    """Send ``stop:leave\\n`` or ``stop:cancel\\n`` + EOF off the asyncio loop thread (swallows BrokenPipe)."""
    if stdin is None:
        return
    try:
        stdin.write(f"stop:{mode}\n".encode("ascii"))
        stdin.flush()
    except (BrokenPipeError, OSError, ValueError):
        pass
    finally:
        try:
            stdin.close()
        except (BrokenPipeError, OSError, ValueError):
            pass


def _read_stderr_tail(path: Path | None, max_bytes: int = 512) -> str:
    if path is None or not path.is_file():
        return ""
    try:
        data = path.read_bytes()
        if len(data) > max_bytes:
            data = data[-max_bytes:]
        return data.decode("utf-8", errors="replace").strip().splitlines()[-1] if data.strip() else ""
    except OSError:
        return ""


class StrategyProcessManager:
    """Manages local ``kind='managed'`` strategy child processes with CAS, Job Objects, and clean stop (§2)."""

    def __init__(
        self,
        config: GatewayConfig,
        db: Database,
        repo: GatewayRepo,
        registry: StrategyRegistry,
        takeover: TakeoverRegistry,
        calendar: TradingCalendar,
        alerts: AlertSink,
        *,
        runner: ResolvedStrategyRunner,
        clock: Clock | None = None,
        command_builder: Callable[[str, Path, Path], list[str]] | None = None,
        config_timeout_s: float = DEFAULT_CONFIG_TIMEOUT_S,
        nb_url_provider: Callable[[], str | None] | None = None,
        redactor: SecretRedactor | None = None,
        agent_online: Callable[[str], bool] | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.repo = repo
        self.registry = registry
        self.takeover = takeover
        self.calendar = calendar
        self.alerts = alerts
        self._runner = runner
        self._clock = clock or SystemClock()
        self._command_builder = command_builder
        self._config_timeout_s = float(config_timeout_s)
        self._nb_url_provider = nb_url_provider
        self._redactor = redactor
        self._agent_online = agent_online

        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="qgw-spm")
        self._runtimes: dict[str, _SidRuntime] = {}
        self._stopping: bool = False
        self._inflight_spawns: set[asyncio.Future[Any]] = set()
        self._stagger_tasks: set[asyncio.Task[Any]] = set()
        self._pending_stagger_sids: set[str] = set()
        self._prev_clean_stop_us: int | None = None
        self._last_stderr_check_mono: float = self._clock.mono()

    @property
    def stopping(self) -> bool:
        return self._stopping

    @property
    def prev_clean_stop_us(self) -> int | None:
        return self._prev_clean_stop_us

    def bind_nb_url_provider(self, fn: Callable[[], str | None]) -> None:
        self._nb_url_provider = fn

    def _rt(self, sid: str) -> _SidRuntime:
        rt = self._runtimes.get(sid)
        if rt is None:
            rt = _SidRuntime()
            self._runtimes[sid] = rt
        return rt

    def _local_nb_url(self) -> str | None:
        if self._nb_url_provider is not None:
            u = self._nb_url_provider()
            if u:
                picked = select_local_nb_url([u])
                if picked is not None:
                    return picked
        nb = self.config.northbound
        return select_local_nb_url([lc.url for lc in nb.listeners]) if nb is not None else None

    # ------------------------------------------------------------------ Startup normalization (§2.3, §9.4, B06)

    def on_gateway_startup(self) -> dict[str, Any]:
        """Cold-start normalization:
        - Clears all ``strategy_desired.run_id``;
        - Preserves existing ``switch_wait`` (retaining ``target_rev`` & ``action_rev`` across repeated restarts!);
        - Normalizes interrupted restricted switches (``start``/``restart``/``restart_wait``) to ``switch_wait``;
        - Preserves external ``apply``; resets other stale actions to ``none``;
        - Reads and consumes ``meta.spm_clean_stop_us``.
        """
        if self.db.safe_mode:
            return {"normalized_switch_wait": [], "clean_stop_us": None}

        now_us = self._clock.now_us()
        switch_wait_sids: list[str] = []
        clean_stop_us: int | None = None

        with UnitOfWork(self.db) as uow:
            cs_row = uow.execute("SELECT value FROM meta WHERE key = 'spm_clean_stop_us'").fetchone()
            if cs_row is not None:
                try:
                    clean_stop_us = int(str(cs_row[0]))
                except ValueError:
                    clean_stop_us = None
                uow.execute("DELETE FROM meta WHERE key = 'spm_clean_stop_us'")

            rows = uow.execute(
                "SELECT d.sid, d.action, d.target_rev, d.run_id, c.effective_rev, c.state "
                "FROM strategy_desired d JOIN strategy_configs c ON d.sid = c.sid"
            ).fetchall()
            changed = False
            for r in rows:
                sid = str(r["sid"])
                act = str(r["action"])
                tgt_rev = int(r["target_rev"]) if r["target_rev"] is not None else None
                eff_rev = int(r["effective_rev"]) if r["effective_rev"] is not None else None
                run_id = r["run_id"]
                st_state = str(r["state"])

                if act == "switch_wait":
                    # B06 FIX: preserve switch_wait, target_rev, and action_rev verbatim across restarts!
                    if run_id is not None:
                        uow.execute(
                            "UPDATE strategy_desired SET run_id = NULL, updated_us = ? WHERE sid = ?",
                            (now_us, sid),
                        )
                        changed = True
                    self.registry._restart_switch_sids.add(sid)
                    switch_wait_sids.append(sid)
                    continue

                if act == "apply":
                    if run_id is not None:
                        uow.execute(
                            "UPDATE strategy_desired SET run_id = NULL, updated_us = ? WHERE sid = ?",
                            (now_us, sid),
                        )
                        changed = True
                    continue

                if st_state == "ACTIVE" and act in ("start", "restart", "restart_wait") and tgt_rev is not None:
                    old_cfg = self.registry._load_rev_cfg_in_uow(uow, sid, eff_rev) if eff_rev is not None else None
                    new_cfg = self.registry._load_rev_cfg_in_uow(uow, sid, tgt_rev)
                    if is_restricted_switch(old_cfg, new_cfg):
                        # Preserve target_rev and action_rev per §9.4!
                        uow.execute(
                            "UPDATE strategy_desired SET action = 'switch_wait', run_id = NULL, updated_us = ? "
                            "WHERE sid = ?",
                            (now_us, sid),
                        )
                        self.registry._restart_switch_sids.add(sid)
                        switch_wait_sids.append(sid)
                        changed = True
                        continue

                if act != "none" or run_id is not None:
                    uow.execute(
                        "UPDATE strategy_desired SET action = 'none', target_rev = NULL, run_id = NULL, "
                        "updated_us = ? WHERE sid = ?",
                        (now_us, sid),
                    )
                    changed = True

            if changed:
                self.registry.stage_publish(uow)

        self._prev_clean_stop_us = clean_stop_us
        return {"normalized_switch_wait": switch_wait_sids, "clean_stop_us": clean_stop_us}

    # ------------------------------------------------------------------ Restore & 7-check auto-restore gate (§2.3)

    def _load_rev_cfg_readonly(self, sid: str, rev: int) -> StrategyRevConfig | None:
        row = self.db.conn.execute(
            "SELECT kind, config_json FROM strategy_config_revs WHERE sid = ? AND rev = ?",
            (sid, rev),
        ).fetchone()
        if row is None:
            return None
        return StrategyRevConfig.from_json(str(row["config_json"]), expected_kind=str(row["kind"]))

    def list_restorable_strategies(self) -> list[tuple[str, int]]:
        """Return ``[(sid, restorable_rev), ...]`` eligible for 1-click restore (§2.3, §9.3).

        Excludes manually stopped (``desired!='running'``), ``action!='none'`` (incl. ``switch_wait``),
        archived, non-managed, ``FAILED``, missing ``restorable_rev``, and any ``restorable_rev`` that
        would widen permissions relative to current ``effective_rev``!
        """
        out: list[tuple[str, int]] = []
        gen = self.registry.generation
        for sid, snap in sorted(gen.strategies.items()):
            if snap.state != "ACTIVE":
                continue
            if snap.desired.desired != "running" or snap.desired.action != "none":
                continue
            if snap.restorable_rev is None:
                continue
            rt = self._runtimes.get(sid)
            if rt is not None and rt.state in ("STARTING", "RUNNING", "STOPPING", "FAILED"):
                continue
            cand_cfg = self._load_rev_cfg_readonly(sid, snap.restorable_rev)
            if cand_cfg is None or cand_cfg.kind != "managed":
                continue
            if is_widening_revision(snap.effective_config, cand_cfg):
                continue
            out.append((sid, snap.restorable_rev))
        return out

    def check_auto_restore_gate(self, *, web_ready: bool) -> tuple[bool, list[str]]:
        """Evaluate all 7 mandatory host-level checks for automatic boot restore (§2.3)."""
        reasons: list[str] = []
        # 1. not db.safe_mode
        if self.db.safe_mode:
            reasons.append("safe_mode")
        # 3. clean stop marker existed at boot
        if self._prev_clean_stop_us is None:
            reasons.append("no_clean_stop_marker")
        else:
            # 2. previous stop and now are on the same trading day (using Gateway clock tz, N6!)
            prev_day = datetime.datetime.fromtimestamp(
                self._prev_clean_stop_us / 1_000_000.0, tz=self._clock.tz
            ).strftime("%Y%m%d")
            if prev_day != self._clock.trading_day():
                reasons.append("different_trading_day")
        # 5. no restore lock
        pend = self.db.conn.execute("SELECT 1 FROM meta WHERE key = 'restore_pending'").fetchone()
        if pend is not None:
            reasons.append("restore_pending")
        # 6. today is a CONFIRMED trading day (None / False both fail!)
        if self.calendar.is_trading_day(self._clock.trading_day()) is not True:
            reasons.append("not_confirmed_trading_day")
        # 7. Web listener ready
        if not web_ready:
            reasons.append("web_not_ready")
        return (len(reasons) == 0), reasons

    async def restore_last_run(
        self,
        *,
        actor: str,
        sids: Sequence[str] | None = None,
    ) -> list[str]:
        """One-click manual restore of eligible ``restorable_rev`` strategies (optional ``sids`` filter, §2.3)."""
        self._require_not_stopping()
        self._require_runner_enabled()
        eligible = self.list_restorable_strategies()
        if sids is not None:
            wanted = set(sids)
            eligible = [(sid, rev) for sid, rev in eligible if sid in wanted]
        if not eligible:
            return []
        return await self._launch_staggered(eligible, actor=actor)

    async def run_auto_restore(self, *, web_ready: bool, actor: str = "system:auto_restore") -> list[str]:
        """Execute automatic boot restore ONLY if runner enabled, all 7 gate checks pass, and ``auto_restore=True``."""
        if self._stopping or not self._runner.enabled:
            return []
        ok, _reasons = self.check_auto_restore_gate(web_ready=web_ready)
        if not ok:
            return []
        gen = self.registry.generation
        eligible = [
            (sid, rev)
            for sid, rev in self.list_restorable_strategies()
            if gen.strategies[sid].auto_restore
        ]
        if not eligible:
            return []
        return await self._launch_staggered(eligible, actor=actor)

    async def _launch_staggered(self, items: list[tuple[str, int]], *, actor: str) -> list[str]:
        stagger_s = max(0.0, self.config.strategy_runner.restore_stagger_ms / 1000.0)
        started: list[str] = []
        for sid, _rev in items:
            self._pending_stagger_sids.add(sid)
        try:
            for idx, (sid, rev) in enumerate(items):
                if self._stopping:
                    break
                if idx > 0 and stagger_s > 0:
                    await asyncio.sleep(stagger_s)
                    if self._stopping:
                        break
                snap = self.registry.generation.strategies.get(sid)
                if snap is None or snap.desired.action != "none":
                    continue
                try:
                    await self.start_strategy(
                        sid,
                        target_rev=rev,
                        expected_rev=snap.desired.action_rev,
                        expected_run_id=snap.desired.run_id,
                        actor=actor,
                    )
                    started.append(sid)
                except GatewayError as exc:
                    log.warning("restore skip %s: %s", sid, exc.msg)
                    if isinstance(exc.data, dict) and exc.data.get("reason") == PREFLIGHT_BLOCKED:
                        self._show_refused_start(sid, exc)
                finally:
                    self._pending_stagger_sids.discard(sid)
        finally:
            for sid, _rev in items:
                self._pending_stagger_sids.discard(sid)
        return started

    # ------------------------------------------------------------------ Control operations (CAS on action_rev + run_id)

    def _require_not_stopping(self) -> None:
        if self._stopping:
            raise GatewayError(E_CONFLICT, "gateway is shutting down", data={"reason": "shutting_down"})

    def _require_runner_enabled(self) -> None:
        if not self._runner.enabled:
            raise GatewayError(
                E_CONFLICT,
                f"strategy_runner is disabled ({self._runner.reason})",
                data={"reason": "runner_disabled", "runner_disabled_reason": self._runner.reason},
            )

    def _validate_publish_rev(self, sid: str, rev_cfg: StrategyRevConfig) -> None:
        validate_strategy_rev_config(
            rev_cfg,
            sid=sid,
            known_accounts=self.config.accounts,
            env_allowlist=self.config.strategy_runner.env_allowlist,
            is_publish=True,
            alloc_accounts=self.registry.generation.alloc_accounts,
            other_curve_keys=self.registry._other_curve_keys(sid),
        )

    def _run_preflight(self, sid: str, rev_cfg: StrategyRevConfig) -> PreflightReport:
        agents = {*self.config.quotes.source_agents, *(a.agent_id for a in self.config.accounts.values())}
        online = frozenset(a for a in agents if self._agent_online is not None and self._agent_online(a))
        cash = self.db.conn.execute("SELECT account_id, cash_e4 FROM alloc_owners WHERE owner = ?", (sid,)).fetchall()
        return run_live_preflight(
            sid,
            rev_cfg,
            config=self.config,
            alloc_accounts=self.registry.generation.alloc_accounts,
            environ=os.environ,
            facts=PreflightFacts(
                online_agents=online,
                is_trading_day=self.calendar.is_trading_day(self._clock.trading_day()),
                cash_e4={str(r["account_id"]): int(r["cash_e4"]) for r in cash},
            ),
        )

    def _require_preflight(self, sid: str, rev_cfg: StrategyRevConfig) -> None:
        report = self._run_preflight(sid, rev_cfg)
        if report.blockers:
            raise GatewayError(
                E_CONFLICT,
                f"strategy {sid} cannot start: {'; '.join(i.message for i in report.blockers)}",
                data={"reason": PREFLIGHT_BLOCKED, **report.to_dict()},
            )

    def preflight(self, sid: str, *, rev: int | None = None) -> dict[str, Any]:
        """Read-only preflight of the revision ``start_strategy`` would launch (or ``rev``)."""
        snap, _cfg = self._require_managed_active(sid)
        launch_rev = rev if rev is not None else (snap.effective_rev or snap.current_rev)
        rev_cfg = self._load_rev_cfg_readonly(sid, launch_rev)
        if rev_cfg is None:
            raise GatewayError(E_NOT_FOUND, f"revision {launch_rev} of {sid} not found", data={"field": "rev"})
        return {"sid": sid, "rev": launch_rev, **self._run_preflight(sid, rev_cfg).to_dict()}

    @staticmethod
    def _allowed_launch_revs(snap: Any) -> set[int]:
        return {r for r in (snap.current_rev, snap.effective_rev, snap.restorable_rev) if r is not None}

    def _require_managed_active(self, sid: str) -> tuple[Any, StrategyRevConfig]:
        snap = self.registry.generation.strategies.get(sid)
        if snap is None:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
        if snap.state != "ACTIVE":
            raise GatewayError(E_CONFLICT, f"strategy {sid} is archived", data={"reason": "archived"})
        cfg = snap.effective_config or snap.current_config
        if cfg is None or cfg.kind != "managed":
            raise GatewayError(E_CONFLICT, f"strategy {sid} is not managed", data={"reason": "not_managed"})
        return snap, cfg

    async def start_strategy(
        self,
        sid: str,
        *,
        target_rev: int | None = None,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
    ) -> StrategyProcView:
        """Start a managed strategy (validates publish in same UoW BEFORE writing run_id/effective_rev)."""
        self._require_not_stopping()
        self._require_runner_enabled()
        snap, _cur_cfg = self._require_managed_active(sid)
        if snap.desired.action == "switch_wait":
            raise GatewayError(
                E_CONFLICT,
                f"strategy {sid} has pending config switch",
                data={"reason": "switch_pending"},
            )
        rt = self._rt(sid)
        if rt.active_run is not None and not rt.active_run.exited:
            raise GatewayError(E_CONFLICT, f"strategy {sid} is already running", data={"reason": "action_in_progress"})

        rev = target_rev if target_rev is not None else (snap.effective_rev or snap.current_rev)
        if rev not in self._allowed_launch_revs(snap):
            raise GatewayError(
                E_INVALID_PARAM,
                f"target_rev={rev} must be one of current/effective/restorable revisions",
                data={"field": "target_rev"},
            )
        rev_cfg = self._load_rev_cfg_readonly(sid, rev)
        if rev_cfg is None or rev_cfg.kind != "managed":
            raise GatewayError(E_INVALID_PARAM, f"revision {rev} of {sid} is not a managed revision")

        # B8-03: run publish validation before entering switch barrier or persisting run_id!
        self._validate_publish_rev(sid, rev_cfg)
        self._require_preflight(sid, rev_cfg)

        # Check R§9.4 restricted switch barrier before bypassing!
        if snap.effective_config is not None and is_restricted_switch(snap.effective_config, rev_cfg):
            sw = self.registry.request_config_switch(
                sid,
                rev,
                expected_action_rev=expected_rev,
                expected_run_id=expected_run_id,
                actor=actor,
            )
            if not sw.switched:
                return self.view(sid)
            # If switch had zero blockers, it already bumped action_rev and set effective_rev=rev
            expected_rev = self.registry.generation.strategies[sid].desired.action_rev

        self._cancel_backoff_timer(rt)
        # N3: manual / operator start clears prior crash history so a single later crash doesn't instant-loop!
        if actor != "system:backoff":
            rt.crashes.clear()
        run_id = uuid.uuid4().hex
        now_us = self._clock.now_us()

        # Persist run_id + effective_rev BEFORE Popen (re-validate publish in SAME UoW; never touch restorable_rev)
        with UnitOfWork(self.db) as uow:
            rev_cfg_tx = self.registry._load_rev_cfg_in_uow(uow, sid, rev)
            self._validate_publish_rev(sid, rev_cfg_tx)
            cur = uow.execute(
                "UPDATE strategy_desired "
                "SET desired = 'running', action = 'none', action_rev = action_rev + 1, "
                "target_rev = ?, run_id = ?, reason = 'start', actor = ?, updated_us = ? "
                "WHERE sid = ? AND action_rev = ? AND run_id IS ?",
                (rev, run_id, actor, now_us, sid, expected_rev, expected_run_id),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy action revision or run_id",
                    data={"reason": "stale_rev", "resource": "strategy_desired"},
                )
            uow.execute(
                "UPDATE strategy_configs SET effective_rev = ?, updated_us = ? WHERE sid = ?",
                (rev, now_us, sid),
            )
            pub_id = f"spm-pub:{sid}:{rev}:{run_id[:8]}"
            pub_p = {"sid": sid, "rev": rev}
            self.registry.record_alloc_request_in_uow(
                uow, request_id=pub_id, op="publish", params=pub_p, result=pub_p, actor=actor, now_us=now_us
            )
            self.registry._schedule_auto_journal(
                uow, request_id=pub_id, op="publish", actor=actor, params=pub_p, result=pub_p
            )
            self.registry.stage_publish(uow)

        new_action_rev = self.registry.generation.strategies[sid].desired.action_rev
        await self._spawn_child(sid, run_id=run_id, action_rev=new_action_rev, config_rev=rev, rev_cfg=rev_cfg)
        return self.view(sid)

    async def stop_strategy(
        self,
        sid: str,
        *,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str = "manual_stop",
    ) -> StrategyProcView:
        """Stop managed strategy: single-UoW desired=stopped + STOP job -> invalidate takeover -> stdin stop."""
        self._require_not_stopping()
        snap, cur_cfg = self._require_managed_active(sid)
        rt = self._rt(sid)
        self._cancel_backoff_timer(rt)
        now_us = self._clock.now_us()

        has_live = rt.active_run is not None and not rt.active_run.exited
        next_action = "stop" if has_live else "none"
        next_run_id = expected_run_id if has_live else None

        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_desired "
                "SET desired = 'stopped', action = ?, action_rev = action_rev + 1, "
                "target_rev = NULL, run_id = ?, reason = ?, actor = ?, updated_us = ? "
                "WHERE sid = ? AND action_rev = ? AND run_id IS ?",
                (next_action, next_run_id, reason, actor, now_us, sid, expected_rev, expected_run_id),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy action revision or run_id",
                    data={"reason": "stale_rev", "resource": "strategy_desired"},
                )
            # §2.3: use CURRENT effective_rev's stop_orders (NOT target_rev!)
            if cur_cfg.stop_orders == "cancel":
                enqueue_cancel_job(
                    uow,
                    kind="STOP",
                    scope="STRATEGY",
                    scope_id=sid,
                    actor=actor,
                    now_us=now_us,
                    reason=reason,
                )
            self.registry.stage_publish(uow)

        # Synchronously invalidate takeover confirmation in the same loop turn
        self.takeover.invalidate(sid)

        if has_live and rt.active_run is not None:
            rt.state = "STOPPING"
            rt.active_run.stopping = True
            rt.active_run.kill_deadline_mono = self._clock.mono() + float(self.config.strategy_runner.stop_grace_s)
            self._send_stop_off_loop(rt.active_run, "leave")
        else:
            rt.state = "STOPPED"
            rt.last_reason = reason
            self.registry.revoke_ephemeral_secret(sid)
        return self.view(sid)

    async def restart_strategy(
        self,
        sid: str,
        *,
        target_rev: int | None = None,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str = "restart",
    ) -> StrategyProcView:
        """Restart with ``target_rev`` FROZEN at click time (§2.3: later draft saves NEVER sneak in!)."""
        self._require_not_stopping()
        self._require_runner_enabled()
        snap, cur_cfg = self._require_managed_active(sid)
        if snap.desired.action == "switch_wait":
            raise GatewayError(
                E_CONFLICT,
                f"strategy {sid} has pending config switch",
                data={"reason": "switch_pending"},
            )

        frozen_target_rev = target_rev if target_rev is not None else snap.current_rev
        if frozen_target_rev not in self._allowed_launch_revs(snap):
            raise GatewayError(
                E_INVALID_PARAM,
                f"target_rev={frozen_target_rev} must be one of current/effective/restorable revisions",
                data={"field": "target_rev"},
            )
        tgt_cfg = self._load_rev_cfg_readonly(sid, frozen_target_rev)
        if tgt_cfg is None or tgt_cfg.kind != "managed":
            raise GatewayError(E_INVALID_PARAM, f"target_rev {frozen_target_rev} is not a managed revision")
        self._validate_publish_rev(sid, tgt_cfg)
        # Before the running process is stopped: a restart that cannot come back must not take it down.
        self._require_preflight(sid, tgt_cfg)

        rt = self._rt(sid)
        self._cancel_backoff_timer(rt)
        # B8 R2 N7: manual/operator restart clears prior crash history just like start_strategy
        if actor != "system:backoff":
            rt.crashes.clear()
        now_us = self._clock.now_us()
        has_live = rt.active_run is not None and not rt.active_run.exited
        next_action = "restart" if has_live else "restart_wait"
        next_run_id = expected_run_id if has_live else None

        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_desired "
                "SET desired = 'running', action = ?, action_rev = action_rev + 1, "
                "target_rev = ?, run_id = ?, reason = ?, actor = ?, updated_us = ? "
                "WHERE sid = ? AND action_rev = ? AND run_id IS ?",
                (
                    next_action,
                    frozen_target_rev,
                    next_run_id,
                    reason,
                    actor,
                    now_us,
                    sid,
                    expected_rev,
                    expected_run_id,
                ),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy action revision or run_id",
                    data={"reason": "stale_rev", "resource": "strategy_desired"},
                )
            if cur_cfg.stop_orders == "cancel":
                enqueue_cancel_job(
                    uow,
                    kind="STOP",
                    scope="STRATEGY",
                    scope_id=sid,
                    actor=actor,
                    now_us=now_us,
                    reason=reason,
                )
            self.registry.stage_publish(uow)

        self.takeover.invalidate(sid)

        if has_live and rt.active_run is not None:
            rt.state = "RESTART_WAIT"
            rt.active_run.stopping = True
            rt.active_run.kill_deadline_mono = self._clock.mono() + float(self.config.strategy_runner.stop_grace_s)
            self._send_stop_off_loop(rt.active_run, "leave")
        else:
            rt.state = "RESTART_WAIT"
            await self._try_advance_restart_wait(sid)
        return self.view(sid)

    # ------------------------------------------------------------------ Spawn, env, stdin, wait

    def _build_child_env(self, sid: str, run_id: str, secret: str, rev_cfg: StrategyRevConfig) -> dict[str, str]:
        """Strict allowlisted environment: NEVER leaks QGW_WEB_TOKEN or Gateway secrets (§2.2)."""
        base_keys = _WIN_BASE_ENV_KEYS if sys.platform == "win32" else _POSIX_BASE_ENV_KEYS
        env: dict[str, str] = {}
        for k in base_keys:
            v = os.environ.get(k)
            if v is not None:
                env[k] = v
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        env["QGW_RUN_ID"] = run_id
        env["QGW_STRATEGY_SECRET"] = secret

        host_allow = set(self.config.strategy_runner.env_allowlist)
        passed_names: list[str] = []
        for var_name in rev_cfg.env_passthrough:
            if var_name not in host_allow or var_name.startswith("QGW_"):
                continue
            passed_names.append(var_name)
            val = os.environ.get(var_name)
            if val is not None:
                env[var_name] = val
        if passed_names:
            env["QGW_REDACT_ENV_KEYS"] = ",".join(passed_names)
        return env

    def _build_argv(self, sid: str, log_root: Path, state_root: Path) -> list[str]:
        if self._command_builder is not None:
            return self._command_builder(sid, log_root, state_root)
        py = self.config.strategy_runner.python.strip() or sys.executable
        return [
            py,
            "-m",
            "qgw_strategy",
            "run",
            sid,
            "--managed",
            "--log-dir",
            str(log_root),
            "--state-dir",
            str(state_root),
        ]

    async def _spawn_child(
        self,
        sid: str,
        *,
        run_id: str,
        action_rev: int,
        config_rev: int,
        rev_cfg: StrategyRevConfig,
    ) -> None:
        rt = self._rt(sid)
        # Phase 1 race check BEFORE submitting Popen to executor (§2.2 step 7)
        if self._stopping or not self._matches_desired(sid, run_id, action_rev):
            return

        rt.state = "STARTING"
        log_root, state_root = self._runner.log_root, self._runner.state_root
        nb_url = self._local_nb_url()
        # Unreachable while the runner is enabled; never guess an address or directory for a trading process.
        if log_root is None or state_root is None or nb_url is None:
            self._mark_spawn_failed(sid, run_id, "no_local_northbound" if nb_url is None else "no_strategy_dirs")
            return
        # N4: catch state_root mkdir error and transition cleanly to FAILED (never stuck in STARTING!)
        try:
            state_root.mkdir(parents=True, exist_ok=True)
            stderr_fd, stderr_path = _open_exclusive_stderr(log_root, sid)
        except (GatewayError, OSError) as exc:
            self._mark_spawn_failed(sid, run_id, f"spawn_dir_failed:{type(exc).__name__}:{exc}")
            return

        rt.last_stderr_path = stderr_path
        secret, ephem_ver = self.registry.issue_ephemeral_secret(sid)
        child_env = self._build_child_env(sid, run_id, secret, rev_cfg)
        argv = self._build_argv(sid, log_root, state_root)

        cfg_payload = (
            canonical_json(
                {
                    "type": "config",
                    "config_rev": config_rev,
                    "env_allowlist": list(rev_cfg.env_passthrough),
                    "gateway": {"url": nb_url, "gateway_id": self.config.northbound_gateway_id()},
                    "config": rev_cfg.to_dict(),
                }
            )
            + "\n"
        ).encode("utf-8")
        if len(cfg_payload) > MAX_CONFIG_LINE_BYTES:
            os.close(stderr_fd)
            self.registry.revoke_ephemeral_secret(sid, expected_version=ephem_ver)
            self._mark_spawn_failed(sid, run_id, "config_exceeds_256kib")
            return

        loop = asyncio.get_running_loop()

        def _do_popen() -> tuple[subprocess.Popen[bytes], WindowsProcessJob]:
            job = WindowsProcessJob()
            popen_kw: dict[str, Any] = {
                "stdin": subprocess.PIPE,
                "env": child_env,
                "shell": False,
                "close_fds": True,
            }
            if sys.platform == "win32":
                popen_kw["creationflags"] = (
                    getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
                    | getattr(subprocess, "CREATE_NO_WINDOW", 0)
                )
            else:
                popen_kw["start_new_session"] = True
            # Parent stderr FD is closed immediately upon leaving `with` (zero FD leak!)
            with os.fdopen(stderr_fd, "ab") as err_f:
                proc: subprocess.Popen[bytes] = subprocess.Popen(
                    argv,
                    stdout=err_f,
                    stderr=err_f,
                    **popen_kw,
                )
            if sys.platform == "win32":
                try:
                    job.create_and_assign(proc.pid)
                except WinJobError as jexc:
                    if self.config.strategy_runner.windows_job == "required":
                        _kill_process_tree(proc, job)
                        job.close()
                        raise
                    log.warning("best_effort Windows Job Object assign failed for %s: %s", sid, jexc)
            return proc, job

        # N1: track in-flight Popen future so stop_all() awaits it before closing DB / returning StopReport!
        popen_fut = loop.run_in_executor(self._executor, _do_popen)
        self._inflight_spawns.add(popen_fut)
        try:
            proc, job = await popen_fut
        except WinJobError as exc:
            self.registry.revoke_ephemeral_secret(sid, expected_version=ephem_ver)
            self.alerts.emit(
                "STRATEGY_JOB_ASSIGN_FAILED",
                level="CRITICAL",
                msg=f"Windows Job Object assign failed for {sid}: {exc}",
                data={"sid": sid, "run_id": run_id},
            )
            self._mark_spawn_failed(sid, run_id, "job_assign_failed")
            return
        except OSError as exc:
            self.registry.revoke_ephemeral_secret(sid, expected_version=ephem_ver)
            self._mark_spawn_failed(sid, run_id, f"popen_failed:{type(exc).__name__}")
            return
        finally:
            self._inflight_spawns.discard(popen_fut)

        # Phase 2 race check AFTER returning to event loop (§2.2 step 7): kill orphan immediately without registering!
        if self._stopping or not self._matches_desired(sid, run_id, action_rev):
            self.registry.revoke_ephemeral_secret(sid, expected_version=ephem_ver)
            if self._stopping:
                # During shutdown, kill synchronously via executor (or inline if executor shutting down)
                self._kill_and_reap_orphan(proc, job)
            else:
                loop.run_in_executor(self._executor, self._kill_and_reap_orphan, proc, job)
            return

        run = _ActiveRun(
            sid=sid,
            run_id=run_id,
            action_rev=action_rev,
            config_rev=config_rev,
            ephemeral_ver=ephem_ver,
            proc=proc,
            stderr_path=stderr_path,
            job=job,
            started_mono=self._clock.mono(),
        )
        rt.active_run = run
        rt.state = "RUNNING"

        # Dedicated config writer thread with 10s timeout (§9.7)
        self._start_config_writer(run, cfg_payload, loop)
        # Dedicated wait() daemon thread returning exit strictly by run_id
        self._start_wait_thread(run, loop)

    @staticmethod
    def _kill_and_reap_orphan(proc: subprocess.Popen[bytes], job: WindowsProcessJob) -> None:
        _kill_process_tree(proc, job)
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            pass
        job.close()

    def _start_config_writer(
        self,
        run: _ActiveRun,
        payload: bytes,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        cfg_exec = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"qgw-cfg-{run.sid}")

        def _write() -> None:
            try:
                stdin = run.proc.stdin
                if stdin is None:
                    return
                stdin.write(payload)
                stdin.flush()
                run.config_delivered = True
            except (BrokenPipeError, OSError, ValueError):
                pass

        async def _drive() -> None:
            try:
                await asyncio.wait_for(loop.run_in_executor(cfg_exec, _write), timeout=self._config_timeout_s)
            except TimeoutError:
                self._on_config_timeout(run)
            finally:
                cfg_exec.shutdown(wait=False)

        loop.create_task(_drive(), name=f"qgw-cfg-drive-{run.sid}")

    def _on_config_timeout(self, run: _ActiveRun) -> None:
        rt = self._rt(run.sid)
        if rt.active_run is not run or run.exited or run.config_delivered:
            return
        log.error(
            "strategy %s run %s timed out reading stdin config (>%.1fs)",
            run.sid,
            run.run_id,
            self._config_timeout_s,
        )
        run.stopping = True
        rt.state = "FAILED"
        rt.last_reason = "config_timeout"
        self.registry.revoke_ephemeral_secret(run.sid, expected_version=run.ephemeral_ver)
        if not self.db.safe_mode:
            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                    "reason = 'config_timeout', updated_us = ? WHERE sid = ? AND run_id = ?",
                    (now_us, run.sid, run.run_id),
                )
                self.registry.stage_publish(uow)
        self._executor.submit(_kill_process_tree, run.proc, run.job)

    def _start_wait_thread(self, run: _ActiveRun, loop: asyncio.AbstractEventLoop) -> None:
        wait_exec = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f"qgw-wait-{run.sid}")

        def _wait() -> tuple[int, str | None]:
            rc = run.proc.wait()
            # Reap any lingering POSIX descendants in the same process group on clean/crash exit (§2.2)
            if sys.platform != "win32":
                try:
                    os.killpg(run.proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError, OSError):
                    pass
            run.job.close()
            # Exit 4 means another process holds the lock, and status.json is that process's file.
            log_root = self._runner.log_root
            if rc not in (1, 2, 3) or log_root is None:
                return rc, None
            return rc, read_exit_reason(
                log_root, run.sid, run_id=run.run_id, exit_code=rc, redactor=self._redactor
            )

        async def _drive_wait() -> None:
            try:
                rc, exit_reason = await loop.run_in_executor(wait_exec, _wait)
                self._on_child_exit(run.sid, run.run_id, rc, exit_reason)
            finally:
                wait_exec.shutdown(wait=False)

        loop.create_task(_drive_wait(), name=f"qgw-wait-drive-{run.sid}")

    def _send_stop_off_loop(self, run: _ActiveRun, mode: str) -> None:
        try:
            self._executor.submit(_write_stop_command_sync, run.proc.stdin, mode)
        except RuntimeError:
            _write_stop_command_sync(run.proc.stdin, mode)

    def _matches_desired(self, sid: str, run_id: str, action_rev: int) -> bool:
        snap = self.registry.generation.strategies.get(sid)
        if snap is None:
            return False
        return snap.desired.run_id == run_id and snap.desired.action_rev == action_rev

    def _mark_spawn_failed(self, sid: str, run_id: str, reason: str) -> None:
        """Record FAILED on Popen/Job error; NEVER touches ``restorable_rev`` (§2.3, §9.3)."""
        rt = self._rt(sid)
        rt.state = "FAILED"
        rt.last_reason = reason
        if not self._stopping and not self.db.safe_mode:
            now_us = self._clock.now_us()
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                    "reason = ?, updated_us = ? WHERE sid = ? AND run_id = ?",
                    (reason, now_us, sid, run_id),
                )
                self.registry.stage_publish(uow)

    # ------------------------------------------------------------------ Exit state machine (strictly by run_id!)

    def _on_child_exit(self, sid: str, run_id: str, rc: int, exit_reason: str | None = None) -> None:
        rt = self._rt(sid)
        run = rt.active_run
        if run is not None and run.run_id == run_id:
            run.exited = True
            run.exit_code = rc
            rt.active_run = None
            self.registry.revoke_ephemeral_secret(sid, expected_version=run.ephemeral_ver)
        rt.last_exit_code = rc

        snap = self.registry.generation.strategies.get(sid)
        now_us = self._clock.now_us()
        if snap is None or snap.desired.run_id != run_id:
            # Stale run_id -> audit only (already handled e.g. config_timeout or superseded)
            return

        if self._stopping:
            # Gateway stopping: clear run_id, KEEP desired='running' intact so next boot can restore!
            rt.state = "STOPPED"
            rt.last_reason = "gateway_stopping"
            if not self.db.safe_mode:
                with UnitOfWork(self.db) as uow:
                    uow.execute(
                        "UPDATE strategy_desired SET run_id = NULL, updated_us = ? WHERE sid = ? AND run_id = ?",
                        (now_us, sid, run_id),
                    )
                    self.registry.stage_publish(uow)
            return

        act = snap.desired.action
        if act == "stop":
            rt.state = "STOPPED"
            rt.last_reason = snap.desired.reason or "stopped"
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                    "updated_us = ? WHERE sid = ? AND run_id = ?",
                    (now_us, sid, run_id),
                )
                self.registry.stage_publish(uow)
            return

        if act in ("restart", "restart_wait"):
            rt.state = "RESTART_WAIT"
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET action = 'restart_wait', run_id = NULL, updated_us = ? "
                    "WHERE sid = ? AND run_id = ?",
                    (now_us, sid, run_id),
                )
                self.registry.stage_publish(uow)
            asyncio.get_running_loop().create_task(self._try_advance_restart_wait(sid), name=f"qgw-rw-{sid}")
            return

        # action == 'none' (unplanned or clean exit)
        if rc == 0:
            rt.state = "STOPPED"
            rt.last_reason = "exited_clean"
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                    "reason = 'exited_clean', updated_us = ? WHERE sid = ? AND run_id = ?",
                    (now_us, sid, run_id),
                )
                self.registry.stage_publish(uow)
            return

        if rc in (2, 3, 4):
            reason = exit_reason or f"exit_{rc}"
            if rc == 4:
                # §2.3: exit 4 reason comes strictly from THIS run's stderr file, NOT status.json!
                tail = _read_stderr_tail(run.stderr_path if run is not None else rt.last_stderr_path)
                if tail:
                    reason = f"exit_4:{tail[:120]}"
            rt.state = "FAILED"
            rt.last_reason = reason
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                    "reason = ?, updated_us = ? WHERE sid = ? AND run_id = ?",
                    (reason, now_us, sid, run_id),
                )
                self.registry.stage_publish(uow)
            return

        # rc == 1, rc == 5 (managed treats 5 as 1 per §4.1), or killed by signal -> crash + backoff / crash_loop
        now_m = self._clock.mono()
        win_s = float(self.config.strategy_runner.crash_loop.window_s)
        max_crashes = int(self.config.strategy_runner.crash_loop.max_crashes)
        rt.crashes.append(now_m)
        while rt.crashes and (now_m - rt.crashes[0]) > win_s:
            rt.crashes.popleft()

        cause = f":{exit_reason}" if exit_reason else ""
        if len(rt.crashes) >= max_crashes:
            rt.state = "FAILED"
            rt.last_reason = f"crash_loop{cause}"
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                    "reason = ?, updated_us = ? WHERE sid = ? AND run_id = ?",
                    (rt.last_reason, now_us, sid, run_id),
                )
                self.registry.stage_publish(uow)
            self.alerts.emit(
                "STRATEGY_CRASH_LOOP",
                level="CRITICAL",
                msg=f"strategy {sid} crashed {len(rt.crashes)} times within {int(win_s)}s; disabled",
                data={"sid": sid, "crashes": len(rt.crashes), "window_s": int(win_s)},
            )
            return

        # Enter BACKOFF (timer bound to (action_rev, run_id=None))
        with UnitOfWork(self.db) as uow:
            uow.execute(
                "UPDATE strategy_desired SET run_id = NULL, updated_us = ? WHERE sid = ? AND run_id = ?",
                (now_us, sid, run_id),
            )
            self.registry.stage_publish(uow)

        seq = self.config.strategy_runner.backoff_s or [5, 10, 20, 40, 60]
        delay_s = float(seq[min(len(rt.crashes) - 1, len(seq) - 1)])
        cur_snap = self.registry.generation.strategies[sid]
        cur_action_rev = cur_snap.desired.action_rev
        target_rev = cur_snap.effective_rev or cur_snap.current_rev
        rt.state = "BACKOFF"
        rt.last_reason = f"crash_rc_{rc}{cause}"
        rt.backoff_until_mono = now_m + delay_s
        rt.backoff_action_rev = cur_action_rev
        rt.backoff_target_rev = target_rev

        loop = asyncio.get_running_loop()
        rt.backoff_timer = loop.call_later(
            delay_s,
            self._on_backoff_due,
            sid,
            cur_action_rev,
            target_rev,
        )

    def _cancel_backoff_timer(self, rt: _SidRuntime) -> None:
        if rt.backoff_timer is not None:
            rt.backoff_timer.cancel()
            rt.backoff_timer = None
        rt.backoff_until_mono = None
        rt.backoff_action_rev = -1
        rt.backoff_target_rev = None

    def _on_backoff_due(self, sid: str, expected_action_rev: int, target_rev: int) -> None:
        rt = self._rt(sid)
        rt.backoff_timer = None
        rt.backoff_until_mono = None
        if self._stopping or rt.state != "BACKOFF":
            return
        snap = self.registry.generation.strategies.get(sid)
        if (
            snap is None
            or snap.desired.desired != "running"
            or snap.desired.action != "none"
            or snap.desired.action_rev != expected_action_rev
            or snap.desired.run_id is not None
        ):
            return
        asyncio.get_running_loop().create_task(
            self._start_after_backoff(sid, expected_action_rev, target_rev),
            name=f"qgw-backoff-{sid}",
        )

    async def _start_after_backoff(self, sid: str, expected_action_rev: int, target_rev: int) -> None:
        try:
            await self.start_strategy(
                sid,
                target_rev=target_rev,
                expected_rev=expected_action_rev,
                expected_run_id=None,
                actor="system:backoff",
            )
        except GatewayError as exc:
            log.info("backoff start skipped for %s: %s", sid, exc.msg)
            snap = self.registry.generation.strategies.get(sid)
            untouched = snap is not None and snap.desired.action_rev == expected_action_rev
            if untouched and not self._stopping and self._rt(sid).state == "BACKOFF":
                self._show_refused_start(sid, exc)

    def _show_refused_start(self, sid: str, exc: GatewayError) -> None:
        """Nobody waits for an automatic start, so its refusal goes to the strategy's row.

        The database keeps ``desired='running'``: the strategy can be restored once the cause is fixed.
        """
        rt = self._rt(sid)
        rt.state = "FAILED"
        rt.last_reason = clean_reason(exc.msg)

    # ------------------------------------------------------------------ Dual-condition RESTART_WAIT (§2.3)

    def _has_open_cancel_job_for_sid(self, sid: str, allowed_accounts: frozenset[str]) -> bool:
        rows = self.db.conn.execute("SELECT scope, scope_id FROM cancel_jobs WHERE state = 'OPEN'").fetchall()
        for r in rows:
            sc, sc_id = str(r[0]), str(r[1])
            if sc == "GLOBAL" or (sc == "STRATEGY" and sc_id == sid) or (sc == "ACCOUNT" and sc_id in allowed_accounts):
                return True
        return False

    async def _try_advance_restart_wait(self, sid: str) -> None:
        if self._stopping or self.db.safe_mode:
            return
        rt = self._rt(sid)
        if rt.active_run is not None and not rt.active_run.exited:
            return  # Condition 1 not met: old child still alive
        snap = self.registry.generation.strategies.get(sid)
        if snap is None or snap.desired.action != "restart_wait" or snap.desired.target_rev is None:
            return
        frozen_rev = snap.desired.target_rev
        tgt_cfg = self._load_rev_cfg_readonly(sid, frozen_rev)
        if tgt_cfg is None or tgt_cfg.kind != "managed":
            return

        old_accts = frozenset(snap.effective_config.allowed_accounts) if snap.effective_config else frozenset()
        if self._has_open_cancel_job_for_sid(sid, old_accts):
            return  # Condition 2 not met: OPEN cancel job still running

        # If target_rev is a restricted switch, also verify old removed accounts have no open/unproven orders (§9.4)
        if snap.effective_config is not None and is_restricted_switch(snap.effective_config, tgt_cfg):
            cleanup = restricted_switch_cleanup_accounts(snap.effective_config, tgt_cfg)
            with UnitOfWork(self.db) as uow:
                blockers = self.registry._switch_blockers_in_uow(
                    uow, sid, cleanup, today=self._clock.trading_day(), reconciled_accounts=None
                )
            if blockers:
                return

        run_id = uuid.uuid4().hex
        now_us = self._clock.now_us()
        try:
            with UnitOfWork(self.db) as uow:
                # B8-03: re-validate publish inside the SAME UoW before persisting run_id/effective_rev!
                tgt_cfg_tx = self.registry._load_rev_cfg_in_uow(uow, sid, frozen_rev)
                self._validate_publish_rev(sid, tgt_cfg_tx)
                self._require_preflight(sid, tgt_cfg_tx)
                cur = uow.execute(
                    "UPDATE strategy_desired "
                    "SET desired = 'running', action = 'none', action_rev = action_rev + 1, "
                    "run_id = ?, reason = 'restart_spawn', updated_us = ? "
                    "WHERE sid = ? AND action = 'restart_wait' AND action_rev = ? AND run_id IS NULL",
                    (run_id, now_us, sid, snap.desired.action_rev),
                )
                if cur.rowcount != 1:
                    return
                uow.execute(
                    "UPDATE strategy_configs SET effective_rev = ?, updated_us = ? WHERE sid = ?",
                    (frozen_rev, now_us, sid),
                )
                pub_id = f"spm-rpub:{sid}:{frozen_rev}:{run_id[:8]}"
                pub_p = {"sid": sid, "rev": frozen_rev}
                self.registry.record_alloc_request_in_uow(
                    uow,
                    request_id=pub_id,
                    op="publish",
                    params=pub_p,
                    result=pub_p,
                    actor=snap.desired.actor or "system:restart",
                    now_us=now_us,
                )
                self.registry._schedule_auto_journal(
                    uow,
                    request_id=pub_id,
                    op="publish",
                    actor=snap.desired.actor or "system:restart",
                    params=pub_p,
                    result=pub_p,
                )
                self.registry.stage_publish(uow)
        except GatewayError as exc:
            rt.state = "FAILED"
            rt.last_reason = clean_reason(f"restart_invalid_rev:{exc.msg}")
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', action_rev = action_rev + 1, "
                    "target_rev = NULL, reason = ?, updated_us = ? "
                    "WHERE sid = ? AND action = 'restart_wait'",
                    (rt.last_reason, now_us, sid),
                )
                self.registry.stage_publish(uow)
            return

        new_action_rev = self.registry.generation.strategies[sid].desired.action_rev
        await self._spawn_child(sid, run_id=run_id, action_rev=new_action_rev, config_rev=frozen_rev, rev_cfg=tgt_cfg)

    # ------------------------------------------------------------------ Periodic maintenance tick()

    def tick(self) -> None:
        """Called by Gateway 100ms ticker: enforce stop grace kills, advance RESTART_WAIT, check stderr cap."""
        now_m = self._clock.mono()

        # 1. Force-kill any STOPPING / RESTART_WAIT run past stop_grace_s
        for sid, rt in list(self._runtimes.items()):
            run = rt.active_run
            if run is not None and not run.exited and run.kill_deadline_mono is not None:
                if now_m >= run.kill_deadline_mono:
                    run.kill_deadline_mono = None
                    log.warning("strategy %s run %s exceeded stop_grace_s; force killing", sid, run.run_id)
                    self._executor.submit(_kill_process_tree, run.proc, run.job)

        # 2. Advance RESTART_WAIT dual condition
        if not self._stopping and not self.db.safe_mode:
            for sid, snap in list(self.registry.generation.strategies.items()):
                if snap.desired.action == "restart_wait":
                    rt = self._rt(sid)
                    if rt.active_run is None or rt.active_run.exited:
                        try:
                            asyncio.get_running_loop().create_task(
                                self._try_advance_restart_wait(sid), name=f"qgw-rw-tick-{sid}"
                            )
                        except RuntimeError:
                            pass

        # 3. Every 60s check stderr_run_max_mb cap (§2.2)
        if (now_m - self._last_stderr_check_mono) >= STDERR_CHECK_PERIOD_S:
            self._last_stderr_check_mono = now_m
            max_bytes = int(self.config.strategy_runner.stderr_run_max_mb) * 1024 * 1024
            for sid, rt in list(self._runtimes.items()):
                run = rt.active_run
                if run is None or run.exited:
                    continue
                try:
                    sz = run.stderr_path.stat().st_size
                except OSError:
                    continue
                if sz > max_bytes:
                    rt.state = "FAILED"
                    rt.last_reason = "stderr_flood"
                    self.alerts.emit(
                        "STRATEGY_STDERR_FLOOD",
                        level="CRITICAL",
                        msg=f"strategy {sid} stderr exceeded {self.config.strategy_runner.stderr_run_max_mb} MiB",
                        data={"sid": sid, "run_id": run.run_id, "bytes": sz},
                    )
                    if not self.db.safe_mode:
                        now_us = self._clock.now_us()
                        with UnitOfWork(self.db) as uow:
                            uow.execute(
                                "UPDATE strategy_desired SET desired = 'stopped', action = 'none', run_id = NULL, "
                                "reason = 'stderr_flood', updated_us = ? WHERE sid = ? AND run_id = ?",
                                (now_us, sid, run.run_id),
                            )
                            self.registry.stage_publish(uow)
                    self._executor.submit(_kill_process_tree, run.proc, run.job)

    # ------------------------------------------------------------------ Shutdown fence & StopReport (§2.3)

    def begin_shutdown(self) -> None:
        """Synchronous shutdown fence (registered via ``stop_event.add_fence(spm.begin_shutdown)``, §2.3)."""
        self._stopping = True
        for rt in self._runtimes.values():
            self._cancel_backoff_timer(rt)
        for t in list(self._stagger_tasks):
            t.cancel()
        self._stagger_tasks.clear()
        self._pending_stagger_sids.clear()

    async def stop_all(self, *, grace_s: float | None = None) -> StopReport:
        """Parallel ``stop:leave`` across all active managed runs within ``stop_grace_s``, returning ``StopReport``."""
        self.begin_shutdown()
        eff_grace = float(grace_s) if grace_s is not None else float(self.config.strategy_runner.stop_grace_s)
        errors: list[str] = []

        # N1: await any in-flight Popen spawn futures before tearing down runs / closing DB!
        if self._inflight_spawns:
            pending = list(self._inflight_spawns)
            try:
                await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=min(5.0, eff_grace))
            except TimeoutError:
                errors.append("spm_inflight_spawn_timeout")
            # Yield one loop turn so _spawn_child Phase 2 orphan cleanup finishes cleanly
            await asyncio.sleep(0)

        live_runs: list[_ActiveRun] = [
            rt.active_run
            for rt in self._runtimes.values()
            if rt.active_run is not None and not rt.active_run.exited
        ]
        for run in live_runs:
            run.stopping = True
            self._rt(run.sid).state = "STOPPING"
            self._send_stop_off_loop(run, "leave")

        deadline = time.monotonic() + eff_grace
        while any(not r.exited for r in live_runs) and time.monotonic() < deadline:
            await asyncio.sleep(0.05)

        for run in live_runs:
            if not run.exited:
                errors.append(f"spm_force_killed:{run.sid}:{run.run_id}")
                _kill_process_tree(run.proc, run.job)
                try:
                    run.proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    errors.append(f"spm_reap_timeout:{run.sid}:{run.run_id}")
                run.exited = True
                run.job.close()
            self.registry.revoke_ephemeral_secret(run.sid, expected_version=run.ephemeral_ver)

        self._executor.shutdown(wait=False)
        return StopReport(ok=(len(errors) == 0), errors=tuple(errors))

    # ------------------------------------------------------------------ Offline describe / check (§9.8)

    def _minimal_check_env(self) -> dict[str, str]:
        """Minimal environment with ZERO secrets for ``qgw-strategy describe/check`` (§9.8)."""
        base_keys = _WIN_BASE_ENV_KEYS if sys.platform == "win32" else _POSIX_BASE_ENV_KEYS
        env: dict[str, str] = {}
        for k in base_keys:
            v = os.environ.get(k)
            if v is not None:
                env[k] = v
        env["PYTHONUTF8"] = "1"
        env["PYTHONUNBUFFERED"] = "1"
        return env

    async def describe_entries(self, *, strategies_dir: str = "strategies", timeout_s: float = 15.0) -> dict[str, Any]:
        """Run ``qgw-strategy describe`` off-loop in SPM's executor with 15s timeout and no secrets (§9.8)."""
        py = self.config.strategy_runner.python.strip() or sys.executable
        argv = [py, "-m", "qgw_strategy", "describe", "--strategies-dir", strategies_dir]
        env = self._minimal_check_env()

        def _run() -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                argv,
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout_s,
                shell=False,
                close_fds=True,
                check=False,
            )

        loop = asyncio.get_running_loop()
        try:
            cp = await loop.run_in_executor(self._executor, _run)
        except subprocess.TimeoutExpired as exc:
            raise GatewayError(E_INVALID_PARAM, f"strategy describe timed out after {timeout_s}s") from exc
        except OSError as exc:
            raise GatewayError(E_INVALID_PARAM, f"strategy describe failed to launch: {exc}") from exc
        if cp.returncode != 0:
            raise GatewayError(
                E_INVALID_PARAM,
                f"strategy describe failed (exit={cp.returncode}): {(cp.stderr or cp.stdout).strip()[:300]}",
            )
        try:
            data = json.loads(cp.stdout)
        except ValueError as exc:
            raise GatewayError(E_INVALID_PARAM, f"invalid describe output: {exc}") from exc
        if isinstance(data, dict):
            return data
        return {"entries": data}

    async def check_strategy_config(
        self,
        sid: str,
        rev_cfg: StrategyRevConfig,
        *,
        previous: StrategyRevConfig | None = None,
        strategies_dir: str | None = None,
        timeout_s: float = 15.0,
    ) -> StrategyCheckResult:
        """Run ``qgw-strategy check`` off-loop with 15s timeout and ZERO secrets (ref-only check, §9.8).

        ``previous`` is the saved config being replaced; its symbols are read in the same run.
        """
        if rev_cfg.kind not in ("managed", "external_host"):
            return StrategyCheckResult()
        py = self.config.strategy_runner.python.strip() or sys.executable
        argv = [py, "-m", "qgw_strategy", "check", sid]
        if strategies_dir:
            argv.extend(["--strategies-dir", strategies_dir])
        env = self._minimal_check_env()
        req: dict[str, Any] = {
            "type": "config",
            "env_allowlist": list(rev_cfg.env_passthrough),
            "config": rev_cfg.to_dict(),
        }
        has_previous = previous is not None and previous.entry is not None
        if previous is not None and has_previous:
            req["previous_entry"] = previous.entry
            req["previous_params"] = dict(previous.params)
        payload = canonical_json(req)

        def _run() -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                argv,
                input=payload,
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout_s,
                shell=False,
                close_fds=True,
                check=False,
            )

        loop = asyncio.get_running_loop()
        try:
            cp = await loop.run_in_executor(self._executor, _run)
        except subprocess.TimeoutExpired as exc:
            raise GatewayError(E_INVALID_PARAM, f"strategy config check timed out after {timeout_s}s") from exc
        except OSError as exc:
            raise GatewayError(E_INVALID_PARAM, f"strategy config check failed to launch: {exc}") from exc
        if cp.returncode != 0:
            err_msg = (cp.stderr or cp.stdout).strip()
            parsed = _last_json_object(err_msg) or {}
            detail: Any = parsed.get("error", err_msg[:400])
            raise GatewayError(
                E_INVALID_PARAM,
                f"strategy config check failed: {detail}",
                data={"field": parsed.get("field") or "params", "detail": detail},
            )
        out = _last_json_object(cp.stdout)
        try:
            if out is None:
                raise ValueError("no JSON result")
            prev = out["previous_symbols"] if has_previous else []
            return StrategyCheckResult(
                symbols=_canonical_symbols(out["symbols"]),
                previous_symbols=_canonical_symbols(prev) if prev is not None else None,
            )
        except (KeyError, TypeError, ValueError) as exc:
            # Without the symbols a symbol change would go unnoticed, so do not accept the config.
            raise GatewayError(
                E_INVALID_PARAM,
                f"strategy config check returned unusable output ({type(exc).__name__}); "
                "is qgw_strategy in the strategy_runner environment up to date?",
                data={"field": "params"},
            ) from exc

    def has_live_run(self, sid: str) -> bool:
        rt = self._runtimes.get(sid)
        return rt is not None and rt.active_run is not None and not rt.active_run.exited

    # ------------------------------------------------------------------ Overview & safe_to_shutdown probe

    def view(self, sid: str) -> StrategyProcView:
        snap = self.registry.generation.strategies.get(sid)
        rt = self._runtimes.get(sid)
        run = rt.active_run if rt is not None else None
        now_m = self._clock.mono()
        win_s = float(self.config.strategy_runner.crash_loop.window_s)
        crashes_5m = sum(1 for ts in rt.crashes if (now_m - ts) <= win_s) if rt is not None else 0
        err_path: str | None = None
        if run is not None:
            err_path = str(run.stderr_path)
        elif rt is not None and rt.last_stderr_path is not None:
            err_path = str(rt.last_stderr_path)
        return StrategyProcView(
            sid=sid,
            state=rt.state if rt is not None else "STOPPED",
            run_id=run.run_id if run is not None else (snap.desired.run_id if snap is not None else None),
            pid=run.proc.pid if (run is not None and not run.exited) else None,
            effective_rev=snap.effective_rev if snap is not None else None,
            target_rev=snap.desired.target_rev if snap is not None else None,
            restorable_rev=snap.restorable_rev if snap is not None else None,
            last_exit_code=rt.last_exit_code if rt is not None else None,
            last_reason=rt.last_reason if rt is not None else (snap.desired.reason if snap is not None else None),
            crash_count_5m=crashes_5m,
            backoff_until_mono=rt.backoff_until_mono if rt is not None else None,
            job_protected=bool(run.job.active) if run is not None else False,
            stderr_path=err_path,
        )

    def overview(self) -> list[StrategyProcView]:
        sids = sorted(set(self.registry.generation.strategies.keys()) | set(self._runtimes.keys()))
        return [self.view(sid) for sid in sids]

    def shutdown_blockers(self) -> list[ShutdownBlocker]:
        """Runtime probe plugged into ``CancelJobExecutor.safe_to_shutdown()`` (condition 4, §5.2)."""
        blockers: list[ShutdownBlocker] = []
        busy: list[dict[str, Any]] = []
        for sid, rt in sorted(self._runtimes.items()):
            if rt.state in ("STARTING", "RUNNING", "STOPPING", "RESTART_WAIT", "BACKOFF"):
                busy.append({"sid": sid, "state": rt.state})
        if busy:
            blockers.append(
                ShutdownBlocker(
                    code="managed_process_active",
                    detail=f"{len(busy)} managed strategy process(es) active or in backoff/restart_wait",
                    data={"strategies": busy},
                )
            )
        if self._pending_stagger_sids:
            blockers.append(
                ShutdownBlocker(
                    code="pending_stagger_restore",
                    detail=f"{len(self._pending_stagger_sids)} strategy(s) pending staggered restore",
                    data={"strategies": sorted(self._pending_stagger_sids)},
                )
            )
        return blockers


__all__ = [
    "DEFAULT_CONFIG_TIMEOUT_S",
    "MAX_CONFIG_LINE_BYTES",
    "ProcState",
    "StopReport",
    "StrategyProcView",
    "StrategyProcessManager",
    "is_widening_revision",
    "select_local_nb_url",
]
