"""Single-strategy host process implementing strict Step 0->8 lifecycle and exit codes 0..5 (R§4, B7).

Depends on ``qgw_strategy.{live,testing,logsink,config,api}`` — NEVER imports ``qmt_gateway.sdk`` directly.
"""

from __future__ import annotations

import asyncio
import faulthandler
import json
import os
import queue
import random
import signal
import socket
import sys
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from qgw_strategy.api import (
    BrokerAdapter,
    ExecRequest,
    MarketPhase,
    ParentOrderView,
    ParentRef,
    QuoteView,
    StartSnapshot,
    StateStore,
    Strategy,
    StrategyLogger,
    StrategyMode,
    TimerCallback,
)
from qgw_strategy.config import (
    ConfigValidationError,
    RuntimeConfig,
    collect_env_ref_values,
    expand_and_validate_params,
    load_external_env_config,
    load_strategy_class,
    parse_managed_config_json,
    read_stdin_first_line,
    runtime_config_from_dict,
)
from qgw_strategy.exec import (
    ExecConfig,
    ExecJournal,
    ExecJournalProtocol,
    ExecutionManager,
    ExecValidationError,
    parse_exec_config,
)
from qgw_strategy.exec.engine import OnParentCallback, QueryOrdersByCidsFn
from qgw_strategy.live import (
    GatewayBroker,
    IntentLog,
    LiveClientBridge,
    LiveEndView,
    SessionPolicyView,
    current_generation_var,
)
from qgw_strategy.logsink import (
    ProcessLock,
    ProcessLockError,
    RedactingTextStream,
    SecretRedactor,
    SegmentedJsonlSink,
    SinkLogger,
    create_exclusive_stderr_file,
    ensure_private_dir,
    install_step0_redaction,
    write_status_json,
)
from qgw_strategy.testing import FakeBroker, JsonFileStateStore, PaperBroker

HOST_VERSION = "0.2.0"
WORKER_QUEUE_MAX = 10_000
HEARTBEAT_INTERVAL_S = 10.0
CONNECT_WAIT_TIMEOUT_S = 60.0
STOP_CANCEL_BUDGET_S = 8.0
STOP_FLUSH_BUDGET_S = 4.0

EXIT_OK = 0
EXIT_CRASH = 1
EXIT_CONFIG = 2
EXIT_REFUSED = 3
EXIT_DUPLICATE = 4
EXIT_RELOAD = 5

_AUTH_FAIL_EXIT3_CODES = frozenset(
    {
        "E_AUTH_FAILED",
        "E_FORBIDDEN",
        "E_INVALID_PARAM",
        "E_UNSUPPORTED_VERSION",
        "E_UNAUTHENTICATED",
        "E_BAD_FRAME",
    }
)


@dataclass(slots=True)
class _WorkItem:
    kind: str  # "quote" | "order" | "timer" | "resync" | "exec_tick"
    gen: tuple[str, int] | None
    payload: Any


class _HostContext:
    """Runtime ``Context`` supplied to ``Strategy`` callbacks."""

    def __init__(
        self,
        *,
        strategy_id: str,
        mode: StrategyMode,
        accounts: tuple[str, ...],
        params: Any,
        broker: BrokerAdapter,
        state: StateStore,
        log: StrategyLogger,
        bridge: LiveClientBridge,
        register_timer: Callable[[float, str, TimerCallback | None, float, bool], None],
        exec_manager: ExecutionManager,
    ) -> None:
        self._sid = strategy_id
        self._mode = mode
        self._accounts = accounts
        self._params = params
        self._broker = broker
        self._state = state
        self._log = log
        self._bridge = bridge
        self._register_timer = register_timer
        self._exec_manager = exec_manager

    @property
    def strategy_id(self) -> str:
        return self._sid

    @property
    def mode(self) -> StrategyMode:
        return self._mode

    @property
    def accounts(self) -> tuple[str, ...]:
        return self._accounts

    @property
    def params(self) -> Any:
        return self._params

    @property
    def broker(self) -> BrokerAdapter:
        return self._broker

    @property
    def state(self) -> StateStore:
        return self._state

    @property
    def log(self) -> StrategyLogger:
        return self._log

    def now_us(self) -> int:
        return int(time.time() * 1_000_000)

    def is_trading_day(self) -> bool | None:
        return self._bridge.broker.is_trading_day()

    def market_phase(self) -> MarketPhase:
        return self._bridge.broker.market_phase()

    def call_every(
        self,
        seconds: float,
        name: str,
        fn: TimerCallback | None = None,
        *,
        jitter_s: float = 0.0,
        non_trading_day: bool = False,
    ) -> None:
        self._register_timer(seconds, name, fn, jitter_s, non_trading_day)

    async def execute(self, req: ExecRequest) -> ParentRef:
        return await self._exec_manager.execute(req)

    async def cancel_parent(self, ref: ParentRef, reason: str = "strategy") -> None:
        await self._exec_manager.cancel_parent(ref, reason=reason)

    def parents(self, *, active_only: bool = True) -> tuple[ParentOrderView, ...]:
        return self._exec_manager.parents(active_only=active_only)


def _build_exec_manager(
    *,
    broker: BrokerAdapter,
    exec_cfg: ExecConfig,
    journal: ExecJournalProtocol,
    now_us_fn: Callable[[], int],
    market_phase_fn: Callable[[], MarketPhase],
    trading_day_fn: Callable[[], str],
    log: StrategyLogger,
    on_parent_cb: OnParentCallback | None = None,
) -> ExecutionManager:
    """Wire broker-specific ``query_orders_by_cids_fn`` and ``seq_epoch_fn`` into ``ExecutionManager``."""
    query_fn: QueryOrdersByCidsFn | None = None
    seq_epoch_fn: Callable[[], str | None] | None = None
    if isinstance(broker, GatewayBroker):
        query_fn = broker.query_orders_by_cids
        seq_epoch_fn = broker.seq_epoch
    elif isinstance(broker, (PaperBroker, FakeBroker)):
        query_fn = broker.query_orders_by_cids
    else:
        maybe_q = getattr(broker, "query_orders_by_cids", None)
        if callable(maybe_q):
            query_fn = maybe_q
    return ExecutionManager(
        broker=broker,
        config=exec_cfg,
        journal=journal,
        now_us_fn=now_us_fn,
        market_phase_fn=market_phase_fn,
        trading_day_fn=trading_day_fn,
        log=log,
        on_parent_cb=on_parent_cb,
        query_orders_by_cids_fn=query_fn,
        seq_epoch_fn=seq_epoch_fn,
    )


def _check_seq_json_integrity(seq_path: Path, expected_sid: str) -> None:
    """Validate existing ``seq.json`` before connecting; corrupt/mismatch raises ConfigValidationError (exit 2)."""
    if not seq_path.is_file():
        return
    try:
        raw = seq_path.read_text(encoding="utf-8")
        obj = json.loads(raw)
    except Exception:
        raise ConfigValidationError("seq.json is corrupt or unreadable") from None
    if not isinstance(obj, dict):
        raise ConfigValidationError("seq.json root must be an object")
    if obj.get("strategy_id") != expected_sid:
        raise ConfigValidationError("seq.json strategy_id mismatch")


def _classify_end_exit_code(end: LiveEndView, *, managed: bool) -> int | None:
    """Map ``GatewayClient.last_end`` to fast-fail exit code (3, 4, or 5), or None to keep retrying."""
    if end.category == "auth_fail":
        if end.code == "E_DUPLICATE_SESSION":
            return EXIT_DUPLICATE
        if end.code in _AUTH_FAIL_EXIT3_CODES:
            return EXIT_REFUSED
    if end.category in ("server_auth_failed", "gateway_id_mismatch"):
        return EXIT_REFUSED
    if end.category == "bye":
        if end.detail == "revoked":
            return EXIT_REFUSED if managed else EXIT_RELOAD
        if end.detail in ("replaced", "superseded"):
            return EXIT_DUPLICATE
    return None


def _verify_startup_policy(
    *,
    mode: StrategyMode,
    cfg: RuntimeConfig,
    can_trade: bool,
    accounts: tuple[str, ...],
    policy: SessionPolicyView,
) -> str | None:
    """Fail-closed Step 4 verification; returns error reason string on failure (exit 3), else None."""
    if mode == "live":
        if not can_trade:
            return "live mode requires can_trade=true"
        if not cfg.gateway_id:
            return "live mode requires expected gateway_id"
        if cfg.accounts and set(cfg.accounts) != set(accounts):
            return "session accounts mismatch configured accounts"
        if not policy.cancel_on_disconnect:
            return "live mode requires cancel_on_disconnect=true"
        if policy.duplicate_session != "reject":
            return f"live mode requires duplicate_session=reject (got {policy.duplicate_session})"
        if not policy.takeover_required:
            return "live mode requires takeover_required=true"
        if policy.session_guard != "enforce":
            return f"live mode requires session_guard=enforce (got {policy.session_guard})"
        if policy.disconnect_grace_ms > cfg.max_disconnect_grace_ms:
            return (
                f"disconnect_grace_ms {policy.disconnect_grace_ms} exceeds cap {cfg.max_disconnect_grace_ms}"
            )
        for acc in accounts:
            amode = policy.account_modes.get(acc, "none")
            if amode not in ("exclusive", "shared"):
                return f"account {acc} mode={amode} is not exclusive or shared"
            if not policy.account_self_trade.get(acc, False):
                return f"account {acc} requires self_trade guard enabled"
            if not policy.daily_actions_limited.get(acc, False):
                return f"account {acc} requires daily_actions_limited=true"
        return None
    if mode == "paper":
        if can_trade:
            return "paper mode requires can_trade=false on Gateway"
        return None
    # observe mode
    if cfg.accounts and not set(cfg.accounts) <= set(accounts):
        return "observe mode account set not covered by session"
    return None


def _derive_restored(host_json_path: Path, seq_epoch: str) -> bool:
    """Derive ``StartSnapshot.restored`` locally from ``host.json`` (§4.2, §5.3, B7-02).

    Returns ``True`` ONLY when ``host.json`` exists from a previous run AND its recorded ``seq_epoch``
    differs from the current Gateway ``seq_epoch`` (indicating DB restore / epoch rotation).
    Plain restarts on the same DB epoch return ``False``.
    """
    if not host_json_path.is_file():
        return False
    try:
        obj = json.loads(host_json_path.read_text(encoding="utf-8"))
        if not isinstance(obj, dict):
            return False
        prev = obj.get("seq_epoch")
        return isinstance(prev, str) and bool(prev) and prev != seq_epoch
    except Exception:
        return False


def _write_host_json(host_json_path: Path, *, seq_epoch: str, config_rev: int | None, run_id: str) -> None:
    host_json_path.parent.mkdir(parents=True, exist_ok=True)
    raw = (
        json.dumps(
            {
                "seq_epoch": seq_epoch,
                "config_rev": config_rev,
                "run_id": run_id,
                "ts_us": int(time.time() * 1_000_000),
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")
    tmp = host_json_path.parent / f".host.{os.getpid()}.{time.monotonic_ns()}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(tmp, flags, 0o600)
    try:
        os.write(fd, raw)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, host_json_path)


class StrategyHost:
    """Full Step 0->8 single-strategy host controller."""

    def __init__(
        self,
        *,
        sid: str,
        managed: bool,
        state_root: Path,
        log_dir: Path,
        config_file: Path | None = None,
        connect_timeout_s: float = CONNECT_WAIT_TIMEOUT_S,
        heartbeat_interval_s: float = HEARTBEAT_INTERVAL_S,
        policy_refresh_interval_s: float = 30.0,
    ) -> None:
        self.sid = sid
        self.managed = managed
        self.state_dir = state_root / sid
        self.log_dir = log_dir / sid
        self.config_file = config_file
        self.connect_timeout_s = connect_timeout_s
        self.heartbeat_interval_s = heartbeat_interval_s
        self.policy_refresh_interval_s = max(0.05, float(policy_refresh_interval_s))

        self._lock = ProcessLock(self.state_dir / "run.lock")
        self._redactor = SecretRedactor()
        self._sink: SegmentedJsonlSink | None = None
        self._run_id: str = os.environ.get("QGW_RUN_ID", "").strip() or f"run-{os.getpid()}"
        self._started_us: int = int(time.time() * 1_000_000)
        self._config_rev: int | None = None
        self._restored: bool | None = None
        self._hostname: str = socket.gethostname()
        self._stop_evt: asyncio.Event | None = None
        self._stop_reason: str = "signal"
        self._stop_orders_override: str | None = None
        self._exit_code: int = EXIT_OK

    @property
    def status_path(self) -> Path:
        return self.log_dir / "status.json"

    def _write_status(
        self,
        state: str,
        *,
        exit_code: int | None = None,
        exit_reason: str | None = None,
    ) -> None:
        payload: dict[str, Any] = {
            "host": self._hostname,
            "run_id": self._run_id,
            "pid": os.getpid(),
            "started_us": self._started_us,
            "hb_us": int(time.time() * 1_000_000),
            "state": state,
            "log_errors": self._sink.log_errors if self._sink is not None else 0,
            "version": HOST_VERSION,
            "config_rev": self._config_rev,
        }
        if self._restored is not None:
            payload["restored"] = self._restored
        if exit_code is not None:
            payload["exit_code"] = exit_code
        if exit_reason is not None:
            payload["exit_reason"] = exit_reason
        try:
            write_status_json(self.status_path, payload, redactor=self._redactor)
        except OSError:
            if self._sink is not None:
                self._sink.log_errors += 1

    def run_sync(self) -> int:
        """Synchronous entry point executing Step 0 -> asyncio Step 1..7 -> exit code."""
        # ---- STEP 0a: Acquire run.lock FIRST before touching ANY log or status file! ----
        try:
            self._lock.acquire()
        except ProcessLockError as exc:
            # Strict §4.2 rule: write only 1 line to own stderr and exit 4 immediately!
            sys.stderr.write(f"qgw-strategy[{self.sid}]: {exc}\n")
            sys.stderr.flush()
            return EXIT_DUPLICATE

        orig_stderr = sys.stderr
        orig_excepthook = sys.excepthook
        try:
            # ---- STEP 0b: Step-0 redaction (delete QGW_STRATEGY_SECRET from os.environ!) ----
            secret = install_step0_redaction(os.environ, self._redactor)
            ensure_private_dir(self.state_dir)
            self.log_dir.mkdir(parents=True, exist_ok=True)

            if not self.managed:
                stderr_path = create_exclusive_stderr_file(self.log_dir)
                # N5 (§4.2 step 0): dup2 exclusive stderr file onto fd 2 in standalone/external mode
                try:
                    err_fd = os.open(stderr_path, os.O_WRONLY | os.O_APPEND)
                    try:
                        os.dup2(err_fd, 2)
                    finally:
                        os.close(err_fd)
                except OSError:
                    pass

            sys.stderr = RedactingTextStream(orig_stderr, self._redactor)
            try:
                faulthandler.enable(file=orig_stderr)
            except Exception:
                pass

            self._sink = SegmentedJsonlSink(self.log_dir, redactor=self._redactor)

            def _redacted_excepthook(
                exc_type: type[BaseException], exc_val: BaseException, exc_tb: Any
            ) -> None:
                if self._sink is not None:
                    self._sink.emit_exception(exc_type, exc_val, exc_tb)
                orig_excepthook(exc_type, exc_val, exc_tb)

            sys.excepthook = _redacted_excepthook
            self._sink.emit(level="INFO", ev="start", msg=f"strategy host starting (managed={self.managed})")
            self._write_status("starting")

            code = asyncio.run(self._run_async(secret))
            return code
        except BaseException as exc:
            if self._sink is not None:
                self._sink.emit(
                    level="ERROR",
                    ev="crash",
                    msg=traceback.format_exc(),
                )
            self._write_status("exited", exit_code=EXIT_CRASH, exit_reason=type(exc).__name__)
            return EXIT_CRASH
        finally:
            if self._sink is not None:
                self._sink.close()
            sys.excepthook = orig_excepthook
            sys.stderr = orig_stderr
            self._lock.release()

    def _install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> Callable[[], None]:
        """Install SIGINT/SIGTERM (POSIX) or SIGINT/SIGBREAK (Windows) stop handlers."""
        if sys.platform == "win32":
            saved: list[tuple[int, Any]] = []
            sigs: list[signal.Signals] = [signal.SIGINT]
            sigbreak = getattr(signal, "SIGBREAK", None)
            if isinstance(sigbreak, signal.Signals):
                sigs.append(sigbreak)
            for sig in sigs:
                sig_name = sig.name

                def _win_cb(_signum: int, _frame: object, _name: str = sig_name) -> None:
                    loop.call_soon_threadsafe(self._request_stop, EXIT_OK, f"signal:{_name}", None)

                try:
                    prev = signal.getsignal(sig)
                    signal.signal(sig, _win_cb)
                    saved.append((int(sig), prev))
                except (OSError, ValueError):
                    pass

            def _restore_win() -> None:
                for s_int, prev_h in saved:
                    try:
                        signal.signal(s_int, prev_h)
                    except (OSError, ValueError):
                        pass

            return _restore_win

        installed: list[signal.Signals] = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._request_stop, EXIT_OK, f"signal:{sig.name}", None)
                installed.append(sig)
            except (NotImplementedError, RuntimeError):
                pass

        def _restore_posix() -> None:
            for sig in installed:
                try:
                    loop.remove_signal_handler(sig)
                except (NotImplementedError, RuntimeError):
                    pass

        return _restore_posix

    async def _run_async(self, secret: str | None) -> int:
        loop = asyncio.get_running_loop()
        restore_signals = self._install_signal_handlers(loop)
        try:
            return await self._run_async_inner(secret, loop)
        finally:
            restore_signals()

    async def _run_async_inner(self, secret: str | None, loop: asyncio.AbstractEventLoop) -> int:
        assert self._sink is not None
        self._stop_evt = asyncio.Event()
        cmd_q: queue.Queue[str | None] | None = None
        bridge: LiveClientBridge | None = None
        strategy: Strategy | None = None
        ctx: _HostContext | None = None
        state_store = JsonFileStateStore(self.state_dir / "state.json")
        intent_log = IntentLog(self.state_dir / "intents.jsonl")
        host_json_path = self.state_dir / "host.json"
        seq_path = self.state_dir / "seq.json"

        # ---- STEP 1 & 2: Validate seq.json + parse config ----
        try:
            _check_seq_json_integrity(seq_path, self.sid)
            if not secret:
                raise ConfigValidationError("missing required environment variable 'QGW_STRATEGY_SECRET'")

            cfg: RuntimeConfig | None = None
            gw_url: str
            gw_id: str | None
            env_allowlist: tuple[str, ...] = ()

            if self.managed:
                first_line, cmd_q, _stdin_t = read_stdin_first_line(sys.stdin)
                cfg = parse_managed_config_json(first_line, expected_sid=self.sid)
                self._config_rev = cfg.config_rev
                gw_url = cfg.gateway_url
                gw_id = cfg.gateway_id
                env_allowlist = cfg.env_allowlist
            elif self.config_file is not None:
                ext = load_external_env_config(
                    self.sid,
                    os.environ,
                    state_root_override=str(self.state_dir.parent),
                    log_dir_override=str(self.log_dir.parent),
                )
                raw_cfg = json.loads(self.config_file.read_text(encoding="utf-8"))
                if not isinstance(raw_cfg, dict):
                    raise ConfigValidationError("config-file root must be a JSON object")
                cfg = runtime_config_from_dict(
                    sid=self.sid,
                    gateway_url=ext.gateway_url,
                    gateway_id=ext.gateway_id,
                    managed=False,
                    config_rev=raw_cfg.get("config_rev") if isinstance(raw_cfg.get("config_rev"), int) else None,
                    cfg=raw_cfg,
                    env_allowlist=ext.env_allowlist,
                )
                if cfg.mode not in ("paper", "observe"):
                    raise ConfigValidationError("--config-file is only allowed for mode=paper or mode=observe")
                self._config_rev = cfg.config_rev
                gw_url = cfg.gateway_url
                gw_id = cfg.gateway_id
                env_allowlist = cfg.env_allowlist
            else:
                ext = load_external_env_config(
                    self.sid,
                    os.environ,
                    state_root_override=str(self.state_dir.parent),
                    log_dir_override=str(self.log_dir.parent),
                )
                gw_url = ext.gateway_url
                gw_id = ext.gateway_id
                env_allowlist = ext.env_allowlist
        except (ConfigValidationError, OSError, json.JSONDecodeError) as exc:
            self._sink.emit(level="ERROR", ev="config_error", msg=str(exc))
            self._sink.flush()
            self._write_status("exited", exit_code=EXIT_CONFIG, exit_reason=str(exc))
            return EXIT_CONFIG

        # If we already have cfg (managed or --config-file), import & validate BEFORE connecting (Step 1)
        strat_cls: type[Strategy] | None = None
        validated_params: Any = None
        if cfg is not None:
            try:
                strat_cls, validated_params = self._import_and_validate(cfg, env_allowlist)
            except BaseException as exc:
                self._sink.emit(level="ERROR", ev="import_error", msg=traceback.format_exc())
                self._sink.flush()
                self._write_status("exited", exit_code=EXIT_CONFIG, exit_reason=str(exc))
                return EXIT_CONFIG

        # ---- STEP 3: Start GatewayClient & wait_ready with fast-fail via last_end ----
        work_q: asyncio.Queue[_WorkItem] = asyncio.Queue(maxsize=WORKER_QUEUE_MAX)
        resync_evt = asyncio.Event()
        snapshot_owner_seqs: dict[str, int] = {}

        def _enqueue(item: _WorkItem) -> None:
            if self._stop_evt is not None and self._stop_evt.is_set():
                return
            try:
                work_q.put_nowait(item)
            except asyncio.QueueFull:
                if bridge is not None:
                    bridge.broker.mark_resync_required()
                resync_evt.set()

        def _on_resync_signal(acc: str, nseq: int, rsn: str) -> None:
            resync_evt.set()
            _enqueue(_WorkItem("resync", bridge.broker.current_generation if bridge else None, (acc, nseq, rsn)))

        bridge = LiveClientBridge(
            url=gw_url,
            strategy_id=self.sid,
            secret=secret,
            accounts=cfg.accounts if cfg is not None else None,
            expected_gateway_id=gw_id,
            seq_store_path=seq_path,
            intent_log=intent_log,
            on_quote_cb=lambda q: _enqueue(_WorkItem("quote", bridge.broker.current_generation if bridge else None, q)),
            on_order_event_cb=lambda acc, seq, ov: _enqueue(
                _WorkItem("order", bridge.broker.current_generation if bridge else None, (acc, seq, ov))
            ),
            on_resync_cb=_on_resync_signal,
            on_account_status_cb=lambda _acc, _rdy: None,
            on_state_cb=lambda _st, _det: None,
        )

        # Start managed stdin stop-command monitor immediately if present
        stdin_task: asyncio.Task[None] | None = None
        if cmd_q is not None:
            stdin_task = loop.create_task(self._watch_stdin_commands(cmd_q), name="qgw-stdin-watch")

        try:
            await bridge.start()
        except Exception as exc:
            self._sink.emit(level="ERROR", ev="seq_store_error", msg=str(exc))
            self._sink.flush()
            self._write_status("exited", exit_code=EXIT_CONFIG, exit_reason=str(exc))
            if stdin_task is not None:
                stdin_task.cancel()
            return EXIT_CONFIG

        connect_err_code, connect_err_reason = await self._wait_ready_fast_fail(bridge)
        if connect_err_code is not None:
            await self._safe_close_bridge(bridge)
            if stdin_task is not None:
                stdin_task.cancel()
            self._sink.emit(level="ERROR", ev="exit", msg=connect_err_reason, fields={"exit_code": connect_err_code})
            self._sink.flush()
            self._write_status("exited", exit_code=connect_err_code, exit_reason=connect_err_reason)
            return connect_err_code

        # ---- STEP 4: Fetch get_session_policy (with_config in external mode) & fail-closed startup check ----
        si = bridge.session_info
        assert si is not None
        need_remote_cfg = cfg is None
        try:
            policy = await bridge.get_session_policy(with_config=need_remote_cfg)
        except Exception as exc:
            await self._safe_close_bridge(bridge)
            if stdin_task is not None:
                stdin_task.cancel()
            self._sink.emit(level="ERROR", ev="policy_error", msg=str(exc))
            self._sink.flush()
            self._write_status("exited", exit_code=EXIT_REFUSED, exit_reason="get_session_policy_failed")
            return EXIT_REFUSED

        if cfg is None:
            if policy.config is None:
                await self._safe_close_bridge(bridge)
                self._write_status("exited", exit_code=EXIT_CONFIG, exit_reason="missing_remote_config")
                return EXIT_CONFIG
            try:
                cfg = runtime_config_from_dict(
                    sid=self.sid,
                    gateway_url=gw_url,
                    gateway_id=gw_id,
                    managed=False,
                    config_rev=policy.config_rev,
                    cfg=policy.config,
                    env_allowlist=env_allowlist,
                )
                self._config_rev = cfg.config_rev
                strat_cls, validated_params = self._import_and_validate(cfg, env_allowlist)
            except BaseException as exc:
                await self._safe_close_bridge(bridge)
                self._sink.emit(level="ERROR", ev="import_error", msg=traceback.format_exc())
                self._sink.flush()
                self._write_status("exited", exit_code=EXIT_CONFIG, exit_reason=str(exc))
                return EXIT_CONFIG
        else:
            if policy.config_rev is not None:
                self._config_rev = policy.config_rev

        initial_config_rev = self._config_rev
        verify_err = _verify_startup_policy(
            mode=cfg.mode,
            cfg=cfg,
            can_trade=si.can_trade,
            accounts=si.accounts,
            policy=policy,
        )
        if verify_err is not None:
            await self._safe_close_bridge(bridge)
            if stdin_task is not None:
                stdin_task.cancel()
            self._sink.emit(level="ERROR", ev="startup_refused", msg=verify_err)
            self._sink.flush()
            self._write_status("exited", exit_code=EXIT_REFUSED, exit_reason=verify_err)
            return EXIT_REFUSED

        # ---- STEP 5: Mode-specific start & reconciliation ----
        assert strat_cls is not None
        strategy = strat_cls()
        self._restored = _derive_restored(host_json_path, si.seq_epoch)
        logger = SinkLogger(self._sink)

        active_broker: BrokerAdapter
        paper_broker: PaperBroker | None = None
        start_snap: StartSnapshot

        if cfg.mode == "live":
            outcome = await self._reconcile_until_accepted(
                bridge,
                policy=policy,
                run_id=self._run_id if self.managed else None,
                on_start_orders=cfg.on_start_orders,
                restored=self._restored,
            )
            if outcome is None or outcome.snapshot is None:
                code = self._exit_code if self._stop_evt.is_set() else EXIT_REFUSED
                reason = self._stop_reason if self._stop_evt.is_set() else "takeover_not_accepted"
                await self._safe_close_bridge(bridge)
                if stdin_task is not None:
                    stdin_task.cancel()
                self._sink.emit(level="INFO", ev="exit", msg=reason, fields={"exit_code": code})
                self._sink.flush()
                self._write_status("exited", exit_code=code, exit_reason=reason)
                return code
            snapshot_owner_seqs = dict(outcome.owner_seqs)
            start_snap = outcome.snapshot
            active_broker = bridge.broker
            if any(m == "shared" for m in policy.account_modes.values()):
                bridge.broker.start_alloc_poller(interval_s=5.0)
        elif cfg.mode == "paper":
            paper_broker = PaperBroker(
                accounts=si.accounts,
                initial_cash_e4=cfg.paper_initial_cash_e4,
                subscribe_fn=bridge.broker.subscribe,
                unsubscribe_fn=bridge.broker.unsubscribe,
                bars_batch_fn=bridge.broker.bars_batch,
                instrument_fn=bridge.broker.instrument,
                trading_day_fn=bridge.broker.trading_day,
                on_order_cb=lambda ov: _enqueue(_WorkItem("order", None, (ov.account, 10**12, ov))),
            )
            start_snap = await paper_broker.build_start_snapshot(restored=self._restored)
            active_broker = paper_broker
        else:
            start_snap = StartSnapshot(
                mode="observe",
                accounts=si.accounts,
                orders=(),
                positions={a: () for a in si.accounts},
                assets={},
                restored=self._restored,
                ts_us=int(time.time() * 1_000_000),
            )
            active_broker = bridge.broker

        _write_host_json(host_json_path, seq_epoch=si.seq_epoch, config_rev=self._config_rev, run_id=self._run_id)

        timer_tasks: list[asyncio.Task[None]] = []

        def _register_timer(
            seconds: float,
            name: str,
            fn: TimerCallback | None,
            jitter_s: float,
            non_trading_day: bool,
        ) -> None:
            async def _tloop() -> None:
                try:
                    while self._stop_evt is not None and not self._stop_evt.is_set():
                        extra_j = random.uniform(0.0, jitter_s) if jitter_s > 0.0 else 0.0
                        await asyncio.sleep(max(0.05, seconds) + extra_j)
                        if self._stop_evt.is_set():
                            break
                        if not non_trading_day and bridge.broker.is_trading_day() is False:
                            continue
                        _enqueue(_WorkItem("timer", bridge.broker.current_generation, (name, fn)))
                except asyncio.CancelledError:
                    pass

            timer_tasks.append(loop.create_task(_tloop(), name=f"qgw-timer-{name}"))

        try:
            exec_cfg = parse_exec_config(cfg.execution)
        except ExecValidationError as exc:
            await self._safe_close_bridge(bridge)
            if stdin_task is not None:
                stdin_task.cancel()
            self._sink.emit(level="ERROR", ev="config_error", msg=str(exc))
            self._sink.flush()
            self._write_status("exited", exit_code=EXIT_CONFIG, exit_reason=str(exc))
            return EXIT_CONFIG

        ctx_ref: list[_HostContext] = []
        sink_ref = self._sink

        async def _on_parent(parent: ParentOrderView) -> None:
            sink_ref.emit(
                level="INFO",
                ev="parent",
                msg=f"parent {parent.parent_id} {parent.state}",
                fields={
                    "parent_id": parent.parent_id,
                    "account": parent.account,
                    "symbol": parent.symbol,
                    "side": parent.side,
                    "qty": parent.qty,
                    "filled_qty": parent.filled_qty,
                    "open_child_qty": parent.open_child_qty,
                    "state": parent.state,
                    "policy": parent.policy,
                    "reason": parent.reason,
                },
            )
            if ctx_ref:
                await strategy.on_parent(ctx_ref[0], parent)

        exec_mgr = _build_exec_manager(
            broker=active_broker,
            exec_cfg=exec_cfg,
            journal=ExecJournal(self.state_dir / "exec.jsonl"),
            now_us_fn=lambda: int(time.time() * 1_000_000),
            market_phase_fn=bridge.broker.market_phase,
            trading_day_fn=bridge.broker.trading_day,
            log=logger,
            on_parent_cb=_on_parent,
        )

        ctx = _HostContext(
            strategy_id=self.sid,
            mode=cfg.mode,
            accounts=si.accounts,
            params=validated_params,
            broker=active_broker,
            state=state_store,
            log=logger,
            bridge=bridge,
            register_timer=_register_timer,
            exec_manager=exec_mgr,
        )
        ctx_ref.append(ctx)

        # Invoke strategy.on_start under current generation binding
        gen_tok = current_generation_var.set(bridge.broker.current_generation)
        try:
            await strategy.on_start(ctx, start_snap)
        except Exception as exc:
            current_generation_var.reset(gen_tok)
            self._sink.emit(level="ERROR", ev="strategy_error", msg=traceback.format_exc())
            await self._budgeted_stop(bridge, strategy, ctx, state_store, cfg, EXIT_CRASH, str(exc))
            if stdin_task is not None:
                stdin_task.cancel()
            for tt in timer_tasks:
                tt.cancel()
            return EXIT_CRASH
        current_generation_var.reset(gen_tok)

        self._write_status("running")
        self._sink.emit(level="INFO", ev="running", msg=f"strategy {self.sid} live (mode={cfg.mode})")

        stop_evt = self._stop_evt
        sink = self._sink
        assert stop_evt is not None and sink is not None

        # ---- STEP 6: Serial worker + reconnect/config_rev monitor + heartbeat ----
        async def _worker_loop() -> None:
            try:
                while not stop_evt.is_set():
                    item = await work_q.get()
                    if stop_evt.is_set():
                        break
                    # Generation binding check: discard stale signals from an older takeover round!
                    cur_gen = bridge.broker.current_generation
                    if cfg.mode == "live" and item.kind != "resync" and item.gen != cur_gen:
                        continue
                    tok = current_generation_var.set(item.gen)
                    try:
                        if item.kind == "quote":
                            q: QuoteView = item.payload
                            if paper_broker is not None:
                                await paper_broker.on_quote(q)
                            await exec_mgr.on_quote(q)
                            await strategy.on_quote(ctx, q)
                        elif item.kind == "order":
                            acc, seq, ov = item.payload
                            if seq > snapshot_owner_seqs.get(acc, 0):
                                await exec_mgr.on_order(ov)
                                await strategy.on_order(ctx, ov)
                        elif item.kind == "exec_tick":
                            await exec_mgr.tick()
                        elif item.kind == "timer":
                            t_name, t_fn = item.payload
                            if t_fn is not None:
                                r = t_fn(ctx)
                                if r is not None:
                                    await r
                            else:
                                await strategy.on_timer(ctx, t_name)
                        elif item.kind == "resync":
                            r_acc, r_seq, r_rsn = item.payload
                            await exec_mgr.on_resync(r_acc, r_rsn)
                            await strategy.on_resync(ctx, r_acc, r_seq, r_rsn)
                    except Exception as exc:
                        sink.emit(level="ERROR", ev="strategy_error", msg=traceback.format_exc())
                        self._request_stop(EXIT_CRASH, f"strategy_exception:{type(exc).__name__}", None)
                        return
                    finally:
                        current_generation_var.reset(tok)
            except asyncio.CancelledError:
                pass

        async def _monitor_loop() -> None:
            last_session_gen = si.gen
            last_seen_end_gen = bridge.last_end.gen if bridge.last_end is not None else 0
            last_policy_refresh_mono = time.monotonic()
            last_local_day = time.strftime("%Y%m%d")
            retry_backoff_s = 0.25
            try:
                while not stop_evt.is_set():
                    await asyncio.sleep(0.05)
                    le = bridge.last_end
                    if le is not None and le.gen > last_seen_end_gen:
                        last_seen_end_gen = le.gen
                        ec = _classify_end_exit_code(le, managed=self.managed)
                        if ec is not None:
                            self._request_stop(ec, f"session_end:{le.reason}", None)
                            return
                    if bridge.is_seq_store_failed:
                        self._request_stop(EXIT_REFUSED, "seq_store_failed", None)
                        return
                    # B7 R2 N7: exit cleanly when SDK client enters a terminal state (FAILED / REPLACED / CLOSED)
                    if bridge.state == "REPLACED":
                        self._request_stop(EXIT_DUPLICATE, "session_replaced", None)
                        return
                    if bridge.state in ("FAILED", "CLOSED"):
                        self._request_stop(EXIT_CRASH, f"client_fatal:{bridge.state}", None)
                        return

                    cur_si = bridge.session_info
                    if cur_si is None or bridge.state != "LIVE":
                        continue

                    # B7-01: mark session_gen handled / clear resync_evt ONLY after policy + reconcile succeed!
                    if cur_si.gen != last_session_gen or resync_evt.is_set():
                        try:
                            new_pol = await bridge.get_session_policy(with_config=not self.managed)
                            if (
                                not self.managed
                                and initial_config_rev is not None
                                and new_pol.config_rev != initial_config_rev
                            ):
                                sink.emit(
                                    level="INFO",
                                    ev="config_rev_changed",
                                    msg=f"config_rev changed {initial_config_rev} -> {new_pol.config_rev}; exiting 5",
                                )
                                self._request_stop(EXIT_RELOAD, "config_rev_changed", None)
                                return
                            verr = _verify_startup_policy(
                                mode=cfg.mode,
                                cfg=cfg,
                                can_trade=cur_si.can_trade,
                                accounts=cur_si.accounts,
                                policy=new_pol,
                            )
                            if verr is not None:
                                self._request_stop(EXIT_REFUSED, verr, None)
                                return
                            if cfg.mode == "live":
                                out2 = await self._reconcile_until_accepted(
                                    bridge,
                                    policy=new_pol,
                                    run_id=self._run_id if self.managed else None,
                                    on_start_orders="adopt",
                                    restored=False,
                                )
                                if out2 is None or not out2.accepted:
                                    raise RuntimeError(
                                        f"reconcile not accepted: {out2.reason if out2 is not None else 'stopped'}"
                                    )
                                snapshot_owner_seqs.update(out2.owner_seqs)
                            if paper_broker is not None:
                                paper_broker.on_trading_day(new_pol.trading_day)
                            last_session_gen = cur_si.gen
                            resync_evt.clear()
                            last_policy_refresh_mono = time.monotonic()
                            last_local_day = time.strftime("%Y%m%d")
                            retry_backoff_s = 0.25
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            sink.emit(
                                level="WARNING",
                                ev="reconnect_retry",
                                msg=f"post-reconnect sync failed ({type(exc).__name__}: {exc}); retrying",
                            )
                            await asyncio.sleep(retry_backoff_s)
                            retry_backoff_s = min(5.0, retry_backoff_s * 2.0)
                        continue

                    # B7-03: periodically refresh effective calendar & trading_day (and immediately on day change)
                    now_m = time.monotonic()
                    cur_local_day = time.strftime("%Y%m%d")
                    if (now_m - last_policy_refresh_mono) >= self.policy_refresh_interval_s or (
                        cur_local_day != last_local_day
                    ):
                        try:
                            ref_pol = await bridge.get_session_policy(with_config=False)
                            if paper_broker is not None:
                                paper_broker.on_trading_day(ref_pol.trading_day)
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            sink.emit(
                                level="WARNING",
                                ev="policy_refresh_failed",
                                msg=f"periodic policy refresh failed: {type(exc).__name__}",
                            )
                        last_policy_refresh_mono = time.monotonic()
                        last_local_day = cur_local_day
            except asyncio.CancelledError:
                pass
            except BaseException as exc:
                # B7-01: unexpected monitor task death MUST fail-closed with exit 1!
                sink.emit(level="ERROR", ev="monitor_crash", msg=traceback.format_exc())
                self._request_stop(EXIT_CRASH, f"monitor_crash:{type(exc).__name__}", None)

        async def _hb_loop() -> None:
            try:
                while not stop_evt.is_set():
                    await asyncio.sleep(self.heartbeat_interval_s)
                    if not stop_evt.is_set():
                        self._write_status("running")
            except asyncio.CancelledError:
                pass

        async def _exec_tick_loop() -> None:
            try:
                while not stop_evt.is_set():
                    await asyncio.sleep(0.25)
                    if stop_evt.is_set():
                        break
                    if exec_mgr.has_active_parents():
                        _enqueue(_WorkItem("exec_tick", bridge.broker.current_generation, None))
            except asyncio.CancelledError:
                pass

        worker_t = loop.create_task(_worker_loop(), name="qgw-strategy-worker")
        monitor_t = loop.create_task(_monitor_loop(), name="qgw-strategy-monitor")
        hb_t = loop.create_task(_hb_loop(), name="qgw-strategy-hb")
        exec_tick_t = loop.create_task(_exec_tick_loop(), name="qgw-strategy-exec-tick")

        def _on_monitor_done(t: asyncio.Task[None]) -> None:
            if not stop_evt.is_set() and not t.cancelled():
                exc = t.exception()
                reason = f"monitor_died:{type(exc).__name__}" if exc is not None else "monitor_exited_unexpectedly"
                self._request_stop(EXIT_CRASH, reason, None)

        monitor_t.add_done_callback(_on_monitor_done)

        await self._stop_evt.wait()

        # ---- STEP 7: Budgeted stop (<= 12s) ----
        for t in (*timer_tasks, exec_tick_t, hb_t, monitor_t, worker_t):
            t.cancel()
        if stdin_task is not None:
            stdin_task.cancel()
        await asyncio.gather(*timer_tasks, exec_tick_t, hb_t, monitor_t, worker_t, return_exceptions=True)

        await self._budgeted_stop(bridge, strategy, ctx, state_store, cfg, self._exit_code, self._stop_reason)
        return self._exit_code

    def _request_stop(self, exit_code: int, reason: str, stop_orders: str | None) -> None:
        if self._stop_evt is not None and not self._stop_evt.is_set():
            self._exit_code = exit_code
            self._stop_reason = reason
            self._stop_orders_override = stop_orders
            self._stop_evt.set()

    async def _watch_stdin_commands(self, cmd_q: queue.Queue[str | None]) -> None:
        """Listen for managed stop commands (``stop:cancel``, ``stop:leave``, or EOF) on stdin."""
        try:
            while self._stop_evt is not None and not self._stop_evt.is_set():
                try:
                    line = cmd_q.get_nowait()
                except queue.Empty:
                    await asyncio.sleep(0.05)
                    continue
                if line is None:
                    self._request_stop(EXIT_OK, "stdin_eof", "leave")
                    return
                cmd = line.strip()
                if cmd == "stop:cancel":
                    self._request_stop(EXIT_OK, "stop:cancel", "cancel")
                    return
                if cmd == "stop:leave" or cmd == "stop":
                    self._request_stop(EXIT_OK, cmd, "leave")
                    return
        except asyncio.CancelledError:
            pass

    def _import_and_validate(self, cfg: RuntimeConfig, env_allowlist: tuple[str, ...]) -> tuple[type[Strategy], Any]:
        # B7-06 (§4.2 step 1): collect & register ALL ${ENV:...} values BEFORE importing user strategy module
        # so even import-time exceptions in JSONL / status.json never leak secret values!
        pre_secrets = collect_env_ref_values(cfg.params, environ=os.environ)
        if pre_secrets:
            self._redactor.add_many(pre_secrets)
        cls = load_strategy_class(cfg.entry)
        merged_allow = tuple(dict.fromkeys([*env_allowlist, *cfg.env_allowlist]))
        params, expanded = expand_and_validate_params(
            cls.Params,
            cfg.params,
            env_allowlist=merged_allow,
            environ=os.environ,
            expand_secrets=True,
        )
        if expanded:
            self._redactor.add_many(expanded)
        return cls, params

    async def _wait_ready_fast_fail(self, bridge: LiveClientBridge) -> tuple[int | None, str]:
        deadline = time.monotonic() + self.connect_timeout_s
        while time.monotonic() < deadline:
            if self._stop_evt is not None and self._stop_evt.is_set():
                return self._exit_code, self._stop_reason
            if bridge.state == "LIVE" and bridge.session_info is not None:
                return None, ""
            if bridge.is_seq_store_failed:
                return EXIT_REFUSED, "seq_store_failed"
            le = bridge.last_end
            if le is not None:
                ec = _classify_end_exit_code(le, managed=self.managed)
                if ec is not None:
                    return ec, f"fast_fail:{le.reason}"
            if bridge.state in ("FAILED", "REPLACED", "CLOSED"):
                if bridge.state == "REPLACED":
                    return EXIT_DUPLICATE, "session_replaced"
                return EXIT_CRASH, f"client_state:{bridge.state}"
            await asyncio.sleep(0.02)
        return EXIT_CRASH, "connect_timeout"

    async def _reconcile_until_accepted(
        self,
        bridge: LiveClientBridge,
        *,
        policy: SessionPolicyView,
        run_id: str | None,
        on_start_orders: str,
        restored: bool,
    ) -> Any:
        while self._stop_evt is not None and not self._stop_evt.is_set():
            if bridge.state != "LIVE":
                return None
            out = await bridge.reconcile_and_confirm_takeover(
                policy=policy,
                run_id=run_id,
                on_start_orders=on_start_orders,
                restored=restored,
            )
            if out.accepted:
                return out
            if out.reason in ("unresolved_intents", "cancel_in_progress", "stale_basis", "missing_orders"):
                if self._sink is not None:
                    self._sink.emit(
                        level="WARNING",
                        ev="takeover_retry",
                        msg=f"confirm_takeover pending ({out.reason}); retrying in 1s",
                        fields={"reason": out.reason, "unresolved": list(out.unresolved_cids)},
                    )
                await asyncio.sleep(1.0)
                on_start_orders = "adopt"
                continue
            return out
        return None

    async def _budgeted_stop(
        self,
        bridge: LiveClientBridge,
        strategy: Strategy,
        ctx: _HostContext,
        state_store: JsonFileStateStore,
        cfg: RuntimeConfig,
        exit_code: int,
        reason: str,
    ) -> None:
        """Bounded <=12s shutdown: <=8s cursor cancel (external only / stop:cancel) + <=4s on_stop/flush/close."""
        stop_orders = self._stop_orders_override or cfg.stop_orders
        if (
            cfg.mode == "live"
            and stop_orders == "cancel"
            and (not self.managed or self._stop_orders_override == "cancel")
        ):
            try:
                await bridge.cancel_open_orders_cursor(timeout_s=STOP_CANCEL_BUDGET_S)
            except Exception:
                pass
        flush_deadline = time.monotonic() + STOP_FLUSH_BUDGET_S
        try:
            await asyncio.wait_for(strategy.on_stop(ctx), timeout=max(0.5, min(2.0, flush_deadline - time.monotonic())))
        except Exception:
            if self._sink is not None:
                self._sink.emit(level="ERROR", ev="on_stop_error", msg=traceback.format_exc())
        try:
            state_store.save()
        except Exception:
            pass
        await self._safe_close_bridge(bridge, timeout_s=max(0.5, flush_deadline - time.monotonic()))
        if self._sink is not None:
            self._sink.emit(level="INFO", ev="exit", msg=reason, fields={"exit_code": exit_code})
            self._sink.flush()
        self._write_status("exited", exit_code=exit_code, exit_reason=reason)

    @staticmethod
    async def _safe_close_bridge(bridge: LiveClientBridge, *, timeout_s: float = 2.0) -> None:
        try:
            await asyncio.wait_for(bridge.close(), timeout=timeout_s)
        except Exception:
            pass


def run_host(
    *,
    sid: str,
    managed: bool,
    state_root: Path,
    log_dir: Path,
    config_file: Path | None = None,
    connect_timeout_s: float = CONNECT_WAIT_TIMEOUT_S,
) -> int:
    host = StrategyHost(
        sid=sid,
        managed=managed,
        state_root=state_root,
        log_dir=log_dir,
        config_file=config_file,
        connect_timeout_s=connect_timeout_s,
    )
    return host.run_sync()


__all__ = [
    "EXIT_CONFIG",
    "EXIT_CRASH",
    "EXIT_DUPLICATE",
    "EXIT_OK",
    "EXIT_REFUSED",
    "EXIT_RELOAD",
    "StrategyHost",
    "run_host",
]
