"""GatewayApp composition root: wiring, lifecycle ordering, 100ms Ticker, logging (§1.3, §7.10, §14, §15)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
import copy
import json
import logging
import logging.handlers
import queue
from pathlib import Path
from typing import Any

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import (
    AccountProvenance,
    GatewayConfig,
    YamlStrategiesImportPlan,
)
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.account_discovery import AccountDiscoveryService
from qmt_gateway.core.agent_manager import AgentManager
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import AllocationEngine
from qmt_gateway.core.backup import create_locked_backup, default_backup_dir
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.cancel_jobs import CancelJobExecutor
from qmt_gateway.core.event_bus import EventBus
from qmt_gateway.core.notify import OpsNotifier
from qmt_gateway.core.oms import OMS
from qmt_gateway.core.ops_journal import OpsJournal
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.core.reconciler import Reconciler
from qmt_gateway.core.refdata import RefDataHub
from qmt_gateway.core.restore import RestoreManager
from qmt_gateway.core.risk import RiskEngine
from qmt_gateway.core.strategy_logs import StrategyLogReader
from qmt_gateway.core.strategy_procs import StopReport, StrategyProcessManager
from qmt_gateway.core.strategy_registry import StrategyRegistry
from qmt_gateway.core.takeover import TakeoverRegistry
from qmt_gateway.core.winjob import set_windows_anti_sleep
from qmt_gateway.domain.accounts import AccountRouter
from qmt_gateway.redaction import (
    LogRedactionInstall,
    SecretRedactor,
    register_process_redaction_secrets,
    set_process_pinned_redaction_secrets,
)
from qmt_gateway.storage.db import Database, DbLifecycleLock, acquire_db_lifecycle_lock, canonical_db_path
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.registry import create_server
from qmt_gateway.transport.spi import ServerTransport, TransportOptions

log = logging.getLogger("qmt_gateway.app")


class _JsonLogFormatter(logging.Formatter):
    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self._clock = clock

    def format(self, record: logging.LogRecord) -> str:
        # Fixed fields only: never serialize `extra=` attributes from record.__dict__ (D22).
        obj: dict[str, Any] = {
            "ts_us": self._clock.now_us(),
            "level": record.levelname,
            "comp": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_text:
            obj["exc"] = record.exc_text
        elif record.exc_info:
            obj["exc"] = self.formatException(record.exc_info)
        if record.stack_info:
            obj["stack"] = record.stack_info
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


class _RedactedQueueHandler(logging.handlers.QueueHandler):
    """QueueHandler keeping the (already redacted) exception and stack text as separate record fields.

    The stock `prepare()` folds them into `msg`, which would leave the JSON file log without `exc`/`stack`.
    """

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        msg = record.getMessage()
        exc_text = record.exc_text
        if record.exc_info and not exc_text:
            exc_text = logging.Formatter().formatException(record.exc_info)
        rec = copy.copy(record)
        rec.message = msg
        rec.msg = msg
        rec.args = None
        rec.exc_info = None
        rec.exc_text = exc_text
        return rec


class GatewayApp:
    """Assembles and owns the full Phase 1 Gateway runtime."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        clock: Clock | None = None,
        allow_account_remap: bool = False,
        auth_fail_delay_range: tuple[float, float] = (0.2, 0.5),
        account_provenance: AccountProvenance | None = None,
        lifecycle_lock: DbLifecycleLock | None = None,
        yaml_import_plan: YamlStrategiesImportPlan | None = None,
        extra_principal_secrets: Iterable[str] = (),
    ) -> None:
        self.config = config
        self.clock = clock or SystemClock(config.timezone)
        self.allow_account_remap = allow_account_remap
        self.account_provenance = (
            account_provenance if account_provenance is not None else AccountProvenance.yaml_only(config)
        )

        extra_sec_tuple = tuple(s for s in extra_principal_secrets if s)
        import_secrets = (
            tuple(st.secret for st in yaml_import_plan.strategies.values() if st.secret)
            if yaml_import_plan is not None and yaml_import_plan.action == "import"
            else ()
        )
        self.redactor = SecretRedactor.from_config(
            config,
            extra_secrets=extra_sec_tuple,
            extra_strategy_secrets=import_secrets,
        )
        self.alerts = AlertSink(clock=self.clock, redactor=self.redactor)
        self.router = AccountRouter(config.build_account_refs())
        # D13 / R§9.10: lifecycle lock acquired by entry (or here) before opening DB; released after db.close().
        self._db_lock = (
            lifecycle_lock if lifecycle_lock is not None else acquire_db_lifecycle_lock(config.database.path)
        )
        db_path = config.database.path
        synchronous = "FULL" if config.strategy_runner.enabled else "NORMAL"
        try:
            self.db = Database(
                db_path if str(db_path) == ":memory:" else canonical_db_path(db_path),
                on_safe_mode=self._on_safe_mode,
                on_index_rebuild=self._rebuild_indices_safe,
                lifecycle_lock=self._db_lock,
                synchronous=synchronous,
            )
        except BaseException:
            self._db_lock.release()
            raise
        try:
            self.db_uuid = migrate(self.db, node_id=config.node_id)
            self.repo = GatewayRepo(self.db)
            self.repo.sync_agents_and_accounts(
                {aid: acfg.provider for aid, acfg in config.agents.items()},
                self.router.all_accounts(),
                now_us=self.clock.now_us(),
                allow_account_remap=allow_account_remap,
            )
            self.strategy_registry = StrategyRegistry(
                self.db,
                config,
                self.alerts,
                clock=self.clock,
                extra_principal_secrets=extra_sec_tuple,
                on_secret_keys=self._register_dynamic_secrets,
                on_pinned_keys=self._set_pinned_secrets,
            )
            if yaml_import_plan is not None:
                self.strategy_registry.apply_yaml_import_plan(yaml_import_plan)
            elif config.strategies:
                self.strategy_registry.seed_legacy_strategies_if_missing(config.strategies)
            self.strategy_registry.load_from_db()
            # §5.3: upgrade SQLite to synchronous=FULL whenever strategy_runner or any shared account is enabled
            if config.strategy_runner.enabled or any(
                aa.state in ("ENABLING", "ACTIVE", "DISABLING")
                for aa in self.strategy_registry.generation.alloc_accounts.values()
            ):
                self.db.set_synchronous("FULL")

            def _sync_full_on_alloc(_old: Any, new_gen: Any) -> None:
                if any(
                    aa.state in ("ENABLING", "ACTIVE", "DISABLING")
                    for aa in new_gen.alloc_accounts.values()
                ):
                    self.db.set_synchronous("FULL")

            self.strategy_registry.subscribe(_sync_full_on_alloc)

            self.ops_journal: OpsJournal | None = (
                OpsJournal(
                    default_backup_dir(self.db.path, config.database.backup_dir) / "ops-journal.jsonl",
                    clock=self.clock,
                    alerts=self.alerts,
                )
                if str(self.db.path) != ":memory:"
                else None
            )
            if self.ops_journal is not None:
                self.strategy_registry.bind_ops_journal(self.ops_journal)
            self.allocation = AllocationEngine(self.db, self.repo, clock=self.clock, alerts=self.alerts)

            db_active_pairs = {
                (r.mapping_id, r.version) for r in self.repo.list_account_mappings(state="ACTIVE")
            }
            loaded_pairs = {(r.mapping_id, r.version) for r in self.account_provenance.overlay_rows}
            if db_active_pairs != loaded_pairs:
                self.alerts.emit(
                    "ACCOUNT_MAPPING_NOT_LOADED",
                    level="ERROR",
                    msg=(
                        f"gateway.db ACTIVE account_mappings ({len(db_active_pairs)}) differ from "
                        f"startup overlay ({len(loaded_pairs)}); restart via CLI entry to synchronize"
                    ),
                    data={"db_active_count": len(db_active_pairs), "loaded_count": len(loaded_pairs)},
                )

            self.cache = AccountCache(clock=self.clock, alerts=self.alerts)
            self.quotes = QuoteHub(config.quotes, self.alerts, clock=self.clock)
            self.bus = EventBus(self.db, self.repo, clock=self.clock)
            self.calendar = TradingCalendar(config.calendar, clock=self.clock, alerts=self.alerts)
            self.risk = RiskEngine(
                config.risk,
                self.db,
                self.repo,
                self.cache,
                clock=self.clock,
                strategy_registry=self.strategy_registry,
                calendar=self.calendar,
                alerts=self.alerts,
                allocation=self.allocation,
                ops_journal=self.ops_journal,
            )
            self.strategy_registry.bind_limits_hook(self.risk.check_breaker_on_limit_change_in_uow)

            self.limiter = ConnectionLimiter(
                max_total=config.agent_listen.limits.max_total_connections,
                max_preauth=config.agent_listen.limits.max_preauth_connections,
                max_per_ip=config.agent_listen.limits.max_connections_per_ip,
                ban_max_failures=config.agent_listen.auth_fail_ban.max_failures,
                ban_window_s=float(config.agent_listen.auth_fail_ban.window_s),
                ban_duration_s=float(config.agent_listen.auth_fail_ban.ban_s),
                clock=self.clock,
            )
            self.agents = AgentManager(
                config,
                self.router,
                self.db,
                self.repo,
                self.cache,
                self.quotes,
                self.alerts,
                self.limiter,
                clock=self.clock,
                auth_fail_delay_range=auth_fail_delay_range,
            )
            self.oms = OMS(
                config,
                self.router,
                self.db,
                self.repo,
                self.bus,
                self.risk,
                self.agents,
                self.quotes,
                self.alerts,
                clock=self.clock,
            )
            self.reconciler = Reconciler(
                config,
                self.router,
                self.db,
                self.repo,
                self.bus,
                self.oms,
                self.agents,
                self.cache,
                self.quotes,
                self.alerts,
                clock=self.clock,
            )

            # Cross-wire callbacks
            self.cache.set_rpc_caller(
                self.agents.call_account,
                link_epoch_lookup=lambda aid: (
                    lnk.link_epoch if (lnk := self.agents.current_link(aid)) is not None else None
                ),
            )
            self.quotes.bind_agent_bridge(
                rpc_caller=self.agents.call_agent,
                is_agent_ready=self.agents.is_agent_ready,
                agent_subs_getter=self.agents.agent_quote_subs,
                agent_subs_updater=self.agents.update_agent_quote_subs,
                agent_caps_getter=self.agents.agent_caps,
            )
            self.refdata = RefDataHub(
                rpc_caller=self.agents.call_agent,
                source_selector=self.quotes.require_source_agent,
                quotes=self.quotes,
                clock=self.clock,
                alerts=self.alerts,
            )
            self.calendar.bind_agent_bridge(
                rpc_caller=self.agents.call_agent,
                source_selector=self._calendar_source_agent,
                spawn=self.reconciler._spawn,
                should_enforce=self._is_calendar_enforced,
            )
            self.account_discovery = AccountDiscoveryService(
                config,
                self.account_provenance,
                self.router,
                self.db,
                self.repo,
                self.alerts,
                clock=self.clock,
                link_lookup=self.agents.current_link,
                readiness_lookup=self.agents.account_state,
                strategy_registry=self.strategy_registry,
            )
            self.agents.bind_handlers(
                on_reliable_event=self.oms.on_agent_event,
                on_registered=self.reconciler.on_agent_registered,
                on_late_rpc=self.oms.on_late_rpc_response,
                on_account_ready=lambda acct: self.oms.flush_deferred_cancels_for_account(acct.account_id),
                on_need_recon=self.reconciler.request_agent_recon,
                on_declared_accounts=self.account_discovery.on_declared_accounts,
            )
            self.oms.bind_reconciler_hooks(
                on_need_recon=self.reconciler.request_agent_recon,
                on_place_timeout=self.reconciler.request_place_timeout_probe,
                on_uncancellable=self.reconciler.request_order_probe,
            )

            self.takeover = TakeoverRegistry(
                self.db,
                self.strategy_registry,
                self.oms,
                self.bus,
                config=config,
                clock=self.clock,
                alerts=self.alerts,
            )
            self.cancel_jobs = CancelJobExecutor(
                self.db,
                self.oms,
                self.agents,
                self.strategy_registry,
                config=config,
                clock=self.clock,
                takeover=self.takeover,
                on_probe_order=self.reconciler.request_order_probe,
            )
            self.spm = StrategyProcessManager(
                config,
                self.db,
                self.repo,
                self.strategy_registry,
                self.takeover,
                self.calendar,
                self.alerts,
                clock=self.clock,
            )
            self.cancel_jobs.bind_runtime_blocker_probe(self.spm.shutdown_blockers)
            self.strategy_logs = StrategyLogReader(
                config,
                self.strategy_registry,
                self.redactor,
                clock=self.clock,
            )
            self.strategy_logs.bind_session_probe(self.takeover.has_active_session)
            self._backup_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="qgw-backup")
            self._eod_backup_deferred: bool = False
            self.last_backup_us: int | None = None
            disk_paths: list[Path] = []
            if str(self.db.path) != ":memory:":
                disk_paths.append(self.db.path)
            if config.logging.strategy_log_root.strip():
                disk_paths.append(Path(config.logging.strategy_log_root))
            elif config.logging.dir.strip():
                disk_paths.append(Path(config.logging.dir))
            self.notifier = OpsNotifier(
                config.alerts,
                self.alerts,
                clock=self.clock,
                disk_paths=tuple(disk_paths),
            )
            self.restore = RestoreManager(
                self.db,
                self.repo,
                self.risk,
                self.strategy_registry,
                self.allocation,
                self.ops_journal,
                self.alerts,
                reconciler=self.reconciler,
                cache=self.cache,
                configured_accounts=config.accounts.keys(),
                on_unlocked=self._on_restore_unlocked,
                clock=self.clock,
            )
            self.notifier.bind_selfcheck(
                summary_builder=self._build_daily_selfcheck_summary,
                is_trading_day=self.calendar.is_trading_day,
            )
            self.reconciler.bind_eod_backup_hook(self.trigger_eod_backup)

            self.oms.bind_allocation(self.allocation, self.strategy_registry)
            self.oms.bind_credit_snapshot_provider(self._build_live_credit_snapshot)
            self.oms.bind_calendar(self.calendar)
            self.oms.bind_takeover(self.takeover)
            self.reconciler.bind_allocation(self.allocation, self.strategy_registry, self.calendar)
            self.strategy_registry.subscribe(self.takeover.on_generation_published)

            # Startup DB recovery (§7.10, alloc §8.2, §2.3, §5.1, §5.3, §9.4)
            self.risk.load_switches_from_db()
            self.bus.load_from_db()
            self.oms.load_from_db()
            self.reconciler.load_from_db()
            self.spm.on_gateway_startup()
            self.takeover.arm_startup_deadlines()
            self.allocation.run_self_audit(enter_safe_mode_on_failure=True)
            self.restore.on_gateway_startup()
            if self.ops_journal is not None:
                self.ops_journal.reconcile_unresolved_intents(self.db.conn)
        except BaseException:
            self.db.close()
            self._db_lock.release()
            raise

        self.servers: list[ServerTransport] = []
        self._ticker_task: asyncio.Task[None] | None = None
        self._running: bool = False
        self._log_listener: logging.handlers.QueueListener | None = None
        self._log_handler: logging.Handler | None = None
        self._log_file_handler: logging.Handler | None = None
        self._log_redaction: LogRedactionInstall | None = None

    def _is_calendar_enforced(self) -> bool:
        if self.config.risk.session_guard != "off":
            return True
        if self.config.alerts.webhooks:
            return True
        return any(
            aa.state in ("ENABLING", "ACTIVE", "DISABLING")
            for aa in self.strategy_registry.generation.alloc_accounts.values()
        )

    def _calendar_source_agent(self) -> str | None:
        for aid in self.config.quotes.source_agents:
            if self.agents.is_agent_ready(aid):
                return aid
        for aid in self.config.agents:
            if self.agents.is_agent_ready(aid):
                return aid
        return None

    def _tick_config_switches(self) -> None:
        self.strategy_registry.tick_switches(self.reconciler.reconciled_accounts)

    def _build_daily_selfcheck_summary(self) -> dict[str, Any]:
        agents_st = self.agents.agents_status()
        connected = sum(1 for a in agents_st if a.connected)
        ready_accs = sum(
            1
            for acct in self.router.all_accounts()
            if self.agents.account_state(acct.account_id).value == "READY"
        )
        gen = self.strategy_registry.generation
        active_freezes = sum(len(self.allocation.list_freezes(aid)) for aid in gen.alloc_accounts)
        open_jobs = int(
            self.db.conn.execute("SELECT COUNT(*) FROM cancel_jobs WHERE state != 'DONE'").fetchone()[0]
        )
        return {
            "trading_day": self.clock.trading_day(),
            "agents_connected": connected,
            "agents_total": len(agents_st),
            "accounts_ready": ready_accs,
            "accounts_total": len(self.router.all_accounts()),
            "strategies_total": len(gen.strategies),
            "strategies_running": sum(1 for s in gen.strategies if self.spm.has_live_run(s)),
            "active_freezes": active_freezes,
            "open_cancel_jobs": open_jobs,
            "restore_pending": self.restore.is_restore_pending(),
            "last_backup_us": self.last_backup_us,
        }

    def trigger_eod_backup(self, *, tag: str = "eod") -> bool:
        """Schedule an off-loop locked EOD backup; skips & alerts while restore lock is active (§5.3, B11a)."""
        if str(self.db.path) == ":memory:":
            return False
        if self.restore.is_restore_pending():
            self._eod_backup_deferred = True
            self.alerts.emit(
                "BACKUP_SKIPPED_RESTORE",
                level="WARNING",
                msg="EOD backup skipped while restore_pending lock is active; will catch up on unlock",
                data={"batch_id": self.restore.current_batch_id()},
            )
            return False
        db_path = self.db.path
        bdir = default_backup_dir(db_path, self.config.database.backup_dir)
        ts_us = self.clock.now_us()

        def _do_backup() -> None:
            try:
                res = create_locked_backup(db_path, bdir, tag=tag, now_us=ts_us)
                if not res.skipped:
                    self.last_backup_us = ts_us
                    self._eod_backup_deferred = False
            except Exception as exc:
                self.alerts.emit(
                    "BACKUP_FAILED",
                    level="CRITICAL",
                    msg=f"automated {tag} backup failed: {exc}",
                    data={"tag": tag, "error": type(exc).__name__},
                )

        try:
            self._backup_executor.submit(_do_backup)
            return True
        except RuntimeError:
            return False

    def _build_live_credit_snapshot(self, account_id: str) -> Any:
        """Build a live Q1-Q7 validated CreditSnapshot for shared CREDIT admission (default OFF / fail-closed)."""
        import json as _json

        from qmt_gateway.core.credit_allocation import load_credit_gate
        from qmt_gateway.core.credit_snapshot import CreditSnapshotResult

        gate = load_credit_gate(self.db.conn, account_id)
        if gate is None or not gate.caps.credit_enabled:
            return CreditSnapshotResult(status="BLOCK", snapshot=None, reasons=("credit_disabled",))
        acct = self.router.get(account_id)
        link = self.agents.current_link(acct.agent_id)
        aa = self.strategy_registry.generation.alloc_accounts.get(account_id)
        max_age_us = aa.config.snapshot_max_age_s * 1_000_000 if aa is not None else None
        t1_dig, t2_dig, t2_us, flow_cutoff_us, flow_gap = self.cache.get_credit_sandwich_evidence(account_id)
        if flow_cutoff_us is None:
            wm_row = self.db.conn.execute(
                "SELECT flow_wm_json FROM alloc_credit_gate WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if wm_row is not None and wm_row[0]:
                try:
                    wm_obj = _json.loads(str(wm_row[0]))
                    raw_cut = wm_obj.get("cutoff_us") if isinstance(wm_obj, dict) else None
                    if isinstance(raw_cut, int) and not isinstance(raw_cut, bool):
                        flow_cutoff_us = raw_cut
                except Exception:
                    pass
        return self.cache.build_credit_snapshot(
            acct,
            caps=gate.caps,
            expected_link_epoch=link.link_epoch if link is not None else None,
            expected_instance_id=link.instance_id if link is not None else None,
            t1_digest=t1_dig,
            t2_digest=t2_dig,
            t2_us=t2_us,
            flow_cutoff_us=flow_cutoff_us,
            flow_gap=flow_gap,
            max_age_us=max_age_us,
        )

    def _on_restore_unlocked(self) -> None:
        """Immediately catch up a deferred EOD backup once restore lock is released (§5.3)."""
        if self._eod_backup_deferred or str(self.db.path) != ":memory:":
            self.trigger_eod_backup(tag="post-restore")

    def _on_safe_mode(self, reason: str) -> None:
        self.alerts.emit("SAFE_MODE", level="CRITICAL", msg=reason)

    def _on_transport_alert(self, code: str, level: str, msg: str, data: dict[str, Any]) -> None:
        self.alerts.emit(code, level=level, msg=msg, data=data)

    def _register_dynamic_secrets(self, secrets_iter: Iterable[str]) -> None:
        items = tuple(s for s in secrets_iter if s)
        if not items:
            return
        self.redactor.add_secrets(items)
        register_process_redaction_secrets(items)

    def _set_pinned_secrets(self, secrets_iter: Iterable[str]) -> None:
        items = tuple(s for s in secrets_iter if s)
        self.redactor.set_pinned_secrets(items)
        set_process_pinned_redaction_secrets(items)

    def _rebuild_indices_safe(self) -> None:
        try:
            self.strategy_registry.load_from_db(raise_on_shared_mismatch=False)
            self.risk.load_switches_from_db()
            self.bus.load_from_db()
            self.oms.load_from_db()
            self.allocation.run_self_audit(enter_safe_mode_on_failure=True)
        except Exception:
            log.exception("index rebuild failed")

    def install_log_redaction(self, extra_logger_names: Iterable[str] = ()) -> int:
        """(Re)attach this app's final-text redaction filter to every current handler of the root, `qmt_gateway`,
        `qmt_gateway.*` (and `extra_logger_names`) loggers and `logging.lastResort` (idempotent, D22).

        Called by `start()`; entry points re-run it via `redaction.refresh_log_redaction()` after a framework added
        handlers. Returns the number of newly covered handlers; the pairs are removed by `_teardown_logging()`.
        """
        if self._log_redaction is None:
            self._log_redaction = LogRedactionInstall(self.redactor)
        return self._log_redaction.install(extra_logger_names)

    def _setup_logging(self) -> None:
        if self.config.logging.dir:
            self._setup_file_logging()
        self.install_log_redaction()

    def _setup_file_logging(self) -> None:
        log_dir = Path(self.config.logging.dir)
        log_dir.mkdir(parents=True, exist_ok=True)
        log_q: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=20_000)
        qh = _RedactedQueueHandler(log_q)
        fh = logging.handlers.RotatingFileHandler(
            str(log_dir / "gateway.log"),
            maxBytes=50 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        if self.config.logging.json:
            fh.setFormatter(_JsonLogFormatter(self.clock))
        else:
            fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        listener = logging.handlers.QueueListener(log_q, fh, respect_handler_level=True)
        listener.start()
        pkg_logger = logging.getLogger("qmt_gateway")
        pkg_logger.setLevel(getattr(logging, self.config.logging.level.upper(), logging.INFO))
        pkg_logger.addHandler(qh)
        self._log_listener = listener
        self._log_handler = qh
        self._log_file_handler = fh

    async def start(self, *, run_ticker: bool = True) -> None:
        if self._running:
            return
        self._setup_logging()
        al = self.config.agent_listen
        opts = TransportOptions(
            max_frame_bytes=al.max_frame_bytes,
            max_total_connections=al.limits.max_total_connections,
            max_preauth_connections=al.limits.max_preauth_connections,
            max_connections_per_ip=al.limits.max_connections_per_ip,
            auth_fail_ban_max_failures=al.auth_fail_ban.max_failures,
            auth_fail_ban_window_s=float(al.auth_fail_ban.window_s),
            auth_fail_ban_s=float(al.auth_fail_ban.ban_s),
            npipe_backlog=al.npipe.backlog,
            npipe_buffer_bytes=al.npipe.buffer_bytes,
            npipe_sddl=al.npipe.sddl,
            npipe_close_linger_s=al.npipe.close_linger_ms / 1000.0,
        )
        try:
            for ep_url in al.endpoints:
                srv = create_server(ep_url, opts, self.agents, limiter=self.limiter, clock=self.clock)
                srv.alert_fn = self._on_transport_alert
                await srv.start()
                self.servers.append(srv)
        except BaseException:
            # e.g. a squatted npipe name: release listeners already bound before propagating.
            for started in self.servers:
                try:
                    await started.stop(grace_s=0.1)
                except Exception:
                    log.exception("error stopping transport server %s", started.bound_address)
            self.servers.clear()
            self._teardown_logging()
            raise

        self._running = True
        set_windows_anti_sleep(True)
        if run_ticker:
            self._ticker_task = asyncio.get_running_loop().create_task(self._ticker_loop(), name="qgw-ticker")

    async def _ticker_loop(self) -> None:
        """Single 100ms maintenance ticker (§1.3): non-blocking with per-step isolation (Opus P0-2)."""
        try:
            while self._running:
                await asyncio.sleep(0.1)
                if not self._running:
                    break
                for step_name, fn in (
                    ("agents.tick", self.agents.tick),
                    ("reconciler.tick", self.reconciler.tick),
                    ("quotes.tick", self.quotes.tick),
                    ("calendar.tick", self.calendar.tick),
                    ("takeover.tick", self.takeover.tick),
                    ("cancel_jobs.tick", self.cancel_jobs.tick),
                    ("switches.tick", self._tick_config_switches),
                    ("spm.tick", self.spm.tick),
                    ("notifier.tick", self.notifier.tick),
                ):
                    try:
                        fn()
                    except Exception as exc:
                        log.exception("ticker step %s failed", step_name)
                        self.alerts.emit(
                            "TICKER_STEP_FAILED",
                            level="ERROR",
                            msg=f"ticker step {step_name} failed: {exc}",
                            data={"step": step_name},
                        )
        except asyncio.CancelledError:
            pass

    @property
    def bound_addresses(self) -> list[str]:
        return [s.bound_address for s in self.servers]

    async def stop(self, grace_s: float = 5.0, *, external_errors: Sequence[str] = ()) -> StopReport:
        """Stop in reverse order: SPM -> Ticker -> Agent sessions (bye) -> Listeners -> DB (§2.3, §7.10).

        Collects all component shutdown errors into ``StopReport`` and writes ``meta.spm_clean_stop_us``
        ONLY when every component (spm/web/nb/app) stopped with zero errors.
        """
        errors: list[str] = list(external_errors)
        self._running = False
        self.spm.begin_shutdown()
        self.strategy_logs.begin_shutdown()
        if self._ticker_task is not None:
            self._ticker_task.cancel()
            await asyncio.gather(self._ticker_task, return_exceptions=True)
            self._ticker_task = None

        try:
            spm_rep = await self.spm.stop_all()
            errors.extend(spm_rep.errors)
        except Exception as exc:
            log.exception("error stopping strategy process manager")
            errors.append(f"spm_stop:{type(exc).__name__}")
        finally:
            self.strategy_logs.close()
            self.notifier.close(wait=False)
            self._backup_executor.shutdown(wait=False)
            set_windows_anti_sleep(False)

        for comp_name, coro in (
            ("quotes", self.quotes.shutdown()),
            ("reconciler", self.reconciler.shutdown()),
            ("agents", self.agents.shutdown()),
        ):
            try:
                await coro
            except Exception as exc:
                log.exception("error shutting down %s", comp_name)
                errors.append(f"{comp_name}_shutdown:{type(exc).__name__}")

        for srv in self.servers:
            try:
                await srv.stop(grace_s=min(1.0, grace_s))
            except Exception as exc:
                log.exception("error stopping transport server %s", srv.bound_address)
                errors.append(f"server_stop:{srv.bound_address}:{type(exc).__name__}")
        self.servers.clear()

        try:
            self.db.checkpoint("PASSIVE")
        except Exception as exc:
            log.exception("final WAL checkpoint failed")
            errors.append(f"wal_checkpoint:{type(exc).__name__}")

        if not errors and not self.db.safe_mode:
            try:
                from qmt_gateway.storage.db import UnitOfWork

                with UnitOfWork(self.db) as uow:
                    uow.execute(
                        "INSERT INTO meta(key, value) VALUES('spm_clean_stop_us', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        (str(self.clock.now_us()),),
                    )
            except Exception as exc:
                log.exception("failed to persist meta.spm_clean_stop_us")
                errors.append(f"clean_stop_marker:{type(exc).__name__}")

        self.db.close()
        self._db_lock.release()
        self._teardown_logging()
        return StopReport(ok=(len(errors) == 0), errors=tuple(errors))

    def _teardown_logging(self) -> None:
        if self._log_listener is not None:
            self._log_listener.stop()
            self._log_listener = None
        if self._log_file_handler is not None:
            try:
                self._log_file_handler.close()
            except Exception:
                pass
            self._log_file_handler = None
        if self._log_handler is not None:
            logging.getLogger("qmt_gateway").removeHandler(self._log_handler)
            self._log_handler = None
        if self._log_redaction is not None:
            self._log_redaction.uninstall()
            self._log_redaction = None
