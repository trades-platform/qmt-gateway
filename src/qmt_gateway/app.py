"""GatewayApp composition root: wiring, lifecycle ordering, 100ms Ticker, logging (§1.3, §7.10, §14, §15)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
import copy
from functools import partial
import json
import logging
import logging.handlers
import os
import queue
from pathlib import Path
from typing import Any

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import (
    GatewayConfig,
    YamlStrategiesImportPlan,
    resolve_strategy_runner,
    resolve_worker_runner,
    unconfirmed_timeout_s,
)
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.core.agent_manager import AgentManager
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.allocation import AllocationEngine
from qmt_gateway.core.backup import BACKUP_FILENAME_RE, create_locked_backup, default_backup_dir
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.cancel_jobs import CancelJobExecutor
from qmt_gateway.core.event_bus import EventBus
from qmt_gateway.core.exchange_calendar import ExchangeCalendar, hkex_fetcher, szse_fetcher
from qmt_gateway.core.instrument_names import InstrumentNames
from qmt_gateway.core.metrics_hub import MetricsHub, safe_account_keys
from qmt_gateway.core.metrics_persist import MetricsPersistence
from qmt_gateway.core.notify import OpsNotifier
from qmt_gateway.core.oms import OMS
from qmt_gateway.core.ops_journal import OpsJournal
from qmt_gateway.core.order_watch import OrderWatch
from qmt_gateway.core.pnl_service import StrategyPnlService
from qmt_gateway.core.quote_fallback import FallbackQuoteController
from qmt_gateway.core.quotes import MarketDataQuery, QuoteHub
from qmt_gateway.core.reconciler import Reconciler
from qmt_gateway.core.refdata import RefDataHub
from qmt_gateway.core.restore import RestoreManager
from qmt_gateway.core.risk import RiskEngine
from qmt_gateway.core.strategy_logs import StrategyLogReader
from qmt_gateway.core.strategy_procs import StopReport, StrategyProcessManager
from qmt_gateway.core.strategy_registry import ConfigGeneration, StrategyRegistry
from qmt_gateway.core.system_settings import SystemSettingsStore
from qmt_gateway.core.takeover import TakeoverRegistry
from qmt_gateway.core.tickflow import TickflowSource
from qmt_gateway.core.winjob import set_windows_anti_sleep
from qmt_gateway.core.worker_identity import WorkerIdentities
from qmt_gateway.core.worker_manager import WorkerManager
from qmt_gateway.core.worker_store import WorkerStore
from qmt_gateway.domain.accounts import AccountRouter
from qmt_gateway.redaction import (
    LogRedactionInstall,
    SecretRedactor,
    register_process_redaction_secrets,
    set_process_pinned_redaction_secrets,
)
from qmt_gateway.storage.db import Database, DbLifecycleLock, acquire_db_lifecycle_lock, canonical_db_path
from qmt_gateway.storage.metrics_store import MetricsStore, StoreSettings, default_path
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo
from qmt_gateway.telemetry import BUCKETS_US
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.registry import create_server
from qmt_gateway.transport.spi import ServerTransport, TransportOptions

log = logging.getLogger("qmt_gateway.app")

# "off" keeps the gateway from asking the exchanges for their trading calendar, as in tests.
CALENDAR_SYNC_ENV = "QGW_CALENDAR_SYNC"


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
        lifecycle_lock: DbLifecycleLock | None = None,
        yaml_import_plan: YamlStrategiesImportPlan | None = None,
        extra_principal_secrets: Iterable[str] = (),
    ) -> None:
        self.config = config
        self.clock = clock or SystemClock(config.timezone)
        self.allow_account_remap = allow_account_remap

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
        self.metrics = MetricsHub(config.metrics, clock=self.clock, agents=config.agents)
        registry = self.metrics.registry
        self._loop_lag = registry.histogram("loop_lag_us", (), {})
        self.alerts = AlertSink(clock=self.clock, redactor=self.redactor)
        self.metrics.watch_alerts(self.alerts)
        self.router = AccountRouter(config.build_account_refs())
        # D13 / R§9.10: lifecycle lock acquired by entry (or here) before opening DB; released after db.close().
        self._db_lock = (
            lifecycle_lock if lifecycle_lock is not None else acquire_db_lifecycle_lock(config.database.path)
        )
        db_path = config.database.path
        try:
            # Raises ConfigError for configs that were built without going through load_config.
            self.strategy_runner = resolve_strategy_runner(config)
            self.worker_runner = resolve_worker_runner(config)
            self.db = Database(
                db_path if str(db_path) == ":memory:" else canonical_db_path(db_path),
                on_safe_mode=self._on_safe_mode,
                on_index_rebuild=self._rebuild_indices_safe,
                lifecycle_lock=self._db_lock,
                commit_histogram=registry.histogram("db_commit_us", (), {}),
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
            self.system_settings = SystemSettingsStore(
                self.db,
                self.repo,
                clock=self.clock,
                alerts=self.alerts,
                on_pinned_secrets=partial(self._set_pinned_secrets, "system_settings"),
            )
            self.system_settings.load_from_db()
            self.strategy_registry = StrategyRegistry(
                self.db,
                config,
                self.alerts,
                clock=self.clock,
                extra_principal_secrets=extra_sec_tuple,
                on_secret_keys=self._register_dynamic_secrets,
                on_pinned_keys=partial(self._set_pinned_secrets, "strategy"),
            )
            if yaml_import_plan is not None:
                self.strategy_registry.apply_yaml_import_plan(yaml_import_plan)
            elif config.strategies:
                self.strategy_registry.seed_legacy_strategies_if_missing(config.strategies)
            self.strategy_registry.load_from_db()
            # §5.3: synchronous=FULL while any managed strategy or shared account exists
            self._upgrade_synchronous(None, self.strategy_registry.generation)
            self.strategy_registry.subscribe(self._upgrade_synchronous)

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

            self.names = InstrumentNames(
                self.db,
                clock=self.clock,
                pick_agent=self._any_ready_agent,
                call_agent=lambda agent_id, method, params: self.agents.call_agent(agent_id, method, params),
            )
            self.cache = AccountCache(clock=self.clock, alerts=self.alerts, name_sink=self.names.observe)
            self.quotes = QuoteHub(
                config.quotes,
                self.alerts,
                clock=self.clock,
                name_sink=self.names.observe,
                rows_counter=registry.counter("quote_rows_total", ("agent",), {"agent": config.agents}),
            )
            self.bus = EventBus(self.db, self.repo, clock=self.clock)
            online = str(db_path) != ":memory:" and os.environ.get(CALENDAR_SYNC_ENV) != "off"
            self.exchange_calendar = ExchangeCalendar(
                self.db,
                clock=self.clock,
                fetch=szse_fetcher() if online else None,
                backup_fetch=hkex_fetcher() if online else None,
            )
            self.calendar = TradingCalendar(
                config.calendar, clock=self.clock, alerts=self.alerts, exchange=self.exchange_calendar
            )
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
                telemetry=registry,
            )
            self.metrics.attach_store(self._metrics_persistence())
            self.metrics.account_keys = safe_account_keys(self.router.all_accounts(), self.db_uuid)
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
                name_sink=self.names.observe,
                telemetry=registry,
                account_keys=self.metrics.account_keys,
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

            self.order_watch = OrderWatch(
                registry,
                clock=self.clock,
                alerts=self.alerts,
                open_orders=self.oms.open_orders,
                find_order=self.oms.get_or_load,
                is_reconciled=self.reconciler.reconciled_accounts.__contains__,
                order_metrics=self.oms.metrics,
                account_keys=self.metrics.account_keys,
                threshold_s=unconfirmed_timeout_s(config),
            )
            self.metrics.attention_source = self.order_watch.attention
            self.reconciler.bind_timeout_reported(self.order_watch.was_reported)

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
            self.quote_fallback = FallbackQuoteController(
                self.quotes,
                self.calendar,
                self.alerts,
                source_factory=lambda c, key: TickflowSource.create(
                    c.base_url, key, timeout_s=c.request_timeout_ms / 1000.0, batch_size=c.batch_size
                ),
                is_agent_ready=self.agents.is_agent_ready,
                clock=self.clock,
            )
            self.oms.bind_trade_block(self.quote_fallback.trade_block)
            self.quote_fallback.apply_settings(self.system_settings.get_tickflow_fallback())
            self.system_settings.on_tickflow_fallback_updated(self.quote_fallback.apply_settings)
            self.refdata = RefDataHub(
                rpc_caller=self.agents.call_agent,
                source_selector=self.quotes.require_source_agent,
                quotes=self.quotes,
                clock=self.clock,
                alerts=self.alerts,
            )
            self.calendar.bind_agent_bridge(
                rpc_caller=self.agents.call_agent,
                source_selector=self._any_ready_agent,
                spawn=self.reconciler._spawn,
                should_enforce=self._is_calendar_enforced,
            )
            self.agents.bind_handlers(
                on_reliable_event=self.oms.on_agent_event,
                on_registered=self.reconciler.on_agent_registered,
                on_late_rpc=self.oms.on_late_rpc_response,
                on_account_ready=lambda acct: self.oms.flush_deferred_cancels_for_account(acct.account_id),
                on_need_recon=self.reconciler.request_agent_recon,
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
                runner=self.strategy_runner,
                clock=self.clock,
                redactor=self.redactor,
                agent_online=lambda agent_id: self.agents.current_link(agent_id) is not None,
            )
            self.cancel_jobs.bind_runtime_blocker_probe(self.spm.shutdown_blockers)
            self.strategy_logs = StrategyLogReader(
                config,
                self.strategy_registry,
                self.redactor,
                log_root=self.strategy_runner.log_root,
                clock=self.clock,
            )
            self.strategy_logs.bind_session_probe(self.takeover.has_active_session)
            self.worker_identities = WorkerIdentities(
                config,
                local_url=self.spm._local_nb_url,
                strategy_ids=lambda: self.strategy_registry.generation.strategies,
                pin_secrets=partial(self._set_pinned_secrets, "workers"),
            )
            self.workers = WorkerManager(
                config,
                WorkerStore(self.db),
                self.alerts,
                self.redactor,
                runner=self.worker_runner,
                is_trading_day=self.calendar.is_trading_day,
                clock=self.clock,
                identities=self.worker_identities,
                calendar_settled=self.exchange_calendar.settled,
            )
            self.exchange_calendar.on_change = self.workers.on_calendar_changed
            self._backup_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="qgw-backup")
            self._eod_backup_deferred: bool = False
            self.last_backup_us: int | None = None
            disk_paths: list[Path] = []
            if str(self.db.path) != ":memory:":
                disk_paths.append(self.db.path)
            if self.strategy_runner.log_root is not None:
                disk_paths.append(self.strategy_runner.log_root)
            if self.worker_runner.log_root is not None:
                disk_paths.append(self.worker_runner.log_root)
            if config.logging.dir.strip():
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
            self.pnl = StrategyPnlService(
                self.db,
                self.strategy_registry,
                self.cache,
                self.quotes,
                self.calendar,
                self.alerts,
                clock=self.clock,
            )
            self.pnl.bind_agent_bridge(
                fetch_days=self._fetch_trading_days,
                fetch_bars=self._fetch_daily_closes,
                spawn=self.reconciler._spawn,
            )
            self.reconciler.bind_eod_backup_hook(self._on_eod_complete)
            self.reconciler.bind_eod_result_hook(self.workers.on_eod_reconciled)

            self.oms.bind_allocation(self.allocation, self.strategy_registry)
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
            self.workers.on_gateway_startup(restore_pending=self.restore.is_restore_pending())
            if self.ops_journal is not None:
                self.ops_journal.reconcile_unresolved_intents(self.db.conn)
        except BaseException:
            self.db.close()
            self._db_lock.release()
            raise

        self.servers: list[ServerTransport] = []
        self._ticker_task: asyncio.Task[None] | None = None
        self._running: bool = False
        self._stop_report: StopReport | None = None
        self._log_listener: logging.handlers.QueueListener | None = None
        self._log_handler: logging.Handler | None = None
        self._log_file_handler: logging.Handler | None = None
        self._log_redaction: LogRedactionInstall | None = None

    def _metrics_persistence(self) -> MetricsPersistence:
        """History of the gateway's metrics in a file of its own, next to the trading database by default."""
        cfg, hub = self.config.metrics.store, self.metrics
        main = None if str(self.db.path) == ":memory:" else canonical_db_path(self.db.path)
        store: MetricsStore | None = None
        reason: str | None = None
        if not cfg.enabled:
            reason = "config"
        elif main is None and not cfg.path:
            reason = "memory_main"
        else:
            offset = self.clock.now_dt().utcoffset()
            store = MetricsStore(
                StoreSettings(
                    path=Path(cfg.path) if cfg.path or main is None else default_path(main),
                    main_path=main,
                    backup_dir=None if main is None else default_backup_dir(main, self.config.database.backup_dir),
                    reserved_name=BACKUP_FILENAME_RE,
                    db_uuid=self.db_uuid,
                    started_us=hub.started_us,
                    tz_offset_min=int(offset.total_seconds()) // 60 if offset is not None else 0,
                    buckets_us=BUCKETS_US,
                    max_bytes=cfg.max_bytes,
                    min_free_bytes=cfg.min_free_bytes,
                    resume_free_bytes=cfg.resume_free_bytes,
                )
            )
        return MetricsPersistence(
            store,
            hub.registry,
            clock=self.clock,
            retention_cutoff=hub.retention_cutoff,
            on_recovered=hub.on_recovered,
            reason=reason,
        )

    def _upgrade_synchronous(self, _old: ConfigGeneration | None, gen: ConfigGeneration) -> None:
        has_managed = any(
            snap.state == "ACTIVE" and cfg is not None and cfg.kind == "managed"
            for snap in gen.strategies.values()
            for cfg in (snap.current_config, snap.effective_config)
        )
        if has_managed or any(aa.state in ("ENABLING", "ACTIVE", "DISABLING") for aa in gen.alloc_accounts.values()):
            self.db.set_synchronous("FULL")

    def _report_strategy_runner(self) -> None:
        """Log the resolved runner state; alert when strategies set to auto-restore cannot start."""
        r = self.strategy_runner
        log.info(
            "strategy_runner %s (configured %s%s); state_root=%s log_root=%s",
            "enabled" if r.enabled else "disabled",
            self.config.strategy_runner.enabled,
            f", reason {r.reason}" if r.reason else "",
            r.state_root,
            r.log_root,
        )
        if r.enabled or r.reason == "disabled_by_config":
            return
        waiting = sorted(
            sid
            for sid, snap in self.strategy_registry.generation.strategies.items()
            if snap.state == "ACTIVE"
            and snap.auto_restore
            and (cfg := snap.effective_config or snap.current_config) is not None
            and cfg.kind == "managed"
        )
        if waiting:
            self.alerts.emit(
                "STRATEGY_RUNNER_UNAVAILABLE",
                level="ERROR",
                msg=f"managed strategies cannot start ({r.reason}); auto-restore is skipped for {', '.join(waiting)}",
                data={"reason": r.reason, "sids": waiting},
            )

    def _is_calendar_enforced(self) -> bool:
        if self.config.risk.session_guard != "off":
            return True
        if self.config.alerts.webhooks:
            return True
        if self.workers.needs_calendar():
            return True
        return any(
            aa.state in ("ENABLING", "ACTIVE", "DISABLING")
            for aa in self.strategy_registry.generation.alloc_accounts.values()
        )

    def _any_ready_agent(self) -> str | None:
        """Agent for reference data: a ready quote source if there is one, without switching the active source."""
        for aid in self.config.quotes.source_agents:
            if self.agents.is_agent_ready(aid):
                return aid
        for aid in self.config.agents:
            if self.agents.is_agent_ready(aid):
                return aid
        return None

    async def _fetch_trading_days(self, start: str, end: str) -> list[Any]:
        agent_id = self._any_ready_agent()
        if agent_id is None:
            raise RuntimeError("no agent is ready")
        resp = await self.agents.call_agent(
            agent_id, "get_trading_dates", {"market": "SH", "start_date": start, "end_date": end}
        )
        dates = resp.get("dates")
        return dates if isinstance(dates, list) else []

    async def _fetch_daily_closes(self, symbols: list[str], start: str, end: str) -> dict[str, Any]:
        res = await self.quotes.get_market_data(
            MarketDataQuery(symbols=symbols, period="1d", start_time=start, end_time=end, fields=["time", "close"])
        )
        return dict(res.data)

    def _on_eod_complete(self) -> None:
        self.pnl.on_eod()
        self.trigger_eod_backup()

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
        workers = self.workers.counts()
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
            "workers_expected": workers["expected"],
            "workers_running": workers["running"],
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

    def _on_restore_unlocked(self) -> None:
        """Immediately catch up a deferred EOD backup once restore lock is released (§5.3)."""
        self.workers.on_restore_unlocked()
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

    def _set_pinned_secrets(self, bucket: str, secrets_iter: Iterable[str]) -> None:
        items = tuple(s for s in secrets_iter if s)
        self.redactor.set_pinned_secrets(bucket, items)
        set_process_pinned_redaction_secrets(bucket, items)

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
        self._report_strategy_runner()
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
        self.metrics.start()
        set_windows_anti_sleep(True)
        if run_ticker:
            self._ticker_task = asyncio.get_running_loop().create_task(self._ticker_loop(), name="qgw-ticker")

    async def _ticker_loop(self) -> None:
        """Single 100ms maintenance ticker (§1.3): non-blocking with per-step isolation (Opus P0-2)."""
        try:
            while self._running:
                due = self.clock.mono() + 0.1
                await asyncio.sleep(0.1)
                self._loop_lag.observe(max(0, int((self.clock.mono() - due) * 1_000_000)))
                if not self._running:
                    break
                for step_name, fn in (
                    ("metrics.tick", self.metrics.tick),
                    ("agents.tick", self.agents.tick),
                    ("reconciler.tick", self.reconciler.tick),
                    ("order_watch.tick", self.order_watch.tick),
                    ("quotes.tick", self.quotes.tick),
                    ("quote_fallback.tick", self.quote_fallback.tick),
                    ("exchange_calendar.tick", self.exchange_calendar.tick),
                    ("calendar.tick", self.calendar.tick),
                    ("workers.tick", self.workers.tick),
                    ("takeover.tick", self.takeover.tick),
                    ("cancel_jobs.tick", self.cancel_jobs.tick),
                    ("switches.tick", self._tick_config_switches),
                    ("spm.tick", self.spm.tick),
                    ("notifier.tick", self.notifier.tick),
                    ("pnl.tick", self.pnl.tick),
                    ("names.tick", self.names.tick),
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
        """Stop in reverse order: SPM and workers -> Ticker -> Agent sessions (bye) -> Listeners -> DB (§2.3, §7.10).

        Collects all component shutdown errors into ``StopReport`` and writes ``meta.spm_clean_stop_us``
        ONLY when every component (spm/web/nb/app) stopped with zero errors. Background workers stop next to the
        strategies, but their outcome is only logged: it says nothing about trading. A repeated call returns the
        first report.
        """
        if self._stop_report is not None:
            return self._stop_report
        errors: list[str] = list(external_errors)
        self._running = False
        self.spm.begin_shutdown()
        self.workers.begin_shutdown()
        self.strategy_logs.begin_shutdown()
        if self._ticker_task is not None:
            self._ticker_task.cancel()
            await asyncio.gather(self._ticker_task, return_exceptions=True)
            self._ticker_task = None

        workers_stopped = asyncio.ensure_future(self.workers.stop_all())
        try:
            spm_rep = await self.spm.stop_all()
            errors.extend(spm_rep.errors)
        except Exception as exc:
            log.exception("error stopping strategy process manager")
            errors.append(f"spm_stop:{type(exc).__name__}")
        finally:
            await workers_stopped
            self.workers.close()
            self.strategy_logs.close()
            self.notifier.close(wait=False)
            self._backup_executor.shutdown(wait=False)
            set_windows_anti_sleep(False)

        for comp_name, coro in (
            ("quote_fallback", self.quote_fallback.shutdown()),
            ("quotes", self.quotes.shutdown()),
            ("exchange_calendar", self.exchange_calendar.shutdown()),
            ("reconciler", self.reconciler.shutdown()),
            ("names", self.names.shutdown()),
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
            await self.metrics.stop()
        except Exception:  # its loss says nothing about a clean stop of trading
            log.exception("error stopping the metrics history")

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
        self._stop_report = StopReport(ok=(len(errors) == 0), errors=tuple(errors))
        return self._stop_report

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
