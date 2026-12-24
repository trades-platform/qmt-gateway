"""CLI entrypoint: `python -m qmt_gateway -c gateway.yaml` with graceful signal shutdown (§10, §15, §20.10)."""

from __future__ import annotations

import argparse
import asyncio
import errno
import logging
import signal
import sys
from collections.abc import Callable, Iterable, Sequence
from typing import NamedTuple

from qmt_gateway.config import (
    AccountProvenance,
    GatewayConfig,
    YamlStrategiesImportPlan,
    merge_account_overlay,
    parse_host_config_text,
    plan_yaml_strategies_import,
    read_config_file,
    validate_config,
)
from qmt_gateway.errors import ConfigError
from qmt_gateway.redaction import install_process_log_redaction
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import DbLifecycleLock, acquire_db_lifecycle_lock


class LoadedEntryConfig(NamedTuple):
    config: GatewayConfig
    provenance: AccountProvenance
    yaml_import_plan: YamlStrategiesImportPlan | None = None
    lifecycle_lock: DbLifecycleLock | None = None

log = logging.getLogger("qmt_gateway")


class ShutdownEvent(asyncio.Event):
    """Stop event of a process entry whose ``set()`` first runs the registered synchronous stop fences
    (``NorthboundHandle.begin_shutdown``, D20): the signal callback fences the northbound layer before any
    asynchronous stop step (Web drain, northbound stop) can run. A fence added after a stop was requested runs
    immediately."""

    def __init__(self) -> None:
        super().__init__()
        self._fences: list[Callable[[], None]] = []

    def add_fence(self, fence: Callable[[], None]) -> None:
        self._fences.append(fence)
        if self.is_set():
            self._run_fence(fence)

    def set(self) -> None:
        for fence in self._fences:
            self._run_fence(fence)
        super().set()

    @staticmethod
    def _run_fence(fence: Callable[[], None]) -> None:
        try:
            fence()
        except Exception:
            log.exception("stop fence failed")


class StartupGuard:
    """Startup phase of a process entry (signals → service → northbound → SIGHUP hook → Workbench). ``main()`` reports
    an exception escaping before :attr:`serving` was set as one sanitized stderr line via :meth:`report`:
    ``ConfigError`` → its sanitized message, exit 2; anything else → ``"<prog>: startup failed (<ExceptionType>[: errno
    <NAME>])"``, exit 1 — never ``str(exc)``, paths, input values, a traceback or chained exceptions (security spec
    "配置与启动错误不回显输入"). The entry coroutines themselves re-raise the original exception after cleanup."""

    def __init__(self, prog: str) -> None:
        self.prog = prog
        self.serving = False

    def failed(self, exc: Exception) -> None:
        """Called at the failure point, while the service's (redacting) log handlers may still exist: the details are
        logged only when a handler is installed, never through ``logging.lastResort`` (stderr)."""
        if log.hasHandlers():
            log.error("%s startup failed", self.prog, exc_info=exc)

    def report(self, exc: Exception) -> int:
        if isinstance(exc, ConfigError):
            line, code = str(exc), 2
        else:
            kind = type(exc).__name__
            if isinstance(exc, OSError) and isinstance(exc.errno, int):
                kind += f": errno {errno.errorcode.get(exc.errno, str(exc.errno))}"
            line, code = f"{self.prog}: startup failed ({kind})", 1
        sys.stderr.write(f"{line}\n")
        return code


def install_shutdown_signals(loop: asyncio.AbstractEventLoop, stop_event: asyncio.Event) -> None:
    """Install SIGINT/SIGTERM (POSIX) or SIGINT/SIGBREAK (Windows) handlers (§15.2)."""
    if sys.platform == "win32":
        def _win_handler(_signum: int, _frame: object) -> None:
            loop.call_soon_threadsafe(stop_event.set)

        signal.signal(signal.SIGINT, _win_handler)
        sigbreak = getattr(signal, "SIGBREAK", None)
        if sigbreak is not None:
            signal.signal(sigbreak, _win_handler)
    else:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                signal.signal(sig, lambda _s, _f: loop.call_soon_threadsafe(stop_event.set))


def configure_event_loop_policy(cfg: GatewayConfig | None = None) -> None:
    """Use uvloop on Linux when available; on Windows pick Selector when ZMQ endpoints are configured (Z11)."""
    if sys.platform == "win32":
        if cfg is not None and cfg.has_zmq_endpoints():
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    else:
        try:
            import uvloop

            asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
        except ImportError:
            pass


def load_entry_config(path: str, *, extra_secrets: Iterable[str] = ()) -> LoadedEntryConfig | None:
    """Load the config of a process entry following R§9.10 exact order (D20/D22/Issue #40/B1).

    1. Read YAML and separate raw ``strategies:`` BEFORE env expansion; expand & structurally parse host only.
    2. Acquire the DB lifecycle lock (handed off to ``GatewayApp`` on success; released on any failure).
    3. Under the lock, read ``account_mappings`` overlay and ``meta.yaml_strategies_digest`` read-only.
    4. Merge overlay, then cross-validate host config (overlay-only accounts referenced by ``risk.accounts`` pass).
    5. Evaluate the 6-row R§9.10 import matrix (only expanding/validating ``strategies:`` if importing).
    """
    from qmt_gateway.storage.overlay import read_account_overlay, read_yaml_strategies_digest

    lock: DbLifecycleLock | None = None
    try:
        text = read_config_file(path)
        host_cfg, raw_strats = parse_host_config_text(text)
        lock = acquire_db_lifecycle_lock(host_cfg.database.path)
        overlay = read_account_overlay(host_cfg.database.path)
        db_digest = read_yaml_strategies_digest(host_cfg.database.path)
        merged, prov = merge_account_overlay(host_cfg, overlay)
        cfg = validate_config(merged)
        plan = plan_yaml_strategies_import(cfg, raw_strats, db_digest)
    except ConfigError as exc:
        if lock is not None:
            lock.release()
        sys.stderr.write(f"{exc}\n")
        return None
    except BaseException:
        if lock is not None:
            lock.release()
        raise

    import_secrets = (
        tuple(st.secret for st in plan.strategies.values() if st.secret)
        if plan.action == "import"
        else ()
    )
    install_process_log_redaction(cfg, extra_secrets=extra_secrets, extra_strategy_secrets=import_secrets)
    return LoadedEntryConfig(config=cfg, provenance=prov, yaml_import_plan=plan, lifecycle_lock=lock)


async def run_gateway(
    cfg: GatewayConfig,
    *,
    allow_account_remap: bool = False,
    guard: StartupGuard | None = None,
    account_provenance: AccountProvenance | None = None,
    yaml_import_plan: YamlStrategiesImportPlan | None = None,
    lifecycle_lock: DbLifecycleLock | None = None,
) -> None:
    """Service → northbound (D20); SIGINT/SIGTERM fence the northbound layer synchronously, then stop in reverse:
    SIGHUP handler removed → ``nb.stop()`` → ``service.stop()`` (each step runs even if an earlier one fails). A
    startup failure runs the same reverse cleanup and re-raises; ``guard.serving`` is set once startup completed."""
    from qmt_gateway.northbound.runtime import NorthboundHandle, install_sighup_reload, start_northbound

    guard = guard or StartupGuard("qmt-gateway")
    loop = asyncio.get_running_loop()
    stop_event = ShutdownEvent()
    lock_handed_off = False
    try:
        install_shutdown_signals(loop, stop_event)
        lock_handed_off = True
        service = await GatewayService.start(
            cfg,
            allow_account_remap=allow_account_remap,
            account_provenance=account_provenance,
            lifecycle_lock=lifecycle_lock,
            yaml_import_plan=yaml_import_plan,
        )
    except Exception as exc:
        if not lock_handed_off and lifecycle_lock is not None:
            lifecycle_lock.release()
        guard.failed(exc)
        raise
    nb: NorthboundHandle | None = None
    remove_sighup: Callable[[], None] | None = None
    stop_event.add_fence(service.begin_spm_shutdown)
    try:
        try:
            nb = await start_northbound(service, cfg)
            if nb is not None:
                stop_event.add_fence(nb.begin_shutdown)
                if nb.bound_addresses:
                    from qmt_gateway.core.strategy_procs import select_local_nb_url

                    local_url = select_local_nb_url(nb.bound_addresses)
                    if local_url is not None:
                        service.spm.bind_nb_url_provider(lambda: local_url)
                if sys.platform != "win32":
                    remove_sighup = install_sighup_reload(loop, nb)
        except Exception as exc:
            guard.failed(exc)
            raise
        log.info(
            "qmt-gateway listening on %s; northbound %s",
            service.bound_addresses,
            nb.bound_addresses if nb is not None else [],
        )
        guard.serving = True
        try:
            await service.run_auto_restore(web_ready=False)
        except Exception:
            log.exception("auto-restore check on startup failed")
        await stop_event.wait()
    finally:
        log.info("qmt-gateway shutting down...")
        ext_errors: list[str] = []
        service.begin_spm_shutdown()
        try:
            spm_rep = await service.stop_all_strategies()
            ext_errors.extend(spm_rep.errors)
        except Exception as exc:
            log.exception("error stopping strategies")
            ext_errors.append(f"spm_stop:{type(exc).__name__}")
        try:
            try:
                if remove_sighup is not None:
                    remove_sighup()
            finally:
                if nb is not None:
                    try:
                        await nb.stop()
                    except Exception as exc:
                        log.exception("error stopping northbound")
                        ext_errors.append(f"nb_stop:{type(exc).__name__}")
        finally:
            await service.stop(external_errors=ext_errors)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qmt-gateway", description="QMT Multi-Broker Trading Gateway (Phase 1)")
    parser.add_argument("-c", "--config", required=True, help="Path to gateway YAML config file")
    parser.add_argument(
        "--allow-account-remap",
        action="store_true",
        help="Allow changing existing logical account 4-tuple mapping (audited)",
    )
    args = parser.parse_args(argv)

    guard = StartupGuard("qmt-gateway")
    loaded: LoadedEntryConfig | None = None
    try:
        loaded = load_entry_config(args.config)
        if loaded is None:
            return 2
        configure_event_loop_policy(loaded.config)
        asyncio.run(
            run_gateway(
                loaded.config,
                allow_account_remap=args.allow_account_remap,
                guard=guard,
                account_provenance=loaded.provenance,
                yaml_import_plan=loaded.yaml_import_plan,
                lifecycle_lock=loaded.lifecycle_lock,
            )
        )
    except Exception as exc:
        if guard.serving:
            raise
        return guard.report(exc)
    finally:
        if loaded is not None and loaded.lifecycle_lock is not None:
            loaded.lifecycle_lock.release()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
