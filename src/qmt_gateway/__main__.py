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

from qmt_gateway.config import AccountProvenance, GatewayConfig, load_config_with_provenance
from qmt_gateway.errors import ConfigError
from qmt_gateway.redaction import install_process_log_redaction
from qmt_gateway.service import GatewayService


class LoadedEntryConfig(NamedTuple):
    config: GatewayConfig
    provenance: AccountProvenance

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
    """Load the config of a process entry (D20/D22/Issue #40).

    Reading, decoding, parsing, overlay merging and validation all happen here: any failure — including a
    missing/unreadable file or non-UTF-8 content (``read_config_file``) — is reported as one sanitized ``ConfigError``
    line (no traceback, no exception chain, no path or file bytes) and yields `None` (exit code 2); on success a
    process-level log redaction filter is installed and kept until the process exits.
    """
    from qmt_gateway.storage.overlay import read_account_overlay

    try:
        cfg, prov = load_config_with_provenance(
            path,
            overlay_loader=lambda c: read_account_overlay(c.database.path),
        )
    except ConfigError as exc:
        sys.stderr.write(f"{exc}\n")
        return None
    install_process_log_redaction(cfg, extra_secrets=extra_secrets)
    return LoadedEntryConfig(config=cfg, provenance=prov)


async def run_gateway(
    cfg: GatewayConfig,
    *,
    allow_account_remap: bool = False,
    guard: StartupGuard | None = None,
    account_provenance: AccountProvenance | None = None,
) -> None:
    """Service → northbound (D20); SIGINT/SIGTERM fence the northbound layer synchronously, then stop in reverse:
    SIGHUP handler removed → ``nb.stop()`` → ``service.stop()`` (each step runs even if an earlier one fails). A
    startup failure runs the same reverse cleanup and re-raises; ``guard.serving`` is set once startup completed."""
    from qmt_gateway.northbound.runtime import NorthboundHandle, install_sighup_reload, start_northbound

    guard = guard or StartupGuard("qmt-gateway")
    loop = asyncio.get_running_loop()
    stop_event = ShutdownEvent()
    try:
        install_shutdown_signals(loop, stop_event)
        service = await GatewayService.start(
            cfg,
            allow_account_remap=allow_account_remap,
            account_provenance=account_provenance,
        )
    except Exception as exc:
        guard.failed(exc)
        raise
    nb: NorthboundHandle | None = None
    remove_sighup: Callable[[], None] | None = None
    try:
        try:
            nb = await start_northbound(service, cfg)
            if nb is not None:
                stop_event.add_fence(nb.begin_shutdown)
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
        await stop_event.wait()
    finally:
        log.info("qmt-gateway shutting down...")
        try:
            try:
                if remove_sighup is not None:
                    remove_sighup()
            finally:
                if nb is not None:
                    await nb.stop()
        finally:
            await service.stop()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qmt-gateway", description="QMT Multi-Broker Trading Gateway (Phase 1)")
    parser.add_argument("-c", "--config", required=True, help="Path to gateway YAML config file")
    parser.add_argument(
        "--allow-account-remap",
        action="store_true",
        help="Allow changing existing logical account 4-tuple mapping (audited)",
    )
    args = parser.parse_args(argv)

    loaded = load_entry_config(args.config)
    if loaded is None:
        return 2
    configure_event_loop_policy(loaded.config)
    guard = StartupGuard("qmt-gateway")
    try:
        asyncio.run(
            run_gateway(
                loaded.config,
                allow_account_remap=args.allow_account_remap,
                guard=guard,
                account_provenance=loaded.provenance,
            )
        )
    except Exception as exc:
        if guard.serving:
            raise
        return guard.report(exc)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
