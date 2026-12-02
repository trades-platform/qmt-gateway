"""CLI entrypoint: `python -m qmt_gateway -c gateway.yaml` with graceful signal shutdown (§10, §15)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from collections.abc import Sequence

from qmt_gateway.config import GatewayConfig, load_config
from qmt_gateway.service import GatewayService

log = logging.getLogger("qmt_gateway")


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


def configure_event_loop_policy(cfg: GatewayConfig) -> None:
    """Configure WindowsSelectorEventLoopPolicy for ZMQ on Windows, or uvloop on Linux when available (§15)."""
    if sys.platform == "win32":
        if cfg.has_zmq_endpoint():
            policy_cls = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
            if policy_cls is not None:
                asyncio.set_event_loop_policy(policy_cls())
    else:
        try:
            import uvloop

            asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
        except ImportError:
            pass


async def run_gateway(cfg: GatewayConfig, *, allow_account_remap: bool = False) -> None:
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    install_shutdown_signals(loop, stop_event)
    service = await GatewayService.start(cfg, allow_account_remap=allow_account_remap)
    log.info("qmt-gateway listening on %s", service.bound_addresses)
    try:
        await stop_event.wait()
    finally:
        log.info("qmt-gateway shutting down...")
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

    cfg = load_config(args.config)
    configure_event_loop_policy(cfg)
    asyncio.run(run_gateway(cfg, allow_account_remap=args.allow_account_remap))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
