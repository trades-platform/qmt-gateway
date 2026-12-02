"""CLI entrypoint: `qmt-gateway-web -c gateway.yaml` (§5.1).

Module-level imports MUST stay restricted to stdlib + qmt_gateway.{config,__main__} so importing
this module without the optional `[web]` extra never fails (verified by T-STA-04 & T-STA-06).
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
import ipaddress
import logging
import os
from pathlib import Path
import sys

from qmt_gateway.__main__ import configure_event_loop_policy, install_shutdown_signals
from qmt_gateway.config import GatewayConfig, load_config

log = logging.getLogger("qmt_gateway.web")

_WEB_DEP_TOP_MODULES = frozenset({"fastapi", "starlette", "uvicorn", "pydantic"})


def _is_loopback_host(host: str) -> bool:
    h = host.strip().lower()
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


async def _run(
    cfg: GatewayConfig,
    *,
    host: str,
    port: int,
    token: str,
    static_dir: Path | None,
) -> None:
    from qmt_gateway.service import GatewayService
    from qmt_gateway.web.server import WebHandle, serve_web

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    install_shutdown_signals(loop, stop_event)

    svc = await GatewayService.start(cfg)
    web: WebHandle | None = None
    try:
        web = await serve_web(svc, host=host, port=port, token=token, static_dir=static_dir)
        log.info("qmt-gateway listening on %s; workbench http://%s:%d", svc.bound_addresses, web.host, web.port)
        await stop_event.wait()
    finally:
        log.info("qmt-gateway-web shutting down...")
        if web is not None:
            await web.stop()
        await svc.stop()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qmt-gateway-web", description="QMT Gateway + Phase 2A Web Workbench")
    parser.add_argument("-c", "--config", required=True, help="Path to gateway YAML config file")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8780, help="HTTP listen port (default: 8780)")
    parser.add_argument("--static-dir", default=None, help="Path to built frontend dist directory")
    parser.add_argument(
        "--allow-remote",
        action="store_true",
        help="Allow binding HTTP server to non-loopback interface",
    )
    args = parser.parse_args(argv)

    try:
        from qmt_gateway.web.server import serve_web  # noqa: F401
    except ModuleNotFoundError as exc:
        top = (exc.name or "").split(".")[0]
        if top in _WEB_DEP_TOP_MODULES:
            sys.stderr.write("需要 Web 依赖：pip install 'qmt-gateway[web]'\n")
            return 2
        raise

    token = os.environ.get("QGW_WEB_TOKEN", "")
    if len(token) < 32:
        sys.stderr.write("环境变量 QGW_WEB_TOKEN 缺失或长度不足 32 字符\n")
        return 2

    if not _is_loopback_host(args.host) and not args.allow_remote:
        sys.stderr.write(f"拒绝绑定非回环地址 {args.host!r}；如需远程访问请显式传入 --allow-remote\n")
        return 2

    cfg = load_config(args.config)
    configure_event_loop_policy(cfg)
    static_dir = Path(args.static_dir) if args.static_dir else None
    asyncio.run(
        _run(
            cfg,
            host=args.host,
            port=args.port,
            token=token,
            static_dir=static_dir,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
