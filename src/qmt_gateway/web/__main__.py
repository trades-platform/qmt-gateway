"""CLI entrypoint: `qmt-gateway-web -c gateway.yaml` (§5.1, §20.10).

Module-level imports MUST stay restricted to stdlib + qmt_gateway.{config,errors,__main__} so importing
this module without the optional `[web]` extra never fails (verified by T-STA-04 & T-STA-06); the service,
northbound and web modules are imported inside `_run`.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable, Sequence
import ipaddress
import logging
import os
from pathlib import Path
import sys

from qmt_gateway.__main__ import (
    ShutdownEvent,
    StartupGuard,
    configure_event_loop_policy,
    install_shutdown_signals,
    load_entry_config,
)
from qmt_gateway.config import GatewayConfig, YamlStrategiesImportPlan
from qmt_gateway.errors import ConfigError
from typing import Any

log = logging.getLogger("qmt_gateway.web")

_WEB_DEP_TOP_MODULES = frozenset({"fastapi", "starlette", "uvicorn", "pydantic"})
_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")
_PROG = "qmt-gateway-web"


def _is_loopback_host(host: str) -> bool:
    h = host.strip().lower()
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


def check_web_token(
    cfg: GatewayConfig,
    token: str,
    *,
    yaml_import_plan: YamlStrategiesImportPlan | None = None,
) -> None:
    """``QGW_WEB_TOKEN`` must differ from every Agent token, strategy secret and proxy secret (D20/D22); checked
    before any listener starts. The message never contains a credential."""
    existing = set(cfg.secret_values())
    if yaml_import_plan is not None and yaml_import_plan.action == "import":
        existing.update(st.secret for st in yaml_import_plan.strategies.values() if st.secret)
    if token in existing:
        raise ConfigError("环境变量 QGW_WEB_TOKEN 不得与任何 Agent/策略/代理口令相同")


async def _run(
    cfg: GatewayConfig,
    *,
    host: str,
    port: int,
    token: str,
    static_dir: Path | None,
    guard: StartupGuard | None = None,
    yaml_import_plan: YamlStrategiesImportPlan | None = None,
    lifecycle_lock: Any = None,
) -> None:
    """Service → northbound → Workbench (D20). A startup failure runs the reverse cleanup and re-raises the original
    exception; ``guard.serving`` is set once everything started."""
    from qmt_gateway.northbound.runtime import NorthboundHandle, install_sighup_reload, start_northbound
    from qmt_gateway.redaction import refresh_log_redaction
    from qmt_gateway.service import GatewayService
    from qmt_gateway.web.server import WebHandle, serve_web

    guard = guard or StartupGuard(_PROG)
    loop = asyncio.get_running_loop()
    stop_event = ShutdownEvent()
    lock_handed_off = False
    try:
        check_web_token(cfg, token, yaml_import_plan=yaml_import_plan)
        install_shutdown_signals(loop, stop_event)
    except Exception as exc:
        if lifecycle_lock is not None:
            lifecycle_lock.release()
        guard.failed(exc)
        raise

    svc: GatewayService | None = None
    nb: NorthboundHandle | None = None
    web: WebHandle | None = None
    remove_sighup: Callable[[], None] | None = None
    try:
        try:
            lock_handed_off = True
            svc = await GatewayService.start(
                cfg,
                lifecycle_lock=lifecycle_lock,
                yaml_import_plan=yaml_import_plan,
                extra_principal_secrets=(token,),
            )
            svc.configure_strategy_logs(extra_secrets=(token,))
            stop_event.add_fence(svc.begin_spm_shutdown)
            stop_event.add_fence(svc.workers.begin_shutdown)
            nb = await start_northbound(svc, cfg)
            if nb is not None:
                # The stop-signal callback fences the northbound layer before `web.stop()` starts draining (D20).
                stop_event.add_fence(nb.begin_shutdown)
                if nb.bound_addresses:
                    from qmt_gateway.core.strategy_procs import select_local_nb_url

                    local_url = select_local_nb_url(nb.bound_addresses)
                    if local_url is not None:
                        svc.spm.bind_nb_url_provider(lambda: local_url)
                if sys.platform != "win32":
                    remove_sighup = install_sighup_reload(loop, nb)
            web = await serve_web(svc, host=host, port=port, token=token, static_dir=static_dir)
            # uvicorn configured its loggers inside serve_web(): cover every handler added since start (D22).
            refresh_log_redaction(_UVICORN_LOGGERS)
        except Exception as exc:
            if not lock_handed_off and lifecycle_lock is not None:
                lifecycle_lock.release()
            guard.failed(exc)
            raise
        log.info(
            "qmt-gateway listening on %s; northbound %s; workbench http://%s:%d",
            svc.bound_addresses,
            nb.bound_addresses if nb is not None else [],
            web.host,
            web.port,
        )
        guard.serving = True
        try:
            await svc.run_auto_restore(web_ready=True)
        except Exception:
            log.exception("auto-restore on startup failed")
        svc.workers.allow_start()
        await stop_event.wait()
    finally:
        log.info("qmt-gateway-web shutting down...")
        ext_errors: list[str] = []
        if svc is not None:
            svc.begin_spm_shutdown()
        if nb is not None:
            nb.begin_shutdown()  # also on error paths: fenced before any await below
        if svc is not None:
            try:
                # Workers stop in parallel; how that ends is logged but is no error of the gateway.
                spm_rep, _ = await asyncio.gather(svc.stop_all_strategies(), svc.workers.stop_all())
                ext_errors.extend(spm_rep.errors)
            except Exception as exc:
                log.exception("error stopping strategies")
                ext_errors.append(f"spm_stop:{type(exc).__name__}")
        try:
            if web is not None:
                try:
                    await web.stop()
                except Exception as exc:
                    log.exception("error stopping web server")
                    ext_errors.append(f"web_stop:{type(exc).__name__}")
        finally:
            try:
                if remove_sighup is not None:
                    remove_sighup()
            finally:
                try:
                    if nb is not None:
                        try:
                            await nb.stop()
                        except Exception as exc:
                            log.exception("error stopping northbound")
                            ext_errors.append(f"nb_stop:{type(exc).__name__}")
                finally:
                    if svc is not None:
                        await svc.stop(external_errors=ext_errors)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog=_PROG, description="QMT Gateway + Phase 2A Web Workbench")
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

    guard = StartupGuard(_PROG)
    loaded = None
    try:
        loaded = load_entry_config(args.config, extra_secrets=(token,))
        if loaded is None:
            return 2
        configure_event_loop_policy(loaded.config)
        static_dir = Path(args.static_dir) if args.static_dir else None
        asyncio.run(
            _run(
                loaded.config,
                host=args.host,
                port=args.port,
                token=token,
                static_dir=static_dir,
                guard=guard,
                yaml_import_plan=loaded.yaml_import_plan,
                lifecycle_lock=loaded.lifecycle_lock,
            )
        )
    except Exception as exc:  # token conflict and any other startup failure: one sanitized line (D22)
        if guard.serving:
            raise
        return guard.report(exc)
    finally:
        if loaded is not None and loaded.lifecycle_lock is not None:
            loaded.lifecycle_lock.release()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
