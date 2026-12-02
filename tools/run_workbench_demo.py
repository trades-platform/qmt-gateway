"""Turnkey Phase 2A Web Workbench demo launcher with dual Agents and live simulated quotes (§8).

Usage:
    uv run --extra web python tools/run_workbench_demo.py [--host 127.0.0.1] [--port 8780]
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
import importlib.util
from pathlib import Path
import secrets
import shutil
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
SRC_ROOT = REPO_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from qmt_agent import AgentRuntime  # noqa: E402
from qmt_agent.config import AgentConfig  # noqa: E402
from qmt_gateway.__main__ import configure_event_loop_policy, install_shutdown_signals  # noqa: E402
from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.domain.enums import AccountReadiness  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.views import WORKBENCH_CALLER  # noqa: E402
from tools.workbench_demo_backend import DemoQmtBackend  # noqa: E402


def _has_pyzmq() -> bool:
    return importlib.util.find_spec("zmq") is not None


def _build_demo_gw_cfg(db_path: Path, tok_htsc: str, tok_gj: str, *, use_zmq: bool) -> object:
    endpoints = '["tcp://127.0.0.1:0", "zmq+tcp://127.0.0.1:0"]' if use_zmq else '["tcp://127.0.0.1:0"]'
    zmq_allow = '["127.0.0.1"]' if use_zmq else "[]"
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: {endpoints}
  zmq_allow_ips: {zmq_allow}
  codec_preference: [json, msgpack]
  hb_interval_ms: 500
  hb_timeout_ms: 15000
  duplicate_probe_timeout_ms: 3000
agents:
  htsc-01: {{provider: htsc, auth_token: "{tok_htsc}"}}
  gj-01:   {{provider: gjzq, auth_token: "{tok_gj}"}}
accounts:
  htsc_stock_01:  {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
  gj_stock_01:    {{agent_id: gj-01,   broker_account_id: "6660001", account_type: STOCK}}
orders:
  qmt_strategy_name: QGW
  broker_tag_prefix: Q
  remark_max_len: 24
  agent_place_ttl_ms: 5000
  direct_repay_encoding: amount_float_1102
risk:
  global: {{orders_per_sec: 500, burst: 500, blacklist: []}}
  accounts:
    htsc_stock_01:  {{orders_per_sec: 200, burst: 200, cancels_per_sec: 200, require_position_snapshot: false}}
    htsc_credit_01: {{orders_per_sec: 200, burst: 200, cancels_per_sec: 200, require_position_snapshot: false}}
    gj_stock_01:    {{orders_per_sec: 200, burst: 200, cancels_per_sec: 200, require_position_snapshot: false}}
quotes:
  source_agents: [htsc-01, gj-01]
  sub_mode: per_symbol
  unsubscribe_linger_s: 5
"""
    )


def _start_demo_agent(
    *,
    gw_url: str,
    agent_id: str,
    provider: str,
    token: str,
    accounts: list[dict[str, str]],
    dispatch_mode: str,
    subscribe_thread: str,
    seed: int,
    tick_ms: int,
) -> tuple[AgentRuntime, DemoQmtBackend]:
    cfg = AgentConfig(
        {
            "agent_id": agent_id,
            "provider": provider,
            "gateway_url": gw_url,
            "auth_token": token,
            "accounts": accounts,
            "codecs": ["json", "msgpack"],
            "dispatch_mode": dispatch_mode,
            "subscribe_thread": subscribe_thread,
            "gil_switch_interval_s": None,
            "io_timeout_s": 0.5,
            "reconnect": {"base_s": 0.05, "cap_s": 0.3, "stable_reset_s": 2.0},
        }
    )
    tick_iv = 0.01 if (dispatch_mode == "bridge" or subscribe_thread == "main") else 0.05
    be = DemoQmtBackend(accounts=accounts, bridge_tick_interval_s=tick_iv, seed=seed, tick_ms=tick_ms)
    rt = AgentRuntime(cfg, be)
    be.attach_runtime(rt)
    be.start_quote_feeder()
    rt.start()
    return rt, be


def _stop_demo_agent(rt: AgentRuntime, be: DemoQmtBackend) -> None:
    rt.stop_sync("demo_stop", timeout_s=3.0)
    be.stop()


async def _run_demo(args: argparse.Namespace) -> int:
    from qmt_gateway.web.server import WebHandle, serve_web

    temp_dir: Path | None = None
    if args.db:
        db_path = Path(args.db)
    else:
        temp_dir = Path(tempfile.mkdtemp(prefix="qgw_wb_demo_"))
        db_path = temp_dir / "demo.db"

    use_zmq = (not args.no_zmq) and _has_pyzmq()
    if (not args.no_zmq) and not use_zmq:
        print("[demo] pyzmq not installed; gj-01 falling back to TCP", file=sys.stderr)

    tok_htsc = secrets.token_urlsafe(32)
    tok_gj = secrets.token_urlsafe(32)
    web_token = secrets.token_urlsafe(32)

    cfg = _build_demo_gw_cfg(db_path, tok_htsc, tok_gj, use_zmq=use_zmq)
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()
    install_shutdown_signals(loop, stop_event)

    svc: GatewayService | None = None
    rt_htsc: AgentRuntime | None = None
    be_htsc: DemoQmtBackend | None = None
    rt_gj: AgentRuntime | None = None
    be_gj: DemoQmtBackend | None = None
    web: WebHandle | None = None

    try:
        svc = await GatewayService.start(cfg, auth_fail_delay_range=(0.0, 0.01))  # type: ignore[arg-type]
        tcp_url = next(addr for addr in svc.bound_addresses if addr.startswith("tcp://"))
        zmq_url = next((addr for addr in svc.bound_addresses if addr.startswith("zmq+tcp://")), tcp_url)

        rt_htsc, be_htsc = _start_demo_agent(
            gw_url=tcp_url,
            agent_id="htsc-01",
            provider="htsc",
            token=tok_htsc,
            accounts=[
                {"broker_account_id": "8880001", "account_type": "STOCK"},
                {"broker_account_id": "8880002", "account_type": "CREDIT"},
            ],
            dispatch_mode="bridge",
            subscribe_thread="main",
            seed=args.seed,
            tick_ms=args.tick_ms,
        )
        rt_gj, be_gj = _start_demo_agent(
            gw_url=zmq_url,
            agent_id="gj-01",
            provider="gjzq",
            token=tok_gj,
            accounts=[{"broker_account_id": "6660001", "account_type": "STOCK"}],
            dispatch_mode="direct",
            subscribe_thread="any",
            seed=args.seed + 1,
            tick_ms=args.tick_ms,
        )

        static_dir = Path(args.static_dir) if args.static_dir else (REPO_ROOT / "web" / "dist")
        web = await serve_web(svc, host=args.host, port=args.port, token=web_token, static_dir=static_dir)

        deadline = time.perf_counter() + 15.0
        while time.perf_counter() < deadline:
            accts = svc.accounts_overview(WORKBENCH_CALLER)
            if len(accts) == 3 and all(a.readiness is AccountReadiness.READY for a in accts):
                break
            await asyncio.sleep(0.05)

        print(f"\nWorkbench: http://{web.host}:{web.port}/#token={web_token}")
        print("\nAgents:")
        for st in svc.agents_status():
            mode = st.last_hb.mode if st.last_hb is not None else "-"
            print(f"  - {st.agent_id:10s} provider={st.provider:6s} transport={st.transport or '-':8s} mode={mode}")
        print("\nAccounts:")
        for a in svc.accounts_overview(WORKBENCH_CALLER):
            print(
                f"  - {a.account_id:15s} agent={a.agent_id:8s} type={a.account_type.value:6s} "
                f"broker=****{a.broker_account_id[-4:]} readiness={a.readiness.value}"
            )
        if not (static_dir.resolve() / "index.html").is_file():
            print(
                "\n[hint] Frontend not built yet. Build with `npm --prefix web ci && npm --prefix web run build` "
                f"or run dev server `npm --prefix web run dev` (proxies /api -> http://{web.host}:{web.port})."
            )
        print("\nPress Ctrl-C to stop.", flush=True)

        await stop_event.wait()
    finally:
        if web is not None:
            await web.stop()
        if rt_htsc is not None and be_htsc is not None:
            await asyncio.to_thread(_stop_demo_agent, rt_htsc, be_htsc)
        if rt_gj is not None and be_gj is not None:
            await asyncio.to_thread(_stop_demo_agent, rt_gj, be_gj)
        if svc is not None:
            await svc.stop()
        if temp_dir is not None:
            shutil.rmtree(temp_dir, ignore_errors=True)
    return 0


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="run_workbench_demo", description="Phase 2A Web Workbench turnkey demo")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8780)
    parser.add_argument("--static-dir", default=None)
    parser.add_argument("--db", default=None)
    parser.add_argument("--no-zmq", action="store_true")
    parser.add_argument("--seed", type=int, default=20261202)
    parser.add_argument("--tick-ms", type=int, default=500)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)

    try:
        from qmt_gateway.web.server import serve_web  # noqa: F401
    except ModuleNotFoundError as exc:
        top = (exc.name or "").split(".")[0]
        if top in {"fastapi", "starlette", "uvicorn", "pydantic"}:
            sys.stderr.write("需要 Web 依赖：pip install 'qmt-gateway[web]'\n")
            return 2
        raise

    # Configure loop policy before asyncio.run (Windows SelectorEventLoop for ZMQ)
    use_zmq = (not args.no_zmq) and _has_pyzmq()
    dummy_cfg = _build_demo_gw_cfg(Path("unused.db"), "t" * 32, "u" * 32, use_zmq=use_zmq)
    configure_event_loop_policy(dummy_cfg)  # type: ignore[arg-type]
    return asyncio.run(_run_demo(args))


if __name__ == "__main__":
    raise SystemExit(main())
