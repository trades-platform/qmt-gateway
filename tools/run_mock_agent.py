#!/usr/bin/env python3
"""Standalone runner launching qmt_agent backed by MockQmtBackend or pybind MockQmtHost."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
import sys
import time

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import qmt_agent  # noqa: E402
from qmt_agent import AgentRuntime  # noqa: E402
from qmt_agent.config import load_config  # noqa: E402
from qmt_agent.mock_backend import MockQmtBackend  # noqa: E402
from qmt_agent.mock_host import MockQmtHost, make_ext_module  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Run standalone mock qmt_agent process.")
    parser.add_argument("-c", "--config", required=True, help="Path to agent.json")
    parser.add_argument("--price", action="append", default=[], help="Mock price SYMBOL=PRICE (e.g. 600000.SH=10.5)")
    parser.add_argument(
        "--host-mode",
        choices=("backend", "pybind"),
        default="backend",
        help="Execution mode: direct MockQmtBackend or pybind MockQmtHost + RealQmtBackend",
    )
    args = parser.parse_args()

    cfg = load_config(args.config)
    raw_cfg = json.loads(Path(args.config).read_text(encoding="utf-8-sig"))
    backend = MockQmtBackend(accounts=cfg.accounts, pybind_objects=(args.host_mode == "pybind"))
    for item in args.price:
        if "=" in item:
            sym, px_s = item.split("=", 1)
            backend.set_price(sym.strip().upper(), float(px_s))

    stopping = [False]

    def _handle(_sig: int, _frame: object) -> None:
        stopping[0] = True

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)

    if args.host_mode == "pybind":
        x_mod = make_ext_module(backend) if cfg.x_layer_enabled else None
        host = MockQmtHost(backend, x_module=x_mod)
        entry_src = (ROOT / "qmt_agent" / "entry_template.py").read_text(encoding="utf-8")
        s0 = entry_src.index("# --- QGW-STRATEGY-BEGIN ---") + len("# --- QGW-STRATEGY-BEGIN ---")
        s1 = entry_src.index("# --- QGW-STRATEGY-END ---")
        strategy_src = entry_src[s0:s1]
        ns = host.make_globals({"qmt_agent": qmt_agent, "__name__": "__qgw_mock_strategy__"})
        exec(compile(strategy_src, "entry_template.py", "exec"), ns)
        ns["INLINE_CONFIG"] = raw_cfg
        ns["CONFIG_PATH"] = None
        ns["X_MODULE"] = x_mod
        host.load_strategy(ns)
        host.run_init(timeout_s=5.0)
        try:
            while not stopping[0]:
                time.sleep(0.1)
        finally:
            host.run_stop(timeout_s=3.0)
            backend.stop()
        return 0

    rt = AgentRuntime(cfg, backend)
    backend.attach_runtime(rt)
    rt.start()
    try:
        while not stopping[0]:
            time.sleep(0.1)
    finally:
        rt.stop_sync("sig_exit", timeout_s=3.0)
        backend.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
