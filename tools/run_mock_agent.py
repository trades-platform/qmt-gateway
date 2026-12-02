#!/usr/bin/env python3
"""Standalone runner launching qmt_agent backed by MockQmtBackend (for multi-process / kill -9 / duplicate tests)."""

from __future__ import annotations

import argparse
import signal
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from qmt_agent import AgentRuntime  # noqa: E402
from qmt_agent.config import load_config  # noqa: E402
from qmt_agent.mock_backend import MockQmtBackend  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Run standalone mock qmt_agent process.")
    parser.add_argument("-c", "--config", required=True, help="Path to agent.json")
    parser.add_argument("--price", action="append", default=[], help="Mock price SYMBOL=PRICE (e.g. 600000.SH=10.5)")
    args = parser.parse_args()

    cfg = load_config(args.config)
    backend = MockQmtBackend(accounts=cfg.accounts)
    for item in args.price:
        if "=" in item:
            sym, px_s = item.split("=", 1)
            backend.set_price(sym.strip().upper(), float(px_s))

    rt = AgentRuntime(cfg, backend)
    backend.attach_runtime(rt)

    stopping = [False]

    def _handle(_sig: int, _frame: object) -> None:
        stopping[0] = True

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)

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
