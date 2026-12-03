#!/usr/bin/env python3
"""Sandbox subprocess runner for T-P2B-15: loads singlefile bundle under S1/S2 file-I/O restrictions."""

from __future__ import annotations

import argparse
import builtins
import io
import json
import logging
import os
from pathlib import Path
import signal
import sys
import time


def _block_fileio(*_args: object, **_kwargs: object) -> object:
    raise PermissionError("sandbox blocked file I/O")


def _make_s1_builtins() -> dict[str, object]:
    bi = dict(vars(builtins))
    bi["open"] = _block_fileio
    return bi


def _enable_s2_sandbox() -> None:
    builtins.open = _block_fileio  # type: ignore[assignment]
    io.open = _block_fileio  # type: ignore[assignment]
    os.makedirs = _block_fileio  # type: ignore[assignment]
    os.mkdir = _block_fileio  # type: ignore[assignment]
    if hasattr(logging.FileHandler, "_builtin_open"):
        logging.FileHandler._builtin_open = staticmethod(_block_fileio)  # type: ignore[assignment]


def main() -> int:
    parser = argparse.ArgumentParser(description="Run single-file qmt_agent inside a zero-file-I/O sandbox.")
    parser.add_argument("--bundle", required=True, help="Path to generated qmt_agent_singlefile.py")
    parser.add_argument("--mode", choices=("S1", "S2"), required=True, help="Sandbox restriction mode")
    parser.add_argument("--config", default=None, help="Optional JSON config file to override INLINE_CONFIG")
    parser.add_argument("--price", action="append", default=[], help="Mock price SYMBOL=PRICE")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    # Step 1: Read bundle & optional config BEFORE enabling sandbox and stripping sys.path
    bundle_src = Path(args.bundle).read_text(encoding="utf-8")
    override_cfg = json.loads(Path(args.config).read_text(encoding="utf-8-sig")) if args.config else None

    # Import mock host/engine before stripping repo_root from sys.path
    if str(repo_root) not in sys.path:
        sys.path.insert(0, str(repo_root))
    from qmt_agent.mock_backend import MockQmtBackend
    from qmt_agent.mock_host import MockQmtHost

    accounts = (
        override_cfg.get("accounts", [])
        if isinstance(override_cfg, dict)
        else [{"broker_account_id": "8880001", "account_type": "STOCK"}]
    )
    engine = MockQmtBackend(accounts=accounts, pybind_objects=True)
    for item in args.price:
        if "=" in item:
            sym, px_s = item.split("=", 1)
            engine.set_price(sym.strip().upper(), float(px_s))
    host = MockQmtHost(engine)

    # Purge pre-imported qmt_agent modules and strip repository paths from sys.path
    for mod_name in [k for k in list(sys.modules) if k == "qmt_agent" or k.startswith("qmt_agent.")]:
        sys.modules.pop(mod_name, None)
    repo_resolved = str(repo_root.resolve())
    sys.path[:] = [
        p
        for p in sys.path
        if p and str(Path(p).resolve()) != repo_resolved and not str(Path(p).resolve()).startswith(repo_resolved)
    ]

    # Step 2: Enable requested sandbox mode
    if args.mode == "S2":
        _enable_s2_sandbox()
        ns_builtins: object = builtins
    else:
        ns_builtins = _make_s1_builtins()

    stopping = [False]

    def _handle(_sig: int, _frame: object) -> None:
        stopping[0] = True

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)

    ns = host.make_globals({"__name__": "__qgw_sandbox_strategy__", "__builtins__": ns_builtins})
    exec(compile(bundle_src, "<qgw-sandbox-bundle>", "exec"), ns)
    if override_cfg is not None:
        ns["INLINE_CONFIG"] = override_cfg
        ns["CONFIG_PATH"] = None

    host.load_strategy(ns)
    # Resident bundles (dispatch_mode="resident", resident_blocking=True) block inside init(): run_init() then
    # starts init on mock-main without waiting, and run_stop() delivers stop() from this (UI-like) thread.
    host.run_init(timeout_s=5.0)
    try:
        while not stopping[0]:
            time.sleep(0.05)
    finally:
        try:
            host.run_stop(timeout_s=3.0)
        except Exception:
            pass
        engine.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
