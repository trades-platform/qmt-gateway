"""CLI entry point ``qgw-strategy`` (``run``, ``check``, ``describe``, ``state``; R§4, B7)."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from qgw_strategy.config import (
    ConfigValidationError,
    check_no_plaintext_secret_key,
    describe_strategies,
    expand_and_validate_params,
    load_strategy_class,
    params_symbols,
    previous_symbols,
    validate_entry_spec,
)
from qgw_strategy.host import EXIT_CONFIG, EXIT_OK, run_host
from qgw_strategy.logsink import ProcessLock, ProcessLockError
from qgw_strategy.statedb import (
    STATE_DB_FILENAME,
    StateDbError,
    backup_state_db,
    dump_state_db,
    export_legacy,
)


def _ensure_strategies_root_on_sys_path(strategies_dir: str | Path | None = None) -> None:
    """Ensure the parent directory of ``strategies/`` (cwd or ``--strategies-dir``) is on ``sys.path`` (B7-05).

    Installed console scripts (``qgw-strategy``) do not prepend cwd to ``sys.path`` the way ``python -m`` does.
    """
    candidates: list[Path] = []
    if strategies_dir is not None:
        sdir = Path(strategies_dir).resolve()
        candidates.append(sdir.parent if sdir.name == "strategies" else sdir)
    env_root = os.environ.get("QGW_STRATEGIES_ROOT", "").strip()
    if env_root:
        candidates.append(Path(env_root).resolve())
    candidates.append(Path.cwd().resolve())
    for root in reversed(candidates):
        s = str(root)
        if s not in sys.path:
            sys.path.insert(0, s)


def _cmd_run(args: argparse.Namespace) -> int:
    _ensure_strategies_root_on_sys_path(args.strategies_dir)
    state_root = Path(args.state_root or os.environ.get("QGW_STATE_ROOT", ".qgw_state"))
    log_dir = Path(args.log_dir or os.environ.get("QGW_LOG_DIR") or str(state_root / "logs"))
    cfg_file = Path(args.config_file) if args.config_file else None
    return run_host(
        sid=args.sid,
        managed=bool(args.managed),
        state_root=state_root,
        log_dir=log_dir,
        config_file=cfg_file,
        connect_timeout_s=float(args.connect_timeout),
    )


def _cmd_check(args: argparse.Namespace) -> int:
    """Offline validation of strategy entry import + ref-only Params (NEVER expands env secrets!).

    Optional ``previous_params`` / ``previous_entry`` describe the saved config being replaced: its symbols are
    returned as ``previous_symbols`` without validating it.
    """
    _ensure_strategies_root_on_sys_path(args.strategies_dir)
    try:
        if args.config_file:
            raw_text = Path(args.config_file).read_text(encoding="utf-8")
        else:
            raw_text = sys.stdin.read()
        obj: Any = json.loads(raw_text)
        if not isinstance(obj, dict):
            raise ConfigValidationError("config must be a JSON object")
        prev_params = obj.pop("previous_params", None)
        prev_entry = obj.pop("previous_entry", None)
        check_no_plaintext_secret_key(obj)
        raw_cfg_sub = obj.get("config")
        cfg: dict[str, Any] = raw_cfg_sub if isinstance(raw_cfg_sub, dict) else obj
        entry = cfg.get("entry")
        if not isinstance(entry, str):
            raise ConfigValidationError("missing field 'entry'", field="entry")
        validate_entry_spec(entry)
        # Strategy modules may print on import; stdout carries only the JSON result.
        with contextlib.redirect_stdout(sys.stderr):
            cls = load_strategy_class(entry)
        allow_a = obj.get("env_allowlist") or []
        allow_b = cfg.get("env_allowlist") or []
        pass_c = cfg.get("env_passthrough") or []
        merged_allow = [
            x
            for seq in (allow_a, allow_b, pass_c)
            if isinstance(seq, list)
            for x in seq
            if isinstance(x, str)
        ]
        raw_params = cfg.get("params") or {}
        if not isinstance(raw_params, dict):
            raise ConfigValidationError("invalid field 'params'", field="params")
        params, _ = expand_and_validate_params(
            cls.Params,
            raw_params,
            env_allowlist=merged_allow,
            expand_secrets=False,
        )
        out: dict[str, Any] = {"ok": True, "entry": entry, "symbols": params_symbols(params)}
        if isinstance(prev_params, dict):
            with contextlib.redirect_stdout(sys.stderr):
                out["previous_symbols"] = previous_symbols(prev_entry or entry, prev_params)
        print(json.dumps(out, ensure_ascii=False))
        return EXIT_OK
    except (Exception, SystemExit) as exc:
        err: dict[str, Any] = {"ok": False, "error": str(exc)}
        if isinstance(exc, ConfigValidationError) and exc.field is not None:
            err["field"] = exc.field
        print(json.dumps(err, ensure_ascii=False), file=sys.stderr)
        return EXIT_CONFIG


def _cmd_describe(args: argparse.Namespace) -> int:
    """Emit JSON Schema of all available ``strategies.<mod>:<Class>`` entries without expanding secrets."""
    sdir = Path(args.strategies_dir)
    _ensure_strategies_root_on_sys_path(sdir)
    with contextlib.redirect_stdout(sys.stderr):
        info = describe_strategies(sdir)
    print(json.dumps(info, ensure_ascii=False, indent=2))
    return EXIT_OK


def _cmd_state(args: argparse.Namespace) -> int:
    """Execute ``qgw-strategy state dump|backup|export-legacy`` with D10 pre-check and locking."""
    state_root = Path(args.state_root or os.environ.get("QGW_STATE_ROOT", ".qgw_state"))
    state_dir = state_root / args.sid
    db_path = state_dir / STATE_DB_FILENAME

    # D10 step 1: check existence without creating any directory or lock file.
    if not db_path.is_file():
        print(f"error: state database not found: {db_path}", file=sys.stderr)
        return EXIT_CONFIG

    action: str = args.state_action
    run_lock: ProcessLock | None = None
    ops_lock: ProcessLock | None = None
    try:
        # D10 step 2: export-legacy takes run.lock FIRST, then ops.lock; dump/backup take ops.lock only.
        if action == "export-legacy":
            run_lock = ProcessLock(state_dir / "run.lock")
            run_lock.acquire()
        ops_lock = ProcessLock(state_dir / "ops.lock")
        ops_lock.acquire()

        # D10 step 3: re-check state.db exists under lock.
        if not db_path.is_file():
            print(f"error: state database not found: {db_path}", file=sys.stderr)
            return EXIT_CONFIG

        if action == "dump":
            payload = dump_state_db(state_dir, args.sid)
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2))
            return EXIT_OK
        if action == "backup":
            dest = backup_state_db(state_dir, args.sid, Path(args.dest))
            print(json.dumps({"ok": True, "sid": args.sid, "backup": str(dest)}, ensure_ascii=False))
            return EXIT_OK
        if action == "export-legacy":
            res = export_legacy(state_dir, args.sid)
            print(
                json.dumps(
                    {
                        "ok": True,
                        "sid": args.sid,
                        "exported_files": list(res.exported_files),
                        "archived_db": str(res.archived_db_path),
                    },
                    ensure_ascii=False,
                )
            )
            return EXIT_OK
        print(f"error: unknown state action: {action}", file=sys.stderr)
        return EXIT_CONFIG
    except (ProcessLockError, StateDbError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    finally:
        if ops_lock is not None:
            ops_lock.release()
        if run_lock is not None:
            run_lock.release()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="qgw-strategy", description="QMT Gateway thin strategy runtime host")
    sub = p.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="Run a strategy process")
    p_run.add_argument("sid", help="Strategy ID")
    p_run.add_argument("--managed", action="store_true", help="Managed mode (config & stop commands on stdin)")
    p_run.add_argument("--config-file", default=None, help="JSON config file (dev/paper/observe only)")
    p_run.add_argument("--state-root", "--state-dir", dest="state_root", default=None, help="State root directory")
    p_run.add_argument("--log-dir", default=None, help="Log root directory")
    p_run.add_argument("--strategies-dir", default=None, help="Path to strategies/ directory")
    p_run.add_argument("--connect-timeout", type=float, default=60.0, help="Initial connect timeout seconds")
    p_run.set_defaults(func=_cmd_run)

    p_chk = sub.add_parser("check", help="Offline check strategy import and ref-only Params")
    p_chk.add_argument("sid", nargs="?", default=None, help="Optional strategy ID")
    p_chk.add_argument("--config-file", default=None, help="Optional JSON config file (defaults to stdin)")
    p_chk.add_argument("--strategies-dir", default=None, help="Path to strategies/ directory")
    p_chk.set_defaults(func=_cmd_check)

    p_desc = sub.add_parser("describe", help="Describe available strategies and Params JSON schemas")
    p_desc.add_argument("--strategies-dir", default="strategies", help="Path to strategies/ directory")
    p_desc.set_defaults(func=_cmd_describe)

    p_state = sub.add_parser("state", help="Inspect, back up, or export a strategy's local state database")
    state_sub = p_state.add_subparsers(dest="state_action", required=True)

    p_dump = state_sub.add_parser("dump", help="Print a consistent read-only JSON snapshot of state.db")
    p_dump.add_argument("sid", help="Strategy ID")
    p_dump.add_argument("--state-root", "--state-dir", dest="state_root", default=None, help="State root directory")
    p_dump.set_defaults(func=_cmd_state)

    p_bkp = state_sub.add_parser("backup", help="Create an online consistent backup of state.db")
    p_bkp.add_argument("sid", help="Strategy ID")
    p_bkp.add_argument("dest", help="Destination backup file path (must not already exist)")
    p_bkp.add_argument("--state-root", "--state-dir", dest="state_root", default=None, help="State root directory")
    p_bkp.set_defaults(func=_cmd_state)

    p_exp = state_sub.add_parser("export-legacy", help="Export state.db back to legacy JSON/JSONL files for rollback")
    p_exp.add_argument("sid", help="Strategy ID")
    p_exp.add_argument("--state-root", "--state-dir", dest="state_root", default=None, help="State root directory")
    p_exp.set_defaults(func=_cmd_state)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    code: int = args.func(args)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
