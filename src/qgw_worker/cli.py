"""Command line of the worker runtime: ``run`` (used by the gateway), ``describe`` and ``check``."""

from __future__ import annotations

import argparse
import importlib
import inspect
import json
import os
import re
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import msgspec

from qgw_worker.api import Params, Worker, first_doc_line
from qgw_worker.host import (
    EXIT_CONFIG,
    EXIT_OK,
    ConfigError,
    describe_error,
    inspect_worker,
    is_worker_class,
    load_worker,
    params_schema,
    resolve_params,
    run_host,
    take_stdout,
)

_MODULE_RE = re.compile(r"[a-z][a-z0-9_]*")


def _use_workers_dir(workers_dir: str) -> Path:
    """Make ``workers`` importable from the parent of ``workers_dir``."""
    path = Path(workers_dir).resolve()
    if path.name != "workers":
        raise SystemExit("--workers-dir must point to a directory named 'workers'")
    sys.path.insert(0, str(path.parent))
    return path


def _print_json(fd: int, obj: Any) -> None:
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        out.write(json.dumps(obj, ensure_ascii=False) + "\n")


def _describe_worker(cls: type[Worker]) -> dict[str, Any]:
    spec = inspect_worker(cls)

    def params(p: type[Params]) -> dict[str, Any]:
        schema, secret = params_schema(p)
        return {"params_schema": schema, "secret_ref_fields": sorted(secret)}

    return {
        "title": cls.title or first_doc_line(cls) or cls.__name__,
        "doc": inspect.getdoc(cls) or "",
        "max_parallel": cls.max_parallel,
        "serves": cls.serve is not Worker.serve,
        **params(cls.Params),
        "tasks": [
            {
                "name": t.name,
                "title": t.title,
                "doc": inspect.getdoc(getattr(cls, t.name)) or "",
                "triggers": msgspec.to_builtins(t.triggers),
                **params(t.params),
            }
            for t in spec.tasks.values()
        ],
    }


def _cmd_describe(args: argparse.Namespace) -> int:
    """List all entries; a file that cannot be loaded only shows up under ``errors``."""
    out = take_stdout()  # Modules may print while being imported.
    workers_dir = _use_workers_dir(args.workers_dir)
    entries: dict[str, Any] = {}
    errors: dict[str, str] = {}
    for py in sorted(workers_dir.glob("*.py")):
        if py.name.startswith("_"):
            continue
        mod_name = f"workers.{py.stem}"
        try:
            if _MODULE_RE.fullmatch(py.stem) is None:
                raise ConfigError("file names must use lower-case letters, digits and '_'")
            mod = importlib.import_module(mod_name)
            found = {
                f"{mod_name}:{name}": _describe_worker(obj)
                for name, obj in vars(mod).items()
                if is_worker_class(obj) and obj.__module__ == mod_name and not name.startswith("_")
            }
            entries.update(found)
        except (Exception, SystemExit) as exc:
            errors[mod_name] = describe_error(exc)[:300]
    _print_json(out, {"entries": entries, "errors": errors})
    return EXIT_OK


def _cmd_check(args: argparse.Namespace) -> int:
    """Validate parameters read from stdin without any secret value.

    Input: ``{"entry": ..., "params": {...}, "tasks": {"<task>": {...}}, "env_passthrough": [...]}``; ``params`` and
    ``tasks`` are optional and only checked if present.
    """
    out = take_stdout()
    try:
        try:
            req = json.loads(sys.stdin.read())
        except ValueError as exc:
            raise ConfigError(f"invalid request: {exc}") from None
        if not isinstance(req, dict) or not isinstance(req.get("entry"), str):
            raise ConfigError("missing field 'entry'", field="entry")
        tasks, env_names = req.get("tasks", {}), req.get("env_passthrough", [])
        if not isinstance(tasks, dict) or not isinstance(env_names, list):
            raise ConfigError("'tasks' must be an object and 'env_passthrough' a list")
        _use_workers_dir(args.workers_dir)
        spec = load_worker(req["entry"])
        checks: list[tuple[type[Params], Any, str]] = []
        if "params" in req:
            checks.append((spec.cls.Params, req["params"], "params"))
        for name, raw in tasks.items():
            if name not in spec.tasks:
                raise ConfigError(f"unknown task {name!r}", field=f"tasks.{name}")
            checks.append((spec.tasks[name].params, raw, f"tasks.{name}"))
        for cls, raw, prefix in checks:
            if not isinstance(raw, dict):
                raise ConfigError(f"{prefix} must be an object", field=prefix)
            resolve_params(cls, raw, env_names=env_names, environ=None, prefix=prefix)
    except ConfigError as exc:
        _print_json(out, {"ok": False, "field": exc.field, "error": str(exc)})
        return EXIT_CONFIG
    _print_json(out, {"ok": True})
    return EXIT_OK


def _cmd_run(args: argparse.Namespace) -> int:
    _use_workers_dir(args.workers_dir)
    run_host(args.worker_id)
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m qgw_worker", description="Background worker runtime")
    sub = p.add_subparsers(dest="command", required=True)
    commands = (
        ("run", "Run a service; configuration and commands are read from stdin", _cmd_run),
        ("describe", "List services, their parameters and tasks as JSON", _cmd_describe),
        ("check", "Validate the parameters given as JSON on stdin", _cmd_check),
    )
    for name, text, func in commands:
        c = sub.add_parser(name, help=text)
        if name == "run":
            c.add_argument("worker_id")
        c.add_argument("--workers-dir", default="workers", help="Path of the workers/ directory")
        c.set_defaults(func=func)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    code: int = args.func(args)
    return code
