#!/usr/bin/env python3
"""Package qmt_agent/ into a deployable zip archive or zero-file-I/O single-file strategy (§4.3)."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import pprint
import re
from typing import Any
import zipfile

BUNDLE_EXCLUDE = frozenset(("entry_template.py",))
_STRATEGY_BEGIN = "# --- QGW-STRATEGY-BEGIN ---"
_STRATEGY_END = "# --- QGW-STRATEGY-END ---"


def package_agent(repo_root: Path, output_path: Path) -> Path:
    agent_dir = repo_root / "qmt_agent"
    example_cfg = repo_root / "config" / "agent.example.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(output_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(agent_dir.rglob("*.py")):
            if "__pycache__" in file_path.parts:
                continue
            rel = file_path.relative_to(repo_root)
            zf.write(file_path, arcname=str(rel))
        if example_cfg.exists():
            zf.write(example_cfg, arcname="agent.example.json")
    return output_path


def _extract_strategy_section(entry_src: str) -> str:
    start = entry_src.find(_STRATEGY_BEGIN)
    end = entry_src.find(_STRATEGY_END)
    if start < 0 or end < 0 or end <= start:
        raise ValueError("entry_template.py missing QGW-STRATEGY markers")
    return entry_src[start + len(_STRATEGY_BEGIN) : end].strip() + "\n"


def _replace_inline_config(strategy_src: str, inline_config: dict[str, Any]) -> str:
    formatted = pprint.pformat(inline_config, width=100, sort_dicts=False)
    pattern = re.compile(r"^INLINE_CONFIG\s*=\s*\{.*?^\}", re.MULTILINE | re.DOTALL)
    replaced, count = pattern.subn(lambda _m: "INLINE_CONFIG = " + formatted, strategy_src, count=1)
    if count != 1:
        raise ValueError("failed to locate INLINE_CONFIG block in entry_template.py")
    return replaced


def build_singlefile(
    repo_root: Path,
    output_path: Path,
    *,
    inline_config: dict[str, Any] | None = None,
) -> Path:
    """Build a reproducible Py3.6 single-file strategy bundle with in-memory MetaPathFinder (D-09, D-24)."""
    agent_dir = repo_root / "qmt_agent"
    pairs: list[tuple[str, str]] = []
    packages: set[str] = set()
    for file_path in sorted(agent_dir.rglob("*.py")):
        if "__pycache__" in file_path.parts or file_path.name in BUNDLE_EXCLUDE:
            continue
        rel = file_path.relative_to(agent_dir)
        parts = list(rel.parts)
        if parts[-1] == "__init__.py":
            mod_name = ".".join(["qmt_agent"] + parts[:-1])
            packages.add(mod_name)
        else:
            parts[-1] = parts[-1][:-3]
            mod_name = ".".join(["qmt_agent"] + parts)
        src = file_path.read_text(encoding="utf-8").replace("\r\n", "\n")
        pairs.append((mod_name, src))
    pairs.sort(key=lambda item: item[0])
    packages_tuple = tuple(sorted(packages))

    h = hashlib.sha256()
    for name, src in pairs:
        h.update((name + "\0" + src).encode("utf-8"))
    bundle_sha = h.hexdigest()

    entry_src = (agent_dir / "entry_template.py").read_text(encoding="utf-8").replace("\r\n", "\n")
    # Embed the canonical strategy, including its template API and per-execution owner.
    strategy_src = _extract_strategy_section(entry_src)
    if inline_config is not None:
        strategy_src = _replace_inline_config(strategy_src, inline_config)

    sources_lines = ["_QGW_SOURCES = ("]
    for name, src in pairs:
        sources_lines.append("    (%r, %r)," % (name, src))
    sources_lines.append(")")
    sources_block = "\n".join(sources_lines)

    loader = """# -*- coding: utf-8 -*-
# qmt_agent single-file bundle — GENERATED FILE, DO NOT EDIT BY HAND.
# version: 1.0.0
# sha256: {sha}

import importlib
import importlib.abc
import importlib.util
import sys

_QGW_BUNDLE_SHA256 = {sha!r}
_QGW_PACKAGES = frozenset({packages!r})

{sources}


class _QgwFinder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, sha, sources, packages, bi):
        self._qgw_bundle_sha = sha
        self._sources = sources
        self._packages = packages
        self._bi = bi

    def find_spec(self, fullname, path, target=None):
        if fullname not in self._sources:
            return None
        return importlib.util.spec_from_loader(fullname, self, is_package=(fullname in self._packages))

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        name = module.__name__
        vfile = "<qgw-bundle:" + name + ">"
        module.__dict__["__builtins__"] = self._bi
        module.__dict__.setdefault("__file__", vfile)
        if name in self._packages:
            module.__path__ = []
        if name == "qmt_agent":
            module.BUNDLE_SHA256 = self._qgw_bundle_sha
        exec(compile(self._sources[name], vfile, "exec"), module.__dict__)


def _qgw_install():
    mod = sys.modules.get("qmt_agent")
    if mod is not None and getattr(mod, "BUNDLE_SHA256", None) == _QGW_BUNDLE_SHA256:
        return mod
    for k in [k for k in list(sys.modules) if k == "qmt_agent" or k.startswith("qmt_agent.")]:
        sys.modules.pop(k, None)
    sys.meta_path[:] = [f for f in sys.meta_path if not hasattr(f, "_qgw_bundle_sha")]
    sys.meta_path.insert(0, _QgwFinder(_QGW_BUNDLE_SHA256, dict(_QGW_SOURCES), _QGW_PACKAGES, __builtins__))
    return importlib.import_module("qmt_agent")


qmt_agent = _qgw_install()

{strategy}""".format(sha=bundle_sha, packages=packages_tuple, sources=sources_block, strategy=strategy_src)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(loader, encoding="utf-8")
    return output_path


def main() -> int:
    parser = argparse.ArgumentParser(description="Bundle qmt_agent into a deployable zip or single-file strategy.")
    parser.add_argument(
        "--single-file",
        action="store_true",
        help="Generate a zero-file-I/O single-file strategy (dist/qmt_agent_singlefile.py)",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=None,
        help="Destination path (default: dist/qmt_agent-1.0.0.zip or dist/qmt_agent_singlefile.py)",
    )
    parser.add_argument(
        "--inline-config",
        default=None,
        help="Optional agent.json path whose contents replace INLINE_CONFIG (contains auth_token; do NOT commit!)",
    )
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent

    if args.single_file:
        out_path = Path(args.output) if args.output else Path("dist/qmt_agent_singlefile.py")
        inline_cfg = None
        if args.inline_config:
            inline_cfg = json.loads(Path(args.inline_config).read_text(encoding="utf-8-sig"))
        out = build_singlefile(root, out_path, inline_config=inline_cfg)
        print(f"Built single-file qmt_agent -> {out}")
        if inline_cfg is not None:
            print("WARNING: output embeds INLINE_CONFIG (including auth_token); keep out of version control!")
        return 0

    out_path = Path(args.output) if args.output else Path("dist/qmt_agent-1.0.0.zip")
    out = package_agent(root, out_path)
    print(f"Packaged qmt_agent -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
