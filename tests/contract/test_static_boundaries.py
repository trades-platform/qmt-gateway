"""Static boundary and architecture invariant checks (T-STA-01..06)."""

from __future__ import annotations

import ast
import os
from pathlib import Path
import re
import subprocess
import sys
import tomllib

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SRC_DIR = REPO_ROOT / "src" / "qmt_gateway"
WEB_DIR = SRC_DIR / "web"
AGENT_DIR = REPO_ROOT / "qmt_agent"


def _py_files(root: Path) -> list[Path]:
    return [p for p in sorted(root.rglob("*.py")) if "__pycache__" not in p.parts]


def _dep_name(spec: str) -> str:
    return re.split(r"[\s<>=!~;\[]", spec.strip(), 1)[0].lower()


def _import_modules(tree: ast.AST) -> list[str]:
    mods: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.append(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.append(node.module)
    return mods


@pytest.mark.contract
def test_sta_01_no_xtquant_and_agent_ast_safety() -> None:
    # 1) No xtquant or miniQMT references in source code (including web/*.py)
    forbidden_re = re.compile(r"\b(xtquant|miniQMT|miniqmt)\b", re.IGNORECASE)
    for directory in (SRC_DIR, AGENT_DIR):
        for p in _py_files(directory):
            text = p.read_text(encoding="utf-8")
            assert not forbidden_re.search(text), f"forbidden xtquant/miniQMT ref in {p}"

    # 2) qmt_agent has zero eval/exec/__import__ and zero getattr with external/untrusted strings
    for p in _py_files(AGENT_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                assert node.func.id not in ("eval", "exec", "__import__"), (
                    f"forbidden call {node.func.id} in {p}:{node.lineno}"
                )
                if node.func.id == "getattr" and len(node.args) >= 2:
                    attr_arg = node.args[1]
                    if not isinstance(attr_arg, ast.Constant):
                        # Only permitted in normalize.py constant table iteration, compat/sockopts constant tuples,
                        # transport_zmq constant option tuples, and __init__.py collect_api(builtins, names)
                        assert p.name in ("normalize.py", "sockopts.py", "transport_zmq.py", "__init__.py"), (
                            f"non-constant getattr in {p}:{node.lineno}"
                        )


@pytest.mark.contract
def test_sta_03_no_threading_in_core_domain_storage() -> None:
    for sub in ("core", "domain", "storage", "web"):
        for p in _py_files(SRC_DIR / sub):
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            for mod in _import_modules(tree):
                assert mod != "threading" and not mod.startswith("threading."), (
                    f"threading import forbidden in {p}"
                )


@pytest.mark.contract
def test_sta_04_core_runtime_boundaries() -> None:
    pyproject_text = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert "xtquant" not in pyproject_text.lower(), "xtquant must not appear in pyproject.toml"

    pyproject = tomllib.loads(pyproject_text)
    project = pyproject["project"]
    core_deps = {_dep_name(d) for d in project["dependencies"]}
    assert core_deps == {"msgspec", "pyyaml"}, f"unexpected core dependencies: {core_deps}"

    extras: dict[str, list[str]] = project.get("optional-dependencies", {})
    assert set(extras.keys()) <= {"zmq", "uvloop", "web"}
    web_deps = {_dep_name(d) for d in extras["web"]}
    assert web_deps == {"fastapi", "uvicorn"}, f"unexpected [web] extra deps: {web_deps}"

    web_forbidden_elsewhere = {"fastapi", "uvicorn", "starlette", "pydantic"}
    assert not (core_deps & web_forbidden_elsewhere)
    for extra_name, dep_list in extras.items():
        dep_names = {_dep_name(d) for d in dep_list}
        assert "pydantic" not in dep_names, f"pydantic must not be listed in extra {extra_name}"
        if extra_name != "web":
            assert not (dep_names & web_forbidden_elsewhere), (
                f"web dep found in non-web extra {extra_name}: {dep_names}"
            )

    # Forbidden future modules must not exist
    for forbidden_path in (
        REPO_ROOT / "sdk",
        SRC_DIR / "admin",
        SRC_DIR / "core" / "strategy_hub.py",
        SRC_DIR / "core" / "policies.py",
        SRC_DIR / "transport" / "uds.py",
        SRC_DIR / "transport" / "zmq_pubsub.py",
    ):
        assert not forbidden_path.exists(), f"forbidden module path exists: {forbidden_path}"

    # Core runtime files (outside WEB_DIR) must never import web deps, qmt_agent, or qmt_gateway.web*
    for p in _py_files(SRC_DIR):
        in_web = p.resolve().is_relative_to(WEB_DIR.resolve())
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        if not in_web:
            for mod in _import_modules(tree):
                top = mod.split(".")[0]
                assert top not in ("fastapi", "uvicorn", "starlette", "pydantic", "qmt_agent"), (
                    f"forbidden import {mod} in core file {p}"
                )
                assert mod != "qmt_gateway.web" and not mod.startswith("qmt_gateway.web."), (
                    f"core file {p} must not import {mod}"
                )
        else:
            for mod in _import_modules(tree):
                top = mod.split(".")[0]
                assert top not in ("pydantic", "qmt_agent", "zmq"), (
                    f"forbidden import {mod} in web file {p}"
                )
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and node.attr == "_app":
                    raise AssertionError(f"web file {p}:{node.lineno} must not access ._app")

    # Module-level imports in web/__init__.py and web/__main__.py must stay free of web deps & web submodules
    for entry in (WEB_DIR / "__init__.py", WEB_DIR / "__main__.py"):
        tree = ast.parse(entry.read_text(encoding="utf-8"), filename=str(entry))
        for stmt in tree.body:
            mod_names: list[str] = []
            if isinstance(stmt, ast.Import):
                mod_names.extend(a.name for a in stmt.names)
            elif isinstance(stmt, ast.ImportFrom) and stmt.module:
                mod_names.append(stmt.module)
            for mod in mod_names:
                top = mod.split(".")[0]
                assert top not in ("fastapi", "starlette", "uvicorn"), (
                    f"module-level web dep import {mod} forbidden in {entry}"
                )
                assert not mod.startswith("qmt_gateway.web."), (
                    f"module-level web submodule import {mod} forbidden in {entry}"
                )

    for p in _py_files(AGENT_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for mod in _import_modules(tree):
            assert mod.split(".")[0] != "qmt_gateway", f"qmt_agent must not import qmt_gateway in {p}"


@pytest.mark.contract
def test_sta_05_no_ln_layer_or_quote_abbreviations() -> None:
    bad_ident_re = re.compile(r"^(QuoteL[12]|L[1-5]Transport|L[1-5]Protocol|L[1-5]Layer|L[1-5]Quote)$")
    for directory in (SRC_DIR, AGENT_DIR):
        for p in _py_files(directory):
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            for node in ast.walk(tree):
                if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                    assert not bad_ident_re.match(node.name), f"forbidden L<n> identifier {node.name} in {p}"


@pytest.mark.contract
def test_sta_06_core_import_without_web_extra() -> None:
    """Core runtime and `qmt_gateway.web.__main__` must import and return exit code 2 without `[web]` extra."""
    script = """
import importlib
import pkgutil
import sys

BLOCKED = {"fastapi", "starlette", "uvicorn", "pydantic"}

class _BlockWebDeps:
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split(".")[0] in BLOCKED:
            raise ModuleNotFoundError(f"blocked optional dep: {fullname}", name=fullname)
        return None

sys.meta_path.insert(0, _BlockWebDeps())

import qmt_gateway
for modinfo in pkgutil.walk_packages(qmt_gateway.__path__, prefix="qmt_gateway."):
    name = modinfo.name
    if name.startswith("qmt_gateway.web.") and name != "qmt_gateway.web.__main__":
        continue
    try:
        importlib.import_module(name)
    except ModuleNotFoundError as exc:
        if (exc.name or "").split(".")[0] in {"zmq", "uvloop"}:
            continue
        raise

import qmt_gateway.web.__main__ as web_main
rc = web_main.main(["-c", "unused.yaml"])
assert rc == 2, f"expected exit code 2 without web extra, got {rc}"
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT / "src")
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"T-STA-06 failed:\nstdout={proc.stdout}\nstderr={proc.stderr}"
