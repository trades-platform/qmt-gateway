"""Static boundary and architecture invariant checks (T-STA-01..05)."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SRC_DIR = REPO_ROOT / "src" / "qmt_gateway"
AGENT_DIR = REPO_ROOT / "qmt_agent"


def _py_files(root: Path) -> list[Path]:
    return [p for p in sorted(root.rglob("*.py")) if "__pycache__" not in p.parts]


@pytest.mark.contract
def test_sta_01_no_xtquant_and_agent_ast_safety() -> None:
    # 1) No xtquant or miniQMT references in source code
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
    for sub in ("core", "domain", "storage"):
        for p in _py_files(SRC_DIR / sub):
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert alias.name != "threading" and not alias.name.startswith("threading."), (
                            f"threading import forbidden in {p}:{node.lineno}"
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert node.module != "threading" and not node.module.startswith("threading."), (
                        f"threading import forbidden in {p}:{node.lineno}"
                    )


@pytest.mark.contract
def test_sta_04_phase1_boundaries() -> None:
    pyproject_text = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    for forbidden_pkg in ("fastapi", "uvicorn", "pydantic", "xtquant"):
        assert forbidden_pkg not in pyproject_text.lower(), f"Phase 2+ dep {forbidden_pkg} found in pyproject.toml"

    # No Phase 2+ modules exist
    for forbidden_path in (
        REPO_ROOT / "sdk",
        SRC_DIR / "admin",
        SRC_DIR / "core" / "strategy_hub.py",
        SRC_DIR / "core" / "policies.py",
        SRC_DIR / "transport" / "uds.py",
        SRC_DIR / "transport" / "zmq_pubsub.py",
    ):
        assert not forbidden_path.exists(), f"Phase 2+ module must not exist in Phase 1: {forbidden_path}"

    for p in _py_files(SRC_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    assert top not in ("fastapi", "uvicorn", "pydantic", "qmt_agent"), (
                        f"forbidden import {alias.name} in {p}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0]
                assert top not in ("fastapi", "uvicorn", "pydantic", "qmt_agent"), (
                    f"forbidden import {node.module} in {p}"
                )

    for p in _py_files(AGENT_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] != "qmt_gateway", f"qmt_agent must not import qmt_gateway in {p}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] != "qmt_gateway", f"qmt_agent must not import qmt_gateway in {p}"


@pytest.mark.contract
def test_sta_05_no_ln_layer_or_quote_abbreviations() -> None:
    bad_ident_re = re.compile(r"^(QuoteL[12]|L[1-5]Transport|L[1-5]Protocol|L[1-5]Layer|L[1-5]Quote)$")
    for directory in (SRC_DIR, AGENT_DIR):
        for p in _py_files(directory):
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            for node in ast.walk(tree):
                if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                    assert not bad_ident_re.match(node.name), f"forbidden L<n> identifier {node.name} in {p}"
