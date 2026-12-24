"""Static boundary and architecture invariant checks (T-STA-01..14)."""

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
                        # Only permitted in normalize.py/sockopts.py constant iteration,
                        # __init__.py host-object probing, and resolver.py.
                        assert p.name in (
                            "normalize.py",
                            "sockopts.py",
                            "__init__.py",
                            "resolver.py",
                        ), f"non-constant getattr in {p}:{node.lineno}"


@pytest.mark.contract
def test_sta_03_no_threading_in_core_domain_storage() -> None:
    for sub in ("core", "domain", "storage", "web", "northbound", "sdk"):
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
    assert set(extras.keys()) <= {"uvloop", "web", "nb-zmq", "strategy"}
    web_deps = {_dep_name(d) for d in extras["web"]}
    assert web_deps == {"fastapi", "uvicorn"}, f"unexpected [web] extra deps: {web_deps}"
    if "nb-zmq" in extras:
        assert {_dep_name(d) for d in extras["nb-zmq"]} == {"pyzmq"}, (
            f"unexpected [nb-zmq] extra deps: {extras['nb-zmq']}"
        )

    web_forbidden_elsewhere = {"fastapi", "uvicorn", "starlette", "pydantic"}
    assert not (core_deps & web_forbidden_elsewhere)
    for extra_name, dep_list in extras.items():
        dep_names = {_dep_name(d) for d in dep_list}
        assert "pydantic" not in dep_names, f"pydantic must not be listed in extra {extra_name}"
        if extra_name != "web":
            assert not (dep_names & web_forbidden_elsewhere), (
                f"web dep found in non-web extra {extra_name}: {dep_names}"
            )

    # Forbidden future modules and removed transports must not exist: the northbound layer lands only as
    # qmt_gateway.northbound (UDS as transport/unix.py, SDK as qmt_gateway.sdk); legacy draft locations stay forbidden.
    for forbidden_path in (
        REPO_ROOT / "sdk",
        SRC_DIR / "admin",
        SRC_DIR / "core" / "strategy_hub.py",
        SRC_DIR / "core" / "policies.py",
        SRC_DIR / "transport" / "uds.py",
        SRC_DIR / "transport" / "zmq_router.py",
        AGENT_DIR / "transport_zmq.py",
    ):
        assert not forbidden_path.exists(), f"forbidden module path exists: {forbidden_path}"

    zmq_allowed_paths = {
        (SRC_DIR / "transport" / "zmq_nb.py").resolve(),
        (SRC_DIR / "transport" / "zmq_pubsub.py").resolve(),
    }

    # Core runtime files must never import web deps, qmt_agent, qmt_gateway.web*, or zmq (except NB ZMQ modules).
    for p in _py_files(SRC_DIR):
        in_web = p.resolve().is_relative_to(WEB_DIR.resolve())
        allow_zmq = p.resolve() in zmq_allowed_paths
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        if not in_web:
            for mod in _import_modules(tree):
                top = mod.split(".")[0]
                forbidden_tops = ("fastapi", "uvicorn", "starlette", "pydantic", "qmt_agent")
                if not allow_zmq:
                    forbidden_tops = (*forbidden_tops, "zmq")
                assert top not in forbidden_tops, (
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
            assert mod.split(".")[0] not in ("qmt_gateway", "zmq"), f"forbidden import {mod} in agent file {p}"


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
        if (exc.name or "").split(".")[0] in {"uvloop"}:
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


def _is_ctx_expr(node: ast.expr) -> bool:
    if isinstance(node, ast.Name):
        return node.id in {"C", "ContextInfo", "context_info", "_C"}
    if isinstance(node, ast.Attribute):
        if (
            isinstance(node.value, ast.Name)
            and node.value.id == "self"
            and node.attr in {"_C", "_call_ctx", "context_info"}
        ):
            return True
        if node.attr == "context" and _is_ctx_expr(node.value):
            return True
    return False


def _sta_07_violations(tree: ast.AST, filename: str) -> list[str]:
    out: list[str] = []

    def visit(node: ast.AST, scope: tuple[str, ...] = ()) -> None:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = scope + (node.name,)
        if isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Store):
            if _is_ctx_expr(node.value):
                out.append(f"ContextInfo mutation {filename}:{node.lineno}")
            elif isinstance(node.value, ast.Name) and node.value.id == "self":
                if node.attr == "_C" and not (filename == "backend.py" and scope == ("RealQmtBackend", "__init__")):
                    out.append(f"self._C store outside RealQmtBackend.__init__ {filename}:{node.lineno}")
                elif node.attr == "_call_ctx" and not (
                    filename == "backend.py"
                    and scope in {("RealQmtBackend", "__init__"), ("RealQmtBackend", "bind_call_context")}
                ):
                    out.append(f"self._call_ctx store outside allowed backend methods {filename}:{node.lineno}")
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store) and node.id == "ContextInfo":
            if not (filename == "backend.py" and scope == ("RealQmtBackend", "_invoke")):
                out.append(f"ContextInfo local store outside RealQmtBackend._invoke {filename}:{node.lineno}")
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "setattr":
            if node.args and _is_ctx_expr(node.args[0]):
                out.append(f"setattr on ContextInfo {filename}:{node.lineno}")
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(tree)
    return out


@pytest.mark.contract
def test_sta_07_zero_contextinfo_mutation() -> None:
    """T-STA-07: qmt_agent/** never mutates ContextInfo and scopes _C/_call_ctx/ContextInfo stores tightly."""
    for p in _py_files(AGENT_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        assert _sta_07_violations(tree, p.name) == [], f"T-STA-07 violations in {p}"

    # Positive self-checks
    ok_backend = ast.parse(
        "class RealQmtBackend:\n"
        "    def __init__(self, c):\n"
        "        self._C = c\n"
        "        self._call_ctx = None\n"
        "    def bind_call_context(self, c):\n"
        "        prev, self._call_ctx = self._call_ctx, c\n"
        "        return prev\n"
        "    def _invoke(self):\n"
        "        ContextInfo = self._call_ctx\n"
        "        return ContextInfo\n"
    )
    assert _sta_07_violations(ok_backend, "backend.py") == []
    assert _sta_07_violations(ast.parse("def init(ContextInfo):\n    return ContextInfo.barpos\n"), "entry.py") == []

    # Negative self-checks
    for snippet, fname in (
        ("def f(self, x):\n    self._C = x\n", "backend.py"),
        ("class RealQmtBackend:\n    def other(self, x):\n        self._call_ctx = x\n", "backend.py"),
        ("def g(x):\n    ContextInfo = x\n", "driver.py"),
        ("def h(ContextInfo):\n    ContextInfo.foo = 1\n", "driver.py"),
    ):
        assert _sta_07_violations(ast.parse(snippet), fname), f"expected T-STA-07 violation for {snippet!r}"


_HOST_FILES = ("backend.py", "downloader.py", "resolver.py")
_HOST_FN_NAME_RE = re.compile(r"^fn(_[a-z0-9]+)?[0-9]*$")


def _is_host_callee(func: ast.expr) -> bool:
    if isinstance(func, ast.Attribute):
        return func.attr == "fn" or _is_ctx_expr(func.value)
    if isinstance(func, ast.Name):
        return bool(_HOST_FN_NAME_RE.match(func.id))
    return False


def _host_kw_violations(tree: ast.AST) -> list[int]:
    out: list[int] = []

    def visit(node: ast.AST, fn_name: str | None) -> None:
        for child in ast.iter_child_nodes(node):
            name = child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else fn_name
            if (
                isinstance(child, ast.Call)
                and child.keywords
                and _is_host_callee(child.func)
                and name != "get_market_data"
            ):
                out.append(child.lineno)
            visit(child, name)

    visit(tree, None)
    return out


@pytest.mark.contract
def test_sta_08_positional_only_host_calls() -> None:
    """T-STA-08: Host callables must be invoked positionally only (except RealQmtBackend.get_market_data)."""
    for fname in _HOST_FILES:
        p = AGENT_DIR / fname
        if not p.exists():
            continue
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        violations = _host_kw_violations(tree)
        assert violations == [], f"host keyword argument violations in {p}: lines {violations}"

    # Verify RealQmtBackend._invoke signature has no **kwargs and no kwonlyargs
    be_tree = ast.parse((AGENT_DIR / "backend.py").read_text(encoding="utf-8"), filename="backend.py")
    invoke_defs = [
        n for n in ast.walk(be_tree) if isinstance(n, ast.FunctionDef) and n.name == "_invoke"
    ]
    assert len(invoke_defs) == 1
    assert invoke_defs[0].args.kwarg is None and not invoke_defs[0].args.kwonlyargs

    # Gate self-check on synthetic code snippets (P1-2)
    clean_ok = ast.parse(
        "self._invoke('x', f, layer=None)\n"
        "RpcError(c, m, data={})\n"
        "threading.Thread(target=t, name='n')\n"
        "def get_market_data(self):\n"
        "    return api.fn(a, b=1)\n"
    )
    assert _host_kw_violations(clean_ok) == []

    for bad_snippet in (
        "api.fn(1, period='tick')",
        "self._C.subscribe_quote(s, period='tick')",
        "fn(x, **kw)",
        "C.context.get_full_tick(codes=[1])",
    ):
        assert len(_host_kw_violations(ast.parse(bad_snippet))) == 1, f"expected violation for {bad_snippet!r}"


def _is_str_or_str_tuple_literal(node: ast.expr) -> bool:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return True
    if isinstance(node, ast.Tuple):
        return all(_is_str_or_str_tuple_literal(el) for el in node.elts)
    return False


@pytest.mark.contract
def test_sta_09_resolver_api_specs_literal_and_unique() -> None:
    """T-STA-09: resolver._API_SPECS must be a pure literal tuple of strings/tuples with unique canonicals."""
    p = AGENT_DIR / "resolver.py"
    tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
    found = None
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            for tgt in stmt.targets:
                if isinstance(tgt, ast.Name) and tgt.id == "_API_SPECS":
                    found = stmt.value
                    break
    assert isinstance(found, ast.Tuple), "_API_SPECS must be a top-level tuple literal"
    assert len(found.elts) > 0
    seen: set[str] = set()
    for entry in found.elts:
        assert isinstance(entry, ast.Tuple) and len(entry.elts) == 3
        assert _is_str_or_str_tuple_literal(entry)
        canon_node = entry.elts[0]
        assert isinstance(canon_node, ast.Constant) and isinstance(canon_node.value, str)
        assert canon_node.value not in seen, f"duplicate canonical in _API_SPECS: {canon_node.value}"
        seen.add(canon_node.value)


_FILEIO_CALLS = {("io", "open"), ("os", "open"), ("os", "fdopen"), ("builtins", "open"), ("codecs", "open")}
_NO_IO_MODULES = ("socket", "select", "selectors", "ssl")
_LAZY_ONLY_MODULES = ("_winapi", "ctypes")


def _npipe_agent_violations(tree: ast.AST) -> list[str]:
    """T-STA-10 rules for qmt_agent/transport_npipe.py."""
    out: list[str] = []

    def visit(node: ast.AST, in_func: bool) -> None:
        for child in ast.iter_child_nodes(node):
            nested = in_func or isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda))
            if isinstance(child, ast.Call):
                fn = child.func
                if isinstance(fn, ast.Name) and fn.id == "open":
                    out.append(f"open() call line {child.lineno}")
                if isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name):
                    if (fn.value.id, fn.attr) in _FILEIO_CALLS:
                        out.append(f"{fn.value.id}.{fn.attr}() call line {child.lineno}")
            mods: list[str] = []
            if isinstance(child, ast.Import):
                mods = [a.name for a in child.names]
            elif isinstance(child, ast.ImportFrom) and child.module:
                mods = [child.module]
            for mod in mods:
                top = mod.split(".")[0]
                if top in _NO_IO_MODULES:
                    out.append(f"forbidden import {mod} line {child.lineno}")
                if top in _LAZY_ONLY_MODULES and not in_func:
                    out.append(f"module-level import {mod} line {child.lineno}")
            visit(child, nested)

    visit(tree, False)
    return out


@pytest.mark.contract
def test_sta_10_agent_npipe_transport_zero_fileio_zero_winsock_lazy_win32() -> None:
    """T-STA-10: the npipe agent transport never touches builtins.open/socket/select and imports Win32 lazily."""
    p = AGENT_DIR / "transport_npipe.py"
    tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
    assert _npipe_agent_violations(tree) == [], f"T-STA-10 violations in {p}"
    assert _npipe_agent_violations(ast.parse("def f():\n    import _winapi, ctypes\n")) == []
    for bad in (
        "import _winapi",
        "from ctypes import wintypes",
        "def f():\n    import socket\n",
        "import select",
        "def f(p):\n    return open(p)\n",
        "import io\nio.open('x')\n",
        "import os\nos.open('x', 0)\n",
    ):
        assert _npipe_agent_violations(ast.parse(bad)), f"expected T-STA-10 violation for {bad!r}"


def _is_win32_guard(test: ast.expr) -> bool:
    return (
        isinstance(test, ast.Compare)
        and isinstance(test.left, ast.Attribute)
        and isinstance(test.left.value, ast.Name)
        and test.left.value.id == "sys"
        and test.left.attr == "platform"
        and len(test.ops) == 1
        and isinstance(test.ops[0], ast.Eq)
        and len(test.comparators) == 1
        and isinstance(test.comparators[0], ast.Constant)
        and test.comparators[0].value == "win32"
    )


_WIN32_ONLY_MODULES = ("_overlapped", "_winapi", "ctypes")
_WIN32_ONLY_NAMES = ("WinDLL", "windll", "get_last_error")


def _win32_guard_violations(tree: ast.AST) -> list[str]:
    """T-STA-11: Win32-only imports/names must sit inside an ``if sys.platform == "win32":`` body."""
    out: list[str] = []

    def visit(node: ast.AST, guarded: bool) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(node, ast.If) and _is_win32_guard(node.test):
                child_guarded = guarded or child in node.body
            else:
                child_guarded = guarded
            mods: list[str] = []
            if isinstance(child, ast.Import):
                mods = [a.name for a in child.names]
            elif isinstance(child, ast.ImportFrom) and child.module:
                mods = [child.module]
            for mod in mods:
                if mod.split(".")[0] in _WIN32_ONLY_MODULES and not child_guarded:
                    out.append(f"unguarded import {mod} line {child.lineno}")
            name = child.id if isinstance(child, ast.Name) else child.attr if isinstance(child, ast.Attribute) else None
            if name in _WIN32_ONLY_NAMES and not child_guarded:
                out.append(f"unguarded {name} line {getattr(child, 'lineno', '?')}")
            if name == "windll":
                line = getattr(child, "lineno", "?")
                out.append(f"shared ctypes.windll forbidden (use a private WinDLL) line {line}")
            visit(child, child_guarded)

    visit(tree, False)
    return out


@pytest.mark.contract
def test_sta_11_gateway_npipe_win32_code_is_platform_guarded() -> None:
    """T-STA-11: npipe_win.py keeps _overlapped/_winapi/ctypes/WinDLL under the win32 guard; the platform-neutral
    npipe modules never import them (T-STA-06 imports every module on Linux)."""
    win = SRC_DIR / "transport" / "npipe_win.py"
    tree = ast.parse(win.read_text(encoding="utf-8"), filename=str(win))
    assert _win32_guard_violations(tree) == [], f"T-STA-11 violations in {win}"
    for neutral in ("npipe.py", "npipe_backend.py"):
        p = SRC_DIR / "transport" / neutral
        for mod in _import_modules(ast.parse(p.read_text(encoding="utf-8"), filename=str(p))):
            assert mod.split(".")[0] not in _WIN32_ONLY_MODULES, f"{p} must not import {mod}"
    ok = (
        'import sys\nif sys.platform == "win32":\n'
        '    import _overlapped\n    import ctypes\n    k = ctypes.WinDLL("k")\n'
    )
    assert _win32_guard_violations(ast.parse(ok)) == []
    for bad in (
        "import _overlapped",
        "import sys\nif sys.platform != 'win32':\n    import ctypes\n",
        "import sys\nif sys.platform == 'win32':\n    pass\nelse:\n    import _winapi\n",
        "from ctypes import wintypes",
        "import sys\nif sys.platform == 'win32':\n    import ctypes\n    k = ctypes.windll.kernel32\n",
        "import ctypes as c\nc.WinDLL('k')\n",
    ):
        assert _win32_guard_violations(ast.parse(bad)), f"expected T-STA-11 violation for {bad!r}"


_SELECT_MODULES = {"select", "selectors"}


def _select_violations(tree: ast.AST, allowed: str | None = None) -> list[int]:
    violations = []

    sys_names = {"sys"}
    module_cache_names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            sys_names.update(alias.asname for alias in node.names if alias.name == "sys" and alias.asname)
        elif isinstance(node, ast.ImportFrom) and node.module == "sys" and node.level == 0:
            module_cache_names.update(alias.asname or alias.name for alias in node.names if alias.name == "modules")

    def in_module_cache(node):
        if isinstance(node, ast.Name):
            return node.id in module_cache_names
        return (isinstance(node, ast.Attribute) and node.attr == "modules"
                and isinstance(node.value, ast.Name) and node.value.id in sys_names)

    def select_module_key(node):
        return (isinstance(node, ast.Constant) and isinstance(node.value, str)
                and node.value.split(".")[0] in _SELECT_MODULES)

    def visit(node, function=None, parent=None, grandparent=None):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        inside = allowed is not None and function == allowed
        bad = False
        if isinstance(node, ast.ImportFrom):
            bad = (node.module or "").split(".")[0] in _SELECT_MODULES
        elif isinstance(node, ast.Import):
            bad = any(a.name.split(".")[0] in _SELECT_MODULES
                      and not (inside and a.name == "select" and a.asname is None) for a in node.names)
        elif isinstance(node, ast.Name) and node.id == "select":
            bad = not (inside and isinstance(parent, ast.Attribute) and parent.attr == "select"
                       and isinstance(grandparent, ast.Call) and grandparent.func is parent)
        elif isinstance(node, ast.Subscript):
            bad = in_module_cache(node.value) and select_module_key(node.slice)
        elif isinstance(node, ast.Call):
            callee = getattr(node.func, "attr", getattr(node.func, "id", None))
            args = node.args
            if args and select_module_key(args[0]):
                bad = callee in ("import_module", "__import__") or (
                    callee in ("get", "__getitem__") and isinstance(node.func, ast.Attribute)
                    and in_module_cache(node.func.value)
                )
            if (callee == "select" and isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name) and node.func.value.id == "select"):
                bad = not (inside and len(args) == 4 and not node.keywords
                           and isinstance(args[0], ast.List) and not args[0].elts
                           and isinstance(args[3], ast.Constant)
                           and type(args[3].value) in (int, float) and args[3].value == 0)
        if bad:
            violations.append(node.lineno)
        for child in ast.iter_child_nodes(node):
            visit(child, function, node, parent)

    visit(tree)
    return violations


@pytest.mark.contract
def test_sta_12_select_only_for_nonblocking_tcp_connect() -> None:
    for path in _py_files(AGENT_DIR):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        tcp = path == AGENT_DIR / "transport_tcp.py"
        assert not _select_violations(tree, "_poll_inflight" if tcp else None), path
        if tcp:
            calls = [n.func for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)]
            assert sum(f.attr == "select" and isinstance(f.value, ast.Name) and f.value.id == "select"
                       for f in calls) == 1
            assert sum(f.attr == "connect_ex" for f in calls) == 1


@pytest.mark.contract
def test_sta_12_guard_self_check() -> None:
    def wrap(body):
        return "def _poll_inflight(self, s):\n    " + body.replace("\n", "\n    ")

    assert not _select_violations(ast.parse(wrap("import select\nreturn select.select([], [s], [s], 0)")),
                                  "_poll_inflight")
    for source in ("import select", "from select import select", "import selectors",
                   "def other():\n    import select", "def other():\n    select.select([], [s], [s], 0)",
                   wrap("select.poll()"), wrap("select.select([s], [], [], 0.5)"),
                   wrap("select.select([], [s], [s], t)"), wrap("select.select([], [s], [s], timeout=0)"),
                   wrap('importlib.import_module("select")'), wrap("f = select"), wrap("import select as s"),
                   'sys.modules["select"]', 'sys.modules.get("select")',
                   'import sys as host_sys\nhost_sys.modules.get("selectors")',
                   'from sys import modules as cache\ncache["select"]',
                   wrap('s = sys.modules.get("select")')):
        assert _select_violations(ast.parse(source), "_poll_inflight"), source


@pytest.mark.contract
def test_sta_13_resident_driver_blocking_wait_boundaries() -> None:
    sleep_scope = {"pump.py": ("_blocking_idle_wait",), "driver.py": ("_blocking_crash_backoff",)}

    def visit(node, scope=()):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = scope + (node.name,)
        elif isinstance(node, ast.Lambda):
            scope = scope + ("<lambda>",)
        if isinstance(node, ast.ImportFrom) and node.module == "time":
            assert all(alias.name not in {"sleep", "*"} for alias in node.names)
        if isinstance(node, ast.Attribute) and node.attr == "sleep":
            assert scope == sleep_scope[file] and isinstance(node.value, ast.Name) and node.value.id == "time"
        name = getattr(node, "attr", getattr(node, "id", None))
        if name in {"join", "wait", "wait_named_pipe"}:
            assert (file == "pump.py" and scope == ("ResidentPump", "wait_exit") and isinstance(node, ast.Attribute)
                    and name == "wait" and ast.unparse(node.value) == "self._exit_event")
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    for file in ("pump.py", "driver.py"):
        visit(ast.parse((AGENT_DIR / file).read_text(encoding="utf-8")))


_FORBIDDEN_AGENT_IMPORTS = {"queue", "zmq", "_thread"}
_FORBIDDEN_AGENT_FROM_NAMES = {
    "threading": {"Thread", "Timer", "Condition"},
    "logging.handlers": {"QueueListener", "QueueHandler"},
    "sys": {"setswitchinterval"},
    "concurrent": {"futures"},
}
_FORBIDDEN_AGENT_ATTRS = {
    "QueueListener",
    "QueueHandler",
    "setswitchinterval",
    "start_new_thread",
}
_FORBIDDEN_THREADING_ATTRS = {"Thread", "Timer", "Condition"}


def _resident_only_violations(tree: ast.AST, filename: str) -> list[str]:
    """T-STA-14 rules for qmt_agent/**: zero threads/legacy queues/zmq/setswitchinterval/bridge/direct."""
    out: list[str] = []
    threading_aliases = {"threading"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                if top in _FORBIDDEN_AGENT_IMPORTS or alias.name == "concurrent.futures" or alias.name.startswith(
                    "concurrent.futures."
                ):
                    out.append(f"forbidden import {alias.name} line {node.lineno}")
                if alias.name == "threading" and alias.asname:
                    threading_aliases.add(alias.asname)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            top = mod.split(".")[0]
            if top in _FORBIDDEN_AGENT_IMPORTS or mod == "concurrent.futures" or mod.startswith("concurrent.futures."):
                out.append(f"forbidden from-import {mod} line {node.lineno}")
            bad_names = _FORBIDDEN_AGENT_FROM_NAMES.get(mod)
            if bad_names:
                for alias in node.names:
                    if alias.name in bad_names or alias.name == "*":
                        out.append(f"forbidden import {mod}.{alias.name} line {node.lineno}")

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            if node.attr in _FORBIDDEN_AGENT_ATTRS:
                out.append(f"forbidden attribute .{node.attr} line {node.lineno}")
            if (
                node.attr in _FORBIDDEN_THREADING_ATTRS
                and isinstance(node.value, ast.Name)
                and node.value.id in threading_aliases
            ):
                out.append(f"forbidden {node.value.id}.{node.attr} line {node.lineno}")
            if "bridge" in node.attr.lower() and node.attr != "qgw_bridge_tick":
                out.append(f"forbidden bridge identifier .{node.attr} line {node.lineno}")
        elif isinstance(node, ast.Name):
            if node.id in _FORBIDDEN_AGENT_ATTRS:
                out.append(f"forbidden name {node.id} line {node.lineno}")
            if "bridge" in node.id.lower() and node.id != "qgw_bridge_tick":
                out.append(f"forbidden bridge identifier {node.id} line {node.lineno}")
        elif isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if "bridge" in node.name.lower() and node.name != "qgw_bridge_tick":
                out.append(f"forbidden bridge def {node.name} line {node.lineno}")
        elif isinstance(node, ast.arg):
            if "bridge" in node.arg.lower() and node.arg != "qgw_bridge_tick":
                out.append(f"forbidden bridge arg {node.arg} line {node.lineno}")
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if node.value in ("bridge", "direct") and filename != "config.py":
                out.append(f"forbidden legacy mode literal {node.value!r} line {node.lineno}")
    return out


@pytest.mark.contract
def test_sta_14_agent_creates_no_threads_and_has_no_legacy_dispatch() -> None:
    """T-STA-14: qmt_agent is strictly resident-only with zero threads, no zmq, and no bridge/direct dispatch."""
    assert not (AGENT_DIR / "transport_zmq.py").exists(), "qmt_agent/transport_zmq.py must not exist"
    for p in _py_files(AGENT_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        assert _resident_only_violations(tree, p.name) == [], f"T-STA-14 violations in {p}"

    # Positive self-checks
    assert _resident_only_violations(
        ast.parse("import threading\nlk = threading.Lock()\nev = threading.Event()\n"), "ok.py"
    ) == []
    assert _resident_only_violations(ast.parse("def qgw_bridge_tick(ctx):\n    return ctx\n"), "ok.py") == []
    assert _resident_only_violations(
        ast.parse('if mode in ("bridge", "direct"):\n    raise ValueError("removed")\n'), "config.py"
    ) == []

    # Negative self-checks
    for bad in (
        "import threading\nthreading.Thread(target=f)\n",
        "import threading as th\nth.Timer(1.0, f)\n",
        "import threading\nthreading.Condition()\n",
        "from threading import Thread\n",
        "import _thread\n_thread.start_new_thread(f, ())\n",
        "import concurrent.futures\n",
        "from concurrent import futures\n",
        "import logging.handlers\nlogging.handlers.QueueListener(q)\n",
        "from logging.handlers import QueueHandler\n",
        "import queue\n",
        "import zmq\n",
        "import sys\nsys.setswitchinterval(0.001)\n",
        'mode = "bridge"\n',
        'mode = "direct"\n',
        "def drain_bridge():\n    pass\n",
        "x = rt.bridge_queue\n",
    ):
        assert _resident_only_violations(ast.parse(bad), "bad.py"), f"expected T-STA-14 violation for {bad!r}"


# ---------------------------------------------------------------------------------------------------------------
# Northbound static gates (T-NB-STA-02..06, design D1/D24)
# ---------------------------------------------------------------------------------------------------------------

NB_DIR = SRC_DIR / "northbound"
SDK_DIR = SRC_DIR / "sdk"


@pytest.mark.contract
def test_nb_sta_02_runtime_never_imports_websockets_or_cryptography() -> None:
    for p in _py_files(SRC_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for mod in _import_modules(tree):
            assert mod.split(".")[0] not in ("websockets", "cryptography"), f"dev-only dependency {mod} in {p}"


@pytest.mark.contract
def test_nb_sta_03_northbound_and_sdk_never_touch_app_internals() -> None:
    for directory in (NB_DIR, SDK_DIR):
        for p in _py_files(directory):
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and node.attr == "_app":
                    raise AssertionError(f"{p}:{node.lineno} must not access ._app")


PRIVATE_KEY_RE = re.compile(rb"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")


@pytest.mark.contract
def test_nb_sta_04_no_private_key_in_tracked_files() -> None:
    # Self-check on synthetic samples (built at runtime so this file never contains a contiguous key header).
    begin = b"-----" + b"BEGIN "
    for sample in (b"PRIVATE KEY-----", b"EC PRIVATE KEY-----", b"RSA PRIVATE KEY-----", b"ENCRYPTED PRIVATE KEY-----"):
        assert PRIVATE_KEY_RE.search(b"x\n" + begin + sample + b"\nMIIB")
    assert not PRIVATE_KEY_RE.search(begin + b"CERTIFICATE-----")
    try:
        proc = subprocess.run(
            ["git", "ls-files", "-z"], cwd=str(REPO_ROOT), capture_output=True, check=False, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git not available")
    if proc.returncode != 0:
        pytest.skip("not a git work tree")
    offenders = []
    for rel in proc.stdout.decode("utf-8", "surrogateescape").split("\0"):
        if not rel:
            continue
        path = REPO_ROOT / rel
        if not path.is_file():
            continue
        if PRIVATE_KEY_RE.search(path.read_bytes()):
            offenders.append(rel)
    assert offenders == [], f"tracked files contain PEM private keys: {offenders}"


NB_CORE_IMPORT_WHITELIST: dict[str, frozenset[str]] = {
    "qmt_gateway.core.caller": frozenset({"CallerContext"}),
    "qmt_gateway.core.event_bus": frozenset({"EventSubscriber", "StoredEvent", "StreamState"}),
    "qmt_gateway.core.quotes": frozenset({"QuoteSink", "MarketDataQuery"}),
    "qmt_gateway.core.oms": frozenset({"OrderQuery", "TradeQuery"}),
}


def _nb_core_import_violations(tree: ast.AST) -> list[str]:
    """T-NB-STA-05: northbound/ may import only whitelisted *symbols* from qmt_gateway.core.* and has no dynamic
    import bypasses (importlib, __import__, getattr on an imported name)."""
    out: list[str] = []
    imported_names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_names.add((alias.asname or alias.name).split(".")[0])
                if alias.name == "importlib" or alias.name.startswith("importlib."):
                    out.append(f"importlib import line {node.lineno}")
                if alias.name == "qmt_gateway.core" or alias.name.startswith("qmt_gateway.core."):
                    out.append(f"module import {alias.name} line {node.lineno}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            for alias in node.names:
                imported_names.add(alias.asname or alias.name)
            if mod == "importlib" or mod.startswith("importlib."):
                out.append(f"importlib import line {node.lineno}")
            if mod == "qmt_gateway" and any(a.name == "core" for a in node.names):
                out.append(f"module import qmt_gateway.core line {node.lineno}")
            if mod == "qmt_gateway.core" or mod.startswith("qmt_gateway.core."):
                allowed = NB_CORE_IMPORT_WHITELIST.get(mod, frozenset())
                for alias in node.names:
                    if alias.name not in allowed:
                        out.append(f"non-whitelisted {mod}.{alias.name} line {node.lineno}")
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "__import__":
                out.append(f"__import__ call line {node.lineno}")
            if node.func.id == "getattr" and node.args:
                target = node.args[0]
                if isinstance(target, ast.Name) and target.id in imported_names:
                    out.append(f"getattr on imported name {target.id} line {node.lineno}")
    return out


@pytest.mark.contract
def test_nb_sta_05_northbound_core_import_whitelist() -> None:
    for p in _py_files(NB_DIR):
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        assert _nb_core_import_violations(tree) == [], f"T-NB-STA-05 violations in {p}"
    ok = (
        "from qmt_gateway.core.caller import CallerContext\n"
        "from qmt_gateway.core.event_bus import EventSubscriber, StoredEvent, StreamState\n"
        "from qmt_gateway.core.quotes import QuoteSink, MarketDataQuery\n"
        "from qmt_gateway.core.oms import OrderQuery, TradeQuery\n"
        "from qmt_gateway.service import GatewayService\n"
        "x = getattr(obj, 'attr', None)\n"
    )
    assert _nb_core_import_violations(ast.parse(ok)) == []
    for bad in (
        "from qmt_gateway.core.oms import OMS\n",
        "from qmt_gateway.core.agent_manager import AgentManager\n",
        "import qmt_gateway.core.oms\n",
        "from qmt_gateway import core\n",
        "import importlib\nm = importlib.import_module('qmt_gateway.core.oms')\n",
        "m = __import__('qmt_gateway.core.risk')\n",
        "from qmt_gateway.core import quotes\nhub = getattr(quotes, 'QuoteHub')\n",
    ):
        assert _nb_core_import_violations(ast.parse(bad)), f"expected T-NB-STA-05 violation for {bad!r}"


POSIX_ONLY_NAMES = frozenset({"fcntl", "AF_UNIX", "SO_PEERCRED", "SIGHUP", "O_DIRECTORY", "O_NOFOLLOW", "geteuid"})
WIN32_ONLY_NAMES = frozenset({"msvcrt"})


def _platform_test(test: ast.expr) -> str | None:
    """'posix' if the If-test implies non-win32, 'win32' if it implies win32, else None."""
    if isinstance(test, ast.BoolOp) and isinstance(test.op, ast.And):
        kinds = {k for k in (_platform_test(v) for v in test.values) if k is not None}
        return kinds.pop() if len(kinds) == 1 else None
    if isinstance(test, ast.Call) and isinstance(test.func, ast.Attribute) and test.func.attr == "startswith":
        base = test.func.value
        if (
            isinstance(base, ast.Attribute)
            and base.attr == "platform"
            and isinstance(base.value, ast.Name)
            and base.value.id == "sys"
            and test.args
            and isinstance(test.args[0], ast.Constant)
            and isinstance(test.args[0].value, str)
            and test.args[0].value in ("linux", "darwin", "freebsd")
        ):
            return "posix"
        return None
    if not (
        isinstance(test, ast.Compare)
        and isinstance(test.left, ast.Attribute)
        and test.left.attr == "platform"
        and isinstance(test.left.value, ast.Name)
        and test.left.value.id == "sys"
        and len(test.ops) == 1
        and len(test.comparators) == 1
        and isinstance(test.comparators[0], ast.Constant)
    ):
        return None
    value = test.comparators[0].value
    if isinstance(test.ops[0], ast.Eq):
        return "win32" if value == "win32" else ("posix" if value in ("linux", "darwin") else None)
    if isinstance(test.ops[0], ast.NotEq) and value == "win32":
        return "posix"
    return None


def _platform_guard_violations(tree: ast.AST) -> list[str]:
    """T-NB-STA-06: POSIX-only names only under non-win32 branches; msvcrt only under win32 branches."""
    out: list[str] = []

    def names_of(node: ast.AST) -> list[str]:
        found: list[str] = []
        if isinstance(node, ast.Name):
            found.append(node.id)
        elif isinstance(node, ast.Attribute):
            found.append(node.attr)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            if isinstance(node, ast.ImportFrom) and node.module:
                found.extend(node.module.split("."))
            for alias in node.names:
                found.extend(alias.name.split("."))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            found.append(node.value)
        return found

    def visit(node: ast.AST, ctx: str | None) -> None:
        if isinstance(node, ast.If):
            kind = _platform_test(node.test)
            visit(node.test, ctx)
            other = {"posix": "win32", "win32": "posix"}.get(kind or "", None)
            for child in node.body:
                visit(child, kind or ctx)
            for child in node.orelse:
                visit(child, other or ctx)
            return
        for name in names_of(node):
            line = getattr(node, "lineno", "?")
            if name in POSIX_ONLY_NAMES and ctx != "posix":
                out.append(f"{name} outside a non-win32 branch line {line}")
            if name in WIN32_ONLY_NAMES and ctx != "win32":
                out.append(f"{name} outside a win32 branch line {line}")
        for child in ast.iter_child_nodes(node):
            visit(child, ctx)

    visit(tree, None)
    return out


@pytest.mark.contract
def test_nb_sta_06_platform_specific_names_are_guarded() -> None:
    files: list[Path] = []
    for sub in ("transport", "northbound", "sdk"):
        files.extend(_py_files(SRC_DIR / sub))
    files.extend([SRC_DIR / "storage" / "db.py", SRC_DIR / "__main__.py", WEB_DIR / "__main__.py"])
    for p in files:
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        assert _platform_guard_violations(tree) == [], f"T-NB-STA-06 violations in {p}"
    ok = (
        "import sys\n"
        "if sys.platform != 'win32':\n    import fcntl\n    s = socket.AF_UNIX\n"
        "else:\n    import msvcrt\n"
        "if sys.platform == 'win32':\n    msvcrt.locking(0, 0, 1)\nelse:\n    os.geteuid()\n"
        "def f():\n    if sys.platform != 'win32' and x:\n        signal.SIGHUP\n"
    )
    assert _platform_guard_violations(ast.parse(ok)) == []
    for bad in (
        "import fcntl\n",
        "s = socket.socket(socket.AF_UNIX)\n",
        "o = os.O_NOFOLLOW\n",
        "import sys\nif sys.platform == 'win32':\n    os.geteuid()\n",
        "import sys\nif sys.platform != 'win32':\n    pass\nelse:\n    signal.SIGHUP\n",
        "opt = getattr(socket, 'SO_PEERCRED', None)\n",
        "import msvcrt\n",
        "import sys\nif sys.platform != 'win32':\n    import msvcrt\n",
        "from os import O_DIRECTORY\n",
    ):
        assert _platform_guard_violations(ast.parse(bad)), f"expected T-NB-STA-06 violation for {bad!r}"


# ---------------------------------------------------------------------------------------------------------------
# Northbound ZMQ static gates (T-NB-ZMQ-02..03)
# ---------------------------------------------------------------------------------------------------------------

ZMQ_ALLOWED_MODULES = frozenset(
    {
        (SRC_DIR / "transport" / "zmq_nb.py").resolve(),
        (SRC_DIR / "transport" / "zmq_pubsub.py").resolve(),
    }
)


def _zmq_import_violations(tree: ast.AST, path: Path) -> list[str]:
    """T-NB-ZMQ-02: only transport/zmq_nb.py and transport/zmq_pubsub.py may import zmq."""
    if path.resolve() in ZMQ_ALLOWED_MODULES:
        return []
    out: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "zmq" or alias.name.startswith("zmq."):
                    out.append(f"import {alias.name} in {path}:{node.lineno}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "zmq" or mod.startswith("zmq."):
                out.append(f"from {mod} import in {path}:{node.lineno}")
        elif isinstance(node, ast.Call):
            callee = node.func.attr if isinstance(node.func, ast.Attribute) else (
                node.func.id if isinstance(node.func, ast.Name) else None
            )
            if callee in ("import_module", "__import__") and node.args:
                arg0 = node.args[0]
                if isinstance(arg0, ast.Constant) and isinstance(arg0.value, str):
                    if arg0.value == "zmq" or arg0.value.startswith("zmq."):
                        out.append(f"dynamic {callee}({arg0.value!r}) in {path}:{node.lineno}")
    return out


@pytest.mark.contract
def test_nb_zmq_02_zmq_only_in_nb_transport_modules() -> None:
    """T-NB-ZMQ-02: AST gate allowing zmq imports strictly in transport/zmq_nb.py and transport/zmq_pubsub.py."""
    for directory in (SRC_DIR, AGENT_DIR):
        for p in _py_files(directory):
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
            assert _zmq_import_violations(tree, p) == [], f"T-NB-ZMQ-02 violation in {p}"

    # Positive self-check on allowed paths.
    for allowed in ZMQ_ALLOWED_MODULES:
        assert _zmq_import_violations(ast.parse("import zmq\nimport zmq.asyncio\n"), allowed) == []

    # Negative self-checks covering northbound, sdk, core, web, and qmt_agent.
    for fake_path in (
        SRC_DIR / "northbound" / "quote_channel.py",
        SRC_DIR / "sdk" / "client.py",
        SRC_DIR / "core" / "quotes.py",
        SRC_DIR / "web" / "app.py",
        AGENT_DIR / "link.py",
    ):
        for bad in (
            "import zmq\n",
            "from zmq import asyncio as za\n",
            'import importlib\nimportlib.import_module("zmq.asyncio")\n',
            '__import__("zmq")\n',
        ):
            assert _zmq_import_violations(ast.parse(bad), fake_path), (
                f"expected T-NB-ZMQ-02 violation for {bad!r} in {fake_path}"
            )


CURVE_SECRET_KEY_RE = re.compile(rb'secret-key\s*=\s*"')


@pytest.mark.contract
def test_nb_zmq_03_no_curve_secret_key_in_tracked_files() -> None:
    """T-NB-ZMQ-03: tracked files must never contain a ZMQ CURVE certificate secret-key section."""
    # Self-check on synthetic sample (built at runtime so this source file never contains the literal).
    sample = b"curve\n    public-key = \"AAAA\"\n    " + b"secret-" + b'key = "BBBB"\n'
    assert CURVE_SECRET_KEY_RE.search(sample)
    assert not CURVE_SECRET_KEY_RE.search(b'curve\n    public-key = "AAAA"\n')
    try:
        proc = subprocess.run(
            ["git", "ls-files", "-z"], cwd=str(REPO_ROOT), capture_output=True, check=False, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git not available")
    if proc.returncode != 0:
        pytest.skip("not a git work tree")
    offenders = []
    for rel in proc.stdout.decode("utf-8", "surrogateescape").split("\0"):
        if not rel:
            continue
        path = REPO_ROOT / rel
        if not path.is_file():
            continue
        if CURVE_SECRET_KEY_RE.search(path.read_bytes()):
            offenders.append(rel)
    assert offenders == [], f"tracked files contain ZMQ CURVE secret-key section: {offenders}"


@pytest.mark.contract
def test_acd_static_isolation_core_northbound_and_web() -> None:
    """Issue #40: trading core, northbound, domain/accounts, and web must never import core.account_discovery."""
    forbidden_mod = "qmt_gateway.core.account_discovery"
    checked_paths: list[Path] = [
        SRC_DIR / "core" / "oms.py",
        SRC_DIR / "core" / "risk.py",
        SRC_DIR / "core" / "reconciler.py",
        SRC_DIR / "core" / "account_cache.py",
        SRC_DIR / "domain" / "accounts.py",
        *_py_files(SRC_DIR / "northbound"),
        *_py_files(WEB_DIR),
    ]
    for path in checked_paths:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for mod in _import_modules(tree):
            assert mod != forbidden_mod and not mod.startswith(forbidden_mod + "."), (
                f"{path} must not import {forbidden_mod}"
            )
    from qmt_gateway.northbound.rpc import NB_METHODS

    for name in NB_METHODS:
        assert "approve" not in name and "revoke" not in name and "modify" not in name and "ignore" not in name

    # T-125R: northbound/rpc.py must not reference any of the 7 admin-only discovery/mapping facade methods,
    # and domain/nb_wire.py must never import domain.discovery (preserves 42-module SDK wheel closure).
    rpc_text = (SRC_DIR / "northbound" / "rpc.py").read_text(encoding="utf-8")
    for forbidden_facade in (
        "approve_discovered_account",
        "ignore_discovered_account",
        "unignore_discovered_account",
        "modify_account_mapping",
        "revoke_account_mapping",
        "get_discovered_account",
        "account_mapping_audit",
    ):
        assert not re.search(rf"\b{re.escape(forbidden_facade)}\b", rpc_text), (
            f"northbound/rpc.py must not reference {forbidden_facade}"
        )
    nb_wire_tree = ast.parse((SRC_DIR / "domain" / "nb_wire.py").read_text(encoding="utf-8"))
    for mod in _import_modules(nb_wire_tree):
        assert mod != "qmt_gateway.domain.discovery" and not mod.startswith("qmt_gateway.domain.discovery.")
