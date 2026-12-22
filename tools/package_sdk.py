#!/usr/bin/env python3
"""Deterministic, stdlib-only builder and verifier for the standalone ``qmt-gateway-sdk`` wheel.

Computes the static AST transitive import closure of ``qmt_gateway.sdk`` directly from ``src/`` (never importing
target modules or consulting ambient ``find_spec``), fails closed if the closure drifts from ``EXPECTED_SDK_MODULES``
or introduces forbidden/dynamic/non-msgspec dependencies, and builds a reproducible ``py3-none-any`` wheel whose
shipped Python files are byte-identical to ``src/``.

Dynamic-import AST detection covers direct and aliased ``import_module``, ``__import__``, and
``importlib.{util,machinery}`` loaders (indirect forms such as ``__builtins__.__import__``, ``pkgutil.resolve_name``,
``runpy.run_module``, arbitrary variable rebinding, ``getattr``, and ``exec`` are outside AST static detection and are
guarded by the 42-module pin plus code review). ``Requires-Python`` is validated against a narrow 3-part final-release
CPython grammar (``major[.minor[.micro]]`` and 1–2 segment ``.*`` wildcards, no pre/post/dev/local/epoch tags) with
exact half-open interval floor (``>=3.11``) and satisfiability checks over ``(major, minor, micro)`` triples.
"""

from __future__ import annotations

import argparse
import ast
import base64
import csv
from dataclasses import dataclass
from email.parser import Parser
import hashlib
import io
from pathlib import Path
import re
import sys
import tomllib
import zipfile

SDK_DIST_NAME = "qmt-gateway-sdk"
SDK_SEED = "qmt_gateway.sdk"
FORBIDDEN_MODULE_PREFIXES: tuple[str, ...] = (
    "qmt_gateway.app",
    "qmt_gateway.config",
    "qmt_gateway.service",
    "qmt_gateway.core",
    "qmt_gateway.storage",
    "qmt_gateway.northbound",
    "qmt_gateway.web",
    "qmt_gateway.__main__",
    "qgw_strategy",
    "strategies",
)
ALLOWED_THIRD_PARTY: frozenset[str] = frozenset({"msgspec"})
OPTIONAL_THIRD_PARTY_BY_MODULE: dict[str, frozenset[str]] = {
    "qmt_gateway.transport.zmq_nb": frozenset({"zmq"}),
    "qmt_gateway.transport.zmq_pubsub": frozenset({"zmq"}),
}
ALLOWED_PLUGIN_IMPORTS: dict[str, frozenset[str]] = {
    "qmt_gateway.transport.registry": frozenset(
        {"qmt_gateway.transport.zmq_nb", "qmt_gateway.transport.zmq_pubsub"}
    ),
}
EXPECTED_SDK_MODULES: tuple[str, ...] = (
    "qmt_gateway",
    "qmt_gateway.clock",
    "qmt_gateway.constants",
    "qmt_gateway.domain",
    "qmt_gateway.domain.enums",
    "qmt_gateway.domain.models",
    "qmt_gateway.domain.money",
    "qmt_gateway.domain.nb_wire",
    "qmt_gateway.domain.symbols",
    "qmt_gateway.errors",
    "qmt_gateway.protocol",
    "qmt_gateway.protocol.codec",
    "qmt_gateway.protocol.envelope",
    "qmt_gateway.protocol.errors",
    "qmt_gateway.protocol.nb_auth",
    "qmt_gateway.sdk",
    "qmt_gateway.sdk._conn",
    "qmt_gateway.sdk.backoff",
    "qmt_gateway.sdk.client",
    "qmt_gateway.sdk.cursor",
    "qmt_gateway.sdk.errors",
    "qmt_gateway.sdk.rpc",
    "qmt_gateway.sdk.seqstore",
    "qmt_gateway.sdk.types",
    "qmt_gateway.transport",
    "qmt_gateway.transport.backoff",
    "qmt_gateway.transport.framing",
    "qmt_gateway.transport.limits",
    "qmt_gateway.transport.npipe",
    "qmt_gateway.transport.npipe_backend",
    "qmt_gateway.transport.npipe_win",
    "qmt_gateway.transport.proxy",
    "qmt_gateway.transport.registry",
    "qmt_gateway.transport.sched",
    "qmt_gateway.transport.sockopts",
    "qmt_gateway.transport.spi",
    "qmt_gateway.transport.tcp",
    "qmt_gateway.transport.tls",
    "qmt_gateway.transport.unix",
    "qmt_gateway.transport.ws",
    "qmt_gateway.transport.zmq_nb",
    "qmt_gateway.transport.zmq_pubsub",
)
EXTRA_FILES: tuple[str, ...] = ("qmt_gateway/py.typed",)

WHEEL_TAG = "py3-none-any"
WHEEL_VERSION = "1.0"
METADATA_VERSION = "2.1"
WHEEL_GENERATOR = "qmt-gateway tools/package_sdk.py"
ZIP_DATE_TIME = (1980, 1, 1, 0, 0, 0)
ZIP_FILE_MODE = 0o644 << 16
ZIP_COMPRESS_LEVEL = 6

# Declared CPython stdlib baseline (platform-independent on CPython >=3.11; includes fcntl/msvcrt/_winapi/_overlapped).
STDLIB_MODULES: frozenset[str] = frozenset(sys.stdlib_module_names)

MIN_PYTHON_VERSION: tuple[int, int] = (3, 11)

_INT_SEG = r"(?:0|[1-9][0-9]*)"
_CANONICAL_VERSION_RE = re.compile(
    rf"^(?:(?P<epoch>[1-9][0-9]*)!)?(?P<release>{_INT_SEG}(?:\.{_INT_SEG})*)"
    rf"(?:(?P<pre_l>a|b|rc)(?P<pre_n>{_INT_SEG}))?"
    rf"(?:\.post(?P<post>{_INT_SEG}))?"
    rf"(?:\.dev(?P<dev>{_INT_SEG}))?$"
)
_PREFIX_WILDCARD_RE = re.compile(
    rf"^(?:(?P<epoch>[1-9][0-9]*)!)?(?P<release>{_INT_SEG}(?:\.{_INT_SEG})*)\.\*$"
)
_SPECIFIER_CLAUSE_RE = re.compile(r"^(===|==|!=|<=|>=|~=|<(?!>)|>)[ \t]*(\S+)$")
_DEP_NAME_RE = re.compile(r"^[ \t]*([A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)")
_MSGSPEC_HEAD_RE = re.compile(r"^msgspec[ \t]*(.*)$", re.IGNORECASE)
_RFC2047_RE = re.compile(r"=\?[^?\s]+\?[bBqQ]\?[^?\s]*\?=")
_BINARY_EXT_SUFFIXES = (".so", ".pyd", ".dylib")

_IMPORTLIB_DIRECT_DYNAMIC_ATTRS: frozenset[str] = frozenset({"import_module", "__import__", "reload"})
_IMPORTLIB_UTIL_DYNAMIC_ATTRS: frozenset[str] = frozenset(
    {"spec_from_file_location", "spec_from_loader", "module_from_spec", "LazyLoader"}
)
_IMPORTLIB_MACHINERY_DYNAMIC_ATTRS: frozenset[str] = frozenset(
    {"SourceFileLoader", "SourcelessFileLoader", "ExtensionFileLoader", "FileFinder", "PathFinder"}
)
_IMPORTLIB_LOADER_METHODS: frozenset[str] = frozenset({"exec_module", "load_module"})
_IMPORTLIB_PRIVATE_MODS: frozenset[str] = frozenset({"importlib._bootstrap", "importlib._bootstrap_external"})

_ALLOWED_METADATA_HEADERS = frozenset(
    {
        "Metadata-Version",
        "Name",
        "Version",
        "Summary",
        "Requires-Python",
        "Requires-Dist",
        "Description-Content-Type",
    }
)
_ALLOWED_WHEEL_HEADERS = frozenset({"Wheel-Version", "Generator", "Root-Is-Purelib", "Tag"})
_FORBIDDEN_ARCHIVE_PREFIXES = ("qmt_agent/", "tests/", "tools/")
_FORBIDDEN_ARCHIVE_SUFFIXES = (".pyc", ".pyo", ".sql", ".yaml", ".yml")


class SdkPackagingError(RuntimeError):
    """Raised when SDK closure, metadata, or packaging invariants fail."""


@dataclass(frozen=True)
class Closure:
    modules: tuple[str, ...]
    third_party: frozenset[str]
    dynamic: tuple[str, ...]  # "mod:lineno"
    third_party_by_module: tuple[tuple[str, frozenset[str]], ...] = ()


def normalize_dist_name(name: str) -> str:
    """PEP 427 wheel distribution filename/dist-info normalization."""
    return re.sub(r"[-_.]+", "_", name).lower()


def _norm_dep_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _matches_prefix(mod: str, prefix: str) -> bool:
    return mod == prefix or mod.startswith(prefix + ".")


def _is_internal(mod: str, root_pkg: str) -> bool:
    return _matches_prefix(mod, root_pkg)


def _build_module_index(src_root: Path, root_pkg: str) -> tuple[dict[str, Path], set[str]]:
    """Index regular ``.py`` modules and packages under ``src_root / root_pkg``; reject collisions/namespaces/exts."""
    pkg_dir = src_root / root_pkg
    mod_file = src_root / f"{root_pkg}.py"
    if pkg_dir.exists() and mod_file.exists():
        raise SdkPackagingError(f"module/package collision for {root_pkg!r} under {src_root}")
    if mod_file.is_file():
        return {root_pkg: mod_file}, set()
    if not pkg_dir.is_dir():
        raise SdkPackagingError(f"root package {root_pkg!r} not found under {src_root}")
    if not (pkg_dir / "__init__.py").is_file():
        raise SdkPackagingError(f"unhandled namespace package directory (missing __init__.py): {pkg_dir}")

    index: dict[str, Path] = {}
    packages: set[str] = set()

    def _walk(directory: Path, pkg_name: str) -> None:
        init_py = directory / "__init__.py"
        if not init_py.is_file():
            raise SdkPackagingError(f"unhandled namespace package directory (missing __init__.py): {directory}")
        index[pkg_name] = init_py
        packages.add(pkg_name)

        child_dirs: dict[str, Path] = {}
        child_files: dict[str, Path] = {}
        for entry in sorted(directory.iterdir(), key=lambda p: p.name):
            name = entry.name
            if name == "__pycache__" or name == "__init__.py":
                continue
            if entry.is_dir():
                if _dir_has_code(entry):
                    child_dirs[name] = entry
                continue
            if name.endswith(_BINARY_EXT_SUFFIXES):
                raise SdkPackagingError(f"binary extension module not supported in pure-Python SDK: {entry}")
            if entry.suffix == ".py":
                stem = entry.stem
                child_files[stem] = entry

        collisions = sorted(set(child_dirs) & set(child_files))
        if collisions:
            raise SdkPackagingError(f"module/package collision in {pkg_name!r}: {', '.join(collisions)}")

        for stem, fpath in child_files.items():
            index[f"{pkg_name}.{stem}"] = fpath
        for dname, dpath in child_dirs.items():
            _walk(dpath, f"{pkg_name}.{dname}")

    _walk(pkg_dir, root_pkg)
    return index, packages


def _dir_has_code(directory: Path) -> bool:
    for entry in directory.iterdir():
        if entry.name == "__pycache__":
            continue
        if entry.is_dir():
            if _dir_has_code(entry):
                return True
        elif entry.suffix == ".py" or entry.name.endswith(_BINARY_EXT_SUFFIXES):
            return True
    return False


def _attr_chain(node: ast.Attribute) -> tuple[str, ...] | None:
    parts: list[str] = [node.attr]
    cur: ast.expr = node.value
    while isinstance(cur, ast.Attribute):
        parts.append(cur.attr)
        cur = cur.value
    if isinstance(cur, ast.Name):
        parts.append(cur.id)
        return tuple(reversed(parts))
    return None


def _find_dynamic_imports(mod: str, tree: ast.AST) -> list[str]:
    """Detect direct & aliased ``import_module``, ``__import__``, and ``importlib.{util,machinery}`` loaders.

    Covers ``import importlib [as il]`` (``import_module``/``__import__``/``reload`` and chained ``util``/``machinery``
    loader APIs), ``from importlib import import_module/__import__/reload/util/machinery [as ...]``,
    ``import importlib.util [as iu]`` / ``import importlib.machinery [as im]`` and ``from importlib.{util,machinery}``
    loader APIs (``spec_from_file_location``, ``spec_from_loader``, ``module_from_spec``, ``LazyLoader``,
    ``SourceFileLoader``, etc.), ``exec_module``/``load_module`` when ``importlib`` is imported, ``import builtins
    [as bi]``, ``from builtins import __import__ [as g]``, and bare ``__import__``. Indirect forms
    (``__builtins__.__import__``, ``pkgutil.resolve_name``, ``runpy.run_module``, ``x = importlib`` rebinding,
    ``getattr``, ``exec``, custom import hooks) are outside AST static detection and guarded by the 42-module pin
    and code review.
    """
    importlib_aliases: set[str] = set()
    importlib_util_aliases: set[str] = set()
    importlib_machinery_aliases: set[str] = set()
    builtins_aliases: set[str] = set()
    direct_fn_aliases: set[str] = set()
    has_importlib = False
    hits: set[int] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "importlib":
                    has_importlib = True
                    importlib_aliases.add(alias.asname or "importlib")
                elif alias.name == "importlib.util":
                    has_importlib = True
                    if alias.asname is None:
                        importlib_aliases.add("importlib")
                    else:
                        importlib_util_aliases.add(alias.asname)
                elif alias.name == "importlib.machinery":
                    has_importlib = True
                    if alias.asname is None:
                        importlib_aliases.add("importlib")
                    else:
                        importlib_machinery_aliases.add(alias.asname)
                elif alias.name in _IMPORTLIB_PRIVATE_MODS:
                    has_importlib = True
                    hits.add(node.lineno)
                elif alias.name.startswith("importlib."):
                    has_importlib = True
                    if alias.asname is None:
                        importlib_aliases.add("importlib")
                elif alias.name == "builtins":
                    builtins_aliases.add(alias.asname or "builtins")
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
            if node.module == "importlib":
                has_importlib = True
                for alias in node.names:
                    if alias.name in _IMPORTLIB_DIRECT_DYNAMIC_ATTRS:
                        direct_fn_aliases.add(alias.asname or alias.name)
                        hits.add(node.lineno)
                    elif alias.name == "util":
                        importlib_util_aliases.add(alias.asname or "util")
                    elif alias.name == "machinery":
                        importlib_machinery_aliases.add(alias.asname or "machinery")
                    elif alias.name in ("_bootstrap", "_bootstrap_external", "*"):
                        hits.add(node.lineno)
            elif node.module == "importlib.util":
                has_importlib = True
                for alias in node.names:
                    if alias.name in _IMPORTLIB_UTIL_DYNAMIC_ATTRS:
                        direct_fn_aliases.add(alias.asname or alias.name)
                        hits.add(node.lineno)
                    elif alias.name == "*":
                        hits.add(node.lineno)
            elif node.module == "importlib.machinery":
                has_importlib = True
                for alias in node.names:
                    if alias.name in _IMPORTLIB_MACHINERY_DYNAMIC_ATTRS:
                        direct_fn_aliases.add(alias.asname or alias.name)
                        hits.add(node.lineno)
                    elif alias.name == "*":
                        hits.add(node.lineno)
            elif node.module in _IMPORTLIB_PRIVATE_MODS:
                has_importlib = True
                hits.add(node.lineno)
            elif node.module.startswith("importlib."):
                has_importlib = True
            elif node.module == "builtins":
                for alias in node.names:
                    if alias.name == "__import__":
                        direct_fn_aliases.add(alias.asname or "__import__")
                        hits.add(node.lineno)
                    elif alias.name == "*":
                        hits.add(node.lineno)

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Attribute):
            chain = _attr_chain(node.value)
            if chain is not None and len(chain) == 2 and chain[0] in importlib_aliases:
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        if chain[1] == "util":
                            importlib_util_aliases.add(tgt.id)
                        elif chain[1] == "machinery":
                            importlib_machinery_aliases.add(tgt.id)

    allowed_targets = ALLOWED_PLUGIN_IMPORTS.get(mod, frozenset())
    allowed_attr_nodes: set[int] = set()
    if allowed_targets:
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                chain = _attr_chain(node.func)
                if (
                    chain is not None
                    and len(chain) == 2
                    and chain[0] in importlib_aliases
                    and chain[1] == "import_module"
                    and len(node.args) == 1
                    and not node.keywords
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                    and node.args[0].value in allowed_targets
                ):
                    allowed_attr_nodes.add(id(node.func))

    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            if id(node) in allowed_attr_nodes:
                continue
            if has_importlib and node.attr in _IMPORTLIB_LOADER_METHODS:
                hits.add(node.lineno)
            chain = _attr_chain(node)
            if chain is not None:
                if len(chain) == 2:
                    base, attr = chain
                    if base in importlib_aliases and attr in _IMPORTLIB_DIRECT_DYNAMIC_ATTRS:
                        hits.add(node.lineno)
                    elif base in builtins_aliases and attr == "__import__":
                        hits.add(node.lineno)
                    elif base in importlib_util_aliases and attr in _IMPORTLIB_UTIL_DYNAMIC_ATTRS:
                        hits.add(node.lineno)
                    elif base in importlib_machinery_aliases and attr in _IMPORTLIB_MACHINERY_DYNAMIC_ATTRS:
                        hits.add(node.lineno)
                elif len(chain) == 3:
                    base, sub, attr = chain
                    if base in importlib_aliases and sub == "util" and attr in _IMPORTLIB_UTIL_DYNAMIC_ATTRS:
                        hits.add(node.lineno)
                    elif (
                        base in importlib_aliases
                        and sub == "machinery"
                        and attr in _IMPORTLIB_MACHINERY_DYNAMIC_ATTRS
                    ):
                        hits.add(node.lineno)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            if node.id == "__import__" or node.id in direct_fn_aliases:
                hits.add(node.lineno)

    return [f"{mod}:{lineno}" for lineno in sorted(hits)]


def _extract_allowed_plugin_targets(mod: str, tree: ast.AST) -> list[str]:
    """Extract allowlisted literal ``importlib.import_module(...)`` targets for ``mod``."""
    allowed = ALLOWED_PLUGIN_IMPORTS.get(mod)
    if not allowed:
        return []
    importlib_aliases: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "importlib":
                    importlib_aliases.add(alias.asname or "importlib")
    if not importlib_aliases:
        return []
    targets: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            chain = _attr_chain(node.func)
            if (
                chain is not None
                and len(chain) == 2
                and chain[0] in importlib_aliases
                and chain[1] == "import_module"
                and len(node.args) == 1
                and not node.keywords
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
                and node.args[0].value in allowed
            ):
                targets.append(node.args[0].value)
    return targets


def sdk_closure(src_root: Path, seed: str = SDK_SEED) -> Closure:
    """Compute the full static AST transitive import closure starting at ``seed``."""
    root_pkg = seed.split(".", 1)[0]
    index, packages = _build_module_index(src_root, root_pkg)
    if seed not in index:
        raise SdkPackagingError(f"seed module {seed!r} not found under {src_root}")

    visited: set[str] = set()
    stack: list[str] = [seed]
    third_party: set[str] = set()
    third_party_by_mod: dict[str, set[str]] = {}
    dynamic: list[str] = []

    while stack:
        mod = stack.pop()
        if mod in visited:
            continue
        if mod not in index:
            raise SdkPackagingError(f"internal module {mod!r} not found under {src_root}")
        visited.add(mod)

        parts = mod.split(".")
        for i in range(1, len(parts)):
            parent = ".".join(parts[:i])
            if parent not in index:
                raise SdkPackagingError(f"missing parent package {parent!r} for {mod!r}")
            if parent not in visited:
                stack.append(parent)

        path = index[mod]
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError) as exc:
            raise SdkPackagingError(f"failed to parse {path}: {exc}") from exc

        dynamic.extend(_find_dynamic_imports(mod, tree))
        for target in _extract_allowed_plugin_targets(mod, tree):
            if target not in index:
                raise SdkPackagingError(f"missing allowlisted plugin target {target!r} referenced by {mod}")
            if target not in visited:
                stack.append(target)
        pkg_parts = parts if mod in packages else parts[:-1]

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    target = alias.name
                    if _is_internal(target, root_pkg):
                        if target not in index:
                            raise SdkPackagingError(
                                f"missing explicit internal import {target!r} at {mod}:{node.lineno}"
                            )
                        if target not in visited:
                            stack.append(target)
                    else:
                        top = target.split(".", 1)[0]
                        if top not in STDLIB_MODULES:
                            third_party.add(top)
                            third_party_by_mod.setdefault(mod, set()).add(top)
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    up = node.level - 1
                    if up >= len(pkg_parts):
                        raise SdkPackagingError(
                            f"relative import level {node.level} escapes package root at {mod}:{node.lineno}"
                        )
                    prefix = pkg_parts[: len(pkg_parts) - up]
                    base = ".".join(prefix + ([node.module] if node.module else []))
                else:
                    if not node.module:
                        raise SdkPackagingError(f"ImportFrom missing module at {mod}:{node.lineno}")
                    base = node.module

                if _is_internal(base, root_pkg):
                    if base not in index:
                        raise SdkPackagingError(
                            f"missing explicit internal import base {base!r} at {mod}:{node.lineno}"
                        )
                    if base not in visited:
                        stack.append(base)
                    for alias in node.names:
                        if alias.name == "*":
                            raise SdkPackagingError(
                                f"star import from internal module {base!r} forbidden at {mod}:{node.lineno}"
                            )
                        cand = f"{base}.{alias.name}"
                        if cand in index and cand not in visited:
                            stack.append(cand)
                else:
                    top = base.split(".", 1)[0]
                    if top not in STDLIB_MODULES:
                        third_party.add(top)
                        third_party_by_mod.setdefault(mod, set()).add(top)

    return Closure(
        modules=tuple(sorted(visited)),
        third_party=frozenset(third_party),
        dynamic=tuple(sorted(set(dynamic))),
        third_party_by_module=tuple((m, frozenset(third_party_by_mod[m])) for m in sorted(third_party_by_mod)),
    )


def _read_init_version(init_py: Path) -> str:
    """AST-read top-level literal ``__version__`` from ``src/qmt_gateway/__init__.py`` without importing."""
    if not init_py.is_file():
        raise SdkPackagingError(f"missing root initializer: {init_py}")
    try:
        tree = ast.parse(init_py.read_text(encoding="utf-8"), filename=str(init_py))
    except (OSError, SyntaxError) as exc:
        raise SdkPackagingError(f"failed to parse {init_py}: {exc}") from exc

    found: list[str] = []
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            for tgt in stmt.targets:
                if isinstance(tgt, ast.Name) and tgt.id == "__version__":
                    if isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
                        found.append(stmt.value.value)
                    else:
                        raise SdkPackagingError(f"__version__ in {init_py}:{stmt.lineno} must be a string literal")
        elif isinstance(stmt, ast.AnnAssign):
            if isinstance(stmt.target, ast.Name) and stmt.target.id == "__version__":
                val = stmt.value
                if isinstance(val, ast.Constant) and isinstance(val.value, str):
                    found.append(val.value)
                else:
                    raise SdkPackagingError(f"__version__ in {init_py}:{stmt.lineno} must be a string literal")

    if len(found) != 1:
        raise SdkPackagingError(f"expected exactly 1 top-level __version__ literal in {init_py}, found {len(found)}")
    return found[0]


@dataclass(frozen=True)
class _Pep440Version:
    epoch: int
    release: tuple[int, ...]
    pre: tuple[str, int] | None = None
    post: int | None = None
    dev: int | None = None


@dataclass(frozen=True)
class _Specifier:
    op: str
    version: _Pep440Version
    wildcard: bool = False


_PyRelease = tuple[int, int, int]
_PyInterval = tuple[_PyRelease, _PyRelease | None]  # half-open [lo, hi); hi=None means +inf


def _parse_canonical_version(raw: str) -> _Pep440Version:
    m = _CANONICAL_VERSION_RE.fullmatch(raw)
    if m is None:
        raise SdkPackagingError(f"invalid or non-canonical PEP 440 version: {raw!r}")
    epoch = int(m.group("epoch")) if m.group("epoch") is not None else 0
    release = tuple(int(seg) for seg in m.group("release").split("."))
    pre = (m.group("pre_l"), int(m.group("pre_n"))) if m.group("pre_l") is not None else None
    post = int(m.group("post")) if m.group("post") is not None else None
    dev = int(m.group("dev")) if m.group("dev") is not None else None
    return _Pep440Version(epoch=epoch, release=release, pre=pre, post=post, dev=dev)


def _parse_specifier_set(raw: str, *, context: str) -> tuple[_Specifier, ...]:
    if any(ch in raw for ch in ("\n", "\r", "\v", "\f", "\x00")):
        raise SdkPackagingError(f"invalid control/newline character in {context}: {raw!r}")
    stripped = raw.strip(" \t")
    if not stripped:
        raise SdkPackagingError(f"empty specifier in {context}: {raw!r}")
    clauses: list[_Specifier] = []
    for part in stripped.split(","):
        clause = part.strip(" \t")
        if not clause:
            raise SdkPackagingError(f"empty specifier clause in {context}: {raw!r}")
        m = _SPECIFIER_CLAUSE_RE.fullmatch(clause)
        if m is None:
            raise SdkPackagingError(f"invalid PEP 440 specifier clause {clause!r} in {context}: {raw!r}")
        op, ver_str = m.group(1), m.group(2)
        if op == "===":
            raise SdkPackagingError(f"unsupported arbitrary-equality operator '===' in {context}: {raw!r}")
        if ver_str.endswith(".*"):
            if op not in ("==", "!="):
                raise SdkPackagingError(
                    f"wildcard '.*' is only allowed with '==' or '!=' (got {clause!r}) in {context}: {raw!r}"
                )
            wm = _PREFIX_WILDCARD_RE.fullmatch(ver_str)
            if wm is None:
                raise SdkPackagingError(f"invalid wildcard version {ver_str!r} in {context}: {raw!r}")
            epoch = int(wm.group("epoch")) if wm.group("epoch") is not None else 0
            release = tuple(int(seg) for seg in wm.group("release").split("."))
            clauses.append(_Specifier(op=op, version=_Pep440Version(epoch=epoch, release=release), wildcard=True))
            continue
        try:
            ver = _parse_canonical_version(ver_str)
        except SdkPackagingError as exc:
            raise SdkPackagingError(f"invalid PEP 440 version {ver_str!r} in {context} ({raw!r}): {exc}") from exc
        if op == "~=" and len(ver.release) < 2:
            raise SdkPackagingError(
                f"compatible release specifier {clause!r} requires at least two release segments in {context}: {raw!r}"
            )
        clauses.append(_Specifier(op=op, version=ver, wildcard=False))
    return tuple(clauses)


def _py_release_3(release: tuple[int, ...]) -> _PyRelease:
    padded = release + (0,) * (3 - len(release))
    return (padded[0], padded[1], padded[2])


def _py_succ(ver: _PyRelease) -> _PyRelease:
    return (ver[0], ver[1], ver[2] + 1)


def _py_prefix_interval(prefix: tuple[int, ...]) -> tuple[_PyRelease, _PyRelease]:
    if len(prefix) == 1:
        return (prefix[0], 0, 0), (prefix[0] + 1, 0, 0)
    return (prefix[0], prefix[1], 0), (prefix[0], prefix[1] + 1, 0)


def _subtract_interval(intervals: list[_PyInterval], excl_lo: _PyRelease, excl_hi: _PyRelease) -> list[_PyInterval]:
    out: list[_PyInterval] = []
    for lo, hi in intervals:
        if excl_hi <= lo or (hi is not None and hi <= excl_lo):
            out.append((lo, hi))
            continue
        if lo < excl_lo:
            out.append((lo, excl_lo))
        if hi is None or excl_hi < hi:
            out.append((excl_hi, hi))
    return out


def _validate_requires_python(raw: object, *, context: str = "[project].requires-python") -> str:
    """Validate ``Requires-Python`` against a narrow 3-part final-release CPython grammar and enforce ``>=3.11``.

    Accepted grammar: comma-separated PEP 440 clauses using ``==``/``!=``/``<=``/``>=``/``<``/``>``/``~=`` over
    canonical 1-to-3-part final numeric CPython releases ``major[.minor[.micro]]`` (``~=`` requires 2 or 3 segments;
    ``.*`` wildcards on ``==``/``!=`` accept 1 or 2 segments ``major.*`` / ``major.minor.*``). Epochs, pre/post/dev
    tags, local labels, and 4+-segment releases are rejected. Floor and satisfiability are evaluated exactly over
    3-part ``(major, minor, micro)`` final CPython releases via half-open interval algebra.
    """
    if not isinstance(raw, str):
        raise SdkPackagingError(f"missing or invalid {context}: {raw!r}")
    clauses = _parse_specifier_set(raw, context=context)
    spec_str = raw.strip(" \t")

    pos_lo: _PyRelease = (0, 0, 0)
    pos_hi: _PyRelease | None = None
    exclusions: list[tuple[_PyRelease, _PyRelease]] = []

    for clause in clauses:
        ver = clause.version
        if ver.epoch != 0:
            raise SdkPackagingError(f"{context} must not use PEP 440 epochs: {spec_str!r}")
        if ver.pre is not None or ver.post is not None or ver.dev is not None:
            raise SdkPackagingError(
                f"{context} must use final CPython releases (no pre/post/dev tags): {spec_str!r}"
            )
        if clause.wildcard:
            if len(ver.release) > 2:
                raise SdkPackagingError(
                    f"{context} wildcard '.*' accepts only 1 or 2 release segments (major.* or major.minor.*): "
                    f"{spec_str!r}"
                )
            clo, chi = _py_prefix_interval(ver.release)
            if clause.op == "==":
                if clo > pos_lo:
                    pos_lo = clo
                if pos_hi is None or chi < pos_hi:
                    pos_hi = chi
            else:
                exclusions.append((clo, chi))
            continue

        if len(ver.release) > 3:
            raise SdkPackagingError(
                f"{context} must use 1-to-3-part final CPython releases (major[.minor[.micro]]): {spec_str!r}"
            )
        v3 = _py_release_3(ver.release)
        op = clause.op
        if op == ">=":
            if v3 > pos_lo:
                pos_lo = v3
        elif op == ">":
            sv = _py_succ(v3)
            if sv > pos_lo:
                pos_lo = sv
        elif op == "<":
            if pos_hi is None or v3 < pos_hi:
                pos_hi = v3
        elif op == "<=":
            sv = _py_succ(v3)
            if pos_hi is None or sv < pos_hi:
                pos_hi = sv
        elif op == "==":
            if v3 > pos_lo:
                pos_lo = v3
            sv = _py_succ(v3)
            if pos_hi is None or sv < pos_hi:
                pos_hi = sv
        elif op == "~=":
            _, chi = _py_prefix_interval(ver.release[:-1])
            if v3 > pos_lo:
                pos_lo = v3
            if pos_hi is None or chi < pos_hi:
                pos_hi = chi
        elif op == "!=":
            exclusions.append((v3, _py_succ(v3)))
        else:
            raise SdkPackagingError(f"unexpected specifier operator {op!r} in {context}: {spec_str!r}")

    intervals: list[_PyInterval] = [] if (pos_hi is not None and pos_lo >= pos_hi) else [(pos_lo, pos_hi)]
    for excl_lo, excl_hi in exclusions:
        intervals = _subtract_interval(intervals, excl_lo, excl_hi)
        if not intervals:
            break

    min_floor: _PyRelease = (MIN_PYTHON_VERSION[0], MIN_PYTHON_VERSION[1], 0)
    min_str = ".".join(str(x) for x in MIN_PYTHON_VERSION)
    if not intervals:
        raise SdkPackagingError(f"{context} {spec_str!r} is unsatisfiable (admits no 3-part CPython release)")
    if intervals[0][0] < min_floor:
        raise SdkPackagingError(
            f"{context} {spec_str!r} admits Python versions below {min_str} (must enforce >={min_str})"
        )
    return spec_str


def _validate_msgspec_requirement(raw: str, *, context: str = "msgspec requirement") -> str:
    if any(ch in raw for ch in ("\n", "\r", "\v", "\f", "\x00")):
        raise SdkPackagingError(f"invalid multiline/control {context}: {raw!r}")
    spec = raw.strip(" \t")
    m = _MSGSPEC_HEAD_RE.fullmatch(spec)
    if m is None:
        raise SdkPackagingError(f"unsupported msgspec requirement form (extras/markers/urls forbidden): {spec!r}")
    rest = m.group(1)
    if not rest or rest[0] in "[;@(" or ";" in rest or "@" in rest or "[" in rest or "]" in rest:
        raise SdkPackagingError(f"unsupported msgspec requirement form (extras/markers/urls forbidden): {spec!r}")
    _parse_specifier_set(rest, context=f"{context} ({spec!r})")
    return spec


def sdk_metadata(repo_root: Path) -> tuple[str, str, list[str]]:
    """Extract ``(version, requires_python, [msgspec_spec])`` from ``pyproject.toml`` and check ``__version__``."""
    pyproject_path = repo_root / "pyproject.toml"
    if not pyproject_path.is_file():
        raise SdkPackagingError(f"missing {pyproject_path}")
    try:
        data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise SdkPackagingError(f"failed to read {pyproject_path}: {exc}") from exc

    project = data.get("project")
    if not isinstance(project, dict):
        raise SdkPackagingError("pyproject.toml missing [project] table")

    dynamic_fields = project.get("dynamic", [])
    if isinstance(dynamic_fields, list) and "version" in dynamic_fields:
        raise SdkPackagingError("dynamic [project].version is not supported by package_sdk.py")

    version = project.get("version")
    if not isinstance(version, str):
        raise SdkPackagingError(f"invalid or non-canonical [project].version: {version!r}")
    try:
        _parse_canonical_version(version)
    except SdkPackagingError as exc:
        raise SdkPackagingError(f"invalid or non-canonical [project].version: {version!r}") from exc

    init_ver = _read_init_version(repo_root / "src" / "qmt_gateway" / "__init__.py")
    if init_ver != version:
        raise SdkPackagingError(f"version mismatch: pyproject.toml={version!r} vs __init__.py={init_ver!r}")

    requires_python = _validate_requires_python(project.get("requires-python"))

    deps = project.get("dependencies")
    if not isinstance(deps, list) or not all(isinstance(d, str) for d in deps):
        raise SdkPackagingError("pyproject.toml [project].dependencies must be a list of strings")

    msgspec_specs: list[str] = []
    for raw in deps:
        if "\n" in raw or "\r" in raw:
            raise SdkPackagingError(f"invalid multiline dependency entry: {raw!r}")
        m = _DEP_NAME_RE.match(raw)
        if m is None:
            raise SdkPackagingError(f"unparseable dependency entry: {raw!r}")
        if _norm_dep_name(m.group(1)) == "msgspec":
            msgspec_specs.append(raw.strip(" \t"))

    if len(msgspec_specs) != 1:
        raise SdkPackagingError(
            f"expected exactly 1 msgspec dependency in pyproject.toml, found {len(msgspec_specs)}: {msgspec_specs!r}"
        )
    spec = _validate_msgspec_requirement(msgspec_specs[0])

    return version, requires_python, [spec]


def _validate_closure(closure: Closure) -> None:
    if closure.dynamic:
        raise SdkPackagingError(f"dynamic imports forbidden in SDK closure: {', '.join(closure.dynamic)}")
    forbidden = [m for m in closure.modules if any(_matches_prefix(m, p) for p in FORBIDDEN_MODULE_PREFIXES)]
    if forbidden:
        raise SdkPackagingError(f"forbidden server modules in SDK closure: {', '.join(forbidden)}")
    if closure.third_party_by_module:
        bad_by_mod: list[str] = []
        for mod, tps in closure.third_party_by_module:
            allowed_for_mod = ALLOWED_THIRD_PARTY | OPTIONAL_THIRD_PARTY_BY_MODULE.get(mod, frozenset())
            extra = sorted(tps - allowed_for_mod)
            if extra:
                bad_by_mod.append(f"{mod}:{','.join(extra)}")
        if bad_by_mod:
            raise SdkPackagingError(f"unexpected third-party dependencies in SDK closure: {', '.join(bad_by_mod)}")
    all_optional = (
        frozenset().union(*OPTIONAL_THIRD_PARTY_BY_MODULE.values()) if OPTIONAL_THIRD_PARTY_BY_MODULE else frozenset()
    )
    extra_tp = sorted(closure.third_party - (ALLOWED_THIRD_PARTY | all_optional))
    if extra_tp:
        raise SdkPackagingError(f"unexpected third-party dependencies in SDK closure: {', '.join(extra_tp)}")
    if not (ALLOWED_THIRD_PARTY <= closure.third_party):
        raise SdkPackagingError(
            f"SDK closure missing required third-party dependencies: got {sorted(closure.third_party)}, "
            f"expected at least {sorted(ALLOWED_THIRD_PARTY)}"
        )
    if closure.modules != EXPECTED_SDK_MODULES:
        actual = set(closure.modules)
        expected = set(EXPECTED_SDK_MODULES)
        added = sorted(actual - expected)
        missing = sorted(expected - actual)
        parts: list[str] = []
        if added:
            parts.append(f"added={added}")
        if missing:
            parts.append(f"missing={missing}")
        raise SdkPackagingError(f"SDK closure drifted from EXPECTED_SDK_MODULES ({'; '.join(parts)})")


def _record_hash(data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")
    return f"sha256={digest}"


def _build_metadata_bytes(version: str, requires_python: str, req_dists: list[str]) -> bytes:
    wheel_name = f"{normalize_dist_name(SDK_DIST_NAME)}-{version}-{WHEEL_TAG}.whl"
    lines = [
        f"Metadata-Version: {METADATA_VERSION}",
        f"Name: {SDK_DIST_NAME}",
        f"Version: {version}",
        "Summary: Northbound client SDK for qmt-gateway (GatewayClient)",
        f"Requires-Python: {requires_python}",
        *(f"Requires-Dist: {spec}" for spec in req_dists),
        "Description-Content-Type: text/markdown",
        "",
        "# qmt-gateway-sdk",
        "",
        "Standalone northbound client SDK (`qmt_gateway.sdk.GatewayClient`) for `qmt-gateway`.",
        "",
        f"- Install: `pip install ./{wheel_name}` or `uv add ./{wheel_name}`",
        "- Import: `from qmt_gateway.sdk import ClientHandlers, GatewayClient, TlsClientSettings`",
        "- Install only one of `qmt-gateway-sdk` or `qmt-gateway` per Python environment (see `README.md` §6).",
        "",
    ]
    return "\n".join(lines).encode("utf-8")


def _build_wheel_bytes() -> bytes:
    lines = [
        f"Wheel-Version: {WHEEL_VERSION}",
        f"Generator: {WHEEL_GENERATOR}",
        "Root-Is-Purelib: true",
        f"Tag: {WHEEL_TAG}",
        "",
    ]
    return "\n".join(lines).encode("utf-8")


def _build_record_bytes(entries: dict[str, bytes], record_path: str) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    for arcname in sorted(entries):
        data = entries[arcname]
        writer.writerow([arcname, _record_hash(data), str(len(data))])
    writer.writerow([record_path, "", ""])
    return buf.getvalue().encode("utf-8")


def wheel_entries(repo_root: Path) -> dict[str, bytes]:
    """Return ordered ``{arcname: bytes}`` for the standalone SDK wheel (fails closed on any violation)."""
    src_root = repo_root / "src"
    closure = sdk_closure(src_root, SDK_SEED)
    _validate_closure(closure)
    version, requires_python, req_dists = sdk_metadata(repo_root)

    index, _ = _build_module_index(src_root, SDK_SEED.split(".", 1)[0])
    content: dict[str, bytes] = {}
    for mod in closure.modules:
        fpath = index[mod]
        arcname = fpath.relative_to(src_root).as_posix()
        content[arcname] = fpath.read_bytes()

    for extra in EXTRA_FILES:
        epath = src_root / extra
        if not epath.is_file():
            raise SdkPackagingError(f"missing required extra file: {epath}")
        data = epath.read_bytes()
        if extra.endswith("py.typed") and data != b"":
            raise SdkPackagingError(f"PEP 561 marker {epath} must be empty")
        content[extra] = data

    dist_info = f"{normalize_dist_name(SDK_DIST_NAME)}-{version}.dist-info"
    meta_path = f"{dist_info}/METADATA"
    wheel_path = f"{dist_info}/WHEEL"
    record_path = f"{dist_info}/RECORD"

    dist_files: dict[str, bytes] = {
        meta_path: _build_metadata_bytes(version, requires_python, req_dists),
        wheel_path: _build_wheel_bytes(),
    }
    all_non_record = {**content, **dist_files}
    record_bytes = _build_record_bytes(all_non_record, record_path)

    ordered: dict[str, bytes] = {}
    for key in sorted(content):
        ordered[key] = content[key]
    for key in sorted(dist_files):
        ordered[key] = dist_files[key]
    ordered[record_path] = record_bytes
    return ordered


def wheel_filename(version: str) -> str:
    return f"{normalize_dist_name(SDK_DIST_NAME)}-{version}-{WHEEL_TAG}.whl"


def build_sdk_wheel(repo_root: Path, out_dir: Path) -> Path:
    """Build deterministic ``qmt_gateway_sdk-<ver>-py3-none-any.whl`` into ``out_dir``."""
    version, _, _ = sdk_metadata(repo_root)
    entries = wheel_entries(repo_root)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / wheel_filename(version)
    with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=ZIP_COMPRESS_LEVEL) as zf:
        for arcname, data in entries.items():
            zi = zipfile.ZipInfo(filename=arcname, date_time=ZIP_DATE_TIME)
            zi.compress_type = zipfile.ZIP_DEFLATED
            zi.create_system = 3
            zi.external_attr = ZIP_FILE_MODE
            zf.writestr(zi, data, compress_type=zipfile.ZIP_DEFLATED, compresslevel=ZIP_COMPRESS_LEVEL)
    return out_path


def _is_canonical_arcname(name: str) -> bool:
    if not name or name.startswith("/") or name.endswith("/") or "\\" in name:
        return False
    parts = name.split("/")
    return all(p not in ("", ".", "..") for p in parts)


def _check_singular_header(
    msg_headers: dict[str, list[str]], header: str, expected: str | None, label: str, errors: list[str]
) -> None:
    vals = msg_headers.get(header, [])
    if len(vals) != 1:
        errors.append(f"{label}: header {header!r} expected cardinality 1, got {len(vals)}")
        return
    val = vals[0]
    if not isinstance(val, str):
        errors.append(f"{label}: header {header!r} has non-string value ({type(val).__name__})")
        return
    if expected is None:
        if not val.strip():
            errors.append(f"{label}: header {header!r} must be non-empty")
    elif val != expected:
        errors.append(f"{label}: header {header!r} expected {expected!r}, got {val!r}")


def _parse_rfc822_headers(raw: bytes, label: str, errors: list[str]) -> dict[str, list[str]] | None:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        errors.append(f"{label}: invalid UTF-8: {exc}")
        return None
    try:
        msg = Parser().parsestr(text)
    except Exception as exc:
        errors.append(f"{label}: failed to parse RFC 822 headers: {exc}")
        return None
    if msg.defects:
        errors.append(f"{label}: header parse defects: {[type(d).__name__ for d in msg.defects]}")
    out: dict[str, list[str]] = {}
    for key, value in msg.items():
        if not isinstance(value, str):
            errors.append(f"{label}: header {key!r} has non-string value ({type(value).__name__})")
            continue
        if "\x00" in value or "\r" in value or "\n" in value:
            errors.append(f"{label}: header {key!r} contains forbidden control/newline characters: {value!r}")
            continue
        if _RFC2047_RE.search(value) is not None:
            errors.append(f"{label}: header {key!r} must not use RFC 2047 encoded-words: {value!r}")
            continue
        out.setdefault(key, []).append(value)
    return out


def verify_sdk_wheel(wheel: Path, repo_root: Path) -> list[str]:
    """Independently verify wheel archive structure, RECORD, byte-identity with ``src/``, and metadata.

    Returns ``[]`` on success or a non-empty list of human-readable violation strings.
    """
    errors: list[str] = []
    try:
        version, requires_python, req_dists = sdk_metadata(repo_root)
    except SdkPackagingError as exc:
        return [f"repo metadata invalid: {exc}"]

    expected_fname = wheel_filename(version)
    if wheel.name != expected_fname:
        errors.append(f"wheel filename mismatch: expected {expected_fname!r}, got {wheel.name!r}")

    src_root = repo_root / "src"
    try:
        index, _ = _build_module_index(src_root, SDK_SEED.split(".", 1)[0])
    except SdkPackagingError as exc:
        return [f"repo source index invalid: {exc}"]

    expected_src_bytes: dict[str, bytes] = {}
    for mod in EXPECTED_SDK_MODULES:
        if mod not in index:
            errors.append(f"expected module missing in src/: {mod}")
            continue
        p = index[mod]
        expected_src_bytes[p.relative_to(src_root).as_posix()] = p.read_bytes()
    for extra in EXTRA_FILES:
        ep = src_root / extra
        if not ep.is_file():
            errors.append(f"expected extra file missing in src/: {extra}")
        else:
            expected_src_bytes[extra] = ep.read_bytes()

    dist_info = f"{normalize_dist_name(SDK_DIST_NAME)}-{version}.dist-info"
    meta_path = f"{dist_info}/METADATA"
    wheel_path = f"{dist_info}/WHEEL"
    record_path = f"{dist_info}/RECORD"
    expected_names = set(expected_src_bytes) | {meta_path, wheel_path, record_path}

    try:
        zf = zipfile.ZipFile(wheel, "r")
    except (OSError, zipfile.BadZipFile) as exc:
        return [*errors, f"cannot open wheel as ZIP: {exc}"]

    with zf:
        infos = zf.infolist()
        raw_names = [info.filename for info in infos]

        # 1. Check ZIP member cardinality & canonical paths BEFORE building any set/dict.
        seen_zip: set[str] = set()
        dup_zip: list[str] = []
        member_bytes: dict[str, bytes] = {}
        for info in infos:
            name = info.filename
            if not _is_canonical_arcname(name):
                errors.append(f"non-canonical ZIP member path: {name!r}")
            if (
                "__pycache__" in name.split("/")
                or name.startswith(_FORBIDDEN_ARCHIVE_PREFIXES)
                or name.endswith(_FORBIDDEN_ARCHIVE_SUFFIXES)
            ):
                errors.append(f"forbidden archive member: {name!r}")
            if name in seen_zip:
                dup_zip.append(name)
                continue
            seen_zip.add(name)
            try:
                with zf.open(info, "r") as fh:
                    member_bytes[name] = fh.read()
            except Exception as exc:
                errors.append(f"failed reading ZIP member {name!r}: {exc}")

        if dup_zip:
            errors.append(f"duplicate ZIP member entries: {sorted(set(dup_zip))}")

        if raw_names and raw_names[-1] != record_path and record_path in seen_zip:
            errors.append(f"RECORD must be the last ZIP member (found {raw_names[-1]!r} last)")

        missing_zip = sorted(expected_names - seen_zip)
        extra_zip = sorted(seen_zip - expected_names)
        if missing_zip:
            errors.append(f"missing ZIP members: {missing_zip}")
        if extra_zip:
            errors.append(f"unexpected ZIP members: {extra_zip}")

        # 2. Verify RECORD CSV rows strictly BEFORE collapsing to dict.
        rec_raw = member_bytes.get(record_path)
        if rec_raw is not None:
            try:
                rec_text = rec_raw.decode("utf-8")
                rows = list(csv.reader(io.StringIO(rec_text, newline=""), strict=True))
            except (UnicodeDecodeError, csv.Error) as exc:
                errors.append(f"RECORD parse error: {exc}")
            else:
                seen_rec: set[str] = set()
                dup_rec: list[str] = []
                for idx, row in enumerate(rows, start=1):
                    if len(row) != 3:
                        errors.append(f"RECORD line {idx}: expected 3 columns, got {len(row)}")
                        continue
                    rpath, rhash, rsize = row
                    if not _is_canonical_arcname(rpath):
                        errors.append(f"RECORD line {idx}: non-canonical path {rpath!r}")
                    if rpath in seen_rec:
                        dup_rec.append(rpath)
                        continue
                    seen_rec.add(rpath)
                    if rpath == record_path:
                        if rhash != "" or rsize != "":
                            errors.append(
                                f"RECORD self-entry must have empty hash and size, got ({rhash!r}, {rsize!r})"
                            )
                        continue
                    data = member_bytes.get(rpath)
                    if data is None:
                        errors.append(f"RECORD references absent ZIP member: {rpath!r}")
                        continue
                    exp_hash = _record_hash(data)
                    if rhash != exp_hash:
                        errors.append(f"RECORD hash mismatch for {rpath!r}: expected {exp_hash}, got {rhash!r}")
                    if rsize != str(len(data)):
                        errors.append(f"RECORD size mismatch for {rpath!r}: expected {len(data)}, got {rsize!r}")

                if dup_rec:
                    errors.append(f"duplicate RECORD rows: {sorted(set(dup_rec))}")
                missing_rec = sorted(seen_zip - seen_rec)
                extra_rec = sorted(seen_rec - seen_zip)
                if missing_rec:
                    errors.append(f"ZIP members missing from RECORD: {missing_rec}")
                if extra_rec:
                    errors.append(f"RECORD rows not in ZIP: {extra_rec}")

        # 3. Verify byte-identity of shipped source files and PEP 561 marker.
        for arcname, src_data in expected_src_bytes.items():
            whl_data = member_bytes.get(arcname)
            if whl_data is None:
                continue
            if arcname.endswith("py.typed") and whl_data != b"":
                errors.append(f"PEP 561 marker {arcname!r} must be empty (got {len(whl_data)} bytes)")
            if whl_data != src_data:
                errors.append(f"archive member {arcname!r} differs from src/{arcname}")

        # 4. Verify METADATA headers strictly.
        meta_raw = member_bytes.get(meta_path)
        if meta_raw is not None:
            headers = _parse_rfc822_headers(meta_raw, "METADATA", errors)
            if headers is not None:
                unexpected_h = sorted(set(headers) - _ALLOWED_METADATA_HEADERS)
                if unexpected_h:
                    errors.append(f"METADATA unexpected headers: {unexpected_h}")
                _check_singular_header(headers, "Metadata-Version", METADATA_VERSION, "METADATA", errors)
                _check_singular_header(headers, "Name", SDK_DIST_NAME, "METADATA", errors)
                _check_singular_header(headers, "Version", version, "METADATA", errors)
                _check_singular_header(headers, "Summary", None, "METADATA", errors)
                _check_singular_header(headers, "Requires-Python", requires_python, "METADATA", errors)
                _check_singular_header(headers, "Description-Content-Type", "text/markdown", "METADATA", errors)
                if len(headers.get("Version", [])) == 1:
                    try:
                        _parse_canonical_version(headers["Version"][0])
                    except SdkPackagingError as exc:
                        errors.append(f"METADATA: {exc}")
                if len(headers.get("Requires-Python", [])) == 1:
                    try:
                        _validate_requires_python(headers["Requires-Python"][0], context="METADATA Requires-Python")
                    except SdkPackagingError as exc:
                        errors.append(f"METADATA: {exc}")
                got_reqs = headers.get("Requires-Dist", [])
                if got_reqs != req_dists:
                    errors.append(f"METADATA Requires-Dist mismatch: expected {req_dists!r}, got {got_reqs!r}")
                for req in got_reqs:
                    try:
                        _validate_msgspec_requirement(req, context="METADATA Requires-Dist")
                    except SdkPackagingError as exc:
                        errors.append(f"METADATA: {exc}")
                if "Provides-Extra" in headers:
                    errors.append(f"METADATA must not declare Provides-Extra: {headers['Provides-Extra']!r}")

        # 5. Verify WHEEL headers strictly.
        wheel_raw = member_bytes.get(wheel_path)
        if wheel_raw is not None:
            wheaders = _parse_rfc822_headers(wheel_raw, "WHEEL", errors)
            if wheaders is not None:
                unexpected_wh = sorted(set(wheaders) - _ALLOWED_WHEEL_HEADERS)
                if unexpected_wh:
                    errors.append(f"WHEEL unexpected headers: {unexpected_wh}")
                _check_singular_header(wheaders, "Wheel-Version", WHEEL_VERSION, "WHEEL", errors)
                _check_singular_header(wheaders, "Generator", None, "WHEEL", errors)
                _check_singular_header(wheaders, "Root-Is-Purelib", "true", "WHEEL", errors)
                _check_singular_header(wheaders, "Tag", WHEEL_TAG, "WHEEL", errors)

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build or verify the standalone qmt-gateway-sdk wheel.")
    parser.add_argument("-o", "--out-dir", default="dist", help="Output directory for the wheel (default: dist)")
    parser.add_argument("--verify", metavar="WHEEL", default=None, help="Verify an existing SDK wheel and exit")
    parser.add_argument("--print-closure", action="store_true", help="Print the computed SDK module closure and exit")
    args = parser.parse_args(argv)
    repo_root = Path(__file__).resolve().parent.parent

    try:
        if args.print_closure:
            cl = sdk_closure(repo_root / "src", SDK_SEED)
            for mod in cl.modules:
                print(mod)
            print(f"# modules={len(cl.modules)} third_party={sorted(cl.third_party)} dynamic={list(cl.dynamic)}")
            return 0
        if args.verify is not None:
            errs = verify_sdk_wheel(Path(args.verify), repo_root)
            if errs:
                for err in errs:
                    print(f"FAIL: {err}", file=sys.stderr)
                return 1
            print(f"OK: verified {args.verify}")
            return 0
        out = build_sdk_wheel(repo_root, Path(args.out_dir))
    except SdkPackagingError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(f"Built SDK wheel -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
