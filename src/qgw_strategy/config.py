"""Strategy runtime config loading, ``${ENV:...}`` ref-only validation, and entry inspection (R§4.2, §9.6–§9.7).

Depends ONLY on ``qgw_strategy.api`` + stdlib + ``msgspec``.
Never echoes secret values in validation errors; never expands env secrets during ``describe`` / ``check``.
"""

from __future__ import annotations

import enum
import importlib
import inspect
import json
import os
import queue
import re
import threading
import types
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Annotated, Any, Literal, Union, get_args, get_origin, get_type_hints

import msgspec

from qgw_strategy.api import MAX_SYMBOL_LIST, Params, SecretRefMarker, Strategy, StrategyMode

MAX_STDIN_CONFIG_BYTES = 256 * 1024  # 256 KiB (§9.7)
STDIN_CONFIG_TIMEOUT_S = 10.0
MAX_PAPER_INITIAL_CASH_E4 = 10**14  # 100 亿元 (exact yuan roundtrip cap)

ENTRY_RE = re.compile(r"^strategies\.[A-Za-z_][A-Za-z0-9_.]*:[A-Za-z_][A-Za-z0-9_]*$")
ENV_REF_RE = re.compile(r"^\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}$")


class ConfigValidationError(ValueError):
    """Configuration or Params validation error (message contains ONLY field path, never raw values).

    ``field`` is the machine-readable path of the offending input (e.g. ``params.symbols[1]``) when known.
    """

    def __init__(self, msg: str, *, field: str | None = None) -> None:
        super().__init__(msg)
        self.field = field


class PlaintextSecretError(ConfigValidationError):
    """Raised when a forbidden plaintext ``secret`` field appears in config or a SecretRef lacks ``${ENV:...}``."""


class EnvRefError(ConfigValidationError):
    """Raised when an ``${ENV:...}`` reference is disallowed or missing at runtime."""


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    """Normalized strategy process runtime configuration."""

    sid: str
    gateway_url: str
    gateway_id: str | None
    managed: bool
    config_rev: int | None
    entry: str
    mode: StrategyMode
    accounts: tuple[str, ...]
    params: dict[str, Any] = field(default_factory=dict)
    on_start_orders: str = "cancel"  # "cancel" | "adopt"
    stop_orders: str = "cancel"  # "cancel" | "leave"
    max_disconnect_grace_ms: int = 10_000
    env_allowlist: tuple[str, ...] = ()
    paper_initial_cash_e4: int = 1_000_000_000  # 100,000.00 RMB default for paper mode


@dataclass(frozen=True, slots=True)
class ExternalEnvConfig:
    """Minimal connection envelope for standalone / ``external_host`` mode (§9.7)."""

    sid: str
    gateway_url: str
    gateway_id: str | None
    state_root: Path
    log_dir: Path
    run_id: str
    env_allowlist: tuple[str, ...] = ()


def check_no_plaintext_secret_key(obj: Any, path: str = "") -> None:
    """Reject any ``secret`` key inside a config JSON payload (§4.2 step 1 -> exit 2)."""
    if isinstance(obj, Mapping):
        for k, v in obj.items():
            ks = str(k)
            child = f"{path}.{ks}" if path else ks
            if ks.lower() == "secret":
                raise PlaintextSecretError(f"forbidden plaintext secret field at '{child}'", field=child)
            check_no_plaintext_secret_key(v, child)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            check_no_plaintext_secret_key(item, f"{path}[{idx}]")


def validate_entry_spec(entry: str) -> tuple[str, str]:
    """Validate ``strategies.<module>:<Class>`` entry point (§9.6)."""
    if not isinstance(entry, str) or ENTRY_RE.fullmatch(entry) is None:
        raise ConfigValidationError("invalid field 'entry': must match strategies.<module>:<Class>", field="entry")
    mod_name, cls_name = entry.split(":", 1)
    return mod_name, cls_name


def parse_managed_config_json(
    raw_line: str,
    *,
    expected_sid: str,
    max_bytes: int = MAX_STDIN_CONFIG_BYTES,
) -> RuntimeConfig:
    """Parse line 1 of ``--managed`` stdin JSON (<=256KiB, no plaintext secret)."""
    raw_bytes = raw_line.encode("utf-8")
    if len(raw_bytes) > max_bytes:
        raise ConfigValidationError(f"stdin config exceeds {max_bytes} bytes limit")
    try:
        obj = json.loads(raw_line)
    except json.JSONDecodeError as exc:
        raise ConfigValidationError(f"invalid stdin config JSON: {exc.msg}") from None
    if not isinstance(obj, dict):
        raise ConfigValidationError("stdin config must be a JSON object")
    if obj.get("type") != "config":
        raise ConfigValidationError("invalid field 'type': expected 'config'")
    check_no_plaintext_secret_key(obj)

    gw = obj.get("gateway")
    if not isinstance(gw, dict) or not isinstance(gw.get("url"), str) or not gw["url"]:
        raise ConfigValidationError("missing or invalid field 'gateway.url'")
    gw_id = gw.get("gateway_id")
    if gw_id is not None and not isinstance(gw_id, str):
        raise ConfigValidationError("invalid field 'gateway.gateway_id'")

    cfg = obj.get("config")
    if not isinstance(cfg, dict):
        raise ConfigValidationError("missing or invalid field 'config'")
    rev_raw = obj.get("config_rev")
    config_rev = int(rev_raw) if isinstance(rev_raw, int) and not isinstance(rev_raw, bool) else None
    allowlist_raw = obj.get("env_allowlist") or cfg.get("env_allowlist") or []
    if not isinstance(allowlist_raw, list) or not all(isinstance(x, str) for x in allowlist_raw):
        raise ConfigValidationError("invalid field 'env_allowlist'")
    passthrough_raw = cfg.get("env_passthrough") or []
    if not isinstance(passthrough_raw, list) or not all(isinstance(x, str) for x in passthrough_raw):
        raise ConfigValidationError("invalid field 'config.env_passthrough'")
    merged_allow = list(dict.fromkeys([*allowlist_raw, *passthrough_raw]))

    return runtime_config_from_dict(
        sid=expected_sid,
        gateway_url=gw["url"],
        gateway_id=gw_id,
        managed=True,
        config_rev=config_rev,
        cfg=cfg,
        env_allowlist=merged_allow,
    )


def runtime_config_from_dict(
    *,
    sid: str,
    gateway_url: str,
    gateway_id: str | None,
    managed: bool,
    config_rev: int | None,
    cfg: Mapping[str, Any],
    env_allowlist: Iterable[str] = (),
) -> RuntimeConfig:
    """Build ``RuntimeConfig`` from a strategy config dict (managed stdin, --config-file, or get_session_policy)."""
    check_no_plaintext_secret_key(cfg)
    entry = cfg.get("entry")
    if not isinstance(entry, str):
        raise ConfigValidationError("missing field 'config.entry'")
    validate_entry_spec(entry)

    mode = cfg.get("mode", "live")
    if mode not in ("live", "paper", "observe"):
        raise ConfigValidationError("invalid field 'config.mode': must be live, paper, or observe")

    raw_accs = cfg.get("allowed_accounts", cfg.get("accounts", []))
    if not isinstance(raw_accs, list) or not all(isinstance(a, str) and a for a in raw_accs):
        raise ConfigValidationError("invalid field 'config.allowed_accounts'")

    raw_params = cfg.get("params") or {}
    if not isinstance(raw_params, dict):
        raise ConfigValidationError("invalid field 'config.params': must be an object")

    on_start = str(cfg.get("on_start_orders", "cancel"))
    if on_start not in ("cancel", "adopt"):
        raise ConfigValidationError("invalid field 'config.on_start_orders'")
    stop_orders = str(cfg.get("stop_orders", "cancel"))
    if stop_orders not in ("cancel", "leave"):
        raise ConfigValidationError("invalid field 'config.stop_orders'")

    max_grace = cfg.get("max_disconnect_grace_ms", 10_000)
    if type(max_grace) is not int or max_grace < 0:
        raise ConfigValidationError("invalid field 'config.max_disconnect_grace_ms'")

    paper_cash = cfg.get("paper_initial_cash_e4", 1_000_000_000)
    if type(paper_cash) is not int or paper_cash <= 0 or paper_cash > MAX_PAPER_INITIAL_CASH_E4:
        raise ConfigValidationError(
            "invalid field 'config.paper_initial_cash_e4'",
            field="config.paper_initial_cash_e4",
        )

    # B7 R2 N6: accept config.env_passthrough as declared allowlist alongside env_allowlist
    passthrough_raw = cfg.get("env_passthrough") or []
    if not isinstance(passthrough_raw, list) or not all(isinstance(x, str) for x in passthrough_raw):
        raise ConfigValidationError("invalid field 'config.env_passthrough'")
    merged_allow = tuple(dict.fromkeys([*env_allowlist, *passthrough_raw]))

    return RuntimeConfig(
        sid=sid,
        gateway_url=gateway_url,
        gateway_id=gateway_id,
        managed=managed,
        config_rev=config_rev,
        entry=entry,
        mode=mode,
        accounts=tuple(raw_accs),
        params=dict(raw_params),
        on_start_orders=on_start,
        stop_orders=stop_orders,
        max_disconnect_grace_ms=max_grace,
        env_allowlist=merged_allow,
        paper_initial_cash_e4=paper_cash,
    )


def load_external_env_config(
    sid: str,
    environ: Mapping[str, str],
    *,
    state_root_override: str | None = None,
    log_dir_override: str | None = None,
) -> ExternalEnvConfig:
    """Read standalone / ``external_host`` environment variables (§9.7)."""
    url = environ.get("QGW_URL", "").strip()
    if not url:
        raise ConfigValidationError("missing required environment variable 'QGW_URL'")
    gw_id = environ.get("QGW_GATEWAY_ID", "").strip() or None
    state_root_s = state_root_override or environ.get("QGW_STATE_ROOT", "").strip() or ".qgw_state"
    log_dir_s = log_dir_override or environ.get("QGW_LOG_DIR", "").strip() or str(Path(state_root_s) / "logs")
    run_id = environ.get("QGW_RUN_ID", "").strip() or f"ext-{os.getpid()}"
    allow_raw = environ.get("QGW_ENV_ALLOWLIST", "").strip()
    allowlist = tuple(x.strip() for x in allow_raw.split(",") if x.strip())
    return ExternalEnvConfig(
        sid=sid,
        gateway_url=url,
        gateway_id=gw_id,
        state_root=Path(state_root_s),
        log_dir=Path(log_dir_s),
        run_id=run_id,
        env_allowlist=allowlist,
    )


def read_stdin_first_line(
    stream: IO[str],
    *,
    timeout_s: float = STDIN_CONFIG_TIMEOUT_S,
    max_bytes: int = MAX_STDIN_CONFIG_BYTES,
) -> tuple[str, queue.Queue[str | None], threading.Thread]:
    """Start a dedicated stdin reader thread, wait <= ``timeout_s`` for line 1, and return remaining command queue."""
    cmd_q: queue.Queue[str | None] = queue.Queue()
    first_q: queue.Queue[tuple[bool, str]] = queue.Queue(maxsize=1)

    def _reader() -> None:
        try:
            line = stream.readline(max_bytes + 16)
            if not line:
                first_q.put((False, "EOF before config line"))
                cmd_q.put(None)
                return
            first_q.put((True, line.rstrip("\r\n")))
            while True:
                nxt = stream.readline(4096)
                if not nxt:
                    cmd_q.put(None)
                    return
                cmd_q.put(nxt.rstrip("\r\n"))
        except Exception as exc:
            if first_q.empty():
                first_q.put((False, f"stdin read error: {type(exc).__name__}"))
            cmd_q.put(None)

    t = threading.Thread(target=_reader, name="qgw-stdin-reader", daemon=True)
    t.start()
    try:
        ok, payload = first_q.get(timeout=timeout_s)
    except queue.Empty:
        raise ConfigValidationError(f"timed out after {timeout_s:.1f}s waiting for stdin config") from None
    if not ok:
        raise ConfigValidationError(payload)
    return payload, cmd_q, t


def _secret_ref_fields(params_cls: type[Params]) -> set[str]:
    """Return field names of ``params_cls`` annotated with ``SecretRef`` (``SecretRefMarker``)."""
    out: set[str] = set()
    try:
        hints = get_type_hints(params_cls, include_extras=True)
    except Exception:
        hints = {}
    for fname, hint in hints.items():
        if _contains_secret_marker(hint):
            out.add(fname)
    return out


def _contains_secret_marker(tp: Any) -> bool:
    if isinstance(tp, SecretRefMarker):
        return True
    origin = get_origin(tp)
    if origin is not None:
        for arg in get_args(tp):
            if _contains_secret_marker(arg):
                return True
    meta = getattr(tp, "__metadata__", None)
    if meta:
        for m in meta:
            if isinstance(m, SecretRefMarker):
                return True
    return False


def collect_env_ref_values(
    obj: Any,
    *,
    environ: Mapping[str, str] | None = None,
) -> list[str]:
    """Recursively collect non-empty env values for all ``${ENV:VAR}`` strings BEFORE importing user code (B7-06)."""
    env = environ if environ is not None else os.environ
    found: list[str] = []

    def _walk(node: Any) -> None:
        if isinstance(node, str):
            m = ENV_REF_RE.fullmatch(node)
            if m is not None:
                val = env.get(m.group(1), "")
                if val:
                    found.append(val)
        elif isinstance(node, Mapping):
            for v in node.values():
                _walk(v)
        elif isinstance(node, (list, tuple)):
            for item in node:
                _walk(item)

    _walk(obj)
    return found


_ERR_PATH_RE = re.compile(r" - at `(?:key` in `)?\$([^`]*)`\Z")
_ERR_MISSING_RE = re.compile(r"\AObject missing required field `([^`]+)`")
_ERR_UNKNOWN_RE = re.compile(r"\AObject contains unknown field `([^`]+)`")


def _params_error(msg: str) -> ConfigValidationError:
    """Convert a msgspec error into a path-only error; the original text may quote the raw value."""
    m = _ERR_PATH_RE.search(msg)
    path = "params" + (m.group(1) if m is not None else "")
    for label, pattern in (("missing required", _ERR_MISSING_RE), ("unknown", _ERR_UNKNOWN_RE)):
        m = pattern.match(msg)
        if m is not None:
            path = f"{path}.{m.group(1)}"
            return ConfigValidationError(f"{label} parameter '{path}'", field=path)
    return ConfigValidationError(f"invalid parameter at '{path}'", field=path)


def extract_symbols(schema: Mapping[str, Any], params: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Collect security symbols from ``params`` using the ``x-qgw-widget`` markers in its JSON Schema.

    Returns ``[{"path": "symbols", "kind": "list", "values": ["600519.SH"]}]``; ``kind`` is ``single`` for
    ``Symbol`` fields. Omitted fields count with their schema default; empty ones are left out.
    """
    defs = schema.get("$defs", {})
    out: list[dict[str, Any]] = []
    seen: set[str] = set()

    def _emit(path: str, kind: str, values: list[Any]) -> None:
        syms = [v for v in values if isinstance(v, str)]
        if syms and path not in seen:
            seen.add(path)
            out.append({"path": path, "kind": kind, "values": syms})

    def _walk(node: Any, value: Any, path: str) -> None:
        if not isinstance(node, Mapping) or value is None:
            return
        widget = node.get("x-qgw-widget")
        if widget == "symbol-list" and isinstance(value, (list, tuple)):
            _emit(path, "list", list(value))
            return
        if widget == "symbol" and isinstance(value, str):
            _emit(path, "single", [value])
            return
        ref = node.get("$ref")
        if isinstance(ref, str):
            _walk(defs.get(ref.rsplit("/", 1)[-1]), value, path)
        for branch in node.get("anyOf", ()):
            _walk(branch, value, path)
        if isinstance(value, Mapping):
            props = node.get("properties", {})
            for key, sub in props.items():
                _walk(sub, value.get(key, sub.get("default")), f"{path}.{key}" if path else key)
            for key in value.keys() - props.keys():
                _walk(node.get("additionalProperties"), value[key], f"{path}.{key}" if path else str(key))
        elif isinstance(value, (list, tuple)):
            prefix = node.get("prefixItems", ())
            for idx, item in enumerate(value):
                _walk(prefix[idx] if idx < len(prefix) else node.get("items"), item, f"{path}[{idx}]")

    _walk(schema, params, "")
    return out


def params_symbols(params: Params) -> list[dict[str, Any]]:
    """Symbols used by validated ``params``, including those that come from field defaults."""
    return extract_symbols(msgspec.json.schema(type(params)), msgspec.to_builtins(params))


def previous_symbols(entry: str, raw_params: Mapping[str, Any]) -> list[dict[str, Any]] | None:
    """Symbols of an already saved config, read without validation; ``None`` when ``entry`` no longer loads."""
    try:
        return extract_symbols(msgspec.json.schema(load_strategy_class(entry).Params), raw_params)
    except (Exception, SystemExit):
        return None


def _check_symbol_lists(params: Params) -> None:
    for item in params_symbols(params):
        if item["kind"] != "list":
            continue
        path, values = f"params.{item['path']}", item["values"]
        if len(values) > MAX_SYMBOL_LIST:
            raise ConfigValidationError(f"more than {MAX_SYMBOL_LIST} symbols at '{path}'", field=path)
        first_seen: set[str] = set()
        for idx, sym in enumerate(values):
            if sym in first_seen:
                raise ConfigValidationError(f"duplicate symbol at '{path}[{idx}]'", field=f"{path}[{idx}]")
            first_seen.add(sym)


def expand_and_validate_params(
    params_cls: type[Params],
    raw_params: Mapping[str, Any],
    *,
    env_allowlist: Iterable[str] = (),
    environ: Mapping[str, str] | None = None,
    expand_secrets: bool = True,
) -> tuple[Params, list[str]]:
    """Validate Params and handle ``${ENV:VAR}`` references (§9.6).

    - Fields annotated with ``SecretRef`` MUST be ``${ENV:<VAR>}`` (plaintext fails with ``PlaintextSecretError``).
    - When ``expand_secrets=False`` (``describe`` / ``check``): validates reference syntax and ``env_allowlist``
      WITHOUT requiring the variable to be set or expanding its value!
    - When ``expand_secrets=True`` (runtime): expands ``${ENV:VAR}`` and returns expanded secret strings so the
      caller injects them into the process redactor before user strategy code executes.
    """
    check_no_plaintext_secret_key(raw_params, "params")
    allow = set(env_allowlist)
    env = environ if environ is not None else os.environ
    secret_fields = _secret_ref_fields(params_cls)
    resolved: dict[str, Any] = {}
    expanded_secrets: list[str] = []

    for k, v in raw_params.items():
        path = f"params.{k}"
        if k in secret_fields:
            if v is None:
                resolved[k] = None
                continue
            if not isinstance(v, str):
                raise PlaintextSecretError(f"field '{path}' must be an ${{ENV:VAR}} reference string", field=path)
            m = ENV_REF_RE.fullmatch(v)
            if m is None:
                raise PlaintextSecretError(f"field '{path}' must use ${{ENV:VAR}} reference, not plaintext", field=path)
            var_name = m.group(1)
            if var_name not in allow:
                raise EnvRefError(f"field '{path}' references disallowed env var '{var_name}'", field=path)
            if expand_secrets:
                if var_name not in env:
                    raise EnvRefError(f"field '{path}' references unset env var '{var_name}'", field=path)
                val = env[var_name]
                if val:
                    expanded_secrets.append(val)
                resolved[k] = val
            else:
                resolved[k] = v
        elif isinstance(v, str) and ENV_REF_RE.fullmatch(v) is not None:
            m = ENV_REF_RE.fullmatch(v)
            assert m is not None
            var_name = m.group(1)
            if var_name not in allow:
                raise EnvRefError(f"field '{path}' references disallowed env var '{var_name}'", field=path)
            if expand_secrets:
                if var_name not in env:
                    raise EnvRefError(f"field '{path}' references unset env var '{var_name}'", field=path)
                val = env[var_name]
                if val:
                    expanded_secrets.append(val)
                resolved[k] = val
            else:
                resolved[k] = v
        else:
            resolved[k] = v

    try:
        inst = msgspec.convert(resolved, type=params_cls, strict=True)
    except msgspec.ValidationError as exc:
        raise _params_error(str(exc)) from None
    _check_symbol_lists(inst)
    return inst, expanded_secrets


def load_strategy_class(entry: str) -> type[Strategy]:
    """Import and verify ``strategies.<mod>:<Class>`` subclassing ``Strategy``."""
    mod_name, cls_name = validate_entry_spec(entry)
    mod = importlib.import_module(mod_name)
    cls = getattr(mod, cls_name, None)
    if not isinstance(cls, type) or not issubclass(cls, Strategy) or cls is Strategy:
        raise ConfigValidationError(f"entry '{entry}' is not a concrete Strategy subclass", field="entry")
    return cls


def _restore_enum_order(schema: dict[str, Any], params_cls: type[Params]) -> None:
    """Put ``enum`` arrays back in declaration order; msgspec sorts them, which lists ``15m`` before ``1m``."""
    defs = schema.get("$defs", {})
    seen: set[tuple[str, Any]] = set()

    def _reorder(node: dict[str, Any], declared: list[Any]) -> None:
        values = node.get("enum")
        if isinstance(values, list) and all(v in declared for v in values):
            values.sort(key=declared.index)

    def _walk(node: Any, tp: Any) -> None:
        if not isinstance(node, dict):
            return
        if type(tp).__name__ == "TypeAliasType":  # ``type X = ...``; typing.TypeAliasType needs Python 3.12
            _walk(node, tp.__value__)
            return
        origin, args = get_origin(tp), get_args(tp)
        if origin is Annotated:
            _walk(node, args[0])
        elif origin in (Union, types.UnionType):
            # msgspec merges all Literal members of a union into a single enum.
            literals = [v for a in args if get_origin(a) is Literal for v in get_args(a)]
            for branch in node.get("anyOf", [node]):
                _reorder(branch, literals)
                for a in args:
                    if get_origin(a) is not Literal:
                        _walk(branch, a)
        elif origin is Literal:
            for branch in node.get("anyOf", [node]):
                _reorder(branch, list(args))
        elif origin is not None:
            if "additionalProperties" in node and len(args) == 2:
                _walk(node["additionalProperties"], args[1])
            elif "prefixItems" in node:
                for sub, a in zip(node["prefixItems"], args, strict=False):
                    _walk(sub, a)
            elif "items" in node and args:
                _walk(node["items"], args[0])
        elif isinstance(tp, type) and "$ref" in node:
            name = str(node["$ref"]).rsplit("/", 1)[-1]
            target = defs.get(name)
            if (name, tp) in seen or not isinstance(target, dict) or target.get("title") != tp.__name__:
                return
            seen.add((name, tp))
            if issubclass(tp, enum.Enum):
                _reorder(target, [m.value for m in tp])
            elif issubclass(tp, msgspec.Struct):
                for f in msgspec.structs.fields(tp):
                    _walk(target.get("properties", {}).get(f.encode_name), f.type)

    _walk(schema, params_cls)


def _describe_module(mod_name: str) -> dict[str, Any]:
    entries: dict[str, Any] = {}
    mod = importlib.import_module(mod_name)
    for name, obj in sorted(inspect.getmembers(mod, inspect.isclass)):
        if obj.__module__ != mod_name:
            continue
        if issubclass(obj, Strategy) and obj is not Strategy and not inspect.isabstract(obj):
            entry_id = f"{mod_name}:{name}"
            p_cls = obj.Params
            schema = msgspec.json.schema(p_cls)
            _restore_enum_order(schema, p_cls)
            sfields = sorted(_secret_ref_fields(p_cls))
            if sfields and isinstance(schema, dict):
                props = schema.get("properties")
                if not isinstance(props, dict) and "$defs" in schema:
                    defs = schema["$defs"]
                    if isinstance(defs, dict) and p_cls.__name__ in defs:
                        props = defs[p_cls.__name__].get("properties")
                if isinstance(props, dict):
                    for sf in sfields:
                        if sf in props and isinstance(props[sf], dict):
                            props[sf]["x-qgw-secret-ref"] = True
            entries[entry_id] = {
                "entry": entry_id,
                "doc": (inspect.getdoc(obj) or "").splitlines()[0] if inspect.getdoc(obj) else "",
                "secret_ref_fields": sfields,
                "two_sided_orders": bool(obj.two_sided_orders),
                "params_schema": schema,
            }
    return entries


def describe_strategies(strategies_dir: Path | str = "strategies") -> dict[str, Any]:
    """Discover all ``Strategy`` subclasses under ``strategies/`` and emit JSON Schema without expanding secrets.

    A file that cannot be loaded is reported in ``errors`` (module name -> reason) and does not hide the others.
    """
    sdir = Path(strategies_dir)
    entries: dict[str, Any] = {}
    errors: dict[str, str] = {}
    if sdir.is_dir():
        for py in sorted(sdir.glob("*.py")):
            if py.name.startswith("_"):
                continue
            mod_name = f"strategies.{py.stem}"
            try:
                entries.update(_describe_module(mod_name))
            except (Exception, SystemExit) as exc:
                first_line = next(iter(str(exc).splitlines()), "")
                errors[mod_name] = f"{type(exc).__name__}: {first_line}"[:300]
    return {"strategies": entries, "errors": errors, "strategies_dir": str(sdir.resolve())}


__all__ = [
    "ConfigValidationError",
    "ENTRY_RE",
    "ENV_REF_RE",
    "EnvRefError",
    "ExternalEnvConfig",
    "MAX_PAPER_INITIAL_CASH_E4",
    "MAX_STDIN_CONFIG_BYTES",
    "PlaintextSecretError",
    "RuntimeConfig",
    "STDIN_CONFIG_TIMEOUT_S",
    "check_no_plaintext_secret_key",
    "collect_env_ref_values",
    "describe_strategies",
    "expand_and_validate_params",
    "extract_symbols",
    "load_external_env_config",
    "load_strategy_class",
    "params_symbols",
    "parse_managed_config_json",
    "previous_symbols",
    "read_stdin_first_line",
    "runtime_config_from_dict",
    "validate_entry_spec",
]
