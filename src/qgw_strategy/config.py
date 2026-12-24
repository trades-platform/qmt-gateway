"""Strategy runtime config loading, ``${ENV:...}`` ref-only validation, and entry inspection (R§4.2, §9.6–§9.7).

Depends ONLY on ``qgw_strategy.api`` + stdlib + ``msgspec``.
Never echoes secret values in validation errors; never expands env secrets during ``describe`` / ``check``.
"""

from __future__ import annotations

import importlib
import inspect
import json
import os
import queue
import re
import threading
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, get_args, get_origin, get_type_hints

import msgspec

from qgw_strategy.api import Params, SecretRefMarker, Strategy, StrategyMode

MAX_STDIN_CONFIG_BYTES = 256 * 1024  # 256 KiB (§9.7)
STDIN_CONFIG_TIMEOUT_S = 10.0

ENTRY_RE = re.compile(r"^strategies\.[A-Za-z_][A-Za-z0-9_.]*:[A-Za-z_][A-Za-z0-9_]*$")
ENV_REF_RE = re.compile(r"^\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}$")


class ConfigValidationError(ValueError):
    """Configuration or Params validation error (message contains ONLY field path, never raw values)."""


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
    execution: dict[str, Any] | None = None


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
                raise PlaintextSecretError(f"forbidden plaintext secret field at '{child}'")
            check_no_plaintext_secret_key(v, child)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            check_no_plaintext_secret_key(item, f"{path}[{idx}]")


def validate_entry_spec(entry: str) -> tuple[str, str]:
    """Validate ``strategies.<module>:<Class>`` entry point (§9.6)."""
    if not isinstance(entry, str) or ENTRY_RE.fullmatch(entry) is None:
        raise ConfigValidationError("invalid field 'entry': must match strategies.<module>:<Class>")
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
    if type(paper_cash) is not int or paper_cash <= 0:
        raise ConfigValidationError("invalid field 'config.paper_initial_cash_e4'")

    # B7 R2 N6: accept config.env_passthrough as declared allowlist alongside env_allowlist
    passthrough_raw = cfg.get("env_passthrough") or []
    if not isinstance(passthrough_raw, list) or not all(isinstance(x, str) for x in passthrough_raw):
        raise ConfigValidationError("invalid field 'config.env_passthrough'")
    merged_allow = tuple(dict.fromkeys([*env_allowlist, *passthrough_raw]))

    raw_exec = cfg.get("execution")
    if raw_exec is not None and not isinstance(raw_exec, dict):
        raise ConfigValidationError("invalid field 'config.execution': must be an object")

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
        execution=dict(raw_exec) if raw_exec is not None else None,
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
                raise PlaintextSecretError(f"field '{path}' must be an ${{ENV:VAR}} reference string")
            m = ENV_REF_RE.fullmatch(v)
            if m is None:
                raise PlaintextSecretError(f"field '{path}' must use ${{ENV:VAR}} reference, not plaintext")
            var_name = m.group(1)
            if var_name not in allow:
                raise EnvRefError(f"field '{path}' references disallowed env var '{var_name}'")
            if expand_secrets:
                if var_name not in env:
                    raise EnvRefError(f"field '{path}' references unset env var '{var_name}'")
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
                raise EnvRefError(f"field '{path}' references disallowed env var '{var_name}'")
            if expand_secrets:
                if var_name not in env:
                    raise EnvRefError(f"field '{path}' references unset env var '{var_name}'")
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
        # Never echo raw values: extract field path only.
        msg = str(exc)
        field_part = msg.split(" - at `", 1)[1].rstrip("`") if " - at `" in msg else "params"
        raise ConfigValidationError(f"invalid parameter at '{field_part}'") from None
    return inst, expanded_secrets


def load_strategy_class(entry: str) -> type[Strategy]:
    """Import and verify ``strategies.<mod>:<Class>`` subclassing ``Strategy``."""
    mod_name, cls_name = validate_entry_spec(entry)
    mod = importlib.import_module(mod_name)
    cls = getattr(mod, cls_name, None)
    if not isinstance(cls, type) or not issubclass(cls, Strategy) or cls is Strategy:
        raise ConfigValidationError(f"entry '{entry}' is not a concrete Strategy subclass")
    return cls


def describe_strategies(strategies_dir: Path | str = "strategies") -> dict[str, Any]:
    """Discover all ``Strategy`` subclasses under ``strategies/`` and emit JSON Schema without expanding secrets."""
    sdir = Path(strategies_dir)
    entries: dict[str, Any] = {}
    if sdir.is_dir():
        for py in sorted(sdir.glob("*.py")):
            if py.name.startswith("_"):
                continue
            mod_name = f"strategies.{py.stem}"
            mod = importlib.import_module(mod_name)
            for name, obj in sorted(inspect.getmembers(mod, inspect.isclass)):
                if obj.__module__ != mod_name:
                    continue
                if issubclass(obj, Strategy) and obj is not Strategy and not inspect.isabstract(obj):
                    entry_id = f"{mod_name}:{name}"
                    p_cls = obj.Params
                    schema = msgspec.json.schema(p_cls)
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
                        "params_schema": schema,
                    }
    return {"strategies": entries}


__all__ = [
    "ConfigValidationError",
    "ENTRY_RE",
    "ENV_REF_RE",
    "EnvRefError",
    "ExternalEnvConfig",
    "MAX_STDIN_CONFIG_BYTES",
    "PlaintextSecretError",
    "RuntimeConfig",
    "STDIN_CONFIG_TIMEOUT_S",
    "check_no_plaintext_secret_key",
    "collect_env_ref_values",
    "describe_strategies",
    "expand_and_validate_params",
    "load_external_env_config",
    "load_strategy_class",
    "parse_managed_config_json",
    "read_stdin_first_line",
    "runtime_config_from_dict",
    "validate_entry_spec",
]
