#!/usr/bin/env python3
"""Pre-deploy check for a single-file agent bundle built by tools/package_agent.py.

A bundle built without ``--inline-config`` still builds "successfully", but keeps the placeholder
config from qmt_agent/entry_template.py and is only rejected inside QMT, at ``init()``. This tool
applies the agent's own validator plus the gateway's registration rules before anything is deployed,
so a bad bundle fails here instead of in the strategy editor.

Static only: the bundle is parsed, never executed, and no auth token is ever printed.
"""

from __future__ import annotations

import argparse
import ast
import hmac
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))  # qmt_agent is a top-level package and is not pip-installed

from qmt_agent.compat import parse_gateway_endpoint  # noqa: E402
from qmt_agent.config import AgentConfig, AgentConfigError  # noqa: E402

# (status, message); status is PASS / FAIL / SKIP / NOTE
Check = tuple[str, str]
ParsedEndpoint = tuple[str, str, int, str | None]

_ENV_PATTERN = re.compile(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")
_PROVIDER_RE = re.compile(r"^[a-z0-9_]{1,16}$")  # mirrors src/qmt_gateway/domain/accounts.py


def _assigned(src: str, name: str) -> ast.Assign | None:
    """The single top-level ``name = <literal>`` assignment, or None when absent or ambiguous."""
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return None
    hits = [
        node
        for node in tree.body
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in node.targets)
    ]
    return hits[0] if len(hits) == 1 else None


def _header(src: str, key: str) -> str:
    m = re.search(r"^# %s: (\S+)$" % re.escape(key), src, re.MULTILINE)
    return m.group(1) if m else "?"


def _parse_endpoint(url: Any) -> ParsedEndpoint:
    """Parse a southbound gateway URL via qmt_agent.compat.parse_gateway_endpoint."""
    if not isinstance(url, str) or not url.strip():
        raise ValueError("endpoint must be a non-empty string")
    scheme, host, port, pipe_name = parse_gateway_endpoint(url.strip())
    return (scheme, host, int(port), pipe_name)


def _parse_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        return None


def _endpoint_matches(listener: ParsedEndpoint, candidate: ParsedEndpoint) -> bool:
    """Return True if a gateway listener endpoint can accept connections to an agent candidate URL."""
    l_scheme, l_host, l_port, l_pipe = listener
    c_scheme, c_host, c_port, c_pipe = candidate
    if l_scheme != c_scheme:
        return False
    if l_scheme == "npipe":
        return bool(l_pipe) and bool(c_pipe) and l_pipe.casefold() == c_pipe.casefold()
    if l_port != c_port:
        return False

    l_norm = l_host.lower()
    c_norm = c_host.lower()
    l_ip = _parse_ip(l_norm)
    c_ip = _parse_ip(c_norm)

    if l_ip is not None and c_ip is not None:
        if l_ip.version != c_ip.version:
            return False
        return l_ip.is_unspecified or l_ip == c_ip

    if l_norm == c_norm:
        return True
    if l_ip is not None and l_ip.is_unspecified:
        return True
    if l_norm == "localhost" and c_ip is not None and c_ip.is_loopback:
        return True
    if c_norm == "localhost" and l_ip is not None and l_ip.is_loopback:
        return True
    return False


def _resolve_gateway_token(raw_token: Any) -> tuple[str | None, list[str]]:
    """Expand ${ENV:VAR} references if all vars are present; returns (resolved_or_None, missing_var_names)."""
    if not isinstance(raw_token, str):
        return None, []
    refs = _ENV_PATTERN.findall(raw_token)
    if not refs:
        return raw_token, []
    missing = [name for name in refs if name not in os.environ]
    if missing:
        return None, missing
    resolved = _ENV_PATTERN.sub(lambda m: os.environ[m.group(1)], raw_token)
    return resolved, []


def _check_gateway_agent(cfg: AgentConfig, gw: dict[str, Any], gateway_yaml: Path) -> list[Check]:
    """Validate agents.<agent_id> presence, provider, and auth_token without ever printing token values."""
    agents_map = gw.get("agents")
    if agents_map is None:
        agents_map = {}
    if not isinstance(agents_map, dict):
        return [("FAIL", f"{gateway_yaml}: 'agents' must be a YAML mapping")]

    agent = agents_map.get(cfg.agent_id)
    if agent is None:
        return [("FAIL", f"{gateway_yaml} has no agents.{cfg.agent_id} entry -> E_FORBIDDEN at register")]
    if not isinstance(agent, dict):
        return [("FAIL", f"{gateway_yaml}: agents.{cfg.agent_id} must be a YAML mapping")]

    checks: list[Check] = []
    gw_provider = agent.get("provider")
    if not isinstance(gw_provider, str) or not _PROVIDER_RE.match(gw_provider):
        checks.append(
            (
                "FAIL",
                f"{gateway_yaml}: agents.{cfg.agent_id}.provider is invalid ({gw_provider!r}); "
                "must match ^[a-z0-9_]{1,16}$",
            )
        )
    elif gw_provider != cfg.provider:
        checks.append(
            (
                "FAIL",
                f"provider mismatch for {cfg.agent_id}: bundle {cfg.provider!r} vs gateway "
                f"{gw_provider!r} -> E_FORBIDDEN at register",
            )
        )
    else:
        checks.append(("PASS", f"agent {cfg.agent_id} (provider={cfg.provider}) is configured in {gateway_yaml}"))

    raw_token = agent.get("auth_token")
    if not isinstance(raw_token, str) or not raw_token:
        checks.append(("FAIL", f"{gateway_yaml}: agents.{cfg.agent_id}.auth_token is missing or empty"))
        return checks

    resolved, missing_env = _resolve_gateway_token(raw_token)
    if missing_env:
        refs_str = ", ".join(f"${{ENV:{n}}}" for n in missing_env)
        checks.append(
            (
                "PASS",
                f"agents.{cfg.agent_id}.auth_token references {refs_str} "
                "(not set in current shell; expanded at gateway startup)",
            )
        )
    else:
        assert resolved is not None
        source = "expanded from env" if _ENV_PATTERN.search(raw_token) else f"in {gateway_yaml}"
        if len(resolved) < 32:
            checks.append(
                (
                    "FAIL",
                    f"agents.{cfg.agent_id}.auth_token ({source}) must be >= 32 chars (gateway rejects at startup)",
                )
            )
        elif not hmac.compare_digest(resolved, cfg.auth_token):
            checks.append(
                (
                    "FAIL",
                    f"agents.{cfg.agent_id}.auth_token ({source}) differs from bundle INLINE_CONFIG -> E_AUTH_FAILED",
                )
            )
        else:
            checks.append(("PASS", f"agents.{cfg.agent_id}.auth_token ({source}) matches bundle INLINE_CONFIG"))

        for other_id, other_ag in agents_map.items():
            if other_id == cfg.agent_id or not isinstance(other_ag, dict):
                continue
            other_resolved, other_missing = _resolve_gateway_token(other_ag.get("auth_token"))
            if not other_missing and other_resolved and hmac.compare_digest(other_resolved, resolved):
                checks.append(
                    (
                        "FAIL",
                        f"duplicate auth_token in {gateway_yaml} between agents.{cfg.agent_id} and agents.{other_id} "
                        "(gateway rejects at startup)",
                    )
                )
                break

    return checks


def _read_gateway_db_overlay(
    gateway_db: Path,
    agent_id: str,
) -> tuple[list[tuple[str, str, str]], list[Check]]:
    """Read ACTIVE overlay account_mappings for ``agent_id`` from gateway.db (stdlib sqlite3, read-only)."""
    if not gateway_db.is_file():
        return [], [("FAIL", f"{gateway_db} not found (--gateway-db)")]
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"{gateway_db.resolve().as_uri()}?mode=ro", uri=True, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        ver_row = conn.execute("PRAGMA user_version").fetchone()
        if ver_row is None or int(ver_row[0]) < 2:
            return [], [("PASS", f"{gateway_db} schema user_version < 2 (no overlay rows)")]
        tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='account_mappings'"
        ).fetchone()
        if tbl is None:
            return [], []
        rows = conn.execute(
            "SELECT account_id, broker_account_id, account_type FROM account_mappings "
            "WHERE state = 'ACTIVE' AND agent_id = ? ORDER BY account_id ASC",
            (agent_id,),
        ).fetchall()
        return [(str(r["account_id"]), str(r["broker_account_id"]), str(r["account_type"])) for r in rows], []
    except sqlite3.Error as exc:
        return [], [("FAIL", f"cannot read overlay from {gateway_db}: {exc}")]
    finally:
        if conn is not None:
            conn.close()


def _check_gateway_accounts(
    cfg: AgentConfig,
    gw: dict[str, Any],
    gateway_yaml: Path,
    gateway_db: Path | None = None,
) -> list[Check]:
    """Validate accounts assigned to cfg.agent_id against gateway config (+ optional DB overlay) and register rules."""
    accounts_map = gw.get("accounts")
    if accounts_map is None:
        accounts_map = {}
    if not isinstance(accounts_map, dict):
        return [("FAIL", f"{gateway_yaml}: 'accounts' must be a YAML mapping")]

    checks: list[Check] = []
    expected: set[tuple[str, str]] = set()
    yaml_by_id: dict[str, tuple[str, str]] = {}
    seen_baids: dict[str, str] = {}
    schema_failed = False

    for acc_id, entry in accounts_map.items():
        if not isinstance(entry, dict):
            checks.append(("FAIL", f"{gateway_yaml}: accounts.{acc_id} must be a YAML mapping"))
            schema_failed = True
            continue
        if entry.get("agent_id") != cfg.agent_id:
            continue

        baid = entry.get("broker_account_id")
        if not isinstance(baid, str) or not baid.strip():
            checks.append(
                (
                    "FAIL",
                    f"{gateway_yaml}: accounts.{acc_id}.broker_account_id must be a non-empty string "
                    f"(got {type(baid).__name__}; quote numeric IDs in YAML)",
                )
            )
            schema_failed = True
            continue

        atype = entry.get("account_type")
        if not isinstance(atype, str) or atype not in ("STOCK", "CREDIT"):
            checks.append(
                (
                    "FAIL",
                    f"{gateway_yaml}: accounts.{acc_id}.account_type must be uppercase 'STOCK' or 'CREDIT' "
                    f"(got {atype!r})",
                )
            )
            schema_failed = True
            continue

        prev = seen_baids.get(baid)
        if prev is not None:
            checks.append(
                (
                    "FAIL",
                    f"{gateway_yaml}: accounts.{acc_id} duplicates broker_account_id already used by "
                    f"accounts.{prev} inside agent {cfg.agent_id}",
                )
            )
            schema_failed = True
        else:
            seen_baids[baid] = str(acc_id)
        expected.add((baid, atype))
        yaml_by_id[str(acc_id)] = (baid, atype)

    if gateway_db is not None:
        overlay_rows, ov_checks = _read_gateway_db_overlay(gateway_db, cfg.agent_id)
        checks.extend(ov_checks)
        for acc_id, baid, atype in overlay_rows:
            if acc_id in yaml_by_id and yaml_by_id[acc_id] == (baid, atype):
                continue
            prev = seen_baids.get(baid)
            if prev is not None and prev != acc_id:
                checks.append(
                    (
                        "FAIL",
                        f"{gateway_db}: overlay accounts.{acc_id} conflicts with accounts.{prev} "
                        f"inside agent {cfg.agent_id}",
                    )
                )
                schema_failed = True
                continue
            seen_baids[baid] = acc_id
            expected.add((baid, atype))
            checks.append(("PASS", f"overlay accounts.{acc_id} ({atype}) merged from {gateway_db}"))

    reported = {(a["broker_account_id"], a["account_type"]) for a in cfg.accounts}
    if not schema_failed and reported == expected:
        src_desc = f"{gateway_yaml} + {gateway_db}" if gateway_db is not None else str(gateway_yaml)
        checks.append(
            ("PASS", f"account set equals the {len(expected)} account(s) {src_desc} assigns to {cfg.agent_id}")
        )
    elif reported != expected:
        unexpected_cnt = len(reported - expected)
        hint = (
            " (if these accounts were approved in Workbench, pass --gateway-db <gateway.db>)"
            if gateway_db is None and unexpected_cnt > 0
            else ""
        )
        checks.append(
            (
                "FAIL",
                f"account set differs for {cfg.agent_id}: bundle reports {len(reported)}, gateway expects "
                f"{len(expected)} ({len(expected - reported)} missing, {unexpected_cnt} unexpected) "
                f"-> E_FORBIDDEN 'reported account set does not match configuration'{hint}",
            )
        )
    return checks


def _check_gateway_endpoints(cfg: AgentConfig, gw: dict[str, Any], gateway_yaml: Path) -> list[Check]:
    """Validate that agent_listen.endpoints in gateway.yaml cover every gateway candidate URL."""
    agent_listen = gw.get("agent_listen")
    if agent_listen is None:
        agent_listen = {}
    if not isinstance(agent_listen, dict):
        return [("FAIL", f"{gateway_yaml}: 'agent_listen' must be a YAML mapping")]

    raw_endpoints = agent_listen.get("endpoints")
    if not isinstance(raw_endpoints, list) or not raw_endpoints:
        return [("FAIL", f"{gateway_yaml}: agent_listen.endpoints must be a non-empty list")]

    checks: list[Check] = []
    listening: list[ParsedEndpoint] = []
    for idx, url in enumerate(raw_endpoints):
        try:
            listening.append(_parse_endpoint(url))
        except ValueError as exc:
            checks.append(("FAIL", f"{gateway_yaml}: invalid agent_listen.endpoints[{idx}]: {exc}"))

    not_listening = [
        cand[0]
        for cand in cfg.gateway_candidates
        if not any(_endpoint_matches(ep, cand[1:]) for ep in listening)
    ]
    if not_listening:
        checks.append(
            ("FAIL", f"{gateway_yaml} does not listen on {', '.join(not_listening)} -> the agent can never connect")
        )
    elif not checks:
        checks.append(("PASS", "gateway listens on every gateway URL the agent may use"))
    return checks


def _gateway_checks(cfg: AgentConfig, gateway_yaml: Path, gateway_db: Path | None = None) -> list[Check]:
    """Replay the admission rules the gateway applies when the agent registers (core/agent_manager.py)."""
    if not gateway_yaml.is_file():
        return [("SKIP", f"{gateway_yaml} not found; skipped gateway-side checks")]
    try:
        import yaml
    except ModuleNotFoundError:
        return [("SKIP", "PyYAML is not installed; skipped gateway-side checks")]

    try:
        gw = yaml.safe_load(gateway_yaml.read_text(encoding="utf-8-sig"))
    except OSError as exc:
        return [("FAIL", f"cannot read {gateway_yaml}: {exc.strerror or exc}")]
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        loc = f" (line {mark.line + 1}, col {mark.column + 1})" if mark is not None else ""
        problem = getattr(exc, "problem", None) or "syntax error"
        return [("FAIL", f"{gateway_yaml} is not valid YAML: {problem}{loc}")]

    if gw is None:
        gw = {}
    if not isinstance(gw, dict):
        return [("FAIL", f"{gateway_yaml} must be a YAML mapping")]

    checks: list[Check] = []
    checks.extend(_check_gateway_agent(cfg, gw, gateway_yaml))
    checks.extend(_check_gateway_accounts(cfg, gw, gateway_yaml, gateway_db=gateway_db))
    checks.extend(_check_gateway_endpoints(cfg, gw, gateway_yaml))
    return checks


def _source_config_checks(raw: dict[str, Any], agent_json: Path) -> list[Check]:
    """INLINE_CONFIG must match local/agent.json verbatim: both gateway token env and bundle derive from it."""
    if not agent_json.is_file():
        return [("SKIP", f"{agent_json} not found; skipped comparison against the source config")]
    try:
        wanted = json.loads(agent_json.read_text(encoding="utf-8-sig"))
    except OSError as exc:
        return [("FAIL", f"cannot read {agent_json}: {exc.strerror or exc}")]
    except json.JSONDecodeError as exc:
        return [("FAIL", f"{agent_json} is not valid JSON: {exc.msg} (line {exc.lineno}, col {exc.colno})")]

    if not isinstance(wanted, dict):
        return [("FAIL", f"{agent_json} is not a JSON object")]
    differing = sorted(k for k in set(raw) | set(wanted) if raw.get(k) != wanted.get(k))
    if not differing:
        return [("PASS", f"INLINE_CONFIG is identical to {agent_json}")]
    return [
        (
            "FAIL",
            f"INLINE_CONFIG[{key!r}] differs from {agent_json}"
            + (" (agent and gateway tokens would differ -> E_AUTH_FAILED)" if key == "auth_token" else ""),
        )
        for key in differing
    ]


def _drift(bundle_sha: str) -> Check:
    """Compare the bundle's fingerprint with a rebuild from the current checkout (same sha <=> same sources)."""
    spec = importlib.util.spec_from_file_location("package_agent", REPO_ROOT / "tools" / "package_agent.py")
    if spec is None or spec.loader is None:
        return ("SKIP", "tools/package_agent.py not loadable; skipped checkout comparison")
    builder = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(builder)
    with tempfile.TemporaryDirectory() as tmp:
        fresh = Path(builder.build_singlefile(REPO_ROOT, Path(tmp) / "bundle.py")).read_text(encoding="utf-8")
    fresh_sha = _header(fresh, "sha256")
    if fresh_sha == bundle_sha:
        return ("PASS", "bundle was built from the current qmt_agent/ checkout")
    return (
        "NOTE",
        f"bundle was built from other sources: rebuilding the current checkout gives bundle_sha={fresh_sha[:12]}. "
        "Confirm this is the version you intend to deploy.",
    )


def _describe(cfg: AgentConfig, raw: dict[str, Any]) -> str:
    types = sorted({a["account_type"] for a in cfg.accounts})
    counts = ", ".join(f"{sum(a['account_type'] == t for a in cfg.accounts)} {t}" for t in types)
    token = raw.get("auth_token")
    return (
        f"agent_id={cfg.agent_id} dispatch_mode={cfg.dispatch_mode} resident_driver={cfg.resident_driver} "
        f"gateway_url={' -> '.join(c[0] for c in cfg.gateway_candidates)} accounts=({counts}) "
        f"auth_token_len={len(token) if isinstance(token, str) else 'n/a'}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify a built single-file agent bundle before deploying it to QMT.")
    parser.add_argument(
        "bundle",
        nargs="?",
        default="dist/qmt_agent_singlefile.py",
        help="bundle to check (default: %(default)s)",
    )
    parser.add_argument(
        "--agent-config",
        default="local/agent.json",
        help="agent.json the bundle is expected to embed verbatim (default: %(default)s)",
    )
    parser.add_argument(
        "--gateway-config",
        default="local/gateway.yaml",
        help="gateway YAML the agent will register with (default: %(default)s)",
    )
    parser.add_argument(
        "--gateway-db",
        default=None,
        help="optional gateway.db path to include ACTIVE Workbench overlay account_mappings (read-only)",
    )
    args = parser.parse_args(argv)

    bundle = Path(args.bundle)
    if not bundle.is_file():
        print(f"[FAIL] bundle not found: {bundle} (build it with tools/package_agent.py --single-file)")
        return 1
    src = bundle.read_text(encoding="utf-8-sig")
    bundle_sha = _header(src, "sha256")
    print(f"bundle      : {bundle} ({bundle.stat().st_size} bytes)")
    print(f"fingerprint : bundle_sha={bundle_sha[:12]} version={_header(src, 'version')}")

    checks: list[Check] = []
    assign = _assigned(src, "INLINE_CONFIG")
    raw = None
    if assign is None:
        checks.append(("FAIL", "bundle is not valid Python or lacks exactly one top-level INLINE_CONFIG assignment"))
    else:
        try:
            raw = ast.literal_eval(assign.value)
        except (ValueError, TypeError):
            pass
        if not isinstance(raw, dict):
            checks.append(("FAIL", "INLINE_CONFIG is not a plain dict literal"))
            raw = None

    cfg = None
    if raw is not None:
        try:
            cfg = AgentConfig(raw)
            checks.append(
                ("PASS", "INLINE_CONFIG passes qmt_agent.config.AgentConfig (the validator QMT runs at init())")
            )
        except AgentConfigError as exc:
            hint = (
                " -- the bundle still carries the placeholder config; rebuild with --inline-config <agent.json>"
                if "auth_token" in str(exc)
                else ""
            )
            checks.append(("FAIL", f"QMT would abort at init() with: AgentConfigError: {exc}{hint}"))

        if cfg is not None:
            if cfg.ignored_keys:
                checks.append(
                    ("NOTE", f"INLINE_CONFIG contains deprecated ignored key(s): {', '.join(cfg.ignored_keys)}")
                )
            checks.extend(_source_config_checks(raw, Path(args.agent_config)))
            gw_db = Path(args.gateway_db) if args.gateway_db else None
            checks.extend(_gateway_checks(cfg, Path(args.gateway_config), gateway_db=gw_db))

    if bundle_sha != "?":
        checks.append(_drift(bundle_sha))

    print(f"config      : {_describe(cfg, raw)}" if cfg is not None else "config      : (not usable)")
    for status, message in checks:
        print(f"[{status}] {message}")

    failed = sum(status == "FAIL" for status, _ in checks)
    if failed:
        print(f"RESULT      : FAIL - {failed} problem(s); fix them before deploying")
        return 1
    print("RESULT      : OK - safe to deploy")
    print(f"next step   : rerun the strategy in QMT; its boot line must then show bundle_sha={bundle_sha[:12]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
