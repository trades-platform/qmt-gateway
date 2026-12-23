"""Unit tests for tools/verify_singlefile.py (pre-deploy check of a built single-file bundle)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from tools.package_agent import build_singlefile
from tools.verify_singlefile import main

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TOKEN = "unit_test_token_that_is_long_enough_0123456789abcdef"
OTHER_TOKEN = "X" * 43
ACCOUNTS = [
    {"broker_account_id": "8880001", "account_type": "STOCK"},
    {"broker_account_id": "8880002", "account_type": "CREDIT"},
]


def _agent_config(**overrides: Any) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        "agent_id": "htsc-01",
        "provider": "htsc",
        "gateway_url": "tcp://127.0.0.1:7101",
        "auth_token": TOKEN,
        "accounts": [dict(a) for a in ACCOUNTS],
    }
    cfg.update(overrides)
    return cfg


def _gateway_yaml(
    path: Path,
    accounts: list[dict[str, Any]] | None = None,
    *,
    endpoints: list[Any] | None = None,
    provider: str = "htsc",
    auth_token: Any = "${ENV:QGW_AGENT_HTSC01_TOKEN}",
    extra_agents: dict[str, dict[str, Any]] | None = None,
    encoding: str = "utf-8",
) -> Path:
    agents: dict[str, Any] = {"htsc-01": {"provider": provider, "auth_token": auth_token}}
    if extra_agents:
        agents.update(extra_agents)
    accts = accounts if accounts is not None else ACCOUNTS
    path.write_text(
        yaml.safe_dump(
            {
                "agents": agents,
                "accounts": {f"acct_{i}": {"agent_id": "htsc-01", **a} for i, a in enumerate(accts)},
                "agent_listen": {
                    "endpoints": endpoints
                    if endpoints is not None
                    else ["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"]
                },
            }
        ),
        encoding=encoding,
    )
    return path


def _verify(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    *,
    bundle_cfg: dict[str, Any] | None = None,
    agent_cfg: dict[str, Any] | None = None,
    gateway_accounts: list[dict[str, Any]] | None = None,
    gateway_endpoints: list[Any] | None = None,
    gateway_provider: str = "htsc",
    gateway_token: Any = "${ENV:QGW_AGENT_HTSC01_TOKEN}",
    extra_agents: dict[str, dict[str, Any]] | None = None,
    bom: bool = False,
) -> tuple[int, str]:
    """Build a bundle (leaving the placeholder config in place when bundle_cfg is None) and verify it."""
    enc = "utf-8-sig" if bom else "utf-8"
    bundle_path = tmp_path / "bundle.py"
    build_singlefile(REPO_ROOT, bundle_path, inline_config=bundle_cfg)
    if bom:
        bundle_path.write_text(bundle_path.read_text(encoding="utf-8"), encoding=enc)
    (tmp_path / "agent.json").write_text(json.dumps(agent_cfg or _agent_config()), encoding=enc)
    _gateway_yaml(
        tmp_path / "gateway.yaml",
        gateway_accounts,
        endpoints=gateway_endpoints,
        provider=gateway_provider,
        auth_token=gateway_token,
        extra_agents=extra_agents,
        encoding=enc,
    )
    argv = [
        str(bundle_path),
        "--agent-config",
        str(tmp_path / "agent.json"),
        "--gateway-config",
        str(tmp_path / "gateway.yaml"),
    ]
    rc = main(argv)
    return rc, capsys.readouterr().out


def test_verify_ok_for_bundle_built_with_inline_config(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config())

    assert rc == 0, out
    assert "RESULT      : OK" in out
    assert TOKEN not in out, "verifier must never print the auth token"
    # The advertised fingerprint is the header sha256 prefix, i.e. what the QMT boot line prints.
    header = next(ln for ln in (tmp_path / "bundle.py").read_text(encoding="utf-8").splitlines() if "# sha256: " in ln)
    assert f"bundle_sha={header.split(': ', 1)[1][:12]}" in out


def test_verify_default_paths_point_to_local_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Default CLI paths use dist/qmt_agent_singlefile.py, local/agent.json, and local/gateway.yaml."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "local").mkdir()
    build_singlefile(REPO_ROOT, tmp_path / "dist" / "qmt_agent_singlefile.py", inline_config=_agent_config())
    (tmp_path / "local" / "agent.json").write_text(json.dumps(_agent_config()), encoding="utf-8")
    _gateway_yaml(tmp_path / "local" / "gateway.yaml")

    rc = main([])
    out = capsys.readouterr().out

    assert rc == 0, out
    assert str(Path("dist/qmt_agent_singlefile.py")) in out
    assert str(Path("local/agent.json")) in out
    assert str(Path("local/gateway.yaml")) in out
    assert "RESULT      : OK" in out
    assert TOKEN not in out


def test_verify_rejects_bundle_built_without_inline_config(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """The build succeeds, but QMT would abort at init() on the placeholder token."""
    rc, out = _verify(tmp_path, capsys)

    assert rc == 1
    assert "AgentConfigError: auth_token must be at least 32 characters" in out
    assert "--inline-config" in out


def test_verify_rejects_token_mismatch_with_agent_config(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), agent_cfg=_agent_config(auth_token=OTHER_TOKEN))

    assert rc == 1
    assert "E_AUTH_FAILED" in out
    assert TOKEN not in out and OTHER_TOKEN not in out


def test_verify_rejects_account_set_mismatch_with_gateway(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Registration requires the exact physical account set the gateway assigns to the agent."""
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), gateway_accounts=ACCOUNTS[:1])

    assert rc == 1
    assert "reported account set does not match configuration" in out


def test_verify_rejects_gateway_url_nobody_listens_on(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    cfg = _agent_config(gateway_url="tcp://127.0.0.1:7999")

    rc, out = _verify(tmp_path, capsys, bundle_cfg=cfg, agent_cfg=cfg)

    assert rc == 1
    assert "tcp://127.0.0.1:7999" in out


@pytest.mark.parametrize(
    ("listen_ep", "agent_url", "fallbacks", "expect_ok"),
    [
        # Wildcard IPv4 listener matches loopback, LAN IPv4, and localhost on the same port
        ("tcp://0.0.0.0:7101", "tcp://127.0.0.1:7101", [], True),
        ("tcp://0.0.0.0:7101", "tcp://10.0.0.5:7101", [], True),
        ("tcp://0.0.0.0:7101", "tcp://localhost:7101", [], True),
        # Wildcard IPv4 must NOT match wrong port or IPv6
        ("tcp://0.0.0.0:7101", "tcp://127.0.0.1:7102", [], False),
        ("tcp://0.0.0.0:7101", "tcp://[::1]:7101", [], False),
        # Wildcard IPv6 matches IPv6 loopback, not IPv4
        ("tcp://[::]:7101", "tcp://[::1]:7101", [], True),
        ("tcp://[::]:7101", "tcp://127.0.0.1:7101", [], False),
        # Loopback listener accepts localhost but rejects LAN IP
        ("tcp://127.0.0.1:7101", "tcp://localhost:7101", [], True),
        ("tcp://127.0.0.1:7101", "tcp://10.0.0.5:7101", [], False),
        # Windows named pipe names are case-insensitive
        ("npipe://./pipe/qgw", "npipe://./pipe/QGW", [], True),
        ("npipe://./pipe/qgw", "npipe://./pipe/other", [], False),
        # Primary + fallback both validated
        ("tcp://0.0.0.0:7101", "tcp://127.0.0.1:7101", ["npipe://./pipe/QGW"], False),
    ],
)
def test_verify_endpoint_matching_wildcards_and_npipe(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    listen_ep: str,
    agent_url: str,
    fallbacks: list[str],
    expect_ok: bool,
) -> None:
    cfg = _agent_config(gateway_url=agent_url, gateway_fallback_urls=fallbacks)
    rc, out = _verify(tmp_path, capsys, bundle_cfg=cfg, agent_cfg=cfg, gateway_endpoints=[listen_ep])

    assert (rc == 0) is expect_ok, out


def test_verify_endpoint_matching_multi_listener_with_fallback(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg = _agent_config(gateway_url="tcp://127.0.0.1:7101", gateway_fallback_urls=["npipe://./pipe/QGW"])
    rc, out = _verify(
        tmp_path,
        capsys,
        bundle_cfg=cfg,
        agent_cfg=cfg,
        gateway_endpoints=["tcp://0.0.0.0:7101", "npipe://./pipe/qgw"],
    )

    assert rc == 0, out


def test_verify_reports_invalid_gateway_endpoint_without_crashing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rc, out = _verify(
        tmp_path,
        capsys,
        bundle_cfg=_agent_config(),
        gateway_endpoints=["zmq+tcp://127.0.0.1:7101", "tcp://127.0.0.1:7101"],
    )

    assert rc == 1
    assert "invalid agent_listen.endpoints[0]" in out
    assert "zmq" in out


def test_verify_checks_gateway_provider_and_account_schema(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # Provider mismatch -> FAIL
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), gateway_provider="gtja")
    assert rc == 1
    assert "provider mismatch" in out

    # Lowercase account_type in gateway.yaml -> explicit FAIL (strict uppercase STOCK/CREDIT)
    bad_case = [
        {"broker_account_id": "8880001", "account_type": "stock"},
        {"broker_account_id": "8880002", "account_type": "CREDIT"},
    ]
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), gateway_accounts=bad_case)
    assert rc == 1
    assert "must be uppercase 'STOCK' or 'CREDIT'" in out

    # Unquoted numeric broker_account_id in gateway.yaml -> explicit FAIL (msgspec strict rejects int)
    int_baid = [
        {"broker_account_id": 8880001, "account_type": "STOCK"},
        {"broker_account_id": "8880002", "account_type": "CREDIT"},
    ]
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), gateway_accounts=int_baid)
    assert rc == 1
    assert "broker_account_id must be a non-empty string" in out


def test_verify_checks_gateway_auth_token_without_leaking_secrets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Literal token mismatch in gateway.yaml -> FAIL, zero token leak
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), gateway_token=OTHER_TOKEN)
    assert rc == 1
    assert "E_AUTH_FAILED" in out
    assert TOKEN not in out and OTHER_TOKEN not in out

    # Literal token too short -> FAIL, zero token leak
    short_tok = "short_secret_token"
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), gateway_token=short_tok)
    assert rc == 1
    assert ">= 32 chars" in out
    assert short_tok not in out and TOKEN not in out

    # Duplicate literal token across agents -> FAIL, zero token leak
    rc, out = _verify(
        tmp_path,
        capsys,
        bundle_cfg=_agent_config(),
        gateway_token=TOKEN,
        extra_agents={"htsc-02": {"provider": "htsc", "auth_token": TOKEN}},
    )
    assert rc == 1
    assert "duplicate auth_token" in out
    assert TOKEN not in out

    # Env var set in current shell: mismatch fails, exact match passes, never prints value
    monkeypatch.setenv("QGW_AGENT_HTSC01_TOKEN", OTHER_TOKEN)
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config())
    assert rc == 1
    assert "E_AUTH_FAILED" in out
    assert TOKEN not in out and OTHER_TOKEN not in out

    monkeypatch.setenv("QGW_AGENT_HTSC01_TOKEN", TOKEN)
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config())
    assert rc == 0, out
    assert TOKEN not in out


def test_verify_gateway_db_overlay_and_hint(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    import shutil
    from qmt_gateway.storage.db import Database, UnitOfWork
    from qmt_gateway.storage.migrate import migrate
    from qmt_gateway.storage.repos import GatewayRepo

    extra_accounts = ACCOUNTS + [{"broker_account_id": "8880009", "account_type": "STOCK"}]
    cfg = _agent_config(accounts=extra_accounts)
    bundle_path = tmp_path / "bundle.py"
    build_singlefile(REPO_ROOT, bundle_path, inline_config=cfg)
    (tmp_path / "agent.json").write_text(json.dumps(cfg), encoding="utf-8")
    _gateway_yaml(tmp_path / "gateway.yaml", ACCOUNTS)

    # Without --gateway-db -> FAIL with explicit --gateway-db hint
    rc = main(
        [
            str(bundle_path),
            "--agent-config",
            str(tmp_path / "agent.json"),
            "--gateway-config",
            str(tmp_path / "gateway.yaml"),
        ]
    )
    out = capsys.readouterr().out
    assert rc == 1
    assert "--gateway-db" in out

    # With v1 DB (user_version < 2) -> treated as empty overlay -> still FAIL
    v1_db = tmp_path / "v1.db"
    shutil.copy2(REPO_ROOT / "tests" / "fixtures" / "db" / "gateway_v1.db", v1_db)
    rc_v1 = main(
        [
            str(bundle_path),
            "--agent-config",
            str(tmp_path / "agent.json"),
            "--gateway-config",
            str(tmp_path / "gateway.yaml"),
            "--gateway-db",
            str(v1_db),
        ]
    )
    out_v1 = capsys.readouterr().out
    assert rc_v1 == 1
    assert "no account_mappings table" in out_v1

    # With v2 DB containing ACTIVE overlay row for 8880009 -> PASS
    v2_db = tmp_path / "v2.db"
    db = Database(v2_db)
    try:
        migrate(db, node_id="1")
        repo = GatewayRepo(db)
        with UnitOfWork(db) as uow:
            repo.insert_account_mapping(
                uow,
                account_id="htsc_stock_09",
                agent_id="htsc-01",
                broker_account_id="8880009",
                account_type="STOCK",
                direct_repay_symbol="",
                discovery_id=None,
                actor="web:workbench:ops",
                now_us=1_000_000,
            )
    finally:
        db.close()

    rc_v2 = main(
        [
            str(bundle_path),
            "--agent-config",
            str(tmp_path / "agent.json"),
            "--gateway-config",
            str(tmp_path / "gateway.yaml"),
            "--gateway-db",
            str(v2_db),
        ]
    )
    out_v2 = capsys.readouterr().out
    assert rc_v2 == 0, out_v2
    assert "overlay accounts.htsc_stock_09" in out_v2


def test_verify_handles_utf8_bom_and_malformed_configs_safely(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # UTF-8 BOM across bundle, agent.json, and gateway.yaml succeeds cleanly
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config(), bom=True)
    assert rc == 0, out
    assert "RESULT      : OK" in out
    assert TOKEN not in out

    # Malformed gateway.yaml carrying a secret token fails cleanly without echoing the token
    bundle_path = tmp_path / "bundle.py"
    (tmp_path / "gateway.yaml").write_text(f"agents: [\n  auth_token: {OTHER_TOKEN}\n", encoding="utf-8")
    rc = main(
        [
            str(bundle_path),
            "--agent-config",
            str(tmp_path / "agent.json"),
            "--gateway-config",
            str(tmp_path / "gateway.yaml"),
        ]
    )
    out = capsys.readouterr().out
    assert rc == 1
    assert "not valid YAML" in out
    assert OTHER_TOKEN not in out and TOKEN not in out


def test_verify_notes_bundle_built_from_other_sources(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc, out = _verify(tmp_path, capsys, bundle_cfg=_agent_config())
    assert rc == 0, out
    assert "[NOTE]" not in out

    # A different fingerprint than a rebuild of the current checkout means other sources: flagged, not fatal.
    bundle = tmp_path / "bundle.py"
    bundle.write_text(bundle.read_text(encoding="utf-8").replace("# sha256: ", "# sha256: 0", 1), encoding="utf-8")
    argv = [
        str(bundle),
        "--agent-config",
        str(tmp_path / "agent.json"),
        "--gateway-config",
        str(tmp_path / "gateway.yaml"),
    ]
    rc, out = main(argv), capsys.readouterr().out

    assert rc == 0, out
    assert "[NOTE]" in out
