"""Component & persistence tests for Issue #40 (declared account discovery, overlay, provenance, D11/D12/N3/S7)."""

from __future__ import annotations

import asyncio
import io
from pathlib import Path
import shutil
import sqlite3
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import (
    AccountProvenance,
    OverlayAccount,
    load_config_text,
    load_config_with_provenance,
    merge_account_overlay,
    parse_config_text,
)
from qmt_gateway.constants import (
    E_CONFLICT,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_SAFE_MODE,
    MSG_AUTH_FAIL,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
)
from qmt_gateway.core.account_discovery import MAX_DISCOVERED_PER_AGENT
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.discovery import (
    ApproveDiscoveredCmd,
    DiscoveryDecisionCmd,
    ModifyMappingCmd,
    RevokeMappingCmd,
)
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import SCHEMA_VERSION, migrate, read_schema_sql
from qmt_gateway.storage.overlay import read_account_overlay
from qmt_gateway.storage.repos import GatewayRepo, check_seq_guard
from tests.helpers.scripted_agent import ScriptedAgent, reg_payload
from tools import account_mappings as cli_mappings

REPO_ROOT = Path(__file__).resolve().parents[2]
V1_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "db" / "gateway_v1.db"

TOK1 = "acd_agent_htsc01_token_at_least_32_characters_01"
TOK2 = "acd_agent_htsc02_token_at_least_32_characters_02"
STRAT_SECRET = "Acd-Strategy1_SECRET_0123456789abcdefghijklm"
ADMIN = CallerContext(
    caller_id="web:workbench",
    caller_kind="admin",
    allowed_accounts=None,
    allowed_owners=None,
    can_trade=True,
    observe_all=True,
)
STRAT = CallerContext(
    caller_id="strategy:alpha1",
    caller_kind="strategy",
    allowed_accounts=frozenset({"htsc_stock_01"}),
    allowed_owners=frozenset({"alpha1"}),
    can_trade=True,
    observe_all=False,
)


def _yaml_text(
    db_path: Path,
    *,
    extra_accounts: str = "",
    strategy_accounts: str = "[htsc_stock_01]",
    risk_extra: str = "",
) -> str:
    return f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  codec_preference: [json, msgpack]
  hb_interval_ms: 250
  hb_timeout_ms: 15000
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK1}"}}
  htsc-02: {{provider: htsc, auth_token: "{TOK2}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
{extra_accounts}
risk:
  accounts:
    htsc_stock_01: {{orders_per_sec: 50, burst: 50}}
{risk_extra}
quotes:
  source_agents: [htsc-01]
strategies:
  alpha1:
    secret: "{STRAT_SECRET}"
    allowed_accounts: {strategy_accounts}
    can_trade: true
"""


def _write_yaml(tmp_path: Path, db_path: Path, **kw: Any) -> Path:
    p = tmp_path / "gateway.yaml"
    p.write_text(_yaml_text(db_path, **kw), encoding="utf-8")
    return p


async def _register_once(
    url: str,
    *,
    agent_id: str,
    provider: str,
    auth_token: str,
    accounts: list[dict[str, str]],
    instance_id: str = "inst-1",
) -> Any:
    ag = ScriptedAgent(url)
    await ag.connect()
    try:
        ag.send(
            t=MSG_REGISTER,
            id=1,
            p=reg_payload(agent_id, provider, auth_token, accounts, instance_id=instance_id),
        )
        env, _codec = await asyncio.wait_for(ag.rx.get(), timeout=2.0)
        return env
    finally:
        ag.close()


# ---- 1. Schema v1 -> v2 migration preserving db_uuid & seq_guard (M10 / E12) ----


def test_v1_to_v2_migration_preserves_db_uuid_seq_guard_and_matches_fresh_schema(tmp_path: Path) -> None:
    db_path = tmp_path / "migrated.db"
    shutil.copy2(V1_FIXTURE, db_path)

    pre = sqlite3.connect(str(db_path))
    try:
        assert int(pre.execute("PRAGMA user_version").fetchone()[0]) == 1
        old_uuid = str(pre.execute("SELECT value FROM meta WHERE key='db_uuid'").fetchone()[0])
    finally:
        pre.close()

    def _norm_sql(sql: object) -> str:
        collapsed = " ".join(str(sql).split())
        return collapsed.replace(" ,", ",").replace(" )", ")").replace("( ", "(")

    db = Database(db_path)
    try:
        got_uuid = migrate(db, node_id="1")
        assert got_uuid == old_uuid
        assert int(db.conn.execute("PRAGMA user_version").fetchone()[0]) == SCHEMA_VERSION == 3
        assert check_seq_guard(db.conn) == []
        # Idempotent second migrate call
        assert migrate(db, node_id="1") == old_uuid
        mig_master = sorted(
            (r[0], r[1], r[2], _norm_sql(r[3]))
            for r in db.conn.execute(
                "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )
        )
        mig_orders_cols = [tuple(r) for r in db.conn.execute("PRAGMA table_info(orders)").fetchall()]
    finally:
        db.close()

    fresh_path = tmp_path / "fresh.db"
    fresh = Database(fresh_path)
    try:
        migrate(fresh, node_id="1")
        fresh_master = sorted(
            (r[0], r[1], r[2], _norm_sql(r[3]))
            for r in fresh.conn.execute(
                "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )
        )
        fresh_orders_cols = [tuple(r) for r in fresh.conn.execute("PRAGMA table_info(orders)").fetchall()]
    finally:
        fresh.close()

    assert mig_orders_cols == fresh_orders_cols
    assert mig_master == fresh_master
    # Verify removed columns are NOT present in schema.sql
    ddl = read_schema_sql()
    for removed in ("reported_raw_json", "currency", "sources"):
        assert removed not in ddl


# ---- 2. AccountProvenance & overlay merge rules 1-4 (D11 / B1) ----


def test_overlay_merge_and_immutable_provenance_rules(tmp_path: Path) -> None:
    db_path = tmp_path / "ov.db"
    # allowed_accounts & risk.accounts referencing overlay account fail without overlay and pass with overlay
    yaml_with_ref = _write_yaml(
        tmp_path,
        db_path,
        strategy_accounts="[htsc_stock_01, htsc_credit_03]",
        risk_extra="    htsc_credit_03: {orders_per_sec: 10, burst: 10}\n",
    )
    with pytest.raises(ConfigError, match="unknown logical account"):
        load_config_text(yaml_with_ref.read_text(encoding="utf-8"))

    ov_new = OverlayAccount(1, 1, "htsc_credit_03", "htsc-01", "8880003", "CREDIT", "")
    ov_same = OverlayAccount(2, 1, "htsc_stock_01", "htsc-01", "8880001", "STOCK", "")
    cfg, prov = load_config_with_provenance(yaml_with_ref, overlay_loader=lambda _c: [ov_new, ov_same])
    assert "htsc_credit_03" in cfg.accounts
    assert prov.overlay_merged_ids == frozenset({"htsc_credit_03"})
    assert prov.overlay_redundant_ids == frozenset({"htsc_stock_01"})
    assert set(prov.yaml_accounts.keys()) == {"htsc_stock_01"}
    with pytest.raises(TypeError):
        prov.yaml_accounts["x"] = prov.yaml_accounts["htsc_stock_01"]  # type: ignore[index]

    # Conflict: same account_id with different type -> fail-closed ConfigError
    parsed = parse_config_text(_yaml_text(db_path))
    with pytest.raises(ConfigError, match="conflicts with gateway.yaml"):
        merge_account_overlay(parsed, [OverlayAccount(3, 1, "htsc_stock_01", "htsc-01", "8880001", "CREDIT", "")])

    # Conflict: same (agent_id, broker_account_id) under different account_id -> fail-closed
    with pytest.raises(ConfigError, match="conflicts with gateway.yaml"):
        merge_account_overlay(parsed, [OverlayAccount(4, 1, "htsc_alias", "htsc-01", "8880001", "STOCK", "")])

    # Dangling agent -> fail-closed
    with pytest.raises(ConfigError, match="conflicts with gateway.yaml"):
        merge_account_overlay(parsed, [OverlayAccount(5, 1, "ghost_01", "deleted-agent", "999", "STOCK", "")])

    # yaml_only provenance
    plain_prov = AccountProvenance.yaml_only(load_config_text(_yaml_text(db_path)))
    assert plain_prov.overlay_merged_ids == frozenset()
    assert plain_prov.overlay_redundant_ids == frozenset()


# ---- 3. on_declared_accounts hook, auth boundary, 60s throttle, 64 cap, IGNORED & mismatch (S3/S7/E5) ----


async def test_declared_accounts_hook_auth_throttle_cap_and_mismatch(tmp_path: Path) -> None:
    db_path = tmp_path / "hook.db"
    clock = FakeClock()
    cfg = load_config_text(_yaml_text(db_path))
    svc = await GatewayService.start(cfg, clock=clock, auth_fail_delay_range=(0.0, 0.0), run_ticker=False)
    try:
        url = svc.bound_addresses[0]

        # (a) Unauthenticated register with bogus token -> rejected BEFORE hook, 0 DB rows
        env = await _register_once(
            url,
            agent_id="htsc-01",
            provider="htsc",
            auth_token="wrong_token_at_least_32_characters_long_0000",
            accounts=[{"broker_account_id": "8880099", "account_type": "STOCK"}],
        )
        assert env.t == MSG_AUTH_FAIL
        assert env.e is not None and env.e.code == "E_AUTH_FAILED"
        assert svc.account_discovery_overview(ADMIN, status="all").items == []

        # (b) Authenticated agent declaring unexpected account -> exact unchanged auth_fail + PENDING row created
        env = await _register_once(
            url,
            agent_id="htsc-01",
            provider="htsc",
            auth_token=TOK1,
            accounts=[
                {"broker_account_id": "8880001", "account_type": "STOCK"},
                {"broker_account_id": "8880003", "account_type": "CREDIT"},
            ],
        )
        assert env.t == MSG_AUTH_FAIL
        assert env.e is not None and env.e.code == E_FORBIDDEN
        assert env.e.data == {
            "missing": [],
            "unexpected": [{"broker_account_id": "8880003", "account_type": "CREDIT"}],
        }

        ov = svc.account_discovery_overview(ADMIN, status="pending")
        assert len(ov.items) == 1
        item = ov.items[0]
        assert item.broker_account_id == "8880003"
        assert item.trust == "UNVERIFIED"
        assert item.reported_account_types == ("CREDIT",)
        assert item.present is True
        ag_view = next(a for a in ov.agents if a.agent_id == "htsc-01")
        assert ag_view.last_register == "REJECTED_ACCOUNT_MISMATCH"
        assert ag_view.missing == 0 and ag_view.unexpected == 1

        # Fail-closed: accounts_overview still ONLY contains htsc_stock_01
        assert [a.account_id for a in svc.accounts_overview(ADMIN)] == ["htsc_stock_01"]

        # (c) 60s throttle: identical unexpected set within 60s does NOT write DB again
        writes_before = svc._app.account_discovery.db_writes_total
        clock.advance(10.0)
        env2 = await _register_once(
            url,
            agent_id="htsc-01",
            provider="htsc",
            auth_token=TOK1,
            accounts=[
                {"broker_account_id": "8880001", "account_type": "STOCK"},
                {"broker_account_id": "8880003", "account_type": "CREDIT"},
            ],
        )
        assert env2.t == MSG_AUTH_FAIL
        assert svc._app.account_discovery.db_writes_total == writes_before

        # Advancing >= 60s writes DB again; IGNORED must NOT resurrect to PENDING (E5)
        await svc.ignore_discovered_account(
            ADMIN,
            DiscoveryDecisionCmd(
                discovery_id=item.discovery_id,
                operator="alice",
                expected_version=item.version,
                note="not ready",
            ),
        )
        clock.advance(61.0)
        env3 = await _register_once(
            url,
            agent_id="htsc-01",
            provider="htsc",
            auth_token=TOK1,
            accounts=[
                {"broker_account_id": "8880001", "account_type": "STOCK"},
                {"broker_account_id": "8880003", "account_type": "CREDIT"},
            ],
        )
        assert env3.t == MSG_AUTH_FAIL
        assert svc._app.account_discovery.db_writes_total == writes_before + 1
        assert svc.account_discovery_overview(ADMIN, status="pending").items == []
        ignored_items = svc.account_discovery_overview(ADMIN, status="ignored").items
        assert len(ignored_items) == 1 and ignored_items[0].status == "IGNORED"

        # (d) Type mismatch on configured account 8880001 (declared CREDIT vs YAML STOCK)
        clock.advance(1.0)
        env_m = await _register_once(
            url,
            agent_id="htsc-01",
            provider="htsc",
            auth_token=TOK1,
            accounts=[{"broker_account_id": "8880001", "account_type": "CREDIT"}],
        )
        assert env_m.t == MSG_AUTH_FAIL
        alerts = [a.code for a in svc.health().recent_alerts]
        assert "ACCOUNT_TYPE_REPORT_MISMATCH" in alerts
        all_items = svc.account_discovery_overview(ADMIN, status="all").items
        mis_item = next(i for i in all_items if i.broker_account_id == "8880001")
        assert mis_item.effective_status == "CONFIGURED"
        assert mis_item.type_report_mismatch is True
        with pytest.raises(GatewayError) as exc_info:
            await svc.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=mis_item.discovery_id,
                    operator="alice",
                    expected_version=mis_item.version,
                    account_id="htsc_dup_01",
                    account_type=AccountType.CREDIT,
                    confirm_account_type=AccountType.CREDIT,
                ),
            )
        assert exc_info.value.code == E_CONFLICT and exc_info.value.data["reason"] == "already_mapped"

        # (e) Successful register refreshes memory only, writes 0 DB rows
        writes_ok = svc._app.account_discovery.db_writes_total
        env_ok = await _register_once(
            url,
            agent_id="htsc-01",
            provider="htsc",
            auth_token=TOK1,
            accounts=[{"broker_account_id": "8880001", "account_type": "STOCK"}],
        )
        assert env_ok.t == MSG_REGISTER_ACK
        assert svc._app.account_discovery.db_writes_total == writes_ok
        ov_ok = svc.account_discovery_overview(ADMIN, status="all")
        ag_ok_v = next(a for a in ov_ok.agents if a.agent_id == "htsc-01")
        assert ag_ok_v.last_register == "ACCEPTED" and ag_ok_v.unexpected == 0

        # (f) 64/agent cap enforcement on htsc-02
        many = [(f"7000{i:03d}", "STOCK") for i in range(MAX_DISCOVERED_PER_AGENT + 5)]
        svc._app.account_discovery.on_declared_accounts("htsc-02", "htsc", "inst-cap", many, many, False)
        assert svc._app.repo.count_discovered_for_agent("htsc-02") == MAX_DISCOVERED_PER_AGENT
        assert "ACCOUNT_DISCOVERY_CAP" in [a.code for a in svc.health().recent_alerts]
    finally:
        await svc.stop()


# ---- 4. Approval lifecycle: D11 solidification, D12 history conflict, N3 physical_taken, modify/revoke, audit ----


async def test_approval_lifecycle_d11_d12_n3_safe_mode_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "life.db"
    yaml_path = _write_yaml(tmp_path, db_path)
    clock = FakeClock()

    def _boot_cfg() -> tuple[Any, AccountProvenance]:
        return load_config_with_provenance(yaml_path, overlay_loader=lambda c: read_account_overlay(c.database.path))

    cfg1, prov1 = _boot_cfg()
    svc = await GatewayService.start(cfg1, clock=clock, run_ticker=False, account_provenance=prov1)
    try:
        # Strategy caller forbidden on all discovery methods (Invariant #4)
        with pytest.raises(GatewayError) as fe:
            svc.account_discovery_overview(STRAT)
        assert fe.value.code == E_FORBIDDEN

        # Seed two discoveries across htsc-01 and htsc-02 for the same physical broker_account_id 8880003
        svc._app.account_discovery.on_declared_accounts(
            "htsc-01", "htsc", "i1", [("8880001", "STOCK"), ("8880003", "CREDIT")], [("8880003", "CREDIT")], False
        )
        svc._app.account_discovery.on_declared_accounts(
            "htsc-02", "htsc", "i2", [("8880003", "CREDIT")], [("8880003", "CREDIT")], False
        )
        items = svc.account_discovery_overview(ADMIN, status="pending").items
        d1 = next(i for i in items if i.agent_id == "htsc-01")
        d2 = next(i for i in items if i.agent_id == "htsc-02")

        # Type confirmation mismatch -> 422
        with pytest.raises(GatewayError) as e_mis:
            await svc.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=d1.discovery_id,
                    operator="alice",
                    expected_version=d1.version,
                    account_id="htsc_credit_03",
                    account_type=AccountType.CREDIT,
                    confirm_account_type=AccountType.STOCK,
                ),
            )
        assert e_mis.value.code == E_INVALID_PARAM and e_mis.value.data["reason"] == "type_confirmation_mismatch"

        # Unacknowledged type override -> 422
        with pytest.raises(GatewayError) as e_ov:
            await svc.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=d1.discovery_id,
                    operator="alice",
                    expected_version=d1.version,
                    account_id="htsc_credit_03",
                    account_type=AccountType.STOCK,
                    confirm_account_type=AccountType.STOCK,
                    ack_type_mismatch=False,
                ),
            )
        assert e_ov.value.code == E_INVALID_PARAM and e_ov.value.data["reason"] == "type_mismatch_unacknowledged"

        # SAFE_MODE refuses writes without touching DB
        svc._app.db.safe_mode = True
        with pytest.raises(GatewayError) as e_sm:
            await svc.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=d1.discovery_id,
                    operator="alice",
                    expected_version=d1.version,
                    account_id="htsc_credit_03",
                    account_type=AccountType.CREDIT,
                    confirm_account_type=AccountType.CREDIT,
                ),
            )
        assert e_sm.value.code == E_SAFE_MODE
        svc._app.db.safe_mode = False

        # Atomic audit rollback: injected insert_audit failure leaves NO account_mappings row
        orig_insert_audit = svc._app.repo.insert_audit

        def _boom(*_a: Any, **_kw: Any) -> int:
            raise RuntimeError("injected audit failure")

        monkeypatch.setattr(svc._app.repo, "insert_audit", _boom)
        with pytest.raises(RuntimeError, match="injected audit failure"):
            await svc.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=d1.discovery_id,
                    operator="alice",
                    expected_version=d1.version,
                    account_id="htsc_credit_03",
                    account_type=AccountType.CREDIT,
                    confirm_account_type=AccountType.CREDIT,
                ),
            )
        monkeypatch.setattr(svc._app.repo, "insert_audit", orig_insert_audit)
        assert svc._app.repo.get_active_account_mapping("htsc_credit_03") is None

        # Concurrent double-approve -> exactly one succeeds, second gets 409 stale_version (E7)
        cmd_ok = ApproveDiscoveredCmd(
            discovery_id=d1.discovery_id,
            operator="alice",
            expected_version=d1.version,
            account_id="htsc_credit_03",
            account_type=AccountType.CREDIT,
            confirm_account_type=AccountType.CREDIT,
            client_ip="127.0.0.1",
            user_agent="pytest-agent",
        )
        r1, r2 = await asyncio.gather(
            svc.approve_discovered_account(ADMIN, cmd_ok),
            svc.approve_discovered_account(ADMIN, cmd_ok),
            return_exceptions=True,
        )
        results = [r1, r2]
        oks = [r for r in results if not isinstance(r, BaseException)]
        errs = [r for r in results if isinstance(r, GatewayError)]
        assert len(oks) == 1 and len(errs) == 1
        assert errs[0].code == E_CONFLICT and errs[0].data["reason"] == "stale_version"

        # Fail-closed: live router & accounts_overview STILL do not include htsc_credit_03 before restart
        assert [a.account_id for a in svc.accounts_overview(ADMIN)] == ["htsc_stock_01"]

        # N3: cross-agent physical_taken 409 on htsc-02 for same (htsc, 8880003, CREDIT)
        with pytest.raises(GatewayError) as e_pt:
            await svc.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=d2.discovery_id,
                    operator="alice",
                    expected_version=d2.version,
                    account_id="htsc2_credit_03",
                    account_type=AccountType.CREDIT,
                    confirm_account_type=AccountType.CREDIT,
                ),
            )
        assert e_pt.value.code == E_CONFLICT and e_pt.value.data["reason"] == "physical_taken"
        assert e_pt.value.data["account_id"] == "htsc_credit_03"

        # Modify account_type BEFORE activation (never in accounts table) -> allowed with double-confirm + ack
        m_pre = next(m for m in svc.list_account_mappings(ADMIN) if m.account_id == "htsc_credit_03")
        assert m_pre.pending_restart is True and m_pre.source == "APPROVED" and m_pre.version == 1
        m_mod = await svc.modify_account_mapping(
            ADMIN,
            ModifyMappingCmd(
                account_id="htsc_credit_03",
                operator="alice",
                expected_version=1,
                account_type=AccountType.STOCK,
                confirm_account_type=AccountType.STOCK,
                ack_type_change=True,
                note="correct to STOCK before restart",
            ),
        )
        assert m_mod.account_type is AccountType.STOCK and m_mod.version == 2
        # Change back to CREDIT before restart
        m_mod2 = await svc.modify_account_mapping(
            ADMIN,
            ModifyMappingCmd(
                account_id="htsc_credit_03",
                operator="alice",
                expected_version=2,
                account_type=AccountType.CREDIT,
                confirm_account_type=AccountType.CREDIT,
                ack_type_change=True,
                direct_repay_symbol="511880.SH",
            ),
        )
        assert m_mod2.account_type is AccountType.CREDIT and m_mod2.direct_repay_symbol == "511880.SH"

        # Offline CLI refuses revoke while Gateway is running (exit code 3)
        buf_out, buf_err = io.StringIO(), io.StringIO()
        rc_busy = cli_mappings.main(
            [str(db_path), "revoke", "htsc_credit_03", "--operator", "ops", "--reason", "test"],
            out=buf_out,
            err=buf_err,
        )
        assert rc_busy == cli_mappings.EXIT_IN_USE
    finally:
        await svc.stop()

    # ---- Restart #1: htsc_credit_03 activates via overlay; strategy alpha1 STILL cannot see it (Invariant #4) ----
    cfg2, prov2 = _boot_cfg()
    svc2 = await GatewayService.start(cfg2, clock=clock, run_ticker=False, account_provenance=prov2)
    try:
        assert {a.account_id for a in svc2.accounts_overview(ADMIN)} == {"htsc_stock_01", "htsc_credit_03"}
        assert [a.account_id for a in svc2.accounts_overview(STRAT)] == ["htsc_stock_01"]

        # Modify account_type AFTER activation -> 409 mapping_effective
        with pytest.raises(GatewayError) as e_eff:
            await svc2.modify_account_mapping(
                ADMIN,
                ModifyMappingCmd(
                    account_id="htsc_credit_03",
                    operator="bob",
                    expected_version=3,
                    account_type=AccountType.STOCK,
                    confirm_account_type=AccountType.STOCK,
                    ack_type_change=True,
                ),
            )
        assert e_eff.value.code == E_CONFLICT and e_eff.value.data["reason"] == "mapping_effective"

        # Revoke active overlay mapping -> succeeds (no open orders, not referenced in YAML)
        rev = await svc2.revoke_account_mapping(
            ADMIN,
            RevokeMappingCmd(account_id="htsc_credit_03", operator="bob", expected_version=3, reason="retire"),
        )
        assert rev.state == "REVOKED" and rev.pending_restart is True
    finally:
        await svc2.stop()

    # ---- Restart #2 (D12 / B2 regression): accounts.htsc_credit_03.enabled == 0 ----
    cfg3, prov3 = _boot_cfg()
    svc3 = await GatewayService.start(cfg3, clock=clock, run_ticker=False, account_provenance=prov3)
    try:
        hist = svc3._app.repo.get_account_history("htsc_credit_03")
        assert hist is not None and hist.enabled is False
        d_re = next(
            i for i in svc3.account_discovery_overview(ADMIN, status="pending").items if i.agent_id == "htsc-01"
        )

        # Trying to approve same physical (htsc, 8880003, CREDIT) under a NEW id -> 409 physical_history_conflict!
        with pytest.raises(GatewayError) as e_hist:
            await svc3.approve_discovered_account(
                ADMIN,
                ApproveDiscoveredCmd(
                    discovery_id=d_re.discovery_id,
                    operator="bob",
                    expected_version=d_re.version,
                    account_id="htsc_credit_new",
                    account_type=AccountType.CREDIT,
                    confirm_account_type=AccountType.CREDIT,
                ),
            )
        assert e_hist.value.code == E_CONFLICT
        assert e_hist.value.data["reason"] == "physical_history_conflict"
        assert e_hist.value.data["historical_account_id"] == "htsc_credit_03"

        # Re-approving with the historical account_id succeeds cleanly!
        re_ok = await svc3.approve_discovered_account(
            ADMIN,
            ApproveDiscoveredCmd(
                discovery_id=d_re.discovery_id,
                operator="bob",
                expected_version=d_re.version,
                account_id="htsc_credit_03",
                account_type=AccountType.CREDIT,
                confirm_account_type=AccountType.CREDIT,
            ),
        )
        assert re_ok.mapping.account_id == "htsc_credit_03"
    finally:
        await svc3.stop()

    # ---- Restart #3 (B1 solidification + D12 reactivation): zero IntegrityError, accounts.enabled == 1 ----
    yaml_path = _write_yaml(
        tmp_path,
        db_path,
        extra_accounts='  htsc_credit_03: {agent_id: htsc-01, broker_account_id: "8880003", account_type: CREDIT}\n',
        strategy_accounts="[htsc_stock_01, htsc_credit_03]",
    )
    cfg4, prov4 = _boot_cfg()
    assert "htsc_credit_03" in prov4.overlay_redundant_ids
    svc4 = await GatewayService.start(cfg4, clock=clock, run_ticker=False, account_provenance=prov4)
    try:
        hist4 = svc4._app.repo.get_account_history("htsc_credit_03")
        assert hist4 is not None and hist4.enabled is True
        m4 = next(m for m in svc4.list_account_mappings(ADMIN) if m.account_id == "htsc_credit_03")
        assert m4.source == "CONFIG" and m4.overlay_redundant is True and m4.version == 1
        d4 = next(i for i in svc4.account_discovery_overview(ADMIN, status="all").items if i.agent_id == "htsc-01")
        assert d4.effective_status == "CONFIGURED"

        # Revoking redundant overlay row succeeds even though strategies.alpha1 references htsc_credit_03!
        rev4 = await svc4.revoke_account_mapping(
            ADMIN,
            RevokeMappingCmd(account_id="htsc_credit_03", operator="bob", expected_version=1, reason="solidified"),
        )
        assert rev4.pending_restart is False

        # Audit trail contains approve/modify/revoke with exact actor prefix & IP
        audits = svc4.account_mapping_audit(ADMIN, target="htsc_credit_03", limit=50)
        actions = [a.action for a in audits]
        assert "ACCOUNT_DISCOVERY_APPROVE" in actions
        assert "ACCOUNT_MAPPING_MODIFY" in actions
        assert "ACCOUNT_MAPPING_REVOKE" in actions
        assert all(a.actor.startswith("web:workbench:") for a in audits)
    finally:
        await svc4.stop()

    # ---- Offline CLI list / export / revoke on stopped DB ----
    # Insert one fresh ACTIVE row for CLI test
    db = Database(db_path)
    try:
        repo = GatewayRepo(db)
        with UnitOfWork(db) as uow:
            repo.insert_account_mapping(
                uow,
                account_id="htsc_cli_test",
                agent_id="htsc-01",
                broker_account_id="8880077",
                account_type="STOCK",
                direct_repay_symbol="",
                discovery_id=None,
                actor="web:workbench:ops",
                now_us=clock.now_us(),
            )
    finally:
        db.close()

    out_ls, err_ls = io.StringIO(), io.StringIO()
    assert cli_mappings.main([str(db_path), "list"], out=out_ls, err=err_ls) == 0
    assert "htsc_cli_test" in out_ls.getvalue() and "****0077" in out_ls.getvalue()

    out_ex, err_ex = io.StringIO(), io.StringIO()
    assert cli_mappings.main([str(db_path), "export"], out=out_ex, err=err_ex) == 0
    assert "htsc_cli_test:" in out_ex.getvalue()

    out_rv, err_rv = io.StringIO(), io.StringIO()
    assert (
        cli_mappings.main(
            [str(db_path), "revoke", "htsc_cli_test", "--operator", "ops1", "--reason", "conflict_fix"],
            out=out_rv,
            err=err_rv,
        )
        == 0
    )
    assert read_account_overlay(db_path) == []
    check_db = sqlite3.connect(str(db_path))
    try:
        row = check_db.execute(
            "SELECT actor, action, target FROM audit_log WHERE target='htsc_cli_test' ORDER BY id DESC LIMIT 1"
        ).fetchone()
        assert row == ("cli:ops1", "ACCOUNT_MAPPING_REVOKE", "htsc_cli_test")
    finally:
        check_db.close()
