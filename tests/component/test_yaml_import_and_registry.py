"""Batch B1 component tests: R§9.10 one-time YAML import (all 6 states, missing old env vars,
deleted-then-reappeared, interrupted import retry, Windows normalized collision, overlay-only risk account),
empty DB boot with northbound listener, legacy SDK login with original secret, live ConfigGeneration swap,
shared-account identity binding vs single-strategy INVALID, and SAFE_MODE rebuild.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from qmt_gateway.__main__ import load_entry_config
from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import (
    YAML_STRATEGIES_ABSENT,
    YAML_STRATEGIES_EMPTY_DIGEST,
    parse_host_config_text,
    plan_yaml_strategies_import,
    validate_config,
)
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.errors import ConfigError
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.overlay import read_yaml_strategies_digest
from tests.helpers.nb_harness import NbTestClient

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"
STRAT_SECRET = "Legacy-SDK-SECRET_0123456789_abcdefghijklmnopqr"
STRAT_SECRET_2 = "Second-SDK-SECRET_9876543210_zyxwvutsrqponmlkji"


def _write_yaml(path: Path, db_path: Path, *, strategies_block: str = "", risk_block: str = "") -> Path:
    text = (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        f"{risk_block}"
        "northbound:\n"
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        f"{strategies_block}"
    )
    path.write_text(text, encoding="utf-8")
    return path


# ---- 1. Empty DB boot with northbound listener + creating first strategy ----


async def test_b1_empty_db_boots_with_northbound_listener(tmp_path: Path) -> None:
    db_path = tmp_path / "empty.db"
    yml = _write_yaml(tmp_path / "gw.yaml", db_path)
    loaded = load_entry_config(str(yml))
    assert loaded is not None
    assert loaded.yaml_import_plan is not None
    assert loaded.yaml_import_plan.action == "mark_only"
    assert loaded.yaml_import_plan.digest == YAML_STRATEGIES_ABSENT

    clock = FakeClock()
    svc = await GatewayService.start(
        loaded.config,
        clock=clock,
        run_ticker=False,
        account_provenance=loaded.provenance,
        yaml_import_plan=loaded.yaml_import_plan,
        lifecycle_lock=loaded.lifecycle_lock,
    )
    handle = None
    try:
        handle = await start_northbound(svc, loaded.config, clock=clock, run_ticker=False)
        assert handle is not None and len(handle.bound_addresses) == 1
        assert dict(svc.config_generation().published_strategies) == {}
        assert read_yaml_strategies_digest(db_path) == YAML_STRATEGIES_ABSENT

        # Can now create & publish first strategy into DB dynamically!
        svc.strategy_registry.create_strategy(
            "first_strat",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="req-first",
            actor="web:admin",
            publish=True,
        )
        assert "first_strat" in svc.config_generation().published_strategies
    finally:
        if handle is not None:
            await handle.stop(0.2)
        await svc.stop(0.2)


# ---- 2. R§9.10 all 6 state rows + missing old env vars + legacy SDK login ----


async def test_b1_yaml_import_all_6_states_missing_env_and_legacy_sdk_login(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "import6.db"
    strat_block = (
        "strategies:\n"
        "  legacy1:\n"
        '    secret: "${ENV:OLD_LEGACY_STRAT_SECRET}"\n'
        "    allowed_accounts: [acc_stock]\n"
        "    can_trade: true\n"
        "    cancel_on_disconnect: false\n"
        '    duplicate_session: "replace"\n'
    )
    yml = _write_yaml(tmp_path / "gw.yaml", db_path, strategies_block=strat_block)

    # Row 3: Fresh DB + non-empty strategies -> expands, validates, imports atomically!
    monkeypatch.setenv("OLD_LEGACY_STRAT_SECRET", STRAT_SECRET)
    loaded = load_entry_config(str(yml))
    assert loaded is not None and loaded.yaml_import_plan is not None
    assert loaded.yaml_import_plan.action == "import"
    saved_digest = loaded.yaml_import_plan.digest

    clock = FakeClock()
    svc = await GatewayService.start(
        loaded.config,
        clock=clock,
        run_ticker=False,
        account_provenance=loaded.provenance,
        yaml_import_plan=loaded.yaml_import_plan,
        lifecycle_lock=loaded.lifecycle_lock,
    )
    handle = None
    try:
        handle = await start_northbound(svc, loaded.config, clock=clock, run_ticker=False)
        assert handle is not None
        snap = svc.config_generation().strategies["legacy1"]
        assert snap.current_rev == 1 and snap.effective_rev == 1 and snap.restorable_rev == 1
        assert snap.effective_config is not None and snap.effective_config.kind == "unmanaged_sdk"
        assert snap.effective_config.duplicate_session == "replace"
        assert snap.effective_config.takeover_required is False
        assert snap.limits.max_consecutive_rejects is None

        # Legacy SDK client logs in with original secret and original behavior!
        cli = NbTestClient(handle.bound_addresses[0])
        try:
            ack = await cli.handshake("legacy1", STRAT_SECRET, accounts=["acc_stock"])
            assert ack["can_trade"] is True
            assert ack["accounts"] == ["acc_stock"]
        finally:
            cli.close()
    finally:
        if handle is not None:
            await handle.stop(0.2)
        await svc.stop(0.2)

    assert read_yaml_strategies_digest(db_path) == saved_digest

    # Row 5: Completed import + verbatim same strategies + MISSING old env var -> boots & emits YAML_STRATEGIES_IGNORED!
    monkeypatch.delenv("OLD_LEGACY_STRAT_SECRET", raising=False)
    loaded5 = load_entry_config(str(yml))
    assert loaded5 is not None and loaded5.yaml_import_plan is not None
    assert loaded5.yaml_import_plan.action == "ignore_warn"
    app5 = GatewayApp(
        loaded5.config,
        clock=clock,
        account_provenance=loaded5.provenance,
        yaml_import_plan=loaded5.yaml_import_plan,
        lifecycle_lock=loaded5.lifecycle_lock,
    )
    try:
        assert any(a.code == "YAML_STRATEGIES_IGNORED" for a in app5.alerts.recent(20))
        assert "legacy1" in app5.strategy_registry.generation.published_strategies
    finally:
        app5.db.close()

    # Row 4: Completed import + removed / empty / null strategies -> boots cleanly without warning
    for empty_block in ("", "strategies: {}\n", "strategies: null\n"):
        yml_e = _write_yaml(tmp_path / "gw_empty.yaml", db_path, strategies_block=empty_block)
        loaded4 = load_entry_config(str(yml_e))
        assert loaded4 is not None and loaded4.yaml_import_plan is not None
        assert loaded4.yaml_import_plan.action == "none"
        if loaded4.lifecycle_lock is not None:
            loaded4.lifecycle_lock.release()

    # Row 5b: Deleted then reappeared verbatim -> still matches saved_digest -> ignore_warn (NOT ConfigError)!
    loaded5b = load_entry_config(str(yml))
    assert loaded5b is not None and loaded5b.yaml_import_plan is not None
    assert loaded5b.yaml_import_plan.action == "ignore_warn"
    if loaded5b.lifecycle_lock is not None:
        loaded5b.lifecycle_lock.release()

    # Row 6: Completed import + content changed -> ConfigError!
    changed_block = (
        "strategies:\n"
        "  legacy1:\n"
        '    secret: "${ENV:OLD_LEGACY_STRAT_SECRET}"\n'
        "    allowed_accounts: [acc_stock]\n"
        "    can_trade: false\n"
    )
    yml_chg = _write_yaml(tmp_path / "gw_chg.yaml", db_path, strategies_block=changed_block)
    assert load_entry_config(str(yml_chg)) is None

    # Row 2: Fresh DB + strategies: {} -> marks empty digest, no import
    db2 = tmp_path / "empty_sec.db"
    yml2 = _write_yaml(tmp_path / "gw2.yaml", db2, strategies_block="strategies: {}\n")
    loaded2 = load_entry_config(str(yml2))
    assert loaded2 is not None and loaded2.yaml_import_plan is not None
    assert loaded2.yaml_import_plan.action == "mark_only"
    assert loaded2.yaml_import_plan.digest == YAML_STRATEGIES_EMPTY_DIGEST
    if loaded2.lifecycle_lock is not None:
        loaded2.lifecycle_lock.release()

    # Row 6b: Marker was 'absent' and strategies later added -> ConfigError!
    db_abs = tmp_path / "abs.db"
    app_abs = GatewayApp(
        validate_config(parse_host_config_text(_write_yaml(tmp_path / "gwa.yaml", db_abs).read_text())[0]),
        clock=clock,
    )
    try:
        with UnitOfWork(app_abs.db) as uow:
            uow.execute("INSERT INTO meta(key, value) VALUES('yaml_strategies_digest', ?)", (YAML_STRATEGIES_ABSENT,))
    finally:
        app_abs.db.close()
    yml_added = _write_yaml(tmp_path / "gw_add.yaml", db_abs, strategies_block=strat_block)
    assert load_entry_config(str(yml_added)) is None


# ---- 3. Interrupted import retry, Windows normalized collision, overlay-only risk account ----


def test_b1_interrupted_import_retry_windows_collision_and_overlay_risk_account(tmp_path: Path) -> None:
    clock = FakeClock()

    # 3a. Interrupted import retry: DB migrated to v3, NO yaml_strategies_digest yet -> next boot imports cleanly!
    db_retry = tmp_path / "retry.db"
    db = Database(db_retry)
    try:
        migrate(db, node_id="1")
        assert read_yaml_strategies_digest(db_retry) is None
    finally:
        db.close()

    strat_block = (
        "strategies:\n"
        "  s_retry:\n"
        f'    secret: "{STRAT_SECRET}"\n'
        "    allowed_accounts: [acc_stock]\n"
        "    can_trade: false\n"
    )
    yml_r = _write_yaml(tmp_path / "retry.yaml", db_retry, strategies_block=strat_block)
    loaded = load_entry_config(str(yml_r))
    assert loaded is not None and loaded.yaml_import_plan is not None
    assert loaded.yaml_import_plan.action == "import"
    app = GatewayApp(
        loaded.config,
        clock=clock,
        account_provenance=loaded.provenance,
        yaml_import_plan=loaded.yaml_import_plan,
        lifecycle_lock=loaded.lifecycle_lock,
    )
    try:
        assert "s_retry" in app.strategy_registry.generation.published_strategies
    finally:
        app.db.close()

    # 3b. Windows normalized-name collision (Alpha vs alpha) + reserved name (CON) fails whole batch BEFORE touching DB!
    db_col = tmp_path / "col.db"
    col_block = (
        "strategies:\n"
        "  Alpha:\n"
        f'    secret: "{STRAT_SECRET}"\n'
        "    allowed_accounts: [acc_stock]\n"
        "    can_trade: false\n"
        "  alpha:\n"
        f'    secret: "{STRAT_SECRET_2}"\n'
        "    allowed_accounts: [acc_stock]\n"
        "    can_trade: false\n"
        "  CON:\n"
        '    secret: "Third-SDK-SECRET_0123456789_abcdefghijklmnopqrs"\n'
        "    allowed_accounts: [acc_stock]\n"
        "    can_trade: false\n"
    )
    yml_c = _write_yaml(tmp_path / "col.yaml", db_col, strategies_block=col_block)
    host_cfg, raw = parse_host_config_text(yml_c.read_text())
    validated = validate_config(host_cfg)
    with pytest.raises(ConfigError) as ei:
        plan_yaml_strategies_import(validated, raw, None)
    msg = str(ei.value)
    assert "normalized strategy_id conflicts" in msg
    assert "Windows reserved device name" in msg
    assert not db_col.exists()  # DB completely untouched!

    # 3c. YAML risk.accounts referencing an overlay-only account boots cleanly!
    db_ov = tmp_path / "ov_risk.db"
    ov_db = Database(db_ov)
    try:
        migrate(ov_db, node_id="1")
        now = clock.now_us()
        ov_db.conn.execute(
            "INSERT INTO account_mappings("
            "account_id, agent_id, broker_account_id, account_type, direct_repay_symbol, "
            "state, version, created_us, created_by, updated_us, updated_by"
            ") VALUES('acc_overlay_only', 'htsc-01', '8889999', 'STOCK', '', 'ACTIVE', 1, ?, 'op', ?, 'op')",
            (now, now),
        )
    finally:
        ov_db.close()

    risk_block = (
        "risk:\n"
        "  accounts:\n"
        "    acc_overlay_only:\n"
        "      max_daily_actions: 5000\n"
    )
    ov_strat_block = (
        "strategies:\n"
        "  ov_s1:\n"
        f'    secret: "{STRAT_SECRET}"\n'
        "    allowed_accounts: [acc_overlay_only]\n"
        "    can_trade: false\n"
    )
    yml_ov = _write_yaml(
        tmp_path / "ov.yaml", db_ov, strategies_block=ov_strat_block, risk_block=risk_block
    )
    loaded_ov = load_entry_config(str(yml_ov))
    assert loaded_ov is not None
    assert "acc_overlay_only" in loaded_ov.config.accounts
    assert loaded_ov.yaml_import_plan is not None and loaded_ov.yaml_import_plan.action == "import"
    if loaded_ov.lifecycle_lock is not None:
        loaded_ov.lifecycle_lock.release()


# ---- 4. Live ConfigGeneration swap, session revocation, shared identity binding, SAFE_MODE rebuild ----


async def test_b1_live_generation_swap_and_safe_mode_rebuild(tmp_path: Path) -> None:
    db_path = tmp_path / "swap.db"
    yml = _write_yaml(tmp_path / "swap.yaml", db_path)
    loaded = load_entry_config(str(yml))
    assert loaded is not None

    clock = FakeClock()
    svc = await GatewayService.start(
        loaded.config,
        clock=clock,
        run_ticker=False,
        account_provenance=loaded.provenance,
        yaml_import_plan=loaded.yaml_import_plan,
        lifecycle_lock=loaded.lifecycle_lock,
    )
    handle = None
    try:
        reg = svc.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="req-s1",
            actor="op",
            publish=True,
        )
        reg.issue_credential("s1", expected_credential_version=None, actor="op", secret=STRAT_SECRET)
        handle = await start_northbound(svc, loaded.config, clock=clock, run_ticker=False)
        assert handle is not None

        cli = NbTestClient(handle.bound_addresses[0])
        try:
            await cli.handshake("s1", STRAT_SECRET, accounts=["acc_stock"])
            assert "s1" in handle.hub.active
            # Changing limits ONLY must NOT disconnect active session (§9.5)!
            reg.update_limits(
                "s1",
                max_daily_buy_notional_e4=50_000_000,
                max_open_orders=10,
                max_consecutive_rejects=5,
                expected_limits_version=1,
                actor="op",
            )
            assert "s1" in handle.hub.active

            # Publishing a new effective_rev MUST disconnect active session synchronously (§9.5)!
            rev2 = StrategyRevConfig(
                kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=True, max_quote_symbols=500
            )
            r2 = reg.save_config_revision("s1", rev2, expected_config_rev=1, request_id="r2", actor="op")
            assert "s1" in handle.hub.active  # draft does NOT disconnect!
            reg.publish_revision("s1", target_rev=r2, actor="op")
            assert "s1" not in handle.hub.active
        finally:
            cli.close()

        # Verify managed strategy ephemeral secret works in-memory without persisting to DB!
        reg.create_strategy(
            "m1",
            StrategyRevConfig(
                kind="managed",
                allowed_accounts=("acc_stock",),
                can_trade=False,
                entry="strategies.sma_cross:SmaCross",
                mode="paper",
            ),
            request_id="req-m1",
            actor="op",
            publish=True,
        )
        eph_secret, _ver = reg.issue_ephemeral_secret("m1")
        assert svc._app.db.conn.execute("SELECT 1 FROM strategy_credentials WHERE sid = 'm1'").fetchone() is None
        assert svc._app.redactor.redact_text(f"leak={eph_secret}") == "leak=***"
        reg.revoke_ephemeral_secret("m1")
        assert svc.config_generation().published_strategies["m1"].key_bytes is None
        # Expired ephemeral secret stays redacted (§9.6)
        assert svc._app.redactor.redact_text(f"old={eph_secret}") == "old=***"

        # Failed after_commit_state observer -> SAFE_MODE + rebuild from DB (§9.5)
        boom_once = [True]

        def _flaky_observer(_old: object, _new: object) -> None:
            if boom_once[0]:
                boom_once[0] = False
                raise RuntimeError("observer boom")

        reg.subscribe(_flaky_observer)
        reg.update_auto_restore("s1", auto_restore=True, expected_auto_restore_version=1)
        assert svc._app.db.safe_mode is True
        # Rebuilt generation reflects committed DB state!
        assert reg.generation.strategies["s1"].auto_restore is True
    finally:
        if handle is not None:
            await handle.stop(0.2)
        await svc.stop(0.2)


def test_b1_shared_account_identity_mismatch_refuses_boot_vs_single_strategy_invalid(tmp_path: Path) -> None:
    db_path = tmp_path / "bind.db"
    yml = _write_yaml(tmp_path / "bind.yaml", db_path)
    host_cfg, _ = parse_host_config_text(yml.read_text())
    cfg = validate_config(host_cfg)
    clock = FakeClock()

    app = GatewayApp(cfg, clock=clock)
    try:
        reg = app.strategy_registry
        fs = reg.get_or_create_fee_schedule()
        reg.create_strategy(
            "s_ok",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="r1",
            actor="op",
            publish=True,
        )
        reg.enable_allocation(
            "acc_stock",
            owners=["s_ok"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day="20261222",
            request_id="en1",
            actor="op",
        )
    finally:
        app.db.close()

    # Even WITH allow_account_remap=True, changing physical broker_account_id of a shared account MUST refuse boot!
    yml_bad_phys = tmp_path / "bind_bad.yaml"
    yml_bad_phys.write_text(yml.read_text().replace("8880001", "9999999"), encoding="utf-8")
    bad_cfg = validate_config(parse_host_config_text(yml_bad_phys.read_text())[0])
    with pytest.raises(ConfigError, match="physical identity mismatch"):
        GatewayApp(bad_cfg, clock=clock, allow_account_remap=True)

    # Single strategy with missing exclusive account -> marked INVALID only; other strategies remain published!
    db2 = tmp_path / "inv.db"
    yml2 = _write_yaml(tmp_path / "inv.yaml", db2)
    cfg2 = validate_config(parse_host_config_text(yml2.read_text())[0])
    app2 = GatewayApp(cfg2, clock=clock)
    try:
        reg2 = app2.strategy_registry
        reg2.create_strategy(
            "good_s",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_stock",), can_trade=False),
            request_id="g1",
            actor="op",
            publish=True,
        )
        reg2.create_strategy(
            "bad_s",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_gone",), can_trade=False),
            request_id="b1",
            actor="op",
            publish=False,
        )
        # Force effective_rev=1 directly to simulate an account later removed from YAML
        with UnitOfWork(app2.db) as uow:
            uow.execute("UPDATE strategy_configs SET effective_rev = 1 WHERE sid = 'bad_s'")
        gen = reg2.load_from_db()
        assert "good_s" in gen.published_strategies
        assert "bad_s" not in gen.published_strategies
        assert gen.strategies["bad_s"].invalid_reason is not None
        assert any(a.code == "STRATEGY_CONFIG_INVALID" for a in app2.alerts.recent(20))
    finally:
        app2.db.close()
