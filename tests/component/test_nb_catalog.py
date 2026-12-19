"""Component tests for northbound read-only account catalog RPCs (T-NB-CAT-03..05)."""

from __future__ import annotations

import json
from pathlib import Path

from qmt_gateway.constants import E_FORBIDDEN, E_INVALID_PARAM
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.discovery import ApproveDiscoveredCmd, RevokeMappingCmd
from qmt_gateway.domain.enums import AccountType
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error

SID = "catalog_reader"
OTHER = "trading_other"
ADMIN = CallerContext(
    caller_id="web:workbench",
    caller_kind="admin",
    allowed_accounts=None,
    allowed_owners=None,
    can_trade=True,
    observe_all=True,
)


async def test_nb_cat_03_catalog_read_views_masked_in_scope_and_filtered(tmp_path: Path) -> None:
    """T-NB-CAT-03: an authorized catalog reader receives CONFIG + APPROVED mappings (including pending_restart),
    correct ``in_scope``, deterministic ordering, ``include_revoked`` / ``agent_id`` / ``status`` filters,
    ``trust == 'UNVERIFIED'``, masked broker account IDs only, and zero PII/operator/cross-strategy leakage."""
    async with NbHarness(
        tmp_path,
        strategies={
            SID: {"allowed_accounts": [STOCK], "can_trade": False, "allow_account_catalog": True},
            OTHER: {"allowed_accounts": [STOCK, CREDIT], "can_trade": True, "allow_account_catalog": False},
        },
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]

        # Seed two unverified declared accounts; approve one (pending_restart), revoke another
        h.svc._app.account_discovery.on_declared_accounts(
            "htsc-01",
            "htsc",
            "inst-cat-1",
            [("8880001", "STOCK"), ("8880002", "CREDIT"), ("8880003", "CREDIT"), ("8880004", "STOCK")],
            [("8880003", "CREDIT"), ("8880004", "STOCK")],
            False,
        )
        pending = h.svc.account_discovery_overview(ADMIN, status="pending").items
        d3 = next(i for i in pending if i.broker_account_id == "8880003")
        d4 = next(i for i in pending if i.broker_account_id == "8880004")
        await h.svc.approve_discovered_account(
            ADMIN,
            ApproveDiscoveredCmd(
                discovery_id=d3.discovery_id,
                operator="secret_operator_name",
                expected_version=d3.version,
                account_id="htsc_credit_03",
                account_type=AccountType.CREDIT,
                confirm_account_type=AccountType.CREDIT,
                note="confidential internal note",
                client_ip="10.99.88.77",
                user_agent="SecretAdminUA/9.9",
            ),
        )
        await h.svc.approve_discovered_account(
            ADMIN,
            ApproveDiscoveredCmd(
                discovery_id=d4.discovery_id,
                operator="secret_operator_name",
                expected_version=d4.version,
                account_id="htsc_stock_04",
                account_type=AccountType.STOCK,
                confirm_account_type=AccountType.STOCK,
            ),
        )
        await h.svc.revoke_account_mapping(
            ADMIN,
            RevokeMappingCmd(
                account_id="htsc_stock_04",
                operator="secret_operator_name",
                expected_version=1,
                reason="retired",
            ),
        )

        cli = await h.connect(SID)

        # 1. get_account_mappings (default include_revoked=False)
        f_map = await cli.rpc("get_account_mappings", {})
        assert f_map.e is None
        raw_map_json = json.dumps(f_map.p)
        for forbidden_text in (
            "8880001",
            "8880002",
            "8880003",
            "8880004",
            "secret_operator_name",
            "confidential internal note",
            "10.99.88.77",
            "SecretAdminUA",
            OTHER,
        ):
            assert forbidden_text not in raw_map_json

        mappings = f_map.p["mappings"]
        ids = [m["account_id"] for m in mappings]
        assert ids == sorted(ids) == ["htsc_credit_01", "htsc_credit_03", "htsc_stock_01"]
        by_id = {m["account_id"]: m for m in mappings}
        assert by_id[STOCK]["in_scope"] is True and by_id[STOCK]["source"] == "CONFIG"
        assert by_id[STOCK]["broker_account_mask"] == "****0001"
        assert by_id[CREDIT]["in_scope"] is False and by_id[CREDIT]["source"] == "CONFIG"
        assert by_id["htsc_credit_03"]["in_scope"] is False
        assert by_id["htsc_credit_03"]["source"] == "APPROVED"
        assert by_id["htsc_credit_03"]["pending_restart"] is True
        assert by_id["htsc_credit_03"]["effective"] is False

        # include_revoked=True includes htsc_stock_04
        f_map_rev = await cli.rpc("get_account_mappings", {"include_revoked": True, "agent_id": "htsc-01"})
        assert f_map_rev.e is None
        assert "htsc_stock_04" in {m["account_id"] for m in f_map_rev.p["mappings"]}

        # 2. get_discovered_accounts (pending + all)
        f_disc = await cli.rpc("get_discovered_accounts", {"status": "all", "agent_id": "htsc-01"})
        assert f_disc.e is None
        raw_disc_json = json.dumps(f_disc.p)
        for forbidden_text in ("8880003", "8880004", "secret_operator_name", "confidential internal note", OTHER):
            assert forbidden_text not in raw_disc_json
        assert len(f_disc.p["agents"]) == 1
        assert f_disc.p["agents"][0]["register_state"] == "REJECTED_ACCOUNT_MISMATCH"
        assert "last_register" not in f_disc.p["agents"][0]
        by_mask = {i["broker_account_mask"]: i for i in f_disc.p["items"]}
        assert by_mask["****0003"]["trust"] == "UNVERIFIED"
        assert by_mask["****0003"]["declared_account_types"] == ["CREDIT"]
        assert by_mask["****0003"]["effective_status"] == "APPROVED_PENDING_RESTART"
        assert by_mask["****0003"]["mapped_account_id"] == "htsc_credit_03"
        assert by_mask["****0004"]["effective_status"] == "PENDING"


async def test_nb_cat_04_catalog_does_not_expand_allowed_accounts_and_is_strictly_read_only(tmp_path: Path) -> None:
    """T-NB-CAT-04: seeing ``in_scope=false`` accounts via catalog RPCs never grants trading/data access to them
    (Invariant #4), and catalog RPCs leave DB tables and ``audit_log`` completely unchanged."""
    async with NbHarness(
        tmp_path,
        strategies={SID: {"allowed_accounts": [STOCK], "can_trade": True, "allow_account_catalog": True}},
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)

        audit_before = len(h.svc._app.repo.list_audit_logs(1000))
        disc_before = len(h.svc._app.repo.list_discovered())
        map_before = len(h.svc._app.repo.list_account_mappings())

        f_map = await cli.rpc("get_account_mappings", {})
        f_disc = await cli.rpc("get_discovered_accounts", {"status": "all"})
        assert f_map.e is None and f_disc.e is None
        assert {m["account_id"] for m in f_map.p["mappings"]} == {STOCK, CREDIT}

        # Zero DB mutations
        assert len(h.svc._app.repo.list_audit_logs(1000)) == audit_before
        assert len(h.svc._app.repo.list_discovered()) == disc_before
        assert len(h.svc._app.repo.list_account_mappings()) == map_before

        # get_account_status still scoped strictly to allowed_accounts ([STOCK])
        f_st = await cli.rpc("get_account_status", {})
        assert [a["account_id"] for a in f_st.p["accounts"]] == [STOCK]

        # Trading & account data calls against in_scope=false CREDIT remain E_FORBIDDEN
        assert_error(await cli.rpc("get_asset", {"account_id": CREDIT}), E_FORBIDDEN)
        assert_error(await cli.rpc("read_events", {"account_id": CREDIT, "after_seq": 0}), E_FORBIDDEN)
        assert_error(
            await cli.rpc(
                "place_order",
                {
                    "account_id": CREDIT,
                    "client_order_id": "cat-forb-1",
                    "biz": "COLLATERAL_BUY",
                    "symbol": "600000.SH",
                    "qty": 100,
                    "price_type": "LIMIT",
                    "price_e4": 100000,
                },
            ),
            E_FORBIDDEN,
        )


async def test_nb_cat_05_catalog_safe_mode_and_param_validation(tmp_path: Path) -> None:
    """T-NB-CAT-05: catalog RPCs stay readable in ``SAFE_MODE``; invalid ``status`` returns
    ``E_INVALID_PARAM{field:'status', supported}`` and unknown ``agent_id`` returns
    ``E_INVALID_PARAM{field:'agent_id'}``."""
    async with NbHarness(
        tmp_path,
        strategies={SID: {"allowed_accounts": [STOCK], "can_trade": False, "allow_account_catalog": True}},
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)

        # Invalid status -> E_INVALID_PARAM with supported values
        f_bad_st = await cli.rpc("get_discovered_accounts", {"status": "bogus"})
        assert_error(f_bad_st, E_INVALID_PARAM)
        assert f_bad_st.e["data"] == {
            "field": "status",
            "supported": ["pending", "ignored", "approved", "all"],
        }

        # Unknown agent_id -> E_INVALID_PARAM{field: "agent_id"}
        f_bad_ag1 = await cli.rpc("get_account_mappings", {"agent_id": "no-such-agent"})
        assert_error(f_bad_ag1, E_INVALID_PARAM)
        assert f_bad_ag1.e["data"] == {"field": "agent_id"}

        f_bad_ag2 = await cli.rpc("get_discovered_accounts", {"agent_id": "no-such-agent"})
        assert_error(f_bad_ag2, E_INVALID_PARAM)
        assert f_bad_ag2.e["data"] == {"field": "agent_id"}

        # SAFE_MODE: both read-only catalog queries continue working
        h.svc._app.db.safe_mode = True
        try:
            assert (await cli.rpc("get_account_mappings", {})).e is None
            assert (await cli.rpc("get_discovered_accounts", {"status": "all"})).e is None
        finally:
            h.svc._app.db.safe_mode = False
