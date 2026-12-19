"""ASGI REST API tests for Issue #40 account discovery & mapping approval endpoints (§5)."""

from __future__ import annotations

import pytest

pytest.importorskip("fastapi")

from tests.web.conftest import WorkbenchEnv  # noqa: E402


async def test_discovery_api_auth_csrf_content_type_and_isolation(wb_env: WorkbenchEnv) -> None:
    # 1. Missing Bearer token -> 401
    r = await wb_env.client.get("/api/v1/account-discovery")
    assert r.status_code == 401

    # Seed one unverified declared account
    wb_env.svc._app.account_discovery.on_declared_accounts(
        "htsc-01",
        "htsc",
        "inst-web-1",
        [("8880001", "STOCK"), ("8880002", "CREDIT"), ("8880099", "CREDIT")],
        [("8880099", "CREDIT")],
        False,
    )

    # 2. List endpoint: masked broker_account_id only, no-store header, S7 agent view
    r_list = await wb_env.client.get("/api/v1/account-discovery?status=pending", headers=wb_env.auth_headers)
    assert r_list.status_code == 200
    assert r_list.headers.get("cache-control") == "no-store"
    body = r_list.json()
    assert len(body["items"]) == 1
    item = body["items"][0]
    assert item["broker_account_mask"] == "****0099"
    assert "broker_account_id" not in item
    assert item["trust"] == "UNVERIFIED"
    assert item["reported_account_types"] == ["CREDIT"]
    assert body["agents"][0]["last_register"] == "REJECTED_ACCOUNT_MISMATCH"
    assert body["agents"][0]["unexpected"] == 1

    # 3. GET /api/v1/accounts MUST NOT include pending discovered accounts (Invariant #1)
    r_accts = await wb_env.client.get("/api/v1/accounts", headers=wb_env.auth_headers)
    assert r_accts.status_code == 200
    assert {a["account_id"] for a in r_accts.json()["accounts"]} == {"htsc_stock_01", "htsc_credit_01"}

    # 4. Detail endpoint: ONLY read endpoint exposing full broker_account_id + audit + history
    did = item["discovery_id"]
    r_det = await wb_env.client.get(f"/api/v1/account-discovery/{did}", headers=wb_env.auth_headers)
    assert r_det.status_code == 200
    assert r_det.headers.get("cache-control") == "no-store"
    assert r_det.json()["broker_account_id"] == "8880099"

    # 5. Cross-origin Origin header on write -> 403
    r_csrf = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/ignore",
        headers={**wb_env.auth_headers, "Origin": "https://evil.example", "Content-Type": "application/json"},
        json={"operator": "ops", "expected_version": 1, "note": "x"},
    )
    assert r_csrf.status_code == 403

    # 6. Non-JSON Content-Type -> 415
    r_ct = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/ignore",
        headers={**wb_env.auth_headers, "Content-Type": "text/plain"},
        content="{}",
    )
    assert r_ct.status_code == 415

    # 7. Approve missing account_type or confirm_account_type -> 422 (Invariant #2: NO default)
    r_no_type = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/approve",
        headers={**wb_env.auth_headers, "Origin": "http://test"},
        json={"operator": "ops", "expected_version": 1, "account_id": "htsc_credit_99"},
    )
    assert r_no_type.status_code == 422

    # 8. Invalid operator -> 422
    r_bad_op = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/approve",
        headers=wb_env.auth_headers,
        json={
            "operator": "bad operator!",
            "expected_version": 1,
            "account_id": "htsc_credit_99",
            "account_type": "CREDIT",
            "confirm_account_type": "CREDIT",
        },
    )
    assert r_bad_op.status_code == 422
    assert r_bad_op.json()["error"]["data"]["reason"] == "invalid_operator"

    # 9. Ignore & Unignore flow + stale version 409
    r_ign = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/ignore",
        headers=wb_env.auth_headers,
        json={"operator": "ops", "expected_version": 1, "note": "hold"},
    )
    assert r_ign.status_code == 200 and r_ign.json()["status"] == "IGNORED" and r_ign.json()["version"] == 2

    r_stale = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/unignore",
        headers=wb_env.auth_headers,
        json={"operator": "ops", "expected_version": 1, "note": "stale"},
    )
    assert r_stale.status_code == 409
    assert r_stale.json()["error"]["data"]["reason"] == "stale_version"

    r_unign = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/unignore",
        headers=wb_env.auth_headers,
        json={"operator": "ops", "expected_version": 2, "note": "reopen"},
    )
    assert r_unign.status_code == 200 and r_unign.json()["status"] == "PENDING" and r_unign.json()["version"] == 3

    # 10. SAFE_MODE -> 503 E_SAFE_MODE
    wb_env.svc._app.db.safe_mode = True
    r_sm = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/approve",
        headers=wb_env.auth_headers,
        json={
            "operator": "ops",
            "expected_version": 3,
            "account_id": "htsc_credit_99",
            "account_type": "CREDIT",
            "confirm_account_type": "CREDIT",
        },
    )
    assert r_sm.status_code == 503 and r_sm.json()["error"]["code"] == "E_SAFE_MODE"
    wb_env.svc._app.db.safe_mode = False

    # 11. Approve -> 201 + audit records actor=web:workbench:ops, client_ip, user_agent
    r_ok = await wb_env.client.post(
        f"/api/v1/account-discovery/{did}/approve",
        headers={**wb_env.auth_headers, "User-Agent": "QgwTest/1.0"},
        json={
            "operator": "ops",
            "expected_version": 3,
            "account_id": "htsc_credit_99",
            "account_type": "CREDIT",
            "confirm_account_type": "CREDIT",
            "note": "verified on broker counter",
        },
    )
    assert r_ok.status_code == 201
    ok_body = r_ok.json()
    assert ok_body["restart_required"] is True
    assert ok_body["mapping"]["account_id"] == "htsc_credit_99"
    assert ok_body["mapping"]["pending_restart"] is True
    assert ok_body["mapping"]["broker_account_mask"] == "****0099"

    # Still absent from /api/v1/accounts before restart!
    r_accts2 = await wb_env.client.get("/api/v1/accounts", headers=wb_env.auth_headers)
    assert {a["account_id"] for a in r_accts2.json()["accounts"]} == {"htsc_stock_01", "htsc_credit_01"}

    # 12. List mappings, modify, revoke, and audit endpoints
    r_maps = await wb_env.client.get("/api/v1/account-mappings", headers=wb_env.auth_headers)
    assert r_maps.status_code == 200
    m_item = next(m for m in r_maps.json()["items"] if m["account_id"] == "htsc_credit_99")
    assert m_item["source"] == "APPROVED" and m_item["pending_restart"] is True

    r_mod = await wb_env.client.post(
        "/api/v1/account-mappings/htsc_credit_99/modify",
        headers=wb_env.auth_headers,
        json={"operator": "ops", "expected_version": 1, "direct_repay_symbol": "511880.SH"},
    )
    assert r_mod.status_code == 200 and r_mod.json()["direct_repay_symbol"] == "511880.SH"

    r_rev = await wb_env.client.post(
        "/api/v1/account-mappings/htsc_credit_99/revoke",
        headers=wb_env.auth_headers,
        json={"operator": "ops", "expected_version": 2, "reason": "cleanup"},
    )
    assert r_rev.status_code == 200 and r_rev.json()["state"] == "REVOKED"

    r_aud = await wb_env.client.get("/api/v1/account-mappings/audit?target=htsc_credit_99", headers=wb_env.auth_headers)
    assert r_aud.status_code == 200
    aud_items = r_aud.json()["items"]
    assert len(aud_items) == 3
    app_ev = next(a for a in aud_items if a["action"] == "ACCOUNT_DISCOVERY_APPROVE")
    assert app_ev["actor"] == "web:workbench:ops"
    assert app_ev["detail"]["user_agent"] == "QgwTest/1.0"
    assert app_ev["detail"]["broker_account_id"] == "8880099"
