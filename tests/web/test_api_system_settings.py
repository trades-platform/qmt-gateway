"""Web API tests for system settings: secret masking, keep/clear semantics, CAS and base_url key protection."""

from __future__ import annotations

import json
from typing import Any

from qmt_gateway.core.system_settings import TickflowFallbackConfig, TickflowFallbackSettings
from qmt_gateway.core.tickflow import ConnectionTestResult, SourceErrorKind
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.service import GatewayService
from tests.web.conftest import WorkbenchEnv, make_web_gw_cfg, web_headers

URL = "/api/v1/system-settings/quote_fallback.tickflow"
KEY_1 = "tfk1_0123456789/abcdef+GHIJ"
KEY_2 = "tfk2_9876543210/fedcba+JIHG"


async def _put(env: WorkbenchEnv, version: int, config: dict[str, Any], **extra: Any) -> Any:
    resp = await env.client.put(
        URL, headers=web_headers(), json={"expected_version": version, "config": config, **extra}
    )
    assert resp.headers["cache-control"] == "no-store"
    assert KEY_1 not in resp.text and KEY_2 not in resp.text
    return resp


async def test_api_key_is_masked_kept_rotated_cleared_and_reload_hook_fires(wb_env: WorkbenchEnv) -> None:
    app = wb_env.svc._app
    reloads: list[TickflowFallbackSettings] = []
    app.system_settings.on_tickflow_fallback_updated(reloads.append)

    first = await wb_env.client.get(URL, headers=web_headers())
    assert first.headers["cache-control"] == "no-store"
    body = first.json()
    assert (body["version"], body["has_api_key"], body["api_key_mask"]) == (0, False, None)
    cfg = {**body["config"], "enabled": True}

    no_key = await _put(wb_env, 0, cfg)
    assert no_key.status_code == 422 and no_key.json()["error"]["data"]["reason"] == "api_key_required"
    assert reloads == []

    saved = await _put(wb_env, 0, cfg, api_key=KEY_1)
    assert saved.status_code == 200
    assert (saved.json()["version"], saved.json()["api_key_mask"]) == (1, "tfk1****GHIJ")

    # Empty / omitted key keeps the stored one while other fields change.
    kept = await _put(wb_env, 1, {**cfg, "batch_size": 50}, api_key="")
    assert kept.status_code == 200 and kept.json()["has_api_key"] is True
    assert reloads[-1].api_key == KEY_1 and reloads[-1].config.batch_size == 50
    assert KEY_1 not in repr(reloads)

    stale = await _put(wb_env, 1, cfg, api_key=KEY_2)
    assert stale.status_code == 409 and stale.json()["error"]["data"]["current_version"] == 2

    assert (await _put(wb_env, 2, cfg, api_key=KEY_2)).status_code == 200
    assert reloads[-1].api_key == KEY_2
    app.alerts.emit("T", msg=f"old={KEY_1} new={KEY_2}")
    assert app.alerts.recent()[-1].msg == "old=*** new=***"

    assert (await _put(wb_env, 3, cfg, clear_api_key=True)).status_code == 422
    cleared = await _put(wb_env, 3, {**cfg, "enabled": False}, clear_api_key=True)
    assert cleared.status_code == 200 and cleared.json()["has_api_key"] is False
    assert len(reloads) == 4 and reloads[-1].api_key is None

    audits = app.repo.list_audit_logs(actions=["SYSTEM_SETTINGS_UPDATE"])
    assert KEY_1 not in repr(audits) and KEY_2 not in repr(audits)
    actions = [json.loads(r["detail_json"])["secret_action"] for r in audits]
    assert actions == ["cleared", "updated", "kept", "updated"]


async def test_changing_base_url_origin_requires_key_reentry(wb_env: WorkbenchEnv) -> None:
    cfg = (await wb_env.client.get(URL, headers=web_headers())).json()["config"]
    assert (await _put(wb_env, 0, cfg, api_key=KEY_1)).status_code == 200

    for url in ("https://evil.example", "https://api.tickflow.org:8443"):
        r = await _put(wb_env, 1, {**cfg, "base_url": url})
        assert r.status_code == 422, url
        assert r.json()["error"]["data"]["reason"] == "api_key_reentry_required", url

    for url in (
        "http://api.tickflow.org",
        "https://api.tickflow.org@evil.example",
        "https://evil.example\\@api.tickflow.org",
        "https://api.tickflow.org/v1",
        "https://api.tickflow.org?x=1",
        "https://api.tick\nflow.org",
        "https://api.tickflow.org:99999",
        "https://[fe80::1%25eth0]",
    ):
        r = await _put(wb_env, 1, {**cfg, "base_url": url}, api_key=KEY_2)
        assert r.status_code == 422 and r.json()["error"]["data"]["field"] == "base_url", url

    # Equivalent spelling is the same origin; a new origin is accepted together with a new key.
    same = await _put(wb_env, 1, {**cfg, "base_url": "https://API.tickflow.org:443/"})
    assert same.status_code == 200 and same.json()["config"]["base_url"] == "https://api.tickflow.org"
    moved = await _put(wb_env, 2, {**cfg, "base_url": "https://proxy.example"}, api_key=KEY_2)
    assert moved.status_code == 200


async def test_rejected_writes_change_nothing(wb_env: WorkbenchEnv) -> None:
    db = wb_env.svc._app.db
    cfg = (await wb_env.client.get(URL, headers=web_headers())).json()["config"]
    partial = {k: v for k, v in cfg.items() if k != "enabled"}
    for bad_cfg, extra, field in (
        ({**cfg, "poll_interval_ms": 9_000}, {}, "poll_interval_ms"),
        (partial, {}, "enabled"),
        (cfg, {"api_key": "bad\r\nkey-with-header"}, "api_key"),
        (cfg, {"api_key": KEY_1, "clear_api_key": True}, "api_key"),
    ):
        r = await _put(wb_env, 0, bad_cfg, **extra)
        assert r.status_code == 422 and r.json()["error"]["data"]["field"] == field, r.text
    assert (await wb_env.client.get("/api/v1/system-settings/nope", headers=web_headers())).status_code == 404

    db.safe_mode = True
    try:
        assert (await _put(wb_env, 0, cfg, api_key=KEY_1)).status_code == 503
    finally:
        db.safe_mode = False
    assert db.conn.execute("SELECT COUNT(*) FROM system_settings").fetchone()[0] == 0
    assert db.conn.execute("SELECT COUNT(*) FROM system_secrets").fetchone()[0] == 0


async def test_restart_pins_stored_key_and_damaged_section_does_not_block_startup(tmp_path: Any) -> None:
    gw_cfg = make_web_gw_cfg(tmp_path / "gw.db")
    svc = await GatewayService.start(gw_cfg, run_ticker=False)
    try:
        cfg = svc.get_system_settings_web("quote_fallback.tickflow")["config"]
        raw = {f: getattr(cfg, f) for f in cfg.__struct_fields__}
        svc.update_system_settings_web(
            "quote_fallback.tickflow", config={**raw, "enabled": True}, expected_version=0, api_key=KEY_1
        )
        svc._app.db.conn.execute("UPDATE system_settings SET value_json = '{\"batch_size\":0}'")
    finally:
        await svc.stop()

    svc = await GatewayService.start(gw_cfg, run_ticker=False)
    try:
        assert svc._app.redactor.redact_text(f"k={KEY_1}&q=tfk1_0123456789%2Fabcdef%2BGHIJ") == "k=***&q=***"
        loaded = svc.system_settings.get_tickflow_fallback()
        assert loaded.valid is False and loaded.config.enabled is False
        assert "SYSTEM_SETTINGS_INVALID" in [a.code for a in svc._app.alerts.recent()]
    finally:
        await svc.stop()


class _ProbeSource:
    def __init__(self, calls: list[tuple[str, str, int]], cfg: TickflowFallbackConfig, key: str) -> None:
        self._note = lambda: calls.append((cfg.base_url, key, cfg.request_timeout_ms))

    async def fetch(self, symbols: Any, *, with_depth: bool) -> Any:
        raise AssertionError("no polling expected")

    async def test_connection(self, symbol: str) -> ConnectionTestResult:
        self._note()
        quote = QuoteSnapshot(
            symbol=symbol, level="LEVEL_1", exch_ts_ms=1, recv_us=0, last_e4=97_200, bid_px_e4=[], bid_vol=[],
            ask_px_e4=[], ask_vol=[], stale=False, source="tickflow",
        )  # fmt: skip
        return ConnectionTestResult(12, quote, 426585, None, SourceErrorKind.PERMISSION)


async def test_connection_test_uses_saved_key_only_for_its_origin_and_changes_nothing(wb_env: WorkbenchEnv) -> None:
    fallback = wb_env.svc._app.quote_fallback
    calls: list[tuple[str, str, int]] = []
    fallback._source_factory = lambda cfg, key: _ProbeSource(calls, cfg, key)

    async def test(**body: Any) -> Any:
        fallback._next_test_mono = 0.0
        r = await wb_env.client.post(f"{URL}/test", headers=web_headers(), json=body)
        assert r.headers["cache-control"] == "no-store" and KEY_1 not in r.text and KEY_2 not in r.text
        return r

    assert (await test()).json()["error"]["data"]["reason"] == "api_key_required"
    cfg = (await wb_env.client.get(URL, headers=web_headers())).json()["config"]
    assert (await _put(wb_env, 0, cfg, api_key=KEY_1)).status_code == 200

    stolen = await test(base_url="https://evil.example")
    assert stolen.status_code == 422 and stolen.json()["error"]["data"]["reason"] == "api_key_reentry_required"
    assert calls == []
    ok = await test(request_timeout_ms=2000)
    assert ok.status_code == 200
    body = ok.json()
    assert (body["ok"], body["quotes"]["ok"], body["depth"]) == (True, True, {"ok": False, "error": "permission"})
    assert body["sample"]["raw_volume"] == 426585
    assert (await test(base_url="https://proxy.example", api_key=KEY_2)).status_code == 200
    assert calls == [("https://api.tickflow.org", KEY_1, 2000), ("https://proxy.example", KEY_2, 5000)]
    assert wb_env.svc._app.redactor.redact_text(KEY_2) == "***"  # typed but never saved

    limited = await wb_env.client.post(f"{URL}/test", headers=web_headers(), json={})
    assert limited.status_code == 429
    assert (await wb_env.client.get(URL, headers=web_headers())).json()["version"] == 1


async def test_status_follows_settings_and_disabling_active_standby_needs_confirmation(wb_env: WorkbenchEnv) -> None:
    async def status() -> dict[str, Any]:
        r = await wb_env.client.get(f"{URL}/status", headers=web_headers())
        assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
        return dict(r.json())

    fallback = wb_env.svc._app.quote_fallback
    fallback._source_factory = lambda cfg, key: _ProbeSource([], cfg, key)
    st = await status()
    assert (st["mode"], st["state"], st["off_reason"]) == ("PRIMARY_QMT", "OFF", "disabled")
    cfg = {**(await wb_env.client.get(URL, headers=web_headers())).json()["config"], "enabled": True}
    assert (await _put(wb_env, 0, cfg, api_key=KEY_1)).status_code == 200
    assert (await status())["state"] in ("IDLE", "SUSPECT")  # applied without restart

    fallback._activate("link_down")
    st = await status()
    assert (st["mode"], st["active_source"], st["trade_blocked"]) == ("FALLBACK_TICKFLOW", "tickflow", True)
    health = (await wb_env.client.get("/api/v1/health", headers=web_headers())).json()
    assert health["quote_fallback"]["trade_blocked"] is True

    off = {**cfg, "enabled": False}
    refused = await _put(wb_env, 1, off)
    assert refused.status_code == 409 and refused.json()["error"]["data"]["reason"] == "standby_active"
    assert (await status())["trade_blocked"] is True
    assert (await _put(wb_env, 1, off, confirm_disable_active=True)).status_code == 200
    assert (await status())["state"] == "OFF"
