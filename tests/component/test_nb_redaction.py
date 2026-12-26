"""Log/alert redaction (design D22): T-NB-SEC-01, T-NB-SEC-02, T-NB-SEC-22, T-NB-SEC-23, T-NB-SEC-24, T-NB-SEC-25."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.config import GatewayConfig, load_config_text
from qmt_gateway.redaction import MAX_DYNAMIC_SECRETS, REDACTED, RedactingLogFilter, SecretRedactor
from qmt_gateway.service import GatewayService

REPO_ROOT = Path(__file__).resolve().parents[2]

AGENT_TOKEN = "redact_agent_htsc01_token_must_be_at_least_32_chars"
STRAT_SECRET = "Sq7Lm2Xv9Rt4Wb8Nc1Hz6Kd3Pf0Jg5Ya_-Ue2Io7Qe4Ws8Tn"
PROXY_SECRET = "Px4Mn8Qr2Tv6Yb0Cf3Hj7Kl1Sw5Zd9Ga_-Eu2Oi6Aq8Wt4R"
WEB_TOKEN = "redact_workbench_bearer_token_at_least_32_chars_long"

_K = hmac.new(STRAT_SECRET.encode("utf-8"), b"qgw-nb/1 key", hashlib.sha256).digest()
K_HEX = _K.hex()
K_B64U = base64.urlsafe_b64encode(_K).rstrip(b"=").decode("ascii")
K_B64 = base64.b64encode(_K).decode("ascii")
NEEDLES = (AGENT_TOKEN, STRAT_SECRET, PROXY_SECRET, K_HEX, K_HEX.upper(), K_B64U, K_B64.rstrip("="))
JSON_FIELDS = {"ts_us", "level", "comp", "msg", "exc", "stack"}


def _assert_clean(text: str, where: str) -> None:
    for needle in NEEDLES:
        assert needle not in text, f"{where} leaks secret material {needle[:6]}…"


def _cfg(db_path: Path, *, log_dir: Path | None = None, json_fmt: bool = True, level: str = "DEBUG") -> GatewayConfig:
    log_dir_s = log_dir.as_posix() if log_dir is not None else ""
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
agents:
  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01]
logging:
  dir: "{log_dir_s}"
  level: {level}
  json: {"true" if json_fmt else "false"}
northbound:
  listeners:
    - url: "ws://127.0.0.1:17280/qgw"
      exposure: wan
      proxy:
        trusted: ["127.0.0.1/32"]
        secret: "{PROXY_SECRET}"
strategies:
  alpha1:
    secret: "{STRAT_SECRET}"
    allowed_accounts: [htsc_stock_01]
    can_trade: true
""",
        env={},
    )


def _filters_on(handler: logging.Handler) -> int:
    return sum(isinstance(f, RedactingLogFilter) for f in handler.filters)


def _emit_secret_records(lg: logging.Logger) -> None:
    lg.debug("strategy cfg %s", {"secret": STRAT_SECRET, "k": K_HEX, "agent": AGENT_TOKEN})
    lg.debug("mapping args %(sec)s / %(k)s", {"sec": PROXY_SECRET, "k": K_B64U})
    lg.debug({"raw_dict_msg": STRAT_SECRET, "k64": K_B64})
    try:
        try:
            raise ValueError(f"inner {K_B64U} {PROXY_SECRET}")
        except ValueError as inner:
            raise RuntimeError(f"outer {STRAT_SECRET}") from inner
    except RuntimeError:
        lg.exception("auth path failed for %s", AGENT_TOKEN)


async def test_final_text_redaction_on_stderr_and_json_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-SEC-01: no `logging.dir`, DEBUG, dict args and an exception chain → stderr and file carry neither
    secrets nor `K`; the JSON file record keeps `exc` with the full (redacted) chained traceback."""
    root = logging.getLogger()
    pkg = logging.getLogger("qmt_gateway")
    lg = logging.getLogger("qmt_gateway.test_nb_redaction.sec01")
    saved_level = pkg.level
    try:
        # Case A: no logging.dir; the embedding process routes everything to stderr through a root handler.
        pkg.setLevel(logging.DEBUG)
        stderr_h = logging.StreamHandler(sys.stderr)
        stderr_h.setLevel(logging.DEBUG)
        root.addHandler(stderr_h)
        app = GatewayApp(_cfg(tmp_path / "a.db"))
        try:
            await app.start(run_ticker=False)
            assert app._log_handler is None  # file logging disabled, redaction installed anyway
            assert _filters_on(stderr_h) == 1
            _emit_secret_records(lg)
        finally:
            await app.stop()
            root.removeHandler(stderr_h)
        err = capsys.readouterr().err
        _assert_clean(err, "stderr (no logging.dir)")
        assert "strategy cfg" in err and "mapping args" in err and "raw_dict_msg" in err
        assert "Traceback (most recent call last)" in err and "direct cause" in err and REDACTED in err

        # Case B: JSON file log at DEBUG.
        log_dir = tmp_path / "logs"
        app = GatewayApp(_cfg(tmp_path / "b.db", log_dir=log_dir))
        try:
            await app.start(run_ticker=False)
            _emit_secret_records(lg)
        finally:
            await app.stop()
        text = (log_dir / "gateway.log").read_text(encoding="utf-8")
        _assert_clean(text, "JSON file log")
        _assert_clean(capsys.readouterr().err, "stderr (logging.dir)")
        recs = [json.loads(line) for line in text.splitlines() if line.strip()]
        mine = [r for r in recs if r["comp"] == lg.name]
        assert len(mine) == 4 and all(set(r) <= JSON_FIELDS for r in mine)
        assert all(REDACTED in r["msg"] for r in mine)
        (exc_rec,) = [r for r in mine if r["msg"].startswith("auth path failed")]
        assert exc_rec["msg"] == f"auth path failed for {REDACTED}"
        exc = exc_rec["exc"]
        assert exc.startswith("Traceback (most recent call last)")
        assert f"ValueError: inner {REDACTED} {REDACTED}" in exc
        assert "The above exception was the direct cause of the following exception" in exc
        assert exc.rstrip().endswith(f"RuntimeError: outer {REDACTED}")
        assert "raise RuntimeError" in exc and "raise ValueError" in exc
    finally:
        pkg.setLevel(saved_level)


class _SecretHolder:
    def __str__(self) -> str:
        return f"holder({STRAT_SECRET})"


async def test_alert_msg_and_data_redacted_for_sink_and_workbench(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """T-NB-SEC-02: alert `msg`/`data` containing secrets are stored redacted, so AlertSink, hooks, logs,
    `health().recent_alerts` and the Workbench `/api/v1/health` read path only see placeholders."""
    caplog.set_level(logging.WARNING, logger="qmt_gateway.alerts")
    svc = await GatewayService.start(_cfg(tmp_path / "a.db"), run_ticker=False)
    try:
        hooked: list[Any] = []
        svc._app.alerts.add_hook(hooked.append)
        data: dict[str, Any] = {
            "strategy": "alpha1",
            "count": 3,
            "cfg": {"secret": STRAT_SECRET, "nested": [PROXY_SECRET, (K_HEX, 7), {AGENT_TOKEN: True}]},
            "obj": _SecretHolder(),
        }
        svc.emit_alert("TEST_SECRET_ALERT", level="ERROR", msg=f"bad secret {STRAT_SECRET}", data=data)
        svc._app.alerts.emit("TEST_SECRET_ALERT_K", msg=f"k={K_B64U}", data={"k": K_B64})

        assert data["cfg"]["secret"] == STRAT_SECRET  # caller's object is not mutated
        recs = svc._app.alerts.recent()
        first = next(r for r in recs if r.code == "TEST_SECRET_ALERT")
        assert first.level == "ERROR" and first.msg == f"bad secret {REDACTED}"
        assert first.data == {
            "strategy": "alpha1",
            "count": 3,
            "cfg": {"secret": REDACTED, "nested": [REDACTED, (REDACTED, 7), {REDACTED: True}]},
            "obj": f"holder({REDACTED})",
        }
        second = next(r for r in recs if r.code == "TEST_SECRET_ALERT_K")
        assert second.msg == f"k={REDACTED}" and second.data == {"k": REDACTED}
        assert [r.code for r in hooked] == ["TEST_SECRET_ALERT", "TEST_SECRET_ALERT_K"]
        _assert_clean(repr(recs) + repr(hooked) + repr(svc.health().recent_alerts), "AlertSink read paths")
        _assert_clean(caplog.text, "alert log line")
        assert any("TEST_SECRET_ALERT" in r.getMessage() for r in caplog.records)

        try:
            import httpx

            from qmt_gateway.web.app import create_app
        except ModuleNotFoundError:  # pragma: no cover - the `[web]` extra is part of the dev environment
            return
        web_app = create_app(svc, token=WEB_TOKEN, static_dir=tmp_path / "no_dist")
        async with web_app.router.lifespan_context(web_app):
            transport = httpx.ASGITransport(app=web_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                resp = await client.get("/api/v1/health", headers={"Authorization": f"Bearer {WEB_TOKEN}"})
        assert resp.status_code == 200
        _assert_clean(resp.text, "Workbench /api/v1/health")
        alerts = {a["code"]: a for a in resp.json()["recent_alerts"]}
        assert alerts["TEST_SECRET_ALERT"]["data"]["cfg"]["secret"] == REDACTED
        assert alerts["TEST_SECRET_ALERT_K"]["msg"] == f"k={REDACTED}"
    finally:
        await svc.stop()


def test_pinned_buckets_do_not_displace_each_other() -> None:
    red = SecretRedactor([])
    red.set_pinned_secrets("strategy", ["strategy-key-1"])
    red.set_pinned_secrets("system_settings", ["api-key-1"])
    red.set_pinned_secrets("strategy", ["strategy-key-2"])
    assert red.redact_text("strategy-key-1") == REDACTED  # rotated keys stay redacted through the FIFO

    # Flush the FIFO: anything wrongly demoted from another bucket would now be readable.
    red.add_secrets(f"ephemeral-{i:05d}" for i in range(MAX_DYNAMIC_SECRETS))
    assert red.redact_text("api-key-1 strategy-key-2") == f"{REDACTED} {REDACTED}"


def test_malformed_yaml_entry_prints_only_line_and_column(tmp_path: Path) -> None:
    """T-NB-SEC-25: `qmt-gateway` with a YAML syntax error on a secret line exits non-zero; stderr holds only the
    line/column with fixed text — no traceback, no secret, no source-line fragment."""
    cfg_path = tmp_path / "bad.yaml"
    cfg_path.write_text(
        f'node_id: "1"\nstrategies:\n  alpha1:\n    secret: "{STRAT_SECRET}" qgw_tail_marker: [\n    can_trade: true\n',
        encoding="utf-8",
    )
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(REPO_ROOT / "src"), env.get("PYTHONPATH", "")) if p)
    proc = subprocess.run(
        [sys.executable, "-m", "qmt_gateway", "-c", str(cfg_path)],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode != 0
    err = proc.stderr
    _assert_clean(err, "entry stderr")
    assert "Traceback" not in err and "qgw_tail_marker" not in err
    lines = err.strip().splitlines()
    assert len(lines) == 1, err
    assert re.search(r"line \d+, column \d+", lines[0]), err
    assert proc.stdout == ""

    # Reading/decoding the file happens inside the same sanitized boundary (both entries): a missing file, an
    # unreadable one (POSIX) and non-UTF-8 bytes each give exit 2 and one fixed line -- no traceback, no path, no
    # file byte.
    marker_dir = tmp_path / f"cfgdir-{STRAT_SECRET[:8]}"
    marker_dir.mkdir()
    cases: list[tuple[Path, str]] = [(marker_dir / "missing.yaml", "cannot be read (ENOENT)")]
    binary = marker_dir / "latin1.yaml"
    binary.write_bytes(b'node_id: "1"\nsecret: "\xff\xfe' + STRAT_SECRET.encode() + b'"\n')
    cases.append((binary, "is not valid UTF-8 text"))
    if sys.platform != "win32" and os.geteuid() != 0:
        locked = marker_dir / "locked.yaml"
        locked.write_text('node_id: "1"\n', encoding="utf-8")
        locked.chmod(0o000)
        cases.append((locked, "cannot be read (EACCES)"))
    web_env = {**env, "QGW_WEB_TOKEN": "w" * 40}
    for module, run_env in (("qmt_gateway", env), ("qmt_gateway.web", web_env)):
        for path, expect in cases:
            proc = subprocess.run(
                [sys.executable, "-m", module, "-c", str(path)],
                cwd=str(tmp_path),
                env=run_env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            err = proc.stderr
            assert proc.returncode == 2, (module, path.name, err)
            assert "Traceback" not in err and str(marker_dir) not in err and path.name not in err, err
            _assert_clean(err, "entry stderr")
            assert err.strip() == f"config file {expect}" and proc.stdout == "", err
