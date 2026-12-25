"""Process entries with the northbound layer (design D20/D22, tasks §19.2, doc §20.10): ``qmt-gateway-web`` token
uniqueness before any listener, reverse cleanup after a failed Web start, and the stop fence during a slow Web drain
(T-NB-PRO-33, T-NB-PRO-34, T-NB-PRO-44).
"""

from __future__ import annotations

import asyncio
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

import qmt_gateway.__main__ as gw_main
from qmt_gateway.config import GatewayConfig
from qmt_gateway.northbound import runtime
from qmt_gateway.service import GatewayService
from qmt_gateway.web import __main__ as web_main
from tests.helpers.nb_harness import CREDIT, STOCK, build_config, secret_for
from tests.helpers.scripted_agent import TOK_A

if sys.platform != "win32":
    pass

WEB_TOKEN = secret_for("workbench-token")
PROXY_SECRET = secret_for("edge-proxy")
DSC: dict[str, Any] = {"cancel_on_disconnect": True, "disconnect_grace_ms": 1000}


def _config_file(tmp_path: Path) -> Path:
    """Gateway YAML with one strategy and a same-host proxy listener (its secret is a configured credential)."""
    tree: dict[str, Any] = {
        "node_id": "1",
        "database": {"path": (tmp_path / "gw.db").as_posix()},
        "agent_listen": {"endpoints": ["tcp://127.0.0.1:0"]},
        "agents": {"htsc-01": {"provider": "htsc", "auth_token": TOK_A}},
        "accounts": {
            STOCK: {"agent_id": "htsc-01", "broker_account_id": "8880001", "account_type": "STOCK"},
            CREDIT: {"agent_id": "htsc-01", "broker_account_id": "8880002", "account_type": "CREDIT"},
        },
        "northbound": {
            "listeners": [
                {"url": "tcp://127.0.0.1:0"},
                {
                    "url": "ws://127.0.0.1:0/qgw",
                    "exposure": "wan",
                    "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET},
                },
            ]
        },
        "strategies": {"alpha1": {"secret": secret_for("alpha1"), "allowed_accounts": [STOCK], "can_trade": True}},
    }
    path = tmp_path / "gateway.yaml"
    path.write_text(yaml.safe_dump(tree, sort_keys=False), encoding="utf-8")
    return path


def _fake_web_module(serve_web: Callable[..., Any]) -> types.ModuleType:
    mod = types.ModuleType("qmt_gateway.web.server")
    mod.serve_web = serve_web  # type: ignore[attr-defined]
    mod.WebHandle = object  # type: ignore[attr-defined]
    return mod


# ============================================================================================== T-NB-PRO-33


def test_nb_pro_33_web_token_equal_to_a_secret_exits_2_without_listener(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-PRO-33: ``QGW_WEB_TOKEN`` equal to a strategy secret, the proxy secret or an Agent token → exit code 2
    before the service, the northbound layer or the Web server starts anything; stderr names the rule, never the
    credential. Positive control: a distinct token passes the check, the service start is the first step and its
    failure is reported as one sanitized line with exit code 1."""
    path = _config_file(tmp_path)
    started: list[str] = []

    class Sentinel(Exception):
        pass

    async def fake_service_start(cfg: GatewayConfig, **_kw: Any) -> GatewayService:
        started.append("service")
        raise Sentinel

    async def fake_start_northbound(*_a: Any, **_kw: Any) -> None:
        started.append("northbound")

    async def fake_serve_web(*_a: Any, **_kw: Any) -> None:
        started.append("web")

    monkeypatch.setattr(GatewayService, "start", fake_service_start)
    monkeypatch.setattr(runtime, "start_northbound", fake_start_northbound)
    monkeypatch.setitem(sys.modules, "qmt_gateway.web.server", _fake_web_module(fake_serve_web))
    monkeypatch.setattr(gw_main, "install_process_log_redaction", lambda *_a, **_kw: None)
    monkeypatch.setattr(web_main, "configure_event_loop_policy", lambda *_a, **_kw: None)
    monkeypatch.setattr(web_main, "install_shutdown_signals", lambda *_a: started.append("signals"))
    for token in (secret_for("alpha1"), PROXY_SECRET, TOK_A):
        monkeypatch.setenv("QGW_WEB_TOKEN", token)
        assert web_main.main(["-c", str(path), "--port", "0"]) == 2
        out = capsys.readouterr()
        assert out.err.strip() == "环境变量 QGW_WEB_TOKEN 不得与任何 Agent/策略/代理口令相同"
        assert token not in out.err + out.out
        assert started == []

    monkeypatch.setenv("QGW_WEB_TOKEN", WEB_TOKEN)
    assert web_main.main(["-c", str(path), "--port", "0"]) == 1
    assert capsys.readouterr().err == "qmt-gateway-web: startup failed (Sentinel)\n"
    assert started == ["signals", "service"]


# ============================================================================================== T-NB-PRO-34


# ============================================================================================== T-NB-PRO-44


# ============================================================================================== T-NB-ZMQ-20


def test_nb_zmq_20_windows_event_loop_policy_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-ZMQ-20: on win32, ZMQ endpoints select Selector policy while non-ZMQ keeps default; Linux uses uvloop."""
    import msgspec

    from qmt_gateway.config import NbQuoteChannelConfig

    policies_set: list[Any] = []
    fake_selector_policy = type("FakeSelectorPolicy", (), {})
    monkeypatch.setattr(asyncio, "set_event_loop_policy", lambda p: policies_set.append(p))
    monkeypatch.setattr(asyncio, "WindowsSelectorEventLoopPolicy", fake_selector_policy, raising=False)

    non_zmq_cfg = build_config(tmp_path / "no_zmq.db", listeners=[{"url": "tcp://127.0.0.1:0"}])
    zmq_listener_cfg = build_config(tmp_path / "zmq1.db", listeners=[{"url": "zmq+tcp://127.0.0.1:0"}])
    base_qch_cfg = build_config(tmp_path / "zmq2.db", listeners=[{"url": "tcp://127.0.0.1:0"}])
    assert base_qch_cfg.northbound is not None
    zmq_qch_cfg = msgspec.structs.replace(
        base_qch_cfg,
        northbound=msgspec.structs.replace(
            base_qch_cfg.northbound,
            quote_channel=NbQuoteChannelConfig(url="zmqpub+tcp://127.0.0.1:0"),
        ),
    )

    monkeypatch.setattr(sys, "platform", "win32")
    gw_main.configure_event_loop_policy(non_zmq_cfg)
    assert policies_set == []
    gw_main.configure_event_loop_policy(zmq_listener_cfg)
    assert len(policies_set) == 1 and isinstance(policies_set[0], fake_selector_policy)
    gw_main.configure_event_loop_policy(zmq_qch_cfg)
    assert len(policies_set) == 2 and isinstance(policies_set[1], fake_selector_policy)

    # Non-win32 tries uvloop when available.
    policies_set.clear()
    monkeypatch.setattr(sys, "platform", "linux")
    fake_uvloop = types.ModuleType("uvloop")
    fake_uvloop.EventLoopPolicy = lambda: "uvloop-policy"  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "uvloop", fake_uvloop)
    gw_main.configure_event_loop_policy(non_zmq_cfg)
    assert policies_set == ["uvloop-policy"]

    # Both gateway and workbench entrypoints pass cfg to configure_event_loop_policy.
    seen_cfgs: list[Any] = []
    cfg_path = _config_file(tmp_path)
    monkeypatch.setattr(gw_main, "configure_event_loop_policy", lambda c=None: seen_cfgs.append(("gw", c)))
    monkeypatch.setattr(web_main, "configure_event_loop_policy", lambda c=None: seen_cfgs.append(("web", c)))
    monkeypatch.setattr(gw_main.asyncio, "run", lambda coro: (coro.close(), None)[1])
    assert gw_main.main(["-c", str(cfg_path)]) == 0
    monkeypatch.setenv("QGW_WEB_TOKEN", WEB_TOKEN)
    monkeypatch.setitem(sys.modules, "qmt_gateway.web.server", _fake_web_module(lambda *_a, **_kw: None))
    monkeypatch.setattr(web_main.asyncio, "run", lambda coro: (coro.close(), None)[1])
    assert web_main.main(["-c", str(cfg_path), "--port", "0"]) == 0
    assert [tag for tag, _ in seen_cfgs] == ["gw", "web"]
    assert all(isinstance(c, GatewayConfig) for _, c in seen_cfgs)
