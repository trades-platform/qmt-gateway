"""Unit tests for YAML config loading, AST env expansion, cross-validation, and Authenticator."""

from __future__ import annotations

import hmac
from pathlib import Path
from unittest.mock import patch

import pytest

from qmt_gateway.config import ResolvedWorkerRunner, load_config, load_config_text, resolve_worker_runner
from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.core.strategy_registry import validate_strategy_id
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol.handshake import Authenticator

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def test_cfg_01_example_yaml_and_unknown_keys() -> None:
    env = {
        "QGW_AGENT_HTSC01_TOKEN": "htsc01_example_token_at_least_32_characters_long",
        "QGW_AGENT_GJ01_TOKEN": "gj01_example_token_at_least_32_characters_long_x",
        "QGW_STRAT_ALPHA1_SECRET": "Alpha1-example_SECRET_0123456789abcdefghijKLMN",
    }
    cfg = load_config(REPO_ROOT / "config" / "gateway.example.yaml", env=env)
    assert cfg.node_id == "1"
    assert len(cfg.accounts) == 3
    assert cfg.agent_listen.link_churn.threshold == 4
    assert cfg.northbound is not None
    assert [lc.url for lc in cfg.northbound.listeners] == ["tcp://127.0.0.1:7201"]
    assert cfg.strategies["alpha1"].secret == env["QGW_STRAT_ALPHA1_SECRET"]

    with pytest.raises(ConfigError, match="link_churn.threshold"):
        load_config_text(
            """
node_id: "1"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
  link_churn: {threshold: 1}
agents: {}
accounts: {}
"""
        )

    for bad_key in ("shared_token: x", "admin: {}", "strategy_channels: {}"):
        bad = f"""
node_id: "1"
{bad_key}
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents: {{}}
accounts: {{}}
"""
        with pytest.raises(ConfigError):
            load_config_text(bad)

    # `strategies: {}` without `northbound` is valid (northbound disabled).
    empty = load_config_text(
        """
node_id: "1"
strategies: {}
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents: {}
accounts: {}
"""
    )
    assert empty.strategies == {} and empty.northbound is None

    nb_base = """
node_id: "1"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents:
  a1: {{provider: htsc, auth_token: "agent_token_must_be_at_least_32_chars_long"}}
accounts:
  acc_1: {{agent_id: a1, broker_account_id: "8880001", account_type: STOCK}}
northbound:
{extra}  listeners:
    - {listener}
strategies:
  alpha1: {{{strategy}}}
"""
    tcp = '{url: "tcp://127.0.0.1:7201"}'
    good = 'secret: "${ENV:QGW_STRAT_ALPHA1_SECRET}", allowed_accounts: [acc_1], can_trade: true'
    assert load_config_text(nb_base.format(extra="", listener=tcp, strategy=good), env=env).strategies
    for extra, listener, strategy in (
        ("", '{url: "tcp://127.0.0.1:7201", bogus: 1}', good),  # unknown key inside northbound.listeners[]
        ("  shared_token: x\n", tcp, good),  # unknown key inside northbound
        ("", tcp, good + ", role: admin"),  # unknown keys inside strategies.alpha1
        ("", tcp, good + ", auth_token: x"),
        ("", tcp, 'secret: "${ENV:QGW_STRAT_ALPHA1_SECRET}", allowed_accounts: [acc_1]'),  # missing can_trade
    ):
        with pytest.raises(ConfigError):
            load_config_text(nb_base.format(extra=extra, listener=listener, strategy=strategy), env=env)

    # Golden config samples: every valid_* loads, every invalid_* is rejected.
    golden_env = {
        "GOLDEN_SPECIAL_TOKEN": 'a#b:c"d*e!f_0123456789_0123456789_xyz',
        "GOLDEN_AGENT_TOKEN": "golden_agent_token_at_least_32_characters",
        "GOLDEN_STRAT_SECRET": "Golden-strategy_SECRET_0123456789abcdefghijk",
        "GOLDEN_PROXY_SECRET": "Golden-proxy_SECRET_0123456789abcdefghijklmn",
    }
    samples = sorted((REPO_ROOT / "tests" / "fixtures" / "wire_golden" / "config").glob("*.yaml"))
    assert any(p.name.startswith("valid_northbound") for p in samples)
    assert sum(p.name.startswith("invalid_northbound") or p.name.startswith("invalid_strategy") for p in samples) >= 4
    for sample in samples:
        if sample.name.startswith("valid_"):
            for plat in ("linux", "win32"):
                load_config(sample, env=golden_env, platform=plat)
        else:
            assert sample.name.startswith("invalid_"), sample.name
            with pytest.raises(ConfigError):
                load_config(sample, env=golden_env)


def test_cfg_02_post_parse_env_expansion_special_chars_and_no_leak() -> None:
    secret = 'tok#with:colon"quote*star!bang_and_32_plus_chars'
    yaml_text = """
node_id: "1"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents:
  htsc-01: {provider: htsc, auth_token: "${ENV:MY_SECRET}"}
accounts:
  htsc_stock_01: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}
quotes:
  source_agents: [htsc-01]
"""
    cfg = load_config_text(yaml_text, env={"MY_SECRET": secret})
    assert cfg.agents["htsc-01"].auth_token == secret

    # Missing env error mentions variable name only, never leaks unrelated env values
    with pytest.raises(ConfigError) as exc:
        load_config_text(yaml_text, env={"OTHER": "TOP_SECRET_VALUE"})
    assert "MY_SECRET" in str(exc.value)
    assert "TOP_SECRET_VALUE" not in str(exc.value)


def test_cfg_03_and_aut_11_and_acc_02_cross_validations() -> None:
    base = """
node_id: "{node_id}"
agent_listen:
  endpoints: {endpoints}
agents:
  a1: {{provider: htsc, auth_token: "{tok1}"}}
  a2: {{provider: htsc, auth_token: "{tok2}"}}
accounts:
  acc_1: {{agent_id: a1, broker_account_id: "{ba1}", account_type: STOCK}}
  acc_2: {{agent_id: a2, broker_account_id: "{ba2}", account_type: STOCK}}
orders:
  remark_max_len: {remark_max_len}
recon:
  grace_ms: {grace_ms}
  requery_ms: {requery_ms}
  trading_hours: {trading_hours}
quotes:
  source_agents: {source_agents}
"""
    t1 = "token_one_must_be_at_least_32_characters_long"
    t2 = "token_two_must_be_at_least_32_characters_long"

    def _make(**kw: object) -> str:
        params: dict[str, object] = {
            "node_id": "1",
            "endpoints": '["tcp://127.0.0.1:7101"]',
            "tok1": t1,
            "tok2": t2,
            "ba1": "8880001",
            "ba2": "8880002",
            "remark_max_len": 24,
            "grace_ms": 30000,
            "requery_ms": 5000,
            "trading_hours": '["09:15-11:30", "13:00-15:30"]',
            "source_agents": "[a1]",
        }
        params.update(kw)
        return base.format(**params)

    # Valid baseline
    assert load_config_text(_make()).node_id == "1"

    # Short token (<32)
    with pytest.raises(ConfigError):
        load_config_text(_make(tok1="too_short"))
    # Duplicate token across principals
    with pytest.raises(ConfigError):
        load_config_text(_make(tok2=t1))
    # T-ACC-02: duplicate (provider, broker_account_id, account_type)
    with pytest.raises(ConfigError):
        load_config_text(_make(ba2="8880001"))
    # remark_max_len < 11
    with pytest.raises(ConfigError):
        load_config_text(_make(remark_max_len=10))
    # grace_ms < 2 * requery_ms
    with pytest.raises(ConfigError):
        load_config_text(_make(grace_ms=9000, requery_ms=5000))
    # Overlapping trading hours
    with pytest.raises(ConfigError):
        load_config_text(_make(trading_hours='["09:15-11:30", "11:00-15:00"]'))
    # Removed transport and configuration key must both fail.
    with pytest.raises(ConfigError, match="removed"):
        load_config_text(_make(endpoints='["zmq+tcp://127.0.0.1:7111"]'))
    with pytest.raises(ConfigError, match="unknown field .*zmq_allow_ips"):
        load_config_text(_make().replace("agent_listen:\n", "agent_listen:\n  zmq_allow_ips: []\n"))
    # Unknown quote source agent
    with pytest.raises(ConfigError):
        load_config_text(_make(source_agents="[missing-agent]"))


def test_aut_04_constant_time_compare_digest_for_known_and_unknown() -> None:
    auth = Authenticator({("agent", "htsc-01"): "a" * 32})
    calls: list[int] = []
    real_cmp = hmac.compare_digest

    def spy(a: bytes, b: bytes) -> bool:
        calls.append(1)
        return real_cmp(a, b)

    with patch("qmt_gateway.protocol.handshake.hmac.compare_digest", side_effect=spy):
        assert auth.verify("agent", "htsc-01", "a" * 32) is True
        assert auth.verify("agent", "htsc-01", "b" * 32) is False
        assert auth.verify("agent", "unknown-agent", "a" * 32) is False
    assert len(calls) == 3


def test_carbon_p1_4_and_p2_3_utf8_bom_and_strict_config(tmp_path: Path) -> None:
    """Carbon P1-4: UTF-8 BOM YAML supported; Carbon P2-3: strict=True forbids implicit scalar coercion."""
    yaml_text = """
node_id: "1"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
  auth_timeout_ms: 3000
agents:
  htsc-01: {provider: htsc, auth_token: "token_one_must_be_at_least_32_characters_long"}
accounts:
  htsc_stock_01: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}
quotes:
  source_agents: [htsc-01]
"""
    bom_path = tmp_path / "gateway_bom.yaml"
    bom_path.write_bytes(b"\xef\xbb\xbf" + yaml_text.encode("utf-8"))
    cfg = load_config(bom_path)
    assert cfg.node_id == "1" and cfg.agent_listen.auth_timeout_ms == 3000

    # strict=True must reject string "3000" for integer field auth_timeout_ms
    bad_str_int = yaml_text.replace("auth_timeout_ms: 3000", 'auth_timeout_ms: "3000"')
    with pytest.raises(ConfigError):
        load_config_text(bad_str_int)

    # strict=True must reject int 1 for boolean field logging.json
    bad_int_bool = yaml_text + "\nlogging:\n  json: 1\n"
    with pytest.raises(ConfigError):
        load_config_text(bad_int_bool)


def test_worker_runner_resolution_and_field_limits(tmp_path: Path) -> None:
    db = f'database: {{path: "{(tmp_path / "gw.db").as_posix()}"}}\n'
    memory = 'database: {path: ":memory:"}\n'
    dirs = f'state_root: "{(tmp_path / "s").as_posix()}", log_root: "{(tmp_path / "l").as_posix()}"'

    def resolve(text: str) -> ResolvedWorkerRunner:
        return resolve_worker_runner(load_config_text('node_id: "1"\n' + text))

    # Omitted means auto, which needs no northbound listener.
    r = resolve(db + "timezone: UTC\n")
    assert (r.enabled, r.reason, r.timezone) == (True, None, "UTC")
    assert (r.state_root, r.log_root) == (tmp_path / "worker_state", tmp_path / "worker_logs")
    for text, reason in (
        (memory, "memory_db"),
        (memory + f"worker_runner: {{{dirs}}}\n", "memory_db"),
        (db + "worker_runner: {enabled: false}\n", "disabled_by_config"),
    ):
        r = resolve(text)
        assert (r.enabled, r.reason) == (False, reason), text
    assert resolve(memory + f"worker_runner: {{enabled: true, {dirs}}}\n").enabled is True
    limits = "stop_grace_s: 1, unresponsive_restart_s: 0, env_allowlist: [DATA_TOKEN, DEBUG]"
    assert resolve(db + f"worker_runner: {{{limits}}}\n").enabled is True

    same = (tmp_path / "same").as_posix()
    for text, match in (
        ("worker_runner: {enabled: yes_please}", "enabled"),
        (f'worker_runner: {{state_root: "{same}", log_root: "{same}/../same"}}', "log_root must differ"),
        (f'worker_runner: {{state_root: "{(tmp_path / "strategy_state").as_posix()}"}}', "state_root must differ"),
        (f'worker_runner: {{log_root: "{same}"}}\nlogging: {{strategy_log_root: "{same}"}}', "log_root must differ"),
        ("worker_runner: {start_timeout_s: 4}", "start_timeout_s"),
        ("worker_runner: {stop_grace_s: 16}", "stop_grace_s"),
        ("worker_runner: {unresponsive_restart_s: 59}", "unresponsive_restart_s"),
        ("worker_runner: {backoff_s: []}", "backoff_s"),
        ("worker_runner: {backoff_s: [0]}", "backoff_s"),
        ("worker_runner: {crash_loop: {max_crashes: 0}}", "max_crashes"),
        ("worker_runner: {log_segment_mb: 101}", "log_segment_mb"),
        ("worker_runner: {log_max_segments: 1}", "log_max_segments"),
        ("worker_runner: {stderr_max_mb: 0}", "stderr_max_mb"),
        ("worker_runner: {runs_retention_days: 366}", "runs_retention_days"),
        ("worker_runner: {env_allowlist: [QGW_WEB_TOKEN]}", "QGW_"),
        ("worker_runner: {windows_job: never}", "windows_job"),
        ("worker_runner: {workers_dir: x}", "unknown field"),
    ):
        with pytest.raises(ConfigError, match=match):
            resolve(db + text + "\n")
    with pytest.raises(ConfigError, match="in-memory database"):
        resolve(memory + "worker_runner: {enabled: true}\n")


def test_metrics_limits_do_not_reject_a_config_without_the_section() -> None:
    def load(metrics: str, place_order_ms: int = 3000) -> None:
        load_config_text(
            'node_id: "1"\nagent_listen: {endpoints: ["tcp://127.0.0.1:7101"], '
            f"rpc_timeouts_ms: {{place_order: {place_order_ms}}}}}\n{metrics}\n"
        )

    load("", place_order_ms=15_000)  # the default alert threshold adapts to a long RPC timeout
    load("metrics: {alerts: {unconfirmed_timeout_s: 0}}", place_order_ms=15_000)
    load("metrics: {alerts: {unconfirmed_timeout_s: 5}}")
    for text, match in (
        ("metrics: {alerts: {unconfirmed_timeout_s: 4}}", "unconfirmed_timeout_s"),
        ("metrics: {store: {retention_days: 91}}", "retention_days"),
        ("metrics: {store: {min_free_bytes: 2, resume_free_bytes: 1}}", "min_free_bytes"),
    ):
        with pytest.raises(ConfigError, match=match):
            load(text)


def test_worker_prefix_is_reserved_for_new_strategies() -> None:
    text = (
        'node_id: "1"\nagents: {a: {provider: htsc, auth_token: "' + "Ag3nt_token-" * 4 + '"}}\n'
        "accounts: {acc: {agent_id: a, broker_account_id: '1', account_type: STOCK}}\n"
        "strategies: {%s: {secret: abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJ, allowed_accounts: [acc], "
        "can_trade: false}}\n"
    )
    for sid in ("wk_sync", "WK_Sync"):
        with pytest.raises(ConfigError, match="reserved for background workers"):
            load_config_text(text % sid)
        with pytest.raises(GatewayError) as refused:
            validate_strategy_id(sid)
        assert (refused.value.code, refused.value.data) == (E_INVALID_PARAM, {"field": "sid"})
    assert "wks" in load_config_text(text % "wks").strategies
