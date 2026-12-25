"""Northbound and strategy configuration validation (design D6, D19, D22).

IDs: T-NB-CFG-01..24, T-NB-CFG-26, T-NB-CFG-28, T-NB-CFG-29.
T-NB-CFG-25 / T-NB-CFG-27 need ``start_northbound`` and live with the northbound runtime tests.
"""

from __future__ import annotations

import copy
import re
import traceback
from typing import Any

import pytest
import yaml

from qmt_gateway.config import GatewayConfig, load_config_text
from qmt_gateway.errors import ConfigError

AGENT_TOKEN = "agent_token_htsc01_at_least_32_characters"
STRAT_SECRET = "Strat-alpha1_SECRET_0123456789abcdefghijklmn"
STRAT_SECRET_B = "Strat-beta22_SECRET_0123456789ABCDEFGHIJKLMN"
PROXY_SECRET = "Proxy-edge01_SECRET_0123456789abcdefghijklmn"
PROXY_SECRET_B = "Proxy-edge02_SECRET_9876543210zyxwvutsrqponm"
ALL_SECRETS = (AGENT_TOKEN, STRAT_SECRET, STRAT_SECRET_B, PROXY_SECRET, PROXY_SECRET_B)

TLS_FILES: dict[str, Any] = {"cert_file": "/etc/qgw/tls/server.crt", "key_file": "/etc/qgw/tls/server.key"}
MTLS: dict[str, Any] = {**TLS_FILES, "client_auth": "required", "client_ca_file": "/etc/qgw/tls/clients-ca.crt"}
TCP: dict[str, Any] = {"url": "tcp://127.0.0.1:7201"}
WS: dict[str, Any] = {"url": "ws://127.0.0.1:7280/qgw"}
TLS_LAN: dict[str, Any] = {"url": "tls://0.0.0.0:7443", "exposure": "lan", "tls": dict(TLS_FILES)}
WSS_WAN: dict[str, Any] = {"url": "wss://0.0.0.0:8443/qgw", "exposure": "wan", "tls": dict(MTLS)}
PROXY: dict[str, Any] = {"trusted": ["127.0.0.1/32", "::1/128"], "secret": PROXY_SECRET}
WS_PROXY: dict[str, Any] = {"url": "ws://127.0.0.1:7281/qgw", "exposure": "wan", "proxy": dict(PROXY)}
UNIX: dict[str, Any] = {"url": "unix:///run/qgw/nb.sock"}
NPIPE: dict[str, Any] = {"url": "npipe://./pipe/qgw-nb"}


ZMQ_CURVE_FILES: dict[str, Any] = {
    "public_key_file": "/etc/qgw/curve/server.pub",
    "secret_key_file": "/etc/qgw/curve/server.key",
}
ZMQ_LOOPBACK: dict[str, Any] = {"url": "zmq+tcp://127.0.0.1:7211"}
ZMQ_LAN: dict[str, Any] = {"url": "zmq+tcp://0.0.0.0:7211", "exposure": "lan", "zmq": {"curve": dict(ZMQ_CURVE_FILES)}}
ZMQ_PUB_LOOPBACK: dict[str, Any] = {"url": "zmqpub+tcp://127.0.0.1:7311"}
ZMQ_PUB_LAN: dict[str, Any] = {"url": "zmqpub+tcp://0.0.0.0:7311", "exposure": "lan", "curve": dict(ZMQ_CURVE_FILES)}
Z85_PUB_A = "rq:rM>}U?@Lns47E1%kR.o@n%FcmmsL/@{H8]yf7"
Z85_PUB_B = "Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID"


def _strategy(**kw: Any) -> dict[str, Any]:
    return {"secret": STRAT_SECRET, "allowed_accounts": ["htsc_stock_01"], "can_trade": True, **kw}


def _tree(*listeners: dict[str, Any], **northbound: Any) -> dict[str, Any]:
    return {
        "node_id": "1",
        "agent_listen": {"endpoints": ["tcp://127.0.0.1:7101"]},
        "agents": {"htsc-01": {"provider": "htsc", "auth_token": AGENT_TOKEN}},
        "accounts": {
            "htsc_stock_01": {"agent_id": "htsc-01", "broker_account_id": "8880001", "account_type": "STOCK"},
            "htsc_credit_01": {"agent_id": "htsc-01", "broker_account_id": "8880002", "account_type": "CREDIT"},
        },
        "northbound": {"listeners": [copy.deepcopy(lc) for lc in (listeners or (TCP,))], **northbound},
        "strategies": {"alpha1": _strategy()},
    }


def _with(tree: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """Deep-copied tree with dotted-path overrides (``None`` deletes the key)."""
    out = copy.deepcopy(tree)
    for dotted, value in changes.items():
        node = out
        *parents, leaf = dotted.split("__")
        for key in parents:
            node = node.setdefault(key, {})
        if value is None:
            node.pop(leaf, None)
        else:
            node[leaf] = value
    return out


def _ok(tree: dict[str, Any], *, platform: str = "linux") -> GatewayConfig:
    return load_config_text(yaml.safe_dump(tree), env={}, platform=platform)


def _bad(tree: dict[str, Any], match: str | None = None, *, platform: str = "linux") -> str:
    with pytest.raises(ConfigError) as info:
        load_config_text(yaml.safe_dump(tree), env={}, platform=platform)
    msg = str(info.value)
    for secret in ALL_SECRETS:
        assert secret not in msg
    if match is not None:
        assert re.search(match, msg), (match, msg)
    return msg


def test_nb_cfg_01_scheme_whitelist_and_zmq_rejected() -> None:
    """T-NB-CFG-01: unix/npipe/tcp/ws/tls/wss/zmq+tcp are accepted; other zmq+* variants are rejected."""
    matrix = _tree(UNIX, TCP, WS, TLS_LAN, WSS_WAN, NPIPE, ZMQ_LOOPBACK)
    cfg = _ok(matrix)
    assert cfg.northbound is not None
    assert [lc.endpoint().scheme for lc in cfg.northbound.listeners] == [
        "unix",
        "tcp",
        "ws",
        "tls",
        "wss",
        "npipe",
        "zmq+tcp",
    ]
    for url in ("zmq+ipc:///run/qgw/x", "ZMQ+IPC:///run/qgw/x", "zmqpub+tcp://127.0.0.1:7311"):
        _bad(_tree({"url": url}), r"unsupported zmq scheme")
    for url in ("http://127.0.0.1:7201", "udp://127.0.0.1:7201", "inproc://x", "127.0.0.1:7201", "tcp6://[::1]:1"):
        _bad(_tree({"url": url}), r"unsupported northbound scheme")


def test_nb_cfg_02_agent_link_rejects_northbound_schemes() -> None:
    """T-NB-CFG-02: agent_listen.endpoints keeps tcp/npipe only (rejects northbound schemes incl. zmq+tcp)."""
    for ep in (
        "tls://0.0.0.0:7101",
        "unix:///run/qgw/a.sock",
        "ws://127.0.0.1:7101/a",
        "wss://0.0.0.0:7101/a",
        "zmq+tcp://0.0.0.0:7111",
    ):
        _bad(_with(_tree(), agent_listen__endpoints=[ep]), r"only accepts tcp/npipe")
    ok = _ok(_with(_tree(), agent_listen__endpoints=["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"]))
    assert ok.agent_listen.endpoints == ["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"]


def test_nb_cfg_03_plaintext_non_loopback_or_wildcard_rejected() -> None:
    """T-NB-CFG-03: plaintext tcp/ws must bind 127.0.0.0/8 or ::1 (no switch can relax this)."""
    for url in (
        "tcp://0.0.0.0:7201",
        "ws://[::]:7280/qgw",
        "ws://192.168.1.5:7280/qgw",
        "tcp://10.0.0.1:7201",
        "tcp://[2001:db8::1]:7201",
    ):
        msg = _bad(_tree({"url": url}), r"plaintext (tcp|ws):// listeners must bind")
        assert url.split("//")[1].split("/")[0] not in msg
    for url in ("tcp://127.0.0.1:7201", "tcp://[::1]:7201", "tcp://127.0.0.2:7202", "ws://127.0.0.1:7280/qgw"):
        _ok(_tree({"url": url}))


def test_nb_cfg_04_host_names_and_non_canonical_literals_rejected() -> None:
    """T-NB-CFG-04: host names, 127.1, IPv4-mapped/zoned/non-canonical IPv6, userinfo and dot segments rejected."""
    for listener in (
        {"url": "tcp://localhost:7201"},
        {"url": "tcp://127.1:7201"},
        {"url": "tcp://127.000.0.1:7201"},
        {"url": "tcp://[::ffff:127.0.0.1]:7201"},
        {"url": "tcp://[::ffff:7f00:1]:7201"},
        {"url": "tcp://[fe80::1%25eth0]:7201"},
        {"url": "tcp://[0:0:0:0:0:0:0:1]:7201"},
        {"url": "tls://gw.example.com:7443", "exposure": "lan", "tls": TLS_FILES},
        {"url": "wss://[::FFFF:a00:1]:8443/qgw", "exposure": "wan", "tls": MTLS},
        {"url": "wss://user:pass@0.0.0.0:8443/qgw", "exposure": "wan", "tls": MTLS},
        {"url": "ws://127.0.0.1:7280/a/../qgw"},
        {"url": "ws://127.0.0.1:7280//qgw"},
    ):
        msg = _bad(_tree(listener))
        assert "pass" not in msg and "example.com" not in msg, msg
    _ok(_tree({"url": "tls://[2001:db8::5]:7443", "exposure": "lan", "tls": TLS_FILES}))


def test_nb_cfg_05_exposure_required_or_forbidden() -> None:
    """T-NB-CFG-05: tls/wss/proxied ws need exposure lan|wan; local listeners reject lan/wan."""
    for listener in (TLS_LAN, WSS_WAN, WS_PROXY):
        _bad(_tree(_with(listener, exposure=None)), r"exposure is required")
        _bad(_tree(_with(listener, exposure="local")), r"exposure is required")
        _bad(_tree(_with(listener, exposure="public")), r"exposure must be one of")
    for listener in (TCP, WS, UNIX, NPIPE):
        for exposure in ("lan", "wan"):
            _bad(_tree(_with(listener, exposure=exposure)), r"always local")
        assert _ok(_tree(_with(listener, exposure="local"))).northbound is not None
    cfg = _ok(_tree(TCP, WS_PROXY, TLS_LAN))
    assert cfg.northbound is not None
    assert [(lc.pool(), lc.effective_exposure()) for lc in cfg.northbound.listeners] == [
        ("local", "local"),
        ("remote", "wan"),
        ("remote", "lan"),
    ]


def test_nb_cfg_06_wan_requires_mtls_and_tls13() -> None:
    """T-NB-CFG-06: exposure wan without client_auth required or with TLSv1_2 is rejected."""
    for listener in (
        _with(WSS_WAN, tls__client_auth="optional"),
        _with(WSS_WAN, tls__client_auth="none", tls__client_ca_file=None),
        _with(WSS_WAN, tls__min_version="TLSv1_2"),
        {"url": "tls://0.0.0.0:7443", "exposure": "wan", "tls": TLS_FILES},
    ):
        _bad(_tree(listener), r"exposure wan requires tls.client_auth: required and tls.min_version: TLSv1_3")
    _ok(_tree(_with(TLS_LAN, tls__min_version="TLSv1_2", tls__client_auth="none")))
    _ok(_tree({"url": "tls://0.0.0.0:7443", "exposure": "wan", "tls": MTLS}))
    _bad(_tree(_with(TLS_LAN, tls__min_version="TLSv1_1")), r"min_version must be")
    _bad(_tree(_with(TLS_LAN, tls__client_auth="maybe")), r"client_auth must be one of")


@pytest.mark.parametrize(
    ("tree", "match"),
    [
        pytest.param(_tree(_with(TLS_LAN, tls__client_auth="optional")), r"client_ca_file is required", id="opt_no_ca"),
        pytest.param(
            _tree(_with(TLS_LAN, tls__client_auth="optional", tls__client_ca_file="")),
            r"client_ca_file is required",
            id="opt_empty_ca",
        ),
        pytest.param(_tree(_with(TLS_LAN, tls__client_auth="required")), r"client_ca_file is required", id="req_no_ca"),
        pytest.param(
            _tree(_with(TLS_LAN, tls__client_auth="required", tls__client_ca_file="")),
            r"client_ca_file is required",
            id="req_empty_ca",
        ),
        pytest.param(_tree(_with(TLS_LAN, tls__cert_file="")), r"cert_file and key_file are required", id="no_cert"),
        pytest.param(_tree({"url": "tls://0.0.0.0:7443", "exposure": "lan"}), r"tls section is required", id="no_tls"),
        pytest.param(
            _tree(_with(TLS_LAN, tls__crl_file="/etc/qgw/crl.pem")), r"crl_file requires client_auth", id="crl"
        ),
        pytest.param(_tree(_with(TLS_LAN, proxy=dict(PROXY))), r"proxy: section not allowed", id="proxy_on_tls"),
        pytest.param(_tree(_with(WSS_WAN, proxy=dict(PROXY))), r"proxy: section not allowed", id="proxy_on_wss"),
        pytest.param(_tree(_with(TCP, proxy=dict(PROXY))), r"proxy: section not allowed", id="proxy_on_tcp"),
        pytest.param(
            _with(
                _tree({"url": "npipe://./pipe/QGW"}),
                agent_listen__endpoints=["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"],
            ),
            r"npipe name conflicts",
            id="npipe_agent_ci_conflict",
        ),
        pytest.param(
            _tree(NPIPE, {"url": "npipe://./pipe/QGW-NB"}), r"npipe name conflicts", id="npipe_nb_ci_conflict"
        ),
        pytest.param(_tree(UNIX, UNIX), r"unix socket path duplicates", id="unix_dup"),
        pytest.param(
            _tree({"url": "unix:///run/qgw/" + "s" * 90}), r"unix socket path exceeds 92 bytes", id="unix_len"
        ),
        pytest.param(_tree({"url": "unix://run/qgw/nb.sock"}), r"invalid endpoint URL", id="unix_bad_url"),
    ],
)
def test_nb_cfg_listener_rejections(tree: dict[str, Any], match: str) -> None:
    _bad(tree, match)


def test_nb_cfg_listener_valid_tls_proxy_and_ipc_combinations() -> None:
    for mode in ("optional", "required"):
        _ok(_tree(_with(TLS_LAN, tls__client_auth=mode, tls__client_ca_file="/etc/qgw/ca.crt")))
        _ok(_tree(_with(TLS_LAN, tls__client_auth=mode, tls__client_ca_file="/etc/qgw/ca.crt", tls__crl_file="/c")))
    _ok(_tree(_with(TLS_LAN, tls__crl_file="")))
    cfg = _ok(_tree(WS_PROXY))
    assert cfg.northbound is not None
    proxy = cfg.northbound.listeners[0].proxy
    assert proxy is not None and proxy.to_settings().trusted == ("127.0.0.1/32", "::1/128")
    _ok(
        _with(
            _tree(NPIPE, {"url": "npipe://./pipe/qgw-nb2"}),
            agent_listen__endpoints=["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"],
        )
    )
    _ok(_tree(UNIX, {"url": "unix:///run/qgw/nb2.sock"}))


def test_nb_cfg_09_section_ownership() -> None:
    """T-NB-CFG-09: tls only on tls/wss, ws only on ws/wss, proxy only on ws, unix/npipe on their scheme,
    tuning only on tcp/tls/ws/wss."""
    sections: dict[str, Any] = {
        "tls": dict(TLS_FILES),
        "ws": {"allowed_origins": []},
        "proxy": dict(PROXY),
        "unix": {"mode": "0600"},
        "npipe": {"backlog": 4},
        "tuning": {"sndbuf": 65536},
    }
    hosts: dict[str, dict[str, Any]] = {
        "tcp": TCP,
        "ws": WS,
        "tls": TLS_LAN,
        "wss": WSS_WAN,
        "unix": UNIX,
        "npipe": NPIPE,
    }
    allowed = {
        "tls": {"tls", "wss"},
        "ws": {"ws", "wss"},
        "proxy": {"ws"},
        "unix": {"unix"},
        "npipe": {"npipe"},
        "tuning": {"tcp", "tls", "ws", "wss"},
    }
    for section, body in sections.items():
        for scheme, base in hosts.items():
            listener = copy.deepcopy(base)
            listener[section] = copy.deepcopy(MTLS if section == "tls" and scheme == "wss" else body)
            if section == "proxy" and scheme == "ws":
                listener["exposure"] = "wan"
            if scheme in allowed[section]:
                _ok(_tree(listener))
            else:
                _bad(_tree(listener), rf"\.{section}: section not allowed on {scheme}://")


def test_nb_cfg_11_proxy_trusted_loopback_only() -> None:
    """T-NB-CFG-11: proxy.trusted must be non-empty and every entry a loopback CIDR."""
    for trusted in (
        [],
        ["10.0.0.0/24"],
        ["127.0.0.1/32", "10.0.0.0/24"],
        ["0.0.0.0/0"],
        ["::/0"],
        ["126.0.0.0/7"],
        ["::ffff:127.0.0.1/128"],
        ["garbage"],
    ):
        _bad(_tree(_with(WS_PROXY, proxy__trusted=trusted)), r"proxy\.trusted")
    for trusted in (["127.0.0.1/32"], ["::1/128"], ["127.0.0.0/8", "::1"]):
        _ok(_tree(_with(WS_PROXY, proxy__trusted=trusted)))


def test_nb_cfg_12_proxy_secret_missing_or_weak() -> None:
    """T-NB-CFG-12: proxy.secret is mandatory and follows the strategy secret rules; never echoed."""
    _bad(_tree(_with(WS_PROXY, proxy__secret=None)), r"missing required field 'secret'")
    for weak in ("", PROXY_SECRET[:42], "ab" * 25, PROXY_SECRET[:-1] + "+", PROXY_SECRET[:-1] + " "):
        msg = _bad(_tree(_with(WS_PROXY, proxy__secret=weak)), r"proxy\.secret must")
        assert weak not in msg or not weak
    _bad(_tree(_with(WS_PROXY, proxy__cert_files=["/a", "/b", "/c", "/d", "/e"])), r"at most 4")
    _ok(_tree(_with(WS_PROXY, proxy__cert_files=["/a", "/b", "/c", "/d"])))


def test_nb_cfg_13_unix_mode_without_other_bits() -> None:
    """T-NB-CFG-13: unix.mode must match ^0?[0-7]{3}$ and must not grant any permission to other."""
    for mode in ("0601", "0602", "0604", "0777", "607"):
        _bad(_tree(_with(UNIX, unix={"mode": mode})), r"unix\.mode must not grant any permission to other")
    for mode in ("0o600", "0800", "06000", "rw", ""):
        _bad(_tree(_with(UNIX, unix={"mode": mode})), r"unix\.mode must be an octal string")
    _bad(_tree(_with(UNIX, unix={"mode": 384})), r"expected str, got int")  # unquoted 0600 is a YAML int
    _bad(_tree(_with(UNIX, unix={"allowed_uids": [-1]})), r"allowed_uids\[0\]")
    for mode in ("0600", "0660", "0640", "600", "0700"):
        cfg = _ok(_tree(_with(UNIX, unix={"mode": mode, "allowed_uids": [1000]})))
        assert cfg.northbound is not None
        unix = cfg.northbound.listeners[0].unix
        assert unix is not None and unix.to_settings().mode == int(mode, 8)


def test_nb_cfg_14_endpoint_conflicts() -> None:
    """T-NB-CFG-14: same port with equal or wildcard address (per family), or an Agent host name, conflicts."""
    conflicts = (
        (["tcp://127.0.0.1:7101"], [{"url": "tcp://127.0.0.1:7101"}]),
        (["tcp://0.0.0.0:7101"], [{"url": "tcp://127.0.0.1:7101"}]),
        (["tcp://127.0.0.1:7101"], [_with(TLS_LAN, url="tls://0.0.0.0:7101")]),
        (["tcp://[::]:7101"], [{"url": "tcp://[::1]:7101"}]),
        (["tcp://gateway-host:7101"], [{"url": "tcp://127.0.0.1:7101"}]),
        (["tcp://gateway-host:7101"], [{"url": "tcp://[::1]:7101"}]),
        (["tcp://127.0.0.1:7101"], [TCP, TCP]),
        (["tcp://127.0.0.1:7101"], [TLS_LAN, {"url": "ws://127.0.0.1:7443/qgw"}]),
        (["tcp://127.0.0.1:7101"], [_with(TLS_LAN, url="tls://[::]:7443"), _with(WSS_WAN, url="wss://[::1]:7443/x")]),
    )
    for agent_eps, listeners in conflicts:
        msg = _bad(_with(_tree(*listeners), agent_listen__endpoints=agent_eps), r"conflicts with")
        assert "gateway-host" not in msg and "7101" not in msg and "7443" not in msg
    no_conflicts = (
        (["tcp://0.0.0.0:7101"], [{"url": "tcp://[::1]:7101"}]),
        (["tcp://127.0.0.1:7101"], [{"url": "tcp://127.0.0.2:7101"}]),
        (["tcp://127.0.0.1:0"], [{"url": "tcp://127.0.0.1:0"}, {"url": "ws://127.0.0.1:0/qgw"}]),
        (["tcp://gateway-host:7101"], [TCP]),
        (["tcp://127.0.0.1:7101"], [TLS_LAN, _with(TLS_LAN, url="tls://[::]:7443")]),
    )
    for agent_eps, listeners in no_conflicts:
        _ok(_with(_tree(*listeners), agent_listen__endpoints=agent_eps))


def test_nb_cfg_17_listeners_require_strategies() -> None:
    """T-NB-CFG-17 (updated in v3 R§9.1): non-empty listeners allow empty strategies so a fresh DB can boot."""
    assert _ok(_with(_tree(), strategies={})).strategies == {}
    assert _ok(_with(_tree(), northbound__listeners=[], strategies={})).strategies == {}
    assert _ok(_with(_tree(), northbound=None, strategies={})).northbound is None
    assert _ok(_with(_tree(), northbound__listeners=[])).strategies


def test_nb_cfg_18_strategy_id_regex_and_wb_prefix() -> None:
    """T-NB-CFG-18: strategy_id matches ^[A-Za-z][A-Za-z0-9_.-]{0,63}$ and the wb_ prefix is reserved."""
    for sid in ("1alpha", "_x", "a" * 65, "al pha", "alpha/1", "\u03b1", "", "-a"):
        msg = _bad(_with(_tree(), strategies={sid: _strategy()}), r"invalid strategy_id")
        assert not sid or sid not in msg
    for sid in ("wb_probe", "WB_x", "wb_"):
        _bad(_with(_tree(), strategies={sid: _strategy()}), r"reserved for the Workbench")
    for sid in ("a", "A1", "alpha.beta-1_x", "a" * 64, "wbx", "w_b"):
        assert sid in _ok(_with(_tree(), strategies={sid: _strategy()})).strategies


def test_nb_cfg_19_secret_format_length_and_diversity() -> None:
    """T-NB-CFG-19: ^[A-Za-z0-9_-]{43,256}$ with at least 16 distinct characters; never echoed."""
    sixteen = "0123456789abcdef"
    for weak in (
        STRAT_SECRET[:42],
        (STRAT_SECRET * 6)[:257],
        STRAT_SECRET[:-1] + "+",
        STRAT_SECRET[:-1] + " ",
        STRAT_SECRET[:-1] + "=",
        STRAT_SECRET[:-1] + "/",
        "ab" * 25,
        (sixteen[:15] * 3)[:45],
        "",
    ):
        msg = _bad(_with(_tree(), strategies={"alpha1": _strategy(secret=weak)}), r"strategies\.alpha1\.secret must")
        assert not weak or weak not in msg
    for good in (STRAT_SECRET[:43], (STRAT_SECRET * 6)[:256], (sixteen * 3)[:48]):
        _ok(_with(_tree(), strategies={"alpha1": _strategy(secret=good)}))


def test_nb_cfg_20_secrets_pairwise_distinct_and_not_echoed() -> None:
    """T-NB-CFG-20: Agent tokens, strategy secrets and proxy secrets are pairwise distinct; messages name owners."""
    shared = STRAT_SECRET_B  # valid both as Agent token (>= 32) and as secret (format + diversity)
    agent_shared = {"htsc-01": {"provider": "htsc", "auth_token": shared}}
    cases = (
        (_with(_tree(), agents=agent_shared, strategies={"alpha1": _strategy(secret=shared)}), "agents.htsc-01"),
        (_with(_tree(), strategies={"alpha1": _strategy(), "beta": _strategy(secret=STRAT_SECRET)}), "alpha1"),
        (_tree(_with(WS_PROXY, proxy__secret=STRAT_SECRET)), "strategies.alpha1.secret"),
        (_with(_tree(_with(WS_PROXY, proxy__secret=shared)), agents=agent_shared), "agents.htsc-01"),
        (_tree(WS_PROXY, _with(WS_PROXY, url="ws://127.0.0.1:7282/qgw")), "northbound.listeners[0].proxy.secret"),
    )
    for tree, owner in cases:
        msg = _bad(tree, r"pairwise distinct")
        assert owner in msg and shared not in msg
    cfg = _ok(_with(_tree(WS_PROXY, _with(WS_PROXY, url="ws://127.0.0.1:7282/qgw", proxy__secret=PROXY_SECRET_B))))
    assert set(cfg.secret_values()) == {AGENT_TOKEN, STRAT_SECRET, PROXY_SECRET, PROXY_SECRET_B}


def test_nb_cfg_21_allowed_accounts_non_empty_and_known() -> None:
    """T-NB-CFG-21: allowed_accounts must be non-empty, known logical accounts and without duplicates."""
    for accounts, match in (
        ([], r"allowed_accounts must be non-empty"),
        (["nope"], r"allowed_accounts\[0\] references an unknown logical account"),
        (["htsc_stock_01", "nope"], r"allowed_accounts\[1\] references an unknown"),
        (["htsc_stock_01", "htsc_stock_01"], r"allowed_accounts\[1\] is a duplicate"),
    ):
        msg = _bad(_with(_tree(), strategies={"alpha1": _strategy(allowed_accounts=accounts)}), match)
        assert "nope" not in msg
    _bad(_with(_tree(), strategies={"alpha1": {"secret": STRAT_SECRET, "can_trade": True}}), r"allowed_accounts")
    _ok(_with(_tree(), strategies={"alpha1": _strategy(allowed_accounts=["htsc_stock_01", "htsc_credit_01"])}))


def test_nb_cfg_22_allowed_ips_and_fingerprint_format() -> None:
    """T-NB-CFG-22: allowed_ips entries are CIDRs or "local"; pins are 64 lowercase hex characters."""
    for ips in (["10.0.0.0/33"], ["10.8.0.5/24"], ["LOCAL"], ["localhost"], ["10.0.0.1 "], [""], ["010.0.0.1"]):
        _bad(_with(_tree(), strategies={"alpha1": _strategy(allowed_ips=ips)}), r"allowed_ips\[0\] must be a CIDR")
    for pin in ("AB" * 32, "ab" * 31 + "a", "ab" * 32 + "a", "g" * 64, ""):
        _bad(
            _with(_tree(), strategies={"alpha1": _strategy(tls_client_cert_sha256=[pin])}),
            r"tls_client_cert_sha256\[0\] must be 64 lowercase hex",
        )
    for good_ips in (None, [], ["local"], ["10.8.0.0/24", "::1/128", "203.0.113.7", "127.0.0.1/32"]):
        strategy = _strategy(allowed_ips=good_ips, tls_client_cert_sha256=["ab" * 32])
        _ok(_with(_tree(), strategies={"alpha1": strategy}))


def test_nb_cfg_23_cancel_on_disconnect_requires_can_trade() -> None:
    """T-NB-CFG-23: cancel_on_disconnect needs can_trade; optional strategy keys take the documented defaults."""
    _bad(
        _with(_tree(), strategies={"alpha1": _strategy(can_trade=False, cancel_on_disconnect=True)}),
        r"cancel_on_disconnect requires can_trade",
    )
    _ok(_with(_tree(), strategies={"alpha1": _strategy(can_trade=True, cancel_on_disconnect=True)}))
    st = _ok(_with(_tree(), strategies={"alpha1": _strategy(can_trade=False)})).strategies["alpha1"]
    assert (
        st.observe_all,
        st.allowed_ips,
        st.tls_client_cert_sha256,
        st.cancel_on_disconnect,
        st.disconnect_grace_ms,
        st.duplicate_session,
        st.max_quote_symbols,
        st.allow_download,
    ) == (False, None, [], False, 3000, "reject", 2000, False)


def test_nb_cfg_24_numeric_ranges_and_dependencies() -> None:
    """T-NB-CFG-24: numeric ranges, hb_timeout >= 3 x hb_interval, probe >= hb_interval + 500, hi >= lo."""
    base = _tree()
    bad_northbound: tuple[tuple[dict[str, Any], str], ...] = (
        ({"hb_interval_ms": 199}, r"hb_interval_ms must be in \[200, 10000\]"),
        ({"hb_interval_ms": 10001, "hb_timeout_ms": 120000}, r"hb_interval_ms"),
        ({"hb_interval_ms": 1000, "hb_timeout_ms": 2999}, r"hb_timeout_ms must be in \[3 \* hb_interval_ms"),
        ({"hb_timeout_ms": 120001}, r"hb_timeout_ms"),
        ({"hb_interval_ms": 1000, "duplicate_probe_timeout_ms": 1499}, r"duplicate_probe_timeout_ms must be in"),
        ({"auth_timeout_ms": 999}, r"auth_timeout_ms"),
        ({"auth_timeout_ms": 30001}, r"auth_timeout_ms"),
        ({"preauth_max_frame_bytes": 4095}, r"preauth_max_frame_bytes"),
        ({"preauth_max_frame_bytes": 65537}, r"preauth_max_frame_bytes"),
        ({"max_frame_bytes": 65535}, r"max_frame_bytes must be in"),
        ({"max_frame_bytes": 33554433}, r"max_frame_bytes must be in"),
        ({"account_status_reconcile_s": 0}, r"account_status_reconcile_s"),
        ({"account_status_reconcile_s": 61}, r"account_status_reconcile_s"),
        ({"account_status_refresh_s": 4}, r"account_status_refresh_s"),
        ({"account_status_refresh_s": 301}, r"account_status_refresh_s"),
        ({"codec_preference": []}, r"codec_preference"),
        ({"codec_preference": ["json", "json"]}, r"codec_preference"),
        ({"codec_preference": ["cbor"]}, r"codec_preference"),
        ({"codec_preference": ["json", "msgpack", "json"]}, r"codec_preference"),
        ({"gateway_id": "qgw 1"}, r"gateway_id"),
        ({"gateway_id": ""}, r"gateway_id"),
        ({"gateway_id": "g" * 65}, r"gateway_id"),
        ({"session": {"rpc_rate_per_s": 0}}, r"rpc_rate_per_s"),
        ({"session": {"max_inflight_rpcs": 0}}, r"max_inflight_rpcs"),
        ({"agent_bound": {"heavy_concurrency": 0}}, r"heavy_concurrency"),
    )
    for overrides, match in bad_northbound:
        _bad(_with(base, **{f"northbound__{k}": v for k, v in overrides.items()}), match)
    for tuning, match in (
        ({"lo_write_watermark": 65536, "hi_write_watermark": 65535}, r"hi_write_watermark must be in \[lo_write"),
        ({"sndbuf": 16383}, r"sndbuf"),
        ({"sndbuf": 8388609}, r"sndbuf"),
    ):
        _bad(_tree(_with(TCP, tuning=tuning)), match)
    for strategy, match in (
        ({"disconnect_grace_ms": 499}, r"disconnect_grace_ms"),
        ({"disconnect_grace_ms": 600001}, r"disconnect_grace_ms"),
        ({"max_quote_symbols": -1}, r"max_quote_symbols"),
        ({"max_quote_symbols": 20001}, r"max_quote_symbols"),
        ({"duplicate_session": "kick"}, r"duplicate_session"),
    ):
        _bad(_with(base, strategies={"alpha1": _strategy(**strategy)}), match)

    good = _ok(
        _with(
            _tree(_with(TCP, tuning={"lo_write_watermark": 65536, "hi_write_watermark": 65536})),
            northbound__hb_interval_ms=1000,
            northbound__hb_timeout_ms=3000,
            northbound__duplicate_probe_timeout_ms=1500,
            northbound__codec_preference=["json"],
            northbound__gateway_id="qgw-1",
            strategies={"alpha1": _strategy(disconnect_grace_ms=500, max_quote_symbols=0, duplicate_session="replace")},
        )
    )
    assert good.northbound_gateway_id() == "qgw-1"
    nb = _ok(base).northbound
    assert nb is not None and nb.gateway_id is None and _ok(base).northbound_gateway_id() == "qgw-1"
    assert (nb.hb_interval_ms, nb.hb_timeout_ms, nb.auth_timeout_ms, nb.duplicate_probe_timeout_ms) == (
        1000,
        10000,
        5000,
        1500,
    )
    assert (nb.limits.local.max_total_connections, nb.limits.remote.max_preauth_per_listener) == (64, 16)
    assert (nb.session.max_inflight_rpcs, nb.session.hi_queue_max_bytes, nb.agent_bound.heavy_concurrency) == (
        64,
        16777216,
        2,
    )


# -------------------------------------------------------------------------------------- ZMQ config (T-NB-ZMQ-10..19)


def test_nb_zmq_10_scheme_matrix() -> None:
    """T-NB-ZMQ-10: only zmq+tcp (listeners) and zmqpub+tcp (quote_channel) are accepted; other zmq+* rejected."""
    cfg = _ok(_tree(ZMQ_LOOPBACK, quote_channel=ZMQ_PUB_LOOPBACK))
    assert cfg.northbound is not None
    assert cfg.northbound.listeners[0].endpoint().scheme == "zmq+tcp"
    assert cfg.northbound.quote_channel is not None
    assert cfg.northbound.quote_channel.endpoint().scheme == "zmqpub+tcp"
    for bad_url in ("zmq+ipc:///run/qgw/x", "zmq+inproc://x", "zmqpub+ipc:///run/qgw/q"):
        _bad(_tree({"url": bad_url}), r"unsupported zmq scheme")
        _bad(_tree(TCP, quote_channel={"url": bad_url}), r"only zmqpub\+tcp is allowed")
    _bad(_tree(TCP, quote_channel={"url": "zmq+tcp://127.0.0.1:7311"}), r"only zmqpub\+tcp is allowed")


@pytest.mark.parametrize(
    ("tree", "match"),
    [
        pytest.param(_tree({"url": "zmq+tcp://127.0.0.1:7211/x"}), None, id="zmq_path"),
        pytest.param(_tree({"url": "zmq+tcp://localhost:7211"}), None, id="zmq_localhost"),
        pytest.param(_tree({"url": "zmq+tcp://127.1:7211"}), None, id="zmq_short_ip"),
        pytest.param(_tree({"url": "zmq+tcp://[::ffff:127.0.0.1]:7211"}), None, id="zmq_v4mapped"),
        pytest.param(_tree(TCP, quote_channel={"url": "zmqpub+tcp://127.0.0.1:7311/q"}), None, id="qch_path"),
        pytest.param(_tree(TCP, quote_channel={"url": "zmqpub+tcp://localhost:7311"}), None, id="qch_localhost"),
        pytest.param(
            _tree({"url": "zmq+tcp://0.0.0.0:7211", "zmq": {"curve": ZMQ_CURVE_FILES}}),
            r"exposure is required",
            id="zmq_no_exp",
        ),
        pytest.param(_tree({"url": "zmq+tcp://127.0.0.1:7211", "exposure": "lan"}), r"always local", id="zmq_lo_lan"),
        pytest.param(
            _tree(TCP, quote_channel={"url": "zmqpub+tcp://0.0.0.0:7311", "curve": ZMQ_CURVE_FILES}),
            r"exposure is required",
            id="qch_no_exp",
        ),
        pytest.param(
            _tree(TCP, quote_channel={"url": "zmqpub+tcp://127.0.0.1:7311", "exposure": "wan"}),
            r"always local",
            id="qch_lo_wan",
        ),
        pytest.param(
            _tree({"url": "zmq+tcp://0.0.0.0:7211", "exposure": "lan"}), r"curve is required", id="zmq_no_curve"
        ),
        pytest.param(
            _tree({"url": "zmq+tcp://10.8.0.5:7211", "exposure": "wan", "zmq": {}}),
            r"curve is required",
            id="zmq_empty_curve",
        ),
        pytest.param(
            _tree(TCP, quote_channel={"url": "zmqpub+tcp://0.0.0.0:7311", "exposure": "lan"}),
            r"curve is required",
            id="qch_no_curve",
        ),
        pytest.param(_tree(_with(TCP, zmq={})), r"zmq: section not allowed", id="zmq_sec_on_tcp"),
        pytest.param(_tree(_with(WS, zmq={})), r"zmq: section not allowed", id="zmq_sec_on_ws"),
        pytest.param(_tree(_with(UNIX, zmq={})), r"zmq: section not allowed", id="zmq_sec_on_unix"),
        pytest.param(_tree(_with(TLS_LAN, zmq={})), r"zmq: section not allowed", id="zmq_sec_on_tls"),
        pytest.param(_tree(_with(ZMQ_LOOPBACK, tuning={})), r"tuning: section not allowed", id="tuning_on_zmq"),
        pytest.param(_tree(TCP, {"url": "zmq+tcp://127.0.0.1:7201"}), r"conflicts with", id="conflict_tcp_zmq"),
        pytest.param(
            _tree(ZMQ_LOOPBACK, quote_channel={"url": "zmqpub+tcp://127.0.0.1:7211"}),
            r"conflicts with",
            id="conflict_zmq_qch",
        ),
        pytest.param(
            _tree(TCP, quote_channel={"url": "zmqpub+tcp://127.0.0.1:7101"}),
            r"conflicts with",
            id="conflict_agent_qch",
        ),
        pytest.param(
            _tree(TCP, quote_channel={**ZMQ_PUB_LOOPBACK, "hb_interval_ms": 199}), r"hb_interval_ms", id="qch_hb_lo"
        ),
        pytest.param(
            _tree(TCP, quote_channel={**ZMQ_PUB_LOOPBACK, "hb_interval_ms": 10001}), r"hb_interval_ms", id="qch_hb_hi"
        ),
        pytest.param(_tree(TCP, quote_channel={**ZMQ_PUB_LOOPBACK, "sndhwm": 999}), r"sndhwm", id="qch_hwm_lo"),
        pytest.param(_tree(TCP, quote_channel={**ZMQ_PUB_LOOPBACK, "sndhwm": 1000001}), r"sndhwm", id="qch_hwm_hi"),
        pytest.param(
            _tree(TCP, quote_channel={**ZMQ_PUB_LOOPBACK, "max_subscribers": 0}), r"max_subscribers", id="qch_sub_lo"
        ),
        pytest.param(
            _tree(TCP, quote_channel={**ZMQ_PUB_LOOPBACK, "max_subscribers": 2049}), r"max_subscribers", id="qch_sub_hi"
        ),
        pytest.param(_tree({"url": "zmq+tcp://127.0.0.1:7211", "zmq": {"sndhwm": 0}}), r"sndhwm", id="zmq_sndhwm"),
        pytest.param(_tree({"url": "zmq+tcp://127.0.0.1:7211", "zmq": {"rcvhwm": 0}}), r"rcvhwm", id="zmq_rcvhwm"),
        pytest.param(
            _tree({"url": "zmq+tcp://127.0.0.1:7211", "zmq": {"heartbeat_ivl_ms": 99}}),
            r"heartbeat_ivl_ms",
            id="zmq_hb_ivl",
        ),
        pytest.param(
            _tree(
                {
                    "url": "zmq+tcp://127.0.0.1:7211",
                    "zmq": {"curve": {"public_key_file": "", "secret_key_file": "/etc/qgw/k"}},
                }
            ),
            r"required",
            id="zmq_curve_empty",
        ),
        pytest.param(
            _tree(
                {
                    "url": "zmq+tcp://127.0.0.1:7211",
                    "zmq": {"curve": {"public_key_file": "/etc/qgw/..", "secret_key_file": "/etc/qgw/k"}},
                }
            ),
            r"public_key_file",
            id="zmq_curve_dotdot",
        ),
    ],
)
def test_nb_zmq_config_rejections(tree: dict[str, Any], match: str | None) -> None:
    _bad(tree, match)


def test_nb_zmq_valid_loopback_and_lan_exposure() -> None:
    _ok(_tree({"url": "zmq+tcp://[::1]:7211"}, quote_channel={"url": "zmqpub+tcp://[::1]:7312"}))
    _ok(_tree({"url": "zmq+tcp://127.0.0.1:7211", "zmq": {"curve": ZMQ_CURVE_FILES}}))
    cfg = _ok(_tree(ZMQ_LAN, quote_channel=ZMQ_PUB_LAN))
    assert cfg.northbound is not None
    assert cfg.northbound.listeners[0].pool() == "remote"
    assert cfg.northbound.listeners[0].effective_exposure() == "lan"
    assert cfg.northbound.quote_channel is not None
    assert cfg.northbound.quote_channel.pool() == "remote"


def test_nb_zmq_14_curve_public_keys_z85_dedup_and_cross_strategy_unique() -> None:
    """T-NB-ZMQ-14: Z85 format, per-strategy dedup, cross-strategy uniqueness, error never echoes key."""
    bad_key = "not-a-valid-z85-key"
    msg = _bad(_with(_tree(), strategies={"alpha1": _strategy(zmq_curve_public_keys=[bad_key])}), r"40-character Z85")
    assert bad_key not in msg
    msg = _bad(
        _with(_tree(), strategies={"alpha1": _strategy(zmq_curve_public_keys=[Z85_PUB_A, Z85_PUB_A])}),
        r"duplicate entry",
    )
    assert Z85_PUB_A not in msg
    msg = _bad(
        _with(
            _tree(),
            strategies={
                "alpha1": _strategy(zmq_curve_public_keys=[Z85_PUB_A]),
                "beta2": _strategy(secret=STRAT_SECRET_B, zmq_curve_public_keys=[Z85_PUB_A]),
            },
        ),
        r"strategies\.alpha1",
    )
    assert "beta2" in msg and Z85_PUB_A not in msg
    cfg = _ok(
        _with(
            _tree(),
            strategies={
                "alpha1": _strategy(zmq_curve_public_keys=[Z85_PUB_A]),
                "beta2": _strategy(secret=STRAT_SECRET_B, zmq_curve_public_keys=[Z85_PUB_B]),
            },
        )
    )
    assert cfg.strategies["alpha1"].zmq_curve_public_keys == [Z85_PUB_A]


def test_nb_zmq_19_missing_pyzmq_raises_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-ZMQ-19: missing pyzmq fails ZMQ config loading with ConfigError mentioning nb-zmq."""
    import importlib.util

    real_find_spec = importlib.util.find_spec

    def fake_find_spec(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "zmq":
            return None
        return real_find_spec(name, *args, **kwargs)

    monkeypatch.setattr(importlib.util, "find_spec", fake_find_spec)
    _bad(_tree(ZMQ_LOOPBACK), r"nb-zmq")
    _bad(_tree(TCP, quote_channel=ZMQ_PUB_LOOPBACK), r"nb-zmq")
    assert _ok(_tree(TCP)).northbound is not None


def test_nb_cfg_26_unix_accepted_on_linux_rejected_on_win32() -> None:
    """T-NB-CFG-26: unix:// listeners load on Linux and are rejected on win32 (pointing to npipe://)."""
    tree = _tree(UNIX, TCP)
    for platform, accepted in (("linux", True), ("darwin", True), ("win32", False)):
        if accepted:
            assert _ok(tree, platform=platform).northbound is not None
        else:
            _bad(tree, r"unix:// listeners require POSIX; use npipe:// on Windows", platform=platform)
    for platform in ("linux", "win32"):
        _ok(_tree(NPIPE, TCP), platform=platform)  # npipe validates everywhere; only start() needs Windows
    _bad(_with(tree, agent_listen__endpoints=["unix:///run/qgw/a.sock"]), r"only accepts", platform="linux")


def test_nb_cfg_28_resource_bounds_and_dependencies() -> None:
    """T-NB-CFG-28: D19 resource bounds, one negative and one positive per rule."""
    mib = 1 << 20

    def local(total: int, preauth: int, per_source: int) -> dict[str, Any]:
        pool = {"max_total_connections": total, "max_preauth_connections": preauth}
        return {"northbound__limits": {"local": {**pool, "max_connections_per_source": per_source}}}

    def remote(total: int, preauth: int, per_source: int, per_listener: int) -> dict[str, Any]:
        pool = {"max_total_connections": total, "max_preauth_connections": preauth}
        pool |= {"max_connections_per_source": per_source, "max_preauth_per_listener": per_listener}
        return {"northbound__limits": {"remote": pool}}

    def totals(local_total: int, remote_total: int) -> dict[str, Any]:
        limits = {"local": {"max_total_connections": local_total}, "remote": {"max_total_connections": remote_total}}
        return {"northbound__limits": limits}

    def sess(max_frame: int | None = None, cache: int | None = None, **session: int) -> dict[str, Any]:
        out: dict[str, Any] = {"northbound__session": session}
        if max_frame is not None:
            out["northbound__max_frame_bytes"] = max_frame
        if cache is not None:
            out["northbound__frame_cache_max_bytes"] = cache
        return out

    small_replay = {"replay_hi_watermark_bytes": 65536, "replay_batch_max_bytes": 65536}
    cases: tuple[tuple[dict[str, Any], dict[str, Any], str], ...] = (
        # pool-internal relations (both pools)
        (local(10, 11, 10), local(10, 10, 10), r"local\.max_preauth_connections must be in \[1, max_total_conn"),
        (local(10, 10, 11), local(10, 10, 10), r"local\.max_connections_per_source must be in \[1, max_total"),
        (remote(20, 21, 8, 16), remote(20, 20, 8, 16), r"remote\.max_preauth_connections must be in"),
        (remote(7, 7, 8, 7), remote(8, 8, 8, 8), r"remote\.max_connections_per_source must be in"),
        # max_preauth_per_listener <= remote.max_preauth_connections
        (remote(256, 16, 8, 17), remote(256, 16, 8, 16), r"max_preauth_per_listener must be in \[1, max_preauth_conn"),
        (remote(256, 32, 8, 0), remote(256, 32, 8, 1), r"max_preauth_per_listener"),
        # sum of both pools
        (totals(1024, 1025), totals(1024, 1024), r"local\.max_total_connections \+ remote\.max_total_connections"),
        # max_frame_bytes <= hi_queue_max_bytes
        (
            sess(max_frame=4 * mib + 1, hi_queue_max_bytes=4 * mib),
            sess(max_frame=4 * mib, hi_queue_max_bytes=4 * mib),
            r"max_frame_bytes must be <= session\.hi_queue_max_bytes",
        ),
        # replay HI watermark + batch <= hi_queue / 2
        (
            sess(hi_queue_max_bytes=4 * mib, replay_hi_watermark_bytes=mib, replay_batch_max_bytes=mib + 1),
            sess(hi_queue_max_bytes=4 * mib, replay_hi_watermark_bytes=mib, replay_batch_max_bytes=mib),
            r"replay_hi_watermark_bytes \+ replay_batch_max_bytes must be <= hi_queue_max_bytes / 2",
        ),
        # frame cache >= replay batch
        (
            sess(cache=2 * mib - 1, replay_batch_max_bytes=2 * mib),
            sess(cache=2 * mib, replay_batch_max_bytes=2 * mib),
            r"frame_cache_max_bytes must be in \[session\.replay_batch_max_bytes",
        ),
        # lo_max_keys
        (sess(lo_max_keys=99), sess(lo_max_keys=100), r"lo_max_keys must be in \[100, 16384\]"),
        (sess(lo_max_keys=16385), sess(lo_max_keys=16384), r"lo_max_keys"),
        # per-turn budgets
        (
            sess(inbound_bytes_per_turn=65535),
            sess(inbound_bytes_per_turn=65536),
            r"inbound_bytes_per_turn must be in \[65536, max\(max_frame_bytes, 1048576\)\]",
        ),
        (sess(inbound_bytes_per_turn=mib + 1), sess(inbound_bytes_per_turn=mib), r"inbound_bytes_per_turn"),
        (
            sess(max_frame=4 * mib, inbound_bytes_per_turn=4 * mib + 1),
            sess(max_frame=4 * mib, inbound_bytes_per_turn=4 * mib),
            r"inbound_bytes_per_turn",
        ),
        (sess(inbound_frames_per_turn=15), sess(inbound_frames_per_turn=16), r"inbound_frames_per_turn"),
        (sess(inbound_frames_per_turn=4097), sess(inbound_frames_per_turn=4096), r"inbound_frames_per_turn"),
        # HI queue bounds
        (
            sess(max_frame=65536, hi_queue_max_bytes=mib - 1, **small_replay),
            sess(max_frame=65536, hi_queue_max_bytes=mib, **small_replay),
            r"hi_queue_max_bytes must be in \[1048576, 268435456\]",
        ),
        (sess(hi_queue_max_bytes=256 * mib + 1), sess(hi_queue_max_bytes=256 * mib), r"hi_queue_max_bytes must be in"),
    )
    for bad, good, match in cases:
        _bad(_with(_tree(), **bad), match)
        _ok(_with(_tree(), **good))


SYNTAX_SECRET = "Yaml-line_SECRET_0123456789abcdefghijklmnopq"

_STRATEGY_HEAD = """node_id: "1"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents:
  htsc-01: {provider: htsc, auth_token: "agent_token_htsc01_at_least_32_characters"}
accounts:
  htsc_stock_01: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}
strategies:
  alpha1:
"""


def test_nb_cfg_29_yaml_and_schema_errors_do_not_echo_secrets() -> None:
    """T-NB-CFG-29: YAML syntax and schema errors on secret lines report only line/column or field path,
    carry no exception chain, and neither the message nor the formatted traceback contains the secret."""
    s = SYNTAX_SECRET
    syntax_bodies = (
        f'    secret: "{s}\n    allowed_accounts: [htsc_stock_01]\n    can_trade: true\n',
        f"    secret: {s}: oops\n",
        f"    allowed_accounts: [htsc_stock_01]\n\tsecret: {s}\n",
        f"    secret: [{s}\n",
        f"    secret: *{s}\n",
        f'    secret: "{s}\x07"\n',
        f"    secret: {s}\n   can_trade: true\n",
    )
    schema_cases = (
        (f'    secret: "{s}"\n    allowed_accounts: [htsc_stock_01]\n    can_trade: "{s}"\n', "alpha1.can_trade"),
        (f"    secret: [{s}]\n    allowed_accounts: [htsc_stock_01]\n    can_trade: true\n", "alpha1.secret"),
        (f"    secret: x\n    allowed_accounts: {s}\n    can_trade: true\n", "alpha1.allowed_accounts"),
        (f"    secret: x\n    allowed_accounts: [htsc_stock_01]\n    can_trade: true\n    {s}: 1\n", "alpha1"),
        (f"    secret: {s}\n    allowed_accounts: [htsc_stock_01]\n    can_trade: true\n    role: {s}\n", "alpha1"),
        (f"    secret: {s}\n    allowed_accounts: [htsc_stock_01]\n    disconnect_grace_ms: {s}\n", "grace_ms"),
        ('    secret: "${ENV:S}"\n    allowed_accounts: [htsc_stock_01]\n    can_trade: "${ENV:S}"\n', "can_trade"),
    )
    expectations = [(body, r"YAML parse error at line \d+, column \d+") for body in syntax_bodies]
    expectations += [(body, rf"config schema error at \S*{re.escape(path)}\S*: ") for body, path in schema_cases]
    for body, pattern in expectations:
        with pytest.raises(ConfigError) as info:
            load_config_text(_STRATEGY_HEAD + body, env={"S": s}, platform="linux")
        exc = info.value
        msg = str(exc)
        assert re.match(pattern, msg), (pattern, msg)
        assert exc.__cause__ is None and exc.__context__ is None
        assert s not in msg and s not in "".join(traceback.format_exception(exc))
        assert "^" not in msg and "\n" not in msg  # no PyYAML source excerpt
