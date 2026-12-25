"""Northbound endpoint parsing and scheme whitelist (T-NB-EP-01..09)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from qmt_gateway.constants import NB_SCHEMES
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.registry import create_client
from qmt_gateway.transport.spi import Endpoint, TransportOptions
from tests.agent.npipe_cases import NPIPE_URI_ACCEPT

REPO_ROOT = Path(__file__).resolve().parents[2]


def _fields(url: str) -> tuple[str, str, int, str]:
    ep = Endpoint.parse(url)
    return ep.scheme, ep.host, ep.port, ep.path


def _rejected(url: str) -> bool:
    try:
        Endpoint.parse(url)
    except ValueError:
        return True
    return False


class _NullClientHandler:
    def on_frame(self, frame: bytes) -> None:
        return None

    def on_disconnect(self, reason: str) -> None:
        return None


def test_nb_ep_01_valid_northbound_matrix() -> None:
    assert _fields("unix:///run/qgw/nb.sock") == ("unix", "", 0, "/run/qgw/nb.sock")
    assert _fields("npipe://./pipe/qgw-nb") == ("npipe", ".", 0, "qgw-nb")
    assert _fields("tcp://127.0.0.1:7201") == ("tcp", "127.0.0.1", 7201, "")
    assert _fields("ws://127.0.0.1:7280/qgw") == ("ws", "127.0.0.1", 7280, "/qgw")
    assert _fields("tls://0.0.0.0:7443") == ("tls", "0.0.0.0", 7443, "")
    assert _fields("wss://0.0.0.0:8443/qgw") == ("wss", "0.0.0.0", 8443, "/qgw")
    assert _fields("WSS://10.8.0.5:8443/a/b-c_d.e~f") == ("wss", "10.8.0.5", 8443, "/a/b-c_d.e~f")
    assert Endpoint.parse("ws://127.0.0.1:7280/").path == "/"
    assert Endpoint.parse("tls://10.8.0.5:7443").url_host == "10.8.0.5"
    for scheme in ("zmq+ipc", "http", "udp", "ws+unix"):
        assert _rejected(f"{scheme}://127.0.0.1:1")


def test_nb_ep_02_ipv6_brackets_and_ports() -> None:
    assert _fields("tcp://[::1]:7201") == ("tcp", "::1", 7201, "")
    assert _fields("tls://[::]:7443") == ("tls", "::", 7443, "")
    assert _fields("wss://[2001:db8::1]:65535/qgw") == ("wss", "2001:db8::1", 65535, "/qgw")
    assert Endpoint.parse("ws://[::1]:7280/qgw").url_host == "[::1]"
    for bad in (
        "tcp://[::1]",  # missing port
        "tcp://::1:7201",  # unbracketed IPv6
        "tcp://[::1]:70000",
        "tcp://[::1]:-1",
        "tcp://[::1]x:1",
        "tcp://[::1:1",
        "tcp://[2001:DB8::1]:1",  # non-canonical (uppercase)
        "tcp://[2001:db8:0:0:0:0:0:1]:1",  # non-canonical (uncompressed)
        "tcp://[not-an-ip]:1",
        "tcp://127.0.0.1:",
        "tcp://127.0.0.1:1x",
    ):
        assert _rejected(bad), bad


@pytest.mark.parametrize(
    "bad_urls",
    [
        pytest.param(
            (
                "wss://user:pass@0.0.0.0:8443/qgw",
                "tcp://user@127.0.0.1:7201",
                "tls://:@gw.example.com:7443",
                "ws://a@[::1]:7280/qgw",
                "zmq+tcp://u:p@127.0.0.1:7211",
            ),
            id="userinfo",
        ),
        pytest.param(
            ("tcp://[fe80::1%25eth0]:7201", "tls://[fe80::1%eth0]:7443", "wss://[fe80::1%251]:8443/qgw"),
            id="ipv6_zone",
        ),
    ],
)
def test_nb_ep_invalid_userinfo_and_zone_rejected(bad_urls: tuple[str, ...]) -> None:
    for bad in bad_urls:
        assert _rejected(bad), bad


def test_nb_ep_05_ws_path_rules() -> None:
    long_ok = "/" + "a" * 127
    assert Endpoint.parse(f"ws://127.0.0.1:1{long_ok}").path == long_ok
    for bad_path in (
        "/a/../qgw",
        "/qgw/..",
        "/./qgw",
        "//qgw",
        "/a//b",
        "/qgw?x=1",
        "/qgw#frag",
        "/qgw;p",
        "/q%20gw",
        "/q gw",
        "/" + "a" * 128,
        "",
        "/qgw!",
    ):
        for scheme in ("ws", "wss"):
            assert _rejected(f"{scheme}://127.0.0.1:7280{bad_path}"), bad_path
    assert _rejected("tls://127.0.0.1:7443/qgw")  # tls carries no path


def test_nb_ep_06_unix_path_rules() -> None:
    ok = "/" + "x" * 99  # exactly 100 bytes
    assert Endpoint.parse(f"unix://{ok}").path == ok
    for bad in (
        "unix://run/qgw/nb.sock",  # authority instead of absolute path
        "unix:run/qgw/nb.sock",
        "unix:///run/../qgw/nb.sock",
        "unix:///run/./nb.sock",
        "unix:///run//nb.sock",
        "unix:///run/qgw/",
        "unix:///run/qgw/nb.sock?x=1",
        "unix:///run/qgw/nb.sock#f",
        "unix://@abstract",
        "unix:///run/q\x00w",
        "unix:///run/q w",
        "unix:///run/q%41",
        "unix://" + "/" + "x" * 100,  # 101 bytes
        "unix:///",
    ):
        assert _rejected(bad), repr(bad)


def test_nb_ep_07_client_hostnames_and_plaintext_loopback_only() -> None:
    assert _fields("tls://GW.Example.com:7443") == ("tls", "gw.example.com", 7443, "")
    assert _fields("wss://gw.example.com:443/qgw") == ("wss", "gw.example.com", 443, "/qgw")
    for bad in ("tls://127.1:7443", "wss://0127.0.0.1:1/q", "tls://-bad-.example:1", "tls://a..b:1"):
        assert _rejected(bad), bad
    opts = TransportOptions()
    h = _NullClientHandler()
    # Northbound plaintext clients may only dial canonical loopback literals (no network activity on failure).
    for url in (
        "tcp://10.0.0.5:7201",
        "tcp://localhost:7201",
        "ws://203.0.113.7:7280/qgw",
        "ws://[::ffff:7f00:1]:1/q",
        "ws://[::ffff:127.0.0.1]:1/q",
    ):
        with pytest.raises(ConfigError):
            create_client(url, opts, h, allowed_schemes=NB_SCHEMES)
    for url in ("tcp://127.0.0.1:7201", "tcp://[::1]:7201", "ws://127.0.0.2:7280/qgw"):
        assert create_client(url, opts, h, allowed_schemes=NB_SCHEMES).closed  # constructed, not yet connected


def test_nb_ep_08_existing_schemes_parse_unchanged() -> None:
    # Field-by-field results recorded from the pre-northbound parser (git HEAD before this change).
    expected = {
        "tcp://127.0.0.1:7101": ("tcp", "127.0.0.1", 7101, ""),
        "tcp://0.0.0.0:7101": ("tcp", "0.0.0.0", 7101, ""),
        "tcp://GW.Example.com:7101": ("tcp", "gw.example.com", 7101, ""),
        "tcp://[::1]:7101": ("tcp", "::1", 7101, ""),
        "tcp://127.0.0.1:0": ("tcp", "127.0.0.1", 0, ""),
        "npipe://./pipe/qgw": ("npipe", ".", 0, "qgw"),
        "npipe://./pipe/QGW-nb.1": ("npipe", ".", 0, "QGW-nb.1"),
        "TCP://127.0.0.1:1": ("tcp", "127.0.0.1", 1, ""),
    }
    for url, fields in expected.items():
        ep = Endpoint.parse(url)
        assert (ep.raw, *_fields(url)) == (url, *fields)
    # zmq+tcp / zmqpub+tcp parse as host+port endpoints; legacy zmq+ipc / zmq+* variants remain rejected.
    assert _fields("zmq+tcp://0.0.0.0:7111") == ("zmq+tcp", "0.0.0.0", 7111, "")
    assert _fields("zmq+tcp://127.0.0.1:7211") == ("zmq+tcp", "127.0.0.1", 7211, "")
    assert _fields("zmqpub+tcp://[::1]:7311") == ("zmqpub+tcp", "::1", 7311, "")
    for url in ("zmq+ipc:///run/qgw/x", "zmq+tcp://127.0.0.1:7211/bad"):
        with pytest.raises(ValueError):
            Endpoint.parse(url)
    for url, name in NPIPE_URI_ACCEPT:
        assert _fields(url) == ("npipe", ".", 0, name)
        assert Endpoint.parse(url).pipe_path == "\\\\.\\pipe\\" + name


def test_nb_ep_09_scheme_whitelist_precedes_dynamic_import() -> None:
    script = """
import sys
from qmt_gateway.constants import NB_SCHEMES
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.registry import create_client, create_server
from qmt_gateway.transport.spi import TransportOptions

class H:
    def on_connect(self, s): pass
    def on_frame(self, *a): pass
    def on_disconnect(self, *a): pass

for fn in (lambda: create_server("zmq+ipc:///run/qgw/x", TransportOptions(), H(), allowed_schemes=NB_SCHEMES),
           lambda: create_client("zmq+ipc:///run/qgw/x", TransportOptions(), H(), allowed_schemes=NB_SCHEMES),
           lambda: create_server("zmqpub+tcp://127.0.0.1:7311", TransportOptions(), H(), allowed_schemes=NB_SCHEMES),
           lambda: create_server("http://127.0.0.1:80", TransportOptions(), H(), allowed_schemes=NB_SCHEMES)):
    try:
        fn()
    except ConfigError as exc:
        print("REJECTED", exc)
    else:
        raise SystemExit("not rejected")
assert "zmq" not in sys.modules, "zmq imported"
assert not any(m.startswith("qmt_gateway.transport.zmq_router") for m in sys.modules)
print("OK")
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT / "src")
    proc = subprocess.run(
        [sys.executable, "-c", script], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.count("REJECTED") == 4 and "northbound does not support zmq" in proc.stdout
    assert proc.stdout.strip().endswith("OK")
