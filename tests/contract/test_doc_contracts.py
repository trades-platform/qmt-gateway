"""Security-critical documentation contracts (DOC-01/06 + gateway.example.yaml loadability)."""

from __future__ import annotations

from pathlib import Path
import re

import pytest

from qmt_gateway.config import load_config
from qmt_gateway.transport.spi import is_canonical_loopback_literal

pytestmark = [pytest.mark.contract]

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DESIGN_DOC = REPO_ROOT / "doc" / "design.md"
EXAMPLE = REPO_ROOT / "config" / "gateway.example.yaml"

_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_HELLO_RE = re.compile(r"""["']hello["']|\bt\s*[:=]\s*["']?hello\b|\bhello\s*[{(]|\bMSG_HELLO\b""")
_APPEND_XFF_VAR = "$proxy_add_" + "x_forwarded_for"
_NGINX_XFF_OK = "proxy_set_header X-Forwarded-For $remote_addr;"
_CADDY_XFF_OK = ("header_up X-Forwarded-For {remote_host}", "header_up X-Forwarded-For {client_ip}")
_DOC_ENV = {
    "QGW_AGENT_HTSC01_TOKEN": "htsc01_doc_example_token_at_least_32_characters",
    "QGW_AGENT_GJ01_TOKEN": "gj01_doc_example_token_at_least_32_characters_x",
    "QGW_STRAT_ALPHA1_SECRET": "Doc-alpha1_SECRET_0123456789abcdefghijklmnop",
}


def _fenced_blocks(lines: list[str]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    fence: str | None = None
    info = ""
    body: list[str] = []
    for line in lines:
        m = _FENCE_RE.match(line)
        if fence is None:
            if m:
                fence, info, body = m.group(1), m.group(2).strip(), []
            continue
        if m and m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and not m.group(2).strip():
            out.append((info, "\n".join(body)))
            fence = None
            continue
        body.append(line)
    return out


def test_doc_security_examples_no_plaintext_hello_and_safe_proxy() -> None:
    """DOC-01/06: no plaintext auth_token in hello blocks; nginx/caddy proxy examples overwrite XFF & send secret."""
    lines = DESIGN_DOC.read_text(encoding="utf-8").splitlines()
    nginx_n = caddy_n = 0
    for info, body in _fenced_blocks(lines):
        lang = info.split()[0].lower() if info else ""
        assert not ("auth_token" in body and _HELLO_RE.search(body)), f"hello+auth_token in {lang or 'plain'} block"
        assert _APPEND_XFF_VAR not in body, f"append-mode XFF in {lang or 'plain'} block"
        directives = [ln.strip() for ln in body.splitlines() if ln.strip() and not ln.strip().startswith("#")]
        active = "\n".join(directives)
        if lang == "nginx" and re.search(r"\bproxy_pass\b", active):
            nginx_n += 1
            xff = [d for d in directives if re.match(r"proxy_set_header\s+X-Forwarded-For\b", d, re.I)]
            assert xff and all(re.sub(r"\s+#.*$", "", d) == _NGINX_XFF_OK for d in xff), xff
            assert any(re.match(r"proxy_set_header\s+X-QGW-Proxy-Secret\s+\S", d) for d in directives)
        if lang in ("caddyfile", "caddy") and re.search(r"\breverse_proxy\b", active):
            caddy_n += 1
            xff = [d for d in directives if re.match(r"header_up\s+[+-]?X-Forwarded-For\b", d, re.I)]
            assert xff and all(re.sub(r"\s+#.*$", "", d) in _CADDY_XFF_OK for d in xff), xff
            assert any(re.match(r"header_up\s+X-QGW-Proxy-Secret\s+\S", d) for d in directives)
    assert nginx_n >= 1 and caddy_n >= 1


def test_example_yaml_loads_loopback_only_on_both_platforms() -> None:
    """config/gateway.example.yaml loads cleanly on linux and win32 with loopback-only tcp listeners."""
    for platform in ("linux", "win32"):
        cfg = load_config(EXAMPLE, env=_DOC_ENV, platform=platform)
        assert cfg.northbound is not None and cfg.strategies
        eps = [lc.endpoint() for lc in cfg.northbound.listeners]
        assert eps and all(ep.scheme == "tcp" and is_canonical_loopback_literal(ep.host) for ep in eps)
