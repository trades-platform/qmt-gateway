"""Documentation contract for the configuration chapter (T-NB-DOC-03)."""

from __future__ import annotations

import re
from pathlib import Path

from qmt_gateway.config import load_config, load_config_text
from qmt_gateway.transport.spi import is_canonical_loopback_literal

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DESIGN_DOC = REPO_ROOT / "doc" / "design.md"
EXAMPLE = REPO_ROOT / "config" / "gateway.example.yaml"

ENV = {
    "QGW_AGENT_HTSC01_TOKEN": "htsc01_doc_example_token_at_least_32_characters",
    "QGW_AGENT_GJ01_TOKEN": "gj01_doc_example_token_at_least_32_characters_x",
    "QGW_STRAT_ALPHA1_SECRET": "Doc-alpha1_SECRET_0123456789abcdefghijklmnop",
}


def _section_yaml(text: str, heading: str) -> str:
    """Body of the first ```yaml fenced block after ``heading`` (and before the next heading)."""
    start = text.index(heading + " ")
    section = text[start:]
    nxt = re.search(r"^#{1,3} ", section[len(heading) :], re.M)
    if nxt is not None:
        section = section[: len(heading) + nxt.start()]
    m = re.search(r"^```yaml\n(.*?)^```\s*$", section, re.M | re.S)
    assert m is not None, f"no yaml block under {heading}"
    return m.group(1)


def test_nb_doc_03_section_11_2_example_loads_on_both_platforms() -> None:
    """T-NB-DOC-03: the §11.2 YAML loads with load_config_text on Linux and win32, enables only loopback tcp,
    keeps tls/unix/npipe/wss/proxy commented and matches config/gateway.example.yaml."""
    yaml_text = _section_yaml(DESIGN_DOC.read_text(encoding="utf-8"), "### 11.2")
    for platform in ("linux", "win32"):
        cfg = load_config_text(yaml_text, env=ENV, platform=platform)
        assert cfg.northbound is not None and cfg.strategies
        eps = [lc.endpoint() for lc in cfg.northbound.listeners]
        assert eps and all(ep.scheme == "tcp" and is_canonical_loopback_literal(ep.host) for ep in eps)
        assert cfg.strategies["alpha1"].secret == ENV["QGW_STRAT_ALPHA1_SECRET"]
    for marker in ("tls://", "unix://", "npipe://./pipe/qgw-nb", "wss://", "proxy:", "QGW_PROXY_SECRET"):
        lines = [ln for ln in yaml_text.splitlines() if marker in ln]
        assert lines and all(ln.lstrip().startswith("#") or "#" in ln.split(marker)[0] for ln in lines), marker
    assert load_config_text(yaml_text, env=ENV) == load_config(EXAMPLE, env=ENV)
