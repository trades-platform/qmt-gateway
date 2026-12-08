"""Documentation contract checks for the northbound design chapter (T-NB-DOC-01, T-NB-DOC-02, T-NB-DOC-06)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DESIGN_DOC = REPO_ROOT / "doc" / "design.md"

_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*)$")
# A northbound `hello` message: quoted "hello"/'hello', `t: hello` / `t=hello`, `hello{...}`/`hello(...)`, MSG_HELLO.
_HELLO_RE = re.compile(r"""["']hello["']|\bt\s*[:=]\s*["']?hello\b|\bhello\s*[{(]|\bMSG_HELLO\b""")
# Built at runtime so this file never contains the forbidden append-mode variable as one literal.
_APPEND_XFF_VAR = "$proxy_add_" + "x_forwarded_for"
_NGINX_XFF_OK = "proxy_set_header X-Forwarded-For $remote_addr;"
_CADDY_XFF_OK = ("header_up X-Forwarded-For {remote_host}", "header_up X-Forwarded-For {client_ip}")


def _fenced_blocks(text: str) -> list[tuple[str, str]]:
    """Return ``(language, body)`` for every fenced code block (backtick or tilde fences, any indentation)."""
    blocks: list[tuple[str, str]] = []
    fence: str | None = None
    lang = ""
    body: list[str] = []
    for line in text.splitlines():
        m = _FENCE_RE.match(line)
        if fence is None:
            if m:
                fence = m.group(1)
                info = m.group(2).strip()
                lang = info.split()[0].lower() if info else ""
                body = []
            continue
        if m and m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and not m.group(2).strip():
            blocks.append((lang, "\n".join(body)))
            fence = None
            continue
        body.append(line)
    if fence is not None:
        blocks.append((lang, "\n".join(body)))
    return blocks


def _headings(text: str) -> list[tuple[int, int, str]]:
    """``(line_index, level, title)`` for Markdown ATX headings outside fenced code blocks."""
    out: list[tuple[int, int, str]] = []
    fence: str | None = None
    for i, line in enumerate(text.splitlines()):
        m = _FENCE_RE.match(line)
        if m:
            if fence is None:
                fence = m.group(1)
            elif m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and not m.group(2).strip():
                fence = None
            continue
        if fence is None:
            h = _HEADING_RE.match(line)
            if h:
                out.append((i, len(h.group(1)), h.group(2).strip()))
    return out


def _doc01_violations(text: str) -> list[str]:
    out: list[str] = []
    lines = text.splitlines()
    heads = _headings(text)
    start = next((i for i, (_, lvl, title) in enumerate(heads) if lvl == 3 and title.startswith("13.3")), None)
    if start is None:
        out.append("§13.3 heading missing")
    else:
        first = heads[start][0]
        end = next((ln for ln, lvl, _ in heads[start + 1 :] if lvl <= 3), len(lines))
        sub = [title for ln, lvl, title in heads[start + 1 :] if ln < end and lvl >= 4]
        if sub:
            out.append(f"§13.3 must be a summary without subsections, found: {sub}")
        body = "\n".join(lines[first:end])
        if not re.search(r"§\s*20\b", body):
            out.append("§13.3 summary does not point to §20")
    for _, lvl, title in heads:
        if lvl >= 4 and title.startswith("13.3."):
            out.append(f"stale §13.3 subsection heading: {title}")
    for lang, body in _fenced_blocks(text):
        if "auth_token" in body and _HELLO_RE.search(body):
            out.append(f"code block ({lang or 'plain'}) shows a hello message carrying auth_token")
    return out


def _doc06_violations(text: str) -> list[str]:
    out: list[str] = []
    nginx_examples = caddy_examples = 0
    for lang, body in _fenced_blocks(text):
        if _APPEND_XFF_VAR in body:
            out.append(f"code block ({lang or 'plain'}) uses append-mode X-Forwarded-For")
        directives = [ln.strip() for ln in body.splitlines() if ln.strip() and not ln.strip().startswith("#")]
        active = "\n".join(directives)
        if lang == "nginx" and re.search(r"\bproxy_pass\b", active):
            nginx_examples += 1
            xff = [d for d in directives if re.match(r"proxy_set_header\s+X-Forwarded-For\b", d, re.I)]
            if not xff or any(re.sub(r"\s+#.*$", "", d) != _NGINX_XFF_OK for d in xff):
                out.append(f"nginx proxy example must overwrite XFF exactly with '{_NGINX_XFF_OK}': {xff}")
            if not any(re.match(r"proxy_set_header\s+X-QGW-Proxy-Secret\s+\S", d) for d in directives):
                out.append("nginx proxy example lacks 'proxy_set_header X-QGW-Proxy-Secret'")
        if lang in ("caddyfile", "caddy") and re.search(r"\breverse_proxy\b", active):
            caddy_examples += 1
            xff = [d for d in directives if re.match(r"header_up\s+[+-]?X-Forwarded-For\b", d, re.I)]
            if not xff or any(re.sub(r"\s+#.*$", "", d) not in _CADDY_XFF_OK for d in xff):
                out.append(f"caddy proxy example must overwrite XFF with {_CADDY_XFF_OK}: {xff}")
            if not any(re.match(r"header_up\s+X-QGW-Proxy-Secret\s+\S", d) for d in directives):
                out.append("caddy proxy example lacks 'header_up X-QGW-Proxy-Secret'")
    if nginx_examples == 0:
        out.append("no nginx reverse-proxy example (```nginx with proxy_pass)")
    if caddy_examples == 0:
        out.append("no Caddy reverse-proxy example (```caddyfile with reverse_proxy)")
    return out


@pytest.mark.contract
def test_nb_doc_01_section_13_3_is_summary_and_no_plaintext_hello_token() -> None:
    bad = (
        "### 13.3 策略接入层\n\n#### 13.3.1 握手 `hello`\n\n"
        '```json\n{"t":"hello","p":{"strategy_id":"a","auth_token":"x"}}\n```\n\n## 14. 下一章\n'
    )
    bad_violations = _doc01_violations(bad)
    assert any("without subsections" in v for v in bad_violations)
    assert any("point to §20" in v for v in bad_violations)
    assert any("hello message carrying auth_token" in v for v in bad_violations)
    good = "### 13.3 策略接入层（已移至 §20）\n\n摘要，见 §20。\n\n### 13.4 其他\n"
    assert _doc01_violations(good) == []

    assert _doc01_violations(DESIGN_DOC.read_text(encoding="utf-8")) == []


@pytest.mark.contract
def test_nb_doc_06_proxy_examples_overwrite_xff_and_send_secret() -> None:
    bad = (
        "```nginx\nlocation = /qgw {\n    proxy_pass http://127.0.0.1:7280;\n"
        f"    proxy_set_header X-Forwarded-For {_APPEND_XFF_VAR};\n}}\n```\n\n"
        "```caddyfile\nexample.com {\n\treverse_proxy 127.0.0.1:7280 {\n"
        "\t\t# header_up X-Forwarded-For {remote_host}\n\t\theader_up +X-Forwarded-For {remote_host}\n\t}\n}\n```\n"
    )
    bad_violations = _doc06_violations(bad)
    assert any("append-mode" in v for v in bad_violations)
    assert any(v.startswith("nginx proxy example must overwrite XFF") for v in bad_violations)
    assert any("nginx proxy example lacks" in v for v in bad_violations)
    assert any(v.startswith("caddy proxy example must overwrite XFF") for v in bad_violations)
    assert any("caddy proxy example lacks" in v for v in bad_violations)
    assert any("no nginx" in v for v in _doc06_violations("```nginx\nserver {}\n```\n"))
    good = (
        "```nginx\nlocation = /qgw {\n    proxy_pass http://127.0.0.1:7280;\n"
        f'    {_NGINX_XFF_OK}\n    proxy_set_header X-QGW-Proxy-Secret "<secret>";\n}}\n```\n\n'
        "```caddyfile\nexample.com {\n\treverse_proxy 127.0.0.1:7280 {\n"
        "\t\theader_up X-Forwarded-For {remote_host}\n\t\theader_up X-QGW-Proxy-Secret {env.QGW_PROXY_SECRET}\n"
        "\t}\n}\n```\n"
    )
    assert _doc06_violations(good) == []

    assert _doc06_violations(DESIGN_DOC.read_text(encoding="utf-8")) == []


_PLACEHOLDER_LABEL = "示意（含占位）"


def _section_20(text: str) -> list[str]:
    lines = text.splitlines()
    heads = _headings(text)
    start = next((ln for ln, lvl, title in heads if lvl == 2 and title.startswith("20.")), None)
    if start is None:
        return []
    end = next((ln for ln, lvl, _ in heads if lvl <= 2 and ln > start), len(lines))
    return lines[start:end]


def _json_blocks_with_context(lines: list[str]) -> list[tuple[str, str, str]]:
    """``(info string, body, preceding non-blank line)`` for each ```json block."""
    out: list[tuple[str, str, str]] = []
    fence: str | None = None
    info = prev = ""
    body: list[str] = []
    last_text = ""
    for line in lines:
        m = _FENCE_RE.match(line)
        if fence is None:
            if m:
                fence, info, prev, body = m.group(1), m.group(2).strip(), last_text, []
            elif line.strip():
                last_text = line
            continue
        if m and m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and not m.group(2).strip():
            if info.split()[:1] == ["json"]:
                out.append((info, "\n".join(body), prev))
            fence = None
            last_text = ""
            continue
        body.append(line)
    return out


def _doc02_violations(text: str) -> tuple[list[str], int, int]:
    """Check §20 sample frames: placeholder samples decode structurally, the others strictly with their DTO."""
    import json

    import msgspec

    from qmt_gateway.domain import nb_wire
    from qmt_gateway.northbound.rpc import NB_METHODS
    from qmt_gateway.protocol.codec import decode_envelope
    from qmt_gateway.protocol.errors import ProtocolError

    out: list[str] = []
    n_placeholder = n_strict = 0
    decoder = json.JSONDecoder()
    for info, body, prev in _json_blocks_with_context(_section_20(text)):
        placeholder = _PLACEHOLDER_LABEL in info or _PLACEHOLDER_LABEL in prev
        req_ids: dict[int, str] = {}
        pos = 0
        while True:
            while pos < len(body) and body[pos].isspace():
                pos += 1
            if pos >= len(body):
                break
            try:
                value, end = decoder.raw_decode(body, pos)
            except json.JSONDecodeError as exc:
                if '"v"' in body:
                    out.append(f"unparseable sample frame block: {exc}")
                break
            frame_text, pos = body[pos:end], end
            if not (isinstance(value, dict) and "v" in value and "t" in value):
                continue
            frame = frame_text.encode("utf-8")
            label = f"{value.get('t')}#{value.get('id', '')}"
            if placeholder:
                n_placeholder += 1
                try:
                    decode_envelope(frame)
                except ProtocolError as exc:
                    out.append(f"placeholder sample {label} is not a valid envelope: {exc}")
                continue
            n_strict += 1
            try:
                env, codec = decode_envelope(frame, strict_inbound=True)
                t = env.t
                p_type: type[msgspec.Struct] | None
                if t == "rpc_req":
                    if env.m not in NB_METHODS or env.id is None:
                        out.append(f"sample {label}: unknown method {env.m!r}")
                        continue
                    req_ids[env.id] = env.m
                    p_type = NB_METHODS[env.m].params
                elif t == "rpc_resp" and env.e is None:
                    method = req_ids.get(env.id) if env.id is not None else None
                    if method is None:
                        out.append(f"sample {label}: rpc_resp without a preceding rpc_req in the same block")
                        continue
                    p_type = NB_METHODS[method].result
                elif t == "rpc_resp":
                    p_type = None
                elif t == "hb":
                    p_type = nb_wire.HbServer if "owner_heads" in value.get("p", {}) else nb_wire.HbClient
                elif t in nb_wire.MESSAGE_TYPES:
                    p_type = nb_wire.MESSAGE_TYPES[t]
                else:
                    out.append(f"sample {label}: unknown message type")
                    continue
                if p_type is None:
                    if not isinstance(env.p, msgspec.UnsetType):
                        out.append(f"sample {label}: unexpected p")
                else:
                    if not isinstance(env.p, msgspec.Raw):
                        out.append(f"sample {label}: missing p")
                        continue
                    p = msgspec.json.decode(env.p, type=p_type, strict=True)
                    if t == "bye" and (p.code, p.reason) not in nb_wire.BYE_COMBINATIONS:
                        out.append(f"sample {label}: invalid bye combination")
                if env.e is not None and env.e.data is not None:
                    data_type = nb_wire.ERROR_DATA_TYPES.get(env.e.code)
                    if data_type is None:
                        out.append(f"sample {label}: {env.e.code} carries no data")
                    else:
                        msgspec.convert(env.e.data, data_type, strict=True)
            except (ProtocolError, msgspec.ValidationError, msgspec.DecodeError) as exc:
                out.append(f"sample {label} fails strict DTO decoding: {exc}")
    return out, n_placeholder, n_strict


@pytest.mark.contract
def test_nb_doc_02_sample_frames_decode() -> None:
    """T-NB-DOC-02: §20 sample frames — those labelled 示意（含占位） decode as envelopes, all others decode strictly
    with their DTO; the chapter states that byte-exact handshake frames are the golden vectors."""
    good_proof = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
    hello = (
        '{"v":1,"t":"hello","ts_us":1,"p":{"strategy_id":"alpha1","client_instance_id":"c2a9f0e1b3d4a5f6",'
        '"client_nonce":"%s","codecs":["json"],"proof":"%s"}}'
    )
    placeholder_hello = hello % ("<43 字符 base64url>", "<43 字符 base64url>")
    bad = (
        "## 20. 北向\n\n### 20.8 握手\n\n样例：\n\n```json\n" + placeholder_hello + "\n```\n\n"
        '```json\n{"v":1,"t":"bye","ts_us":1,"p":{"code":"E_SESSION_CLOSED","reason":"superseded","reason":"x"}}\n'
        '{"v":1,"t":"rpc_resp","ts_us":1,"id":9,"p":{"server_us":1}}\n'
        '{"v":1,"t":"bye","ts_us":1,"p":{"code":"E_SESSION_CLOSED","reason":"replaced"}}\n```\n\n## 21. 其他\n'
    )
    bad_violations, _, n_bad_strict = _doc02_violations(bad)
    assert n_bad_strict == 4
    assert any(v.startswith("sample hello#") and "strict DTO" in v for v in bad_violations)
    assert any(v.startswith("sample bye#") and "duplicate" in v for v in bad_violations)
    assert any("without a preceding rpc_req" in v for v in bad_violations)
    assert any("invalid bye combination" in v for v in bad_violations)
    good = (
        "## 20. 北向\n\n样例帧（示意（含占位））：\n\n```json\n" + placeholder_hello + "\n```\n\n"
        "```json\n" + hello % (good_proof, good_proof) + "\n"
        '{"v":1,"t":"rpc_req","ts_us":1,"id":3,"m":"sys.ping","p":{}}\n'
        '{"v":1,"t":"rpc_resp","ts_us":1,"id":3,"p":{"server_us":1}}\n```\n'
    )
    assert _doc02_violations(good) == ([], 1, 3)

    text = DESIGN_DOC.read_text(encoding="utf-8")
    violations, n_placeholder, n_strict = _doc02_violations(text)
    assert violations == []
    assert n_placeholder >= 4 and n_strict >= 15
    section = "\n".join(_section_20(text))
    assert _PLACEHOLDER_LABEL in section and "wire_golden/northbound" in section
    assert "以黄金向量为准" in section and "nb_auth_vectors.json" in section
