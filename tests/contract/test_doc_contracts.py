"""Consolidated documentation contract checks against ``doc/design.md`` and ``config/gateway.example.yaml``."""

from __future__ import annotations

import ast
import inspect
import json
from pathlib import Path
import re

import msgspec
import pytest

from qmt_gateway.config import load_config, load_config_text
from qmt_gateway.domain import nb_wire
from qmt_gateway.northbound.rpc import NB_METHODS, NbMethodSpec
from qmt_gateway.protocol.codec import decode_envelope
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.spi import is_canonical_loopback_literal

pytestmark = [pytest.mark.contract]

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DESIGN_DOC = REPO_ROOT / "doc" / "design.md"
EXAMPLE = REPO_ROOT / "config" / "gateway.example.yaml"

_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*)$")
_HELLO_RE = re.compile(r"""["']hello["']|\bt\s*[:=]\s*["']?hello\b|\bhello\s*[{(]|\bMSG_HELLO\b""")
_APPEND_XFF_VAR = "$proxy_add_" + "x_forwarded_for"
_NGINX_XFF_OK = "proxy_set_header X-Forwarded-For $remote_addr;"
_CADDY_XFF_OK = ("header_up X-Forwarded-For {remote_host}", "header_up X-Forwarded-For {client_ip}")
_PLACEHOLDER_LABEL = "示意（含占位）"
_CODE_RE = re.compile(r"`([^`]*)`")
_IDENT_RE = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)")
_RPC_TABLE_TITLE = "**RPC 方法目录与参数约束**"
_RPC_HEADER = ["`m`", "`p`（括号内为约束与默认值）", "类别", "Agent / 南向", "副作用", "结果 `p`"]

_DOC_ENV = {
    "QGW_AGENT_HTSC01_TOKEN": "htsc01_doc_example_token_at_least_32_characters",
    "QGW_AGENT_GJ01_TOKEN": "gj01_doc_example_token_at_least_32_characters_x",
    "QGW_STRAT_ALPHA1_SECRET": "Doc-alpha1_SECRET_0123456789abcdefghijklmnop",
}

Params = tuple[tuple[str, str, bool], ...]
Entry = tuple[str, Params]


def _fenced_blocks(lines: list[str]) -> list[tuple[str, str, str]]:
    """Return ``(info, body, preceding_nonblank_line)`` for each fenced code block."""
    out: list[tuple[str, str, str]] = []
    fence: str | None = None
    info = prev = last_text = ""
    body: list[str] = []
    for line in lines:
        m = _FENCE_RE.match(line)
        if fence is None:
            if m:
                fence, info, prev, body = m.group(1), m.group(2).strip(), last_text, []
            elif line.strip():
                last_text = line
            continue
        if m and m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and not m.group(2).strip():
            out.append((info, "\n".join(body), prev))
            fence = None
            last_text = ""
            continue
        body.append(line)
    return out


def _headings(lines: list[str]) -> list[tuple[int, int, str]]:
    out: list[tuple[int, int, str]] = []
    fence: str | None = None
    for i, line in enumerate(lines):
        m = _FENCE_RE.match(line)
        if m:
            if fence is None:
                fence = m.group(1)
            elif m.group(1)[0] == fence[0] and len(m.group(1)) >= len(fence) and not m.group(2).strip():
                fence = None
            continue
        if fence is None and (h := _HEADING_RE.match(line)):
            out.append((i, len(h.group(1)), h.group(2).strip()))
    return out


def test_doc_security_examples_no_plaintext_hello_and_safe_proxy() -> None:
    """No plaintext auth_token in hello blocks; nginx/caddy proxy examples overwrite XFF and send secret."""
    lines = DESIGN_DOC.read_text(encoding="utf-8").splitlines()
    nginx_n = caddy_n = 0
    for info, body, _ in _fenced_blocks(lines):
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


def test_doc_section_11_2_yaml_loads_and_matches_example() -> None:
    """§11.2 YAML loads on Linux and win32, enables only loopback tcp, and matches config/gateway.example.yaml."""
    text = DESIGN_DOC.read_text(encoding="utf-8")
    start = text.index("### 11.2 ")
    section = text[start:]
    if (nxt := re.search(r"^#{1,3} ", section[len("### 11.2") :], re.M)) is not None:
        section = section[: len("### 11.2") + nxt.start()]
    m = re.search(r"^```yaml\n(.*?)^```\s*$", section, re.M | re.S)
    assert m is not None
    yaml_text = m.group(1)
    for platform in ("linux", "win32"):
        cfg = load_config_text(yaml_text, env=_DOC_ENV, platform=platform)
        assert cfg.northbound is not None and cfg.strategies
        eps = [lc.endpoint() for lc in cfg.northbound.listeners]
        assert eps and all(ep.scheme == "tcp" and is_canonical_loopback_literal(ep.host) for ep in eps)
    for marker in ("tls://", "unix://", "npipe://./pipe/qgw-nb", "wss://", "proxy:", "QGW_PROXY_SECRET"):
        hit = [ln for ln in yaml_text.splitlines() if marker in ln]
        assert hit and all(ln.lstrip().startswith("#") or "#" in ln.split(marker)[0] for ln in hit), marker
    assert load_config_text(yaml_text, env=_DOC_ENV) == load_config(EXAMPLE, env=_DOC_ENV)


def test_doc_section_10_facade_matches_service_reflection() -> None:
    """§10 GatewayService stub matches the live reflected public GatewayService API."""
    text = DESIGN_DOC.read_text(encoding="utf-8")
    m = re.search(r"^## 10\. .*?$(.*?)^## 11\. ", text, re.M | re.S)
    assert m is not None
    blocks = [
        b
        for b in re.findall(r"^```python\n(.*?)^```$", m.group(1), re.M | re.S)
        if re.search(r"^class GatewayService\b", b, re.M)
    ]
    assert len(blocks) == 1

    cls_node = next(
        n for n in ast.parse(blocks[0]).body if isinstance(n, ast.ClassDef) and n.name == "GatewayService"
    )
    doc_api: dict[str, Entry] = {}
    for node in cls_node.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        decos = {d.id for d in node.decorator_list if isinstance(d, ast.Name)}
        if "property" in decos:
            kind = "property"
        else:
            kind = "async" if isinstance(node, ast.AsyncFunctionDef) else "sync"
            if "classmethod" in decos:
                kind = f"classmethod:{kind}"
            elif "staticmethod" in decos:
                kind = f"staticmethod:{kind}"
        a = node.args
        pos = [*a.posonlyargs, *a.args]
        if kind == "property" or not kind.startswith("staticmethod"):
            pos = pos[1:]
        params: list[tuple[str, str, bool]] = [
            (arg.arg, "pos", i >= len(pos) - len(a.defaults)) for i, arg in enumerate(pos)
        ]
        params += [(arg.arg, "kw", d is not None) for arg, d in zip(a.kwonlyargs, a.kw_defaults)]
        if a.vararg is not None:
            params.append((a.vararg.arg, "varargs", False))
        if a.kwarg is not None:
            params.append((a.kwarg.arg, "varkw", False))
        doc_api[node.name] = (kind, tuple(params))

    def _fkind(fn: object) -> str:
        return "async" if inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn) else "sync"

    def _sparams(fn: object, *, drop_first: bool) -> Params:
        ps = list(inspect.signature(fn).parameters.values())  # type: ignore[arg-type]
        kind_map = {
            inspect.Parameter.POSITIONAL_ONLY: "pos",
            inspect.Parameter.POSITIONAL_OR_KEYWORD: "pos",
            inspect.Parameter.KEYWORD_ONLY: "kw",
            inspect.Parameter.VAR_POSITIONAL: "varargs",
            inspect.Parameter.VAR_KEYWORD: "varkw",
        }
        selected = ps[1:] if drop_first else ps
        return tuple((p.name, kind_map[p.kind], p.default is not inspect.Parameter.empty) for p in selected)

    real_api: dict[str, Entry] = {}
    for name, obj in vars(GatewayService).items():
        if name.startswith("_"):
            continue
        if isinstance(obj, property):
            real_api[name] = ("property", ())
        elif isinstance(obj, classmethod):
            real_api[name] = (f"classmethod:{_fkind(obj.__func__)}", _sparams(obj.__func__, drop_first=True))
        elif isinstance(obj, staticmethod):
            real_api[name] = (f"staticmethod:{_fkind(obj.__func__)}", _sparams(obj.__func__, drop_first=False))
        elif inspect.isfunction(obj):
            real_api[name] = (_fkind(obj), _sparams(obj, drop_first=True))
        else:
            real_api[name] = ("attribute", ())

    assert doc_api == real_api


def test_doc_section_20_9_rpc_table_matches_nb_methods() -> None:
    """§20.9 RPC method table matches ``northbound/rpc.py::NB_METHODS``."""
    text = DESIGN_DOC.read_text(encoding="utf-8")
    rows: list[list[str]] = []
    in_table = False
    for line in text[text.index(_RPC_TABLE_TITLE) :].splitlines()[1:]:
        if line.startswith("|"):
            in_table = True
            rows.append([c.strip() for c in line.strip().strip("|").split("|")])
        elif in_table:
            break
    assert rows and rows[0] == _RPC_HEADER
    rows = rows[2:]

    def _first_code(cell: str) -> str:
        m = _CODE_RE.search(cell)
        assert m is not None, cell
        return m.group(1)

    def _strip_groups(s: str) -> str:
        out: list[str] = []
        depth = 0
        for ch in s:
            if ch in "([{":
                depth += 1
            elif ch in ")]}":
                depth -= 1
            elif depth == 0:
                out.append(ch)
        assert depth == 0, s
        return "".join(out)

    def _param_names(cell: str) -> set[str]:
        code = _first_code(cell).strip()
        if code == "{}":
            return set()
        return {m.group(1) for part in _strip_groups(code).split(",") if (m := _IDENT_RE.match(part))}

    def _result_names(cell: str) -> set[str]:
        code = _first_code(cell).strip()
        assert code.startswith("{") and code.endswith("}"), code
        top, buf, depth = [], [], 0
        for ch in code[1:-1]:
            if ch in "([{":
                depth += 1
            elif ch in ")]}":
                depth -= 1
            if ch == "," and depth == 0:
                top.append("".join(buf))
                buf = []
            else:
                buf.append(ch)
        top.append("".join(buf))
        return {m.group(1) for part in top if (m := _IDENT_RE.match(part.split(":", 1)[0]))}

    def _southbound(spec: NbMethodSpec) -> str:
        if spec.agent == "never":
            return "—"
        return f"{ {'always': '✔', 'fallback': '仅 fallback'}[spec.agent] } / {spec.southbound}"

    assert [_first_code(r[0]) for r in rows] == list(NB_METHODS)
    for row in rows:
        spec = NB_METHODS[_first_code(row[0])]
        assert _param_names(row[1]) == {f.encode_name for f in msgspec.structs.fields(spec.params)}
        assert row[2] == spec.category + ("·优先" if spec.priority else "")
        assert row[3] == _southbound(spec)
        assert row[4] == ("✔" if spec.side_effect else "—")
        assert _result_names(row[5]) == {f.encode_name for f in msgspec.structs.fields(spec.result)}


def test_doc_section_20_sample_frames_decode() -> None:
    """§20 JSON sample frames decode cleanly against ``nb_wire`` / ``NB_METHODS``."""
    lines = DESIGN_DOC.read_text(encoding="utf-8").splitlines()
    heads = _headings(lines)
    start = next(ln for ln, lvl, title in heads if lvl == 2 and title.startswith("20."))
    end = next((ln for ln, lvl, _ in heads if lvl <= 2 and ln > start), len(lines))
    sec20 = lines[start:end]

    n_placeholder = n_strict = 0
    decoder = json.JSONDecoder()
    for info, body, prev in _fenced_blocks(sec20):
        if info.split()[:1] != ["json"]:
            continue
        placeholder = _PLACEHOLDER_LABEL in info or _PLACEHOLDER_LABEL in prev
        req_ids: dict[int, str] = {}
        pos = 0
        while True:
            while pos < len(body) and body[pos].isspace():
                pos += 1
            if pos >= len(body):
                break
            try:
                value, end_pos = decoder.raw_decode(body, pos)
            except json.JSONDecodeError as exc:
                assert '"v"' not in body, f"unparseable sample frame block: {exc}"
                break
            frame_text, pos = body[pos:end_pos], end_pos
            if not (isinstance(value, dict) and "v" in value and "t" in value):
                continue
            frame = frame_text.encode("utf-8")
            if placeholder:
                n_placeholder += 1
                decode_envelope(frame)
                continue
            n_strict += 1
            env, _ = decode_envelope(frame, strict_inbound=True)
            t = env.t
            p_type: type[msgspec.Struct] | None
            if t == "rpc_req":
                assert env.m in NB_METHODS and env.id is not None
                req_ids[env.id] = env.m
                p_type = NB_METHODS[env.m].params
            elif t == "rpc_resp" and env.e is None:
                assert env.id is not None and env.id in req_ids
                p_type = NB_METHODS[req_ids[env.id]].result
            elif t == "rpc_resp":
                p_type = None
            elif t == "hb":
                p_type = nb_wire.HbServer if "owner_heads" in value.get("p", {}) else nb_wire.HbClient
            else:
                p_type = nb_wire.MESSAGE_TYPES[t]
            if p_type is None:
                assert isinstance(env.p, msgspec.UnsetType)
            else:
                assert isinstance(env.p, msgspec.Raw)
                p = msgspec.json.decode(env.p, type=p_type, strict=True)
                if t == "bye":
                    assert (p.code, p.reason) in nb_wire.BYE_COMBINATIONS
            if env.e is not None and env.e.data is not None:
                data_type = nb_wire.ERROR_DATA_TYPES[env.e.code]
                msgspec.convert(env.e.data, data_type, strict=True)

    assert n_placeholder >= 4 and n_strict >= 15
