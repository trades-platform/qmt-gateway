"""Documentation contract: the doc/design.md §20.9 RPC method table equals ``northbound/rpc.py`` (T-NB-PRO-27)."""

from __future__ import annotations

import re
from pathlib import Path

import msgspec
import pytest

from qmt_gateway.northbound.rpc import NB_METHODS, NbMethodSpec

DESIGN_DOC = Path(__file__).resolve().parent.parent.parent / "doc" / "design.md"
TABLE_TITLE = "**RPC 方法目录与参数约束**"
HEADER = ["`m`", "`p`（括号内为约束与默认值）", "类别", "Agent / 南向", "副作用", "结果 `p`"]
_CODE = re.compile(r"`([^`]*)`")
_IDENT = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)")


def _table(text: str) -> list[list[str]]:
    start = text.index(TABLE_TITLE)
    lines = text[start:].splitlines()[1:]
    rows: list[list[str]] = []
    in_table = False
    for line in lines:
        if line.startswith("|"):
            in_table = True
            rows.append([c.strip() for c in line.strip().strip("|").split("|")])
        elif in_table:
            break
    assert rows and rows[0] == HEADER, rows[:1]
    assert set(rows[1][0]) <= set("-"), rows[1]
    return rows[2:]


def _strip_groups(s: str) -> str:
    """Drop every balanced ``(...)``/``[...]``/``{...}`` group (constraints, regexes, nested result shapes)."""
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


def _first_code(cell: str) -> str:
    m = _CODE.search(cell)
    assert m is not None, cell
    return m.group(1)


def _names(listing: str) -> list[str]:
    names = []
    for part in _strip_groups(listing).split(","):
        m = _IDENT.match(part)
        if m is not None:
            names.append(m.group(1))
    return names


def _param_names(cell: str) -> list[str]:
    code = _first_code(cell)
    return [] if code.strip() == "{}" else _names(code)


def _result_names(cell: str) -> list[str]:
    code = _first_code(cell).strip()
    assert code.startswith("{") and code.endswith("}"), code
    top: list[str] = []
    depth = 0
    buf: list[str] = []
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
    return [m.group(1) for part in top if (m := _IDENT.match(part.split(":", 1)[0])) is not None]


def _fields(struct: type[msgspec.Struct]) -> list[str]:
    return [f.encode_name for f in msgspec.structs.fields(struct)]


def _category(spec: NbMethodSpec) -> str:
    return spec.category + ("·优先" if spec.priority else "")


def _southbound(spec: NbMethodSpec) -> str:
    if spec.agent == "never":
        assert spec.southbound is None
        return "—"
    agent = {"always": "✔", "fallback": "仅 fallback"}[spec.agent]
    return f"{agent} / {spec.southbound}"


def _violations(text: str) -> list[str]:
    out: list[str] = []
    rows = _table(text)
    doc_methods = [_first_code(r[0]) for r in rows]
    if doc_methods != list(NB_METHODS):
        out.append(f"method list/order differs: doc={doc_methods} code={list(NB_METHODS)}")
    for row in rows:
        if len(row) != len(HEADER):
            out.append(f"malformed row {row}")
            continue
        m = _first_code(row[0])
        spec = NB_METHODS.get(m)
        if spec is None:
            out.append(f"{m}: not in NB_METHODS")
            continue
        if set(_param_names(row[1])) != set(_fields(spec.params)):
            out.append(f"{m}: params {_param_names(row[1])} != {_fields(spec.params)}")
        if row[2] != _category(spec):
            out.append(f"{m}: category {row[2]!r} != {_category(spec)!r}")
        if row[3] != _southbound(spec):
            out.append(f"{m}: agent/southbound {row[3]!r} != {_southbound(spec)!r}")
        if row[4] != ("✔" if spec.side_effect else "—"):
            out.append(f"{m}: side effect {row[4]!r} != {spec.side_effect}")
        if set(_result_names(row[5])) != set(_fields(spec.result)):
            out.append(f"{m}: result {_result_names(row[5])} != {_fields(spec.result)}")
    return out


@pytest.mark.contract
def test_nb_pro_27_doc_method_table_matches_rpc_table() -> None:
    """T-NB-PRO-27: the §20.9 method table (methods and order, parameter names, category/priority lane, Agent use and
    light/heavy gate, side effect, result keys) equals the reflected ``northbound/rpc.py`` table; a mutated copy of the
    document is detected (negative sample)."""
    text = DESIGN_DOC.read_text(encoding="utf-8")
    assert _violations(text) == []
    rows = _table(text)
    assert len(rows) == len(NB_METHODS) == 26
    mutations = [
        ("| `get_debts` |", "| `get_debtz` |"),
        (
            '| `get_sector_list` | `category(≤64)=""` | quote | ✔ / heavy |',
            '| `get_sector_list` | `category(≤64)=""` | quote | ✔ / light |',
        ),
        ("| `cancel_all` | `account_id?, symbol?` | trade·优先 |", "| `cancel_all` | `account_id?, symbol?` | trade |"),
        ("`{trades}` |", "`{trades, total}` |"),
        ("| `get_order` | `order_uid(≥1)` | read | — | — |", "| `get_order` | `order_uid(≥1)` | read | — | ✔ |"),
        ("`job_id(1..64)`", "`job_id(1..64), agent_id?`"),
    ]
    for old, new in mutations:
        assert old in text, old
        assert _violations(text.replace(old, new, 1)), new
