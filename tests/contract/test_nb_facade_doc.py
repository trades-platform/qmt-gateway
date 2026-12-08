"""Documentation contract: doc/design.md §10 lists exactly the public GatewayService facade (T-NB-SVC-11)."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path
import re

from qmt_gateway.service import GatewayService

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DESIGN_DOC = REPO_ROOT / "doc" / "design.md"

# (name, kind, has_default) per parameter after self/cls; kind is "pos" or "kw" (keyword-only).
Params = tuple[tuple[str, str, bool], ...]
Entry = tuple[str, Params]


def _section_10_block() -> str:
    text = DESIGN_DOC.read_text(encoding="utf-8")
    m = re.search(r"^## 10\. .*?$(.*?)^## 11\. ", text, re.M | re.S)
    assert m is not None, "doc/design.md §10 not found"
    blocks = re.findall(r"^```python\n(.*?)^```$", m.group(1), re.M | re.S)
    facade = [b for b in blocks if re.search(r"^class GatewayService\b", b, re.M)]
    assert len(facade) == 1, "§10 must contain exactly one ```python block defining class GatewayService"
    return str(facade[0])


def _doc_api(src: str) -> dict[str, Entry]:
    cls = next(n for n in ast.parse(src).body if isinstance(n, ast.ClassDef) and n.name == "GatewayService")
    api: dict[str, Entry] = {}
    for node in cls.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        assert node.name not in api, f"§10 lists {node.name} twice"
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
        positional = [*a.posonlyargs, *a.args]
        if kind == "property" or not kind.startswith("staticmethod"):
            positional = positional[1:]
        n_pos_defaults = len(a.defaults)
        params: list[tuple[str, str, bool]] = []
        for i, arg in enumerate(positional):
            params.append((arg.arg, "pos", i >= len(positional) - n_pos_defaults))
        for arg, default in zip(a.kwonlyargs, a.kw_defaults):
            params.append((arg.arg, "kw", default is not None))
        if a.vararg is not None:
            params.append((a.vararg.arg, "varargs", False))
        if a.kwarg is not None:
            params.append((a.kwarg.arg, "varkw", False))
        api[node.name] = (kind, tuple(params))
    return api


def _func_kind(fn: object) -> str:
    return "async" if inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn) else "sync"


def _sig_params(fn: object, *, drop_first: bool) -> Params:
    out: list[tuple[str, str, bool]] = []
    params = list(inspect.signature(fn).parameters.values())  # type: ignore[arg-type]
    for p in params[1:] if drop_first else params:
        kind = {
            inspect.Parameter.POSITIONAL_ONLY: "pos",
            inspect.Parameter.POSITIONAL_OR_KEYWORD: "pos",
            inspect.Parameter.KEYWORD_ONLY: "kw",
            inspect.Parameter.VAR_POSITIONAL: "varargs",
            inspect.Parameter.VAR_KEYWORD: "varkw",
        }[p.kind]
        has_default = p.default is not inspect.Parameter.empty
        out.append((p.name, kind, has_default))
    return tuple(out)


def _reflected_api(cls: type) -> dict[str, Entry]:
    api: dict[str, Entry] = {}
    for name, obj in vars(cls).items():
        if name.startswith("_"):
            continue
        if isinstance(obj, property):
            api[name] = ("property", ())
        elif isinstance(obj, classmethod):
            api[name] = (f"classmethod:{_func_kind(obj.__func__)}", _sig_params(obj.__func__, drop_first=True))
        elif isinstance(obj, staticmethod):
            api[name] = (f"staticmethod:{_func_kind(obj.__func__)}", _sig_params(obj.__func__, drop_first=False))
        elif inspect.isfunction(obj):
            api[name] = (_func_kind(obj), _sig_params(obj, drop_first=True))
        else:
            api[name] = ("attribute", ())
    return api


def _diff(doc: dict[str, Entry], real: dict[str, Entry]) -> list[str]:
    problems = [f"missing in §10: {n} {real[n]}" for n in sorted(real.keys() - doc.keys())]
    problems += [f"not a public GatewayService member: {n}" for n in sorted(doc.keys() - real.keys())]
    problems += [f"{n}: §10 {doc[n]} != code {real[n]}" for n in sorted(doc.keys() & real.keys()) if doc[n] != real[n]]
    return problems


def test_nb_svc_11_section_10_matches_service_reflection() -> None:
    """T-NB-SVC-11: the §10 method list equals GatewayService's public members (name, sync/async/property/
    classmethod kind, parameter names, keyword-only markers and default presence)."""
    doc = _doc_api(_section_10_block())
    real = _reflected_api(GatewayService)
    for required in (
        "clock",
        "attach_event_subscriber_sync",
        "continue_event_replay",
        "detach_event_subscriber",
        "event_cursor",
        "owner_head",
        "seq_epoch",
        "cancel_orders_on_disconnect",
        "open_order_counts_by_strategy",
        "emit_alert",
    ):
        assert required in real, f"GatewayService lacks northbound facade member {required}"
    assert doc["clock"] == ("property", ())
    assert _diff(doc, real) == []

    # Negative samples: the comparison must catch an omitted method, a sync/async mismatch, a renamed or
    # keyword-only-flipped parameter, and an undocumented extra member.
    missing = dict(doc)
    del missing["emit_alert"]
    assert _diff(missing, real) == [f"missing in §10: emit_alert {real['emit_alert']}"]
    wrong_kind = {**doc, "owner_head": ("async", doc["owner_head"][1])}
    assert len(_diff(wrong_kind, real)) == 1
    kind, params = doc["event_cursor"]
    renamed = {**doc, "event_cursor": (kind, (("account", "pos", False),))}
    assert len(_diff(renamed, real)) == 1
    kind, params = doc["subscribe_quotes"]
    flipped = {**doc, "subscribe_quotes": (kind, tuple((n, "pos", d) for n, _k, d in params))}
    assert len(_diff(flipped, real)) == 1

    class _Extra(GatewayService):
        def secret_backdoor(self) -> None: ...

    assert _diff(doc, {**real, **_reflected_api(_Extra)}) == [f"missing in §10: secret_backdoor {('sync', ())}"]
    src = _section_10_block().replace("    def emit_alert(", "    async def emit_alert(")
    expected = f"emit_alert: §10 {('async', real['emit_alert'][1])} != code {real['emit_alert']}"
    assert _diff(_doc_api(src), real) == [expected]
