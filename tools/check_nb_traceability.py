#!/usr/bin/env python3
"""Traceability gate of the northbound change (T-NB-DOC-05, tasks §23.3).

    uv run python tools/check_nb_traceability.py

``openspec/`` is git-ignored, so a clean Git checkout has no
``openspec/changes/northbound-protocol-transport/tasks.md``.
:func:`check_repo` therefore picks one of two modes by the presence of that file; neither mode skips nor fails because
the file is absent, and each is one pure function over texts (so the negative samples of
``tests/contract/test_nb_traceability.py`` run the very code that checks the tree):

- **full mode** (``tasks.md`` exists) — :func:`check_traceability` over ``tasks.md``, ``doc/design.md`` and the output
  of ``pytest --collect-only -q``: rules (a)–(d) below.
- **tracked mode** (``tasks.md`` absent) — :func:`check_tracked_traceability` over the tracked ``doc/design.md`` and
  the collect output: the ID universe is the set of IDs expanded from the §17 table rows (grammar of rule (b)), which
  MUST be non-empty; each ID MUST be listed exactly once (no duplicate row, no overlapping range), no cell may be
  unparseable, every ``T-NB-XXX-nn`` / ``T-NB-XXX-*`` elsewhere in §17 must name a table ID / family; and rule (c)
  holds with the table as the universe (exactly one ``test_<lowercase id>_…`` function per table ID that alone
  matches ``-k``, no ``test_nb_*`` function naming an ID outside the table, no collection error).

Full-mode rules:

(a) every ``T-NB-*`` ID of ``openspec/changes/northbound-protocol-transport/tasks.md`` is defined exactly once, every
    ``T-NB-*`` mention in the file refers to a defined ID, and the families of the defined IDs equal the ``族：…`` list
    of the preamble. ``T-NB-XXX-aa..bb`` expands to each ID (``aa`` gives the
    width). A mention is a *definition* only inside a task item (``- [ ]``/``- [x] N.N``), before the item's
    ``验证：`` clause, in one of these forms (anything else — later ``验证`` text, "运行 …", "见 …", "… 的拓扑" — is a
    reference):

    - ``…`ID`（说明）`` — the ID/range directly followed by its full-width description parenthesis;
    - ``…说明（`ID`）`` — the ID alone in a parenthesis labelling the preceding description;
    - ``- [ ] N.N `ID`：说明`` — the ID as the subject that opens the item;
    - ``…说明 `ID`。`` — the ID labelling the sentence it ends;
    - ``…`T-NB-XXX-aa..bb` 用例（`aa` …`` — a range followed, after a short noun, by its ``aa``-first sub-list.

(b) the table rows of ``doc/design.md`` §17 (all subsections up to the next level-2 heading) whose first cell starts
    with ``T-NB-`` cover every ID exactly once. First-cell grammar: items separated by ``、``/``,``/``，``, each
    ``T-NB-XXX-aa[..bb]``, ``XXX-aa[..bb]`` (switches family) or ``aa[..bb]`` (same family as the previous item);
    an ID listed twice (in one or several rows) is a violation.
    Any ``T-NB-XXX-nn`` / ``T-NB-XXX-*`` anywhere in §17 must name a tasks.md ID / family.

(c) for every ID exactly one collected test function (parametrization suffix stripped) is named
    ``test_<lowercase id with - → _>_…``, ``-k nb_xxx_nn`` (case-insensitive substring of the node ID) selects only
    that function, every collected ``test_nb_*`` function names a tasks.md ID, and collection had no error.

(d) no ``-k`` expression in tasks.md uses bracket / regex / range syntax (``[ ] * ? ^ $ { } | \\ ..``) and every
    ``nb_xxx_nn`` token in a ``-k`` expression names a tasks.md ID.

The report starts with the mode that ran (``mode: full`` / ``mode: tracked``) and the number of IDs checked.
Exit codes: 0 no violation; 1 violations (report on stdout); 2 the ``pytest --collect-only`` run itself failed.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
TASKS_MD = Path("openspec/changes/northbound-protocol-transport/tasks.md")
ZMQ_TASKS_MD = Path("openspec/changes/northbound-zmq-transport/tasks.md")
DESIGN_MD = Path("doc/design.md")

_ID = r"T-NB-([A-Z][A-Z0-9]*)-(\d+)(?:\.\.(\d+))?"
_ID_RE = re.compile(_ID)
_ONE_ID_RE = re.compile(r"T-NB-([A-Z][A-Z0-9]*)-(\d+)")
_WILDCARD_RE = re.compile(r"T-NB-([A-Z][A-Z0-9]*)-\*")
_ITEM_RE = re.compile(r"^\s*- \[[ xX]\] (\d+(?:\.\d+)*)\s+(.*)$")
_DEF_FORMS = (
    re.compile(rf"`{_ID}`（"),
    re.compile(rf"（`{_ID}`）"),
    re.compile(rf"^`{_ID}`："),
    re.compile(rf"(?:新增|定义)\s+`{_ID}`："),
    re.compile(rf"(?:^|\s)-\s+`{_ID}`："),
    re.compile(rf"`{_ID}`。"),
    re.compile(rf"`{_ID}`[^`、，；。（）]{{1,12}}（`(\d+)`"),
)
_VERIFY = "验证："
_FAMILIES_RE = re.compile(r"族：([^）]*)）")
_EXTRA_FAMILY_RE = re.compile(r"`T-NB-([A-Z][A-Z0-9]*)-<nn>`")
_K_EXPR_RE = re.compile(r"(?<![\w-])-k\s+(?:\"([^\"]*)\"|'([^']*)'|([^\s`\"'；，。）]+))")
_K_FORBIDDEN_RE = re.compile(r"[\[\]*?^${}|\\]|\.\.")
_K_ID_RE = re.compile(r"\bnb_([a-z][a-z0-9]*)_(\d{2,})\b")
_HEADING_RE = re.compile(r"^(#{1,6})\s+(.*)$")
_CELL_ITEM_RE = re.compile(r"^(?:T-NB-)?(?:([A-Z][A-Z0-9]*)-)?(\d+)(?:\.\.(\d+))?$")
_NODE_RE = re.compile(r"^(?P<path>[^\s\[:]+\.py)::(?P<rest>\S.*?)\s*$")
_TEST_ID_RE = re.compile(r"^test_nb_([a-z][a-z0-9]*)_(\d+)_")
_COLLECT_ERROR_RE = re.compile(r"^ERROR (\S+)")

RULES = {
    "a": "tasks.md definitions",
    "b": "doc/design.md §17 rows",
    "c": "collected tests",
    "d": "tasks.md -k selectors",
}
TRACKED_RULES = {
    "b": "doc/design.md §17 table (ID universe)",
    "c": "collected tests",
}
FULL, TRACKED = "full", "tracked"
_MODE_LINES = {
    FULL: f"mode: {FULL} ({TASKS_MD.as_posix()} present; rules [a]-[d])",
    TRACKED: f"mode: {TRACKED} ({TASKS_MD.as_posix()} absent; universe = {DESIGN_MD.as_posix()} §17 table rows)",
}


@dataclass
class TraceReport:
    """``universe``: ID → task items defining it (full mode) / §17 first cells listing it (tracked mode);
    ``violations``: rule → kind → offending items."""

    universe: dict[str, list[str]] = field(default_factory=dict)
    violations: dict[str, dict[str, list[str]]] = field(default_factory=dict)
    mode: str = FULL

    @property
    def rules(self) -> dict[str, str]:
        return RULES if self.mode == FULL else TRACKED_RULES

    def add(self, rule: str, kind: str, item: str) -> None:
        self.violations.setdefault(rule, {}).setdefault(kind, []).append(item)

    def kinds(self, rule: str) -> dict[str, list[str]]:
        return self.violations.get(rule, {})

    def families(self) -> dict[str, int]:
        return dict(sorted(Counter(_family(i) for i in self.universe).items()))

    @property
    def ok(self) -> bool:
        return not any(self.violations.values())


def _family(tid: str) -> str:
    return tid.split("-")[2]


def _id_key(tid: str) -> tuple[str, int]:
    _, _, fam, num = tid.split("-")
    return fam, int(num)


def expand(fam: str, first: str, last: str | None) -> list[str]:
    """``T-NB-<fam>-<first>..<last>`` → each ID, zero-padded to ``len(first)``; empty for a reversed range."""
    lo, hi = int(first), int(last if last is not None else first)
    return [f"T-NB-{fam}-{n:0{len(first)}d}" for n in range(lo, hi + 1)]


def condense(ids: Iterable[str]) -> str:
    """``T-NB-SDK-01..03; T-NB-SEC-05`` — sorted, consecutive numbers of one family folded into a range."""
    by_fam: dict[str, list[int]] = defaultdict(list)
    width: dict[str, int] = {}
    for tid in set(ids):
        fam, num = _id_key(tid)
        by_fam[fam].append(num)
        width[fam] = max(width.get(fam, 0), len(tid.rsplit("-", 1)[1]))
    parts: list[str] = []
    for fam in sorted(by_fam):
        nums = sorted(by_fam[fam])
        w = width[fam]
        start = prev = nums[0]
        for n in [*nums[1:], None]:
            if n is not None and n == prev + 1:
                prev = n
                continue
            parts.append(f"T-NB-{fam}-{start:0{w}d}" + (f"..{prev:0{w}d}" if prev != start else ""))
            if n is not None:
                start = prev = n
    return "; ".join(parts)


def _k_token(tid: str) -> str:
    """``T-NB-WS-35`` → ``nb_ws_35`` (the ``-k`` selector / test-name stem)."""
    return tid[len("T-") :].lower().replace("-", "_")


# ---------------------------------------------------------------------------------------------------------- (a), (d)


def _task_items(tasks_md: str) -> list[tuple[str, str]]:
    """``(label, text)`` of every checkbox item; indented continuations/sub-bullets join their item."""
    items: list[tuple[str, str]] = []
    current = False
    for line in tasks_md.splitlines():
        m = _ITEM_RE.match(line)
        if m:
            items.append((m.group(1), m.group(2)))
            current = True
        elif current and line[:1].isspace() and line.strip() and not line.lstrip().startswith(("#", ">")):
            label, text = items[-1]
            items[-1] = (label, f"{text} {line.strip()}")
        else:
            current = False
    return items


def _definitions(item_text: str) -> list[str]:
    head = item_text.rsplit(_VERIFY, 1)[0] if _VERIFY in item_text else item_text
    spans: set[tuple[int, int]] = set()
    out: list[str] = []
    for form in _DEF_FORMS:
        for m in form.finditer(head):
            fam, first, last = m.group(1), m.group(2), m.group(3)
            if form is _DEF_FORMS[-1] and (last is None or m.group(4) != first):
                continue
            span = m.span(1)
            if span in spans:
                continue
            spans.add(span)
            out.extend(expand(fam, first, last))
    return out


def _check_tasks(tasks_md: str, report: TraceReport) -> None:
    defined: dict[str, list[str]] = defaultdict(list)
    for label, text in _task_items(tasks_md):
        for tid in _definitions(text):
            defined[tid].append(label)
    for m in _ID_RE.finditer(tasks_md):
        fam, first, last = m.groups()
        if last is not None and (int(last) <= int(first) or len(last) != len(first)):
            report.add("a", "malformed range", m.group(0))
    report.universe = {tid: labels for tid, labels in sorted(defined.items(), key=lambda kv: _id_key(kv[0]))}
    for tid, labels in report.universe.items():
        if len(labels) > 1:
            report.add("a", "defined more than once", f"{tid} ({', '.join(labels)})")
    referenced = {tid for m in _ID_RE.finditer(tasks_md) for tid in expand(*m.groups())}
    for tid in sorted(referenced - defined.keys(), key=_id_key):
        report.add("a", "referenced but never defined", tid)
    declared_names: set[str] = set()
    declared = _FAMILIES_RE.search(tasks_md)
    if declared is not None:
        declared_names.update(part.split()[0] for part in declared.group(1).split("、") if part.strip())
    declared_names.update(_EXTRA_FAMILY_RE.findall(tasks_md))
    if declared_names:
        used = {_family(tid) for tid in defined}
        for fam in sorted(used - declared_names):
            report.add("a", "family not declared in the 族 list", fam)
        for fam in sorted(declared_names - used):
            report.add("a", "declared family without IDs", fam)


def _check_k_selectors(tasks_md: str, report: TraceReport) -> None:
    lowered = {_k_token(tid) for tid in report.universe}
    for m in _K_EXPR_RE.finditer(tasks_md):
        expr = next(g for g in m.groups() if g is not None)
        if _K_FORBIDDEN_RE.search(expr):
            report.add("d", "bracket/regex/range syntax in -k", f"-k {expr!r}")
        for tok in _K_ID_RE.finditer(expr):
            if tok.group(0) not in lowered:
                report.add("d", "-k names an ID not in tasks.md", f"-k {expr!r}: {tok.group(0)}")


# -------------------------------------------------------------------------------------------------------------- (b)


def _section_17(design_md: str) -> list[str]:
    lines = design_md.splitlines()
    fence: str | None = None
    out: list[str] = []
    inside = False
    for line in lines:
        stripped = line.lstrip()
        if stripped.startswith(("```", "~~~")):
            marker = stripped[:3]
            fence = None if fence == marker else (fence or marker)
            if inside:
                out.append(line)
            continue
        if fence is None:
            h = _HEADING_RE.match(line)
            if h and len(h.group(1)) <= 2:
                inside = len(h.group(1)) == 2 and re.match(r"17(\.|\s|$)", h.group(2).strip()) is not None
                continue
        if inside:
            out.append(line)
    return out


def _parse_id_cell(cell: str) -> list[str] | None:
    """IDs of a §17 first cell, or ``None`` when an item does not follow the grammar."""
    ids: list[str] = []
    fam: str | None = None
    for raw in re.split(r"[、,，]", cell.replace("`", "")):
        m = _CELL_ITEM_RE.match(raw.strip())
        if m is None:
            return None
        fam = m.group(1) or fam
        if fam is None or (m.group(3) is not None and int(m.group(3)) <= int(m.group(2))):
            return None
        ids.extend(expand(fam, m.group(2), m.group(3)))
    return ids


def _id_cell(line: str) -> str | None:
    """The first cell of a §17 table row when it starts with ``T-NB-`` (backticks allowed), else ``None``."""
    if not line.lstrip().startswith("|"):
        return None
    cell = line.strip().strip("|").split("|", 1)[0].strip()
    return cell if cell.replace("`", "").startswith("T-NB-") else None


def _check_design(design_md: str, report: TraceReport) -> None:
    rows: Counter[str] = Counter()
    mentioned: set[str] = set()
    families = {_family(tid) for tid in report.universe}
    lines = _section_17(design_md)
    if not lines:
        report.add("b", "§17 not found", "## 17.")
    for line in lines:
        for m in _ID_RE.finditer(line):
            mentioned.update(expand(*m.groups()))
        for m in _WILDCARD_RE.finditer(line):
            if m.group(1) not in families:
                report.add("b", "family not in tasks.md", m.group(0))
        cell = _id_cell(line)
        if cell is None:
            continue
        ids = _parse_id_cell(cell)
        if ids is None:
            report.add("b", "unparseable ID cell", cell)
            continue
        rows.update(ids)
        mentioned.update(ids)
    universe = report.universe.keys()
    for kind, ids in (
        ("missing row", [tid for tid in universe if tid not in rows]),
        ("not in tasks.md", [tid for tid in mentioned if tid not in universe]),
        ("listed more than once", [tid for tid, n in rows.items() if n > 1]),
    ):
        for tid in sorted(ids, key=_id_key):
            report.add("b", kind, tid)


def _check_table_universe(design_md: str, report: TraceReport) -> None:
    """Tracked mode: the §17 table rows define the universe; each ID listed exactly once, nothing else unknown."""
    rows: dict[str, list[str]] = defaultdict(list)
    mentioned: set[str] = set()
    wildcards: list[str] = []
    lines = _section_17(design_md)
    if not lines:
        report.add("b", "§17 not found", "## 17.")
    for line in lines:
        for m in _ID_RE.finditer(line):
            mentioned.update(expand(*m.groups()))
        wildcards.extend(m.group(0) for m in _WILDCARD_RE.finditer(line))
        cell = _id_cell(line)
        if cell is None:
            continue
        ids = _parse_id_cell(cell)
        if ids is None:
            report.add("b", "unparseable ID cell", cell)
            continue
        for tid in ids:
            rows[tid].append(cell)
    report.universe = {tid: cells for tid, cells in sorted(rows.items(), key=lambda kv: _id_key(kv[0]))}
    if not report.universe:
        report.add("b", "no T-NB ID in the §17 table", "§17")
    for tid, cells in report.universe.items():
        if len(cells) > 1:
            report.add("b", "listed more than once", f"{tid} ({' | '.join(cells)})")
    for tid in sorted(mentioned - rows.keys(), key=_id_key):
        report.add("b", "mentioned in §17 but not in a table row", tid)
    families = {_family(tid) for tid in rows}
    for wildcard in wildcards:
        if wildcard.split("-")[2] not in families:
            report.add("b", "family not in the §17 table", wildcard)


# -------------------------------------------------------------------------------------------------------------- (c)


def _check_collected(collect_output: str, report: TraceReport, source: str = "tasks.md") -> None:
    functions: set[str] = set()
    for line in collect_output.splitlines():
        err = _COLLECT_ERROR_RE.match(line)
        if err:
            report.add("c", "collection error", err.group(1))
            continue
        m = _NODE_RE.match(line)
        if m:
            functions.add(f"{m.group('path')}::{m.group('rest').split('[', 1)[0]}")
    by_id: dict[str, list[str]] = defaultdict(list)
    for fn in sorted(functions):
        name = fn.rsplit("::", 1)[1]
        m = _TEST_ID_RE.match(name)
        if m:
            by_id[f"T-NB-{m.group(1).upper()}-{m.group(2)}"].append(fn)
        elif name.startswith("test_nb_"):
            report.add("c", "test_nb_* name without an ID prefix", fn)
    lowered_fns = [(fn, fn.lower()) for fn in sorted(functions)]
    for tid in report.universe:
        fns = by_id.get(tid, [])
        if not fns:
            report.add("c", "no test", tid)
        elif len(fns) > 1:
            report.add("c", "more than one test", f"{tid}: {', '.join(fns)}")
        token = _k_token(tid)
        selected = [fn for fn, low in lowered_fns if token in low]
        if fns and sorted(selected) != sorted(fns):
            others = [fn for fn in selected if fn not in fns]
            report.add("c", "-k selects other tests", f"-k {token}: {', '.join(others)}")
    for tid in sorted(by_id.keys() - report.universe.keys(), key=_id_key):
        report.add("c", f"test names an ID not in {source}", f"{tid}: {', '.join(by_id[tid])}")


# ------------------------------------------------------------------------------------------------------------- API


def check_traceability(tasks_md: str, design_md: str, collect_output: str) -> TraceReport:
    """Full mode: pure check of rules (a)–(d) over the three texts."""
    report = TraceReport(mode=FULL)
    _check_tasks(tasks_md, report)
    _check_k_selectors(tasks_md, report)
    _check_design(design_md, report)
    _check_collected(collect_output, report)
    return report


def check_tracked_traceability(design_md: str, collect_output: str) -> TraceReport:
    """Tracked mode: pure check of the §17 table (as the ID universe) against the collected tests."""
    report = TraceReport(mode=TRACKED)
    _check_table_universe(design_md, report)
    _check_collected(collect_output, report, source="the §17 table")
    return report


def _find_tasks_files(root: Path) -> list[Path]:
    """Locate northbound-protocol-transport (active or archived) and northbound-zmq-transport tasks.md files."""
    files: list[Path] = []
    archive_dir = root / "openspec" / "changes" / "archive"
    for active in (TASKS_MD, ZMQ_TASKS_MD):
        p = root / active
        if p.is_file():
            files.append(p)
            continue
        slug = active.parent.name
        if archive_dir.is_dir():
            archived = sorted(archive_dir.glob(f"*{slug}/tasks.md"))
            if archived:
                files.append(archived[-1])
    return files


def check_mode(root: Path = REPO_ROOT) -> str:
    """``full`` when ``root`` has the (git-ignored) tasks.md (active or archived), ``tracked`` otherwise."""
    return FULL if _find_tasks_files(root) else TRACKED


def check_repo(root: Path, collect_output: str) -> TraceReport:
    """Mode dispatch over the files under ``root`` and a (pre-computed) ``pytest --collect-only -q`` output."""
    design_md = (root / DESIGN_MD).read_text(encoding="utf-8")
    task_files = _find_tasks_files(root)
    if task_files:
        tasks_md = "\n\n".join(p.read_text(encoding="utf-8") for p in task_files)
        return check_traceability(tasks_md, design_md, collect_output)
    return check_tracked_traceability(design_md, collect_output)


def collect_tests(root: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    """One quiet ``pytest --collect-only`` over ``tests/`` (collection errors become rule (c) violations)."""
    cmd = [sys.executable, "-m", "pytest", "tests", "--collect-only", "-q", "-p", "no:cacheprovider"]
    cmd.append("--continue-on-collection-errors")
    env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
    return subprocess.run(
        cmd, cwd=root, env=env, capture_output=True, encoding="utf-8", errors="replace", timeout=50, check=False
    )


def _is_id_kind(items: Sequence[str]) -> bool:
    return all(_ONE_ID_RE.fullmatch(i) for i in items)


def format_report(report: TraceReport) -> str:
    fams = ", ".join(f"{fam} {n}" for fam, n in report.families().items())
    lines = [_MODE_LINES[report.mode], f"T-NB traceability: {len(report.universe)} IDs checked ({fams})"]
    for rule, title in report.rules.items():
        kinds = report.kinds(rule)
        total = sum(len(v) for v in kinds.values())
        lines.append(f"[{rule}] {title}: {total} violation(s)")
        for kind, items in kinds.items():
            if _is_id_kind(items):
                lines.append(f"    {kind} ({len(items)}): {condense(items)}")
            else:
                lines.append(f"    {kind} ({len(items)}):")
                lines.extend(f"      {i}" for i in items)
    return "\n".join(lines)


def run_check(root: Path = REPO_ROOT) -> tuple[TraceReport, subprocess.CompletedProcess[str]]:
    """One collect run under ``root`` plus :func:`check_repo` (full or tracked mode)."""
    collected = collect_tests(root)
    return check_repo(root, collected.stdout), collected


def main(argv: Sequence[str] | None = None) -> int:
    if argv:
        sys.stderr.write("usage: check_nb_traceability.py\n")
        return 2
    report, collected = run_check()
    if collected.returncode not in (0, 1):
        sys.stdout.write(_MODE_LINES[report.mode] + "\n" + collected.stdout[-2000:] + collected.stderr[-2000:])
        return 2
    sys.stdout.write(format_report(report) + "\n")
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
