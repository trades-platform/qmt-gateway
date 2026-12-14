"""Traceability gate of the northbound change (T-NB-DOC-05, tasks §23.3).

``openspec/`` is git-ignored, so the gate runs in one of two modes, picked by
:func:`tools.check_nb_traceability.check_repo` from the presence of ``openspec/changes/northbound-protocol-transport/
tasks.md``; neither mode skips nor errors on the missing file. **Full mode** (tasks.md present) is the pure function
:func:`~tools.check_nb_traceability.check_traceability`, whose module docstring defines the rules: (a) each ``T-NB-*``
ID of tasks.md is defined exactly once — a definition is an ID or ``aa..bb`` range inside a checkbox task item, before
the item's ``验证：`` clause, in one of the forms ``…`ID`（说明）``, ``…（`ID`）``, ``N.N `ID`：…``, ``… `ID`。`` or
```ID..` 用例（`aa` …``; every other mention (later ``验证`` text, "运行 `ID`", "见 `ID`", other sections) is a
reference and must name a defined ID; (b) the ``doc/design.md`` §17 table rows cover each ID exactly once and name no
unknown ID; (c) ``pytest --collect-only -q`` yields exactly one ``test_<lowercase id>_…`` function per ID, which alone
matches ``-k nb_xxx_nn``, and no ``test_nb_*`` function names an unknown ID; (d) tasks.md ``-k`` expressions use no
bracket/regex/range syntax and name only defined IDs. **Tracked mode** (clean Git checkout, tasks.md absent) is the
pure function :func:`~tools.check_nb_traceability.check_tracked_traceability`: the IDs expanded from the §17 table rows
form the (non-empty) universe, each listed exactly once, and rule (c) holds against that universe.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from tools.check_nb_traceability import (
    DESIGN_MD,
    FULL,
    TASKS_MD,
    TRACKED,
    check_mode,
    check_repo,
    check_traceability,
    check_tracked_traceability,
    collect_tests,
    expand,
    format_report,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent

_TASKS = """# Tasks

> 约定：`T-NB-<族>-<nn>`（族：AAA 甲、BBB 乙、CCC 丙、DDD、DOC 文档、EEE 端到端），由 `T-NB-DOC-09` 统一校验。

## 1. 样例

- [x] 1.1 新增 `T-NB-AAA-01..03`（`01` 甲、`02` 乙、`03` 丙）与 `T-NB-BBB-01`（丁）；验证：`pytest -k "nb_aaa_01 or \
nb_bbb_01"` 通过，`T-NB-AAA-02` 通过。
- [ ] 1.2 新增 `T-NB-CCC-01..12` 表驱动用例（`01` 甲、`12` 乙）；在 CI 运行 `T-NB-AAA-01..03` 与 `T-NB-BBB-01`，可通过 \
`T-NB-AAA-01` 同等流程（手工）；验证：`pytest -k nb_ccc` 通过。
- [ ] 1.3 Windows 矩阵子集（`T-NB-DDD-01`）；验证：CI 通过。
- [ ] 1.4 `T-NB-DOC-09`：全新检出，唯一差异见 `T-NB-CCC-12`：其余不变；验证：`pytest -k nb_doc_09` 通过。
- [ ] 1.5 端到端 `T-NB-EEE-01..02`。`T-NB-EEE-02` 的拓扑为 P1；验证：`T-NB-EEE-01` 断言一致，同 `T-NB-AAA-02`（乙）。

## Workflow

- 归档前复核 `T-NB-EEE-02`。
"""

_DOC = """# 设计

## 16. 性能

| T-NB-ZZZ-01 | U | §17 之外，不计 | 通过 |

## 17. 测试矩阵

### 17.8 需求追溯

| RB | 设计 | 验收 |
|---|---|---|
| §1 | §20 | T-NB-AAA-01..03、T-NB-CCC-* |

### 17.9 北向

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-NB-AAA-01..03、BBB-01 | U | `01` 甲、`02` 乙 | 通过 |
| T-NB-CCC-01..11、12、DDD-01 | U | 表驱动 | 通过 |
| `T-NB-DOC-09` | S | 追溯 | 通过 |
| T-NB-EEE-01、02 | E | 端到端 | 通过 |

## 18. 风险

| T-NB-YYY-01 | U | §17 之外，不计 | 通过 |
"""

_COLLECT = "\n".join(
    [
        "tests/unit/test_a.py::test_nb_aaa_01_alpha",
        "tests/unit/test_a.py::test_nb_aaa_02_beta[x]",
        "tests/unit/test_a.py::test_nb_aaa_02_beta[y]",
        "tests/unit/test_a.py::TestGroup::test_nb_aaa_03_gamma",
        "tests/unit/test_a.py::test_unrelated",
        "tests/unit/test_b.py::test_nb_bbb_01_x",
        *(f"tests/unit/test_c.py::test_nb_ccc_{n:02d}_case" for n in range(1, 13)),
        "tests/unit/test_d.py::test_nb_ddd_01_x",
        "tests/contract/test_t.py::test_nb_doc_09_trace",
        "tests/e2e/test_e.py::test_nb_eee_01_x",
        "tests/e2e/test_e.py::test_nb_eee_02_x",
        "",
        "23 tests collected in 0.01s",
    ]
)

# Missing / duplicated tests, -k ambiguity, unknown ID, test_nb_* without ID, collection error.
_BAD_COLLECT = (
    _COLLECT.replace("tests/unit/test_d.py::test_nb_ddd_01_x\n", "")
    + "\ntests/unit/test_f.py::test_nb_aaa_02_again\ntests/unit/test_f.py::test_mirror_of_nb_aaa_01\n"
    "tests/unit/test_f.py::test_nb_zzz_01_unknown\ntests/unit/test_f.py::test_nb_helper\n"
    "tests/unit/test_broken.py:1: in <module>\nERROR tests/unit/test_broken.py\n"
)


def _bad_collect_kinds(source: str) -> dict[str, list[str]]:
    return {
        "collection error": ["tests/unit/test_broken.py"],
        "test_nb_* name without an ID prefix": ["tests/unit/test_f.py::test_nb_helper"],
        "-k selects other tests": ["-k nb_aaa_01: tests/unit/test_f.py::test_mirror_of_nb_aaa_01"],
        "more than one test": [
            "T-NB-AAA-02: tests/unit/test_a.py::test_nb_aaa_02_beta, tests/unit/test_f.py::test_nb_aaa_02_again"
        ],
        "no test": ["T-NB-DDD-01"],
        f"test names an ID not in {source}": ["T-NB-ZZZ-01: tests/unit/test_f.py::test_nb_zzz_01_unknown"],
    }


def _universe(*ranges: tuple[str, str, str | None]) -> list[str]:
    return [tid for fam, first, last in ranges for tid in expand(fam, first, last)]


def _check_negative_samples() -> None:
    clean = check_traceability(_TASKS, _DOC, _COLLECT)
    assert clean.ok, format_report(clean)
    assert list(clean.universe) == _universe(
        ("AAA", "01", "03"),
        ("BBB", "01", None),
        ("CCC", "01", "12"),
        ("DDD", "01", None),
        ("DOC", "09", None),
        ("EEE", "01", "02"),
    )
    assert clean.universe["T-NB-CCC-12"] == ["1.2"] and clean.universe["T-NB-EEE-02"] == ["1.5"]

    # (a) + (d): duplicate definition, undefined reference, reversed range, family list, -k syntax and unknown -k ID.
    bad_tasks = _TASKS.replace("DOC 文档、", "DOC 文档、III 空、") + (
        "- [ ] 1.6 新增 `T-NB-AAA-03`（重复）、`T-NB-HHH-01`（新族）与 `T-NB-FFF-03..01`（倒序）；"
        "验证：`T-NB-GGG-01` 通过，`pytest -k \"nb_fff_[0-9]\"`、`pytest -k 'nb_aaa_0*'`、"
        '`pytest -k "nb_hhh_01 or nb_jjj_01"` 通过。\n'
    )
    report = check_traceability(bad_tasks, _DOC.replace("DDD-01 |", "DDD-01、HHH-01 |"), _COLLECT)
    assert report.kinds("a") == {
        "malformed range": ["T-NB-FFF-03..01"],
        "defined more than once": ["T-NB-AAA-03 (1.1, 1.6)"],
        "referenced but never defined": ["T-NB-GGG-01"],
        "family not declared in the 族 list": ["HHH"],
        "declared family without IDs": ["III"],
    }, format_report(report)
    assert report.kinds("d") == {
        "bracket/regex/range syntax in -k": ["-k 'nb_fff_[0-9]'", "-k 'nb_aaa_0*'"],
        "-k names an ID not in tasks.md": ["-k 'nb_hhh_01 or nb_jjj_01': nb_jjj_01"],
    }, format_report(report)

    # (b): missing row, duplicate listing, unknown IDs (cell and free text), unknown family, unparseable cell.
    bad_doc = (
        _DOC.replace("| T-NB-EEE-01、02 | E | 端到端 | 通过 |\n", "")
        .replace("T-NB-CCC-* |", "T-NB-CCC-*、T-NB-QQQ-*、T-NB-QQQ-01..02 |")
        .replace("\n## 18.", "| T-NB-AAA-02、ZZZ-07 | U | 重复多余 | 通过 |\n| T-NB-AAA-x | U | 坏 | 通过 |\n\n## 18.")
    )
    report = check_traceability(_TASKS, bad_doc, _COLLECT)
    assert report.kinds("b") == {
        "family not in tasks.md": ["T-NB-QQQ-*"],
        "unparseable ID cell": ["T-NB-AAA-x"],
        "missing row": ["T-NB-EEE-01", "T-NB-EEE-02"],
        "not in tasks.md": ["T-NB-QQQ-01", "T-NB-QQQ-02", "T-NB-ZZZ-07"],
        "listed more than once": ["T-NB-AAA-02"],
    }, format_report(report)
    report = check_traceability(_TASKS, _DOC.replace("## 17. 测试矩阵", "## 17x"), _COLLECT)
    assert "§17 not found" in report.kinds("b") and len(report.kinds("b")["missing row"]) == 20

    # (c): missing / duplicated tests, -k ambiguity, unknown ID, test_nb_* without ID, collection error.
    report = check_traceability(_TASKS, _DOC, _BAD_COLLECT)
    assert report.kinds("c") == _bad_collect_kinds("tasks.md"), format_report(report)
    assert not report.kinds("a") and not report.kinds("b") and not report.kinds("d")


def _check_tracked_samples() -> None:
    """Tracked mode: the §17 table alone is the universe (tasks.md and its rules (a)/(d) are out of reach)."""
    clean = check_tracked_traceability(_DOC, _COLLECT)
    assert clean.ok and clean.mode == TRACKED, format_report(clean)
    assert list(clean.universe) == list(check_traceability(_TASKS, _DOC, _COLLECT).universe)
    assert clean.universe["T-NB-CCC-12"] == ["T-NB-CCC-01..11、12、DDD-01"]
    assert "mode: tracked" in format_report(clean) and "20 IDs checked" in format_report(clean)

    # Empty universe: no §17 at all, or a §17 whose tables list no T-NB row.
    report = check_tracked_traceability(_DOC.replace("## 17. 测试矩阵", "## 17x"), "")
    assert report.kinds("b") == {"§17 not found": ["## 17."], "no T-NB ID in the §17 table": ["§17"]}
    empty = "# 设计\n\n## 17. 测试矩阵\n\n| ID | 级 | 用例 | 通过标准 |\n|---|---|---|---|\n\n## 18. 风险\n"
    report = check_tracked_traceability(empty, "")
    assert not report.universe and report.kinds("b") == {"no T-NB ID in the §17 table": ["§17"]}
    assert not report.kinds("c") and not report.ok

    # Duplicate row, overlapping ranges (across rows and inside one row), unparseable cell, unknown free-text IDs.
    rows_917 = "| T-NB-EEE-01、02 | E | 端到端 | 通过 |\n"
    bad_doc = (
        _DOC.replace("T-NB-CCC-01..11、12、", "T-NB-CCC-01..11、10..12、")
        .replace("T-NB-CCC-* |", "T-NB-CCC-*、T-NB-QQQ-*、T-NB-QQQ-01 |")
        .replace(
            rows_917,
            rows_917 + "| T-NB-BBB-01 | U | 重复行 | 通过 |\n| T-NB-AAA-02..03 | U | 重叠范围 | 通过 |\n"
            "| T-NB-AAA-x | U | 坏 | 通过 |\n",
        )
    )
    report = check_tracked_traceability(bad_doc, _COLLECT)
    assert report.kinds("b") == {
        "unparseable ID cell": ["T-NB-AAA-x"],
        "listed more than once": [
            "T-NB-AAA-02 (T-NB-AAA-01..03、BBB-01 | T-NB-AAA-02..03)",
            "T-NB-AAA-03 (T-NB-AAA-01..03、BBB-01 | T-NB-AAA-02..03)",
            "T-NB-BBB-01 (T-NB-AAA-01..03、BBB-01 | T-NB-BBB-01)",
            "T-NB-CCC-10 (T-NB-CCC-01..11、10..12、DDD-01 | T-NB-CCC-01..11、10..12、DDD-01)",
            "T-NB-CCC-11 (T-NB-CCC-01..11、10..12、DDD-01 | T-NB-CCC-01..11、10..12、DDD-01)",
        ],
        "mentioned in §17 but not in a table row": ["T-NB-QQQ-01"],
        "family not in the §17 table": ["T-NB-QQQ-*"],
    }, format_report(report)
    assert not report.kinds("c"), format_report(report)

    # A row without a test and a test outside the table (the table, not tasks.md, is the universe).
    report = check_tracked_traceability(
        _DOC.replace(rows_917, rows_917 + "| T-NB-FFF-01 | U | 无用例 | 通过 |\n").replace(
            "T-NB-EEE-01、02 |", "T-NB-EEE-01 |"
        ),
        _COLLECT,
    )
    assert report.kinds("c") == {
        "no test": ["T-NB-FFF-01"],
        "test names an ID not in the §17 table": ["T-NB-EEE-02: tests/e2e/test_e.py::test_nb_eee_02_x"],
    }, format_report(report)
    assert not report.kinds("b"), format_report(report)

    # Missing / duplicated tests, -k ambiguity, orphan test_nb_* function, collection error.
    report = check_tracked_traceability(_DOC, _BAD_COLLECT)
    assert report.kinds("c") == _bad_collect_kinds("the §17 table"), format_report(report)
    assert not report.kinds("b"), format_report(report)


def _check_dispatch(tmp_path: Path) -> None:
    """:func:`check_repo` picks full mode iff tasks.md exists; a missing tasks.md never raises."""
    full_root, tracked_root = tmp_path / "full", tmp_path / "tracked"
    # tasks.md defines one more ID without row or test: only full mode can see it.
    full_tasks = _TASKS + "- [ ] 1.6 新增 `T-NB-DDD-02`（漏项）。\n"
    for root, files in ((full_root, {TASKS_MD: full_tasks, DESIGN_MD: _DOC}), (tracked_root, {DESIGN_MD: _DOC})):
        for rel, text in files.items():
            (root / rel).parent.mkdir(parents=True, exist_ok=True)
            (root / rel).write_text(text, encoding="utf-8")
    assert (check_mode(full_root), check_mode(tracked_root)) == (FULL, TRACKED)
    full = check_repo(full_root, _COLLECT)
    assert full.mode == FULL and "mode: full" in format_report(full), format_report(full)
    assert full.kinds("b") == {"missing row": ["T-NB-DDD-02"]} and full.kinds("c") == {"no test": ["T-NB-DDD-02"]}
    tracked = check_repo(tracked_root, _COLLECT)
    assert tracked.mode == TRACKED and tracked.ok and len(tracked.universe) == 20, format_report(tracked)
    # Archived northbound-protocol-transport + northbound-zmq-transport with T-NB-ZMQ/T-NB-QCH families.
    arch_root = tmp_path / "archived"
    arch_tasks = arch_root / "openspec/changes/archive/2026-12-13-northbound-protocol-transport/tasks.md"
    zmq_tasks = arch_root / "openspec/changes/northbound-zmq-transport/tasks.md"
    arch_tasks.parent.mkdir(parents=True, exist_ok=True)
    zmq_tasks.parent.mkdir(parents=True, exist_ok=True)
    arch_tasks.write_text(_TASKS, encoding="utf-8")
    zmq_tasks.write_text(
        "# ZMQ\n- **测试 ID**：`T-NB-ZMQ-<nn>` 与 `T-NB-QCH-<nn>`\n"
        "- [ ] 1.1 新增 `T-NB-ZMQ-01`（探针）与 `T-NB-QCH-01..02`：\n"
        "  - `T-NB-QCH-01`：发布端；\n"
        "  - `T-NB-QCH-02`：心跳；\n"
        "  验证：`pytest -k \"nb_zmq_01 or nb_qch_01 or nb_qch_02\"` 通过。\n",
        encoding="utf-8",
    )
    (arch_root / DESIGN_MD).parent.mkdir(parents=True, exist_ok=True)
    (arch_root / DESIGN_MD).write_text(
        _DOC.replace(
            "| T-NB-EEE-01、02 | E | 端到端 | 通过 |",
            "| T-NB-EEE-01、02 | E | 端到端 | 通过 |\n| T-NB-ZMQ-01、QCH-01..02 | C | ZMQ | 通过 |",
        ),
        encoding="utf-8",
    )
    arch_collect = (
        _COLLECT
        + "\ntests/component/test_z.py::test_nb_zmq_01_caps\n"
        + "tests/component/test_z.py::test_nb_qch_01_pub\n"
        + "tests/component/test_z.py::test_nb_qch_02_hb\n"
    )
    assert check_mode(arch_root) == FULL
    arch_rep = check_repo(arch_root, arch_collect)
    assert arch_rep.ok, format_report(arch_rep)
    assert "T-NB-ZMQ-01" in arch_rep.universe and "T-NB-QCH-02" in arch_rep.universe

    assert not check_repo(tracked_root, _BAD_COLLECT).ok


def test_nb_doc_05_tasks_ids_design_rows_and_collected_tests_trace_one_to_one(tmp_path: Path) -> None:
    """T-NB-DOC-05: synthetic samples first prove each rule of both modes flags its violations (same pure functions)
    and that every definition form, reference form and §17 cell form parses; then the real tree is checked in the
    mode :func:`check_repo` picks (full when tasks.md exists, tracked in a clean Git checkout — never skipped) over one
    ``pytest --collect-only -q`` run of ``tests/``, and the same collect output is re-checked against a directory
    holding only the tracked ``doc/design.md`` (simulated clean checkout ⇒ tracked mode)."""
    _check_negative_samples()
    _check_tracked_samples()
    _check_dispatch(tmp_path)

    collected = collect_tests(REPO_ROOT)
    assert collected.returncode in (0, 1), collected.stdout[-3000:] + collected.stderr[-3000:]
    expected_mode = FULL if (REPO_ROOT / TASKS_MD).is_file() else TRACKED
    report = check_repo(REPO_ROOT, collected.stdout)
    assert report.mode == expected_mode, format_report(report)
    assert report.universe, f"no T-NB ID parsed ({report.mode} mode)"

    clean_root = tmp_path / "clean-checkout"
    (clean_root / DESIGN_MD).parent.mkdir(parents=True)
    (clean_root / DESIGN_MD).write_bytes((REPO_ROOT / DESIGN_MD).read_bytes())
    clean = check_repo(clean_root, collected.stdout)
    assert clean.mode == TRACKED and clean.universe, format_report(clean)

    failures = [format_report(r) for r in (report, clean) if not r.ok]
    if failures:
        pytest.fail("\n\n".join(failures), pytrace=False)
