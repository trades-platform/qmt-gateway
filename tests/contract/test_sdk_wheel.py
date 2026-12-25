"""Contract tests for the standalone ``qmt-gateway-sdk`` wheel (T-PKG-01..03)."""

from __future__ import annotations

import base64
import csv
from email.parser import BytesParser
import hashlib
import io
from pathlib import Path
import shutil
import tomllib
import zipfile

import pytest

from tools import package_sdk as pkg

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = REPO_ROOT / "src"


def _write_files(root: Path, files: dict[str, str]) -> None:
    for rel, text in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")


def _record_hash(data: bytes) -> str:
    return "sha256=" + base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")


def _rewrite_wheel(
    src_wheel: Path,
    dst_wheel: Path,
    *,
    mutate_members: dict[str, bytes | None] | None = None,
    extra_infos: list[tuple[str, bytes]] | None = None,
    rehash_record: bool = False,
    mutate_record_rows: list[list[str]] | None = None,
) -> Path:
    """Copy ``src_wheel`` to ``dst_wheel`` with controlled mutations for negative verifier testing."""
    with zipfile.ZipFile(src_wheel, "r") as zin:
        ordered: list[tuple[str, bytes]] = [(info.filename, zin.open(info, "r").read()) for info in zin.infolist()]

    record_name = next(name for name, _ in ordered if name.endswith(".dist-info/RECORD"))
    updates = dict(mutate_members or {})

    new_ordered: list[tuple[str, bytes]] = []
    seen_updated: set[str] = set()
    for name, data in ordered:
        if name in updates:
            seen_updated.add(name)
            replacement = updates[name]
            if replacement is None:
                continue
            new_ordered.append((name, replacement))
        else:
            new_ordered.append((name, data))
    for name, data in updates.items():
        if name not in seen_updated and data is not None:
            # Insert newly added members right before RECORD so RECORD stays last.
            insert_at = next(
                (i for i, (n, _) in enumerate(new_ordered) if n == record_name),
                len(new_ordered),
            )
            new_ordered.insert(insert_at, (name, data))

    if extra_infos:
        insert_at = next((i for i, (n, _) in enumerate(new_ordered) if n == record_name), len(new_ordered))
        for name, data in extra_infos:
            new_ordered.insert(insert_at, (name, data))
            insert_at += 1

    if rehash_record:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        for name, data in sorted((n, d) for n, d in new_ordered if n != record_name):
            writer.writerow([name, _record_hash(data), str(len(data))])
        writer.writerow([record_name, "", ""])
        new_ordered = [(n, buf.getvalue().encode("utf-8") if n == record_name else d) for n, d in new_ordered]
    elif mutate_record_rows is not None:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        for row in mutate_record_rows:
            writer.writerow(row)
        new_ordered = [(n, buf.getvalue().encode("utf-8") if n == record_name else d) for n, d in new_ordered]

    with zipfile.ZipFile(dst_wheel, "w", compression=zipfile.ZIP_DEFLATED) as zout:
        for name, data in new_ordered:
            zi = zipfile.ZipInfo(filename=name, date_time=pkg.ZIP_DATE_TIME)
            zi.compress_type = zipfile.ZIP_DEFLATED
            zi.create_system = 3
            zi.external_attr = pkg.ZIP_FILE_MODE
            zout.writestr(zi, data, compress_type=zipfile.ZIP_DEFLATED)
    return dst_wheel


def _clone_minimal_repo(dst: Path) -> Path:
    dst.mkdir(parents=True, exist_ok=True)
    shutil.copy2(REPO_ROOT / "pyproject.toml", dst / "pyproject.toml")
    shutil.copytree(SRC_DIR / "qmt_gateway", dst / "src" / "qmt_gateway")
    return dst


@pytest.mark.contract
def test_pkg_01_sdk_closure_is_pinned_and_server_free(tmp_path: Path) -> None:
    """T-PKG-01: real closure matches exact 42-module pin; synthetic trees exercise walker & fail-closed guards."""
    cl = pkg.sdk_closure(SRC_DIR)
    assert cl.modules == pkg.EXPECTED_SDK_MODULES
    assert len(cl.modules) == 42
    for lazy_mod in (
        "qmt_gateway.transport.unix",
        "qmt_gateway.transport.npipe",
        "qmt_gateway.transport.npipe_backend",
        "qmt_gateway.transport.npipe_win",
        "qmt_gateway.transport.zmq_nb",
        "qmt_gateway.transport.zmq_pubsub",
    ):
        assert lazy_mod in cl.modules
    for mod in cl.modules:
        assert not any(mod == pref or mod.startswith(pref + ".") for pref in pkg.FORBIDDEN_MODULE_PREFIXES), mod
    assert cl.third_party == frozenset({"msgspec", "zmq"})
    assert cl.dynamic == ()

    # ---- Positive synthetic tree: function/TYPE_CHECKING/platform/try/relative/submodule/cycle/innocent attrs
    pos = tmp_path / "pos"
    _write_files(
        pos,
        {
            "mypkg/__init__.py": "EXPORTED_CONST = 1\n",
            "mypkg/entry/__init__.py": (
                "from typing import TYPE_CHECKING\n"
                "import sys\n"
                "import importlib.util as iu\n"
                "from . import submod, EXPORTED_FROM_ENTRY\n"
                "EXPORTED_FROM_ENTRY = 42\n"
                "if TYPE_CHECKING:\n"
                "    from ..typed_only import T\n"
                "if sys.platform == 'win32':\n"
                "    import msvcrt\n"
                "else:\n"
                "    import fcntl\n"
                "def lazy(obj):\n"
                "    from mypkg import lazy_mod as lm\n"
                "    _ = iu\n"
                "    return obj.import_module('not_importlib') or lm\n"
            ),
            "mypkg/entry/submod.py": (
                "from ..cycle_a import A\ntry:\n    import msgspec\nexcept ImportError:\n    import optional_fallback\n"
            ),
            "mypkg/typed_only.py": "T = int\n",
            "mypkg/lazy_mod.py": "from . import EXPORTED_CONST\n",
            "mypkg/cycle_a.py": "from . import cycle_b\nA = 1\n",
            "mypkg/cycle_b.py": "from .cycle_a import A\n",
            "mypkg/unreached.py": "import forbidden_dep\n",
        },
    )
    pcl = pkg.sdk_closure(pos, seed="mypkg.entry")
    assert pcl.modules == (
        "mypkg",
        "mypkg.cycle_a",
        "mypkg.cycle_b",
        "mypkg.entry",
        "mypkg.entry.submod",
        "mypkg.lazy_mod",
        "mypkg.typed_only",
    )
    assert pcl.third_party == frozenset({"msgspec", "optional_fallback"})
    assert pcl.dynamic == ()

    # ---- Dynamic import detection (all alias & loader variants)
    dyn = tmp_path / "dyn"
    _write_files(
        dyn,
        {
            "dp/__init__.py": "",
            "dp/a.py": "import importlib\nimportlib.import_module('x')\n",
            "dp/b.py": "import importlib as il\nil.import_module('x')\n",
            "dp/c.py": "from importlib import import_module as load\nload('x')\n",
            "dp/d.py": "__import__('x')\n",
            "dp/e.py": "import builtins as bi\nbi.__import__('x')\n",
            "dp/f.py": "from builtins import __import__ as imp\nimp('x')\n",
            "dp/g.py": "import importlib as il\nil.__import__('x')\n",
            "dp/h.py": "from importlib import __import__ as load\nload('x')\n",
            "dp/i.py": "import importlib.util as iu\niu.spec_from_file_location('x', 'x.py')\n",
            "dp/j.py": "from importlib.util import spec_from_file_location as sffl\nsffl('x', 'x.py')\n",
            "dp/k.py": "import importlib as il\nil.util.spec_from_file_location('x', 'x.py')\n",
            "dp/l.py": "from importlib import util as u\nu.module_from_spec(None)\n",
            "dp/m.py": "import importlib.machinery as im\nim.SourceFileLoader('x', 'x.py').load_module()\n",
            "dp/n.py": "import importlib.util as iu\ns = iu.find_spec('x')\ns.loader.exec_module(None)\n",
        },
    )
    for letter in ("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n"):
        dcl = pkg.sdk_closure(dyn, seed=f"dp.{letter}")
        assert dcl.dynamic, f"expected dynamic import detection in dp.{letter}"

    # ---- Fail-closed errors on malformed/missing internal trees
    with pytest.raises(pkg.SdkPackagingError, match="seed module"):
        pkg.sdk_closure(pos, seed="mypkg.does_not_exist")

    missing_imp = tmp_path / "missing_imp"
    _write_files(missing_imp, {"mp/__init__.py": "", "mp/a.py": "import mp.missing\n"})
    with pytest.raises(pkg.SdkPackagingError, match="missing explicit internal import"):
        pkg.sdk_closure(missing_imp, seed="mp.a")

    missing_from = tmp_path / "missing_from"
    _write_files(missing_from, {"mp/__init__.py": "", "mp/a.py": "from mp.missing import X\n"})
    with pytest.raises(pkg.SdkPackagingError, match="missing explicit internal import base"):
        pkg.sdk_closure(missing_from, seed="mp.a")

    rel_escape = tmp_path / "rel_escape"
    _write_files(rel_escape, {"mp/__init__.py": "", "mp/a.py": "from ... import x\n"})
    with pytest.raises(pkg.SdkPackagingError, match="escapes package root"):
        pkg.sdk_closure(rel_escape, seed="mp.a")

    star_imp = tmp_path / "star_imp"
    _write_files(star_imp, {"mp/__init__.py": "", "mp/b.py": "X = 1\n", "mp/a.py": "from mp.b import *\n"})
    with pytest.raises(pkg.SdkPackagingError, match="star import"):
        pkg.sdk_closure(star_imp, seed="mp.a")

    ns_pkg = tmp_path / "ns_pkg"
    _write_files(ns_pkg, {"mp/__init__.py": "", "mp/sub/x.py": "X = 1\n"})
    with pytest.raises(pkg.SdkPackagingError, match="namespace package"):
        pkg.sdk_closure(ns_pkg, seed="mp")

    coll = tmp_path / "coll"
    _write_files(coll, {"mp/__init__.py": "", "mp/sub.py": "X = 1\n", "mp/sub/__init__.py": ""})
    with pytest.raises(pkg.SdkPackagingError, match="module/package collision"):
        pkg.sdk_closure(coll, seed="mp")

    # ---- Actual build_sdk_wheel rejection on synthetic repo mutations
    # (a) transitive forbidden edge
    repo_forb = _clone_minimal_repo(tmp_path / "repo_forb")
    sdk_err_py = repo_forb / "src" / "qmt_gateway" / "sdk" / "errors.py"
    sdk_err_py.write_text(sdk_err_py.read_text(encoding="utf-8") + "\nimport qmt_gateway.service\n", encoding="utf-8")
    with pytest.raises(pkg.SdkPackagingError, match="forbidden server modules"):
        pkg.build_sdk_wheel(repo_forb, tmp_path / "out_forb")

    # (b) unpinned new module
    repo_drift = _clone_minimal_repo(tmp_path / "repo_drift")
    (repo_drift / "src" / "qmt_gateway" / "sdk" / "extra_helper.py").write_text("X = 1\n", encoding="utf-8")
    sdk_err_py2 = repo_drift / "src" / "qmt_gateway" / "sdk" / "errors.py"
    sdk_err_py2.write_text(
        sdk_err_py2.read_text(encoding="utf-8") + "\nfrom qmt_gateway.sdk import extra_helper\n",
        encoding="utf-8",
    )
    with pytest.raises(pkg.SdkPackagingError, match="drifted from EXPECTED_SDK_MODULES"):
        pkg.build_sdk_wheel(repo_drift, tmp_path / "out_drift")

    # (c) optional third-party dep under except ImportError & zmq outside ZMQ transport modules
    repo_tp = _clone_minimal_repo(tmp_path / "repo_tp")
    sdk_err_py3 = repo_tp / "src" / "qmt_gateway" / "sdk" / "errors.py"
    sdk_err_py3.write_text(
        sdk_err_py3.read_text(encoding="utf-8") + "\ntry:\n    import msgspec\nexcept ImportError:\n    import yaml\n",
        encoding="utf-8",
    )
    with pytest.raises(pkg.SdkPackagingError, match="unexpected third-party"):
        pkg.build_sdk_wheel(repo_tp, tmp_path / "out_tp")

    repo_zmq = _clone_minimal_repo(tmp_path / "repo_zmq")
    sdk_err_py4 = repo_zmq / "src" / "qmt_gateway" / "sdk" / "errors.py"
    sdk_err_py4.write_text(sdk_err_py4.read_text(encoding="utf-8") + "\nimport zmq\n", encoding="utf-8")
    with pytest.raises(pkg.SdkPackagingError, match="unexpected third-party"):
        pkg.build_sdk_wheel(repo_zmq, tmp_path / "out_zmq")

    # (d) builder-level dynamic import rejections (aliased importlib.__import__ & spec_from_file_location)
    for tag, snippet in (
        ("il_dunder", '\nimport importlib as il\nil.__import__("qmt_gateway.service")\n'),
        ("from_dunder", '\nfrom importlib import __import__ as load\nload("qmt_gateway.service")\n'),
        (
            "spec_file_loc",
            '\nimport importlib.util as iu\niu.spec_from_file_location("qmt_gateway.service", "service.py")\n',
        ),
    ):
        repo_dyn = _clone_minimal_repo(tmp_path / f"repo_dyn_{tag}")
        target_py = repo_dyn / "src" / "qmt_gateway" / "sdk" / "errors.py"
        target_py.write_text(target_py.read_text(encoding="utf-8") + snippet, encoding="utf-8")
        with pytest.raises(pkg.SdkPackagingError, match="dynamic imports forbidden"):
            pkg.build_sdk_wheel(repo_dyn, tmp_path / f"out_dyn_{tag}")

    repo_reg_dyn = _clone_minimal_repo(tmp_path / "repo_reg_dyn")
    reg_py = repo_reg_dyn / "src" / "qmt_gateway" / "transport" / "registry.py"
    reg_py.write_text(
        reg_py.read_text(encoding="utf-8") + '\nimportlib.import_module("qmt_gateway.service")\n',
        encoding="utf-8",
    )
    with pytest.raises(pkg.SdkPackagingError, match="dynamic imports forbidden"):
        pkg.build_sdk_wheel(repo_reg_dyn, tmp_path / "out_reg_dyn")


@pytest.mark.contract
def test_pkg_02_wheel_manifest_exact_reproducible_and_identical_to_src(tmp_path: Path) -> None:
    """T-PKG-02: deterministic rebuild, independent ZIP/RECORD/hash verification, and byte-identity with src/."""
    whl_a = pkg.build_sdk_wheel(REPO_ROOT, tmp_path / "build_a")
    whl_b = pkg.build_sdk_wheel(REPO_ROOT, tmp_path / "build_b")
    assert whl_a.name == whl_b.name
    assert whl_a.read_bytes() == whl_b.read_bytes(), "SDK wheel build is not byte-reproducible"
    assert pkg.verify_sdk_wheel(whl_a, REPO_ROOT) == []

    # Independent archive inspection (does not rely on verify_sdk_wheel agreeing with build_sdk_wheel).
    with zipfile.ZipFile(whl_a, "r") as zf:
        infos = zf.infolist()
        names = [info.filename for info in infos]
        assert len(names) == 46, f"expected 42 modules + py.typed + 3 dist-info, got {len(names)}"
        assert len(set(names)) == len(names), "duplicate ZIP member names"
        assert names[-1].endswith(".dist-info/RECORD"), f"RECORD not last: {names[-1]}"

        for info in infos:
            assert info.date_time == pkg.ZIP_DATE_TIME
            assert info.compress_type == zipfile.ZIP_DEFLATED
            assert info.create_system == 3
            assert info.external_attr == pkg.ZIP_FILE_MODE
            assert "__pycache__" not in info.filename
            assert not info.filename.endswith((".pyc", ".sql", ".yaml", ".yml"))
            assert not info.filename.startswith(("qmt_agent/", "tests/", "tools/"))

        record_name = names[-1]
        rec_rows = list(csv.reader(io.StringIO(zf.read(record_name).decode("utf-8"), newline="")))
        assert len(rec_rows) == 46
        rec_map = {r[0]: (r[1], r[2]) for r in rec_rows}
        assert len(rec_map) == 46
        assert rec_map[record_name] == ("", "")

        # Independently verify marker and every shipped .py file against src/ and RECORD.
        marker_bytes = zf.read("qmt_gateway/py.typed")
        assert marker_bytes == b""
        assert marker_bytes == (SRC_DIR / "qmt_gateway" / "py.typed").read_bytes()
        assert rec_map["qmt_gateway/py.typed"] == (_record_hash(b""), "0")

        py_members = [n for n in names if n.endswith(".py")]
        assert len(py_members) == 42
        for member in py_members:
            data = zf.read(member)
            assert data == (SRC_DIR / member).read_bytes(), f"{member} differs from src/"
            assert rec_map[member] == (_record_hash(data), str(len(data)))


@pytest.mark.contract
def test_pkg_03_metadata_single_sourced_and_verifier_negative_samples(tmp_path: Path) -> None:
    """T-PKG-03: metadata single-sourced from pyproject.toml/__version__, plus rehashed negative verifier samples."""
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    expected_ver = pyproject["version"]
    expected_py = pyproject["requires-python"]
    expected_msgspec = next(d for d in pyproject["dependencies"] if d.lower().startswith("msgspec"))

    whl = pkg.build_sdk_wheel(REPO_ROOT, tmp_path / "dist")
    assert whl.name == f"qmt_gateway_sdk-{expected_ver}-py3-none-any.whl"
    dist_info = f"qmt_gateway_sdk-{expected_ver}.dist-info"
    meta_name = f"{dist_info}/METADATA"
    wheel_name = f"{dist_info}/WHEEL"

    with zipfile.ZipFile(whl, "r") as zf:
        meta_msg = BytesParser().parsebytes(zf.read(meta_name))
        wheel_msg = BytesParser().parsebytes(zf.read(wheel_name))
        orig_meta = zf.read(meta_name)
        orig_wheel = zf.read(wheel_name)

    assert meta_msg.get_all("Metadata-Version") == ["2.1"]
    assert meta_msg.get_all("Name") == ["qmt-gateway-sdk"]
    assert meta_msg.get_all("Version") == [expected_ver]
    assert meta_msg.get_all("Requires-Python") == [expected_py]
    assert meta_msg.get_all("Requires-Dist") == [expected_msgspec]
    assert meta_msg.get_all("Provides-Extra") is None
    assert "pyyaml" not in orig_meta.decode("utf-8").lower()
    assert wheel_msg.get_all("Wheel-Version") == ["1.0"]
    assert wheel_msg.get_all("Root-Is-Purelib") == ["true"]
    assert wheel_msg.get_all("Tag") == ["py3-none-any"]

    # Representative tamper checks (metadata mismatch, bad wheel tag, bad filename, RECORD hash mismatch).
    fake_root = tmp_path / "bad_meta"
    (fake_root / "src" / "qmt_gateway").mkdir(parents=True)
    (fake_root / "pyproject.toml").write_text(
        '[project]\nversion = "0.1.0"\nrequires-python = ">=3.11"\ndependencies = ["msgspec>=0.18.6"]\n',
        encoding="utf-8",
    )
    (fake_root / "src" / "qmt_gateway" / "__init__.py").write_text('__version__ = "0.2.0"\n', encoding="utf-8")
    with pytest.raises(pkg.SdkPackagingError, match="version mismatch"):
        pkg.sdk_metadata(fake_root)

    errs = _run_rewrite_verify(
        whl,
        tmp_path / "neg_wheel_hdr" / whl.name,
        mutate_members={wheel_name: orig_wheel.replace(b"Tag: py3-none-any", b"Tag: cp311-cp311-linux_x86_64")},
        rehash_record=True,
    )
    assert any("Tag" in e for e in errs), errs

    bad_name = tmp_path / "qmt_gateway_sdk-0.1.0-py3-none-linux_x86_64.whl"
    shutil.copy2(whl, bad_name)
    assert any("wheel filename mismatch" in e for e in pkg.verify_sdk_wheel(bad_name, REPO_ROOT))

    errs = _run_rewrite_verify(
        whl,
        tmp_path / "neg_hash" / whl.name,
        mutate_members={"qmt_gateway/sdk/__init__.py": b"# tampered\n"},
        rehash_record=False,
    )
    assert any("hash mismatch" in e or "differs from" in e for e in errs), errs


def _run_rewrite_verify(
    src_wheel: Path,
    dst_wheel: Path,
    *,
    mutate_members: dict[str, bytes | None] | None = None,
    extra_infos: list[tuple[str, bytes]] | None = None,
    rehash_record: bool = False,
    mutate_record_rows: list[list[str]] | None = None,
) -> list[str]:
    dst_wheel.parent.mkdir(parents=True, exist_ok=True)
    _rewrite_wheel(
        src_wheel,
        dst_wheel,
        mutate_members=mutate_members,
        extra_infos=extra_infos,
        rehash_record=rehash_record,
        mutate_record_rows=mutate_record_rows,
    )
    return pkg.verify_sdk_wheel(dst_wheel, REPO_ROOT)
