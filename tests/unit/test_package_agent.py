"""Unit tests for tools/package_agent.py zip package, single-file bundle & Finder deduplication (T-P2B-16)."""

from __future__ import annotations

import ast
import hashlib
from pathlib import Path
import subprocess
import sys
import zipfile

import pytest

from tools.package_agent import BUNDLE_EXCLUDE, build_singlefile, package_agent

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
AGENT_DIR = REPO_ROOT / "qmt_agent"


def test_tools_package_agent(tmp_path: Path) -> None:
    out_zip = tmp_path / "qmt_agent.zip"
    package_agent(REPO_ROOT, out_zip)
    assert out_zip.exists()
    with zipfile.ZipFile(out_zip, "r") as zf:
        names = set(zf.namelist())
    assert "qmt_agent/__init__.py" in names
    assert "qmt_agent/transport_tcp.py" in names
    assert "qmt_agent/transport_npipe.py" in names
    assert "qmt_agent/transport_zmq.py" not in names
    assert "agent.example.json" in names


def test_p2b_16_singlefile_reproducible_py36_and_clean(tmp_path: Path) -> None:
    out1 = tmp_path / "b1.py"
    out2 = tmp_path / "b2.py"
    build_singlefile(REPO_ROOT, out1)
    build_singlefile(REPO_ROOT, out2)

    src1 = out1.read_text(encoding="utf-8")
    src2 = out2.read_text(encoding="utf-8")
    assert src1 == src2, "single-file build must be deterministic/reproducible"
    assert hashlib.sha256(src1.encode("utf-8")).hexdigest() == hashlib.sha256(src2.encode("utf-8")).hexdigest()

    # Must parse cleanly under Python 3.6 grammar
    ast.parse(src1, filename="qmt_agent_singlefile.py", feature_version=(3, 6))

    # Must not touch sys.path and must not embed entry_template
    assert "sys.path" not in src1
    for excluded in BUNDLE_EXCLUDE:
        mod_stem = excluded[:-3]
        assert f"('qmt_agent.{mod_stem}'" not in src1

    # No function-body `import qmt_agent...` / `from qmt_agent... import` in qmt_agent/**
    for p in sorted(AGENT_DIR.rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        tree = ast.parse(p.read_text(encoding="utf-8"), filename=str(p))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for inner in ast.walk(node):
                    if isinstance(inner, ast.Import):
                        for alias in inner.names:
                            assert not (alias.name == "qmt_agent" or alias.name.startswith("qmt_agent.")), (
                                f"function-body import {alias.name} in {p}:{inner.lineno}"
                            )
                    elif isinstance(inner, ast.ImportFrom) and inner.module:
                        assert not (inner.module == "qmt_agent" or inner.module.startswith("qmt_agent.")), (
                            f"function-body from-import {inner.module} in {p}:{inner.lineno}"
                        )


@pytest.mark.contract
def test_p2b_16_finder_dedup_in_subprocess(tmp_path: Path) -> None:
    """D-24 / P1-3: repeated exec of same or updated single-file bundle leaves exactly one _QgwFinder."""
    bundle_a = tmp_path / "bundle_a.py"
    build_singlefile(REPO_ROOT, bundle_a)
    src_a = bundle_a.read_text(encoding="utf-8")

    # Build a second bundle with a different sha256 (simulating an updated paste)
    marker = "_QGW_BUNDLE_SHA256 = "
    idx = src_a.index(marker)
    line_end = src_a.index("\n", idx)
    old_sha_line = src_a[idx:line_end]
    new_sha = "f" * 64
    src_b = src_a.replace(old_sha_line, f"_QGW_BUNDLE_SHA256 = {new_sha!r}", 1)
    bundle_b = tmp_path / "bundle_b.py"
    bundle_b.write_text(src_b, encoding="utf-8")

    script = f"""
import sys
from pathlib import Path

src_a = Path({str(bundle_a)!r}).read_text(encoding="utf-8")
src_b = Path({str(bundle_b)!r}).read_text(encoding="utf-8")

ns1 = {{"__name__": "__paste_1__"}}
exec(compile(src_a, "bundle_a", "exec"), ns1)
mod1 = sys.modules["qmt_agent"]
finders1 = [f for f in sys.meta_path if hasattr(f, "_qgw_bundle_sha")]
assert len(finders1) == 1, f"expected 1 finder, got {{len(finders1)}}"
sha_a = mod1.BUNDLE_SHA256
assert finders1[0]._qgw_bundle_sha == sha_a

# Re-execute same bundle -> still exactly 1 finder and identical qmt_agent module object
ns2 = {{"__name__": "__paste_2__"}}
exec(compile(src_a, "bundle_a", "exec"), ns2)
mod2 = sys.modules["qmt_agent"]
finders2 = [f for f in sys.meta_path if hasattr(f, "_qgw_bundle_sha")]
assert len(finders2) == 1, f"expected 1 finder after same-sha re-exec, got {{len(finders2)}}"
assert mod2 is mod1

# Execute updated bundle (different sha) -> still exactly 1 finder, matching new sha
ns3 = {{"__name__": "__paste_3__"}}
exec(compile(src_b, "bundle_b", "exec"), ns3)
mod3 = sys.modules["qmt_agent"]
finders3 = [f for f in sys.meta_path if hasattr(f, "_qgw_bundle_sha")]
assert len(finders3) == 1, f"expected 1 finder after new-sha exec, got {{len(finders3)}}"
assert finders3[0]._qgw_bundle_sha == {new_sha!r}
assert mod3.BUNDLE_SHA256 == {new_sha!r}
assert mod3 is not mod1
assert getattr(mod3, "__file__", None) == "<qgw-bundle:qmt_agent>"

# Carbon R2-P1-1: bundled qmt_agent.boot() must succeed and record WARNING in rt.snapshot_logs
# when sys._qgw_orphan_subs[agent_id] holds a foreign-context entry (999, object(), None).
class _DummyCtx(object):
    do_back_test = False

aid = "p2b-bundle-orphan"
cfg_dict = {{
    "agent_id": aid,
    "provider": "htsc",
    "gateway_url": "tcp://127.0.0.1:1",
    "auth_token": "bundle_secret_token_must_be_at_least_32_characters_01",
    "accounts": [{{"broker_account_id": "8880001", "account_type": "STOCK"}}],
    "dispatch_mode": "direct",
    "subscribe_thread": "any",
    "gil_switch_interval_s": None,
    "io_timeout_s": 0.2,
    "log_console_level": "OFF",
}}
setattr(sys, "_qgw_orphan_subs", {{aid: [(999, object(), None)]}})
rt = mod3.boot(_DummyCtx(), cfg_dict, api_bundle={{}})
try:
    assert rt.orphan_subs_discarded == 1
    recs, _nxt, _drp = rt.snapshot_logs(since_seq=0, min_level="WARNING", limit=10)
    assert any(
        r[2] == "WARNING" and "discarded 1 orphan quote subscriptions from foreign context" in r[4]
        for r in recs
    ), f"expected foreign-orphan WARNING in ring logs, got {{recs!r}}"
finally:
    rt.stop_sync("done", timeout_s=2.0)

# Defensive check: even if __file__ is removed from module globals, reclaim_orphans still succeeds
mod3.__dict__.pop("__file__", None)
setattr(sys, "_qgw_orphan_subs", {{aid: [(999, object(), None)]}})
rt2 = mod3.boot(_DummyCtx(), cfg_dict, api_bundle={{}})
try:
    assert rt2.orphan_subs_discarded == 1
    recs2, _nxt2, _drp2 = rt2.snapshot_logs(since_seq=0, min_level="WARNING", limit=10)
    assert any(
        r[2] == "WARNING" and "discarded 1 orphan quote subscriptions from foreign context" in r[4]
        for r in recs2
    ), f"expected foreign-orphan WARNING without __file__, got {{recs2!r}}"
finally:
    rt2.stop_sync("done", timeout_s=2.0)
"""
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Finder dedup failed:\nstdout={proc.stdout}\nstderr={proc.stderr}"
