"""Tests for tools/gen_curve_keypair.py (T-NB-ZMQ-04)."""

from __future__ import annotations

import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

zmq = pytest.importorskip("zmq")

from tools.gen_curve_keypair import REPO_ROOT, generate_curve_keypair  # noqa: E402

_Z85_RE = re.compile(r"^[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}$")


def test_nb_zmq_04_gen_curve_keypair(tmp_path: Path) -> None:
    """T-NB-ZMQ-04: writes Z85 public + 0600 secret outside repo, prints only pubkey, refuses repo dir."""
    if not zmq.has("curve"):
        pytest.skip("libzmq built without CURVE")

    out_dir = tmp_path / "curve-keys"
    proc = subprocess.run(
        [sys.executable, "tools/gen_curve_keypair.py", "--out-dir", str(out_dir), "--name", "server"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    stdout_lines = proc.stdout.strip().splitlines()
    assert len(stdout_lines) == 1
    pub_stdout = stdout_lines[0]
    assert _Z85_RE.fullmatch(pub_stdout)

    pub_file = out_dir / "server.pub"
    sec_file = out_dir / "server.key"
    assert pub_file.is_file()
    assert sec_file.is_file()

    pub_text = pub_file.read_text(encoding="utf-8").strip()
    sec_text = sec_file.read_text(encoding="utf-8").strip()
    assert pub_text == pub_stdout
    assert _Z85_RE.fullmatch(sec_text)
    assert sec_text != pub_text
    assert sec_text not in proc.stdout
    assert sec_text not in proc.stderr

    if sys.platform != "win32":
        mode = stat.S_IMODE(sec_file.stat().st_mode)
        assert mode == 0o600, f"expected 0o600, got {oct(mode)}"
        dir_mode = stat.S_IMODE(out_dir.stat().st_mode)
        assert dir_mode == 0o700, f"expected newly created out_dir 0o700, got {oct(dir_mode)}"

        # Pre-existing directory permissions must NOT be clobbered.
        existing = tmp_path / "existing-dir"
        existing.mkdir(mode=0o755)
        existing.chmod(0o755)
        generate_curve_keypair(existing, "client")
        assert stat.S_IMODE(existing.stat().st_mode) == 0o755
        assert stat.S_IMODE((existing / "client.key").stat().st_mode) == 0o600

    # Refuses writing inside repository root (both repo root itself and subdirectory).
    for bad_dir in (REPO_ROOT, REPO_ROOT / "tmp_curve_forbidden"):
        bad_proc = subprocess.run(
            [sys.executable, "tools/gen_curve_keypair.py", "--out-dir", str(bad_dir), "--name", "bad"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad_proc.returncode != 0
        assert not (bad_dir / "bad.pub").exists()
        assert not (bad_dir / "bad.key").exists()

    with pytest.raises(ValueError, match="inside repository"):
        generate_curve_keypair(REPO_ROOT / "config", "x")
