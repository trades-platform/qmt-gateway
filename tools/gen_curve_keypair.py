#!/usr/bin/env python3
"""Generate a ZeroMQ CURVE Z85 keypair outside the repository (T-NB-ZMQ-04)."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import sys

REPO_ROOT = Path(__file__).resolve().parent.parent
_SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_Z85_RE = re.compile(r"^[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}$")


def _ensure_outside_repo(out_dir: Path, repo_root: Path) -> Path:
    resolved_out = out_dir.expanduser().resolve()
    resolved_repo = repo_root.resolve()
    if resolved_out == resolved_repo or resolved_out.is_relative_to(resolved_repo):
        raise ValueError(f"refusing to write CURVE keys inside repository: {resolved_out}")
    return resolved_out


def generate_curve_keypair(
    out_dir: Path,
    name: str = "curve",
    *,
    force: bool = False,
    repo_root: Path = REPO_ROOT,
) -> tuple[Path, Path, str]:
    """Write ``<name>.pub`` (Z85 public) and ``<name>.key`` (0600 Z85 secret) outside ``repo_root``."""
    if not _SAFE_NAME_RE.fullmatch(name) or name in {".", ".."}:
        raise ValueError(f"invalid key name: {name!r}")

    target_dir = _ensure_outside_repo(out_dir, repo_root)

    try:
        import zmq
    except ModuleNotFoundError as exc:
        raise RuntimeError("pyzmq is required (install optional extra 'nb-zmq')") from exc
    if not zmq.has("curve"):
        raise RuntimeError("libzmq was built without CURVE support")

    pub_b, sec_b = zmq.curve_keypair()
    pub = pub_b.decode("ascii")
    sec = sec_b.decode("ascii")
    if not _Z85_RE.fullmatch(pub) or not _Z85_RE.fullmatch(sec):
        raise RuntimeError("zmq.curve_keypair() returned invalid Z85 key material")

    existed = target_dir.exists()
    target_dir.mkdir(parents=True, exist_ok=True)
    if not existed and sys.platform != "win32":
        os.chmod(target_dir, 0o700)

    pub_path = target_dir / f"{name}.pub"
    sec_path = target_dir / f"{name}.key"
    if not force and (pub_path.exists() or sec_path.exists()):
        raise FileExistsError(f"key file already exists in {target_dir} (pass --force to overwrite)")

    flags = os.O_WRONLY | os.O_CREAT | (os.O_TRUNC if force else os.O_EXCL)
    fd = os.open(sec_path, flags, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(sec + "\n")
    finally:
        if sys.platform != "win32":
            os.chmod(sec_path, 0o600)

    pub_path.write_text(pub + "\n", encoding="utf-8")
    if sys.platform != "win32":
        os.chmod(pub_path, 0o644)

    return pub_path, sec_path, pub


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a ZMQ CURVE Z85 keypair outside the repository.")
    parser.add_argument("--out-dir", "-o", type=Path, required=True, help="Output directory outside repo root")
    parser.add_argument("--name", "-n", default="curve", help="Base filename (<name>.pub / <name>.key)")
    parser.add_argument("--force", action="store_true", help="Overwrite existing key files")
    args = parser.parse_args(argv)

    try:
        _pub_path, _sec_path, pub = generate_curve_keypair(args.out_dir, args.name, force=args.force)
    except (ValueError, FileExistsError, RuntimeError, OSError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    sys.stdout.write(pub + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
