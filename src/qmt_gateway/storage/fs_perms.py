"""POSIX 0600/0700 file and directory permission helpers for DB, WAL/SHM, backups and journals (§9.6)."""

from __future__ import annotations

import logging
import os
import stat
from pathlib import Path

from qmt_gateway.errors import ConfigError

log = logging.getLogger("qmt_gateway.storage.fs_perms")


def is_posix() -> bool:
    return os.name == "posix"


def ensure_private_dir(path: Path) -> None:
    """Create directory if absent and apply 0700 on POSIX when newly created (existing dirs keep owner policy)."""
    existed = path.exists()
    path.mkdir(parents=True, exist_ok=True)
    if is_posix() and not existed:
        try:
            os.chmod(path, 0o700)
        except OSError as exc:
            log.warning("unable to chmod newly created directory %s to 0700: %s", path, exc)


def check_dir_permissions(path: Path) -> str | None:
    """Return a warning message on POSIX if directory grants any group/other permissions; never blocks startup."""
    if not is_posix() or not path.exists():
        return None
    try:
        mode = stat.S_IMODE(os.stat(path).st_mode)
    except OSError as exc:
        return f"cannot stat directory {path}: {exc}"
    if mode & 0o077:
        return f"directory {path} permissions {oct(mode)} are wider than 0o700 (recommended 0700)"
    return None


def tighten_file_permissions(path: Path, *, strict: bool = False) -> str | None:
    """Tighten an existing file to 0600 on POSIX.

    Returns an error description if chmod fails (or raises ConfigError when ``strict=True``).
    """
    if not is_posix() or not path.exists():
        return None
    try:
        mode = stat.S_IMODE(os.stat(path).st_mode)
        if mode != 0o600:
            os.chmod(path, 0o600)
        after = stat.S_IMODE(os.stat(path).st_mode)
        if after & 0o077:
            msg = f"file permissions remain wider than 0600: {path.name}"
            if strict:
                raise ConfigError(msg)
            return msg
    except OSError as exc:
        msg = f"failed to tighten permissions to 0600 on {path.name}"
        if strict:
            raise ConfigError(msg) from None
        log.warning("%s: %s", msg, exc)
        return msg
    return None


def db_sidecar_paths(db_path: Path) -> tuple[Path, ...]:
    """Return main DB path plus -wal, -shm, and .lock sidecars."""
    base = str(db_path)
    return (
        db_path,
        Path(base + "-wal"),
        Path(base + "-shm"),
        Path(base + ".lock"),
    )


def tighten_db_files(db_path: str | Path, *, strict: bool = False) -> list[str]:
    """Tighten permissions on DB file and its WAL/SHM/lock sidecars to 0600 on POSIX."""
    if str(db_path) == ":memory:":
        return []
    errors: list[str] = []
    for p in db_sidecar_paths(Path(db_path)):
        err = tighten_file_permissions(p, strict=strict)
        if err is not None:
            errors.append(err)
    return errors
