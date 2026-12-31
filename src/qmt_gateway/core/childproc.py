"""Primitives for running one local child process, shared by the managers that own child processes.

They cover how a process is started, told to stop and killed. When to start one and what stopping means stay with
the manager. Everything here blocks, so callers run it off the event loop.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
from collections import deque
from collections.abc import Sequence
from typing import IO, Any

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.core.winjob import WindowsProcessJob, WinJobError
from qmt_gateway.errors import GatewayError

STDERR_MAX_FILES = 10
_STDERR_RE = re.compile(r"^stderr-(\d{8})\.log$")
POSIX_BASE_ENV_KEYS = ("PATH", "HOME", "LANG", "TZ")
WIN_BASE_ENV_KEYS = ("SYSTEMROOT", "PATH", "TEMP", "TMP", "USERPROFILE", "PATHEXT")


def verify_no_symlink_components(root: Path, target_dir: Path, *, label: str) -> None:
    """Refuse symlinked ``root`` or ``target_dir`` (component-by-component ``lstat`` check, §2.2)."""
    root_res = root.resolve()
    cur = root
    if cur.exists() and stat.S_ISLNK(os.lstat(cur).st_mode):
        raise GatewayError(E_INVALID_PARAM, f"symlink refused for {label} root: {cur}")
    try:
        rel = target_dir.relative_to(root)
    except ValueError:
        raise GatewayError(E_INVALID_PARAM, f"{label} dir escapes log root") from None
    walk = root
    for part in rel.parts:
        walk = walk / part
        if walk.exists() or os.path.lexists(walk):
            st = os.lstat(walk)
            if stat.S_ISLNK(st.st_mode):
                raise GatewayError(E_INVALID_PARAM, f"symlink refused at {walk}")
            if not stat.S_ISDIR(st.st_mode):
                raise GatewayError(E_INVALID_PARAM, f"non-directory component at {walk}")
    if target_dir.exists():
        real_t = target_dir.resolve()
        if real_t != root_res and root_res not in real_t.parents:
            raise GatewayError(E_INVALID_PARAM, f"resolved log dir escapes root: {target_dir}")


def open_exclusive_stderr(
    log_root: Path, key: str, *, label: str, max_files: int = STDERR_MAX_FILES
) -> tuple[int, Path]:
    """Safely create exclusive ``stderr-NNNNNNNN.log`` under ``log_root/<key>/`` (no symlink follow, 0o640)."""
    log_root.mkdir(parents=True, exist_ok=True)
    key_dir = log_root / key
    verify_no_symlink_components(log_root, key_dir, label=label)
    key_dir.mkdir(exist_ok=True)
    verify_no_symlink_components(log_root, key_dir, label=label)

    existing: list[tuple[int, Path]] = []
    for p in key_dir.iterdir():
        m = _STDERR_RE.fullmatch(p.name)
        if m is not None and not os.path.islink(p) and p.is_file():
            existing.append((int(m.group(1)), p))
    existing.sort(key=lambda t: t[0])
    nxt = (existing[-1][0] + 1) if existing else 1

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND
    if sys.platform == "win32":
        flags |= os.O_BINARY
    else:
        flags |= getattr(os, "O_NOFOLLOW", 0)

    while True:
        cand = key_dir / f"stderr-{nxt:08d}.log"
        try:
            fd = os.open(cand, flags, 0o640)
            if sys.platform != "win32":
                os.fchmod(fd, 0o640)
            break
        except FileExistsError:
            nxt += 1

    all_files = existing + [(nxt, cand)]
    if len(all_files) > max_files:
        for _n, old_p in all_files[: len(all_files) - max_files]:
            try:
                old_p.unlink(missing_ok=True)
            except OSError:
                pass
    return fd, cand


def kill_process_tree(proc: subprocess.Popen[bytes], job: WindowsProcessJob) -> None:
    """Force-kill child and descendants FIRST (unblocks any blocked stdin writer!), then close stdin."""
    if sys.platform == "win32":
        if job.active:
            try:
                job.terminate(1)
            except OSError:
                pass
        try:
            proc.kill()
        except OSError:
            pass
    else:
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except OSError:
                pass
    try:
        if proc.stdin is not None:
            try:
                proc.stdin.close()
            except (OSError, ValueError):
                pass
    except Exception:
        pass


def reap_process_group(pid: int) -> None:
    """POSIX: end what an exited process left behind in its group. On Windows closing the job does this."""
    if sys.platform != "win32":
        try:
            os.killpg(pid, signal.SIGKILL)
        except OSError:
            pass


def backoff_delay_s(delays_s: Sequence[int], failures: int) -> float:
    """Wait before the next start after ``failures`` (>= 1) failures in a row; the last delay repeats."""
    return float(delays_s[min(failures, len(delays_s)) - 1])


def note_crash(crashes: deque[float], now: float, window_s: float) -> int:
    """Record a crash at ``now`` and return how many happened within ``window_s``."""
    crashes.append(now)
    while now - crashes[0] > window_s:
        crashes.popleft()
    return len(crashes)


def write_stop_command_sync(stdin: IO[bytes] | None, command: str) -> None:
    """Send ``command`` as one line + EOF off the asyncio loop thread (swallows BrokenPipe)."""
    if stdin is None:
        return
    try:
        stdin.write(f"{command}\n".encode("ascii"))
        stdin.flush()
    except (BrokenPipeError, OSError, ValueError):
        pass
    finally:
        try:
            stdin.close()
        except (BrokenPipeError, OSError, ValueError):
            pass


def spawn_process(
    argv: list[str],
    *,
    env: dict[str, str],
    stderr_fd: int,
    stdout_pipe: bool,
    job_required: bool,
    name: str,
    logger: logging.Logger,
) -> tuple[subprocess.Popen[bytes], WindowsProcessJob]:
    """Start ``argv`` in its own process group and, on Windows, its own Job Object.

    Takes ownership of ``stderr_fd``. Stdout goes to the same file unless ``stdout_pipe`` is set.
    With ``job_required``, a process that cannot join its job is killed and ``WinJobError`` is raised.
    """
    job = WindowsProcessJob()
    popen_kw: dict[str, Any] = {
        "stdin": subprocess.PIPE,
        "env": env,
        "shell": False,
        "close_fds": True,
    }
    if sys.platform == "win32":
        popen_kw["creationflags"] = (
            getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
            | getattr(subprocess, "CREATE_NO_WINDOW", 0)
        )
    else:
        popen_kw["start_new_session"] = True
    # Parent stderr FD is closed immediately upon leaving `with` (zero FD leak!)
    with os.fdopen(stderr_fd, "ab") as err_f:
        proc: subprocess.Popen[bytes] = subprocess.Popen(
            argv,
            stdout=subprocess.PIPE if stdout_pipe else err_f,
            stderr=err_f,
            **popen_kw,
        )
    if sys.platform == "win32":
        try:
            job.create_and_assign(proc.pid)
        except WinJobError as jexc:
            if job_required:
                kill_process_tree(proc, job)
                if proc.stdout is not None:
                    proc.stdout.close()
                job.close()
                raise
            logger.warning("best_effort Windows Job Object assign failed for %s: %s", name, jexc)
    return proc, job
