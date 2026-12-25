"""Northbound ``unix://`` transport: D7 secure bind/publish/cleanup and peer credentials (T-NB-UDS-01..20)."""

from __future__ import annotations

import contextlib
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.spi import Endpoint, PeerSession, TransportOptions
from qmt_gateway.transport.unix import (
    UnixClientTransport,
    UnixServerTransport,
    UnixSettings,
)
from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler, wait_until

if sys.platform != "win32":
    import fcntl

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="unix:// is POSIX-only (Windows uses npipe://)")

SOCK = "nb.sock"

# Peer process for T-NB-UDS-12: connect ``n`` times in sequence, each time reading until the server closes.
_PEER_SCRIPT = r"""
import socket, sys
path, n = sys.argv[1], int(sys.argv[2])
for _ in range(n):
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(20)
    s.connect(path)
    while s.recv(4096):
        pass
    s.close()
"""


def _mkparent(p: Path | str, mode: int = 0o750) -> str:
    """Create a directory with an exact mode (umask-independent) and return its path."""
    os.mkdir(p)
    os.chmod(p, mode)
    return str(p)


def _server(
    path: str,
    handler: Any = None,
    *,
    mode: int = 0o600,
    allowed_uids: tuple[int, ...] = (),
) -> UnixServerTransport:
    opts = TransportOptions(unix=UnixSettings(mode=mode, allowed_uids=allowed_uids))
    return UnixServerTransport(Endpoint.parse("unix://" + path), opts, handler or RecordingServerHandler())


async def _connect(path: str) -> tuple[UnixClientTransport, RecordingClientHandler]:
    ch = RecordingClientHandler()
    cli = UnixClientTransport(Endpoint.parse("unix://" + path), TransportOptions(), ch)
    await cli.connect(2.0)
    return cli, ch


def _stage_dirs(parent: str) -> list[str]:
    return sorted(n for n in os.listdir(parent) if n.startswith(".q"))


def _lock_free(lock_path: str) -> bool:
    """True when nobody (incl. another open file description in this process) holds the flock."""
    fd = os.open(lock_path, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)
        return True
    finally:
        os.close(fd)


def _stale_socket(path: str) -> os.stat_result:
    """Bound-then-closed socket node: connect() is refused (a stale residual)."""
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(path)
    s.close()
    return os.lstat(path)


def _ident(st: os.stat_result) -> tuple[int, int]:
    return st.st_dev, st.st_ino


@contextlib.contextmanager
def _short_base(tmp_path: Path, max_len: int) -> Iterator[str]:
    """A symlink-free, owner-only base directory whose path is at most ``max_len`` bytes."""
    base = os.path.realpath(tmp_path)
    if len(os.fsencode(base)) <= max_len:
        yield base
        return
    alt = os.path.realpath(tempfile.mkdtemp(prefix="qu", dir="/tmp"))
    try:
        assert len(os.fsencode(alt)) <= max_len
        yield alt
    finally:
        shutil.rmtree(alt, ignore_errors=True)


async def test_nb_uds_01_default_mode_and_owner(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    h = RecordingServerHandler()
    srv = UnixServerTransport(Endpoint.parse("unix://" + path), TransportOptions(), h)
    await srv.start()
    cli = None
    try:
        st = os.lstat(path)
        assert stat.S_ISSOCK(st.st_mode)
        assert stat.S_IMODE(st.st_mode) == 0o600
        assert st.st_uid == os.geteuid()
        assert srv.bound_address == f"unix://{os.path.realpath(parent)}/{SOCK}"
        assert not _lock_free(path + ".lock")
        assert _stage_dirs(parent) == []
        cli, _ch = await _connect(path)
        await wait_until(lambda: len(h.connected) == 1)
    finally:
        if cli is not None:
            cli.close("done")
        await srv.stop(0.5)
    assert not os.path.lexists(path)
    assert _lock_free(path + ".lock")


async def test_nb_uds_02_writable_parent_rejected(tmp_path: Path) -> None:
    for mode in (0o777, 0o1777, 0o775):
        parent = _mkparent(tmp_path / f"p{mode:o}", mode)
        assert stat.S_IMODE(os.stat(parent).st_mode) == mode
        srv = _server(f"{parent}/{SOCK}")
        with pytest.raises(ConfigError, match="group/other writable"):
            await srv.start()
        assert os.listdir(parent) == [], f"mode {mode:o}: files were created"
        await srv.stop()


async def test_nb_uds_04_regular_file_not_deleted(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    Path(path).write_bytes(b"precious")
    before = os.lstat(path)
    srv = _server(path)
    with pytest.raises(ConfigError, match="non-socket or foreign"):
        await srv.start()
    after = os.lstat(path)
    assert stat.S_ISREG(after.st_mode) and _ident(after) == _ident(before)
    assert Path(path).read_bytes() == b"precious"
    assert _stage_dirs(parent) == []
    assert _lock_free(path + ".lock")


async def test_nb_uds_05_live_listener_not_taken_over(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    other = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        other.bind(path)
        other.listen(8)
        before = os.lstat(path)
        srv = _server(path)
        with pytest.raises(ConfigError, match="in use"):
            await srv.start()
        assert _ident(os.lstat(path)) == _ident(before)
        assert _stage_dirs(parent) == []
        assert _lock_free(path + ".lock")
        # The other listener still accepts: the backlog holds the (closed) probe connection, then ours.
        c = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            c.connect(path)
            c.sendall(b"ping")
            other.settimeout(2.0)
            accepted = [other.accept()[0] for _ in range(2)]
            try:
                accepted[-1].settimeout(2.0)
                assert accepted[-1].recv(4) == b"ping"
            finally:
                for a in accepted:
                    a.close()
        finally:
            c.close()
    finally:
        other.close()


async def test_nb_uds_07_stale_socket_removed_and_rebound(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    stale = _stale_socket(path)
    assert stat.S_IMODE(stale.st_mode) != 0o640
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    with pytest.raises(ConnectionRefusedError):
        probe.connect(path)
    probe.close()
    h = RecordingServerHandler()
    srv = _server(path, h, mode=0o640)
    await srv.start()
    cli = None
    try:
        st = os.lstat(path)
        assert stat.S_ISSOCK(st.st_mode) and stat.S_IMODE(st.st_mode) == 0o640
        assert _stage_dirs(parent) == []
        cli, _ch = await _connect(path)
        await wait_until(lambda: len(h.connected) == 1)
    finally:
        if cli is not None:
            cli.close("done")
        await srv.stop(0.5)


async def test_nb_uds_11_disallowed_uid_refused_uncounted(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    euid = os.geteuid()
    if getattr(socket, "SO_PEERCRED", None) is None:
        with pytest.raises(ConfigError, match="SO_PEERCRED"):
            await _server(path, allowed_uids=(euid,)).start()
        pytest.skip("SO_PEERCRED unavailable: allowed_uids rejected at start (checked above)")

    h = RecordingServerHandler()
    srv = _server(path, h, allowed_uids=(euid + 1,))
    await srv.start()
    try:
        cli, ch = await _connect(path)
        cli.send(b'{"op":"hello"}')
        await wait_until(lambda: len(ch.disconnected) == 1)
        assert h.connected == [] and h.frames == []
        assert srv.metrics.get("nb_unix_uid_rejected_total") == 1
        lim = srv.limiter
        assert lim.tracked_failures == 0 and lim.tracked_bans == 0
        assert lim.total_connections == 0 and lim.preauth_connections == 0
        assert srv.session_count == 0
    finally:
        await srv.stop(0.5)

    h2 = RecordingServerHandler()
    srv2 = _server(path, h2, allowed_uids=(euid,))
    await srv2.start()
    cli2 = None
    try:
        cli2, ch2 = await _connect(path)
        await wait_until(lambda: len(h2.connected) == 1)
        assert h2.connected[0].security().unix_uid == euid
        assert ch2.disconnected == []
        assert "nb_unix_uid_rejected_total" not in srv2.metrics
    finally:
        if cli2 is not None:
            cli2.close("done")
        await srv2.stop(0.5)


async def test_nb_uds_12_only_failing_process_banned(tmp_path: Path) -> None:
    if getattr(socket, "SO_PEERCRED", None) is None:
        pytest.skip("per-process limiter keys need SO_PEERCRED (Linux)")
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    h = RecordingServerHandler()
    srv = _server(path, h)
    victim_pid: list[int] = []

    def on_connect(s: PeerSession) -> None:
        if victim_pid and s.security().peer_pid == victim_pid[0]:
            srv.limiter.record_auth_failure(s.limiter_key)
            s.close("auth_failed")

    h.on_connect_hook = on_connect
    await srv.start()
    procs: list[subprocess.Popen[bytes]] = []

    def spawn(n: int) -> subprocess.Popen[bytes]:
        p = subprocess.Popen([sys.executable, "-I", "-c", _PEER_SCRIPT, path, str(n)])
        procs.append(p)
        return p

    try:
        # 5 peers connect alongside the failing process, 4 more only after its key is banned.
        victim = spawn(6)
        victim_pid.append(victim.pid)
        others = [spawn(1) for _ in range(5)]
        other_pids = {p.pid for p in others}

        def others_connected() -> list[PeerSession]:
            return [s for s in h.connected if s.security().peer_pid in other_pids and not s.closed]

        await wait_until(lambda: victim.poll() is not None and len(others_connected()) == 5, timeout=8.0)
        assert victim.returncode == 0
        lim = srv.limiter
        assert lim.is_banned(f"unix:pid={victim.pid}")
        late = [spawn(1) for _ in range(4)]
        others += late
        other_pids |= {p.pid for p in late}
        await wait_until(lambda: len(others_connected()) == 9, timeout=8.0)

        assert sum(1 for s in h.connected if s.security().peer_pid == victim.pid) == 5
        assert lim.rejected_counts == {"banned": 1}
        assert lim.is_banned(f"unix:pid={victim.pid}") and lim.tracked_bans == 1
        assert {s.limiter_key for s in others_connected()} == {f"unix:pid={pid}" for pid in other_pids}
        for pid in other_pids:
            assert not lim.is_banned(f"unix:pid={pid}")
            assert lim.source_count(f"unix:pid={pid}") == 1
        assert all(p.poll() is None for p in others)
        await srv.stop(0.5)
        await wait_until(lambda: all(p.poll() is not None for p in others), timeout=5.0)
        assert all(p.returncode == 0 for p in others)
    finally:
        await srv.stop(0.5)
        for p in procs:
            if p.poll() is None:
                p.kill()
            p.wait(timeout=5)


async def test_nb_uds_15_realpath_too_long_creates_nothing(tmp_path: Path) -> None:
    with _short_base(tmp_path, 80) as base:
        # Real parent of 98 bytes: final "<parent>/s" is 100 ≤ 103, but staging "<parent>/.qXXXX/s" is 107 > 103.
        real = _mkparent(f"{base}/{'r' * (98 - len(os.fsencode(base)) - 1)}")
        assert len(os.fsencode(real)) == 98
        link = f"{base}/l"
        os.symlink(real, link)
        path = f"{link}/s"
        assert len(os.fsencode(path)) <= 92
        srv = _server(path)
        with pytest.raises(ConfigError, match="too long after realpath"):
            await srv.start()
        assert os.listdir(real) == []
        await srv.stop()


