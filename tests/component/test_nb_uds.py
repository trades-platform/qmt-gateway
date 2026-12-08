"""Northbound ``unix://`` transport: D7 secure bind/publish/cleanup and peer credentials (T-NB-UDS-01..20)."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from qmt_gateway.errors import ConfigError
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from qmt_gateway.transport.unix import (
    UnixClientTransport,
    UnixServerTransport,
    UnixSettings,
    validate_unix_endpoint,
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


def _fd_count() -> int | None:
    try:
        return len(os.listdir("/proc/self/fd"))
    except FileNotFoundError:
        return None


def _boom() -> None:
    raise OSError(errno.EIO, "injected failure")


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


async def test_nb_uds_03_symlinked_ancestor_resolved(tmp_path: Path) -> None:
    real = _mkparent(tmp_path / "run")
    real_parent = _mkparent(Path(real) / "qgw")
    os.symlink(real, tmp_path / "var")
    path = f"{tmp_path}/var/qgw/{SOCK}"
    real_sock = f"{os.path.realpath(real_parent)}/{SOCK}"
    h = RecordingServerHandler()
    srv = _server(path, h)
    await srv.start()
    cli = None
    try:
        assert srv.bound_address == f"unix://{real_sock}"
        assert stat.S_ISSOCK(os.lstat(real_sock).st_mode)
        assert os.path.exists(real_sock + ".lock")
        cli, _ch = await _connect(path)  # through the symlinked ancestor
        await wait_until(lambda: len(h.connected) == 1)
    finally:
        if cli is not None:
            cli.close("done")
        await srv.stop(0.5)
    assert not os.path.lexists(real_sock)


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


async def test_nb_uds_06_lock_held_by_other_gateway(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    lock = path + ".lock"
    stale = _stale_socket(path)
    # The other Gateway is between bind and publish: it holds the lock and owns a staging directory.
    os.mkdir(f"{parent}/.qbeef", 0o700)
    peer_stage = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    peer_stage.bind(f"{parent}/.qbeef/s")
    holder = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = sorted(os.listdir(parent))
        srv = _server(path)
        with pytest.raises(ConfigError, match="locked by another gateway"):
            await srv.start()
        assert sorted(os.listdir(parent)) == before
        assert _ident(os.lstat(path)) == _ident(stale)
        assert stat.S_ISSOCK(os.lstat(f"{parent}/.qbeef/s").st_mode)
        assert not _lock_free(lock)
    finally:
        os.close(holder)
        peer_stage.close()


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


async def test_nb_uds_08_stop_keeps_successor_inode(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    srv = _server(path)
    await srv.start()
    successor = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        ours = os.lstat(path)
        os.unlink(path)
        successor.bind(path)
        succ = os.lstat(path)
        assert _ident(succ) != _ident(ours)
        await srv.stop(0.5)
        assert _ident(os.lstat(path)) == _ident(succ)
        assert _lock_free(path + ".lock")
    finally:
        await srv.stop(0.5)
        successor.close()


async def test_nb_uds_09_stop_tolerates_missing_path(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    srv = _server(path)
    await srv.start()
    os.unlink(path)
    await srv.stop(0.5)
    assert not os.path.lexists(path)
    assert _lock_free(path + ".lock")
    assert _stage_dirs(parent) == []


async def test_nb_uds_10_unpublished_until_mode_applied(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    seen: dict[str, Any] = {}

    def before_publish() -> None:
        seen["target_exists"] = os.path.lexists(path)
        stages = _stage_dirs(parent)
        seen["stages"] = stages
        if len(stages) == 1:
            seen["stage_mode"] = stat.S_IMODE(os.lstat(f"{parent}/{stages[0]}").st_mode)
            st_s = os.lstat(f"{parent}/{stages[0]}/s")
            seen["staged_sock_mode"] = stat.S_IMODE(st_s.st_mode)
        seen["locked"] = not _lock_free(path + ".lock")

    srv = _server(path, mode=0o660)
    srv.hooks["before_publish"] = before_publish
    await srv.start()
    try:
        assert seen["target_exists"] is False
        assert len(seen["stages"]) == 1
        assert seen["stage_mode"] == 0o700
        assert seen["staged_sock_mode"] == 0o660
        assert seen["locked"] is True
        assert stat.S_IMODE(os.lstat(path).st_mode) == 0o660
        assert _stage_dirs(parent) == []
    finally:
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


async def test_nb_uds_13_probe_timeout_fails_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    stale = _stale_socket(path)
    loop = asyncio.get_running_loop()

    async def hanging_connect(*_a: Any) -> None:
        await asyncio.Event().wait()

    # "real": built-in probe whose connect never completes hits its own timeout; others are injected outcomes.
    for case in ("real", "timeout", "eagain", "error"):
        srv = _server(path)
        expected = "timeout" if case == "real" else case
        with monkeypatch.context() as mp:
            if case == "real":
                srv.probe_timeout_s = 0.05
                mp.setattr(loop, "sock_connect", hanging_connect)
            else:

                async def probe(p: str, _o: str = case) -> str:
                    return _o

                srv.probe = probe
            with pytest.raises(ConfigError, match=f"cannot prove unix socket is stale \\({expected}\\)"):
                await srv.start()
        assert _ident(os.lstat(path)) == _ident(stale), case
        assert _stage_dirs(parent) == [], case
        assert _lock_free(path + ".lock"), case


async def test_nb_uds_14_ninety_two_byte_path_binds(tmp_path: Path) -> None:
    name = SOCK
    with _short_base(tmp_path, 92 - len("/d/" + name)) as base:
        pad = 92 - len(os.fsencode(base)) - len("/" + "/" + name)
        parent = _mkparent(f"{base}/{'d' * pad}")
        path = f"{parent}/{name}"
        assert len(os.fsencode(path)) == 92
        assert os.path.realpath(parent) == parent
        h = RecordingServerHandler()
        srv = _server(path, h)
        await srv.start()
        cli = None
        try:
            assert srv.bound_address == f"unix://{path}"
            assert stat.S_ISSOCK(os.lstat(path).st_mode)
            cli, _ch = await _connect(path)
            await wait_until(lambda: len(h.connected) == 1)
        finally:
            if cli is not None:
                cli.close("done")
            await srv.stop(0.5)
        # One byte more is refused up front with ConfigError (never an unwrapped OSError at bind time).
        long_path = f"{parent}/x{name}"
        long_ep = Endpoint(raw="unix://" + long_path, scheme="unix", host="", port=0, path=long_path)
        with pytest.raises(ConfigError):
            validate_unix_endpoint(long_ep)
        with pytest.raises(ConfigError):
            registry.create_server("unix://" + long_path, TransportOptions(), h, allowed_schemes=("unix",))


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


async def test_nb_uds_16_node_created_before_publish_kept(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    created: list[os.stat_result] = []

    def after_residual_check() -> None:
        Path(path).write_bytes(b"intruder")
        created.append(os.lstat(path))

    srv = _server(path)
    srv.hooks["after_residual_check"] = after_residual_check
    with pytest.raises(ConfigError, match="appeared before publish"):
        await srv.start()
    st = os.lstat(path)
    assert stat.S_ISREG(st.st_mode) and _ident(st) == _ident(created[0])
    assert Path(path).read_bytes() == b"intruder"
    assert _stage_dirs(parent) == []
    assert _lock_free(path + ".lock")
    assert srv._dfd is None and srv._lock_fd is None


async def test_nb_uds_17_foreign_or_eacces_residual_kept(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    stale = _stale_socket(path)
    probed: list[str] = []

    async def recording_probe(p: str) -> str:
        probed.append(p)
        return "refused"

    # (a) residual socket owned by another uid: refused before any probe, never deleted.
    srv = _server(path)
    real_lstat = srv._lstat

    def foreign_lstat(name: str, dir_fd: int) -> Any:
        st = real_lstat(name, dir_fd)
        if st is None or name != SOCK:
            return st
        return SimpleNamespace(st_mode=st.st_mode, st_uid=os.geteuid() + 1, st_dev=st.st_dev, st_ino=st.st_ino)

    srv._lstat = foreign_lstat  # type: ignore[method-assign]
    srv.probe = recording_probe
    with pytest.raises(ConfigError, match="foreign"):
        await srv.start()
    assert probed == []
    assert _ident(os.lstat(path)) == _ident(stale)
    assert _stage_dirs(parent) == [] and _lock_free(path + ".lock")

    # (b) own residual socket but connect() gets EACCES: cannot prove stale -> refuse, keep the node.
    srv2 = _server(path)
    if os.geteuid() == 0:  # root bypasses socket permissions: inject the outcome instead

        async def eacces_probe(p: str) -> str:
            return "eacces"

        srv2.probe = eacces_probe
    os.chmod(path, 0o000)
    try:
        with pytest.raises(ConfigError, match=r"\(eacces\)"):
            await srv2.start()
    finally:
        os.chmod(path, 0o755)
    assert _ident(os.lstat(path)) == _ident(stale)
    assert _stage_dirs(parent) == [] and _lock_free(path + ".lock")


async def test_nb_uds_18_injected_failures_leak_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    lock = path + ".lock"
    loop = asyncio.get_running_loop()
    published_at_serve: list[bool] = []

    def failing_link(*_a: Any, **_kw: Any) -> None:
        raise OSError(errno.EPERM, "injected link failure")

    async def failing_create_unix_server(*_a: Any, **_kw: Any) -> Any:
        published_at_serve.append(os.path.lexists(path))
        raise OSError(errno.EMFILE, "injected create_unix_server failure")

    for point in ("before_bind", "before_listen", "before_publish", "link", "serve"):
        fds = _fd_count()
        srv = _server(path)
        with monkeypatch.context() as mp:
            if point == "link":
                mp.setattr(os, "link", failing_link)
            elif point == "serve":
                mp.setattr(loop, "create_unix_server", failing_create_unix_server)
            else:
                srv.hooks[point] = _boom
            with pytest.raises(ConfigError, match="unix socket listener failed: "):
                await srv.start()
        assert not os.path.lexists(path), point
        assert _stage_dirs(parent) == [], point
        assert _lock_free(lock), point
        assert srv._dfd is None and srv._lock_fd is None, point
        if fds is not None:
            assert _fd_count() == fds, point
        await srv.stop()
    assert published_at_serve == [True]

    srv = _server(path)
    await srv.start()
    try:
        assert stat.S_ISSOCK(os.lstat(path).st_mode)
    finally:
        await srv.stop(0.5)


async def test_nb_uds_19_registry_server_serves_immediately(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    h = RecordingServerHandler()
    srv = registry.create_server("unix://" + path, TransportOptions(), h)
    assert isinstance(srv, UnixServerTransport)
    await srv.start()
    ch = RecordingClientHandler()
    cli = registry.create_client("unix://" + path, TransportOptions(), ch)
    assert isinstance(cli, UnixClientTransport)
    try:
        await cli.connect(2.0)
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        sec = s.security()
        assert sec.transport == "unix" and sec.local_ipc is True and sec.encrypted is False
        assert sec.effective_ip is None and sec.cb_type == "none" and sec.proxied is False
        assert sec.unix_uid == os.geteuid()
        if getattr(socket, "SO_PEERCRED", None) is not None:
            assert sec.peer_pid == os.getpid()
            assert sec.limiter_key == f"unix:pid={os.getpid()}" == s.limiter_key
        assert cli.security().transport == "unix" and cli.security().local_ipc is True

        cli.send(b"c2s")
        await wait_until(lambda: h.frames_of(s) == [b"c2s"])

        # Client pause_reading really stops delivery; resume delivers the buffered frame.
        cli.pause_reading()
        s.send(b"s2c", prio=Prio.HI)
        await wait_until(lambda: s.stats().frames_out == 1)
        await asyncio.sleep(0.1)
        assert ch.frames == []
        cli.resume_reading()
        await wait_until(lambda: ch.frames == [b"s2c"])
    finally:
        cli.close("done")
        await srv.stop(0.5)


async def test_nb_uds_20_node_replaced_after_probe_kept(tmp_path: Path) -> None:
    parent = _mkparent(tmp_path / "qgw")
    path = f"{parent}/{SOCK}"
    stale = _stale_socket(path)
    replacement = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    replaced: list[os.stat_result] = []

    def after_probe() -> None:
        # Rename keeps the old inode allocated, so the new node is guaranteed a different (st_dev, st_ino).
        os.rename(path, path + ".old")
        replacement.bind(path)
        replaced.append(os.lstat(path))

    try:
        srv = _server(path)
        srv.hooks["after_probe"] = after_probe
        with pytest.raises(ConfigError, match="node changed"):
            await srv.start()
        assert len(replaced) == 1
        assert _ident(replaced[0]) != _ident(stale)
        assert _ident(os.lstat(path)) == _ident(replaced[0])
        assert _ident(os.lstat(path + ".old")) == _ident(stale)
        assert _stage_dirs(parent) == []
        assert _lock_free(path + ".lock")
    finally:
        replacement.close()
