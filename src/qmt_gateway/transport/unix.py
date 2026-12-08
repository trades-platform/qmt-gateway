"""Northbound ``unix://`` transport: secure UDS bind and peer credentials (design D7, §3.13).

Binding never exposes a socket with default permissions and never replaces an unknown node: the socket is
bound, ``chmod``-ed and ``listen``-ed inside a private ``0700`` staging directory next to the target and then
published with a non-overwriting hard link. Every name-based step works through the canonical parent directory
fd (``dir_fd``) and re-verifies the ``(st_dev, st_ino)`` anchor around the two calls that only take path names
(``bind``/``connect``). A ``<name>.lock`` flock serializes Gateways; stale sockets are removed only when a probe
proves them dead and the inode did not change in between.

On win32 the module exports placeholder classes so registry imports, ``mypy --platform win32`` and full-package
imports keep working; using them raises ``ConfigError`` (use ``npipe://`` on Windows).
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import os
import secrets
import socket
import stat
import struct
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import (
    ClientHandler,
    ClientTransport,
    Endpoint,
    Prio,
    ServerHandler,
    ServerTransport,
    SessionSecurity,
    TransportOptions,
)
from qmt_gateway.transport.tcp import TcpPeerSession, TcpServerTransport, _TcpClientProtocol

log = logging.getLogger("qmt_gateway.transport.unix")

UNIX_URL_MAX_BYTES = 92  # keeps dirname ≤ 90 so "<parent>/.qXXXX/s" ≤ 99 before realpath
SUN_MAX = 103  # usable sun_path bytes on both Linux (108) and BSD/macOS (104), NUL included
STAGE_SUFFIX_LEN = len("/.qXXXX/s")
PROBE_TIMEOUT_S = 0.5
STAGE_ATTEMPTS = 8


@dataclass(frozen=True, slots=True)
class UnixSettings:
    mode: int = 0o600
    allowed_uids: tuple[int, ...] = ()


def validate_unix_endpoint(ep: Endpoint) -> None:
    if ep.scheme != "unix" or not ep.path.startswith("/"):
        raise ConfigError(f"not a unix endpoint: {ep.raw!r}")
    if len(os.fsencode(ep.path)) > UNIX_URL_MAX_BYTES:
        raise ConfigError(f"unix socket path exceeds {UNIX_URL_MAX_BYTES} bytes: {ep.raw!r}")


if sys.platform != "win32":
    import fcntl

    _CONN_SEQ = itertools.count(1)

    class UnixPeerSession(TcpPeerSession):
        """UDS session: admission key ``unix:pid=<pid>`` (connection-scoped when no pid), uid allow-list."""

        def __init__(
            self,
            opts: TransportOptions,
            handler: ServerHandler,
            limiter: ConnectionLimiter,
            *,
            server: UnixServerTransport,
        ) -> None:
            super().__init__(opts, handler, limiter, server=server)
            self._unix_server = server
            self.transport_name = "unix"
            self.peer_pid: int | None = None
            self.peer_uid: int | None = None

        def _admission_key(self, tr: asyncio.Transport) -> tuple[str, bool] | None:
            sock = tr.get_extra_info("socket")
            opt = getattr(socket, "SO_PEERCRED", None)
            if sock is not None and opt is not None:
                try:
                    raw = sock.getsockopt(socket.SOL_SOCKET, opt, struct.calcsize("3i"))
                    pid, uid, _gid = struct.unpack("3i", raw)
                    self.peer_pid = pid if pid > 0 else None
                    self.peer_uid = uid
                except OSError:
                    pass
            allowed = self._unix_server.settings.allowed_uids
            if allowed and (self.peer_uid is None or self.peer_uid not in allowed):
                self._unix_server._count("nb_unix_uid_rejected_total")
                return None
            if self.peer_pid is not None:
                key = f"unix:pid={self.peer_pid}"
            else:
                key = f"unix:conn={next(_CONN_SEQ)}"
            self.remote_ip = key
            return key, False

        def _build_security(self, tr: asyncio.Transport) -> SessionSecurity:
            return SessionSecurity(
                transport="unix",
                local_ipc=True,
                effective_ip=None,
                unix_uid=self.peer_uid,
                peer_pid=self.peer_pid,
                limiter_key=self.limiter_key,
            )

    ProbeFn = Callable[[str], Awaitable[str]]

    class UnixServerTransport(TcpServerTransport):
        """``unix:///abs/path`` listener implementing the D7 bind/publish/cleanup algorithm."""

        def __init__(
            self,
            ep: Endpoint,
            opts: TransportOptions,
            handler: ServerHandler,
            *,
            limiter: ConnectionLimiter | None = None,
            clock: Clock | None = None,
        ) -> None:
            validate_unix_endpoint(ep)
            super().__init__(ep, opts, handler, limiter=limiter, clock=clock)
            self.settings = opts.unix or UnixSettings()
            if self.settings.mode & 0o007 or self.settings.mode & ~0o777:
                raise ConfigError("unix.mode must be an octal permission without any 'other' bits")
            # Test seams: named hook points and a replaceable stale-socket probe.
            self.hooks: dict[str, Callable[[], None]] = {}
            self.probe: ProbeFn = self._probe_connect
            self.probe_timeout_s = PROBE_TIMEOUT_S
            self._dfd: int | None = None
            self._lock_fd: int | None = None
            self._anchor: tuple[int, int] | None = None
            self._parent = ""
            self._name = ""
            self._inode: tuple[int, int] | None = None

        def _new_session(self) -> UnixPeerSession:
            return UnixPeerSession(self.opts, self.handler, self.limiter, server=self)

        def _hook(self, name: str) -> None:
            fn = self.hooks.get(name)
            if fn is not None:
                fn()

        def _same_parent(self) -> bool:
            try:
                st = os.stat(self._parent)
            except OSError:
                return False
            return (st.st_dev, st.st_ino) == self._anchor

        def _require_same_parent(self) -> None:
            if not self._same_parent():
                raise ConfigError("unix socket parent directory changed during bind")

        def _lstat(self, name: str, dir_fd: int) -> os.stat_result | None:
            try:
                return os.lstat(name, dir_fd=dir_fd)
            except FileNotFoundError:
                return None

        async def _probe_connect(self, path: str) -> str:
            loop = asyncio.get_running_loop()
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            probe.setblocking(False)
            try:
                await asyncio.wait_for(loop.sock_connect(probe, path), self.probe_timeout_s)
                return "alive"
            except ConnectionRefusedError:
                return "refused"
            except FileNotFoundError:
                return "gone"
            except (TimeoutError, asyncio.TimeoutError):
                return "timeout"
            except PermissionError:
                return "eacces"
            except BlockingIOError:
                return "eagain"
            except OSError:
                return "error"
            finally:
                probe.close()

        @staticmethod
        def _check_dir(st: os.stat_result, euid: int, *, parent: bool) -> None:
            if not stat.S_ISDIR(st.st_mode):
                raise ConfigError("unix socket parent is not a directory")
            if st.st_uid not in (euid, 0):
                raise ConfigError("unix socket directory must be owned by the gateway user or root")
            writable_by_others = st.st_mode & 0o022
            if parent and writable_by_others:
                raise ConfigError("unix socket parent directory must not be group/other writable")
            if writable_by_others and not st.st_mode & stat.S_ISVTX:
                raise ConfigError("group/other writable ancestor directory must have the sticky bit")

        async def start(self) -> None:
            if self.settings.allowed_uids and getattr(socket, "SO_PEERCRED", None) is None:
                raise ConfigError("unix.allowed_uids requires SO_PEERCRED (Linux)")
            loop = asyncio.get_running_loop()
            euid = os.geteuid()
            path = self.ep.path
            parent = os.path.realpath(os.path.dirname(path))
            name = os.path.basename(path)
            final = os.path.join(parent, name)
            if len(os.fsencode(final)) > SUN_MAX or len(os.fsencode(parent)) + STAGE_SUFFIX_LEN > SUN_MAX:
                raise ConfigError("unix socket path too long after realpath")
            self._parent = parent
            self._name = name
            dfd = lock_fd = sfd = None
            stage: str | None = None
            sock: socket.socket | None = None
            published = False
            st_s: os.stat_result | None = None
            try:
                try:
                    dfd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                except FileNotFoundError:
                    raise ConfigError("unix socket parent directory does not exist") from None
                st = os.fstat(dfd)
                self._anchor = (st.st_dev, st.st_ino)
                self._check_dir(st, euid, parent=True)
                cur = "/"
                for comp in [c for c in parent.split("/") if c][:-1]:
                    self._check_dir(os.stat(cur), euid, parent=False)
                    cur = os.path.join(cur, comp)
                if parent != "/":
                    self._check_dir(os.stat(cur), euid, parent=False)

                lock_fd = os.open(name + ".lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=dfd)
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    raise ConfigError("unix socket path locked by another gateway") from None

                st0 = self._lstat(name, dfd)
                if st0 is not None:
                    if not stat.S_ISSOCK(st0.st_mode) or st0.st_uid != euid:
                        raise ConfigError("unix socket path is occupied by a non-socket or foreign node")
                    self._require_same_parent()
                    outcome = await self.probe(final)
                    if outcome == "alive":
                        raise ConfigError("unix socket in use")
                    if outcome == "refused":
                        self._hook("after_probe")
                        st1 = self._lstat(name, dfd)
                        if st1 is not None:
                            if (st1.st_dev, st1.st_ino) == (st0.st_dev, st0.st_ino) and self._same_parent():
                                os.unlink(name, dir_fd=dfd)
                            else:
                                raise ConfigError("unix socket node changed during stale probe")
                    elif outcome != "gone":
                        raise ConfigError(f"cannot prove unix socket is stale ({outcome})")
                self._hook("after_residual_check")

                for _ in range(STAGE_ATTEMPTS):
                    cand = ".q" + secrets.token_hex(2)
                    try:
                        os.mkdir(cand, 0o700, dir_fd=dfd)
                    except FileExistsError:
                        continue
                    stage = cand
                    break
                if stage is None:
                    raise ConfigError("unable to create unix socket staging directory")
                sfd = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dfd)
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                self._require_same_parent()
                self._hook("before_bind")
                sock.bind(os.path.join(parent, stage, "s"))
                self._require_same_parent()
                st_s = os.lstat("s", dir_fd=sfd)
                if not stat.S_ISSOCK(st_s.st_mode) or st_s.st_uid != euid:
                    raise ConfigError("unexpected node bound in unix socket staging directory")
                os.chmod("s", self.settings.mode, dir_fd=sfd)
                self._hook("before_listen")
                sock.listen(128)
                self._hook("before_publish")
                try:
                    os.link("s", name, src_dir_fd=sfd, dst_dir_fd=dfd)
                except FileExistsError:
                    raise ConfigError("unix socket path appeared before publish; refusing to replace it") from None
                published = True
                os.unlink("s", dir_fd=sfd)
                os.close(sfd)
                sfd = None
                os.rmdir(stage, dir_fd=dfd)
                stage = None
                self._inode = (st_s.st_dev, st_s.st_ino)
                sock.setblocking(False)
                kwargs: dict[str, Any] = {}
                if sys.version_info >= (3, 13):
                    kwargs["cleanup_socket"] = False
                self._server = await loop.create_unix_server(self._protocol_factory, sock=sock, **kwargs)
                self._bound_address = f"unix://{final}"
                self._dfd, self._lock_fd = dfd, lock_fd
            except BaseException as exc:
                self._inode = None
                if sock is not None:
                    sock.close()
                if sfd is not None:
                    try:
                        os.unlink("s", dir_fd=sfd)
                    except OSError:
                        pass
                    try:
                        os.close(sfd)
                    except OSError:
                        pass
                if stage is not None and dfd is not None:
                    try:
                        os.rmdir(stage, dir_fd=dfd)
                    except OSError:
                        pass
                if published and dfd is not None and st_s is not None:
                    cur_st = self._lstat(name, dfd)
                    if cur_st is not None and (cur_st.st_dev, cur_st.st_ino) == (st_s.st_dev, st_s.st_ino):
                        try:
                            os.unlink(name, dir_fd=dfd)
                        except OSError:
                            pass
                if lock_fd is not None:
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
                    try:
                        os.close(lock_fd)
                    except OSError:
                        pass
                if dfd is not None:
                    try:
                        os.close(dfd)
                    except OSError:
                        pass
                if isinstance(exc, (ConfigError, asyncio.CancelledError)) or not isinstance(exc, Exception):
                    raise
                raise ConfigError(f"unix socket listener failed: {type(exc).__name__}") from None

        async def stop(self, grace_s: float = 1.0) -> None:
            await super().stop(grace_s)
            dfd, lock_fd = self._dfd, self._lock_fd
            self._dfd = self._lock_fd = None
            if dfd is not None:
                st = self._lstat(self._name, dfd)
                if st is not None and (st.st_dev, st.st_ino) == self._inode:
                    try:
                        os.unlink(self._name, dir_fd=dfd)
                    except FileNotFoundError:
                        pass
            if lock_fd is not None:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)
            if dfd is not None:
                os.close(dfd)
            self._inode = None

    class UnixClientTransport(ClientTransport):
        """``unix://`` client (real ``pause_reading``)."""

        def __init__(
            self,
            ep: Endpoint,
            opts: TransportOptions,
            handler: ClientHandler,
            *,
            clock: Clock | None = None,
        ) -> None:
            if ep.scheme != "unix":
                raise ValueError(f"not a unix endpoint: {ep.raw!r}")
            self._ep = ep
            self._opts = opts
            self._handler = handler
            self._proto: _TcpClientProtocol | None = None

        async def connect(self, timeout_s: float) -> None:
            loop = asyncio.get_running_loop()
            _, proto = await asyncio.wait_for(
                loop.create_unix_connection(lambda: _TcpClientProtocol(self._opts, self._handler), self._ep.path),
                timeout=timeout_s,
            )
            assert isinstance(proto, _TcpClientProtocol)
            self._proto = proto

        def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            if self._proto is None:
                return False
            return self._proto.send(frame, prio=prio, coalesce_key=coalesce_key)

        def close(self, reason: str) -> None:
            if self._proto is not None:
                self._proto.close(reason)

        def pause_reading(self) -> None:
            if self._proto is not None:
                self._proto.pause_reading()

        def resume_reading(self) -> None:
            if self._proto is not None:
                self._proto.resume_reading()

        def security(self) -> SessionSecurity:
            return SessionSecurity(transport="unix", local_ipc=True)

        @property
        def closed(self) -> bool:
            return self._proto is None or self._proto._closed

else:

    class UnixServerTransport(ServerTransport):
        """win32 placeholder: ``unix://`` requires POSIX (use ``npipe://``)."""

        def __init__(
            self,
            ep: Endpoint,
            opts: TransportOptions,
            handler: ServerHandler,
            *,
            limiter: ConnectionLimiter | None = None,
            clock: Clock | None = None,
        ) -> None:
            super().__init__(ep, opts, handler)

        async def start(self) -> None:
            raise ConfigError("unix:// endpoints require POSIX")

        async def stop(self, grace_s: float = 1.0) -> None:
            return None

        @property
        def bound_address(self) -> str:
            return self.ep.raw

    class UnixClientTransport(ClientTransport):
        """win32 placeholder: ``unix://`` requires POSIX (use ``npipe://``)."""

        def __init__(
            self,
            ep: Endpoint,
            opts: TransportOptions,
            handler: ClientHandler,
            *,
            clock: Clock | None = None,
        ) -> None:
            self._ep = ep

        async def connect(self, timeout_s: float) -> None:
            raise ConfigError("unix:// endpoints require POSIX")

        def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            return False

        def close(self, reason: str) -> None:
            return None

        @property
        def closed(self) -> bool:
            return True
