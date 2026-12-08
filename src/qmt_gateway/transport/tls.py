"""Northbound TLS material: settings, snapshot-consistent context holders and client contexts (design D5, §3.11).

Every build captures all material bytes with an anchored capture (:func:`capture_files`), writes them to a private
``0700`` staging directory and lets OpenSSL load *those staged files* by path, while fingerprints are computed from
the very same captured bytes. Hence the loaded material always equals the hashed material.

Anchored capture (POSIX): configured paths are never lexically normalized; each is split into ``raw_parent``
(``dirname`` or ``"."``) and ``name``. Every distinct ``raw_parent`` string is opened exactly once as a directory
handle (``O_RDONLY | O_DIRECTORY``, the kernel resolves links and ``..`` like ``os.stat(p)``) before any material;
each distinct ``(raw_parent, name)`` is opened once relative to it (``O_NOFOLLOW | O_NONBLOCK``), checked on the
open fd (regular file; key ownership/permissions) and read to EOF. After everything was read, each material's
``lstat(name, dir_fd)`` identity ``(st_dev, st_ino, st_size, st_mtime_ns)`` must equal its pre-read ``fstat`` and
each ``raw_parent`` must still resolve to its handle's directory (one ``os.stat`` per string); otherwise the whole
set is captured again (≤ 3 retries). Material sharing one ``raw_parent`` string is therefore one consistent version
(a versioned directory switched by a symlink is either fully A or fully B). Different spellings of a parent are
deliberately not merged: such cross-directory material needs the manual update flow (polling off, write everything,
then reload). Windows reads ``open(p, "rb")`` with ``fstat`` vs path ``stat`` checks before and after.

Builds run in ``asyncio.to_thread`` (one thread per holder at a time, coalesced requests, latest generation wins,
late results after ``stop()`` are dropped); the event loop only swaps an immutable snapshot reference.
"""

from __future__ import annotations

import asyncio
import base64
import errno
import hashlib
import logging
import os
import shutil
import ssl
import stat
import sys
import tempfile
from collections.abc import Callable, Collection, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.constants import E_BUSY, NB_ALPN_TLS
from qmt_gateway.errors import ConfigError, GatewayError

log = logging.getLogger("qmt_gateway.transport.tls")

CB_TYPE_CERT_SHA256 = "qgw-cert-sha256"
CAPTURE_RETRIES = 3
ALERT_INTERVAL_S = 60.0
MAX_REVOKED_FINGERPRINTS = 4096
_TLS12_CIPHERS = "ECDHE+AESGCM:ECDHE+CHACHA20"
_PEM_BEGIN = b"-----BEGIN CERTIFICATE-----"
_PEM_END = b"-----END CERTIFICATE-----"
_CLIENT_AUTH = {"none": ssl.CERT_NONE, "optional": ssl.CERT_OPTIONAL, "required": ssl.CERT_REQUIRED}
_MIN_VERSIONS = {"TLSv1_3": ssl.TLSVersion.TLSv1_3, "TLSv1_2": ssl.TLSVersion.TLSv1_2}

AlertFn = Callable[[str, str, str, dict[str, Any]], None]


class TlsMaterialError(Exception):
    """Sanitized TLS material failure: ``category`` never contains file contents."""

    def __init__(self, category: str) -> None:
        super().__init__(category)
        self.category = category


@dataclass(frozen=True, slots=True)
class TlsServerSettings:
    cert_file: str
    key_file: str
    client_auth: str = "none"  # none | optional | required
    client_ca_file: str = ""
    crl_file: str = ""
    min_version: str = "TLSv1_3"  # TLSv1_2 only for exposure: lan (enforced by config)
    require_alpn: bool = True
    reload_timeout_s: float = 10.0


@dataclass(frozen=True, slots=True)
class TlsClientSettings:
    ca_file: str = ""  # non-empty replaces the system trust store
    cert_file: str = ""  # optional mTLS client certificate
    key_file: str = ""
    min_version: str = "TLSv1_3"
    pin_sha256: tuple[str, ...] = ()  # optional server leaf pins (lowercase hex), an additional condition


@dataclass(frozen=True, slots=True)
class TlsSnapshot:
    ctx: ssl.SSLContext
    cert_sha256: bytes  # raw 32-byte SHA-256 of the served leaf certificate DER
    tls_gen: int

    @property
    def fingerprint_hex(self) -> str:
        return self.cert_sha256.hex()


# ---------------------------------------------------------------------------------------------- fingerprints


def cert_der_sha256(der: bytes) -> bytes:
    return hashlib.sha256(der).digest()


def first_pem_cert_der(pem: bytes) -> bytes:
    """DER of the first PEM certificate block (leaf)."""
    start = pem.find(_PEM_BEGIN)
    end = pem.find(_PEM_END, start + 1) if start >= 0 else -1
    if start < 0 or end < 0:
        raise TlsMaterialError("no_pem_certificate")
    try:
        # Strict: ssl.PEM_cert_to_DER_cert silently drops non-base64 bytes and would hash garbage.
        der = base64.b64decode(b"".join(pem[start + len(_PEM_BEGIN) : end].split()), validate=True)
    except ValueError as exc:
        raise TlsMaterialError("invalid_pem_certificate") from exc
    if not der or der[0] != 0x30:  # DER Certificate ::= SEQUENCE
        raise TlsMaterialError("invalid_pem_certificate")
    return der


def pem_cert_sha256(pem: bytes) -> bytes:
    return cert_der_sha256(first_pem_cert_der(pem))


# ---------------------------------------------------------------------------------------------- capture


@dataclass(frozen=True, slots=True)
class FileSig:
    """Captured identity of one material file (``fstat`` of the descriptor that was read)."""

    dev: int
    ino: int
    mtime_ns: int
    size: int
    uid: int
    mode: int

    @property
    def identity(self) -> tuple[int, int, int, int]:
        """``(st_dev, st_ino, st_size, st_mtime_ns)``: capture identity and change-detection baseline."""
        return (self.dev, self.ino, self.size, self.mtime_ns)


def _sig_of(st: os.stat_result) -> FileSig:
    return FileSig(st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size, st.st_uid, st.st_mode)


def _ident(st: os.stat_result) -> tuple[int, int, int, int]:
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def _sig(path: str) -> FileSig:
    return _sig_of(os.stat(path))  # the original path string, following links (same file the capture resolves)


def material_path_error(path: str) -> str | None:
    """Why ``path`` is not a usable TLS material file path (D5), or ``None``: empty, ending with a separator, or a
    final component that is empty, ``.`` or ``..``. Paths are never lexically normalized."""
    if not path:
        return "empty path"
    seps = tuple(sep for sep in (os.sep, os.altsep, "/") if sep)
    if path.endswith(seps):
        return "path ends with a separator"
    if os.path.basename(path) in ("", ".", ".."):
        return "final path component must name a file"
    return None


def split_material_path(path: str) -> tuple[str, str]:
    """``(raw_parent, name)`` of a material path without any lexical normalization (``dirname`` or ``"."``)."""
    if material_path_error(path) is not None:
        raise TlsMaterialError("invalid_path")
    return os.path.dirname(path) or ".", os.path.basename(path)


CaptureEvent = Callable[[str, str], None]  # (event, path): "anchors_opened" / "before_open" / "after_open"
_Captured = tuple[list[bytes], list[FileSig]]

if sys.platform != "win32":

    def _read_fd(fd: int, size: int) -> bytes:
        chunks: list[bytes] = []
        while True:
            chunk = os.read(fd, max(65536, size + 1))
            if not chunk:
                return b"".join(chunks)
            chunks.append(chunk)

    def _capture_once(
        paths: Sequence[str],
        split: Sequence[tuple[str, str]],
        attempt: int,
        after_read: Callable[[int], None] | None,
        on_event: CaptureEvent | None,
    ) -> _Captured | None:
        """One anchored capture round; ``None`` = something changed (retry the whole set)."""
        anchors: dict[str, int] = {}
        fds: list[int] = []
        try:
            for raw_parent, _name in split:  # every anchor before any material, each string exactly once
                if raw_parent not in anchors:
                    anchors[raw_parent] = os.open(raw_parent, os.O_RDONLY | os.O_DIRECTORY)
            if on_event is not None:
                on_event("anchors_opened", "")
            files: dict[tuple[str, str], tuple[bytes, os.stat_result]] = {}
            for p, key in zip(paths, split, strict=True):
                if key in files:
                    continue  # merged PEM / duplicate path: opened and read once, mapped back to every slot
                raw_parent, name = key
                if on_event is not None:
                    on_event("before_open", p)
                try:
                    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=anchors[raw_parent])
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        raise TlsMaterialError("not_regular_file") from None  # final component is a symlink
                    raise
                fds.append(fd)
                if on_event is not None:
                    on_event("after_open", p)
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode):
                    raise TlsMaterialError("not_regular_file")
                data = _read_fd(fd, st.st_size)
                if len(data) != st.st_size:
                    return None
                files[key] = (data, st)
            if after_read is not None:
                after_read(attempt)
            for (raw_parent, name), (_data, st) in files.items():
                try:
                    now = os.lstat(name, dir_fd=anchors[raw_parent])
                except FileNotFoundError:
                    return None
                if _ident(now) != _ident(st):
                    return None
            for raw_parent, dfd in anchors.items():  # each parent string re-resolved exactly once
                try:
                    cur = os.stat(raw_parent)
                except FileNotFoundError:
                    return None
                held = os.fstat(dfd)
                if (cur.st_dev, cur.st_ino) != (held.st_dev, held.st_ino):
                    return None
            return [files[k][0] for k in split], [_sig_of(files[k][1]) for k in split]
        finally:
            for fd in fds:
                os.close(fd)
            for dfd in anchors.values():
                os.close(dfd)

else:

    def _capture_once(
        paths: Sequence[str],
        split: Sequence[tuple[str, str]],
        attempt: int,
        after_read: Callable[[int], None] | None,
        on_event: CaptureEvent | None,
    ) -> _Captured | None:
        """Windows: binary reads; each open handle must match the path ``stat`` before and after (links followed)."""
        files: dict[str, tuple[bytes, os.stat_result]] = {}
        for p in paths:
            if p in files:
                continue
            before = os.stat(p)
            if on_event is not None:
                on_event("before_open", p)
            with open(p, "rb") as fh:
                if on_event is not None:
                    on_event("after_open", p)
                st = os.fstat(fh.fileno())
                if not stat.S_ISREG(st.st_mode):
                    raise TlsMaterialError("not_regular_file")
                if _ident(st) != _ident(before):
                    return None
                data = fh.read()
            if len(data) != st.st_size:
                return None
            files[p] = (data, st)
        if after_read is not None:
            after_read(attempt)
        for p, (_data, st) in files.items():
            try:
                now = os.stat(p)
            except FileNotFoundError:
                return None
            if _ident(now) != _ident(st):
                return None
        return [files[p][0] for p in paths], [_sig_of(files[p][1]) for p in paths]


def capture_files(
    paths: Sequence[str],
    *,
    after_read: Callable[[int], None] | None = None,
    on_event: CaptureEvent | None = None,
    retries: int = CAPTURE_RETRIES,
) -> _Captured:
    """Anchored capture of every material slot (see the module docstring); returns the bytes and the captured
    identity per slot. Retries the whole set (≤ ``retries``) while anything changed between opening and the
    post-read verification; a final-component symlink or non-regular file fails at once (``not_regular_file``).
    ``after_read`` runs after every file was read and before the verification; ``on_event`` at anchor/file opens."""
    split = [split_material_path(p) for p in paths]
    for attempt in range(retries + 1):
        try:
            got = _capture_once(paths, split, attempt, after_read, on_event)
        except FileNotFoundError as exc:
            raise TlsMaterialError("file_missing") from exc
        except OSError as exc:
            raise TlsMaterialError("file_unreadable") from exc
        if got is not None:
            return got
    raise TlsMaterialError("files_changing")


def check_key_permissions(sig: FileSig) -> None:
    """POSIX only: key owned by the effective uid or root and at most 0640 (no other bits, no group w/x). ``sig`` is
    the ``fstat`` of the descriptor the key bytes were read from (shared with ``cert_file`` for a merged PEM)."""
    if sys.platform != "win32":
        if sig.uid not in (os.geteuid(), 0) or (sig.mode & 0o037) != 0:
            raise TlsMaterialError("key_permissions")


class _Staging:
    """Private ``0700`` directory holding ``0600`` copies of captured bytes; removed on exit."""

    def __init__(self) -> None:
        self.dir = tempfile.mkdtemp(prefix="qgw-tls-")

    def write(self, name: str, data: bytes) -> str:
        path = os.path.join(self.dir, name)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        return path

    def __enter__(self) -> _Staging:
        return self

    def __exit__(self, *exc: object) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)


def _ssl_category(exc: BaseException) -> str:
    if isinstance(exc, TlsMaterialError):
        return exc.category
    if isinstance(exc, ssl.SSLError):
        return f"ssl:{(exc.reason or exc.library or 'error')}".lower()
    if isinstance(exc, OSError):
        return "file_error"
    return type(exc).__name__.lower()


def build_server_context(
    settings: TlsServerSettings,
    alpn: Sequence[str],
    *,
    cert: str,
    key: str,
    ca: str | None,
    crl: str | None,
) -> ssl.SSLContext:
    if settings.min_version not in _MIN_VERSIONS:
        raise TlsMaterialError("invalid_min_version")
    if settings.client_auth not in _CLIENT_AUTH:
        raise TlsMaterialError("invalid_client_auth")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = _MIN_VERSIONS[settings.min_version]
    if ctx.minimum_version == ssl.TLSVersion.TLSv1_2:
        ctx.set_ciphers(_TLS12_CIPHERS)
    ctx.options |= ssl.OP_NO_COMPRESSION | ssl.OP_NO_RENEGOTIATION | ssl.OP_CIPHER_SERVER_PREFERENCE
    ctx.options |= ssl.OP_NO_TICKET  # TLS 1.2 tickets (num_tickets below only governs TLS 1.3)
    ctx.num_tickets = 0
    ctx.load_cert_chain(cert, key)
    if settings.client_auth != "none":
        if ca is None:
            raise TlsMaterialError("client_ca_missing")
        ctx.verify_mode = _CLIENT_AUTH[settings.client_auth]
        ctx.load_verify_locations(cafile=ca)
    if crl is not None:
        ctx.load_verify_locations(cafile=crl)
        ctx.verify_flags |= ssl.VERIFY_CRL_CHECK_LEAF
    ctx.set_alpn_protocols(list(alpn))
    return ctx


# ---------------------------------------------------------------------------------------------- holders

T = TypeVar("T")


class _ReloadingHolder(Generic[T]):
    """Serialized, coalescing, latest-generation-wins material builder shared by TLS and proxy-cert holders."""

    kind = "tls"

    def __init__(self, *, listener: str, clock: Clock | None, reload_timeout_s: float) -> None:
        self.listener = listener
        self._clock = clock or SystemClock()
        self._timeout = reload_timeout_s
        self.alert_fn: AlertFn | None = None
        self._req_gen = 0
        self._done_gen = 0
        self._waiters: list[tuple[int, asyncio.Future[bool]]] = []
        # Request generations that asked for the revocation fence (revoke_inflight); owned by the holder, so a
        # coalesced or cancelled caller never loses it. Run by ``fence_hook`` in the publishing step itself.
        self._revoke_gens: set[int] = set()
        self.fence_hook: Callable[[], None] | None = None
        self._worker: asyncio.Task[None] | None = None
        self._stopped = False
        self._sigs: list[FileSig] = []
        self._last_alert: dict[str, float] = {}
        # Test seams (called in the builder thread): ``capture_event_hook(event, path)`` at anchor/file opens,
        # ``after_capture_hook(attempt)`` after every file was read and before the post-read verification,
        # ``before_load_hook()`` after the verification passed (staging/OpenSSL load).
        self.capture_event_hook: CaptureEvent | None = None
        self.after_capture_hook: Callable[[int], None] | None = None
        self.before_load_hook: Callable[[], None] | None = None
        self.active_builds = 0
        self.max_concurrent_builds = 0
        self.builds_started = 0
        self.last_error: str | None = None

    # -- subclass API
    def _paths(self) -> list[str]:
        raise NotImplementedError

    def _build_sync(self) -> tuple[T, list[FileSig]]:
        raise NotImplementedError

    def _publish(self, result: T) -> None:
        raise NotImplementedError

    # -- common machinery
    def _build_guarded(self) -> tuple[T, list[FileSig]]:
        self.active_builds += 1
        self.builds_started += 1
        self.max_concurrent_builds = max(self.max_concurrent_builds, self.active_builds)
        try:
            return self._build_sync()
        finally:
            self.active_builds -= 1

    async def load_initial(self) -> None:
        """First build at listener start; failure is a sanitized :class:`ConfigError`."""
        try:
            result, sigs = await asyncio.wait_for(asyncio.to_thread(self._build_guarded), self._timeout)
        except (TimeoutError, asyncio.TimeoutError):
            raise ConfigError(f"{self.listener}: {self.kind} material load timed out") from None
        except Exception as exc:
            raise ConfigError(f"{self.listener}: {self.kind} material error ({_ssl_category(exc)})") from None
        self._sigs = sigs
        self._publish(result)

    async def reload(self, *, revoke_inflight: bool = False) -> bool:
        """Request a rebuild; resolves True once a build covering this request was published.

        ``revoke_inflight``: the publication covering this request runs ``fence_hook`` synchronously in the same
        event-loop step that swaps the snapshot, before any waiter resumes (also if this caller was cancelled
        meanwhile, and when the request was coalesced with plain reloads)."""
        if self._stopped:
            return False
        loop = asyncio.get_running_loop()
        self._req_gen += 1
        if revoke_inflight:
            self._revoke_gens.add(self._req_gen)
        fut: asyncio.Future[bool] = loop.create_future()
        self._waiters.append((self._req_gen, fut))
        if self._worker is None or self._worker.done():
            self._worker = loop.create_task(self._run_worker(), name=f"qgw-{self.kind}-reload")
        return await fut

    def _resolve(self, upto: int, ok: bool) -> None:
        self._revoke_gens = {g for g in self._revoke_gens if g > upto}
        keep: list[tuple[int, asyncio.Future[bool]]] = []
        for gen, fut in self._waiters:
            if gen <= upto:
                if not fut.done():
                    fut.set_result(ok)
            else:
                keep.append((gen, fut))
        self._waiters = keep

    async def _run_worker(self) -> None:
        while not self._stopped and self._done_gen < self._req_gen:
            target = self._req_gen
            task = asyncio.ensure_future(asyncio.to_thread(self._build_guarded))
            result: tuple[T, list[FileSig]] | None = None
            err: str | None = None
            try:
                result = await asyncio.wait_for(asyncio.shield(task), self._timeout)
            except (TimeoutError, asyncio.TimeoutError):
                err = "timeout"
                self._done_gen = target
                self._fail(err, target)
                # Never start another builder thread until the straggler has really finished.
                try:
                    await task
                except Exception:
                    pass
                continue
            except Exception as exc:
                err = _ssl_category(exc)
            self._done_gen = target
            if self._stopped:
                break
            if target != self._req_gen:
                continue  # stale build: a newer request is pending and will publish (or fail) for everyone
            if result is not None:
                self.last_error = None
                self._sigs = result[1]
                self._publish(result[0])
                if any(g <= target for g in self._revoke_gens):
                    self._run_fence()
                self._resolve(target, True)
            else:
                self._fail(err or "error", target)
        if self._stopped:
            self._resolve(self._req_gen, False)

    def _run_fence(self) -> None:
        hook = self.fence_hook
        if hook is None:
            return
        try:
            hook()
        except Exception:
            log.exception("%s revocation fence failed for %s", self.kind, self.listener)

    def _fail(self, category: str, target: int) -> None:
        self.last_error = category
        self._resolve(target, False)
        now = self._clock.mono()
        last = self._last_alert.get(category)
        if last is not None and now - last < ALERT_INTERVAL_S:
            return
        self._last_alert[category] = now
        log.error("%s reload failed for %s: %s (keeping previous material)", self.kind, self.listener, category)
        fn = self.alert_fn
        if fn is not None:
            try:
                fn(
                    "TLS_RELOAD_FAILED",
                    "ERROR",
                    f"{self.kind} reload failed for {self.listener}: {category}",
                    {"listener": self.listener, "kind": self.kind, "error": category},
                )
            except Exception:
                log.exception("TLS_RELOAD_FAILED alert emission failed")

    def files_changed(self) -> bool:
        """Change detection: ``os.stat`` of each original configured path (links followed, no normalization) vs the
        captured identity ``(st_dev, st_ino, st_size, st_mtime_ns)`` of the published snapshot. A switch to another
        version is seen even when its files have the same size and mtime (``cp -p``)."""
        try:
            now = [_sig(p) for p in self._paths()]
        except OSError:
            return True
        return [s.identity for s in now] != [s.identity for s in self._sigs]

    def stop(self) -> None:
        self._stopped = True
        self._resolve(self._req_gen, False)

    @property
    def stopped(self) -> bool:
        return self._stopped


class TlsContextHolder(_ReloadingHolder[tuple[ssl.SSLContext, bytes]]):
    """One per ``tls``/``wss`` listener: immutable snapshot ``(ctx, cert_sha256, tls_gen)`` + generation fence.

    ``tls_gen`` and ``min_admissible_tls_gen`` belong to this holder only; they are never compared across
    listeners."""

    kind = "tls"

    def __init__(
        self,
        settings: TlsServerSettings,
        *,
        alpn: Sequence[str] = (NB_ALPN_TLS,),
        listener: str = "",
        clock: Clock | None = None,
    ) -> None:
        super().__init__(listener=listener, clock=clock, reload_timeout_s=settings.reload_timeout_s)
        self.settings = settings
        self.alpn = tuple(alpn)
        self._snapshot: TlsSnapshot | None = None
        self._tls_gen = 0
        self._min_admissible = 1

    def _paths(self) -> list[str]:
        s = self.settings
        paths = [s.cert_file, s.key_file]
        if s.client_auth != "none" and s.client_ca_file:
            paths.append(s.client_ca_file)
        if s.crl_file:
            paths.append(s.crl_file)
        return paths

    def _build_sync(self) -> tuple[tuple[ssl.SSLContext, bytes], list[FileSig]]:
        s = self.settings
        if s.client_auth != "none" and not s.client_ca_file:
            raise TlsMaterialError("client_ca_missing")
        if s.crl_file and s.client_auth == "none":
            raise TlsMaterialError("crl_requires_client_auth")
        paths = self._paths()
        datas, sigs = capture_files(paths, after_read=self.after_capture_hook, on_event=self.capture_event_hook)
        check_key_permissions(sigs[1])
        fp = pem_cert_sha256(datas[0])
        with _Staging() as st:
            cert = st.write("cert.pem", datas[0])
            key = st.write("key.pem", datas[1])
            idx = 2
            ca = crl = None
            if s.client_auth != "none":
                ca = st.write("ca.pem", datas[idx])
                idx += 1
            if s.crl_file:
                crl = st.write("crl.pem", datas[idx])
            if self.before_load_hook is not None:
                self.before_load_hook()
            ctx = build_server_context(s, self.alpn, cert=cert, key=key, ca=ca, crl=crl)
        return (ctx, fp), sigs

    def _publish(self, result: tuple[ssl.SSLContext, bytes]) -> None:
        self._tls_gen += 1
        self._snapshot = TlsSnapshot(ctx=result[0], cert_sha256=result[1], tls_gen=self._tls_gen)

    def current(self) -> TlsSnapshot:
        snap = self._snapshot
        if snap is None:
            raise RuntimeError(f"TLS material for {self.listener} not loaded")
        return snap

    @property
    def tls_gen(self) -> int:
        return self._tls_gen

    @property
    def min_admissible_tls_gen(self) -> int:
        return self._min_admissible

    def raise_min_admissible(self) -> int:
        """Revocation fence: connections handshaken with an older generation of *this* holder are no longer
        admissible at hand-off / ACTIVE entry. Returns the new minimum."""
        self._min_admissible = max(self._min_admissible, self._tls_gen)
        return self._min_admissible


class ProxyCertHolder(_ReloadingHolder[tuple[bytes, ...]]):
    """One per loopback ``ws`` proxy listener with ``proxy.cert_files``: published edge-certificate fingerprints
    (channel-binding candidates, D10). Participates in reloads but never in the TLS generation fence."""

    kind = "proxy_cert"

    def __init__(
        self,
        cert_files: Sequence[str],
        *,
        listener: str = "",
        clock: Clock | None = None,
        reload_timeout_s: float = 10.0,
    ) -> None:
        super().__init__(listener=listener, clock=clock, reload_timeout_s=reload_timeout_s)
        self.cert_files = tuple(cert_files)
        self._candidates: tuple[bytes, ...] | None = None

    def _paths(self) -> list[str]:
        return list(self.cert_files)

    def _build_sync(self) -> tuple[tuple[bytes, ...], list[FileSig]]:
        datas, sigs = capture_files(self._paths(), after_read=self.after_capture_hook, on_event=self.capture_event_hook)
        return tuple(pem_cert_sha256(d) for d in datas), sigs

    def _publish(self, result: tuple[bytes, ...]) -> None:
        self._candidates = result

    def current(self) -> tuple[bytes, ...]:
        cands = self._candidates
        if cands is None:
            raise RuntimeError(f"proxy certificates for {self.listener} not loaded")
        return cands


class RevokedFingerprints:
    """Process-wide client-certificate revocation set: bounded, never evicts live entries (D12)."""

    def __init__(self, max_items: int = MAX_REVOKED_FINGERPRINTS) -> None:
        self.max_items = max_items
        self._items: dict[str, None] = {}

    def add(self, fingerprint: str) -> bool:
        """Insert (lowercase hex); True if new. A full set rejects new entries with ``E_BUSY`` unchanged."""
        fp = fingerprint.lower()
        if fp in self._items:
            return False
        if len(self._items) >= self.max_items:
            raise GatewayError(E_BUSY, "revocation set full", data={"reason": "revocation_full"})
        self._items[fp] = None
        return True

    def discard_many(self, fingerprints: Iterable[str]) -> int:
        n = 0
        for fp in fingerprints:
            if self._items.pop(fp.lower(), 0) is None:
                n += 1
        return n

    def __contains__(self, fingerprint: object) -> bool:
        return isinstance(fingerprint, str) and fingerprint.lower() in self._items

    def __len__(self) -> int:
        return len(self._items)


# ---------------------------------------------------------------------------------------------- client side


def build_client_context(settings: TlsClientSettings | None, *, alpn: Sequence[str]) -> ssl.SSLContext:
    """Verified client context: CERT_REQUIRED + hostname check always on (no opt-out), TLS1.3 default."""
    s = settings or TlsClientSettings()
    if s.min_version not in _MIN_VERSIONS:
        raise ConfigError(f"invalid TLS min_version {s.min_version!r}")
    ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=s.ca_file or None)
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.check_hostname = True
    ctx.minimum_version = _MIN_VERSIONS[s.min_version]
    if ctx.minimum_version == ssl.TLSVersion.TLSv1_2:
        ctx.set_ciphers(_TLS12_CIPHERS)
    ctx.options |= ssl.OP_NO_COMPRESSION | ssl.OP_NO_RENEGOTIATION
    if s.cert_file:
        ctx.load_cert_chain(s.cert_file, s.key_file or None)
    ctx.set_alpn_protocols(list(alpn))
    return ctx


def verify_server_peer(
    ssl_object: Any,
    *,
    pins: Collection[str],
    allowed_alpn: Collection[str | None],
) -> bytes:
    """Post-handshake client checks done before any application byte: ALPN and optional leaf pin.

    Returns the raw SHA-256 of the server leaf (channel-binding data)."""
    if ssl_object is None:
        raise ConnectionError("TLS session information unavailable")
    alpn = ssl_object.selected_alpn_protocol()
    if alpn not in allowed_alpn:
        raise ConnectionError(f"unexpected ALPN {alpn!r}")
    der = ssl_object.getpeercert(binary_form=True)
    if not der:
        raise ConnectionError("server presented no certificate")
    fp = cert_der_sha256(der)
    if pins and fp.hex() not in {p.lower() for p in pins}:
        raise ConnectionError("server certificate fingerprint not pinned")
    return fp
