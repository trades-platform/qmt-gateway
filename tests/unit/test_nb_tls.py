"""TLS material holder: context parameters, fingerprints, key permissions, snapshot-consistent and serialized
reloads (design D5; T-NB-TLS-01..05, 22, 23).

All handshakes are in-memory (``ssl.MemoryBIO``) against the published snapshot context, so the certificate a new
connection actually sees is compared with the snapshot fingerprint without sockets.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import ssl
import stat
import sys
import threading
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport import tls as tls_mod
from qmt_gateway.transport.tls import (
    CAPTURE_RETRIES,
    FileSig,
    TlsClientSettings,
    TlsContextHolder,
    TlsMaterialError,
    TlsServerSettings,
    build_client_context,
    build_server_context,
    check_key_permissions,
    first_pem_cert_der,
    pem_cert_sha256,
    verify_server_peer,
)
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import wait_until

ALPN = ("qgw-nb/1",)


# ---------------------------------------------------------------------------------------------- helpers


def _install(src: Path | bytes, dst: Path, mode: int = 0o600) -> Path:
    """Atomically (``os.replace``) put ``src`` content at ``dst`` with ``mode`` (always a new inode)."""
    data = src if isinstance(src, bytes) else src.read_bytes()
    tmp = dst.with_name(dst.name + ".new")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    if sys.platform != "win32":
        os.chmod(tmp, mode)
    os.replace(tmp, dst)
    return dst


def _pair(tmp_path: Path, cert_src: Path, key_src: Path) -> tuple[Path, Path]:
    return _install(cert_src, tmp_path / "server.crt", 0o644), _install(key_src, tmp_path / "server.key")


def _fp(path: Path) -> bytes:
    return hashlib.sha256(first_pem_cert_der(path.read_bytes())).digest()


def _handshake(
    server_ctx: ssl.SSLContext, client_ctx: ssl.SSLContext, hostname: str = "127.0.0.1"
) -> tuple[ssl.SSLObject, ssl.SSLObject]:
    """In-memory handshake + one byte each way (so post-handshake tickets / client-cert alerts are processed)."""
    c_in, c_out, s_in, s_out = ssl.MemoryBIO(), ssl.MemoryBIO(), ssl.MemoryBIO(), ssl.MemoryBIO()
    cli = client_ctx.wrap_bio(c_in, c_out, server_hostname=hostname)
    srv = server_ctx.wrap_bio(s_in, s_out, server_side=True)
    done_c = done_s = False
    for _ in range(20):
        if not done_c:
            try:
                cli.do_handshake()
                done_c = True
            except ssl.SSLWantReadError:
                pass
        s_in.write(c_out.read())
        if not done_s:
            try:
                srv.do_handshake()
                done_s = True
            except ssl.SSLWantReadError:
                pass
        c_in.write(s_out.read())
        if done_c and done_s:
            cli.write(b"c")
            s_in.write(c_out.read())
            assert srv.read(1) == b"c"
            srv.write(b"s")
            c_in.write(s_out.read())
            assert cli.read(1) == b"s"
            return cli, srv
    raise AssertionError("handshake did not converge")


def _served_fp(snap_ctx: ssl.SSLContext, pki: PkiMaterial) -> bytes:
    cli, _srv = _handshake(snap_ctx, pki.client_context())
    der = cli.getpeercert(binary_form=True)
    assert der
    return hashlib.sha256(der).digest()


class _Alerts:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str, dict[str, Any]]] = []

    def __call__(self, code: str, level: str, message: str, data: dict[str, Any]) -> None:
        self.calls.append((code, level, message, data))


class _BlockingHook:
    """Builder-thread hook: the next call after ``arm()`` blocks until ``release`` (bounded wait)."""

    def __init__(self, holder: TlsContextHolder) -> None:
        self.holder = holder
        self.entered = threading.Event()
        self.release = threading.Event()
        self.armed = False
        self.active_at_entry: list[int] = []

    def arm(self) -> None:
        self.entered.clear()
        self.release.clear()
        self.armed = True

    def __call__(self, *_: object) -> None:
        self.active_at_entry.append(self.holder.active_builds)
        if self.armed:
            self.armed = False
            self.entered.set()
            self.release.wait(10)


async def _drain_worker(holder: TlsContextHolder) -> None:
    worker = holder._worker
    if worker is not None:
        await asyncio.wait_for(worker, 10)


# ---------------------------------------------------------------------------------------------- tests


async def test_nb_tls_01_context_parameters_and_no_session_tickets(pki: PkiMaterial) -> None:
    cert, key = str(pki.server_a_cert), str(pki.server_a_key)
    required_bits = ssl.OP_NO_COMPRESSION | ssl.OP_NO_RENEGOTIATION | ssl.OP_CIPHER_SERVER_PREFERENCE

    # Default: TLS 1.3 minimum, hardened options, no tickets, ALPN qgw-nb/1, no client auth.
    holder = TlsContextHolder(TlsServerSettings(cert_file=cert, key_file=key), listener="nb-01")
    await holder.load_initial()
    ctx = holder.current().ctx
    assert ctx.protocol == ssl.PROTOCOL_TLS_SERVER
    assert ctx.minimum_version == ssl.TLSVersion.TLSv1_3
    assert ctx.options & required_bits == required_bits
    assert ctx.num_tickets == 0
    assert ctx.verify_mode == ssl.CERT_NONE
    cli, _ = _handshake(ctx, pki.client_context())
    assert cli.version() == "TLSv1.3"
    assert cli.selected_alpn_protocol() == "qgw-nb/1"
    assert cli.compression() is None
    assert not cli.session_reused and cli.session is not None and not cli.session.has_ticket
    with pytest.raises(ssl.SSLError):  # TLS 1.2-only client vs default listener
        _handshake(ctx, pki.client_context(max_version=ssl.TLSVersion.TLSv1_2))

    # client_auth → verify_mode; CRL → leaf revocation check.
    for mode, expected in (("none", ssl.CERT_NONE), ("optional", ssl.CERT_OPTIONAL), ("required", ssl.CERT_REQUIRED)):
        s = TlsServerSettings(
            cert_file=cert, key_file=key, client_auth=mode, client_ca_file=str(pki.ca_cert) if mode != "none" else ""
        )
        h = TlsContextHolder(s, listener=f"nb-01-{mode}")
        await h.load_initial()
        assert h.current().ctx.verify_mode == expected, mode
        assert not h.current().ctx.verify_flags & ssl.VERIFY_CRL_CHECK_LEAF
    h = TlsContextHolder(
        TlsServerSettings(
            cert_file=cert, key_file=key, client_auth="required", client_ca_file=str(pki.ca_cert), crl_file=str(pki.crl)
        )
    )
    await h.load_initial()
    assert h.current().ctx.verify_flags & ssl.VERIFY_CRL_CHECK_LEAF

    # TLS 1.2 opt-in: ECDHE + AEAD suites only, still no compression/renegotiation/tickets.
    h12 = TlsContextHolder(TlsServerSettings(cert_file=cert, key_file=key, min_version="TLSv1_2"))
    await h12.load_initial()
    ctx12 = h12.current().ctx
    assert ctx12.minimum_version == ssl.TLSVersion.TLSv1_2
    assert ctx12.options & required_bits == required_bits
    assert ctx12.num_tickets == 0
    tls12 = [c for c in ctx12.get_ciphers() if c["protocol"] == "TLSv1.2"]
    assert tls12 and all(c["kea"] == "kx-ecdhe" and c["aead"] for c in tls12), tls12
    cli12, _ = _handshake(ctx12, pki.client_context(max_version=ssl.TLSVersion.TLSv1_2))
    assert cli12.version() == "TLSv1.2"
    cipher = cli12.cipher()
    assert cipher is not None and cipher[0].startswith("ECDHE-") and ("GCM" in cipher[0] or "CHACHA20" in cipher[0])
    assert cli12.compression() is None
    assert cli12.session is not None and not cli12.session.has_ticket
    cli13, _ = _handshake(ctx12, pki.client_context())
    assert cli13.version() == "TLSv1.3" and cli13.session is not None and not cli13.session.has_ticket

    # Invalid server parameters are sanitized failures.
    for bad, category in (
        (TlsServerSettings(cert_file=cert, key_file=key, min_version="TLSv1_1"), "invalid_min_version"),
        (TlsServerSettings(cert_file=cert, key_file=key, client_auth="maybe"), "invalid_client_auth"),
    ):
        with pytest.raises(TlsMaterialError) as ei:
            build_server_context(bad, ALPN, cert=cert, key=key, ca=None, crl=None)
        assert ei.value.category == category
    for bad, category in (
        (TlsServerSettings(cert_file=cert, key_file=key, client_auth="required"), "client_ca_missing"),
        (TlsServerSettings(cert_file=cert, key_file=key, crl_file=str(pki.crl)), "crl_requires_client_auth"),
    ):
        with pytest.raises(ConfigError, match=category):
            await TlsContextHolder(bad).load_initial()

    # Client context: always CERT_REQUIRED + hostname check; ca_file replaces the trust store; TLS 1.3 default.
    cctx = build_client_context(TlsClientSettings(ca_file=str(pki.ca_cert)), alpn=ALPN)
    assert cctx.protocol == ssl.PROTOCOL_TLS_CLIENT
    assert cctx.verify_mode == ssl.CERT_REQUIRED and cctx.check_hostname is True
    assert cctx.minimum_version == ssl.TLSVersion.TLSv1_3
    assert cctx.options & ssl.OP_NO_COMPRESSION
    assert cctx.cert_store_stats()["x509_ca"] == 1
    cli, _ = _handshake(ctx, cctx)
    assert cli.selected_alpn_protocol() == "qgw-nb/1"
    with pytest.raises(ssl.SSLCertVerificationError):  # hostname check cannot be bypassed
        _handshake(ctx, cctx, hostname="not-the-server.example")
    rogue = build_client_context(TlsClientSettings(ca_file=str(pki.rogue_ca_cert)), alpn=ALPN)
    with pytest.raises(ssl.SSLCertVerificationError):
        _handshake(ctx, rogue)
    sys_ctx = build_client_context(None, alpn=ALPN)
    assert sys_ctx.verify_mode == ssl.CERT_REQUIRED and sys_ctx.check_hostname is True
    assert sys_ctx.minimum_version == ssl.TLSVersion.TLSv1_3
    c12 = build_client_context(TlsClientSettings(ca_file=str(pki.ca_cert), min_version="TLSv1_2"), alpn=ALPN)
    assert c12.minimum_version == ssl.TLSVersion.TLSv1_2 and c12.verify_mode == ssl.CERT_REQUIRED
    c12_suites = [c for c in c12.get_ciphers() if c["protocol"] == "TLSv1.2"]
    assert c12_suites and all(c["kea"] == "kx-ecdhe" and c["aead"] for c in c12_suites)
    with pytest.raises(ConfigError):
        build_client_context(TlsClientSettings(min_version="TLSv1_1"), alpn=ALPN)


async def test_nb_tls_02_fingerprint_is_sha256_of_leaf_der(pki: PkiMaterial, tmp_path: Path) -> None:
    expected_hex = pki.fingerprint(pki.server_a_cert)
    holder = TlsContextHolder(TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key)))
    await holder.load_initial()
    snap = holder.current()
    assert isinstance(snap.cert_sha256, bytes) and len(snap.cert_sha256) == 32
    assert snap.cert_sha256 == bytes.fromhex(expected_hex)
    assert snap.fingerprint_hex == expected_hex
    der = ssl.PEM_cert_to_DER_cert(pki.server_a_cert.read_text())
    assert snap.cert_sha256 == hashlib.sha256(der).digest() == pem_cert_sha256(pki.server_a_cert.read_bytes())

    # The certificate a client actually receives hashes to the snapshot fingerprint (raw-digest form for binding).
    cli, _ = _handshake(snap.ctx, build_client_context(TlsClientSettings(ca_file=str(pki.ca_cert)), alpn=ALPN))
    assert hashlib.sha256(cli.getpeercert(binary_form=True) or b"").digest() == snap.cert_sha256
    assert verify_server_peer(cli, pins=(expected_hex.upper(),), allowed_alpn=ALPN) == snap.cert_sha256

    # Chain file (leaf + CA): the fingerprint is the leaf's, never the CA's.
    chain = tmp_path / "chain.pem"
    chain.write_bytes(pki.server_b_cert.read_bytes() + pki.ca_cert.read_bytes())
    hb = TlsContextHolder(TlsServerSettings(cert_file=str(chain), key_file=str(pki.server_b_key)))
    await hb.load_initial()
    assert hb.current().fingerprint_hex == pki.fingerprint(pki.server_b_cert) != pki.fingerprint(pki.ca_cert)
    assert _served_fp(hb.current().ctx, pki) == hb.current().cert_sha256

    pem_box = b"-----BEGIN CERTIFICATE-----\n%s\n-----END CERTIFICATE-----\n"
    for blob, category in (
        (b"no certificate here", "no_pem_certificate"),
        (pem_box % b"!!!", "invalid_pem_certificate"),  # non-base64 body is not silently dropped
        (pem_box % b"MIIB\xff", "invalid_pem_certificate"),
        (pem_box % b"QUJD", "invalid_pem_certificate"),  # valid base64, not a DER SEQUENCE
        (pem_box % b"", "invalid_pem_certificate"),
    ):
        with pytest.raises(TlsMaterialError) as ei:
            pem_cert_sha256(blob)
        assert ei.value.category == category
    garbage = tmp_path / "garbage.crt"
    garbage.write_bytes(b"not a pem")
    with pytest.raises(ConfigError, match="no_pem_certificate"):
        await TlsContextHolder(TlsServerSettings(cert_file=str(garbage), key_file=str(pki.server_a_key))).load_initial()


async def test_nb_tls_03_private_key_permissions(pki: PkiMaterial, tmp_path: Path) -> None:
    def sig(mode: int, uid: int) -> FileSig:
        return FileSig(dev=1, ino=1, mtime_ns=0, size=1, uid=uid, mode=stat.S_IFREG | mode)

    if sys.platform == "win32":
        # Windows: no POSIX mode/owner check at all.
        check_key_permissions(sig(0o666, 12345))
        holder = TlsContextHolder(
            TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key_0644))
        )
        await holder.load_initial()
        assert holder.tls_gen == 1
        return

    euid = os.geteuid()
    other = euid + 1 if euid + 1 != 0 else euid + 2
    for mode in (0o600, 0o640, 0o400, 0o440):
        check_key_permissions(sig(mode, euid))
        check_key_permissions(sig(mode, 0))
    for mode in (0o644, 0o604, 0o660, 0o650, 0o641, 0o602, 0o666):
        with pytest.raises(TlsMaterialError) as ei:
            check_key_permissions(sig(mode, euid))
        assert ei.value.category == "key_permissions", oct(mode)
    with pytest.raises(TlsMaterialError):
        check_key_permissions(sig(0o600, other))

    # Startup: 0644 → sanitized ConfigError (no key bytes in the message).
    bad = TlsContextHolder(TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key_0644)))
    with pytest.raises(ConfigError) as ce:
        await bad.load_initial()
    assert "key_permissions" in str(ce.value) and "PRIVATE KEY" not in str(ce.value)
    with pytest.raises(RuntimeError):
        bad.current()

    # 0640 copy accepted.
    cert, key = _pair(tmp_path, pki.server_a_cert, pki.server_a_key)
    os.chmod(key, 0o640)
    alerts = _Alerts()
    holder = TlsContextHolder(TlsServerSettings(cert_file=str(cert), key_file=str(key)), listener="nb-03")
    holder.alert_fn = alerts
    await holder.load_initial()
    snap = holder.current()
    assert snap.tls_gen == 1

    # Reload with a widened key mode fails as TLS_RELOAD_FAILED and keeps the old snapshot.
    os.chmod(key, 0o644)
    assert await holder.reload() is False
    assert holder.last_error == "key_permissions"
    assert holder.current() is snap and holder.tls_gen == 1
    assert [(c[0], c[1], c[3]["error"]) for c in alerts.calls] == [("TLS_RELOAD_FAILED", "ERROR", "key_permissions")]
    os.chmod(key, 0o600)
    assert await holder.reload() is True
    assert holder.tls_gen == 2 and holder.last_error is None
    holder.stop()


async def test_nb_tls_04_reload_failure_keeps_snapshot_and_rate_limits_alert(
    pki: PkiMaterial, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("ERROR", logger="qmt_gateway.transport.tls")
    clock = FakeClock()
    alerts = _Alerts()
    cert, key = _pair(tmp_path, pki.server_a_cert, pki.server_a_key)
    holder = TlsContextHolder(TlsServerSettings(cert_file=str(cert), key_file=str(key)), listener="nb-04", clock=clock)
    holder.alert_fn = alerts
    await holder.load_initial()
    snap = holder.current()
    fp_a = _fp(pki.server_a_cert)

    _install(pki.mismatched_key, key)  # certificate and key no longer match
    assert holder.files_changed()
    assert await holder.reload() is False
    mismatch = holder.last_error
    assert mismatch is not None and mismatch.startswith("ssl:")
    assert holder.current() is snap and holder.tls_gen == 1 and snap.cert_sha256 == fp_a
    assert _served_fp(holder.current().ctx, pki) == fp_a  # old certificate keeps serving new connections
    assert len(alerts.calls) == 1
    code, level, message, data = alerts.calls[0]
    assert (code, level) == ("TLS_RELOAD_FAILED", "ERROR")
    assert data == {"listener": "nb-04", "kind": "tls", "error": mismatch}

    clock.advance(30.0)  # same category within 60 s → no second alert
    assert await holder.reload() is False
    assert holder.last_error == mismatch and len(alerts.calls) == 1
    assert holder.current() is snap

    os.unlink(cert)  # a different category is not suppressed by the first one's window
    assert await holder.reload() is False
    assert holder.last_error == "file_missing" and len(alerts.calls) == 2
    assert alerts.calls[1][3]["error"] == "file_missing"
    _install(pki.server_a_cert, cert, 0o644)

    clock.advance(29.0)
    assert await holder.reload() is False and len(alerts.calls) == 2
    clock.advance(1.0)  # exactly 60 s since the first mismatch alert → alerted again
    assert await holder.reload() is False
    assert len(alerts.calls) == 3 and alerts.calls[2][3]["error"] == mismatch
    assert holder.current() is snap and holder.tls_gen == 1

    # Alert payloads and logs are sanitized (no key material).
    text = caplog.text + "".join(c[2] for c in alerts.calls)
    assert "PRIVATE KEY" not in text and "BEGIN" not in text
    assert sum("reload failed" in r.getMessage() for r in caplog.records) == 3

    _install(pki.server_a_key, key)
    assert await holder.reload() is True
    assert holder.tls_gen == 2 and holder.last_error is None and holder.current() is not snap
    assert len(alerts.calls) == 3
    holder.stop()
    assert await holder.reload() is False


async def test_nb_tls_05_replacement_during_build_is_detected(pki: PkiMaterial, tmp_path: Path) -> None:
    cert, key = _pair(tmp_path, pki.server_a_cert, pki.server_a_key)
    holder = TlsContextHolder(TlsServerSettings(cert_file=str(cert), key_file=str(key)), listener="nb-05")
    await holder.load_initial()
    fp_a, fp_b = _fp(pki.server_a_cert), _fp(pki.server_b_cert)
    assert holder.current().cert_sha256 == fp_a and not holder.files_changed()

    # Cert+key swapped to B (atomically) right after the bytes were read → stat mismatch → retry captures B.
    attempts: list[int] = []

    def swap_once(attempt: int) -> None:
        attempts.append(attempt)
        if attempt == 0:
            _install(pki.server_b_cert, cert, 0o644)
            _install(pki.server_b_key, key)

    holder.after_capture_hook = swap_once
    assert await holder.reload() is True
    assert attempts == [0, 1]
    snap = holder.current()
    assert snap.tls_gen == 2 and snap.cert_sha256 == fp_b
    assert _served_fp(snap.ctx, pki) == snap.cert_sha256
    assert not holder.files_changed()

    # Only the certificate changes mid-capture: the retry sees cert A + key B → build fails, nothing mixed published.
    attempts.clear()

    def swap_cert_only(attempt: int) -> None:
        attempts.append(attempt)
        if attempt == 0:
            _install(pki.server_a_cert, cert, 0o644)

    holder.after_capture_hook = swap_cert_only
    assert await holder.reload() is False
    assert attempts == [0, 1]
    assert holder.last_error is not None and holder.last_error.startswith("ssl:")
    assert holder.current() is snap and holder.tls_gen == 2
    assert _served_fp(holder.current().ctx, pki) == fp_b

    # Material that never settles within the retry budget → "files_changing", old snapshot kept.
    attempts.clear()
    flip = [pki.server_b_cert, pki.server_a_cert]

    def always_changing(attempt: int) -> None:
        attempts.append(attempt)
        _install(flip[attempt % 2], cert, 0o644)

    holder.after_capture_hook = always_changing
    assert await holder.reload() is False
    assert attempts == list(range(CAPTURE_RETRIES + 1))
    assert holder.last_error == "files_changing"
    assert holder.current() is snap and holder.tls_gen == 2

    # Quiescent again: change detection reports the replaced file, and a plain reload publishes A + key A.
    holder.after_capture_hook = None
    _install(pki.server_a_key, key)
    assert holder.files_changed()
    assert await holder.reload() is True
    assert holder.current().cert_sha256 == fp_a and holder.tls_gen == 3
    assert _served_fp(holder.current().ctx, pki) == fp_a
    assert not holder.files_changed()
    holder.stop()


async def test_nb_tls_22_path_aba_loaded_bytes_equal_hashed_bytes(
    pki: PkiMaterial, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    staged: list[tuple[str, str, bytes, int, int]] = []
    orig_write = tls_mod._Staging.write

    def recording_write(self: Any, name: str, data: bytes) -> str:
        path = orig_write(self, name, data)
        staged.append(
            (self.dir, name, data, stat.S_IMODE(os.stat(path).st_mode), stat.S_IMODE(os.stat(self.dir).st_mode))
        )
        return path

    monkeypatch.setattr(tls_mod._Staging, "write", recording_write)
    fp_a, fp_b = _fp(pki.server_a_cert), _fp(pki.server_b_cert)
    cert, key = _pair(tmp_path, pki.server_b_cert, pki.server_b_key)
    holder = TlsContextHolder(TlsServerSettings(cert_file=str(cert), key_file=str(key)), listener="nb-22")
    await holder.load_initial()
    assert holder.current().cert_sha256 == fp_b

    # (1) Captured A; before OpenSSL loads, the path switches to B; it is switched back to A afterwards.
    _install(pki.server_a_cert, cert, 0o644)
    _install(pki.server_a_key, key)
    staged.clear()

    def switch_to_b() -> None:
        _install(pki.server_b_cert, cert, 0o644)
        _install(pki.server_b_key, key)

    holder.before_load_hook = switch_to_b
    assert await holder.reload() is True
    holder.before_load_hook = None
    _install(pki.server_a_cert, cert, 0o644)
    _install(pki.server_a_key, key)
    snap = holder.current()
    assert snap.cert_sha256 == fp_a and snap.tls_gen == 2
    staged_cert = [data for _d, name, data, _m, _dm in staged if name == "cert.pem"]
    assert len(staged_cert) == 1 and pem_cert_sha256(staged_cert[0]) == snap.cert_sha256
    for directory, _name, _data, mode, dir_mode in staged:
        if sys.platform != "win32":
            assert mode == 0o600 and dir_mode == 0o700
        assert not os.path.exists(directory)  # staging removed after the build
    # The certificate a new connection actually sees is the hashed one (also via the production client checks).
    client_ctx = build_client_context(
        TlsClientSettings(ca_file=str(pki.ca_cert), pin_sha256=(snap.fingerprint_hex,)), alpn=ALPN
    )
    cli, _ = _handshake(snap.ctx, client_ctx)
    assert hashlib.sha256(cli.getpeercert(binary_form=True) or b"").digest() == snap.cert_sha256
    assert verify_server_peer(cli, pins=(snap.fingerprint_hex,), allowed_alpn=ALPN) == snap.cert_sha256

    # (2) ABA right after capture (A → B → A at the path, new inode): detected, retried, still consistent.
    attempts: list[int] = []

    def aba_after_capture(attempt: int) -> None:
        attempts.append(attempt)
        if attempt == 0:
            # POSIX: pin the original inode so the final A cannot reuse it. Windows needs no pin (NTFS file IDs
            # carry a reuse sequence number) and must not hold one: a handle without FILE_SHARE_DELETE fails the
            # os.replace of _install.
            keep = os.open(cert, os.O_RDONLY) if sys.platform != "win32" else None
            try:
                _install(pki.server_b_cert, cert, 0o644)
                _install(pki.server_a_cert, cert, 0o644)
            finally:
                if keep is not None:
                    os.close(keep)

    staged.clear()
    holder.after_capture_hook = aba_after_capture
    assert await holder.reload() is True
    assert attempts == [0, 1]
    snap2 = holder.current()
    assert snap2.tls_gen == 3 and snap2.cert_sha256 == fp_a
    staged_cert = [data for _d, name, data, _m, _dm in staged if name == "cert.pem"]
    assert len(staged_cert) == 1 and pem_cert_sha256(staged_cert[0]) == snap2.cert_sha256
    assert _served_fp(snap2.ctx, pki) == snap2.cert_sha256
    holder.stop()


async def test_nb_tls_23_serialized_reload_latest_generation_wins_and_stop_discards(
    pki: PkiMaterial, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fp_a, fp_b = _fp(pki.server_a_cert), _fp(pki.server_b_cert)
    cert, key = _pair(tmp_path, pki.server_a_cert, pki.server_a_key)
    alerts = _Alerts()
    holder = TlsContextHolder(
        TlsServerSettings(cert_file=str(cert), key_file=str(key), reload_timeout_s=5.0), listener="nb-23"
    )
    holder.alert_fn = alerts
    await holder.load_initial()
    snap0 = holder.current()
    published: list[bytes] = []
    orig_publish = holder._publish

    def recording_publish(result: tuple[ssl.SSLContext, bytes]) -> None:
        published.append(result[1])
        orig_publish(result)

    monkeypatch.setattr(holder, "_publish", recording_publish)
    hook = _BlockingHook(holder)
    holder.before_load_hook = hook  # runs after the bytes were captured and staged
    pending: list[asyncio.Task[bool]] = []
    try:
        # (1) Reload #1 captures A and blocks; material switches to B; reload #2 arrives while #1 is building.
        hook.arm()
        r1 = asyncio.create_task(holder.reload())
        pending.append(r1)
        await wait_until(hook.entered.is_set)
        _install(pki.server_b_cert, cert, 0o644)
        _install(pki.server_b_key, key)
        r2 = asyncio.create_task(holder.reload())
        pending.append(r2)
        for _ in range(20):
            await asyncio.sleep(0)
        assert holder.active_builds == 1 and holder.builds_started == 2  # initial + #1 only: #2 coalesced
        assert not r1.done() and not r2.done()
        hook.release.set()
        assert await asyncio.wait_for(r1, 10) is True
        assert await asyncio.wait_for(r2, 10) is True
        assert published == [fp_b]  # #1's (stale, A) result was never published
        assert holder.tls_gen == snap0.tls_gen + 1 and holder.current().cert_sha256 == fp_b
        assert _served_fp(holder.current().ctx, pki) == fp_b
        assert holder.builds_started == 3 and holder.max_concurrent_builds == 1
        await _drain_worker(holder)

        # (2) The earlier build outlives its timeout: no second thread starts while it is still running, its late
        # result is dropped, and the coalesced newer request publishes the latest material once.
        holder._timeout = 0.2
        snap1 = holder.current()
        hook.arm()
        r3 = asyncio.create_task(holder.reload())
        pending.append(r3)
        await wait_until(hook.entered.is_set)
        _install(pki.server_a_cert, cert, 0o644)
        _install(pki.server_a_key, key)
        assert await asyncio.wait_for(r3, 10) is False
        assert holder.last_error == "timeout" and alerts.calls[-1][3]["error"] == "timeout"
        r4 = asyncio.create_task(holder.reload())
        pending.append(r4)
        for _ in range(20):
            await asyncio.sleep(0)
        assert holder.active_builds == 1 and holder.builds_started == 4 and not r4.done()
        assert holder.current() is snap1
        holder._timeout = 5.0
        hook.release.set()
        assert await asyncio.wait_for(r4, 10) is True
        assert published == [fp_b, fp_a]
        assert holder.tls_gen == snap1.tls_gen + 1 and holder.current().cert_sha256 == fp_a
        assert holder.builds_started == 5 and holder.max_concurrent_builds == 1
        await _drain_worker(holder)

        # (3) stop() while a build is in flight: the waiter resolves False at once, the late result is discarded.
        snap2 = holder.current()
        _install(pki.server_b_cert, cert, 0o644)
        _install(pki.server_b_key, key)
        hook.arm()
        r5 = asyncio.create_task(holder.reload())
        pending.append(r5)
        await wait_until(hook.entered.is_set)
        holder.stop()
        assert await asyncio.wait_for(r5, 1) is False
        assert await holder.reload() is False
        hook.release.set()
        await _drain_worker(holder)
        assert holder.builds_started == 6
        assert published == [fp_b, fp_a]
        assert holder.current() is snap2 and holder.tls_gen == snap1.tls_gen + 1
        assert holder.active_builds == 0 and holder.max_concurrent_builds == 1
        assert all(n == 1 for n in hook.active_at_entry)
    finally:
        hook.release.set()
        holder.stop()
        await _drain_worker(holder)
        for t in pending:
            if not t.done():
                t.cancel()


# ---------------------------------------------------------------------------------------------- T-NB-TLS-35


def _pad_to(data: bytes, size: int) -> bytes:
    """Prefix an explanatory text line (ignored before the first PEM block) so ``data`` is exactly ``size`` bytes."""
    gap = size - len(data)
    assert gap >= 2, (gap, size)
    return b"#" + b"-" * (gap - 2) + b"\n" + data


def _pem(*certs: Any) -> bytes:
    from cryptography.hazmat.primitives import serialization

    return b"".join(c.public_bytes(serialization.Encoding.PEM) for c in certs)


def _cert_for_key(pki: PkiMaterial, key_path: Path, cn: str) -> bytes:
    """Another server certificate (same CA, same SAN) for an existing private key."""
    import datetime

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    ca_cert, ca_key = pki._ca
    key = serialization.load_pem_private_key(key_path.read_bytes(), password=None)
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)]))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())  # type: ignore[arg-type]
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(__import__("ipaddress").ip_address("127.0.0.1"))]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    return _pem(cert)


def _accepts(ctx: ssl.SSLContext, pki: PkiMaterial, client: tuple[Path, Path]) -> bool:
    """Real mTLS handshake against ``ctx`` with the given client certificate (False = refused)."""
    try:
        _handshake(ctx, pki.client_context(cert=client[0], key=client[1]))
    except ssl.SSLError:
        return False
    return True


async def _tls35_windows(pki: PkiMaterial, tmp_path: Path) -> None:
    """⑨ Windows: CRLF PEM material is captured in binary (length == file size) and published at the first
    attempt; the snapshot fingerprint is that of the captured certificate."""
    d = tmp_path / "crlf"
    d.mkdir()
    cert = d / "server.crt"
    key = d / "server.key"
    cert.write_bytes(pki.server_a_cert.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
    key.write_bytes(pki.server_a_key.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
    holder = TlsContextHolder(TlsServerSettings(cert_file=str(cert), key_file=str(key)), listener="nb-35w")
    attempts: list[int] = []
    holder.after_capture_hook = attempts.append
    await holder.load_initial()
    assert attempts == [0] and holder.current().cert_sha256 == _fp(pki.server_a_cert)
    assert await holder.reload() is True and attempts == [0, 0]
    assert _served_fp(holder.current().ctx, pki) == _fp(pki.server_a_cert)
    holder.stop()


if sys.platform != "win32":

    class _Tls35:
        """Versioned PKI under ``root/pki``: ``versions/A`` and ``versions/B`` (each file of B has the size and the
        mtime of its A counterpart), ``current -> versions/A``; every material is configured as
        ``…/pki/current/<name>`` (one ``raw_parent`` string). A's CA bundle (two certificates) trusts ``caA`` only
        and its CRL revokes ``cR``; B's bundle trusts ``caB`` and ``caA`` and revokes nothing — ``cB`` (issued by
        ``caB`` only) and ``cR`` succeed under any B CA/CRL and fail under A's."""

        NAMES = ("server.crt", "server.key", "ca.pem", "crl.pem")

        def __init__(self, pki: PkiMaterial, root: Path) -> None:
            from cryptography.hazmat.primitives import serialization

            from tests.helpers.pki import issue, make_ca, make_crl, write_cert, write_key

            self.pki = pki
            ca_a, ca_a_key = make_ca("tls35-ca-A")
            ca_b, ca_b_key = make_ca("tls35-ca-B")
            other, _ = make_ca("tls35-ca-other")
            clients = root / "clients"
            clients.mkdir(parents=True)

            def client(ca: Any, key: Any, cn: str) -> tuple[Path, Path]:
                c, k = issue(ca, key, cn, server=False)
                return write_cert(clients / f"{cn}.crt", c), write_key(clients / f"{cn}.key", k)

            self.c_a = client(ca_a, ca_a_key, "tls35-cA")
            self.c_r = client(ca_a, ca_a_key, "tls35-cR")
            self.c_b = client(ca_b, ca_b_key, "tls35-cB")
            revoked = __import__("cryptography").x509.load_pem_x509_certificate(self.c_r[0].read_bytes())

            def crl(ca: Any, key: Any, rev: list[Any]) -> bytes:
                return make_crl(ca, key, rev).public_bytes(serialization.Encoding.PEM)

            self.alt_cert_raw = _cert_for_key(pki, pki.server_a_key, "tls35-server-a2")
            a = {
                "server.crt": pki.server_a_cert.read_bytes(),
                "server.key": pki.server_a_key.read_bytes(),
                "ca.pem": _pem(ca_a, other),
                "crl.pem": crl(ca_a, ca_a_key, [revoked]),
            }
            b = {
                "server.crt": pki.server_b_cert.read_bytes(),
                "server.key": pki.server_b_key.read_bytes(),
                "ca.pem": _pem(ca_b, ca_a),
                "crl.pem": crl(ca_b, ca_b_key, []) + crl(ca_a, ca_a_key, []),
            }
            size = {n: max(len(a[n]), len(b[n])) + 2 for n in self.NAMES}
            size["server.crt"] = max(size["server.crt"], len(self.alt_cert_raw) + 2)
            self.a = {n: _pad_to(a[n], size[n]) for n in self.NAMES}
            self.b = {n: _pad_to(b[n], size[n]) for n in self.NAMES}
            self.alt_cert = _pad_to(self.alt_cert_raw, size["server.crt"])
            self.pki_dir = root / "pki"
            for ver, data in (("A", self.a), ("B", self.b)):
                vdir = self.pki_dir / "versions" / ver
                vdir.mkdir(parents=True)
                for n in self.NAMES:
                    _install(data[n], vdir / n, 0o600 if n == "server.key" else 0o644)
            for n in self.NAMES:  # B looks like `cp -p` of A: same size and same mtime per file
                st = os.stat(self.vfile("A", n))
                os.utime(self.vfile("B", n), ns=(st.st_atime_ns, st.st_mtime_ns))
            self.current = self.pki_dir / "current"
            self.point("A")
            self.fp_a, self.fp_b = _fp(pki.server_a_cert), _fp(pki.server_b_cert)

        def vfile(self, ver: str, name: str) -> Path:
            return self.pki_dir / "versions" / ver / name

        def path(self, name: str, parent: str | None = None) -> str:
            return f"{parent or self.current}/{name}"

        def point(self, ver: str) -> None:
            """Atomically switch ``current`` to ``versions/<ver>`` (rename of a fresh symlink)."""
            tmp = self.pki_dir / "current.tmp"
            if tmp.is_symlink():
                tmp.unlink()
            os.symlink(f"versions/{ver}", tmp)
            os.replace(tmp, self.current)

        def settings(self, parents: tuple[str, ...] | None = None) -> TlsServerSettings:
            ps = parents or (str(self.current),) * 4
            return TlsServerSettings(
                cert_file=self.path("server.crt", ps[0]),
                key_file=self.path("server.key", ps[1]),
                client_auth="required",
                client_ca_file=self.path("ca.pem", ps[2]),
                crl_file=self.path("crl.pem", ps[3]),
            )

        def served(self, ctx: ssl.SSLContext) -> bytes:
            """Fingerprint of the certificate a new mTLS connection (``cA`` is trusted by A and B) is served."""
            cli, _srv = _handshake(ctx, self.pki.client_context(cert=self.c_a[0], key=self.c_a[1]))
            return hashlib.sha256(cli.getpeercert(binary_form=True) or b"").digest()

        def all_a(self, snap: Any) -> bool:
            ctx = snap.ctx
            return (
                snap.cert_sha256 == self.fp_a
                and self.served(ctx) == self.fp_a
                and _accepts(ctx, self.pki, self.c_a)
                and not _accepts(ctx, self.pki, self.c_b)
                and not _accepts(ctx, self.pki, self.c_r)
            )

        def all_b(self, snap: Any) -> bool:
            ctx = snap.ctx
            return (
                snap.cert_sha256 == self.fp_b
                and self.served(ctx) == self.fp_b
                and _accepts(ctx, self.pki, self.c_b)
                and _accepts(ctx, self.pki, self.c_r)
            )

    def _once(fn: Any, when: Any = None) -> Any:
        """``fn(*args)`` the first time ``when(*args)`` holds (always, without ``when``); never again."""
        done: list[bool] = []

        def wrapper(*args: Any) -> None:
            if not done and (when is None or when(*args)):
                done.append(True)
                fn(*args)

        return wrapper

    async def _tls35_posix(pki: PkiMaterial, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        m = _Tls35(pki, tmp_path)
        holder = TlsContextHolder(m.settings(), listener="nb-35")
        alerts = _Alerts()
        holder.alert_fn = alerts
        attempts: list[int] = []
        await holder.load_initial()
        assert m.all_a(holder.current()) and not holder.files_changed()
        key_path, cert_path = m.path("server.key"), m.path("server.crt")

        # ① hook 1 after cert+key of A were opened switches current to B (CA/CRL are opened and read while it
        #    points to B); hook 2 after every read, before the verification, switches back to A -> complete A. A
        #    per-path capture would have mixed A's certificate/key with B's CA/CRL (cB and cR accepted).
        def after_key(event: str, path: str) -> bool:
            return event == "after_open" and path == key_path

        def to_b(*_args: Any) -> None:
            m.point("B")

        holder.capture_event_hook = _once(to_b, after_key)
        holder.after_capture_hook = _once(lambda _attempt: m.point("A"))
        assert await holder.reload() is True
        assert holder.current().tls_gen == 2 and m.all_a(holder.current())

        # ② hook 1 switches to B and keeps it: the anchor re-check fails, one whole-set retry publishes complete B.
        holder.capture_event_hook = _once(to_b, after_key)
        holder.after_capture_hook = attempts.append
        assert await holder.reload() is True
        assert attempts == [0, 1] and m.all_b(holder.current())
        holder.capture_event_hook = None
        holder.after_capture_hook = None

        # ⑥ current A -> B where B has the same sizes and mtimes as A (cp -p): the identity baseline sees it.
        m.point("A")
        assert holder.files_changed()
        assert await holder.reload() is True and m.all_a(holder.current()) and not holder.files_changed()
        m.point("B")
        assert holder.files_changed()
        assert await holder.reload() is True and m.all_b(holder.current()) and not holder.files_changed()
        m.point("A")
        assert await holder.reload() is True and m.all_a(holder.current())

        # ⑧ hook 3 after the verification passed (staging / OpenSSL load) switches to B: this build publishes the
        #    verified A bytes; the next change detection finds B and publishes complete B.
        holder.before_load_hook = _once(lambda: m.point("B"))
        assert await holder.reload() is True and m.all_a(holder.current())
        holder.before_load_hook = None
        assert holder.files_changed()
        assert await holder.reload() is True and m.all_b(holder.current())
        m.point("A")
        assert await holder.reload() is True and m.all_a(holder.current())

        # ⑦ one raw_parent string for all four materials: exactly one O_DIRECTORY open and one post-read os.stat
        #    of that string per build; equal spellings of the parent (…/current and …/./current) are each opened
        #    and re-checked on their own, never merged by inode.
        def probe(watch: tuple[str, ...]) -> tuple[list[str], list[str]]:
            opened: list[str] = []
            statted: list[str] = []
            real_open, real_stat = os.open, os.stat

            def spy_open(path: Any, flags: int, *a: Any, **kw: Any) -> int:
                if isinstance(path, str) and path in watch and flags & os.O_DIRECTORY:
                    opened.append(path)
                return real_open(path, flags, *a, **kw)

            def spy_stat(path: Any, *a: Any, **kw: Any) -> Any:
                if isinstance(path, str) and path in watch:
                    statted.append(path)
                return real_stat(path, *a, **kw)

            monkeypatch.setattr(os, "open", spy_open)
            monkeypatch.setattr(os, "stat", spy_stat)
            return opened, statted

        parent = str(m.current)
        opened, statted = probe((parent,))
        assert await holder.reload() is True
        monkeypatch.undo()
        assert opened == [parent] and statted == [parent] and m.all_a(holder.current())

        dotted = f"{m.pki_dir}/./current"
        alias = TlsContextHolder(m.settings((parent, dotted, parent, dotted)), listener="nb-35-alias")
        opened, statted = probe((parent, dotted))
        await alias.load_initial()
        monkeypatch.undo()
        assert sorted(opened) == sorted([parent, dotted]) and sorted(statted) == sorted([parent, dotted])
        assert m.all_a(alias.current())
        alias.stop()

        #    `..` after a symlink is resolved by the kernel, never lexically: …/current/../client-ca.pem is
        #    …/versions/client-ca.pem (caA) even though …/pki/client-ca.pem (caB) exists; polling stays quiet.
        _install(m.a["ca.pem"], m.pki_dir / "versions" / "client-ca.pem", 0o644)
        _install(m.b["ca.pem"].replace(_pem_block(m.b["ca.pem"], 1), b""), m.pki_dir / "client-ca.pem", 0o644)
        dd = TlsContextHolder(
            TlsServerSettings(
                cert_file=m.path("server.crt"),
                key_file=m.path("server.key"),
                client_auth="required",
                client_ca_file=f"{m.current}/../client-ca.pem",
            ),
            listener="nb-35-dotdot",
        )
        await dd.load_initial()
        for _ in range(2):
            ctx = dd.current().ctx
            assert _accepts(ctx, pki, m.c_a) and not _accepts(ctx, pki, m.c_b)
            assert not dd.files_changed()
            assert await dd.reload() is True
        dd.stop()
        #    Invalid spellings: refused by the configuration and (defensively) by the capture itself.
        from qmt_gateway.config import load_config_text
        from tests.helpers.nb_harness import config_yaml

        for bad_key in (f"{m.current}/", f"{m.current}/..", f"{m.current}/.", f"{m.pki_dir}/versions/A/.."):
            tls_cfg = {"cert_file": m.path("server.crt"), "key_file": bad_key}
            text = config_yaml(
                tmp_path / "cfg.db",
                listeners=[{"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls_cfg}],
            )
            with pytest.raises(ConfigError, match="key_file"):
                load_config_text(text, env={})
            bad = TlsContextHolder(TlsServerSettings(cert_file=m.path("server.crt"), key_file=bad_key), listener="x")
            with pytest.raises(ConfigError, match="invalid_path"):
                await bad.load_initial()

        # ③ the certificate name is atomically replaced by another same-size certificate (same key) after its
        #    fd was opened: the verification fails, one whole-set retry; loaded bytes == hashed bytes.
        def swap_cert(*_args: Any) -> None:
            _install(m.alt_cert, m.vfile("A", "server.crt"), 0o644)

        attempts.clear()
        holder.capture_event_hook = _once(swap_cert, lambda e, p: e == "after_open" and p == cert_path)
        holder.after_capture_hook = attempts.append
        assert await holder.reload() is True
        holder.capture_event_hook = None
        holder.after_capture_hook = None
        fp_alt = hashlib.sha256(first_pem_cert_der(m.alt_cert)).digest()
        assert attempts == [0, 1] and holder.current().cert_sha256 == fp_alt
        assert m.served(holder.current().ctx) == fp_alt and fp_alt != m.fp_a
        _install(m.a["server.crt"], m.vfile("A", "server.crt"), 0o644)
        assert await holder.reload() is True and m.all_a(holder.current())

        # ④ key_file's final component is a symlink, or a FIFO: startup ConfigError; reload TLS_RELOAD_FAILED with
        #    the previous snapshot kept; a FIFO never blocks the builder thread.
        lc = tmp_path / "linkcase"
        lc.mkdir()
        _install(pki.server_a_cert, lc / "server.crt", 0o644)
        _install(pki.server_a_key, lc / "real.key")
        os.symlink("real.key", lc / "link.key")
        os.mkfifo(lc / "fifo.key", 0o600)
        for kf in ("link.key", "fifo.key"):
            h2 = TlsContextHolder(
                TlsServerSettings(cert_file=str(lc / "server.crt"), key_file=str(lc / kf)), listener="nb-35-lnk"
            )
            with pytest.raises(ConfigError, match="not_regular_file"):
                await asyncio.wait_for(h2.load_initial(), 5)
        snap = holder.current()
        key_a = m.vfile("A", "server.key")
        for kind in ("symlink", "fifo"):
            tmp_node = key_a.with_name("server.key.node")
            if kind == "symlink":
                os.symlink(str(lc / "real.key"), tmp_node)
            else:
                os.mkfifo(tmp_node, 0o600)
            os.replace(tmp_node, key_a)
            assert await asyncio.wait_for(holder.reload(), 5) is False
            assert holder.last_error == "not_regular_file" and holder.current() is snap
            _install(m.a["server.key"], key_a)
        assert [c[0] for c in alerts.calls] == ["TLS_RELOAD_FAILED"]  # one alert per category within 60 s
        assert await holder.reload() is True and m.all_a(holder.current())

        # ⑤ right before the key is opened its name is atomically replaced by the same bytes with mode 0644: the
        #    ownership/permission check uses the opened fd -> refused. A merged PEM (cert_file == key_file) with
        #    0644 is refused at startup and the file is opened exactly once.
        def loosen_key(*_args: Any) -> None:
            _install(m.a["server.key"], key_a, 0o644)

        snap = holder.current()
        holder.capture_event_hook = _once(loosen_key, lambda e, p: e == "before_open" and p == key_path)
        assert await holder.reload() is False
        holder.capture_event_hook = None
        assert holder.last_error == "key_permissions" and holder.current() is snap
        _install(m.a["server.key"], key_a)
        merged = tmp_path / "merged"
        merged.mkdir()
        for mode, ok in ((0o644, False), (0o600, True)):
            pem = _install(pki.server_a_cert.read_bytes() + pki.server_a_key.read_bytes(), merged / "both.pem", mode)
            h3 = TlsContextHolder(TlsServerSettings(cert_file=str(pem), key_file=str(pem)), listener="nb-35-pem")
            opens: list[str] = []
            h3.capture_event_hook = lambda e, p, opens=opens: opens.append(p) if e == "before_open" else None
            if ok:
                await h3.load_initial()
                assert h3.current().cert_sha256 == m.fp_a
                h3.stop()
            else:
                with pytest.raises(ConfigError, match="key_permissions"):
                    await h3.load_initial()
            assert opens == [str(pem)]
        holder.stop()


def _pem_block(data: bytes, index: int) -> bytes:
    """The ``index``-th PEM block of ``data`` (BEGIN line through END line and its newline)."""
    blocks = data.split(b"-----BEGIN ")
    body = blocks[index + 1]
    end = body.index(b"-----END ")
    end = body.index(b"\n", end) + 1
    return b"-----BEGIN " + body[:end]


async def test_nb_tls_35_anchored_capture_one_version_per_parent_string(
    pki: PkiMaterial, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-TLS-35: POSIX ①–⑧ (versioned PKI behind a ``current`` symlink, one ``raw_parent`` string): reads
    spanning a version switch-and-back publish complete A (distinguishable CA/CRL: ``cB``, ``cR`` refused); a
    switch that stays yields one retry and complete B; a certificate replaced after its fd was opened is retried;
    final-component symlink/FIFO keys fail without blocking; key permissions use the opened fd (merged PEM read
    once); same-size/same-mtime versions are detected; one O_DIRECTORY open and one re-check per parent string,
    aliases never merged, ``..`` resolved by the kernel, invalid spellings refused; a switch after the verification
    publishes the verified bytes and is picked up next. Windows ⑨: CRLF PEM captured in binary, no retry."""
    if sys.platform == "win32":
        await _tls35_windows(pki, tmp_path)
    else:
        await _tls35_posix(pki, tmp_path, monkeypatch)
