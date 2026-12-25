"""TLS material holder: context parameters, fingerprints, key permissions, snapshot-consistent and serialized
reloads (design D5; T-NB-TLS-01..05, 22, 23).

All handshakes are in-memory (``ssl.MemoryBIO``) against the published snapshot context, so the certificate a new
connection actually sees is compared with the snapshot fingerprint without sockets.
"""

from __future__ import annotations

import hashlib
import os
import ssl
import stat
import sys
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.errors import ConfigError
from qmt_gateway.transport.tls import (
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
