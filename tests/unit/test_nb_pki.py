"""Runtime test PKI self-check (T-NB-PKI-01)."""

from __future__ import annotations

import ssl
import stat
import sys
from pathlib import Path

import pytest

from tests.helpers.pki import PkiMaterial

REPO_ROOT = Path(__file__).resolve().parents[2]


def _handshake(server_ctx: ssl.SSLContext, client_ctx: ssl.SSLContext, hostname: str = "127.0.0.1") -> None:
    """In-memory TLS handshake (no sockets): raises ssl.SSLError on any verification failure."""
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
            # TLS 1.3: the server only sees client-certificate failures after the client's flight.
            cli.write(b"x")
            s_in.write(c_out.read())
            assert srv.read(1) == b"x"
            return
    raise AssertionError("handshake did not converge")


def test_nb_pki_01_runtime_pki_loads_verifies_and_revokes(pki: PkiMaterial) -> None:
    # Generated under pytest's tmp dir (never inside the repository tree).
    assert not pki.root.resolve().is_relative_to(REPO_ROOT)
    for key in (pki.server_a_key, pki.server_b_key, pki.client_ok_key, pki.client_revoked_key, pki.mismatched_key):
        if sys.platform != "win32":
            assert stat.S_IMODE(key.stat().st_mode) == 0o600
    if sys.platform != "win32":
        assert stat.S_IMODE(pki.server_a_key_0644.stat().st_mode) == 0o644

    srv = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    srv.load_cert_chain(str(pki.server_a_cert), str(pki.server_a_key))
    srv.verify_mode = ssl.CERT_REQUIRED
    srv.load_verify_locations(cafile=str(pki.ca_bundle))  # multi-certificate PEM bundle
    srv.load_verify_locations(cafile=str(pki.crl))  # PEM CRL by path
    srv.verify_flags |= ssl.VERIFY_CRL_CHECK_LEAF

    # Chain + SAN verification succeeds for 127.0.0.1, ::1 and localhost with an un-revoked client certificate.
    for host in ("127.0.0.1", "::1", "localhost"):
        _handshake(srv, pki.client_context(cert=pki.client_ok_cert, key=pki.client_ok_key, alpn=()), host)
    # CRL is effective: the revoked client certificate is rejected.
    with pytest.raises(ssl.SSLError):
        _handshake(srv, pki.client_context(cert=pki.client_revoked_cert, key=pki.client_revoked_key, alpn=()))
    # Rogue-CA server certificate is not trusted by clients of the test CA.
    rogue = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    rogue.load_cert_chain(str(pki.rogue_server_cert), str(pki.rogue_server_key))
    with pytest.raises(ssl.SSLError):
        _handshake(rogue, pki.client_context(alpn=()))
    # Mismatched key cannot be loaded with server certificate A.
    bad = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with pytest.raises(ssl.SSLError):
        bad.load_cert_chain(str(pki.server_a_cert), str(pki.mismatched_key))
    assert pki.fingerprint(pki.server_a_cert) != pki.fingerprint(pki.server_b_cert)
