"""Runtime test PKI (design D24): generated with ``cryptography`` inside ``tmp_path_factory``, never committed.

EC P-256 test CA, server certificates A and B (SAN ``127.0.0.1``, ``::1``, ``localhost``), client certificates
ok/revoked, a CRL revoking the latter, a mismatched private key, and a rogue CA with its own server certificate.
Private keys are ``0o600`` on POSIX; ``server_a_key_0644`` is a deliberately over-permissive copy for negative
tests. No ``openssl`` CLI is needed on Linux or Windows.
"""

from __future__ import annotations

import datetime
import hashlib
import ipaddress
import os
import ssl
import sys
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

_SERVER_SAN: tuple[x509.GeneralName, ...] = (
    x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
    x509.IPAddress(ipaddress.ip_address("::1")),
    x509.DNSName("localhost"),
)


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _name(cn: str) -> x509.Name:
    return x509.Name(
        [x509.NameAttribute(NameOID.COMMON_NAME, cn), x509.NameAttribute(NameOID.ORGANIZATION_NAME, "qgw-test")]
    )


def new_key() -> ec.EllipticCurvePrivateKey:
    return ec.generate_private_key(ec.SECP256R1())


def write_key(path: Path, key: ec.EllipticCurvePrivateKey, mode: int = 0o600) -> Path:
    data = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as fh:
        fh.write(data)
    if sys.platform != "win32":
        os.chmod(path, mode)
    return path


def write_cert(path: Path, *certs: x509.Certificate) -> Path:
    path.write_bytes(b"".join(c.public_bytes(serialization.Encoding.PEM) for c in certs))
    return path


def make_ca(cn: str) -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
    key = new_key()
    now = _now()
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(cn))
        .issuer_name(_name(cn))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )
    return cert, key


def issue(
    ca_cert: x509.Certificate,
    ca_key: ec.EllipticCurvePrivateKey,
    cn: str,
    *,
    server: bool,
    san: Sequence[x509.GeneralName] = _SERVER_SAN,
) -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
    key = new_key()
    now = _now()
    usage = ExtendedKeyUsageOID.SERVER_AUTH if server else ExtendedKeyUsageOID.CLIENT_AUTH
    builder = (
        x509.CertificateBuilder()
        .subject_name(_name(cn))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([usage]), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False)
    )
    if server:
        builder = builder.add_extension(x509.SubjectAlternativeName(list(san)), critical=False)
    return builder.sign(ca_key, hashes.SHA256()), key


def make_crl(
    ca_cert: x509.Certificate, ca_key: ec.EllipticCurvePrivateKey, revoked: Sequence[x509.Certificate]
) -> x509.CertificateRevocationList:
    now = _now()
    builder = (
        x509.CertificateRevocationListBuilder()
        .issuer_name(ca_cert.subject)
        .last_update(now - datetime.timedelta(minutes=5))
        .next_update(now + datetime.timedelta(days=7))
    )
    for cert in revoked:
        builder = builder.add_revoked_certificate(
            x509.RevokedCertificateBuilder()
            .serial_number(cert.serial_number)
            .revocation_date(now - datetime.timedelta(minutes=1))
            .build()
        )
    return builder.sign(ca_key, hashes.SHA256())


def cert_fingerprint(path: Path) -> str:
    """Lowercase hex SHA-256 of the first certificate's DER."""
    cert = x509.load_pem_x509_certificate(path.read_bytes())
    return hashlib.sha256(cert.public_bytes(serialization.Encoding.DER)).hexdigest()


@dataclass
class PkiMaterial:
    root: Path
    ca_cert: Path
    ca_bundle: Path  # PEM bundle: test CA + an unrelated second CA (multi-certificate CA file)
    server_a_cert: Path
    server_a_key: Path
    server_a_key_0644: Path
    server_b_cert: Path
    server_b_key: Path
    client_ok_cert: Path
    client_ok_key: Path
    client_revoked_cert: Path
    client_revoked_key: Path
    crl: Path  # revokes client_revoked
    crl_empty: Path
    mismatched_key: Path
    rogue_ca_cert: Path
    rogue_server_cert: Path
    rogue_server_key: Path
    _ca: tuple[x509.Certificate, ec.EllipticCurvePrivateKey]

    def fingerprint(self, cert_path: Path) -> str:
        return cert_fingerprint(cert_path)

    def write_crl(self, dest: Path, revoked: Sequence[Path] = ()) -> Path:
        certs = [x509.load_pem_x509_certificate(p.read_bytes()) for p in revoked]
        crl = make_crl(self._ca[0], self._ca[1], certs)
        dest.write_bytes(crl.public_bytes(serialization.Encoding.PEM))
        return dest

    def issue_client(self, dest_dir: Path, cn: str) -> tuple[Path, Path]:
        cert, key = issue(self._ca[0], self._ca[1], cn, server=False)
        return write_cert(dest_dir / f"{cn}.crt", cert), write_key(dest_dir / f"{cn}.key", key)

    def issue_server(self, dest_dir: Path, cn: str) -> tuple[Path, Path]:
        cert, key = issue(self._ca[0], self._ca[1], cn, server=True)
        return write_cert(dest_dir / f"{cn}.crt", cert), write_key(dest_dir / f"{cn}.key", key)

    def client_context(
        self,
        *,
        cert: Path | None = None,
        key: Path | None = None,
        alpn: Sequence[str] = ("qgw-nb/1",),
        max_version: ssl.TLSVersion | None = None,
        ca: Path | None = None,
    ) -> ssl.SSLContext:
        """Raw verifying client context for tests that bypass the transport client."""
        ctx = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=str(ca or self.ca_cert))
        if max_version is not None:
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.maximum_version = max_version
        if cert is not None:
            ctx.load_cert_chain(str(cert), str(key) if key is not None else None)
        if alpn:
            ctx.set_alpn_protocols(list(alpn))
        return ctx


def generate_pki(root: Path) -> PkiMaterial:
    root.mkdir(parents=True, exist_ok=True)
    ca_cert, ca_key = make_ca("qgw-test-ca")
    other_ca, _other_key = make_ca("qgw-test-ca-2")
    rogue_ca, rogue_key = make_ca("qgw-rogue-ca")
    sa_cert, sa_key = issue(ca_cert, ca_key, "qgw-server-a", server=True)
    sb_cert, sb_key = issue(ca_cert, ca_key, "qgw-server-b", server=True)
    c_ok, c_ok_key = issue(ca_cert, ca_key, "qgw-client-ok", server=False)
    c_rev, c_rev_key = issue(ca_cert, ca_key, "qgw-client-revoked", server=False)
    rs_cert, rs_key = issue(rogue_ca, rogue_key, "qgw-rogue-server", server=True)
    p = root
    (p / "crl.pem").write_bytes(make_crl(ca_cert, ca_key, [c_rev]).public_bytes(serialization.Encoding.PEM))
    (p / "crl_empty.pem").write_bytes(make_crl(ca_cert, ca_key, []).public_bytes(serialization.Encoding.PEM))
    return PkiMaterial(
        root=p,
        ca_cert=write_cert(p / "ca.crt", ca_cert),
        ca_bundle=write_cert(p / "ca_bundle.crt", other_ca, ca_cert),
        server_a_cert=write_cert(p / "server_a.crt", sa_cert),
        server_a_key=write_key(p / "server_a.key", sa_key),
        server_a_key_0644=write_key(p / "server_a_0644.key", sa_key, mode=0o644),
        server_b_cert=write_cert(p / "server_b.crt", sb_cert),
        server_b_key=write_key(p / "server_b.key", sb_key),
        client_ok_cert=write_cert(p / "client_ok.crt", c_ok),
        client_ok_key=write_key(p / "client_ok.key", c_ok_key),
        client_revoked_cert=write_cert(p / "client_revoked.crt", c_rev),
        client_revoked_key=write_key(p / "client_revoked.key", c_rev_key),
        crl=p / "crl.pem",
        crl_empty=p / "crl_empty.pem",
        mismatched_key=write_key(p / "mismatched.key", new_key()),
        rogue_ca_cert=write_cert(p / "rogue_ca.crt", rogue_ca),
        rogue_server_cert=write_cert(p / "rogue_server.crt", rs_cert),
        rogue_server_key=write_key(p / "rogue_server.key", rs_key),
        _ca=(ca_cert, ca_key),
    )


@pytest.fixture(scope="session")
def pki(tmp_path_factory: pytest.TempPathFactory) -> Iterator[PkiMaterial]:
    """Session-scoped runtime PKI (lives only under pytest's temporary directory)."""
    yield generate_pki(tmp_path_factory.mktemp("pki"))
