"""Northbound handshake transcripts and proofs (T-NB-AUTH-01, T-NB-AUTH-02, T-NB-AUTH-03, T-NB-AUTH-04,
T-NB-AUTH-05, T-NB-AUTH-06, T-NB-AUTH-07, T-NB-AUTH-08; design D9/D10)."""

from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass, field, replace
from typing import Any

import pytest

from qmt_gateway.constants import E_BAD_FRAME
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.errors import BadFrameError
import re
import stat
import subprocess
import sys
from pathlib import Path

SECRET = "unit-test-secret_0123456789abcdefABCDEF-_"
CB_A = hashlib.sha256(b"qgw-test-cert-A").digest()
CB_B = hashlib.sha256(b"qgw-test-cert-B").digest()


@dataclass(frozen=True)
class ClientInputs:
    proto: str = "qgw-nb/1"
    gateway_id: str = "qgw-1"
    server_nonce: bytes = bytes(range(32))
    server_codecs: tuple[str, ...] = ("msgpack", "json")
    auth: tuple[str, ...] = ("hmac-sha256",)
    cb_type: str = "qgw-cert-sha256"
    cb_data: bytes = CB_A
    client_nonce: bytes = bytes(range(32, 64))
    strategy_id: str = "alpha1"
    client_instance_id: str = "c2a9f0e1b3d4a5f6"
    accounts: tuple[str, ...] | None = ("htsc_stock_01", "htsc_credit_01")
    last_seq_map: dict[str, int] | None = field(default_factory=lambda: {"htsc_stock_01": 1203, "htsc_credit_01": -1})
    seq_epoch: str | None = "db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9"
    codecs: tuple[str, ...] = ("msgpack", "json")
    channel_mode: str | None = "multiplexed"
    max_frame_bytes: int | None = 33554432

    def t_c(self) -> bytes:
        params = nb_auth.params_string(
            accounts=self.accounts,
            last_seq_map=self.last_seq_map,
            seq_epoch=self.seq_epoch,
            codecs=self.codecs,
            channel_mode=self.channel_mode,
            max_frame_bytes=self.max_frame_bytes,
        )
        return nb_auth.client_transcript(
            proto=self.proto,
            gateway_id=self.gateway_id,
            server_nonce=self.server_nonce,
            server_codecs=self.server_codecs,
            auth=self.auth,
            cb_type=self.cb_type,
            cb_data=self.cb_data,
            client_nonce=self.client_nonce,
            strategy_id=self.strategy_id,
            client_instance_id=self.client_instance_id,
            params=params,
        )


@dataclass(frozen=True)
class ServerInputs:
    session_id: str = "s-9f1c2a7b0d3e4f56"
    codec: str = "msgpack"
    gateway_id: str = "qgw-1"
    seq_epoch: str = "db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9"
    accounts: tuple[str, ...] = ("htsc_credit_01", "htsc_stock_01")
    can_trade: bool = True
    observe_all: bool = False
    hb_interval_ms: int = 1000
    hb_timeout_ms: int = 10000
    max_frame_bytes: int = 1048576

    def t_s(self, t_c: bytes) -> bytes:
        return nb_auth.server_transcript(
            t_c=t_c,
            session_id=self.session_id,
            codec=self.codec,
            gateway_id=self.gateway_id,
            seq_epoch=self.seq_epoch,
            accounts=self.accounts,
            can_trade=self.can_trade,
            observe_all=self.observe_all,
            hb_interval_ms=self.hb_interval_ms,
            hb_timeout_ms=self.hb_timeout_ms,
            max_frame_bytes=self.max_frame_bytes,
        )


def _split_enc(data: bytes) -> list[bytes]:
    """Parse a sequence of enc() fields, treating the 2-byte version after the label as its own field."""
    out: list[bytes] = []
    pos = 0
    while pos < len(data):
        n = int.from_bytes(data[pos : pos + 2], "big")
        out.append(data[pos + 2 : pos + 2 + n])
        pos += 2 + n
        if len(out) == 1:
            out.append(data[pos : pos + 2])
            pos += 2
    assert pos == len(data)
    return out


def test_nb_auth_01_u16_and_enc_concatenation() -> None:
    """T-NB-AUTH-01: u16 is 2-byte big-endian, enc = u16(len) || bytes, transcripts are plain enc concatenations."""
    assert nb_auth.u16(0) == b"\x00\x00" and nb_auth.u16(1) == b"\x00\x01" and nb_auth.u16(65535) == b"\xff\xff"
    assert nb_auth.enc(b"") == b"\x00\x00"
    assert nb_auth.enc(b"ab") == b"\x00\x02ab"
    assert nb_auth.enc("账户") == b"\x00\x06" + "账户".encode()
    assert nb_auth.enc(b"x" * 300)[:2] == b"\x01\x2c"
    assert nb_auth.enc(b"x" * 65535)[:2] == b"\xff\xff"
    for bad in (-1, 65536):
        with pytest.raises(BadFrameError):
            nb_auth.u16(bad)
    with pytest.raises(BadFrameError):
        nb_auth.enc(b"x" * 65536)
    assert nb_auth.dec(0) == "0" and nb_auth.dec(-2) == "-2" and nb_auth.dec(2**63 - 1) == "9223372036854775807"
    with pytest.raises(BadFrameError):
        nb_auth.dec(True)

    ci = ClientInputs()
    t_c = ci.t_c()
    fields = _split_enc(t_c)
    params = fields[-1]
    assert fields == [
        b"qgw-nb/1 client",
        b"\x00\x01",
        b"qgw-nb/1",
        b"qgw-1",
        ci.server_nonce,
        b"msgpack,json",
        b"hmac-sha256",
        b"qgw-cert-sha256",
        CB_A,
        ci.client_nonce,
        b"alpha1",
        b"c2a9f0e1b3d4a5f6",
        params,
    ]
    t_s = ServerInputs().t_s(t_c)
    assert _split_enc(t_s) == [
        b"qgw-nb/1 server",
        b"\x00\x01",
        hashlib.sha256(t_c).digest(),
        b"s-9f1c2a7b0d3e4f56",
        b"msgpack",
        b"qgw-1",
        b"db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9",
        b"htsc_credit_01,htsc_stock_01",
        b"1",
        b"0",
        b"1000",
        b"10000",
        b"1048576",
    ]
    # cb_type=none carries a zero-length cb_data field.
    none_fields = _split_enc(replace(ci, cb_type="none", cb_data=b"").t_c())
    assert none_fields[7:9] == [b"none", b""]


def test_nb_auth_02_params_string_normalization() -> None:
    """T-NB-AUTH-02: params string — null == omitted, `*`, empty epoch, -1/-2 cursors, `f=` default, client order."""
    full = nb_auth.params_string(
        accounts=["htsc_stock_01", "htsc_credit_01"],
        last_seq_map={"htsc_stock_01": -2, "htsc_credit_01": -1},
        seq_epoch="db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9",
        codecs=["json", "msgpack"],
        channel_mode="multiplexed",
        max_frame_bytes=1048576,
    )
    assert full == (
        b"a=htsc_credit_01,htsc_stock_01\n"
        b"l=htsc_credit_01:-1,htsc_stock_01:-2\n"
        b"e=db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9\n"
        b"c=json,msgpack\n"
        b"m=multiplexed\n"
        b"f=1048576"
    )
    omitted = nb_auth.params_string(
        accounts=None, last_seq_map=None, seq_epoch=None, codecs=["msgpack"], channel_mode=None, max_frame_bytes=None
    )
    assert omitted == b"a=*\nl=\ne=\nc=msgpack\nm=multiplexed\nf=33554432"
    explicit_defaults = nb_auth.params_string(
        accounts=None,
        last_seq_map={},
        seq_epoch="",
        codecs=["msgpack"],
        channel_mode="multiplexed",
        max_frame_bytes=33554432,
    )
    assert explicit_defaults == omitted
    cursors = nb_auth.params_string(
        accounts=["a"],
        last_seq_map={"a": 0, "b": 2**63 - 1},
        seq_epoch="",
        codecs=["msgpack", "json"],
        channel_mode="split",
        max_frame_bytes=None,
    )
    assert cursors == b"a=a\nl=a:0,b:9223372036854775807\ne=\nc=msgpack,json\nm=split\nf=33554432"
    # Codec order is the client's (not sorted): different order -> different params.
    assert nb_auth.params_string(
        accounts=None,
        last_seq_map=None,
        seq_epoch=None,
        codecs=["json", "msgpack"],
        channel_mode=None,
        max_frame_bytes=None,
    ) != nb_auth.params_string(
        accounts=None,
        last_seq_map=None,
        seq_epoch=None,
        codecs=["msgpack", "json"],
        channel_mode=None,
        max_frame_bytes=None,
    )
    # null/omitted hello fields give byte-identical transcripts and proofs.
    a = ClientInputs(accounts=None, last_seq_map=None, seq_epoch=None, channel_mode=None, max_frame_bytes=None)
    b = ClientInputs(accounts=None, last_seq_map={}, seq_epoch="", channel_mode="multiplexed", max_frame_bytes=33554432)
    key = nb_auth.derive_key(SECRET)
    assert a.t_c() == b.t_c()
    assert nb_auth.client_proof(key, a.t_c()) == nb_auth.client_proof(key, b.t_c())


def test_nb_auth_03_sorting_is_utf8_byte_order() -> None:
    """T-NB-AUTH-03: accounts, cursor keys and ack accounts are sorted by UTF-8 bytes (not case-folded/UTF-16)."""
    names = ["b_acc", "A_acc", "a_acc", "Z9", "_x", "0z", "é", "\U0001f600", "\ufffd"]
    expected = sorted(names, key=lambda s: s.encode("utf-8"))
    assert expected == ["0z", "A_acc", "Z9", "_x", "a_acc", "b_acc", "é", "\ufffd", "\U0001f600"]
    # UTF-16 code unit order would put the surrogate pair before U+FFFD; case-insensitive order differs too.
    assert sorted(names, key=lambda s: s.encode("utf-16-be")) != expected
    assert sorted(names, key=str.lower) != expected
    params = nb_auth.params_string(
        accounts=list(reversed(names)),
        last_seq_map={n: i for i, n in enumerate(names)},
        seq_epoch=None,
        codecs=["json"],
        channel_mode=None,
        max_frame_bytes=None,
    ).decode("utf-8")
    lines = params.split("\n")
    assert lines[0] == "a=" + ",".join(expected)
    assert lines[1] == "l=" + ",".join(f"{n}:{names.index(n)}" for n in expected)
    t_c = ClientInputs().t_c()
    t_s = ServerInputs(accounts=tuple(reversed(names))).t_s(t_c)
    assert _split_enc(t_s)[7] == ",".join(expected).encode("utf-8")
    assert ServerInputs(accounts=tuple(names)).t_s(t_c) == t_s


def test_nb_auth_04_base64url_43_chars_and_zero_tail_bits() -> None:
    """T-NB-AUTH-04: strict base64url — exactly 43 chars, 32 bytes, canonical (non-zero tail bits rejected)."""
    for raw in (bytes(range(32)), b"\xff" * 32, bytes(32), nb_auth.new_nonce()):
        text = nb_auth.b64url_encode(raw)
        assert len(text) == nb_auth.B64URL_32_LEN == 43
        assert nb_auth.b64url_decode_32(text) == raw
    nonce = nb_auth.new_nonce()
    assert len(nonce) == 32 and nonce != nb_auth.new_nonce()
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    valid = nb_auth.b64url_encode(bytes(range(32)))
    tail = alphabet.index(valid[-1])
    assert tail & 3 == 0
    for low_bits in (1, 2, 3):
        mutated = valid[:-1] + alphabet[tail | low_bits]
        assert len(mutated) == 43
        with pytest.raises(BadFrameError) as ei:
            nb_auth.b64url_decode_32(mutated)
        assert ei.value.code == E_BAD_FRAME
    bad_values: list[Any] = [
        valid[:-1],
        valid + "A",
        valid + "=",
        valid[:-2] + "+/",
        nb_auth.b64url_encode(bytes(16)),
        " " + valid[1:],
        valid[:-1] + "\n",
        "",
        valid.encode("ascii"),
        None,
    ]
    for bad in bad_values:
        with pytest.raises(BadFrameError):
            nb_auth.b64url_decode_32(bad)


def test_nb_auth_05_labels_separate_client_server_and_key() -> None:
    """T-NB-AUTH-05: distinct domain labels — a reflected client proof never verifies as a server proof."""
    key = nb_auth.derive_key(SECRET)
    assert key == hmac.new(SECRET.encode(), b"qgw-nb/1 key", hashlib.sha256).digest()
    assert key != nb_auth.derive_key(SECRET + "x")
    t_c = ClientInputs().t_c()
    t_s = ServerInputs().t_s(t_c)
    assert t_c.startswith(nb_auth.enc(b"qgw-nb/1 client") + b"\x00\x01")
    assert t_s.startswith(nb_auth.enc(b"qgw-nb/1 server") + b"\x00\x01")
    proof = nb_auth.client_proof(key, t_c)
    sproof = nb_auth.server_proof(key, t_s)
    assert proof != sproof
    # Reflection: a malicious server echoing the client's proof as server_proof fails the client check.
    assert not nb_auth.verify_server_proof(key, t_s, proof)
    assert nb_auth.verify_server_proof(key, t_s, sproof)
    # The server side does not accept its own server_proof as a client proof either.
    assert nb_auth.verify_client_proof(key, [t_c], sproof) == -1
    assert nb_auth.verify_client_proof(key, [t_c], proof) == 0
    # Swapping the labels changes everything.
    swapped = nb_auth.enc(b"qgw-nb/1 server") + t_c[len(nb_auth.enc(b"qgw-nb/1 client")) :]
    assert nb_auth.client_proof(key, swapped) != proof


def test_nb_auth_06_every_client_transcript_field_changes_proof() -> None:
    """T-NB-AUTH-06: a single-point mutation of every T_c input changes `proof` (and `server_proof`)."""
    key = nb_auth.derive_key(SECRET)
    base = ClientInputs()
    base_proof = nb_auth.client_proof(key, base.t_c())
    base_sproof = nb_auth.server_proof(key, ServerInputs().t_s(base.t_c()))
    mutations: dict[str, Any] = {
        "proto": "qgw-nb/2",
        "gateway_id": "qgw-2",
        "server_nonce": bytes(range(1, 33)),
        "server_codecs": ("json",),
        "auth": ("hmac-sha256", "x"),
        "cb_type": "none",
        "cb_data": CB_B,
        "client_nonce": bytes(range(33, 65)),
        "strategy_id": "alpha2",
        "client_instance_id": "c2a9f0e1b3d4a5f7",
        "accounts": ("htsc_stock_01",),
        "last_seq_map": {"htsc_stock_01": 1204, "htsc_credit_01": -1},
        "seq_epoch": "",
        "codecs": ("json", "msgpack"),
        "channel_mode": "split",
        "max_frame_bytes": 1048576,
    }
    assert set(mutations) == {f for f in ClientInputs.__dataclass_fields__}
    seen = {base_proof}
    for name, value in mutations.items():
        mutated = replace(base, **{name: value})
        proof = nb_auth.client_proof(key, mutated.t_c())
        assert proof != base_proof, name
        assert nb_auth.server_proof(key, ServerInputs().t_s(mutated.t_c())) != base_sproof, name
        seen.add(proof)
    assert len(seen) == len(mutations) + 1
    # Extra variants covering null/omitted-vs-explicit and cursor sentinels.
    for name, value in (("accounts", None), ("last_seq_map", {"htsc_stock_01": -2, "htsc_credit_01": -1})):
        assert nb_auth.client_proof(key, replace(base, **{name: value}).t_c()) != base_proof, name


def test_nb_auth_07_every_server_transcript_field_changes_server_proof() -> None:
    """T-NB-AUTH-07: a single-point mutation of every T_s input changes `server_proof`; `server_us` is not an input."""
    key = nb_auth.derive_key(SECRET)
    t_c = ClientInputs().t_c()
    base = ServerInputs()
    base_sproof = nb_auth.server_proof(key, base.t_s(t_c))
    mutations: dict[str, Any] = {
        "session_id": "s-0000000000000000",
        "codec": "json",
        "gateway_id": "qgw-2",
        "seq_epoch": "db-" + "f" * 32,
        "accounts": ("htsc_stock_01",),
        "can_trade": False,
        "observe_all": True,
        "hb_interval_ms": 60000,
        "hb_timeout_ms": 20000,
        "max_frame_bytes": 2097152,
    }
    assert set(mutations) == {f for f in ServerInputs.__dataclass_fields__}
    seen = {base_sproof}
    for name, value in mutations.items():
        sproof = nb_auth.server_proof(key, replace(base, **{name: value}).t_s(t_c))
        assert sproof != base_sproof, name
        assert not nb_auth.verify_server_proof(key, replace(base, **{name: value}).t_s(t_c), base_sproof)
        seen.add(sproof)
    assert len(seen) == len(mutations) + 1
    # T_c* binding: the same hello_ack over a different client transcript gives a different server_proof.
    other_t_c = replace(ClientInputs(), cb_data=CB_B).t_c()
    assert nb_auth.server_proof(key, base.t_s(other_t_c)) != base_sproof


def test_nb_auth_08_all_candidates_checked_without_short_circuit(monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-AUTH-08: candidate verification never short-circuits — HMAC and compare counts equal the candidate count
    whether the match is first, last or absent, and for a dummy (unknown principal) key."""
    counts = {"hmac": 0, "compare": 0}
    real_hmac, real_compare = nb_auth._hmac_sha256, nb_auth._compare

    def counting_hmac(key: bytes, msg: bytes) -> bytes:
        counts["hmac"] += 1
        return real_hmac(key, msg)

    def counting_compare(a: bytes, b: bytes) -> bool:
        counts["compare"] += 1
        return real_compare(a, b)

    key = nb_auth.derive_key(SECRET)
    dummy = nb_auth.derive_key("dummy-key-for-unknown-strategy")
    cbs = [hashlib.sha256(f"qgw-test-cert-{i}".encode()).digest() for i in range(4)]
    for n in range(1, 5):
        transcripts = [replace(ClientInputs(), cb_data=cb).t_c() for cb in cbs[:n]]
        scenarios: list[tuple[bytes, bytes, int]] = [
            (key, nb_auth.client_proof(key, transcripts[0]), 0),
            (key, nb_auth.client_proof(key, transcripts[-1]), n - 1),
            (key, b"\x00" * 32, -1),
            (dummy, nb_auth.client_proof(key, transcripts[0]), -1),
            (key, b"short", -1),
        ]
        for k, proof, expected in scenarios:
            monkeypatch.setattr(nb_auth, "_hmac_sha256", counting_hmac)
            monkeypatch.setattr(nb_auth, "_compare", counting_compare)
            counts.update(hmac=0, compare=0)
            assert nb_auth.verify_client_proof(k, transcripts, proof) == expected
            assert counts == {"hmac": n, "compare": n}, (n, expected)
            monkeypatch.undo()
    # The first matching candidate wins when two candidates share a transcript (deterministic T_c* choice).
    t = ClientInputs().t_c()
    assert nb_auth.verify_client_proof(key, [t, t], nb_auth.client_proof(key, t)) == 0
    assert nb_auth.verify_client_proof(key, [], nb_auth.client_proof(key, t)) == -1


# --- Merged from tests/unit/test_gen_curve_keypair.py ---

_Z85_RE = re.compile(r"^[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}$")


def test_nb_zmq_04_gen_curve_keypair(tmp_path: Path) -> None:
    """T-NB-ZMQ-04: writes Z85 public + 0600 secret outside repo, prints only pubkey, refuses repo dir."""
    zmq = pytest.importorskip("zmq")
    from tools.gen_curve_keypair import REPO_ROOT, generate_curve_keypair

    if not zmq.has("curve"):
        pytest.skip("libzmq built without CURVE")

    out_dir = tmp_path / "curve-keys"
    proc = subprocess.run(
        [sys.executable, "tools/gen_curve_keypair.py", "--out-dir", str(out_dir), "--name", "server"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr

    stdout_lines = proc.stdout.strip().splitlines()
    assert len(stdout_lines) == 1
    pub_stdout = stdout_lines[0]
    assert _Z85_RE.fullmatch(pub_stdout)

    pub_file = out_dir / "server.pub"
    sec_file = out_dir / "server.key"
    assert pub_file.is_file()
    assert sec_file.is_file()

    pub_text = pub_file.read_text(encoding="utf-8").strip()
    sec_text = sec_file.read_text(encoding="utf-8").strip()
    assert pub_text == pub_stdout
    assert _Z85_RE.fullmatch(sec_text)
    assert sec_text != pub_text
    assert sec_text not in proc.stdout
    assert sec_text not in proc.stderr

    if sys.platform != "win32":
        mode = stat.S_IMODE(sec_file.stat().st_mode)
        assert mode == 0o600, f"expected 0o600, got {oct(mode)}"
        dir_mode = stat.S_IMODE(out_dir.stat().st_mode)
        assert dir_mode == 0o700, f"expected newly created out_dir 0o700, got {oct(dir_mode)}"

        # Pre-existing directory permissions must NOT be clobbered.
        existing = tmp_path / "existing-dir"
        existing.mkdir(mode=0o755)
        existing.chmod(0o755)
        generate_curve_keypair(existing, "client")
        assert stat.S_IMODE(existing.stat().st_mode) == 0o755
        assert stat.S_IMODE((existing / "client.key").stat().st_mode) == 0o600

    # Refuses writing inside repository root (both repo root itself and subdirectory).
    for bad_dir in (REPO_ROOT, REPO_ROOT / "tmp_curve_forbidden"):
        bad_proc = subprocess.run(
            [sys.executable, "tools/gen_curve_keypair.py", "--out-dir", str(bad_dir), "--name", "bad"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
        assert bad_proc.returncode != 0
        assert not (bad_dir / "bad.pub").exists()
        assert not (bad_dir / "bad.key").exists()

    with pytest.raises(ValueError, match="inside repository"):
        generate_curve_keypair(REPO_ROOT / "config", "x")
