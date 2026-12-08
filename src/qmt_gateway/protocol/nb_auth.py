"""Northbound handshake transcripts and HMAC proofs (design D9/D10, doc §20.8).

Byte-exact, language-neutral definitions::

    u16(n)  := 2-byte big-endian unsigned integer
    enc(x)  := u16(len(x)) || x                      # x is a byte string, len(x) <= 65535
    dec(n)  := decimal ASCII, no leading zeros, negatives start with "-"
    b(x)    := "1" if x else "0"
    sorted  := ascending by UTF-8 bytes
    K       := HMAC-SHA256(key=UTF8(secret), msg="qgw-nb/1 key")
    params  := "a=" A "\\n" "l=" L "\\n" "e=" seq_epoch "\\n" "c=" join(",", client_codecs) "\\n"
               "m=" channel_mode "\\n" "f=" dec(client_max_frame_bytes)
    T_c     := enc("qgw-nb/1 client") || u16(1) || enc(proto) || enc(gateway_id) || enc(server_nonce)
               || enc(join(",", server_codecs)) || enc(join(",", auth)) || enc(cb_type) || enc(cb_data)
               || enc(client_nonce) || enc(strategy_id) || enc(client_instance_id) || enc(params)
    T_s     := enc("qgw-nb/1 server") || u16(1) || enc(SHA-256(T_c*)) || enc(session_id) || enc(codec)
               || enc(gateway_id) || enc(seq_epoch) || enc(join(",", sorted(accounts))) || enc(b(can_trade))
               || enc(b(observe_all)) || enc(dec(hb_interval_ms)) || enc(dec(hb_timeout_ms))
               || enc(dec(server_max_frame_bytes))
    proof        := HMAC-SHA256(K, T_c)
    server_proof := HMAC-SHA256(K, T_s)

Nonces, proofs and ``cb_data`` enter the transcripts as raw bytes; on the wire nonces and proofs are unpadded
base64url (exactly 43 characters, zero tail bits). Optional ``hello`` fields given as ``null`` are identical to
omission: ``accounts`` -> ``"*"``, ``last_seq_map`` -> empty, ``seq_epoch`` -> ``""``, ``channel_mode`` ->
``"multiplexed"``, ``max_frame_bytes`` -> 33554432.

This module only handles ``bytes``/``str``/``int`` and never imports ``qmt_gateway.domain`` (design D2).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
from collections.abc import Mapping, Sequence

from qmt_gateway.protocol.errors import BadFrameError

NB_TRANSCRIPT_VERSION: int = 1
NB_KEY_LABEL: bytes = b"qgw-nb/1 key"
NB_CLIENT_LABEL: bytes = b"qgw-nb/1 client"
NB_SERVER_LABEL: bytes = b"qgw-nb/1 server"
NB_DEFAULT_CHANNEL_MODE: str = "multiplexed"
NB_DEFAULT_MAX_FRAME_BYTES: int = 33554432
NONCE_BYTES: int = 32
B64URL_32_LEN: int = 43

_B64URL_32_RE = re.compile(r"[A-Za-z0-9_-]{43}")


# ------------------------------------------------------------------------------------------ primitives


def u16(n: int) -> bytes:
    if not 0 <= n <= 0xFFFF:
        raise BadFrameError("u16 out of range")
    return n.to_bytes(2, "big")


def enc(x: bytes | str) -> bytes:
    """Length-prefixed field: ``u16(len(x)) || x`` (``str`` is UTF-8 encoded first)."""
    data = x.encode("utf-8") if isinstance(x, str) else bytes(x)
    if len(data) > 0xFFFF:
        raise BadFrameError("transcript field longer than 65535 bytes")
    return len(data).to_bytes(2, "big") + data


def dec(n: int) -> str:
    """Canonical decimal ASCII (no leading zeros, ``-`` prefix for negatives); bools are rejected."""
    if isinstance(n, bool) or not isinstance(n, int):
        raise BadFrameError("transcript integer must be int")
    return str(n)


def _b(x: bool) -> str:
    return "1" if x else "0"


def _utf8_sorted(items: Sequence[str]) -> list[str]:
    return sorted(items, key=lambda s: s.encode("utf-8"))


def b64url_encode(raw: bytes) -> str:
    """Unpadded base64url."""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def b64url_decode_32(text: str) -> bytes:
    """Strict decode of a 32-byte nonce/proof: exactly 43 base64url chars, no padding, zero tail bits."""
    if not isinstance(text, str) or _B64URL_32_RE.fullmatch(text) is None:
        raise BadFrameError("expected 43 base64url characters")
    raw = base64.urlsafe_b64decode(text + "=")
    if len(raw) != NONCE_BYTES or b64url_encode(raw) != text:
        raise BadFrameError("non-canonical base64url (non-zero tail bits)")
    return raw


def new_nonce() -> bytes:
    """Fresh 32-byte CSPRNG nonce (raw bytes; wire form via ``b64url_encode``)."""
    return secrets.token_bytes(NONCE_BYTES)


def derive_key(secret: str) -> bytes:
    """``K = HMAC-SHA256(UTF8(secret), "qgw-nb/1 key")``."""
    return hmac.new(secret.encode("utf-8"), NB_KEY_LABEL, hashlib.sha256).digest()


# ------------------------------------------------------------------------------------------ transcripts


def params_string(
    *,
    accounts: Sequence[str] | None,
    last_seq_map: Mapping[str, int] | None,
    seq_epoch: str | None,
    codecs: Sequence[str],
    channel_mode: str | None,
    max_frame_bytes: int | None,
) -> bytes:
    """Canonical ``hello`` parameter string; ``None`` means the field was omitted or ``null``."""
    a = "*" if accounts is None else ",".join(_utf8_sorted(list(accounts)))
    lsm = last_seq_map or {}
    l_part = ",".join(f"{acc}:{dec(lsm[acc])}" for acc in _utf8_sorted(list(lsm)))
    e = seq_epoch if seq_epoch is not None else ""
    m = channel_mode if channel_mode is not None else NB_DEFAULT_CHANNEL_MODE
    f = dec(max_frame_bytes if max_frame_bytes is not None else NB_DEFAULT_MAX_FRAME_BYTES)
    text = f"a={a}\nl={l_part}\ne={e}\nc={','.join(codecs)}\nm={m}\nf={f}"
    return text.encode("utf-8")


def client_transcript(
    *,
    proto: str,
    gateway_id: str,
    server_nonce: bytes,
    server_codecs: Sequence[str],
    auth: Sequence[str],
    cb_type: str,
    cb_data: bytes,
    client_nonce: bytes,
    strategy_id: str,
    client_instance_id: str,
    params: bytes,
) -> bytes:
    """``T_c`` (see module docstring); nonces and ``cb_data`` are raw bytes, ``params`` from ``params_string``."""
    return b"".join(
        (
            enc(NB_CLIENT_LABEL),
            u16(NB_TRANSCRIPT_VERSION),
            enc(proto),
            enc(gateway_id),
            enc(server_nonce),
            enc(",".join(server_codecs)),
            enc(",".join(auth)),
            enc(cb_type),
            enc(cb_data),
            enc(client_nonce),
            enc(strategy_id),
            enc(client_instance_id),
            enc(params),
        )
    )


def server_transcript(
    *,
    t_c: bytes,
    session_id: str,
    codec: str,
    gateway_id: str,
    seq_epoch: str,
    accounts: Sequence[str],
    can_trade: bool,
    observe_all: bool,
    hb_interval_ms: int,
    hb_timeout_ms: int,
    max_frame_bytes: int,
) -> bytes:
    """``T_s`` over every ``hello_ack`` field except ``server_us``; ``t_c`` is the matched candidate ``T_c*``."""
    return b"".join(
        (
            enc(NB_SERVER_LABEL),
            u16(NB_TRANSCRIPT_VERSION),
            enc(hashlib.sha256(t_c).digest()),
            enc(session_id),
            enc(codec),
            enc(gateway_id),
            enc(seq_epoch),
            enc(",".join(_utf8_sorted(list(accounts)))),
            enc(_b(can_trade)),
            enc(_b(observe_all)),
            enc(dec(hb_interval_ms)),
            enc(dec(hb_timeout_ms)),
            enc(dec(max_frame_bytes)),
        )
    )


# Module-level seams (looked up at call time) so tests can count HMAC computations and comparisons.
def _hmac_sha256(key: bytes, msg: bytes) -> bytes:
    return hmac.new(key, msg, hashlib.sha256).digest()


def _compare(a: bytes, b: bytes) -> bool:
    return hmac.compare_digest(a, b)


def client_proof(key: bytes, t_c: bytes) -> bytes:
    return _hmac_sha256(key, t_c)


def server_proof(key: bytes, t_s: bytes) -> bytes:
    return _hmac_sha256(key, t_s)


def verify_client_proof(key: bytes, candidates: Sequence[bytes], proof: bytes) -> int:
    """Constant-work check of ``proof`` against every candidate ``T_c`` (one per ``cb_data`` candidate).

    Always computes one HMAC and one ``compare_digest`` per candidate (never short-circuits) and returns the index
    of the first matching candidate, or -1. Callers with an unknown principal pass a dummy key so the work is equal.
    """
    matched = -1
    for i, t_c in enumerate(candidates):
        ok = _compare(_hmac_sha256(key, t_c), proof)
        if ok and matched < 0:
            matched = i
    return matched


def verify_server_proof(key: bytes, t_s: bytes, proof: bytes) -> bool:
    """Client-side constant-time check of ``hello_ack.server_proof``."""
    return _compare(_hmac_sha256(key, t_s), proof)
