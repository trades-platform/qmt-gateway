"""Connection-level helpers of the SDK (design D9/D10/D21): URL and TLS validation at construction, strict decoding
of ``challenge``/``hello_ack``/``bye``, ``hello`` construction and the ``server_proof`` check.

Order inside one connection attempt (driven by ``GatewayClient``): transport connect (``tls``/``wss``: chain, host
name, ALPN and pin checks inside the transport before any application byte, WS upgrade afterwards) → strict
``challenge`` → ``expected_gateway_id`` → channel-binding policy → ``hello`` → strict ``hello_ack`` →
constant-time ``server_proof`` (no ``hello_ack`` field is used before it passed) → ``gateway_id`` consistency.
"""

from __future__ import annotations

import importlib.util
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import msgspec

from qmt_gateway.constants import MSG_CHALLENGE, MSG_HELLO, MSG_HELLO_ACK, NB_PROTO, NB_SCHEMES
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.errors import ConfigError
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import decode_json_strict_nodup
from qmt_gateway.protocol.errors import BadFrameError
from qmt_gateway.sdk.backoff import HandshakeProtocolError
from qmt_gateway.sdk.types import TlsClientSettings, ZmqClientSettings
from qmt_gateway.transport.spi import Endpoint, is_canonical_loopback_literal
from qmt_gateway.transport.tls import TlsClientSettings as TransportTlsSettings
from qmt_gateway.transport.tls import build_client_context

AUTH_SCHEME = "hmac-sha256"
CB_NONE = "none"
CB_CERT = "qgw-cert-sha256"
CB_CURVE = "qgw-curve-server-key"
TLS_SCHEMES = frozenset({"tls", "wss"})
_PIN_RE = re.compile(r"[0-9a-f]{64}")
_Z85_RE = re.compile(r"[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}")
_STRATEGY_RE = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,63}")
_ACCOUNT_RE = re.compile(r"[a-z0-9_]{1,32}")
_GATEWAY_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_INSTANCE_RE = re.compile(r"[A-Za-z0-9_-]{8,64}")


class ServerAuthError(Exception):
    """``hello_ack`` could not be authenticated (bad proof, malformed ack, gateway id mismatch)."""


# ---------------------------------------------------------------------------------------------- construction checks


def validate_url(url: str) -> Endpoint:
    """Northbound URL check at construction: scheme whitelist, canonical form, plaintext only to loopback literals
    and the platform rules (``npipe://`` only on Windows, ``unix://`` never on Windows). Raises ``ConfigError``."""
    if not isinstance(url, str):
        raise ConfigError("url must be a string")
    scheme = url.split(":", 1)[0].lower() if ":" in url else ""
    if scheme not in NB_SCHEMES:
        raise ConfigError(f"unsupported northbound URL scheme: {scheme or '<none>'}")
    try:
        ep = Endpoint.parse(url)
    except ValueError as exc:
        raise ConfigError(str(exc)) from None
    if ep.scheme in ("tcp", "ws") and not is_canonical_loopback_literal(ep.host):
        raise ConfigError("plaintext tcp:// and ws:// may only connect to canonical loopback IP literals")
    if ep.scheme == "npipe" and sys.platform != "win32":
        raise ConfigError("npipe:// is only supported on Windows")
    if ep.scheme == "unix" and sys.platform == "win32":
        raise ConfigError("unix:// is not supported on Windows")
    return ep


def validate_zmq_client(
    scheme: str,
    host: str,
    zmq_cfg: ZmqClientSettings | None,
    channel_mode: str,
) -> ZmqClientSettings | None:
    if channel_mode not in ("multiplexed", "split"):
        raise ConfigError("channel_mode must be 'multiplexed' or 'split'")
    if zmq_cfg is not None and scheme != "zmq+tcp" and channel_mode != "split":
        raise ConfigError("zmq settings require a zmq+tcp:// URL or channel_mode='split'")
    if scheme == "zmq+tcp":
        has_srv_key = zmq_cfg is not None and bool(zmq_cfg.server_public_key)
        if not has_srv_key and not is_canonical_loopback_literal(host):
            raise ConfigError("plaintext zmq+tcp:// may only connect to canonical loopback IP literals")
    if scheme == "zmq+tcp" or channel_mode == "split":
        if importlib.util.find_spec("zmq") is None:
            raise ConfigError("ZMQ / split mode requires optional dependency 'pyzmq' (install extra nb-zmq)")
    if zmq_cfg is not None:
        for attr in ("server_public_key", "quote_server_public_key", "public_key", "secret_key"):
            val = getattr(zmq_cfg, attr)
            if val is not None and _Z85_RE.fullmatch(val) is None:
                raise ConfigError(f"zmq.{attr} must be a 40-character Z85 key")
        if bool(zmq_cfg.public_key) != bool(zmq_cfg.secret_key):
            raise ConfigError("zmq.public_key and zmq.secret_key must be provided together")
        if bool(zmq_cfg.public_key_file) != bool(zmq_cfg.secret_key_file):
            raise ConfigError("zmq.public_key_file and zmq.secret_key_file must be provided together")
    return zmq_cfg


def normalize_pin(pin: str) -> str:
    if not isinstance(pin, str):
        raise ConfigError("server_cert_sha256 entries must be strings")
    text = pin.replace(":", "").lower()
    if _PIN_RE.fullmatch(text) is None:
        raise ConfigError("server_cert_sha256 entries must be 64 hex digits (colons allowed)")
    return text


def transport_tls_settings(scheme: str, tls: TlsClientSettings | None) -> TransportTlsSettings | None:
    """SDK ``TlsClientSettings`` → transport settings (``server_cert_sha256`` → ``pin_sha256``); the client context
    is built once here so missing/invalid files are a permanent ``ConfigError`` at construction."""
    if scheme not in TLS_SCHEMES:
        if tls is not None:
            raise ConfigError("tls settings require a tls:// or wss:// URL")
        return None
    s = tls or TlsClientSettings()
    if s.min_version not in ("TLSv1_3", "TLSv1_2"):
        raise ConfigError("min_version must be TLSv1_3 or TLSv1_2")
    if bool(s.cert_file) != bool(s.key_file) and not s.cert_file:
        raise ConfigError("key_file requires cert_file")
    out = TransportTlsSettings(
        ca_file=s.ca_file,
        cert_file=s.cert_file,
        key_file=s.key_file,
        min_version=s.min_version,
        pin_sha256=tuple(normalize_pin(p) for p in s.server_cert_sha256),
    )
    alpn = ("qgw-nb/1",) if scheme == "tls" else ("http/1.1",)
    try:
        build_client_context(out, alpn=alpn)
    except ConfigError:
        raise
    except (OSError, ValueError) as exc:
        raise ConfigError(f"invalid TLS client material ({type(exc).__name__})") from None
    return out


def validate_identity(strategy_id: str, accounts: Sequence[str] | None) -> tuple[str, ...] | None:
    if not isinstance(strategy_id, str) or _STRATEGY_RE.fullmatch(strategy_id) is None:
        raise ConfigError("invalid strategy_id")
    if accounts is None:
        return None
    if isinstance(accounts, str):
        raise ConfigError("accounts must be a sequence of account ids")
    accs = tuple(accounts)
    if not 1 <= len(accs) <= 64 or len(set(accs)) != len(accs):
        raise ConfigError("accounts must hold 1..64 distinct account ids")
    for acc in accs:
        if not isinstance(acc, str) or _ACCOUNT_RE.fullmatch(acc) is None:
            raise ConfigError("invalid account id in accounts")
    return accs


def validate_gateway_id(gateway_id: str | None) -> str | None:
    if gateway_id is not None and (not isinstance(gateway_id, str) or _GATEWAY_RE.fullmatch(gateway_id) is None):
        raise ConfigError("invalid expected_gateway_id")
    return gateway_id


def validate_instance_id(instance_id: str) -> str:
    if not isinstance(instance_id, str) or _INSTANCE_RE.fullmatch(instance_id) is None:
        raise ConfigError("invalid client_instance_id")
    return instance_id


# ---------------------------------------------------------------------------------------------- handshake frames


def _strict_obj(frame: bytes, t: str) -> dict[str, Any]:
    try:
        obj = decode_json_strict_nodup(frame)
    except BadFrameError:
        raise HandshakeProtocolError(f"{t} is not strict JSON") from None
    if type(obj.get("v")) is not int or obj["v"] != 1 or type(obj.get("ts_us")) is not int:
        raise HandshakeProtocolError(f"bad {t} envelope")
    return obj


def frame_type(frame: bytes) -> str | None:
    """``t`` of a handshake-phase frame (strict JSON); ``None`` when undecodable."""
    try:
        obj = decode_json_strict_nodup(frame)
    except BadFrameError:
        return None
    t = obj.get("t")
    return t if isinstance(t, str) else None


def decode_challenge(frame: bytes) -> w.Challenge:
    obj = _strict_obj(frame, MSG_CHALLENGE)
    if obj.get("t") != MSG_CHALLENGE or not isinstance(obj.get("p"), dict):
        raise HandshakeProtocolError("expected challenge")
    try:
        ch = msgspec.convert(obj["p"], type=w.Challenge, strict=True)
    except (msgspec.ValidationError, TypeError):
        raise HandshakeProtocolError("invalid challenge payload") from None
    if ch.proto != NB_PROTO:
        raise HandshakeProtocolError("unsupported protocol")
    if len(set(ch.codecs)) != len(ch.codecs) or len(set(ch.auth)) != len(ch.auth):
        raise HandshakeProtocolError("duplicate challenge list entries")
    if AUTH_SCHEME not in ch.auth:
        raise HandshakeProtocolError("no supported auth scheme")
    try:
        nb_auth.b64url_decode_32(ch.server_nonce)
    except BadFrameError:
        raise HandshakeProtocolError("invalid server_nonce") from None
    return ch


@dataclass(frozen=True, slots=True)
class HelloBuild:
    frame: bytes
    t_c: bytes
    p: dict[str, Any]


def build_hello(
    *,
    key: bytes,
    challenge: w.Challenge,
    cb_data: bytes,
    strategy_id: str,
    client_instance_id: str,
    accounts: Sequence[str] | None,
    last_seq_map: Mapping[str, int] | None,
    seq_epoch: str | None,
    codecs: Sequence[str],
    channel_mode: str = "multiplexed",
    max_frame_bytes: int,
    sdk: str,
    ts_us: int,
) -> HelloBuild:
    """``hello`` (JSON) with the proof over the canonical ``T_c``; returns the frame and ``T_c``."""
    nonce = nb_auth.new_nonce()
    acc_list = list(accounts) if accounts is not None else None
    lsm_dict = dict(last_seq_map) if last_seq_map else {}
    params = nb_auth.params_string(
        accounts=acc_list,
        last_seq_map=lsm_dict,
        seq_epoch=seq_epoch,
        codecs=list(codecs),
        channel_mode=channel_mode,
        max_frame_bytes=max_frame_bytes,
    )
    t_c = nb_auth.client_transcript(
        proto=challenge.proto,
        gateway_id=challenge.gateway_id,
        server_nonce=nb_auth.b64url_decode_32(challenge.server_nonce),
        server_codecs=list(challenge.codecs),
        auth=list(challenge.auth),
        cb_type=challenge.cb_type,
        cb_data=cb_data,
        client_nonce=nonce,
        strategy_id=strategy_id,
        client_instance_id=client_instance_id,
        params=params,
    )
    p: dict[str, Any] = {
        "strategy_id": strategy_id,
        "client_instance_id": client_instance_id,
        "client_nonce": nb_auth.b64url_encode(nonce),
        "codecs": list(codecs),
        "max_frame_bytes": max_frame_bytes,
        "sdk": sdk,
        "proof": nb_auth.b64url_encode(nb_auth.client_proof(key, t_c)),
    }
    if acc_list is not None:
        p["accounts"] = acc_list
    if channel_mode != "multiplexed":
        p["channel_mode"] = channel_mode
    if lsm_dict:
        p["last_seq_map"] = lsm_dict
    if seq_epoch:
        p["seq_epoch"] = seq_epoch
    frame = msgspec.json.encode({"v": 1, "t": MSG_HELLO, "ts_us": ts_us, "p": p})
    return HelloBuild(frame=frame, t_c=t_c, p=p)


def decode_hello_ack(frame: bytes) -> w.HelloAck:
    """Strict structural decode only; nothing of the result may be acted upon before :func:`verify_hello_ack`."""
    try:
        obj = _strict_obj(frame, MSG_HELLO_ACK)
    except HandshakeProtocolError as exc:
        raise ServerAuthError(str(exc)) from None
    if obj.get("t") != MSG_HELLO_ACK or not isinstance(obj.get("p"), dict):
        raise ServerAuthError("expected hello_ack")
    try:
        return msgspec.convert(obj["p"], type=w.HelloAck, strict=True)
    except (msgspec.ValidationError, TypeError):
        raise ServerAuthError("invalid hello_ack payload") from None


def verify_hello_ack(key: bytes, t_c: bytes, ack: w.HelloAck, challenge: w.Challenge) -> None:
    """Constant-time ``server_proof`` check, then ``hello_ack.gateway_id == challenge.gateway_id``."""
    try:
        proof = nb_auth.b64url_decode_32(ack.server_proof)
        t_s = nb_auth.server_transcript(
            t_c=t_c,
            session_id=ack.session_id,
            codec=ack.codec,
            gateway_id=ack.gateway_id,
            seq_epoch=ack.seq_epoch,
            accounts=ack.accounts,
            can_trade=ack.can_trade,
            observe_all=ack.observe_all,
            hb_interval_ms=ack.hb_interval_ms,
            hb_timeout_ms=ack.hb_timeout_ms,
            max_frame_bytes=ack.max_frame_bytes,
        )
    except BadFrameError:
        raise ServerAuthError("server_proof cannot be checked") from None
    if not nb_auth.verify_server_proof(key, t_s, proof):
        raise ServerAuthError("server_proof mismatch")
    if ack.gateway_id != challenge.gateway_id:
        raise ServerAuthError("hello_ack.gateway_id differs from challenge.gateway_id")


def decode_bye(p: Any) -> w.Bye:
    """``bye.p`` with the allowed (code, reason) combinations (D18)."""
    try:
        bye = msgspec.convert(p, type=w.Bye, strict=True)
    except (msgspec.ValidationError, TypeError):
        raise HandshakeProtocolError("invalid bye payload") from None
    if (bye.code, bye.reason) not in w.BYE_COMBINATIONS:
        raise HandshakeProtocolError("invalid bye code/reason combination")
    return bye


def decode_handshake_bye(frame: bytes) -> w.Bye:
    obj = _strict_obj(frame, "bye")
    if obj.get("t") != "bye":
        raise HandshakeProtocolError("expected bye")
    return decode_bye(obj.get("p"))


__all__ = [
    "AUTH_SCHEME",
    "CB_CERT",
    "CB_NONE",
    "HelloBuild",
    "ServerAuthError",
    "TLS_SCHEMES",
    "build_hello",
    "decode_bye",
    "decode_challenge",
    "decode_handshake_bye",
    "decode_hello_ack",
    "frame_type",
    "normalize_pin",
    "transport_tls_settings",
    "validate_gateway_id",
    "validate_identity",
    "validate_instance_id",
    "validate_url",
]
