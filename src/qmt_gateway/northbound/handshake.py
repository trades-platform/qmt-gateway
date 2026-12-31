"""Northbound authentication handshake (design D9/D10, doc §20.8).

Pure synchronous checks used by :class:`~qmt_gateway.northbound.hub.NorthboundHub`:

1. :meth:`Handshaker.parse` — structural check of the first frame (strict JSON, no duplicate keys, envelope ``v``/
   ``t``, ``Hello`` DTO constraints, duplicate-free ``accounts``/``codecs``, canonical base64url nonce/proof).
2. :meth:`Handshaker.verify` — constant-work credential check: one HMAC + one ``compare_digest`` per channel-binding
   candidate with the strategy key or the dummy key (unknown strategy and wrong secret do identical work); only when
   ``known and proof_ok`` are :func:`check_source` (``allowed_ips``) and :func:`check_pin` (client-cert pin) run.
3. :meth:`Handshaker.authorize` — authorization/session errors answered immediately and never counted as failures.

``check_source``/``check_pin`` are module-level so tests can count their invocations (T-NB-AUTH-11).
"""

from __future__ import annotations

import ipaddress
import logging
import secrets
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import msgspec

from qmt_gateway.config import GatewayConfig
from qmt_gateway.service import ConfigGeneration, PublishedStrategy, WorkerIdentities
from qmt_gateway.constants import (
    E_AUTH_FAILED,
    E_BAD_FRAME,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_UNAUTHENTICATED,
    E_UNSUPPORTED_VERSION,
    MSG_AUTH_FAIL,
    MSG_CHALLENGE,
    MSG_HELLO,
    MSG_HELLO_ACK,
    NB_PROTO,
)
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.northbound.errors import error_body
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import CODEC_JSON, decode_json_strict_nodup, encode_envelope, negotiate_codec_strict
from qmt_gateway.protocol.errors import BadFrameError
from qmt_gateway.transport.spi import SessionSecurity, normalize_ip

log = logging.getLogger("qmt_gateway.northbound.handshake")

AUTH_SCHEMES: tuple[str, ...] = ("hmac-sha256",)
LOCAL_SOURCE = "local"
_SID_LOG_MAX = 64


@dataclass(frozen=True, slots=True)
class StrategyAuth:
    """Per-strategy material derived from a ``PublishedStrategy`` (the derived key never leaves this object)."""

    strategy_id: str
    cfg: PublishedStrategy
    key: bytes
    effective_rev: int
    credential_version: int
    networks: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...] | None
    allow_local: bool
    pins: frozenset[str]
    is_worker: bool = False  # a background worker; decided by where the identity comes from, never by its name

    def __repr__(self) -> str:
        return f"StrategyAuth({self.strategy_id!r}, rev={self.effective_rev}, cred={self.credential_version})"


@dataclass(frozen=True, slots=True)
class AuthReject:
    """Handshake rejection. ``counted`` = structural/credential failure (synchronous ban accounting + delay);
    otherwise an authorization/session error answered immediately (not counted)."""

    code: str
    reason: str
    counted: bool
    data: Any = None


@dataclass(frozen=True, slots=True)
class HelloOk:
    hello: w.Hello
    strategy: StrategyAuth
    t_c: bytes  # matched candidate T_c* (bound into T_s)
    accounts: tuple[str, ...]  # negotiated accounts, sorted by UTF-8 bytes
    codec: str
    last_seq_map: dict[str, int]
    seq_epoch: str
    client_max_frame_bytes: int
    channel_mode: str = "multiplexed"


def check_source(strategy: StrategyAuth, sec: SessionSecurity) -> bool:
    """``allowed_ips``: ``None`` = unrestricted; ``local`` matches only unix/npipe; CIDRs match the effective IP."""
    nets = strategy.networks
    if nets is None:
        return True
    if sec.local_ipc:
        return strategy.allow_local
    ip = sec.effective_ip
    if not ip:
        return False
    try:
        addr = ipaddress.ip_address(normalize_ip(ip))
    except ValueError:
        return False
    return any(addr.version == net.version and addr in net for net in nets)


def from_this_host(s: NbSession) -> bool:
    """Required of background workers: a local listener reached directly over IPC or plain loopback TCP. ``ws://`` does
    not count, because behind an HTTP proxy the gateway was not told about every client looks like loopback."""
    sec = s.security
    if s.listener.pool != "local" or sec.proxied:
        return False
    return sec.local_ipc or (sec.transport == "tcp" and sec.loopback)


def check_pin(strategy: StrategyAuth, sec: SessionSecurity) -> bool:
    """``tls_client_cert_sha256``: a verified client certificate with a listed fingerprint (never via proxy)."""
    if not strategy.pins:
        return True
    fp = sec.client_cert_sha256
    return fp is not None and not sec.proxied and fp.lower() in strategy.pins


def escape_sid(value: object) -> str:
    """Escaped, truncated identifier for DEBUG logs (never nonces, proofs or raw hello)."""
    text = value if isinstance(value, str) else repr(type(value).__name__)
    return text[:_SID_LOG_MAX].encode("ascii", "backslashreplace").decode("ascii")


def _build_strategy(sid: str, pub: PublishedStrategy, *, is_worker: bool = False) -> StrategyAuth | None:
    if pub.key_bytes is None:
        return None
    nets: list[ipaddress.IPv4Network | ipaddress.IPv6Network] | None = None
    allow_local = False
    if pub.allowed_ips is not None:
        nets = []
        for item in pub.allowed_ips:
            if item == LOCAL_SOURCE:
                allow_local = True
            else:
                nets.append(ipaddress.ip_network(item, strict=True))
    return StrategyAuth(
        strategy_id=sid,
        cfg=pub,
        key=pub.key_bytes,
        effective_rev=pub.effective_rev,
        credential_version=pub.credential_version,
        networks=tuple(nets) if nets is not None else None,
        allow_local=allow_local,
        pins=frozenset(fp.lower() for fp in pub.tls_client_cert_sha256),
        is_worker=is_worker,
    )


class Handshaker:
    """Challenge / hello / hello_ack logic for one hub (reads current immutable ConfigGeneration)."""

    def __init__(
        self,
        cfg: GatewayConfig,
        *,
        server_codecs: Sequence[str],
        quote_channel_enabled: bool = False,
        quote_channel_requires_curve: bool = False,
        get_generation: Callable[[], ConfigGeneration] | None = None,
        loaded_curve_sids: frozenset[str] | None = None,
        workers: WorkerIdentities | None = None,
    ) -> None:
        self.gateway_id = cfg.northbound_gateway_id()
        self.server_codecs: tuple[str, ...] = tuple(server_codecs)
        self.auth: tuple[str, ...] = AUTH_SCHEMES
        self.quote_channel_enabled = quote_channel_enabled
        self.quote_channel_requires_curve = quote_channel_requires_curve
        self._get_generation: Callable[[], ConfigGeneration] = (
            get_generation if get_generation is not None else (lambda: ConfigGeneration.from_legacy_config(cfg))
        )
        self._loaded_curve_sids: frozenset[str] | None = loaded_curve_sids
        self._workers = workers
        self._cached_key: tuple[int, int] = (-1, -1)
        self._cached_auth: dict[str, StrategyAuth] = {}
        # Same length as a real K: unknown strategies cost exactly the same HMAC work.
        self._dummy_key: bytes = secrets.token_bytes(32)

    @property
    def strategies(self) -> dict[str, StrategyAuth]:
        """Everyone who may connect: the published strategies and the background workers running now."""
        gen = self._get_generation()
        workers = self._workers
        key = (gen.gen_id, workers.version if workers is not None else 0)
        if key != self._cached_key:
            built: dict[str, StrategyAuth] = {}
            for sid, pub in gen.published_strategies.items():
                sa = _build_strategy(sid, pub)
                if sa is not None:
                    built[sid] = sa
            for sid, pub in workers.live.items() if workers is not None else ():
                if sid in gen.strategies or sid in gen.published_strategies:
                    continue  # the strategy was there first
                sa = _build_strategy(sid, pub, is_worker=True)
                if sa is not None:
                    built[sid] = sa
            self._cached_auth = built
            self._cached_key = key
        return self._cached_auth

    def is_hello_current(self, ok: HelloOk) -> bool:
        """Re-verify ``(effective_rev, credential_version)`` after any await / before activate (§9.5)."""
        cur = self.strategies.get(ok.strategy.strategy_id)
        if cur is None:
            return False
        return (
            cur.is_worker == ok.strategy.is_worker
            and cur.effective_rev == ok.strategy.effective_rev
            and cur.credential_version == ok.strategy.credential_version
        )

    # ------------------------------------------------------------------ challenge

    def challenge(self, s: NbSession) -> bytes:
        s.server_nonce = nb_auth.new_nonce()
        p = w.Challenge(
            proto=NB_PROTO,
            gateway_id=self.gateway_id,
            server_nonce=nb_auth.b64url_encode(s.server_nonce),
            codecs=list(self.server_codecs),  # type: ignore[arg-type]
            cb_type=s.security.cb_type,  # type: ignore[arg-type]
            auth=list(self.auth),
        )
        return encode_envelope(t=MSG_CHALLENGE, ts_us=s.clock.now_us(), codec=CODEC_JSON, p=p)

    # ------------------------------------------------------------------ step 1: structure

    def parse(self, frame: bytes) -> w.Hello | AuthReject:
        try:
            obj = decode_json_strict_nodup(frame)
        except BadFrameError:
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        v = obj.get("v")
        if type(v) is not int:
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        if v != 1:
            return AuthReject(E_UNSUPPORTED_VERSION, "version", True)
        t = obj.get("t")
        if not isinstance(t, str):
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        if t != MSG_HELLO:
            return AuthReject(E_UNAUTHENTICATED, "unauthenticated", True)
        p = obj.get("p")
        if not isinstance(p, dict):
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        try:
            hello = msgspec.convert(p, type=w.Hello, strict=True)
        except (msgspec.ValidationError, TypeError):
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        if hello.accounts is not None and len(set(hello.accounts)) != len(hello.accounts):
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        if len(set(hello.codecs)) != len(hello.codecs):
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        try:
            nb_auth.b64url_decode_32(hello.client_nonce)
            nb_auth.b64url_decode_32(hello.proof)
        except BadFrameError:
            return AuthReject(E_BAD_FRAME, "bad_frame", True)
        return hello

    # ------------------------------------------------------------------ step 2: credentials

    def candidates(self, s: NbSession, hello: w.Hello) -> list[bytes]:
        """One ``T_c`` per channel-binding candidate of this connection (count depends on the listener only)."""
        sec = s.security
        cbs: tuple[bytes, ...] = sec.cb_candidates if sec.cb_type != "none" and sec.cb_candidates else (b"",)
        params = nb_auth.params_string(
            accounts=hello.accounts,
            last_seq_map=hello.last_seq_map,
            seq_epoch=hello.seq_epoch,
            codecs=hello.codecs,
            channel_mode=hello.channel_mode,
            max_frame_bytes=hello.max_frame_bytes,
        )
        client_nonce = nb_auth.b64url_decode_32(hello.client_nonce)
        return [
            nb_auth.client_transcript(
                proto=NB_PROTO,
                gateway_id=self.gateway_id,
                server_nonce=s.server_nonce,
                server_codecs=self.server_codecs,
                auth=self.auth,
                cb_type=sec.cb_type,
                cb_data=cb,
                client_nonce=client_nonce,
                strategy_id=hello.strategy_id,
                client_instance_id=hello.client_instance_id,
                params=params,
            )
            for cb in cbs
        ]

    def verify(self, s: NbSession, hello: w.Hello) -> tuple[StrategyAuth, bytes] | AuthReject:
        strat = self.strategies.get(hello.strategy_id)
        known = strat is not None
        key = strat.key if strat is not None else self._dummy_key
        cands = self.candidates(s, hello)
        idx = nb_auth.verify_client_proof(key, cands, nb_auth.b64url_decode_32(hello.proof))
        if strat is None or idx < 0:
            return AuthReject(E_AUTH_FAILED, "proof" if known else "unknown", True)
        # Only a holder of this strategy's secret reaches the configuration-dependent checks below.
        if not check_source(strat, s.security) or (strat.is_worker and not from_this_host(s)):
            return AuthReject(E_AUTH_FAILED, "ip", True)
        if not check_pin(strat, s.security):
            return AuthReject(E_AUTH_FAILED, "pin", True)
        if s.security.curve_strategy_id is not None and s.security.curve_strategy_id != strat.strategy_id:
            return AuthReject(E_AUTH_FAILED, "pin", True)
        return strat, cands[idx]

    # ------------------------------------------------------------------ step 4: authorization (not counted)

    def _supported_modes(self, strat: StrategyAuth) -> list[str]:
        modes = ["multiplexed"]
        if self.quote_channel_enabled:
            if not self.quote_channel_requires_curve:
                modes.append("split")
            elif self._loaded_curve_sids is not None:
                if strat.strategy_id in self._loaded_curve_sids:
                    modes.append("split")
            elif strat.cfg.zmq_curve_public_keys:
                modes.append("split")
        return modes

    def authorize(self, hello: w.Hello, strat: StrategyAuth, t_c: bytes) -> HelloOk | AuthReject:
        allowed = strat.cfg.allowed_accounts
        if hello.accounts is None:
            requested = list(allowed)
        else:
            unexpected = sorted({a for a in hello.accounts if a not in allowed}, key=lambda x: x.encode())
            if unexpected:
                return AuthReject(E_FORBIDDEN, "accounts", False, {"unexpected": unexpected})
            requested = list(hello.accounts)
        supported_modes = self._supported_modes(strat)
        mode = hello.channel_mode if hello.channel_mode is not None else nb_auth.NB_DEFAULT_CHANNEL_MODE
        if mode not in supported_modes:
            return AuthReject(E_INVALID_PARAM, "channel_mode", False, {"supported": supported_modes})
        codec = negotiate_codec_strict(self.server_codecs, hello.codecs)
        if codec is None:
            return AuthReject(
                E_INVALID_PARAM, "codecs", False, {"field": "codecs", "supported": list(self.server_codecs)}
            )
        lsm = dict(hello.last_seq_map or {})
        accounts = tuple(sorted(requested, key=lambda x: x.encode()))
        if any(acc not in accounts for acc in lsm):
            return AuthReject(E_INVALID_PARAM, "last_seq_map", False, {"field": "last_seq_map"})
        return HelloOk(
            hello=hello,
            strategy=strat,
            t_c=t_c,
            accounts=accounts,
            codec=codec,
            last_seq_map=lsm,
            seq_epoch=hello.seq_epoch or "",
            client_max_frame_bytes=(
                hello.max_frame_bytes if hello.max_frame_bytes is not None else nb_auth.NB_DEFAULT_MAX_FRAME_BYTES
            ),
            channel_mode=mode,
        )

    # ------------------------------------------------------------------ frames

    def hello_ack(
        self,
        s: NbSession,
        ok: HelloOk,
        *,
        seq_epoch: str,
        hb_interval_ms: int,
        hb_timeout_ms: int,
        max_frame_bytes: int,
    ) -> bytes:
        strat = ok.strategy
        t_s = nb_auth.server_transcript(
            t_c=ok.t_c,
            session_id=s.session_id,
            codec=ok.codec,
            gateway_id=self.gateway_id,
            seq_epoch=seq_epoch,
            accounts=ok.accounts,
            can_trade=strat.cfg.can_trade,
            observe_all=strat.cfg.observe_all,
            hb_interval_ms=hb_interval_ms,
            hb_timeout_ms=hb_timeout_ms,
            max_frame_bytes=max_frame_bytes,
        )
        p = w.HelloAck(
            session_id=s.session_id,
            codec=ok.codec,  # type: ignore[arg-type]
            gateway_id=self.gateway_id,
            seq_epoch=seq_epoch,
            accounts=list(ok.accounts),
            can_trade=strat.cfg.can_trade,
            observe_all=strat.cfg.observe_all,
            hb_interval_ms=hb_interval_ms,
            hb_timeout_ms=hb_timeout_ms,
            max_frame_bytes=max_frame_bytes,
            server_us=s.clock.now_us(),
            server_proof=nb_auth.b64url_encode(nb_auth.server_proof(strat.key, t_s)),
        )
        return encode_envelope(t=MSG_HELLO_ACK, ts_us=s.clock.now_us(), codec=CODEC_JSON, p=p)

    @staticmethod
    def auth_fail(s: NbSession, code: str, data: Any = None) -> bytes:
        """``auth_fail`` (always JSON) with the fixed message text of ``code``."""
        return encode_envelope(t=MSG_AUTH_FAIL, ts_us=s.clock.now_us(), codec=CODEC_JSON, e=error_body(code, data))
