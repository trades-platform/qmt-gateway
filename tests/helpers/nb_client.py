"""Raw ``qgw-nb/1`` protocol test client (NOT the SDK; Batch D builds ``qmt_gateway.sdk``).

Connects over tcp/unix/tls/ws/wss (registry clients, ``allowed_schemes=NB_SCHEMES``) or any injected
``ClientTransport`` (e.g. a fake-NPFS npipe client), receives the ``challenge``, builds a ``hello`` whose proof is
computed with ``protocol.nb_auth`` (every field overridable / omittable / ``null`` for tampering tests), verifies
``server_proof``, switches codec after ``hello_ack``, sends ``rpc_req`` and awaits ``rpc_resp`` by id, collects pushed
frames by type and observes ``bye`` / ``auth_fail`` / transport close.

Usage::

    cli = NbTestClient(url)
    await cli.connect()
    ack = await cli.handshake("alpha1", secret)          # raises HandshakeRejected on auth_fail
    resp = await cli.rpc("sys.ping")
    hb = await cli.recv_until("hb")
"""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import msgspec

from qmt_gateway.constants import NB_PROTO, NB_SCHEMES
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import CODEC_JSON, CODEC_MSGPACK, decode_envelope, encode_envelope, sniff_codec
from qmt_gateway.protocol.envelope import Envelope
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, Endpoint, Prio, TransportOptions
from qmt_gateway.transport.tls import TlsClientSettings
from qmt_gateway.transport.ws import WsClientTransport


class _Missing:
    def __repr__(self) -> str:
        return "MISSING"


MISSING: Any = _Missing()
DEFAULT_INSTANCE_ID = "inst-00000001"


class HandshakeRejected(Exception):
    def __init__(self, frame: Frame) -> None:
        e = frame.e or {}
        super().__init__(f"auth_fail {e.get('code')}")
        self.frame = frame
        self.code: str | None = e.get("code")
        self.msg: str | None = e.get("msg")
        self.data: Any = e.get("data")


@dataclass(slots=True)
class Frame:
    """One received frame: raw bytes, envelope fields and decoded ``p`` / ``e`` (plain Python values)."""

    raw: bytes
    codec: str
    t: str
    env: Envelope | None
    p: Any = None
    e: dict[str, Any] | None = None
    rx_mono: float = 0.0
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def id(self) -> int | None:
        return self.env.id if self.env is not None else None

    @property
    def acc(self) -> str | None:
        return self.env.acc if self.env is not None else None

    @property
    def seq(self) -> int | None:
        return self.env.seq if self.env is not None else None

    @property
    def code(self) -> str | None:
        return None if self.e is None else self.e.get("code")


def _decode_frame(raw: bytes) -> Frame:
    try:
        env, codec = decode_envelope(raw)
    except Exception:
        try:
            codec = sniff_codec(raw)
        except Exception:
            codec = "?"
        return Frame(raw=raw, codec=codec, t="?", env=None)
    p: Any = None
    if isinstance(env.p, msgspec.Raw):
        p = msgspec.json.decode(env.p) if codec == CODEC_JSON else msgspec.msgpack.decode(env.p)
    e = None
    if env.e is not None:
        e = {"code": env.e.code, "msg": env.e.msg}
        if env.e.data is not None:
            e["data"] = msgspec.to_builtins(env.e.data)
    return Frame(raw=raw, codec=codec, t=env.t, env=env, p=p, e=e)


def cert_sha256(der: bytes) -> bytes:
    return hashlib.sha256(der).digest()


class NbTestClient:
    """See module docstring. All methods run on the test's event loop."""

    def __init__(
        self,
        url: str,
        *,
        opts: TransportOptions | None = None,
        tls: TlsClientSettings | None = None,
        transport: ClientTransport | None = None,
        transport_factory: Callable[[NbTestClient], ClientTransport] | None = None,
    ) -> None:
        self.url = url
        self.frames: list[Frame] = []
        self._queue: asyncio.Queue[Frame] = asyncio.Queue()
        self._disconnected = asyncio.Event()
        self.disconnect_reason: str | None = None
        self.challenge: dict[str, Any] | None = None
        self.challenge_frame: Frame | None = None
        self.hello_p: dict[str, Any] | None = None
        self.hello_ack: dict[str, Any] | None = None
        self.codec: str = CODEC_JSON
        self.key: bytes | None = None
        self.t_c: bytes | None = None
        self._next_id = 0
        self._pending: dict[int, asyncio.Future[Frame]] = {}
        self.on_frame_hook: Callable[[Frame], None] | None = None
        if transport is not None:
            self.cli = transport
        elif transport_factory is not None:
            self.cli = transport_factory(self)
        else:
            o = opts or TransportOptions(tls_client=tls)
            self.cli = registry.create_client(url, o, self, allowed_schemes=NB_SCHEMES)

    # ------------------------------------------------------------------ ClientHandler

    def on_frame(self, frame: bytes) -> None:
        f = _decode_frame(frame)
        try:
            f.rx_mono = asyncio.get_running_loop().time()
        except RuntimeError:
            pass
        self.frames.append(f)
        if f.t == "rpc_resp" and f.id is not None:
            fut = self._pending.pop(f.id, None)
            if fut is not None and not fut.done():
                fut.set_result(f)
        if self.on_frame_hook is not None:
            self.on_frame_hook(f)
        self._queue.put_nowait(f)

    def on_disconnect(self, reason: str) -> None:
        if self.disconnect_reason is None:
            self.disconnect_reason = reason
        self._disconnected.set()
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(ConnectionError(f"disconnected: {reason}"))
        self._pending.clear()

    # ------------------------------------------------------------------ connection

    async def connect(self, timeout: float = 5.0, *, wait_challenge: bool = True) -> dict[str, Any] | None:
        await self.cli.connect(timeout)
        if not wait_challenge:
            return None
        f = await self.recv_until("challenge", timeout=timeout)
        self.challenge_frame = f
        self.challenge = dict(f.p)
        return self.challenge

    @property
    def closed(self) -> bool:
        return self._disconnected.is_set() or self.cli.closed

    async def wait_closed(self, timeout: float = 3.0) -> str | None:
        await asyncio.wait_for(self._disconnected.wait(), timeout)
        return self.disconnect_reason

    def close(self, reason: str = "test_done") -> None:
        self.cli.close(reason)

    def pause_reading(self) -> None:
        self.cli.pause_reading()

    def resume_reading(self) -> None:
        self.cli.resume_reading()

    # ------------------------------------------------------------------ handshake

    def server_cb_data(self) -> bytes:
        """``cb_data`` as this client sees it: leaf-cert SHA-256 for ``qgw-cert-sha256``, else empty."""
        ch = self.challenge or {}
        if ch.get("cb_type") != "qgw-cert-sha256":
            return b""
        cands = self.cli.security().cb_candidates
        return cands[0] if cands else b""

    def build_hello(
        self,
        strategy_id: str,
        secret: str,
        *,
        client_instance_id: str = DEFAULT_INSTANCE_ID,
        accounts: Any = MISSING,
        last_seq_map: Any = MISSING,
        seq_epoch: Any = MISSING,
        codecs: Any = ("json",),
        channel_mode: Any = MISSING,
        max_frame_bytes: Any = MISSING,
        sdk: Any = MISSING,
        client_nonce: bytes | None = None,
        cb_data: bytes | None = None,
        challenge_overrides: Mapping[str, Any] | None = None,
        p_overrides: Mapping[str, Any] | None = None,
        omit: tuple[str, ...] = (),
        proof: str | None = None,
    ) -> dict[str, Any]:
        """``hello.p`` with a proof over the canonical transcript. ``MISSING`` omits a field, ``None`` sends
        ``null``. ``challenge_overrides`` changes the challenge view used for the proof (tampering tests);
        ``p_overrides``/``omit`` change the sent payload *after* the proof was computed."""
        ch = dict(self.challenge or {})
        ch.update(challenge_overrides or {})
        nonce = client_nonce if client_nonce is not None else nb_auth.new_nonce()
        p: dict[str, Any] = {
            "strategy_id": strategy_id,
            "client_instance_id": client_instance_id,
            "client_nonce": nb_auth.b64url_encode(nonce),
            "codecs": list(codecs),
        }
        for name, value in (
            ("accounts", accounts),
            ("last_seq_map", last_seq_map),
            ("seq_epoch", seq_epoch),
            ("channel_mode", channel_mode),
            ("max_frame_bytes", max_frame_bytes),
            ("sdk", sdk),
        ):
            if value is not MISSING:
                p[name] = list(value) if isinstance(value, tuple) else value
        params = nb_auth.params_string(
            accounts=p.get("accounts"),
            last_seq_map=p.get("last_seq_map"),
            seq_epoch=p.get("seq_epoch"),
            codecs=p["codecs"],
            channel_mode=p.get("channel_mode"),
            max_frame_bytes=p.get("max_frame_bytes"),
        )
        key = nb_auth.derive_key(secret)
        t_c = nb_auth.client_transcript(
            proto=ch.get("proto", NB_PROTO),
            gateway_id=ch.get("gateway_id", ""),
            server_nonce=nb_auth.b64url_decode_32(ch["server_nonce"]),
            server_codecs=ch.get("codecs", []),
            auth=ch.get("auth", []),
            cb_type=ch.get("cb_type", "none"),
            cb_data=self.server_cb_data() if cb_data is None else cb_data,
            client_nonce=nonce,
            strategy_id=strategy_id,
            client_instance_id=client_instance_id,
            params=params,
        )
        p["proof"] = proof if proof is not None else nb_auth.b64url_encode(nb_auth.client_proof(key, t_c))
        for k, v in (p_overrides or {}).items():
            p[k] = v
        for k in omit:
            p.pop(k, None)
        self.key, self.t_c = key, t_c
        self.hello_p = p
        return p

    @staticmethod
    def hello_frame(p: Any, *, v: Any = 1, t: str = "hello", ts_us: int = 1765000000000123) -> bytes:
        return msgspec.json.encode({"v": v, "t": t, "ts_us": ts_us, "p": p})

    def send_hello(self, strategy_id: str, secret: str, **kw: Any) -> dict[str, Any]:
        p = self.build_hello(strategy_id, secret, **kw)
        self.send_raw(self.hello_frame(p))
        return p

    async def recv_handshake_reply(self, timeout: float = 3.0) -> Frame:
        return await self.recv_until(pred=lambda f: f.t in ("hello_ack", "auth_fail", "bye"), timeout=timeout)

    def verify_hello_ack(self, f: Frame) -> dict[str, Any]:
        ack = dict(f.p)
        assert self.key is not None and self.t_c is not None and self.challenge is not None
        if ack.get("gateway_id") != self.challenge.get("gateway_id"):
            raise AssertionError("hello_ack.gateway_id differs from challenge.gateway_id")
        t_s = nb_auth.server_transcript(
            t_c=self.t_c,
            session_id=ack["session_id"],
            codec=ack["codec"],
            gateway_id=ack["gateway_id"],
            seq_epoch=ack["seq_epoch"],
            accounts=ack["accounts"],
            can_trade=ack["can_trade"],
            observe_all=ack["observe_all"],
            hb_interval_ms=ack["hb_interval_ms"],
            hb_timeout_ms=ack["hb_timeout_ms"],
            max_frame_bytes=ack["max_frame_bytes"],
        )
        if not nb_auth.verify_server_proof(self.key, t_s, nb_auth.b64url_decode_32(ack["server_proof"])):
            raise AssertionError("server_proof verification failed")
        return ack

    async def handshake(self, strategy_id: str, secret: str, *, timeout: float = 3.0, **kw: Any) -> dict[str, Any]:
        """Send ``hello``; return the verified ``hello_ack.p`` (codec switched) or raise :class:`HandshakeRejected`."""
        if self.challenge is None:
            await self.connect(timeout)
        self.send_hello(strategy_id, secret, **kw)
        f = await self.recv_handshake_reply(timeout)
        if f.t != "hello_ack":
            raise HandshakeRejected(f)
        ack = self.verify_hello_ack(f)
        self.hello_ack = ack
        self.codec = ack["codec"]
        return ack

    # ------------------------------------------------------------------ session frames

    def send_raw(self, frame: bytes, prio: Prio = Prio.HI) -> None:
        self.cli.send(frame, prio=prio)

    def encode(self, t: str, *, codec: str | None = None, ts_us: int = 1765000000000001, **env: Any) -> bytes:
        return encode_envelope(t=t, ts_us=ts_us, codec=codec or self.codec, **env)

    def send_env(self, t: str, *, codec: str | None = None, **env: Any) -> None:
        self.send_raw(self.encode(t, codec=codec, **env))

    def next_id(self) -> int:
        self._next_id += 1
        return self._next_id

    def send_rpc(self, method: str, params: Any = None, *, id: int | None = None, codec: str | None = None) -> int:
        rid = self.next_id() if id is None else id
        self.send_env("rpc_req", codec=codec, id=rid, m=method, p={} if params is None else params)
        return rid

    async def rpc(
        self, method: str, params: Any = None, *, id: int | None = None, timeout: float = 3.0, codec: str | None = None
    ) -> Frame:
        rid = self.next_id() if id is None else id
        fut: asyncio.Future[Frame] = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        self.send_rpc(method, params, id=rid, codec=codec)
        return await asyncio.wait_for(fut, timeout)

    def reply_server_rpc(self, f: Frame, p: Any = None) -> None:
        """Answer a server-initiated ``rpc_req`` (``sys.ping`` liveness probe)."""
        self.send_env("rpc_resp", id=f.id, p={"server_us": 0} if p is None else p)

    def send_hb(self, last_seq_map: Mapping[str, int] | None = None) -> None:
        self.send_env("hb", p={} if last_seq_map is None else {"last_seq_map": dict(last_seq_map)})

    # ------------------------------------------------------------------ receive

    async def recv(self, timeout: float = 2.0) -> Frame:
        return await asyncio.wait_for(self._queue.get(), timeout)

    async def recv_until(
        self, t: str | None = None, *, pred: Callable[[Frame], bool] | None = None, timeout: float = 2.0
    ) -> Frame:
        """Next queued frame of type ``t`` (and/or matching ``pred``); other frames stay in :attr:`frames`."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            rem = deadline - loop.time()
            if rem <= 0:
                raise asyncio.TimeoutError(f"no frame t={t!r} within {timeout}s")
            f = await asyncio.wait_for(self._queue.get(), rem)
            if (t is None or f.t == t) and (pred is None or pred(f)):
                return f

    def received(self, t: str | None = None) -> list[Frame]:
        return [f for f in self.frames if t is None or f.t == t]

    def drain(self) -> list[Frame]:
        out: list[Frame] = []
        while not self._queue.empty():
            out.append(self._queue.get_nowait())
        return out


class ProxyWsClientTransport(WsClientTransport):
    """Test-only ``ws://`` client that also sends raw edge-proxy headers (``X-QGW-Proxy-Secret`` and
    ``X-Forwarded-For``), which the production client refuses to set (it emulates the same-host proxy hop)."""

    def __init__(
        self,
        url: str,
        opts: TransportOptions,
        handler: ClientHandler,
        *,
        raw_headers: tuple[tuple[str, str], ...] = (),
    ) -> None:
        super().__init__(Endpoint.parse(url), opts, handler)
        self._raw_headers = raw_headers

    def build_request(self, key: str) -> bytes:
        base = super().build_request(key)
        extra = "".join(f"{n}: {v}\r\n" for n, v in self._raw_headers).encode("latin-1")
        return base[:-2] + extra + b"\r\n"


def proxy_transport_factory(
    url: str, *, secret: str | None, xff: tuple[str, ...] = (), opts: TransportOptions | None = None
) -> Callable[[NbTestClient], ClientTransport]:
    """``transport_factory`` for :class:`NbTestClient` connecting through the trusted-proxy pipeline."""
    headers: list[tuple[str, str]] = []
    if secret is not None:
        headers.append(("X-QGW-Proxy-Secret", secret))
    headers.extend(("X-Forwarded-For", x) for x in xff)

    def make(cli: NbTestClient) -> ClientTransport:
        return ProxyWsClientTransport(url, opts or TransportOptions(), cli, raw_headers=tuple(headers))

    return make


def msgpack_hello_frame(p: Any) -> bytes:
    """``hello`` encoded as MessagePack (must be rejected with ``E_BAD_FRAME``)."""
    return msgspec.msgpack.encode({"v": 1, "t": "hello", "ts_us": 1765000000000123, "p": p})


__all__ = [
    "CODEC_JSON",
    "CODEC_MSGPACK",
    "DEFAULT_INSTANCE_ID",
    "Frame",
    "HandshakeRejected",
    "MISSING",
    "NbTestClient",
    "ProxyWsClientTransport",
    "cert_sha256",
    "msgpack_hello_frame",
    "proxy_transport_factory",
]
