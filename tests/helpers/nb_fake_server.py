"""Scripted fake northbound server for SDK tests (real server transports + the server half of the D9 handshake).

The listener is a real ``registry.create_server`` transport (``unix``/``tcp``/``tls``/``ws``/``wss``; ``tls``/``wss``
use the runtime test PKI), so the SDK under test runs its production transports, TLS checks and WS upgrade. The
server half uses ``protocol.nb_auth`` exactly like the hub: it sends ``challenge`` (configurable ``gateway_id``,
``cb_type``, codecs, raw overrides such as duplicate keys), verifies the client ``proof`` against every configured
strategy secret and lets the test script the rest.

Usage::

    srv = FakeNbServer("tcp")                       # strategies={"alpha1": fake_secret("alpha1")}
    await srv.start()
    srv.auto_ack = {"seq_epoch": EPOCH_A}           # optional: answer every valid hello automatically
    srv.on_established = lambda c: c.replay_done_all()
    cli = sdk_client(srv, clock=FakeClock())        # GatewayClient wired to srv (secret, TLS, accounts)
    await cli.start()
    conn = await srv.accept()                       # FakeConn of the next connection
    hello = await conn.expect_hello()               # hello.p (proof checked -> conn.proof_ok)
    conn.ack(seq_epoch=EPOCH_A)                     # hello_ack + server_proof (tamper=/proof= for attacks)
    conn.event(STOCK, 1, pseq=0); conn.replay_done(STOCK, 1, owner_head=1)
    f = await conn.recv("rpc_req"); conn.rpc_resp(f.id, {"server_us": 1})
    await srv.stop()

Server-wide knobs: ``gateway_id``, ``codecs``, ``cb_type`` (``None`` = what the transport reports),
``challenge_overrides`` (merged into ``challenge.p``), ``challenge_raw`` (callable returning the raw challenge frame,
e.g. with a duplicate key), ``send_challenge`` (``False`` = silent server), ``auto_ack`` (``hello_ack`` kwargs for
every hello with a valid proof; invalid proofs get ``auth_fail{E_AUTH_FAILED}``), ``auto_auth_fail`` (``(code,
retry_after_ms)`` answered to every hello), ``on_hello(conn)`` / ``on_established(conn)`` hooks, ``rpc_handler(conn,
frame)`` (return ``p`` / raise ``GatewayError`` / return ``NO_REPLY``; may be async) and counters ``connections``,
``handshakes`` (hellos received), ``hello_times`` (``clock.mono()`` of each hello when a clock is given).

Per connection (:class:`FakeConn`): ``recv``/``received``/``expect_hello``, ``ack``, ``auth_fail``, ``event``,
``replay_done``/``replay_done_all``, ``resync``, ``hb``, ``quote``, ``account_status``, ``bye``, ``rpc_resp``,
``ping`` (server ``rpc_req{sys.ping}``), ``send_env``/``send_raw`` (framed), ``write_wire`` (raw bytes below the
framing), ``oversize_prefix`` (length prefix / WS header beyond any frame limit), ``ws_close(code)``, ``abort()``
(abrupt reset), ``close()``, ``wait_closed()``.

``RawTlsServer`` is a protocol-less TLS listener that records every decrypted byte it receives (proof that a client
wrote zero application bytes, T-NB-SDK-03/04).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import ssl
import struct
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import msgspec

from qmt_gateway.clock import Clock
from qmt_gateway.constants import NB_PROTO, NB_SCHEMES
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.enums import (
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import AckPayload, OrderSnapshot, QuoteSnapshot, TradeReport
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope, negotiate_codec_strict
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.sdk import ClientHandlers, GatewayClient, TlsClientSettings
from qmt_gateway.sdk.client import ClientHooks
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, ServerTransport, TransportOptions
from qmt_gateway.transport.tls import TlsServerSettings
from tests.helpers.nb_client import Frame, _decode_frame
from tests.helpers.pki import PkiMaterial

STOCK = "htsc_stock_01"
CREDIT = "htsc_credit_01"
EPOCH_A = "db-" + "a" * 32
EPOCH_B = "db-" + "b" * 32
NO_REPLY: Any = object()
_SEQ = [0]


def fake_secret(sid: str) -> str:
    """Deterministic 43-char base64url secret per strategy id."""
    return base64.urlsafe_b64encode(hashlib.sha256(f"qgw-fake:{sid}".encode()).digest()).rstrip(b"=").decode()


def sample_order(acc: str = STOCK, *, uid: int = 1, strategy_id: str = "alpha1", blob: int = 0) -> OrderSnapshot:
    """A valid ``OrderSnapshot``; ``blob`` adds that many bytes (large event frames)."""
    return OrderSnapshot(
        order_uid=uid,
        version=1,
        strategy_id=strategy_id,
        client_order_id=f"cid{uid}",
        account_id=acc,
        account_type=AccountType.STOCK,
        symbol="600000.SH",
        exchange="SH",
        biz=OrderBiz.BUY,
        risk_class=RiskClass.OPEN_LONG,
        side=Side.BUY,
        price_type=PriceType.LIMIT,
        price_e4=100_000,
        qty=100,
        state=OrderState.SUBMITTED,
        state_source=StateSource.GATEWAY,
        cancel_state=CancelState.NONE,
        filled_qty=0,
        filled_amount_e4=0,
        broker_tag="t",
        created_us=1,
        updated_us=1,
        tags={"blob": "x" * blob} if blob else None,
    )


def sample_payload(t: str, acc: str = STOCK, *, uid: int = 1, blob: int = 0) -> msgspec.Struct:
    order = sample_order(acc, uid=uid, blob=blob)
    if t == "ack":
        return AckPayload(kind="PLACE", accepted=True, order=order)
    if t == "trade":
        return TradeReport(
            trade_uid=uid,
            order_uid=uid,
            account_id=acc,
            symbol="600000.SH",
            exchange="SH",
            trading_day="20261202",
            price_e4=100_000,
            qty=100,
            amount_e4=10_000_000,
            broker_trade_id=f"T{uid}",
            broker_order_id=f"B{uid}",
            source="test",
            recv_us=1,
        )
    return order


class FakeConn:
    """One accepted connection of :class:`FakeNbServer` (see module docstring)."""

    def __init__(self, server: FakeNbServer, peer: PeerSession, index: int) -> None:
        self.server = server
        self.peer = peer
        self.index = index
        self.security = peer.security()
        self.server_nonce = nb_auth.new_nonce()
        self.cb_type = server.cb_type if server.cb_type is not None else self.security.cb_type
        self.challenge_p: dict[str, Any] = {
            "proto": NB_PROTO,
            "gateway_id": server.gateway_id,
            "server_nonce": nb_auth.b64url_encode(self.server_nonce),
            "codecs": list(server.codecs),
            "cb_type": self.cb_type,
            "auth": ["hmac-sha256"],
        }
        self.challenge_p.update(server.challenge_overrides)
        self.codec = CODEC_JSON
        self.frames: list[Frame] = []
        self._q: asyncio.Queue[Frame] = asyncio.Queue()
        self.hello: dict[str, Any] | None = None
        self.hello_raw: bytes | None = None
        self.proof_ok: bool | None = None
        self.strategy_id: str | None = None
        self.key: bytes | None = None
        self.t_c: bytes | None = None
        self.established = False
        self.closed = asyncio.Event()
        self.disconnect_reason: str | None = None
        self._ack_seq = 0

    # ------------------------------------------------------------------ inbound

    def _on_frame(self, frame: bytes) -> None:
        if self.hello is None and not self.established:
            self._on_hello(frame)
            return
        f = _decode_frame(frame)
        self.frames.append(f)
        self._q.put_nowait(f)
        handler = self.server.rpc_handler
        if f.t == "rpc_req" and handler is not None:
            asyncio.get_running_loop().create_task(self._answer(handler, f))

    async def _answer(self, handler: Callable[[FakeConn, Frame], Any], f: Frame) -> None:
        try:
            res = handler(self, f)
            if inspect.isawaitable(res):
                res = await res
        except GatewayError as exc:
            self.rpc_resp(f.id, e=ErrorBody(code=exc.code, msg=exc.msg, data=exc.data))
            return
        if res is not NO_REPLY:
            self.rpc_resp(f.id, {} if res is None else res)

    def _on_hello(self, frame: bytes) -> None:
        srv = self.server
        self.hello_raw = bytes(frame)
        srv.handshakes += 1
        if srv.clock is not None:
            srv.hello_times.append(srv.clock.mono())
        try:
            obj = msgspec.json.decode(frame)
            p = dict(obj["p"])
        except Exception:
            p = {}
        self.hello = p
        f = _decode_frame(frame)
        self.frames.append(f)
        self._q.put_nowait(f)
        self.proof_ok = self._verify(p)
        if srv.on_hello is not None:
            srv.on_hello(self)
        elif srv.auto_auth_fail is not None:
            code, retry = srv.auto_auth_fail
            self.auth_fail(code, retry_after_ms=retry)
        elif srv.auto_ack is not None:
            if self.proof_ok:
                self.ack(**srv.auto_ack)
            else:
                self.auth_fail("E_AUTH_FAILED")

    def _verify(self, p: Mapping[str, Any]) -> bool:
        sid = p.get("strategy_id")
        secret = self.server.strategies.get(sid) if isinstance(sid, str) else None
        if secret is None:
            return False
        try:
            params = nb_auth.params_string(
                accounts=p.get("accounts"),
                last_seq_map=p.get("last_seq_map"),
                seq_epoch=p.get("seq_epoch"),
                codecs=p["codecs"],
                channel_mode=p.get("channel_mode"),
                max_frame_bytes=p.get("max_frame_bytes"),
            )
            cb = self.security.cb_candidates[0] if self.cb_type != "none" and self.security.cb_candidates else b""
            ch = self.challenge_p
            t_c = nb_auth.client_transcript(
                proto=ch["proto"],
                gateway_id=ch["gateway_id"],
                server_nonce=self.server_nonce,
                server_codecs=ch["codecs"],
                auth=ch["auth"],
                cb_type=ch["cb_type"],
                cb_data=cb,
                client_nonce=nb_auth.b64url_decode_32(p["client_nonce"]),
                strategy_id=sid,  # type: ignore[arg-type]
                client_instance_id=p["client_instance_id"],
                params=params,
            )
            key = nb_auth.derive_key(secret)
            ok = nb_auth.verify_client_proof(key, [t_c], nb_auth.b64url_decode_32(p["proof"])) == 0
        except Exception:
            return False
        if ok:
            self.strategy_id, self.key, self.t_c = sid, key, t_c  # type: ignore[assignment]
        return ok

    def _on_disconnect(self, reason: str) -> None:
        self.disconnect_reason = reason
        self.closed.set()

    async def recv(
        self, t: str | None = None, *, pred: Callable[[Frame], bool] | None = None, timeout: float = 5.0
    ) -> Frame:
        """Next client frame of type ``t`` (and/or matching ``pred``); skipped frames stay in :attr:`frames`."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            rem = deadline - loop.time()
            if rem <= 0:
                raise asyncio.TimeoutError(f"no client frame t={t!r} within {timeout}s")
            f = await asyncio.wait_for(self._q.get(), rem)
            if (t is None or f.t == t) and (pred is None or pred(f)):
                return f

    def received(self, t: str | None = None) -> list[Frame]:
        return [f for f in self.frames if t is None or f.t == t]

    async def expect_hello(self, timeout: float = 5.0) -> dict[str, Any]:
        await self.recv("hello", timeout=timeout)
        assert self.hello is not None
        return self.hello

    async def wait_closed(self, timeout: float = 5.0) -> str | None:
        await asyncio.wait_for(self.closed.wait(), timeout)
        return self.disconnect_reason

    # ------------------------------------------------------------------ handshake replies

    def ack(
        self,
        *,
        session_id: str | None = None,
        codec: str | None = None,
        gateway_id: str | None = None,
        seq_epoch: str = EPOCH_A,
        accounts: Sequence[str] | None = None,
        can_trade: bool = True,
        observe_all: bool = False,
        hb_interval_ms: int = 1000,
        hb_timeout_ms: int = 10000,
        max_frame_bytes: int = 1048576,
        server_us: int = 0,
        tamper: Mapping[str, Any] | None = None,
        proof: str | None = None,
    ) -> dict[str, Any]:
        """Send ``hello_ack`` whose ``server_proof`` covers the untampered values; ``tamper`` overrides payload
        fields afterwards (proof no longer matches), ``proof`` replaces the proof string."""
        hello = self.hello or {}
        if codec is None:
            codec = negotiate_codec_strict(self.server.codecs, hello.get("codecs") or ["json"]) or CODEC_JSON
        accs = sorted(accounts if accounts is not None else (hello.get("accounts") or []), key=lambda a: a.encode())
        self._ack_seq += 1
        sid = session_id or f"s-fake-{self.index}-{self._ack_seq}"
        gid = gateway_id or self.challenge_p["gateway_id"]
        key = self.key or b"\0" * 32
        t_s = nb_auth.server_transcript(
            t_c=self.t_c or b"",
            session_id=sid,
            codec=codec,
            gateway_id=gid,
            seq_epoch=seq_epoch,
            accounts=accs,
            can_trade=can_trade,
            observe_all=observe_all,
            hb_interval_ms=hb_interval_ms,
            hb_timeout_ms=hb_timeout_ms,
            max_frame_bytes=max_frame_bytes,
        )
        p: dict[str, Any] = {
            "session_id": sid,
            "codec": codec,
            "gateway_id": gid,
            "seq_epoch": seq_epoch,
            "accounts": accs,
            "can_trade": can_trade,
            "observe_all": observe_all,
            "hb_interval_ms": hb_interval_ms,
            "hb_timeout_ms": hb_timeout_ms,
            "max_frame_bytes": max_frame_bytes,
            "server_us": server_us,
            "server_proof": proof or nb_auth.b64url_encode(nb_auth.server_proof(key, t_s)),
        }
        p.update(tamper or {})
        self.send_raw(msgspec.json.encode({"v": 1, "t": "hello_ack", "ts_us": 1, "p": p}))
        self.codec = codec
        self.established = True
        self.peer.mark_authenticated()
        self.peer.set_max_frame_bytes(32 << 20)
        if self.server.on_established is not None:
            self.server.on_established(self)
        return p

    def auth_fail(
        self, code: str, *, retry_after_ms: int | None = None, data: Any = None, raw: bytes | None = None
    ) -> None:
        """``auth_fail`` as the last frame, then close (``raw`` sends an arbitrary frame instead)."""
        if raw is None:
            d = data
            if retry_after_ms is not None:
                d = {"retry_after_ms": retry_after_ms}
            e: dict[str, Any] = {"code": code, "msg": "authentication failed"}
            if d is not None:
                e["data"] = d
            raw = msgspec.json.encode({"v": 1, "t": "auth_fail", "ts_us": 1, "e": e})
        self.peer.close("auth_fail", terminal=raw)

    # ------------------------------------------------------------------ session frames

    def send_raw(self, frame: bytes, prio: Prio = Prio.HI) -> None:
        self.peer.send(frame, prio)

    def encode(self, t: str, *, codec: str | None = None, **env: Any) -> bytes:
        env.setdefault("ts_us", 1765000000000001)
        return encode_envelope(t=t, codec=codec or self.codec, **env)

    def send_env(self, t: str, *, codec: str | None = None, prio: Prio = Prio.HI, **env: Any) -> None:
        self.send_raw(self.encode(t, codec=codec, **env), prio)

    def event(
        self,
        acc: str,
        seq: int,
        *,
        pseq: int = 0,
        t: str = "order_update",
        own: str | None = "alpha1",
        payload: msgspec.Struct | None = None,
        blob: int = 0,
    ) -> bytes:
        frame = self.encode(
            t, acc=acc, seq=seq, pseq=pseq, own=own, p=payload or sample_payload(t, acc, uid=seq, blob=blob)
        )
        self.send_raw(frame)
        return frame

    def replay_done(self, acc: str, seq: int, *, owner_head: int = 0) -> None:
        self.send_env("replay_done", acc=acc, seq=seq, p=w.ReplayDoneP(owner_head=owner_head))

    def replay_done_all(self, heads: Mapping[str, tuple[int, int]] | None = None) -> None:
        """``replay_done`` for every negotiated account (``heads[acc] = (head, owner_head)``, default ``(0, 0)``)."""
        for acc in sorted((self.hello or {}).get("accounts") or [], key=lambda a: a.encode()):
            head, owner_head = (heads or {}).get(acc, (0, 0))
            self.replay_done(acc, head, owner_head=owner_head)

    def resync(self, acc: str, seq: int) -> None:
        self.send_env("resync", acc=acc, seq=seq)

    def hb(self, owner_heads: Mapping[str, int] | None = None, account_heads: Mapping[str, int] | None = None) -> None:
        self.send_env(
            "hb",
            p=w.HbServer(
                owner_heads=dict(owner_heads or {}), account_heads=dict(account_heads) if account_heads else None
            ),
        )

    def quote(self, symbol: str, last_e4: int = 100_000, *, prio: Prio = Prio.HI) -> None:
        q = QuoteSnapshot(
            symbol=symbol,
            level="LEVEL_1",
            exch_ts_ms=1,
            recv_us=1,
            last_e4=last_e4,
            bid_px_e4=[last_e4],
            bid_vol=[100],
            ask_px_e4=[last_e4],
            ask_vol=[100],
            stale=False,
        )
        if prio is Prio.LO:
            self.peer.send(self.encode("quote", p=q), Prio.LO, f"q:{symbol}")
        else:
            self.send_env("quote", p=q)

    def account_status(
        self, acc: str, *, state_ver: int, readiness: str = "READY", account_type: str = "STOCK"
    ) -> None:
        self.send_env(
            "account_status",
            p={
                "account_id": acc,
                "account_type": account_type,
                "readiness": readiness,
                "state_ver": state_ver,
                "ts_us": 1,
            },
        )

    def bye(self, code: str, reason: str, data: Mapping[str, Any] | None = None) -> None:
        """``bye`` as the last frame, then an ordered graceful close."""
        p: dict[str, Any] = {"code": code, "reason": reason}
        if data is not None:
            p["data"] = dict(data)
        self.peer.close("bye", terminal=self.encode("bye", p=p))

    def rpc_resp(self, id: int | None, p: Any = None, *, e: ErrorBody | None = None) -> None:
        if e is not None:
            self.send_env("rpc_resp", id=id, e=e)
        else:
            self.send_env("rpc_resp", id=id, p={} if p is None else p)

    def ping(self, id: int = 1) -> int:
        """Server-initiated ``rpc_req{sys.ping}`` (duplicate-session liveness probe)."""
        self.send_env("rpc_req", id=id, m="sys.ping", p={})
        return id

    # ------------------------------------------------------------------ wire-level faults

    def _raw_transport(self) -> asyncio.Transport:
        tr = getattr(self.peer, "_transport", None)
        assert tr is not None, "no raw transport"
        return tr  # type: ignore[no-any-return]

    def write_wire(self, data: bytes) -> None:
        """Write bytes below the framing layer (after TLS, without length prefix / WS framing)."""
        self._raw_transport().write(data)

    def oversize_prefix(self, nbytes: int) -> None:
        """Announce a frame of ``nbytes`` (beyond the client's ``max_frame_bytes``) and send a few body bytes."""
        if self.server.scheme in ("ws", "wss"):
            header = b"\x82\x7f" + struct.pack(">Q", nbytes)
        else:
            header = struct.pack(">I", nbytes)
        self.write_wire(header + b"x" * 16)

    def ws_close(self, code: int) -> None:
        """Server WebSocket Close with ``code`` (e.g. 1002/1007/1009)."""
        fail = getattr(self.peer, "_ws_fail")
        fail(code, "test_close")

    def abort(self) -> None:
        """Abrupt reset (no terminal frame, no WS close)."""
        self._raw_transport().abort()

    def close(self, reason: str = "test") -> None:
        self.peer.close(reason)


class FakeNbServer:
    """See module docstring. Implements ``ServerHandler``."""

    def __init__(
        self,
        scheme: str = "tcp",
        *,
        pki: PkiMaterial | None = None,
        unix_dir: Path | None = None,
        listen_url: str | None = None,
        gateway_id: str = "qgw-fake",
        strategies: Mapping[str, str] | None = None,
        codecs: Sequence[str] = ("msgpack", "json"),
        cb_type: str | None = None,
        tls_settings: TlsServerSettings | None = None,
        clock: Clock | None = None,
    ) -> None:
        if listen_url is not None:
            ep = Endpoint.parse(listen_url)
            if ep.scheme != scheme:
                raise ValueError(f"listen_url scheme {ep.scheme!r} does not match scheme {scheme!r}")
        self.scheme = scheme
        self.pki = pki
        self.unix_dir = unix_dir
        self.listen_url = listen_url
        self.gateway_id = gateway_id
        self.strategies: dict[str, str] = dict(strategies or {"alpha1": fake_secret("alpha1")})
        self.codecs = list(codecs)
        self.cb_type = cb_type
        self.tls_settings = tls_settings
        self.clock = clock
        self.challenge_overrides: dict[str, Any] = {}
        self.challenge_raw: Callable[[FakeConn], bytes] | None = None
        self.send_challenge = True
        self.auto_ack: dict[str, Any] | None = None
        self.auto_auth_fail: tuple[str, int | None] | None = None
        self.on_hello: Callable[[FakeConn], None] | None = None
        self.on_established: Callable[[FakeConn], None] | None = None
        self.rpc_handler: Callable[[FakeConn, Frame], Any] | None = None
        self.conns: list[FakeConn] = []
        self.connections = 0
        self.handshakes = 0
        self.hello_times: list[float] = []
        self._by_peer: dict[int, FakeConn] = {}
        self._new: asyncio.Queue[FakeConn] = asyncio.Queue()
        self.srv: ServerTransport | None = None
        self.url = ""

    # ------------------------------------------------------------------ ServerHandler

    def on_connect(self, s: PeerSession) -> None:
        self.connections += 1
        conn = FakeConn(self, s, self.connections)
        self.conns.append(conn)
        self._by_peer[id(s)] = conn
        if self.send_challenge:
            if self.challenge_raw is not None:
                frame = self.challenge_raw(conn)
            else:
                frame = msgspec.json.encode({"v": 1, "t": "challenge", "ts_us": 1, "p": conn.challenge_p})
            s.send(frame, Prio.HI)
        self._new.put_nowait(conn)

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        conn = self._by_peer.get(id(s))
        if conn is not None:
            conn._on_frame(frame)

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        conn = self._by_peer.get(id(s))
        if conn is not None:
            conn._on_disconnect(reason)

    # ------------------------------------------------------------------ lifecycle

    def _listen_url(self) -> str:
        if self.listen_url is not None:
            return self.listen_url
        _SEQ[0] += 1
        if self.scheme == "unix":
            assert self.unix_dir is not None, "unix needs unix_dir"
            return f"unix://{self.unix_dir}/fake{_SEQ[0]}.sock"
        if self.scheme in ("ws", "wss"):
            return f"{self.scheme}://127.0.0.1:0/qgw"
        return f"{self.scheme}://127.0.0.1:0"

    async def start(self) -> FakeNbServer:
        tls = self.tls_settings
        if tls is None and self.scheme in ("tls", "wss"):
            assert self.pki is not None, "tls/wss need pki"
            tls = TlsServerSettings(cert_file=str(self.pki.server_a_cert), key_file=str(self.pki.server_a_key))
        opts = TransportOptions(auth_timeout_ms=600_000, close_flush_timeout_ms=1000, tls=tls)
        self.srv = registry.create_server(self._listen_url(), opts, self, allowed_schemes=NB_SCHEMES)
        await self.srv.start()
        self.url = self.srv.bound_address
        return self

    async def stop(self) -> None:
        if self.srv is not None:
            await self.srv.stop(0.2)
            self.srv = None

    async def __aenter__(self) -> FakeNbServer:
        return await self.start()

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    async def accept(self, timeout: float = 5.0) -> FakeConn:
        """The next accepted connection (FIFO)."""
        return await asyncio.wait_for(self._new.get(), timeout)

    def client_tls(self, **kw: Any) -> TlsClientSettings | None:
        """SDK TLS settings trusting the test CA (``tls``/``wss`` only)."""
        if self.scheme not in ("tls", "wss"):
            return None
        assert self.pki is not None
        return TlsClientSettings(ca_file=str(self.pki.ca_cert), **kw)


def sdk_client(
    server: FakeNbServer,
    *,
    strategy_id: str = "alpha1",
    accounts: Sequence[str] = (STOCK,),
    handlers: ClientHandlers | None = None,
    hooks: ClientHooks | None = None,
    **kw: Any,
) -> GatewayClient:
    """``GatewayClient`` wired to ``server`` (URL, secret, TLS trust); extra keyword arguments pass through."""
    kw.setdefault("tls", server.client_tls())
    secret = kw.pop("secret", None) or server.strategies.get(strategy_id) or fake_secret(strategy_id)
    return GatewayClient(
        server.url, strategy_id, secret, accounts=list(accounts), handlers=handlers, _hooks=hooks, **kw
    )


class RawTlsServer:
    """TLS listener without any protocol: records decrypted inbound bytes per connection."""

    def __init__(
        self,
        cert: Path,
        key: Path,
        *,
        alpn: Sequence[str] = ("qgw-nb/1",),
        max_version: ssl.TLSVersion | None = None,
    ) -> None:
        ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        ctx.load_cert_chain(str(cert), str(key))
        if max_version is not None:
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.maximum_version = max_version
        if alpn:
            ctx.set_alpn_protocols(list(alpn))
        self._ctx = ctx
        self.received: list[bytes] = []
        self.handshakes_ok = 0
        self.tcp_accepts = 0
        self._server: asyncio.AbstractServer | None = None
        self._plain: asyncio.AbstractServer | None = None
        self.port = 0

    async def _on_conn(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.handshakes_ok += 1
        buf = bytearray()
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                buf += data
        except (ConnectionError, ssl.SSLError, OSError):
            pass
        finally:
            self.received.append(bytes(buf))
            writer.close()

    async def start(self) -> RawTlsServer:
        self._server = await asyncio.start_server(self._on_conn, "127.0.0.1", 0, ssl=self._ctx)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    def url(self, scheme: str) -> str:
        return f"{scheme}://127.0.0.1:{self.port}" + ("/qgw" if scheme == "wss" else "")

    @property
    def total_bytes(self) -> int:
        return sum(len(b) for b in self.received)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None


__all__ = [
    "CREDIT",
    "EPOCH_A",
    "EPOCH_B",
    "FakeConn",
    "FakeNbServer",
    "NO_REPLY",
    "RawTlsServer",
    "STOCK",
    "fake_secret",
    "sample_order",
    "sample_payload",
    "sdk_client",
]
