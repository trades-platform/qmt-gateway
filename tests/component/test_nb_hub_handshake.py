"""Northbound hub: sessions, challenge, handshake and failure handling (tasks §13.1/§13.2).

T-NB-PRO-05, T-NB-PRO-06, T-NB-PRO-07, T-NB-PRO-08, T-NB-AUTH-09 .. T-NB-AUTH-29, T-NB-AUTH-41, T-NB-AUTH-42,
T-NB-AUTH-43. Real ``GatewayService`` + ``ScriptedAgent`` + FakeClock; the hub runs with ``run_ticker=False`` and time
only moves through ``NbHarness.advance`` (clock + one ``tick()``).
"""

from __future__ import annotations

import asyncio
import logging
import random
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qmt_gateway.constants import (
    E_AUTH_FAILED,
    E_BAD_FRAME,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_UNAUTHENTICATED,
    E_UNSUPPORTED_VERSION,
    NB_PROTO,
)
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.northbound import handshake as hs_mod
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import decode_json_strict_nodup
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import Frame, HandshakeRejected, NbTestClient, msgpack_hello_frame, proxy_transport_factory
from tests.helpers.nb_harness import CREDIT, STOCK, FakeNpipe, NbHarness, secret_for
from tests.helpers.pki import PkiMaterial

RELAXED: dict[str, Any] = {"auth_fail_ban": {"max_failures": 1000}}
GOLDEN_HS = Path(__file__).resolve().parents[1] / "fixtures" / "wire_golden" / "northbound" / "handshake"
PROXY_SECRET = secret_for("edge-proxy")
B64_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"


def _fails(h: NbHarness, reason: str | None = None) -> float:
    prefix = "nb_auth_fail_total{reason="
    return sum(
        v for k, v in h.metrics().items() if k.startswith(prefix) and (reason is None or k == f"{prefix}{reason}}}")
    )


def _source_failures(h: NbHarness, key: str = "127.0.0.1", pool: str = "local") -> int:
    return len(h.hub.pools[pool]._failures.get(key, ()))


def _preauth(h: NbHarness) -> list[NbSession]:
    return [s for s in h.hub.sessions() if s.state is not NbState.ACTIVE]


async def _session_in(h: NbHarness, state: NbState, n: int = 1) -> list[NbSession]:
    await h.wait_until(lambda: len([s for s in h.hub.sessions() if s.state is state]) >= n)
    return [s for s in h.hub.sessions() if s.state is state]


async def _auth_fail(h: NbHarness, cli: NbTestClient, *, total_ms: float = 600) -> Frame:
    """Advance past the 200-500 ms failure delay (100 ms ticks) and return the client's ``auth_fail``."""
    await h.wait_state(cli, NbState.PREAUTH_FAIL_DELAY, NbState.CLOSED)
    h.advance_steps(total_ms)
    f = await cli.recv_until("auth_fail", timeout=3.0)
    await cli.wait_closed()
    return f


def _proxied(h: NbHarness, xff: str, listener: int) -> NbTestClient:
    url = h.url(listener)
    return h.client(url=url, transport_factory=proxy_transport_factory(url, secret=PROXY_SECRET, xff=(xff,)))


def _tail_bits(text: str) -> str:
    """Same 32 decoded bytes, but a non-zero redundant low bit in the last base64url character."""
    idx = B64_ALPHABET.index(text[-1])
    return text[:-1] + B64_ALPHABET[(idx & ~3) | 1]


# ============================================================================================ §13.1


async def test_nb_pro_05_challenge_sent_immediately_with_all_fields(tmp_path: Path) -> None:
    """T-NB-PRO-05: the first frame on tcp and ws is a strict-JSON ``challenge`` with every field, sent without any
    client byte or clock movement; each connection gets its own 32-byte nonce."""
    listeners = [{"url": "tcp://127.0.0.1:0"}, {"url": "ws://127.0.0.1:0/qgw"}]
    async with NbHarness(tmp_path, listeners=listeners) as h:
        nonces: set[str] = set()
        for listener in (0, 0, 1, 1):
            cli = h.client(listener)
            ch = await cli.connect()
            assert ch is not None
            first = cli.frames[0]
            assert first.t == "challenge" and first.raw[:1] == b"{"
            obj = decode_json_strict_nodup(first.raw)
            assert set(obj) == {"v", "t", "ts_us", "p"} and obj["v"] == 1
            p = msgspec.convert(obj["p"], type=w.Challenge, strict=True)
            assert set(ch) == {"proto", "gateway_id", "server_nonce", "codecs", "cb_type", "auth"}
            assert p.proto == NB_PROTO and p.gateway_id == "qgw-test"
            assert p.codecs == ["msgpack", "json"] and p.cb_type == "none" and p.auth == ["hmac-sha256"]
            assert len(nb_auth.b64url_decode_32(p.server_nonce)) == 32
            nonces.add(p.server_nonce)
            assert len(cli.frames) == 1
        assert len(nonces) == 4
        assert all(s.state is NbState.PREAUTH for s in h.hub.sessions())


async def test_nb_pro_06_preauth_deadline_closes_and_counts_once(tmp_path: Path) -> None:
    """T-NB-PRO-06: a silent connection is closed exactly at ``accepted + auth_timeout_ms`` (FakeClock) and the
    source is charged exactly one failure, never again afterwards."""
    async with NbHarness(tmp_path) as h:
        cli = h.client()
        await cli.connect()
        (s,) = _preauth(h)
        assert s.deadline == pytest.approx(s.accepted_mono + 5.0)
        h.clock.advance(s.deadline - 0.001 - h.clock.mono())
        h.tick()
        assert s.state is NbState.PREAUTH and not cli.closed
        assert h.metric("nb_preauth_active{pool=local}") == 1
        h.clock.advance(s.deadline - h.clock.mono())
        h.tick()
        assert s.state is NbState.CLOSED
        await cli.wait_closed()
        assert cli.received("auth_fail") == [] and cli.received("hello_ack") == []
        assert _fails(h, "timeout") == 1 and _fails(h) == 1
        assert _source_failures(h) == 1
        h.advance_steps(2000)
        await h.settle()
        assert _fails(h) == 1 and _source_failures(h) == 1
        assert h.hub.sessions() == []
        assert h.hub.pools["local"].preauth_connections == 0
        assert h.metric("nb_preauth_active{pool=local}") == 0


async def test_nb_pro_07_buffered_frames_after_close_are_not_processed(tmp_path: Path) -> None:
    """T-NB-PRO-07: after a session is closed, inbound frames still delivered by the transport are dropped, and an
    RPC whose task had not started yet is cancelled without side effects."""
    async with NbHarness(tmp_path) as h:
        placed: list[Any] = []
        real_place = h.svc.place_order

        async def counting_place(ctx: Any, cmd: Any) -> Any:
            placed.append(cmd)
            return await real_place(ctx, cmd)

        h.svc.place_order = counting_place  # type: ignore[method-assign]
        order = {
            "account_id": STOCK,
            "client_order_id": "c-1",
            "biz": "BUY",
            "symbol": "600000.SH",
            "qty": 100,
            "price_e4": 100000,
        }
        cli = await h.connect()
        s = h.hub.active["alpha1"]
        req = cli.encode("rpc_req", id=7, m="place_order", p=order)

        # (a) buffered frame delivered after the hub closed the session
        h.hub.close_bad_frame(s)
        assert s.state is NbState.CLOSED and "alpha1" not in h.hub.active
        h.hub.on_frame(s.peer, req)
        assert s.rpc_tasks == {}
        await cli.wait_closed()

        # (b) RPC accepted, then the session closes in the same turn before the task ran
        cli2 = await h.connect()
        s2 = h.hub.active["alpha1"]
        h.hub.on_frame(s2.peer, cli2.encode("rpc_req", id=8, m="place_order", p=order))
        task = s2.rpc_tasks[8]
        h.hub.close_sessions(strategy_id="alpha1")
        assert task.cancelled() or task.cancelling()
        await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled()
        await cli2.wait_closed()
        await h.settle()
        assert placed == []
        assert h.svc.open_order_counts_by_strategy() == {}
        assert all(f.t != "rpc_resp" for f in (*cli.frames, *cli2.frames))


async def test_nb_pro_08_admission_closed_rejects_and_counts(tmp_path: Path) -> None:
    """T-NB-PRO-08: with ``admission_open=False`` a connection is closed at accept with no protocol frame and
    ``nb_conn_rejected_total{reason=admission_closed}``; no failure and no session object; reopening admits again."""
    async with NbHarness(tmp_path) as h:
        h.hub.set_admission(False)
        cli = h.client()
        await cli.connect(wait_challenge=False)
        await cli.wait_closed()
        assert cli.frames == []
        assert h.metric("nb_conn_rejected_total{pool=local,reason=admission_closed}") == 1
        assert _fails(h) == 0 and h.hub.sessions() == []
        assert h.hub.pools["local"].total_connections == 0
        h.hub.set_admission(True)
        ok = await h.connect()
        assert ok.hello_ack is not None
        assert h.metric("nb_conn_rejected_total{pool=local,reason=admission_closed}") == 1


# ============================================================================================ §13.2


async def test_nb_auth_09_valid_handshake(tmp_path: Path) -> None:
    """T-NB-AUTH-09: valid hello → hello_ack with every field and a verifiable ``server_proof`` before any other
    session frame; codec switch to MessagePack; strategy CallerContext; preauth slot released; frame limit raised."""
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "alpha2": {}}) as h:
        cli = await h.connect("alpha1", codecs=("msgpack", "json"), sdk="qgw-sdk-py/0.0.0-test")
        ack = cli.hello_ack
        assert ack is not None
        assert set(ack) == {
            "session_id", "codec", "gateway_id", "seq_epoch", "accounts", "can_trade", "observe_all",
            "hb_interval_ms", "hb_timeout_ms", "max_frame_bytes", "server_us", "server_proof",
        }  # fmt: skip
        msgspec.convert(ack, type=w.HelloAck, strict=True)
        assert ack["codec"] == "msgpack" and ack["gateway_id"] == "qgw-test"
        assert ack["seq_epoch"] == h.svc.seq_epoch
        assert ack["accounts"] == [CREDIT, STOCK] and ack["can_trade"] is True and ack["observe_all"] is False
        assert (ack["hb_interval_ms"], ack["hb_timeout_ms"], ack["max_frame_bytes"]) == (1000, 10000, 1048576)
        kinds = [f.t for f in cli.frames]
        assert kinds[:2] == ["challenge", "hello_ack"]
        assert cli.frames[1].codec == "json"
        assert all(f.codec == "msgpack" for f in cli.frames[2:])

        s = h.hub.active["alpha1"]
        assert s.state is NbState.ACTIVE and s.session_id == ack["session_id"]
        ctx = s.ctx
        assert ctx is not None
        assert ctx.caller_id == f"strategy:alpha1:{s.session_id}" and ctx.caller_kind == "strategy"
        assert ctx.allowed_accounts == frozenset({STOCK, CREDIT}) and ctx.allowed_owners == frozenset({"alpha1"})
        assert ctx.can_trade and not ctx.observe_all
        assert h.hub.pools["local"].preauth_connections == 0
        assert h.hub.pools["local"].total_connections == 1

        resp = await cli.rpc("sys.ping", {"pad": "x" * 30000})
        assert resp.codec == "msgpack" and resp.e is None and isinstance(resp.p["server_us"], int)

        # any covered field changed by a forwarder breaks the client-side server_proof check
        for key, value in (("seq_epoch", "db-" + "f" * 32), ("hb_interval_ms", 60000), ("can_trade", False)):
            tampered = Frame(raw=b"", codec="json", t="hello_ack", env=None, p={**ack, key: value})
            with pytest.raises(AssertionError):
                cli.verify_hello_ack(tampered)

        json_cli = await h.connect("alpha2", codecs=("json",))
        assert json_cli.hello_ack is not None and json_cli.hello_ack["codec"] == "json"
        assert (await json_cli.rpc("sys.ping")).codec == "json"


async def test_nb_auth_10_replayed_hello_fails(tmp_path: Path) -> None:
    """T-NB-AUTH-10: a hello captured for one connection's nonce fails on another connection (E_AUTH_FAILED)."""
    async with NbHarness(tmp_path, northbound=RELAXED) as h:
        victim = h.client()
        await victim.connect()
        captured = victim.hello_frame(victim.build_hello("alpha1", h.secret("alpha1")))
        attacker = h.client()
        await attacker.connect()
        attacker.send_raw(captured)
        f = await _auth_fail(h, attacker)
        assert f.code == E_AUTH_FAILED and f.e == {"code": E_AUTH_FAILED, "msg": "authentication failed"}
        assert _fails(h, "proof") == 1
        # the legitimate owner of that nonce still authenticates with a fresh hello
        victim.send_raw(victim.hello_frame(victim.build_hello("alpha1", h.secret("alpha1"))))
        reply = await victim.recv_handshake_reply()
        assert reply.t == "hello_ack"


async def test_nb_auth_11_unknown_strategy_and_wrong_secret_indistinguishable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-AUTH-11: unknown strategy vs. wrong secret of a strategy with 64 CIDRs and a cert pin: byte-identical
    auth_fail, equal HMAC and compare counts, and zero source/pin checks for both."""
    strategies = {
        "alpha1": {},
        "beta": {
            "allowed_ips": [f"10.{i}.0.0/16" for i in range(64)],
            "tls_client_cert_sha256": ["ab" * 32],
        },
    }
    async with NbHarness(tmp_path, strategies=strategies, northbound=RELAXED, fail_delay_range=(0.3, 0.3)) as h:
        c_unknown, c_wrong, c_ok = h.client(), h.client(), h.client()
        for c in (c_unknown, c_wrong, c_ok):
            await c.connect()
        f_unknown = c_unknown.hello_frame(c_unknown.build_hello("ghost", secret_for("ghost")))
        f_wrong = c_wrong.hello_frame(c_wrong.build_hello("beta", secret_for("not-beta")))
        f_ok = c_ok.hello_frame(c_ok.build_hello("beta", h.secret("beta")))

        counts = {"hmac": 0, "cmp": 0, "src": 0, "pin": 0}
        real_hmac, real_cmp = nb_auth._hmac_sha256, nb_auth._compare
        real_src, real_pin = hs_mod.check_source, hs_mod.check_pin

        def c_hmac(key: bytes, msg: bytes) -> bytes:
            counts["hmac"] += 1
            return real_hmac(key, msg)

        def c_cmp(a: bytes, b: bytes) -> bool:
            counts["cmp"] += 1
            return real_cmp(a, b)

        def c_src(strategy: Any, sec: Any) -> bool:
            counts["src"] += 1
            return real_src(strategy, sec)

        def c_pin(strategy: Any, sec: Any) -> bool:
            counts["pin"] += 1
            return real_pin(strategy, sec)

        monkeypatch.setattr(nb_auth, "_hmac_sha256", c_hmac)
        monkeypatch.setattr(nb_auth, "_compare", c_cmp)
        monkeypatch.setattr(hs_mod, "check_source", c_src)
        monkeypatch.setattr(hs_mod, "check_pin", c_pin)

        snaps = []
        for n, (cli, frame) in enumerate(((c_unknown, f_unknown), (c_wrong, f_wrong), (c_ok, f_ok)), start=1):
            for k in counts:
                counts[k] = 0
            cli.send_raw(frame)
            await _session_in(h, NbState.PREAUTH_FAIL_DELAY, n)
            snaps.append(dict(counts))
        assert snaps[0] == snaps[1] == {"hmac": 1, "cmp": 1, "src": 0, "pin": 0}
        # positive control: the secret holder reaches the (failing) source check, the pin check is not needed
        assert snaps[2] == {"hmac": 1, "cmp": 1, "src": 1, "pin": 0}

        h.advance(300)
        fa = await c_unknown.recv_until("auth_fail")
        fb = await c_wrong.recv_until("auth_fail")
        fc = await c_ok.recv_until("auth_fail")
        assert fa.raw == fb.raw == fc.raw
        assert fa.e == {"code": E_AUTH_FAILED, "msg": "authentication failed"}
        assert (_fails(h, "unknown"), _fails(h, "proof"), _fails(h, "ip")) == (1, 1, 1)


async def test_nb_auth_12_tampered_hello_parameters_fail(tmp_path: Path) -> None:
    """T-NB-AUTH-12: changing any proof-covered hello parameter after the proof was computed fails (E_AUTH_FAILED)."""
    strategies = {"alpha1": {}, "alpha2": {}}
    cases: list[tuple[str, dict[str, Any], dict[str, Any], tuple[str, ...]]] = [
        ("accounts", {"accounts": [STOCK]}, {"accounts": [CREDIT]}, ()),
        ("accounts_omitted", {"accounts": [STOCK, CREDIT]}, {}, ("accounts",)),
        ("last_seq_map", {"last_seq_map": {STOCK: 5}}, {"last_seq_map": {STOCK: 6}}, ()),
        ("seq_epoch", {"seq_epoch": ""}, {"seq_epoch": "db-" + "0" * 32}, ()),
        ("codecs", {"codecs": ("json", "msgpack")}, {"codecs": ["msgpack", "json"]}, ()),
        ("channel_mode", {"channel_mode": "multiplexed"}, {"channel_mode": "multiplexed2"}, ()),
        ("max_frame_bytes", {"max_frame_bytes": 2097152}, {"max_frame_bytes": 4194304}, ()),
        ("client_instance_id", {}, {"client_instance_id": "inst-99999999"}, ()),
        ("client_nonce", {}, {"client_nonce": nb_auth.b64url_encode(nb_auth.new_nonce())}, ()),
        ("strategy_id", {}, {"strategy_id": "alpha2"}, ()),
    ]
    async with NbHarness(tmp_path, strategies=strategies, northbound=RELAXED) as h:
        clients = []
        for _name, kw, overrides, omit in cases:
            cli = h.client()
            await cli.connect()
            cli.send_hello("alpha1", h.secret("alpha1"), p_overrides=overrides, omit=omit, **kw)
            clients.append(cli)
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, len(cases))
        h.advance_steps(600)
        for (name, *_rest), cli in zip(cases, clients, strict=True):
            f = await cli.recv_until("auth_fail")
            assert f.code == E_AUTH_FAILED, name
        assert _fails(h, "proof") == len(cases)
        ok = await h.connect("alpha1", accounts=[STOCK], last_seq_map={STOCK: 5}, max_frame_bytes=2097152)
        assert ok.hello_ack is not None and ok.hello_ack["accounts"] == [STOCK]


async def test_nb_auth_13_tampered_challenge_declaration_fails(tmp_path: Path) -> None:
    """T-NB-AUTH-13: a proof over a forwarder-modified challenge (``codecs`` → ``["json"]``, and likewise ``auth`` /
    ``gateway_id``) does not verify against the server's own challenge."""
    async with NbHarness(tmp_path, northbound=RELAXED) as h:
        overrides = [{"codecs": ["json"]}, {"auth": ["hmac-sha256", "x"]}, {"gateway_id": "qgw-other"}]
        clients = []
        for ov in overrides:
            cli = h.client()
            await cli.connect()
            cli.send_hello("alpha1", h.secret("alpha1"), challenge_overrides=ov)
            clients.append(cli)
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, len(clients))
        h.advance_steps(600)
        for cli in clients:
            assert (await cli.recv_until("auth_fail")).code == E_AUTH_FAILED
        assert _fails(h, "proof") == len(clients)


async def test_nb_auth_14_first_frame_not_hello_is_unauthenticated(tmp_path: Path) -> None:
    """T-NB-AUTH-14: a business ``rpc_req`` as first frame → ``auth_fail{E_UNAUTHENTICATED}``; no handler runs."""
    async with NbHarness(tmp_path) as h:
        calls: list[Any] = []
        real = h.hub.rpc.on_request

        def counting(*a: Any) -> None:
            calls.append(a)
            real(*a)

        h.hub.rpc.on_request = counting  # type: ignore[method-assign]
        cli = h.client()
        await cli.connect()
        params = {"account_id": STOCK, "client_order_id": "x1", "biz": "BUY", "symbol": "600000.SH", "qty": 100}
        cli.send_env("rpc_req", id=1, m="place_order", p=params)
        f = await _auth_fail(h, cli)
        assert f.e == {"code": E_UNAUTHENTICATED, "msg": "unauthenticated"}
        assert calls == [] and h.svc.open_order_counts_by_strategy() == {}
        assert _fails(h, "unauthenticated") == 1


async def test_nb_auth_15_second_hello_during_fail_delay_closes_counted_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-AUTH-15: a second hello during the failure delay closes the connection without any reply; it is never
    verified and the failure stays counted once."""
    async with NbHarness(tmp_path) as h:
        cli = h.client()
        await cli.connect()
        cli.send_hello("alpha1", secret_for("wrong"))
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY)
        compares = []
        real_cmp = nb_auth._compare
        monkeypatch.setattr(nb_auth, "_compare", lambda a, b: compares.append(1) or real_cmp(a, b))
        cli.send_raw(cli.hello_frame(cli.build_hello("alpha1", h.secret("alpha1"))))
        await cli.wait_closed()
        await h.settle()
        assert cli.received("auth_fail") == [] and cli.received("hello_ack") == []
        h.advance_steps(1000)
        await h.settle()
        assert compares == []
        assert _fails(h) == 1 and _fails(h, "proof") == 1 and _source_failures(h) == 1


async def test_nb_auth_16_msgpack_hello_is_bad_frame(tmp_path: Path) -> None:
    """T-NB-AUTH-16: a MessagePack-encoded hello → ``auth_fail{E_BAD_FRAME}`` (handshake frames are JSON only)."""
    async with NbHarness(tmp_path) as h:
        cli = h.client()
        await cli.connect()
        cli.send_raw(msgpack_hello_frame(cli.build_hello("alpha1", h.secret("alpha1"))))
        f = await _auth_fail(h, cli)
        assert f.e == {"code": E_BAD_FRAME, "msg": "bad frame"}
        assert _fails(h, "bad_frame") == 1


async def test_nb_auth_17_duplicate_keys_are_bad_frame(tmp_path: Path) -> None:
    """T-NB-AUTH-17: duplicate keys at the top level, inside ``p`` and nested, and depth 33 → ``E_BAD_FRAME``."""
    names = ("neg_hello_dup_top_level", "neg_hello_dup_key", "neg_hello_dup_nested", "neg_hello_depth_33")
    async with NbHarness(tmp_path, northbound=RELAXED) as h:
        clients = []
        for name in names:
            cli = h.client()
            await cli.connect()
            cli.send_raw((GOLDEN_HS / f"{name}.json").read_bytes().rstrip(b"\n"))
            clients.append(cli)
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, len(names))
        h.advance_steps(600)
        for cli in clients:
            assert (await cli.recv_until("auth_fail")).code == E_BAD_FRAME
        assert _fails(h, "bad_frame") == len(names)


async def test_nb_auth_18_nonce_length_and_tail_bits_are_bad_frame(tmp_path: Path) -> None:
    """T-NB-AUTH-18: a 16-byte nonce, non-zero base64url tail bits (nonce or proof) and padding → ``E_BAD_FRAME``."""
    async with NbHarness(tmp_path, northbound=RELAXED) as h:
        clients = []
        mutations: list[Callable[[dict[str, Any]], None]] = [
            lambda p: p.__setitem__("client_nonce", nb_auth.b64url_encode(b"\x01" * 16)),
            lambda p: p.__setitem__("client_nonce", _tail_bits(p["client_nonce"])),
            lambda p: p.__setitem__("proof", _tail_bits(p["proof"])),
            lambda p: p.__setitem__("proof", p["proof"] + "="),
        ]
        for mutate in mutations:
            cli = h.client()
            await cli.connect()
            p = cli.build_hello("alpha1", h.secret("alpha1"), client_nonce=b"\x07" * 31 + b"\x09")
            mutate(p)
            cli.send_raw(cli.hello_frame(p))
            clients.append(cli)
        canonical = nb_auth.b64url_encode(b"\x07" * 31 + b"\x09")
        assert _tail_bits(canonical) != canonical
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, len(clients))
        h.advance_steps(600)
        for cli in clients:
            assert (await cli.recv_until("auth_fail")).code == E_BAD_FRAME
        assert _fails(h, "bad_frame") == len(clients)


async def test_nb_auth_19_overlong_channel_mode_no_uncaught_exception(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """T-NB-AUTH-19: a 60000-byte ``channel_mode`` → ``E_BAD_FRAME`` with no uncaught exception/ERROR log; a frame
    above ``preauth_max_frame_bytes`` closes the connection at once and counts one failure."""
    caplog.set_level(logging.ERROR, logger="qmt_gateway")
    async with NbHarness(tmp_path, northbound={**RELAXED, "preauth_max_frame_bytes": 65536}) as h:
        cli = h.client()
        await cli.connect()
        cli.send_hello("alpha1", h.secret("alpha1"), p_overrides={"channel_mode": "m" * 60000})
        assert (await _auth_fail(h, cli)).code == E_BAD_FRAME
        big = h.client()
        await big.connect()
        big.send_raw(b"{" + b" " * 70000 + b"}")
        await big.wait_closed()
        assert big.received("auth_fail") == []
        await h.wait_until(lambda: _fails(h, "bad_frame") == 2)
        assert _source_failures(h) == 2
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


async def test_nb_auth_20_null_equals_omitted_and_empty_accounts_rejected(tmp_path: Path) -> None:
    """T-NB-AUTH-20: ``null`` optional fields and omitted ones give byte-identical canonical params and both
    authenticate; ``accounts: []`` → ``E_BAD_FRAME``."""
    nulls: dict[str, Any] = dict(
        accounts=None, last_seq_map=None, seq_epoch=None, channel_mode=None, max_frame_bytes=None
    )
    p_null = nb_auth.params_string(codecs=["json"], **nulls)
    p_omit = nb_auth.params_string(
        accounts=None, last_seq_map={}, seq_epoch="", codecs=["json"], channel_mode="multiplexed", max_frame_bytes=None
    )
    assert p_null == p_omit == b"a=*\nl=\ne=\nc=json\nm=multiplexed\nf=33554432"
    async with NbHarness(tmp_path, strategies={"alpha1": {}, "alpha2": {}}) as h:
        a = await h.connect("alpha1", **nulls)
        assert a.hello_p is not None and a.hello_p["accounts"] is None and a.hello_p["max_frame_bytes"] is None
        b = await h.connect("alpha2")
        assert b.hello_p is not None and "accounts" not in b.hello_p and "max_frame_bytes" not in b.hello_p
        assert a.hello_ack is not None and b.hello_ack is not None
        assert a.hello_ack["accounts"] == b.hello_ack["accounts"] == [CREDIT, STOCK]
        assert h.hub.active["alpha1"].client_max_frame_bytes == 33554432
        empty = h.client()
        await empty.connect()
        empty.send_hello("alpha1", h.secret("alpha1"), accounts=[])
        assert (await _auth_fail(h, empty)).code == E_BAD_FRAME


async def test_nb_auth_21_disconnect_right_after_bad_hello_still_counted(tmp_path: Path) -> None:
    """T-NB-AUTH-21: sending a wrong hello and disconnecting 1 ms later still charges the source exactly once."""
    async with NbHarness(tmp_path) as h:
        cli = h.client()
        await cli.connect()
        cli.send_hello("alpha1", secret_for("wrong"))
        await asyncio.sleep(0.001)
        cli.close()
        await cli.wait_closed()
        await h.wait_until(lambda: _fails(h) == 1)
        await h.wait_until(lambda: h.hub.sessions() == [])
        h.advance_steps(1000)
        assert _fails(h, "proof") == 1 and _source_failures(h) == 1


async def test_nb_auth_22_concurrent_guessing_bans_before_sixth_accept(tmp_path: Path) -> None:
    """T-NB-AUTH-22: five concurrent wrong proofs within 10 ms ban the source synchronously; the sixth connection
    is closed at accept (``banned``) and ``AUTH_FAIL_BAN{listener: northbound, pool: local}`` is raised."""
    async with NbHarness(tmp_path) as h:
        clients = [h.client() for _ in range(5)]
        for c in clients:
            await c.connect()
        frames = [c.hello_frame(c.build_hello("alpha1", secret_for("guess"))) for c in clients]
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        for c, f in zip(clients, frames, strict=True):
            c.send_raw(f)
        assert loop.time() - t0 < 0.010
        await h.wait_until(lambda: _fails(h) == 5)
        assert h.hub.pools["local"].is_banned("127.0.0.1")
        sixth = h.client()
        await sixth.connect(wait_challenge=False)
        await sixth.wait_closed()
        assert sixth.frames == []
        assert h.metric("nb_conn_rejected_total{pool=local,reason=banned}") == 1
        bans = [a for a in h.svc.health().recent_alerts if a.code == "AUTH_FAIL_BAN"]
        assert len(bans) == 1 and bans[0].data is not None
        assert bans[0].data["listener"] == "northbound" and bans[0].data["pool"] == "local"

    # The same over npipe:// (fake NPFS): five failures of one pipe client ban its pid bucket and raise the same
    # AUTH_FAIL_BAN{listener: northbound, pool: local} as TCP/WS/UDS listeners.
    fake = FakeNpipe()
    np_dir = tmp_path / "npipe"
    np_dir.mkdir()
    async with NbHarness(
        np_dir, listeners=[{"url": "npipe://./pipe/qgw-nb-auth22"}], server_factory=fake.server_factory
    ) as h:
        url = h.url(0)
        for k in range(5):
            c = h.client(url=url, transport=None, transport_factory=lambda cl: fake.client(url, cl, pid=4321))
            await c.connect()
            c.send_hello("alpha1", secret_for(f"guess-{k}"))
            await h.wait_until(lambda: _fails(h) == k + 1)  # noqa: B023
        assert h.hub.pools["local"].is_banned("npipe:pid=4321")
        bans = [a for a in h.svc.health().recent_alerts if a.code == "AUTH_FAIL_BAN"]
        assert len(bans) == 1 and bans[0].data is not None
        assert bans[0].data["listener"] == "northbound" and bans[0].data["pool"] == "local"


async def test_nb_auth_23_late_bad_hello_answered_by_deadline_counted_once(tmp_path: Path) -> None:
    """T-NB-AUTH-23: a wrong hello 100 ms before the deadline is answered no later than the deadline (fail_at is
    capped) and counted once (the deadline does not add a timeout failure)."""
    async with NbHarness(tmp_path) as h:
        cli = h.client()
        await cli.connect()
        (s,) = _preauth(h)
        h.advance(4900)
        cli.send_hello("alpha1", secret_for("wrong"))
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY)
        assert s.fail_at == s.deadline
        h.clock.advance(s.deadline - 0.05 - h.clock.mono())
        h.tick()
        assert s.state is NbState.PREAUTH_FAIL_DELAY
        h.clock.advance(s.deadline - h.clock.mono())
        h.tick()
        assert s.state is NbState.CLOSED
        deadline_us = h.clock.now_us()
        f = await cli.recv_until("auth_fail")
        assert f.code == E_AUTH_FAILED and f.env is not None and f.env.ts_us <= deadline_us
        await cli.wait_closed()
        h.advance_steps(1000)
        assert (_fails(h), _fails(h, "proof"), _fails(h, "timeout"), _source_failures(h)) == (1, 1, 0, 1)


async def test_nb_auth_24_forbidden_accounts_not_counted(tmp_path: Path) -> None:
    """T-NB-AUTH-24: accounts outside ``allowed_accounts`` → immediate ``E_FORBIDDEN{unexpected}``, never counted."""
    async with NbHarness(tmp_path, strategies={"alpha1": {"allowed_accounts": [STOCK]}}) as h:
        for requested, unexpected in (([STOCK, "gj_stock_01"], ["gj_stock_01"]), ([CREDIT], [CREDIT])):
            cli = h.client()
            await cli.connect()
            cli.send_hello("alpha1", h.secret("alpha1"), accounts=requested)
            f = await cli.recv_until("auth_fail")
            assert f.e == {"code": E_FORBIDDEN, "msg": "forbidden", "data": {"unexpected": unexpected}}
            await cli.wait_closed()
        assert _fails(h) == 0 and _source_failures(h) == 0
        ok = await h.connect("alpha1")
        assert ok.hello_ack is not None and ok.hello_ack["accounts"] == [STOCK]


async def test_nb_auth_25_session_parameter_errors_are_invalid_param(tmp_path: Path) -> None:
    """T-NB-AUTH-25: ``last_seq_map`` key outside the negotiated accounts, ``channel_mode: split`` and an empty codec
    intersection → immediate ``E_INVALID_PARAM`` (not counted)."""
    async with NbHarness(tmp_path, northbound={"codec_preference": ["json"]}) as h:
        cases: list[tuple[dict[str, Any], dict[str, Any]]] = [
            ({"accounts": [STOCK], "last_seq_map": {CREDIT: 5}}, {"field": "last_seq_map"}),
            ({"channel_mode": "split"}, {"supported": ["multiplexed"]}),
            ({"codecs": ("msgpack",)}, {"field": "codecs", "supported": ["json"]}),
        ]
        for kw, data in cases:
            cli = h.client()
            await cli.connect()
            cli.send_hello("alpha1", h.secret("alpha1"), **kw)
            f = await cli.recv_until("auth_fail")
            assert f.e == {"code": E_INVALID_PARAM, "msg": "invalid parameter", "data": data}, kw
            await cli.wait_closed()
        assert _fails(h) == 0 and _source_failures(h) == 0


async def test_nb_auth_26_unsupported_version(tmp_path: Path) -> None:
    """T-NB-AUTH-26: ``hello.v != 1`` → ``auth_fail{E_UNSUPPORTED_VERSION}`` on the failure path."""
    async with NbHarness(tmp_path) as h:
        cli = h.client()
        await cli.connect()
        cli.send_raw(cli.hello_frame(cli.build_hello("alpha1", h.secret("alpha1")), v=2))
        f = await _auth_fail(h, cli)
        assert f.e == {"code": E_UNSUPPORTED_VERSION, "msg": "unsupported version"}
        assert _fails(h, "version") == 1


async def test_nb_auth_27_allowed_ips_local_only_matches_ipc(
    tmp_path: Path, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """T-NB-AUTH-27: ``allowed_ips: ["local"]`` rejects loopback TCP (E_AUTH_FAILED) and accepts unix and npipe;
    loopback TCP needs an explicit ``127.0.0.1/32``. ``unix://`` is POSIX-only: on Windows npipe is the IPC leg."""
    with_unix = sys.platform != "win32"
    fake = FakeNpipe()
    listeners = [{"url": "tcp://127.0.0.1:0"}, {"url": "npipe://./pipe/qgw-nb-auth27"}]
    if with_unix:
        listeners.append({"url": f"unix://{(tmp_path_factory.mktemp('u') / 'nb.sock').as_posix()}"})
    strategies = {"ipc": {"allowed_ips": ["local"]}, "tcpok": {"allowed_ips": ["127.0.0.1/32"]}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, server_factory=fake.server_factory) as h:
        tcp = h.client(0)
        await tcp.connect()
        tcp.send_hello("ipc", h.secret("ipc"))
        f = await _auth_fail(h, tcp)
        assert f.code == E_AUTH_FAILED and _fails(h, "ip") == 1

        assert (await h.connect("tcpok", listener=0)).hello_ack is not None

        if with_unix:
            unix = await h.connect("ipc", listener=2)
            s = h.hub.active["ipc"]
            assert s.security.local_ipc and s.security.transport == "unix" and unix.hello_ack is not None
            unix.close()
            await h.wait_until(lambda: "ipc" not in h.hub.active)

        url = h.url(1)
        npipe = h.client(url=url, transport=None, transport_factory=lambda c: fake.client(url, c, pid=4321))
        await npipe.connect()
        await npipe.handshake("ipc", h.secret("ipc"))
        s2 = h.hub.active["ipc"]
        assert s2.security.local_ipc and s2.security.effective_ip is None
        assert s2.peer.limiter_key == "npipe:pid=4321"


async def test_nb_auth_28_pinned_strategy_requires_matching_client_cert(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-AUTH-28: a strategy with ``tls_client_cert_sha256`` is rejected over one-way TLS, mTLS without a
    certificate, unix and the trusted proxy (E_AUTH_FAILED, reason pin); only the pinned client cert succeeds.
    ``unix://`` is POSIX-only: on Windows the same-host IPC leg is npipe (fake NPFS)."""
    fake = FakeNpipe() if sys.platform == "win32" else None
    ipc_url = "npipe://./pipe/qgw-nb-auth28" if fake is not None else f"unix://{(tmp_path / 'p.sock').as_posix()}"
    tls_one_way = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key)}
    tls_mtls = {**tls_one_way, "client_auth": "optional", "client_ca_file": str(pki.ca_cert)}
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls_one_way},
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls_mtls},
        {"url": ipc_url},
        {"url": "ws://127.0.0.1:0/qgw", "exposure": "lan",
         "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET}},
    ]  # fmt: skip
    pin = pki.fingerprint(pki.client_ok_cert)
    strategies = {"pinned": {"tls_client_cert_sha256": [pin]}}
    ca_only = TlsClientSettings(ca_file=str(pki.ca_cert))
    with_cert = TlsClientSettings(
        ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert), key_file=str(pki.client_ok_key)
    )
    factory = fake.server_factory if fake is not None else None
    async with NbHarness(
        tmp_path, strategies=strategies, listeners=listeners, northbound=RELAXED, server_factory=factory
    ) as h:
        attempts: list[NbTestClient] = []
        for listener, tls in ((0, ca_only), (0, with_cert), (1, ca_only)):
            cli = h.client(listener, tls=tls)
            await cli.connect()
            assert cli.challenge is not None and cli.challenge["cb_type"] == "qgw-cert-sha256"
            attempts.append(cli)
        if fake is None:
            local = h.client(2)
        else:
            url = h.url(2)
            local = h.client(url=url, transport_factory=lambda c: fake.client(url, c))
        await local.connect()
        attempts.append(local)
        proxied = _proxied(h, "203.0.113.7", 3)
        await proxied.connect()
        attempts.append(proxied)
        for cli in attempts:
            cli.send_hello("pinned", h.secret("pinned"))
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, len(attempts))
        h.advance_steps(600)
        for cli in attempts:
            assert (await cli.recv_until("auth_fail")).code == E_AUTH_FAILED
        assert _fails(h, "pin") == len(attempts)

        good = await h.connect("pinned", listener=1, tls=with_cert)
        assert good.hello_ack is not None
        sec = h.hub.active["pinned"].security
        assert sec.client_cert_sha256 == pin and sec.tls_version == "TLSv1.3"


async def test_nb_auth_29_proxied_session_uses_effective_ip(tmp_path: Path) -> None:
    """T-NB-AUTH-29: through the trusted proxy ``allowed_ips`` is matched against the effective client IP from
    ``X-Forwarded-For`` (never the loopback peer)."""
    listeners = [
        {"url": "tcp://127.0.0.1:0"},
        {"url": "ws://127.0.0.1:0/qgw", "exposure": "lan",
         "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET}},
    ]  # fmt: skip
    strategies = {"edge": {"allowed_ips": ["203.0.113.0/24"]}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, northbound=RELAXED) as h:
        bad = _proxied(h, "198.51.100.9", 1)
        await bad.connect()
        bad.send_hello("edge", h.secret("edge"))
        direct = h.client(0)
        await direct.connect()
        direct.send_hello("edge", h.secret("edge"))
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, 2)
        h.advance_steps(600)
        assert (await bad.recv_until("auth_fail")).code == E_AUTH_FAILED
        assert (await direct.recv_until("auth_fail")).code == E_AUTH_FAILED
        assert _fails(h, "ip") == 2
        assert _source_failures(h, "198.51.100.9", "remote") == 1

        good = _proxied(h, "203.0.113.7", 1)
        await good.connect()
        await good.handshake("edge", h.secret("edge"))
        sec = h.hub.active["edge"].security
        assert sec.proxied and sec.effective_ip == "203.0.113.7" and sec.client_cert_sha256 is None
        assert h.hub.active["edge"].listener.pool == "remote"


async def test_nb_auth_41_fail_at_equal_deadline_sends_auth_fail_first(tmp_path: Path) -> None:
    """T-NB-AUTH-41: with ``fail_at == deadline`` the tick sends ``auth_fail`` (PREAUTH_FAIL_DELAY is handled before
    the PREAUTH deadline) and then closes; one failure, no timeout failure."""
    async with NbHarness(tmp_path, fail_delay_range=(0.5, 0.5)) as h:
        cli = h.client()
        await cli.connect()
        (s,) = _preauth(h)
        h.clock.advance(s.deadline - 0.5 - h.clock.mono())
        cli.send_hello("alpha1", secret_for("wrong"))
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY)
        assert s.fail_at == s.deadline
        h.clock.advance(s.deadline - h.clock.mono())
        assert h.clock.mono() == s.deadline
        h.tick()
        assert s.state is NbState.CLOSED and s.close_reason == "auth_fail"
        f = await cli.recv_until("auth_fail")
        assert f.code == E_AUTH_FAILED
        await cli.wait_closed()
        assert cli.frames[-1].t == "auth_fail"
        assert (_fails(h), _fails(h, "timeout")) == (1, 0)


async def test_nb_auth_42_auth_fail_send_time_window_same_for_all_failures(tmp_path: Path) -> None:
    """T-NB-AUTH-42: every ``auth_fail`` leaves in ``[fail_at, fail_at + 100 ms)`` and never after the deadline;
    structural and credential failures draw their delay from the same ``U(0.2, 0.5)`` sequence and share the cap."""
    seed = 4242
    async with NbHarness(tmp_path, northbound=RELAXED) as h:
        h.hub.rng = random.Random(seed)
        expected = random.Random(seed)
        kinds: list[str] = []
        clients: list[NbTestClient] = []
        for i in range(8):
            cli = h.client()
            await cli.connect()
            clients.append(cli)
        sessions = list(h.hub.sessions())
        for i, (cli, s) in enumerate(zip(clients, sessions, strict=True)):
            if i % 2:
                cli.send_raw(b'{"v":1,"t":"hello","p":{"strategy_id":1}}')
                kinds.append("structural")
            else:
                cli.send_hello("alpha1", secret_for("wrong"))
                kinds.append("credential")
            await h.wait_until(lambda s=s: s.state is NbState.PREAUTH_FAIL_DELAY)
        for s in sessions:
            assert s.t_hello is not None and s.fail_at is not None
            assert s.fail_at - s.t_hello == pytest.approx(expected.uniform(0.2, 0.5))
            assert 0.2 <= s.fail_at - s.t_hello <= 0.5
        sent_at: dict[int, float] = {}
        for _ in range(8):
            h.advance(100)
            for s in sessions:
                if s.gen not in sent_at and s.state is NbState.CLOSED:
                    sent_at[s.gen] = h.clock.mono()
        assert len(sent_at) == len(sessions)
        for s in sessions:
            assert s.fail_at is not None
            assert s.fail_at - 1e-9 <= sent_at[s.gen] < s.fail_at + 0.1
            assert sent_at[s.gen] <= s.deadline
        codes = [(await c.recv_until("auth_fail")).code for c in clients]
        assert codes == [E_BAD_FRAME if k == "structural" else E_AUTH_FAILED for k in kinds]

        # near the deadline both kinds are capped identically
        late = [h.client(), h.client()]
        for c in late:
            await c.connect()
        late_sessions = [s for s in h.hub.sessions() if s.state is NbState.PREAUTH]
        h.advance(4950)
        late[0].send_raw(b'{"v":1,"t":"hello","p":{}}')
        late[1].send_hello("alpha1", secret_for("wrong"))
        await _session_in(h, NbState.PREAUTH_FAIL_DELAY, 2)
        assert all(s.fail_at == s.deadline for s in late_sessions)
        h.clock.advance(late_sessions[0].deadline - h.clock.mono())
        h.tick()
        for c in late:
            assert (await c.recv_until("auth_fail")).env is not None
        assert _fails(h, "timeout") == 0


async def test_nb_auth_43_proof_ok_after_deadline_closes_as_timeout(tmp_path: Path) -> None:
    """T-NB-AUTH-43: a valid proof processed when the unified deadline has just passed (tick not yet run) is closed
    as a timeout: no ``hello_ack``, no session."""
    async with NbHarness(tmp_path) as h:
        for overshoot in (0.0, 0.001):
            cli = h.client()
            await cli.connect()
            s = [x for x in h.hub.sessions() if x.state is NbState.PREAUTH][0]
            h.clock.advance(s.deadline + overshoot - h.clock.mono())
            cli.send_hello("alpha1", h.secret("alpha1"))
            await cli.wait_closed()
            assert cli.received("hello_ack") == [] and cli.received("auth_fail") == []
            assert s.state is NbState.CLOSED and s.close_reason == "auth_timeout"
            assert "alpha1" not in h.hub.active
        assert _fails(h, "timeout") == 2
        late = h.client()
        await late.connect()
        with pytest.raises(HandshakeRejected) as ei:
            late.send_hello("alpha1", secret_for("wrong"))
            await _auth_fail(h, late)
            raise HandshakeRejected(late.received("auth_fail")[0])
        assert ei.value.code == E_AUTH_FAILED
