"""Northbound hub: TLS hot reload and revocation operations (tasks §6.3, design D5/D12/D20, doc §20.4).

T-NB-TLS-18 .. 21, 25 .. 27, 32, 33 — ``NorthboundHandle.reload_tls`` / ``close_sessions`` / ``clear_revoked``,
``tls_reload_check_s`` polling and the POSIX ``SIGHUP`` hook (``install_sighup_reload``). Real loopback TLS with the
runtime PKI of ``tests/helpers/pki.py``; FakeClock with ``run_ticker=False`` (polling runs from ``tick()``).
Material files live in per-test copies and are always replaced atomically (``os.replace``).
"""

from __future__ import annotations

import asyncio
import threading
import contextlib
import os
import shutil
import signal
import sys
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.constants import E_AUTH_FAILED, E_BUSY, E_SESSION_CLOSED
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.runtime import install_sighup_reload
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.transport.tcp import TcpServerTransport
from qmt_gateway.transport.tls import ProxyCertHolder, TlsClientSettings, TlsContextHolder
from qmt_gateway.transport.ws import WsServerTransport
from tests.helpers.nb_client import NbTestClient, proxy_transport_factory
from tests.helpers.nb_harness import NbHarness, secret_for
from tests.helpers.pki import PkiMaterial

PROXY_SECRET = secret_for("edge-proxy")
LONG_HB = {"hb_timeout_ms": 120000}
WIDE = {"limits": {"remote": {"max_connections_per_source": 64}}}
GARBAGE_PEM = b"-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydGlmaWNhdGU!!\n-----END CERTIFICATE-----\n"


# ============================================================================================ helpers


def _install(dest: Path, cert: Path, key: Path) -> tuple[Path, Path]:
    """Private copies of a server certificate/key pair (configs point at these paths)."""
    dest.mkdir(mode=0o700, parents=True, exist_ok=True)
    c, k = dest / "server.crt", dest / "server.key"
    shutil.copyfile(cert, c)
    shutil.copyfile(key, k)
    os.chmod(k, 0o600)
    return c, k


def _swap(dst: Path, src: Path | bytes) -> None:
    """Atomically replace ``dst`` with ``src``'s bytes (rename over the old inode)."""
    data = src if isinstance(src, bytes) else src.read_bytes()
    tmp = dst.with_name(dst.name + ".next")
    tmp.write_bytes(data)
    os.chmod(tmp, 0o600)
    os.replace(tmp, dst)


def _fp(pki: PkiMaterial, cert: Path) -> bytes:
    return bytes.fromhex(pki.fingerprint(cert))


def _mtls(pki: PkiMaterial, cert: Path | None = None, key: Path | None = None) -> TlsClientSettings:
    return TlsClientSettings(
        ca_file=str(pki.ca_cert), cert_file=str(cert) if cert else None, key_file=str(key) if key else None
    )


def _tls_srv(h: NbHarness, i: int) -> tuple[TcpServerTransport, TlsContextHolder]:
    srv = h.hub.listeners[i].srv
    assert isinstance(srv, TcpServerTransport) and srv.tls_holder is not None
    return srv, srv.tls_holder


def _fails(h: NbHarness) -> float:
    return sum(v for k, v in h.metrics().items() if k.startswith("nb_auth_fail_total{"))


def _alerts(h: NbHarness, code: str) -> list[Any]:
    return [a for a in h.svc.health().recent_alerts if a.code == code]


def _policy_calls(h: NbHarness) -> list[NbSession]:
    """Record every ``DisconnectPolicy.on_session_closed`` call made by the hub (then delegate)."""
    calls: list[NbSession] = []
    real = h.hub.policy.on_session_closed

    def spy(session: NbSession, now: float) -> None:
        calls.append(session)
        real(session, now)

    h.hub.policy.on_session_closed = spy  # type: ignore[method-assign]
    return calls


async def _preauth(h: NbHarness, listener: int, tls: TlsClientSettings | None = None) -> tuple[NbTestClient, NbSession]:
    """TLS (if any) done and ``challenge`` received, no ``hello`` sent."""
    cli = h.client(listener, tls=tls)
    await cli.connect()
    s = h.session_for(cli)
    assert s is not None and s.state is NbState.PREAUTH
    return cli, s


async def _bye(cli: NbTestClient) -> dict[str, Any]:
    """The server closed the client with a ``bye`` as its very last frame."""
    await cli.wait_closed()
    byes = cli.received("bye")
    assert len(byes) == 1 and cli.frames[-1].t == "bye", [f.t for f in cli.frames]
    p: dict[str, Any] = byes[0].p
    return p


async def _aborted(cli: NbTestClient) -> None:
    """Closed by the server before ``ACTIVE``: no ``hello_ack``, ``bye`` or ``auth_fail``."""
    await cli.wait_closed()
    assert [f.t for f in cli.frames if f.t != "challenge"] == []


async def _refused_after_tls(cli: NbTestClient) -> None:
    """The TLS handshake may complete on the client side, but the connection never reaches the hub."""
    try:
        await cli.connect(timeout=3.0, wait_challenge=False)
    except Exception:
        return
    await cli.wait_closed()
    assert cli.received("challenge") == []


async def _raw_wss_upgrading(
    h: NbHarness, listener: int, pki: PkiMaterial, cert: Path, key: Path
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Raw mTLS connection to a ``wss`` listener that never sends its upgrade request (handed off by the TLS gate,
    still ``UPGRADING`` in the transport, not yet a hub session)."""
    srv = h.hub.listeners[listener].srv
    assert isinstance(srv, TcpServerTransport)
    before = srv.session_count
    port = int(h.url(listener).rsplit(":", 1)[1].split("/")[0])
    ctx = pki.client_context(cert=cert, key=key, alpn=("http/1.1",))
    reader, writer = await asyncio.open_connection("127.0.0.1", port, ssl=ctx, server_hostname="127.0.0.1")
    await h.wait_until(lambda: srv.session_count == before + 1)
    assert all(s.listener.index != listener for s in h.hub.sessions())
    return reader, writer


async def _eof(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """The server aborted the raw connection (EOF or reset), then release the client side."""
    try:
        tail = await asyncio.wait_for(reader.read(), 3.0)
    except OSError:
        tail = b""
    writer.close()
    assert tail == b""


async def _auth_fail(h: NbHarness, cli: NbTestClient) -> str | None:
    """``fail_delay_range=(0, 0)``: one tick delivers the pending ``auth_fail``."""
    await h.wait_state(cli, NbState.PREAUTH_FAIL_DELAY)
    h.tick()
    f = await cli.recv_until("auth_fail")
    await cli.wait_closed()
    return f.code


async def _alive(cli: NbTestClient) -> None:
    assert (await cli.rpc("sys.ping")).e is None
    assert cli.received("bye") == [] and not cli.closed


class _HoldTls:
    """``srv.start_tls_fn`` parking every new TLS handshake of one listener: the gate stays in flight (ticket held,
    snapshot captured at accept) until :meth:`release`."""

    def __init__(self, srv: TcpServerTransport) -> None:
        self.srv = srv
        self.gate = asyncio.Event()
        srv.start_tls_fn = self._start_tls

    async def _start_tls(self, *args: Any, **kw: Any) -> Any:
        await self.gate.wait()
        return await asyncio.get_running_loop().start_tls(*args, **kw)

    def release(self) -> None:
        self.gate.set()
        self.srv.start_tls_fn = None


async def _held_connect(
    h: NbHarness, srv: TcpServerTransport, cli: NbTestClient, *, wait_challenge: bool = True
) -> asyncio.Task[Any]:
    before = srv.inflight_handshakes
    task = asyncio.get_running_loop().create_task(cli.connect(timeout=3.0, wait_challenge=wait_challenge))
    await h.wait_until(lambda: srv.inflight_handshakes == before + 1)
    return task


# ============================================================================================ reload (rolling)


async def test_nb_tls_18_rotation_new_cert_new_channel_binding_old_sessions_continue(
    tmp_path: Path, pki: PkiMaterial
) -> None:
    """T-NB-TLS-18: a ``tls`` and a ``wss`` listener share certificate files. (a) ``tls_reload_check_s`` polling:
    unchanged files never reload; after an atomic cert+key swap the next poll reloads both holders, new connections
    see the new certificate and their channel binding (client cb data, server ``cb_candidates``, verified proof)
    follows it, while sessions established before keep exchanging frames; (b) the same through an explicit
    ``reload_tls()`` returning ``{tls URL: True, wss URL: True}``. Rolling reloads never raise the admission floor."""
    cert, key = _install(tmp_path / "tls", pki.server_a_cert, pki.server_a_key)
    tls = {"cert_file": str(cert), "key_file": str(key)}
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
    ]
    sids = [f"{p}{i}" for p in ("old", "mid", "new") for i in (0, 1)]
    nb = {"tls_reload_check_s": 2, **LONG_HB, **WIDE}
    ca = _mtls(pki)
    async with NbHarness(tmp_path, strategies={s: {} for s in sids}, listeners=listeners, northbound=nb) as h:
        holders = [_tls_srv(h, i)[1] for i in (0, 1)]
        old = [await h.connect(f"old{i}", listener=i, tls=ca) for i in (0, 1)]
        assert all(c.server_cb_data() == _fp(pki, pki.server_a_cert) for c in old)

        h.advance(2000)  # first poll: nothing changed
        assert not h.hub.tls_ops.poll_reloading and [x.tls_gen for x in holders] == [1, 1]

        # (a) polling picks up the rotation at the next period boundary only
        _swap(cert, pki.server_b_cert)
        _swap(key, pki.server_b_key)
        h.advance(1000)
        assert not h.hub.tls_ops.poll_reloading
        h.advance(1000)
        assert h.hub.tls_ops.poll_reloading
        await h.wait_until(lambda: not h.hub.tls_ops.poll_reloading)
        assert [(x.tls_gen, x.min_admissible_tls_gen) for x in holders] == [(2, 1), (2, 1)]
        fp_b = _fp(pki, pki.server_b_cert)
        for i in (0, 1):
            cli = await h.connect(f"mid{i}", listener=i, tls=ca)
            assert cli.server_cb_data() == fp_b and cli.challenge is not None
            assert cli.challenge["cb_type"] == "qgw-cert-sha256"
            sec = h.hub.active[f"mid{i}"].security
            assert sec.cb_candidates == (fp_b,) and sec.tls_gen == 2
        for c in old:
            await _alive(c)
        h.advance(2000)  # material unchanged since the last capture: no further reload
        assert not h.hub.tls_ops.poll_reloading and [x.tls_gen for x in holders] == [2, 2]

        # (b) explicit reload after another rotation
        c_cert, c_key = pki.issue_server(tmp_path, "qgw-server-c")
        _swap(cert, c_cert)
        _swap(key, c_key)
        assert await h.handle.reload_tls() == {h.url(0): True, h.url(1): True}
        fp_c = _fp(pki, c_cert)
        for i in (0, 1):
            cli = await h.connect(f"new{i}", listener=i, tls=ca)
            assert cli.server_cb_data() == fp_c
            assert h.hub.active[f"new{i}"].security.cb_candidates == (fp_c,)
        assert [(x.tls_gen, x.min_admissible_tls_gen) for x in holders] == [(3, 1), (3, 1)]
        for sid in ("old0", "old1", "mid0", "mid1"):
            assert h.hub.active[sid].state is NbState.ACTIVE
        for c in old:
            await _alive(c)
        assert _alerts(h, "TLS_RELOAD_FAILED") == [] and _fails(h) == 0


async def test_nb_tls_19_mismatched_key_reload_fails_alerts_and_keeps_serving(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-TLS-19: a certificate swapped together with a non-matching private key: explicit ``reload_tls()`` →
    ``{URL: False}``, ``TLS_RELOAD_FAILED`` (ERROR), previous snapshot and generation kept, new connections still get
    the old certificate and established sessions continue; polling keeps retrying the broken material with at most one
    alert per 60 s; once the key is fixed the next poll publishes the new certificate."""
    cert, key = _install(tmp_path / "tls", pki.server_a_cert, pki.server_a_key)
    listeners = [{"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": {"cert_file": str(cert), "key_file": str(key)}}]
    sids = ("est", "during", "after")
    nb = {"tls_reload_check_s": 1, **LONG_HB}
    ca = _mtls(pki)
    async with NbHarness(tmp_path, strategies={s: {} for s in sids}, listeners=listeners, northbound=nb) as h:
        _, holder = _tls_srv(h, 0)
        est = await h.connect("est", tls=ca)
        snap = holder.current()

        _swap(cert, pki.server_b_cert)
        _swap(key, pki.mismatched_key)
        assert await h.handle.reload_tls() == {h.url(0): False}
        assert holder.current() is snap and holder.tls_gen == 1 and holder.last_error is not None
        (alert,) = _alerts(h, "TLS_RELOAD_FAILED")
        assert alert.level == "ERROR" and alert.data["kind"] == "tls"
        cli = await h.connect("during", tls=ca)
        assert cli.server_cb_data() == _fp(pki, pki.server_a_cert)
        assert h.hub.active["during"].security.tls_gen == 1
        await _alive(est)

        builds = holder.builds_started
        h.advance(1000)  # poll: files still differ from the last good capture -> retried, alert suppressed
        await h.wait_until(lambda: not h.hub.tls_ops.poll_reloading)
        assert holder.builds_started == builds + 1 and holder.current() is snap
        assert len(_alerts(h, "TLS_RELOAD_FAILED")) == 1
        h.clock.advance(59.0)
        h.advance(1000)
        await h.wait_until(lambda: not h.hub.tls_ops.poll_reloading)
        assert len(_alerts(h, "TLS_RELOAD_FAILED")) == 2 and holder.tls_gen == 1

        _swap(key, pki.server_b_key)
        h.advance(1000)
        await h.wait_until(lambda: not h.hub.tls_ops.poll_reloading)
        assert holder.tls_gen == 2 and holder.last_error is None
        cli = await h.connect("after", tls=ca)
        assert cli.server_cb_data() == _fp(pki, pki.server_b_cert)
        await _alive(est)
        assert _fails(h) == 0


async def test_nb_tls_20_proxy_cert_files_reload_explicit_and_sighup(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-TLS-20: only a loopback ``ws`` + ``proxy`` listener (no tls/wss) and ``tls_reload_check_s: 0``. The edge
    certificate in ``proxy.cert_files`` is updated in place: polling never fires; explicit ``reload_tls()`` returns
    ``{URL: True}`` and later proxied sessions use the new fingerprint as channel-binding candidate while a proof over
    the old one fails; the same through POSIX ``SIGHUP`` (``install_sighup_reload``; skipped on Windows); invalid PEM
    → ``False``, previous candidates kept, ``TLS_RELOAD_FAILED``."""
    edge = tmp_path / "edge" / "edge.crt"
    edge.parent.mkdir(mode=0o700)
    shutil.copyfile(pki.server_a_cert, edge)
    listeners = [
        {"url": "ws://127.0.0.1:0/qgw", "exposure": "lan",
         "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET, "cert_files": [str(edge)]}},
    ]  # fmt: skip
    sids = ("e0", "e1", "e2", "e3", "e4")
    nb = {"tls_reload_check_s": 0, "tls_reload_timeout_s": 1, "auth_fail_ban": {"max_failures": 1000}, **LONG_HB}
    async with NbHarness(
        tmp_path, strategies={s: {} for s in sids}, listeners=listeners, northbound=nb, fail_delay_range=(0.0, 0.0)
    ) as h:
        srv = h.hub.listeners[0].srv
        assert isinstance(srv, WsServerTransport) and srv.tls_holder is None
        holder = srv.proxy_cert_holder
        assert isinstance(holder, ProxyCertHolder)
        seq = iter(range(10, 250))

        def proxied() -> NbTestClient:
            url = h.url(0)
            xff = f"203.0.113.{next(seq)}"
            return h.client(url=url, transport_factory=proxy_transport_factory(url, secret=PROXY_SECRET, xff=(xff,)))

        async def session_with(sid: str, fp: bytes) -> NbTestClient:
            cli = proxied()
            await cli.connect()
            assert cli.challenge is not None and cli.challenge["cb_type"] == "qgw-cert-sha256"
            await cli.handshake(sid, h.secret(sid), cb_data=fp)
            assert h.hub.active[sid].security.cb_candidates == (fp,)
            return cli

        async def proof_fails(sid: str, fp: bytes) -> None:
            cli = proxied()
            await cli.connect()
            cli.send_hello(sid, h.secret(sid), cb_data=fp)
            assert await _auth_fail(h, cli) == E_AUTH_FAILED

        fp_a, fp_b = _fp(pki, pki.server_a_cert), _fp(pki, pki.server_b_cert)
        first = await session_with("e0", fp_a)

        _swap(edge, pki.server_b_cert)
        builds = holder.builds_started
        h.advance_steps(5000, 1000)  # polling disabled
        assert holder.current() == (fp_a,) and holder.builds_started == builds and not h.hub.tls_ops.poll_reloading
        assert await h.handle.reload_tls() == {h.url(0): True}
        assert holder.current() == (fp_b,)
        await session_with("e1", fp_b)
        await proof_fails("e2", fp_a)
        await _alive(first)

        current = fp_b
        if sys.platform != "win32":
            c_cert, _ = pki.issue_server(tmp_path, "qgw-edge-c")
            fp_c = _fp(pki, c_cert)
            _swap(edge, c_cert)
            remove = install_sighup_reload(asyncio.get_running_loop(), h.handle)
            try:
                os.kill(os.getpid(), signal.SIGHUP)
                await h.wait_until(lambda: holder.current() == (fp_c,))
            finally:
                remove()
            remove()  # idempotent
            await session_with("e2", fp_c)
            await proof_fails("e3", fp_b)
            current = fp_c

        _swap(edge, GARBAGE_PEM)
        assert await h.handle.reload_tls() == {h.url(0): False}
        assert holder.current() == (current,)
        (alert,) = _alerts(h, "TLS_RELOAD_FAILED")
        assert alert.level == "ERROR" and alert.data["kind"] == "proxy_cert"
        await session_with("e4", current)
        await _alive(first)

        # The proxy-certificate holder builds within northbound.tls_reload_timeout_s (here the minimum, 1 s, not
        # the 10 s default): a build exceeding it fails the reload, the published candidates stay, and no second
        # builder thread starts while the straggler still runs.
        assert holder._timeout == 1.0
        _swap(edge, pki.server_a_cert)
        entered, release = threading.Event(), threading.Event()

        def slow(_attempt: int) -> None:
            entered.set()
            release.wait(10)

        holder.after_capture_hook = slow
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        assert await h.handle.reload_tls() == {h.url(0): False}
        assert 0.9 <= loop.time() - t0 < 5.0 and holder.last_error == "timeout"
        assert holder.current() == (current,)
        again = asyncio.ensure_future(h.handle.reload_tls())
        await asyncio.sleep(0.05)
        assert holder.active_builds == 1 and holder.max_concurrent_builds == 1
        holder.after_capture_hook = None
        release.set()
        assert await again == {h.url(0): True}
        assert holder.current() == (fp_a,) and holder.max_concurrent_builds == 1


# ============================================================================================ revocation


async def test_nb_tls_21_close_sessions_by_fingerprint_sends_bye_revoked(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-TLS-21: ``close_sessions(client_cert_sha256=…)`` (any case / colon form) registers the fingerprint and
    closes exactly the matching ACTIVE session: removed from the active table synchronously, ``bye{E_SESSION_CLOSED,
    revoked}`` is its last frame, ``terminal_kind="revoked"`` and the disconnect policy is consulted once; other
    sessions continue. ``strategy_id=`` closes sessions without certificates the same way; combined filters are a
    union (``strategy_id="a", client_cert_sha256=fp`` also closes strategy ``b`` presenting ``fp``); no filter → 0;
    invalid fingerprint / reason → ``ValueError`` without any change."""
    v_cert, v_key = pki.issue_client(tmp_path, "nb-victim")
    s_cert, s_key = pki.issue_client(tmp_path, "nb-shared")
    fp_v, fp_s = pki.fingerprint(v_cert), pki.fingerprint(s_cert)
    tls = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key),
           "client_auth": "optional", "client_ca_file": str(pki.ca_cert)}  # fmt: skip
    listeners = [{"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls}, {"url": "tcp://127.0.0.1:0"}]
    strategies = {"victim": {"cancel_on_disconnect": True}, "other": {}, "plain": {}, "a": {}, "b": {}, "c": {}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners) as h:
        v = await h.connect("victim", tls=_mtls(pki, v_cert, v_key), codecs=("msgpack", "json"))
        o = await h.connect("other", tls=_mtls(pki, pki.client_ok_cert, pki.client_ok_key))
        p = await h.connect("plain", listener=1)
        vs, ps = h.hub.active["victim"], h.hub.active["plain"]
        assert vs.security.client_cert_sha256 == fp_v
        calls = _policy_calls(h)

        colon = ":".join(fp_v[i : i + 2] for i in range(0, 64, 2)).upper()
        assert h.handle.close_sessions(client_cert_sha256=colon) == 1
        assert "victim" not in h.hub.active and vs.state is NbState.CLOSED and vs.detached
        assert vs.terminal_kind == "revoked" and h.hub.is_revoked(fp_v) and len(h.hub.revoked_fps) == 1
        assert await _bye(v) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        await h.wait_until(lambda: len(calls) == 1)
        assert calls[0] is vs
        await _alive(o)

        assert h.handle.close_sessions(strategy_id="plain") == 1
        assert await _bye(p) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        await h.wait_until(lambda: len(calls) == 2)
        assert calls[1] is ps and ps.terminal_kind == "revoked" and len(h.hub.revoked_fps) == 1

        shared = _mtls(pki, s_cert, s_key)
        a, b = await h.connect("a", tls=shared), await h.connect("b", tls=shared)
        c = await h.connect("c", tls=_mtls(pki, pki.client_ok_cert, pki.client_ok_key))
        sa, sb = h.hub.active["a"], h.hub.active["b"]
        assert sa.security.client_cert_sha256 == sb.security.client_cert_sha256 == fp_s
        assert h.handle.close_sessions(strategy_id="a", client_cert_sha256=fp_s) == 2
        assert not {"a", "b"} & set(h.hub.active) and sa.state is sb.state is NbState.CLOSED
        assert sa.terminal_kind == sb.terminal_kind == "revoked" and h.hub.is_revoked(fp_s)
        for cli in (a, b):
            assert await _bye(cli) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        await h.wait_until(lambda: len(calls) == 4)
        assert {id(x) for x in calls[2:]} == {id(sa), id(sb)}
        assert h.hub.active["c"].state is NbState.ACTIVE
        await _alive(c)

        assert h.handle.close_sessions(strategy_id="nobody", client_cert_sha256=fp_v) == 0
        assert h.handle.close_sessions() == 0
        assert h.handle.close_sessions(client_cert_sha256=fp_v) == 0
        for bad in ({"client_cert_sha256": "abcd"}, {"strategy_id": "other", "reason": "server_stop"}):
            with pytest.raises(ValueError):
                h.handle.close_sessions(**bad)
        assert len(h.hub.revoked_fps) == 2 and h.hub.active["other"].state is NbState.ACTIVE
        await _alive(o)
        assert _fails(h) == 0


async def test_nb_tls_25_revoke_inflight_aborts_preactive_old_generation(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-TLS-25: mTLS ``required`` + CRL. Connections handshaken with the soon-revoked certificate under the old
    context — a gate still in its handshake, a ``wss`` connection still upgrading, ``PREAUTH`` (no ``hello`` yet),
    ``PREAUTH_PENDING`` (reject-mode probe) and ``PREAUTH_FAIL_DELAY`` — are aborted when the CRL is updated and
    ``reload_tls(revoke_inflight=True)`` returns: never ACTIVE, no new authentication failure, no disconnect-policy
    call, the probed old session untouched. Established ACTIVE sessions are not closed by the reload; afterwards the
    new CRL refuses the certificate at the TLS layer."""
    mat = tmp_path / "tls"
    cert, key = _install(mat, pki.server_a_cert, pki.server_a_key)
    crl = mat / "crl.pem"
    shutil.copyfile(pki.crl_empty, crl)
    v_cert, v_key = pki.issue_client(tmp_path, "nb-victim")
    tls = {"cert_file": str(cert), "key_file": str(key), "client_auth": "required",
           "client_ca_file": str(pki.ca_cert), "crl_file": str(crl)}  # fmt: skip
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "tcp://127.0.0.1:0"},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
    ]
    strategies = {"est": {}, "pend": {}, "late": {"cancel_on_disconnect": True}}
    victim, ok = _mtls(pki, v_cert, v_key), _mtls(pki, pki.client_ok_cert, pki.client_ok_key)
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, northbound=WIDE) as h:
        srv, holder = _tls_srv(h, 0)
        wss, wss_holder = _tls_srv(h, 2)
        est = await h.connect("est", tls=victim)
        await h.connect("pend", listener=1, client_instance_id="inst-old00001")
        old_pend = h.hub.active["pend"]
        calls = _policy_calls(h)

        pre, pre_s = await _preauth(h, 0, victim)
        probe: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

        async def held_probe(old: NbSession) -> bool:
            return await probe

        h.hub.probe_liveness = held_probe  # type: ignore[method-assign]
        pend, _ = await _preauth(h, 0, victim)
        pend.send_hello("pend", h.secret("pend"), client_instance_id="inst-new00002")
        pend_s = await h.wait_state(pend, NbState.PREAUTH_PENDING)
        bad, _ = await _preauth(h, 0, victim)
        bad.send_hello("late", secret_for("wrong"))
        bad_s = await h.wait_state(bad, NbState.PREAUTH_FAIL_DELAY)
        assert _fails(h) == 1
        hold = _HoldTls(srv)
        gate_cli = h.client(0, tls=victim)
        gate_task = await _held_connect(h, srv, gate_cli, wait_challenge=False)
        raw = await _raw_wss_upgrading(h, 2, pki, v_cert, v_key)

        _swap(crl, pki.write_crl(tmp_path / "crl.v2.pem", [v_cert]))
        assert await h.handle.reload_tls(revoke_inflight=True) == {h.url(0): True, h.url(2): True}
        assert (holder.tls_gen, holder.min_admissible_tls_gen) == (2, 2)
        assert (wss_holder.tls_gen, wss_holder.min_admissible_tls_gen) == (2, 2)
        for s in (pre_s, pend_s, bad_s):
            assert s.state is NbState.CLOSED and s.terminal_kind == "revoked" and not s.activated
        assert "pend" not in h.hub.pending
        (res,) = await asyncio.gather(gate_task, return_exceptions=True)
        assert isinstance(res, BaseException) and gate_cli.received("challenge") == []
        await h.wait_until(lambda: srv.inflight_handshakes == 0)
        hold.release()
        for cli in (pre, pend, bad):
            await _aborted(cli)
        await _eof(*raw)
        await h.wait_until(lambda: wss.session_count == 0)
        assert probe.cancelled()  # the probe task died with its candidate
        await h.settle()
        assert h.hub.active["pend"] is old_pend and old_pend.state is NbState.ACTIVE
        assert h.hub.flap.count("pend", h.clock.mono()) == 0
        assert _fails(h) == 1 and h.metric("nb_tls_handshake_fail_total{kind=ssl_error}") == 0
        assert calls == [] and _alerts(h, "STRATEGY_OFFLINE") == [] and h.hub.policy.deadline("late") is None
        await _alive(est)
        assert h.hub.active["est"].security.tls_gen == 1

        await h.connect("late", tls=ok)
        assert h.hub.active["late"].security.tls_gen == 2
        refused = h.client(0, tls=victim)
        await _refused_after_tls(refused)
        await h.wait_until(lambda: h.metric("nb_tls_handshake_fail_total{kind=ssl_error}") == 1)

        # The fence belongs to the holder's reload request and runs in the publishing step itself: a revoking
        # request coalesced behind a plain reload whose caller is cancelled at once still raises the floor and
        # sweeps the older-generation PREAUTH session before any waiter (here the plain reload) resumes.
        pre2, pre2_s = await _preauth(h, 0, ok)
        assert pre2_s.security.tls_gen == 2
        entered, release = threading.Event(), threading.Event()

        def block_build() -> None:
            entered.set()
            assert release.wait(10)

        holder.before_load_hook = block_build
        _swap(crl, pki.write_crl(tmp_path / "crl.v3.pem", [v_cert]))
        plain = asyncio.ensure_future(h.handle.reload_tls())
        assert await asyncio.to_thread(entered.wait, 10)
        revoking = asyncio.ensure_future(h.handle.reload_tls(revoke_inflight=True))
        await asyncio.sleep(0.01)
        revoking.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await revoking
        holder.before_load_hook = None
        release.set()
        assert await plain == {h.url(0): True, h.url(2): True}
        assert pre2_s.state is NbState.CLOSED and pre2_s.terminal_kind == "revoked" and not pre2_s.activated
        assert holder.tls_gen == 3 and holder.min_admissible_tls_gen == 3
        assert wss_holder.min_admissible_tls_gen == wss_holder.tls_gen
        await _aborted(pre2)
        assert _fails(h) == 1 and calls == []


async def test_nb_tls_26_revoked_fingerprint_refused_at_handoff_and_active_entry(
    tmp_path: Path, pki: PkiMaterial
) -> None:
    """T-NB-TLS-26: after ``close_sessions(client_cert_sha256=fp)`` (CRL never updated) every connection carrying
    ``fp`` is refused before ACTIVE: (a) new TLS connections at the hand-off entry; (b) a handshake already in flight
    at revocation time, at its hand-off; (c) a ``wss`` connection still upgrading and (d) a ``PREAUTH`` session are
    aborted by the call itself; (e) the hub's ACTIVE entry re-checks the set on its own (transport hook disabled) →
    ``bye{E_SESSION_CLOSED, revoked}``. None of these counts as an authentication failure; other certificates and
    the same strategy over another certificate are unaffected."""
    certs = [pki.issue_client(tmp_path, f"nb-victim-{i}") for i in range(4)]
    fps = [pki.fingerprint(c) for c, _ in certs]
    tls = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key),
           "client_auth": "optional", "client_ca_file": str(pki.ca_cert)}  # fmt: skip
    listeners = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
        {"url": "wss://127.0.0.1:0/qgw", "exposure": "lan", "tls": tls},
    ]
    async with NbHarness(tmp_path, strategies={"v": {}, "ok": {}}, listeners=listeners, northbound=WIDE) as h:
        srv, _ = _tls_srv(h, 0)
        wss, _ = _tls_srv(h, 1)
        victim = _mtls(pki, *certs[0])
        v = await h.connect("v", tls=victim)
        assert h.handle.close_sessions(client_cert_sha256=fps[0]) == 1
        assert await _bye(v) == {"code": E_SESSION_CLOSED, "reason": "revoked"}

        # (a) new connections: the TLS handshake succeeds (CRL unchanged) but the hand-off is refused
        for listener in (0, 1):
            await _refused_after_tls(h.client(listener, tls=victim))
        assert h.metric("nb_tls_revoked_cert_total") == 2

        # (b) handshake in flight while another fingerprint is revoked
        hold = _HoldTls(srv)
        inflight = h.client(0, tls=_mtls(pki, *certs[1]))
        task = await _held_connect(h, srv, inflight, wait_challenge=False)
        assert h.handle.close_sessions(client_cert_sha256=fps[1]) == 0
        hold.release()
        (res,) = await asyncio.gather(task, return_exceptions=True)
        if not isinstance(res, BaseException):
            await inflight.wait_closed()
        assert inflight.received("challenge") == [] and h.metric("nb_tls_revoked_cert_total") == 3

        # (c) wss handed off but still upgrading (not yet a hub session) + (d) PREAUTH session
        raw = await _raw_wss_upgrading(h, 1, pki, *certs[2])
        pre, pre_s = await _preauth(h, 0, _mtls(pki, *certs[2]))
        assert h.handle.close_sessions(client_cert_sha256=fps[2]) == 2
        assert pre_s.state is NbState.CLOSED and pre_s.terminal_kind == "revoked"
        await _aborted(pre)
        await _eof(*raw)
        await h.wait_until(lambda: wss.session_count == 0)

        # (e) ACTIVE entry re-check, independent of the transport's hand-off check
        assert h.handle.close_sessions(client_cert_sha256=fps[3]) == 0
        srv.is_revoked = None
        try:
            late, late_s = await _preauth(h, 0, _mtls(pki, *certs[3]))
            assert late_s.security.client_cert_sha256 == fps[3]
            late.send_hello("v", h.secret("v"))
            assert await _bye(late) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
            assert late.received("hello_ack") == [] and "v" not in h.hub.active
        finally:
            srv.is_revoked = h.hub.is_revoked

        assert (await h.connect("ok", tls=_mtls(pki, pki.client_ok_cert, pki.client_ok_key))).hello_ack is not None
        assert (await h.connect("v", listener=1, tls=_mtls(pki, pki.client_ok_cert, pki.client_ok_key))).hello_ack
        assert _fails(h) == 0 and len(h.hub.revoked_fps) == 4


async def test_nb_tls_27_rolling_reload_leaves_inflight_and_established_alone(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-TLS-27: a regular ``reload_tls()`` (certificate rotated) affects neither a handshake in flight (it
    completes with the snapshot captured at accept — old certificate, matching channel binding — and becomes ACTIVE),
    nor a ``PREAUTH`` session (its ``hello`` bound to the old certificate is accepted), nor established sessions; only
    connections accepted afterwards see the new certificate."""
    cert, key = _install(tmp_path / "tls", pki.server_a_cert, pki.server_a_key)
    listeners = [{"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": {"cert_file": str(cert), "key_file": str(key)}}]
    sids = ("est", "pre", "gate", "new")
    ca = _mtls(pki)
    async with NbHarness(tmp_path, strategies={s: {} for s in sids}, listeners=listeners) as h:
        srv, holder = _tls_srv(h, 0)
        est = await h.connect("est", tls=ca)
        pre, pre_s = await _preauth(h, 0, ca)
        hold = _HoldTls(srv)
        gate_cli = h.client(0, tls=ca)
        task = await _held_connect(h, srv, gate_cli)

        _swap(cert, pki.server_b_cert)
        _swap(key, pki.server_b_key)
        assert await h.handle.reload_tls() == {h.url(0): True}
        assert (holder.tls_gen, holder.min_admissible_tls_gen) == (2, 1)
        assert pre_s.state is NbState.PREAUTH and srv.inflight_handshakes == 1
        hold.release()
        await task
        fp_a = _fp(pki, pki.server_a_cert)
        assert gate_cli.server_cb_data() == fp_a
        for cli, sid in ((pre, "pre"), (gate_cli, "gate")):
            await cli.handshake(sid, h.secret(sid))
            sec = h.hub.active[sid].security
            assert sec.tls_gen == 1 and sec.cb_candidates == (fp_a,)
        await _alive(est)
        cli = await h.connect("new", tls=ca)
        assert cli.server_cb_data() == _fp(pki, pki.server_b_cert)
        assert all(h.hub.active[s].state is NbState.ACTIVE for s in sids)
        assert _fails(h) == 0 and h.metric("nb_tls_revoked_inflight_total") == 0


async def test_nb_tls_32_generation_fence_is_per_listener(
    tmp_path: Path, tmp_path_factory: pytest.TempPathFactory, pki: PkiMaterial
) -> None:
    """T-NB-TLS-32: listener A rotated to generation 4, B still at 1. ``reload_tls(revoke_inflight=True)`` raises
    each holder's own floor (A 5, B 2): old-generation pre-ACTIVE connections are aborted per holder, while new B
    connections (generation 2 < A's floor) enter ACTIVE — floors are never compared across listeners. Reloading both
    with B's new key mismatched: A publishes and sweeps, B keeps its context, generation and floor (its pre-ACTIVE
    connection from before a rolling reload still activates), ``TLS_RELOAD_FAILED`` once, ``{A: True, B: False}``.
    ``tcp``/``unix`` sessions have no generation and are never re-checked."""
    a_cert, a_key = _install(tmp_path / "a", pki.server_a_cert, pki.server_a_key)
    b_cert, b_key = _install(tmp_path / "b", pki.server_b_cert, pki.server_b_key)
    listeners: list[dict[str, Any]] = [
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": {"cert_file": str(a_cert), "key_file": str(a_key)}},
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": {"cert_file": str(b_cert), "key_file": str(b_key)}},
        {"url": "tcp://127.0.0.1:0"},
    ]
    if sys.platform != "win32":
        listeners.append({"url": f"unix://{tmp_path_factory.mktemp('u') / 'nb.sock'}"})
    sids = ("a_est", "b_est", "a_new", "b_new", "b_pre", "b_late", "ipc0", "ipc1")
    ca = _mtls(pki)
    async with NbHarness(tmp_path, strategies={s: {} for s in sids}, listeners=listeners, northbound=WIDE) as h:
        ha, hb = _tls_srv(h, 0)[1], _tls_srv(h, 1)[1]
        for _ in range(3):
            assert await ha.reload()
        assert (ha.tls_gen, hb.tls_gen) == (4, 1)
        a_est = await h.connect("a_est", listener=0, tls=ca)
        b_est = await h.connect("b_est", listener=1, tls=ca)
        a_pre, a_pre_s = await _preauth(h, 0, ca)
        b_pre, b_pre_s = await _preauth(h, 1, ca)
        ipc = [await _preauth(h, i) for i in range(2, len(listeners))]
        assert (a_pre_s.security.tls_gen, b_pre_s.security.tls_gen) == (4, 1)

        assert await h.handle.reload_tls(revoke_inflight=True) == {h.url(0): True, h.url(1): True}
        assert (ha.tls_gen, ha.min_admissible_tls_gen, hb.tls_gen, hb.min_admissible_tls_gen) == (5, 5, 2, 2)
        for cli, s in ((a_pre, a_pre_s), (b_pre, b_pre_s)):
            assert s.state is NbState.CLOSED and s.terminal_kind == "revoked"
            await _aborted(cli)
        for n, (cli, s) in enumerate(ipc):
            assert s.state is NbState.PREAUTH and s.security.tls_gen is None
            await cli.handshake(f"ipc{n}", h.secret(f"ipc{n}"))
        await h.connect("b_new", listener=1, tls=ca)
        await h.connect("a_new", listener=0, tls=ca)
        assert (h.hub.active["b_new"].security.tls_gen, h.hub.active["a_new"].security.tls_gen) == (2, 5)

        a_pre2, a_pre2_s = await _preauth(h, 0, ca)
        b_pre2, b_pre2_s = await _preauth(h, 1, ca)
        assert await hb.reload()  # rolling reload: B at generation 3, its floor stays 2 (b_pre2 handshook at 2)
        b_snap = hb.current()
        _swap(b_cert, pki.server_a_cert)
        _swap(b_key, pki.mismatched_key)
        assert await h.handle.reload_tls(revoke_inflight=True) == {h.url(0): True, h.url(1): False}
        assert (ha.tls_gen, ha.min_admissible_tls_gen) == (6, 6)
        assert (hb.tls_gen, hb.min_admissible_tls_gen) == (3, 2) and hb.current() is b_snap
        assert a_pre2_s.state is NbState.CLOSED and a_pre2_s.terminal_kind == "revoked"
        await _aborted(a_pre2)
        await b_pre2.handshake("b_pre", h.secret("b_pre"))
        assert h.hub.active["b_pre"].security.tls_gen == 2
        late = await h.connect("b_late", listener=1, tls=ca)
        assert late.server_cb_data() == _fp(pki, pki.server_b_cert)
        assert h.hub.active["b_late"].security.tls_gen == 3
        (alert,) = _alerts(h, "TLS_RELOAD_FAILED")
        assert alert.data["kind"] == "tls"
        for cli in (a_est, b_est):
            await _alive(cli)
        expected = {s for s in sids if not s.startswith("ipc")} | {f"ipc{n}" for n in range(len(ipc))}
        assert _fails(h) == 0 and set(h.hub.active) == expected


async def test_nb_tls_33_revocation_set_full_busy_and_clear(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-TLS-33: with 4096 fingerprints registered, ``close_sessions`` for a new fingerprint raises ``E_BUSY`` and
    changes nothing (its session stays ACTIVE, the set is unchanged), re-registering a present fingerprint still works,
    and the earliest revoked certificate is still refused at the hand-off and at the ACTIVE entry. ``clear_revoked``
    removes only present entries (count returned, any case / colon form); afterwards the new fingerprint can be
    registered and a cleared certificate is admitted again."""
    v_cert, v_key = pki.issue_client(tmp_path, "nb-victim")
    c_cert, c_key = pki.issue_client(tmp_path, "nb-second")
    fp_v, fp_c = pki.fingerprint(v_cert), pki.fingerprint(c_cert)
    tls = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key),
           "client_auth": "optional", "client_ca_file": str(pki.ca_cert)}  # fmt: skip
    listeners = [{"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls}]
    victim, second = _mtls(pki, v_cert, v_key), _mtls(pki, c_cert, c_key)
    async with NbHarness(tmp_path, strategies={"v": {}, "c": {}}, listeners=listeners) as h:
        srv, _ = _tls_srv(h, 0)
        v = await h.connect("v", tls=victim)
        assert h.handle.close_sessions(client_cert_sha256=fp_v) == 1
        await _bye(v)
        for i in range(1, 4096):
            assert h.handle.close_sessions(client_cert_sha256=f"{i:064x}") == 0
        assert len(h.hub.revoked_fps) == 4096
        c = await h.connect("c", tls=second)

        for kw in ({"client_cert_sha256": fp_c}, {"strategy_id": "c", "client_cert_sha256": fp_c}):
            with pytest.raises(GatewayError) as ei:
                h.handle.close_sessions(**kw)
            assert ei.value.code == E_BUSY
        assert len(h.hub.revoked_fps) == 4096 and not h.hub.is_revoked(fp_c)
        assert h.hub.active["c"].state is NbState.ACTIVE
        await _alive(c)
        assert h.handle.close_sessions(client_cert_sha256=fp_v) == 0

        await _refused_after_tls(h.client(0, tls=victim))
        assert h.metric("nb_tls_revoked_cert_total") == 1
        srv.is_revoked = None
        try:
            late, _ = await _preauth(h, 0, victim)
            late.send_hello("v", h.secret("v"))
            assert await _bye(late) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        finally:
            srv.is_revoked = h.hub.is_revoked
        assert "v" not in h.hub.active

        assert h.handle.clear_revoked([f"{1:064x}", "ff" * 32]) == 1
        assert h.handle.close_sessions(client_cert_sha256=fp_c) == 1
        assert await _bye(c) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        assert len(h.hub.revoked_fps) == 4096
        colon = ":".join(fp_v[i : i + 2] for i in range(0, 64, 2)).upper()
        assert h.handle.clear_revoked([colon]) == 1 and h.handle.clear_revoked(fp_v) == 0
        assert (await h.connect("v", tls=victim)).hello_ack is not None
        assert _fails(h) == 0
