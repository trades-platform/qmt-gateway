"""Northbound quote fan-out, subscription lifecycle and versioned account status (tasks §17.1–§17.3, design D14).

IDs: T-NB-QTE-04 .. T-NB-QTE-17, T-NB-QTE-21 .. T-NB-QTE-23. Real ``GatewayService`` + ``ScriptedAgent`` + started hub
(``NbHarness``, FakeClock, ``run_ticker=False``). Quotes enter either over the Agent link (``quote`` batch frames) or
through ``QuoteHub.ingest_rows`` (the same LVC → sink path, synchronous); QuoteHub / AgentManager timers are driven by
calling their ``tick()`` explicitly.
"""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qmt_gateway.constants import E_FORBIDDEN, E_INVALID_PARAM, E_TIMEOUT, E_UNSUPPORTED_QUOTE_LEVEL
from qmt_gateway.core.agent_manager import AccountStatusEvent
from qmt_gateway.core.quotes import QuoteHub, decode_quote_row_v1
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.accounts import ACCOUNT_ID_RE
from qmt_gateway.domain.enums import AccountReadiness, AccountType
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.northbound import fanout as fanout_mod
from qmt_gateway.northbound.fanout import (
    ACCOUNT_STATUS_FRAME_MAX_BYTES,
    QUOTE_FRAME_MAX_BYTES,
    encode_quote_frame,
    quote_key,
)
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol.codec import CODEC_JSON, CODEC_MSGPACK, decode_envelope, encode_envelope
from qmt_gateway.sdk import ClientHandlers, ClientState, GatewayClient
from qmt_gateway.transport.spi import Prio
from tests.helpers.nb_client import Frame, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness

REPO = Path(__file__).resolve().parents[2]
SRC = "htsc-01"
X = "600000.SH"
Y = "600519.SH"
C = "000001.SZ"  # control symbol: pushed last to prove everything queued before it was delivered
READY = AccountReadiness.READY
RECONCILING = AccountReadiness.RECONCILING
OFFLINE = AccountReadiness.OFFLINE
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1
QUOTES_CFG: dict[str, Any] = {"source_agents": [SRC], "prefill_on_subscribe": False, "unsubscribe_linger_s": 5}
# Small socket send buffer + 1 KiB LO watermark: a paused client backs the server's LO queue up quickly.
SLOW_LISTENER: dict[str, Any] = {
    "url": "tcp://127.0.0.1:0",
    "tuning": {"sndbuf": 16384, "lo_write_watermark": 1024, "hi_write_watermark": 1048576},
}
_TS = itertools.count(1765000000000)


def _harness(
    tmp_path: Path,
    *,
    strategies: dict[str, dict[str, Any]] | None = None,
    northbound: dict[str, Any] | None = None,
    listeners: list[dict[str, Any]] | None = None,
    agent_listen: dict[str, Any] | None = None,
) -> NbHarness:
    extra: dict[str, Any] = {"quotes": dict(QUOTES_CFG)}
    if agent_listen is not None:
        extra["agent_listen"] = {"endpoints": ["tcp://127.0.0.1:0"], **agent_listen}
    return NbHarness(tmp_path, strategies=strategies, northbound=northbound, listeners=listeners, extra=extra)


def _qh(h: NbHarness) -> QuoteHub:
    return h.svc._app.quotes


def _sess(h: NbHarness, sid: str) -> NbSession:
    s = h.session_of(sid)
    assert s is not None and s.ctx is not None
    return s


def _caller(s: NbSession) -> str:
    assert s.ctx is not None
    return s.ctx.caller_id


def _owners(h: NbHarness, sym: str) -> set[str]:
    return set(_qh(h)._sub_owners.get(sym, set()))


def _row(sym: str, ts_ms: int) -> list[Any]:
    return [sym, ts_ms, 10.5, 10.4, 10.6, 10.3, 10.45, 100, 1050.0, [10.49] * 5, [1] * 5, [10.51] * 5, [1] * 5, 0]


def _push(h: NbHarness, *syms: str) -> int:
    """One LVC update per symbol through ``QuoteHub.ingest_rows`` (synchronous fan-out); returns its ``exch_ts_ms``."""
    ts = next(_TS)
    _qh(h).ingest_rows(SRC, [_row(s, ts) for s in syms], h.clock.now_us())
    return ts


def _agent_push(h: NbHarness, *syms: str) -> int:
    """One ``quote`` batch frame over the Agent link (asynchronous); returns its ``exch_ts_ms``."""
    assert h.agent is not None
    ts = next(_TS)
    h.agent.send(t="quote", p={"f": 1, "rows": [_row(s, ts) for s in syms]})
    return ts


def _agent_calls(h: NbHarness, method: str) -> list[list[str]]:
    assert h.agent is not None
    return [list(p.get("symbols", [])) for _rid, m, p in h.agent.rpc_reqs if m == method]


class _Gate:
    """Holds the Agent's replies to ``method`` until :meth:`reply` (records ``(req_id, symbols)``)."""

    def __init__(self, h: NbHarness, method: str) -> None:
        assert h.agent is not None
        self.agent = h.agent
        self.method = method
        self.held: list[tuple[int, list[str]]] = []
        self.agent.handlers[method] = lambda _ag, rid, p: self.held.append((rid, list(p.get("symbols", []))))

    def reply(self, *, failed: dict[str, str] | None = None) -> list[str]:
        rid, syms = self.held.pop(0)
        p: dict[str, Any] = {"aseq_at": 0}
        if self.method == "subscribe_quote":
            p.update(subscribed={}, already=[], failed=failed or {})
        self.agent.send(t="rpc_resp", id=rid, p=p)
        return syms

    def remove(self) -> None:
        self.agent.handlers.pop(self.method, None)


def _ok(f: Frame) -> Any:
    assert f.e is None, f.e
    return f.p


async def _sub(cli: NbTestClient, syms: Iterable[str], **kw: Any) -> Frame:
    return await cli.rpc("subscribe_quotes", {"symbols": list(syms), **kw})


async def _unsub(cli: NbTestClient, syms: Iterable[str], **kw: Any) -> Frame:
    return await cli.rpc("unsubscribe_quotes", {"symbols": list(syms), **kw})


def _quotes(cli: NbTestClient, sym: str | None = None, frames: list[Frame] | None = None) -> list[Frame]:
    return [f for f in (cli.frames if frames is None else frames) if f.t == "quote" and sym in (None, f.p["symbol"])]


async def _first(cli: NbTestClient, t: str, pred: Callable[[Frame], bool], timeout: float = 3.0) -> Frame:
    for f in list(cli.frames):
        if f.t == t and pred(f):
            return f
    return await cli.recv_until(t, pred=pred, timeout=timeout)


async def _wait_quote(cli: NbTestClient, sym: str, ts: int, timeout: float = 3.0) -> Frame:
    return await _first(cli, "quote", lambda f: f.p["symbol"] == sym and f.p["exch_ts_ms"] == ts, timeout)


async def _wait_resp(cli: NbTestClient, rid: int, timeout: float = 3.0) -> Frame:
    return await _first(cli, "rpc_resp", lambda f: f.id == rid, timeout)


def _statuses(cli: NbTestClient, acc: str | None = None) -> list[dict[str, Any]]:
    return [f.p for f in cli.frames if f.t == "account_status" and acc in (None, f.p["account_id"])]


async def _initial_statuses(h: NbHarness, cli: NbTestClient) -> dict[str, dict[str, Any]]:
    await h.wait_until(lambda: len(_statuses(cli)) >= 2)
    return {p["account_id"]: p for p in _statuses(cli)}


async def _wait_status(cli: NbTestClient, acc: str, ver: int, timeout: float = 3.0) -> dict[str, Any]:
    f = await _first(cli, "account_status", lambda f: f.p["account_id"] == acc and f.p["state_ver"] == ver, timeout)
    p: dict[str, Any] = f.p
    return p


def _index_of(cli: NbTestClient, frame: Frame) -> int:
    return next(i for i, f in enumerate(cli.frames) if f is frame)


async def _set_state(h: NbHarness, acc: str, state: AccountReadiness) -> None:
    """Change readiness in the AgentManager (notification queued) and wait until the hub's consumer handled it."""
    proj = h.hub.status
    n = proj.notifications
    h.svc._app.agents.set_account_state(acc, state, "test")
    await h.wait_until(lambda: proj.notifications > n)


def _lo_keys(s: NbSession) -> list[str]:
    return list(s.peer._sched.lo)  # type: ignore[attr-defined]  # transport scheduler, test-only introspection


async def _clog(h: NbHarness, cli: NbTestClient, s: NbSession, syms: list[str], *, max_rounds: int = 400) -> None:
    """Pause the client and flood ``syms`` until the server's LO queue stays backed up: three rounds in a row in which
    the writer could not take a single LO frame (socket buffers and the paused reader's receive window full). A queue
    that merely lags still drains while the reader is paused, as the receive window keeps opening for a while."""
    cli.pause_reading()
    stalled = 0
    for _ in range(max_rounds):
        _push(h, *syms)
        queued = s.peer.stats().lo_keys
        await asyncio.sleep(0.01)
        stalled = stalled + 1 if queued > 0 and s.peer.stats().lo_keys == queued else 0
        if stalled >= 3:
            return
    raise AssertionError("the server-side LO queue never backed up")


# ---------------------------------------------------------------------------------------------- §17.1 fan-out


async def test_nb_qte_04_one_encode_per_codec_for_many_sessions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-QTE-04: four sessions (2 JSON, 2 MessagePack) on one symbol → each quote update is encoded exactly once
    per codec; every session of a codec gets the very same bytes; the index holds all four sessions."""
    sids = ("jsa1", "jsb1", "mpa1", "mpb1")
    async with _harness(tmp_path, strategies={sid: {} for sid in sids}) as h:
        clis = {sid: await h.connect(sid, codecs=("msgpack",) if sid.startswith("mp") else ("json",)) for sid in sids}
        assert {sid: c.codec for sid, c in clis.items()} == {
            "jsa1": CODEC_JSON,
            "jsb1": CODEC_JSON,
            "mpa1": CODEC_MSGPACK,
            "mpb1": CODEC_MSGPACK,
        }
        for c in clis.values():
            _ok(await _sub(c, [X]))
        assert _agent_calls(h, "subscribe_quote") == [[X]]  # one shared upstream subscription
        assert h.hub.fanout.sessions_for(X) == {_sess(h, sid) for sid in sids}

        encoded: list[tuple[str, str]] = []
        real = fanout_mod.encode_envelope

        def counting(**kw: Any) -> bytes:
            encoded.append((kw["t"], kw["codec"]))
            return real(**kw)

        monkeypatch.setattr(fanout_mod, "encode_envelope", counting)
        sent0 = h.metric("nb_quotes_sent_total")
        ts = _agent_push(h, X)
        got = {sid: await _wait_quote(c, X, ts) for sid, c in clis.items()}
        assert sorted(encoded) == [("quote", CODEC_JSON), ("quote", CODEC_MSGPACK)]
        assert got["jsa1"].raw == got["jsb1"].raw and got["mpa1"].raw == got["mpb1"].raw
        assert got["jsa1"].codec == CODEC_JSON and got["mpa1"].codec == CODEC_MSGPACK
        assert got["jsa1"].p == got["mpa1"].p
        assert h.metric("nb_quotes_sent_total") - sent0 == 4

        # every new LVC update is encoded once per codec again; unsubscribed symbols are never encoded
        ts2 = _push(h, X, Y)
        for c in clis.values():
            await _wait_quote(c, X, ts2)
        assert len(encoded) == 4 and encoded.count(("quote", CODEC_JSON)) == 2
        assert all(not _quotes(c, Y) for c in clis.values())

        # a closed session leaves the index and no longer costs an encode or a send
        clis["mpb1"].close()
        await h.wait_until(lambda: len(h.hub.fanout.sessions_for(X)) == 3)
        ts3 = _push(h, X)
        await _wait_quote(clis["mpa1"], X, ts3)
        assert len(encoded) == 6


async def test_nb_qte_05_only_subscribed_symbols_are_pushed_lo_with_quote_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-QTE-05: only subscribed symbols reach the session, as LO frames merged under ``q:<symbol>`` with a
    map-encoded ``QuoteSnapshot`` (``*_e4``); the design document states the same merge keys."""
    async with _harness(tmp_path) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        assert _ok(await _sub(cli, [X])) == {"subscribed": [X], "newly_subscribed": [X], "failed": {}}

        sends: list[tuple[str, Prio, str | None]] = []
        real_send = s.send

        def spy(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            sends.append((decode_envelope(frame)[0].t, prio, coalesce_key))
            return real_send(frame, prio, coalesce_key)

        monkeypatch.setattr(s, "send", spy)
        _agent_push(h, X, Y, C)
        ts = _agent_push(h, Y, C, X)
        last = await _wait_quote(cli, X, ts)
        assert {f.p["symbol"] for f in _quotes(cli)} == {X}
        quote_sends = [(prio, key) for t, prio, key in sends if t == "quote"]
        assert quote_sends and set(quote_sends) == {(Prio.LO, "q:600000.SH")}
        assert all(prio is Prio.HI for t, prio, _ in sends if t != "quote")

        env = last.env
        assert env is not None and env.acc is None and env.seq is None and env.id is None
        snap = msgspec.convert(last.p, QuoteSnapshot)
        assert snap.symbol == X and snap.level == "LEVEL_1" and snap.last_e4 == 105000
        assert snap.bid_px_e4 == [104900] * 5 and snap.ask_vol == [1] * 5
        assert {"last_e4", "open_e4", "pre_close_e4", "amount_e4", "bid_px_e4", "ask_px_e4"} <= set(last.p)

        # the merge keys asserted here are the ones the design document gives
        doc = (REPO / "doc" / "design.md").read_text(encoding="utf-8")
        block = doc[doc.index("**行情与账户状态**") :]
        block = block[: block.index("\n### ")]
        assert "`q:<symbol>`" in block and "`b:<period>:<symbol>`" in block and '`t="bar"`' in block
        assert quote_key(X) == "q:<symbol>".replace("<symbol>", X)


# ---------------------------------------------------------------------------------------------- §17.2 lifecycle


async def test_nb_qte_06_unsubscribe_drops_pending_lo_frames_before_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-QTE-06: a slow reader has ``q:600000.SH`` pending in its LO queue; ``unsubscribe_quotes`` removes the
    index entry, drops the pending frame, releases the owner and only then answers — no quote of the symbol follows."""
    fillers = [f"{600100 + i:06d}.SH" for i in range(200)]
    async with _harness(tmp_path, listeners=[SLOW_LISTENER]) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        caller = _caller(s)
        _ok(await _sub(cli, [X, C, *fillers]))
        await _clog(h, cli, s, fillers)
        assert h.metric("nb_quotes_coalesced_total") >= s.peer.stats().coalesced_total > 0
        _push(h, X)
        assert quote_key(X) in _lo_keys(s)

        events: list[tuple[str, Any]] = []
        real_drop = s.peer.drop_lo
        real_send = s.send

        def drop_spy(keys: Iterable[str]) -> int:
            keys = list(keys)
            state = (X in s.quote_symbols, s in h.hub.fanout.sessions_for(X), caller in _owners(h, X))
            n = real_drop(keys)
            events.append(("drop_lo", (keys, n, state)))
            return n

        def send_spy(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            env = decode_envelope(frame)[0]
            if env.t == "rpc_resp" and env.id == 900:
                events.append(("rpc_resp", caller in _owners(h, X)))
            return real_send(frame, prio, coalesce_key)

        monkeypatch.setattr(s.peer, "drop_lo", drop_spy)
        monkeypatch.setattr(s, "send", send_spy)
        cli.send_rpc("unsubscribe_quotes", {"symbols": ["600000.sh"]}, id=900)
        await h.wait_until(lambda: len(events) == 2)
        # ① index removed and ② pending LO frame dropped while ③ the owner was still held; ④ answer after release
        assert events == [("drop_lo", ([quote_key(X)], 1, (False, False, True))), ("rpc_resp", False)]
        assert quote_key(X) not in _lo_keys(s)
        _push(h, X)  # after the unsubscribe nothing is queued for the symbol any more
        assert quote_key(X) not in _lo_keys(s) and _lo_keys(s)
        ts_c = _push(h, C)

        cli.resume_reading()
        resp = await _wait_resp(cli, 900, timeout=5.0)
        assert _ok(resp) == {"unsubscribed": [X]}
        await _wait_quote(cli, C, ts_c, timeout=10.0)  # queued after the whole backlog
        assert not _quotes(cli, X, cli.frames[_index_of(cli, resp) :])
        assert not _quotes(cli, X)  # the only X update was pending and got dropped
        assert not s.closed


async def test_nb_qte_07_other_sessions_keep_receiving_after_one_unsubscribes(tmp_path: Path) -> None:
    """T-NB-QTE-07: A and B share ``000001.SZ``; A unsubscribes → A stops receiving it, B keeps receiving it, the
    shared upstream subscription is untouched (no linger, no Agent unsubscribe)."""
    async with _harness(tmp_path, strategies={"alpha1": {}, "beta1": {}}) as h:
        a = await h.connect("alpha1")
        b = await h.connect("beta1")
        sa, sb = _sess(h, "alpha1"), _sess(h, "beta1")
        assert _ok(await _sub(a, [C, Y]))["newly_subscribed"] == [C, Y]
        assert _ok(await _sub(b, [C])) == {"subscribed": [C], "newly_subscribed": [], "failed": {}}
        assert _agent_calls(h, "subscribe_quote") == [[C, Y]]
        ts = _agent_push(h, C)
        await _wait_quote(a, C, ts)
        await _wait_quote(b, C, ts)

        resp = await _unsub(a, [C])
        assert _ok(resp) == {"unsubscribed": [C]}
        assert h.hub.fanout.sessions_for(C) == {sb} and sa.quote_symbols == {Y}
        assert _owners(h, C) == {_caller(sb)}
        ts2 = _agent_push(h, C, Y)
        await _wait_quote(b, C, ts2)
        await _wait_quote(a, Y, ts2)  # A is alive and still gets its other symbol
        assert not _quotes(a, C, a.frames[_index_of(a, resp) :])
        assert C not in _qh(h)._linger_deadlines and C in _qh(h)._confirmed_upstream
        assert not _agent_calls(h, "unsubscribe_quote")


async def test_nb_qte_08_disconnect_releases_and_linger_expiry_unsubscribes_upstream(tmp_path: Path) -> None:
    """T-NB-QTE-08: disconnect releases the session's owner (debounced); a re-subscribe within the debounce hits the
    confirmed subscription; at linger expiry the key leaves ``_confirmed_upstream`` synchronously, before the upstream
    unsubscribe, so later subscribes (unsubscribe in flight or completed) really reach the Agent again."""
    async with _harness(tmp_path, strategies={"alpha1": {}, "beta1": {}, "gamma1": {}}) as h:
        q = _qh(h)
        a = await h.connect("alpha1")
        sa = _sess(h, "alpha1")
        _ok(await _sub(a, [X]))
        assert X in q._confirmed_upstream
        a.close()
        await h.wait_until(lambda: sa.detached)
        assert _owners(h, X) == set() and not h.hub.fanout.sessions_for(X)
        assert X in q._linger_deadlines and X in q._confirmed_upstream and not _agent_calls(h, "unsubscribe_quote")

        b = await h.connect("beta1")  # within the debounce: served by the confirmed upstream subscription
        sb = _sess(h, "beta1")
        assert _ok(await _sub(b, [X]))["newly_subscribed"] == []
        assert len(_agent_calls(h, "subscribe_quote")) == 1 and X not in q._linger_deadlines
        b.close()
        await h.wait_until(lambda: sb.detached)
        assert X in q._linger_deadlines

        gate = _Gate(h, "unsubscribe_quote")
        h.clock.advance(4.9)
        q.tick()
        assert X in q._confirmed_upstream and not _agent_calls(h, "unsubscribe_quote")
        h.clock.advance(0.2)
        q.tick()
        assert X not in q._confirmed_upstream and X not in q._linger_deadlines  # synchronously, before the RPC
        await h.wait_until(lambda: bool(gate.held))
        assert gate.held[0][1] == [X]

        # (a) upstream unsubscribe still in flight → a new subscribe is a real upstream subscribe
        g = await h.connect("gamma1")
        sg = _sess(h, "gamma1")
        assert _ok(await _sub(g, [X]))["newly_subscribed"] == [X]
        assert _agent_calls(h, "subscribe_quote") == [[X], [X]]
        gate.reply()
        gate.remove()
        ts = _agent_push(h, X)
        await _wait_quote(g, X, ts)

        # (b) debounce expiry with the upstream unsubscribe completed → subscribe reaches the Agent again
        g.close()
        await h.wait_until(lambda: sg.detached)
        h.clock.advance(5.1)
        q.tick()
        await h.wait_until(lambda: len(_agent_calls(h, "unsubscribe_quote")) == 2)
        await h.wait_until(lambda: not q._pending_unsub and not q._linger_deadlines)
        assert X not in q._confirmed_upstream
        a2 = await h.connect("alpha1")
        assert _ok(await _sub(a2, [X]))["newly_subscribed"] == [X]
        assert _agent_calls(h, "subscribe_quote") == [[X], [X], [X]]
        ts2 = _agent_push(h, X)
        await _wait_quote(a2, X, ts2)


async def test_nb_qte_09_inflight_subscribe_during_disconnect_leaves_no_owner(tmp_path: Path) -> None:
    """T-NB-QTE-09: the session disconnects while its subscribe waits for the Agent → owner released synchronously,
    the RPC task cancelled; the late upstream success leaves no owner and the symbol is unsubscribed after the
    debounce. A subscribe that completes after the transport closed is released again by the handler itself."""
    async with _harness(tmp_path, strategies={"alpha1": {}, "beta1": {}}) as h:
        q = _qh(h)
        gate = _Gate(h, "subscribe_quote")
        a = await h.connect("alpha1")
        sa = _sess(h, "alpha1")
        caller = _caller(sa)
        a.send_rpc("subscribe_quotes", {"symbols": [X]})
        await h.wait_until(lambda: bool(gate.held))
        assert caller in _owners(h, X) and X in q._upstream_inflight
        assert h.hub.fanout.quota_used(sa) == 1
        (task,) = sa.rpc_tasks.values()

        a.close()
        await h.wait_until(lambda: sa.detached)
        assert caller not in _owners(h, X)  # synchronous release_quote_caller at close
        assert not sa.quote_symbols and not h.hub.fanout.sessions_for(X) and h.hub.fanout.quota_used(sa) == 0
        await h.wait_until(task.done)
        assert task.cancelled()

        gate.reply()  # the shared upstream step succeeds after its only waiter left
        await h.wait_until(lambda: X not in q._upstream_inflight)
        assert _owners(h, X) == set() and X in q._linger_deadlines
        h.clock.advance(5.1)
        q.tick()
        await h.wait_until(lambda: _agent_calls(h, "unsubscribe_quote") == [[X]])

        # completion after the close (transport gone, hub not yet notified): the handler releases again
        gate.remove()
        await h.connect("beta1")
        sb = _sess(h, "beta1")

        async def close_then_return(fn: Callable[[], Any]) -> Any:
            out = await fn()
            sb.peer.close("test_close")
            return out

        res = await h.hub.fanout.subscribe(sb, [Y], call=close_then_return)
        assert res == w.SubscribeQuotesResultDTO(subscribed=[], newly_subscribed=[], failed={})
        assert not sb.detached  # released by the handler, not by the (later) hub detach
        assert _caller(sb) not in _owners(h, Y) and not h.hub.fanout.sessions_for(Y) and not sb.quote_symbols
        assert h.hub.fanout.quota_used(sb) == 0


async def test_nb_qte_10_upstream_timeout_rolls_back_only_this_calls_owners(tmp_path: Path) -> None:
    """T-NB-QTE-10: the upstream ``subscribe_quote`` times out → ``E_TIMEOUT``; the session holds nothing it added
    in that call, keeps what it held before (still pushed) and its quota reservation is returned."""
    async with _harness(tmp_path, agent_listen={"rpc_timeouts_ms": {"subscribe_quote": 1000}}) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        caller = _caller(s)
        _ok(await _sub(cli, [Y]))
        gate = _Gate(h, "subscribe_quote")
        cli.send_rpc("subscribe_quotes", {"symbols": [Y, X]}, id=700)
        await h.wait_until(lambda: bool(gate.held))
        assert gate.held[0][1] == [X]  # only X needs an upstream 0 -> 1
        assert h.hub.fanout.quota_used(s) == 2 and caller in _owners(h, X)

        h.clock.advance(1.1)
        h.svc._app.agents.tick()  # Agent RPC deadline on the FakeClock
        resp = await _wait_resp(cli, 700)
        assert resp.e is not None and resp.e["code"] == E_TIMEOUT
        assert _owners(h, X) == set() and caller in _owners(h, Y)
        assert s.quote_symbols == {Y} and not h.hub.fanout.sessions_for(X) and h.hub.fanout.quota_used(s) == 1
        ts = _push(h, X, Y)
        await _wait_quote(cli, Y, ts)
        assert not _quotes(cli, X)


async def test_nb_qte_11_subscribe_then_unsubscribe_execute_in_order(tmp_path: Path) -> None:
    """T-NB-QTE-11: ``subscribe_quotes`` immediately followed by ``unsubscribe_quotes`` of the same symbol: the
    unsubscribe waits for the subscribe (session lock), the answers come in order and no quote follows the second."""
    async with _harness(tmp_path) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        _ok(await _sub(cli, [C]))
        gate = _Gate(h, "subscribe_quote")
        cli.send_rpc("subscribe_quotes", {"symbols": [X]}, id=801)
        cli.send_rpc("unsubscribe_quotes", {"symbols": [X]}, id=802)
        await h.wait_until(lambda: bool(gate.held))
        await h.settle(0.05)
        assert s.quote_lock.locked() and len(s.rpc_tasks) == 2
        assert not [f for f in cli.received("rpc_resp") if f.id in (801, 802)]

        gate.reply()
        r2 = await _wait_resp(cli, 802)
        r1 = await _wait_resp(cli, 801)
        assert _index_of(cli, r1) < _index_of(cli, r2)
        assert _ok(r1)["subscribed"] == [X] and _ok(r2) == {"unsubscribed": [X]}
        assert _caller(s) not in _owners(h, X) and s.quote_symbols == {C}
        ts = _push(h, X, C)
        await _wait_quote(cli, C, ts)
        assert not _quotes(cli, X, cli.frames[_index_of(cli, r2) :])


async def test_nb_qte_12_case_and_duplicate_symbols_count_once(tmp_path: Path) -> None:
    """T-NB-QTE-12: ``["600000.sh", "600000.SH"]`` is one quota unit and one upstream symbol; quotes arrive under the
    canonical symbol; invalid symbols → ``E_INVALID_PARAM{field:"symbols"}``; unsubscribe normalizes the same way."""
    async with _harness(tmp_path, strategies={"alpha1": {"max_quote_symbols": 1}}) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        assert _ok(await _sub(cli, ["600000.sh", "600000.SH", "600000.sh"])) == {
            "subscribed": [X],
            "newly_subscribed": [X],
            "failed": {},
        }
        assert _agent_calls(h, "subscribe_quote") == [[X]]
        assert s.quote_symbols == {X} and h.hub.fanout.quota_used(s) == 1 and _owners(h, X) == {_caller(s)}
        ts = _agent_push(h, X)
        assert (await _wait_quote(cli, X, ts)).p["symbol"] == X

        assert _ok(await _sub(cli, ["600000.Sh"]))["subscribed"] == [X]  # already held: no extra unit
        e = (await _sub(cli, [Y])).e
        assert e == {"code": E_FORBIDDEN, "msg": "forbidden", "data": {"reason": "max_quote_symbols"}}
        for bad in (["600000.XX"], [X, "60000.SH"], ["BJ430047.BJ"]):
            e = (await _sub(cli, bad)).e
            assert e is not None and e["code"] == E_INVALID_PARAM and e["data"] == {"field": "symbols"}
        assert len(_agent_calls(h, "subscribe_quote")) == 1 and s.quote_symbols == {X}

        assert _ok(await _unsub(cli, ["600000.sh", "600000.SH"])) == {"unsubscribed": [X]}
        assert h.hub.fanout.quota_used(s) == 0 and not s.quote_symbols
        assert _ok(await _sub(cli, [Y]))["subscribed"] == [Y]  # the unit is free again


async def test_nb_qte_13_level2_and_quota_rejected_without_agent_calls(tmp_path: Path) -> None:
    """T-NB-QTE-13: ``LEVEL_2`` → ``E_UNSUPPORTED_QUOTE_LEVEL`` with zero Agent calls and no state change; the third
    symbol of ``max_quote_symbols: 2`` → ``E_FORBIDDEN{reason}`` with existing subscriptions unchanged; a pending
    subscribe's reservation counts against the quota until it completes."""
    async with _harness(tmp_path, strategies={"alpha1": {"max_quote_symbols": 2}}) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        n0 = len(h.agent.rpc_reqs) if h.agent else 0
        for method in ("subscribe_quotes", "unsubscribe_quotes"):
            e = (await cli.rpc(method, {"symbols": [X], "level": "LEVEL_2"})).e
            assert e == {"code": E_UNSUPPORTED_QUOTE_LEVEL, "msg": "unsupported quote level"}
        assert h.agent is not None and len(h.agent.rpc_reqs) == n0
        assert _owners(h, X) == set() and h.hub.fanout.quota_used(s) == 0

        _ok(await _sub(cli, [X, Y]))
        calls = len(_agent_calls(h, "subscribe_quote"))
        for syms in ([C], [X, C], [C, "000002.SZ"]):
            e = (await _sub(cli, syms)).e
            assert e == {"code": E_FORBIDDEN, "msg": "forbidden", "data": {"reason": "max_quote_symbols"}}
        assert len(_agent_calls(h, "subscribe_quote")) == calls
        assert s.quote_symbols == {X, Y} and _owners(h, X) == _owners(h, Y) == {_caller(s)} and not _owners(h, C)
        ts = _agent_push(h, X, Y, C)
        await _wait_quote(cli, X, ts)
        await _wait_quote(cli, Y, ts)
        assert not _quotes(cli, C)

        _ok(await _unsub(cli, [Y]))
        assert h.hub.fanout.quota_used(s) == 1
        d = "000002.SZ"
        gate = _Gate(h, "subscribe_quote")
        cli.send_rpc("subscribe_quotes", {"symbols": [d]}, id=600)
        await h.wait_until(lambda: bool(gate.held))
        assert h.hub.fanout.quota_used(s) == 2  # X subscribed + D reserved while in flight
        e = (await _sub(cli, [C])).e  # answered at once, while the first call still holds the session lock
        assert e is not None and e["code"] == E_FORBIDDEN and len(gate.held) == 1
        gate.reply()
        assert _ok(await _wait_resp(cli, 600))["subscribed"] == [d]
        assert h.hub.fanout.quota_used(s) == 2 and s.quote_symbols == {X, d}


# ---------------------------------------------------------------------------------------------- §17.3 status


async def test_nb_qte_14_readiness_change_is_pushed_hi_with_larger_state_ver(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-QTE-14: initial ``account_status`` per account after ``hello_ack``; a readiness change is pushed (HI) on
    the next tick with a larger ``state_ver``; two versions between ticks collapse into one frame with the final
    state; ``get_account_status`` returns the same projection and no internal fields."""
    async with _harness(tmp_path) as h:
        cli = await h.connect("alpha1")
        s = _sess(h, "alpha1")
        init = await _initial_statuses(h, cli)
        assert set(init) == {STOCK, CREDIT} and {p["readiness"] for p in init.values()} == {"READY"}
        assert all(set(p) == {"account_id", "account_type", "readiness", "state_ver", "ts_us"} for p in init.values())
        assert init[STOCK]["account_type"] == "STOCK" and init[CREDIT]["account_type"] == "CREDIT"
        v0 = init[STOCK]["state_ver"]

        prios: list[Prio] = []
        real_send = s.send

        def spy(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            if decode_envelope(frame)[0].t == "account_status":
                prios.append(prio)
            return real_send(frame, prio, coalesce_key)

        monkeypatch.setattr(s, "send", spy)
        await _set_state(h, STOCK, RECONCILING)
        assert len(_statuses(cli)) == 2  # sent by the tick, not by the consumer
        h.tick()
        p1 = await _wait_status(cli, STOCK, v0 + 1)
        assert p1["readiness"] == "RECONCILING" and p1["account_type"] == "STOCK"

        await _set_state(h, STOCK, OFFLINE)
        await _set_state(h, STOCK, READY)
        h.tick()
        p2 = await _wait_status(cli, STOCK, v0 + 3)
        assert p2["readiness"] == "READY"
        h.tick()
        await h.settle(0.05)
        assert [p["state_ver"] for p in _statuses(cli, STOCK)] == [v0, v0 + 1, v0 + 3]  # OFFLINE merged away
        assert len(_statuses(cli, CREDIT)) == 1
        assert prios == [Prio.HI, Prio.HI]

        res = _ok(await cli.rpc("get_account_status"))
        by_acc = {a["account_id"]: a for a in res["accounts"]}
        assert [a["account_id"] for a in res["accounts"]] == sorted([STOCK, CREDIT])
        assert by_acc[STOCK]["state_ver"] == v0 + 3 and by_acc[STOCK]["readiness"] == "READY"
        assert by_acc[CREDIT]["state_ver"] == init[CREDIT]["state_ver"]
        assert all(set(a) == {"account_id", "account_type", "readiness", "state_ver", "ts_us"} for a in by_acc.values())


async def test_nb_qte_15_lost_notification_converges_within_reconcile_period(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-QTE-15: the change notification is dropped (subscriber queue full) → the periodic full re-read finds the
    change and the session receives it within one ``account_status_reconcile_s``."""
    async with _harness(tmp_path, northbound={"account_status_reconcile_s": 2}) as h:
        cli = await h.connect("alpha1")
        init = await _initial_statuses(h, cli)
        proj = h.hub.status
        h.tick()  # the projector's first tick re-reads everything and schedules the next reconcile
        due = proj._next_reconcile
        assert due is not None and due == pytest.approx(h.clock.mono() + 2.0)

        agents = h.svc._app.agents
        assert agents._status_queues

        def full(_ev: Any) -> None:
            raise asyncio.QueueFull

        for sq in list(agents._status_queues):
            monkeypatch.setattr(sq, "put_nowait", full)
        n = proj.notifications
        agents.set_account_state(STOCK, RECONCILING, "test")
        await h.settle(0.05)
        assert proj.notifications == n  # the notification is lost

        while h.clock.mono() + 0.1 < due:
            h.advance(100)
        await h.settle(0.05)
        assert len(_statuses(cli, STOCK)) == 1  # nothing before the reconcile
        h.clock.set_mono(due)
        h.tick()
        p = await _wait_status(cli, STOCK, init[STOCK]["state_ver"] + 1)
        assert p["readiness"] == "RECONCILING"


async def test_nb_qte_16_stale_notification_after_snapshot_does_not_regress(tmp_path: Path) -> None:
    """T-NB-QTE-16: notifications are only triggers — a queued older ``RECONCILING`` notification processed after a
    session's ``READY`` snapshot re-reads ``READY``: no regression is pushed and ``state_ver`` does not move."""
    async with _harness(tmp_path, strategies={"alpha1": {}, "beta1": {}}) as h:
        agents = h.svc._app.agents
        proj = h.hub.status
        a = await h.connect("alpha1")
        v = (await _initial_statuses(h, a))[STOCK]["state_ver"]

        # RECONCILING then READY queued before the consumer runs; the new session snapshots READY
        agents.set_account_state(STOCK, RECONCILING, "test")
        agents.set_account_state(STOCK, READY, "test")
        b = await h.connect("beta1")
        pb = (await _initial_statuses(h, b))[STOCK]
        assert (pb["readiness"], pb["state_ver"]) == ("READY", v)

        # an explicitly stale notification arriving after the snapshot
        stale = AccountStatusEvent(
            account_id=STOCK, agent_id=SRC, old_state=READY, new_state=RECONCILING, ts_us=0, reason="stale"
        )
        n = proj.notifications
        for sq in list(agents._status_queues):
            sq.put_nowait(stale)
        await h.wait_until(lambda: proj.notifications >= n + 1)
        for _ in range(3):
            h.advance(100)
        h.clock.set_mono(h.clock.mono() + proj.reconcile_s)
        h.tick()
        await h.settle(0.05)
        for cli in (a, b):
            assert [(p["readiness"], p["state_ver"]) for p in _statuses(cli, STOCK)] == [("READY", v)]
        cur = proj.current(STOCK)
        assert cur is not None and cur.state_ver == v and cur.readiness is READY


async def test_nb_qte_17_quote_and_account_status_frames_have_construction_upper_bounds(tmp_path: Path) -> None:
    """T-NB-QTE-17: worst-case ``quote`` frames are ≤ 4 KiB and ``account_status`` frames ≤ 1 KiB in both codecs
    (so LO memory ≤ ``lo_max_keys`` × 4 KiB); anything that would exceed the bound is never queued."""
    level_wide = [INT64_MIN] * 5
    worst = QuoteSnapshot(
        symbol="688999.SH",
        level="LEVEL_1",
        exch_ts_ms=INT64_MIN,
        recv_us=INT64_MIN,
        last_e4=INT64_MIN,
        open_e4=INT64_MIN,
        high_e4=INT64_MIN,
        low_e4=INT64_MIN,
        pre_close_e4=INT64_MIN,
        volume=2**64 - 1,
        amount_e4=INT64_MIN,
        bid_px_e4=level_wide,
        bid_vol=level_wide,
        ask_px_e4=level_wide,
        ask_vol=level_wide,
        status=INT64_MIN,
        stale=False,
    )
    # the Agent row decoder (the only producer of pushed snapshots) caps depth at 5 levels
    deep_row = ["600000.SH", 1, 1.0, 1, 1, 1, 1, 1, 1, [9.99] * 50, [7] * 50, [9.99] * 50, [7] * 50, 0]
    deep = decode_quote_row_v1(deep_row, 1)
    assert deep is not None and len(deep.bid_px_e4) == len(deep.ask_vol) == 5
    for codec in (CODEC_JSON, CODEC_MSGPACK):
        frame = encode_quote_frame(worst, codec, INT64_MIN)
        assert frame is not None and len(frame) <= QUOTE_FRAME_MAX_BYTES, (codec, None if frame is None else len(frame))

    acc = "a" * 32
    assert ACCOUNT_ID_RE.match(acc) and not ACCOUNT_ID_RE.match(acc + "a")
    longest_type = max(AccountType, key=lambda e: len(e.value))
    longest_ready = max(AccountReadiness, key=lambda e: len(e.value))
    st = w.AccountStatusDTO(
        account_id=acc, account_type=longest_type, readiness=longest_ready, state_ver=INT64_MAX, ts_us=INT64_MIN
    )
    for codec in (CODEC_JSON, CODEC_MSGPACK):
        frame = encode_envelope(t="account_status", ts_us=INT64_MIN, codec=codec, p=st)
        assert len(frame) <= ACCOUNT_STATUS_FRAME_MAX_BYTES, (codec, len(frame))

    # over-bound or unencodable snapshots are never queued and never break QuoteHub's sink loop
    huge = msgspec.structs.replace(worst, symbol=X, level2_ext={"pad": "x" * QUOTE_FRAME_MAX_BYTES})
    unencodable = msgspec.structs.replace(worst, symbol=X, volume=2**70)
    assert encode_quote_frame(huge, CODEC_JSON, 1) is None and encode_quote_frame(unencodable, CODEC_MSGPACK, 1) is None
    async with _harness(tmp_path) as h:
        cli = await h.connect("alpha1", codecs=("msgpack",))
        _ok(await _sub(cli, [X]))
        statuses = await _initial_statuses(h, cli)
        assert all(len(f.raw) <= ACCOUNT_STATUS_FRAME_MAX_BYTES for f in cli.received("account_status"))
        assert set(statuses) == {STOCK, CREDIT}
        h.hub.fanout.on_quote(huge)
        h.hub.fanout.on_quote(unencodable)
        assert h.hub.fanout.unsendable_total == 2 and not _lo_keys(_sess(h, "alpha1"))
        ts = _push(h, X)
        f = await _wait_quote(cli, X, ts)
        assert len(f.raw) <= QUOTE_FRAME_MAX_BYTES and len(_quotes(cli)) == 1


async def test_nb_qte_21_slow_reader_under_quote_flood_still_converges_to_ready(tmp_path: Path) -> None:
    """T-NB-QTE-21: a slow reader's LO queue overflows ``lo_max_keys`` during a quote flood while the account turns
    ``READY``: the HI ``account_status`` is never evicted — the slow session finally receives ``READY`` and both the
    fast and the slow session converge to the same ``state_ver``."""
    syms = [f"{600100 + i:06d}.SH" for i in range(150)]
    async with _harness(
        tmp_path,
        strategies={"fast1": {}, "slow1": {}},
        listeners=[SLOW_LISTENER],
        northbound={"session": {"lo_max_keys": 100}},
    ) as h:
        fast = await h.connect("fast1")
        slow = await h.connect("slow1")
        sf, ss = _sess(h, "fast1"), _sess(h, "slow1")
        for cli in (fast, slow):
            await _initial_statuses(h, cli)
            _ok(await _sub(cli, syms))
        await _set_state(h, STOCK, RECONCILING)
        h.tick()
        v_rec = h.hub.status.current(STOCK)
        assert v_rec is not None
        for cli in (fast, slow):
            await _wait_status(cli, STOCK, v_rec.state_ver)

        await _clog(h, slow, ss, syms)
        assert ss.peer.stats().lo_evicted_total > 0  # more distinct LO keys offered than lo_max_keys
        await _set_state(h, STOCK, READY)
        for _ in range(5):
            _push(h, *syms)
            h.advance(100)
            await h.settle(0.01)
        cur = h.hub.status.current(STOCK)
        assert cur is not None and cur.readiness is READY
        ready_ver = cur.state_ver
        assert (await _wait_status(fast, STOCK, ready_ver))["readiness"] == "READY"
        assert ss.status_sent_ver[STOCK] == ready_ver and sf.status_sent_ver[STOCK] == ready_ver
        assert not any(p["state_ver"] == ready_ver for p in _statuses(slow, STOCK))  # still stuck behind the flood
        assert not ss.closed and ss.peer.stats().lo_keys > 0

        slow.resume_reading()
        p = await _wait_status(slow, STOCK, ready_ver, timeout=10.0)
        assert p["readiness"] == "READY"
        for cli in (fast, slow):
            last = _statuses(cli, STOCK)[-1]
            assert (last["readiness"], last["state_ver"]) == ("READY", ready_ver)
        assert not ss.closed and not sf.closed


async def test_nb_qte_22_wall_clock_set_back_still_pushes_larger_state_ver(tmp_path: Path) -> None:
    """T-NB-QTE-22: after the FakeClock wall clock is set back, later changes are pushed with strictly larger
    ``state_ver`` although their display ``ts_us`` is older, and a ``GatewayClient`` accepts every one of them. The
    SDK de-duplicates by ``state_ver`` only within one session: ``state_ver`` is monotonic per Gateway process (a
    restarted Gateway counts afresh), so after a reconnect the new session's snapshot is delivered again even at an
    equal ``state_ver``."""
    async with _harness(tmp_path) as h:
        cli = await h.connect("alpha1")
        init = (await _initial_statuses(h, cli))[STOCK]
        seen = [(init["state_ver"], init["ts_us"])]
        for state in (RECONCILING, READY):
            h.clock.set_now_us(h.clock.now_us() - 3_600_000_000)  # wall clock jumps back one hour
            await _set_state(h, STOCK, state)
            h.tick()
            p = await _wait_status(cli, STOCK, seen[-1][0] + 1)
            assert p["readiness"] == state.value
            seen.append((p["state_ver"], p["ts_us"]))
        vers, ts = [v for v, _ in seen], [t for _, t in seen]
        assert vers == sorted(vers) and len(set(vers)) == 3
        assert ts == sorted(ts, reverse=True) and len(set(ts)) == 3
        res = _ok(await cli.rpc("get_account_status"))
        assert {a["account_id"]: a["state_ver"] for a in res["accounts"]}[STOCK] == vers[-1]

        # SDK half
        cli.close()
        await h.wait_until(lambda: "alpha1" not in h.hub.active)
        got: list[w.AccountStatusDTO] = []
        sdk = GatewayClient(
            h.url(),
            "alpha1",
            h.secret("alpha1"),
            accounts=[STOCK, CREDIT],
            clock=h.clock,
            handlers=ClientHandlers(on_account_status=got.append),
        )

        def sdk_stock() -> list[w.AccountStatusDTO]:
            return [s for s in got if s.account_id == STOCK]

        await sdk.start()
        try:
            await asyncio.wait_for(sdk.wait_ready(), 5)
            await h.wait_until(lambda: {s.account_id for s in got} == {STOCK, CREDIT})
            assert [s.state_ver for s in sdk_stock()] == [vers[-1]]
            for state in (RECONCILING, READY):
                h.clock.set_now_us(h.clock.now_us() - 3_600_000_000)
                n = len(sdk_stock())
                await _set_state(h, STOCK, state)
                h.tick()
                await h.wait_until(lambda n=n: len(sdk_stock()) > n)
                assert sdk_stock()[-1].readiness is state
            accepted = sdk_stock()
            assert len(accepted) == 3
            assert all(b.state_ver > a.state_ver and b.ts_us < a.ts_us for a, b in itertools.pairwise(accepted))
            # The server drops the session; the next hello_ack resets the de-duplication.
            _sess(h, "alpha1").peer.close("test_close")
            await h.wait_until(lambda: sdk.state is ClientState.BACKOFF)
            n = len(sdk_stock())
            while sdk.stats.connect_attempts < 2:  # normal backoff (<= 5 s of FakeClock time)
                h.clock.advance(0.25)
                await asyncio.sleep(0.01)
            await asyncio.wait_for(sdk.wait_ready(), 5)
            await h.wait_until(lambda: len(sdk_stock()) > n)
            again = sdk_stock()[n:]
            assert [(s.state_ver, s.readiness) for s in again] == [(accepted[-1].state_ver, READY)]
            assert sdk.stats.sessions == 2
        finally:
            await sdk.close()


async def test_nb_qte_23_unchanged_status_resent_every_refresh_period_per_session(tmp_path: Path) -> None:
    """T-NB-QTE-23: without any change each session gets the current value of every account again every
    ``account_status_refresh_s``, on its own cadence (per session, no global de-duplication)."""
    nb = {"account_status_refresh_s": 5, "account_status_reconcile_s": 1, "hb_timeout_ms": 120000}
    async with _harness(tmp_path, strategies={"alpha1": {}, "beta1": {}}, northbound=nb) as h:
        a = await h.connect("alpha1")
        init = await _initial_statuses(h, a)
        ta = _sess(h, "alpha1").activated_mono
        assert ta is not None

        async def at(t: float) -> None:
            h.clock.set_mono(t)
            h.tick()
            await h.settle(0.03)

        await at(ta + 2.0)
        b = await h.connect("beta1")
        await _initial_statuses(h, b)
        tb = _sess(h, "beta1").activated_mono
        assert tb is not None and tb == ta + 2.0

        def counts() -> tuple[int, int]:
            return len(_statuses(a)), len(_statuses(b))

        for t, expected in (
            (ta + 4.95, (2, 2)),
            (ta + 5.0, (4, 2)),
            (tb + 4.95, (4, 2)),
            (tb + 5.0, (4, 4)),
            (ta + 9.95, (4, 4)),
            (ta + 10.0, (6, 4)),
            (tb + 10.0, (6, 6)),
        ):
            await at(t)
            assert counts() == expected, t - ta
        for cli in (a, b):
            assert {(p["account_id"], p["readiness"], p["state_ver"]) for p in _statuses(cli)} == {
                (acc, "READY", p["state_ver"]) for acc, p in init.items()
            }
