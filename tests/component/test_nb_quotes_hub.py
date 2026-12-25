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

from qmt_gateway.constants import E_FORBIDDEN, E_UNSUPPORTED_QUOTE_LEVEL
from qmt_gateway.core.quotes import QuoteHub
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.northbound import fanout as fanout_mod
from qmt_gateway.northbound.fanout import (
    quote_key,
)
from qmt_gateway.northbound.session import NbSession
from qmt_gateway.protocol.codec import CODEC_JSON, CODEC_MSGPACK, decode_envelope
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


