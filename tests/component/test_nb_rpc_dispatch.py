"""Northbound RPC dispatch (tasks §15.1): request ids, strict parameters, result size rules, method catalog.

T-NB-PRO-14 .. T-NB-PRO-22, T-NB-PRO-39, T-NB-PRO-40. Real ``GatewayService`` + ``ScriptedAgent`` (held/canned
replies via ``AgentScript``) + FakeClock (2026-12-02 09:30 Asia/Shanghai); ``run_ticker=False``.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import msgspec

from qmt_gateway.constants import (
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_PAYLOAD_TOO_LARGE,
)
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.northbound.session import NbState
from qmt_gateway.northbound.rpc import NB_METHODS
from qmt_gateway.protocol.codec import (
    CODEC_JSON,
    CODEC_MSGPACK,
    decode_envelope,
    decode_payload_dict,
    encode_envelope,
)
from tests.helpers.metrics_kit import counts, samples
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, market_table, order_params, place
from qmt_gateway.constants import E_IDEMPOTENCY_CONFLICT
from tests.helpers.nb_client import NbTestClient

SID = "alpha1"
SYM = "600000.SH"


def _script(h: NbHarness) -> AgentScript:
    assert h.agent is not None
    return AgentScript(h.agent)


def _md(**kw: Any) -> dict[str, Any]:
    return {"symbols": [SYM], "period": "1d", **kw}


async def _orders_in_db(h: NbHarness) -> int:
    return len(h.svc._app.repo.query_orders(limit=1000, offset=0))


# ============================================================================================ T-NB-PRO-14


async def test_responses_may_arrive_out_of_order(tmp_path: Path) -> None:
    """T-NB-PRO-14: a slow ``get_market_data`` (id=1) and a ``sys.ping`` (id=2): id=2 is answered first, id=1 after
    the Agent replies; both carry their own ids and exactly one of ``p``/``e``."""
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        agent.hold("get_market_data")
        cli = await h.connect(SID)
        slow = asyncio.ensure_future(cli.rpc("get_market_data", _md(count=10), id=1))
        await h.wait_until(lambda: agent.outstanding() == 1)
        ping = await cli.rpc("sys.ping", id=2)
        assert ping.id == 2 and ping.e is None and ping.p == {"server_us": h.clock.now_us()}
        assert not slow.done()
        assert agent.release("get_market_data") == 1
        md = await slow
        assert md.id == 1 and md.e is None and md.p == {"data": {SYM: market_table()}}
        resp = [f.id for f in cli.received("rpc_resp")]
        assert resp == [2, 1]
        southbound = counts(h.svc.telemetry.registry, "agent_rpc_total")
        assert {k[2] for k in southbound if k[1] == "get_market_data"} == {"strategy"}
        for f in cli.received("rpc_resp"):
            assert (f.env is not None) and ((f.env.p is msgspec.UNSET) != (f.env.e is None))


# ============================================================================================ T-NB-PRO-15


async def test_duplicate_inflight_id_closes_bad_frame_without_reply(tmp_path: Path) -> None:
    """T-NB-PRO-15: ``id=7`` reused while the first ``id=7`` is still in flight → the session is closed with
    ``bad_frame`` and the client never receives any ``rpc_resp`` for ``id=7`` (not even after the Agent answers);
    reusing an id after its reply is legal."""
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        cli = await h.connect(SID)
        # positive control: an id may be reused once its request has been answered
        assert (await cli.rpc("sys.ping", id=7)).e is None
        assert (await cli.rpc("sys.ping", id=7)).e is None
        agent.hold("get_market_data")
        cli.send_rpc("get_market_data", _md(count=10), id=7)
        await h.wait_until(lambda: agent.outstanding() == 1)
        s = h.session_of(SID)
        assert s is not None
        cli.send_rpc("sys.ping", id=7)
        await cli.wait_closed()
        assert s.state is NbState.CLOSED and s.close_reason == "bad_frame"
        assert not cli.received("bye")
        agent.release("get_market_data")
        await h.settle(0.05)
        assert [f.id for f in cli.received("rpc_resp")] == [7, 7]  # only the two answered pings
        assert h.metric("nb_rpc_total{method=sys.ping,code=OK}") == 2


# ============================================================================================ T-NB-PRO-16


async def test_float_and_out_of_int64_params_rejected(tmp_path: Path) -> None:
    """T-NB-PRO-16: float / decimal-string / bool prices and quantities and integers beyond int64 →
    ``E_INVALID_PARAM{field}`` in JSON and MessagePack; nothing persisted, no Agent ``place_order``."""
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        cli = await h.connect(SID, codecs=("json",))
        cases: list[tuple[str, dict[str, Any]]] = [
            ("price_e4", {"price_e4": 10.23}),
            ("price_e4", {"price_e4": "102300"}),
            ("price_e4", {"price_e4": 2**63}),
            ("qty", {"qty": 100.0}),
            ("qty", {"qty": True}),
            ("qty", {"qty": 10**30}),
            ("qty", {"qty": 0}),
            ("amount_e4", {"amount_e4": -1}),
            ("protect_price_e4", {"protect_price_e4": 1.5}),
        ]
        for i, (field, bad) in enumerate(cases):
            f = await cli.rpc("place_order", order_params(f"bad-{i}", **bad))
            assert_error(f, E_INVALID_PARAM, {"field": field})
        # MessagePack carries real floats / uint64 values
        for i, (field, bad) in enumerate([("price_e4", {"price_e4": 10.23}), ("qty", {"qty": 2**64 - 1})]):
            f = await cli.rpc("place_order", order_params(f"mp-{i}", **bad), codec=CODEC_MSGPACK)
            assert_error(f, E_INVALID_PARAM, {"field": field})
        # integers beyond int64 elsewhere (read_events cursor, get_order uid)
        assert_error(
            await cli.rpc("read_events", {"account_id": STOCK, "after_seq": 2**63}),
            E_INVALID_PARAM,
            {"field": "after_seq"},
        )
        assert_error(await cli.rpc("get_order", {"order_uid": 2**63}), E_INVALID_PARAM, {"field": "order_uid"})
        assert await _orders_in_db(h) == 0
        assert agent.calls("place_order") == 0
        # positive control: the same request with integers is accepted
        ok = await place(cli, "good-1")
        assert ok.e is None and ok.p["order"]["qty"] == 100
        assert await _orders_in_db(h) == 1


# ============================================================================================ T-NB-PRO-17


# ============================================================================================ T-NB-PRO-18


# ============================================================================================ T-NB-PRO-19


# ============================================================================================ T-NB-PRO-20


async def test_read_only_result_too_large(tmp_path: Path) -> None:
    """T-NB-PRO-20: read-only results whose encoded frame exceeds the client's ``hello.max_frame_bytes`` →
    ``E_PAYLOAD_TOO_LARGE`` (session kept); side-effect results are never answered with it."""
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        big = {"columns": ["c0", "c1", "c2"], "index": list(range(60000)), "rows": [[1.5, 2.5, 3.5]] * 60000}
        agent.reply("get_market_data", {"data": {SYM: big}})
        cli = await h.connect(SID, max_frame_bytes=w.MIN_CLIENT_MAX_FRAME_BYTES)
        s = h.session_of(SID)
        assert s is not None and s.client_max_frame_bytes == 1048576
        assert_error(await cli.rpc("get_market_data", _md(count=60000)), E_PAYLOAD_TOO_LARGE)
        assert (await cli.rpc("sys.ping")).e is None
        assert s.is_active
        # query_orders scenario (white-box: the negotiated limit lowered to make 8 orders "large")
        for i in range(8):
            assert (await place(cli, f"q-{i}")).e is None
        one = await cli.rpc("query_orders", {"limit": 1})
        assert one.e is None and len(one.p["orders"]) == 1
        s.client_max_frame_bytes = len(one.raw) * 3
        assert_error(await cli.rpc("query_orders", {"limit": 100}), E_PAYLOAD_TOO_LARGE)
        ok = await cli.rpc("query_orders", {"limit": 1})
        assert ok.e is None and len(ok.raw) <= s.client_max_frame_bytes
        # a side-effect method is never answered with E_PAYLOAD_TOO_LARGE (subscribe: no event frames involved)
        syms = [f"{600000 + i:06d}.SH" for i in range(300)]
        s.client_max_frame_bytes = 1000
        f = await cli.rpc("subscribe_quotes", {"symbols": syms})
        assert f.e is None and len(f.p["subscribed"]) == 300 and len(f.raw) > 1000
        assert h.metric("nb_rpc_total{method=get_market_data,code=E_PAYLOAD_TOO_LARGE}") == 1


# ============================================================================================ T-NB-PRO-21


def _resp_len(codec: str, rid: int, ts_us: int, p: w.CancelAllResultDTO) -> int:
    return len(encode_envelope(t="rpc_resp", ts_us=ts_us, codec=codec, id=rid, p=p))


async def test_cancel_all_truncates_to_longest_ascending_prefix(tmp_path: Path) -> None:
    """T-NB-PRO-21: ``cancel_all`` whose result exceeds the client limit still succeeds: ``cancelled`` is the longest
    ``order_uid``-ascending prefix that fits (possibly ``[]``), ``cancelled_count`` is exact, ``truncated=true`` and
    the frame stays within the limit (JSON and MessagePack); untruncated results keep ``truncated=false``.

    White-box: the negotiated limit is lowered on the server session (the protocol minimum, 1 MiB, would need ~17k
    open orders); 900 bytes still admit the ``ack`` event frames the cancels produce."""
    async with NbHarness(tmp_path) as h:
        for codec, sym in ((CODEC_JSON, "600000.SH"), (CODEC_MSGPACK, "600001.SH")):
            cli = await h.connect(SID, codecs=(codec,))
            s = h.session_of(SID)
            assert s is not None
            small = [
                (await place(cli, f"{codec}-s{i}", account=CREDIT, symbol=sym)).p["order"]["order_uid"]
                for i in range(2)
            ]
            f = await cli.rpc("cancel_all", {"account_id": CREDIT, "symbol": sym})
            assert f.e is None and f.p["truncated"] is False
            assert f.p["cancelled_count"] == 2 and [c["order_uid"] for c in f.p["cancelled"]] == small
            uids = [(await place(cli, f"{codec}-{i}", symbol=sym)).p["order"]["order_uid"] for i in range(30)]
            limit = 900
            s.client_max_frame_bytes = limit
            f = await cli.rpc("cancel_all", {"account_id": STOCK, "symbol": sym.lower()})
            assert f.e is None and len(f.raw) <= limit
            got = [c["order_uid"] for c in f.p["cancelled"]]
            assert 0 < len(got) < 30 and got == sorted(uids)[: len(got)]
            assert f.p["cancelled_count"] == 30 and f.p["truncated"] is True and f.p["skipped"] == 0
            # longest prefix: one more entry would not fit
            dto = msgspec.convert(f.p, w.CancelAllResultDTO)
            assert f.env is not None and f.id is not None
            extra = w.CancelSummaryDTO(
                order_uid=sorted(uids)[len(got)], cancel_uid=10**6, cancel_state=dto.cancelled[-1].cancel_state
            )
            more = msgspec.structs.replace(dto, cancelled=[*dto.cancelled, extra])
            assert _resp_len(codec, f.id, f.env.ts_us, more) > limit
            # an extreme limit leaves an empty prefix (encoder level: no event frame fits such a limit)
            empty = w.CancelAllResultDTO(cancelled=[], cancelled_count=30, skipped=0, truncated=True)
            tiny = _resp_len(codec, 77, h.clock.now_us(), empty) + 10  # below any one-entry frame
            s.client_max_frame_bytes = tiny
            full = msgspec.structs.replace(dto, truncated=False)
            raw = h.hub.rpc.encode_result(s, NB_METHODS["cancel_all"], 77, full)
            assert len(raw) <= tiny
            env, _ = decode_envelope(raw)
            assert msgspec.convert(decode_payload_dict(env.p, codec), w.CancelAllResultDTO) == empty
            s.client_max_frame_bytes = 1048576
            cli.close()
            await h.wait_until(lambda: SID not in h.hub.active)


# ============================================================================================ T-NB-PRO-22


async def test_methods_outside_catalog_not_found(tmp_path: Path) -> None:
    """T-NB-PRO-22: ``fetch_ticks`` (a facade method that is not in the northbound catalog) and other unknown names
    → ``E_METHOD_NOT_FOUND`` with the fixed text and no ``data``; the session stays usable."""
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        cli = await h.connect(SID)
        for m in ("fetch_ticks", "FETCH_TICKS", "sys.pong", "", "place_order ", "_place_order", "x" * 64):
            f = await cli.rpc(m, {"symbols": [SYM]})
            assert_error(f, E_METHOD_NOT_FOUND)
            assert "data" not in f.e  # type: ignore[operator]
        assert agent.calls("get_full_tick") == 0
        assert h.metric("nb_rpc_total{method=_unknown,code=E_METHOD_NOT_FOUND}") == 7
        assert (await cli.rpc("sys.ping")).e is None


# ============================================================================================ T-NB-PRO-39


# ============================================================================================ T-NB-PRO-40


# --- Merged from tests/component/test_nb_idempotency.py ---

def _acks(cli: NbTestClient, uid: int) -> list[int]:
    """Indexes of the PLACE ``ack`` frames of order ``uid`` in the client's receive order."""
    return [
        i
        for i, f in enumerate(cli.frames)
        if f.t == "ack" and f.p["kind"] == "PLACE" and f.p["order"]["order_uid"] == uid
    ]


async def test_retry_after_lost_response_is_duplicate(tmp_path: Path) -> None:
    """T-NB-PRO-23: ``place_order`` executed but its response never read (connection dropped); after reconnecting
    the retry with the same ``client_order_id`` and parameters returns the same order with ``duplicate=true`` and
    the original ``ack_seq`` (the ``seq`` of the PLACE ``ack`` the first connection received) — also while the
    broker dispatch is still unanswered — and the counter saw one order."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        agent.hold("place_order")
        cli = await h.connect(SID)
        cli.send_rpc("place_order", order_params("retry-1"))
        repo = h.svc._app.repo
        await h.wait_until(lambda: repo.find_uid_by_cid(SID, "retry-1") is not None and agent.outstanding() == 1)
        uid = repo.find_uid_by_cid(SID, "retry-1")
        assert uid is not None
        await h.wait_until(lambda: len(_acks(cli, uid)) == 1)
        orig_ack_seq = cli.frames[_acks(cli, uid)[0]].seq
        assert orig_ack_seq is not None
        cli.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        cli2 = await h.connect(SID, client_instance_id="inst-retry-0002")
        f = await place(cli2, "retry-1")
        assert f.e is None and f.p["duplicate"] is True
        assert f.p["order"]["order_uid"] == uid and f.p["order"]["strategy_id"] == SID
        assert f.p.get("ack_seq") == orig_ack_seq
        assert agent.calls("place_order") == 1
        agent.release("place_order", lambda p: {"dispatched": True, "broker_tag": p["broker_tag"], "aseq_at": 0})
        await h.settle(0.05)
        f2 = await place(cli2, "retry-1")
        assert f2.e is None and f2.p["duplicate"] is True and f2.p["order"]["order_uid"] == uid
        assert f2.p.get("ack_seq") == orig_ack_seq
        assert agent.calls("place_order") == 1
        assert len(repo.query_orders(limit=10, offset=0)) == 1


async def test_same_client_order_id_different_params_conflicts(tmp_path: Path) -> None:
    """T-NB-PRO-24: same ``client_order_id`` with different parameters → ``E_IDEMPOTENCY_CONFLICT`` with
    ``data={reason:"conflict", existing:<original snapshot>}`` (in scope); no second order reaches the counter."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        orig = await place(cli, "conf-1", qty=100)
        assert orig.e is None
        for changed in ({"qty": 200}, {"price_e4": 100_100}, {"symbol": "600001.SH"}, {"biz": "SELL"}):
            f = await cli.rpc("place_order", order_params("conf-1", **changed))
            assert_error(f, E_IDEMPOTENCY_CONFLICT)
            data = f.e["data"]  # type: ignore[index]
            assert set(data) == {"reason", "existing"} and data["reason"] == "conflict"
            assert data["existing"]["order_uid"] == orig.p["order"]["order_uid"]
            assert data["existing"]["qty"] == 100 and data["existing"]["account_id"] == STOCK
        assert agent.calls("place_order") == 1
        assert len(h.svc._app.repo.query_orders(limit=10, offset=0)) == 1


async def test_ack_precedes_place_order_response_on_live_account(tmp_path: Path) -> None:
    """T-NB-PRO-25: on a LIVE account (live-only attach, and after a completed replay) the new order's ``ack`` event
    frame reaches the client before the ``place_order`` ``rpc_resp``; ``ack_seq`` equals the frame's ``seq``."""
    async with NbHarness(tmp_path) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        f = await place(cli, "live-1")
        uid = f.p["order"]["order_uid"]
        acks = _acks(cli, uid)
        resp = cli.frames.index(f)
        assert len(acks) == 1 and acks[0] < resp
        assert cli.frames[acks[0]].seq == f.p["ack_seq"] and cli.frames[acks[0]].acc == STOCK
        cli.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        cli2 = await h.connect(SID, client_instance_id="inst-live-0002", last_seq_map={STOCK: 0})
        await cli2.recv_until("replay_done", pred=lambda fr: fr.acc == STOCK)
        f2 = await place(cli2, "live-2")
        uid2 = f2.p["order"]["order_uid"]
        acks2 = _acks(cli2, uid2)
        assert len(acks2) == 1 and acks2[0] < cli2.frames.index(f2)
        assert cli2.frames[acks2[0]].seq == f2.p["ack_seq"]


async def test_idempotent_hit_produces_no_new_ack(tmp_path: Path) -> None:
    """T-NB-PRO-26: on a LIVE account the repeated ``place_order`` (same key and parameters) answers
    ``duplicate=true`` and no new ``ack`` frame is sent — neither before the response nor afterwards."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        first = await place(cli, "once-1")
        uid = first.p["order"]["order_uid"]
        assert len(_acks(cli, uid)) == 1
        ack_frames = len(cli.received("ack"))
        for _ in range(3):
            again = await place(cli, "once-1")
            assert again.e is None and again.p["duplicate"] is True and again.p["order"]["order_uid"] == uid
            assert again.p.get("ack_seq") == first.p.get("ack_seq")
        await asyncio.sleep(0.05)
        h.advance(1000)
        await cli.recv_until("hb")
        assert len(_acks(cli, uid)) == 1 and len(cli.received("ack")) == ack_frames
        assert agent.calls("place_order") == 1


# ============================================================================================ request metrics


def _nb(h: NbHarness, name: str) -> dict[tuple[str, ...], int]:
    return counts(h.svc.telemetry.registry, name)


async def test_requests_are_counted_by_what_the_client_really_got(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        cli = await h.connect(SID)
        assert (await cli.rpc("sys.ping")).e is None
        assert (await place(cli, "m-1")).e is None
        assert (await place(cli, "m-1")).p["duplicate"] is True
        uid = h.svc._app.repo.find_uid_by_cid(SID, "m-1")
        cancel = {"account_id": STOCK, "order_uid": uid, "client_cancel_id": "cc-1"}
        for _ in range(2):
            assert (await cli.rpc("cancel_order", cancel)).e is None
        assert_error(await cli.rpc("get_market_data", {"symbols": []}), E_INVALID_PARAM)
        # The Agent refuses some, then all of the symbols.
        agent.reply("subscribe_quote", lambda p: {"subscribed": {}, "failed": {p["symbols"][0]: "E_QMT_EXCEPTION"}})
        some = await cli.rpc("subscribe_quotes", {"symbols": [SYM, "600001.SH"]})
        none = await cli.rpc("subscribe_quotes", {"symbols": ["600002.SH"]})
        assert (len(some.p["subscribed"]), len(none.p["subscribed"])) == (1, 0)

        assert _nb(h, "nb_rpc_total") == {
            ("sys.ping", "diag", "OK"): 1,
            ("place_order", "strategy", "OK"): 1,
            ("place_order", "strategy", "_duplicate"): 1,
            ("cancel_order", "strategy", "OK"): 1,
            ("cancel_order", "strategy", "_duplicate"): 1,
            ("get_market_data", "strategy", "E_INVALID_PARAM"): 1,
            ("subscribe_quotes", "strategy", "_partial"): 1,
            ("subscribe_quotes", "strategy", "_rejected"): 1,
        }
        assert samples(h.svc.telemetry.registry, "nb_rpc_latency_us") == {
            ("sys.ping", "diag"): 1,
            ("place_order", "strategy"): 1,
            ("cancel_order", "strategy"): 1,
        }
        assert _nb(h, "nb_strategy_rpc_total") == {
            (SID, "diag", "ok"): 1,
            (SID, "strategy", "ok"): 2,
            (SID, "strategy", "negative"): 3,
            (SID, "strategy", "partial"): 1,
            (SID, "strategy", "client_err"): 1,
        }


async def test_order_rejected_by_risk_is_not_a_success(tmp_path: Path) -> None:
    async with NbHarness(tmp_path, extra={"risk": {"accounts": {STOCK: {"max_order_qty": 100}}}}) as h:
        cli = await h.connect(SID)
        res = await place(cli, "big", qty=200)
        assert res.e is None and res.p["order"]["state"] == "REJECTED"
        assert _nb(h, "nb_rpc_total") == {("place_order", "strategy", "_rejected"): 1}
        assert samples(h.svc.telemetry.registry, "nb_rpc_latency_us") == {}


async def test_requests_without_an_answer_are_settled_once(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        agent = _script(h)
        agent.hold("get_market_data")
        cli = await h.connect(SID)
        s = h.session_of(SID)
        assert s is not None

        # The answer is ready but the transport refuses it.
        real_send = s.send
        s.send = lambda *_a, **_kw: False  # type: ignore[method-assign]
        cli.send_rpc("sys.ping")
        await h.wait_until(lambda: _nb(h, "nb_rpc_total") == {("sys.ping", "diag", "_unsent"): 1})
        s.send = real_send  # type: ignore[method-assign]

        # Cancelled while waiting for the Agent, and cancelled before the task ran at all.
        cli.send_rpc("get_market_data", _md(count=1))
        await h.wait_until(lambda: agent.outstanding() == 1)
        env, codec = decode_envelope(
            encode_envelope(t="rpc_req", ts_us=1, codec=CODEC_JSON, id=900, m="query_orders", p={"account_id": STOCK})
        )
        h.hub.rpc.on_request(s, env, codec)
        s.close("test")
        await h.settle(0.02)
        agent.release("get_market_data")
        await h.settle(0.02)
        assert _nb(h, "nb_rpc_total") == {
            ("sys.ping", "diag", "_unsent"): 1,
            ("get_market_data", "strategy", "_closed"): 1,
            ("query_orders", "strategy", "_closed"): 1,
        }
        assert _nb(h, "nb_strategy_rpc_total") == {(SID, "diag", "closed"): 1, (SID, "strategy", "closed"): 2}
        assert samples(h.svc.telemetry.registry, "nb_rpc_latency_us") == {}


async def test_busy_replies_keep_their_reason_and_end_in_a_flood_close(tmp_path: Path) -> None:
    async with NbHarness(tmp_path, northbound={"session": {"rpc_burst": 2, "rpc_rate_per_s": 1}}) as h:
        cli = await h.connect(SID)
        for _ in range(5):  # two requests pass, two are answered E_BUSY, the fifth closes the session
            cli.send_rpc("query_orders", {"account_id": STOCK})
        await cli.wait_closed()
        await h.wait_until(lambda: sum(_nb(h, "nb_rpc_total").values()) == 5)
        assert _nb(h, "nb_busy_total") == {("strategy", "rate"): 3}
        codes = {code: n for (_m, _o, code), n in _nb(h, "nb_rpc_total").items()}
        assert codes["E_BUSY"] == 2 and codes["_flood"] == 1


async def test_gate_wait_and_occupancy(tmp_path: Path) -> None:
    async with NbHarness(tmp_path, northbound={"agent_bound": {"heavy_concurrency": 1}}) as h:
        agent = _script(h)
        agent.hold("get_market_data")
        cli = await h.connect(SID)
        reg, heavy = h.svc.telemetry.registry, h.hub.rpc.gates["heavy"]
        rids = [cli.send_rpc("get_market_data", _md(count=n)) for n in (1, 2)]
        await h.wait_until(lambda: agent.outstanding() == 1 and heavy.waiting == 1)
        slots = {k[1]: v for k, v in reg.collect().items() if k[0] == "nb_gate_slots"}
        assert {dict(k)["state"]: v for k, v in slots.items() if ("gate", "heavy") in k} == {
            "in_use": 1,
            "waiting": 1,
            "capacity": 1,
        }
        h.clock.advance(0.25)
        agent.release("get_market_data")
        await h.wait_until(lambda: agent.outstanding() == 1)
        agent.release("get_market_data")
        for rid in rids:
            await cli.recv_until("rpc_resp", pred=lambda f, rid=rid: f.id == rid)
        (wait,) = [x for x in h.svc.telemetry.window_view().histograms if x.name == "nb_gate_wait_us"]
        assert (wait.labels, wait.n, wait.sum_us) == ({"gate": "heavy", "origin": "strategy"}, 2, 250_000)
