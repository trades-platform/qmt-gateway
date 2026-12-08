"""Northbound order idempotency and ack ordering (tasks §15.4, protocol spec "下单幂等与结果语义").

T-NB-PRO-23 .. T-NB-PRO-26 with ``tests/helpers/scripted_agent.py`` as the counter: retries after a lost response,
parameter conflicts, ``ack`` before ``rpc_resp`` on LIVE accounts and no new ``ack`` for idempotent hits.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

from qmt_gateway.constants import E_IDEMPOTENCY_CONFLICT
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import STOCK, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, order_params, place

SID = "alpha1"


def _acks(cli: NbTestClient, uid: int) -> list[int]:
    """Indexes of the PLACE ``ack`` frames of order ``uid`` in the client's receive order."""
    return [
        i
        for i, f in enumerate(cli.frames)
        if f.t == "ack" and f.p["kind"] == "PLACE" and f.p["order"]["order_uid"] == uid
    ]


async def test_nb_pro_23_retry_after_lost_response_is_duplicate(tmp_path: Path) -> None:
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


async def test_nb_pro_24_same_client_order_id_different_params_conflicts(tmp_path: Path) -> None:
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


async def test_nb_pro_25_ack_precedes_place_order_response_on_live_account(tmp_path: Path) -> None:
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


async def test_nb_pro_26_idempotent_hit_produces_no_new_ack(tmp_path: Path) -> None:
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
