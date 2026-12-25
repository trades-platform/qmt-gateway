"""Northbound authorization and error exit (tasks §15.2, design D11, security spec "owner 隔离与交易权限" …
"历史下载权限").

T-NB-AUZ-01 .. T-NB-AUZ-17. Real ``GatewayService`` + ``ScriptedAgent`` + FakeClock (frozen during comparisons, so
two error frames with the same request id are byte-comparable).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any


from qmt_gateway.constants import (
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.northbound.rpc import NB_METHODS
from tests.helpers.nb_client import Frame, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, order_params, place, seed_order

SID = "alpha1"
OTHER = "beta"
NB_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "wire_golden" / "northbound"
OPS_METHODS = (
    "pause",
    "resume",
    "resolve_order",
    "reconcile",
    "diag_rpc",
    "release_quotes_now",
    "agents_status",
    "risk_status",
    "health",
    "metrics_snapshot",
    "fetch_ticks",
    "agent_caps",
    "approve_discovered_account",
    "ignore_discovered_account",
    "unignore_discovered_account",
    "modify_account_mapping",
    "revoke_account_mapping",
    "get_discovered_account",
    "account_mapping_audit",
)


def _two(**alpha: Any) -> dict[str, dict[str, Any]]:
    return {SID: dict(alpha), OTHER: {}}


def _audit(h: NbHarness) -> list[str]:
    return [str(a["action"]) for a in h.svc._app.repo.list_audit_logs(1000)]


def _order(h: NbHarness, uid: int) -> Any:
    o = h.svc._app.oms.get_or_load(uid)
    assert o is not None
    return o


async def _same_bytes(cli: NbTestClient, calls: list[tuple[str, dict[str, Any]]], rid: int = 900) -> Frame:
    """Send each call with the same request id (FakeClock frozen): every reply must be byte-identical."""
    frames = [await cli.rpc(m, p, id=rid) for m, p in calls]
    assert len({f.raw for f in frames}) == 1, [f.e for f in frames]
    return frames[0]


# ============================================================================================ T-NB-AUZ-01


async def test_forged_owner_fields_are_ignored(tmp_path: Path) -> None:
    """T-NB-AUZ-01: ``place_order`` carrying ``strategy_id``/``owner``/``source``/``agent_id`` of another strategy
    creates an order owned by the session strategy; forged owner fields on ``cancel_order``/``cancel_all`` never
    reach another strategy's orders (``client_order_id`` is looked up in the session's own namespace)."""
    async with NbHarness(tmp_path, strategies=_two()) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        beta_uid = await seed_order(h.svc, OTHER, "shared-cid")
        cli = await h.connect(SID)
        forged = {"strategy_id": OTHER, "owner": OTHER, "own": OTHER, "source": "KILL", "agent_id": "htsc-01"}
        f = await cli.rpc("place_order", order_params("mine-1", **forged))
        assert f.e is None and f.p["order"]["strategy_id"] == SID
        assert _order(h, f.p["order"]["order_uid"]).strategy_id == SID
        assert h.svc._app.repo.find_uid_by_cid(OTHER, "mine-1") is None
        f = await cli.rpc("cancel_order", {"account_id": STOCK, "client_order_id": "shared-cid", **forged})
        assert_error(f, E_ORDER_NOT_FOUND)
        f = await cli.rpc("cancel_all", {"account_id": STOCK, **forged})
        assert f.e is None and [c["order_uid"] for c in f.p["cancelled"]] != [beta_uid]
        assert all(c["order_uid"] != beta_uid for c in f.p["cancelled"]) and f.p["cancelled_count"] == 1
        assert _order(h, beta_uid).cancel_state.value == "NONE"


# ============================================================================================ T-NB-AUZ-02


async def test_read_only_strategy_cannot_trade(tmp_path: Path) -> None:
    """T-NB-AUZ-02: ``can_trade: false`` → ``place_order``, ``cancel_order`` (unknown uid) and ``cancel_all`` are all
    ``E_FORBIDDEN`` — checked before decoding or any lookup — with no order rows, no audit rows, no Agent call."""
    async with NbHarness(tmp_path, strategies={"reader": {"can_trade": False}}) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        audit0 = _audit(h)
        cli = await h.connect("reader")
        assert cli.hello_ack is not None and cli.hello_ack["can_trade"] is False
        for m, p in [
            ("place_order", order_params("ro-1")),
            ("place_order", order_params("ro-2", price_e4=1.5)),  # invalid params: permission still first
            ("cancel_order", {"account_id": STOCK, "order_uid": 987654}),
            ("cancel_order", {"account_id": STOCK, "client_order_id": "nope"}),
            ("cancel_all", {}),
            ("cancel_all", {"account_id": STOCK}),
            ("cancel_all", {"account_id": "gj_stock_01"}),
        ]:
            assert_error(await cli.rpc(m, p), E_FORBIDDEN)
        assert h.svc._app.repo.query_orders(limit=10, offset=0) == []
        assert _audit(h) == audit0
        assert agent.calls("place_order") == agent.calls("cancel_order") == 0
        assert (await cli.rpc("query_orders", {})).p == {"orders": []}  # reads still work


# ============================================================================================ T-NB-AUZ-03


async def test_cancel_invisible_order_is_not_found(tmp_path: Path) -> None:
    """T-NB-AUZ-03: ``observe_all: false`` strategy cancelling another strategy's order by ``order_uid`` →
    ``E_ORDER_NOT_FOUND``; the order is untouched and no cancel request is created."""
    async with NbHarness(tmp_path, strategies=_two()) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        beta_uid = await seed_order(h.svc, OTHER, "b-1")
        cli = await h.connect(SID)
        assert_error(await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": beta_uid}), E_ORDER_NOT_FOUND)
        assert_error(await cli.rpc("get_order", {"order_uid": beta_uid}), E_ORDER_NOT_FOUND)
        assert _order(h, beta_uid).cancel_state.value == "NONE"
        assert agent.calls("cancel_order") == 0
        assert h.svc._app.db.conn.execute("SELECT COUNT(*) FROM cancel_requests").fetchone()[0] == 0


# ============================================================================================ T-NB-AUZ-04


async def test_other_account_order_identical_to_missing(tmp_path: Path) -> None:
    """T-NB-AUZ-04: cancelling a real order of another account (in or out of the session scope, by uid or by
    ``client_order_id``) answers exactly the bytes of a nonexistent order."""
    async with NbHarness(tmp_path) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        credit_uid = await seed_order(h.svc, SID, "on-credit", account=CREDIT)
        both = await h.connect(SID, accounts=[STOCK, CREDIT])
        missing = ("cancel_order", {"account_id": STOCK, "order_uid": 987654})
        f = await _same_bytes(
            both,
            [
                missing,
                ("cancel_order", {"account_id": STOCK, "order_uid": credit_uid}),
                ("cancel_order", {"account_id": STOCK, "client_order_id": "on-credit"}),
                ("cancel_order", {"account_id": STOCK, "client_order_id": "never-placed"}),
            ],
        )
        assert_error(f, E_ORDER_NOT_FOUND)
        both.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        narrow = await h.connect(SID, accounts=[STOCK])
        f2 = await _same_bytes(
            narrow, [missing, ("cancel_order", {"account_id": STOCK, "order_uid": credit_uid})], rid=900
        )
        assert f2.raw == f.raw
        assert CREDIT.encode() not in f.raw and str(credit_uid).encode() not in f.raw.split(b'"e"')[-1]
        assert _order(h, credit_uid).cancel_state.value == "NONE"


# ============================================================================================ T-NB-AUZ-05


async def test_visible_foreign_order_cancel_forbidden(tmp_path: Path) -> None:
    """T-NB-AUZ-05: ``observe_all: true`` strategy cancelling a visible order of another owner by ``order_uid`` →
    ``E_FORBIDDEN``; by that owner's ``client_order_id`` → ``E_ORDER_NOT_FOUND`` (own namespace only)."""
    async with NbHarness(tmp_path, strategies=_two(observe_all=True)) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        beta_uid = await seed_order(h.svc, OTHER, "b-vis")
        cli = await h.connect(SID)
        assert (await cli.rpc("get_order", {"order_uid": beta_uid})).p["order"]["strategy_id"] == OTHER
        assert_error(await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": beta_uid}), E_FORBIDDEN)
        f = await cli.rpc("cancel_order", {"account_id": STOCK, "client_order_id": "b-vis"})
        assert_error(f, E_ORDER_NOT_FOUND)
        assert _order(h, beta_uid).cancel_state.value == "NONE" and agent.calls("cancel_order") == 0


# ============================================================================================ T-NB-AUZ-06


async def test_accounts_outside_session_forbidden(tmp_path: Path) -> None:
    """T-NB-AUZ-06: a session that negotiated ``[STOCK]`` gets ``E_FORBIDDEN`` for every RPC naming ``CREDIT``
    (configured for the strategy but not negotiated); an unknown account gives the very same bytes; no Agent call."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID, accounts=[STOCK])
        before = len(agent.agent.rpc_reqs)
        per_method: list[tuple[str, dict[str, Any]]] = [
            ("get_asset", {"account_id": CREDIT}),
            ("get_positions", {"account_id": CREDIT, "max_age_ms": 0}),
            ("get_debts", {"account_id": CREDIT}),
            ("read_events", {"account_id": CREDIT, "after_seq": 0}),
            ("query_orders", {"account_id": CREDIT}),
            ("query_trades", {"account_id": CREDIT}),
            ("place_order", order_params("x-1", account=CREDIT)),
            ("cancel_order", {"account_id": CREDIT, "order_uid": 1}),
            ("cancel_all", {"account_id": CREDIT}),
        ]
        for m, p in per_method:
            unknown = {**p, "account_id": "zz_unknown_01"}
            f = await _same_bytes(cli, [(m, p), (m, unknown)])
            assert_error(f, E_FORBIDDEN)
            assert "data" not in (f.e or {})
        assert len(agent.agent.rpc_reqs) == before
        assert (await cli.rpc("get_asset", {"account_id": STOCK})).e is None


# ============================================================================================ T-NB-AUZ-07


async def test_cancel_all_foreign_account_forbidden_without_audit(tmp_path: Path) -> None:
    """T-NB-AUZ-07: ``cancel_all(account_id=…)`` outside the negotiated accounts → ``E_FORBIDDEN`` before any scan:
    no ``CANCEL_ALL`` audit row, own orders untouched; the in-scope call audits once."""
    async with NbHarness(tmp_path) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID, accounts=[STOCK])
        uid = (await place(cli, "keep-1")).p["order"]["order_uid"]
        for acc in ("gj_stock_01", CREDIT):
            assert_error(await cli.rpc("cancel_all", {"account_id": acc}), E_FORBIDDEN)
        assert "CANCEL_ALL" not in _audit(h)
        assert _order(h, uid).cancel_state.value == "NONE"
        f = await cli.rpc("cancel_all", {"account_id": STOCK})
        assert f.e is None and f.p["cancelled_count"] == 1
        assert _audit(h).count("CANCEL_ALL") == 1


# ============================================================================================ T-NB-AUZ-08


async def test_operations_methods_not_exposed(tmp_path: Path) -> None:
    """T-NB-AUZ-08: the 12 operations/diagnostic methods → ``E_METHOD_NOT_FOUND`` without audit rows or effects
    (risk switches unchanged, no Agent call); they are absent from the static table."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        audit0 = _audit(h)
        risk0 = h.svc.risk_status(CallerContext.internal("auz08"))
        reqs0 = len(agent.agent.rpc_reqs)
        params = {
            "scope": "global",
            "scope_id": "*",
            "reason": "x",
            "account_id": STOCK,
            "order_uid": 1,
            "method": "query_account",
            "symbols": ["600000.SH"],
            "action": "reject",
            "note": "n",
        }
        for m in OPS_METHODS:
            assert m not in NB_METHODS
            assert_error(await cli.rpc(m, params), E_METHOD_NOT_FOUND)
        assert _audit(h) == audit0
        assert len(agent.agent.rpc_reqs) == reqs0
        assert h.svc.risk_status(CallerContext.internal("auz08")) == risk0
        assert (await place(cli, "after-ops")).e is None  # trading not paused


# ============================================================================================ T-NB-AUZ-09


# ============================================================================================ T-NB-AUZ-10


async def test_other_strategy_job_not_found(tmp_path: Path) -> None:
    """T-NB-AUZ-10: ``download_status`` with another strategy's ``job_id`` → ``E_NOT_FOUND``, byte-identical to an
    unknown job; no Agent ``download_status`` request; the result never carries ``agent_id``."""
    dl = {"symbols": ["600000.SH"], "period": "1d", "start_date": "20260101", "end_date": "20261130"}
    async with NbHarness(tmp_path, strategies={SID: {"allow_download": True}, OTHER: {"allow_download": True}}) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        beta = await h.connect(OTHER)
        job = (await beta.rpc("download_history_data", dl)).p["job"]
        assert "agent_id" not in job
        alpha = await h.connect(SID)
        f = await _same_bytes(
            alpha, [("download_status", {"job_id": job["job_id"]}), ("download_status", {"job_id": "job-9999"})]
        )
        assert_error(f, E_NOT_FOUND)
        assert agent.calls("download_status") == 0
        own = (await beta.rpc("download_status", {"job_id": job["job_id"]})).p["job"]
        assert own["state"] == "DONE" and "agent_id" not in own


# ============================================================================================ T-NB-AUZ-11


# ============================================================================================ T-NB-AUZ-12


async def test_observe_all_reads_everything_but_cancels_own_only(tmp_path: Path) -> None:
    """T-NB-AUZ-12: ``observe_all: true`` sees other owners' orders and events in its accounts (queries, ``get_order``,
    ``read_events``) while cancelling them stays forbidden and ``cancel_all`` only touches its own orders."""
    async with NbHarness(tmp_path, strategies=_two(observe_all=True)) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        beta_uid = await seed_order(h.svc, OTHER, "b-obs")
        cli = await h.connect(SID)
        own_uid = (await place(cli, "a-obs")).p["order"]["order_uid"]
        orders = (await cli.rpc("query_orders", {"account_id": STOCK})).p["orders"]
        assert {o["strategy_id"] for o in orders} == {SID, OTHER}
        assert (await cli.rpc("query_orders", {"strategy_id": OTHER})).p["orders"][0]["order_uid"] == beta_uid
        events = (await cli.rpc("read_events", {"account_id": STOCK, "after_seq": 0})).p["events"]
        assert {e.get("own") for e in events} >= {SID, OTHER}
        assert_error(await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": beta_uid}), E_FORBIDDEN)
        f = await cli.rpc("cancel_all", {})
        assert f.e is None and [c["order_uid"] for c in f.p["cancelled"]] == [own_uid]
        assert _order(h, beta_uid).cancel_state.value == "NONE"


# ============================================================================================ T-NB-AUZ-13


async def test_account_status_hides_fund_numbers_and_agent(tmp_path: Path) -> None:
    """T-NB-AUZ-13: ``hello_ack``, pushed ``account_status`` frames, ``get_account_status`` and ``hb`` never carry the
    broker fund account numbers or the Agent identity; status entries have exactly the D18 keys."""
    async with NbHarness(tmp_path) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        f = await cli.rpc("get_account_status")
        assert f.e is None
        accounts = f.p["accounts"]
        assert sorted(a["account_id"] for a in accounts) == sorted([STOCK, CREDIT])
        for a in accounts:
            assert set(a) == {"account_id", "account_type", "readiness", "state_ver", "ts_us"}
        h.advance(1000)
        await cli.recv_until("hb")
        pushed = cli.received("account_status")
        assert pushed and all(set(x.p) == set(accounts[0]) for x in pushed)
        secrets = (b"8880001", b"8880002", b"htsc-01", b"broker_account", b"agent_id", b"inst-1")
        for fr in cli.frames:
            for s in secrets:
                assert s not in fr.raw, (fr.t, s)


# ============================================================================================ T-NB-AUZ-14


async def test_get_order_enumeration_leaks_nothing(tmp_path: Path) -> None:
    """T-NB-AUZ-14: walking consecutive ``order_uid`` values: other owners' orders, orders of accounts outside the
    session and nonexistent uids all answer byte-identical ``E_ORDER_NOT_FOUND`` without any account name."""
    async with NbHarness(tmp_path, strategies=_two()) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        mine = await seed_order(h.svc, SID, "a-1")
        hidden = [
            await seed_order(h.svc, OTHER, "b-1"),
            await seed_order(h.svc, SID, "a-credit", account=CREDIT),
            await seed_order(h.svc, OTHER, "b-credit", account=CREDIT),
        ]
        cli = await h.connect(SID, accounts=[STOCK])
        assert (await cli.rpc("get_order", {"order_uid": mine})).e is None
        uids = sorted(hidden) + [max(hidden) + 1, max(hidden) + 1000]
        f = await _same_bytes(cli, [("get_order", {"order_uid": u}) for u in uids])
        assert_error(f, E_ORDER_NOT_FOUND)
        for name in (STOCK, CREDIT, "htsc", "8880"):
            assert name.encode() not in f.raw


# ============================================================================================ T-NB-AUZ-15


async def test_out_of_scope_idempotency_conflict_sanitized(tmp_path: Path) -> None:
    """T-NB-AUZ-15: the same ``client_order_id`` reused from a session that only negotiated another account →
    ``E_IDEMPOTENCY_CONFLICT{reason:"conflict_out_of_scope"}`` without account, order number or snapshot and without a
    new broker order; the ``client_cancel_id`` variant is sanitized the same way."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID, accounts=[STOCK, CREDIT])
        old = (await place(cli, "dup-1")).p["order"]
        credit_uid = (await place(cli, "c-2", account=CREDIT)).p["order"]["order_uid"]
        cancel = {"account_id": STOCK, "order_uid": old["order_uid"], "client_cancel_id": "k1"}
        f = await cli.rpc("cancel_order", cancel)
        assert f.e is None
        cli.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        placed = agent.calls("place_order")
        narrow = await h.connect(SID, accounts=[CREDIT])
        f = await place(narrow, "dup-1", account=CREDIT)
        assert_error(f, E_IDEMPOTENCY_CONFLICT, {"reason": "conflict_out_of_scope"})
        f2 = await narrow.rpc("cancel_order", {"account_id": CREDIT, "order_uid": credit_uid, "client_cancel_id": "k1"})
        assert_error(f2, E_IDEMPOTENCY_CONFLICT, {"reason": "conflict_out_of_scope"})
        for fr in (f, f2):
            body = fr.raw.split(b'"e"')[-1] if fr.codec == "json" else fr.raw
            for leak in (STOCK.encode(), b"existing", str(old["order_uid"]).encode() + b",", b"dup-1", b"snapshot"):
                assert leak not in body, leak
        assert agent.calls("place_order") == placed
        assert h.svc._app.repo.find_uid_by_cid(SID, "dup-1") == old["order_uid"]
