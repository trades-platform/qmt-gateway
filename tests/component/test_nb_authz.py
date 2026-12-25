"""Northbound authorization and error exit (tasks §15.2, design D11, security spec "owner 隔离与交易权限" …
"历史下载权限").

T-NB-AUZ-01 .. T-NB-AUZ-17. Real ``GatewayService`` + ``ScriptedAgent`` + FakeClock (frozen during comparisons, so
two error frames with the same request id are byte-comparable).
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import msgspec

from qmt_gateway.constants import (
    E_AUTH_FAILED,
    E_BUSY,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
    E_PAYLOAD_TOO_LARGE,
    E_UNSUPPORTED_QUOTE_LEVEL,
    ERROR_CODE_NUMBERS,
    NB_ERROR_CODE_NUMBERS,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.errors import FORBIDDEN_REASONS, NB_ERROR_MESSAGES, error_body
from qmt_gateway.northbound.rpc import NB_METHODS
from qmt_gateway.northbound.session import NbState
from qmt_gateway.protocol.codec import decode_envelope
from tests.helpers.nb_client import Frame, HandshakeRejected, NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, order_params, place, seed_order
from qmt_gateway.domain.discovery import ApproveDiscoveredCmd, RevokeMappingCmd
from qmt_gateway.domain.enums import AccountType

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


async def test_nb_auz_01_forged_owner_fields_are_ignored(tmp_path: Path) -> None:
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


async def test_nb_auz_02_read_only_strategy_cannot_trade(tmp_path: Path) -> None:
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


async def test_nb_auz_03_cancel_invisible_order_is_not_found(tmp_path: Path) -> None:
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


async def test_nb_auz_04_other_account_order_identical_to_missing(tmp_path: Path) -> None:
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


async def test_nb_auz_05_visible_foreign_order_cancel_forbidden(tmp_path: Path) -> None:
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


async def test_nb_auz_06_accounts_outside_session_forbidden(tmp_path: Path) -> None:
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


async def test_nb_auz_07_cancel_all_foreign_account_forbidden_without_audit(tmp_path: Path) -> None:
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


async def test_nb_auz_08_operations_methods_not_exposed(tmp_path: Path) -> None:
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


async def test_nb_auz_09_download_requires_permission(tmp_path: Path) -> None:
    """T-NB-AUZ-09: default ``allow_download: false`` → ``download_history_data`` and ``download_status`` are
    ``E_FORBIDDEN`` with no Agent call."""
    async with NbHarness(tmp_path) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        dl = {"symbols": ["600000.SH"], "period": "1d", "start_date": "20260101", "end_date": "20261130"}
        assert_error(await cli.rpc("download_history_data", dl), E_FORBIDDEN)
        assert_error(await cli.rpc("download_status", {"job_id": "job-0001"}), E_FORBIDDEN)
        assert_error(await cli.rpc("download_history_data", {"period": "2d"}), E_FORBIDDEN)  # before decoding
        assert agent.calls("download_history_data") == agent.calls("download_status") == 0


# ============================================================================================ T-NB-AUZ-10


async def test_nb_auz_10_other_strategy_job_not_found(tmp_path: Path) -> None:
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


async def test_nb_auz_11_own_job_visible_after_reconnect(tmp_path: Path) -> None:
    """T-NB-AUZ-11: a job created by one session is visible to the strategy's next session (per-strategy map,
    in-process, LRU 256: the oldest job beyond 256 answers ``E_NOT_FOUND``)."""
    dl = {"symbols": ["600000.SH"], "period": "1d", "start_date": "20260101", "end_date": "20261130"}
    async with NbHarness(tmp_path, strategies={SID: {"allow_download": True}}) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        first = (await cli.rpc("download_history_data", dl)).p["job"]["job_id"]
        cli.close()
        await h.wait_until(lambda: SID not in h.hub.active)
        cli2 = await h.connect(SID, client_instance_id="inst-second-01")
        f = await cli2.rpc("download_status", {"job_id": first})
        assert f.e is None and f.p["job"]["job_id"] == first and "agent_id" not in f.p["job"]
        assert agent.params("download_status") == [{"job_id": first}]
        for _ in range(256):
            assert (await cli2.rpc("download_history_data", dl)).e is None
        assert_error(await cli2.rpc("download_status", {"job_id": first}), E_NOT_FOUND)
        assert len(h.hub.rpc.download_jobs[SID]) == 256


# ============================================================================================ T-NB-AUZ-12


async def test_nb_auz_12_observe_all_reads_everything_but_cancels_own_only(tmp_path: Path) -> None:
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


async def test_nb_auz_13_account_status_hides_fund_numbers_and_agent(tmp_path: Path) -> None:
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


async def test_nb_auz_14_get_order_enumeration_leaks_nothing(tmp_path: Path) -> None:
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


async def test_nb_auz_15_out_of_scope_idempotency_conflict_sanitized(tmp_path: Path) -> None:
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


# ============================================================================================ T-NB-AUZ-16


def _schema() -> dict[str, Any]:
    doc: dict[str, Any] = json.loads((NB_DIR / "nb_wire.schema.json").read_text(encoding="utf-8"))
    return doc


def _conforms(doc: dict[str, Any], node: dict[str, Any], v: Any) -> bool:
    """Tiny JSON-Schema checker for the keywords msgspec emits (strict on object keys: whitelist semantics)."""
    if "$ref" in node:
        return _conforms(doc, doc["$defs"][node["$ref"].rsplit("/", 1)[-1]], v)
    if "anyOf" in node:
        return any(_conforms(doc, sub, v) for sub in node["anyOf"])
    if "enum" in node and v not in node["enum"]:
        return False
    t = node.get("type")
    if t == "object":
        if not isinstance(v, dict):
            return False
        props = node.get("properties", {})
        if "properties" in node and not set(v) <= set(props):
            return False
        if not set(node.get("required", [])) <= set(v):
            return False
        extra = node.get("additionalProperties")
        for k, x in v.items():
            sub = props.get(k, extra if isinstance(extra, dict) else {})
            if not _conforms(doc, sub, x):
                return False
        return len(v) <= node.get("maxProperties", len(v))
    if t == "array":
        return (
            isinstance(v, list)
            and node.get("minItems", 0) <= len(v) <= node.get("maxItems", len(v))
            and all(_conforms(doc, node.get("items", {}), x) for x in v)
        )
    if t == "string":
        return (
            isinstance(v, str)
            and node.get("minLength", 0) <= len(v) <= node.get("maxLength", len(v))
            and ("pattern" not in node or re.search(node["pattern"], v) is not None)
        )
    if t == "integer":
        return isinstance(v, int) and not isinstance(v, bool) and node.get("minimum", v) <= v <= node.get("maximum", v)
    if t == "boolean":
        return isinstance(v, bool)
    if t == "null":
        return v is None
    if t == "number":
        return isinstance(v, (int, float)) and not isinstance(v, bool)
    return True


def _check_error(doc: dict[str, Any], e: dict[str, Any], where: str) -> None:
    code = e["code"]
    assert set(e) <= {"code", "msg", "data"}, where
    assert code in NB_ERROR_MESSAGES and e["msg"] == NB_ERROR_MESSAGES[code], (where, e)
    ref = doc["x-qgw-error-data"].get(code)
    data = e.get("data")
    if ref is None:
        assert data is None, (where, e)
        return
    if code == E_BUSY:
        assert data is not None, where
    if data is None:
        return
    assert _conforms(doc, {"$ref": ref}, data), (where, e)
    if code == E_IDEMPOTENCY_CONFLICT:
        shapes = {
            "conflict_out_of_scope": [{"reason"}],
            "conflict": [{"reason", "existing"}, {"reason", "existing_order_uid", "cancel_uid"}],
        }
        assert set(data) in shapes[data["reason"]], (where, data)
    if code == E_FORBIDDEN and "reason" in data:
        assert data["reason"] in FORBIDDEN_REASONS, (where, data)
    if code == E_INVALID_PARAM and "supported" in data:
        assert data.get("field") in ("period", "dividend_type", "status", None), (where, data)


async def test_nb_auz_16_every_error_exit_uses_fixed_text_and_schema_shaped_data(tmp_path: Path) -> None:
    """T-NB-AUZ-16: every northbound error that can be produced (RPC paths, handshake rejections, golden vectors and
    hostile internal errors fed to the error exit) has the fixed ``msg`` of its code and ``data`` restricted to the
    whitelisted keys, conforming to the ``nb_wire.schema.json`` definition (``reason``-discriminated shapes)."""
    doc = _schema()
    seen: dict[str, int] = {}

    def check(e: dict[str, Any] | None, where: str) -> None:
        assert e is not None, where
        _check_error(doc, e, where)
        seen[e["code"]] = seen.get(e["code"], 0) + 1

    # (1) golden error vectors (rpc_resp + handshake auth_fail)
    for path in sorted(NB_DIR.rglob("*")):
        if path.suffix not in (".json", ".msgpack") or path.name in ("nb_wire.schema.json", "manifest.json"):
            continue
        try:
            env, _ = decode_envelope(path.read_bytes())
        except Exception:
            continue
        if env.e is not None:
            e = {"code": env.e.code, "msg": env.e.msg}
            if env.e.data is not None:
                e["data"] = msgspec.to_builtins(env.e.data)
            check(e, path.name)
    # (2) hostile internal errors through the error exit: messages and data never pass through
    hostile_data: list[Any] = [
        None,
        {"account_id": STOCK, "broker_account_id": "8880001", "stack": "Traceback"},
        {"reason": "internal detail 8880001", "field": "secret", "unexpected": [STOCK]},
        {"reason": "conflict", "existing_order_uid": 5, "cancel_uid": 6, "account_id": STOCK},
        {"reason": "rate"},
        "free text",
    ]
    for code in sorted({*ERROR_CODE_NUMBERS, *NB_ERROR_CODE_NUMBERS, "E_NOT_A_CODE"}):
        for i, data in enumerate(hostile_data):
            body = error_body(code, data)
            e: dict[str, Any] = {"code": body.code, "msg": body.msg}
            if body.data is not None:
                e["data"] = msgspec.to_builtins(body.data)
            check(e, f"error_body({code}, #{i})")
            assert "8880001" not in json.dumps(e) and "Traceback" not in json.dumps(e)
    rpc = None
    # (3) live RPC paths
    async with NbHarness(
        tmp_path,
        strategies={SID: {"allow_download": True, "max_quote_symbols": 1}, OTHER: {}, "reader": {"can_trade": False}},
        northbound={
            "agent_bound": {"light_concurrency": 1, "heavy_concurrency": 1},
            "session": {"priority_rate_per_s": 1, "priority_burst": 3, "max_inflight_rpcs": 2},
            "hb_timeout_ms": 120000,
        },
    ) as h:
        agent = AgentScript(h.agent)  # type: ignore[arg-type]
        rpc = h.hub.rpc
        beta_uid = await seed_order(h.svc, OTHER, "b-16")
        cli = await h.connect(SID)
        ro = await h.connect("reader")
        uid = (await place(cli, "c-16")).p["order"]["order_uid"]
        await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": uid, "client_cancel_id": "k16"})
        uid2 = (await place(cli, "c-16b")).p["order"]["order_uid"]
        agent.fail("get_sector_list", "E_QMT_DATA_NOT_READY")
        live: list[tuple[NbTestClient, str, Any]] = [
            (cli, "get_order", {"order_uid": 1.5}),
            (cli, "get_order", [1, 2]),
            (cli, "get_market_data", {"symbols": ["600000.SH"], "period": "2d"}),
            (cli, "get_market_data", {"symbols": ["600000.SH"], "period": "1d"}),
            (cli, "subscribe_quotes", {"symbols": ["bad symbol!"]}),
            (cli, "cancel_all", {"symbol": "??"}),
            (cli, "get_asset", {"account_id": "zz_unknown_01"}),
            (ro, "place_order", order_params("ro")),
            (cli, "subscribe_quotes", {"symbols": ["600000.SH", "600001.SH"]}),
            (cli, "subscribe_quotes", {"symbols": ["600000.SH"], "level": "LEVEL_2"}),
            (cli, "pause", {}),
            (cli, "get_order", {"order_uid": beta_uid}),
            (cli, "cancel_order", {"account_id": STOCK, "order_uid": 999999}),
            (cli, "download_status", {"job_id": "job-x"}),
            (cli, "place_order", order_params("c-16", qty=200)),
            (cli, "cancel_order", {"account_id": STOCK, "order_uid": uid2, "client_cancel_id": "k16"}),
            (cli, "get_sector_list", {}),
        ]
        for c, m, p in live:
            f = await c.rpc(m, p)
            check(f.e, f"rpc {m}")
        # E_INTERNAL: an unexpected exception text never reaches the wire
        orig = h.svc.list_sectors

        async def boom(ctx: Any, category: str = "") -> list[str]:
            raise RuntimeError(f"secret internals {STOCK} 8880001")

        h.svc.list_sectors = boom  # type: ignore[method-assign]
        f = await cli.rpc("get_sector_list", {})
        assert f.e == {"code": E_INTERNAL, "msg": NB_ERROR_MESSAGES[E_INTERNAL]}
        check(f.e, "internal")
        h.svc.list_sectors = orig  # type: ignore[method-assign]
        # E_PAYLOAD_TOO_LARGE, E_BUSY{agent_busy}, {inflight}, {rate}
        s = h.session_of(SID)
        assert s is not None
        s.client_max_frame_bytes = 200
        check((await cli.rpc("query_orders", {})).e, "payload")
        s.client_max_frame_bytes = 1048576
        agent.hold("get_market_data")
        md = {"symbols": ["600000.SH"], "period": "1d", "count": 5}
        first = asyncio.ensure_future(cli.rpc("get_market_data", md))
        await h.wait_until(lambda: agent.outstanding() == 1)
        second = asyncio.ensure_future(cli.rpc("get_market_data", md))
        await h.wait_until(lambda: rpc.gates["heavy"].waiting == 1)
        check((await cli.rpc("get_market_data", md)).e, "inflight")
        h.advance(rpc.gate_timeout_s(NB_METHODS["get_market_data"]) * 1000 + 1)
        check((await second).e, "agent_busy")
        agent.release("get_market_data")
        assert (await first).e is None
        for _ in range(4):
            f = await cli.rpc("sys.ping")
        check(f.e, "rate")
        # handshake rejections
        bad = h.client()
        await bad.connect()
        bad.send_hello(SID, "x" * 43)
        await h.wait_state(bad, NbState.PREAUTH_FAIL_DELAY)
        h.advance(600)
        check((await bad.recv_until("auth_fail")).e, "auth")
        acc = h.client()
        await acc.connect()
        try:
            await acc.handshake(OTHER, h.secret(OTHER), accounts=["gj_stock_01"])
            raise AssertionError("handshake with an unconfigured account must fail")
        except HandshakeRejected as exc:
            check(exc.frame.e, "auth-acc")
        # E_BUSY{stopping}
        h.hub.begin_shutdown()
        f = await cli.rpc("get_order", {"order_uid": uid})
        assert f.e == {"code": E_BUSY, "msg": "busy", "data": {"reason": "stopping"}}
        check(f.e, "stopping")
    assert rpc is not None
    # method-aware scrubbing: E_INVALID_PARAM.field only names a parameter of the method
    scrubbed = rpc.error_for(
        NB_METHODS["get_order"], GatewayError(E_INVALID_PARAM, "x", data={"field": "secret", "supported": ["a"]})
    )
    assert scrubbed.data is None
    kept = rpc.error_for(NB_METHODS["get_market_data"], GatewayError(E_INVALID_PARAM, "x", data={"field": "count"}))
    assert kept.data == w.InvalidParamData(field="count")
    for code in (
        E_INVALID_PARAM,
        E_FORBIDDEN,
        E_METHOD_NOT_FOUND,
        E_ORDER_NOT_FOUND,
        E_NOT_FOUND,
        E_IDEMPOTENCY_CONFLICT,
        E_BUSY,
        E_PAYLOAD_TOO_LARGE,
        E_INTERNAL,
        E_UNSUPPORTED_QUOTE_LEVEL,
        E_AUTH_FAILED,
        "E_QMT_DATA_NOT_READY",
    ):
        assert seen.get(code, 0) > 0, code


# ============================================================================================ T-NB-AUZ-17


async def test_nb_auz_17_foreign_strategy_or_owner_queries_are_empty(tmp_path: Path) -> None:
    """T-NB-AUZ-17: with ``observe_all: false`` asking for another ``strategy_id`` (``query_orders``/``query_trades``)
    or another ``owner`` (``read_events``) returns empty results even though such records exist; own records stay
    visible and unfiltered reads only return the session strategy's records."""
    async with NbHarness(tmp_path, strategies=_two()) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        await seed_order(h.svc, OTHER, "b-17")
        cli = await h.connect(SID)
        own_uid = (await place(cli, "a-17")).p["order"]["order_uid"]
        assert (await cli.rpc("query_orders", {"strategy_id": OTHER})).p == {"orders": []}
        assert (await cli.rpc("query_trades", {"strategy_id": OTHER})).p == {"trades": []}
        f = await cli.rpc("read_events", {"account_id": STOCK, "after_seq": 0, "owner": OTHER})
        assert f.p == {"events": []}
        everything = await h.svc.read_events(CallerContext.internal("auz17"), STOCK, 0)
        assert OTHER in {r.owner_strategy_id for r in everything}
        own = (await cli.rpc("read_events", {"account_id": STOCK, "after_seq": 0, "owner": SID})).p["events"]
        unfiltered = (await cli.rpc("read_events", {"account_id": STOCK, "after_seq": 0})).p["events"]
        assert own and own == unfiltered and {e["own"] for e in own} == {SID}
        orders = (await cli.rpc("query_orders", {})).p["orders"]
        assert [o["order_uid"] for o in orders] == [own_uid]


async def test_nb_cat_01_catalog_capability_required_before_decode(tmp_path: Path) -> None:
    """T-NB-CAT-01: strategies without ``allow_account_catalog: true`` (even with ``can_trade`` and ``observe_all``)
    get ``E_FORBIDDEN`` before param decoding on both catalog RPCs (byte-identical to trade unauthorized replies),
    and calling the facade directly with a strategy CallerContext lacking ``can_read_account_catalog`` also raises
    ``E_FORBIDDEN``."""
    async with NbHarness(
        tmp_path,
        strategies={
            SID: {"can_trade": False, "observe_all": True, "allow_account_catalog": False},
        },
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        f_trade = await cli.rpc("place_order", {"bad": 1}, id=910)
        f_map = await cli.rpc("get_account_mappings", {"include_revoked": "not_a_bool"}, id=910)
        f_disc = await cli.rpc("get_discovered_accounts", {"status": "invalid_status"}, id=910)
        assert_error(f_trade, E_FORBIDDEN)
        assert f_map.raw == f_trade.raw and f_disc.raw == f_trade.raw
        # Session stays alive after forbidden catalog queries
        assert (await cli.rpc("sys.ping", {})).e is None

        # Direct facade guard check
        strat_ctx = CallerContext(
            caller_id="strategy:alpha1:s-1",
            caller_kind="strategy",
            allowed_accounts=frozenset({STOCK}),
            allowed_owners=frozenset({SID}),
            can_trade=False,
            observe_all=True,
            can_read_account_catalog=False,
        )
        for call in (
            lambda: h.svc.list_account_mappings(strat_ctx),
            lambda: h.svc.account_discovery_overview(strat_ctx),
        ):
            try:
                call()
            except GatewayError as exc:
                assert exc.code == E_FORBIDDEN
            else:
                raise AssertionError("expected E_FORBIDDEN")


async def test_nb_cat_02_admin_discovery_methods_absent_from_northbound(tmp_path: Path) -> None:
    """T-NB-CAT-02: all 7 admin/mutating discovery & mapping facade methods are absent from NB_METHODS and answer
    ``E_METHOD_NOT_FOUND`` even when ``allow_account_catalog: true``, and direct strategy facade calls raise
    ``E_FORBIDDEN``."""
    admin_only = (
        "approve_discovered_account",
        "ignore_discovered_account",
        "unignore_discovered_account",
        "modify_account_mapping",
        "revoke_account_mapping",
        "get_discovered_account",
        "account_mapping_audit",
    )
    async with NbHarness(
        tmp_path,
        strategies={SID: {"can_trade": False, "allow_account_catalog": True}},
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(SID)
        for name in admin_only:
            assert name not in NB_METHODS
            assert_error(await cli.rpc(name, {}), E_METHOD_NOT_FOUND)
        cat_ctx = CallerContext(
            caller_id="strategy:alpha1:s-1",
            caller_kind="strategy",
            allowed_accounts=frozenset({STOCK}),
            allowed_owners=frozenset({SID}),
            can_trade=False,
            observe_all=False,
            can_read_account_catalog=True,
        )
        for call in (
            lambda: h.svc.get_discovered_account(cat_ctx, 1),
            lambda: h.svc.account_mapping_audit(cat_ctx),
        ):
            try:
                call()
            except GatewayError as exc:
                assert exc.code == E_FORBIDDEN
            else:
                raise AssertionError("expected E_FORBIDDEN")


# --- Merged from tests/component/test_nb_catalog.py ---

CAT_SID = "catalog_reader"
CAT_OTHER = "trading_other"
ADMIN = CallerContext(
    caller_id="web:workbench",
    caller_kind="admin",
    allowed_accounts=None,
    allowed_owners=None,
    can_trade=True,
    observe_all=True,
)


async def test_nb_cat_03_catalog_read_views_masked_in_scope_and_filtered(tmp_path: Path) -> None:
    """T-NB-CAT-03: an authorized catalog reader receives CONFIG + APPROVED mappings (including pending_restart),
    correct ``in_scope``, deterministic ordering, ``include_revoked`` / ``agent_id`` / ``status`` filters,
    ``trust == 'UNVERIFIED'``, masked broker account IDs only, and zero PII/operator/cross-strategy leakage."""
    async with NbHarness(
        tmp_path,
        strategies={
            CAT_SID: {"allowed_accounts": [STOCK], "can_trade": False, "allow_account_catalog": True},
            CAT_OTHER: {"allowed_accounts": [STOCK, CREDIT], "can_trade": True, "allow_account_catalog": False},
        },
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]

        # Seed two unverified declared accounts; approve one (pending_restart), revoke another
        h.svc._app.account_discovery.on_declared_accounts(
            "htsc-01",
            "htsc",
            "inst-cat-1",
            [("8880001", "STOCK"), ("8880002", "CREDIT"), ("8880003", "CREDIT"), ("8880004", "STOCK")],
            [("8880003", "CREDIT"), ("8880004", "STOCK")],
            False,
        )
        pending = h.svc.account_discovery_overview(ADMIN, status="pending").items
        d3 = next(i for i in pending if i.broker_account_id == "8880003")
        d4 = next(i for i in pending if i.broker_account_id == "8880004")
        await h.svc.approve_discovered_account(
            ADMIN,
            ApproveDiscoveredCmd(
                discovery_id=d3.discovery_id,
                operator="secret_operator_name",
                expected_version=d3.version,
                account_id="htsc_credit_03",
                account_type=AccountType.CREDIT,
                confirm_account_type=AccountType.CREDIT,
                note="confidential internal note",
                client_ip="10.99.88.77",
                user_agent="SecretAdminUA/9.9",
            ),
        )
        await h.svc.approve_discovered_account(
            ADMIN,
            ApproveDiscoveredCmd(
                discovery_id=d4.discovery_id,
                operator="secret_operator_name",
                expected_version=d4.version,
                account_id="htsc_stock_04",
                account_type=AccountType.STOCK,
                confirm_account_type=AccountType.STOCK,
            ),
        )
        await h.svc.revoke_account_mapping(
            ADMIN,
            RevokeMappingCmd(
                account_id="htsc_stock_04",
                operator="secret_operator_name",
                expected_version=1,
                reason="retired",
            ),
        )

        cli = await h.connect(CAT_SID)

        # 1. get_account_mappings (default include_revoked=False)
        f_map = await cli.rpc("get_account_mappings", {})
        assert f_map.e is None
        raw_map_json = json.dumps(f_map.p)
        for forbidden_text in (
            "8880001",
            "8880002",
            "8880003",
            "8880004",
            "secret_operator_name",
            "confidential internal note",
            "10.99.88.77",
            "SecretAdminUA",
            CAT_OTHER,
        ):
            assert forbidden_text not in raw_map_json

        mappings = f_map.p["mappings"]
        ids = [m["account_id"] for m in mappings]
        assert ids == sorted(ids) == ["htsc_credit_01", "htsc_credit_03", "htsc_stock_01"]
        by_id = {m["account_id"]: m for m in mappings}
        assert by_id[STOCK]["in_scope"] is True and by_id[STOCK]["source"] == "CONFIG"
        assert by_id[STOCK]["broker_account_mask"] == "****0001"
        assert by_id[CREDIT]["in_scope"] is False and by_id[CREDIT]["source"] == "CONFIG"
        assert by_id["htsc_credit_03"]["in_scope"] is False
        assert by_id["htsc_credit_03"]["source"] == "APPROVED"
        assert by_id["htsc_credit_03"]["pending_restart"] is True
        assert by_id["htsc_credit_03"]["effective"] is False

        # include_revoked=True includes htsc_stock_04
        f_map_rev = await cli.rpc("get_account_mappings", {"include_revoked": True, "agent_id": "htsc-01"})
        assert f_map_rev.e is None
        assert "htsc_stock_04" in {m["account_id"] for m in f_map_rev.p["mappings"]}

        # 2. get_discovered_accounts (pending + all)
        f_disc = await cli.rpc("get_discovered_accounts", {"status": "all", "agent_id": "htsc-01"})
        assert f_disc.e is None
        raw_disc_json = json.dumps(f_disc.p)
        for forbidden_text in ("8880003", "8880004", "secret_operator_name", "confidential internal note", CAT_OTHER):
            assert forbidden_text not in raw_disc_json
        assert len(f_disc.p["agents"]) == 1
        assert f_disc.p["agents"][0]["register_state"] == "REJECTED_ACCOUNT_MISMATCH"
        assert "last_register" not in f_disc.p["agents"][0]
        by_mask = {i["broker_account_mask"]: i for i in f_disc.p["items"]}
        assert by_mask["****0003"]["trust"] == "UNVERIFIED"
        assert by_mask["****0003"]["declared_account_types"] == ["CREDIT"]
        assert by_mask["****0003"]["effective_status"] == "APPROVED_PENDING_RESTART"
        assert by_mask["****0003"]["mapped_account_id"] == "htsc_credit_03"
        assert by_mask["****0004"]["effective_status"] == "PENDING"


async def test_nb_cat_04_catalog_does_not_expand_allowed_accounts_and_is_strictly_read_only(tmp_path: Path) -> None:
    """T-NB-CAT-04: seeing ``in_scope=false`` accounts via catalog RPCs never grants trading/data access to them
    (Invariant #4), and catalog RPCs leave DB tables and ``audit_log`` completely unchanged."""
    async with NbHarness(
        tmp_path,
        strategies={CAT_SID: {"allowed_accounts": [STOCK], "can_trade": True, "allow_account_catalog": True}},
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(CAT_SID)

        audit_before = len(h.svc._app.repo.list_audit_logs(1000))
        disc_before = len(h.svc._app.repo.list_discovered())
        map_before = len(h.svc._app.repo.list_account_mappings())

        f_map = await cli.rpc("get_account_mappings", {})
        f_disc = await cli.rpc("get_discovered_accounts", {"status": "all"})
        assert f_map.e is None and f_disc.e is None
        assert {m["account_id"] for m in f_map.p["mappings"]} == {STOCK, CREDIT}

        # Zero DB mutations
        assert len(h.svc._app.repo.list_audit_logs(1000)) == audit_before
        assert len(h.svc._app.repo.list_discovered()) == disc_before
        assert len(h.svc._app.repo.list_account_mappings()) == map_before

        # get_account_status still scoped strictly to allowed_accounts ([STOCK])
        f_st = await cli.rpc("get_account_status", {})
        assert [a["account_id"] for a in f_st.p["accounts"]] == [STOCK]

        # Trading & account data calls against in_scope=false CREDIT remain E_FORBIDDEN
        assert_error(await cli.rpc("get_asset", {"account_id": CREDIT}), E_FORBIDDEN)
        assert_error(await cli.rpc("read_events", {"account_id": CREDIT, "after_seq": 0}), E_FORBIDDEN)
        assert_error(
            await cli.rpc(
                "place_order",
                {
                    "account_id": CREDIT,
                    "client_order_id": "cat-forb-1",
                    "biz": "COLLATERAL_BUY",
                    "symbol": "600000.SH",
                    "qty": 100,
                    "price_type": "LIMIT",
                    "price_e4": 100000,
                },
            ),
            E_FORBIDDEN,
        )


async def test_nb_cat_05_catalog_safe_mode_and_param_validation(tmp_path: Path) -> None:
    """T-NB-CAT-05: catalog RPCs stay readable in ``SAFE_MODE``; invalid ``status`` returns
    ``E_INVALID_PARAM{field:'status', supported}`` and unknown ``agent_id`` returns
    ``E_INVALID_PARAM{field:'agent_id'}``."""
    async with NbHarness(
        tmp_path,
        strategies={CAT_SID: {"allowed_accounts": [STOCK], "can_trade": False, "allow_account_catalog": True}},
    ) as h:
        AgentScript(h.agent)  # type: ignore[arg-type]
        cli = await h.connect(CAT_SID)

        # Invalid status -> E_INVALID_PARAM with supported values
        f_bad_st = await cli.rpc("get_discovered_accounts", {"status": "bogus"})
        assert_error(f_bad_st, E_INVALID_PARAM)
        assert f_bad_st.e["data"] == {
            "field": "status",
            "supported": ["pending", "ignored", "approved", "all"],
        }

        # Unknown agent_id -> E_INVALID_PARAM{field: "agent_id"}
        f_bad_ag1 = await cli.rpc("get_account_mappings", {"agent_id": "no-such-agent"})
        assert_error(f_bad_ag1, E_INVALID_PARAM)
        assert f_bad_ag1.e["data"] == {"field": "agent_id"}

        f_bad_ag2 = await cli.rpc("get_discovered_accounts", {"agent_id": "no-such-agent"})
        assert_error(f_bad_ag2, E_INVALID_PARAM)
        assert f_bad_ag2.e["data"] == {"field": "agent_id"}

        # SAFE_MODE: both read-only catalog queries continue working
        h.svc._app.db.safe_mode = True
        try:
            assert (await cli.rpc("get_account_mappings", {})).e is None
            assert (await cli.rpc("get_discovered_accounts", {"status": "all"})).e is None
        finally:
            h.svc._app.db.safe_mode = False
