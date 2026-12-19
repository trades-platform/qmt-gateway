"""SDK typed RPCs, readiness and outcome semantics (design D21 "RPC 结果语义", tasks §20.7): T-NB-SDK-40..45 and
T-NB-SDK-59.

Most cases script a :class:`tests.helpers.nb_fake_server.FakeNbServer` on a FakeClock; T-NB-SDK-45 also runs
against the real hub (``NbHarness`` + ``ScriptedAgent``).
"""

from __future__ import annotations

import asyncio
import inspect
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import msgspec
import pytest

import qmt_gateway.sdk.client as sdk_client_mod
import qmt_gateway.sdk.rpc as sdk_rpc_mod
from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_SESSION_CLOSED, E_TIMEOUT
from qmt_gateway.sdk import ClientFailedError, ClientHandlers, ClientState, GatewayClient, GatewayError
from tests.helpers.nb_client import Frame
from tests.helpers.nb_fake_server import (
    CREDIT,
    EPOCH_A,
    NO_REPLY,
    STOCK,
    FakeConn,
    FakeNbServer,
    sample_order,
    sdk_client,
)
from tests.helpers.nb_harness import NbHarness
from tests.helpers.transport_kit import wait_until

REPO = Path(__file__).resolve().parents[2]


def _auto(srv: FakeNbServer, handler: Callable[[FakeConn, Frame], Any] | None = None) -> None:
    srv.auto_ack = {"seq_epoch": EPOCH_A}
    srv.on_established = lambda c: c.replay_done_all()
    srv.rpc_handler = handler


async def _tick_until(clock: FakeClock, pred: Callable[[], bool], step: float = 0.25, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(0.02)


def _rpc_methods(srv: FakeNbServer, conn_index: int | None = None) -> list[str]:
    out: list[str] = []
    for c in srv.conns:
        if conn_index is None or c.index == conn_index:
            out.extend(str(f.env.m) for f in c.received("rpc_req") if f.env is not None)
    return out


def _order_result(duplicate: bool) -> dict[str, Any]:
    return {"order": msgspec.to_builtins(sample_order()), "ack_seq": 1, "duplicate": duplicate}


# ============================================================================================ 40 / 41 / 42


async def test_nb_sdk_40_query_during_backoff_returns_after_recovery() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        _auto(srv, lambda c, f: {"positions": []} if f.env is not None and f.env.m == "get_positions" else NO_REPLY)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        srv.conns[0].abort()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        task = asyncio.create_task(cli.get_positions(account_id=STOCK))
        await asyncio.sleep(0.05)
        assert not task.done() and srv.connections == 1
        clock.advance(3.0)  # the session recovers three seconds later
        res = await asyncio.wait_for(task, 5)
        assert res.positions == []
        assert _rpc_methods(srv, 1) == [] and _rpc_methods(srv, 2) == ["get_positions"]

        # No session within the call timeout: never sent -> E_SESSION_CLOSED{not_sent} (E_TIMEOUT would claim an
        # unknown outcome), for trade commands and queries alike.
        srv.auto_ack = None  # the next handshake hangs
        srv.conns[1].abort()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        calls = [
            asyncio.create_task(
                cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=1, timeout=1.0)
            ),
            asyncio.create_task(cli.cancel_all(account_id=STOCK, timeout=1.0)),
            asyncio.create_task(cli.get_positions(account_id=STOCK, timeout=1.0)),
        ]
        await _tick_until(clock, lambda: all(t.done() for t in calls), step=0.1)
        for t in calls:
            err = t.exception()
            assert isinstance(err, GatewayError) and err.code == E_SESSION_CLOSED, err
            assert err.data["outcome"] == "not_sent"
        assert "client_order_id" in calls[0].exception().data  # type: ignore[union-attr]
        assert _rpc_methods(srv) == ["get_positions"]
        await cli.close()


async def test_nb_sdk_41_place_order_unknown_after_disconnect_not_resent() -> None:
    clock = FakeClock()
    executed: dict[str, int] = {}

    def handler(c: FakeConn, f: Frame) -> Any:
        if f.env is None or f.env.m != "place_order":
            return NO_REPLY
        cid = f.p["client_order_id"]
        dup = cid in executed
        executed[cid] = executed.get(cid, 0) + (0 if dup else 1)
        if c.index == 1:
            c.abort()  # executed, but the response is lost with the connection
            return NO_REPLY
        return _order_result(dup)

    async with FakeNbServer("tcp") as srv:
        _auto(srv, handler)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        with pytest.raises(GatewayError) as ei:
            await cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=100000)
        err = ei.value
        assert err.code == E_SESSION_CLOSED and err.data["outcome"] == "unknown"
        cid = err.data["client_order_id"]
        assert list(executed) == [cid] and re.fullmatch(r"[0-9a-f]{32}", cid)
        await _tick_until(clock, lambda: cli.state is ClientState.LIVE)
        await asyncio.sleep(0.1)
        assert _rpc_methods(srv) == ["place_order"]  # never re-sent automatically
        res = await cli.place_order(
            account_id=STOCK, client_order_id=cid, biz="BUY", symbol="600000.SH", qty=100, price_e4=100000
        )
        assert res.duplicate is True and executed == {cid: 1}
        assert _rpc_methods(srv, 2) == ["place_order"]

        # A trading request that never entered the local send queue (its own HI frame overflows the queue, the
        # transport closes as slow_consumer) is reported at once as not_sent with its idempotency key -- never
        # "unknown" -- and never reaches the wire.
        for method in ("place_order", "cancel_order"):
            gen = cli._gen
            assert gen is not None and gen.transport is not None
            sched = gen.transport._proto._sched  # type: ignore[attr-defined]
            sched.hi_max = sched.hi_bytes  # the next HI frame overflows the local queue
            before = len(srv.conns)
            with pytest.raises(GatewayError) as ei2:
                if method == "place_order":
                    await cli.place_order(
                        account_id=STOCK, client_order_id="cid-ns", biz="BUY", symbol="600000.SH", qty=1, price_e4=1
                    )
                else:
                    await cli.cancel_order(account_id=STOCK, order_uid=7, client_cancel_id="cc-ns")
            key = {"place_order": ("client_order_id", "cid-ns"), "cancel_order": ("client_cancel_id", "cc-ns")}[method]
            assert ei2.value.code == E_SESSION_CLOSED and ei2.value.data == {"outcome": "not_sent", key[0]: key[1]}
            await _tick_until(clock, lambda: cli.state is ClientState.LIVE and len(srv.conns) > before)  # noqa: B023
            await asyncio.sleep(0.05)
            sent_keys = [f.p.get(key[0]) for c in srv.conns for f in c.received("rpc_req") if isinstance(f.p, dict)]
            assert key[1] not in sent_keys  # never reached the wire on any session
            assert "cid-ns" not in executed
        await cli.close()


async def test_nb_sdk_42_cancel_order_local_timeout_unknown_late_response_dropped() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        _auto(srv, lambda c, f: {"server_us": 7} if f.env is not None and f.env.m == "sys.ping" else NO_REPLY)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        conn = srv.conns[0]
        task = asyncio.create_task(cli.cancel_order(account_id=STOCK, order_uid=7))
        req = await conn.recv("rpc_req")
        ccid = req.p["client_cancel_id"]
        assert re.fullmatch(r"[0-9a-f]{32}", ccid)
        clock.advance(4.9)
        await asyncio.sleep(0.05)
        assert not task.done()
        clock.advance(0.2)  # default trade timeout: 5 s
        with pytest.raises(GatewayError) as ei:
            await asyncio.wait_for(task, 5)
        assert ei.value.code == E_TIMEOUT
        assert ei.value.data == {"outcome": "unknown", "client_cancel_id": ccid}
        late = {"cancel_uid": 1, "order": msgspec.to_builtins(sample_order()), "cancel_state": "REQUESTED"}
        conn.rpc_resp(req.id, late)
        await wait_until(lambda: cli.stats.late_responses == 1)
        assert cli.state is ClientState.LIVE
        assert (await cli.sys_ping()).server_us == 7
        assert _rpc_methods(srv) == ["cancel_order", "sys.ping"]
        await cli.close()


# ============================================================================================ 43 / 44 / 45


async def test_nb_sdk_43_trade_calls_in_failed_state_not_sent() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        _auto(srv)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        srv.conns[0].bye("E_PAYLOAD_TOO_LARGE", "event_too_large", {"acc": STOCK, "seq": 9})
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "event_too_large" and cli.state is ClientState.FAILED
        calls: list[tuple[Any, str | None]] = [
            (cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=1), "client_order_id"),
            (cli.cancel_order(account_id=STOCK, order_uid=1), "client_cancel_id"),
            (cli.cancel_all(account_id=STOCK), None),
            (cli.query_orders(), None),
        ]
        for coro, key in calls:
            with pytest.raises(GatewayError) as ge:
                await coro
            assert ge.value.code == E_SESSION_CLOSED and ge.value.data["outcome"] == "not_sent"
            if key is not None:
                assert re.fullmatch(r"[0-9a-f]{32}", ge.value.data[key])
        for _ in range(4):
            clock.advance(30)
            await asyncio.sleep(0.02)
        assert srv.connections == 1 and _rpc_methods(srv) == []
        await cli.close()


async def test_nb_sdk_44_close_idempotent_releases_tasks_and_lock(tmp_path: Path) -> None:
    store = tmp_path / "seq.json"
    async with FakeNbServer("tcp") as srv:
        _auto(srv, lambda c, f: NO_REPLY)
        cli = sdk_client(srv, clock=FakeClock(), seq_store_path=str(store))
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        inflight = asyncio.create_task(cli.get_asset(account_id=STOCK))
        await srv.conns[0].recv("rpc_req")
        await asyncio.wait_for(cli.close(), 5)
        with pytest.raises(GatewayError) as ei:
            await inflight
        assert ei.value.code == E_SESSION_CLOSED and ei.value.data["outcome"] == "unknown"
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        await cli.close()  # second call returns at once
        await cli.wait_closed()
        await cli.wait_closed()
        assert loop.time() - t0 < 0.05
        assert cli.state is ClientState.CLOSED
        assert [t for t in asyncio.all_tasks() if t.get_name().startswith("qgw-sdk-")] == []
        await srv.conns[0].wait_closed()
        again = sdk_client(srv, clock=FakeClock(), seq_store_path=str(store))  # the store lock was released
        await again.start()
        await asyncio.wait_for(again.wait_ready(), 5)
        await again.close()
        with pytest.raises(GatewayError):
            await cli.sys_ping()


async def test_nb_sdk_45_two_accounts_live_after_replay_done(tmp_path: Path) -> None:
    states: list[ClientState] = []
    handlers = ClientHandlers(on_connection_state=lambda s, d: states.append(s))
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(srv, clock=FakeClock(), accounts=(STOCK, CREDIT), handlers=handlers)
        await cli.start()
        conn = await srv.accept()
        await conn.expect_hello()
        conn.ack(seq_epoch=EPOCH_A)
        conn.replay_done(STOCK, 3, owner_head=0)
        await wait_until(lambda: cli.cursors.get(STOCK) == 3)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(cli.wait_ready(), 0.2)
        assert cli.state is ClientState.REPLAYING
        conn.replay_done(CREDIT, 0, owner_head=0)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert cli.state is ClientState.LIVE
        assert states == [
            ClientState.CONNECTING,
            ClientState.AUTHENTICATING,
            ClientState.REPLAYING,
            ClientState.LIVE,
        ]
        await cli.close()

    # Same against the real hub: both negotiated accounts verified -> LIVE, wait_ready() returns.
    async with NbHarness(tmp_path) as h:
        live = GatewayClient(
            h.url(), "alpha1", h.secret("alpha1"), accounts=[STOCK, CREDIT], clock=h.clock, initial_replay="earliest"
        )
        await live.start()
        await asyncio.wait_for(live.wait_ready(), 5)
        assert live.state is ClientState.LIVE and live.cursors == {STOCK: 0, CREDIT: 0}
        status = await live.get_account_status()
        assert sorted(s.account_id for s in status.accounts) == sorted([STOCK, CREDIT])
        await live.close()


# ============================================================================================ 59


_SAFE_REPEAT = re.compile(
    r"(?i)(safe(ly)?\s+(to\s+)?(retry|repeat|re-?send)|can\s+be\s+(safely\s+)?(retried|repeated)|可安全重复|可以安全重复|可安全重试)"
)


def _cancel_all_claims(text: str) -> list[str]:
    bad: list[str] = []
    for sentence in re.split(r"(?<=[.。;；\n])", text):
        if "cancel_all" not in sentence:
            continue
        if _SAFE_REPEAT.search(sentence):
            bad.append(sentence.strip())
        if re.search(r"(?i)idempotent", sentence) and not re.search(
            r"(?i)(not\*{0,2}\s+idempotent|non-idempotent|不幂等)", sentence
        ):
            bad.append(sentence.strip())
    return bad


async def test_nb_sdk_59_cancel_all_unknown_not_resent_and_docs() -> None:
    clock = FakeClock()

    def handler(c: FakeConn, f: Frame) -> Any:
        if f.env is not None and f.env.m == "cancel_all" and c.index == 1:
            c.abort()
            return NO_REPLY
        if f.env is not None and f.env.m == "query_orders":
            return {"orders": []}
        return NO_REPLY

    async with FakeNbServer("tcp") as srv:
        _auto(srv, handler)
        cli = sdk_client(srv, clock=clock)
        await cli.start()
        await asyncio.wait_for(cli.wait_ready(), 5)
        with pytest.raises(GatewayError) as ei:
            await cli.cancel_all(account_id=STOCK)
        assert ei.value.code == E_SESSION_CLOSED and ei.value.data == {"outcome": "unknown"}
        await _tick_until(clock, lambda: cli.state is ClientState.LIVE)
        assert (await cli.query_orders(account_id=STOCK)).orders == []
        await asyncio.sleep(0.1)
        assert _rpc_methods(srv) == ["cancel_all", "query_orders"]  # no automatic re-send after reconnect
        await cli.close()

    doc = inspect.getdoc(GatewayClient.cancel_all) or ""
    assert "Not idempotent" in doc and "query_orders" in doc
    texts = {
        "cancel_all docstring": doc,
        "sdk.rpc": inspect.getdoc(sdk_rpc_mod) or "",
        "sdk.client": inspect.getdoc(sdk_client_mod) or "",
        "README.md": (REPO / "README.md").read_text(encoding="utf-8"),
    }
    for name, text in texts.items():
        assert _cancel_all_claims(text) == [], name
    assert _cancel_all_claims("cancel_all is safe to retry.") and _cancel_all_claims("cancel_all is idempotent.")


async def test_nb_cat_06_sdk_catalog_roundtrip_and_old_server_method_not_found(tmp_path: Path) -> None:
    """T-NB-CAT-06: SDK ``get_account_mappings`` & ``get_discovered_accounts`` round-trip typed DTOs against a real
    hub (``NbHarness``), and against an older server returning ``E_METHOD_NOT_FOUND`` raise ``GatewayError`` cleanly
    without closing the session."""
    from qmt_gateway.constants import E_METHOD_NOT_FOUND
    from qmt_gateway.sdk import (
        AccountMappingDTO,
        DiscoveredAccountDTO,
        DiscoveryAgentDTO,
        GetAccountMappingsResultDTO,
        GetDiscoveredAccountsResultDTO,
    )

    # 1. End-to-end against real hub
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {"allowed_accounts": [STOCK], "can_trade": False, "allow_account_catalog": True}},
    ) as h:
        h.svc._app.account_discovery.on_declared_accounts(
            "htsc-01",
            "htsc",
            "inst-sdk-1",
            [("8880001", "STOCK"), ("8880002", "CREDIT"), ("8880009", "STOCK")],
            [("8880009", "STOCK")],
            False,
        )
        cli = GatewayClient(h.url(), "alpha1", h.secret("alpha1"), accounts=[STOCK])
        await cli.start()
        try:
            await cli.wait_ready(timeout=5.0)
            m_res = await cli.get_account_mappings()
            assert isinstance(m_res, GetAccountMappingsResultDTO)
            assert all(isinstance(m, AccountMappingDTO) for m in m_res.mappings)
            assert {m.account_id for m in m_res.mappings} == {STOCK, CREDIT}

            d_res = await cli.get_discovered_accounts(status="pending")
            assert isinstance(d_res, GetDiscoveredAccountsResultDTO)
            assert all(isinstance(a, DiscoveryAgentDTO) for a in d_res.agents)
            assert all(isinstance(i, DiscoveredAccountDTO) for i in d_res.items)
            assert len(d_res.items) == 1 and d_res.items[0].broker_account_mask == "****0009"
            assert d_res.agents[0].register_state == "REJECTED_ACCOUNT_MISMATCH"
        finally:
            await cli.close()

    # 2. Old server simulation: returns E_METHOD_NOT_FOUND without breaking the session
    clock = FakeClock()

    def _old_server(_c: FakeConn, f: Frame) -> Any:
        if f.env is not None and f.env.m in ("get_account_mappings", "get_discovered_accounts"):
            raise GatewayError(E_METHOD_NOT_FOUND, "method not found")
        if f.env is not None and f.env.m == "sys.ping":
            return {"server_us": 12345}
        return NO_REPLY

    async with FakeNbServer("tcp") as srv:
        _auto(srv, _old_server)
        cli2 = sdk_client(srv, clock=clock)
        await cli2.start()
        try:
            await _tick_until(clock, lambda: cli2.state is ClientState.LIVE)
            for call in (cli2.get_account_mappings, cli2.get_discovered_accounts):
                with pytest.raises(GatewayError) as ei:
                    await call()
                assert ei.value.code == E_METHOD_NOT_FOUND
            # Session remains healthy after E_METHOD_NOT_FOUND
            assert cli2.state is ClientState.LIVE
            assert (await cli2.sys_ping()).server_us == 12345
        finally:
            await cli2.close()
