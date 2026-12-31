"""Batch B6 end-to-end Northbound RPC (29 -> 32) & SDK integration tests (T-NB-STR-01..06):
- T-NB-STR-01: get_session_policy (default + with_config non-sensitive projection + observe/paper session allowed).
- T-NB-STR-02: get_allocation (own owner, observe_all other owner & UNASSIGNED, non-observe_all rejected E_FORBIDDEN).
- T-NB-STR-03: confirm_takeover over wire (carrying session_id binding, R3 rule ②, multi-batch unresolved_total,
  place_order(takeover_id) gate, trade timeout class 5s).
- T-NB-STR-04: query_orders (after_uid ascending vs legacy descending, client_order_ids, include_unproven,
  mutual exclusion with offset, as_of omitted on legacy requests -> byte-identical wire payload!).
- T-NB-STR-05: get_asset & get_positions (with_req_start=True exposes req_start_us/link_epoch/stale;
  with_req_start=False omits them -> byte-identical legacy wire payload!).
- T-NB-STR-06: SDK negotiated accounts (accounts=None), public session_info & last_end, reconnect after
  account removal triggers single internal cursor-omitted retry WITHOUT modifying last_end & fires on_resync;
  other auth_fail updates last_end with structured code/field.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import E_FORBIDDEN, E_INVALID_PARAM, E_TAKEOVER_PENDING
from qmt_gateway.core.allocation import UNASSIGNED_OWNER
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.models import Position, StockAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.runtime import NorthboundHandle, start_northbound
from qmt_gateway.sdk import (
    ClientHandlers,
    GatewayClient,
    TakeoverUnresolvedItemDTO,
)
from qmt_gateway.sdk.rpc import SDK_METHODS
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from tests.helpers.b_series_kit import FakeLink
from tests.helpers.b_series_kit import clock_at as _clock_at

pytestmark = pytest.mark.trading_days("20261222", "20261223")

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"
SEC_S1 = "s1_secret_0123456789_abcdef_0123456789"
SEC_OBS = "obs_secret_0123456789_abcdef_0123456789"


def _FakeLink(agent_id: str = "htsc-01", link_epoch: int = 7) -> FakeLink:
    return FakeLink(agent_id=agent_id, link_epoch=link_epoch)


def _yaml(db_path: Path, backup_dir: Path) -> str:
    return (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{backup_dir.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_shared: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_excl:   {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b6"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "risk:\n"
        "  accounts:\n"
        "    acc_shared:\n"
        "      max_daily_actions: 500\n"
    )


async def _start_stack(tmp_path: Path) -> tuple[GatewayService, NorthboundHandle, str, FakeClock]:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "b6.db", tmp_path / "bkp"))
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    app = svc._app
    link = _FakeLink("htsc-01", link_epoch=7)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for acc_id in ("acc_shared", "acc_excl"):
        app.agents.set_account_state(acc_id, AccountReadiness.READY, reason="test")
        app.cache.set_snapshot_direct(
            acc_id,
            asset=StockAsset(
                account_id=acc_id,
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[
                Position(
                    account_id=acc_id,
                    symbol="600000.SH",
                    total_qty=1000,
                    available_qty=1000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
            req_start_us=clock.now_us() - 500,
            link_epoch=7,
        )

    reg = svc.strategy_registry
    fs = reg.get_or_create_fee_schedule()
    reg.create_strategy(
        "s1",
        StrategyRevConfig(
            kind="unmanaged_sdk",
            allowed_accounts=("acc_shared", "acc_excl"),
            can_trade=True,
            cancel_on_disconnect=True,
            takeover_required=True,
            duplicate_session="reject",
        ),
        request_id="cr-s1",
        actor="op",
        publish=True,
    )
    reg.issue_credential("s1", expected_credential_version=None, actor="op", secret=SEC_S1)
    reg.create_strategy(
        "s_obs",
        StrategyRevConfig(
            kind="unmanaged_sdk",
            allowed_accounts=("acc_shared",),
            can_trade=False,
            observe_all=True,
            cancel_on_disconnect=False,
            takeover_required=False,
        ),
        request_id="cr-obs",
        actor="op",
        publish=True,
    )
    reg.issue_credential("s_obs", expected_credential_version=None, actor="op", secret=SEC_OBS)

    reg.enable_allocation(
        "acc_shared",
        owners=["s1"],
        alloc_cfg=AllocConfig(),
        fee_ver=fs.fee_ver,
        account_day=clock.trading_day(),
        request_id="en-sh",
        actor="op",
    )
    snap = app.cache.build_physical_snapshot("acc_shared")
    assert snap is not None
    app.allocation.transfer_cash(
        "acc_shared",
        from_owner=UNASSIGNED_OWNER,
        to_owner="s1",
        amount_e4=1_000_000_000,
        request_id="fund-s1",
        actor="op",
        snap=snap,
        has_orphans=False,
        has_unproven_cash=False,
    )

    handle = await start_northbound(svc, cfg, clock=clock, run_ticker=False)
    assert handle is not None
    nb_url = handle.bound_addresses[0]
    return svc, handle, nb_url, clock


# ---- T-NB-STR-01: get_session_policy (with_config + observe/paper session) ----


async def test_get_session_policy_with_config_and_observe_session(tmp_path: Path) -> None:
    svc, handle, url, _clock = await _start_stack(tmp_path)
    c_trade = GatewayClient(url, "s1", SEC_S1, accounts=["acc_shared", "acc_excl"])
    c_obs = GatewayClient(url, "s_obs", SEC_OBS, accounts=["acc_shared"])
    try:
        await c_trade.start()
        await c_trade.wait_ready(timeout=5.0)
        pol0 = await c_trade.get_session_policy(with_config=False)
        assert pol0.cancel_on_disconnect is True
        assert pol0.takeover_required is True
        assert pol0.managed is False
        assert pol0.config is None
        assert pol0.config_rev == 1
        assert pol0.account_modes["acc_shared"].mode == "shared"
        assert pol0.account_modes["acc_shared"].daily_actions_limited is True
        assert pol0.daily_actions_limited["acc_shared"] is True
        # Not listed in risk.accounts: limited by the default, exactly as the risk engine does.
        assert pol0.daily_actions_limited["acc_excl"] is True
        # acc_excl is not shared, so its orders are not checked against trading hours.
        assert pol0.session_guard == "off"
        assert pol0.account_modes["acc_shared"].alloc_state == "ACTIVE"
        assert pol0.account_modes["acc_excl"].alloc_state is None
        assert svc.get_session_policy("s1", ["acc_shared"]).session_guard == "enforce"
        assert svc.get_session_policy("s1", []).session_guard == "off"
        assert pol0.effective_calendar.trading_day == "20261222"
        assert pol0.effective_calendar.is_trading_day is True
        assert pol0.effective_calendar.no_cancel_windows == ["09:20-09:25", "14:57-15:00"]

        pol1 = await c_trade.get_session_policy(with_config=True)
        assert pol1.config is not None
        assert pol1.config["kind"] == "unmanaged_sdk"
        assert "secret" not in pol1.config and "key_hex" not in pol1.config
        assert c_trade.session_info is not None and c_trade.session_info.config_rev == 1

        # Observe/paper session (can_trade=False) can call get_session_policy ("any" category)!
        await c_obs.start()
        await c_obs.wait_ready(timeout=5.0)
        pol_obs = await c_obs.get_session_policy(with_config=True)
        assert pol_obs.takeover_required is False
        assert pol_obs.config is not None and pol_obs.config["can_trade"] is False
    finally:
        await c_obs.close()
        await c_trade.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- T-NB-STR-02: get_allocation (own, observe_all other owner & UNASSIGNED, forbidden) ----


async def test_get_allocation_own_observe_all_and_unassigned(tmp_path: Path) -> None:
    svc, handle, url, _clock = await _start_stack(tmp_path)
    c_trade = GatewayClient(url, "s1", SEC_S1, accounts=["acc_shared"])
    c_obs = GatewayClient(url, "s_obs", SEC_OBS, accounts=["acc_shared"])
    try:
        await c_trade.start()
        await c_trade.wait_ready(timeout=5.0)
        own_v = await c_trade.get_allocation(account_id="acc_shared")
        assert own_v.owner == "s1"
        assert own_v.ready is True
        assert own_v.cash_e4 == 1_000_000_000
        assert own_v.free_cash_e4 == 1_000_000_000

        # Non-observe_all strategy querying UNASSIGNED or another owner MUST get E_FORBIDDEN
        with pytest.raises(GatewayError) as e_forb:
            await c_trade.get_allocation(account_id="acc_shared", owner=UNASSIGNED_OWNER)
        assert e_forb.value.code == E_FORBIDDEN

        # observe_all strategy can read both s1 AND derived UNASSIGNED without touching Agent!
        await c_obs.start()
        await c_obs.wait_ready(timeout=5.0)
        other_v = await c_obs.get_allocation(account_id="acc_shared", owner="s1")
        assert other_v.owner == "s1" and other_v.cash_e4 == 1_000_000_000
        un_v = await c_obs.get_allocation(account_id="acc_shared", owner=UNASSIGNED_OWNER)
        assert un_v.owner == UNASSIGNED_OWNER
        assert un_v.cash_e4 == 4_000_000_000  # 5B physical - 1B assigned to s1
        assert len(un_v.positions) == 1 and un_v.positions[0].total_qty == 1000
    finally:
        await c_obs.close()
        await c_trade.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- T-NB-STR-03: confirm_takeover over wire (carrying session, R3 rule ②, multi-batch, place_order gate) ----


async def test_confirm_takeover_carrying_session_multibatch_and_r3_rule2(tmp_path: Path) -> None:
    assert SDK_METHODS["confirm_takeover"].kind == "trade"
    svc, handle, url, _clock = await _start_stack(tmp_path)
    c1 = GatewayClient(url, "s1", SEC_S1, accounts=["acc_shared"])
    try:
        await c1.start()
        await c1.wait_ready(timeout=5.0)
        si = c1.session_info
        assert si is not None

        # Before confirm, place_order fails with E_TAKEOVER_PENDING
        with pytest.raises(GatewayError) as e_pend:
            await c1.place_order(
                account_id="acc_shared", biz=OrderBiz.BUY, symbol="600000.SH", qty=100,
                price_type=PriceType.LIMIT, price_e4=100_000,
            )
        assert e_pend.value.code == E_TAKEOVER_PENDING

        # Confirm round 1 with exact carrying session_id & basis (seq_epoch + owner_seq)
        ok1 = await c1.confirm_takeover(
            session_id=si.session_id,
            takeover_id="tk-wire-1",
            basis={"effective_rev": 1, "seq_epoch": si.seq_epoch, "owner_seq": {"acc_shared": 0}},
        )
        assert ok1.accepted is True and ok1.round == 1

        # Spoofed/stale session_id MUST fail with stale_session WITHOUT revoking tk-wire-1 (R3 rule ②)!
        bad_sess = await c1.confirm_takeover(
            session_id="s-spoofed-session",
            takeover_id="tk-wire-bad",
            basis={"effective_rev": 1},
        )
        assert bad_sess.accepted is False and bad_sess.reason == "stale_session"

        # Valid tk-wire-1 order STILL succeeds after stale confirm rejection!
        po = await c1.place_order(
            account_id="acc_shared", biz=OrderBiz.BUY, symbol="600000.SH", qty=100,
            price_type=PriceType.LIMIT, price_e4=100_000, takeover_id="tk-wire-1", round=1,
        )
        assert po.order.order_uid > 0

        # Multi-batch unresolved_total=2 over wire: batch 1 -> collecting; batch 2 -> unresolved_intents
        u1 = TakeoverUnresolvedItemDTO(
            client_order_id="u-w1", account_id="acc_shared", symbol="600000.SH",
            side="BUY", qty=100, price_e4=100_000,
        )
        u2 = TakeoverUnresolvedItemDTO(
            client_order_id="u-w2", account_id="acc_shared", symbol="600000.SH",
            side="BUY", qty=200, price_e4=100_000,
        )
        mb1 = await c1.confirm_takeover(
            session_id=si.session_id,
            takeover_id="tk-wire-2",
            basis={"effective_rev": 1, "seq_epoch": si.seq_epoch},
            adopt_uids=[po.order.order_uid],
            unresolved=[u1],
            unresolved_total=2,
            batch_seq=1,
        )
        assert mb1.accepted is False and mb1.reason == "collecting" and mb1.collected_unresolved == 1
        mb2 = await c1.confirm_takeover(
            session_id=si.session_id,
            takeover_id="tk-wire-2",
            basis={"effective_rev": 1, "seq_epoch": si.seq_epoch},
            adopt_uids=[po.order.order_uid],
            unresolved=[u2],
            unresolved_total=2,
            batch_seq=2,
        )
        assert mb2.accepted is False and mb2.reason == "unresolved_intents"
        assert sorted(i.client_order_id for i in mb2.intents) == ["u-w1", "u-w2"]
    finally:
        await c1.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- T-NB-STR-04: query_orders (after_uid ascending, client_order_ids, include_unproven, byte-identical legacy) ----


async def test_query_orders_after_uid_client_order_ids_unproven_and_legacy_bytes(tmp_path: Path) -> None:
    svc, handle, url, _clock = await _start_stack(tmp_path)
    c1 = GatewayClient(url, "s1", SEC_S1, accounts=["acc_shared"])
    try:
        await c1.start()
        await c1.wait_ready(timeout=5.0)
        si = c1.session_info
        assert si is not None
        assert (await c1.confirm_takeover(session_id=si.session_id, takeover_id="tk-q")).accepted is True

        r1 = await c1.place_order(
            account_id="acc_shared", client_order_id="cid-q1", biz=OrderBiz.BUY,
            symbol="600000.SH", qty=100, price_e4=100_000, takeover_id="tk-q",
        )
        r2 = await c1.place_order(
            account_id="acc_shared", client_order_id="cid-q2", biz=OrderBiz.BUY,
            symbol="600000.SH", qty=100, price_e4=100_000, takeover_id="tk-q",
        )
        r3 = await c1.place_order(
            account_id="acc_shared", client_order_id="cid-q3", biz=OrderBiz.BUY,
            symbol="600000.SH", qty=100, price_e4=100_000, takeover_id="tk-q",
        )
        # Mark r3 CANCELLED with unproven_qty=100
        with UnitOfWork(svc._app.db) as uow:
            uow.execute(
                "UPDATE orders SET state = 'CANCELLED', unproven_qty = 100, unproven_reason = 'FILL_QTY_MISSING' "
                "WHERE order_uid = ?",
                (r3.order.order_uid,),
            )

        # Legacy query (no after_uid / client_order_ids): descending order, NO as_of key on wire!
        legacy = await c1.query_orders(account_id="acc_shared")
        assert [o.order_uid for o in legacy.orders] == [r3.order.order_uid, r2.order.order_uid, r1.order.order_uid]
        assert legacy.as_of is None
        legacy_json = msgspec.json.encode(legacy)
        assert b'"as_of"' not in legacy_json

        # after_uid=0 -> ascending order + as_of populated!
        asc0 = await c1.query_orders(account_id="acc_shared", after_uid=0)
        assert [o.order_uid for o in asc0.orders] == [r1.order.order_uid, r2.order.order_uid, r3.order.order_uid]
        assert asc0.as_of is not None and "acc_shared" in asc0.as_of
        assert asc0.as_of["acc_shared"].owner_seq >= 3

        # after_uid=r1 -> strictly > r1 ascending
        asc1 = await c1.query_orders(account_id="acc_shared", after_uid=r1.order.order_uid)
        assert [o.order_uid for o in asc1.orders] == [r2.order.order_uid, r3.order.order_uid]

        # client_order_ids lookup + as_of
        by_cids = await c1.query_orders(account_id="acc_shared", client_order_ids=["cid-q2"])
        assert [o.client_order_id for o in by_cids.orders] == ["cid-q2"]
        assert by_cids.as_of is not None

        # include_unproven=True returns CANCELLED order with unproven_qty > 0 alongside open states!
        only_open = await c1.query_orders(
            account_id="acc_shared", states=[OrderState.SUBMITTING, OrderState.SUBMITTED], include_unproven=False
        )
        assert r3.order.order_uid not in {o.order_uid for o in only_open.orders}
        with_unp = await c1.query_orders(
            account_id="acc_shared", states=[OrderState.SUBMITTING, OrderState.SUBMITTED], include_unproven=True
        )
        assert r3.order.order_uid in {o.order_uid for o in with_unp.orders}

        # Mutual exclusion: after_uid + non-zero offset -> E_INVALID_PARAM{field:"offset"}
        with pytest.raises(GatewayError) as e_mut:
            await c1.query_orders(account_id="acc_shared", after_uid=0, offset=1)
        assert e_mut.value.code == E_INVALID_PARAM
    finally:
        await c1.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- T-NB-STR-05: get_asset & get_positions (with_req_start + byte-identical legacy) ----


async def test_get_asset_positions_with_req_start_and_legacy_bytes(tmp_path: Path) -> None:
    svc, handle, url, _clock = await _start_stack(tmp_path)
    c1 = GatewayClient(url, "s1", SEC_S1, accounts=["acc_shared"])
    try:
        await c1.start()
        await c1.wait_ready(timeout=5.0)

        # Legacy requests omit req_start_us / link_epoch / stale byte-for-byte
        a_leg = await c1.get_asset(account_id="acc_shared")
        assert a_leg.req_start_us is None and a_leg.link_epoch is None and a_leg.stale is None
        a_raw = msgspec.json.encode(a_leg)
        assert b'"req_start_us"' not in a_raw and b'"link_epoch"' not in a_raw and b'"stale"' not in a_raw

        p_leg = await c1.get_positions(account_id="acc_shared")
        assert p_leg.req_start_us is None and p_leg.link_epoch is None and p_leg.stale is None
        p_raw = msgspec.json.encode(p_leg)
        assert b'"req_start_us"' not in p_raw and b'"link_epoch"' not in p_raw and b'"stale"' not in p_raw

        # with_req_start=True returns pre-RPC req_start_us, link_epoch=7, stale=False
        a_ext = await c1.get_asset(account_id="acc_shared", with_req_start=True)
        assert a_ext.req_start_us is not None and a_ext.req_start_us > 0
        assert a_ext.link_epoch == 7 and a_ext.stale is False

        p_ext = await c1.get_positions(account_id="acc_shared", with_req_start=True)
        assert p_ext.req_start_us is not None and p_ext.req_start_us > 0
        assert p_ext.link_epoch == 7 and p_ext.stale is False
    finally:
        await c1.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- T-NB-STR-06: SDK negotiated accounts, single silent retry on removed-account last_seq_map, last_end ----


async def test_sdk_negotiated_accounts_single_retry_without_last_end_and_session_info(
    tmp_path: Path,
) -> None:
    svc, handle, url, _clock = await _start_stack(tmp_path)
    resyncs: list[tuple[str, int, str]] = []
    store_path = (tmp_path / "s1.seq.json").as_posix()

    def _on_resync(acc: str, next_seq: int, reason: str) -> None:
        resyncs.append((acc, next_seq, reason))

    # Construct GatewayClient WITHOUT accounts (negotiated mode: accounts=None!)
    c = GatewayClient(
        url,
        "s1",
        SEC_S1,
        accounts=None,
        seq_store_path=store_path,
        handlers=ClientHandlers(on_resync=_on_resync),
        clock=_clock,
    )
    try:
        await c.start()
        await c.wait_ready(timeout=5.0)
        si1 = c.session_info
        assert si1 is not None
        assert si1.gateway_id == "gw-b6"
        assert si1.seq_epoch == svc.seq_epoch
        assert si1.accounts == ("acc_excl", "acc_shared")
        assert c.accounts == ("acc_excl", "acc_shared")
        assert c.last_end is None

        # Place an order on acc_shared so s1 gets a persisted cursor on acc_shared (and acc_excl via replay_done)
        assert (await c.confirm_takeover(session_id=si1.session_id, takeover_id="tk-n1")).accepted is True
        await c.place_order(
            account_id="acc_shared", biz=OrderBiz.BUY, symbol="600000.SH", qty=100,
            price_e4=100_000, takeover_id="tk-n1",
        )
        # Wait briefly for ack event to advance cursor on acc_shared
        for _ in range(50):
            if c.cursors.get("acc_shared", 0) >= 1:
                break
            await asyncio.sleep(0.02)
        assert c.cursors.get("acc_shared", 0) >= 1
        assert c.last_end is None

        # Remove acc_excl from s1's effective_rev (rev 2 has ONLY acc_shared) -> hub revokes current session,
        # SDK reconnects carrying last_seq_map containing removed acc_excl -> server rejects with
        # E_INVALID_PARAM{field:"last_seq_map"} -> SDK silently retries ONCE without cursors, NEVER overwriting
        # last_end with E_INVALID_PARAM, establishes with accounts=("acc_shared",), and fires on_resync!
        reg = svc.strategy_registry
        reg.save_config_revision(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ),
            expected_config_rev=1,
            request_id="cr-s1-r2",
            actor="op",
        )
        reg.publish_revision("s1", target_rev=2, actor="op")

        # Wait for bye:revoked backoff, advance FakeClock past 30s auth backoff, and let single internal retry finish
        for _ in range(100):
            if c.last_end is not None and c.last_end.reason == "bye:revoked":
                break
            await asyncio.sleep(0.01)
        _clock.advance(35.0)
        for _ in range(200):
            si2 = c.session_info
            if si2 is not None and si2.gen > si1.gen and si2.accounts == ("acc_shared",):
                break
            await asyncio.sleep(0.01)
        si2 = c.session_info
        assert si2 is not None and si2.accounts == ("acc_shared",)
        assert c.accounts == ("acc_shared",)
        # CRITICAL R7.4 B03 check: last_end MUST remain "bye:revoked", NEVER "auth_fail:E_INVALID_PARAM"!
        assert c.last_end is not None
        assert c.last_end.reason == "bye:revoked"
        assert c.last_end.code != E_INVALID_PARAM
        # Retained account acc_shared had a stored cursor -> on_resync was triggered!
        assert any(acc == "acc_shared" and reason == "server_resync" for acc, _seq, reason in resyncs)
    finally:
        await c.close()

    # Verify structured last_end on real auth failure (wrong secret -> auth_fail:E_AUTH_FAILED)
    handle.hub.fail_delay_range = (0.0, 0.0)
    c_bad = GatewayClient(url, "s1", "wrong_secret_0123456789_abcdef_0123456789", accounts=None, clock=_clock)
    try:
        await c_bad.start()
        for _ in range(100):
            handle.tick()
            if c_bad.last_end is not None:
                break
            await asyncio.sleep(0.01)
        assert c_bad.last_end is not None
        assert c_bad.last_end.category == "auth_fail"
        assert c_bad.last_end.code == "E_AUTH_FAILED"
    finally:
        await c_bad.close()
        await handle.stop()
        await svc.stop(0.2)


# ---- B6 R1 fix regression tests (B6-01, N1..N5) ----


