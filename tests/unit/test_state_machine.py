"""Unit & Hypothesis tests for pure order state machine & ObsKey precedence (T-OSM-01..11, 15..16)."""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st
import pytest

from qmt_gateway.domain.enums import (
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import ObsKey, Order
from qmt_gateway.domain.state_machine import (
    STATUS_MAP,
    BrokerOrderObs,
    BrokerTradeObs,
    apply_order_obs,
    apply_order_obs_ex,
    apply_trade,
)
from qmt_gateway.errors import TagConflict


def _order(
    *,
    state: OrderState = OrderState.SUBMITTING,
    source: StateSource = StateSource.GATEWAY,
    qty: int = 1000,
    biz: OrderBiz = OrderBiz.BUY,
    sysid: str | None = None,
    cancel_state: CancelState = CancelState.NONE,
    last_obs: ObsKey = ObsKey(0, 0, 0),
) -> Order:
    return Order(
        order_uid=1,
        strategy_id="s1",
        client_order_id="cid1",
        account_id="htsc_stock_01",
        account_type=AccountType.STOCK,
        trading_day="20261202",
        exchange="SH",
        symbol="600000.SH",
        biz=biz,
        risk_class=RiskClass.OPEN_LONG if qty > 0 else RiskClass.NON_TRADE,
        side=Side.BUY if qty > 0 else Side.NONE,
        price_type=PriceType.LIMIT,
        price_e4=100_000,
        protect_price_e4=None,
        qty=qty,
        amount_e4=None,
        op_type=23,
        order_type=1101,
        pr_type=11,
        ref_price_e4=100_000,
        notional_e4=100_000 * qty,
        broker_tag="Q11Y700001G",
        broker_order_id=sysid,
        state=state,
        state_source=source,
        broker_status=None,
        filled_qty=0,
        filled_amount_e4=0,
        avg_price_e4=None,
        status_filled_qty=0,
        status_filled_amount_e4=0,
        trade_qty_sum=0,
        trade_amount_sum_e4=0,
        cancel_state=cancel_state,
        reject_code=None,
        reject_msg=None,
        recon_flag=None,
        grace_enter_gen=None,
        grace_enter_aseq=None,
        grace_deadline_us=None,
        grace_misses=0,
        req_fingerprint="fp",
        agent_id="htsc-01",
        agent_instance_id="inst1",
        link_epoch=1,
        agent_req_id=1,
        last_obs_gen=last_obs.instance_gen,
        last_obs_aseq=last_obs.aseq,
        last_obs_qseq=last_obs.query_seq,
        ack_seq=1,
        tags=None,
        created_us=100,
        sent_us=100,
        dispatched_us=None,
        broker_ack_us=None,
        updated_us=100,
        terminal_us=None,
        version=0,
    )


def test_osm_01_table_driven_status_codes() -> None:
    for code, expected in STATUS_MAP.items():
        o = _order(state=OrderState.SUBMITTING)
        n = apply_order_obs(o, BrokerOrderObs(order_sys_id="S1", status=code), ObsKey(1, 1, 0), now_us=200)
        assert n is not None
        assert n.state is expected
        assert n.state_source is StateSource.BROKER

    # Unknown broker status code (e.g. 255) alerts without mutating state
    o = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, sysid="S1")
    n, alerts = apply_order_obs_ex(o, BrokerOrderObs(order_sys_id="S1", status=255), ObsKey(1, 2, 0))
    assert n is None and "UNKNOWN_BROKER_STATUS" in alerts


def test_osm_02_r1_trade_before_order_confirm() -> None:
    o = _order(state=OrderState.SUBMITTING, qty=1000)
    n1 = apply_trade(
        o, BrokerTradeObs(trade_id="T1", order_sys_id="S1", price_e4=100_000, volume=400, amount_e4=40_000_000)
    )
    assert n1.state is OrderState.PARTIALLY_FILLED and n1.filled_qty == 400 and n1.broker_order_id == "S1"

    # Subsequent status 50 (rank 3 < 4) does NOT regress state
    n2 = apply_order_obs(n1, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 5, 0))
    assert n2 is None or n2.state is OrderState.PARTIALLY_FILLED


def test_osm_04_r3_trade_during_cancel_pending() -> None:
    o = _order(
        state=OrderState.CANCEL_PENDING,
        source=StateSource.BROKER,
        sysid="S1",
        qty=1000,
        cancel_state=CancelState.ACCEPTED,
        last_obs=ObsKey(1, 5, 0),
    )
    n1 = apply_trade(
        o, BrokerTradeObs(trade_id="T1", order_sys_id="S1", price_e4=100_000, volume=300, amount_e4=30_000_000)
    )
    assert n1.state is OrderState.CANCEL_PENDING and n1.filled_qty == 300

    # Part-cancel (53) -> CANCELLED, cancel_state=DONE
    n2 = apply_order_obs(n1, BrokerOrderObs(order_sys_id="S1", status=53, traded_volume=300), ObsKey(1, 6, 0))
    assert n2 is not None and n2.state is OrderState.CANCELLED and n2.cancel_state is CancelState.DONE

    # Alternatively full fill -> FILLED, cancel_state=FAILED
    n3 = apply_trade(
        n1, BrokerTradeObs(trade_id="T2", order_sys_id="S1", price_e4=100_000, volume=700, amount_e4=70_000_000)
    )
    assert n3.state is OrderState.FILLED and n3.cancel_state is CancelState.FAILED


def test_osm_05_06_07_cancel_rejected_and_obs_key_ordering() -> None:
    # Enter CANCEL_PENDING at (1, 10, 0)
    o = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, sysid="S1", last_obs=ObsKey(1, 5, 0))
    cp = apply_order_obs(o, BrokerOrderObs(order_sys_id="S1", status=51), ObsKey(1, 10, 0))
    assert cp is not None and cp.state is OrderState.CANCEL_PENDING

    # Older 50 snapshot cannot exit CANCEL_PENDING
    stale = apply_order_obs(cp, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 9, 1))
    assert stale is None

    # Newer 50 callback exits CANCEL_PENDING -> ACCEPTED, cancel_state=FAILED, CANCEL_REJECTED alert
    back, alerts = apply_order_obs_ex(cp, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 12, 0))
    assert back is not None and back.state is OrderState.ACCEPTED and back.cancel_state is CancelState.FAILED
    assert "CANCEL_REJECTED" in alerts

    # Out-of-order older 51 query snapshot after FAILED must NOT revert to CANCEL_PENDING (T-OSM-06)
    old51 = apply_order_obs(back, BrokerOrderObs(order_sys_id="S1", status=51), ObsKey(1, 11, 1))
    assert old51 is None

    # T-OSM-07: lost cancel-rejected callback repaired by later query with larger query_seq at same aseq
    repaired = apply_order_obs(cp, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 10, 1))
    assert (
        repaired is not None and repaired.state is OrderState.ACCEPTED and repaired.cancel_state is CancelState.FAILED
    )


def test_osm_08_09_duplicates_partial_and_late_trades() -> None:
    o = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, sysid="S1", last_obs=ObsKey(1, 1, 0))
    # Duplicate 50 -> None (no event)
    assert apply_order_obs(o, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 2, 0)) is None

    # Terminal by BROKER: late trade still increments fill without changing state (R7)
    fin = apply_order_obs(o, BrokerOrderObs(order_sys_id="S1", status=54), ObsKey(1, 3, 0))
    assert fin is not None and fin.state is OrderState.CANCELLED
    after_late = apply_trade(
        fin, BrokerTradeObs(trade_id="T9", order_sys_id="S1", price_e4=100_000, volume=100, amount_e4=10_000_000)
    )
    assert after_late.state is OrderState.CANCELLED and after_late.filled_qty == 100


def test_osm_11_gateway_resurrection_and_broker_absorption() -> None:
    # GATEWAY REJECTED resurrected to ACCEPTED
    rej_gw = _order(state=OrderState.REJECTED, source=StateSource.GATEWAY)
    res1 = apply_order_obs(rej_gw, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 1, 0))
    assert res1 is not None and res1.state is OrderState.ACCEPTED and res1.recon_flag == "RESURRECTED"
    assert "ORDER_RESURRECTED" in res1.alerts

    # GATEWAY REJECTED resurrected directly to CANCEL_PENDING
    res2 = apply_order_obs(rej_gw, BrokerOrderObs(order_sys_id="S2", status=51), ObsKey(1, 1, 0))
    assert res2 is not None and res2.state is OrderState.CANCEL_PENDING and res2.recon_flag == "RESURRECTED"

    # BROKER terminal absorbs all other statuses and flags conflict on different terminal
    rej_bk = _order(state=OrderState.REJECTED, source=StateSource.BROKER, sysid="S3")
    res3, alerts = apply_order_obs_ex(rej_bk, BrokerOrderObs(order_sys_id="S3", status=56), ObsKey(1, 2, 0))
    assert res3 is None and "STATE_CONFLICT" in alerts

    # Different sysid raises TagConflict
    with pytest.raises(TagConflict):
        apply_order_obs(rej_bk, BrokerOrderObs(order_sys_id="S999", status=50), ObsKey(1, 3, 0))


def test_osm_15_16_traded_amount_fallback_and_qty_zero_guard() -> None:
    o = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, sysid="S1")
    # traded_amount=0 -> fallback traded_price * traded_volume
    n1 = apply_order_obs(
        o,
        BrokerOrderObs(order_sys_id="S1", status=55, traded_volume=200, traded_price_e4=105_000, traded_amount_e4=0),
        ObsKey(1, 2, 0),
    )
    assert n1 is not None and n1.filled_amount_e4 == 21_000_000

    # Same volume with previously 0 amount gets monotonically filled
    n0 = apply_order_obs(
        o,
        BrokerOrderObs(order_sys_id="S1", status=55, traded_volume=200, traded_price_e4=None, traded_amount_e4=0),
        ObsKey(1, 2, 0),
    )
    assert n0 is not None and n0.filled_amount_e4 == 0
    n0_fix = apply_order_obs(
        n0,
        BrokerOrderObs(
            order_sys_id="S1", status=55, traded_volume=200, traded_price_e4=105_000, traded_amount_e4=21_000_000
        ),
        ObsKey(1, 3, 0),
    )
    assert n0_fix is not None and n0_fix.filled_amount_e4 == 21_000_000

    # Non-trade qty=0 order not promoted to FILLED by apply_trade (T-OSM-16)
    repay = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, qty=0, biz=OrderBiz.DIRECT_REPAY)
    after = apply_trade(repay, BrokerTradeObs(trade_id="T0", order_sys_id="S1", price_e4=0, volume=0, amount_e4=0))
    assert after.state is not OrderState.FILLED


@settings(max_examples=80, deadline=None)
@given(perm=st.permutations([0, 1, 2, 3, 4]))
def test_osm_10_hypothesis_order_obs_convergence(perm: list[int]) -> None:
    # A valid chronological history with cancel-reject cycle ending in FILLED:
    timeline = [
        (BrokerOrderObs(order_sys_id="S1", status=48), ObsKey(1, 1, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 2, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=51), ObsKey(1, 3, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=55, traded_volume=400, traded_price_e4=100_000), ObsKey(1, 4, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=56, traded_volume=1000, traded_price_e4=100_000), ObsKey(1, 5, 0)),
    ]
    cur = _order(state=OrderState.REJECTED, source=StateSource.GATEWAY)  # tests resurrection too
    for idx in perm:
        obs_b, key = timeline[idx]
        nxt = apply_order_obs(cur, obs_b, key)
        if nxt is not None:
            cur = nxt
        # Duplicate delivery is idempotent
        dup = apply_order_obs(cur, obs_b, key)
        assert dup is None
    assert cur.state is OrderState.FILLED
    assert cur.filled_qty == 1000
    assert cur.filled_amount_e4 == 100_000_000
    assert cur.broker_order_id == "S1"


@settings(max_examples=80, deadline=None)
@given(perm=st.permutations([0, 1, 2, 3, 4]))
def test_osm_10_hypothesis_non_terminal_cancel_reject_and_query_interleave(perm: list[int]) -> None:
    """Opus P1-7: non-terminal endpoint with cancel-reject cycle & interleaved query obs (qseq > 0)."""
    timeline = [
        (BrokerOrderObs(order_sys_id="S1", status=48), ObsKey(1, 1, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 2, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=51), ObsKey(1, 3, 0)),
        (BrokerOrderObs(order_sys_id="S1", status=55, traded_volume=300, traded_price_e4=100_000), ObsKey(1, 3, 1)),
        (BrokerOrderObs(order_sys_id="S1", status=55, traded_volume=300, traded_price_e4=100_000), ObsKey(1, 4, 0)),
    ]
    cur = _order(state=OrderState.SUBMITTING, source=StateSource.GATEWAY, qty=1000)
    for idx in perm:
        obs_b, key = timeline[idx]
        nxt = apply_order_obs(cur, obs_b, key, now_us=1000 + idx)
        if nxt is not None:
            cur = nxt
    assert cur.state is OrderState.PARTIALLY_FILLED
    assert cur.filled_qty == 300
    assert cur.broker_order_id == "S1"


def test_opus_p1_3_eod_expired_gateway_resurrection_rules() -> None:
    """PM ruling (Opus P1-3): EOD EXPIRED/GATEWAY ignores non-terminal broker obs without new fills,
    but updates/resurrects on true terminal (53/54/56/57) or traded_volume > o.filled_qty."""
    from qmt_gateway.constants import E_EOD_EXPIRED, E_RECON_NOT_FOUND_EOD

    for rej_code in (E_EOD_EXPIRED, E_RECON_NOT_FOUND_EOD):
        base = _order(state=OrderState.EXPIRED, source=StateSource.GATEWAY, qty=1000, sysid="S1")
        base.reject_code = rej_code
        base.filled_qty = 200
        base.status_filled_qty = 200
        base.trade_qty_sum = 200

        # Non-terminal broker statuses 48..55 with traded_volume <= filled_qty MUST be ignored
        for non_term_st in (48, 49, 50, 51, 52, 55):
            n, alerts = apply_order_obs_ex(
                base,
                BrokerOrderObs(order_sys_id="S1", status=non_term_st, traded_volume=200),
                ObsKey(2, 1, 1),
                now_us=500,
            )
            assert n is None, f"status {non_term_st} must not resurrect EOD EXPIRED order"
            assert "ORDER_RESURRECTED" not in alerts

        # Non-terminal with traded_volume > filled_qty (new fill fact) MUST resurrect!
        n_fill, alerts_fill = apply_order_obs_ex(
            base,
            BrokerOrderObs(order_sys_id="S1", status=55, traded_volume=400, traded_price_e4=100_000),
            ObsKey(2, 1, 1),
            now_us=500,
        )
        assert n_fill is not None
        assert n_fill.state is OrderState.PARTIALLY_FILLED
        assert n_fill.filled_qty == 400
        assert "ORDER_RESURRECTED" in alerts_fill

        # True terminal statuses (53/54/56/57) MUST update/resurrect!
        for term_st, exp_state in (
            (53, OrderState.CANCELLED),
            (54, OrderState.CANCELLED),
            (56, OrderState.FILLED),
            (57, OrderState.REJECTED),
        ):
            n_term, alerts_term = apply_order_obs_ex(
                base,
                BrokerOrderObs(order_sys_id="S1", status=term_st, traded_volume=200),
                ObsKey(2, 2, 0),
                now_us=600,
            )
            assert n_term is not None and n_term.state is exp_state
            assert n_term.state_source is StateSource.BROKER
            assert "ORDER_RESURRECTED" in alerts_term


def test_opus_p1_2_and_p2_13_grace_hit_suspect_clear_and_cancel_state_norm() -> None:
    # GRACE order receiving status 48 + sysid="0" clears GRACE cleanly
    o = _order(state=OrderState.SUBMITTED, source=StateSource.GATEWAY)
    o.recon_flag = "GRACE"
    o.grace_misses = 2
    n, _alerts = apply_order_obs_ex(o, BrokerOrderObs(order_sys_id="0", status=48), ObsKey(1, 5, 1), now_us=300)
    assert n is not None
    assert n.recon_flag is None and n.grace_misses == 0 and n.state is OrderState.SUBMITTED

    # SUSPECT cleared on broker confirmation
    o2 = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, sysid="S1")
    o2.recon_flag = "SUSPECT"
    n2, _ = apply_order_obs_ex(o2, BrokerOrderObs(order_sys_id="S1", status=50), ObsKey(1, 6, 1), now_us=400)
    assert n2 is not None and n2.recon_flag is None

    # CANCELLED after prior cancel_state=FAILED normalizes cancel_state to DONE (Opus P2-13)
    o3 = _order(state=OrderState.ACCEPTED, source=StateSource.BROKER, sysid="S1", cancel_state=CancelState.FAILED)
    n3 = apply_order_obs(o3, BrokerOrderObs(order_sys_id="S1", status=54), ObsKey(1, 7, 0), now_us=500)
    assert n3 is not None and n3.state is OrderState.CANCELLED and n3.cancel_state is CancelState.DONE
