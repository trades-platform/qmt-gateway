"""Workbench order loop hardening (Issue #4 P2): exact tag-row pick, risk-reject tags, cancel FAILED fast-fail."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

pytestmark = [pytest.mark.web]
pytest.importorskip("fastapi")

from qmt_gateway.constants import E_QMT_REJECTED  # noqa: E402
from qmt_gateway.domain.enums import (  # noqa: E402
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import OrderSnapshot  # noqa: E402
from qmt_gateway.web.order_loop import (  # noqa: E402
    STAGE_ORDER,
    OrderLoopManager,
    _LoopRun,
    _pick_order_row,
    _StageState,
)

TAG = "Q11YE00002A"


def _snap(**kw: object) -> OrderSnapshot:
    base: dict[str, object] = dict(
        order_uid=2,
        version=3,
        strategy_id="wb",
        client_order_id="cid-2",
        account_id="htsc_stock_01",
        account_type=AccountType.STOCK,
        symbol="600000.SH",
        exchange="SH",
        biz=OrderBiz.BUY,
        risk_class=RiskClass.OPEN_LONG,
        side=Side.BUY,
        price_type=PriceType.LIMIT,
        price_e4=97000,
        qty=100,
        state=OrderState.ACCEPTED,
        state_source=StateSource.BROKER,
        cancel_state=CancelState.NONE,
        filled_qty=0,
        filled_amount_e4=0,
        broker_tag=TAG,
        broker_order_id="136482",
        created_us=1,
        updated_us=2,
    )
    base.update(kw)
    return OrderSnapshot(**base)  # type: ignore[arg-type]


def _run(tag: str = TAG, *, dispatched: bool = True, order: OrderSnapshot | None = None) -> _LoopRun:
    return _LoopRun(
        run_id=f"r-{tag}",
        state="RUNNING",
        account_id="htsc_stock_01",
        agent_id="htsc-01",
        symbol="600000.SH",
        biz="BUY",
        qty=100,
        price_e4=97000,
        auto_cancel=True,
        cancel_delay_ms=0,
        t0_us=1,
        ended_us=None,
        order_uid=2,
        client_order_id="cid-2",
        broker_tag=tag,
        stages={s: _StageState(stage=s) for s in STAGE_ORDER},
        tag_check=None,
        order=order or _snap(broker_tag=tag),
        error=None,
        dispatched=dispatched,
    )


def test_pick_order_row_matches_tag_then_exact_sysid_and_exchange() -> None:
    run = _run()
    sz_same_sysid = {"remark": "OTHER", "order_sys_id": "136482", "exchange": "SZ"}
    sh_tagged = {"remark": TAG.lower(), "order_sys_id": "136482", "exchange": "SH"}
    assert _pick_order_row([sz_same_sysid, sh_tagged], run) is sh_tagged
    # sysid fallback never crosses markets (SH/SZ sysid spaces are independent)
    sh_untagged = {"remark": None, "order_sys_id": "136482", "exchange": "SH"}
    assert _pick_order_row([sz_same_sysid, sh_untagged], run) is sh_untagged
    assert _pick_order_row([sz_same_sysid], run) is None
    assert _pick_order_row([{"remark": "X", "order_sys_id": "999", "exchange": "SH"}], run) is None
    assert _pick_order_row(None, run) is None


def test_recent_tags_skip_synchronous_risk_rejects() -> None:
    mgr = OrderLoopManager(SimpleNamespace(), is_agent_benching=lambda _aid: False)  # type: ignore[arg-type]
    for r in (_run("Q11YE00001C", dispatched=False), _run(TAG)):
        mgr._store_run(r)
    assert mgr.recent_tags_for_agent("htsc-01") == [TAG]


def test_cancel_failed_snapshot_fails_fast_only_after_our_cancel() -> None:
    mgr = OrderLoopManager(SimpleNamespace(), is_agent_benching=lambda _aid: False)  # type: ignore[arg-type]
    run = _run()
    for s in ("PERSISTED", "SUBMITTED", "ACCEPTED", "TAG_VERIFIED"):
        run.mark_done(s, 10)
    failed = _snap(cancel_state=CancelState.FAILED)
    assert mgr._apply_snapshot(run, failed, 20) == "CONTINUE"
    run.mark_done("CANCEL_SENT", 30)
    assert mgr._apply_snapshot(run, _snap(cancel_state=CancelState.SENT), 35) == "CONTINUE"
    assert mgr._apply_snapshot(run, failed, 40) == "STOP_FAILED"
    assert run.stages["CANCELLED"].status == "FAILED"
    assert run.error is not None and run.error.code == E_QMT_REJECTED
