"""Northbound-facing GatewayService facade smoke test (T-NB-SVC-10).

The northbound layer may only use public ``GatewayService`` methods (design D1); this exercises every facade method
added for it against a real service with a scripted Agent.
"""

from __future__ import annotations

from pathlib import Path
import sqlite3

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_FORBIDDEN
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import DisconnectCancelReport
from tests.component.test_nb_events_core import _RecSub
from tests.component.test_nb_svc_oms import CREDIT, SEED, STOCK, _accepted, _cmd, _sctx, _start, _submitted
from tests.helpers.scripted_agent import connect_ready_agent


async def test_nb_svc_10_northbound_facade_smoke(tmp_path: Path) -> None:
    """T-NB-SVC-10: each northbound facade method works end to end; ``clock`` is the service clock (read-only)."""
    clock = FakeClock()
    db_path = tmp_path / "svc10.db"
    svc = await _start(db_path, clock)
    cli = await connect_ready_agent(svc)
    try:
        assert svc.clock is clock
        assert svc.clock.now_us() == clock.now_us()
        with pytest.raises(AttributeError):
            svc.clock = FakeClock()  # type: ignore[misc]

        epoch = svc.seq_epoch
        with sqlite3.connect(db_path) as conn:
            row = conn.execute("SELECT value FROM meta WHERE key = 'db_uuid'").fetchone()
        assert isinstance(epoch, str) and epoch and row is not None and row[0] == epoch

        alpha = _sctx("alpha", [STOCK])
        accepted = await _accepted(svc, alpha, _cmd("alpha", "a1"), sysid="S1")
        submitted = await _submitted(svc, alpha, _cmd("alpha", "a2"))
        await _accepted(svc, SEED, _cmd("beta", "b1"), sysid="SB")

        cur = svc.event_cursor(STOCK)
        assert cur.head > 0 and cur.retention_low == 1
        alpha_head = svc.owner_head(STOCK, "alpha")
        assert 0 < alpha_head < cur.head == svc.owner_head(STOCK, "beta")
        assert svc.owner_head(STOCK, "nobody") == 0
        assert tuple(svc.event_cursor(CREDIT)) == (0, 1)

        sub = _RecSub(alpha, name="svc10")
        with pytest.raises(GatewayError) as ei:
            svc.attach_event_subscriber_sync(alpha, _RecSub(alpha, name="denied"), CREDIT, 0)
        assert ei.value.code == E_FORBIDDEN
        assert svc.attach_event_subscriber_sync(alpha, sub, STOCK, 0) == "replaying"
        assert await svc.continue_event_replay(sub, STOCK) == "live"
        replayed = sub.evs(STOCK)
        assert replayed and replayed[-1] == alpha_head and replayed == sorted(replayed)
        assert ("replay_done", STOCK, cur.head) in sub.items

        third = await _submitted(svc, alpha, _cmd("alpha", "a3"))
        assert sub.evs(STOCK)[-1] == svc.owner_head(STOCK, "alpha") > alpha_head
        svc.detach_event_subscriber(sub)
        assert sub.detached == ["closed"]
        delivered = len(sub.items)
        await _submitted(svc, alpha, _cmd("alpha", "a4"))
        assert len(sub.items) == delivered

        assert svc.open_order_counts_by_strategy() == {"alpha": 4, "beta": 1}
        report = svc.cancel_orders_on_disconnect("alpha", [STOCK])
        assert isinstance(report, DisconnectCancelReport) and report.strategy_id == "alpha"
        outcomes = {i.order_uid: i.outcome for i in report.items}
        assert outcomes[accepted] == "sent"
        assert outcomes[submitted] == outcomes[third] == "deferred"
        assert report.data()["sent"] == 1 and report.data()["skipped"] == {}

        svc.emit_alert("NB_FACADE_SMOKE", msg="facade smoke", data={"strategy_id": "alpha"})
        alert = svc.health().recent_alerts[-1]
        assert (alert.code, alert.level, alert.msg, alert.data) == (
            "NB_FACADE_SMOKE",
            "WARNING",
            "facade smoke",
            {"strategy_id": "alpha"},
        )

        res = await svc.subscribe_quotes(alpha, ["600000.SH"], rollback_failed=True)
        assert res.subscribed == ["600000.SH"]
        assert svc.release_quote_caller(alpha) == ["600000.SH"]
        assert svc.release_quote_caller(alpha) == []
    finally:
        cli.close()
        await svc.stop()
