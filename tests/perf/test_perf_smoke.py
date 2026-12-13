"""Performance & scaling verification tests (T-SCH-04, T-REC-16, T-PERF-01..05)."""

from __future__ import annotations

from pathlib import Path
import time

import pytest

from qmt_agent.config import AgentConfig
from qmt_agent.normalize import normalize_order
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.core.agent_manager import AgentLink
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.protocol.rpc import RpcChannel
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.sched import DualPriorityScheduler
from qmt_gateway.transport.spi import PeerSession, Prio, SessionStats


@pytest.mark.perf
def test_sch_04_scheduler_5000_keys_linear_scaling() -> None:
    sched = DualPriorityScheduler(hi_max_bytes=1 << 24, lo_max_keys=10_000, wake=lambda: None)
    keys = [f"S{i:05d}" for i in range(5000)]
    payload = b'{"q":1}'

    t0 = time.perf_counter()
    for _ in range(20):
        for k in keys:
            sched.push_lo(k, payload)
    while sched.pop_lo() is not None:
        pass
    dt_small = time.perf_counter() - t0

    t1 = time.perf_counter()
    for _ in range(40):
        for k in keys:
            sched.push_lo(k, payload)
    while sched.pop_lo() is not None:
        pass
    dt_double = time.perf_counter() - t1

    # Linear O(1) push/pop: doubling work must scale well under 4x
    assert dt_double < max(0.5, dt_small * 4.0)


@pytest.mark.perf
def test_perf_04_agent_normalize_callback_latency() -> None:
    cfg = AgentConfig(
        {
            "agent_id": "perf-01",
            "provider": "htsc",
            "gateway_url": "tcp://127.0.0.1:7101",
            "auth_token": "perf_test_token_must_be_at_least_32_characters",
            "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
        }
    )

    class _Obj:
        m_strAccountID = "8880001"
        m_nAccountType = 2
        m_strOrderSysID = "100001"
        m_strExchangeID = "SH"
        m_strInstrumentID = "600000"
        m_nOrderStatus = 50
        m_dLimitPrice = 10.23
        m_nVolumeTotalOriginal = 100
        m_nVolumeTraded = 0
        m_nVolumeTotal = 100
        m_dTradedPrice = 0.0
        m_dTradeAmount = 0.0
        m_nOpType = 23
        m_strOptName = "证券买入"
        m_strRemark = "Q11Y700001G"
        m_strInsertDate = "20261202"
        m_strInsertTime = "093000"

    obj = _Obj()
    n = 2000
    t0 = time.perf_counter()
    for _ in range(n):
        normalize_order(obj, config=cfg)
    avg_us = ((time.perf_counter() - t0) / n) * 1_000_000
    assert avg_us < 100.0, f"normalize_order avg_us={avg_us:.1f}us exceeded budget"


@pytest.mark.perf
async def test_rec_16_and_perf_02_incremental_short_circuit_and_place_throughput(tmp_path: Path) -> None:
    clock = FakeClock()
    cfg = load_config_text(
        f"""
node_id: "1"
database:
  path: "{(tmp_path / "perf.db").as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
agents:
  htsc-01: {{provider: htsc, auth_token: "perf_gateway_token_must_be_at_least_32_chars"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
risk:
  global: {{orders_per_sec: 50000, burst: 50000, blacklist: []}}
  accounts:
    htsc_stock_01: {{orders_per_sec: 50000, burst: 50000, max_open_orders: 50000, require_position_snapshot: false}}
quotes:
  source_agents: [htsc-01]
"""
    )
    svc = await GatewayService.start(cfg, clock=clock)
    app = svc._app
    ctx = CallerContext.internal("perf")

    class _FastSess(PeerSession):
        peer_id = "pf"
        remote_ip = "127.0.0.1"
        transport_name = "tcp"
        closed = False

        def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            return True

        def drop_lo(self, keys: object) -> int:
            return 0

        def pause_reading(self) -> None:
            pass

        def resume_reading(self) -> None:
            pass

        def set_max_frame_bytes(self, n: int) -> None:
            pass

        def close(self, reason: str) -> None:
            self.closed = True

        def hi_backlog_bytes(self) -> int:
            return 0

        async def wait_hi_below(self, nbytes: int) -> None:
            pass

        def stats(self) -> SessionStats:
            return SessionStats("pf", "127.0.0.1", "tcp", 0, 0, 0, 0, 0, 0, 0, 0)

    try:
        fs = _FastSess()
        rpc = RpcChannel(fs, link_epoch=1, max_inflight=50_000, clock=clock)
        link = AgentLink(
            agent_id="htsc-01",
            provider="htsc",
            instance_id="i1",
            session_id="s1",
            link_epoch=1,
            instance_gen=1,
            codec="json",
            session=fs,
            rpc=rpc,
            ingest_last=0,
            active_quote_subs=set(),
            whole_quote_active=False,
            retx_overflow=False,
            last_rx_mono=clock.mono(),
            last_hb_sent_mono=clock.mono(),
        )
        app.agents._links["htsc-01"] = link
        app.agents.set_account_state("htsc_stock_01", AccountReadiness.READY)

        # T-PERF-02: SQLite WAL place_order throughput check (200 sequential orders in 5 timed batches of 40).
        # Drop only the single slowest batch so one shared-runner stall (CPU steal, WAL checkpoint fsync) does not
        # fail CI, while sustained or late per-order slowdowns across the remaining 160 orders still fail the floor.
        durations: list[float] = []
        for batch in range(5):
            t0 = time.perf_counter()
            for i in range(batch * 40, (batch + 1) * 40):
                await svc.place_order(
                    ctx,
                    PlaceOrderCmd("p", f"c-{i}", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
                )
            durations.append(time.perf_counter() - t0)
        total_elapsed = sum(durations)
        trimmed_elapsed = total_elapsed - max(durations)
        trimmed_rate = 160.0 / max(1e-6, trimmed_elapsed)
        agg_rate = 200.0 / max(1e-6, total_elapsed)
        batch_ms = ", ".join(f"{d * 1000:.1f}ms" for d in durations)
        assert trimmed_rate > 500.0, (
            f"place_order throughput unexpectedly slow: trimmed={trimmed_rate:.0f}/s "
            f"(160 orders dropping slowest batch), aggregate={agg_rate:.0f}/s (200 orders), batches=[{batch_ms}]"
        )

        # T-REC-16: 10,000-order periodic recon with incremental short-circuit skips unchanged orders in O(1)
        ten_k = [
            {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "order_sys_id": f"SYS{i}",
                "exchange": "SH",
                "instrument": "600000",
                "symbol": "600000.SH",
                "status": 50,
                "price": 10.0,
                "volume": 100,
                "traded_volume": 0,
                "insert_date": clock.trading_day(),
            }
            for i in range(10_000)
        ]
        # Pre-seed digests as if prior periodic recon already saw all 10,000 orders
        from qmt_gateway.core.oms import broker_order_digest

        for raw in ten_k:
            dto = BrokerOrderDTO(**raw)  # type: ignore[arg-type]
            app.oms.order_digests[("htsc_stock_01", clock.trading_day(), "SH", str(raw["order_sys_id"]))] = (
                broker_order_digest(dto)
            )
        # Mutate just 3 orders
        ten_k[0]["status"] = 56
        ten_k[1]["status"] = 56
        ten_k[2]["status"] = 56

        async def _fake_call(
            method: str, params: dict[str, object], *, timeout_s: float = 5.0, deliver_late: bool = False
        ) -> dict[str, object]:
            if method == "query_orders":
                return {"orders": ten_k, "count": len(ten_k), "total_seen": len(ten_k), "aseq_at": 100}
            if method == "query_trades":
                return {"trades": [], "count": 0, "total_seen": 0, "aseq_at": 100}
            if method == "sys.dispatch_status":
                return {"instance_id": "i1", "evicted": 0, "boot_us": 1, "entries": {}}
            if method == "query_account":
                return {"account": {"broker_account_id": "8880001", "account_type": "STOCK"}}
            if method == "query_positions":
                return {"positions": []}
            return {}

        rpc.call = _fake_call  # type: ignore[method-assign]
        t_rec = time.perf_counter()
        res = await svc.reconcile(ctx, "htsc_stock_01")
        rec_ms = (time.perf_counter() - t_rec) * 1000.0
        assert res.total_orders_seen == 10_000
        assert res.changed_orders == 3
        assert rec_ms < 2000.0
    finally:
        await svc.stop()
