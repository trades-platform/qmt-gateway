"""AccountCache single-flight refresh through the service facade (D16, tasks §12.7).

IDs: T-NB-SVC-09.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import MSG_REGISTER, MSG_REGISTER_ACK, MSG_RPC_RESP
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.protocol.codec import decode_envelope, decode_payload_dict
from qmt_gateway.service import GatewayService
from tests.helpers.scripted_agent import TOK_A, ScriptedAgent, reg_payload, wait_until

ACCOUNT = "htsc_stock_01"


def _cfg(db_path: Path) -> Any:
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  hb_interval_ms: 1000
  hb_timeout_ms: 5000
  auth_timeout_ms: 2000
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK_A}"}}
accounts:
  {ACCOUNT}: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01]
"""
    )


class _GatedPositionsAgent(ScriptedAgent):
    """Scripted Agent that holds ``query_positions`` replies while ``gated`` until ``release_positions()``."""

    def __init__(self, url: str) -> None:
        super().__init__(url)
        self.gated = False
        self.positions_reqs: list[int] = []
        self.held_ids: list[int] = []

    def on_frame(self, frame: bytes) -> None:
        env, c = decode_envelope(frame)
        if env.m == "query_positions" and env.id is not None:
            self.positions_reqs.append(env.id)
            if self.gated:
                self.rpc_reqs.append((env.id, env.m, decode_payload_dict(env.p, c)))
                self.held_ids.append(env.id)
                return
        super().on_frame(frame)

    def release_positions(self, positions: list[dict[str, Any]]) -> None:
        for rid in self.held_ids:
            self.send(t=MSG_RPC_RESP, id=rid, p={"positions": positions, "aseq_at": 0})
        self.held_ids.clear()


async def test_nb_svc_09_concurrent_position_refreshes_share_one_agent_request(tmp_path: Path) -> None:
    """T-NB-SVC-09: 8 concurrent get_positions(max_age_ms=0) trigger one Agent request; cancelling one caller
    neither cancels that request nor deprives the other callers of its result."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cfg(tmp_path / "svc09.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    cli = _GatedPositionsAgent(svc.bound_addresses[0])
    try:
        await cli.connect()
        cli.send(
            t=MSG_REGISTER,
            id=1,
            p=reg_payload("htsc-01", "htsc", TOK_A, [{"broker_account_id": "8880001", "account_type": "STOCK"}]),
        )
        await cli.recv_type(MSG_REGISTER_ACK, timeout=5.0)
        await wait_until(lambda: svc._app.agents.account_state(ACCOUNT) is AccountReadiness.READY)
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        ctx = CallerContext.internal("svc09")

        clock.advance_ms(5)  # the recovery snapshot is now older than max_age_ms=0
        cli.gated = True
        baseline = len(cli.positions_reqs)
        callers = [asyncio.create_task(svc.get_positions(ctx, ACCOUNT, max_age_ms=0)) for _ in range(8)]
        await wait_until(lambda: len(cli.held_ids) == 1)
        await asyncio.sleep(0.05)  # any extra (uncoalesced) request would have reached the Agent by now
        assert len(cli.positions_reqs) == baseline + 1

        callers[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await callers[0]
        await asyncio.sleep(0.01)
        shared = svc._app.cache._inflight[(ACCOUNT, "positions")]
        assert not shared.done() and link.rpc.inflight_count >= 1  # the Agent request is still in flight

        row = {
            "broker_account_id": "8880001",
            "exchange": "SH",
            "instrument": "600000",
            "symbol": "600000.SH",
            "volume": 300,
            "can_use_volume": 200,
        }
        cli.release_positions([row])
        results = await asyncio.wait_for(asyncio.gather(*callers[1:]), timeout=5.0)
        for res in results:
            assert [(p.symbol, p.total_qty, p.available_qty) for p in res] == [("600000.SH", 300, 200)]
        assert len({id(res) for res in results}) == 7  # each caller gets its own list
        assert len(cli.positions_reqs) == baseline + 1
        assert (ACCOUNT, "positions") not in svc._app.cache._inflight and not shared.cancelled()

        # The flight ends with the request: a later forced refresh issues a new Agent request
        cli.gated = False
        clock.advance_ms(5)
        again = await svc.get_positions(ctx, ACCOUNT, max_age_ms=0)
        assert again == [] and len(cli.positions_reqs) == baseline + 2
    finally:
        cli.close()
        await svc.stop()
