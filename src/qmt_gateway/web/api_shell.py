"""Shell API routes: /health, /agents, /accounts, /workbench/cleanup (§6.1)."""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.domain.enums import AccountType
from qmt_gateway.service import GatewayService
from qmt_gateway.web.bench import BenchManager
from qmt_gateway.web.jsonio import json_response, read_body
from qmt_gateway.web.order_loop import OrderLoopManager
from qmt_gateway.web.pinger import AgentPinger
from qmt_gateway.web.views import (
    WORKBENCH_CALLER,
    WORKBENCH_STRATEGY_ID,
    AccountsResp,
    AccountView,
    AgentsResp,
    AgentView,
    AlertView,
    CleanupItem,
    CleanupReq,
    CleanupResp,
    HealthView,
    hb_to_view,
    mask_broker_account,
)


def build_shell_router(
    svc: GatewayService,
    pinger: AgentPinger,
    order_loops: OrderLoopManager,
    benches: BenchManager,
) -> APIRouter:
    router = APIRouter()

    async def get_health(_request: Request) -> Response:
        h = svc.health()
        recent = [
            AlertView(ts_us=a.ts_us, code=a.code, level=a.level, msg=a.msg, data=a.data)
            for a in reversed(h.recent_alerts[-20:])
        ]
        view = HealthView(
            ok=h.ok,
            safe_mode=h.safe_mode,
            safe_mode_reason=h.safe_mode_reason,
            node_id=h.node_id,
            db_uuid=h.db_uuid,
            bound_addresses=list(h.bound_addresses),
            agents_connected=h.agents_connected,
            agents_total=h.agents_total,
            unknown_orders=h.unknown_orders,
            recent_alerts=recent,
            server_us=svc.now_us(),
        )
        return json_response(view, status_code=200)

    async def get_agents(_request: Request) -> Response:
        now_us = svc.now_us()
        views: list[AgentView] = []
        for st in svc.agents_status():
            status_lit: Literal["ONLINE", "DEGRADED", "OFFLINE"]
            if not st.connected:
                status_lit = "OFFLINE"
            elif st.degraded:
                status_lit = "DEGRADED"
            else:
                status_lit = "ONLINE"

            hb_view = hb_to_view(st.last_hb, st.last_hb_us)
            hb_age_ms = max(0, (now_us - st.last_hb_us) // 1000) if st.last_hb_us is not None else None
            dispatch_mode = st.last_hb.mode if st.last_hb is not None else None

            busy: Literal["BENCH", "ORDER_LOOP"] | None = None
            if benches.is_agent_running(st.agent_id):
                busy = "BENCH"
            elif order_loops.is_agent_busy(st.agent_id):
                busy = "ORDER_LOOP"

            views.append(
                AgentView(
                    agent_id=st.agent_id,
                    provider=st.provider,
                    connected=st.connected,
                    status=status_lit,
                    transport=st.transport,
                    dispatch_mode=dispatch_mode,
                    instance_id=st.instance_id,
                    link_epoch=st.link_epoch,
                    instance_gen=st.instance_gen,
                    codec=st.codec,
                    remote_ip=st.remote_ip,
                    accounts=dict(st.accounts),
                    hb=hb_view,
                    hb_age_ms=hb_age_ms,
                    ping=pinger.get(st.agent_id),
                    busy=busy,
                )
            )
        return json_response(AgentsResp(agents=views), status_code=200)

    async def get_accounts(_request: Request) -> Response:
        views: list[AccountView] = []
        for acct in svc.accounts_overview(WORKBENCH_CALLER):
            atype: Literal["STOCK", "CREDIT"] = "CREDIT" if acct.account_type is AccountType.CREDIT else "STOCK"
            views.append(
                AccountView(
                    account_id=acct.account_id,
                    agent_id=acct.agent_id,
                    provider=acct.provider,
                    account_type=atype,
                    broker_account_mask=mask_broker_account(acct.broker_account_id),
                    readiness=acct.readiness.value,
                )
            )
        return json_response(AccountsResp(accounts=views), status_code=200)

    async def cleanup_wb_probe(request: Request) -> Response:
        req = await read_body(request, CleanupReq, allow_empty=True)
        res = await svc.cancel_all(
            WORKBENCH_CALLER,
            account_id=req.account_id,
            strategy_id=WORKBENCH_STRATEGY_ID,
        )
        items = [
            CleanupItem(
                order_uid=c.order.order_uid,
                account_id=c.order.account_id,
                cancel_state=c.cancel_state.value,
            )
            for c in res.cancelled
        ]
        return json_response(
            CleanupResp(strategy_id=WORKBENCH_STRATEGY_ID, cancelled=items, skipped=res.skipped),
            status_code=200,
        )

    router.add_api_route("/api/v1/health", get_health, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/agents", get_agents, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/accounts", get_accounts, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/workbench/cleanup", cleanup_wb_probe, methods=["POST"], response_model=None)
    return router
