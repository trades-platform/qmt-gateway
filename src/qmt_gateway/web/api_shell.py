"""Shell API routes: /health, /agents, /accounts, /debts, /workbench/cleanup (§6.1)."""

from __future__ import annotations

from typing import Any, Literal

from fastapi import APIRouter
from starlette.requests import Request
from starlette.responses import Response

from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_AGENT_DEGRADED,
    E_AGENT_OFFLINE,
    E_BUSY,
    E_INVALID_PARAM,
    E_TIMEOUT,
    E_UNKNOWN_ACCOUNT,
)
from qmt_gateway.domain.enums import AccountReadiness, AccountType
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import AccountInfo, GatewayService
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
    ApiError,
    CleanupItem,
    CleanupReq,
    CleanupResp,
    DebtsResp,
    HealthView,
    QuoteFallbackView,
    debt_to_view,
    hb_to_view,
    mask_broker_account,
)

_DEBTS_CACHE_MAX_AGE_MS = 5000
_STALE_FALLBACK_CODES: frozenset[str] = frozenset(
    {
        E_AGENT_OFFLINE,
        E_AGENT_DEGRADED,
        E_ACCOUNT_NOT_READY,
        E_TIMEOUT,
        E_BUSY,
    }
)


def _unready_reason(acct: AccountInfo, agents_status: list[Any]) -> ApiError | None:
    agent_st = next((st for st in agents_status if st.agent_id == acct.agent_id), None)
    if agent_st is not None:
        if not agent_st.connected:
            return ApiError(code=E_AGENT_OFFLINE, msg=f"agent {acct.agent_id} is offline")
        if agent_st.degraded:
            return ApiError(code=E_AGENT_DEGRADED, msg=f"agent {acct.agent_id} is degraded")
    if acct.readiness is AccountReadiness.OFFLINE:
        return ApiError(code=E_AGENT_OFFLINE, msg=f"account {acct.account_id} is offline")
    if acct.readiness is AccountReadiness.DEGRADED:
        return ApiError(code=E_AGENT_DEGRADED, msg=f"account {acct.account_id} is degraded")
    if acct.readiness is not AccountReadiness.READY:
        return ApiError(
            code=E_ACCOUNT_NOT_READY,
            msg=f"account {acct.account_id} is not ready ({acct.readiness.value})",
        )
    return None


def build_shell_router(
    svc: GatewayService,
    pinger: AgentPinger,
    order_loops: OrderLoopManager,
    benches: BenchManager,
) -> APIRouter:
    router = APIRouter()

    async def get_health(_request: Request) -> Response:
        h = svc.health()
        fb = svc.quote_fallback_status()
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
            open_wb_probe_orders=svc.open_order_counts_by_strategy().get(WORKBENCH_STRATEGY_ID, 0),
            recent_alerts=recent,
            server_us=svc.now_us(),
            quote_fallback=QuoteFallbackView(
                mode=fb.mode,
                state=fb.state,
                trade_blocked=fb.trade_blocked,
                since_us=fb.since_us,
                source_health=fb.source_health,
            ),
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

    async def get_debts(request: Request) -> Response:
        account_id = request.query_params.get("account_id", "").strip()
        if not account_id:
            raise GatewayError(E_INVALID_PARAM, "account_id query parameter is required")
        refresh_raw = request.query_params.get("refresh", "0").strip()
        if refresh_raw not in ("0", "1"):
            raise GatewayError(E_INVALID_PARAM, f"invalid refresh flag: {refresh_raw!r} (expected 0 or 1)")
        force_refresh = refresh_raw == "1"

        acct = next((a for a in svc.accounts_overview(WORKBENCH_CALLER) if a.account_id == account_id), None)
        if acct is None:
            raise GatewayError(E_UNKNOWN_ACCOUNT, f"unknown account_id: {account_id}")

        mask = mask_broker_account(acct.broker_account_id)
        if acct.account_type is not AccountType.CREDIT:
            return json_response(
                DebtsResp(
                    account_id=acct.account_id,
                    account_type="STOCK",
                    broker_account_mask=mask,
                    status="NOT_CREDIT",
                    obs_us=None,
                    age_ms=None,
                    server_us=svc.now_us(),
                    stale_reason=None,
                    debts=[],
                ),
                status_code=200,
            )

        def _resp(
            status: Literal["OK", "STALE"],
            rows: list[Any],
            obs_us: int | None,
            stale_reason: ApiError | None,
        ) -> Response:
            now_us = svc.now_us()
            norm_obs = obs_us if obs_us is not None and obs_us > 0 else None
            age_ms = max(0, (now_us - norm_obs) // 1000) if norm_obs is not None else None
            return json_response(
                DebtsResp(
                    account_id=acct.account_id,
                    account_type="CREDIT",
                    broker_account_mask=mask,
                    status=status,
                    obs_us=norm_obs,
                    age_ms=age_ms,
                    server_us=now_us,
                    stale_reason=stale_reason,
                    debts=[debt_to_view(d) for d in rows],
                ),
                status_code=200,
            )

        def _stale_or_raise(reason: ApiError) -> Response:
            snap = svc.debts_snapshot(WORKBENCH_CALLER, acct.account_id)
            if snap is not None:
                rows, obs_us = snap
                return _resp("STALE", rows, obs_us, reason)
            raise GatewayError(reason.code, reason.msg, data=reason.data)

        # Pre-check account & agent readiness BEFORE both cache peek and forced/expired refresh (D1-1):
        # never fetch fresh debts (or return 200 OK/[]) while the agent is offline/degraded or account != READY.
        unready = _unready_reason(acct, svc.agents_status())
        if unready is not None:
            return _stale_or_raise(unready)

        if not force_refresh:
            cached = svc.peek_debts(WORKBENCH_CALLER, acct.account_id, _DEBTS_CACHE_MAX_AGE_MS)
            if cached is not None:
                snap = svc.debts_snapshot(WORKBENCH_CALLER, acct.account_id)
                rows, obs_us = snap if snap is not None else (cached, None)
                return _resp("OK", rows, obs_us, None)

        try:
            fresh_rows = await svc.get_debts(
                WORKBENCH_CALLER,
                acct.account_id,
                max_age_ms=-1 if force_refresh else _DEBTS_CACHE_MAX_AGE_MS,
            )
        except GatewayError as exc:
            if exc.code in _STALE_FALLBACK_CODES:
                return _stale_or_raise(ApiError(code=exc.code, msg=exc.msg, data=exc.data))
            raise

        # Re-check readiness after the await in case the agent/account degraded while the RPC was in flight.
        acct_after = next((a for a in svc.accounts_overview(WORKBENCH_CALLER) if a.account_id == account_id), acct)
        unready_after = _unready_reason(acct_after, svc.agents_status())
        snap = svc.debts_snapshot(WORKBENCH_CALLER, acct.account_id)
        rows, obs_us = snap if snap is not None else (fresh_rows, None)
        if unready_after is not None:
            return _resp("STALE", rows, obs_us, unready_after)
        return _resp("OK", rows, obs_us, None)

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
    router.add_api_route("/api/v1/debts", get_debts, methods=["GET"], response_model=None)
    router.add_api_route("/api/v1/workbench/cleanup", cleanup_wb_probe, methods=["POST"], response_model=None)
    return router
