"""Northbound RPC method catalog (design D16/D17, doc §20.9).

Static, canonical table of the 32 northbound methods: params/result DTOs, permission class, priority lane, whether
the call may reach an Agent, the southbound concurrency class and whether the method has side effects. Below the
table, :class:`NbRpcDispatcher` (admission → permission → strict decode → cross-field checks → account scope →
handler in a hub-owned task → encode) consults only this table and an explicit per-method handler map (no
reflection, operations methods are simply absent), so the wire catalog, the golden vectors and the schema stay in
lock-step.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import re
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, TypeVar

import msgspec

from qmt_gateway.constants import (
    E_BUSY,
    E_FORBIDDEN,
    E_INTERNAL,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_NOT_FOUND,
    E_ORDER_NOT_FOUND,
    E_PAYLOAD_TOO_LARGE,
    MSG_RPC_RESP,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.oms import OrderQuery, TradeQuery
from qmt_gateway.core.quotes import MarketDataQuery
from qmt_gateway.service import TakeoverConfirmRequest, UnresolvedIntentItem
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.domain.discovery import mask_broker_account
from qmt_gateway.domain.enums import AccountReadiness, AccountType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import CreditAsset, DownloadJob
from qmt_gateway.domain.symbols import normalize_symbol
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.errors import body_from_exception, error_body
from qmt_gateway.northbound.limits import SouthboundGate
from qmt_gateway.protocol.codec import CODEC_JSON
from qmt_gateway.protocol.envelope import Envelope, ErrorBody

if TYPE_CHECKING:
    from qmt_gateway.northbound.hub import NorthboundHub
    from qmt_gateway.northbound.session import NbSession

MethodCategory = Literal["trade", "read", "quote", "download", "catalog", "any"]
AgentUse = Literal["never", "always", "fallback"]
SouthboundClass = Literal["light", "heavy"]


@dataclass(frozen=True, slots=True)
class NbMethodSpec:
    """One row of the D17 table.

    * ``category``: ``trade`` requires ``can_trade``; ``download`` requires ``allow_download``; ``read``/``quote``
      only need an authenticated session whose account scope covers the request; ``any`` is session-level.
    * ``priority``: served on the priority lane (``max_inflight_priority_rpcs``/``priority_rate_per_s``).
    * ``agent``: may reach an Agent (``fallback`` = only when ``fallback=true``).
    * ``southbound``: D16 global semaphore class while an Agent request is outstanding (cache hits do not hold one).
    * ``side_effect``: never answered with ``E_PAYLOAD_TOO_LARGE``; read-only methods are, when the encoded result
      exceeds the client's ``hello.max_frame_bytes``.
    """

    name: str
    params: type[msgspec.Struct]
    result: type[msgspec.Struct]
    facade: str
    category: MethodCategory
    priority: bool = False
    agent: AgentUse = "never"
    southbound: SouthboundClass | None = None
    side_effect: bool = False


_SPECS: tuple[NbMethodSpec, ...] = (
    NbMethodSpec("place_order", w.PlaceOrderParams, w.PlaceOrderResultDTO, "place_order", "trade", side_effect=True),
    NbMethodSpec(
        "cancel_order",
        w.CancelOrderParams,
        w.CancelOrderResultDTO,
        "cancel_order",
        "trade",
        priority=True,
        side_effect=True,
    ),
    NbMethodSpec(
        "cancel_all", w.CancelAllParams, w.CancelAllResultDTO, "cancel_all", "trade", priority=True, side_effect=True
    ),
    NbMethodSpec("get_order", w.GetOrderParams, w.GetOrderResultDTO, "get_order", "read"),
    NbMethodSpec("query_orders", w.QueryOrdersParams, w.QueryOrdersResultDTO, "query_orders", "read"),
    NbMethodSpec("query_trades", w.QueryTradesParams, w.QueryTradesResultDTO, "query_trades", "read"),
    NbMethodSpec(
        "get_asset", w.GetAssetParams, w.GetAssetResultDTO, "get_asset", "read", agent="always", southbound="light"
    ),
    NbMethodSpec(
        "get_positions",
        w.GetPositionsParams,
        w.GetPositionsResultDTO,
        "get_positions",
        "read",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_debts", w.GetDebtsParams, w.GetDebtsResultDTO, "get_debts", "read", agent="always", southbound="light"
    ),
    NbMethodSpec(
        "get_account_status",
        w.GetAccountStatusParams,
        w.GetAccountStatusResultDTO,
        "accounts_overview",
        "read",
    ),
    NbMethodSpec("read_events", w.ReadEventsParams, w.ReadEventsResultDTO, "read_events", "read"),
    NbMethodSpec(
        "subscribe_quotes",
        w.SubscribeQuotesParams,
        w.SubscribeQuotesResultDTO,
        "subscribe_quotes",
        "quote",
        agent="always",
        southbound="light",
        side_effect=True,
    ),
    NbMethodSpec(
        "unsubscribe_quotes",
        w.UnsubscribeQuotesParams,
        w.UnsubscribeQuotesResultDTO,
        "unsubscribe_quotes",
        "quote",
        side_effect=True,
    ),
    NbMethodSpec(
        "get_snapshot",
        w.GetSnapshotParams,
        w.GetSnapshotResultDTO,
        "get_snapshot",
        "quote",
        agent="fallback",
        southbound="light",
    ),
    NbMethodSpec(
        "get_instrument_detail",
        w.GetInstrumentDetailParams,
        w.GetInstrumentDetailResultDTO,
        "get_instrument_detail",
        "quote",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_market_data",
        w.GetMarketDataParams,
        w.NbMarketData,
        "get_market_data",
        "quote",
        agent="always",
        southbound="heavy",
    ),
    NbMethodSpec(
        "download_history_data",
        w.DownloadHistoryDataParams,
        w.DownloadJobResultDTO,
        "download_history_data",
        "download",
        agent="always",
        southbound="heavy",
        side_effect=True,
    ),
    NbMethodSpec(
        "download_status",
        w.DownloadStatusParams,
        w.DownloadJobResultDTO,
        "download_status",
        "download",
        agent="always",
        southbound="heavy",
    ),
    NbMethodSpec(
        "get_etf_info",
        w.GetEtfInfoParams,
        w.GetEtfInfoResultDTO,
        "get_etf_info",
        "quote",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_etf_valuation",
        w.GetEtfValuationParams,
        w.GetEtfValuationResultDTO,
        "get_etf_valuations",
        "quote",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_bond_info",
        w.GetBondInfoParams,
        w.GetBondInfoResultDTO,
        "get_bond_info",
        "quote",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_sector_list",
        w.GetSectorListParams,
        w.GetSectorListResultDTO,
        "list_sectors",
        "quote",
        agent="always",
        southbound="heavy",
    ),
    NbMethodSpec(
        "get_sector_stocks",
        w.GetSectorStocksParams,
        w.GetSectorStocksResultDTO,
        "get_sector_symbols",
        "quote",
        agent="always",
        southbound="heavy",
    ),
    NbMethodSpec(
        "get_divid_factors",
        w.GetDividFactorsParams,
        w.GetDividFactorsResultDTO,
        "get_divid_factors",
        "quote",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_trading_dates",
        w.GetTradingDatesParams,
        w.GetTradingDatesResultDTO,
        "get_trading_dates",
        "quote",
        agent="always",
        southbound="light",
    ),
    NbMethodSpec(
        "get_quote_channel",
        w.GetQuoteChannelParams,
        w.GetQuoteChannelResultDTO,
        "",
        "quote",
        agent="never",
    ),
    NbMethodSpec("sys.ping", w.SysPingParams, w.SysPingResultDTO, "", "any", priority=True),
    NbMethodSpec(
        "get_account_mappings",
        w.GetAccountMappingsParams,
        w.GetAccountMappingsResultDTO,
        "list_account_mappings",
        "catalog",
    ),
    NbMethodSpec(
        "get_discovered_accounts",
        w.GetDiscoveredAccountsParams,
        w.GetDiscoveredAccountsResultDTO,
        "account_discovery_overview",
        "catalog",
    ),
    NbMethodSpec(
        "get_session_policy",
        w.GetSessionPolicyParams,
        w.GetSessionPolicyResultDTO,
        "get_session_policy",
        "any",
    ),
    NbMethodSpec(
        "get_allocation",
        w.GetAllocationParams,
        w.GetAllocationResultDTO,
        "get_allocation_view",
        "read",
    ),
    NbMethodSpec(
        "confirm_takeover",
        w.ConfirmTakeoverParams,
        w.ConfirmTakeoverResultDTO,
        "confirm_takeover",
        "trade",
        side_effect=True,
    ),
)

NB_METHODS: Mapping[str, NbMethodSpec] = MappingProxyType({s.name: s for s in _SPECS})
NB_PRIORITY_METHODS: frozenset[str] = frozenset(s.name for s in _SPECS if s.priority)


# ================================================================================================ dispatcher

log = logging.getLogger("qmt_gateway.northbound.rpc")

_T = TypeVar("_T")

DOWNLOAD_JOBS_PER_STRATEGY = 256
_FIELD_AT_RE = re.compile(r"at `\$\.([A-Za-z_][A-Za-z0-9_]*)")
_FIELD_MISSING_RE = re.compile(r"missing required field `([A-Za-z_][A-Za-z0-9_]*)`")
# Value-set fields answer E_INVALID_PARAM{field, supported} (D17).
_SUPPORTED_VALUES: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {"period": w.PERIODS, "dividend_type": w.DIVIDEND_TYPES, "status": w.DISCOVERY_STATUS_FILTERS}
)
MINUTE_PERIODS: frozenset[str] = frozenset({"1m", "5m", "15m", "30m", "60m"})


def span_cap_days(period: str) -> int:
    """``get_market_data`` ``count=-1`` range cap in calendar days (D17): tick 1, minute periods 31, others 3660."""
    if period == "tick":
        return 1
    if period in MINUTE_PERIODS:
        return 31
    return 3660


# Agent request whose link timeout bounds the wait for a light/heavy permit ("等待超方法超时", D16).
_GATE_TIMEOUT_METHOD: Mapping[str, str] = MappingProxyType(
    {
        "get_asset": "query_account",
        "get_positions": "query_positions",
        "get_debts": "query_account",
        "subscribe_quotes": "subscribe_quote",
        "get_snapshot": "get_full_tick",
        "get_instrument_detail": "get_instrument_detail",
        "get_market_data": "get_market_data",
        "download_history_data": "download_history_data",
        "download_status": "download_status",
        "get_etf_info": "get_etf_info",
        "get_etf_valuation": "get_etf_iopv",
        "get_bond_info": "get_bond_info",
        "get_sector_list": "get_sector_list",
        "get_sector_stocks": "get_sector_stocks",
        "get_divid_factors": "get_divid_factors",
        "get_trading_dates": "get_trading_dates",
    }
)

Handler = Callable[["NbSession", Any], Awaitable[msgspec.Struct]]


def invalid_param(field: str | None = None, supported: list[str] | None = None) -> GatewayError:
    data: dict[str, Any] = {}
    if field is not None:
        data["field"] = field
    if supported is not None:
        data["supported"] = supported
    return GatewayError(E_INVALID_PARAM, "invalid parameter", data=data or None)


def _validation_field(exc: msgspec.ValidationError) -> str | None:
    text = str(exc)
    m = _FIELD_AT_RE.search(text) or _FIELD_MISSING_RE.search(text)
    return m.group(1) if m else None


def decode_params(spec: NbMethodSpec, raw: msgspec.Raw | msgspec.UnsetType | None, codec: str) -> Any:
    """Strict params decode (no bool/float -> int coercion); violations -> ``E_INVALID_PARAM{field[, supported]}``."""
    if isinstance(raw, msgspec.Raw):
        buf: bytes = bytes(raw)
    else:
        buf = b"{}" if codec == CODEC_JSON else b"\x80"
    try:
        if codec == CODEC_JSON:
            return msgspec.json.decode(buf, type=spec.params, strict=True)
        return msgspec.msgpack.decode(buf, type=spec.params, strict=True)
    except msgspec.ValidationError as exc:
        field = _validation_field(exc)
        supported = _SUPPORTED_VALUES.get(field) if field is not None else None
        raise invalid_param(field, list(supported) if supported is not None else None) from None
    except msgspec.DecodeError:
        raise invalid_param() from None


def _param_fields(spec: NbMethodSpec) -> frozenset[str]:
    return frozenset(f.encode_name for f in msgspec.structs.fields(spec.params))


_PARAM_FIELDS: Mapping[str, frozenset[str]] = MappingProxyType({m: _param_fields(s) for m, s in NB_METHODS.items()})


def _parse_query_time(value: str, field: str) -> date:
    """Calendar date of a ``^(\\d{8}(\\d{6})?)$`` query time; impossible dates/times -> ``E_INVALID_PARAM{field}``."""
    try:
        fmt = "%Y%m%d%H%M%S" if len(value) == 14 else "%Y%m%d"
        return datetime.strptime(value, fmt).date()
    except ValueError:
        raise invalid_param(field) from None


def _finite(v: Any) -> Any:
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, list):
        return [_finite(x) for x in v]
    return v


class NbRpcDispatcher:
    """Request path of ACTIVE sessions (design D11/D16/D17).

    Synchronous part (inside ``on_frame``): request ``id`` (missing/out of range/duplicate of an in-flight request ->
    ``bad_frame`` close without reply) → ``E_BUSY{stopping}`` after ``begin_shutdown`` → lane token
    (``E_BUSY{rate}``) → unknown method (``E_METHOD_NOT_FOUND``) → method permission (``can_trade`` /
    ``allow_download``, before any decoding or lookup) → strict params decode → cross-field checks and span caps →
    account scope. The handler then runs in a hub-owned task tracked in ``s.rpc_tasks``; it first occupies an
    in-flight slot of its lane (``E_BUSY{inflight}``, reading never paused). Facade calls that may reach an Agent go
    through :meth:`call_southbound` (global ``light``/``heavy`` gates, permit held by a hub-owned task until the facade
    call ends even if the session closes). Results are encoded by :meth:`encode_result` (``E_PAYLOAD_TOO_LARGE`` for
    read-only methods, ``cancel_all`` truncation). Every error leaves through :mod:`northbound.errors`.
    """

    def __init__(self, hub: NorthboundHub) -> None:
        self.hub = hub
        nb = hub.nb_cfg
        # strategy_id -> job_id -> agent_id (shared by the strategy's sessions, in-process LRU, D11)
        self.download_jobs: dict[str, OrderedDict[str, str]] = {}
        self.gates: dict[SouthboundClass, SouthboundGate] = {
            "light": SouthboundGate("light", nb.agent_bound.light_concurrency),
            "heavy": SouthboundGate("heavy", nb.agent_bound.heavy_concurrency),
        }
        self.min_account_refresh_ms = nb.min_account_refresh_ms
        self._rpc_timeouts = hub.cfg.agent_listen.rpc_timeouts_ms
        # Hub-owned tasks running gated facade calls (they outlive the session's RPC task, D16).
        self._southbound: set[asyncio.Task[Any]] = set()
        self._handlers: Mapping[str, Handler] = MappingProxyType(
            {
                "place_order": self._place_order,
                "cancel_order": self._cancel_order,
                "cancel_all": self._cancel_all,
                "get_order": self._get_order,
                "query_orders": self._query_orders,
                "query_trades": self._query_trades,
                "get_asset": self._get_asset,
                "get_positions": self._get_positions,
                "get_debts": self._get_debts,
                "get_account_status": self._get_account_status,
                "read_events": self._read_events,
                "subscribe_quotes": self._subscribe_quotes,
                "unsubscribe_quotes": self._unsubscribe_quotes,
                "get_snapshot": self._get_snapshot,
                "get_instrument_detail": self._get_instrument_detail,
                "get_market_data": self._get_market_data,
                "download_history_data": self._download_history_data,
                "download_status": self._download_status,
                "get_etf_info": self._get_etf_info,
                "get_etf_valuation": self._get_etf_valuation,
                "get_bond_info": self._get_bond_info,
                "get_sector_list": self._get_sector_list,
                "get_sector_stocks": self._get_sector_stocks,
                "get_divid_factors": self._get_divid_factors,
                "get_trading_dates": self._get_trading_dates,
                "get_quote_channel": self._get_quote_channel,
                "sys.ping": self._sys_ping,
                "get_account_mappings": self._get_account_mappings,
                "get_discovered_accounts": self._get_discovered_accounts,
                "get_session_policy": self._get_session_policy,
                "get_allocation": self._get_allocation,
                "confirm_takeover": self._confirm_takeover,
            }
        )
        assert set(self._handlers) == set(NB_METHODS)
        # Optional timing seam (T-NB-PERF-02, doc §16): ``probe(session, id, phase)`` with phase ``"decoded"`` when an
        # ``rpc_req`` envelope has just been decoded and ``"enqueued"`` right after its ``rpc_resp`` was queued.
        # ``None`` in production: one attribute test per request/reply.
        self.timing_probe: Callable[[NbSession, object, str], None] | None = None

    # ------------------------------------------------------------------ inbound

    def on_request(self, s: NbSession, env: Envelope, codec: str) -> None:
        """Synchronous part of one ``rpc_req`` (runs inside ``on_frame``)."""
        if self.timing_probe is not None:
            self.timing_probe(s, env.id, "decoded")
        hub = self.hub
        rid = env.id
        if type(rid) is not int or not 1 <= rid <= w.MAX_RPC_ID:
            hub.close_bad_frame(s)  # no id to answer with
            return
        running = s.rpc_tasks.get(rid)
        if running is not None and not running.done():
            hub.close_bad_frame(s)  # duplicate in-flight id: any reply would be ambiguous
            return
        method = env.m
        t0 = hub.clock.mono()
        if hub.stopping:
            self.reply_error(s, rid, method, E_BUSY, {"reason": "stopping"}, t0=t0)
            return
        spec = NB_METHODS.get(method) if isinstance(method, str) else None
        busy = self.admit(s, spec)
        if busy is not None:
            self.reply_body(s, rid, method, busy, t0=t0)
            return
        if spec is None:
            self.reply_error(s, rid, method, E_METHOD_NOT_FOUND, t0=t0)
            return
        try:
            self.permit(s, spec)
            params = decode_params(spec, env.p, codec)
            self.validate(s, spec, params)
            self.authorize(s, spec, params)
        except GatewayError as exc:
            self.reply_body(s, rid, spec.name, self.error_for(spec, exc), t0=t0)
            return
        task = asyncio.get_running_loop().create_task(
            self._run(s, rid, spec, params, t0), name=f"nb-rpc-{s.session_id}-{rid}"
        )
        s.track_rpc(rid, task)

    # ------------------------------------------------------------------ checks (D11/D16/D17)

    def admit(self, s: NbSession, spec: NbMethodSpec | None) -> ErrorBody | None:
        """Lane token: priority methods (``sys.ping``/``cancel_order``/``cancel_all``) use the priority bucket, every
        other request (unknown methods included) the normal one."""
        if s.limits.take_rpc(spec is not None and spec.priority):
            return None
        return error_body(E_BUSY, {"reason": "rate"})

    def permit(self, s: NbSession, spec: NbMethodSpec) -> None:
        """Method permission, checked before any decoding or lookup (D11 order ①)."""
        if spec.category == "trade" and not s.can_trade:
            raise GatewayError(E_FORBIDDEN, "forbidden")
        if spec.category == "download" and not s.allow_download:
            raise GatewayError(E_FORBIDDEN, "forbidden")
        if spec.category == "catalog" and not s.allow_account_catalog:
            raise GatewayError(E_FORBIDDEN, "forbidden")

    def validate(self, s: NbSession, spec: NbMethodSpec, params: Any) -> None:
        """Cross-field checks not expressible in ``Meta`` (D17), before the account scope check (D11 order ②)."""
        if isinstance(params, w.CancelOrderParams):
            if (params.order_uid is None) == (params.client_order_id is None):
                raise invalid_param("order_uid")
        elif isinstance(params, w.QueryOrdersParams):
            if params.after_uid is not None and params.client_order_ids is not None:
                raise invalid_param("after_uid")
            if (params.after_uid is not None or params.client_order_ids is not None) and params.offset != 0:
                raise invalid_param("offset")
        elif isinstance(params, w.GetMarketDataParams):
            if params.count == 0:
                raise invalid_param("count")
            if params.count == -1:
                if not params.start_time:
                    raise invalid_param("start_time")
                start = _parse_query_time(params.start_time, "start_time")
                end = (
                    _parse_query_time(params.end_time, "end_time") if params.end_time else self.hub.clock.trading_date()
                )
                if (end - start).days + 1 > span_cap_days(params.period):
                    raise invalid_param("start_time")

    def authorize(self, s: NbSession, spec: NbMethodSpec, params: Any) -> None:
        """Account scope (D11 order ③): an explicit ``account_id`` must be one of the session's accounts; unknown and
        unauthorized accounts are indistinguishable (``E_FORBIDDEN``)."""
        acc = getattr(params, "account_id", None)
        if isinstance(acc, str) and acc not in s.accounts:
            raise GatewayError(E_FORBIDDEN, "forbidden")
        if isinstance(params, w.ConfirmTakeoverParams):
            for item in params.unresolved:
                if item.account_id not in s.accounts:
                    raise GatewayError(E_FORBIDDEN, "forbidden")

    def error_for(self, spec: NbMethodSpec, exc: GatewayError) -> ErrorBody:
        """Wire error of a method: fixed text + whitelisted data; ``E_INVALID_PARAM.field`` only names a parameter of
        this method (``supported`` only for value-set fields)."""
        body = body_from_exception(exc)
        data = body.data
        if isinstance(data, w.InvalidParamData):
            field = data.field if data.field in _PARAM_FIELDS[spec.name] else None
            supported = data.supported if field in _SUPPORTED_VALUES else None
            if field != data.field or supported != data.supported:
                body = error_body(body.code, {"field": field, "supported": supported})
        return body

    # ------------------------------------------------------------------ results

    def encode_result(self, s: NbSession, spec: NbMethodSpec, rid: int, result: msgspec.Struct) -> bytes:
        """``rpc_resp`` bytes within the client's ``max_frame_bytes``: read-only methods answer
        ``E_PAYLOAD_TOO_LARGE`` instead, ``cancel_all`` is truncated, other side-effect results are compact."""
        frame = s.encode(MSG_RPC_RESP, id=rid, p=result)
        limit = s.client_max_frame_bytes
        if len(frame) <= limit:
            return frame
        if isinstance(result, w.CancelAllResultDTO):
            return self._truncated_cancel_all(s, rid, result, limit)
        if not spec.side_effect:
            raise GatewayError(E_PAYLOAD_TOO_LARGE, "payload too large")
        log.error("northbound %s result exceeds the client frame limit", spec.name)
        return frame

    @staticmethod
    def _truncated_cancel_all(s: NbSession, rid: int, res: w.CancelAllResultDTO, limit: int) -> bytes:
        """Longest ``order_uid``-ascending prefix that fits (possibly ``[]``), exact ``cancelled_count``."""

        def frame(k: int) -> bytes:
            return s.encode(
                MSG_RPC_RESP,
                id=rid,
                p=w.CancelAllResultDTO(
                    cancelled=res.cancelled[:k],
                    cancelled_count=res.cancelled_count,
                    skipped=res.skipped,
                    truncated=True,
                ),
            )

        lo, hi = 0, len(res.cancelled) - 1  # the full list is known not to fit
        best = frame(0)
        while lo <= hi:
            mid = (lo + hi + 1) // 2
            f = frame(mid)
            if len(f) <= limit:
                best, lo = f, mid + 1
                if mid == 0:
                    break
            else:
                hi = mid - 1
        return best

    # ------------------------------------------------------------------ southbound gates (D16)

    def gate_timeout_s(self, spec: NbMethodSpec) -> float:
        return self._rpc_timeouts.timeout_s(_GATE_TIMEOUT_METHOD.get(spec.name, "default"))

    async def call_southbound(self, s: NbSession, spec: NbMethodSpec, fn: Callable[[], Awaitable[_T]]) -> _T:
        """Run a facade call that may reach an Agent under the method's ``light``/``heavy`` gate.

        The permit is taken in the RPC task (wait bounded by the method's Agent timeout -> ``E_BUSY{agent_busy}``)
        and then owned by a hub task that runs ``fn`` and releases it only when the call really ends (Agent reply,
        link-level timeout or link loss) — a closed session or a client that stopped waiting does not free it.
        """
        cls = spec.southbound
        if cls is None:
            return await fn()
        gate = self.gates[cls]
        if not gate.try_acquire():
            deadline = self.hub.clock.mono() + self.gate_timeout_s(spec)
            if not await gate.acquire(deadline):
                raise GatewayError(E_BUSY, "agent busy", data={"reason": "agent_busy"})
        # The permit is bound to the task's lifetime: released by its done callback, which asyncio runs even when
        # the task is cancelled before its first step (a coroutine ``finally`` would never run then).
        try:
            task = asyncio.get_running_loop().create_task(self._hold(fn), name=f"nb-southbound-{spec.name}")
        except BaseException:
            gate.release()
            raise
        self._southbound.add(task)
        task.add_done_callback(functools.partial(self._southbound_done, gate))
        return await asyncio.shield(task)

    @staticmethod
    async def _hold(fn: Callable[[], Awaitable[_T]]) -> _T:
        return await fn()

    def _southbound_done(self, gate: SouthboundGate, task: asyncio.Task[Any]) -> None:
        gate.release()
        self._southbound.discard(task)
        if not task.cancelled():
            task.exception()  # retrieved here: the waiting RPC task may be gone (session closed)

    @property
    def southbound_inflight(self) -> int:
        return len(self._southbound)

    def tick(self, now: float) -> None:
        """Hub tick: expire light/heavy waits past their deadline (-> ``E_BUSY{agent_busy}``)."""
        for gate in self.gates.values():
            gate.expire(now)

    def cancel_background(self) -> list[asyncio.Task[Any]]:
        """Hub stop: cancel the gated facade calls still running (their permits are released on the way out)."""
        out = [t for t in self._southbound if not t.done()]
        for t in out:
            t.cancel()
        return out

    def _account_max_age(self, max_age_ms: int) -> int:
        return max(max_age_ms, self.min_account_refresh_ms)

    # ------------------------------------------------------------------ replies

    def reply_body(self, s: NbSession, rid: int, method: object, body: ErrorBody, *, t0: float | None = None) -> None:
        hub = self.hub
        if body.code == E_BUSY and not s.limits.take_busy_reply():
            hub.close_flood(s, "busy_replies")
            return
        self._observe(method, body.code, t0)
        if not s.closed:
            s.send(s.encode(MSG_RPC_RESP, id=rid, e=body))
            if self.timing_probe is not None:
                self.timing_probe(s, rid, "enqueued")

    def reply_error(
        self, s: NbSession, rid: int, method: object, code: str, data: Any = None, *, t0: float | None = None
    ) -> None:
        self.reply_body(s, rid, method, error_body(code, data), t0=t0)

    def _observe(self, method: object, code: str | None, t0: float | None) -> None:
        hub = self.hub
        lat = 0 if t0 is None else int((hub.clock.mono() - t0) * 1_000_000)
        hub.metrics.observe_rpc(method if isinstance(method, str) else "", code, lat)

    async def _run(self, s: NbSession, rid: int, spec: NbMethodSpec, params: Any, t0: float) -> None:
        limits = s.limits
        if not limits.enter(spec.priority):
            self.reply_error(s, rid, spec.name, E_BUSY, {"reason": "inflight"}, t0=t0)
            return
        try:
            await self._execute(s, rid, spec, params, t0)
        finally:
            limits.leave(spec.priority)

    async def _execute(self, s: NbSession, rid: int, spec: NbMethodSpec, params: Any, t0: float) -> None:
        try:
            result = await self._handlers[spec.name](s, params)
        except asyncio.CancelledError:
            raise
        except GatewayError as exc:
            if not s.closed:
                self.reply_body(s, rid, spec.name, self.error_for(spec, exc), t0=t0)
            return
        except Exception:
            log.exception("northbound rpc %s failed", spec.name)
            if not s.closed:
                self.reply_body(s, rid, spec.name, error_body(E_INTERNAL), t0=t0)
            return
        if s.closed:
            return  # results of a closed session are discarded
        try:
            frame = self.encode_result(s, spec, rid, result)
        except GatewayError as exc:
            self.reply_body(s, rid, spec.name, self.error_for(spec, exc), t0=t0)
            return
        except Exception:
            log.exception("northbound rpc %s result encoding failed", spec.name)
            self.reply_body(s, rid, spec.name, error_body(E_INTERNAL), t0=t0)
            return
        self._observe(spec.name, None, t0)
        s.send(frame)
        if self.timing_probe is not None:
            self.timing_probe(s, rid, "enqueued")

    # ------------------------------------------------------------------ handlers

    @staticmethod
    def _ctx(s: NbSession) -> CallerContext:
        ctx = s.ctx
        assert ctx is not None and s.strategy_id is not None
        return ctx

    async def _place_order(self, s: NbSession, p: w.PlaceOrderParams) -> w.PlaceOrderResultDTO:
        assert s.strategy_id is not None
        cmd = PlaceOrderCmd(
            strategy_id=s.strategy_id,
            client_order_id=p.client_order_id,
            account_id=p.account_id,
            biz=p.biz,
            symbol=p.symbol,
            qty=p.qty,
            amount_e4=p.amount_e4,
            price_type=p.price_type,
            price_e4=p.price_e4,
            protect_price_e4=p.protect_price_e4,
            tags=p.tags,
            takeover_id=p.takeover_id,
            takeover_round=p.round,
        )
        res = await self.hub.service.place_order(self._ctx(s), cmd)
        return w.PlaceOrderResultDTO(order=res.order, ack_seq=res.ack_seq, duplicate=res.duplicate)

    async def _cancel_order(self, s: NbSession, p: w.CancelOrderParams) -> w.CancelOrderResultDTO:
        ctx = self._ctx(s)
        svc = self.hub.service
        ctx.check_account(p.account_id)
        if p.order_uid is not None:
            # Missing / other account / invisible are one E_ORDER_NOT_FOUND; visible but not ours is E_FORBIDDEN.
            order = await svc.get_order(ctx, p.order_uid)
            if order.account_id != p.account_id:
                raise GatewayError(E_ORDER_NOT_FOUND, "order not found")
            if order.strategy_id != s.strategy_id:
                raise GatewayError(E_FORBIDDEN, "forbidden")
            res = await svc.cancel_order(ctx, p.account_id, order_uid=p.order_uid, client_cancel_id=p.client_cancel_id)
        else:
            res = await svc.cancel_order(
                ctx,
                p.account_id,
                strategy_id=s.strategy_id,
                client_order_id=p.client_order_id,
                client_cancel_id=p.client_cancel_id,
            )
        return w.CancelOrderResultDTO(
            cancel_uid=res.cancel_uid, order=res.order, cancel_state=res.cancel_state, ack_seq=res.ack_seq
        )

    async def _cancel_all(self, s: NbSession, p: w.CancelAllParams) -> w.CancelAllResultDTO:
        symbol = None
        if p.symbol is not None:
            try:
                symbol = normalize_symbol(p.symbol)[0]
            except GatewayError:
                raise invalid_param("symbol") from None
        res = await self.hub.service.cancel_all(
            self._ctx(s), account_id=p.account_id, strategy_id=s.strategy_id, symbol=symbol
        )
        items = sorted(
            (
                w.CancelSummaryDTO(order_uid=r.order.order_uid, cancel_uid=r.cancel_uid, cancel_state=r.cancel_state)
                for r in res.cancelled
            ),
            key=lambda c: c.order_uid,
        )
        return w.CancelAllResultDTO(cancelled=items, cancelled_count=len(items), skipped=res.skipped, truncated=False)

    async def _get_order(self, s: NbSession, p: w.GetOrderParams) -> w.GetOrderResultDTO:
        return w.GetOrderResultDTO(order=await self.hub.service.get_order(self._ctx(s), p.order_uid))

    async def _query_orders(self, s: NbSession, p: w.QueryOrdersParams) -> w.QueryOrdersResultDTO:
        q = OrderQuery(
            account_id=p.account_id,
            strategy_id=p.strategy_id,
            symbol=p.symbol,
            trading_day=p.trading_day,
            states=list(p.states) if p.states else None,
            limit=p.limit,
            offset=p.offset,
            after_uid=p.after_uid,
            client_order_ids=list(p.client_order_ids) if p.client_order_ids is not None else None,
            include_unproven=p.include_unproven,
        )
        orders = await self.hub.service.query_orders(self._ctx(s), q)
        as_of = None
        if p.after_uid is not None or p.client_order_ids is not None:
            assert s.strategy_id is not None
            accs = [p.account_id] if p.account_id is not None else list(s.accounts)
            as_of = self.hub.service.query_orders_as_of(accs, s.strategy_id)
        return w.QueryOrdersResultDTO(orders=orders, as_of=as_of)

    async def _query_trades(self, s: NbSession, p: w.QueryTradesParams) -> w.QueryTradesResultDTO:
        q = TradeQuery(
            account_id=p.account_id,
            order_uid=p.order_uid,
            strategy_id=p.strategy_id,
            symbol=p.symbol,
            trading_day=p.trading_day,
            limit=p.limit,
            offset=p.offset,
        )
        return w.QueryTradesResultDTO(trades=await self.hub.service.query_trades(self._ctx(s), q))

    async def _get_asset(self, s: NbSession, p: w.GetAssetParams) -> w.GetAssetResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        max_age = self._account_max_age(p.max_age_ms)
        asset = svc.peek_asset(ctx, p.account_id, max_age)  # cache hits never take a light permit
        if asset is None:
            asset = await self.call_southbound(
                s, NB_METHODS["get_asset"], lambda: svc.get_asset(ctx, p.account_id, max_age)
            )
        req_start_us: int | None = None
        link_epoch: int | None = None
        stale: bool | None = None
        if p.with_req_start:
            req_start_us, link_epoch, stale = svc.snapshot_meta(p.account_id, "asset", max_age)
        if isinstance(asset, CreditAsset):
            return w.GetAssetResultDTO(
                account_type=AccountType.CREDIT,
                credit=asset,
                req_start_us=req_start_us,
                link_epoch=link_epoch,
                stale=stale,
            )
        return w.GetAssetResultDTO(
            account_type=AccountType(asset.account_type),
            stock=asset,
            req_start_us=req_start_us,
            link_epoch=link_epoch,
            stale=stale,
        )

    async def _get_positions(self, s: NbSession, p: w.GetPositionsParams) -> w.GetPositionsResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        max_age = self._account_max_age(p.max_age_ms)
        rows = svc.peek_positions(ctx, p.account_id, max_age)
        if rows is None:
            rows = await self.call_southbound(
                s, NB_METHODS["get_positions"], lambda: svc.get_positions(ctx, p.account_id, max_age)
            )
        req_start_us: int | None = None
        link_epoch: int | None = None
        stale: bool | None = None
        if p.with_req_start:
            req_start_us, link_epoch, stale = svc.snapshot_meta(p.account_id, "positions", max_age)
        return w.GetPositionsResultDTO(
            positions=list(rows),
            req_start_us=req_start_us,
            link_epoch=link_epoch,
            stale=stale,
        )

    async def _get_debts(self, s: NbSession, p: w.GetDebtsParams) -> w.GetDebtsResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        max_age = self._account_max_age(p.max_age_ms)
        rows = svc.peek_debts(ctx, p.account_id, max_age)
        if rows is None:
            rows = await self.call_southbound(
                s, NB_METHODS["get_debts"], lambda: svc.get_debts(ctx, p.account_id, max_age)
            )
        return w.GetDebtsResultDTO(debts=list(rows))

    async def _get_account_status(self, s: NbSession, p: w.GetAccountStatusParams) -> w.GetAccountStatusResultDTO:
        return w.GetAccountStatusResultDTO(accounts=self.hub.status.snapshot(s.accounts))

    async def _read_events(self, s: NbSession, p: w.ReadEventsParams) -> w.ReadEventsResultDTO:
        recs = await self.hub.service.read_events(self._ctx(s), p.account_id, p.after_seq, p.limit, p.owner)
        return w.ReadEventsResultDTO(
            events=[
                w.EventRecordDTO(
                    account_id=r.account_id,
                    seq=r.seq,
                    pseq=r.pseq,
                    own=r.owner_strategy_id,
                    type=r.type,  # type: ignore[arg-type]
                    order_uid=r.order_uid,
                    ts_us=r.ts_us,
                    payload=msgspec.Raw(msgspec.json.encode(r.payload)),
                )
                for r in recs
            ]
        )

    async def _subscribe_quotes(self, s: NbSession, p: w.SubscribeQuotesParams) -> w.SubscribeQuotesResultDTO:
        """Quota reservation first (level, normalization, ``max_quote_symbols`` over subscribed ∪ in-flight, no Agent
        call), then the fan-out's serialized subscribe; only the facade call itself takes a ``light`` permit."""
        ctx, svc, fanout = self._ctx(s), self.hub.service, self.hub.fanout
        spec = NB_METHODS["subscribe_quotes"]
        reservation = fanout.reserve(s, p.symbols, p.level)

        async def gated(fn: Callable[[], Awaitable[Any]]) -> Any:
            async def facade() -> Any:
                try:
                    return await fn()
                finally:
                    if s.closed:
                        # Runs in the hub-owned task: a subscribe finishing after the close holds nothing.
                        svc.release_quote_caller(ctx)

            return await self.call_southbound(s, spec, facade)

        return await fanout.subscribe(s, p.symbols, p.level, call=gated, reservation=reservation)

    async def _unsubscribe_quotes(self, s: NbSession, p: w.UnsubscribeQuotesParams) -> w.UnsubscribeQuotesResultDTO:
        return await self.hub.fanout.unsubscribe(s, list(p.symbols), p.level)

    async def _get_snapshot(self, s: NbSession, p: w.GetSnapshotParams) -> w.GetSnapshotResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        if p.fallback:
            entries = await self.call_southbound(
                s, NB_METHODS["get_snapshot"], lambda: svc.get_snapshot(ctx, list(p.symbols), p.level, True)
            )
        else:
            entries = await svc.get_snapshot(ctx, list(p.symbols), p.level, False)  # LVC only, never an Agent
        return w.GetSnapshotResultDTO(
            entries={sym: w.SnapshotEntryDTO(q=e.quote, age_ms=e.age_ms, stale=e.stale) for sym, e in entries.items()}
        )

    async def _get_instrument_detail(
        self, s: NbSession, p: w.GetInstrumentDetailParams
    ) -> w.GetInstrumentDetailResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        d = await self.call_southbound(
            s, NB_METHODS["get_instrument_detail"], lambda: svc.get_instrument_detail(ctx, p.symbol, p.max_age_s)
        )
        fields = {f: getattr(d, f) for f in w.NbInstrumentDetail.__struct_fields__}
        return w.GetInstrumentDetailResultDTO(detail=w.NbInstrumentDetail(**fields))

    async def _get_market_data(self, s: NbSession, p: w.GetMarketDataParams) -> w.NbMarketData:
        ctx, svc = self._ctx(s), self.hub.service
        q = MarketDataQuery(
            symbols=list(p.symbols),
            period=p.period,
            start_time=p.start_time,
            end_time=p.end_time,
            count=p.count,
            fields=list(p.fields) if p.fields is not None else None,
            dividend_type=p.dividend_type,
            fill_data=p.fill_data,
        )
        res = await self.call_southbound(s, NB_METHODS["get_market_data"], lambda: svc.get_market_data(ctx, q))
        data: dict[str, w.NbMarketTable] = {}
        for sym, tbl in res.data.items():
            t = msgspec.convert(tbl, type=w.NbMarketTable, strict=False)
            data[sym] = w.NbMarketTable(columns=t.columns, index=_finite(t.index), rows=_finite(t.rows))
        return w.NbMarketData(data=data)

    @staticmethod
    def _nb_job(job: DownloadJob) -> w.DownloadJobResultDTO:
        fields = {f: getattr(job, f) for f in w.NbDownloadJob.__struct_fields__}
        return w.DownloadJobResultDTO(job=w.NbDownloadJob(**fields))

    async def _download_history_data(self, s: NbSession, p: w.DownloadHistoryDataParams) -> w.DownloadJobResultDTO:
        sid = s.strategy_id
        assert sid is not None
        ctx, svc = self._ctx(s), self.hub.service
        job = await self.call_southbound(
            s,
            NB_METHODS["download_history_data"],
            lambda: svc.download_history_data(ctx, list(p.symbols), p.period, p.start_date, p.end_date),
        )
        jobs = self.download_jobs.setdefault(sid, OrderedDict())
        jobs[job.job_id] = job.agent_id
        jobs.move_to_end(job.job_id)
        while len(jobs) > DOWNLOAD_JOBS_PER_STRATEGY:
            jobs.popitem(last=False)
        return self._nb_job(job)

    async def _download_status(self, s: NbSession, p: w.DownloadStatusParams) -> w.DownloadJobResultDTO:
        assert s.strategy_id is not None
        agent_id = self.download_jobs.get(s.strategy_id, OrderedDict()).get(p.job_id)
        if agent_id is None:
            raise GatewayError(E_NOT_FOUND, "not found")  # others' jobs, evicted or pre-restart: indistinguishable
        ctx, svc = self._ctx(s), self.hub.service
        job = await self.call_southbound(
            s, NB_METHODS["download_status"], lambda: svc.download_status(ctx, agent_id, p.job_id)
        )
        return self._nb_job(job)

    async def _get_etf_info(self, s: NbSession, p: w.GetEtfInfoParams) -> w.GetEtfInfoResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        info = svc.peek_etf_info(ctx, p.symbol)  # intraday cache hits never take a light permit
        if info is None:
            info = await self.call_southbound(
                s, NB_METHODS["get_etf_info"], lambda: svc.get_etf_info(ctx, p.symbol, include_stocks=False)
            )
        fields = {f: getattr(info, f) for f in w.NbEtfInfo.__struct_fields__}
        return w.GetEtfInfoResultDTO(etf=w.NbEtfInfo(**fields))

    async def _get_etf_valuation(self, s: NbSession, p: w.GetEtfValuationParams) -> w.GetEtfValuationResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        vals = await self.call_southbound(
            s, NB_METHODS["get_etf_valuation"], lambda: svc.get_etf_valuations(ctx, list(p.symbols))
        )
        return w.GetEtfValuationResultDTO(valuations=dict(vals))

    async def _get_bond_info(self, s: NbSession, p: w.GetBondInfoParams) -> w.GetBondInfoResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        bond = await self.call_southbound(s, NB_METHODS["get_bond_info"], lambda: svc.get_bond_info(ctx, p.symbol))
        return w.GetBondInfoResultDTO(bond=bond)

    async def _get_sector_list(self, s: NbSession, p: w.GetSectorListParams) -> w.GetSectorListResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        rows = await self.call_southbound(s, NB_METHODS["get_sector_list"], lambda: svc.list_sectors(ctx, p.category))
        return w.GetSectorListResultDTO(sectors=list(rows))

    async def _get_sector_stocks(self, s: NbSession, p: w.GetSectorStocksParams) -> w.GetSectorStocksResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        rows = await self.call_southbound(
            s, NB_METHODS["get_sector_stocks"], lambda: svc.get_sector_symbols(ctx, p.sector)
        )
        return w.GetSectorStocksResultDTO(symbols=list(rows))

    async def _get_divid_factors(self, s: NbSession, p: w.GetDividFactorsParams) -> w.GetDividFactorsResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        rows = await self.call_southbound(
            s,
            NB_METHODS["get_divid_factors"],
            lambda: svc.get_divid_factors(ctx, p.symbol, start_date=p.start_date or None, end_date=p.end_date or None),
        )
        return w.GetDividFactorsResultDTO(factors=list(rows))

    async def _get_trading_dates(self, s: NbSession, p: w.GetTradingDatesParams) -> w.GetTradingDatesResultDTO:
        ctx, svc = self._ctx(s), self.hub.service
        rows = await self.call_southbound(
            s, NB_METHODS["get_trading_dates"], lambda: svc.get_trading_dates(ctx, p.market, p.start_date, p.end_date)
        )
        return w.GetTradingDatesResultDTO(dates=list(rows))

    async def _get_quote_channel(self, s: NbSession, p: w.GetQuoteChannelParams) -> w.GetQuoteChannelResultDTO:
        if s.channel_mode != "split" or self.hub.quote_channel is None:
            raise GatewayError(E_FORBIDDEN, "forbidden")
        res: w.GetQuoteChannelResultDTO = self.hub.quote_channel.describe_for(s)
        return res

    async def _sys_ping(self, s: NbSession, p: w.SysPingParams) -> w.SysPingResultDTO:
        return w.SysPingResultDTO(server_us=self.hub.clock.now_us())

    async def _get_account_mappings(
        self, s: NbSession, p: w.GetAccountMappingsParams
    ) -> w.GetAccountMappingsResultDTO:
        if p.agent_id is not None and p.agent_id not in self.hub.cfg.agents:
            raise invalid_param("agent_id")
        rows = self.hub.service.list_account_mappings(self._ctx(s))
        scope = set(s.accounts)
        filtered = [
            r
            for r in rows
            if (p.include_revoked or r.state != "REVOKED") and (p.agent_id is None or r.agent_id == p.agent_id)
        ]
        filtered.sort(key=lambda r: (r.account_id, r.source, r.state or ""))
        mappings = [
            w.AccountMappingDTO(
                account_id=r.account_id,
                account_type=r.account_type,
                provider=r.provider,
                agent_id=r.agent_id,
                broker_account_mask=mask_broker_account(r.broker_account_id),
                source=r.source,
                state=r.state,
                effective=r.effective,
                pending_restart=r.pending_restart,
                readiness=AccountReadiness(r.readiness) if r.readiness is not None else None,
                risk_configured=r.risk_configured,
                in_scope=r.account_id in scope,
                updated_us=r.updated_us,
            )
            for r in filtered
        ]
        return w.GetAccountMappingsResultDTO(mappings=mappings, server_us=self.hub.clock.now_us())

    async def _get_discovered_accounts(
        self, s: NbSession, p: w.GetDiscoveredAccountsParams
    ) -> w.GetDiscoveredAccountsResultDTO:
        if p.agent_id is not None and p.agent_id not in self.hub.cfg.agents:
            raise invalid_param("agent_id")
        ov = self.hub.service.account_discovery_overview(self._ctx(s), status=p.status, agent_id=p.agent_id)
        agents = [
            w.DiscoveryAgentDTO(
                agent_id=a.agent_id,
                provider=a.provider,
                connected=a.connected,
                register_state=a.last_register,
                last_register_us=a.last_register_us,
                missing=a.missing,
                unexpected=a.unexpected,
            )
            for a in sorted(ov.agents, key=lambda x: x.agent_id)
        ]
        items = [
            w.DiscoveredAccountDTO(
                discovery_id=i.discovery_id,
                agent_id=i.agent_id,
                provider=i.provider,
                broker_account_mask=mask_broker_account(i.broker_account_id),
                trust=i.trust,
                declared_account_types=[AccountType(t) for t in i.reported_account_types if t in ("STOCK", "CREDIT")],
                present=i.present,
                stale=i.stale,
                first_seen_us=i.first_seen_us,
                last_reported_us=i.last_reported_us,
                status=i.status,
                effective_status=i.effective_status,
                mapped_account_id=i.mapping.account_id if i.mapping is not None else None,
                mapped_account_type=i.mapping.account_type if i.mapping is not None else None,
                mapping_source=i.mapping.source if i.mapping is not None else None,
                type_report_mismatch=i.type_report_mismatch,
            )
            for i in sorted(ov.items, key=lambda x: (x.agent_id, x.discovery_id))
        ]
        return w.GetDiscoveredAccountsResultDTO(agents=agents, items=items, server_us=ov.server_us)

    async def _get_session_policy(
        self, s: NbSession, p: w.GetSessionPolicyParams
    ) -> w.GetSessionPolicyResultDTO:
        assert s.strategy_id is not None
        return self.hub.service.get_session_policy(s.strategy_id, s.accounts, with_config=p.with_config)

    async def _get_allocation(self, s: NbSession, p: w.GetAllocationParams) -> w.GetAllocationResultDTO:
        assert s.strategy_id is not None
        return self.hub.service.get_allocation_view(
            self._ctx(s), p.account_id, owner=p.owner if p.owner is not None else s.strategy_id
        )

    async def _confirm_takeover(
        self, s: NbSession, p: w.ConfirmTakeoverParams
    ) -> w.ConfirmTakeoverResultDTO:
        assert s.strategy_id is not None
        req = TakeoverConfirmRequest(
            carrying_session_id=s.session_id,
            strategy_id=s.strategy_id,
            session_id=p.session_id,
            takeover_id=p.takeover_id,
            run_id=p.run_id,
            basis=p.basis,
            adopt_uids=p.adopt_uids,
            unresolved=[
                UnresolvedIntentItem(
                    client_order_id=u.client_order_id,
                    account_id=u.account_id,
                    symbol=u.symbol,
                    side=u.side,
                    qty=u.qty,
                    price_e4=u.price_e4,
                )
                for u in p.unresolved
            ],
            unresolved_total=p.unresolved_total,
            batch_seq=p.batch_seq,
        )
        res = self.hub.service.confirm_takeover(req)
        return w.ConfirmTakeoverResultDTO(
            accepted=res.accepted,
            reason=res.reason,
            takeover_id=res.takeover_id,
            round=res.round,
            missing_uids=list(res.missing_order_uids[:100]),
            missing_count=len(res.missing_order_uids),
            intents=[
                w.TakeoverIntentStatusDTO(client_order_id=cid, state="OPEN")
                for cid in res.unresolved_cids[:100]
            ],
            collected_unresolved=res.collected_unresolved,
            unresolved_total=res.unresolved_total,
            replayed=res.replayed,
        )
