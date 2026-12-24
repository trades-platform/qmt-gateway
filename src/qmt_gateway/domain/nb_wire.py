"""Northbound (strategy-facing) wire DTOs (design D2/D9/D17/D18, doc §20.8–§20.9).

Pure data ``msgspec.Struct`` types, zero I/O. Rules:

* Map-encoded, unknown fields ignored on decode, ``omit_defaults=True``; non-empty required fields carry no default.
* Inbound integers are ``Annotated[int, Meta(ge, le)]`` within int64; ``rpc_req.id`` is limited to ``[1, 2^53-1]``.
  Params are decoded with ``strict=True`` (no bool/float -> int coercion).
* Regex constraints end with ``$(?!\\n)``: Python's ``$`` also matches before a trailing newline, the look-ahead
  closes that gap and is a no-op in ECMA-262 (JSON Schema) regexes.
* Nested domain types (``OrderSnapshot``, ``TradeReport``, ``AckPayload``, ``QuoteSnapshot`` ...) are reused, never
  copied; northbound result DTOs omit internal/raw fields (``agent_id``, ``raw``, ``constituents_raw``,
  ``source_agent_id``), with the explicit narrow exception of ``agent_id`` on the three ``catalog`` read-only DTOs
  (``AccountMappingDTO``, ``DiscoveredAccountDTO``, ``DiscoveryAgentDTO``, guarded by ``allow_account_catalog``).
* ``nb_wire_schema_json()`` freezes every top-level type as a language-neutral JSON Schema
  (``tests/fixtures/wire_golden/northbound/nb_wire.schema.json``).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from types import MappingProxyType
from typing import Annotated, Any, Literal, get_args

import msgspec
from msgspec import Meta

from qmt_gateway.constants import (
    E_BUSY,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INVALID_PARAM,
    E_PAYLOAD_TOO_LARGE,
    E_SESSION_CLOSED,
    E_SESSION_QUARANTINED,
    E_SESSION_REPLACED,
)
from qmt_gateway.domain.enums import (
    AccountReadiness,
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    QuoteLevel,
)
from qmt_gateway.domain.models import (
    AckPayload,
    BondDetail,
    CreditAsset,
    CreditDebt,
    DividendFactor,
    EtfValuation,
    OrderSnapshot,
    Position,
    QuoteSnapshot,
    StockAsset,
    TradeReport,
)

# ---------------------------------------------------------------------------------------------- scalar types

INT64_MIN: int = -(2**63)
INT64_MAX: int = 2**63 - 1
MAX_RPC_ID: int = 2**53 - 1
MIN_CLIENT_MAX_FRAME_BYTES: int = 1048576
MAX_CLIENT_MAX_FRAME_BYTES: int = 33554432

Int64 = Annotated[int, Meta(ge=INT64_MIN, le=INT64_MAX)]
NonNegInt64 = Annotated[int, Meta(ge=0, le=INT64_MAX)]
PosInt64 = Annotated[int, Meta(ge=1, le=INT64_MAX)]
RpcId = Annotated[int, Meta(ge=1, le=MAX_RPC_ID)]
# hello.last_seq_map / hb cursor values: -2 (reset), -1 (live only) or a seq in 0..2^63-1.
SeqCursor = Annotated[int, Meta(ge=-2, le=INT64_MAX)]

AccountId = Annotated[str, Meta(pattern=r"^[a-z0-9_]{1,32}$(?!\n)")]
StrategyId = Annotated[str, Meta(pattern=r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$(?!\n)")]
ClientInstanceId = Annotated[str, Meta(pattern=r"^[A-Za-z0-9_-]{8,64}$(?!\n)")]
GatewayId = Annotated[str, Meta(pattern=r"^[A-Za-z0-9_.-]{1,64}$(?!\n)")]
ClientKey = Annotated[str, Meta(pattern=r"^[A-Za-z0-9_.:-]{1,64}$(?!\n)")]
B64Url32 = Annotated[str, Meta(pattern=r"^[A-Za-z0-9_-]{43}$(?!\n)")]
SeqEpoch = Annotated[str, Meta(pattern=r"^(db-[0-9a-f]{32})?$(?!\n)")]
ChannelMode = Annotated[str, Meta(pattern=r"^[a-z0-9_-]{1,32}$(?!\n)")]
SdkTag = Annotated[str, Meta(pattern=r"^[ -~]{0,64}$(?!\n)")]
Symbol = Annotated[str, Meta(min_length=1, max_length=32)]
ShortStr = Annotated[str, Meta(max_length=32)]
TradingDay = Annotated[str, Meta(pattern=r"^\d{8}$(?!\n)")]
OptDate = Annotated[str, Meta(pattern=r"^(\d{8})?$(?!\n)")]
OptDateTime = Annotated[str, Meta(pattern=r"^(\d{8}(\d{6})?)?$(?!\n)")]
MarketCode = Annotated[str, Meta(pattern=r"^[A-Z]{2,4}$(?!\n)")]
ClientMaxFrameBytes = Annotated[int, Meta(ge=MIN_CLIENT_MAX_FRAME_BYTES, le=MAX_CLIENT_MAX_FRAME_BYTES)]
MaxAgeMs = Annotated[int, Meta(ge=0, le=86400000)]

Codec = Literal["json", "msgpack"]
CbType = Literal["none", "qgw-cert-sha256", "qgw-curve-server-key"]
EventType = Literal["ack", "order_update", "trade"]
Period = Literal["tick", "1m", "5m", "15m", "30m", "60m", "1d", "1w", "1mon", "1q", "1hy", "1y"]
DividendType = Literal["none", "front", "back", "front_ratio", "back_ratio"]
ByeCode = Literal["E_SESSION_REPLACED", "E_SESSION_CLOSED", "E_PAYLOAD_TOO_LARGE"]
ByeReason = Literal["replaced", "superseded", "server_stop", "revoked", "event_too_large"]
BusyReason = Literal["inflight", "rate", "agent_busy", "stopping"]
ConflictReason = Literal["conflict", "conflict_out_of_scope"]

PERIODS: tuple[str, ...] = get_args(Period)
DIVIDEND_TYPES: tuple[str, ...] = get_args(DividendType)
SUPPORTED_CHANNEL_MODES: tuple[str, ...] = ("multiplexed", "split")

# Allowed (bye.code, bye.reason) combinations (D18); only event_too_large carries data={acc, seq}.
BYE_COMBINATIONS: frozenset[tuple[str, str]] = frozenset(
    {
        (E_SESSION_REPLACED, "replaced"),
        (E_SESSION_CLOSED, "superseded"),
        (E_SESSION_CLOSED, "server_stop"),
        (E_SESSION_CLOSED, "revoked"),
        (E_PAYLOAD_TOO_LARGE, "event_too_large"),
    }
)


# ---------------------------------------------------------------------------------------------- handshake


class Challenge(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``challenge.p`` (server -> client, JSON only)."""

    proto: Annotated[str, Meta(min_length=1, max_length=32)]
    gateway_id: GatewayId
    server_nonce: B64Url32
    codecs: Annotated[list[Codec], Meta(min_length=1, max_length=2)]
    cb_type: CbType
    auth: Annotated[list[ShortStr], Meta(min_length=1, max_length=8)]


class Hello(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``hello.p`` (client -> server, JSON only); ``null`` optional fields are identical to omission."""

    strategy_id: StrategyId
    client_instance_id: ClientInstanceId
    client_nonce: B64Url32
    accounts: Annotated[list[AccountId], Meta(min_length=1, max_length=64)] | None = None
    last_seq_map: Annotated[dict[AccountId, SeqCursor], Meta(max_length=64)] | None = None
    seq_epoch: SeqEpoch | None = None
    codecs: Annotated[list[Codec], Meta(min_length=1, max_length=2)]
    channel_mode: ChannelMode | None = None
    max_frame_bytes: ClientMaxFrameBytes | None = None
    sdk: SdkTag | None = None
    proof: B64Url32


class HelloAck(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``hello_ack.p``; every field except ``server_us`` is covered by ``server_proof``."""

    session_id: Annotated[str, Meta(min_length=1, max_length=64)]
    codec: Codec
    gateway_id: GatewayId
    seq_epoch: SeqEpoch
    accounts: list[AccountId]
    can_trade: bool
    observe_all: bool
    hb_interval_ms: PosInt64
    hb_timeout_ms: PosInt64
    max_frame_bytes: PosInt64
    server_us: Int64
    server_proof: B64Url32


# ---------------------------------------------------------------------------------------------- session messages


class ByeEventTooLargeData(msgspec.Struct, kw_only=True, omit_defaults=True):
    acc: AccountId
    seq: NonNegInt64


class Bye(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``bye.p`` — last HI frame of a server-initiated session close (D18 reason table)."""

    code: ByeCode
    reason: ByeReason
    data: ByeEventTooLargeData | None = None


class HbServer(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Server ``hb.p``: per-account head of the session's own events; ``account_heads`` only with observe_all."""

    owner_heads: dict[AccountId, NonNegInt64]
    account_heads: dict[AccountId, NonNegInt64] | None = None


class HbClient(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Client ``hb.p``: processed cursors (metrics only)."""

    last_seq_map: Annotated[dict[AccountId, SeqCursor], Meta(max_length=64)] | None = None


class ReplayDoneP(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``replay_done.p`` (envelope carries ``acc`` and ``seq``)."""

    owner_head: NonNegInt64


class AccountStatusDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``account_status.p`` and ``get_account_status`` element; ``ts_us`` is display-only."""

    account_id: AccountId
    account_type: AccountType
    readiness: AccountReadiness
    state_ver: NonNegInt64
    ts_us: Int64


class EventRecordDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``read_events`` element; ``payload`` is AckPayload/OrderSnapshot/TradeReport chosen by ``type``."""

    account_id: AccountId
    seq: NonNegInt64
    pseq: NonNegInt64
    own: str | None = None
    type: EventType
    order_uid: PosInt64 | None = None
    ts_us: Int64
    payload: msgspec.Raw


class RpcReqHead(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Envelope constraints of ``rpc_req`` (``id`` and ``m``); ``p`` is the method's params Struct."""

    id: RpcId
    m: Annotated[str, Meta(min_length=1, max_length=64)]


# ---------------------------------------------------------------------------------------------- error data


class InvalidParamData(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``E_INVALID_PARAM`` data: offending field and/or the supported value set."""

    field: str | None = None
    supported: list[str] | None = None


class ForbiddenData(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``E_FORBIDDEN`` data: ``unexpected`` accounts (handshake) or ``reason`` (e.g. ``max_quote_symbols``)."""

    unexpected: list[str] | None = None
    reason: str | None = None


class SessionQuarantinedData(msgspec.Struct, kw_only=True, omit_defaults=True):
    retry_after_ms: NonNegInt64


class BusyData(msgspec.Struct, kw_only=True, omit_defaults=True):
    reason: BusyReason


class IdempotencyConflictData(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``E_IDEMPOTENCY_CONFLICT`` data discriminated by ``reason``.

    ``conflict_out_of_scope`` carries nothing else; ``conflict`` carries ``existing`` (place_order) or
    ``existing_order_uid`` + ``cancel_uid`` (client_cancel_id).
    """

    reason: ConflictReason
    existing: OrderSnapshot | None = None
    existing_order_uid: PosInt64 | None = None
    cancel_uid: PosInt64 | None = None


# Error code -> e.data shape; codes not listed carry no data.
ERROR_DATA_TYPES: Mapping[str, type[msgspec.Struct]] = MappingProxyType(
    {
        E_INVALID_PARAM: InvalidParamData,
        E_FORBIDDEN: ForbiddenData,
        E_SESSION_QUARANTINED: SessionQuarantinedData,
        E_BUSY: BusyData,
        E_IDEMPOTENCY_CONFLICT: IdempotencyConflictData,
    }
)


# ---------------------------------------------------------------------------------------------- northbound views


class NbInstrumentDetail(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``InstrumentDetail`` without ``raw``."""

    symbol: str
    exchange: str
    name: str | None = None
    instrument_class: str | None = None
    price_tick_e4: int | None = None
    up_limit_e4: int | None = None
    down_limit_e4: int | None = None
    pre_close_e4: int | None = None
    float_volume: int | None = None
    total_volume: int | None = None
    open_date: str | None = None
    expire_date: str | None = None
    suspended: bool | None = None


class NbEtfInfo(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``EtfInfo`` without ``constituents_raw``."""

    symbol: str
    exchange: str
    stocks_count: int
    pr_code: str | None = None
    pre_trading_day: str | None = None
    nav_e4: int | None = None
    nav_per_cu_e4: int | None = None
    cash_balance_e4: int | None = None
    est_cash_e4: int | None = None
    max_cash_ratio_bp: int | None = None
    report_unit_qty: int | None = None
    creation_limit_qty: int | None = None
    redemption_limit_qty: int | None = None
    enable_creation: bool | None = None
    enable_redemption: bool | None = None


class NbDownloadJob(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``DownloadJob`` without ``agent_id``."""

    job_id: str
    state: str
    total: int
    done: int
    failed: list[list[str]]
    queued_us: int
    started_us: int | None = None
    finished_us: int | None = None


class NbMarketTable(msgspec.Struct, kw_only=True, omit_defaults=True):
    """QMT raw market-data table (raw-table exception: finite float64 cells, NaN/Inf -> null)."""

    columns: list[str]
    index: list[Any]
    rows: list[list[Any]]


class NbMarketData(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``get_market_data`` result: ``MarketDataResult`` without ``source_agent_id``."""

    data: dict[str, NbMarketTable]


class SnapshotEntryDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    q: QuoteSnapshot | None = None
    age_ms: NonNegInt64 | None = None
    stale: bool


class CancelSummaryDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    order_uid: int
    cancel_uid: int
    cancel_state: CancelState


# ---------------------------------------------------------------------------------------------- RPC: trade


class PlaceOrderParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``place_order`` (owner is always the session strategy; payload owner fields are ignored)."""

    account_id: AccountId
    client_order_id: ClientKey
    biz: OrderBiz
    symbol: Symbol | None = None
    qty: PosInt64 | None = None
    amount_e4: PosInt64 | None = None
    price_type: PriceType = PriceType.LIMIT
    price_e4: PosInt64 | None = None
    protect_price_e4: PosInt64 | None = None
    tags: Annotated[dict[ShortStr, ShortStr], Meta(max_length=8)] | None = None
    takeover_id: ClientKey | None = None
    round: NonNegInt64 | None = None


class PlaceOrderResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    order: OrderSnapshot
    ack_seq: int | None = None
    duplicate: bool


class CancelOrderParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``cancel_order``: exactly one of ``order_uid`` / ``client_order_id`` (checked by the Hub)."""

    account_id: AccountId
    order_uid: PosInt64 | None = None
    client_order_id: ClientKey | None = None
    client_cancel_id: ClientKey | None = None


class CancelOrderResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    cancel_uid: int
    order: OrderSnapshot
    cancel_state: CancelState
    ack_seq: int | None = None


class CancelAllParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId | None = None
    symbol: Symbol | None = None


class CancelAllResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Non-polymorphic ``cancel_all`` result: ``cancelled`` is always an array (``order_uid`` ascending).

    Untruncated: ``truncated=false`` and ``cancelled_count == len(cancelled)``; truncated to fit the client frame
    limit: the longest prefix (possibly empty), exact ``cancelled_count`` and ``truncated=true``.
    """

    cancelled: list[CancelSummaryDTO]
    cancelled_count: NonNegInt64
    skipped: NonNegInt64
    truncated: bool


# ---------------------------------------------------------------------------------------------- RPC: read


class GetOrderParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    order_uid: PosInt64


class GetOrderResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    order: OrderSnapshot


class QueryOrdersAsOfDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Per-account event-sequence watermark returned by ``query_orders`` when ``after_uid``/``client_order_ids`` set."""

    owner_seq: NonNegInt64
    ts_us: Int64


class QueryOrdersParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId | None = None
    strategy_id: StrategyId | None = None
    symbol: Symbol | None = None
    trading_day: TradingDay | None = None
    states: Annotated[list[OrderState], Meta(max_length=16)] | None = None
    limit: Annotated[int, Meta(ge=1, le=1000)] = 100
    offset: Annotated[int, Meta(ge=0, le=100000)] = 0
    after_uid: NonNegInt64 | None = None
    client_order_ids: Annotated[list[ClientKey], Meta(min_length=1, max_length=100)] | None = None
    include_unproven: bool = False


class QueryOrdersResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    orders: list[OrderSnapshot]
    as_of: dict[AccountId, QueryOrdersAsOfDTO] | None = None


class QueryTradesParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId | None = None
    order_uid: PosInt64 | None = None
    strategy_id: StrategyId | None = None
    symbol: Symbol | None = None
    trading_day: TradingDay | None = None
    limit: Annotated[int, Meta(ge=1, le=1000)] = 100
    offset: Annotated[int, Meta(ge=0, le=100000)] = 0


class QueryTradesResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    trades: list[TradeReport]


class GetAssetParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    max_age_ms: MaxAgeMs = 1000
    with_req_start: bool = False


class GetAssetResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Exactly one of ``stock`` / ``credit`` is present, matching ``account_type``."""

    account_type: AccountType
    stock: StockAsset | None = None
    credit: CreditAsset | None = None
    req_start_us: Int64 | None = None
    link_epoch: NonNegInt64 | None = None
    stale: bool | None = None


class GetPositionsParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    max_age_ms: MaxAgeMs = 1000
    with_req_start: bool = False


class GetPositionsResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    positions: list[Position]
    req_start_us: Int64 | None = None
    link_epoch: NonNegInt64 | None = None
    stale: bool | None = None


class GetDebtsParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    max_age_ms: MaxAgeMs = 1000


class GetDebtsResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    debts: list[CreditDebt]


class GetAccountStatusParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    pass


class GetAccountStatusResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    accounts: list[AccountStatusDTO]


class ReadEventsParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    after_seq: NonNegInt64
    limit: Annotated[int, Meta(ge=1, le=500)] = 500
    owner: StrategyId | None = None


class ReadEventsResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    events: list[EventRecordDTO]


class SysPingParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    pass


class SysPingResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    server_us: Int64


# ------------------------------------------------------------------------------------- RPC: account catalog

DISCOVERY_STATUS_FILTERS: tuple[str, ...] = ("pending", "ignored", "approved", "all")
CatalogSource = Literal["CONFIG", "APPROVED"]
MappingStateLit = Literal["ACTIVE", "REVOKED"]
DiscoveryStatusLit = Literal["PENDING", "IGNORED", "APPROVED"]
EffectiveDiscoveryStatusLit = Literal[
    "PENDING",
    "IGNORED",
    "CONFIGURED",
    "APPROVED_PENDING_RESTART",
    "APPROVED_ACTIVE",
]
RegisterStateLit = Literal["ACCEPTED", "REJECTED_ACCOUNT_MISMATCH", "NONE"]
AgentId = Annotated[str, Meta(min_length=1, max_length=64)]
MaskedBrokerAccount = Annotated[str, Meta(pattern=r"^\*\*\*\*[A-Za-z0-9_.-]{1,4}$(?!\n)")]


class GetAccountMappingsParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    include_revoked: bool = False
    agent_id: AgentId | None = None


class AccountMappingDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    account_type: AccountType
    provider: str
    agent_id: str
    broker_account_mask: MaskedBrokerAccount
    source: CatalogSource
    state: MappingStateLit | None = None
    effective: bool
    pending_restart: bool
    readiness: AccountReadiness | None = None
    risk_configured: bool
    in_scope: bool
    updated_us: Int64 | None = None


class GetAccountMappingsResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    mappings: list[AccountMappingDTO]
    server_us: Int64


class GetDiscoveredAccountsParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    status: Literal["pending", "ignored", "approved", "all"] = "pending"
    agent_id: AgentId | None = None


class DiscoveredAccountDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    discovery_id: NonNegInt64
    agent_id: str
    provider: str
    broker_account_mask: MaskedBrokerAccount
    trust: Literal["UNVERIFIED"]
    declared_account_types: list[AccountType]
    present: bool
    stale: bool
    first_seen_us: Int64
    last_reported_us: Int64
    status: DiscoveryStatusLit
    effective_status: EffectiveDiscoveryStatusLit
    mapped_account_id: AccountId | None = None
    mapped_account_type: AccountType | None = None
    mapping_source: CatalogSource | None = None
    type_report_mismatch: bool


class DiscoveryAgentDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    agent_id: str
    provider: str
    connected: bool
    register_state: RegisterStateLit
    last_register_us: Int64 | None = None
    missing: NonNegInt64
    unexpected: NonNegInt64


class GetDiscoveredAccountsResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    agents: list[DiscoveryAgentDTO]
    items: list[DiscoveredAccountDTO]
    server_us: Int64


# ------------------------------------------------------------------------------------- RPC: quotes & reference data

Symbols500 = Annotated[list[Symbol], Meta(min_length=1, max_length=500)]


class SubscribeQuotesParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbols: Symbols500
    level: QuoteLevel = QuoteLevel.LEVEL_1


class SubscribeQuotesResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``subscribed`` and ``failed`` are disjoint."""

    subscribed: list[str]
    newly_subscribed: list[str]
    failed: dict[str, str]


class UnsubscribeQuotesParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbols: Symbols500
    level: QuoteLevel = QuoteLevel.LEVEL_1


class UnsubscribeQuotesResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    unsubscribed: list[str]


class GetSnapshotParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbols: Symbols500
    level: QuoteLevel = QuoteLevel.LEVEL_1
    fallback: bool = False


class GetSnapshotResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    entries: dict[str, SnapshotEntryDTO]


class GetInstrumentDetailParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbol: Symbol
    max_age_s: Annotated[int, Meta(ge=0, le=86400)] = 3600


class GetInstrumentDetailResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    detail: NbInstrumentDetail


class GetMarketDataParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    """``count`` is -1 or 1..100000 (0 is rejected by the Hub); ``count=-1`` requires ``start_time``."""

    symbols: Annotated[list[Symbol], Meta(min_length=1, max_length=50)]
    period: Period
    start_time: OptDateTime = ""
    end_time: OptDateTime = ""
    count: Annotated[int, Meta(ge=-1, le=100000)] = -1
    fields: Annotated[list[ShortStr], Meta(max_length=32)] | None = None
    dividend_type: DividendType = "none"
    fill_data: bool = True


class DownloadHistoryDataParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbols: Symbols500
    period: Period
    start_date: TradingDay
    end_date: TradingDay


class DownloadStatusParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    job_id: Annotated[str, Meta(min_length=1, max_length=64)]


class DownloadJobResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    job: NbDownloadJob


class GetEtfInfoParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Only ``symbol``: the Gateway always queries without constituents (``include_stocks`` is not a field)."""

    symbol: Symbol


class GetEtfInfoResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    etf: NbEtfInfo


class GetEtfValuationParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbols: Symbols500


class GetEtfValuationResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    valuations: dict[str, EtfValuation]


class GetBondInfoParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbol: Symbol


class GetBondInfoResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    bond: BondDetail


class GetSectorListParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    category: Annotated[str, Meta(max_length=64)] = ""


class GetSectorListResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    sectors: list[str]


class GetSectorStocksParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    sector: Annotated[str, Meta(min_length=1, max_length=64)]


class GetSectorStocksResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbols: list[str]


class GetDividFactorsParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Empty ``start_date``/``end_date`` leave that end unbounded."""

    symbol: Symbol
    start_date: OptDate = ""
    end_date: OptDate = ""


class GetDividFactorsResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    factors: list[DividendFactor]


class GetTradingDatesParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    market: MarketCode
    start_date: TradingDay
    end_date: TradingDay


class GetTradingDatesResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    dates: list[str]


class GetQuoteChannelParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    pass


class GetQuoteChannelResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    url: str
    server_curve_public_key: str | None = None
    topic_prefix: str
    hb_topic: str
    codec: Codec
    hb_interval_ms: Annotated[int, Meta(ge=200, le=10000)]


# ----------------------------------------------------------------- RPC: strategy runtime & allocation (v3, B6)

AccountPolicyModeLit = Literal["exclusive", "shared", "none"]


class AccountPolicyDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    mode: AccountPolicyModeLit
    self_trade: bool
    daily_actions_limited: bool


class EffectiveCalendarDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    trading_day: TradingDay
    is_trading_day: bool | None = None
    order_windows: list[str]
    no_cancel_windows: list[str]
    ts_us: Int64


class GetSessionPolicyParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    with_config: bool = False


class GetSessionPolicyResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    cancel_on_disconnect: bool
    disconnect_grace_ms: NonNegInt64
    duplicate_session: str
    takeover_required: bool
    managed: bool
    session_guard: str
    account_modes: dict[AccountId, AccountPolicyDTO]
    daily_actions_limited: dict[AccountId, bool]
    effective_calendar: EffectiveCalendarDTO
    config_rev: NonNegInt64 | None = None
    config: dict[str, Any] | None = None


class GetAllocationParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    owner: StrategyId | None = None


class AllocFreezeDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbol: str
    reason: str
    side: str
    ts_us: Int64


class AllocUnprovenDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    order_uid: PosInt64
    symbol: str
    side: str
    unproven_qty: NonNegInt64
    reason: str | None = None


class AllocPositionDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbol: str
    total_qty: Int64
    sellable_qty: Int64
    reserved_sell_qty: NonNegInt64
    free_sellable_qty: Int64
    cost_e4: Int64


class AllocCreditAccountDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    fin_quota_available_e4: Int64 | None = None
    available_margin_e4: Int64 | None = None
    maintenance_ratio_bp: Int64 | None = None
    risk_rev: NonNegInt64 = 0
    blocks: list[str] = msgspec.field(default_factory=list)


class AllocCreditDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    fin_limit_e4: Int64 | None = None
    principal_debt_e4: Int64 | None = None
    interest_e4: Int64 | None = None
    fee_e4: Int64 | None = None
    pending_net_e4: Int64 | None = None
    free_limit_e4: Int64 | None = None
    cover_e4: Int64 | None = None
    account: AllocCreditAccountDTO
    ready: bool


class GetAllocationResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: AccountId
    owner: StrategyId
    owner_version: NonNegInt64
    owner_seq: NonNegInt64
    ts_us: Int64
    account_day: TradingDay
    ready: bool
    not_ready_reason: str | None = None
    cash_e4: Int64
    reserved_cash_e4: NonNegInt64
    free_cash_e4: Int64
    frozen: list[AllocFreezeDTO]
    unproven: list[AllocUnprovenDTO]
    positions: list[AllocPositionDTO]
    credit: AllocCreditDTO | None = None


class TakeoverUnresolvedItemDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    client_order_id: ClientKey
    account_id: AccountId
    symbol: Symbol
    side: Literal["BUY", "SELL"]
    qty: PosInt64
    price_e4: NonNegInt64


class TakeoverIntentStatusDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    client_order_id: ClientKey
    state: str


class ConfirmTakeoverParams(msgspec.Struct, kw_only=True, omit_defaults=True):
    session_id: Annotated[str, Meta(min_length=1, max_length=64)]
    takeover_id: ClientKey
    run_id: Annotated[str, Meta(min_length=1, max_length=64)] | None = None
    basis: dict[str, Any] = msgspec.field(default_factory=dict)
    adopt_uids: Annotated[list[PosInt64], Meta(max_length=2000)] = msgspec.field(default_factory=list)
    unresolved: Annotated[list[TakeoverUnresolvedItemDTO], Meta(max_length=100)] = msgspec.field(default_factory=list)
    unresolved_total: NonNegInt64 = 0
    batch_seq: PosInt64 = 1


class ConfirmTakeoverResultDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    accepted: bool
    reason: str | None = None
    takeover_id: ClientKey
    round: NonNegInt64
    missing_uids: list[PosInt64] = msgspec.field(default_factory=list)
    missing_count: NonNegInt64 = 0
    intents: list[TakeoverIntentStatusDTO] = msgspec.field(default_factory=list)
    collected_unresolved: NonNegInt64 = 0
    unresolved_total: NonNegInt64 = 0
    replayed: bool = False


# ---------------------------------------------------------------------------------------------- catalogs

# Method -> (params, result) in D17 order (32 methods). northbound/rpc.py carries the dispatch metadata.
RPC_TYPES: Mapping[str, tuple[type[msgspec.Struct], type[msgspec.Struct]]] = MappingProxyType(
    {
        "place_order": (PlaceOrderParams, PlaceOrderResultDTO),
        "cancel_order": (CancelOrderParams, CancelOrderResultDTO),
        "cancel_all": (CancelAllParams, CancelAllResultDTO),
        "get_order": (GetOrderParams, GetOrderResultDTO),
        "query_orders": (QueryOrdersParams, QueryOrdersResultDTO),
        "query_trades": (QueryTradesParams, QueryTradesResultDTO),
        "get_asset": (GetAssetParams, GetAssetResultDTO),
        "get_positions": (GetPositionsParams, GetPositionsResultDTO),
        "get_debts": (GetDebtsParams, GetDebtsResultDTO),
        "get_account_status": (GetAccountStatusParams, GetAccountStatusResultDTO),
        "read_events": (ReadEventsParams, ReadEventsResultDTO),
        "subscribe_quotes": (SubscribeQuotesParams, SubscribeQuotesResultDTO),
        "unsubscribe_quotes": (UnsubscribeQuotesParams, UnsubscribeQuotesResultDTO),
        "get_snapshot": (GetSnapshotParams, GetSnapshotResultDTO),
        "get_instrument_detail": (GetInstrumentDetailParams, GetInstrumentDetailResultDTO),
        "get_market_data": (GetMarketDataParams, NbMarketData),
        "download_history_data": (DownloadHistoryDataParams, DownloadJobResultDTO),
        "download_status": (DownloadStatusParams, DownloadJobResultDTO),
        "get_etf_info": (GetEtfInfoParams, GetEtfInfoResultDTO),
        "get_etf_valuation": (GetEtfValuationParams, GetEtfValuationResultDTO),
        "get_bond_info": (GetBondInfoParams, GetBondInfoResultDTO),
        "get_sector_list": (GetSectorListParams, GetSectorListResultDTO),
        "get_sector_stocks": (GetSectorStocksParams, GetSectorStocksResultDTO),
        "get_divid_factors": (GetDividFactorsParams, GetDividFactorsResultDTO),
        "get_trading_dates": (GetTradingDatesParams, GetTradingDatesResultDTO),
        "get_quote_channel": (GetQuoteChannelParams, GetQuoteChannelResultDTO),
        "sys.ping": (SysPingParams, SysPingResultDTO),
        "get_account_mappings": (GetAccountMappingsParams, GetAccountMappingsResultDTO),
        "get_discovered_accounts": (GetDiscoveredAccountsParams, GetDiscoveredAccountsResultDTO),
        "get_session_policy": (GetSessionPolicyParams, GetSessionPolicyResultDTO),
        "get_allocation": (GetAllocationParams, GetAllocationResultDTO),
        "confirm_takeover": (ConfirmTakeoverParams, ConfirmTakeoverResultDTO),
    }
)

# Message type -> ``p`` type. ``hb`` differs per direction; ``resync`` and ``auth_fail`` carry no ``p``;
# ``rpc_req``/``rpc_resp`` use the per-method types of ``RPC_TYPES``.
MESSAGE_TYPES: Mapping[str, type[msgspec.Struct] | None] = MappingProxyType(
    {
        "challenge": Challenge,
        "hello": Hello,
        "hello_ack": HelloAck,
        "auth_fail": None,
        "bye": Bye,
        "hb.server": HbServer,
        "hb.client": HbClient,
        "ack": AckPayload,
        "order_update": OrderSnapshot,
        "trade": TradeReport,
        "replay_done": ReplayDoneP,
        "resync": None,
        "quote": QuoteSnapshot,
        "account_status": AccountStatusDTO,
    }
)

# Envelope-level constraints (not ``p``): ``rpc_req`` carries ``id``/``m`` checked by ``RpcReqHead``.
ENVELOPE_TYPES: Mapping[str, type[msgspec.Struct]] = MappingProxyType({"rpc_req": RpcReqHead})


def _schema_types() -> list[Any]:
    out: list[Any] = []
    for t in (*MESSAGE_TYPES.values(), *ENVELOPE_TYPES.values()):
        if t is not None and t not in out:
            out.append(t)
    for params, result in RPC_TYPES.values():
        for t in (params, result):
            if t not in out:
                out.append(t)
    for t in ERROR_DATA_TYPES.values():
        if t not in out:
            out.append(t)
    return out


def nb_wire_schema_json() -> bytes:
    """Deterministic language-neutral JSON Schema of every top-level northbound wire type (D2)."""
    types = _schema_types()
    _, defs = msgspec.json.schema_components(types, ref_template="#/$defs/{name}")

    def ref(t: type[msgspec.Struct] | None) -> str | None:
        return None if t is None else f"#/$defs/{t.__name__}"

    doc = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "qgw-nb/1 northbound wire types",
        "$defs": defs,
        "x-qgw-messages": {name: ref(t) for name, t in MESSAGE_TYPES.items()},
        "x-qgw-envelope": {name: ref(t) for name, t in ENVELOPE_TYPES.items()},
        "x-qgw-methods": {m: {"params": ref(p), "result": ref(r)} for m, (p, r) in RPC_TYPES.items()},
        "x-qgw-error-data": {code: ref(t) for code, t in ERROR_DATA_TYPES.items()},
    }
    return (json.dumps(doc, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
