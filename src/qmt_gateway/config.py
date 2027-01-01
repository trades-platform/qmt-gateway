"""Language-neutral YAML configuration loader: safe_load -> AST env expand -> msgspec strict convert (§11)."""

from __future__ import annotations

import errno
import hashlib
import importlib.util
import ipaddress
import json
import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

import msgspec
import yaml

from qmt_gateway.constants import NB_SCHEMES
from qmt_gateway.domain.accounts import ACCOUNT_ID_RE, PROVIDER_RE, AccountRef
from qmt_gateway.domain.enums import AccountType, InstrumentClass
from qmt_gateway.domain.money import ratio_str_to_bp, to_e4
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.storage.db import canonical_db_path
from qmt_gateway.transport.proxy import ProxySettings, parse_cidrs
from qmt_gateway.transport.spi import (
    Endpoint,
    ZmqQuotePublisherSettings,
    ZmqServerSettings,
    is_canonical_loopback_literal,
)
from qmt_gateway.transport.tls import TlsServerSettings, material_path_error
from qmt_gateway.transport.unix import UNIX_URL_MAX_BYTES, UnixSettings, validate_unix_endpoint
from qmt_gateway.transport.ws import WsSettings

_ENV_PATTERN = re.compile(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")
_B36_SINGLE_RE = re.compile(r"^[0-9A-Z]$")
_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
_RANGE_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)-([01]\d|2[0-3]):([0-5]\d)$")

# ---- northbound / strategies (design D6, D19) ----
STRATEGY_ID_RE = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,63}")
SECRET_RE = re.compile(r"[A-Za-z0-9_-]{43,256}")  # tools/gen_token.py output format
SECRET_MIN_DISTINCT_CHARS = 16
GATEWAY_ID_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
WORKBENCH_STRATEGY_PREFIX = "wb_"
WORKER_STRATEGY_PREFIX = "wk_"  # only for new strategies: older databases may contain some
_SHA256_HEX_RE = re.compile(r"[0-9a-f]{64}")
_Z85_KEY_RE = re.compile(r"^[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}$")
_UNIX_MODE_RE = re.compile(r"0?[0-7]{3}")
_NB_TCP_LIKE = frozenset({"tcp", "tls", "ws", "wss", "zmq+tcp", "zmqpub+tcp"})
_NB_PLAINTEXT = frozenset({"tcp", "ws"})
_NB_TLS = frozenset({"tls", "wss"})
_NB_SECTION_SCHEMES: dict[str, frozenset[str]] = {
    "tls": frozenset({"tls", "wss"}),
    "ws": frozenset({"ws", "wss"}),
    "proxy": frozenset({"ws"}),
    "unix": frozenset({"unix"}),
    "npipe": frozenset({"npipe"}),
    "zmq": frozenset({"zmq+tcp"}),
    "tuning": frozenset({"tcp", "tls", "ws", "wss"}),
}
_TLS_CLIENT_AUTH = ("none", "optional", "required")
_TLS_MIN_VERSIONS = ("TLSv1_2", "TLSv1_3")
_NB_CODECS = ("json", "msgpack")
_EXPOSURES = ("local", "lan", "wan")
_MAX_PROXY_CERT_FILES = 4
_MAX_POOL_TOTAL_CONNECTIONS = 2048
_MIB = 1 << 20
# Names echoed in error messages: short enough that no valid credential (Agent token >= 32 chars,
# strategy/proxy secret >= 43 chars) can ever be reproduced by an error message.
_SAFE_NAME_RE = re.compile(r"[A-Za-z0-9_.-]{1,31}")
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

WINDOWS_RESERVED_DEVICE_NAMES: frozenset[str] = frozenset(
    {
        "con",
        "prn",
        "aux",
        "nul",
        "com1",
        "com2",
        "com3",
        "com4",
        "com5",
        "com6",
        "com7",
        "com8",
        "com9",
        "lpt1",
        "lpt2",
        "lpt3",
        "lpt4",
        "lpt5",
        "lpt6",
        "lpt7",
        "lpt8",
        "lpt9",
    }
)

YAML_STRATEGIES_ABSENT: str = "absent"
YAML_STRATEGIES_EMPTY_DIGEST: str = hashlib.sha256(b"{}").hexdigest()


def normalize_strategy_id(sid: str) -> str:
    """Windows-safe directory normalization: lowercase and strip trailing dots (R§2.1, §3.3)."""
    return sid.lower().rstrip(".")


def is_windows_reserved_sid(sid: str) -> bool:
    norm = normalize_strategy_id(sid)
    if not norm:
        return True
    base = norm.split(".", 1)[0]
    return norm in WINDOWS_RESERVED_DEVICE_NAMES or base in WINDOWS_RESERVED_DEVICE_NAMES


class DatabaseConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    path: str = "gateway.db"
    event_retention_days: int = 5
    backup_dir: str = ""


class ConnectionLimitsConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_total_connections: int = 256
    max_preauth_connections: int = 32
    max_connections_per_ip: int = 16


class AuthFailBanConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_failures: int = 5
    window_s: int = 60
    ban_s: int = 300


class FlapConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_replacements: int = 3
    window_s: int = 30
    quarantine_s: int = 60


class LinkChurnConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    enabled: bool = True
    threshold: int = 4  # short-lived TCP link losses within window_s that raise AGENT_LINK_CHURN
    window_s: int = 180
    short_lived_s: int = 60  # register -> loss lifetime counted as "short-lived"
    cooldown_s: int = 300  # min interval between AGENT_LINK_CHURN per agent; AGENT_OFFLINE coalesced meanwhile


class RpcTimeoutsConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    place_order: int = 3000
    cancel_order: int = 3000
    can_cancel_order: int = 2000
    query_orders: int = 10000
    query_trades: int = 10000
    query_positions: int = 5000
    query_account: int = 5000
    get_full_tick: int = 3000
    get_instrument_detail: int = 5000
    get_market_data: int = 30000
    # One RPC carries up to 500 symbols, each a sequential QMT host call on the Agent main thread.
    subscribe_quote: int = 15000
    unsubscribe_quote: int = 15000
    subscribe_whole_quote: int = 15000
    get_etf_iopv: int = 5000
    get_etf_info: int = 5000
    get_sector_list: int = 5000
    get_sector_stocks: int = 5000
    get_divid_factors: int = 5000
    get_trading_dates: int = 5000
    get_bond_info: int = 8000
    download_history_data: int = 3000
    download_status: int = 2000
    default: int = 5000

    def timeout_s(self, method: str) -> float:
        ms = getattr(self, method, self.default) if "." not in method else self.default
        return max(0.1, int(ms) / 1000.0)


class NpipeListenConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    backlog: int = 4  # pre-posted listening instances (1..16)
    buffer_bytes: int = 65536  # advisory in/out pipe buffer (4096..1048576)
    sddl: str = ""  # empty = auto DACL (SY/BA/run-as user, deny NU) + Medium integrity label
    close_linger_ms: int = 2000  # graceful close write-drain budget before abort (100..30000)


class AgentListenConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    endpoints: list[str]
    codec_preference: list[str] = msgspec.field(default_factory=lambda: ["json", "msgpack"])
    max_frame_bytes: int = 33554432
    hb_interval_ms: int = 1000
    hb_timeout_ms: int = 5000
    auth_timeout_ms: int = 3000
    limits: ConnectionLimitsConfig = msgspec.field(default_factory=ConnectionLimitsConfig)
    auth_fail_ban: AuthFailBanConfig = msgspec.field(default_factory=AuthFailBanConfig)
    duplicate_probe_timeout_ms: int = 500
    flap: FlapConfig = msgspec.field(default_factory=FlapConfig)
    link_churn: LinkChurnConfig = msgspec.field(default_factory=LinkChurnConfig)
    rpc_timeouts_ms: RpcTimeoutsConfig = msgspec.field(default_factory=RpcTimeoutsConfig)
    npipe: NpipeListenConfig = msgspec.field(default_factory=NpipeListenConfig)


class AgentEntryConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    provider: str
    auth_token: str


class AccountEntryConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    agent_id: str
    broker_account_id: str
    account_type: str
    direct_repay_symbol: str = ""
    maintenance_ratio_scale: float = 1.0


class PriceTypesConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    sh_best_enabled: bool = False
    market_requires_protect_price: list[str] = msgspec.field(default_factory=lambda: ["STAR"])


class OrdersConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    qmt_strategy_name: str = "QGW"
    broker_tag_prefix: str = "Q"
    remark_max_len: int = 24
    agent_place_ttl_ms: int = 5000
    credit_alias_plain_buy_sell: bool = True
    allow_latest_price: bool = False
    direct_repay_encoding: str = "amount_float_1102"
    price_types: PriceTypesConfig = msgspec.field(default_factory=PriceTypesConfig)
    max_order_qty: int = 1_000_000
    # >= observed broker cancel propagation (~1.9s, Issue #4) so a key-less resend never races the first cancel.
    cancel_resend_ms: int = 3000
    publish_external: bool = False


class ReconConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    grace_ms: int = 30000
    requery_ms: int = 5000
    confirm_queries: int = 3
    periodic_s: int = 300
    trading_hours: list[str] = msgspec.field(default_factory=lambda: ["09:15-11:30", "13:00-15:30"])
    eod_time: str = "15:40"
    day_rollover_time: str = "06:00"


class GlobalRiskConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    orders_per_sec: float = 200.0
    burst: int = 400
    blacklist: list[str] = msgspec.field(default_factory=list)


# Orders plus cancels per account and day. Exchanges treat 20000 a day as high-frequency trading, and actions outside
# the gateway are not counted, hence the margin.
DEFAULT_MAX_DAILY_ACTIONS = 15_000
DEFAULT_WARN_DAILY_ACTIONS = 12_000


class AccountRiskConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_order_qty: int | None = None
    max_order_notional_yuan: str | None = None
    max_daily_buy_notional_yuan: str | None = None
    max_gross_exposure_yuan: str | None = None
    max_open_orders: int | None = None
    orders_per_sec: float = 20.0
    burst: int = 40
    cancels_per_sec: float = 40.0
    max_price_deviation_bp: int | None = None
    market_slippage_bp: int = 200
    min_maintenance_ratio: str | None = None
    require_position_snapshot: bool = False
    blacklist: list[str] = msgspec.field(default_factory=list)
    warn_daily_actions: int | None = DEFAULT_WARN_DAILY_ACTIONS
    max_daily_actions: int | None = DEFAULT_MAX_DAILY_ACTIONS  # null: unlimited, live strategies then refuse to start
    warn_cancel_ratio_pct: int | None = None


class SelfTradeConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    mode: str = "off"  # "off" | "reject_crossable" | "reject_any"
    control_groups: list[list[str]] = msgspec.field(default_factory=list)


class RiskConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    global_cfg: GlobalRiskConfig = msgspec.field(name="global", default_factory=GlobalRiskConfig)
    count_buy_to_return_in_daily_buy: bool = False
    session_guard: str = "off"  # "off" | "enforce"
    self_trade: SelfTradeConfig = msgspec.field(default_factory=SelfTradeConfig)
    accounts: dict[str, AccountRiskConfig] = msgspec.field(default_factory=dict)

    def for_account(self, account_id: str) -> AccountRiskConfig:
        """Effective limits of an account, including one without an entry in ``risk.accounts``."""
        return self.accounts.get(account_id) or AccountRiskConfig()


class CalendarConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    order_windows: list[str] = msgspec.field(default_factory=lambda: ["09:15-11:30", "13:00-15:00"])
    no_cancel_windows: list[str] = msgspec.field(default_factory=lambda: ["09:20-09:25", "14:57-15:00"])


class CrashLoopConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_crashes: int = 5
    window_s: int = 300


class StrategyRunnerConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    # "auto" is truthy: never test this field directly, use ``resolve_strategy_runner``.
    enabled: bool | Literal["auto"] = "auto"
    state_root: str = ""
    python: str = ""
    restore_stagger_ms: int = 1000
    crash_loop: CrashLoopConfig = msgspec.field(default_factory=CrashLoopConfig)
    backoff_s: list[int] = msgspec.field(default_factory=lambda: [5, 10, 20, 40, 60])
    stop_grace_s: int = 20
    windows_job: str = "required"
    stderr_run_max_mb: int = 200
    takeover_timeout_s: int = 60
    cancel_job_per_sec: int = 20
    env_allowlist: list[str] = msgspec.field(default_factory=list)


class WorkerRunnerConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    # "auto" is truthy: never test this field directly, use ``resolve_worker_runner``.
    enabled: bool | Literal["auto"] = "auto"
    python: str = ""
    state_root: str = ""
    log_root: str = ""
    start_timeout_s: int = 60
    stop_grace_s: int = 15
    unresponsive_restart_s: int = 300
    backoff_s: list[int] = msgspec.field(default_factory=lambda: [5, 10, 20, 40, 60])
    crash_loop: CrashLoopConfig = msgspec.field(default_factory=CrashLoopConfig)
    log_segment_mb: int = 10
    log_max_segments: int = 20
    stderr_max_mb: int = 200
    runs_retention_days: int = 30
    env_allowlist: list[str] = msgspec.field(default_factory=list)
    windows_job: str = "required"


class AlertWebhookConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    type: str = "generic"  # wecom | dingtalk | feishu | generic
    url: str = ""
    min_level: str = "ERROR"  # INFO | WARNING | ERROR | CRITICAL
    timeout_s: int = 5


class AlertsConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    webhooks: list[AlertWebhookConfig] = msgspec.field(default_factory=list)
    daily_selfcheck_time: str = "09:00"


class MetricsStoreConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    enabled: bool = True
    path: str = ""  # "" = <database file>.metrics.db next to the database
    retention_days: int = 30
    max_bytes: int = 512 * 1024 * 1024
    min_free_bytes: int = 2 * 1024 * 1024 * 1024  # pause writing below this much free space
    resume_free_bytes: int = 3 * 1024 * 1024 * 1024


class MetricsAlertsConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    # 0 = off. None = 10, or 2 s above the place_order RPC timeout when that is longer (see ``unconfirmed_timeout_s``).
    unconfirmed_timeout_s: int | None = None


class MetricsConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    enabled: bool = True
    summary_log_s: int = 60  # 0 = off
    store: MetricsStoreConfig = msgspec.field(default_factory=MetricsStoreConfig)
    alerts: MetricsAlertsConfig = msgspec.field(default_factory=MetricsAlertsConfig)


class QuotesConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    source_agents: list[str] = msgspec.field(default_factory=list)
    sub_mode: str = "per_symbol"
    static_symbols: list[str] = msgspec.field(default_factory=list)
    unsubscribe_linger_s: float = 60.0
    stale_after_ms: int = 10000
    prefill_on_subscribe: bool = True


class LoggingConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    dir: str = ""
    level: str = "INFO"
    json: bool = True
    strategy_log_root: str = ""


# ------------------------------------------------------------------------------------- northbound (D19)


class NbTlsListenConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    cert_file: str
    key_file: str
    client_auth: str = "none"  # none | optional | required
    client_ca_file: str = ""
    crl_file: str = ""
    min_version: str = "TLSv1_3"  # TLSv1_2 only with exposure: lan
    require_alpn: bool = True

    def to_settings(self, reload_timeout_s: float) -> TlsServerSettings:
        return TlsServerSettings(
            cert_file=self.cert_file,
            key_file=self.key_file,
            client_auth=self.client_auth,
            client_ca_file=self.client_ca_file,
            crl_file=self.crl_file,
            min_version=self.min_version,
            require_alpn=self.require_alpn,
            reload_timeout_s=reload_timeout_s,
        )


class NbWsListenConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    allowed_origins: list[str] = msgspec.field(default_factory=list)
    max_handshake_bytes: int = 8192  # [1024, 65536]

    def to_settings(self) -> WsSettings:
        return WsSettings(allowed_origins=tuple(self.allowed_origins), max_handshake_bytes=self.max_handshake_bytes)


class NbProxyConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    trusted: list[str]  # loopback CIDRs only
    secret: str  # same format/strength rules as strategy secrets
    cert_files: list[str] = msgspec.field(default_factory=list)  # <= 4 edge certificate PEM files

    def to_settings(self, reload_timeout_s: float = 10.0) -> ProxySettings:
        return ProxySettings(
            trusted=tuple(self.trusted),
            secret=self.secret,
            cert_files=tuple(self.cert_files),
            reload_timeout_s=reload_timeout_s,
        )


class NbUnixListenConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    mode: str = "0600"  # octal string ^0?[0-7]{3}$ without "other" bits
    allowed_uids: list[int] = msgspec.field(default_factory=list)

    def to_settings(self) -> UnixSettings:
        return UnixSettings(mode=int(self.mode, 8), allowed_uids=tuple(self.allowed_uids))


class NbZmqCurveConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    public_key_file: str
    secret_key_file: str


class NbZmqListenConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    curve: NbZmqCurveConfig | None = None
    sndhwm: int = 1000
    rcvhwm: int = 1000
    heartbeat_ivl_ms: int = 1000

    def to_settings(
        self,
        *,
        hb_timeout_ms: int = 10000,
        client_curve_keys: tuple[tuple[str, str], ...] = (),
        listener_id: str = "zmq-nb",
        pool: str = "local",
    ) -> ZmqServerSettings:
        return ZmqServerSettings(
            public_key_file=self.curve.public_key_file if self.curve is not None else None,
            secret_key_file=self.curve.secret_key_file if self.curve is not None else None,
            sndhwm=self.sndhwm,
            rcvhwm=self.rcvhwm,
            heartbeat_ivl_ms=self.heartbeat_ivl_ms,
            hb_timeout_ms=hb_timeout_ms,
            client_curve_keys=client_curve_keys,
            listener_id=listener_id,
            pool=pool,
        )


class NbQuoteChannelConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    url: str
    exposure: str | None = None
    curve: NbZmqCurveConfig | None = None
    sndhwm: int = 10000
    hb_interval_ms: int = 1000
    max_subscribers: int = 256

    def endpoint(self) -> Endpoint:
        return Endpoint.parse(self.url)

    def pool(self) -> str:
        ep = self.endpoint()
        return "local" if is_canonical_loopback_literal(ep.host) else "remote"

    def effective_exposure(self) -> str:
        return self.exposure if self.exposure is not None and self.pool() == "remote" else "local"

    def to_settings(self, *, client_curve_keys: tuple[tuple[str, str], ...] = ()) -> ZmqQuotePublisherSettings:
        return ZmqQuotePublisherSettings(
            public_key_file=self.curve.public_key_file if self.curve is not None else None,
            secret_key_file=self.curve.secret_key_file if self.curve is not None else None,
            sndhwm=self.sndhwm,
            hb_interval_ms=self.hb_interval_ms,
            max_subscribers=self.max_subscribers,
            client_curve_keys=client_curve_keys,
            pool=self.pool(),
        )


class NbListenerTuning(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    sndbuf: int = 262144  # [16384, 8388608]
    lo_write_watermark: int = 65536
    hi_write_watermark: int = 1048576  # >= lo_write_watermark


class NbListenerConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    url: str
    exposure: str | None = None  # required lan|wan on tls/wss, proxied ws, non-loopback zmq+tcp; others are local
    tls: NbTlsListenConfig | None = None
    ws: NbWsListenConfig | None = None
    proxy: NbProxyConfig | None = None
    unix: NbUnixListenConfig | None = None
    npipe: NpipeListenConfig | None = None
    zmq: NbZmqListenConfig | None = None
    tuning: NbListenerTuning | None = None

    def endpoint(self) -> Endpoint:
        return Endpoint.parse(self.url)

    def pool(self) -> str:
        """Admission pool (D8/Z12): ``remote`` for tls/wss, proxied ws, and non-loopback zmq+tcp."""
        ep = self.endpoint()
        scheme = ep.scheme
        if scheme in _NB_TLS or (scheme == "ws" and self.proxy is not None):
            return "remote"
        if scheme == "zmq+tcp" and not is_canonical_loopback_literal(ep.host):
            return "remote"
        return "local"

    def effective_exposure(self) -> str:
        return self.exposure if self.exposure is not None and self.pool() == "remote" else "local"


class NbLocalPoolLimits(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_total_connections: int = 64
    max_preauth_connections: int = 16
    max_connections_per_source: int = 16


class NbRemotePoolLimits(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_total_connections: int = 256
    max_preauth_connections: int = 32
    max_connections_per_source: int = 8
    max_preauth_per_listener: int = 16


class NbLimitsConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    local: NbLocalPoolLimits = msgspec.field(default_factory=NbLocalPoolLimits)
    remote: NbRemotePoolLimits = msgspec.field(default_factory=NbRemotePoolLimits)


class NbAuthFailBanConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_failures: int = 5
    window_s: int = 60
    ban_s: int = 300
    max_tracked_sources: int = 16384


class NbSessionConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_inflight_rpcs: int = 64
    max_inflight_priority_rpcs: int = 16
    rpc_rate_per_s: float = 200.0
    rpc_burst: int = 400
    priority_rate_per_s: float = 50.0
    priority_burst: int = 100
    hi_queue_max_bytes: int = 16777216  # [1 MiB, 256 MiB]
    lo_max_keys: int = 10000  # [100, 16384]
    replay_hi_watermark_bytes: int = 1048576
    replay_batch_max_bytes: int = 1048576
    inbound_frames_per_turn: int = 256  # [16, 4096]
    inbound_bytes_per_turn: int = 1048576  # [65536, max(max_frame_bytes, 1 MiB)]
    inbound_misc_rate_per_s: float = 100.0
    inbound_misc_burst: int = 200
    close_flush_timeout_ms: int = 1000


class NbAgentBoundConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    light_concurrency: int = 8
    heavy_concurrency: int = 2


class NorthboundConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    gateway_id: str | None = None  # None -> "qgw-" + node_id
    listeners: list[NbListenerConfig] = msgspec.field(default_factory=list)  # [] -> northbound disabled
    codec_preference: list[str] = msgspec.field(default_factory=lambda: ["msgpack", "json"])
    hb_interval_ms: int = 1000  # [200, 10000]
    hb_timeout_ms: int = 10000  # [3 * hb_interval_ms, 120000]
    auth_timeout_ms: int = 5000  # [1000, 30000], from accept
    preauth_max_frame_bytes: int = 16384  # [4096, 65536]
    max_frame_bytes: int = 1048576  # [65536, 33554432] (inbound)
    limits: NbLimitsConfig = msgspec.field(default_factory=NbLimitsConfig)
    auth_fail_ban: NbAuthFailBanConfig = msgspec.field(default_factory=NbAuthFailBanConfig)
    duplicate_probe_timeout_ms: int = 1500  # >= hb_interval_ms + 500
    flap: FlapConfig = msgspec.field(default_factory=FlapConfig)
    session: NbSessionConfig = msgspec.field(default_factory=NbSessionConfig)
    frame_cache_max_bytes: int = 16777216  # >= session.replay_batch_max_bytes
    agent_bound: NbAgentBoundConfig = msgspec.field(default_factory=NbAgentBoundConfig)
    min_account_refresh_ms: int = 1000
    account_status_reconcile_s: int = 5  # [1, 60]
    account_status_refresh_s: int = 30  # [5, 300]
    startup_disconnect_grace_s: int = 30
    tls_reload_check_s: int = 60  # 0 = polling off (SIGHUP / API still work)
    tls_reload_timeout_s: int = 10
    quote_channel: NbQuoteChannelConfig | None = None


class StrategyConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    secret: str
    allowed_accounts: list[str]
    can_trade: bool  # mandatory, deliberately no default
    observe_all: bool = False
    allowed_ips: list[str] | None = None  # None = unrestricted; CIDRs or "local"
    tls_client_cert_sha256: list[str] = msgspec.field(default_factory=list)
    zmq_curve_public_keys: list[str] = msgspec.field(default_factory=list)
    cancel_on_disconnect: bool = False  # requires can_trade
    disconnect_grace_ms: int = 3000  # [500, 600000]
    duplicate_session: str = "reject"  # reject | replace
    max_quote_symbols: int = 2000  # [0, 20000]
    allow_download: bool = False


class GatewayConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    node_id: str
    timezone: str = "Asia/Shanghai"
    database: DatabaseConfig = msgspec.field(default_factory=DatabaseConfig)
    agent_listen: AgentListenConfig = msgspec.field(
        default_factory=lambda: AgentListenConfig(endpoints=["tcp://127.0.0.1:7101"])
    )
    agents: dict[str, AgentEntryConfig] = msgspec.field(default_factory=dict)
    accounts: dict[str, AccountEntryConfig] = msgspec.field(default_factory=dict)
    orders: OrdersConfig = msgspec.field(default_factory=OrdersConfig)
    recon: ReconConfig = msgspec.field(default_factory=ReconConfig)
    risk: RiskConfig = msgspec.field(default_factory=RiskConfig)
    quotes: QuotesConfig = msgspec.field(default_factory=QuotesConfig)
    logging: LoggingConfig = msgspec.field(default_factory=LoggingConfig)
    calendar: CalendarConfig = msgspec.field(default_factory=CalendarConfig)
    strategy_runner: StrategyRunnerConfig = msgspec.field(default_factory=StrategyRunnerConfig)
    worker_runner: WorkerRunnerConfig = msgspec.field(default_factory=WorkerRunnerConfig)
    alerts: AlertsConfig = msgspec.field(default_factory=AlertsConfig)
    metrics: MetricsConfig = msgspec.field(default_factory=MetricsConfig)
    northbound: NorthboundConfig | None = None
    strategies: dict[str, StrategyConfig] = msgspec.field(default_factory=dict)

    def northbound_gateway_id(self) -> str:
        if self.northbound is not None and self.northbound.gateway_id is not None:
            return self.northbound.gateway_id
        return f"qgw-{self.node_id}"

    def has_zmq_endpoints(self) -> bool:
        if self.northbound is None:
            return False
        if self.northbound.quote_channel is not None:
            return True
        return any(lc.url.partition(":")[0].lower() == "zmq+tcp" for lc in self.northbound.listeners)

    def secret_values(self) -> tuple[str, ...]:
        """Every configured credential (Agent tokens, strategy secrets, proxy secrets, webhook URLs) for redaction."""
        out = [ag.auth_token for ag in self.agents.values()]
        out.extend(st.secret for st in self.strategies.values())
        if self.northbound is not None:
            out.extend(lc.proxy.secret for lc in self.northbound.listeners if lc.proxy is not None)
        out.extend(wh.url for wh in self.alerts.webhooks if wh.url)
        return tuple(s for s in out if s)

    def build_account_refs(self) -> list[AccountRef]:
        refs: list[AccountRef] = []
        for acc_id, acc_cfg in self.accounts.items():
            agent_cfg = self.agents[acc_cfg.agent_id]
            refs.append(
                AccountRef(
                    account_id=acc_id,
                    provider=agent_cfg.provider,
                    agent_id=acc_cfg.agent_id,
                    broker_account_id=acc_cfg.broker_account_id,
                    account_type=AccountType(acc_cfg.account_type),
                    direct_repay_symbol=acc_cfg.direct_repay_symbol,
                    maintenance_ratio_scale=acc_cfg.maintenance_ratio_scale,
                )
            )
        return refs


def expand_env_in_tree(node: Any, env: Mapping[str, str]) -> Any:
    """Expand ${ENV:NAME} exclusively on string scalar values after YAML parsing (§11.1)."""
    if isinstance(node, str):
        def _sub(match: re.Match[str]) -> str:
            var = match.group(1)
            val = env.get(var)
            if val is None:
                raise ConfigError(f"missing env {var}")
            return val

        return _ENV_PATTERN.sub(_sub, node)
    if isinstance(node, list):
        return [expand_env_in_tree(item, env) for item in node]
    if isinstance(node, dict):
        return {k: expand_env_in_tree(v, env) for k, v in node.items()}
    return node


def _parse_hhmm(text: str, field_name: str) -> int:
    m = _HHMM_RE.match(text)
    if not m:
        raise ConfigError(f"{field_name} must be an HH:MM time")
    return int(m.group(1)) * 60 + int(m.group(2))


def _validate_trading_hours(ranges: list[str]) -> None:
    parsed: list[tuple[int, int]] = []
    for i, item in enumerate(ranges):
        m = _RANGE_RE.match(item)
        if not m:
            raise ConfigError(f"recon.trading_hours[{i}] must be an HH:MM-HH:MM range")
        start = int(m.group(1)) * 60 + int(m.group(2))
        end = int(m.group(3)) * 60 + int(m.group(4))
        if start >= end:
            raise ConfigError(f"recon.trading_hours[{i}]: start must be before end")
        parsed.append((start, end))
    parsed.sort()
    for i in range(1, len(parsed)):
        if parsed[i][0] < parsed[i - 1][1]:
            raise ConfigError("recon.trading_hours ranges must not overlap")


def _validate_nonneg_decimal_e4(value: str | None, field_name: str) -> None:
    if value is None:
        return
    parsed: int | None = None
    try:
        parsed = to_e4(value)
    except GatewayError:
        pass
    if parsed is None:
        raise ConfigError(f"{field_name} must be a decimal string with at most 4 fractional digits")
    if parsed < 0:
        raise ConfigError(f"{field_name} must be non-negative")


def _validate_npipe(np: NpipeListenConfig, where: str = "agent_listen.npipe") -> None:
    if not 1 <= np.backlog <= 16:
        raise ConfigError(f"{where}.backlog must be in [1, 16]")
    if not 4096 <= np.buffer_bytes <= 1 << 20:
        raise ConfigError(f"{where}.buffer_bytes must be in [4096, 1048576]")
    if not 100 <= np.close_linger_ms <= 30000:
        raise ConfigError(f"{where}.close_linger_ms must be in [100, 30000]")
    if np.sddl and (len(np.sddl) > 4096 or not np.sddl.isprintable() or not np.sddl.startswith(("D:", "O:", "G:"))):
        raise ConfigError(f"{where}.sddl must be a printable SDDL string starting with D:, O: or G:")


def _validate_link_churn(lc: LinkChurnConfig) -> None:
    if not 2 <= lc.threshold <= 100:
        raise ConfigError("agent_listen.link_churn.threshold must be in [2, 100]")
    if not 10 <= lc.window_s <= 3600:
        raise ConfigError("agent_listen.link_churn.window_s must be in [10, 3600]")
    if not 1 <= lc.short_lived_s <= lc.window_s:
        raise ConfigError("agent_listen.link_churn.short_lived_s must be in [1, window_s]")
    if not 30 <= lc.cooldown_s <= 86400:
        raise ConfigError("agent_listen.link_churn.cooldown_s must be in [30, 86400]")


# ------------------------------------------------------------------------------------ shared helpers


def _check_int_range(where: str, value: int, lo: int, hi: int) -> None:
    if not lo <= value <= hi:
        raise ConfigError(f"{where} must be in [{lo}, {hi}]")


def _check_rate(where: str, value: float, hi: float = 1_000_000.0) -> None:
    if not 0.0 < value <= hi:  # also rejects NaN
        raise ConfigError(f"{where} must be > 0 and <= {hi:.0f}")


def _value_error_reason(exc: ValueError) -> str:
    """Leading clause of a parser message, cut before any quoted or appended input."""
    reason = re.split(r": |['\"(]", str(exc), maxsplit=1)[0].strip()
    return reason or "invalid value"


def _parse_endpoint(url: str, where: str) -> Endpoint:
    reason = "invalid value"
    try:
        return Endpoint.parse(url)
    except ValueError as exc:
        reason = _value_error_reason(exc)
    raise ConfigError(f"{where}: invalid endpoint URL ({reason})") from None


def _is_canonical_ip_literal(host: str) -> bool:
    """D6 listener rule: ``str(ip_address(host)) == host``; IPv4-mapped and zoned IPv6 are rejected."""
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    if str(addr) != host:
        return False
    return not (isinstance(addr, ipaddress.IPv6Address) and (addr.ipv4_mapped is not None or addr.scope_id))


def _is_loopback_cidr(item: str) -> bool:
    try:
        (net,) = parse_cidrs([item])
    except ValueError:
        return False
    if isinstance(net, ipaddress.IPv6Network) and net.network_address.ipv4_mapped is not None:
        return False
    return net.is_loopback


def _is_cidr(item: str) -> bool:
    try:
        ipaddress.ip_network(item, strict=True)
    except ValueError:
        return False
    return True


def _unix_path_ok(ep: Endpoint) -> bool:
    try:
        validate_unix_endpoint(ep)
    except ConfigError:
        return False
    return True


def _check_secret(value: str, where: str) -> None:
    if not SECRET_RE.fullmatch(value):
        raise ConfigError(f"{where} must match ^[A-Za-z0-9_-]{{43,256}}$ (generate it with tools/gen_token.py)")
    if len(set(value)) < SECRET_MIN_DISTINCT_CHARS:
        raise ConfigError(f"{where} must contain at least {SECRET_MIN_DISTINCT_CHARS} distinct characters")


def _tcp_conflict(a: Endpoint, b: Endpoint) -> bool:
    """Same port and (equal address, or either side the wildcard of that family); host names always conflict."""
    if a.port == 0 or b.port == 0 or a.port != b.port:
        return False
    try:
        ia = ipaddress.ip_address(a.host)
        ib = ipaddress.ip_address(b.host)
    except ValueError:
        return True  # an Agent host name may resolve to any local address
    if ia.version != ib.version:
        return False
    return ia.is_unspecified or ib.is_unspecified or ia == ib


# ------------------------------------------------------------------------------------- northbound (D6/D19)


def _validate_zmq_curve(curve: NbZmqCurveConfig, where: str) -> None:
    if not curve.public_key_file or not curve.secret_key_file:
        raise ConfigError(f"{where}: public_key_file and secret_key_file are required")
    for field_name in ("public_key_file", "secret_key_file"):
        value = getattr(curve, field_name)
        if (why := material_path_error(value)) is not None:
            raise ConfigError(f"{where}.{field_name}: {why}")


def _validate_quote_channel(qc: NbQuoteChannelConfig) -> Endpoint:
    where = "northbound.quote_channel"
    scheme = qc.url.partition(":")[0].lower()
    if scheme != "zmqpub+tcp":
        raise ConfigError(f"{where}.url: unsupported scheme (only zmqpub+tcp is allowed)")
    ep = _parse_endpoint(qc.url, f"{where}.url")
    if not _is_canonical_ip_literal(ep.host):
        raise ConfigError(
            f"{where}.url: listener host must be a canonical IP literal "
            "(no host names, non-canonical spellings, IPv4-mapped or zoned IPv6)"
        )
    remote = not is_canonical_loopback_literal(ep.host)
    if qc.exposure is not None and qc.exposure not in _EXPOSURES:
        raise ConfigError(f"{where}.exposure must be one of local, lan, wan")
    if remote and qc.exposure not in ("lan", "wan"):
        raise ConfigError(f"{where}.exposure is required (lan or wan) on non-loopback quote_channel")
    if not remote and qc.exposure in ("lan", "wan"):
        raise ConfigError(f"{where}.exposure: loopback quote_channel is always local (lan/wan not allowed)")
    if remote and qc.curve is None:
        raise ConfigError(f"{where}.curve is required on non-loopback quote_channel")
    if qc.curve is not None:
        _validate_zmq_curve(qc.curve, f"{where}.curve")
    _check_int_range(f"{where}.hb_interval_ms", qc.hb_interval_ms, 200, 10000)
    _check_int_range(f"{where}.sndhwm", qc.sndhwm, 1000, 1_000_000)
    _check_int_range(f"{where}.max_subscribers", qc.max_subscribers, 1, 2048)
    return ep


def _validate_nb_listener(lc: NbListenerConfig, where: str, platform: str) -> Endpoint:
    scheme = lc.url.partition(":")[0].lower()
    if scheme.startswith("zmq") and scheme != "zmq+tcp":
        raise ConfigError(f"{where}.url: unsupported zmq scheme (northbound only supports zmq+tcp)")
    if scheme not in NB_SCHEMES:
        raise ConfigError(f"{where}.url: unsupported northbound scheme (allowed: {', '.join(sorted(NB_SCHEMES))})")
    ep = _parse_endpoint(lc.url, f"{where}.url")
    s = ep.scheme
    sections: dict[str, object] = {
        "tls": lc.tls,
        "ws": lc.ws,
        "proxy": lc.proxy,
        "unix": lc.unix,
        "npipe": lc.npipe,
        "zmq": lc.zmq,
        "tuning": lc.tuning,
    }
    for name, section in sections.items():
        if section is not None and s not in _NB_SECTION_SCHEMES[name]:
            raise ConfigError(f"{where}.{name}: section not allowed on {s}:// listeners")

    if s in _NB_TCP_LIKE:
        if not _is_canonical_ip_literal(ep.host):
            raise ConfigError(
                f"{where}.url: listener host must be a canonical IP literal "
                "(no host names, non-canonical spellings, IPv4-mapped or zoned IPv6)"
            )
        if s in _NB_PLAINTEXT and not is_canonical_loopback_literal(ep.host):
            raise ConfigError(f"{where}.url: plaintext {s}:// listeners must bind 127.0.0.0/8 or ::1")

    is_loopback = s in _NB_TCP_LIKE and is_canonical_loopback_literal(ep.host)
    if s == "zmq+tcp" and not is_loopback and (lc.zmq is None or lc.zmq.curve is None):
        raise ConfigError(f"{where}.zmq.curve is required on non-loopback zmq+tcp:// listeners")

    remote = s in _NB_TLS or (s == "ws" and lc.proxy is not None) or (s == "zmq+tcp" and not is_loopback)
    if lc.exposure is not None and lc.exposure not in _EXPOSURES:
        raise ConfigError(f"{where}.exposure must be one of local, lan, wan")
    if remote and lc.exposure not in ("lan", "wan"):
        raise ConfigError(f"{where}.exposure is required (lan or wan) on remote listeners")
    if not remote and lc.exposure in ("lan", "wan"):
        raise ConfigError(f"{where}.exposure: this {s}:// listener is always local (lan/wan not allowed)")

    if s in _NB_TLS:
        tls = lc.tls
        if tls is None:
            raise ConfigError(f"{where}.tls section is required on {s}:// listeners")
        if not tls.cert_file or not tls.key_file:
            raise ConfigError(f"{where}.tls: cert_file and key_file are required")
        if tls.client_auth not in _TLS_CLIENT_AUTH:
            raise ConfigError(f"{where}.tls.client_auth must be one of none, optional, required")
        if tls.min_version not in _TLS_MIN_VERSIONS:
            raise ConfigError(f"{where}.tls.min_version must be TLSv1_2 or TLSv1_3")
        if lc.exposure == "wan" and (tls.client_auth != "required" or tls.min_version != "TLSv1_3"):
            raise ConfigError(f"{where}: exposure wan requires tls.client_auth: required and tls.min_version: TLSv1_3")
        if tls.client_auth != "none" and not tls.client_ca_file:
            raise ConfigError(f"{where}.tls.client_ca_file is required when client_auth is not none")
        if tls.crl_file and tls.client_auth == "none":
            raise ConfigError(f"{where}.tls.crl_file requires client_auth optional or required")
        for field_name in ("cert_file", "key_file", "client_ca_file", "crl_file"):
            value = getattr(tls, field_name)
            if value and (why := material_path_error(value)) is not None:
                raise ConfigError(f"{where}.tls.{field_name}: {why}")

    if lc.ws is not None:
        _check_int_range(f"{where}.ws.max_handshake_bytes", lc.ws.max_handshake_bytes, 2048, 65536)
        if len(lc.ws.allowed_origins) > 64:
            raise ConfigError(f"{where}.ws.allowed_origins allows at most 64 entries")
        for j, origin in enumerate(lc.ws.allowed_origins):
            if not 0 < len(origin) <= 256 or not all(0x21 <= ord(c) <= 0x7E for c in origin):
                raise ConfigError(f"{where}.ws.allowed_origins[{j}] must be a printable ASCII origin without spaces")

    if lc.proxy is not None:
        px = lc.proxy
        if not px.trusted:
            raise ConfigError(f"{where}.proxy.trusted must be non-empty")
        for j, item in enumerate(px.trusted):
            if not _is_loopback_cidr(item):
                raise ConfigError(f"{where}.proxy.trusted[{j}] must be a loopback CIDR (inside 127.0.0.0/8 or ::1/128)")
        _check_secret(px.secret, f"{where}.proxy.secret")
        if len(px.cert_files) > _MAX_PROXY_CERT_FILES:
            raise ConfigError(f"{where}.proxy.cert_files allows at most {_MAX_PROXY_CERT_FILES} entries")
        if any(not f for f in px.cert_files):
            raise ConfigError(f"{where}.proxy.cert_files entries must be non-empty paths")
        for j, f in enumerate(px.cert_files):
            if (why := material_path_error(f)) is not None:
                raise ConfigError(f"{where}.proxy.cert_files[{j}]: {why}")

    if s == "unix":
        if platform == "win32":
            raise ConfigError(f"{where}.url: unix:// listeners require POSIX; use npipe:// on Windows")
        if not _unix_path_ok(ep):
            raise ConfigError(f"{where}.url: unix socket path exceeds {UNIX_URL_MAX_BYTES} bytes")
        if lc.unix is not None:
            if not _UNIX_MODE_RE.fullmatch(lc.unix.mode):
                raise ConfigError(f"{where}.unix.mode must be an octal string matching ^0?[0-7]{{3}}$")
            if int(lc.unix.mode, 8) & 0o007:
                raise ConfigError(f"{where}.unix.mode must not grant any permission to other")
            for j, uid in enumerate(lc.unix.allowed_uids):
                _check_int_range(f"{where}.unix.allowed_uids[{j}]", uid, 0, 0xFFFFFFFE)

    if lc.npipe is not None:
        _validate_npipe(lc.npipe, f"{where}.npipe")

    if lc.zmq is not None:
        zm = lc.zmq
        if zm.curve is not None:
            _validate_zmq_curve(zm.curve, f"{where}.zmq.curve")
        _check_int_range(f"{where}.zmq.sndhwm", zm.sndhwm, 1, 1_000_000)
        _check_int_range(f"{where}.zmq.rcvhwm", zm.rcvhwm, 1, 1_000_000)
        _check_int_range(f"{where}.zmq.heartbeat_ivl_ms", zm.heartbeat_ivl_ms, 100, 30000)

    if lc.tuning is not None:
        tn = lc.tuning
        _check_int_range(f"{where}.tuning.sndbuf", tn.sndbuf, 16384, 8388608)
        _check_int_range(f"{where}.tuning.lo_write_watermark", tn.lo_write_watermark, 1024, 16 * _MIB)
        if not tn.lo_write_watermark <= tn.hi_write_watermark <= 64 * _MIB:
            raise ConfigError(f"{where}.tuning.hi_write_watermark must be in [lo_write_watermark, {64 * _MIB}]")
    return ep


def _check_nb_pool(where: str, total: int, preauth: int, per_source: int) -> None:
    _check_int_range(f"{where}.max_total_connections", total, 1, _MAX_POOL_TOTAL_CONNECTIONS)
    if not 1 <= preauth <= total:
        raise ConfigError(f"{where}.max_preauth_connections must be in [1, max_total_connections]")
    if not 1 <= per_source <= total:
        raise ConfigError(f"{where}.max_connections_per_source must be in [1, max_total_connections]")


def _validate_nb_resources(nb: NorthboundConfig) -> None:
    """D19 resource bounds and dependencies (keep D13/D16 per-session and per-process upper bounds valid)."""
    local, remote = nb.limits.local, nb.limits.remote
    _check_nb_pool(
        "northbound.limits.local",
        local.max_total_connections,
        local.max_preauth_connections,
        local.max_connections_per_source,
    )
    _check_nb_pool(
        "northbound.limits.remote",
        remote.max_total_connections,
        remote.max_preauth_connections,
        remote.max_connections_per_source,
    )
    if not 1 <= remote.max_preauth_per_listener <= remote.max_preauth_connections:
        raise ConfigError("northbound.limits.remote.max_preauth_per_listener must be in [1, max_preauth_connections]")
    if local.max_total_connections + remote.max_total_connections > _MAX_POOL_TOTAL_CONNECTIONS:
        raise ConfigError(
            "northbound.limits: local.max_total_connections + remote.max_total_connections must be <= "
            f"{_MAX_POOL_TOTAL_CONNECTIONS}"
        )

    s = nb.session
    w = "northbound.session"
    _check_int_range(f"{w}.max_inflight_rpcs", s.max_inflight_rpcs, 1, 1024)
    _check_int_range(f"{w}.max_inflight_priority_rpcs", s.max_inflight_priority_rpcs, 1, 256)
    _check_rate(f"{w}.rpc_rate_per_s", s.rpc_rate_per_s)
    _check_int_range(f"{w}.rpc_burst", s.rpc_burst, 1, 1_000_000)
    _check_rate(f"{w}.priority_rate_per_s", s.priority_rate_per_s)
    _check_int_range(f"{w}.priority_burst", s.priority_burst, 1, 1_000_000)
    _check_int_range(f"{w}.hi_queue_max_bytes", s.hi_queue_max_bytes, _MIB, 256 * _MIB)
    _check_int_range(f"{w}.lo_max_keys", s.lo_max_keys, 100, 16384)
    _check_int_range(f"{w}.replay_hi_watermark_bytes", s.replay_hi_watermark_bytes, 65536, 128 * _MIB)
    _check_int_range(f"{w}.replay_batch_max_bytes", s.replay_batch_max_bytes, 65536, 128 * _MIB)
    _check_int_range(f"{w}.inbound_frames_per_turn", s.inbound_frames_per_turn, 16, 4096)
    if not 65536 <= s.inbound_bytes_per_turn <= max(nb.max_frame_bytes, _MIB):
        raise ConfigError(f"{w}.inbound_bytes_per_turn must be in [65536, max(max_frame_bytes, 1048576)]")
    _check_rate(f"{w}.inbound_misc_rate_per_s", s.inbound_misc_rate_per_s)
    _check_int_range(f"{w}.inbound_misc_burst", s.inbound_misc_burst, 1, 1_000_000)
    _check_int_range(f"{w}.close_flush_timeout_ms", s.close_flush_timeout_ms, 100, 30000)
    if nb.max_frame_bytes > s.hi_queue_max_bytes:
        raise ConfigError("northbound.max_frame_bytes must be <= session.hi_queue_max_bytes")
    if 2 * (s.replay_hi_watermark_bytes + s.replay_batch_max_bytes) > s.hi_queue_max_bytes:
        raise ConfigError(f"{w}: replay_hi_watermark_bytes + replay_batch_max_bytes must be <= hi_queue_max_bytes / 2")
    if not s.replay_batch_max_bytes <= nb.frame_cache_max_bytes <= 1024 * _MIB:
        raise ConfigError(
            f"northbound.frame_cache_max_bytes must be in [session.replay_batch_max_bytes, {1024 * _MIB}]"
        )


def _check_nb_conflicts(nb_eps: list[tuple[str, Endpoint]], agent_eps: list[tuple[str, Endpoint]]) -> None:
    agent_tcp = [(w, ep) for w, ep in agent_eps if ep.scheme in _NB_TCP_LIKE]
    pipes = {ep.path.casefold(): w for w, ep in agent_eps if ep.scheme == "npipe"}
    unix_paths: dict[str, str] = {}
    seen_tcp: list[tuple[str, Endpoint]] = []
    for where, ep in nb_eps:
        if ep.scheme in _NB_TCP_LIKE:
            for other_where, other in (*agent_tcp, *seen_tcp):
                if _tcp_conflict(ep, other):
                    raise ConfigError(f"{where}.url conflicts with {other_where} (same port, equal or wildcard host)")
            seen_tcp.append((where, ep))
        elif ep.scheme == "npipe":
            key = ep.path.casefold()
            if key in pipes:
                raise ConfigError(f"{where}.url: npipe name conflicts with {pipes[key]} (case-insensitive)")
            pipes[key] = where
        elif ep.scheme == "unix":
            if ep.path in unix_paths:
                raise ConfigError(f"{where}.url: unix socket path duplicates {unix_paths[ep.path]}")
            unix_paths[ep.path] = where


def _validate_northbound(cfg: GatewayConfig, agent_eps: list[tuple[str, Endpoint]], platform: str) -> None:
    nb = cfg.northbound
    if nb is None:
        return
    if nb.gateway_id is not None and not GATEWAY_ID_RE.fullmatch(nb.gateway_id):
        raise ConfigError("northbound.gateway_id must match ^[A-Za-z0-9_.-]{1,64}$")
    codecs = nb.codec_preference
    if not 1 <= len(codecs) <= 2 or len(set(codecs)) != len(codecs) or not set(codecs) <= set(_NB_CODECS):
        raise ConfigError("northbound.codec_preference must list 1-2 distinct codecs out of json, msgpack")
    _check_int_range("northbound.hb_interval_ms", nb.hb_interval_ms, 200, 10000)
    if not 3 * nb.hb_interval_ms <= nb.hb_timeout_ms <= 120000:
        raise ConfigError("northbound.hb_timeout_ms must be in [3 * hb_interval_ms, 120000]")
    _check_int_range("northbound.auth_timeout_ms", nb.auth_timeout_ms, 1000, 30000)
    _check_int_range("northbound.preauth_max_frame_bytes", nb.preauth_max_frame_bytes, 4096, 65536)
    _check_int_range("northbound.max_frame_bytes", nb.max_frame_bytes, 65536, 33554432)
    if not nb.hb_interval_ms + 500 <= nb.duplicate_probe_timeout_ms <= 60000:
        raise ConfigError("northbound.duplicate_probe_timeout_ms must be in [hb_interval_ms + 500, 60000]")
    ban = nb.auth_fail_ban
    _check_int_range("northbound.auth_fail_ban.max_failures", ban.max_failures, 1, 1000)
    _check_int_range("northbound.auth_fail_ban.window_s", ban.window_s, 1, 86400)
    _check_int_range("northbound.auth_fail_ban.ban_s", ban.ban_s, 1, 604800)
    _check_int_range("northbound.auth_fail_ban.max_tracked_sources", ban.max_tracked_sources, 1024, 1 << 20)
    _check_int_range("northbound.flap.max_replacements", nb.flap.max_replacements, 1, 100)
    _check_int_range("northbound.flap.window_s", nb.flap.window_s, 1, 3600)
    _check_int_range("northbound.flap.quarantine_s", nb.flap.quarantine_s, 1, 86400)
    _validate_nb_resources(nb)
    _check_int_range("northbound.agent_bound.light_concurrency", nb.agent_bound.light_concurrency, 1, 64)
    _check_int_range("northbound.agent_bound.heavy_concurrency", nb.agent_bound.heavy_concurrency, 1, 64)
    _check_int_range("northbound.min_account_refresh_ms", nb.min_account_refresh_ms, 0, 60000)
    _check_int_range("northbound.account_status_reconcile_s", nb.account_status_reconcile_s, 1, 60)
    _check_int_range("northbound.account_status_refresh_s", nb.account_status_refresh_s, 5, 300)
    _check_int_range("northbound.startup_disconnect_grace_s", nb.startup_disconnect_grace_s, 0, 3600)
    _check_int_range("northbound.tls_reload_check_s", nb.tls_reload_check_s, 0, 86400)
    _check_int_range("northbound.tls_reload_timeout_s", nb.tls_reload_timeout_s, 1, 300)

    nb_eps: list[tuple[str, Endpoint]] = []
    for i, lc in enumerate(nb.listeners):
        where = f"northbound.listeners[{i}]"
        nb_eps.append((where, _validate_nb_listener(lc, where, platform)))
    if nb.quote_channel is not None:
        nb_eps.append(("northbound.quote_channel", _validate_quote_channel(nb.quote_channel)))
    _check_nb_conflicts(nb_eps, agent_eps)
    if any(ep.scheme in {"zmq+tcp", "zmqpub+tcp"} for _w, ep in nb_eps):
        if importlib.util.find_spec("zmq") is None:
            raise ConfigError("northbound ZMQ endpoints require optional dependency 'pyzmq' (install extra nb-zmq)")


def _validate_time_windows(ranges: list[str], field_name: str) -> None:
    parsed: list[tuple[int, int]] = []
    for i, item in enumerate(ranges):
        m = _RANGE_RE.match(item)
        if not m:
            raise ConfigError(f"{field_name}[{i}] must be an HH:MM-HH:MM range")
        start = int(m.group(1)) * 60 + int(m.group(2))
        end = int(m.group(3)) * 60 + int(m.group(4))
        if start >= end:
            raise ConfigError(f"{field_name}[{i}]: start must be before end")
        parsed.append((start, end))
    parsed.sort()
    for i in range(1, len(parsed)):
        if parsed[i][0] < parsed[i - 1][1]:
            raise ConfigError(f"{field_name} ranges must not overlap")


def _validate_calendar(cfg: GatewayConfig) -> None:
    _validate_time_windows(cfg.calendar.order_windows, "calendar.order_windows")
    _validate_time_windows(cfg.calendar.no_cancel_windows, "calendar.no_cancel_windows")


RunnerDisabledReason = Literal["disabled_by_config", "no_local_northbound", "memory_db"]


@dataclass(frozen=True, slots=True)
class ResolvedStrategyRunner:
    """Whether managed strategies can run, and where they keep state and logs.

    The directories are also set while disabled, so existing logs stay readable; they are None only for an
    in-memory database without configured directories.
    """

    enabled: bool
    reason: RunnerDisabledReason | None
    state_root: Path | None
    log_root: Path | None


def _has_local_northbound(cfg: GatewayConfig) -> bool:
    if cfg.northbound is None:
        return False
    for lc in cfg.northbound.listeners:
        ep = lc.endpoint()
        if ep.scheme in ("unix", "npipe") or (ep.scheme == "tcp" and is_canonical_loopback_literal(ep.host)):
            return True
    return False


def resolve_strategy_runner(cfg: GatewayConfig) -> ResolvedStrategyRunner:
    """Resolve ``strategy_runner`` and its default directories; raises ``ConfigError`` when it cannot run as asked.

    ``GatewayApp`` calls this once at startup and hands the result to every consumer.
    """
    sr = cfg.strategy_runner
    in_memory = cfg.database.path == ":memory:"
    # An in-memory database has no directory of its own; never fall back to the working directory.
    base = None if in_memory else canonical_db_path(cfg.database.path).parent

    def _dir(configured: str, default_name: str) -> Path | None:
        if configured.strip():
            return Path(configured)
        return base / default_name if base is not None else None

    state_root = _dir(sr.state_root, "strategy_state")
    log_root = _dir(cfg.logging.strategy_log_root, "strategy_logs")

    reason: RunnerDisabledReason | None = None
    if sr.enabled is False:
        reason = "disabled_by_config"
    elif not _has_local_northbound(cfg):
        if sr.enabled is True:
            raise ConfigError(
                "strategy_runner.enabled requires at least one local northbound listener "
                "(loopback tcp://, unix://, or npipe://)"
            )
        reason = "no_local_northbound"
    elif sr.enabled == "auto" and in_memory:
        reason = "memory_db"

    if reason is None:
        if state_root is None or log_root is None:
            raise ConfigError(
                "strategy_runner.enabled with an in-memory database requires strategy_runner.state_root "
                "and logging.strategy_log_root"
            )
        if os.path.realpath(log_root) == os.path.realpath(state_root):
            raise ConfigError("strategy_runner.state_root must differ from logging.strategy_log_root")
    return ResolvedStrategyRunner(enabled=reason is None, reason=reason, state_root=state_root, log_root=log_root)


def _validate_process_settings(where: str, runner: StrategyRunnerConfig | WorkerRunnerConfig) -> None:
    """Checks shared by both sections that describe how child processes are run."""
    _check_int_range(f"{where}.crash_loop.max_crashes", runner.crash_loop.max_crashes, 1, 100)
    _check_int_range(f"{where}.crash_loop.window_s", runner.crash_loop.window_s, 10, 86400)
    if not runner.backoff_s:
        raise ConfigError(f"{where}.backoff_s must not be empty")
    for i, sec in enumerate(runner.backoff_s):
        _check_int_range(f"{where}.backoff_s[{i}]", sec, 1, 3600)
    if runner.windows_job not in ("required", "best_effort"):
        raise ConfigError(f"{where}.windows_job must be required or best_effort")
    seen_env: set[str] = set()
    for i, name in enumerate(runner.env_allowlist):
        if not _ENV_NAME_RE.fullmatch(name):
            raise ConfigError(f"{where}.env_allowlist[{i}] must be a valid environment variable name")
        if name.startswith("QGW_"):
            raise ConfigError(f"{where}.env_allowlist[{i}] must not start with QGW_")
        if name in seen_env:
            raise ConfigError(f"{where}.env_allowlist[{i}] is a duplicate entry")
        seen_env.add(name)


def _validate_strategy_runner(cfg: GatewayConfig) -> None:
    sr = cfg.strategy_runner
    _validate_process_settings("strategy_runner", sr)
    _check_int_range("strategy_runner.restore_stagger_ms", sr.restore_stagger_ms, 0, 60000)
    _check_int_range("strategy_runner.stop_grace_s", sr.stop_grace_s, 13, 300)
    _check_int_range("strategy_runner.stderr_run_max_mb", sr.stderr_run_max_mb, 1, 10240)
    _check_int_range("strategy_runner.takeover_timeout_s", sr.takeover_timeout_s, 5, 3600)
    _check_int_range("strategy_runner.cancel_job_per_sec", sr.cancel_job_per_sec, 1, 1000)
    resolve_strategy_runner(cfg)


WorkerRunnerDisabledReason = Literal["disabled_by_config", "memory_db"]


@dataclass(frozen=True, slots=True)
class ResolvedWorkerRunner:
    """Whether background workers can run, where they keep state and logs, and the time zone of their schedules.

    As with ``ResolvedStrategyRunner``, the directories are also set while disabled so existing logs stay readable.
    """

    enabled: bool
    reason: WorkerRunnerDisabledReason | None
    state_root: Path | None
    log_root: Path | None
    timezone: str


def resolve_worker_runner(cfg: GatewayConfig) -> ResolvedWorkerRunner:
    """Resolve ``worker_runner`` and its default directories; raises ``ConfigError`` when it cannot run as asked.

    Workers do not trade, so no northbound listener is needed.
    """
    wr = cfg.worker_runner
    in_memory = cfg.database.path == ":memory:"
    base = None if in_memory else canonical_db_path(cfg.database.path).parent

    def _dir(configured: str, default_name: str) -> Path | None:
        if configured.strip():
            return Path(configured)
        return base / default_name if base is not None else None

    state_root = _dir(wr.state_root, "worker_state")
    log_root = _dir(wr.log_root, "worker_logs")

    reason: WorkerRunnerDisabledReason | None = None
    if wr.enabled is False:
        reason = "disabled_by_config"
    elif wr.enabled == "auto" and in_memory:
        reason = "memory_db"

    if reason is None:
        if state_root is None or log_root is None:
            raise ConfigError(
                "worker_runner.enabled with an in-memory database requires worker_runner.state_root "
                "and worker_runner.log_root"
            )
        strategy = resolve_strategy_runner(cfg)
        taken = {
            os.path.realpath(path): name
            for path, name in (
                (strategy.state_root, "strategy_runner.state_root"),
                (strategy.log_root, "logging.strategy_log_root"),
            )
            if path is not None
        }
        for path, name in ((state_root, "worker_runner.state_root"), (log_root, "worker_runner.log_root")):
            other = taken.setdefault(os.path.realpath(path), name)
            if other != name:
                raise ConfigError(f"{name} must differ from {other}")
    return ResolvedWorkerRunner(
        enabled=reason is None, reason=reason, state_root=state_root, log_root=log_root, timezone=cfg.timezone
    )


def _validate_worker_runner(cfg: GatewayConfig) -> None:
    wr = cfg.worker_runner
    _validate_process_settings("worker_runner", wr)
    _check_int_range("worker_runner.start_timeout_s", wr.start_timeout_s, 5, 600)
    _check_int_range("worker_runner.stop_grace_s", wr.stop_grace_s, 1, 15)
    if wr.unresponsive_restart_s != 0:
        _check_int_range("worker_runner.unresponsive_restart_s (or 0)", wr.unresponsive_restart_s, 60, 86400)
    _check_int_range("worker_runner.log_segment_mb", wr.log_segment_mb, 1, 100)
    _check_int_range("worker_runner.log_max_segments", wr.log_max_segments, 2, 200)
    _check_int_range("worker_runner.stderr_max_mb", wr.stderr_max_mb, 1, 10240)
    _check_int_range("worker_runner.runs_retention_days", wr.runs_retention_days, 1, 365)
    resolve_worker_runner(cfg)


def _validate_alerts(cfg: GatewayConfig) -> None:
    _parse_hhmm(cfg.alerts.daily_selfcheck_time, "alerts.daily_selfcheck_time")
    for i, wh in enumerate(cfg.alerts.webhooks):
        where = f"alerts.webhooks[{i}]"
        if wh.type not in ("wecom", "dingtalk", "feishu", "generic"):
            raise ConfigError(f"{where}.type must be one of wecom, dingtalk, feishu, generic")
        if not wh.url.startswith(("http://", "https://")) or len(wh.url) <= 8:
            raise ConfigError(f"{where}.url must be an http:// or https:// URL")
        if wh.min_level not in ("INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ConfigError(f"{where}.min_level must be one of INFO, WARNING, ERROR, CRITICAL")
        _check_int_range(f"{where}.timeout_s", wh.timeout_s, 1, 60)


def _unconfirmed_timeout_floor_s(cfg: GatewayConfig) -> int:
    """An order still waiting for its own RPC is not overdue yet."""
    return -(-cfg.agent_listen.rpc_timeouts_ms.place_order // 1000) + 2


def unconfirmed_timeout_s(cfg: GatewayConfig) -> int:
    """Age at which an order without any broker evidence is overdue; 0 = never."""
    configured = cfg.metrics.alerts.unconfirmed_timeout_s
    return max(10, _unconfirmed_timeout_floor_s(cfg)) if configured is None else configured


def _validate_metrics(cfg: GatewayConfig) -> None:
    m = cfg.metrics
    _check_int_range("metrics.summary_log_s", m.summary_log_s, 0, 3600)
    _check_int_range("metrics.store.retention_days", m.store.retention_days, 1, 90)
    _check_int_range("metrics.store.max_bytes", m.store.max_bytes, 1 << 20, 1 << 40)
    if not 0 <= m.store.min_free_bytes <= m.store.resume_free_bytes:
        raise ConfigError("metrics.store.min_free_bytes must be in [0, resume_free_bytes]")
    timeout_s = m.alerts.unconfirmed_timeout_s
    if timeout_s:
        floor_s = _unconfirmed_timeout_floor_s(cfg)
        if timeout_s < floor_s:
            raise ConfigError(
                f"metrics.alerts.unconfirmed_timeout_s must be 0 or at least {floor_s} "
                "(agent_listen.rpc_timeouts_ms.place_order plus 2 s)"
            )


def _collect_strategy_validation_errors(
    strategies: Mapping[str, StrategyConfig],
    *,
    accounts: Mapping[str, AccountEntryConfig],
    existing_secret_owners: Mapping[str, str],
) -> list[str]:
    """Validate a batch of StrategyConfig entries and return ALL error messages (no secret values echoed)."""
    errors: list[str] = []
    curve_owners: dict[str, str] = {}
    norm_owners: dict[str, str] = {}
    secret_owners: dict[str, str] = dict(existing_secret_owners)

    for n, (sid, st) in enumerate(strategies.items(), start=1):
        where = f"strategies.{sid}" if _SAFE_NAME_RE.fullmatch(sid) else f"strategies[#{n}]"
        if not STRATEGY_ID_RE.fullmatch(sid):
            errors.append(
                f"strategies: entry #{n} has an invalid strategy_id (must match ^[A-Za-z][A-Za-z0-9_.-]{{0,63}}$)"
            )
            continue
        if sid.lower().startswith(WORKBENCH_STRATEGY_PREFIX):
            errors.append(f"{where}: the {WORKBENCH_STRATEGY_PREFIX} prefix is reserved for the Workbench")
        if sid.lower().startswith(WORKER_STRATEGY_PREFIX):
            errors.append(f"{where}: the {WORKER_STRATEGY_PREFIX} prefix is reserved for background workers")
        if is_windows_reserved_sid(sid):
            errors.append(f"{where}: strategy_id conflicts with a Windows reserved device name")
        norm = normalize_strategy_id(sid)
        prev_norm = norm_owners.get(norm)
        if prev_norm is not None:
            errors.append(
                f"{where}: normalized strategy_id conflicts with strategies.{prev_norm} "
                "(Windows case-insensitive / trailing-dot uniqueness)"
            )
        else:
            norm_owners[norm] = sid

        try:
            _check_secret(st.secret, f"{where}.secret")
        except ConfigError as exc:
            errors.append(str(exc))
        else:
            other_sec = secret_owners.get(st.secret)
            if other_sec is not None:
                errors.append(
                    f"{where}.secret must differ from {other_sec} "
                    "(Agent tokens, strategy secrets and proxy secrets must be pairwise distinct)"
                )
            else:
                secret_owners[st.secret] = f"{where}.secret"

        if not st.allowed_accounts:
            errors.append(f"{where}.allowed_accounts must be non-empty")
        seen: set[str] = set()
        for j, acc in enumerate(st.allowed_accounts):
            if acc not in accounts:
                errors.append(f"{where}.allowed_accounts[{j}] references an unknown logical account")
            elif acc in seen:
                errors.append(f"{where}.allowed_accounts[{j}] is a duplicate entry")
            seen.add(acc)
        if st.allowed_ips is not None:
            for j, item in enumerate(st.allowed_ips):
                if item != "local" and not _is_cidr(item):
                    errors.append(f"{where}.allowed_ips[{j}] must be a CIDR or 'local'")
        for j, fp in enumerate(st.tls_client_cert_sha256):
            if not _SHA256_HEX_RE.fullmatch(fp):
                errors.append(f"{where}.tls_client_cert_sha256[{j}] must be 64 lowercase hex characters")
        seen_curve: set[str] = set()
        for j, ckey in enumerate(st.zmq_curve_public_keys):
            if not _Z85_KEY_RE.fullmatch(ckey):
                errors.append(f"{where}.zmq_curve_public_keys[{j}] must be a 40-character Z85 public key")
            elif ckey in seen_curve:
                errors.append(f"{where}.zmq_curve_public_keys[{j}] is a duplicate entry")
            else:
                seen_curve.add(ckey)
                other_owner = curve_owners.get(ckey)
                if other_owner is not None:
                    errors.append(
                        f"{where}.zmq_curve_public_keys[{j}] conflicts with {other_owner} "
                        "(CURVE public keys must be unique across strategies)"
                    )
                else:
                    curve_owners[ckey] = where
        if st.cancel_on_disconnect and not st.can_trade:
            errors.append(f"{where}.cancel_on_disconnect requires can_trade: true")
        if not 500 <= st.disconnect_grace_ms <= 600000:
            errors.append(f"{where}.disconnect_grace_ms must be in [500, 600000]")
        if st.duplicate_session not in ("reject", "replace"):
            errors.append(f"{where}.duplicate_session must be reject or replace")
        if not 0 <= st.max_quote_symbols <= 20000:
            errors.append(f"{where}.max_quote_symbols must be in [0, 20000]")
    return errors


def _host_secret_owners(cfg: GatewayConfig) -> dict[str, str]:
    owners: dict[str, str] = {}
    entries = [(f"agents.{aid}.auth_token", ag.auth_token) for aid, ag in cfg.agents.items()]
    if cfg.northbound is not None:
        entries += [
            (f"northbound.listeners[{i}].proxy.secret", lc.proxy.secret)
            for i, lc in enumerate(cfg.northbound.listeners)
            if lc.proxy is not None
        ]
    for label, value in entries:
        other = owners.get(value)
        if other is not None:
            raise ConfigError(
                f"{label} must differ from {other} "
                "(Agent tokens, strategy secrets and proxy secrets must be pairwise distinct)"
            )
        owners[value] = label
    return owners


def _validate_strategies(cfg: GatewayConfig) -> None:
    host_owners = _host_secret_owners(cfg)
    errs = _collect_strategy_validation_errors(
        cfg.strategies,
        accounts=cfg.accounts,
        existing_secret_owners=host_owners,
    )
    if errs:
        raise ConfigError("; ".join(errs))


def _validate_secret_uniqueness(cfg: GatewayConfig) -> None:
    """Agent tokens, strategy secrets and proxy secrets are pairwise distinct; messages name owners only."""
    _host_secret_owners(cfg)


def validate_config(cfg: GatewayConfig, *, platform: str | None = None) -> GatewayConfig:
    """Cross-validate parsed GatewayConfig according to §11.3 (messages name fields, never echo values).

    ``platform`` defaults to ``sys.platform``; tests pass ``"win32"``/``"linux"`` to check both platforms."""
    plat = sys.platform if platform is None else platform
    if not _B36_SINGLE_RE.match(cfg.node_id):
        raise ConfigError("node_id must match ^[0-9A-Z]$")
    if cfg.database.backup_dir.strip() and cfg.database.path != ":memory:":
        db_parent = os.path.realpath(os.path.dirname(os.path.abspath(cfg.database.path)) or ".")
        if os.path.realpath(cfg.database.backup_dir) == db_parent:
            raise ConfigError("database.backup_dir must differ from the database directory")
    if not _B36_SINGLE_RE.match(cfg.orders.broker_tag_prefix):
        raise ConfigError("orders.broker_tag_prefix must match ^[0-9A-Z]$")
    if cfg.orders.remark_max_len < 11:
        raise ConfigError("orders.remark_max_len must be >= 11")
    if cfg.orders.direct_repay_encoding not in ("amount_float_1102", "amount_float_1101", "amount_int_1101"):
        raise ConfigError(
            "orders.direct_repay_encoding must be one of amount_float_1102, amount_float_1101, amount_int_1101"
        )
    instrument_classes = {c.value for c in InstrumentClass}
    for i, ic in enumerate(cfg.orders.price_types.market_requires_protect_price):
        if ic not in instrument_classes:
            raise ConfigError(f"orders.price_types.market_requires_protect_price[{i}] is not a known instrument class")

    if not cfg.agent_listen.endpoints:
        raise ConfigError("agent_listen.endpoints must not be empty")
    seen_pipes: set[str] = set()
    agent_eps: list[tuple[str, Endpoint]] = []
    for i, ep_url in enumerate(cfg.agent_listen.endpoints):
        where = f"agent_listen.endpoints[{i}]"
        ep = _parse_endpoint(ep_url, where)
        if ep.scheme == "zmq+tcp":
            raise ConfigError(f"{where}: southbound zmq+tcp was removed; agent_listen.endpoints only accepts tcp/npipe")
        if ep.scheme not in ("tcp", "npipe"):
            # Northbound-only schemes (tls/ws/wss/unix) are never accepted on the Agent link.
            raise ConfigError(f"{where}: agent_listen.endpoints only accepts tcp/npipe")
        if ep.scheme == "npipe":
            # Pipe names are case-insensitive: a second endpoint would trip our own FIRST_PIPE_INSTANCE.
            key = ep.path.casefold()
            if key in seen_pipes:
                raise ConfigError(f"{where}: duplicate npipe endpoint name (case-insensitive)")
            seen_pipes.add(key)
        agent_eps.append((where, ep))
    _validate_npipe(cfg.agent_listen.npipe)
    _validate_link_churn(cfg.agent_listen.link_churn)

    seen_tokens: set[str] = set()
    for agent_id, ag in cfg.agents.items():
        if not agent_id.strip():
            raise ConfigError("empty agent_id")
        if not PROVIDER_RE.match(ag.provider):
            raise ConfigError(f"agents.{agent_id}.provider is invalid")
        if len(ag.auth_token) < 32:
            raise ConfigError(f"auth_token for agent {agent_id} must be >= 32 chars")
        if ag.auth_token in seen_tokens:
            raise ConfigError(f"duplicate auth_token detected for agent {agent_id}")
        seen_tokens.add(ag.auth_token)

    seen_provider_phys: set[tuple[str, str, str]] = set()
    seen_agent_num: set[tuple[str, str]] = set()
    for n, (acc_id, acc) in enumerate(cfg.accounts.items(), start=1):
        if not ACCOUNT_ID_RE.match(acc_id):
            raise ConfigError(f"accounts: entry #{n} has an invalid logical account_id")
        if acc.agent_id not in cfg.agents:
            raise ConfigError(f"accounts.{acc_id}.agent_id references an unknown agent")
        if not acc.broker_account_id.strip():
            raise ConfigError(f"accounts.{acc_id}.broker_account_id is empty")
        if acc.account_type not in ("STOCK", "CREDIT"):
            raise ConfigError(f"accounts.{acc_id}.account_type must be STOCK or CREDIT")
        provider = cfg.agents[acc.agent_id].provider
        pkey = (provider, acc.broker_account_id, acc.account_type)
        if pkey in seen_provider_phys:
            raise ConfigError(
                f"accounts.{acc_id}: duplicate physical account mapping (provider, broker_account_id, account_type)"
            )
        seen_provider_phys.add(pkey)
        ankey = (acc.agent_id, acc.broker_account_id)
        if ankey in seen_agent_num:
            raise ConfigError(f"accounts.{acc_id}: broker_account_id already used inside agent {acc.agent_id}")
        seen_agent_num.add(ankey)

    _validate_trading_hours(cfg.recon.trading_hours)
    _parse_hhmm(cfg.recon.eod_time, "recon.eod_time")
    _parse_hhmm(cfg.recon.day_rollover_time, "recon.day_rollover_time")
    if cfg.recon.grace_ms < 2 * cfg.recon.requery_ms:
        raise ConfigError("recon.grace_ms must be >= 2 * recon.requery_ms")

    if cfg.risk.session_guard not in ("off", "enforce"):
        raise ConfigError("risk.session_guard must be 'off' or 'enforce'")
    if cfg.risk.self_trade.mode not in ("off", "reject_crossable", "reject_any"):
        raise ConfigError("risk.self_trade.mode must be 'off', 'reject_crossable', or 'reject_any'")
    seen_cg_accounts: set[str] = set()
    for gi, grp in enumerate(cfg.risk.self_trade.control_groups):
        if not grp:
            raise ConfigError(f"risk.self_trade.control_groups[{gi}] must not be empty")
        for ai, acc_id in enumerate(grp):
            if acc_id not in cfg.accounts:
                raise ConfigError(f"risk.self_trade.control_groups[{gi}][{ai}] references an unknown logical account")
            if acc_id in seen_cg_accounts:
                raise ConfigError(f"risk.self_trade.control_groups[{gi}][{ai}] duplicates an account")
            seen_cg_accounts.add(acc_id)

    for acc_id, rcfg in cfg.risk.accounts.items():
        if acc_id not in cfg.accounts:
            raise ConfigError("risk.accounts references an unknown logical account_id")
        where = f"risk.accounts.{acc_id}"
        _validate_nonneg_decimal_e4(rcfg.max_order_notional_yuan, f"{where}.max_order_notional_yuan")
        _validate_nonneg_decimal_e4(rcfg.max_daily_buy_notional_yuan, f"{where}.max_daily_buy_notional_yuan")
        _validate_nonneg_decimal_e4(rcfg.max_gross_exposure_yuan, f"{where}.max_gross_exposure_yuan")
        if rcfg.warn_daily_actions is not None and rcfg.warn_daily_actions < 1:
            raise ConfigError(f"{where}.warn_daily_actions must be >= 1")
        if rcfg.max_daily_actions is not None and rcfg.max_daily_actions < 1:
            raise ConfigError(f"{where}.max_daily_actions must be >= 1")
        if rcfg.warn_cancel_ratio_pct is not None and not 0 <= rcfg.warn_cancel_ratio_pct <= 100:
            raise ConfigError(f"{where}.warn_cancel_ratio_pct must be in [0, 100]")
        if rcfg.min_maintenance_ratio is not None:
            bp: int | None = None
            try:
                bp = ratio_str_to_bp(rcfg.min_maintenance_ratio)
            except GatewayError:
                pass
            if bp is None:
                raise ConfigError(f"{where}.min_maintenance_ratio must be a decimal ratio string")
            if bp < 0:
                raise ConfigError(f"{where}.min_maintenance_ratio must be non-negative")

    if cfg.quotes.sub_mode not in ("per_symbol", "whole_market"):
        raise ConfigError("quotes.sub_mode must be per_symbol or whole_market")
    for i, sa in enumerate(cfg.quotes.source_agents):
        if sa not in cfg.agents:
            raise ConfigError(f"quotes.source_agents[{i}] references an unknown agent")

    _validate_northbound(cfg, agent_eps, plat)
    _validate_calendar(cfg)
    _validate_strategy_runner(cfg)
    _validate_worker_runner(cfg)
    _validate_alerts(cfg)
    _validate_metrics(cfg)
    _validate_strategies(cfg)
    _validate_secret_uniqueness(cfg)
    return cfg


# ------------------------------------------------------------------------------------ loading (D22)

# Mapping sections whose keys are principal identifiers: msgspec reports them as ``[...]``; the failing key is
# recovered by converting the entries one by one (shown only when it is a short, plain identifier).
_KEYED_SECTIONS: tuple[tuple[tuple[str, ...], type[msgspec.Struct]], ...] = (
    (("agents",), AgentEntryConfig),
    (("accounts",), AccountEntryConfig),
    (("strategies",), StrategyConfig),
    (("risk", "accounts"), AccountRiskConfig),
)
_EXPECTED_RE = re.compile(r"Expected `([A-Za-z0-9_ |]+)`, got `([A-Za-z0-9_]+)`")
_MISSING_RE = re.compile(r"Object missing required field `([A-Za-z0-9_]+)`")
_UNKNOWN_RE = re.compile(r"Object contains unknown field `(.*)`", re.S)


def _yaml_error_message(exc: Exception, text: str) -> str:
    """Line/column only: PyYAML's own message quotes the offending source line (possibly a secret)."""
    mark = getattr(exc, "problem_mark", None) or getattr(exc, "context_mark", None)
    if isinstance(mark, yaml.Mark):
        return f"YAML parse error at line {mark.line + 1}, column {mark.column + 1}"
    position = getattr(exc, "position", None)
    if isinstance(exc, yaml.YAMLError) and isinstance(position, int) and 0 <= position <= len(text):
        line = text.count("\n", 0, position) + 1
        column = position - (text.rfind("\n", 0, position) + 1) + 1
        return f"YAML parse error at line {line}, column {column}"
    return "YAML parse error"


def _resolve_keyed_path(path: str, tree: dict[str, Any]) -> str:
    for keys, struct_type in _KEYED_SECTIONS:
        prefix = "$." + ".".join(keys) + "[...]"
        if not path.startswith(prefix):
            continue
        node: Any = tree
        for k in keys:
            node = node.get(k) if isinstance(node, dict) else None
        if not isinstance(node, dict):
            return path
        for key, value in node.items():
            try:
                msgspec.convert(value, struct_type, strict=True)
            except msgspec.ValidationError:
                if isinstance(key, str) and _SAFE_NAME_RE.fullmatch(key):
                    return "$." + ".".join(keys) + "." + key + path[len(prefix) :]
                return path
        return path
    return path


def _schema_error_message(raw: str, tree: dict[str, Any]) -> str:
    """Field path + expected type only; msgspec may quote offending values (e.g. invalid enum values)."""
    desc, sep, loc = raw.partition(" - at `")
    path = "$"
    if sep:
        loc = loc.removesuffix("`")
        path = loc.removeprefix("key` in `") + " (mapping key)" if loc.startswith("key` in `") else loc
    path = _resolve_keyed_path(path, tree)
    if m := _EXPECTED_RE.fullmatch(desc):
        detail = f"expected {m.group(1)}, got {m.group(2)}"
    elif m := _MISSING_RE.fullmatch(desc):
        detail = f"missing required field '{m.group(1)}'"
    elif m := _UNKNOWN_RE.fullmatch(desc):
        detail = f"unknown field '{m.group(1)}'" if _SAFE_NAME_RE.fullmatch(m.group(1)) else "unknown field"
    else:
        detail = "invalid value"
    shown = path.removeprefix("$.") if path.startswith("$.") else ("(root)" if path == "$" else path)
    return f"config schema error at {shown}: {detail}"


def _parse_yaml(text: str) -> Any:
    message = "YAML parse error"
    try:
        return yaml.safe_load(text)
    except Exception as exc:  # any parser/constructor failure is a config error
        message = _yaml_error_message(exc, text)
    raise ConfigError(message) from None


def _convert_tree(tree: dict[str, Any]) -> GatewayConfig:
    raw = ""
    try:
        return msgspec.convert(tree, GatewayConfig, strict=True)
    except msgspec.ValidationError as exc:
        raw = str(exc)
    raise ConfigError(_schema_error_message(raw, tree)) from None


def _ensure_json_compatible(node: Any, path: str) -> None:
    """Verify every scalar in an unexpanded YAML subtree is JSON-compatible (R§9.10)."""
    if node is None or isinstance(node, (str, bool, int, float)):
        return
    if isinstance(node, list):
        for i, item in enumerate(node):
            _ensure_json_compatible(item, f"{path}[{i}]")
        return
    if isinstance(node, dict):
        for k, v in node.items():
            if not isinstance(k, str):
                raise ConfigError(f"config schema error at {path}: mapping keys must be strings")
            sub = f"{path}.{k}" if _SAFE_NAME_RE.fullmatch(k) else f"{path}[...]"
            _ensure_json_compatible(v, sub)
        return
    raise ConfigError(f"config schema error at {path}: non-JSON scalar type {type(node).__name__} is not allowed")


@dataclass(frozen=True, slots=True)
class RawYamlStrategies:
    """Unexpanded ``strategies:`` subtree extracted BEFORE env expansion (R§9.10)."""

    has_key: bool
    raw_tree: dict[str, Any] | None
    digest: str

    @property
    def is_non_empty(self) -> bool:
        return bool(self.raw_tree)


@dataclass(frozen=True, slots=True)
class YamlStrategiesImportPlan:
    """Decision from the R§9.10 6-row YAML strategies import matrix."""

    action: Literal["none", "mark_only", "import", "ignore_warn"]
    digest: str
    strategies: Mapping[str, StrategyConfig] = field(default_factory=lambda: MappingProxyType({}))
    warning_code: str | None = None


def compute_yaml_strategies_digest(has_key: bool, raw_strategies: Any) -> RawYamlStrategies:
    """Compute canonical SHA-256 digest of the unexpanded YAML ``strategies`` subtree."""
    if not has_key:
        return RawYamlStrategies(has_key=False, raw_tree=None, digest=YAML_STRATEGIES_ABSENT)
    if raw_strategies is None:
        return RawYamlStrategies(has_key=True, raw_tree=None, digest=YAML_STRATEGIES_EMPTY_DIGEST)
    if not isinstance(raw_strategies, dict):
        raise ConfigError(f"config schema error at strategies: expected dict, got {type(raw_strategies).__name__}")
    _ensure_json_compatible(raw_strategies, "strategies")
    if not raw_strategies:
        return RawYamlStrategies(has_key=True, raw_tree={}, digest=YAML_STRATEGIES_EMPTY_DIGEST)
    canonical = json.dumps(raw_strategies, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return RawYamlStrategies(has_key=True, raw_tree=raw_strategies, digest=digest)


def parse_host_config_text(
    text: str, *, env: Mapping[str, str] | None = None
) -> tuple[GatewayConfig, RawYamlStrategies]:
    """R§9.10 step 1: separate raw ``strategies`` BEFORE env expansion; expand & structurally convert host only.

    Does not run cross-validation so ``risk.accounts`` referencing overlay-only accounts still passes until
    ``merge_account_overlay`` runs under the DB lifecycle lock.
    """
    env_map = os.environ if env is None else env
    raw_tree = _parse_yaml(text)
    if not isinstance(raw_tree, dict):
        raise ConfigError("YAML root must be a mapping")
    has_key = "strategies" in raw_tree
    raw_strats = raw_tree.get("strategies")
    raw_meta = compute_yaml_strategies_digest(has_key, raw_strats)
    host_tree = {k: v for k, v in raw_tree.items() if k != "strategies"}
    expanded_host = expand_env_in_tree(host_tree, env_map)
    host_cfg = _convert_tree(expanded_host)
    return host_cfg, raw_meta


def plan_yaml_strategies_import(
    host_cfg: GatewayConfig,
    raw: RawYamlStrategies,
    db_digest: str | None,
    *,
    env: Mapping[str, str] | None = None,
) -> YamlStrategiesImportPlan:
    """R§9.10 step 3: evaluate all 6 state rows; expand & batch-validate ONLY when importing on fresh/unmarked DB."""
    if db_digest is not None:
        if not raw.is_non_empty:
            return YamlStrategiesImportPlan(action="none", digest=db_digest)
        if raw.digest == db_digest:
            return YamlStrategiesImportPlan(
                action="ignore_warn",
                digest=db_digest,
                warning_code="YAML_STRATEGIES_IGNORED",
            )
        raise ConfigError(
            "YAML strategies section has changed after one-time import; "
            "remove or revert strategies in gateway.yaml and manage strategies via Web UI"
        )

    # No import marker in DB yet.
    if not raw.has_key:
        return YamlStrategiesImportPlan(action="mark_only", digest=YAML_STRATEGIES_ABSENT)
    if not raw.is_non_empty:
        return YamlStrategiesImportPlan(action="mark_only", digest=YAML_STRATEGIES_EMPTY_DIGEST)

    assert raw.raw_tree is not None
    env_map = os.environ if env is None else env
    converted: dict[str, StrategyConfig] = {}
    errors: list[str] = []
    for n, (sid, entry_raw) in enumerate(raw.raw_tree.items(), start=1):
        label = f"strategies.{sid}" if isinstance(sid, str) and _SAFE_NAME_RE.fullmatch(sid) else f"strategies[#{n}]"
        try:
            expanded_entry = expand_env_in_tree(entry_raw, env_map)
        except ConfigError as exc:
            errors.append(f"{label}: {exc}")
            continue
        try:
            st = msgspec.convert(expanded_entry, StrategyConfig, strict=True)
        except msgspec.ValidationError as exc:
            errors.append(_schema_error_message(str(exc), {"strategies": {sid: expanded_entry}}))
            continue
        converted[sid] = st

    host_owners = _host_secret_owners(host_cfg)
    errors.extend(
        _collect_strategy_validation_errors(
            converted,
            accounts=host_cfg.accounts,
            existing_secret_owners=host_owners,
        )
    )
    if errors:
        raise ConfigError("; ".join(errors))
    return YamlStrategiesImportPlan(
        action="import",
        digest=raw.digest,
        strategies=MappingProxyType(converted),
    )


def parse_config_text(text: str, *, env: Mapping[str, str] | None = None) -> GatewayConfig:
    """safe_load -> env expansion -> strict msgspec convert without cross-validation."""
    env_map = os.environ if env is None else env
    raw_tree = _parse_yaml(text)
    if not isinstance(raw_tree, dict):
        raise ConfigError("YAML root must be a mapping")
    expanded = expand_env_in_tree(raw_tree, env_map)
    return _convert_tree(expanded)


def load_config_text(
    text: str, *, env: Mapping[str, str] | None = None, platform: str | None = None
) -> GatewayConfig:
    """safe_load -> env expansion -> strict convert -> cross validation.

    YAML errors carry only line/column and schema errors only the field path and expected type; both are raised
    outside the handler with ``from None`` so ``__cause__`` and ``__context__`` stay ``None`` (no source text)."""
    return validate_config(parse_config_text(text, env=env), platform=platform)


def read_config_file(path: str | Path) -> str:
    """Read a config file as UTF-8 text; I/O and decoding failures become a sanitized ``ConfigError`` that names only
    the failure class (errno name), never the path or any file byte."""
    message = ""
    try:
        return Path(path).read_text(encoding="utf-8-sig")
    except UnicodeDecodeError:
        message = "config file is not valid UTF-8 text"
    except OSError as exc:
        kind = errno.errorcode.get(exc.errno, "error") if isinstance(exc.errno, int) else type(exc).__name__
        message = f"config file cannot be read ({kind})"
    raise ConfigError(message) from None


def load_config(
    path: str | Path, *, env: Mapping[str, str] | None = None, platform: str | None = None
) -> GatewayConfig:
    return validate_config(parse_config_text(read_config_file(path), env=env), platform=platform)
