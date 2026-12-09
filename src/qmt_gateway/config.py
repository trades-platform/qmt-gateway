"""Language-neutral YAML configuration loader: safe_load -> AST env expand -> msgspec strict convert (§11)."""

from __future__ import annotations

import importlib.util
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import msgspec
import yaml

from qmt_gateway.domain.accounts import ACCOUNT_ID_RE, PROVIDER_RE, AccountRef
from qmt_gateway.domain.enums import AccountType, InstrumentClass
from qmt_gateway.domain.money import ratio_str_to_bp, to_e4
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.transport.spi import Endpoint

_ENV_PATTERN = re.compile(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")
_B36_SINGLE_RE = re.compile(r"^[0-9A-Z]$")
_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
_RANGE_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)-([01]\d|2[0-3]):([0-5]\d)$")


class DatabaseConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    path: str = "gateway.db"
    event_retention_days: int = 5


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
    threshold: int = 4  # short-lived TCP/ZMQ link losses within window_s that raise AGENT_LINK_CHURN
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
    zmq_allow_ips: list[str] = msgspec.field(default_factory=list)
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


class RiskConfig(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    global_cfg: GlobalRiskConfig = msgspec.field(name="global", default_factory=GlobalRiskConfig)
    count_buy_to_return_in_daily_buy: bool = False
    accounts: dict[str, AccountRiskConfig] = msgspec.field(default_factory=dict)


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

    def has_zmq_endpoint(self) -> bool:
        return any(ep.lower().startswith("zmq+") for ep in self.agent_listen.endpoints)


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


def _parse_hhmm(text: str) -> int:
    m = _HHMM_RE.match(text)
    if not m:
        raise ConfigError(f"invalid HH:MM time: {text!r}")
    return int(m.group(1)) * 60 + int(m.group(2))


def _validate_trading_hours(ranges: list[str]) -> None:
    parsed: list[tuple[int, int]] = []
    for item in ranges:
        m = _RANGE_RE.match(item)
        if not m:
            raise ConfigError(f"invalid trading_hours range: {item!r}")
        start = int(m.group(1)) * 60 + int(m.group(2))
        end = int(m.group(3)) * 60 + int(m.group(4))
        if start >= end:
            raise ConfigError(f"trading_hours start >= end: {item!r}")
        parsed.append((start, end))
    parsed.sort()
    for i in range(1, len(parsed)):
        if parsed[i][0] < parsed[i - 1][1]:
            raise ConfigError(f"overlapping trading_hours ranges: {ranges}")


def _validate_nonneg_decimal_e4(value: str | None, field_name: str) -> None:
    if value is None:
        return
    try:
        v = to_e4(value)
    except GatewayError as exc:
        raise ConfigError(f"invalid decimal for {field_name}: {exc.msg}") from exc
    if v < 0:
        raise ConfigError(f"{field_name} must be non-negative")


def _validate_npipe(np: NpipeListenConfig) -> None:
    if not 1 <= np.backlog <= 16:
        raise ConfigError(f"agent_listen.npipe.backlog must be in [1, 16], got {np.backlog}")
    if not 4096 <= np.buffer_bytes <= 1 << 20:
        raise ConfigError(f"agent_listen.npipe.buffer_bytes must be in [4096, 1048576], got {np.buffer_bytes}")
    if not 100 <= np.close_linger_ms <= 30000:
        raise ConfigError(f"agent_listen.npipe.close_linger_ms must be in [100, 30000], got {np.close_linger_ms}")
    if np.sddl and (len(np.sddl) > 4096 or not np.sddl.isprintable() or not np.sddl.startswith(("D:", "O:", "G:"))):
        raise ConfigError("agent_listen.npipe.sddl must be a printable SDDL string starting with D:, O: or G:")


def _validate_link_churn(lc: LinkChurnConfig) -> None:
    if not 2 <= lc.threshold <= 100:
        raise ConfigError(f"agent_listen.link_churn.threshold must be in [2, 100], got {lc.threshold}")
    if not 10 <= lc.window_s <= 3600:
        raise ConfigError(f"agent_listen.link_churn.window_s must be in [10, 3600], got {lc.window_s}")
    if not 1 <= lc.short_lived_s <= lc.window_s:
        raise ConfigError(f"agent_listen.link_churn.short_lived_s must be in [1, window_s], got {lc.short_lived_s}")
    if not 30 <= lc.cooldown_s <= 86400:
        raise ConfigError(f"agent_listen.link_churn.cooldown_s must be in [30, 86400], got {lc.cooldown_s}")


def validate_config(cfg: GatewayConfig) -> GatewayConfig:
    """Cross-validate parsed GatewayConfig according to §11.3."""
    if not _B36_SINGLE_RE.match(cfg.node_id):
        raise ConfigError(f"node_id must match ^[0-9A-Z]$: {cfg.node_id!r}")
    if not _B36_SINGLE_RE.match(cfg.orders.broker_tag_prefix):
        raise ConfigError(f"broker_tag_prefix must match ^[0-9A-Z]$: {cfg.orders.broker_tag_prefix!r}")
    if cfg.orders.remark_max_len < 11:
        raise ConfigError(f"orders.remark_max_len must be >= 11, got {cfg.orders.remark_max_len}")
    if cfg.orders.direct_repay_encoding not in ("amount_float_1102", "amount_float_1101", "amount_int_1101"):
        raise ConfigError(f"invalid direct_repay_encoding: {cfg.orders.direct_repay_encoding!r}")
    for ic in cfg.orders.price_types.market_requires_protect_price:
        try:
            InstrumentClass(ic)
        except ValueError as exc:
            raise ConfigError(f"invalid instrument class in market_requires_protect_price: {ic!r}") from exc

    if not cfg.agent_listen.endpoints:
        raise ConfigError("agent_listen.endpoints must not be empty")
    has_zmq = False
    seen_pipes: set[str] = set()
    for ep_url in cfg.agent_listen.endpoints:
        try:
            ep = Endpoint.parse(ep_url)
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc
        if ep.scheme.startswith("zmq"):
            has_zmq = True
        if ep.scheme == "npipe":
            # Pipe names are case-insensitive: a second endpoint would trip our own FIRST_PIPE_INSTANCE.
            key = ep.path.casefold()
            if key in seen_pipes:
                raise ConfigError(f"duplicate npipe endpoint name (case-insensitive): {ep_url!r}")
            seen_pipes.add(key)
    _validate_npipe(cfg.agent_listen.npipe)
    _validate_link_churn(cfg.agent_listen.link_churn)
    if has_zmq:
        if importlib.util.find_spec("zmq") is None:
            raise ConfigError("pyzmq not installed")
        if not cfg.agent_listen.zmq_allow_ips:
            raise ConfigError("agent_listen.zmq_allow_ips must be non-empty when zmq+* endpoints are enabled")

    seen_tokens: set[str] = set()
    for agent_id, ag in cfg.agents.items():
        if not agent_id.strip():
            raise ConfigError("empty agent_id")
        if not PROVIDER_RE.match(ag.provider):
            raise ConfigError(f"invalid provider for agent {agent_id}: {ag.provider!r}")
        if len(ag.auth_token) < 32:
            raise ConfigError(f"auth_token for agent {agent_id} must be >= 32 chars")
        if ag.auth_token in seen_tokens:
            raise ConfigError(f"duplicate auth_token detected for agent {agent_id}")
        seen_tokens.add(ag.auth_token)

    seen_provider_phys: set[tuple[str, str, str]] = set()
    seen_agent_num: set[tuple[str, str]] = set()
    for acc_id, acc in cfg.accounts.items():
        if not ACCOUNT_ID_RE.match(acc_id):
            raise ConfigError(f"invalid logical account_id: {acc_id!r}")
        if acc.agent_id not in cfg.agents:
            raise ConfigError(f"account {acc_id} references unknown agent_id: {acc.agent_id!r}")
        if not acc.broker_account_id.strip():
            raise ConfigError(f"account {acc_id} has empty broker_account_id")
        if acc.account_type not in ("STOCK", "CREDIT"):
            raise ConfigError(f"account {acc_id} has invalid account_type: {acc.account_type!r}")
        provider = cfg.agents[acc.agent_id].provider
        pkey = (provider, acc.broker_account_id, acc.account_type)
        if pkey in seen_provider_phys:
            raise ConfigError(
                f"duplicate physical account mapping (provider, broker_account_id, account_type)={pkey}"
            )
        seen_provider_phys.add(pkey)
        ankey = (acc.agent_id, acc.broker_account_id)
        if ankey in seen_agent_num:
            raise ConfigError(
                f"duplicate broker_account_id {acc.broker_account_id!r} inside agent {acc.agent_id!r}"
            )
        seen_agent_num.add(ankey)

    _validate_trading_hours(cfg.recon.trading_hours)
    _parse_hhmm(cfg.recon.eod_time)
    _parse_hhmm(cfg.recon.day_rollover_time)
    if cfg.recon.grace_ms < 2 * cfg.recon.requery_ms:
        raise ConfigError(
            f"recon.grace_ms ({cfg.recon.grace_ms}) must be >= 2 * requery_ms ({cfg.recon.requery_ms})"
        )

    for acc_id, rcfg in cfg.risk.accounts.items():
        if acc_id not in cfg.accounts:
            raise ConfigError(f"risk.accounts references unknown account_id: {acc_id!r}")
        _validate_nonneg_decimal_e4(rcfg.max_order_notional_yuan, f"risk.accounts.{acc_id}.max_order_notional_yuan")
        _validate_nonneg_decimal_e4(
            rcfg.max_daily_buy_notional_yuan, f"risk.accounts.{acc_id}.max_daily_buy_notional_yuan"
        )
        _validate_nonneg_decimal_e4(
            rcfg.max_gross_exposure_yuan, f"risk.accounts.{acc_id}.max_gross_exposure_yuan"
        )
        if rcfg.min_maintenance_ratio is not None:
            try:
                bp = ratio_str_to_bp(rcfg.min_maintenance_ratio)
            except GatewayError as exc:
                raise ConfigError(f"invalid min_maintenance_ratio for {acc_id}: {exc.msg}") from exc
            if bp < 0:
                raise ConfigError(f"min_maintenance_ratio for {acc_id} must be non-negative")

    if cfg.quotes.sub_mode not in ("per_symbol", "whole_market"):
        raise ConfigError(f"invalid quotes.sub_mode: {cfg.quotes.sub_mode!r}")
    for sa in cfg.quotes.source_agents:
        if sa not in cfg.agents:
            raise ConfigError(f"quotes.source_agents references unknown agent_id: {sa!r}")

    return cfg


def load_config_text(text: str, *, env: Mapping[str, str] | None = None) -> GatewayConfig:
    env_map = os.environ if env is None else env
    try:
        raw_tree = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"YAML parse error: {exc}") from exc
    if not isinstance(raw_tree, dict):
        raise ConfigError("YAML root must be a mapping")

    expanded = expand_env_in_tree(raw_tree, env_map)
    try:
        cfg = msgspec.convert(expanded, GatewayConfig, strict=True)
    except msgspec.ValidationError as exc:
        raise ConfigError(f"config schema error: {exc}") from exc
    return validate_config(cfg)


def load_config(path: str | Path, *, env: Mapping[str, str] | None = None) -> GatewayConfig:
    p = Path(path)
    return load_config_text(p.read_text(encoding="utf-8-sig"), env=env)
