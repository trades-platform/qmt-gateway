"""Live-trading guards of an account, and the static check a managed live strategy must pass before it is started.

The northbound session policy and the preflight read the same functions, so the gateway never starts a strategy whose
host would refuse the policy it is then given.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

from qmt_gateway.config import GatewayConfig, RiskConfig
from qmt_gateway.core.strategy_registry import AllocAccountSnapshot, StrategyRevConfig


def daily_actions_limited(risk: RiskConfig, account_id: str) -> bool:
    return risk.for_account(account_id).max_daily_actions is not None


def self_trade_guarded(risk: RiskConfig, aa: AllocAccountSnapshot | None) -> bool:
    return (aa is not None and aa.state == "ACTIVE" and aa.config.self_trade != "off") or risk.self_trade.mode != "off"


def effective_session_guard(
    risk: RiskConfig,
    alloc_accounts: Mapping[str, AllocAccountSnapshot],
    accounts: Collection[str],
) -> str:
    """``enforce`` when every order of a session on ``accounts`` is checked against trading hours.

    Shared accounts are always checked (risk rule 0a), whatever ``risk.session_guard`` says.
    """
    if risk.session_guard == "enforce":
        return "enforce"
    states = [aa.state if (aa := alloc_accounts.get(acc)) is not None else None for acc in accounts]
    return "enforce" if states and all(s == "ACTIVE" for s in states) else risk.session_guard


@dataclass(frozen=True, slots=True)
class PreflightIssue:
    code: str
    message: str
    account_id: str | None = None
    name: str | None = None  # environment variable or agent the issue is about

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.account_id is not None:
            out["account_id"] = self.account_id
        if self.name is not None:
            out["name"] = self.name
        return out


@dataclass(frozen=True, slots=True)
class PreflightReport:
    blockers: tuple[PreflightIssue, ...] = ()
    warnings: tuple[PreflightIssue, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": not self.blockers,
            "blockers": [i.to_dict() for i in self.blockers],
            "warnings": [i.to_dict() for i in self.warnings],
        }


@dataclass(frozen=True, slots=True)
class PreflightFacts:
    """Runtime state that only produces warnings: it changes by itself, and must not stop a restore or a retry."""

    online_agents: frozenset[str] = frozenset()
    is_trading_day: bool | None = None
    cash_e4: Mapping[str, int] = field(default_factory=dict)  # strategy's allocated cash per account


_ALLOC_STATE_ISSUES: Mapping[str | None, tuple[str, str]] = {
    "ENABLING": ("alloc_enable_pending", "shared allocation on {acc} is still being enabled"),
    "DISABLING": ("alloc_disable_pending", "shared allocation on {acc} is being disabled"),
}
_ALLOC_OFF = ("alloc_not_enabled", "shared allocation is not enabled on {acc}")


def run_live_preflight(
    sid: str,
    rev: StrategyRevConfig,
    *,
    config: GatewayConfig,
    alloc_accounts: Mapping[str, AllocAccountSnapshot],
    environ: Mapping[str, str],
    facts: PreflightFacts,
) -> PreflightReport:
    """Collect everything known to keep managed live strategy ``sid`` from starting; other modes always pass."""
    if rev.kind != "managed" or rev.mode != "live":
        return PreflightReport()
    blockers: list[PreflightIssue] = []
    warnings: list[PreflightIssue] = []
    for acc in rev.allowed_accounts:
        aa = alloc_accounts.get(acc)
        if aa is None or aa.state != "ACTIVE":
            code, text = _ALLOC_STATE_ISSUES.get(aa.state if aa is not None else None, _ALLOC_OFF)
            blockers.append(PreflightIssue(code, text.format(acc=acc), account_id=acc))
        else:
            owner = aa.owners.get(sid)
            if owner is None or owner.state != "ACTIVE" or owner.trade_suspended:
                blockers.append(
                    PreflightIssue("not_active_owner", f"{sid} is not an active member of {acc}", account_id=acc)
                )
            elif facts.cash_e4.get(acc, 0) <= 0:
                warnings.append(PreflightIssue("no_cash", f"{sid} has no cash allocated on {acc}", account_id=acc))
        if not daily_actions_limited(config.risk, acc):
            blockers.append(
                PreflightIssue(
                    "daily_actions_unlimited", f"risk.accounts.{acc}.max_daily_actions is null", account_id=acc
                )
            )
        acct = config.accounts.get(acc)
        if acct is not None and acct.agent_id not in facts.online_agents:
            warnings.append(
                PreflightIssue("agent_offline", f"agent {acct.agent_id} is offline", account_id=acc, name=acct.agent_id)
            )
    for name in rev.env_passthrough:
        if name not in environ:
            blockers.append(
                PreflightIssue("env_missing", f"environment variable {name} is not set for the gateway", name=name)
            )
    sources = config.quotes.source_agents
    if not sources:
        blockers.append(PreflightIssue("no_quote_source", "quotes.source_agents is empty"))
    elif not facts.online_agents.intersection(sources):
        warnings.append(PreflightIssue("quote_source_offline", "no quote source agent is online"))
    if facts.is_trading_day is None:
        warnings.append(PreflightIssue("calendar_unknown", "it is not known whether today is a trading day"))
    return PreflightReport(tuple(blockers), tuple(warnings))
