"""Northbound identities of background workers: read-only, for one process each and never stored.

A service gets one only if its parameters contain ``gateway_access``. The secret exists in this table and in the first
message to the process, nowhere else. The table is separate from the strategies on purpose: issuing or revoking a
secret here neither publishes a strategy configuration nor touches the session of a strategy.
"""

from __future__ import annotations

import logging
import secrets
from collections.abc import Callable, Iterable, Mapping
from typing import Annotated, Any

import msgspec

from qmt_gateway.config import WORKER_STRATEGY_PREFIX, GatewayConfig, normalize_strategy_id
from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.core.strategy_registry import (
    PublishedStrategy,
    StrategyDesiredSnapshot,
    StrategyLimitsSnapshot,
    StrategyRevConfig,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.nb_auth import derive_key
from qmt_gateway.redaction import derived_key_forms

log = logging.getLogger("qmt_gateway.core.worker_identity")

ACCESS_PARAM = "gateway_access"


class GatewayAccess(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """``params.gateway_access``. There is deliberately no way to ask for trading."""

    accounts: Annotated[tuple[str, ...], msgspec.Meta(min_length=1)]
    allow_download: bool = False


class GatewayLogin(msgspec.Struct, frozen=True, kw_only=True):
    """What the process needs to connect; sent to it as ``config.gateway``."""

    url: str
    gateway_id: str
    strategy_id: str
    secret: str
    accounts: tuple[str, ...]

    def __repr__(self) -> str:
        return f"GatewayLogin({self.strategy_id!r})"

    def secret_forms(self) -> list[str]:
        """Everything that must never show up in a log."""
        return [self.secret, *derived_key_forms(self.secret)]


def declared_access(params: Mapping[str, Any]) -> GatewayAccess | None:
    """What the parameters ask for, whether or not it can be granted; for display."""
    try:
        return msgspec.convert(params.get(ACCESS_PARAM), GatewayAccess | None)
    except msgspec.ValidationError:
        return None


class IdentityRefused(Exception):
    """The service must not start; ``reason`` is shown to the user."""

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason


def _no_url() -> str | None:
    return None


def _no_strategies() -> Iterable[str]:
    return ()


class WorkerIdentities:
    """Secrets of the running processes; loop thread only."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        local_url: Callable[[], str | None] = _no_url,
        strategy_ids: Callable[[], Iterable[str]] = _no_strategies,
        pin_secrets: Callable[[Iterable[str]], None] = lambda _forms: None,
    ) -> None:
        """``local_url``: a listener only this host can reach. ``strategy_ids``: all of them, also archived ones."""
        self._accounts = frozenset(config.accounts)
        self._gateway_id = config.northbound_gateway_id()
        self._local_url = local_url
        self._strategy_ids = strategy_ids
        self._pin_secrets = pin_secrets
        self._logins: dict[str, GatewayLogin] = {}
        self._live: dict[str, PublishedStrategy] = {}
        self._on_revoked: list[Callable[[str], None]] = []
        self.version = 0  # changes with every secret issued or revoked

    @property
    def live(self) -> Mapping[str, PublishedStrategy]:
        """Identities that may connect now, by their northbound name."""
        return self._live

    def parse_access(self, params: Mapping[str, Any]) -> GatewayAccess | None:
        """What the parameters ask for; raises ``E_INVALID_PARAM`` if that cannot be granted."""
        raw = params.get(ACCESS_PARAM)
        if raw is None:
            return None
        field = f"params.{ACCESS_PARAM}"
        try:
            access = msgspec.convert(raw, GatewayAccess)
        except msgspec.ValidationError as exc:
            raise GatewayError(E_INVALID_PARAM, f"{field}: {exc}", data={"field": field}) from None
        field += ".accounts"
        if unknown := sorted(set(access.accounts) - self._accounts):
            raise GatewayError(E_INVALID_PARAM, f"{field}: unknown account {unknown[0]!r}", data={"field": field})
        if len(set(access.accounts)) != len(access.accounts):
            raise GatewayError(E_INVALID_PARAM, f"{field}: must not repeat an account", data={"field": field})
        return access

    def prepare(self, worker_id: str, access: GatewayAccess) -> GatewayLogin:
        """A login with a new secret, which works only after :meth:`admit`."""
        sid = WORKER_STRATEGY_PREFIX + worker_id
        norm = normalize_strategy_id(sid)
        taken = next((s for s in self._strategy_ids() if normalize_strategy_id(s) == norm), None)
        if taken is not None:
            raise IdentityRefused("identity_conflict", f"strategy {taken!r} already uses the name {sid!r}")
        url = self._local_url()
        if url is None:
            raise IdentityRefused(
                "no_local_northbound",
                "gateway_access needs a northbound listener on this host: tcp:// on a loopback address, "
                "unix:// or npipe://",
            )
        return GatewayLogin(
            url=url,
            gateway_id=self._gateway_id,
            strategy_id=sid,
            secret=secrets.token_urlsafe(48),
            accounts=access.accounts,
        )

    def admit(self, login: GatewayLogin, access: GatewayAccess) -> None:
        """Let the process connect. Its secret is known to the redaction before anything can log it."""
        sid = login.strategy_id
        self.revoke(sid)
        self._logins[sid] = login
        self._pin()
        self.version += 1
        self._live[sid] = PublishedStrategy(
            sid=sid,
            kind="unmanaged_sdk",
            effective_rev=1,
            config=StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=access.accounts,
                can_trade=False,
                observe_all=True,
                allow_download=access.allow_download,
                # Only the current process knows the secret, so an older session can only be a leftover of it.
                duplicate_session="replace",
            ),
            key_bytes=derive_key(login.secret),
            credential_version=self.version,
            limits=StrategyLimitsSnapshot(sid, None, None, None, 1),
            desired=StrategyDesiredSnapshot(sid, "stopped", "none", 0, None, None, None, "worker", 0),
        )

    def revoke(self, strategy_id: str) -> None:
        """The process is gone: its secret stops working and its sessions are closed."""
        if self._live.pop(strategy_id, None) is None:
            return
        del self._logins[strategy_id]
        self._pin()
        self.version += 1
        for callback in list(self._on_revoked):
            try:
                callback(strategy_id)
            except Exception:
                log.exception("closing the sessions of %s failed", strategy_id)

    def _pin(self) -> None:
        self._pin_secrets([form for login in self._logins.values() for form in login.secret_forms()])

    def subscribe_revoked(self, callback: Callable[[str], None]) -> None:
        self._on_revoked.append(callback)

    def unsubscribe_revoked(self, callback: Callable[[str], None]) -> None:
        if callback in self._on_revoked:
            self._on_revoked.remove(callback)


__all__ = ["ACCESS_PARAM", "GatewayAccess", "GatewayLogin", "IdentityRefused", "WorkerIdentities", "declared_access"]
