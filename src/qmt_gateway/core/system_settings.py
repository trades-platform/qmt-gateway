"""DB-backed system settings maintained from the Web workbench (never from the gateway config file).

Non-sensitive values live in ``system_settings`` (one JSON document + CAS ``version`` per section); credentials live in
``system_secrets``, which every published backup empties. Credentials are pinned in the log/alert redactor before they
are written and are never part of audit details, error messages or ``repr``.
"""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from functools import partial
from typing import Annotated, Any
from urllib.parse import quote, urlsplit

import msgspec

from qmt_gateway.clock import Clock
from qmt_gateway.constants import E_CONFLICT, E_INVALID_PARAM, E_SAFE_MODE
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.errors import GatewayError
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.repos import GatewayRepo

SECTION_TICKFLOW_FALLBACK = "quote_fallback.tickflow"
_TICKFLOW_API_KEY = f"{SECTION_TICKFLOW_FALLBACK}.api_key"

_MAX_BASE_URL_LEN = 256
_PRINTABLE_ASCII_RE = re.compile(r"[\x21-\x7e]+")
_API_KEY_RE = re.compile(r"[\x21-\x7e]{8,256}")
_HOSTNAME_RE = re.compile(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?")
_ERROR_FIELD_RE = re.compile(r"`\$\.(\w+)")


class TickflowFallbackConfig(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    enabled: bool = False
    base_url: str = "https://api.tickflow.org"
    request_timeout_ms: Annotated[int, msgspec.Meta(ge=1_000, le=15_000)] = 5_000
    poll_interval_ms: Annotated[int, msgspec.Meta(ge=1_000, le=8_000)] = 3_000
    batch_size: Annotated[int, msgspec.Meta(ge=1, le=200)] = 100
    link_down_debounce_ms: Annotated[int, msgspec.Meta(ge=1_000, le=120_000)] = 5_000
    stall_timeout_ms: Annotated[int, msgspec.Meta(ge=5_000, le=300_000)] = 15_000
    recover_stable_ms: Annotated[int, msgspec.Meta(ge=5_000, le=600_000)] = 30_000


@dataclass(frozen=True, slots=True)
class TickflowFallbackSettings:
    config: TickflowFallbackConfig
    api_key: str | None = field(repr=False)
    version: int
    updated_us: int | None
    updated_by: str | None
    valid: bool = True  # False: the stored JSON was rejected and `config` holds the (disabled) defaults


TickflowReloadHook = Callable[[TickflowFallbackSettings], None]


def mask_api_key(api_key: str | None) -> str | None:
    """Recognizable hint for operators; short keys are fully hidden so at most 8 of >= 20 characters are shown."""
    if api_key is None:
        return None
    return f"{api_key[:4]}****{api_key[-4:]}" if len(api_key) >= 20 else "****"


def _invalid(msg: str, *, field_name: str, reason: str | None = None) -> GatewayError:
    data = {"field": field_name}
    if reason is not None:
        data["reason"] = reason
    return GatewayError(E_INVALID_PARAM, msg, data=data)


def _normalize_base_url(raw: str) -> str:
    """Canonical ``https://host[:port]``; equal results mean the same origin, i.e. the same API-key recipient."""
    err = _invalid(
        "base_url must be https://host[:port] without credentials, path, query or fragment", field_name="base_url"
    )
    text = raw.strip()
    # urlsplit() silently drops tabs/newlines, so reject them before parsing.
    if len(text) > _MAX_BASE_URL_LEN or _PRINTABLE_ASCII_RE.fullmatch(text) is None:
        raise err
    try:
        parts = urlsplit(text)
        host, port = parts.hostname, parts.port
    except ValueError:
        raise err from None
    if any(c in text for c in "@?#%") or parts.path not in ("", "/"):  # "%" also covers IPv6 zone ids
        raise err
    if parts.scheme != "https" or not host or port == 0:
        raise err
    if ":" in host:
        try:
            host = f"[{ipaddress.IPv6Address(host).compressed}]"
        except ValueError:
            raise err from None
    elif _HOSTNAME_RE.fullmatch(host) is None:
        raise err
    return f"https://{host}" if port in (None, 443) else f"https://{host}:{port}"


def _normalize_api_key(raw: str | None) -> str | None:
    if not raw:
        return None
    key = raw.strip()
    if _API_KEY_RE.fullmatch(key) is None:
        raise _invalid("api_key must be 8-256 visible ASCII characters", field_name="api_key")
    return key


def _parse_config(raw: Any) -> TickflowFallbackConfig:
    try:
        cfg = msgspec.convert(raw, TickflowFallbackConfig)
    except msgspec.ValidationError as exc:
        hit = _ERROR_FIELD_RE.search(str(exc))
        raise _invalid(f"invalid config: {exc}", field_name=hit.group(1) if hit else "config") from None
    return msgspec.structs.replace(cfg, base_url=_normalize_base_url(cfg.base_url))


def redaction_forms(secrets: Iterable[str]) -> list[str]:
    return [form for s in secrets for form in (s, quote(s, safe=""))]


class SystemSettingsStore:
    """Validated CAS access to ``system_settings`` / ``system_secrets`` plus post-commit reload hooks."""

    def __init__(
        self,
        db: Database,
        repo: GatewayRepo,
        *,
        clock: Clock,
        alerts: AlertSink,
        on_pinned_secrets: Callable[[Iterable[str]], None],
    ) -> None:
        self._db = db
        self._repo = repo
        self._clock = clock
        self._alerts = alerts
        self._on_pinned_secrets = on_pinned_secrets
        self._tickflow_hooks: list[TickflowReloadHook] = []

    def load_from_db(self) -> None:
        """Pin every stored secret for redaction; a damaged section is reported but never blocks startup."""
        self._pin_secrets()
        if not self.get_tickflow_fallback().valid:
            self._alerts.emit(
                "SYSTEM_SETTINGS_INVALID",
                level="ERROR",
                msg=f"stored settings {SECTION_TICKFLOW_FALLBACK} are invalid; treated as disabled",
                data={"section": SECTION_TICKFLOW_FALLBACK},
            )

    def on_tickflow_fallback_updated(self, hook: TickflowReloadHook) -> None:
        """Register a synchronous hook called with the new settings after each committed update."""
        self._tickflow_hooks.append(hook)

    def _pin_secrets(self, *pending: str) -> None:
        self._on_pinned_secrets(redaction_forms([*self._repo.list_system_secret_values(), *pending]))

    def get_tickflow_fallback(self) -> TickflowFallbackSettings:
        api_key = self._repo.get_system_secret(_TICKFLOW_API_KEY)
        row = self._repo.get_system_setting(SECTION_TICKFLOW_FALLBACK)
        if row is None:
            return TickflowFallbackSettings(TickflowFallbackConfig(), api_key, 0, None, None)
        valid = True
        try:
            config = _parse_config(msgspec.json.decode(row.value_json))
        except (msgspec.DecodeError, GatewayError):
            config, valid = TickflowFallbackConfig(), False
        return TickflowFallbackSettings(config, api_key, row.version, row.updated_us, row.actor, valid)

    def update_tickflow_fallback(
        self,
        config: Mapping[str, Any],
        *,
        expected_version: int,
        api_key: str | None,
        clear_api_key: bool,
        actor: str,
    ) -> TickflowFallbackSettings:
        """Replace the whole section. An empty ``api_key`` keeps the stored one; removal needs ``clear_api_key``."""
        if self._db.safe_mode:
            raise GatewayError(E_SAFE_MODE, "database is in SAFE_MODE; settings writes refused")
        missing = [f for f in TickflowFallbackConfig.__struct_fields__ if f not in config]
        if missing:
            raise _invalid(f"config is missing {', '.join(missing)}", field_name=missing[0])
        new_config = _parse_config(config)
        new_key = _normalize_api_key(api_key)
        if new_key is not None and clear_api_key:
            raise _invalid("api_key and clear_api_key are mutually exclusive", field_name="api_key")

        cur = self.get_tickflow_fallback()
        if cur.version != expected_version:
            raise self._stale(cur.version)
        # A stored key may only ever be sent to the origin it was entered for.
        same_origin = cur.valid and cur.config.base_url == new_config.base_url
        if cur.api_key is not None and new_key is None and not clear_api_key and not same_origin:
            raise _invalid(
                "changing the base_url host requires re-entering api_key",
                field_name="api_key",
                reason="api_key_reentry_required",
            )
        final_key = new_key if new_key is not None else (None if clear_api_key else cur.api_key)
        if new_config.enabled and final_key is None:
            raise _invalid("enabling requires an api_key", field_name="api_key", reason="api_key_required")

        if final_key == cur.api_key:
            secret_action = "kept"
        else:
            secret_action = "cleared" if final_key is None else "updated"
        old_values, new_values = msgspec.structs.asdict(cur.config), msgspec.structs.asdict(new_config)
        now_us = self._clock.now_us()
        updated = TickflowFallbackSettings(new_config, final_key, expected_version + 1, now_us, actor)

        if new_key is not None:
            self._pin_secrets(new_key)
        with UnitOfWork(self._db) as uow:
            version = self._repo.save_system_setting(
                uow,
                section=SECTION_TICKFLOW_FALLBACK,
                value_json=msgspec.json.encode(new_config).decode("utf-8"),
                expected_version=expected_version,
                actor=actor,
                now_us=now_us,
            )
            if version is None:
                raise self._stale(cur.version)
            if secret_action == "updated" and final_key is not None:
                self._repo.set_system_secret(uow, key=_TICKFLOW_API_KEY, value=final_key, actor=actor, now_us=now_us)
            elif secret_action == "cleared":
                self._repo.delete_system_secret(uow, _TICKFLOW_API_KEY)
            self._repo.insert_audit(
                uow,
                now_us=now_us,
                actor=actor,
                action="SYSTEM_SETTINGS_UPDATE",
                target=SECTION_TICKFLOW_FALLBACK,
                detail={
                    "version": version,
                    "changes": {
                        k: {"old": old_values[k], "new": v} for k, v in new_values.items() if old_values[k] != v
                    },
                    "secret_action": secret_action,
                },
            )
            uow.after_commit_io(self._pin_secrets)
            for hook in self._tickflow_hooks:
                uow.after_commit_io(partial(hook, updated))
        return updated

    def resolve_tickflow_test_target(
        self, *, base_url: str | None, api_key: str | None, request_timeout_ms: int | None
    ) -> tuple[TickflowFallbackConfig, str]:
        """Unsaved form values completed from the stored ones; the stored key only goes to its own origin."""
        cur = self.get_tickflow_fallback()
        raw = msgspec.structs.asdict(cur.config)
        if base_url is not None:
            raw["base_url"] = base_url
        if request_timeout_ms is not None:
            raw["request_timeout_ms"] = request_timeout_ms
        config = _parse_config(raw)
        key = _normalize_api_key(api_key)
        if key is not None:
            return config, key
        if cur.api_key is None:
            raise _invalid("an api_key is required", field_name="api_key", reason="api_key_required")
        if not cur.valid or config.base_url != cur.config.base_url:
            raise _invalid(
                "testing another base_url requires entering api_key",
                field_name="api_key",
                reason="api_key_reentry_required",
            )
        return config, cur.api_key

    @staticmethod
    def _stale(current_version: int) -> GatewayError:
        return GatewayError(
            E_CONFLICT,
            "settings were changed elsewhere; reload and retry",
            data={"reason": "stale_version", "current_version": current_version},
        )
