"""Public API for services under ``workers/``: ``Worker``, ``@task``, trigger rules, ``Run`` and ``Result``.

This is the only module a service may import from the gateway's packages.
"""

from __future__ import annotations

import datetime
import inspect
import re
import threading
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, Protocol, TypeVar, overload

import msgspec

MAX_TRIGGERS = 8
MAX_PARALLEL = 8
SECRET_REF_KEY = "x-qgw-secret-ref"

Days = Literal["all", "trading", "closed"]

_TASK_NAME_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_HHMM_RE = re.compile(r"([01][0-9]|2[0-3]):[0-5][0-9]")
_F = TypeVar("_F", bound=Callable[..., Any])


class Params(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Base class for service and task parameters. Use ``msgspec.Meta`` for titles and limits."""


# A field of this type must be configured as ``${ENV:NAME}``; the service sees the variable's value.
SecretRef = Annotated[str, msgspec.Meta(extra_json_schema={SECRET_REF_KEY: True})]


# Accounts picked from those of the gateway. Add ``x-qgw-account-type`` to offer only one type, see ``GatewayAccess``.
AccountList = Annotated[
    tuple[str, ...],
    msgspec.Meta(
        title="账户",
        description="可以读取的账户，至少一个",
        min_length=1,
        extra_json_schema={"x-qgw-widget": "account-list", "uniqueItems": True},
    ),
]


class GatewayAccess(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Type of the optional service parameter ``gateway_access``, which lets the service read from the gateway.

    It gives read access to ``accounts``, including the orders and trades of all strategies there, and to market data.
    Trading is never possible. The gateway only looks at the configured value, not at a default in the code.

    A service can narrow the form in a subclass: ``{"x-qgw-account-type": "CREDIT"}`` as ``extra_json_schema`` of
    ``accounts`` offers only such accounts, and ``{"const": False}`` for ``allow_download`` hides the switch and always
    saves ``false``. Both only affect the form.
    """

    accounts: AccountList
    allow_download: Annotated[
        bool, msgspec.Meta(title="允许下载历史数据", description="可下单时段内始终不能下载")
    ] = False


@dataclass(frozen=True, slots=True)
class GatewayLogin:
    """How to connect to the gateway. ``secret`` works only for this process; do not store it or pass it on."""

    url: str
    gateway_id: str
    strategy_id: str
    secret: str = field(repr=False)
    accounts: tuple[str, ...]


class GatewayQueryError(Exception):
    """A query failed. ``reason`` is ``"market_hours"`` for history requested while orders may be placed."""

    def __init__(self, code: str, msg: str = "", *, reason: str | None = None) -> None:
        super().__init__(": ".join(part for part in (code, msg, reason) if part))
        self.code = code
        self.reason = reason


class AccountStatus(msgspec.Struct, frozen=True, kw_only=True):
    account_id: str
    account_type: str  # "STOCK" or "CREDIT"
    readiness: str  # "READY" if the account can be queried


class Asset(msgspec.Struct, frozen=True, kw_only=True):
    """Amounts in yuan. The last three only exist for credit accounts."""

    account_id: str
    account_type: str
    total_asset: float | None
    available_cash: float | None
    market_value: float | None
    net_asset: float | None
    total_debt: float | None
    maintenance_ratio: float | None  # 1.5 is 150 %


class Position(msgspec.Struct, frozen=True, kw_only=True):
    account_id: str
    symbol: str
    name: str | None
    total_qty: int
    available_qty: int
    cost_price: float | None
    last_price: float | None
    market_value: float | None
    unrealized_pnl: float | None


class Debt(msgspec.Struct, frozen=True, kw_only=True):
    """An open contract of a credit account. Amounts in yuan; ``None`` if the broker did not tell."""

    account_id: str
    compact_id: str | None
    kind: str  # "FIN" (cash borrowed) or "SLO" (securities borrowed)
    symbol: str | None
    name: str | None
    open_date: str | None
    due_date: str | None
    year_rate: float | None  # 0.0835 is 8.35 % a year; the gateway rounds it to 0.0001
    remaining_qty: int | None
    remaining_amount: float | None  # without interest
    interest: float | None  # not paid yet


class MarketTable(msgspec.Struct, frozen=True, kw_only=True):
    """Bars of one symbol, one row for each entry of ``index``."""

    columns: list[str]
    index: list[Any]
    rows: list[list[Any]]


class DownloadJob(msgspec.Struct, frozen=True, kw_only=True):
    job_id: str
    state: str
    total: int
    done: int
    failed: int


class GatewayReader(Protocol):
    """Read access to the gateway, as ``self.gateway``. For ``async def`` methods only.

    All methods raise :class:`GatewayQueryError`. The connection is restored automatically; a query waits for it up
    to its timeout.
    """

    @property
    def accounts(self) -> tuple[str, ...]: ...
    async def get_account_status(self) -> list[AccountStatus]: ...
    async def get_asset(self, account_id: str) -> Asset: ...
    async def get_positions(self, account_id: str) -> list[Position]: ...
    async def get_debts(self, account_id: str) -> list[Debt]: ...
    async def get_market_data(
        self,
        symbols: Sequence[str],
        period: str,
        *,
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        fields: Sequence[str] | None = None,
        dividend_type: str = "none",
    ) -> dict[str, MarketTable]:
        """Bars of up to 50 symbols, by ``start_time``/``end_time`` (``YYYYMMDD[HHMMSS]``) or the last ``count``.

        Refused with ``reason="market_hours"`` while orders may be placed.
        """
        ...

    async def download_history(
        self, symbols: Sequence[str], period: str, *, start_date: str, end_date: str
    ) -> DownloadJob:
        """Needs ``allow_download``; refused while orders may be placed. Follow it with :meth:`download_status`."""
        ...

    async def download_status(self, job_id: str) -> DownloadJob: ...


# ---------------------------------------------------------------------- Default trigger rules


class Times(msgspec.Struct, frozen=True, kw_only=True, tag_field="kind", tag="times"):
    times: tuple[str, ...]
    days: Days
    weekdays: tuple[int, ...]
    month_days: tuple[int, ...]


class Every(msgspec.Struct, frozen=True, kw_only=True, tag_field="kind", tag="every"):
    every_s: int
    windows: tuple[tuple[str, str], ...]
    days: Days
    weekdays: tuple[int, ...]
    month_days: tuple[int, ...]


class AfterEod(msgspec.Struct, frozen=True, kw_only=True, tag_field="kind", tag="eod"):
    pass


Trigger = Times | Every | AfterEod


def _check_days(days: str, weekdays: Sequence[int], month_days: Sequence[int]) -> None:
    if days not in ("all", "trading", "closed"):
        raise ValueError(f"days must be 'all', 'trading' or 'closed', got {days!r}")
    if weekdays and month_days:
        raise ValueError("weekdays and month_days cannot be combined")
    if any(d not in range(1, 8) for d in weekdays):
        raise ValueError("weekdays must be 1 (Monday) to 7 (Sunday)")
    if any(d != -1 and d not in range(1, 32) for d in month_days):
        raise ValueError("month_days must be 1 to 31, or -1 for the last day")


def _check_hhmm(value: str) -> str:
    if _HHMM_RE.fullmatch(value) is None:
        raise ValueError(f"invalid time {value!r}; expected HH:MM")
    return value


def times(
    *at: str, days: Days = "all", weekdays: Sequence[int] = (), month_days: Sequence[int] = ()
) -> Times:
    """Fire at each ``HH:MM`` in ``at`` (gateway time zone)."""
    _check_days(days, weekdays, month_days)
    unique = tuple(sorted({_check_hhmm(t) for t in at}))
    if not 1 <= len(unique) <= 48:
        raise ValueError("times() needs 1 to 48 times")
    return Times(times=unique, days=days, weekdays=tuple(weekdays), month_days=tuple(month_days))


def every(
    seconds: int,
    *,
    windows: Sequence[str] = (),
    days: Days = "all",
    weekdays: Sequence[int] = (),
    month_days: Sequence[int] = (),
) -> Every:
    """Fire every ``seconds``, counted from the start of each window (``"09:30-11:30"``), or from 00:00 all day."""
    _check_days(days, weekdays, month_days)
    if not 60 <= seconds <= 86400:
        raise ValueError("every() needs 60 to 86400 seconds")
    parsed: list[tuple[str, str]] = []
    for window in windows:
        start, _, end = window.partition("-")
        if _check_hhmm(start) >= _check_hhmm(end):
            raise ValueError(f"window {window!r} must start before it ends")
        parsed.append((start, end))
    parsed.sort()
    if len(parsed) > 8 or any(a[1] >= b[0] for a, b in zip(parsed, parsed[1:], strict=False)):
        raise ValueError("windows must be at most 8 and must not overlap or touch")
    return Every(
        every_s=seconds, windows=tuple(parsed), days=days, weekdays=tuple(weekdays), month_days=tuple(month_days)
    )


def after_eod() -> AfterEod:
    """Fire once the end-of-day reconciliation of a trading day succeeded for at least one account.

    ``run.slot`` is midnight of that day, and ``run.failed_accounts`` names the accounts that were not reconciled.
    """
    return AfterEod()


# ---------------------------------------------------------------------- Runs


class RunCancelled(BaseException):
    """Raised by :meth:`Run.check_cancelled`. Not an ``Exception``, so ``except Exception`` does not swallow it."""


@dataclass(frozen=True, slots=True)
class Result:
    """What a run reports. ``ok=False`` marks the run as failed while keeping ``summary`` and ``data``."""

    summary: str = ""
    data: dict[str, Any] | None = None
    ok: bool = True


def _ignore_progress(_message: str, _current: float | None, _total: float | None) -> None:
    return None


@dataclass(eq=False, slots=True)
class Run:
    """One execution of a task. ``slot`` is the planned time, ``None`` when the user started the run by hand."""

    id: str
    task: str
    params: Any = field(default_factory=Params)
    source: str = "MANUAL"
    slot: datetime.datetime | None = None
    attempt: int = 1
    catch_up: bool = False
    failed_accounts: tuple[str, ...] = ()  # only after the end-of-day reconciliation: those it did not cover
    _cancel: threading.Event = field(default_factory=threading.Event, repr=False)
    _progress: Callable[[str, float | None, float | None], None] = field(default=_ignore_progress, repr=False)

    @property
    def cancelled(self) -> bool:
        return self._cancel.is_set()

    def check_cancelled(self) -> None:
        """Raise :class:`RunCancelled` once cancellation was requested. Plain functions must call this regularly."""
        if self._cancel.is_set():
            raise RunCancelled(self.id)

    def progress(self, message: str = "", *, current: float | None = None, total: float | None = None) -> None:
        """Show how far the run is. May be called as often as convenient; at most one update per second is sent."""
        self._progress(message, current, total)


# ---------------------------------------------------------------------- Tasks and services


@dataclass(frozen=True, slots=True)
class TaskSpec:
    name: str
    title: str
    triggers: tuple[Trigger, ...]
    params: type[Params]


@overload
def task(func: _F, /) -> _F: ...
@overload
def task(
    *, title: str = "", triggers: Iterable[Trigger] = (), params: type[Params] = Params
) -> Callable[[_F], _F]: ...
def task(
    func: _F | None = None,
    /,
    *,
    title: str = "",
    triggers: Iterable[Trigger] = (),
    params: type[Params] = Params,
) -> _F | Callable[[_F], _F]:
    """Mark a ``Worker`` method taking one :class:`Run` as a task; its name identifies the task.

    ``triggers`` are the suggested rules shown when the task first appears; the user decides whether to enable them.
    """
    rules = tuple(triggers)
    if len(rules) > MAX_TRIGGERS:
        raise ValueError(f"a task may have at most {MAX_TRIGGERS} triggers")

    def mark(fn: _F) -> _F:
        name = fn.__name__
        if _TASK_NAME_RE.fullmatch(name) is None:
            raise ValueError(f"invalid task name {name!r}; use lower-case letters, digits and '_'")
        if inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
            raise TypeError(f"task {name!r} must not be a generator")
        spec = TaskSpec(name=name, title=title or first_doc_line(fn) or name, triggers=rules, params=params)
        setattr(fn, "__qgw_task__", spec)
        return fn

    return mark if func is None else mark(func)


def first_doc_line(obj: object) -> str:
    return next(iter((inspect.getdoc(obj) or "").splitlines()), "")


class WorkerLogger(Protocol):
    """Structured log. Lines written during a run carry its run id."""

    def debug(self, msg: str, **fields: Any) -> None: ...
    def info(self, msg: str, **fields: Any) -> None: ...
    def warning(self, msg: str, **fields: Any) -> None: ...
    def error(self, msg: str, **fields: Any) -> None: ...


@dataclass(frozen=True, slots=True)
class WorkerContext:
    worker_id: str
    params: Any
    log: WorkerLogger
    state_dir: Path
    health: Callable[[str | None], None]
    gateway: GatewayLogin | None = None  # None without ``gateway_access``
    reader: GatewayReader | None = None


class Worker:
    """Base class of a service. Subclass it in ``workers/<name>.py`` and add ``@task`` methods, ``serve`` or both.

    ``async def`` methods run on the event loop and must not block it; plain functions run in a thread.
    """

    Params: ClassVar[type[Params]] = Params
    title: ClassVar[str] = ""
    # How many tasks may run at once. Raise it only if the tasks can safely share ``self``.
    max_parallel: ClassVar[int] = 1

    # Annotate ``params`` with the subclass's own ``Params`` for type checking.
    params: Any

    def __init__(self, ctx: WorkerContext) -> None:
        """Prepared by the host; acquire resources in :meth:`setup` instead of overriding this."""
        self._ctx = ctx
        self.worker_id = ctx.worker_id
        self.params = ctx.params
        self.log = ctx.log
        self.state_dir = ctx.state_dir

    @property
    def gateway(self) -> GatewayReader:
        """Read access to the gateway, connected before :meth:`setup`. Needs the parameter ``gateway_access``."""
        if self._ctx.reader is None:
            raise RuntimeError("this service has no gateway access: set its parameter gateway_access")
        return self._ctx.reader

    def setup(self) -> Any:
        """Prepare the service; it counts as running once this returns. May be ``async def``."""

    def teardown(self) -> Any:
        """Clean up before exit, after all runs and ``serve`` ended. Skipped if ``setup`` failed. May be async."""

    async def serve(self) -> None:
        """Optional endless loop next to the tasks. Returning ends the process, which is then restarted."""

    def health(self, problem: str | None) -> None:
        """Report a problem such as a lost data source, or ``None`` once it is gone. Never restarts the process."""
        self._ctx.health(problem)


__all__ = [
    "AccountList",
    "AccountStatus",
    "AfterEod",
    "Asset",
    "Debt",
    "DownloadJob",
    "Every",
    "GatewayAccess",
    "GatewayLogin",
    "GatewayQueryError",
    "GatewayReader",
    "MarketTable",
    "Params",
    "Position",
    "Result",
    "Run",
    "RunCancelled",
    "SecretRef",
    "Times",
    "Worker",
    "WorkerContext",
    "WorkerLogger",
    "after_eod",
    "every",
    "task",
    "times",
]
