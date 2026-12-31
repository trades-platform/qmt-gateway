"""When background tasks fire: rule validation, the times of a day, due times, the next time and previews.

Pure functions of the rules, the current time and a calendar lookup; nothing here reads or stores anything. The
preview shown to the user and the real scheduling use the same :class:`Schedule`.

Every rule has its own cursor: all its times up to and including the cursor are dealt with. One cursor per task would
lose a time that waits for the trading calendar as soon as another rule fires. Times and deadlines of a single rule
only ever increase, so within a rule one cursor is enough.
"""

from __future__ import annotations

import datetime
import re
from bisect import bisect_right
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

import msgspec

from qmt_gateway.constants import E_INVALID_PARAM
from qmt_gateway.errors import GatewayError

MAX_RULES = 8
MAX_TIMES = 48
MAX_WINDOWS = 8
MIN_EVERY_S = 60
MAX_EVERY_S = 86_400
HORIZON_DAYS = 400
_DAY_S = 86_400
_US = 1_000_000

Days = Literal["all", "trading", "closed"]
Source = Literal["TIMES", "EVERY"]
SkipReason = Literal["missed", "superseded", "calendar_unknown"]
# ``YYYYMMDD`` -> trading day, not a trading day, or unknown (``TradingCalendar.is_trading_day``).
CalendarLookup = Callable[[str], bool | None]

_HHMM_RE = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])")
_ERR_PATH_RE = re.compile(r" - at `(?:key` in `)?\$([^`]*)`\Z")
_WEEKDAYS = "一二三四五六日"
_DAYS_TEXT: dict[Days, str] = {"all": "每天", "trading": "仅交易日", "closed": "仅休市日"}


# ---------------------------------------------------------------------- Rules


class TimesRule(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True, tag_field="kind", tag="times"):
    times: tuple[str, ...]
    days: Days = "all"
    weekdays: tuple[int, ...] = ()
    month_days: tuple[int, ...] = ()


class EveryRule(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True, tag_field="kind", tag="every"):
    every_s: int
    windows: tuple[tuple[str, str], ...] = ()
    days: Days = "all"
    weekdays: tuple[int, ...] = ()
    month_days: tuple[int, ...] = ()


class EodRule(msgspec.Struct, frozen=True, kw_only=True, forbid_unknown_fields=True, tag_field="kind", tag="eod"):
    """After the end-of-day reconciliation of a trading day. It has no times: ``WorkerManager`` fires it."""


ClockRule = TimesRule | EveryRule
Rule = ClockRule | EodRule


def _invalid(field: str, msg: str) -> GatewayError:
    return GatewayError(E_INVALID_PARAM, f"{field}: {msg}", data={"field": field})


def _second_of_day(text: str, field: str) -> int:
    m = _HHMM_RE.fullmatch(text)
    if m is None:
        raise _invalid(field, "expected a time as HH:MM, from 00:00 to 23:59")
    return int(m.group(1)) * 3600 + int(m.group(2)) * 60


def _normalize(rule: Rule, where: str) -> Rule:
    if isinstance(rule, EodRule):
        return rule
    if rule.weekdays and rule.month_days:
        raise _invalid(f"{where}.month_days", "weekdays and month_days cannot be combined")
    if any(d not in range(1, 8) for d in rule.weekdays):
        raise _invalid(f"{where}.weekdays", "must be 1 (Monday) to 7 (Sunday)")
    if any(d != -1 and d not in range(1, 32) for d in rule.month_days):
        raise _invalid(f"{where}.month_days", "must be 1 to 31, or -1 for the last day of the month")
    weekdays = tuple(sorted(set(rule.weekdays)))
    month_days = tuple(sorted(set(rule.month_days), key=lambda d: d if d > 0 else 99))
    if isinstance(rule, TimesRule):
        for i, text in enumerate(rule.times):
            _second_of_day(text, f"{where}.times[{i}]")
        times = tuple(sorted(set(rule.times)))
        if not 1 <= len(times) <= MAX_TIMES:
            raise _invalid(f"{where}.times", f"needs 1 to {MAX_TIMES} times")
        return msgspec.structs.replace(rule, times=times, weekdays=weekdays, month_days=month_days)
    if not MIN_EVERY_S <= rule.every_s <= MAX_EVERY_S:
        raise _invalid(f"{where}.every_s", f"must be {MIN_EVERY_S} to {MAX_EVERY_S} seconds")
    if len(rule.windows) > MAX_WINDOWS:
        raise _invalid(f"{where}.windows", f"at most {MAX_WINDOWS} windows")
    for i, (start, end) in enumerate(rule.windows):
        if _second_of_day(start, f"{where}.windows[{i}]") >= _second_of_day(end, f"{where}.windows[{i}]"):
            raise _invalid(f"{where}.windows[{i}]", "must start before it ends, on the same day")
    windows = tuple(sorted(rule.windows))
    # Both ends of a window belong to it, so windows that merely touch would share a time.
    if any(a[1] >= b[0] for a, b in zip(windows, windows[1:], strict=False)):
        raise _invalid(f"{where}.windows", "windows must not overlap or touch")
    return msgspec.structs.replace(rule, windows=windows, weekdays=weekdays, month_days=month_days)


def parse_rules(raw: Any, *, field: str = "triggers") -> tuple[Rule, ...]:
    """Validate the rules of a task and bring them into a canonical form; raises ``E_INVALID_PARAM``."""
    if not isinstance(raw, (list, tuple)):
        raise _invalid(field, "must be a list")
    if len(raw) > MAX_RULES:
        raise _invalid(field, f"at most {MAX_RULES} rules")
    out: list[Rule] = []
    for i, item in enumerate(raw):
        where = f"{field}[{i}]"
        try:
            rule: Rule = msgspec.convert(item, TimesRule | EveryRule | EodRule)
        except msgspec.ValidationError as exc:
            msg = str(exc)
            at = _ERR_PATH_RE.search(msg)
            raise _invalid(where + (at.group(1) if at else ""), msg[: at.start()] if at else msg) from None
        if isinstance(rule, EodRule) and rule in out:
            raise _invalid(where, "the task already has this rule")
        out.append(_normalize(rule, where))
    return tuple(out)


def dump_rules(rules: Sequence[Rule]) -> list[dict[str, Any]]:
    """Plain JSON form of ``rules``, accepted by :func:`parse_rules`."""
    out: list[dict[str, Any]] = msgspec.to_builtins(list(rules))
    return out


def summarize(rule: Rule) -> str:
    """One line for the user, such as ``仅交易日，每 5 分钟（09:30-11:30、13:00-15:00）``."""
    if isinstance(rule, EodRule):
        return "交易日日终对账后"
    parts = [_DAYS_TEXT[rule.days]]
    if rule.weekdays:
        parts.append("、".join(f"周{_WEEKDAYS[d - 1]}" for d in rule.weekdays))
    if rule.month_days:
        parts.append("每月 " + "、".join("月末" if d == -1 else f"{d} 日" for d in rule.month_days))
    if rule.days == "all" and len(parts) > 1:
        parts.pop(0)
    if isinstance(rule, TimesRule):
        parts.append("、".join(rule.times))
    else:
        n, unit = next(
            (rule.every_s // size, unit)
            for size, unit in ((3600, "小时"), (60, "分钟"), (1, "秒"))
            if rule.every_s % size == 0
        )
        windows = "、".join(f"{a}-{b}" for a, b in rule.windows) or "全天"
        parts.append(f"每 {n} {unit}（{windows}）")
    return "，".join(parts)


# ---------------------------------------------------------------------- Results


@dataclass(frozen=True, slots=True)
class Fire:
    slot_us: int
    source: Source
    confirmed: bool = True  # False while the trading calendar does not know the day


@dataclass(frozen=True, slots=True)
class Due:
    slot_us: int
    source: Source
    deadline_us: int


@dataclass(frozen=True, slots=True)
class Skip:
    """Consecutive times of one local day that were passed over for the same reason."""

    slot_us: int
    last_slot_us: int
    count: int
    reason: SkipReason
    source: Source  # of the first one
    has_times: bool  # whether any of them was a fixed time


@dataclass(frozen=True, slots=True)
class Evaluation:
    """What to do now. Store ``skips``, the run for ``due`` and ``cursors`` in a single transaction."""

    due: Due | None
    skips: tuple[Skip, ...]
    cursors: tuple[int, ...]
    waiting_calendar: bool  # some time is held back until the calendar knows its day


@dataclass(frozen=True, slots=True)
class Preview:
    summaries: tuple[str, ...]
    day: str | None  # YYYYMMDD of the next day with any time
    day_count: int  # how often the task fires on that whole day
    upcoming: tuple[Fire, ...]
    warnings: tuple[str, ...]


# ---------------------------------------------------------------------- Schedule


def _seconds(rule: Rule) -> tuple[int, ...]:
    """Times of one day, as seconds since local midnight, ascending."""
    if isinstance(rule, EodRule):
        return ()
    if isinstance(rule, TimesRule):
        return tuple(_second_of_day(t, "") for t in rule.times)
    if not rule.windows:
        return tuple(range(0, _DAY_S, rule.every_s))
    return tuple(
        s for a, b in rule.windows for s in range(_second_of_day(a, ""), _second_of_day(b, "") + 1, rule.every_s)
    )


def _date_matches(rule: ClockRule, day: datetime.date) -> bool:
    if rule.weekdays:
        return day.isoweekday() in rule.weekdays
    if rule.month_days:
        last = (day + datetime.timedelta(days=1)).month != day.month
        return day.day in rule.month_days or (last and -1 in rule.month_days)
    return True


def needs_calendar(rule: Rule) -> bool:
    return isinstance(rule, EodRule) or rule.days != "all"


def _applies(rule: ClockRule, day: datetime.date, is_trading_day: CalendarLookup) -> bool | None:
    """Whether the rule fires on ``day``; ``None`` if that depends on an unknown trading calendar."""
    if not _date_matches(rule, day):
        return False
    if rule.days == "all":
        return True
    trading = is_trading_day(day.strftime("%Y%m%d"))
    if trading is None:
        return None
    return trading if rule.days == "trading" else not trading


class Schedule:
    """The rules of one task in the gateway's time zone."""

    def __init__(self, rules: Sequence[Rule], tz: datetime.tzinfo) -> None:
        self.rules = tuple(rules)
        self._tz = tz
        self._seconds = tuple(_seconds(r) for r in self.rules)

    # ------------------------------------------------------------------ Days and times

    def local_day(self, ts_us: int) -> datetime.date:
        return datetime.datetime.fromtimestamp(ts_us // _US, self._tz).date()

    def _day_slots(self, index: int, day: datetime.date) -> list[int]:
        """Times of rule ``index`` on ``day`` in microseconds, ascending."""
        midnight = datetime.datetime.combine(day, datetime.time(), self._tz)
        end = datetime.datetime.combine(day + datetime.timedelta(days=1), datetime.time(), self._tz)
        if midnight.utcoffset() == end.utcoffset():
            base = int(midnight.timestamp())
            return [(base + s) * _US for s in self._seconds[index]]
        # The clocks change on this day: go through the wall clock, where two times may become the same instant.
        wall = (midnight.replace(hour=s // 3600, minute=s // 60 % 60, second=s % 60) for s in self._seconds[index])
        return sorted({int(w.timestamp()) * _US for w in wall})

    def _days(self, first_us: int, last_us: int) -> Iterator[datetime.date]:
        day, last = self.local_day(first_us), self.local_day(last_us)
        while day <= last:
            yield day
            day += datetime.timedelta(days=1)

    def deadline(self, index: int, slot_us: int, start_deadline_s: int) -> int:
        """Until when the time may still start.

        For a periodic rule not beyond its next time. The trading calendar is ignored for that: an unconfirmed day
        counts as possible, so the deadline is always known and never too late.
        """
        limit = slot_us + start_deadline_s * _US
        rule = self.rules[index]
        if not isinstance(rule, EveryRule):
            return limit
        for day in self._days(slot_us, limit):
            if _date_matches(rule, day):
                slots = self._day_slots(index, day)
                pos = bisect_right(slots, slot_us)
                if pos < len(slots):
                    return min(limit, slots[pos])
        return limit

    # ------------------------------------------------------------------ Scheduling

    def next_fire(self, cursors: Sequence[int], is_trading_day: CalendarLookup) -> Fire | None:
        """First time after the cursors, or ``None`` within ``HORIZON_DAYS``.

        It lies in the past while a time is overdue or waits for the calendar.
        """
        best: Fire | None = None
        for i, rule in enumerate(self.rules):
            fire = self._next_of_rule(i, cursors[i], is_trading_day)
            if fire is None:
                continue
            if best is None or fire.slot_us < best.slot_us:
                best = fire
            elif fire.slot_us == best.slot_us:
                source: Source = "TIMES" if "TIMES" in (fire.source, best.source) else "EVERY"
                best = replace(best, source=source, confirmed=best.confirmed or fire.confirmed)
        return best

    def waiting_until(
        self, cursors: Sequence[int], now_us: int, *, start_deadline_s: int, is_trading_day: CalendarLookup
    ) -> int | None:
        """When the first time held back by :meth:`evaluate` for the calendar is given up; ``None`` without any."""
        fires = [(i, self._next_of_rule(i, cursors[i], is_trading_day)) for i in range(len(self.rules))]
        return min(
            (
                self.deadline(i, fire.slot_us, start_deadline_s)
                for i, fire in fires
                if fire is not None and not fire.confirmed and fire.slot_us <= now_us
            ),
            default=None,
        )

    def _next_of_rule(self, index: int, after_us: int, is_trading_day: CalendarLookup) -> Fire | None:
        rule = self.rules[index]
        if isinstance(rule, EodRule):
            return None
        day = self.local_day(after_us)
        for _ in range(HORIZON_DAYS + 1):
            applies = _applies(rule, day, is_trading_day)
            if applies is not False:
                slots = self._day_slots(index, day)
                pos = bisect_right(slots, after_us)
                if pos < len(slots):
                    return Fire(slots[pos], _source(rule), applies is True)
            day += datetime.timedelta(days=1)
        return None

    def evaluate(
        self,
        cursors: Sequence[int],
        now_us: int,
        *,
        start_deadline_s: int,
        is_trading_day: CalendarLookup,
        recorded: Callable[[int], bool] = lambda _slot_us: False,
    ) -> Evaluation:
        """Decide about all times between the cursors and now.

        At most one is due: the latest fixed time that may still start, else the latest such periodic time. A time
        whose day the calendar does not know is held back until its deadline without recording anything.
        ``recorded`` tells whether a time already has a run, which happens when two rules share a time.
        """
        found: dict[int, tuple[Source, SkipReason | None, int]] = {}  # reason None: may start; int: deadline
        new_cursors: list[int] = []
        waiting = False
        for i, rule in enumerate(self.rules):
            if isinstance(rule, EodRule):
                new_cursors.append(max(cursors[i], now_us))
                continue
            cursor, held = cursors[i], False
            source = _source(rule)
            for day in self._days(cursor, now_us):
                slots = self._day_slots(i, day)
                slots = slots[bisect_right(slots, cursor) : bisect_right(slots, now_us)]
                applies = _applies(rule, day, is_trading_day) if slots else False
                if applies is False:
                    continue
                for slot in slots:
                    # A periodic time followed by another one up to now has expired. Skipping the exact deadline for
                    # those keeps a long backlog cheap.
                    in_time = now_us < slot + start_deadline_s * _US and (source == "TIMES" or slot == slots[-1])
                    deadline = self.deadline(i, slot, start_deadline_s) if in_time else 0
                    in_time = in_time and now_us < deadline
                    if applies is None and in_time:
                        cursor, held = slot - 1, True
                        break
                    reason: SkipReason | None = (
                        "calendar_unknown" if applies is None else None if in_time else "missed"
                    )
                    known = found.get(slot)
                    if known is None or _rank(source, reason) > _rank(known[0], known[1]):
                        found[slot] = (source, reason, deadline)
                if held:
                    break
            waiting = waiting or held
            new_cursors.append(cursor if held else max(cursor, now_us))

        open_slots = sorted(s for s in found if not recorded(s))
        startable = [s for s in open_slots if found[s][1] is None]
        chosen = max((s for s in startable if found[s][0] == "TIMES"), default=max(startable, default=None))
        due = Due(chosen, found[chosen][0], found[chosen][2]) if chosen is not None else None
        return Evaluation(
            due=due,
            skips=tuple(self._group_skips((s, found[s][0], found[s][1]) for s in open_slots if s != chosen)),
            cursors=tuple(new_cursors),
            waiting_calendar=waiting,
        )

    def _group_skips(self, items: Iterable[tuple[int, Source, SkipReason | None]]) -> Iterator[Skip]:
        group: Skip | None = None
        for slot, source, reason in items:
            why: SkipReason = reason or "superseded"
            if group and group.reason == why and self.local_day(group.slot_us) == self.local_day(slot):
                group = replace(
                    group,
                    last_slot_us=slot,
                    count=group.count + 1,
                    has_times=group.has_times or source == "TIMES",
                )
                continue
            if group:
                yield group
            group = Skip(slot, slot, 1, why, source, source == "TIMES")
        if group:
            yield group

    # ------------------------------------------------------------------ For the user

    def require_reachable(self, now_us: int, is_trading_day: CalendarLookup, *, field: str = "triggers") -> None:
        """Reject a rule that can never fire, such as Saturdays on trading days only."""
        for i, rule in enumerate(self.rules):
            if not isinstance(rule, EodRule) and self._next_of_rule(i, now_us, is_trading_day) is None:
                raise _invalid(f"{field}[{i}]", f"never fires within the next {HORIZON_DAYS} days")

    def preview(
        self, now_us: int, is_trading_day: CalendarLookup, *, timeout_s: int | None = None, count: int = 10
    ) -> Preview:
        upcoming: list[Fire] = []
        after = now_us
        while len(upcoming) < count:
            fire = self.next_fire([after] * len(self.rules), is_trading_day)
            if fire is None:
                break
            upcoming.append(fire)
            after = fire.slot_us
        day = self.local_day(upcoming[0].slot_us) if upcoming else None
        day_slots = {
            slot
            for i, rule in enumerate(self.rules)
            if day is not None and not isinstance(rule, EodRule) and _applies(rule, day, is_trading_day) is not False
            for slot in self._day_slots(i, day)
        }
        warnings: list[str] = []
        interval = min((r.every_s for r in self.rules if isinstance(r, EveryRule)), default=None)
        if timeout_s is not None and interval is not None and timeout_s > interval:
            warnings.append("执行超时长于触发间隔：上次没有结束时，之后的周期时刻会被跳过。")
        return Preview(
            summaries=tuple(summarize(r) for r in self.rules),
            day=day.strftime("%Y%m%d") if day is not None else None,
            day_count=len(day_slots),
            upcoming=tuple(upcoming),
            warnings=tuple(warnings),
        )


def _source(rule: ClockRule) -> Source:
    return "TIMES" if isinstance(rule, TimesRule) else "EVERY"


def _rank(source: Source, reason: SkipReason | None) -> tuple[bool, bool, bool]:
    """Which rule speaks for a shared time: one that lets it start, then a confirmed one, then a fixed time."""
    return reason is None, reason != "calendar_unknown", source == "TIMES"
