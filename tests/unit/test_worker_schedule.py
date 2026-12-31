"""core/worker_schedule.py: times of a day, date conditions, due times, deadlines and previews."""

from __future__ import annotations

import datetime
import time
from collections.abc import Callable
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import CalendarConfig
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.worker_schedule import (
    Evaluation,
    Schedule,
    dump_rules,
    parse_rules,
    summarize,
)
from qmt_gateway.errors import GatewayError

TZ = FakeClock().tz
FIXED = {"kind": "times", "times": ["15:10", "09:00", "11:35", "09:00"]}
WINDOWS = {"kind": "every", "every_s": 300, "windows": [["13:00", "15:00"], ["09:30", "11:30"]]}


def us(text: str) -> int:
    """``MM-DD HH:MM[:SS]``; December is 2026, other months 2027."""
    year = 2026 if text.startswith("12-") else 2027
    fmt = "%Y-%m-%d %H:%M:%S" if text.count(":") == 2 else "%Y-%m-%d %H:%M"
    return int(datetime.datetime.strptime(f"{year}-{text}", fmt).replace(tzinfo=TZ).timestamp()) * 1_000_000


def hms(ts_us: int) -> str:
    return datetime.datetime.fromtimestamp(ts_us // 1_000_000, TZ).strftime("%m-%d %H:%M:%S").removesuffix(":00")


def schedule(*rules: dict[str, Any]) -> Schedule:
    return Schedule(parse_rules(list(rules)), TZ)


def open_day(_day: str) -> bool | None:
    return True


def unknown(_day: str) -> bool | None:
    return None


def day_times(s: Schedule, day: str, lookup: Callable[[str], bool | None] = open_day) -> list[tuple[str, str]]:
    """All times of ``day`` by walking ``next_fire``, as the real scheduling does."""
    out: list[tuple[str, str]] = []
    after = us(f"{day} 00:00") - 1
    while (fire := s.next_fire([after] * len(s.rules), lookup)) and hms(fire.slot_us).startswith(day):
        out.append((hms(fire.slot_us)[6:], fire.source))
        after = fire.slot_us
    return out


class Task:
    """What the gateway does with an evaluation: keep the cursors and remember which times have a record."""

    def __init__(self, start: str, *rules: dict[str, Any], deadline_s: int = 600) -> None:
        self.schedule = schedule(*rules)
        self.cursors: tuple[int, ...] = (us(start),) * len(rules)
        self.deadline_s = deadline_s
        self.recorded: set[int] = set()

    def at(self, now: str, lookup: Callable[[str], bool | None] = open_day) -> tuple[str | None, list[tuple[str, Any]]]:
        e: Evaluation = self.schedule.evaluate(
            self.cursors,
            us(now),
            start_deadline_s=self.deadline_s,
            is_trading_day=lookup,
            recorded=self.recorded.__contains__,
        )
        self.cursors, self.last = e.cursors, e
        self.recorded.update(s.slot_us for s in e.skips)
        if e.due is not None:
            self.recorded.add(e.due.slot_us)
        return (
            hms(e.due.slot_us)[6:] if e.due else None,
            [(s.reason, s.count if s.count > 1 else hms(s.slot_us)[6:]) for s in e.skips],
        )


# ---------------------------------------------------------------------- Times of a day


def test_times_of_a_day_are_the_union_of_all_rules() -> None:
    assert day_times(schedule(FIXED), "12-22") == [("09:00", "TIMES"), ("11:35", "TIMES"), ("15:10", "TIMES")]

    windows = [t for t, _ in day_times(schedule(WINDOWS), "12-22")]
    assert len(windows) == 50 and {"09:30", "11:30", "13:00", "15:00"} <= set(windows)
    assert not {"11:35", "12:55"} & set(windows)

    assert len(day_times(schedule(FIXED, WINDOWS), "12-22")) == 53
    shared = day_times(schedule(WINDOWS, {"kind": "times", "times": ["09:30"]}), "12-22")
    assert len(shared) == 50 and shared[:2] == [("09:30", "TIMES"), ("09:35", "EVERY")]

    all_day = day_times(schedule({"kind": "every", "every_s": 420}), "12-22")
    assert all_day[0][0] == "00:00" and all_day[-1][0] == "23:55"
    seconds = schedule({"kind": "every", "every_s": 90, "windows": [["09:30", "09:33"]]})
    assert [t for t, _ in day_times(seconds, "12-22")] == ["09:30", "09:31:30", "09:33"]
    # Independent of when the service was started.
    fire = schedule({"kind": "every", "every_s": 300}).next_fire([us("12-22 10:02")], open_day)
    assert fire is not None and hms(fire.slot_us) == "12-22 10:05"
    assert schedule().next_fire([], open_day) is None


def test_date_conditions() -> None:
    def next_days(
        rule: dict[str, Any], start: str, n: int, lookup: Callable[[str], bool | None] = open_day
    ) -> list[str]:
        out, after = [], us(start)
        s = schedule({"kind": "times", "times": ["18:00"]} | rule)
        for _ in range(n):
            fire = s.next_fire([after], lookup)
            assert fire is not None
            after = fire.slot_us
            out.append(hms(after)[:5])
        return out

    assert next_days({"month_days": [-1]}, "02-01 00:00", 2) == ["02-28", "03-31"]
    assert next_days({"month_days": [31]}, "03-31 18:00", 1) == ["05-31"]
    assert next_days({"month_days": [-1, 1]}, "02-02 00:00", 3) == ["02-28", "03-01", "03-31"]
    assert next_days({"weekdays": [1, 5]}, "01-01 18:00", 3) == ["01-04", "01-08", "01-11"]

    clock = FakeClock()
    calendar = TradingCalendar(CalendarConfig(closed_days=["20270101"], open_days=["20270109"]), clock=clock)
    lookup = calendar.is_trading_day
    assert next_days({"weekdays": [5], "days": "trading"}, "12-31 20:00", 1, lookup) == ["01-08"]
    assert next_days({"days": "closed"}, "12-31 20:00", 3, lookup) == ["01-01", "01-02", "01-03"]
    assert next_days({"weekdays": [6], "days": "trading"}, "12-31 20:00", 1, lookup) == ["01-09"]
    # Closed on a Friday that matches: nothing happens and nothing is recorded.
    task = Task("01-01 08:00", {"kind": "times", "times": ["09:00"], "weekdays": [5], "days": "trading"})
    assert task.at("01-01 10:00", lookup) == (None, [])

    never = schedule(FIXED, {"kind": "times", "times": ["09:00"], "weekdays": [6], "days": "trading"})
    with pytest.raises(GatewayError, match="400 days") as ei:
        never.require_reachable(us("01-10 00:00"), lookup)
    assert ei.value.data == {"field": "triggers[1]"}
    schedule(FIXED, WINDOWS | {"days": "trading"}).require_reachable(us("01-10 00:00"), unknown)


def test_invalid_rules_are_rejected_with_the_field() -> None:
    t, e = {"kind": "times", "times": ["09:00"]}, {"kind": "every", "every_s": 300}
    for rule, field in (
        ({"kind": "cron"}, "triggers[0].kind"),
        ({"kind": "times"}, "triggers[0]"),
        (t | {"times": []}, "triggers[0].times"),
        (t | {"times": ["09:00", "24:00"]}, "triggers[0].times[1]"),
        (t | {"times": ["9:5"]}, "triggers[0].times[0]"),
        (t | {"times": ["０９:00"]}, "triggers[0].times[0]"),
        (t | {"times": [f"{h:02}:{m:02}" for h in range(24) for m in (0, 1, 2)]}, "triggers[0].times"),
        (t | {"windows": []}, "triggers[0]"),
        (t | {"weekdays": [1], "month_days": [1]}, "triggers[0].month_days"),
        (t | {"weekdays": [0]}, "triggers[0].weekdays"),
        (t | {"month_days": [-2]}, "triggers[0].month_days"),
        (t | {"days": "holiday"}, "triggers[0].days"),
        (e | {"every_s": 59}, "triggers[0].every_s"),
        (e | {"every_s": 86401}, "triggers[0].every_s"),
        (e | {"every_s": "300"}, "triggers[0].every_s"),
        (e | {"windows": [["15:00", "09:00"]]}, "triggers[0].windows[0]"),
        (e | {"windows": [["22:00", "02:00"]]}, "triggers[0].windows[0]"),
        (e | {"windows": [["09:30", "09:30"]]}, "triggers[0].windows[0]"),
        (e | {"windows": [["09:30", "10:30"], ["10:00", "11:00"]]}, "triggers[0].windows"),
        (e | {"windows": [["10:00", "10:30"], ["09:30", "10:00"]]}, "triggers[0].windows"),
        (e | {"windows": [[f"{h:02}:00", f"{h:02}:30"] for h in range(9)]}, "triggers[0].windows"),
    ):
        with pytest.raises(GatewayError) as ei:
            parse_rules([rule])
        assert (ei.value.code, ei.value.data) == ("E_INVALID_PARAM", {"field": field}), rule
    for raw in ([t] * 9, {"kind": "times"}):
        with pytest.raises(GatewayError):
            parse_rules(raw)
    rules = parse_rules([FIXED, WINDOWS])
    assert parse_rules(dump_rules(rules)) == rules


# ---------------------------------------------------------------------- Due times


def test_missed_times_are_caught_up_at_most_once() -> None:
    fixed = {"kind": "times", "times": ["09:00", "11:35"]}
    assert Task("12-22 08:50", fixed).at("12-22 11:40") == ("11:35", [("missed", "09:00")])
    assert Task("12-22 08:50", fixed).at("12-22 14:00") == (None, [("missed", 2)])
    # The deadline itself is too late.
    assert Task("12-22 08:50", fixed).at("12-22 09:09:59") == ("09:00", [])
    assert Task("12-22 08:50", fixed).at("12-22 09:10") == (None, [("missed", "09:00")])

    every = {"kind": "every", "every_s": 300}
    assert Task("12-22 09:00", every).at("12-22 12:02") == ("12:00", [("missed", 35)])
    # Even a long deadline does not outlast the next time.
    assert Task("12-22 09:00", every, deadline_s=86400).at("12-22 12:02") == ("12:00", [("missed", 35)])

    # The fixed time goes first although a periodic one is later.
    both = Task("12-22 11:31", {"kind": "times", "times": ["11:35"]}, every)
    assert both.at("12-22 11:41") == ("11:35", [("superseded", "11:40")])
    assert both.last.skips[0].has_times is False
    assert both.at("12-22 11:44:59") == (None, [])
    assert both.at("12-22 11:45") == ("11:45", [])

    # Skips are grouped per local day.
    skips = Task("01-03 23:52", every).schedule.evaluate(
        [us("01-03 23:52")], us("01-05 00:02"), start_deadline_s=60, is_trading_day=open_day
    ).skips
    assert [(hms(s.slot_us), hms(s.last_slot_us), s.count) for s in skips] == [
        ("01-03 23:55", "01-03 23:55", 1),
        ("01-04 00:00", "01-04 23:55", 288),
        ("01-05 00:00", "01-05 00:00", 1),
    ]


def test_clock_set_back_does_not_fire_again() -> None:
    task = Task("12-22 08:00", {"kind": "times", "times": ["09:00"]})
    assert task.at("12-22 09:00") == ("09:00", [])
    assert task.at("12-22 08:58") == (None, [])
    assert task.at("12-22 09:00") == (None, [])
    fire = task.schedule.next_fire(task.cursors, open_day)
    assert fire is not None and hms(fire.slot_us) == "12-23 09:00"


def test_rules_waiting_for_the_calendar_do_not_affect_others() -> None:
    a, b = {"kind": "times", "times": ["09:00"], "days": "trading"}, {"kind": "times", "times": ["09:02"]}

    def waiting() -> Task:
        task = Task("01-01 08:00", a, b)
        assert task.at("01-01 09:00", unknown) == (None, []) and task.last.waiting_calendar
        fire = task.schedule.next_fire(task.cursors, unknown)
        assert fire is not None and (hms(fire.slot_us), fire.confirmed) == ("01-01 09:00", False)
        assert task.at("01-01 09:02", unknown) == ("09:02", [])
        return task

    task = waiting()
    assert task.at("01-01 09:03", open_day) == ("09:00", []) and not task.last.waiting_calendar
    assert waiting().at("01-01 09:03", lambda _d: False) == (None, [])
    task = waiting()
    assert task.at("01-01 09:09:59", unknown) == (None, [])
    assert task.at("01-01 09:10", unknown) == (None, [("calendar_unknown", "09:00")])
    assert task.at("01-01 09:11", open_day) == (None, [])

    # Two rules share a time: it runs for the one that knows its day, and not again for the other.
    task = Task("01-01 08:00", a, {"kind": "every", "every_s": 3600})
    assert task.at("01-01 09:00", unknown) == ("09:00", []) and task.last.due is not None
    assert task.last.due.source == "EVERY"
    assert task.at("01-01 09:01", open_day) == (None, [])


def test_deadlines_ignore_the_trading_calendar() -> None:
    def deadline(rule: dict[str, Any], slot: str, deadline_s: int = 600) -> str:
        return hms(schedule(rule).deadline(0, us(slot), deadline_s))

    assert deadline(FIXED, "12-22 09:00", 86400) == "12-23 09:00"
    assert deadline(WINDOWS, "12-22 09:30") == "12-22 09:35"
    assert deadline(WINDOWS, "12-22 11:30") == "12-22 11:40"
    # The next time is on a day nobody has confirmed yet, and may well turn out closed.
    late = {"kind": "every", "every_s": 300, "days": "trading"}
    assert deadline(late, "12-31 23:55") == "01-01 00:00"
    assert deadline(late | {"weekdays": [4]}, "12-31 23:55") == "01-01 00:05"

    lookup = {"20261231": True}.get
    assert Task("12-31 23:54", late).at("12-31 23:59", lookup) == ("23:55", [])


# ---------------------------------------------------------------------- Preview and cost


def test_preview_matches_what_really_fires() -> None:
    s = schedule(FIXED, WINDOWS)
    now = us("12-22 11:20")
    p = s.preview(now, open_day, timeout_s=1800)
    assert (p.day, p.day_count) == ("20261222", 53)
    assert [hms(f.slot_us)[6:] for f in p.upcoming][:5] == ["11:25", "11:30", "11:35", "13:00", "13:05"]
    assert len(p.upcoming) == 10 and len(p.warnings) == 1 and s.preview(now, open_day, timeout_s=300).warnings == ()

    task = Task("12-22 11:20", FIXED, WINDOWS)
    fired = []
    for minute in range(20, 20 + 150):
        due, skips = task.at(f"12-22 {11 + minute // 60}:{minute % 60:02}")
        assert skips == []
        if due:
            fired.append(due)
    assert fired[:10] == [hms(f.slot_us)[6:] for f in p.upcoming]

    holiday = schedule({"kind": "times", "times": ["09:00"], "days": "trading"})
    p = holiday.preview(us("12-31 08:00"), {"20261231": True, "20270102": False, "20270103": False}.get, count=3)
    days = [(hms(f.slot_us)[:5], f.confirmed) for f in p.upcoming]
    assert days == [("12-31", True), ("01-01", False), ("01-04", False)]
    assert schedule().preview(now, open_day) == schedule().preview(now, open_day, timeout_s=10)
    assert schedule().preview(now, open_day).day is None

    for rule, text in (
        (FIXED, "每天，09:00、11:35、15:10"),
        (WINDOWS | {"days": "trading"}, "仅交易日，每 5 分钟（09:30-11:30、13:00-15:00）"),
        ({"kind": "every", "every_s": 90, "weekdays": [5, 1]}, "周一、周五，每 90 秒（全天）"),
        (
            {"kind": "times", "times": ["18:00"], "days": "closed", "month_days": [-1, 1]},
            "仅休市日，每月 1 日、月末，18:00",
        ),
    ):
        assert summarize(parse_rules([rule])[0]) == text


def test_a_month_of_backlog_is_cheap() -> None:
    task = Task("01-01 00:00", *[{"kind": "every", "every_s": 60}] * 8, deadline_s=86400)
    t0 = time.perf_counter()
    due, skips = task.at("01-31 12:00:30")
    assert due == "12:00" and sum(int(n) for _r, n in skips) == 30 * 1440 + 719
    assert time.perf_counter() - t0 < 5  # It runs on the gateway's event loop.


def test_rule_for_the_reconciliation_has_no_times_and_leaves_the_others_alone() -> None:
    rules = parse_rules([{"kind": "eod"}, {"kind": "times", "times": ["09:00"]}])
    assert parse_rules(dump_rules(rules)) == rules
    s = Schedule(rules, TZ)
    now = us("12-02 08:00")
    s.require_reachable(now, unknown)
    assert day_times(s, "12-02", unknown) == [("09:00", "TIMES")]
    preview = s.preview(now, unknown)
    assert (preview.summaries[0], preview.day_count) == ("交易日日终对账后", 1)
    for bad in ([{"kind": "eod"}, {"kind": "eod"}], [{"kind": "eod", "days": "all"}]):
        with pytest.raises(GatewayError):
            parse_rules(bad)
