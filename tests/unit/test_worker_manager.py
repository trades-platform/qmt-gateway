"""core/worker_manager.py: when tasks run and how runs end, with a fake clock and a service that lives in memory."""

from __future__ import annotations

import datetime
import json
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text, resolve_worker_runner
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.worker_identity import WorkerIdentities
from qmt_gateway.core.worker_manager import WorkerManager
from qmt_gateway.core.worker_pipe import LaunchSpec, ProcEvents
from qmt_gateway.core.worker_store import WorkerRevRow, WorkerRow, WorkerRunRow, WorkerStore, WorkerTaskRow
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor
from qmt_gateway.storage.db import Database
from qmt_gateway.storage.migrate import migrate

DAY = "2026-12-02"  # a Wednesday
EVERY_5_MIN = {"kind": "every", "every_s": 300}


def fixed(*times: str, **more: Any) -> dict[str, Any]:
    return {"kind": "times", "times": list(times), **more}


class FakeService:
    """A process that beats, obeys ``stop`` and otherwise does what the test says."""

    def __init__(self, env: Env, spec: LaunchSpec, events: ProcEvents) -> None:
        self.env, self.spec, self.events = env, spec, events
        self.pid = 1000 + len(env.links)
        self.dropped = 0
        self.sent: list[dict[str, Any]] = []
        self.alive = True
        self.killed = False
        self.silent = False

    def send(self, line: bytes) -> bool:
        self.sent.append(json.loads(line))
        return True

    def kill(self) -> None:
        self.killed = True

    def abandon(self) -> None:
        self.alive = False

    def stderr_bytes(self) -> int:
        return 0

    def say(self, kind: str, **fields: Any) -> None:
        self.events.line(json.dumps({"type": kind, **fields}).encode())

    def exit(self, code: int) -> None:
        self.alive = False
        self.events.exited(code)

    def pump(self) -> None:
        if self.alive and (self.killed or any(m["type"] == "stop" for m in self.sent)):
            self.exit(-9 if self.killed else 0)
        elif self.alive and not self.silent:
            self.say("hb", lag_ms=0, runs=[])


class Env:
    """One service ``w1`` whose code declares the tasks it was seeded with."""

    def __init__(self, tmp: Path, *, trading_day: bool | None = True) -> None:
        self.cfg = load_config_text(
            f'node_id: "1"\ndatabase: {{path: "{(tmp / "gw.db").as_posix()}"}}\n'
            "worker_runner: {crash_loop: {max_crashes: 2, window_s: 300}}\n"
            f"agents: {{ag: {{provider: htsc, auth_token: {'Ag3nt_token-' * 4}}}}}\n"
            "accounts: {acc: {agent_id: ag, broker_account_id: '1', account_type: STOCK}}\n"
        )
        self.clock = FakeClock()
        self.db = Database(tmp / "gw.db")
        migrate(self.db, node_id="1")
        self.trading_day = trading_day
        self.calendar_settled = True
        self.alerts = AlertSink(clock=self.clock)
        self.app_redactor = SecretRedactor(())
        self.nb_url: str | None = "tcp://127.0.0.1:7201"
        self.strategies: list[str] = []
        self.identities = WorkerIdentities(
            self.cfg,
            local_url=lambda: self.nb_url,
            strategy_ids=lambda: self.strategies,
            pin_secrets=lambda forms: self.app_redactor.set_pinned_secrets("workers", forms),
        )
        self.links: list[FakeService] = []
        self.auto_ready = True
        self.max_parallel = 1
        self.code: list[dict[str, Any]] = []

    # -- setup

    def seed(
        self, *, desired: str = "running", params: dict[str, Any] | None = None, **tasks: dict[str, Any]
    ) -> None:
        """``tasks``: name to settings; the rules start to count now."""
        now = self.clock.now_us()
        store = WorkerStore(self.db)
        with store.tx() as tx:
            tx.insert(
                WorkerRow(
                    worker_id="w1", worker_id_norm="w1", current_rev=1, effective_rev=1, desired=desired,  # type: ignore[arg-type]
                    created_us=now, updated_us=now,
                )
            )  # fmt: skip
            config = json.dumps({"entry": "workers.demo:Demo", "params": params or {}, "env_passthrough": []})
            tx.insert(WorkerRevRow(worker_id="w1", rev=1, config_json=config, actor="op", created_us=now))
            for name, settings in tasks.items():
                self.code.append({"name": name, "title": name, "triggers": []})
                config = json.dumps({"title": name, **settings})
                tx.insert(
                    WorkerTaskRow(
                        worker_id="w1", task=name, enabled=True, config_json=config, actor="op", updated_us=now,
                        cursors_json=json.dumps([now] * len(settings.get("triggers", []))),
                    )
                )  # fmt: skip

    def boot(self, *, restore_pending: bool = False) -> WorkerManager:
        """A new gateway on the same database; whatever ran before is gone without a trace."""
        for link in self.links:
            link.alive = False
        self.mgr = WorkerManager(
            self.cfg,
            WorkerStore(self.db),
            self.alerts,
            self.app_redactor,
            runner=resolve_worker_runner(self.cfg),
            is_trading_day=lambda _day: self.trading_day,
            calendar_settled=lambda: self.calendar_settled,
            clock=self.clock,
            launcher=self,
            identities=self.identities,
        )
        self.mgr.on_gateway_startup(restore_pending=restore_pending)
        self.mgr.allow_start()
        self.mgr.tick()
        return self.mgr

    def launch(self, spec: LaunchSpec, events: ProcEvents) -> None:
        link = FakeService(self, spec, events)
        self.links.append(link)
        events.spawned(link)
        if self.auto_ready:
            self.ready()

    def close(self) -> None:
        pass

    def ready(self) -> None:
        self.link.say("ready", tasks=self.code, max_parallel=self.max_parallel)

    @property
    def link(self) -> FakeService:
        return self.links[-1]

    # -- time

    def at(self, text: str) -> int:
        """``HH:MM[:SS]`` on ``DAY`` or a full date and time, in microseconds."""
        full = text if " " in text else f"{DAY} {text}"
        fmt = "%Y-%m-%d %H:%M:%S" if full.count(":") == 2 else "%Y-%m-%d %H:%M"
        return int(datetime.datetime.strptime(full, fmt).replace(tzinfo=self.clock.tz).timestamp()) * 1_000_000

    def jump(self, text: str) -> None:
        """Time passes while no gateway runs."""
        self.clock.advance((self.at(text) - self.clock.now_us()) / 1e6)

    def to(self, text: str, step: float = 1.0) -> None:
        """Time passes with the gateway running."""
        while (left := (self.at(text) - self.clock.now_us()) / 1e6) > 0:
            self.wait(min(left, step), step)

    def wait(self, seconds: float, step: float = 1.0) -> None:
        while seconds > 0:
            self.clock.advance(min(step, seconds))
            seconds -= step
            if self.links:
                self.link.pump()
            self.mgr.tick()

    # -- runs

    def runs(self, task: str = "a", **filters: Any) -> list[WorkerRunRow]:
        return list(reversed(self.mgr.store.runs("w1", task=task, limit=500, **filters)))

    def summary(self, task: str = "a") -> list[tuple[str, str, str | None]]:
        """``(planned time, state, reason)`` of every record, oldest first."""
        return [(self.hhmm(r.slot_us), r.state, r.reason) for r in self.runs(task)]

    def hhmm(self, ts_us: int | None) -> str:
        if ts_us is None:
            return "manual"
        return datetime.datetime.fromtimestamp(ts_us // 1_000_000, self.clock.tz).strftime("%H:%M")

    def sent(self, kind: str) -> list[dict[str, Any]]:
        return [m for link in self.links for m in link.sent if m["type"] == kind]

    def begin(self) -> str:
        """The service starts the run it was told about last."""
        run_id = str(self.sent("run")[-1]["run_id"])
        self.link.say("started", run_id=run_id)
        return run_id

    def finish(self, status: str = "succeeded", run_id: str | None = None, **more: Any) -> None:
        self.link.say("finished", run_id=run_id or self.sent("run")[-1]["run_id"], status=status, **more)

    def codes(self) -> list[str]:
        return [a.code for a in self.alerts.recent(1000)]


@pytest.fixture
def env(tmp_path: Path) -> Iterator[Env]:
    e = Env(tmp_path)
    e.clock.set_dt(datetime.datetime(2026, 12, 2, 8, 50))
    yield e
    e.db.close()


def reason_of(exc: pytest.ExceptionInfo[GatewayError]) -> str:
    return str(exc.value.data["reason"])


# ---------------------------------------------------------------------- The previous run is not over


def test_fixed_time_waits_for_the_previous_run_up_to_its_deadline(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00", "11:35")], "timeout_s": 86400})
    env.boot()
    env.to("09:00")
    env.begin()
    env.to("11:40", 5)
    view = env.mgr.view("w1").tasks[0]
    assert view.queued is not None and (view.queued.waits_for, view.queued.blocked_by) == ("busy", ("a",))
    env.finish()
    env.begin()
    env.finish()
    assert env.summary() == [("09:00", "SUCCEEDED", None), ("11:35", "SUCCEEDED", None)]
    assert env.runs()[1].started_us == env.at("11:40")
    assert env.codes() == []

    env.to("2026-12-03 09:00", 30)
    env.begin()
    env.to("2026-12-03 11:50", 5)
    assert env.summary()[-1] == ("11:35", "SKIPPED", "busy")
    assert env.codes() == ["WORKER_TASK_SKIPPED"]


def test_periodic_times_are_skipped_while_the_previous_run_goes_on(env: Env) -> None:
    env.seed(a={"triggers": [EVERY_5_MIN | {"windows": [["10:00", "11:00"]]}]})
    env.boot()
    env.to("10:00", 5)
    env.begin()
    env.to("10:12")
    env.finish()
    env.to("10:15")
    skipped = env.runs(states=("SKIPPED",))
    assert [(env.hhmm(r.slot_us), env.hhmm(r.last_slot_us), r.reason, r.skip_count) for r in skipped] == [
        ("10:05", "10:10", "busy", 2)
    ]
    assert env.summary()[-1] == ("10:15", "RUNNING", None)
    assert env.codes() == []


def test_new_fixed_time_replaces_a_waiting_one(env: Env) -> None:
    env.seed(a={"triggers": [fixed("10:55", "11:00", "11:05")]})
    env.boot()
    env.to("10:55", 5)
    env.begin()
    env.to("11:06")
    env.finish()
    assert env.summary() == [
        ("10:55", "SUCCEEDED", None), ("11:00", "SKIPPED", "superseded"), ("11:05", "RUNNING", None)
    ]  # fmt: skip
    assert env.codes() == []


def test_tasks_share_the_parallel_limit_and_wait_no_longer_than_the_next_periodic_time(env: Env) -> None:
    long = {"triggers": [fixed("10:00")], "timeout_s": 7200}
    env.seed(a=long, b={"triggers": [EVERY_5_MIN | {"windows": [["10:01", "12:00"]]}]}, c={"triggers": []})
    env.boot()
    env.to("10:00", 5)
    first = env.begin()
    manual = env.mgr.run_now("w1", "c", actor="op")
    assert (manual.run.state, manual.waits_for, manual.blocked_by) == ("QUEUED", "parallel_limit", ("a",))
    with pytest.raises(GatewayError) as busy:
        env.mgr.run_now("w1", "a", actor="op")
    assert reason_of(busy) == "busy"
    env.to("10:08")
    assert env.summary("b") == [("10:01", "SKIPPED", "parallel_limit"), ("10:06", "QUEUED", None)]
    env.finish(run_id=first)
    assert env.sent("run")[-1]["task"] == "c"  # It has waited longer than b.
    env.begin()
    env.finish()
    assert env.sent("run")[-1]["task"] == "b"
    assert len(env.sent("run")) == 3


# ---------------------------------------------------------------------- Retries


def test_retry_keeps_the_planned_time_and_gets_its_own_deadline(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00")], "max_attempts": 3, "retry_interval_s": 60, "start_deadline_s": 600})
    env.boot()
    env.to("09:00")
    env.begin()
    env.to("09:20", 5)  # Longer than the deadline of the planned time.
    env.finish("failed", error="boom")
    env.wait(59)
    assert len(env.sent("run")) == 1
    env.wait(1)
    env.begin()
    env.finish("failed", error="boom")
    env.wait(60)
    env.begin()
    env.finish()
    assert [(env.hhmm(r.slot_us), r.attempt, r.state) for r in env.runs()] == [
        ("09:00", 1, "FAILED"), ("09:00", 2, "FAILED"), ("09:00", 3, "SUCCEEDED")
    ]  # fmt: skip
    assert env.sent("run")[-1]["attempt"] == 3
    assert env.codes() == []


def test_retry_that_is_always_replaced_still_counts_as_a_failure(env: Env) -> None:
    env.seed(a={"triggers": [EVERY_5_MIN], "max_attempts": 3, "retry_interval_s": 360})
    env.boot()
    env.to("08:55")
    env.begin()
    env.finish("failed", error="boom")
    assert env.codes() == []
    env.to("09:00")
    assert env.summary() == [("08:55", "FAILED", None), ("08:55", "SKIPPED", "superseded"), ("09:00", "RUNNING", None)]
    assert env.codes() == ["WORKER_TASK_FAILED"]
    # Three hours of failures alert once; the next success is reported.
    while env.clock.now_us() < env.at("12:00"):
        env.begin()
        env.finish("failed", error="boom")
        env.wait(300, 5)
    env.begin()
    env.finish()
    assert env.codes() == ["WORKER_TASK_FAILED", "WORKER_RECOVERED"]
    assert env.alerts.recent()[-1].notify is True


def test_runs_that_are_not_retried(env: Env) -> None:
    settings = {"triggers": [fixed("09:00", "10:00", "11:00")], "max_attempts": 3, "retry_interval_s": 600}
    env.seed(a=settings)
    env.boot()
    env.mgr.run_now("w1", "a", actor="op")
    env.begin()
    env.finish("failed", error="by hand")
    env.to("09:00")
    run_id = env.begin()
    env.mgr.cancel_run("w1", run_id, actor="op")
    env.finish("cancelled")
    assert [r.state for r in env.runs()] == ["FAILED", "CANCELLED"]

    # A manual run replaces a waiting retry, which is then a failure for good.
    env.to("10:00", 5)
    env.begin()
    env.finish("failed", error="boom")
    env.mgr.run_now("w1", "a", actor="op")
    assert env.codes() == ["WORKER_TASK_FAILED"]
    env.begin()
    env.finish()
    # Stopping the service while a retry waits is the user's decision, not a failure.
    env.to("11:00", 5)
    env.begin()
    env.finish("failed", error="boom")
    proc = env.mgr.view("w1").proc_id
    env.mgr.stop("w1", expected_proc_id=proc, actor="op")
    assert env.summary()[-1] == ("11:00", "SKIPPED", "service_stopped")
    assert env.codes() == ["WORKER_TASK_FAILED", "WORKER_RECOVERED"]


# ---------------------------------------------------------------------- Missed times


def test_missed_times_are_caught_up_once_within_the_deadline(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00", "11:35")]}, b={"triggers": [EVERY_5_MIN]},
             c={"triggers": [EVERY_5_MIN, fixed("11:35")]})  # fmt: skip
    env.max_parallel = 3
    env.jump("11:41")
    env.boot()
    env.wait(2)
    assert env.summary("a") == [("09:00", "SKIPPED", "missed"), ("11:35", "RUNNING", None)]
    assert env.runs("a")[1].catch_up is True
    assert [m["catch_up"] for m in env.sent("run")] == [True] * 3
    assert [(env.hhmm(r.slot_us), r.state) for r in env.runs("b")] == [("08:55", "SKIPPED"), ("11:40", "RUNNING")]
    ran = [env.hhmm(r.slot_us) for r in env.runs("c", states=("RUNNING",))]
    assert ran == ["11:35"]
    for message in env.sent("run"):
        env.finish(run_id=message["run_id"])
    env.to("11:45")
    assert env.runs("c")[-1].slot_us == env.at("11:45") and env.runs("c")[-1].catch_up is False
    assert "WORKER_TASK_SKIPPED" in env.codes()


def test_nothing_is_caught_up_after_the_deadline(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00", "11:35")]})
    env.jump("14:00")
    env.boot()
    env.wait(5)
    [run] = env.runs()
    assert (run.state, run.reason, run.skip_count) == ("SKIPPED", "missed", 2)
    assert env.sent("run") == []


def test_no_run_and_no_record_while_the_user_has_it_stopped_disabled_or_paused(env: Env) -> None:
    settings = {"triggers": [fixed("11:35")], "start_deadline_s": 86400}
    env.seed(desired="stopped", a=settings)
    env.boot()
    env.to("12:00", 60)
    assert env.links == []
    env.mgr.start("w1", actor="op")
    env.wait(5)
    assert env.runs() == []

    env.to("2026-12-03 10:00", 60)
    env.mgr.set_paused("w1", True, actor="op")
    env.to("2026-12-03 15:00", 60)
    assert env.mgr.view("w1").tasks[0].next_fire_us is None
    env.mgr.run_now("w1", "a", actor="op")
    env.begin()
    env.finish()
    env.mgr.set_paused("w1", False, actor="op")
    env.wait(5)
    assert [r.source for r in env.runs()] == ["MANUAL"]
    assert len(env.links) == 1
    assert env.mgr.view("w1").tasks[0].next_fire_us == env.at("2026-12-04 11:35")


def test_time_during_a_restart_by_the_user_runs_once_the_service_is_ready(env: Env) -> None:
    env.seed(a={"triggers": [fixed("11:35")]})
    env.boot()
    env.to("11:34:55", 5)
    env.auto_ready = False
    env.mgr.restart("w1", expected_proc_id=env.mgr.view("w1").proc_id, actor="op")
    env.to("11:35:10")
    assert env.summary() == [("11:35", "QUEUED", None)]
    env.ready()
    assert env.summary() == [("11:35", "RUNNING", None)]
    assert len(env.links) == 2


# ---------------------------------------------------------------------- Start, cancel and timeout


def test_unanswered_or_expired_dispatch_is_skipped_and_a_late_start_is_cancelled(env: Env) -> None:
    env.seed(a={"triggers": [EVERY_5_MIN]})
    env.boot()
    env.to("08:55")
    [message] = env.sent("run")
    assert message["start_before_us"] == env.at("08:55:15")
    env.wait(19)
    assert env.runs()[0].state == "RUNNING"
    env.wait(1)
    assert env.summary() == [("08:55", "SKIPPED", "dispatch_timeout")]
    env.link.say("started", run_id=message["run_id"])
    assert env.sent("cancel") == [{"type": "cancel", "run_id": message["run_id"]}]
    env.finish(run_id=message["run_id"])
    assert env.runs()[0].state == "SKIPPED"

    env.to("09:00")
    env.link.say("expired", run_id=env.sent("run")[-1]["run_id"], reason="late")
    assert env.summary()[-1] == ("09:00", "SKIPPED", "dispatch_timeout")


def test_cancel_between_dispatch_and_start_never_gets_stuck(env: Env) -> None:
    env.seed(a={"triggers": [EVERY_5_MIN]})
    env.boot()

    def dispatched_and_cancelled(at: str) -> str:
        env.to(at)
        run_id = str(env.sent("run")[-1]["run_id"])
        assert env.mgr.cancel_run("w1", run_id, actor="op").run.state == "CANCELLING"
        return run_id

    env.link.say("expired", run_id=dispatched_and_cancelled("08:55"), reason="late")
    dispatched_and_cancelled("09:00")
    env.wait(20)
    assert env.summary() == [(t, "CANCELLED", "cancelled_before_start") for t in ("08:55", "09:00")]
    run_id = dispatched_and_cancelled("09:05")
    cancels = len(env.sent("cancel"))
    env.link.say("started", run_id=run_id)
    assert len(env.sent("cancel")) == cancels + 1
    env.finish("cancelled")
    assert env.summary()[-1] == ("09:05", "CANCELLED", "user_cancel")
    env.to("09:10")
    assert env.summary()[-1] == ("09:10", "RUNNING", None)
    assert len(env.links) == 1


def test_cancel_and_timeout(env: Env) -> None:
    env.max_parallel = 2
    env.seed(a={"triggers": [], "timeout_s": 60}, b={"triggers": [], "timeout_s": 3600})
    env.boot()

    def run(task: str) -> str:
        env.mgr.run_now("w1", task, actor="op")
        return env.begin()

    # Done anyway at the moment it is cancelled.
    env.mgr.cancel_run("w1", run("a"), actor="op")
    env.finish()
    # Times out and reacts.
    run("a")
    env.wait(60)
    assert env.sent("cancel")[-1]["run_id"] == env.sent("run")[-1]["run_id"]
    env.finish("cancelled")
    assert [(r.state, r.reason) for r in env.runs()] == [("SUCCEEDED", None), ("TIMED_OUT", "timeout")]
    assert len(env.links) == 1

    # Times out and does not react: the service is restarted, which interrupts the other task.
    run("b")
    run("a")
    env.wait(69)
    assert not env.link.killed
    env.wait(1)
    assert env.link.killed and env.mgr.view("w1").state == "STOPPING"
    env.wait(6)
    assert env.mgr.view("w1").state == "RUNNING" and len(env.links) == 2
    assert env.runs()[-1].state == "TIMED_OUT"
    assert [(r.state, r.reason) for r in env.runs("b")] == [("INTERRUPTED", "service_task_stuck")]

    # Cancelled by the user without an answer: only told, until the timeout is reached as well.
    run_id = run("a")
    env.mgr.cancel_run("w1", run_id, actor="op")
    env.wait(10)
    view = env.mgr.run_view(run_id)
    assert (view.run.state, view.cancel_unanswered) == ("CANCELLING", True)
    env.wait(49)
    assert not env.link.killed
    env.wait(2)
    assert (env.runs()[-1].state, env.runs()[-1].reason) == ("CANCELLED", "user_cancel")


# ---------------------------------------------------------------------- Storage failures


def test_run_is_not_dispatched_unless_it_is_recorded(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00")]})
    env.boot()
    env.to("08:59:59")
    store = env.mgr.store
    store._inject_commit_error = sqlite3.OperationalError("disk I/O error")
    env.wait(59)
    assert env.runs() == [] and env.sent("run") == []
    assert env.codes() == ["WORKER_STORE_FAILED"] and not env.db.safe_mode
    env.wait(3)
    assert env.summary() == [("09:00", "RUNNING", None)]
    env.begin()

    # The result is kept and stored later; the task does not run again.
    store._inject_commit_error = sqlite3.OperationalError("disk I/O error")
    env.finish(summary="42 rows")
    assert env.runs()[0].state == "RUNNING"
    env.wait(61)
    [run] = env.runs()
    assert run.state == "SUCCEEDED" and json.loads(run.result_json or "")["summary"] == "42 rows"
    assert len(env.sent("run")) == 1


def test_run_recorded_before_a_gateway_crash_is_interrupted_and_not_repeated(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00")]}, b={"triggers": [fixed("09:00")], "max_attempts": 2})
    env.max_parallel = 2
    env.boot()
    env.to("09:00")
    env.boot()
    env.wait(5)
    assert env.summary("a") == [("09:00", "INTERRUPTED", "gateway_crashed")]
    assert [(r.attempt, r.state) for r in env.runs("b")] == [(1, "INTERRUPTED"), (2, "QUEUED")]
    procs = env.mgr.store.procs("w1")
    assert [(p.start_reason, p.exit_reason) for p in procs] == [("boot", None), ("boot", "gateway_crashed")]


def test_request_id_yields_one_run_even_across_a_gateway_restart(env: Env) -> None:
    env.seed(a={"triggers": []}, b={"triggers": []})
    env.boot()
    first = env.mgr.run_now("w1", "a", actor="op", request_id="r-1").run.run_id
    env.boot()
    env.wait(2)
    assert env.mgr.run_now("w1", "a", actor="op", request_id="r-1").run.run_id == first
    with pytest.raises(GatewayError) as reused:
        env.mgr.run_now("w1", "b", actor="op", request_id="r-1")
    assert reason_of(reused) == "request_id_reused"
    assert len(env.runs("a")) == 1 and env.runs("b") == []


# ---------------------------------------------------------------------- Records


def test_skips_are_merged_within_a_day_and_quiet_while_the_service_has_failed(env: Env) -> None:
    env.seed(a={"triggers": [EVERY_5_MIN]})
    env.jump("2027-01-03 23:49")
    env.boot()
    env.wait(1)
    for _ in range(2):  # Two crashes within the window are the limit of this configuration.
        env.link.exit(1)
        env.wait(6)
    assert env.mgr.view("w1").state == "FAILED"
    before = len(env.codes())
    env.to("2027-01-05 15:00", 30)
    per_day = []
    for day in ("2027-01-03", "2027-01-04", "2027-01-05"):
        start = env.at(f"{day} 00:00")
        rows = env.runs(from_us=start, to_us=start + 86_400_000_000, states=("SKIPPED",))
        per_day.append(sum(r.skip_count for r in rows if r.reason == "service_failed"))
        assert len([r for r in rows if r.reason == "service_failed"]) == 1
    assert per_day[1:] == [288, 181]
    assert env.codes().count("WORKER_FAILED") == 1 and len(env.codes()) == before


def test_skips_that_had_waited_stay_separate(env: Env) -> None:
    env.seed(a={"triggers": [EVERY_5_MIN | {"windows": [["09:00", "10:00"]]}]})
    env.boot()
    env.auto_ready = False
    env.to("08:59")
    env.mgr.restart("w1", expected_proc_id=env.mgr.view("w1").proc_id, actor="op")
    env.cfg.worker_runner.backoff_s[:] = [3600]  # One start timeout is enough: it stays down, but has not failed.
    env.to("09:15")
    rows = env.runs()
    assert [(env.hhmm(r.slot_us), r.reason, r.skip_count) for r in rows if r.state == "SKIPPED"] == [
        ("09:00", "service_unavailable", 0), ("09:05", "service_unavailable", 0), ("09:10", "service_unavailable", 0)
    ]  # fmt: skip


def test_old_records_are_deleted_but_the_last_success_and_failure_stay(env: Env) -> None:
    env.seed(a={"triggers": []})
    now = env.clock.now_us()
    day_us = 86_400_000_000

    def row(n: int, state: str, age_days: int) -> WorkerRunRow:
        at = now - age_days * day_us
        return WorkerRunRow(
            run_id=f"r{n}", worker_id="w1", task="a", task_version=1, source="MANUAL", state=state,  # type: ignore[arg-type]
            not_before_us=at, deadline_us=at, queued_us=at, finished_us=at, actor="op",
        )  # fmt: skip

    with WorkerStore(env.db).tx() as tx:
        for n, (state, age) in enumerate(
            [("SUCCEEDED", 90), ("SUCCEEDED", 80), ("FAILED", 70), ("CANCELLED", 60), ("CANCELLED", 1)]
        ):
            tx.insert(row(n, state, age))
        for n in range(5, 2003):
            tx.insert(row(n, "CANCELLED", 1))
    env.boot()
    env.wait(5)
    left = [r.run_id for r in reversed(env.mgr.store.runs("w1", limit=5000))]
    assert left[:4] == ["r1", "r2", "r4", "r5"] and len(left) == 2001


# ---------------------------------------------------------------------- Clock, calendar and rules


async def test_clock_set_back_does_not_repeat_a_time(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00")]})
    env.boot()
    env.to("09:00")
    env.begin()
    env.finish()
    env.clock.set_now_us(env.at("08:58"))
    env.to("09:01")
    assert env.summary() == [("09:00", "SUCCEEDED", None)]
    # Not even if new rules, which count from now on, contain the time again.
    env.clock.set_now_us(env.at("08:58"))
    await env.mgr.save_task("w1", "a", base_version=1, settings={"triggers": [fixed("09:00", "09:02")]}, actor="op")
    env.to("09:02")
    assert env.summary() == [("09:00", "SUCCEEDED", None), ("09:02", "RUNNING", None)]


def test_unknown_day_counts_as_a_trading_day_once_the_first_sync_is_over(tmp_path: Path) -> None:
    for trading, ran in ((None, "on"), (True, "on"), (False, "off")):
        path = tmp_path / str(trading)
        path.mkdir()
        env = Env(path, trading_day=trading)
        env.calendar_settled = False
        env.clock.set_now_us(env.at("2027-01-01 08:50"))
        env.seed(on={"triggers": [fixed("09:00", days="trading")]}, off={"triggers": [fixed("09:00", days="closed")]})
        env.boot()
        assert env.mgr.needs_calendar()
        env.to("2027-01-01 09:00")
        env.wait(5)
        if trading is None:
            assert env.mgr.store.runs("w1") == []
            assert [t.waiting_calendar_until_us for t in env.mgr.view("w1").tasks] == [env.at("2027-01-01 09:10")] * 2
        env.calendar_settled = True
        env.wait(5)
        assert [(r.task, env.hhmm(r.slot_us)) for r in env.mgr.store.runs("w1")] == [(ran, "09:00")], trading
        assert env.codes() == []
        # What the user sees stays honest.
        assert env.mgr.overview()["calendar"] == {"day": "20270101", "trading_day": trading}
        assert {t.next_confirmed for t in env.mgr.view("w1").tasks if t.next_fire_us} == {trading is not None}
        env.db.close()


def test_next_time_follows_a_changed_calendar(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00", days="closed")]})
    env.boot()
    assert env.mgr.view("w1").tasks[0].next_fire_us is None
    env.trading_day = False
    env.mgr.on_calendar_changed()
    assert env.mgr.view("w1").tasks[0].next_fire_us == env.at("09:00")


async def test_changed_rules_drop_what_waits_and_leave_what_runs(env: Env) -> None:
    env.seed(a={"triggers": [fixed("13:00")], "timeout_s": 7200})
    env.boot()
    env.to("13:00", 5)
    env.begin()
    proc = env.mgr.view("w1").proc_id
    env.to("14:00", 5)
    old = env.mgr.view("w1").tasks[0]
    new = {**old.settings, "triggers": [fixed("13:55", "14:05")]}
    saved = await env.mgr.save_task("w1", "a", base_version=old.version, settings=new, actor="op")
    assert saved.next_fire_us == env.at("14:05") and saved.version == old.version + 1
    with pytest.raises(GatewayError) as stale:
        await env.mgr.save_task("w1", "a", base_version=old.version, settings=new, actor="op")
    assert reason_of(stale) == "stale_rev"
    env.to("14:06")
    assert env.summary()[-1] == ("14:05", "QUEUED", None)
    await env.mgr.save_task(
        "w1", "a", base_version=saved.version, settings={**new, "triggers": [fixed("15:20")]}, actor="op"
    )
    assert env.summary()[-1] == ("14:05", "SKIPPED", "rule_changed")
    assert env.runs()[0].state == "RUNNING" and env.mgr.view("w1").proc_id == proc
    audit = env.db.conn.execute("SELECT detail_json FROM audit_log WHERE action = 'WORKER_TASK_SAVE'").fetchall()
    detail = json.loads(audit[-1][0])
    assert detail["before"]["triggers"][0]["times"] == ["13:55", "14:05"]
    assert detail["after"]["triggers"][0]["times"] == ["15:20"]


def test_task_list_follows_the_code(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00")]})
    env.code = [{"name": "new", "title": "New", "triggers": [fixed("09:30")]}]
    env.boot()
    env.to("10:00", 5)
    env.wait(1)
    a, new = env.mgr.view("w1").tasks
    assert (a.missing, a.next_fire_us, new.enabled) == (True, None, False)
    assert new.settings["triggers"][0]["times"] == ["09:30"]
    assert env.sent("run") == [] and env.codes() == ["WORKER_TASK_MISSING"]
    with pytest.raises(GatewayError) as missing:
        env.mgr.run_now("w1", "a", actor="op")
    assert reason_of(missing) == "task_missing"


# ---------------------------------------------------------------------- Restore lock


def test_nothing_from_a_restored_backup_runs(env: Env) -> None:
    env.seed(a={"triggers": [fixed("08:55", "09:00")], "start_deadline_s": 86400},
             b={"triggers": [fixed("08:55")], "max_attempts": 2, "retry_interval_s": 3600})  # fmt: skip
    env.boot()
    env.to("08:55")
    env.begin()
    env.finish("failed", run_id=env.sent("run")[0]["run_id"])
    env.begin()
    env.finish("failed")
    assert env.runs("b")[-1].state == "QUEUED"
    env.link.silent = True
    env.to("09:00")
    launched = len(env.links)

    env.boot(restore_pending=True)
    env.to("10:00", 30)
    with pytest.raises(GatewayError) as locked:
        env.mgr.start("w1", actor="op")
    assert reason_of(locked) == "restore_pending"
    assert len(env.links) == launched
    env.mgr.on_restore_unlocked()
    env.wait(5)
    assert len(env.links) == launched + 1 and env.mgr.view("w1").state == "RUNNING"
    assert env.runs("b")[-1].reason == "restored"
    env.to("11:00", 30)
    assert not [r for r in env.runs("a") + env.runs("b") if r.queued_us > env.at("09:01")]


def test_no_start_and_no_dispatch_in_safe_mode(env: Env) -> None:
    env.seed(a={"triggers": [fixed("09:00")]})
    env.boot()
    env.db.enter_safe_mode("test")
    env.to("09:01")
    assert env.runs() == [] and env.mgr.view("w1").state == "RUNNING"
    env.link.exit(1)
    env.wait(30)
    assert len(env.links) == 1 and env.mgr.view("w1").state == "BACKOFF"


# ---------------------------------------------------------------------- Access to the gateway

ACCESS = {"gateway_access": {"accounts": ["acc"]}}


def test_each_process_gets_its_own_secret_which_ends_with_it(env: Env) -> None:
    env.seed(params=ACCESS)
    env.boot()
    env.wait(1)
    [config] = env.sent("config")
    login = config["gateway"]
    assert (login["url"], login["strategy_id"], login["accounts"]) == (env.nb_url, "wk_w1", ["acc"])
    assert not any(login["secret"] in value for value in (*env.link.spec.env.values(), *env.link.spec.argv))
    assert login["secret"] not in json.dumps(env.mgr.overview()) + repr(env.mgr._services["w1"].proc)
    stored = "\n".join(env.db.conn.iterdump())
    assert login["secret"] not in stored
    first = env.identities.live["wk_w1"]
    assert first.key_bytes is not None
    for form in (login["secret"], first.key_bytes.hex()):
        assert env.app_redactor.redact_text(f"x {form}") == "x ***"

    revoked: list[str] = []
    env.identities.subscribe_revoked(revoked.append)
    env.link.exit(1)
    assert revoked == ["wk_w1"] and not env.identities.live
    env.wait(10)
    again = env.sent("config")[1]["gateway"]
    assert again["secret"] != login["secret"]
    assert env.identities.live["wk_w1"].credential_version > first.credential_version
    assert env.app_redactor.redact_text(login["secret"]) == "***"  # Also after it was replaced.
    env.mgr.stop("w1", expected_proc_id=env.mgr.view("w1").proc_id, actor="op")
    env.wait(1)
    assert env.mgr.view("w1").state == "STOPPED" and not env.identities.live


def test_access_that_cannot_be_granted_fails_the_service(tmp_path: Path) -> None:
    for i, (params, url, strategies, state, reason) in enumerate(
        (
            (ACCESS, None, [], "FAILED", "no_local_northbound"),
            (ACCESS, "tcp://127.0.0.1:1", ["other", "WK_W1"], "FAILED", "identity_conflict"),
            ({"gateway_access": {"accounts": ["gone"]}}, "tcp://127.0.0.1:1", [], "FAILED", "config_error"),
            ({}, None, ["wk_w1"], "RUNNING", None),
        )
    ):
        path = tmp_path / str(i)
        path.mkdir()
        env = Env(path)
        env.nb_url, env.strategies = url, strategies
        env.seed(params=params)
        env.boot()
        env.wait(1)
        view = env.mgr.view("w1")
        assert (view.state, view.reason) == (state, reason), params
        assert not env.identities.live
        assert [c["gateway"] for c in env.sent("config")] == ([None] if state == "RUNNING" else [])
        env.db.close()


# ---------------------------------------------------------------------- After the end-of-day reconciliation

EOD = {"kind": "eod"}


def test_runs_once_a_day_after_the_reconciliation_next_to_a_fixed_time_at_midnight(env: Env) -> None:
    env.seed(a={"triggers": [EOD, fixed("00:00")]})
    env.boot()
    assert env.mgr.needs_calendar()
    env.to("2026-12-03 00:00", 30)
    env.begin()
    env.finish()
    env.to("2026-12-03 15:42", 30)
    env.mgr.on_eod_reconciled("20261203", ["acc"], ["off1", "off2"])
    env.wait(1)
    [_, sent] = env.sent("run")
    assert (sent["task"], sent["source"], sent["failed_accounts"]) == ("a", "EVENT", ["off1", "off2"])
    assert sent["slot_us"] == env.at("2026-12-03 00:00")
    env.begin()
    env.finish(summary="done")
    for _ in range(2):
        env.mgr.on_eod_reconciled("20261203", ["acc"], [])
        env.wait(2)
        env.boot()
        env.wait(2)
    assert [(r.source, env.hhmm(r.slot_us), r.state) for r in env.runs()] == [
        ("TIMES", "00:00", "SUCCEEDED"), ("EVENT", "00:00", "SUCCEEDED")
    ]  # fmt: skip
    assert json.loads(env.runs()[1].result_json or "") == {"failed_accounts": ["off1", "off2"], "summary": "done"}
    env.to("2026-12-04 15:42", 60)
    env.mgr.on_eod_reconciled("20261204", ["acc"], [])
    env.wait(1)
    assert env.runs()[-1].source == "EVENT" and "failed_accounts" not in env.sent("run")[-1]


async def test_reconciliation_that_starts_nothing(tmp_path: Path) -> None:
    for i, (day, trading, ok, settings) in enumerate(
        (
            ("20261202", True, [], {}),  # no account was reconciled
            ("20270101", False, ["acc"], {}),  # a holiday
            ("20261202", True, ["acc"], {"enabled": False}),
        )
    ):
        path = tmp_path / str(i)
        path.mkdir()
        env = Env(path, trading_day=trading)
        env.clock.set_now_us(env.at(f"{day[:4]}-{day[4:6]}-{day[6:]} 15:42"))
        env.seed(a={"triggers": [EOD]})
        env.boot()
        if settings:
            await env.mgr.save_task("w1", "a", base_version=1, actor="op", **settings)
        env.mgr.on_eod_reconciled(day, ok, ["off"])
        env.wait(5)
        assert env.runs() == [] and env.codes() == [], day
        assert env.mgr.view("w1").tasks[0].next_fire_us is None
        env.db.close()


def test_run_after_the_reconciliation_waits_and_expires_like_a_fixed_time(env: Env) -> None:
    env.seed(a={"triggers": [EOD, fixed("15:00", weekdays=[3])], "max_attempts": 2, "timeout_s": 200_000})
    env.boot()
    env.to("15:00", 30)
    env.begin()
    env.to("15:42", 30)
    env.mgr.on_eod_reconciled("20261202", ["acc"], ["off"])
    env.wait(1)
    assert env.runs()[-1].state == "QUEUED"
    env.link.silent = True
    env.boot()  # What the run is told survives a restart of the gateway, and later a retry.
    env.wait(1)
    assert env.sent("run")[-1]["failed_accounts"] == ["off"]
    env.begin()
    env.finish("failed", error="boom")
    env.wait(60)
    assert (env.sent("run")[-1]["attempt"], env.sent("run")[-1]["failed_accounts"]) == (2, ["off"])
    env.begin()

    env.to("2026-12-03 15:42", 60)
    env.mgr.on_eod_reconciled("20261203", ["acc"], [])
    env.wait(601)
    last = env.runs()[-1]
    assert (last.source, last.state, last.reason) == ("EVENT", "SKIPPED", "busy")
    assert "after the reconciliation of 2026-12-03 (busy)" in env.alerts.recent(1)[0].msg


def test_run_after_the_reconciliation_is_stored_once_the_database_works_again(env: Env) -> None:
    env.seed(a={"triggers": [EOD]})
    env.boot()
    env.mgr.on_eod_reconciled("20261202", ["acc"], [])
    env.mgr.store._inject_commit_error = sqlite3.OperationalError("disk full")
    env.wait(2)
    assert env.runs() == [] and env.sent("run") == []
    env.wait(61)
    assert [r.source for r in env.runs()] == ["EVENT"] and len(env.sent("run")) == 1
