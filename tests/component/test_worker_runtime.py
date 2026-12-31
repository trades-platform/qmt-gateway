"""``qgw_worker`` host over real pipes and processes: output isolation, runs, cancellation, exit, describe/check."""

from __future__ import annotations

import _thread
from collections.abc import Callable, Iterator
import json
import logging
import os
from pathlib import Path
import queue
import re
import subprocess
import sys
import textwrap
import time
from typing import Any

import pytest

from qgw_strategy.logsink import ProcessLock
from qgw_worker.api import every, times
from qmt_gateway.core.childproc import kill_process_tree, open_exclusive_stderr, spawn_process

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SECRET = "feed-token-0123456789"
FAKE_FINISHED = json.dumps({"type": "finished", "run_id": "r1", "status": "succeeded"})
# Appends to a file while alive, which shows on every platform whether the process still exists.
TICKER = "import sys,time\nwhile True:\n    open(sys.argv[1],'a').write('.')\n    time.sleep(0.05)\n"

DEMO = '''
import asyncio, os, subprocess, sys, time
from pathlib import Path
from qgw_worker.api import Params, Result, SecretRef, Worker, every, task, times

(Path(os.environ["MARKS"]) / "imported").touch()
print("printed on import")

class DemoParams(Params):
    token: SecretRef | None = None
    keep: int = 14
    ticker: str = ""

class Secs(Params):
    secs: float = 0.0

class Demo(Worker):
    """Demo service"""
    Params = DemoParams
    max_parallel = 3

    async def setup(self):
        if self.params.ticker:
            subprocess.Popen([sys.executable, "-c", self.params.ticker, os.environ["MARKS"] + "/tick"])

    def teardown(self):
        (Path(os.environ["MARKS"]) / "teardown").touch()

    @task(title="Noisy", triggers=[times("15:10", "09:00"), every(300, windows=["09:30-11:30"], days="trading")])
    def noisy(self, run):
        print(os.environ["FAKE_FINISHED"])
        os.system("echo from-system")
        child = "import sys; print('child read', repr(sys.stdin.read())); print('x' * 1_000_000)"
        subprocess.run([sys.executable, "-c", child], check=True)
        raise RuntimeError("boom " + self.params.token)

    @task
    async def ok(self, run):
        run.progress("a"); run.progress("b"); run.progress("c", current=3, total=3)
        await asyncio.sleep(1.3)
        return Result("done " + str(run.slot), {"n": 1, "slot": run.slot, "attempt": run.attempt})

    @task(params=Secs)
    async def block_loop(self, run):
        time.sleep(run.params.secs)

    @task
    async def sleeper(self, run):
        await asyncio.sleep(60)

    @task
    def polling(self, run):
        while True:
            run.check_cancelled()
            time.sleep(0.01)

    @task(params=Secs)
    def deaf(self, run):
        time.sleep(run.params.secs)

    @task
    async def talk_async(self, run):
        for i in range(50):
            print("async", i)
            self.log.info("async log")
            await asyncio.sleep(0.001)
        print("async tail " + "y" * 40_000, end="")

    @task
    def talk_sync(self, run):
        for i in range(50):
            print("sync", i)
            time.sleep(0.001)

    @task
    def bad_stop_iteration(self, run):
        next(iter(()))

    @task
    async def bad_exit(self, run):
        sys.exit(3)

    @task
    async def bad_type(self, run):
        return 5

    @task
    async def bad_data(self, run):
        return Result("kept", {"nan": float("nan")})

class Looping(Worker):
    async def serve(self):
        self.health("source lost"); self.health("source lost"); self.health(None)
        while True:
            await asyncio.sleep(0.01)

    @task
    async def quick(self, run):
        pass

class ServeEnds(Worker):
    async def serve(self):
        pass

class ServeFails(Worker):
    async def serve(self):
        raise ValueError("lost")

class SetupFails(Worker):
    def setup(self):
        raise OSError("no disk")
'''


class Host:
    """The gateway's side of the pipe, using the same primitives and reading rules as the gateway."""

    def __init__(self, tmp: Path, entry: str = "workers.demo:Demo", **config: Any) -> None:
        self.marks = tmp / "marks"
        self.marks.mkdir(exist_ok=True)
        self.log_dir = tmp / "logs" / "w1"
        self.config = {
            "type": "config",
            "proc_id": "p1",
            "entry": entry,
            "params": {},
            "env_passthrough": ["FEED_TOKEN"],
            "state_dir": str(tmp / "state" / "w1"),
            "log_dir": str(self.log_dir),
            "hb_interval_s": 0.2,
            "stop_grace_s": 5,
        } | config
        env = dict(os.environ) | {
            "PYTHONPATH": str(REPO_ROOT / "src"),
            "MARKS": str(self.marks),
            "FAKE_FINISHED": FAKE_FINISHED,
            "FEED_TOKEN": SECRET,
            "SHORT": "abc12",
        }
        fd, self.stderr_path = open_exclusive_stderr(tmp / "logs", "w1", label="worker log")
        argv = [sys.executable, "-m", "qgw_worker", "run", "w1", "--workers-dir", str(tmp / "workers")]
        self.proc, self.job = spawn_process(
            argv, env=env, stderr_fd=fd, stdout_pipe=True, job_required=True, name="w1", logger=logging.getLogger()
        )
        self.seen: list[dict[str, Any]] = []
        self._messages: queue.SimpleQueue[dict[str, Any] | None] = queue.SimpleQueue()
        _thread.start_new_thread(self._read, ())
        self.send(self.config)

    def _read(self) -> None:
        assert self.proc.stdout is not None
        buf = b""
        while data := os.read(self.proc.stdout.fileno(), 8192):
            *lines, buf = (buf + data).split(b"\n")
            for line in lines:
                self._messages.put(json.loads(line))  # Anything but clean JSON fails the test by timeout.
        self._messages.put(None)

    def send(self, msg: dict[str, Any] | bytes) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(msg if isinstance(msg, bytes) else json.dumps(msg).encode() + b"\n")
        self.proc.stdin.flush()

    def start_run(self, task: str, run_id: str | None = None, *, ttl_s: float = 15, **extra: Any) -> str:
        run_id = run_id or task
        before = time.time_ns() // 1000 + int(ttl_s * 1e6)
        self.send({"type": "run", "run_id": run_id, "task": task, "start_before_us": before} | extra)
        return run_id

    def wait(self, kind: str, timeout: float = 15, **match: Any) -> dict[str, Any]:
        def hit(m: dict[str, Any]) -> bool:
            return m["type"] == kind and all(m.get(k) == v for k, v in match.items())

        for m in self.seen:
            if kind != "hb" and hit(m):
                return m
        deadline = time.monotonic() + timeout
        while True:
            m = self._messages.get(timeout=max(0.01, deadline - time.monotonic()))
            assert m is not None, f"process ended while waiting for {kind} {match}; seen {self.seen[-5:]}"
            self.seen.append(m)
            if hit(m):
                return m

    def exit_code(self, timeout: float = 15) -> int:
        code = self.proc.wait(timeout)
        while (m := self._messages.get(timeout=5)) is not None:
            self.seen.append(m)
        return code

    def logs(self) -> list[dict[str, Any]]:
        files = sorted(self.log_dir.glob("app-*.jsonl"))
        return [json.loads(line) for f in files for line in f.read_text(encoding="utf-8").splitlines()]

    def close(self) -> None:
        kill_process_tree(self.proc, self.job)
        self.proc.wait(10)
        self.job.close()


@pytest.fixture
def start(tmp_path: Path) -> Iterator[Callable[..., Host]]:
    (tmp_path / "workers").mkdir()
    (tmp_path / "workers" / "__init__.py").touch()
    (tmp_path / "workers" / "demo.py").write_text(DEMO, encoding="utf-8")
    hosts: list[Host] = []

    def _start(*args: Any, ready: bool = True, **kwargs: Any) -> Host:
        host = Host(tmp_path, *args, **kwargs)
        hosts.append(host)
        if ready:
            host.wait("ready")
        return host

    yield _start
    for host in hosts:
        host.close()


def _until(check: Callable[[], bool], timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "condition not met in time"
        time.sleep(0.02)


def _assert_ticker_dead(path: Path) -> None:
    def quiet() -> bool:
        size = path.stat().st_size
        time.sleep(0.4)
        return path.stat().st_size == size

    _until(quiet)


# ---------------------------------------------------------------------- Control pipe and output


def test_output_of_service_and_children_stays_out_of_the_control_pipe(start: Callable[..., Host]) -> None:
    host = start(params={"token": "${ENV:FEED_TOKEN}"})
    ready = host.wait("ready")
    assert ready["max_parallel"] == 3
    assert ready["tasks"][0] == {
        "name": "noisy",
        "title": "Noisy",
        "triggers": [
            {"kind": "times", "times": ["09:00", "15:10"], "days": "all", "weekdays": [], "month_days": []},
            {
                "kind": "every",
                "every_s": 300,
                "windows": [["09:30", "11:30"]],
                "days": "trading",
                "weekdays": [],
                "month_days": [],
            },
        ],
    }

    host.start_run("noisy", "r1")
    done = host.wait("finished")
    assert (done["run_id"], done["status"], done["error"]) == ("r1", "failed", "RuntimeError: boom ***")
    raw = host.stderr_path.read_text(encoding="utf-8")
    assert "from-system" in raw and "x" * 1_000_000 in raw
    assert "child read ''" in raw  # Children get an empty stdin instead of the gateway's messages.

    # The same process goes on with further runs.
    slot_us = 1_798_704_600_000_000  # 2026-12-31 16:10 Beijing time
    host.start_run("ok", slot_us=slot_us, source="TIMES", attempt=2)
    done = host.wait("finished", run_id="ok")
    assert (done["status"], done["summary"]) == ("succeeded", "done 2026-12-31 16:10:00+08:00")
    assert done["data"] == {"n": 1, "slot": "2026-12-31 16:10:00+08:00", "attempt": 2}
    # Three updates within a second: the first at once, then only the latest.
    progress = [m for m in host.seen if m["type"] == "progress"]
    assert [(m["message"], m["current"]) for m in progress] == [("a", None), ("c", 3)]

    host.send({"type": "stop"})
    assert host.exit_code() == 0
    assert (host.marks / "teardown").exists()
    logs = host.logs()
    assert any(r["ev"] == "print" and r["msg"] == FAKE_FINISHED and r["run_id"] == "r1" for r in logs)
    assert any(r["msg"] == "printed on import" and "run_id" not in r for r in logs)
    assert SECRET not in json.dumps(logs)


def test_parallel_runs_keep_their_own_log_lines(start: Callable[..., Host]) -> None:
    host = start()
    host.start_run("talk_async")
    host.start_run("talk_sync")
    for task in ("talk_async", "talk_sync"):
        assert host.wait("finished", run_id=task)["status"] == "succeeded"
    host.send({"type": "stop"})
    assert host.exit_code() == 0
    logs = host.logs()
    for task, word in (("talk_async", "async"), ("talk_sync", "sync")):
        printed = [r["msg"] for r in logs if r["ev"] == "print" and r.get("run_id") == task]
        assert printed[:50] == [f"{word} {i}" for i in range(50)]
        if word == "async":  # Longer than one log line, and without a final newline.
            assert "".join(printed[50:]) == "async tail " + "y" * 40_000
        else:
            assert len(printed) == 50
    assert sum(r["msg"] == "async log" and r["run_id"] == "talk_async" for r in logs) == 50


def test_bad_control_messages_are_dropped_and_late_or_surplus_runs_refused(start: Callable[..., Host]) -> None:
    host = start()
    embedded = json.dumps({"type": "stop"}).encode()
    for bad in (b"\n", b"not json\n", b'{"type":"run"}\n', b'{"type":"nope"}\n', b"x" * 300_000 + embedded + b"\n"):
        host.send(bad)
    host.send({"type": "cancel", "run_id": "unknown"})

    host.start_run("ok", "late", ttl_s=-1)
    host.start_run("sleeper", "a")
    host.start_run("sleeper", "same-task")
    host.start_run("polling")
    host.start_run("deaf", params={"secs": 0.5})
    host.start_run("ok", "fourth")
    for run_id, reason in (("late", "late"), ("same-task", "busy"), ("fourth", "busy")):
        assert host.wait("expired", run_id=run_id)["reason"] == reason
    assert host.wait("finished", run_id="deaf")["status"] == "succeeded"
    assert {m["run_id"] for m in host.seen if m["type"] == "started"} == {"a", "polling", "deaf"}


def test_failing_runs_are_reported_and_leave_the_process_running(start: Callable[..., Host]) -> None:
    host = start()
    for task, params, error in (
        ("bad_stop_iteration", {}, "StopIteration"),
        ("bad_exit", {}, "SystemExit: 3"),
        ("bad_type", {}, "TypeError: a task must return Result or None, not int"),
        ("missing", {}, "ConfigError: unknown task 'missing'"),
        ("deaf", {"secs": "x"}, "ConfigError: params.secs: invalid value"),
    ):
        done = host.wait("finished", run_id=host.start_run(task, params=params))
        assert (done["status"], done["error"]) == ("failed", error)
    done = host.wait("finished", run_id=host.start_run("bad_data"))
    assert (done["status"], done["summary"], done["data_dropped"]) == ("succeeded", "kept", True)


# ---------------------------------------------------------------------- Heartbeat, cancellation, serve


def test_heartbeat_reports_a_blocked_event_loop(start: Callable[..., Host]) -> None:
    host = start()
    host.wait("hb", lag_ms=0)
    host.start_run("block_loop", params={"secs": 2.0})
    lags = []
    while not lags or lags[-1] < 1500:
        hb = host.wait("hb", timeout=5)
        lags.append(hb["lag_ms"])
        assert hb["runs"] in ([], ["block_loop"])
    assert lags[-3] < lags[-2] < lags[-1]
    assert host.wait("finished", run_id="block_loop")["status"] == "succeeded"
    host.wait("hb", lag_ms=0, timeout=3)


def test_cancel_ends_only_the_chosen_run(start: Callable[..., Host]) -> None:
    host = start()
    for task in ("sleeper", "polling"):
        host.start_run(task)
    host.start_run("deaf", params={"secs": 1.5})
    host.wait("started", run_id="deaf")
    for task in ("sleeper", "polling"):
        host.send({"type": "cancel", "run_id": task})
        assert host.wait("finished", run_id=task)["status"] == "cancelled"
    # A plain function that never checks cannot be stopped, and is not reported as over before it is.
    host.send({"type": "cancel", "run_id": "deaf"})
    host.wait("hb", runs=["deaf"])
    assert not any(m["type"] == "finished" and m["run_id"] == "deaf" for m in host.seen)
    assert host.wait("finished", run_id="deaf")["status"] == "succeeded"


def test_serve_runs_next_to_tasks_and_reports_health(start: Callable[..., Host]) -> None:
    host = start("workers.demo:Looping")
    assert host.wait("finished", run_id=host.start_run("quick"))["status"] == "succeeded"
    health = [(m["ok"], m["reason"]) for m in host.seen if m["type"] == "health"]
    assert health == [(False, "source lost"), (True, None)]
    host.send({"type": "stop"})
    assert host.exit_code() == 0


# ---------------------------------------------------------------------- Exit


def test_closing_stdin_ends_the_process_and_its_children(start: Callable[..., Host]) -> None:
    host = start(params={"ticker": TICKER})
    _until((host.marks / "tick").exists)
    assert host.proc.stdin is not None
    host.start_run("sleeper")
    host.wait("started")
    host.proc.stdin.close()
    host.exit_code(timeout=8)
    host.job.close()  # Windows: what the disappearance of the gateway process does.
    assert (host.marks / "teardown").exists()
    _assert_ticker_dead(host.marks / "tick")

    # Even while service code occupies the event loop.
    host = start()
    host.start_run("block_loop", params={"secs": 60})
    host.wait("started")
    assert host.proc.stdin is not None
    host.proc.stdin.close()
    host.exit_code(timeout=8)


def test_killing_the_tree_ends_a_stuck_process_and_its_children(start: Callable[..., Host]) -> None:
    host = start(params={"ticker": TICKER})
    _until((host.marks / "tick").exists)
    host.start_run("block_loop", params={"secs": 60})
    host.wait("started")
    kill_process_tree(host.proc, host.job)
    host.exit_code(timeout=5)
    _assert_ticker_dead(host.marks / "tick")


def test_process_that_stopped_reading_can_still_be_killed(tmp_path: Path) -> None:
    """Killing first unblocks the writer; closing stdin first would wait for it."""
    fd, _path = open_exclusive_stderr(tmp_path, "w", label="worker log")
    proc, job = spawn_process(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        env=dict(os.environ),
        stderr_fd=fd,
        stdout_pipe=True,
        job_required=True,
        name="w",
        logger=logging.getLogger(),
    )
    ended: queue.SimpleQueue[None] = queue.SimpleQueue()

    def fill() -> None:
        assert proc.stdin is not None
        try:
            while True:
                proc.stdin.write(b"x" * 65536)
                proc.stdin.flush()
        except (OSError, ValueError):
            ended.put(None)

    _thread.start_new_thread(fill, ())
    time.sleep(0.5)  # The pipe is full by now and the writer blocked.
    t0 = time.monotonic()
    kill_process_tree(proc, job)
    proc.wait(5)
    ended.get(timeout=5)
    assert time.monotonic() - t0 < 5
    job.close()


def test_reader_exits_while_an_escaped_grandchild_holds_the_pipe(tmp_path: Path) -> None:
    script = textwrap.dedent(
        """
        import _thread, logging, os, sys, time
        from pathlib import Path
        from qmt_gateway.core.childproc import open_exclusive_stderr, spawn_process
        child = (
            "import subprocess, sys; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(15)'], start_new_session=True)"
        )
        fd, _ = open_exclusive_stderr(Path(sys.argv[1]), "w", label="worker log")
        proc, job = spawn_process([sys.executable, "-c", child], env=dict(os.environ), stderr_fd=fd,
                                  stdout_pipe=True, job_required=True, name="w", logger=logging.getLogger())
        _thread.start_new_thread(os.read, (proc.stdout.fileno(), 8192))
        proc.wait()
        time.sleep(0.2)
        print("done", flush=True)
        """
    )
    env = dict(os.environ) | {"PYTHONPATH": str(REPO_ROOT / "src")}
    t0 = time.monotonic()
    out = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)], env=env, stdout=subprocess.PIPE, timeout=12, check=True
    )
    assert out.stdout.strip() == b"done" and time.monotonic() - t0 < 12


def test_busy_lock_exits_before_loading_service_code(start: Callable[..., Host], tmp_path: Path) -> None:
    lock = ProcessLock(tmp_path / "state" / "w1" / "run.lock")
    lock.acquire()
    try:
        host = start(ready=False)
        assert host.exit_code() == 4
        assert host.wait("fatal")["code"] == 4
        assert not (host.marks / "imported").exists() and host.logs() == []
    finally:
        lock.release()


def test_exit_code_and_reason_when_the_service_cannot_go_on(start: Callable[..., Host], tmp_path: Path) -> None:
    (tmp_path / "workers" / "broken.py").write_text("import os\nraise ImportError(os.environ['FEED_TOKEN'])\n")
    passed = ["FEED_TOKEN", "SHORT", "UNSET_VAR"]
    for entry, params, code, reason in (
        ("os:system", {}, 2, "entry must match"),
        ("workers.missing:Foo", {}, 2, "No module named 'workers.missing'"),
        ("workers.demo:DemoParams", {}, 2, "not a Worker subclass"),
        ("workers.broken:Foo", {}, 2, r"ImportError: \*\*\*"),
        ("workers.demo:Demo", {"keep": "abc"}, 2, "params.keep: invalid value"),
        ("workers.demo:Demo", {"token": SECRET}, 2, "params.token is a secret"),
        ("workers.demo:Demo", {"token": "${ENV:PATH}"}, 2, "PATH, which is not passed in"),
        ("workers.demo:Demo", {"token": "${ENV:UNSET_VAR}"}, 2, "UNSET_VAR, which is not set"),
        ("workers.demo:Demo", {"token": "${ENV:SHORT}"}, 2, "SHORT must have at least 8"),
        ("workers.demo:SetupFails", {}, 1, "setup: OSError: no disk"),
        ("workers.demo:ServeFails", {}, 1, "serve: ValueError: lost"),
        ("workers.demo:ServeEnds", {}, 0, "serve returned"),
    ):
        host = start(entry, params=params, env_passthrough=passed, ready=False)
        assert host.exit_code() == code, (entry, params)
        fatal = host.wait("fatal")
        assert fatal["code"] == code and re.search(reason, fatal["reason"]), fatal
        assert SECRET not in fatal["reason"] and "abc12" not in fatal["reason"]


# ---------------------------------------------------------------------- describe / check


def _cli(tmp: Path, *args: str, stdin: str = "") -> tuple[int, Any]:
    env = dict(os.environ) | {"PYTHONPATH": str(REPO_ROOT / "src"), "MARKS": str(tmp)}
    argv = [sys.executable, "-m", "qgw_worker", *args, "--workers-dir", str(tmp / "workers")]
    out = subprocess.run(argv, env=env, input=stdin.encode(), capture_output=True, timeout=30, check=False)
    return out.returncode, json.loads(out.stdout)


def test_describe_lists_good_entries_next_to_broken_files_and_doc_examples(tmp_path: Path) -> None:
    workers = tmp_path / "workers"
    workers.mkdir()
    (workers / "__init__.py").touch()
    (workers / "demo.py").write_text(DEMO, encoding="utf-8")
    (workers / "_common.py").write_text("raise RuntimeError\n")
    (workers / "broken.py").write_text("raise SystemExit('nope')\n")
    (workers / "bad_task.py").write_text("from qgw_worker.api import *\nevery(5)\n")
    doc = (REPO_ROOT / "doc" / "background-workers.md").read_text(encoding="utf-8")
    examples = re.findall(r"```python\n# workers/(\w+)\.py\n(.*?)```", doc, re.S)
    assert examples
    for name, code in examples:
        (workers / f"{name}.py").write_text(code, encoding="utf-8")

    code, out = _cli(tmp_path, "describe")
    assert code == 0
    assert out["errors"] == {
        "workers.broken": "SystemExit: nope",
        "workers.bad_task": "ValueError: every() needs 60 to 86400 seconds",
    }
    demo = out["entries"]["workers.demo:Demo"]
    assert (demo["title"], demo["secret_ref_fields"], demo["serves"]) == ("Demo service", ["token"], False)
    assert out["entries"]["workers.demo:Looping"]["serves"] is True
    assert demo["params_schema"]["$defs"]["DemoParams"]["properties"]["keep"]["default"] == 14
    assert [t["name"] for t in demo["tasks"]][:2] == ["noisy", "ok"]
    for name, _code in examples:
        assert any(e.startswith(f"workers.{name}:") for e in out["entries"]), name


def test_check_names_the_offending_field_without_needing_secrets(tmp_path: Path) -> None:
    workers = tmp_path / "workers"
    workers.mkdir()
    (workers / "__init__.py").touch()
    (workers / "demo.py").write_text(DEMO, encoding="utf-8")
    good = {"entry": "workers.demo:Demo", "params": {"token": "${ENV:FEED_TOKEN}"}, "env_passthrough": ["FEED_TOKEN"]}
    assert _cli(tmp_path, "check", stdin=json.dumps(good | {"tasks": {"deaf": {"secs": 1.5}}})) == (0, {"ok": True})
    for change, field in (
        ({"entry": "os:system"}, "entry"),
        ({"params": {"keep": "abc"}}, "params.keep"),
        ({"params": {"nope": 1}}, "params.nope"),
        ({"params": {"token": "plain"}}, "params.token"),
        ({"env_passthrough": []}, "params.token"),
        ({"tasks": {"deaf": {"secs": "x"}}}, "tasks.deaf.secs"),
        ({"tasks": {"nope": {}}}, "tasks.nope"),
    ):
        code, out = _cli(tmp_path, "check", stdin=json.dumps(good | change))
        assert (code, out["ok"], out["field"]) == (2, False, field), out


def test_invalid_trigger_declarations_are_rejected() -> None:
    for bad in (
        lambda: times(),
        lambda: times("24:00"),
        lambda: times("9:05"),
        lambda: times("09:00", weekdays=[1], month_days=[1]),
        lambda: times("09:00", weekdays=[0]),
        lambda: times("09:00", month_days=[32]),
        lambda: every(59),
        lambda: every(300, windows=["15:00-09:00"]),
        lambda: every(300, windows=["09:30"]),
        lambda: every(300, windows=["10:00-10:30", "09:30-10:00"]),
    ):
        with pytest.raises(ValueError):
            bad()
