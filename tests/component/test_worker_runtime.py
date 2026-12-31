"""``qgw_worker`` over real pipes and processes: the host by itself, then managed by the gateway."""

from __future__ import annotations

import _thread
import asyncio
from collections.abc import AsyncIterator, Callable, Iterator
import contextlib
import datetime
import hashlib
import json
import logging
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
from typing import Any

import msgspec
import pytest

from qgw_strategy.logsink import ProcessLock, derived_key_forms
from qgw_strategy.statedb import StateDb
from qgw_worker.api import every, times
from qgw_worker.meminfo import rss_bytes
from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig, load_config_text, resolve_worker_runner
from qmt_gateway.core import worker_manager
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.childproc import kill_process_tree, open_exclusive_stderr, spawn_process
from qmt_gateway.core.reconciler import ReconResult
from qmt_gateway.core.worker_manager import WorkerManager, WorkerView
from qmt_gateway.core.worker_store import WorkerRevRow, WorkerRow, WorkerStore, WorkerTaskRow
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.redaction import SecretRedactor
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import Database
from qmt_gateway.storage.migrate import migrate

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SECRET = "feed-token-0123456789"
FAKE_FINISHED = json.dumps({"type": "finished", "run_id": "r1", "status": "succeeded"})
# Appends to a file while alive, which shows on every platform whether the process still exists.
TICKER = "import sys,time\nwhile True:\n    open(sys.argv[1],'a').write('.')\n    time.sleep(0.05)\n"

DEMO = '''
import asyncio, os, subprocess, sys, time
from pathlib import Path
from qgw_worker.api import GatewayAccess, Params, Result, SecretRef, Worker, after_eod, every, task, times

(Path(os.environ["MARKS"]) / "imported").touch()
print("printed on import")

class DemoParams(Params):
    token: SecretRef | None = None
    keep: int = 14
    ticker: str = ""
    gateway_access: GatewayAccess | None = None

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

    @task(triggers=[after_eod()])
    async def settle(self, run):
        try:
            self.gateway
        except RuntimeError as exc:
            return Result(str(exc), {"failed": run.failed_accounts})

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


def test_run_after_the_reconciliation_is_told_the_failed_accounts(start: Callable[..., Host]) -> None:
    host = start()
    [settle] = [t for t in host.wait("ready")["tasks"] if t["name"] == "settle"]
    assert settle["triggers"] == [{"kind": "eod"}]
    host.start_run("settle", source="EVENT", slot_us=1_798_646_400_000_000, failed_accounts=["off"])
    done = host.wait("finished")
    assert (done["status"], done["data"]) == ("succeeded", {"failed": ["off"]})
    assert "gateway_access" in done["summary"]  # Without it there is no connection to use.


def test_memory_of_a_process_is_read_or_unknown(start: Callable[..., Host]) -> None:
    host = start()
    assert host.wait("hb")["rss_bytes"] > 1_000_000
    child = subprocess.Popen([sys.executable, "-c", "input()"], stdin=subprocess.PIPE)
    try:
        assert (rss_bytes(child.pid) or 0) > 100_000
    finally:
        child.kill()
        child.communicate()
    for pid in (2**31 - 1, 2**70):
        assert rss_bytes(pid) is None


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


def test_interpreter_exits_while_an_escaped_grandchild_holds_the_pipe(tmp_path: Path) -> None:
    """On POSIX the reader stays blocked for good; on Windows closing the job ends the grandchild and the read."""
    script = textwrap.dedent(
        """
        import asyncio, os, sys
        from pathlib import Path
        from qmt_gateway.core.worker_pipe import LaunchSpec, PipeLauncher, ProcEvents
        child = (
            "import subprocess, sys; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(15)'], start_new_session=True)"
        )
        async def main():
            exited = asyncio.get_running_loop().create_future()
            launcher = PipeLauncher(job_required=True)
            launcher.launch(
                LaunchSpec("w", [sys.executable, "-c", child], dict(os.environ), Path(sys.argv[1])),
                ProcEvents(
                    spawned=lambda link: None,
                    failed=lambda error: exited.set_exception(RuntimeError(error)),
                    line=lambda line: None,
                    exited=exited.set_result,
                ),
            )
            print("exited", await exited, flush=True)
            launcher.close()
        asyncio.run(main())
        """
    )
    env = dict(os.environ) | {"PYTHONPATH": str(REPO_ROOT / "src")}
    out = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)], env=env, stdout=subprocess.PIPE, timeout=12, check=True
    )
    assert out.stdout.split() == [b"exited", b"0"]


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

    _code, shipped = _cli(REPO_ROOT, "describe")
    assert shipped["errors"] == {} and "workers.maintenance:StateBackup" in shipped["entries"]
    [watch] = shipped["entries"]["workers.credit_rate_watch:CreditRateWatch"]["tasks"]
    assert (watch["name"], watch["triggers"][0]["times"]) == ("check", ["15:45"])


def test_check_names_the_offending_field_without_needing_secrets(tmp_path: Path) -> None:
    workers = tmp_path / "workers"
    workers.mkdir()
    (workers / "__init__.py").touch()
    (workers / "demo.py").write_text(DEMO, encoding="utf-8")
    good = {"entry": "workers.demo:Demo", "params": {"token": "${ENV:FEED_TOKEN}"}, "env_passthrough": ["FEED_TOKEN"]}
    assert _cli(tmp_path, "check", stdin=json.dumps(good | {"tasks": {"deaf": {"secs": 1.5}}})) == (0, {"ok": True})
    access = {"gateway_access": {"accounts": ["a"]}}
    for params, field in (
        (access, None),
        (access | {"min_year_rate": 5}, "params.min_year_rate"),
        ({}, "params.gateway_access"),
    ):
        request = {"entry": "workers.credit_rate_watch:CreditRateWatch", "params": params}
        assert _cli(REPO_ROOT, "check", stdin=json.dumps(request))[1].get("field") == field, params
    for change, field in (
        ({"entry": "os:system"}, "entry"),
        ({"params": {"keep": "abc"}}, "params.keep"),
        ({"params": {"nope": 1}}, "params.nope"),
        ({"params": {"can_trade": True}}, "params.can_trade"),
        ({"params": {"gateway_access": {"accounts": ["a"], "can_trade": True}}}, "params.gateway_access.can_trade"),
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


# ---------------------------------------------------------------------- workers/maintenance.py


@pytest.fixture
def start_backup(start: Callable[..., Host], tmp_path: Path) -> Callable[..., Host]:
    shutil.copy(REPO_ROOT / "workers" / "maintenance.py", tmp_path / "workers")

    def _start(strategies: list[str], dest_dir: Path, keep: int = 14) -> Host:
        params = {
            "strategies": strategies, "state_root": str(tmp_path / "strategies"), "dest_dir": str(dest_dir),
            "keep": keep,
        }  # fmt: skip
        return start("workers.maintenance:StateBackup", params=params)

    return _start


def test_state_backup_while_writing_survives_a_failing_strategy_and_prunes_only_its_own_files(
    start_backup: Callable[..., Host], tmp_path: Path
) -> None:
    dest = tmp_path / "backups"
    dest.mkdir()
    kept = [
        "s1-20200103-000000.db",
        "s1-notes.db",
        "s1-20200101-000000.db.bak",
        "s1-20200101.db",
        "s1-20200101-000000-20200101-000000.db",  # Belongs to a strategy named "s1-20200101-000000".
        "s2-20200101-000000.db",  # No new backup of s2, so its old ones stay.
        "s2-20200102-000000.db",
        "s2-20200103-000000.db",
    ]
    for name in (*kept, "s1-20200101-000000.db", "s1-20200102-000000.db"):
        (dest / name).write_text(name)

    stop = threading.Event()
    saved: list[int] = [0]
    errors: list[BaseException] = []

    def write() -> None:
        try:
            with StateDb.open(tmp_path / "strategies" / "s1", "s1") as db:
                while not stop.is_set():
                    n = saved[0] + 1
                    db.state.set("a", n)
                    db.state.set("b", [n] * 1000)
                    db.state.save()
                    saved[0] = n
        except BaseException as exc:
            errors.append(exc)

    writer = threading.Thread(target=write)
    writer.start()
    try:
        _until(lambda: saved[0] > 0 or bool(errors))
        host = start_backup(["s2", "s1"], dest, keep=2)
        before = saved[0]
        host.start_run("backup")
        done = host.wait("finished")
        after = saved[0]
    finally:
        stop.set()
        writer.join(10)
    assert errors == [] and after > before

    assert (done["status"], done["summary"]) == ("failed", "已备份 1/2 个策略；失败：s2")
    assert "state database not found" in done["data"]["failed"]["s2"]
    [name] = done["data"]["written"]
    assert re.fullmatch(r"s1-\d{8}-\d{6}\.db", name)
    assert sorted(done["data"]["removed"]) == ["s1-20200101-000000.db", "s1-20200102-000000.db"]
    assert sorted(p.name for p in dest.iterdir()) == sorted([*kept, name])

    # Restored into a new directory, the backup holds one complete save from the time of the run.
    restored = tmp_path / "restored" / "s1"
    restored.mkdir(parents=True, mode=0o700)
    shutil.copy(dest / name, restored / "state.db")
    with contextlib.closing(sqlite3.connect(restored / "state.db")) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    with StateDb.open(restored, "s1") as db:
        n = db.state.get("a")
        assert before <= n <= after + 1 and db.state.get("b") == [n] * 1000


def test_state_backup_refuses_a_destination_inside_the_state_directory(
    start_backup: Callable[..., Host], tmp_path: Path
) -> None:
    root = tmp_path / "strategies"
    StateDb.open(root / "s1", "s1").close()
    dests = [root, root / "s1" / "new" / "dir"]
    if sys.platform != "win32":  # Creating symlinks needs a privilege there.
        (tmp_path / "link").symlink_to(root)
        dests.append(tmp_path / "link" / "backups")
        (tmp_path / "elsewhere").mkdir()
        StateDb.open(tmp_path / "elsewhere" / "s3", "s3").close()
        (root / "s3").symlink_to(tmp_path / "elsewhere" / "s3")
        dests.append(tmp_path / "elsewhere" / "s3")
    before = sorted(tmp_path.glob("strategies/**/*"))
    for dest in dests:
        host = start_backup(["s1", "s3"], dest)
        host.start_run("backup")
        done = host.wait("finished")
        assert done["status"] == "failed" and "备份目录不能位于策略状态目录内" in done["error"], (dest, done)
        host.close()
    assert sorted(tmp_path.glob("strategies/**/*")) == before


# ---------------------------------------------------------------------- Managed by the gateway

QUOTED_SECRET = 'pa"ss\\word-0123'

SVC = '''
import asyncio, json, os, subprocess, sys, time
from qgw_worker.api import Params, Result, SecretRef, Worker, task, times

class SvcParams(Params):
    token: SecretRef | None = None
    label: str = "v1"
    keep: int = 1
    ticker: str = ""

class Secs(Params):
    secs: float = 60.0

class Svc(Worker):
    """Managed service"""
    Params = SvcParams
    max_parallel = 2

    def setup(self):
        if self.params.ticker:
            subprocess.Popen([sys.executable, "-c", self.params.ticker, str(self.state_dir / "tick")])

    @task(title="Quick", triggers=[times("09:00")])
    async def quick(self, run):
        self.log.info("one", n=1, debug=os.environ.get("DEBUG"))
        return Result(self.params.label)

    @task
    async def sleeper(self, run):
        await asyncio.sleep(60)

    @task(params=Secs)
    async def block_loop(self, run):
        time.sleep(run.params.secs)

    @task
    def talk(self, run):
        self.log.info("token is " + os.environ["FEED_TOKEN"], quoted=os.environ["QUOTED"])
        print("env", sorted(os.environ))
        subprocess.run([sys.executable, "-c", "import os; print(os.environ['FEED_TOKEN'])"], check=True)
        raise RuntimeError("failed with " + os.environ["FEED_TOKEN"])

    @task
    async def flood(self, run):
        host = self._ctx.health.__self__
        fake = json.dumps({"type": "finished", "run_id": run.id, "status": "succeeded"}).encode()
        data = memoryview(b"x" * 5_000_000 + fake + b"\\n")
        with host._out_lock:  # As the host does for each message; otherwise a heartbeat splits the line in two.
            while data:
                data = data[os.write(host._out_fd, data):]
        raise RuntimeError("not succeeded")

    @task
    async def sick(self, run):
        self.health("source lost")

    @task
    async def well(self, run):
        self.health(None)

class Ends(Worker):
    async def serve(self):
        pass
'''
# Says it is ready and never reads or writes again.
DEAF_HOST = "import time; print('{\"type\": \"ready\", \"tasks\": []}', flush=True); time.sleep(60)"


def _gateway_config(tmp: Path, *, extra: str = "", **runner: Any) -> GatewayConfig:
    options = {"env_allowlist": ["FEED_TOKEN", "SHORT", "DEBUG", "QUOTED", "UNSET_VAR"], "stop_grace_s": 5} | runner
    return load_config_text(
        'node_id: "1"\nagent_listen: {endpoints: ["tcp://127.0.0.1:0"]}\n'
        f'database: {{path: "{(tmp / "gw.db").as_posix()}"}}\nworker_runner: {json.dumps(options)}\n{extra}'
    )


def _write_workers(tmp: Path) -> Path:
    workers = tmp / "workers"
    workers.mkdir(exist_ok=True)
    (workers / "__init__.py").touch()
    (workers / "svc.py").write_text(SVC, encoding="utf-8")
    return workers


def _seed(store: WorkerStore, worker_id: str, *, desired: str = "running", **config: Any) -> None:
    config = {"entry": "workers.svc:Svc", "params": {}, "env_passthrough": []} | config
    with store.tx() as tx:
        tx.insert(
            WorkerRow(
                worker_id=worker_id, worker_id_norm=worker_id, current_rev=1, effective_rev=1, created_us=1,
                updated_us=1, desired=desired,  # type: ignore[arg-type]
            )
        )  # fmt: skip
        tx.insert(
            WorkerRevRow(worker_id=worker_id, rev=1, config_json=json.dumps(config), actor="op", created_us=1)
        )


class Managed:
    """A manager with real processes. Its clock only moves when told to; processes run in real time."""

    def __init__(self, tmp: Path, **runner: Any) -> None:
        self.cfg = _gateway_config(tmp, **runner)
        self.clock = FakeClock(now_us=time.time_ns() // 1000)
        self.db = Database(tmp / "gw.db")
        migrate(self.db, node_id="1")
        self.alerts = AlertSink(clock=self.clock)
        self.app_redactor = SecretRedactor(["strategy-secret"])
        self.mgr = WorkerManager(
            self.cfg,
            WorkerStore(self.db),
            self.alerts,
            self.app_redactor,
            runner=resolve_worker_runner(self.cfg),
            is_trading_day=lambda _day: True,
            clock=self.clock,
            workers_dir=_write_workers(tmp),
        )
        self.mgr.heartbeat_s = 0.1
        self.state = tmp / "worker_state"

    async def boot(self, *seeds: str, **config: Any) -> WorkerView:
        for worker_id in seeds or ("w1",):
            _seed(self.mgr.store, worker_id, **config)
        self.mgr.on_gateway_startup(restore_pending=False)
        self.mgr.allow_start()
        return await self.until("RUNNING")

    async def until(self, want: str | Callable[[WorkerView], bool], worker_id: str = "w1") -> WorkerView:
        def met(view: WorkerView) -> bool:
            return view.state == want if isinstance(want, str) else want(view)

        async with asyncio.timeout(15):
            while not met(view := self.mgr.view(worker_id)):
                self.mgr.tick()
                await asyncio.sleep(0.01)
        return view

    def advance(self, seconds: float) -> WorkerView:
        self.clock.advance(seconds)
        self.mgr.tick()
        return self.mgr.view("w1")

    def request(self, task: str, worker_id: str = "w1") -> str:
        # The service compares the start limit and stamps its log lines with the real time.
        self.clock.set_now_us(time.time_ns() // 1000)
        return self.mgr.run_now(worker_id, task, actor="op").run.run_id

    async def run(self, task: str, worker_id: str = "w1") -> tuple[str, dict[str, Any]]:
        run_id = self.request(task, worker_id)
        await self.until(lambda _v: self.mgr.run_view(run_id).run.finished_us is not None, worker_id)
        run = self.mgr.run_view(run_id).run
        return run.state, json.loads(run.result_json or "{}") | {"run_id": run_id}

    async def started(self, task: str) -> str:
        run_id = self.request(task)
        await self.until(lambda _v: self.mgr.run_view(run_id).run.started_us is not None)
        return run_id

    def exits(self) -> list[tuple[str, int | None, str | None]]:
        """``(why started, exit code, reason)``, oldest first."""
        return [(p.start_reason, p.exit_code, p.exit_reason) for p in reversed(self.mgr.store.procs("w1"))]

    def codes(self) -> list[str]:
        return [a.code for a in self.alerts.recent(1000)]


@contextlib.asynccontextmanager
async def _managed(tmp: Path, **runner: Any) -> AsyncIterator[Managed]:
    gw = Managed(tmp, **runner)
    try:
        yield gw
    finally:
        await gw.mgr.stop_all()
        gw.mgr.close()
        gw.db.close()


@pytest.fixture(autouse=True)
def _service_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in (("FEED_TOKEN", SECRET), ("SHORT", "abc12"), ("DEBUG", "1"), ("QUOTED", QUOTED_SECRET)):
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("QGW_WEB_TOKEN", "web-token-that-must-not-leak-0123456789")


def _end_process(view: WorkerView) -> None:
    assert view.pid is not None
    os.kill(view.pid, signal.SIGTERM if sys.platform == "win32" else signal.SIGKILL)


def _conflict(exc: pytest.ExceptionInfo[GatewayError]) -> str:
    return str(exc.value.data["reason"])


async def test_unexpected_exits_restart_with_growing_delays_until_there_are_too_many(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        first = await gw.boot()
        _end_process(first)
        for delay in (5, 10, 20, 40):
            view = await gw.until("BACKOFF")
            assert view.restart_in_s == delay and view.proc_id is None
            assert gw.advance(delay - 1).state == "BACKOFF"
            assert gw.advance(1).state == "STARTING"
            view = await gw.until("RUNNING")
            assert view.pid != first.pid
            _end_process(view)
        view = await gw.until("FAILED")
        assert (view.reason, view.desired, view.crashes) == ("crash_loop", "running", 5)
        assert [start for start, _code, _why in gw.exits()] == ["boot"] + ["recover"] * 4
        assert gw.codes() == ["WORKER_CRASHED"] * 4 + ["WORKER_FAILED"]
        gw.advance(3600)
        assert gw.mgr.view("w1").state == "FAILED"

        # Starting by hand counts anew, and is reported as the end of the failure.
        gw.mgr.start("w1", actor="op")
        assert (await gw.until("RUNNING")).crashes == 0
        assert gw.codes()[-1] == "WORKER_RECOVERED"


async def test_leaving_with_exit_code_zero_is_unexpected_too(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        _seed(gw.mgr.store, "w1", entry="workers.svc:Ends")
        gw.mgr.on_gateway_startup(restore_pending=False)
        gw.mgr.allow_start()
        view = await gw.until("BACKOFF")
        assert (view.reason, view.detail) == ("exited", "serve returned")
        assert gw.exits() == [("boot", 0, "exited: serve returned")]


async def test_configuration_errors_fail_at_once_without_revealing_values(tmp_path: Path) -> None:
    cases = {
        "missing": ({"entry": "workers.gone:Gone"}, "cannot load workers.gone:Gone"),
        "type": ({"params": {"keep": "abc"}}, "params.keep"),
        "unset": ({"params": {"token": "${ENV:UNSET_VAR}"}}, "environment variable UNSET_VAR is not set"),
        "refused": ({"env_passthrough": ["HOME"]}, "HOME is not in worker_runner.env_allowlist"),
        "short": ({"params": {"token": "${ENV:SHORT}"}}, "environment variable SHORT must have at least 8"),
    }
    async with _managed(tmp_path) as gw:
        for name, (config, _reason) in cases.items():
            _seed(gw.mgr.store, name, **config)
        gw.mgr.on_gateway_startup(restore_pending=False)
        gw.mgr.allow_start()
        gw.mgr.tick()
        for _ in cases:  # One start per second.
            gw.clock.advance(1)
            gw.mgr.tick()
        for name, (_config, reason) in cases.items():
            view = await gw.until("FAILED", name)
            assert view.reason == "config_error" and reason in (view.detail or ""), view
            assert "abc12" not in (view.detail or "")
            assert view.desired == "running"
        assert gw.codes() == ["WORKER_FAILED"] * len(cases)


async def test_automatic_restart_keeps_the_parameters_of_the_last_start(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        view = await gw.boot()
        view = await gw.mgr.save_params("w1", base_rev=1, params={"label": "v2"}, env_passthrough=[], actor="op")
        assert (view.current_rev, view.effective_rev, view.unapplied_changes) == (2, 1, True)
        with pytest.raises(GatewayError) as stale:
            await gw.mgr.save_params("w1", base_rev=1, params={"label": "v3"}, env_passthrough=[], actor="op")
        assert _conflict(stale) == "stale_rev"
        with pytest.raises(GatewayError) as bad:
            await gw.mgr.save_params("w1", base_rev=2, params={"keep": "abc"}, env_passthrough=[], actor="op")
        assert bad.value.data["field"] == "params.keep"

        _end_process(gw.mgr.view("w1"))
        await gw.until("BACKOFF")
        gw.advance(5)
        await gw.until("RUNNING")
        assert (await gw.run("quick"))[1]["summary"] == "v1"
        gw.mgr.restart("w1", expected_proc_id=gw.mgr.view("w1").proc_id, actor="op")
        view = await gw.until("RUNNING")
        assert (await gw.run("quick"))[1]["summary"] == "v2" and not view.unapplied_changes


async def test_unresponsive_service(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_manager, "LOOP_BLOCKED_S", 0.3)
    settings = {"params": {"secs": 1.0}, "timeout_s": 86400}
    async with _managed(tmp_path) as gw:
        pid = (await gw.boot()).pid
        [task] = [t for t in gw.mgr.view("w1").tasks if t.task == "block_loop"]
        await gw.mgr.save_task("w1", "block_loop", base_version=task.version, settings=settings, actor="op")
        # The loop is busy for a while and comes back.
        run_id = await gw.started("block_loop")
        assert (await gw.until("UNHEALTHY")).reason == "loop_blocked"
        assert (await gw.until("RUNNING")).pid == pid
        assert gw.mgr.run_view(run_id).run.state == "SUCCEEDED" and gw.codes() == []

        # Its own complaint never restarts it, however long it lasts.
        await gw.run("sick")
        view = await gw.until("UNHEALTHY")
        assert (view.reason, view.detail) == ("self_reported", "source lost")
        gw.advance(61)
        await gw.until(lambda v: v.reason == "self_reported")
        gw.advance(3600)
        await gw.until(lambda v: v.reason == "self_reported")
        assert gw.codes() == ["WORKER_UNHEALTHY"]
        assert gw.mgr.view("w1").pid == pid

    settings["params"] = {"secs": 60.0}
    for limit, restarts in ((300, True), (0, False)):
        path = tmp_path / str(limit)
        path.mkdir()
        async with _managed(path, unresponsive_restart_s=limit) as gw:
            pid = (await gw.boot()).pid
            await gw.mgr.save_task("w1", "block_loop", base_version=1, settings=settings, actor="op")
            await gw.started("block_loop")
            await gw.until("UNHEALTHY")
            gw.advance(299)
            assert gw.mgr.view("w1").pid == pid and gw.codes() == ["WORKER_UNHEALTHY"]
            view = gw.advance(2)
            if not restarts:
                assert (view.state, view.pid) == ("UNHEALTHY", pid)
                continue
            # While the old process is being ended no other can start.
            assert view.state == "STOPPING"
            with pytest.raises(GatewayError) as busy:
                gw.mgr.start("w1", actor="op")
            assert _conflict(busy) == "already_active"
            await gw.until("BACKOFF")
            gw.advance(5)
            assert (await gw.until("RUNNING")).pid != pid
            assert gw.exits()[0][2] == "unresponsive"
            assert gw.codes() == ["WORKER_UNHEALTHY", "WORKER_CRASHED", "WORKER_RECOVERED"]


async def test_start_timeout_and_a_full_stderr_file_restart_the_service(tmp_path: Path) -> None:
    async with _managed(tmp_path, stderr_max_mb=1) as gw:
        await gw.boot()
        [stderr] = (tmp_path / "worker_logs" / "w1").glob("stderr-*.log")
        with stderr.open("ab") as f:
            f.write(b"x" * 1_100_000)
        gw.advance(61)
        await gw.until("BACKOFF")
        gw.mgr._argv = lambda *_a: [sys.executable, "-c", "import time; time.sleep(60)"]  # type: ignore[method-assign]
        gw.advance(5)
        await gw.until(lambda v: v.pid is not None)
        assert gw.advance(59).state == "STARTING"
        assert gw.advance(1).state == "STOPPING"
        await gw.until("BACKOFF")
        assert [why for _start, _code, why in gw.exits()] == ["stderr_flood", "start_timeout"]


async def test_stopping_and_starting_by_the_user(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        view = await gw.boot(params={"ticker": TICKER})
        first = view.proc_id
        tick = gw.state / "w1" / "tick"
        _until(tick.exists)
        await gw.started("sleeper")
        gw.advance(1)
        gw.mgr.restart("w1", expected_proc_id=first, actor="op")
        with pytest.raises(GatewayError) as busy:
            gw.mgr.start("w1", actor="op")
        assert _conflict(busy) == "already_active"
        second = (await gw.until("RUNNING")).proc_id
        for call in (gw.mgr.stop, gw.mgr.restart, gw.mgr.kill):
            with pytest.raises(GatewayError) as stale:
                call("w1", expected_proc_id=first, actor="op")
            assert _conflict(stale) == "stale_proc"

        # A restart that becomes a stop starts nothing.
        gw.mgr.restart("w1", expected_proc_id=second, actor="op")
        gw.mgr.stop("w1", expected_proc_id=second, actor="op")
        view = await gw.until("STOPPED")
        assert view.desired == "stopped" and not view.archived
        gw.advance(120)
        assert gw.mgr.view("w1").state == "STOPPED"
        with pytest.raises(GatewayError) as idle:
            gw.mgr.restart("w1", expected_proc_id=None, actor="op")
        assert _conflict(idle) == "not_running"
        assert gw.exits() == [("boot", 0, "user_restart"), ("user", 0, "user_restart")]
        [run] = gw.mgr.store.runs("w1")
        assert (run.state, run.reason) == ("INTERRUPTED", "service_restarted")
        _assert_ticker_dead(tick)

        # Waiting to be restarted: stop cancels it, start does it right away.
        for ending in ("stop", "start"):
            gw.mgr.start("w1", actor="op")
            _end_process(await gw.until("RUNNING"))
            await gw.until("BACKOFF")
            if ending == "stop":
                gw.mgr.stop("w1", expected_proc_id=None, actor="op")
                assert gw.advance(60).state == "STOPPED"
            else:
                gw.mgr.start("w1", actor="op")
                await gw.until("RUNNING")
        assert gw.advance(60).crashes == 0
        assert gw.codes() == ["WORKER_CRASHED"] * 2


async def test_service_that_reads_nothing_is_killed_after_the_grace_period(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        gw.mgr._argv = lambda *_a: [sys.executable, "-c", DEAF_HOST]  # type: ignore[method-assign]
        await gw.boot()
        proc = gw.mgr._services["w1"].proc
        assert proc is not None and proc.link is not None
        for _ in range(100):
            proc.link.send(b"x" * 100_000 + b"\n")
        assert proc.link.send(b"\n") is False
        gw.mgr.stop("w1", expected_proc_id=proc.proc_id, actor="op")
        assert gw.advance(4).state == "STOPPING"
        t0 = time.monotonic()
        gw.advance(1)
        await gw.until("STOPPED")
        assert time.monotonic() - t0 < 3

        # Or at once if the user does not want to wait.
        gw.mgr.start("w1", actor="op")
        view = await gw.until("RUNNING")
        with pytest.raises(GatewayError) as early:
            gw.mgr.kill("w1", expected_proc_id=view.proc_id, actor="op")
        assert _conflict(early) == "not_stopping"
        gw.mgr.stop("w1", expected_proc_id=view.proc_id, actor="op")
        gw.mgr.kill("w1", expected_proc_id=view.proc_id, actor="op")
        await gw.until("STOPPED")


async def test_oversized_message_is_dropped_whole_and_reading_goes_on(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        await gw.boot()
        state, result = await gw.run("flood")
        assert (state, result["error"]) == ("FAILED", "RuntimeError: not succeeded")
        assert gw.mgr.view("w1").bad_messages == 1
        gw.advance(40)
        assert (await gw.until("RUNNING")).state == "RUNNING"  # Heartbeats still arrive.
        assert (await gw.run("quick"))[0] == "SUCCEEDED"


async def test_creating_a_service_and_validation_that_hangs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with _managed(tmp_path) as gw:
        await gw.boot()
        params = {"token": "${ENV:FEED_TOKEN}"}
        view = await gw.mgr.create("New.1", entry="workers.svc:Svc", params=params, actor="op")
        assert (view.state, view.desired, view.tasks[0].enabled) == ("STOPPED", "stopped", False)
        assert view.tasks[0].settings["triggers"][0]["times"] == ["09:00"]
        for worker_id, entry, more, reason in (
            ("new.1.", "workers.svc:Svc", {}, "exists"),
            ("../x", "workers.svc:Svc", {}, "worker_id"),
            ("con", "workers.svc:Svc", {}, "worker_id"),
            ("n" * 62, "workers.svc:Svc", {}, "worker_id"),
            ("n", "os:system", {}, "entry"),
            ("n", "workers.svc:Nope", {}, "entry"),
            ("n", "workers.svc:Svc", {"env_passthrough": ["QGW_WEB_TOKEN"]}, "env_passthrough"),
            ("n", "workers.svc:Svc", {"params": {"gateway_access": {"accounts": ["no"]}}},
             "params.gateway_access.accounts"),
        ):  # fmt: skip
            with pytest.raises(GatewayError) as bad:
                await gw.mgr.create(worker_id, entry=entry, actor="op", **({"params": {}} | more))
            assert reason in bad.value.data.values(), (worker_id, entry, bad.value)
        assert len(gw.mgr.views()) == 2

        monkeypatch.setattr(worker_manager, "TOOL_TIMEOUT_S", 1.5)
        tick = tmp_path / "hang-tick"
        (tmp_path / "workers" / "svc.py").write_text(
            "import subprocess, sys, time\n"
            f"subprocess.Popen([sys.executable, '-c', {TICKER!r}, {str(tick)!r}])\ntime.sleep(60)\n",
            encoding="utf-8",
        )
        checks = [
            asyncio.create_task(
                gw.mgr.save_params("w1", base_rev=1, params={"keep": i}, env_passthrough=[], actor="op")
            )
            for i in range(4)
        ]
        await gw.until(lambda _v: tick.exists())
        view = gw.mgr.view("w1")
        gw.mgr.stop("w1", expected_proc_id=view.proc_id, actor="op")
        await gw.until("STOPPED")
        assert not any(check.done() for check in checks)
        for outcome in await asyncio.gather(*checks, return_exceptions=True):
            assert isinstance(outcome, GatewayError) and outcome.data["reason"] == "check_timeout"
        _assert_ticker_dead(tick)
        assert gw.mgr.view("w1").current_rev == 1


async def test_logs_hide_secrets_without_touching_ordinary_values_or_the_gateway_redactor(tmp_path: Path) -> None:
    async with _managed(tmp_path) as gw:
        await gw.boot("w1", "w2", env_passthrough=["FEED_TOKEN", "DEBUG", "QUOTED"])
        # What a service writes past its host, for example from a child process, is only hidden when read.
        (state, talk), (_ok, quick) = await asyncio.gather(gw.run("talk"), gw.run("quick"))
        assert state == "FAILED" and talk["error"] == "RuntimeError: failed with ***"
        log_dir = tmp_path / "worker_logs" / "w1"
        [segment] = log_dir.glob("app-*.jsonl")
        leaked = {"ts_us": gw.clock.now_us(), "level": "ERROR", "msg": QUOTED_SECRET, "n": 1, "run_id": "other"}
        with segment.open("a", encoding="utf-8") as f:
            f.write(json.dumps(leaked | {"theirs": "strategy-secret"}) + "\n")

        page = (await gw.mgr.logs.read_logs("w1", limit=500)).to_dict()
        assert all("level" in item for item in page["items"])
        text = json.dumps(page) + json.dumps((await gw.mgr.logs.read_logs("w1", stream="stderr")).to_dict())
        for hidden in (SECRET, json.dumps(QUOTED_SECRET)[1:-1], "strategy-secret", "QGW_WEB_TOKEN"):
            assert hidden not in text
        assert page["items"][-1]["msg"] == "***" and page["items"][-1]["n"] == 1
        [one] = [item for item in page["items"] if item["msg"] == "one"]
        assert (one["n"], one["debug"]) == (1, "1")
        assert gw.app_redactor.redact_text(f"1 {SECRET}") == f"1 {SECRET}"
        assert SECRET not in json.dumps([[a.msg, a.data] for a in gw.alerts.recent()])

        errors = await gw.mgr.logs.read_logs("w1", level="ERROR", day=gw.clock.trading_day())
        assert {item["level"] for item in errors.items} == {"ERROR"}
        mine = await gw.mgr.logs.read_run_logs("w1", talk["run_id"])
        assert {item["run_id"] for item in mine["items"]} == {talk["run_id"]} and not mine["pruned"]
        assert any(item["ev"] == "run_finished" for item in mine["items"])

        # Following a run ends by itself, and the limits are its own.
        events = [name async for name, _data in gw.mgr.logs.follow_run("w1", quick["run_id"], cursor="1:0",
                                                                       poll_interval_s=0.05)]  # fmt: skip
        assert events[-1] == "end" and "log" in events
        streams = [gw.mgr.logs.open_log_stream(w) for w in ("w1", "w1", "w2", "w2")]
        with pytest.raises(GatewayError) as full:
            gw.mgr.logs.open_log_stream("w2")
        assert full.value.data["limit"] == 4
        for stream in streams:
            stream.release()  # type: ignore[attr-defined]

        # Windows does not allow renaming a file the service still has open.
        gw.mgr.stop("w1", expected_proc_id=gw.mgr.view("w1").proc_id, actor="op")
        await gw.until("STOPPED")
        segment.rename(log_dir / "gone")
        (log_dir / "app-00000009.jsonl").write_text(
            json.dumps({"ts_us": gw.clock.now_us() + 3_600_000_000, "level": "INFO", "msg": "later"}) + "\n"
        )
        gone = await gw.mgr.logs.read_run_logs("w1", talk["run_id"])
        assert gone["items"] == [] and gone["pruned"]
        with pytest.raises(GatewayError):
            await gw.mgr.logs.read_logs("../w1")


# ---------------------------------------------------------------------- Inside the gateway


@contextlib.asynccontextmanager
async def _gateway(tmp: Path, *, seed: bool = True, **runner: Any) -> AsyncIterator[GatewayService]:
    cfg = _gateway_config(tmp, **runner)
    if seed:
        db = Database(tmp / "gw.db")
        migrate(db, node_id="1")
        _seed(WorkerStore(db), "w1")
        db.close()
    svc = await GatewayService.start(cfg)
    svc.workers.workers_dir = _write_workers(tmp)
    try:
        svc.workers.allow_start()
        async with asyncio.timeout(15):
            while svc.workers.view("w1").state != "RUNNING":
                await asyncio.sleep(0.02)
        yield svc
    finally:
        await svc.stop()


async def test_killing_a_worker_at_shutdown_still_counts_as_a_clean_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _gateway(tmp_path, stop_grace_s=1) as svc:
        ready = svc._safe_to_shutdown_dict()
        assert (ready["safe"], ready["blockers"]) == (True, [])
        assert ready["notices"][0]["code"] == "background_workers_running"
        assert ready["notices"][0]["data"] == {"workers": ["w1"]}
        summary = svc._app._build_daily_selfcheck_summary()
        assert (summary["workers_expected"], summary["workers_running"]) == (1, 1)

        run_id = svc.workers.run_now("w1", "block_loop", actor="op").run.run_id
        while svc.workers.run_view(run_id).run.started_us is None:
            await asyncio.sleep(0.02)
        stop_strategies = svc._app.spm.stop_all

        async def slow_strategies() -> Any:
            await asyncio.sleep(1.5)
            return await stop_strategies()

        monkeypatch.setattr(svc._app.spm, "stop_all", slow_strategies)
        t0 = time.monotonic()
        report = await svc.stop()
        assert report.ok and time.monotonic() - t0 < 3  # Side by side, not one after the other.
        assert await svc.stop() is report
        assert svc.workers.view("w1").proc_id is None
    db = sqlite3.connect(tmp_path / "gw.db")
    try:
        assert db.execute("SELECT value FROM meta WHERE key = 'spm_clean_stop_us'").fetchone() is not None
        assert db.execute("SELECT exit_reason, exit_code FROM worker_procs").fetchall()[0][0] == "gateway_stop"
        assert db.execute("SELECT state, reason FROM worker_runs").fetchall() == [("INTERRUPTED", "gateway_stopped")]
        assert db.execute("SELECT desired FROM workers").fetchone()[0] == "running"
    finally:
        db.close()


def test_restore_lock_is_released_without_an_event_loop(tmp_path: Path) -> None:
    cfg = _gateway_config(tmp_path)
    db = Database(tmp_path / "gw.db")
    migrate(db, node_id="1")
    _seed(WorkerStore(db), "w1")
    with WorkerStore(db).tx() as tx:
        tx.insert(
            WorkerTaskRow(
                worker_id="w1", task="quick", enabled=True, actor="op", updated_us=1, cursors_json="[1]",
                config_json=json.dumps({"triggers": [{"kind": "times", "times": ["09:00"], "days": "trading"}]}),
            )
        )  # fmt: skip
    db.conn.execute("INSERT INTO meta(key, value) VALUES('restore_pending', 'b-1')")
    db.close()
    app = GatewayApp(cfg)
    try:
        assert app._is_calendar_enforced()
        with pytest.raises(GatewayError) as locked:
            app.workers.start("w1", actor="op")
        assert _conflict(locked) == "restore_pending"
        app._on_restore_unlocked()
        [cursor] = json.loads(app.workers.store.tasks("w1")[0].cursors_json)
        assert abs(cursor - app.clock.now_us()) < 60_000_000
        assert app.workers._writable(app.clock.mono())
    finally:
        asyncio.run(app.stop())


async def test_failed_gateway_start_leaves_nothing_behind(tmp_path: Path) -> None:
    async with _gateway(tmp_path) as svc:
        port = svc._app.bound_addresses[0].rsplit(":", 1)[1]
        other = tmp_path / "other"
        other.mkdir()
        cfg = _gateway_config(other)
        listen = msgspec.structs.replace(cfg.agent_listen, endpoints=[f"tcp://127.0.0.1:{port}"])
        before = set(threading.enumerate())
        with pytest.raises(OSError):
            await GatewayService.start(msgspec.structs.replace(cfg, agent_listen=listen))
        assert not [t.name for t in set(threading.enumerate()) - before if t.name.startswith("qgw-worker")]


def _until_row(path: Path, sql: str, timeout: float = 20) -> list[Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with contextlib.suppress(sqlite3.Error), contextlib.closing(sqlite3.connect(path)) as db:
            rows = db.execute(sql).fetchall()
            if rows:
                return rows
        time.sleep(0.05)
    raise AssertionError(f"no row for {sql}")


def test_both_entry_points_run_workers_and_recover_from_being_killed(tmp_path: Path) -> None:
    _write_workers(tmp_path)
    db_path = tmp_path / "gw.db"
    db = Database(db_path)
    migrate(db, node_id="1")
    _seed(WorkerStore(db), "w1", params={"ticker": TICKER})
    _seed(WorkerStore(db), "gone", entry="workers.gone:Gone")
    db.close()
    (tmp_path / "gw.yaml").write_text(
        'node_id: "1"\nagent_listen: {endpoints: ["tcp://127.0.0.1:0"]}\n'
        f'database: {{path: "{db_path.as_posix()}"}}\nworker_runner: {{stop_grace_s: 3}}\n',
        encoding="utf-8",
    )
    tick = tmp_path / "worker_state" / "w1" / "tick"
    web_port = ["--port", "0"]
    running = "SELECT proc_id FROM worker_procs WHERE worker_id = 'w1' AND ready_us IS NOT NULL AND exited_us IS NULL"
    failed = "SELECT exit_reason FROM worker_procs WHERE worker_id = 'gone' AND exit_code = 2 AND started_us > {}"
    seen: list[str] = []
    for module, args in (("qmt_gateway", []), ("qmt_gateway.web", web_port)):
        began = time.time_ns() // 1000
        gateway = subprocess.Popen(
            [sys.executable, "-m", module, "-c", str(tmp_path / "gw.yaml"), *args], cwd=tmp_path,
            env=dict(os.environ) | {"PYTHONPATH": str(REPO_ROOT / "src")}, stderr=subprocess.DEVNULL,
        )  # fmt: skip
        try:
            _until_row(db_path, failed.format(began))
            _until(lambda: _until_row(db_path, running)[0][0] not in seen, 20)
            seen.append(_until_row(db_path, running)[0][0])
            _until(tick.exists)
        finally:
            if module == "qmt_gateway" or sys.platform == "win32":
                gateway.kill()
            else:
                gateway.terminate()
            gateway.wait(15)
        _assert_ticker_dead(tick)
    rows = dict(_until_row(db_path, "SELECT proc_id, exit_reason FROM worker_procs WHERE worker_id = 'w1'"))
    assert rows[seen[0]] == "gateway_crashed"
    if sys.platform != "win32":
        assert rows[seen[1]] == "gateway_stop"
        assert _until_row(db_path, "SELECT value FROM meta WHERE key = 'spm_clean_stop_us'")


CONNECTED = '''
import hashlib, hmac, os, subprocess, sys
from qgw_worker.api import GatewayAccess, Params, Result, Worker, task

class ReaderParams(Params):
    gateway_access: GatewayAccess | None = None

class Reader(Worker):
    Params = ReaderParams

    async def setup(self):
        self.log.info("accounts", types=[a.account_type for a in await self.gateway.get_account_status()])

    @task
    async def leak(self, run):
        login = self._ctx.gateway
        assert login.secret not in repr(login)
        child = "import os; print(sorted(os.environ.items()))"
        seen = subprocess.run([sys.executable, "-c", child], capture_output=True, text=True, check=True).stdout
        assert login.secret not in seen and login.secret not in repr(os.environ)
        print("secret", login.secret, hashlib.sha256(login.secret.encode()).hexdigest())
        print("key", hmac.new(login.secret.encode(), b"qgw-nb/1 key", "sha256").hexdigest())
        self.log.warning("again", secret=login.secret)
        return Result("sent " + login.secret)
'''


async def test_service_connects_over_loopback_and_again_after_a_crash(tmp_path: Path) -> None:
    accounts = (
        f"agents: {{ag: {{provider: htsc, auth_token: {'Ag3nt_token-' * 4}}}}}\n"
        "accounts: {a: {agent_id: ag, broker_account_id: '1', account_type: STOCK}}\n"
        "northbound: {listeners: [{url: 'tcp://127.0.0.1:0'}]}\n"
    )
    cfg = _gateway_config(tmp_path, extra=accounts, backoff_s=[1])
    svc = await GatewayService.start(cfg)
    svc.workers.workers_dir = _write_workers(tmp_path)
    (tmp_path / "workers" / "nb.py").write_text(CONNECTED, encoding="utf-8")
    nb = await start_northbound(svc, cfg)
    try:
        assert nb is not None
        url = nb.bound_addresses[0]
        svc.spm.bind_nb_url_provider(lambda: url)
        access = {"gateway_access": {"accounts": ["a"]}}
        await svc.workers.create("reader", entry="workers.nb:Reader", params=access, actor="op")
        svc.workers.start("reader", actor="op")
        sessions: list[str] = []
        for _ in range(2):
            async with asyncio.timeout(20):
                while (view := svc.workers.view("reader")).state != "RUNNING":
                    assert view.state != "FAILED", view
                    await asyncio.sleep(0.02)
            session = nb.hub.active["wk_reader"]
            secret = svc.worker_identities._logins["wk_reader"].secret
            run_id = svc.workers.run_now("reader", "leak", actor="op").run.run_id
            async with asyncio.timeout(20):
                while (run := svc.workers.run_view(run_id).run).finished_us is None:
                    await asyncio.sleep(0.02)
            assert run.state == "SUCCEEDED" and json.loads(run.result_json or "")["summary"] == "sent ***"
            files = [f for f in (tmp_path / "worker_logs").rglob("*") if f.is_file()]
            written = "".join(f.read_text(encoding="utf-8") for f in files)
            assert f"secret *** {hashlib.sha256(secret.encode()).hexdigest()}" in written and "key ***" in written
            for form in (secret, *derived_key_forms(secret)):
                assert form not in written
            async with asyncio.timeout(10):
                while (view := svc.workers.view("reader")).rss_bytes is None:
                    await asyncio.sleep(0.02)
            shown = view.to_dict()
            assert shown["gateway_access"] == {"accounts": ("a",), "allow_download": False}
            assert shown["rss_bytes"] > 1_000_000
            sessions.append(session.session_id)
            _end_process(view)
            async with asyncio.timeout(10):
                while (gone := svc.workers.view("reader")).state == "RUNNING":
                    await asyncio.sleep(0.02)
            assert gone.rss_bytes is None
            assert "wk_reader" not in nb.hub.active
        assert sessions[0] != sessions[1]
        codes = {a.code for a in svc._app.alerts.recent(100)}
        assert "WORKER_CRASHED" in codes and not {c for c in codes if c.startswith("STRATEGY_")}
        page = (await svc.workers.logs.read_logs("reader", limit=500)).to_dict()
        assert [item["types"] for item in page["items"] if item["msg"] == "accounts"] == [["STOCK"], ["STOCK"]]
    finally:
        if nb is not None:
            await nb.stop()
        await svc.stop()


# ---------------------------------------------------------------------- End-of-day reconciliation


async def test_reconciliation_starts_tasks_only_if_an_account_was_reconciled_on_a_trading_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The backup and the profit statistics run after every reconciliation, as before."""
    accounts = (
        f"agents: {{ag: {{provider: htsc, auth_token: {'Ag3nt_token-' * 4}}}}}\n"
        "accounts:\n"
        "  a: {agent_id: ag, broker_account_id: '1', account_type: STOCK}\n"
        "  b: {agent_id: ag, broker_account_id: '2', account_type: STOCK}\n"
        "calendar: {open_days: ['20261202']}\n"
    )
    offline, stale, ok = AccountReadiness.OFFLINE, "STALE", "OK"
    for i, (day, outcome, told) in enumerate(
        (
            (2, {"a": offline, "b": offline}, None),
            (2, {"a": stale, "b": RuntimeError("lost")}, None),
            (2, {"a": ok, "b": ok}, []),
            (2, {"a": ok, "b": stale}, ["b"]),
            (2, {"a": RuntimeError("lost"), "b": ok}, ["a"]),
            (2, {"a": offline, "b": ok}, ["a"]),
            (3, {"a": ok, "b": ok}, None),  # the calendar does not know this Thursday
        )
    ):
        path = tmp_path / str(i)
        path.mkdir()
        clock = FakeClock()
        clock.set_dt(datetime.datetime(2026, 12, day, 15, 42))
        app = GatewayApp(_gateway_config(path, extra=accounts), clock=clock)
        try:
            _seed_eod_task(app)
            after: list[str] = []
            monkeypatch.setattr(app, "trigger_eod_backup", lambda: after.append("backup"))  # noqa: B023
            monkeypatch.setattr(app.pnl, "on_eod", lambda: after.append("pnl"))  # noqa: B023

            def state(account_id: str) -> AccountReadiness:
                return offline if outcome[account_id] is offline else AccountReadiness.READY  # noqa: B023

            async def reconcile(acct: Any, trigger: str, **_kw: Any) -> ReconResult:
                result = outcome[acct.account_id]  # noqa: B023
                if isinstance(result, Exception):
                    raise result
                return ReconResult(acct.account_id, trigger, 1, 0, 0, 0, 0, str(result))

            monkeypatch.setattr(app.agents, "account_state", state)
            monkeypatch.setattr(app.reconciler, "reconcile", reconcile)
            for _ in range(2):
                await app.reconciler.run_eod()
                clock.advance(2)
                app.workers.tick()
            runs = app.workers.store.runs("w1")
            assert [(r.source, r.state) for r in runs] == ([] if told is None else [("EVENT", "QUEUED")]), outcome
            if told:
                assert json.loads(runs[0].result_json or "") == {"failed_accounts": told}
            assert after == ["pnl", "backup"] * 2, outcome
        finally:
            await app.stop()


async def test_gateway_started_after_the_reconciliation_time_starts_nothing_that_day(tmp_path: Path) -> None:
    clock = FakeClock()
    clock.set_dt(datetime.datetime(2026, 12, 2, 16, 0))
    app = GatewayApp(_gateway_config(tmp_path, extra="calendar: {open_days: ['20261202']}\n"), clock=clock)
    try:
        _seed_eod_task(app)
        for _ in range(5):
            app.reconciler.tick()
            await asyncio.sleep(0)
            clock.advance(2)
            app.workers.tick()
        assert app.workers.store.runs("w1") == []
        assert "EOD_WINDOW_PASSED_ON_BOOT" in [a.code for a in app.alerts.recent(20)]
    finally:
        await app.stop()


def _seed_eod_task(app: GatewayApp) -> None:
    _seed(app.workers.store, "w1")
    with app.workers.store.tx() as tx:
        tx.insert(
            WorkerTaskRow(
                worker_id="w1", task="quick", enabled=True, actor="op", updated_us=1, cursors_json="[1]",
                config_json=json.dumps({"triggers": [{"kind": "eod"}]}),
            )
        )  # fmt: skip
    app.workers.on_gateway_startup(restore_pending=False)
