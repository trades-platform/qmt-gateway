"""Web API of the background workers: guards, real service lifecycle, history paging, logs and audit."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
import json
from pathlib import Path
import re
import time
from typing import Any
import uuid

import pytest

pytest.importorskip("fastapi")
import httpx  # noqa: E402

from qmt_gateway.config import load_config_text  # noqa: E402
from qmt_gateway.core.worker_store import WorkerRunRow  # noqa: E402
from qmt_gateway.service import GatewayService  # noqa: E402
from qmt_gateway.web.api_workers import build_workers_router  # noqa: E402
from qmt_gateway.web.app import create_app  # noqa: E402
from qmt_gateway.web.server import serve_web  # noqa: E402

from tests.web.conftest import WEB_TOKEN, web_headers  # noqa: E402

FEED_SECRET = "feed-secret-0123456789"
API = "/api/v1/workers"

DEMO = '''
from pathlib import Path

from qgw_worker.api import Params, SecretRef, Worker, every, task, times


class DemoParams(Params):
    token: SecretRef | None = None
    note: str = ""


class Demo(Worker):
    """Demo service"""

    Params = DemoParams

    @task(title="Count", triggers=[times("15:10")])
    def count(self, run):
        with open(self.state_dir / "count", "a") as f:
            f.write("x")
        print("counted with", self.params.note, self.params.token)

    @task(triggers=[every(300)])
    async def other(self, run):
        print("other line")
'''


def _cfg(tmp: Path) -> Any:
    return load_config_text(
        f'node_id: "1"\ndatabase: {{path: "{(tmp / "gw.db").as_posix()}"}}\n'
        'agent_listen: {endpoints: ["tcp://127.0.0.1:0"]}\n'
        f'logging: {{strategy_log_root: "{(tmp / "strategy_logs").as_posix()}"}}\n'
        "worker_runner: {env_allowlist: [FEED_TOKEN]}\n"
    )


class Env:
    def __init__(self, svc: GatewayService, client: httpx.AsyncClient, tmp: Path) -> None:
        self.svc, self.client, self.tmp = svc, client, tmp

    async def send(self, method: str, path: str, body: Any = None, *, status: int = 200) -> Any:
        resp = await self.client.request(method, path, headers=web_headers(), json=body)
        assert resp.status_code == status, (method, path, resp.status_code, resp.text)
        return resp.json()

    async def create(self, worker_id: str = "w1", **body: Any) -> Any:
        return await self.send("POST", API, {"worker_id": worker_id, "entry": "workers.demo:Demo", **body})

    async def until(self, path: str, met: Callable[[Any], bool]) -> Any:
        async with asyncio.timeout(20):
            while not met(body := await self.send("GET", path)):
                await asyncio.sleep(0.05)
        return body

    def audit(self) -> list[tuple[str, str, str]]:
        rows = self.svc._app.db.conn.execute(
            "SELECT action, target, COALESCE(detail_json, '') FROM audit_log WHERE action LIKE 'WORKER%' ORDER BY rowid"
        )
        return [tuple(r) for r in rows]


@asynccontextmanager
async def _gateway(tmp: Path) -> AsyncIterator[Env]:
    workers = tmp / "workers"
    workers.mkdir(exist_ok=True)
    (workers / "__init__.py").touch()
    (workers / "demo.py").write_text(DEMO, encoding="utf-8")
    svc = await GatewayService.start(_cfg(tmp))
    svc.workers.workers_dir = workers
    try:
        app = create_app(svc, token=WEB_TOKEN)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            yield Env(svc, client, tmp)
    finally:
        await svc.stop()


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[Env]:
    async with _gateway(tmp_path) as e:
        yield e


async def test_every_route_needs_the_token_and_commands_never_start_a_process(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    routes = [(m, r.path) for r in build_workers_router(env.svc).routes for m in r.methods]  # type: ignore[attr-defined]
    assert ("GET", f"{API}/{{worker_id}}/logs/stream") in routes
    for method, path in routes:
        resp = await env.client.request(method, re.sub(r"\{\w+\}", "x", path), json={})
        assert resp.status_code == 401, (method, path)

    started: list[Any] = []
    monkeypatch.setattr(env.svc.workers, "_run_tool", lambda *a: started.append(a))
    good = {"worker_id": "w1", "entry": "workers.demo:Demo"}
    for extra in ({"command": "id"}, {"argv": ["id"]}, {"python": "/bin/sh"}, {"cwd": "/"}, {"log_dir": "/tmp"}):
        await env.send("POST", API, good | extra, status=422)
    for entry in ("os:system", "workers.demo", "workers.demo:Demo; id", "workers.../x:Y", "strategies.grid:Grid"):
        await env.send("POST", API, good | {"entry": entry}, status=422)
    for worker_id in ("../w1", "w/1", "", "con"):
        await env.send("POST", API, good | {"worker_id": worker_id}, status=422)
    cross = await env.client.post(API, headers=web_headers(extra={"Origin": "https://evil.example"}), json=good)
    plain = await env.client.post(API, headers=web_headers(extra={"Content-Type": "text/plain"}), content="{}")
    assert (cross.status_code, plain.status_code) == (403, 415)
    assert started == [] and (await env.send("GET", API))["items"] == []


async def test_service_lifecycle_and_run_request_survives_a_new_gateway(tmp_path: Path) -> None:
    async with _gateway(tmp_path) as env:
        entries = await env.send("GET", "/api/v1/worker-entries")
        assert list(entries["entries"]) == ["workers.demo:Demo"] and entries["env_allowlist"] == ["FEED_TOKEN"]
        made = await env.create(params={"note": "$(id); rm -rf /"}, request_id="c1")
        assert (made["state"], [(t["task"], t["enabled"]) for t in made["tasks"]]) == (
            "STOPPED", [("count", False), ("other", False)],
        )  # fmt: skip
        assert made["tasks"][0]["settings"]["triggers"][0]["times"] == ["15:10"]
        assert (await env.create(params={"note": "$(id); rm -rf /"}, request_id="c1")) == made
        await env.send("POST", f"{API}/w1/start", {})
        up = await env.until(f"{API}/w1", lambda w: w["state"] == "RUNNING")
        run = await env.send("POST", f"{API}/w1/tasks/count/run", {"request_id": "r1"})
        assert (await env.send("POST", f"{API}/w1/tasks/count/run", {"request_id": "r1"}))["run_id"] == run["run_id"]
        await env.until(f"{API}/w1/runs", lambda p: p["items"][0]["state"] == "SUCCEEDED")
        await env.send("POST", f"{API}/w1/archive", {}, status=409)

        stale = await env.send("POST", f"{API}/w1/stop", {"expected_proc_id": "old"}, status=409)
        assert stale["error"]["data"] == {"reason": "stale_proc", "proc_id": up["proc_id"]}
        await env.send("POST", f"{API}/w1/stop", {}, status=422)
        assert (await env.send("GET", f"{API}/w1"))["state"] == "RUNNING"

    async with _gateway(tmp_path) as env:
        env.svc.workers.allow_start()
        up = await env.until(f"{API}/w1", lambda w: w["state"] == "RUNNING")
        again = await env.send("POST", f"{API}/w1/tasks/count/run", {"request_id": "r1"})
        assert (again["run_id"], again["state"]) == (run["run_id"], "SUCCEEDED")
        reused = await env.send("POST", f"{API}/w1/tasks/other/run", {"request_id": "r1"}, status=409)
        assert reused["error"]["data"]["reason"] == "request_id_reused"
        assert (tmp_path / "worker_state" / "w1" / "count").read_text() == "x"

        await env.send("POST", f"{API}/w1/stop", {"expected_proc_id": up["proc_id"]})
        await env.until(f"{API}/w1", lambda w: w["state"] == "STOPPED")
        assert (await env.send("POST", f"{API}/w1/archive", {}))["archived"] is True
        refused = await env.send("POST", f"{API}/w1/start", {}, status=409)
        assert refused["error"]["data"]["reason"] == "archived"

        logs = await env.send("GET", f"{API}/w1/logs?run_id={run['run_id']}")
        assert "counted with $(id); rm -rf / None" in [i["msg"] for i in logs["items"]] and not logs["pruned"]
        assert {i["run_id"] for i in logs["items"]} == {run["run_id"]}
        procs = await env.send("GET", f"{API}/w1/procs?limit=1")
        older = await env.send("GET", f"{API}/w1/procs?limit=1&before={procs['next_before']}")
        assert [p["start_reason"] for p in procs["items"] + older["items"]] == ["boot", "user"]
        assert older["next_before"] is None


async def test_stale_versions_are_refused_and_changes_are_audited_without_secrets(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FEED_TOKEN", FEED_SECRET)
    leaked = await env.send(
        "POST", API, {"worker_id": "w1", "entry": "workers.demo:Demo", "params": {"token": FEED_SECRET}}, status=422
    )
    assert leaked["error"]["data"]["field"] == "params.token" and FEED_SECRET not in json.dumps(leaked)
    task = (await env.create(params={"token": "${ENV:FEED_TOKEN}"}))["tasks"][0]

    edit = {"base_version": 1, "enabled": True, "settings": task["settings"]}
    edit["settings"]["triggers"] = [{"kind": "times", "times": ["15:20"], "days": "all"}]
    saved = await env.send("PUT", f"{API}/w1/tasks/count", edit)
    assert (saved["version"], saved["enabled"]) == (2, True)
    params = {"base_rev": 1, "params": {"note": "new"}, "env_passthrough": ["FEED_TOKEN"]}
    assert (await env.send("PUT", f"{API}/w1/params", params))["current_rev"] == 2
    for path, body in ((f"{API}/w1/tasks/count", edit), (f"{API}/w1/params", params)):
        stale = await env.send("PUT", path, body, status=409)
        assert stale["error"]["data"]["reason"] == "stale_rev"
    partial = {"base_version": 2, "settings": {"triggers": []}}
    await env.send("PUT", f"{API}/w1/tasks/count", partial, status=422)

    audit = env.audit()
    assert [a[:2] for a in audit] == [
        ("WORKER_CREATE", "w1"), ("WORKER_TASK_SAVE", "w1/count"), ("WORKER_SAVE", "w1"),
    ]  # fmt: skip
    change = json.loads(audit[1][2])
    assert [change[k]["triggers"][0]["times"] for k in ("before", "after")] == [["15:10"], ["15:20"]]
    assert FEED_SECRET not in json.dumps(audit)

    rules = [
        {"kind": "times", "times": ["15:10", "09:00", "11:35"]},
        {"kind": "every", "every_s": 300, "windows": [["09:30", "11:30"], ["13:00", "15:00"]]},
    ]
    preview = await env.send("POST", "/api/v1/worker-schedule/preview", {"triggers": rules, "timeout_s": 1800})
    assert (preview["day_count"], len(preview["upcoming"]), len(preview["warnings"])) == (53, 10, 1)
    assert len(env.audit()) == 3


async def test_seventh_write_within_a_minute_is_refused(env: Env) -> None:
    await env.create()
    for name in ("pause", "resume", "pause", "resume", "pause"):
        await env.send("POST", f"{API}/w1/{name}", {})
    refused = await env.send("POST", f"{API}/w1/resume", {}, status=429)
    assert refused["error"]["data"]["scope"] == "worker"
    assert (await env.send("GET", f"{API}/w1"))["sched_paused"] is True


async def test_history_pages_stay_stable_while_runs_are_added(env: Env) -> None:
    await env.create()
    noon = 1_799_035_200_000_000  # 2027-01-04 12:00 +08:00

    def add(count: int, *, at: int = noon, **fields: Any) -> list[str]:
        ids = [uuid.uuid4().hex for _ in range(count)]
        with env.svc.workers.store.tx() as tx:
            for i, run_id in enumerate(ids):
                row = {
                    "source": "MANUAL", "state": "SUCCEEDED", "not_before_us": at, "deadline_us": at,
                    "queued_us": at + i, "finished_us": at + i, "task": "count", "task_version": 1, "actor": "op",
                } | fields  # fmt: skip
                tx.insert(WorkerRunRow(run_id=run_id, worker_id="w1", **row))
        return ids

    first = add(5)
    page = await env.send("GET", f"{API}/w1/runs?limit=2")
    newer = add(3)
    seen = [r["run_id"] for r in page["items"]]
    while page["next_before"]:
        page = await env.send("GET", f"{API}/w1/runs?limit=2&before={page['next_before']}")
        seen += [r["run_id"] for r in page["items"]]
    assert seen == first[::-1]

    day_us = 86_400_000_000
    # Planned on the 3rd, but queued and finished on the 4th.
    add(1, source="TIMES", slot_us=noon - day_us)
    add(1, at=noon + day_us, state="FAILED", result_json='{"error": "boom"}')
    page = await env.send("GET", f"{API}/w1/runs?day=20270104")
    assert [r["run_id"] for r in page["items"]] == (first + newer)[::-1]
    failed = await env.send("GET", f"{API}/w1/runs?state=FAILED,TIMED_OUT")
    assert [r["result"] for r in failed["items"]] == [{"error": "boom"}]
    for query in ("day=2027-01-04", "state=BAD", "limit=201", "before=x"):
        await env.send("GET", f"{API}/w1/runs?{query}", status=422)


async def test_logs_never_leave_the_directory_of_the_service(env: Env) -> None:
    await env.create()
    outside = env.tmp / "outside.jsonl"
    outside.write_text(json.dumps({"ts_us": 1, "msg": "outside-secret"}) + "\n", encoding="utf-8")
    log_dir = env.tmp / "worker_logs" / "w1"
    log_dir.mkdir(parents=True)
    try:
        (log_dir / "app-00000001.jsonl").symlink_to(outside)
    except OSError:
        pytest.skip("symlinks not permitted")
    assert (await env.send("GET", f"{API}/w1/logs"))["items"] == []
    for path in ("..%2Foutside.jsonl", "..", "%2e%2e%2fw1"):
        resp = await env.client.get(f"{API}/{path}/logs", headers=web_headers())
        assert resp.status_code == 404 and "outside-secret" not in resp.text
    await env.send("GET", f"{API}/w1/logs?run_id=../outside", status=404)
    for query in ("cursor=../1:0", "day=../../x", "stream=../app", "level=x", "run_id=a&day=20270104"):
        await env.send("GET", f"{API}/w1/logs?{query}", status=422)


async def test_log_streams_are_limited_apart_from_strategies_and_end_with_the_server(env: Env) -> None:
    await env.create()
    log_dir = env.tmp / "worker_logs" / "w1"
    log_dir.mkdir(parents=True)
    (log_dir / "app-00000001.jsonl").write_text('{"ts_us": 1, "msg": "hello"}\n', encoding="utf-8")
    strategies = env.svc._app.strategy_logs
    for i in range(8):
        strategies._acquire_sse_slot(f"s{i}")

    web = await serve_web(env.svc, port=0, token=WEB_TOKEN)
    received: list[str] = []

    async def follow(client: httpx.AsyncClient, opened: asyncio.Event) -> None:
        async with client.stream(
            "GET", f"{API}/w1/logs/stream?cursor=1:0", headers=web_headers()
        ) as resp:
            assert resp.status_code == 200
            async for line in resp.aiter_lines():
                received.append(line)
                opened.set()

    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{web.port}", timeout=10) as client:
        opened = [asyncio.Event(), asyncio.Event()]
        streams = [asyncio.create_task(follow(client, ev)) for ev in opened]
        await asyncio.wait_for(asyncio.gather(*(ev.wait() for ev in opened)), 5)
        refused = await client.get(f"{API}/w1/logs/stream", headers=web_headers())
        assert refused.status_code == 429 and not any(s.done() for s in streams)
        begun = time.monotonic()
        await web.stop()
        assert time.monotonic() - begun < 2
        await asyncio.wait_for(asyncio.gather(*streams), 2)
    assert sum("hello" in line for line in received) == 2
    assert sum("server_stop" in line for line in received) == 2
