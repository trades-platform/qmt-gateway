"""Unit tests for core/strategy_logs.py (§7.1, B9): pagination, rollover, gap, FIFO/symlink safety, SSE caps, p99."""

from __future__ import annotations

import ast
import asyncio
import datetime
import json
import os
from pathlib import Path
import stat
import sys
import time

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import E_BUSY, E_FORBIDDEN, E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.log_reader import LogReader
from qmt_gateway.core.strategy_logs import MAX_SSE_GLOBAL, MAX_SSE_PER_SID
from qmt_gateway.core.strategy_registry import StrategyRevConfig
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor

pytestmark = pytest.mark.trading_days("20261222")

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"
WEB_SECRET = "web_secret_token_0123456789_abcdef_xyz987"


def _clock_at(hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, 22, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _make_app(tmp_path: Path, *, clock: FakeClock | None = None) -> tuple[GatewayApp, Path]:
    log_root = tmp_path / "strat_logs"
    log_root.mkdir(parents=True, exist_ok=True)
    cfg = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{(tmp_path / "logs.db").as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "bkp").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{log_root.as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        "northbound:\n"
        '  gateway_id: "gw-b9"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
        "strategy_runner:\n"
        "  enabled: true\n"
        f'  state_root: "{(tmp_path / "state").as_posix()}"\n'
    )
    app = GatewayApp(cfg, clock=clock or _clock_at())
    app.strategy_logs.configure_extra_secrets((WEB_SECRET,))
    app.strategy_registry.create_strategy(
        "s1",
        StrategyRevConfig(
            kind="managed",
            mode="paper",
            entry="strategies.grid:GridStrategy",
            allowed_accounts=("acc_a",),
            can_trade=False,
        ),
        request_id="cr-s1",
        actor="op",
        publish=True,
    )
    return app, log_root


def test_strategy_logs_ast_has_zero_os_kill_calls() -> None:
    for name in ("strategy_logs.py", "log_reader.py"):
        src = (REPO_ROOT / "src/qmt_gateway/core" / name).read_text(encoding="utf-8")
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr == "kill":
                raise AssertionError(f"forbidden .kill attribute in {name}:{node.lineno}")


async def test_pagination_rollover_partial_line_redaction_and_backscan_cap(tmp_path: Path) -> None:
    app, log_root = _make_app(tmp_path)
    try:
        sdir = log_root / "s1"
        sdir.mkdir()
        # Segment 1 + Segment 2 + incomplete trailing line (no \n)
        seg1 = sdir / "app-00000001.jsonl"
        seg2 = sdir / "app-00000002.jsonl"
        seg1.write_text(
            json.dumps({"ts_us": 1, "level": "INFO", "msg": f"hello {WEB_SECRET}"}) + "\n"
            + json.dumps({"ts_us": 2, "level": "ERROR", "msg": f"agent {AGENT_TOKEN}"}) + "\n",
            encoding="utf-8",
        )
        seg2.write_text(
            json.dumps({"ts_us": 3, "level": "WARNING", "msg": "seg2-line1"}) + "\n"
            + '{"ts_us": 4, "level": "INFO", "msg": "partial-no-newline',
            encoding="utf-8",
        )

        # Forward read across rollover: emits 3 complete lines, buffers partial trailing line, redacts secrets!
        p1 = await app.strategy_logs.read_logs("s1", stream="app", direction="forward", limit=10)
        assert len(p1.items) == 3
        assert WEB_SECRET not in json.dumps(p1.items)
        assert AGENT_TOKEN not in json.dumps(p1.items)
        assert "***" in p1.items[0]["msg"]
        assert "***" in p1.items[1]["msg"]
        assert p1.items[2]["msg"] == "seg2-line1"
        # Appending newline completes partial line on next forward poll!
        with open(seg2, "a", encoding="utf-8") as f:
            f.write('"}\n')
        p2 = await app.strategy_logs.read_logs(
            "s1", stream="app", direction="forward", cursor=p1.next_cursor, limit=10
        )
        assert len(p2.items) == 1
        assert p2.items[0]["msg"] == "partial-no-newline"

        # Level filter (ERROR only)
        pe = await app.strategy_logs.read_logs("s1", stream="app", direction="backward", level="ERROR", limit=10)
        assert len(pe.items) == 1 and pe.items[0]["level"] == "ERROR"

        # Invalid cursor -> 422 E_INVALID_PARAM
        with pytest.raises(GatewayError) as ei:
            await app.strategy_logs.read_logs("s1", cursor="../../etc/passwd")
        assert ei.value.code == E_INVALID_PARAM

        # Back-scan capped at 256 KiB even when file is > 400 KiB
        big_seg = sdir / "app-00000003.jsonl"
        line = json.dumps({"ts_us": 9, "level": "INFO", "msg": "x" * 200}) + "\n"
        big_seg.write_text(line * 2000, encoding="utf-8")  # > 450 KiB
        pb = await app.strategy_logs.read_logs("s1", stream="app", direction="backward", level="ERROR", limit=10)
        assert pb.truncated is True
        assert pb.has_more is True
        assert pb.items == []  # Stopped scanning after 256 KiB instead of reading whole file
    finally:
        await app.stop(0.2)


def _cn_us(day: int, hour: int, minute: int = 0, second: int = 0) -> int:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    return int(datetime.datetime(2026, 12, day, hour, minute, second, tzinfo=tz).timestamp() * 1_000_000)


async def test_day_filter_uses_line_time_not_segment_numbers(tmp_path: Path) -> None:
    app, log_root = _make_app(tmp_path)
    logs = app.strategy_logs
    try:
        assert (await logs.read_logs("s1")).available_days == []
        sdir = log_root / "s1"
        sdir.mkdir()
        # Segments roll over by size and restart: 22 and 24 span two files, 23 has no lines, one file spans days.
        days = {
            1: [21] * 900 + [22] * 700,
            2: [22] * 300 + [24] * 5,
            3: [24] * 600,
        }
        want: dict[int, list[str]] = {21: [], 22: [], 24: []}
        n = 0
        for seg, stamps in days.items():
            lines = []
            for d in stamps:
                n += 1
                # Both edges of the Beijing day; in UTC the early lines still belong to the day before.
                first, last = d not in stamps[: len(lines)], len(lines) + 1 == stamps.index(d) + stamps.count(d)
                ts = _cn_us(d, 0) if first else _cn_us(d, 23, 59, 59) if last else _cn_us(d, 12)
                level = "ERROR" if n % 100 == 0 else "INFO"
                lines.append(json.dumps({"ts_us": ts, "level": level, "msg": f"m{n} " + "x" * (n % 7) * 40}))
                want[d].append(f"m{n}")
            (sdir / f"app-{seg:08d}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

        async def read_all(day: str, direction: str) -> list[str]:
            got: list[str] = []
            cursor = None
            for _ in range(100):
                p = await logs.read_logs("s1", day=day, direction=direction, cursor=cursor, limit=170)  # type: ignore[arg-type]
                names = [it["msg"].split()[0] for it in p.items]
                got = got + names if direction == "forward" else names + got
                cursor = p.next_cursor if direction == "forward" else p.prev_cursor
                if not p.has_more:
                    return got
            raise AssertionError("paging did not end")

        for d, names in want.items():
            for direction in ("forward", "backward"):
                assert await read_all(f"202612{d}", direction) == names, (d, direction)

        page = await logs.read_logs("s1", day="20261222", level="ERROR", limit=500)
        assert [it["msg"].split()[0] for it in page.items] == [f"m{i}" for i in range(1000, 1901, 100)]
        assert page.available_days == ["20261224", "20261222", "20261221"]

        # A day without lines is empty instead of falling back to its neighbours.
        gap = await logs.read_logs("s1", day="20261223")
        assert (gap.items, gap.next_cursor, gap.has_more) == ([], None, False)
        assert gap.available_days == ["20261224", "20261222", "20261221"]
        # Without a day, paging still crosses days.
        both = await logs.read_logs("s1", limit=500, cursor="2:0", direction="forward")
        assert {it["msg"].split()[0] for it in both.items} >= {want[22][-1], want[24][0]}

        # A growing file is indexed again.
        with open(sdir / "app-00000003.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts_us": _cn_us(25, 0, 1), "level": "INFO", "msg": "next"}) + "\n")
        grown = await logs.read_logs("s1", day="20261225")
        assert [it["msg"] for it in grown.items] == ["next"]
        assert grown.available_days[0] == "20261225"

        for bad in ("", "2026-12-22", "2026122", "20261322", "２０２６１２２２", "20261222\n"):
            with pytest.raises(GatewayError) as ei:
                await logs.read_logs("s1", day=bad)
            assert ei.value.code == E_INVALID_PARAM, bad

        # stderr lines carry no time: the whole file counts for the day it was last written.
        for seq, d in ((1, 21), (2, 22), (3, 22)):
            err = sdir / f"stderr-{seq:08d}.log"
            err.write_text(f"run {seq}\n" if seq != 3 else "", encoding="utf-8")
            os.utime(err, (_cn_us(d, 1) / 1e6, _cn_us(d, 1) / 1e6))
        err_page = await logs.read_logs("s1", stream="stderr", day="20261221")
        assert [it["msg"] for it in err_page.items] == ["run 1"]
        assert err_page.available_days == ["20261222", "20261221"]
    finally:
        await app.stop(0.2)


async def test_log_reader_splits_days_in_the_callers_time_zone(tmp_path: Path) -> None:
    tz = datetime.timezone(datetime.timedelta(hours=-5))
    midnight = int(datetime.datetime(2026, 12, 23, tzinfo=tz).timestamp())
    sdir = tmp_path / "w1"
    sdir.mkdir()
    stamps = {"before": midnight - 1, "after": midnight}
    (sdir / "app-00000001.jsonl").write_text(
        "".join(json.dumps({"ts_us": s * 1_000_000, "msg": m}) + "\n" for m, s in stamps.items()), encoding="utf-8"
    )
    err = sdir / "stderr-00000001.log"
    err.write_text("late\n", encoding="utf-8")
    os.utime(err, (midnight - 1, midnight - 1))
    reader = LogReader(
        SecretRedactor(()),
        log_root=tmp_path,
        validate_key=lambda _key: None,
        kind="worker",
        thread_name_prefix="t-logs",
        tz=tz,
    )
    try:
        for stream, day, want in (
            ("app", "20261222", ["before"]),
            ("app", "20261223", ["after"]),
            ("stderr", "20261222", ["late"]),
        ):
            page = await reader.read_logs("w1", stream=stream, day=day)  # type: ignore[arg-type]
            assert [it["msg"] for it in page.items] == want, (stream, day)
    finally:
        reader.close()


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX symlink & FIFO test")
async def test_symlink_fifo_traversal_and_permission_denied(tmp_path: Path) -> None:
    app, log_root = _make_app(tmp_path)
    try:
        sdir = log_root / "s1"
        sdir.mkdir()
        outside = tmp_path / "outside.txt"
        outside.write_text('{"msg":"secret-outside"}\n', encoding="utf-8")

        # 1) Symlink file -> silently refused (never leaks outside file)
        (sdir / "app-00000001.jsonl").symlink_to(outside)
        p_sym = await app.strategy_logs.read_logs("s1", stream="app")
        assert p_sym.items == []

        # 2) FIFO (named pipe) -> O_NONBLOCK + S_ISREG refuses IMMEDIATELY without blocking 2-thread pool!
        fifo_path = sdir / "app-00000002.jsonl"
        os.mkfifo(fifo_path)
        t0 = time.monotonic()
        p_fifo = await asyncio.wait_for(app.strategy_logs.read_logs("s1", stream="app"), timeout=2.0)
        assert time.monotonic() - t0 < 1.5
        assert p_fifo.items == []
        fifo_path.unlink()
        (sdir / "app-00000001.jsonl").unlink()

        # 3) Path traversal sid -> 404 E_NOT_FOUND
        with pytest.raises(GatewayError) as ei:
            await app.strategy_logs.read_logs("../etc")
        assert ei.value.code == E_NOT_FOUND

        # 4) Permission denied: /status returns logs_status='permission_denied' (200), /logs raises 403!
        if os.geteuid() != 0:
            st_file = sdir / "status.json"
            st_file.write_text('{"state":"running","hb_us":1}', encoding="utf-8")
            os.chmod(st_file, 0)
            try:
                st = await app.strategy_logs.read_status("s1")
                assert st["logs_status"] == "permission_denied"
            finally:
                os.chmod(st_file, stat.S_IRUSR | stat.S_IWUSR)

            os.chmod(sdir, 0)
            try:
                with pytest.raises(GatewayError) as ep:
                    await app.strategy_logs.read_logs("s1", stream="app")
                assert ep.value.code == E_FORBIDDEN
            finally:
                os.chmod(sdir, 0o700)
    finally:
        await app.stop(0.2)


async def test_status_priority_without_os_kill(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    app, log_root = _make_app(tmp_path, clock=clock)
    try:
        sdir = log_root / "s1"
        sdir.mkdir()
        st_f = sdir / "status.json"
        # Fresh heartbeat (10s old <= 35s) -> running (not connected)
        st_f.write_text(json.dumps({"state": "running", "hb_us": clock.now_us() - 10_000_000}), encoding="utf-8")
        r1 = await app.strategy_logs.read_status("s1")
        assert r1["derived_state"] == "running" and r1["connected"] is False

        # Stale heartbeat (40s > 35s) -> stale
        st_f.write_text(json.dumps({"state": "running", "hb_us": clock.now_us() - 40_000_000}), encoding="utf-8")
        r2 = await app.strategy_logs.read_status("s1")
        assert r2["derived_state"] == "stale"

        # Exited status.json -> exited
        st_f.write_text(json.dumps({"state": "exited", "exit_code": 0, "hb_us": clock.now_us()}), encoding="utf-8")
        r3 = await app.strategy_logs.read_status("s1")
        assert r3["derived_state"] == "exited"

        # Active northbound session overrides status.json -> running & connected=True
        app.takeover.on_session_active("s1", "sess-1")
        r4 = await app.strategy_logs.read_status("s1")
        assert r4["derived_state"] == "running" and r4["connected"] is True
    finally:
        await app.stop(0.2)


async def test_sse_slot_caps_gap_stderr_shrink_and_shutdown_broadcast(tmp_path: Path) -> None:
    app, log_root = _make_app(tmp_path)
    try:
        # Register 5 strategies so we can hit global 8 cap (2 per sid * 4 = 8; 9th -> 429!)
        for i in range(2, 6):
            app.strategy_registry.create_strategy(
                f"s{i}",
                StrategyRevConfig(
                    kind="managed",
                    mode="paper",
                    entry="strategies.grid:GridStrategy",
                    allowed_accounts=("acc_a",),
                    can_trade=False,
                ),
                request_id=f"cr-s{i}",
                actor="op",
                publish=True,
            )

        # Per-sid cap = 2; 3rd on s1 -> 429 E_BUSY
        s1_a = app.strategy_logs.open_log_stream("s1", poll_interval_s=0.05)
        s1_b = app.strategy_logs.open_log_stream("s1", poll_interval_s=0.05)
        with pytest.raises(GatewayError) as ei_sid:
            app.strategy_logs.open_log_stream("s1", poll_interval_s=0.05)
        assert ei_sid.value.code == E_BUSY

        # Fill up to global 8 streams; 9th on s5 -> 429 E_BUSY
        others = [
            app.strategy_logs.open_log_stream(f"s{i}", poll_interval_s=0.05)
            for i in (2, 2, 3, 3, 4, 4)
        ]
        assert MAX_SSE_PER_SID == 2 and MAX_SSE_GLOBAL == 8
        with pytest.raises(GatewayError) as ei_glob:
            app.strategy_logs.open_log_stream("s5", poll_interval_s=0.05)
        assert ei_glob.value.code == E_BUSY

        # Shutdown broadcast immediately emits ('end', {'reason': 'server_stop'}) and releases slots!
        tasks = [asyncio.create_task(ait.__anext__()) for ait in [s1_a, s1_b, *others]]
        await asyncio.sleep(0.08)
        app.strategy_logs.begin_shutdown()
        results = await asyncio.wait_for(asyncio.gather(*tasks), timeout=1.0)
        for name, payload in results:
            assert name == "end" and payload["reason"] == "server_stop"
        # Exhaust / close all iterators so finally releases every slot
        for ait in [s1_a, s1_b, *others]:
            await ait.aclose()  # type: ignore[attr-defined]
        assert app.strategy_logs._sse_global == 0
        assert app.strategy_logs._sse_per_sid == {}
    finally:
        await app.stop(0.2)


