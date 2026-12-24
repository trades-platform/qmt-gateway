"""Unit tests for core/strategy_logs.py (§7.1, B9): pagination, rollover, gap, FIFO/symlink safety, SSE caps, p99."""

from __future__ import annotations

import ast
import asyncio
import datetime
import json
import math
import os
from pathlib import Path
import stat
import sys
import threading
import time
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import E_BUSY, E_FORBIDDEN, E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.strategy_logs import MAX_SCAN_BYTES, MAX_SSE_GLOBAL, MAX_SSE_PER_SID
from qmt_gateway.core.strategy_registry import StrategyRevConfig
from qmt_gateway.errors import GatewayError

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
        'calendar:\n  open_days: ["20261222"]\n'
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
            entry="strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts=("acc_a",),
            can_trade=False,
        ),
        request_id="cr-s1",
        actor="op",
        publish=True,
    )
    return app, log_root


def test_strategy_logs_ast_has_zero_os_kill_calls() -> None:
    src = (REPO_ROOT / "src/qmt_gateway/core/strategy_logs.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "kill":
            raise AssertionError(f"forbidden .kill attribute in strategy_logs.py:{node.lineno}")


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
                    entry="strategies.sma_cross:SmaCrossStrategy",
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


async def test_stderr_shrink_and_lag_gap_events(tmp_path: Path) -> None:
    app, log_root = _make_app(tmp_path)
    try:
        sdir = log_root / "s1"
        sdir.mkdir()
        err_f = sdir / "stderr-00000001.log"
        err_f.write_text("line1\nline2\nline3\n", encoding="utf-8")

        ait = app.strategy_logs.open_log_stream("s1", stream="stderr", cursor="1:0", poll_interval_s=0.05)
        try:
            ev1 = await asyncio.wait_for(ait.__anext__(), timeout=1.0)
            ev2 = await asyncio.wait_for(ait.__anext__(), timeout=1.0)
            ev3 = await asyncio.wait_for(ait.__anext__(), timeout=1.0)
            assert [ev1[0], ev2[0], ev3[0]] == ["log", "log", "log"]

            # Shrink stderr file -> MUST emit gap event!
            err_f.write_text("short\n", encoding="utf-8")
            ev_gap = await asyncio.wait_for(ait.__anext__(), timeout=1.0)
            assert ev_gap[0] == "gap"

            # Exceed 256 KiB lag -> MUST jump to tail and emit gap event!
            with open(err_f, "a", encoding="utf-8") as f:
                f.write(("z" * 1000 + "\n") * ((MAX_SCAN_BYTES // 1000) + 50))
            ev_lag = await asyncio.wait_for(ait.__anext__(), timeout=1.0)
            assert ev_lag[0] == "gap" and ev_lag[1]["reason"] == "lag_exceeded"
        finally:
            await ait.aclose()  # type: ignore[attr-defined]
    finally:
        await app.stop(0.2)


async def test_hot_path_p99_with_8_sse_streams_and_5k_lines_per_sec_writer(tmp_path: Path) -> None:
    """Hot-path p99 regression: 8 SSE streams vs 5k lines/s writer MUST NOT block the asyncio event loop."""
    app, log_root = _make_app(tmp_path)
    try:
        for i in range(2, 5):
            app.strategy_registry.create_strategy(
                f"s{i}",
                StrategyRevConfig(
                    kind="managed",
                    mode="paper",
                    entry="strategies.sma_cross:SmaCrossStrategy",
                    allowed_accounts=("acc_a",),
                    can_trade=False,
                ),
                request_id=f"cr-p99-s{i}",
                actor="op",
                publish=True,
            )
        for i in range(1, 5):
            d = log_root / f"s{i}"
            d.mkdir(exist_ok=True)
            (d / "app-00000001.jsonl").write_text('{"ts_us":1,"level":"INFO","msg":"init"}\n', encoding="utf-8")

        stop_writer = threading.Event()

        def _writer_thread() -> None:
            # Write ~5,000 lines/s across strategies (100 lines every 20ms) off the asyncio loop,
            # matching real child strategy processes writing to their own segment FDs.
            payload = ('{"ts_us":1,"level":"INFO","msg":"tick"}\n' * 100).encode("utf-8")
            paths = [log_root / f"s{i}" / "app-00000001.jsonl" for i in range(1, 5)]
            handles = [open(p, "ab") for p in paths]
            idx = 0
            try:
                while not stop_writer.is_set():
                    fh = handles[idx % 4]
                    fh.write(payload)
                    fh.flush()
                    idx += 1
                    stop_writer.wait(0.02)
            finally:
                for fh in handles:
                    fh.close()

        streams = [
            app.strategy_logs.open_log_stream(f"s{i}", poll_interval_s=0.1)
            for i in (1, 1, 2, 2, 3, 3, 4, 4)
        ]

        drained_events = 0

        async def _drain(ait: Any) -> None:
            nonlocal drained_events
            try:
                async for _ in ait:
                    drained_events += 1
            except asyncio.CancelledError:
                pass
            finally:
                await ait.aclose()

        writer_t = threading.Thread(target=_writer_thread, name="test-log-writer", daemon=True)
        writer_t.start()
        drain_tasks = [asyncio.create_task(_drain(s)) for s in streams]

        try:
            # Measure asyncio event-loop scheduling jitter (true nearest-rank p99 over 100 samples)
            lags_ms: list[float] = []
            for _ in range(100):
                t0 = time.perf_counter()
                await asyncio.sleep(0.01)
                lags_ms.append(max(0.0, (time.perf_counter() - t0 - 0.01) * 1000.0))
        finally:
            stop_writer.set()
            writer_t.join(timeout=2.0)
            app.strategy_logs.begin_shutdown()
            await asyncio.gather(*drain_tasks, return_exceptions=True)

        assert drained_events > 0
        lags_ms.sort()
        p99_ms = lags_ms[math.ceil(len(lags_ms) * 0.99) - 1]
        assert p99_ms < 50.0, f"event loop p99 jitter too high under 8 SSE + 5k lines/s: {p99_ms:.2f}ms"
    finally:
        await app.stop(0.2)


async def test_b9_fix1_n1_forward_paging_advances_past_line_over_256kib(tmp_path: Path) -> None:
    """N1: a single line exceeding 256 KiB advances cursor strictly forward with truncated=True (no infinite loop)."""
    app, log_root = _make_app(tmp_path)
    try:
        sdir = log_root / "s1"
        sdir.mkdir()
        err_f = sdir / "stderr-00000001.log"
        # Write a single >300 KiB progress line followed by a normal line
        err_f.write_text(("progress\r" * 40_000) + "\nfinal-ok\n", encoding="utf-8")

        p1 = await app.strategy_logs.read_logs("s1", stream="stderr", direction="forward", cursor="1:0", limit=10)
        assert p1.truncated is True and p1.has_more is True
        assert p1.next_cursor is not None and p1.next_cursor != "1:0"

        # Subsequent pages reach EOF and emit final-ok without looping!
        seen: list[str] = [it["msg"] for it in p1.items]
        cur = p1.next_cursor
        for _ in range(5):
            pn = await app.strategy_logs.read_logs("s1", stream="stderr", direction="forward", cursor=cur, limit=10)
            assert pn.next_cursor != cur or not pn.has_more
            seen.extend(it["msg"] for it in pn.items)
            cur = pn.next_cursor
            if not pn.has_more:
                break
        assert any("final-ok" in m for m in seen)
    finally:
        await app.stop(0.2)


async def test_b11_b9_r2_n5_cross_segment_15kb_line_stays_intact(tmp_path: Path) -> None:
    """B9 R2 N5: seg 1 = ~260,882 bytes + 15 KB line in seg 2 MUST NOT split the 15 KB line into fragments!"""
    app, log_root = _make_app(tmp_path)
    try:
        sdir = log_root / "s1"
        sdir.mkdir()
        # Seg 1 consumes ~260,882 bytes (< 256 KiB = 262,144), leaving only ~1,262 bytes in page 1 budget
        seg1_line = ("a" * 999) + "\n"
        (sdir / "stderr-00000001.log").write_text(seg1_line * 260 + ("b" * 881) + "\n", encoding="utf-8")
        # Seg 2 has one intact 15 KB line (15,000 bytes + \n)
        big_15k = "BEGIN_" + ("x" * 14_990) + "_END"
        (sdir / "stderr-00000002.log").write_text(big_15k + "\n", encoding="utf-8")

        p1 = await app.strategy_logs.read_logs("s1", stream="stderr", direction="forward", cursor="1:0", limit=500)
        assert p1.has_more is True
        assert p1.next_cursor == "2:0"
        assert not any("BEGIN_" in it["msg"] for it in p1.items)

        # Page 2 starts at 2:0 with a full 256 KiB budget -> receives the ENTIRE 15 KB line intact in 1 item!
        p2 = await app.strategy_logs.read_logs(
            "s1", stream="stderr", direction="forward", cursor=p1.next_cursor, limit=500
        )
        assert len(p2.items) == 1
        assert p2.items[0]["msg"] == big_15k
        assert p2.has_more is False
    finally:
        await app.stop(0.2)
