"""SDK cursor store (design D21 "游标存储", tasks §20.4): T-NB-SDK-24..30 and T-NB-SDK-55.

Crash injection copies the store file at the "crash" instant (the on-disk image a killed process leaves behind) and
starts a fresh client from that image; slow/failing writes use ``ClientHooks(store_write_hook=...)``, which runs in
the writer thread before the ``write``/``fsync``/``replace`` stages.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_SESSION_REPLACED
from qmt_gateway.sdk import (
    ClientFailedError,
    ClientHandlers,
    ClientState,
    GatewayClient,
    GatewayError,
    NbEvent,
    SeqStoreError,
    SeqStoreFailedError,
)
from qmt_gateway.sdk.client import ClientHooks
from qmt_gateway.sdk.seqstore import AccountRecord, SeqStore, StoreState
from tests.helpers.nb_fake_server import (
    CREDIT,
    EPOCH_A,
    EPOCH_B,
    STOCK,
    FakeConn,
    FakeNbServer,
    fake_secret,
    sample_order,
    sdk_client,
)
from qmt_gateway.storage.db import UnitOfWork
from tests.helpers.nb_harness import NbHarness, run_python
from tests.helpers.transport_kit import wait_until

SECRET = fake_secret("alpha1")


def _doc(
    accounts: Mapping[str, tuple[str, int]],
    *,
    latest: str = EPOCH_A,
    observe_all: bool = False,
    gateway_id: str = "qgw-fake",
    strategy_id: str = "alpha1",
) -> dict[str, Any]:
    return {
        "v": 1,
        "strategy_id": strategy_id,
        "gateway_id": gateway_id,
        "observe_all": observe_all,
        "latest_epoch": latest,
        "accounts": {acc: {"epoch": e, "seq": s} for acc, (e, s) in accounts.items()},
    }


def _write(path: Path, doc: Mapping[str, Any]) -> bytes:
    raw = json.dumps(doc).encode()
    path.write_bytes(raw)
    return raw


def _read(path: Path) -> dict[str, Any]:
    out: dict[str, Any] = json.loads(path.read_bytes())
    return out


def _seq(path: Path, acc: str) -> int | None:
    try:
        rec = _read(path)["accounts"].get(acc)
    except (OSError, ValueError):
        return None
    return None if rec is None else int(rec["seq"])


def _emit(h: NbHarness, acc: str, n: int) -> None:
    """Commit ``n`` order_update events of ``alpha1`` on ``acc`` through the service event bus (as the OMS does)."""
    app = h.svc._app
    with UnitOfWork(app.db) as uow:
        for _ in range(n):
            app.bus.emit(uow, acc, "alpha1", "order_update", None, sample_order(acc))


async def _tick_until(clock: FakeClock, pred: Callable[[], bool], step: float = 0.25, timeout: float = 5.0) -> None:
    """Advance the FakeClock in ``step`` increments (letting the SDK timers run) until ``pred()`` holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(0.02)


def _tmp_files(path: Path) -> list[Path]:
    return sorted(path.parent.glob(path.name + ".tmp-*"))


async def _connect(
    srv: FakeNbServer,
    clock: FakeClock,
    store: Path,
    *,
    accounts: Sequence[str] = (STOCK,),
    handlers: ClientHandlers | None = None,
    hooks: ClientHooks | None = None,
    **kw: Any,
) -> tuple[GatewayClient, FakeConn, dict[str, Any]]:
    cli = sdk_client(
        srv, clock=clock, seq_store_path=str(store), accounts=accounts, handlers=handlers, hooks=hooks, **kw
    )
    await cli.start()
    conn = await srv.accept()
    hello = await conn.expect_hello()
    return cli, conn, hello


async def _live(
    srv: FakeNbServer, clock: FakeClock, store: Path, *, heads: Mapping[str, tuple[int, int]] | None = None, **kw: Any
) -> tuple[GatewayClient, FakeConn]:
    cli, conn, _hello = await _connect(srv, clock, store, **kw)
    conn.ack(seq_epoch=EPOCH_A)
    conn.replay_done_all(heads)
    await asyncio.wait_for(cli.wait_ready(), 5)
    return cli, conn


# ============================================================================================ 24 / 25


async def test_nb_sdk_24_crash_replays_from_persisted_cursor(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(srv, clock, store, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        for seq in range(1, 11):
            conn.event(STOCK, seq, pseq=seq - 1)
        await wait_until(lambda: seen == list(range(1, 11)))
        await _tick_until(clock, lambda: _seq(store, STOCK) == 10)  # periodic flush (seq_flush_interval_ms=200)
        for seq in range(11, 16):
            conn.event(STOCK, seq, pseq=seq - 1)
        await wait_until(lambda: len(seen) == 15)
        crash_image = store.read_bytes()  # processed up to 15, persisted 10: the process dies here
        assert _read(store)["accounts"][STOCK] == {"epoch": EPOCH_A, "seq": 10}
        await cli.close()

        restarted = tmp_path / "restart.json"
        restarted.write_bytes(crash_image)
        again: list[int] = []
        cli2, conn2, hello = await _connect(
            srv, clock, restarted, handlers=ClientHandlers(on_event=lambda e: again.append(e.seq))
        )
        assert hello["last_seq_map"] == {STOCK: 10} and hello["seq_epoch"] == EPOCH_A
        conn2.ack(seq_epoch=EPOCH_A)
        for seq in range(11, 16):
            conn2.event(STOCK, seq, pseq=seq - 1)
        conn2.replay_done(STOCK, 15, owner_head=15)
        await asyncio.wait_for(cli2.wait_ready(), 5)
        assert again == [11, 12, 13, 14, 15]  # at least once: 11..15 again, nothing skipped
        await cli2.close()
        assert _read(restarted)["accounts"][STOCK] == {"epoch": EPOCH_A, "seq": 15}

    # The same crash injection against the real hub (events committed on the service event bus).
    async with NbHarness(tmp_path / "hub") as h:
        hub_store = tmp_path / "hub_seq.json"
        got: list[int] = []

        def hub_client(path: Path, sink: list[int]) -> GatewayClient:
            return GatewayClient(
                h.url(),
                "alpha1",
                h.secret("alpha1"),
                accounts=[STOCK],
                clock=h.clock,
                seq_store_path=str(path),
                initial_replay="earliest",
                handlers=ClientHandlers(on_event=lambda e: sink.append(e.seq)),
            )

        _emit(h, STOCK, 10)
        live = hub_client(hub_store, got)
        await live.start()
        await asyncio.wait_for(live.wait_ready(), 5)
        await wait_until(lambda: got == list(range(1, 11)))
        await _tick_until(h.clock, lambda: _seq(hub_store, STOCK) == 10)
        _emit(h, STOCK, 5)
        await wait_until(lambda: len(got) == 15)
        image = hub_store.read_bytes()
        await live.close()
        crashed = tmp_path / "hub_restart.json"
        crashed.write_bytes(image)
        replayed: list[int] = []
        again_cli = hub_client(crashed, replayed)
        await again_cli.start()
        await asyncio.wait_for(again_cli.wait_ready(), 5)
        await wait_until(lambda: replayed == [11, 12, 13, 14, 15])
        await again_cli.close()
        assert _seq(crashed, STOCK) == 15


async def test_nb_sdk_25_epoch_switch_crash_sends_minus2_and_resyncs(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    _write(store, _doc({STOCK: (EPOCH_A, 5000), CREDIT: (EPOCH_A, 3000)}))
    calls: list[tuple[str, int, str]] = []
    handlers = ClientHandlers(on_resync=lambda acc, nxt, why: calls.append((acc, nxt, why)))
    async with FakeNbServer("tcp") as srv:
        cli, conn, hello = await _connect(srv, clock, store, accounts=(STOCK, CREDIT), handlers=handlers)
        assert hello["last_seq_map"] == {STOCK: 5000, CREDIT: 3000} and hello["seq_epoch"] == EPOCH_A
        conn.ack(seq_epoch=EPOCH_B)
        conn.resync(STOCK, 4001)  # the crash happens before CREDIT's resync is handled
        await wait_until(lambda: calls == [(STOCK, 4001, "server_resync")])
        await _tick_until(clock, lambda: _read(store)["accounts"][STOCK]["epoch"] == EPOCH_B)
        image = store.read_bytes()
        doc = json.loads(image)
        assert doc["latest_epoch"] == EPOCH_B
        assert doc["accounts"] == {STOCK: {"epoch": EPOCH_B, "seq": 4000}, CREDIT: {"epoch": EPOCH_A, "seq": 3000}}
        await cli.close()

        restarted = tmp_path / "restart.json"
        restarted.write_bytes(image)
        calls.clear()
        cli2, conn2, hello2 = await _connect(srv, clock, restarted, accounts=(STOCK, CREDIT), handlers=handlers)
        assert hello2["last_seq_map"] == {STOCK: 4000, CREDIT: -2} and hello2["seq_epoch"] == EPOCH_B
        conn2.ack(seq_epoch=EPOCH_B)
        conn2.resync(CREDIT, 3101)
        conn2.replay_done(CREDIT, 3100)
        conn2.replay_done(STOCK, 4000)
        await asyncio.wait_for(cli2.wait_ready(), 5)
        assert calls == [(CREDIT, 3101, "server_resync")]
        await cli2.close()
        assert _read(restarted)["accounts"] == {
            STOCK: {"epoch": EPOCH_B, "seq": 4000},
            CREDIT: {"epoch": EPOCH_B, "seq": 3100},
        }


# ============================================================================================ 26 / 27 / 28


class _WriteProbe:
    """Store write hook: counts concurrent writers and blocks at ``block_stage`` while ``gate`` is clear."""

    def __init__(self, block_stage: str = "fsync") -> None:
        self.block_stage = block_stage
        self.gate = threading.Event()
        self.gate.set()
        self.entered = threading.Event()
        self.lock = threading.Lock()
        self.active = 0
        self.max_active = 0
        self.stages: list[str] = []

    def __call__(self, stage: str) -> None:
        with self.lock:
            self.stages.append(stage)
            if stage == "write":
                self.active += 1
                self.max_active = max(self.max_active, self.active)
            elif stage == "replace":
                self.active -= 1
        if stage == self.block_stage and not self.gate.is_set():
            self.entered.set()
            assert self.gate.wait(10)


async def test_nb_sdk_26_concurrent_flushes_serialized_latest_wins(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    probe = _WriteProbe("fsync")
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn, _ = await _connect(
            srv,
            clock,
            store,
            accounts=(STOCK, CREDIT),
            hooks=ClientHooks(store_write_hook=probe),
            handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)),
        )
        conn.ack(seq_epoch=EPOCH_A)
        conn.replay_done(STOCK, 0)
        await wait_until(lambda: _seq(store, STOCK) == 0)
        for seq in (1, 2, 3):
            conn.event(STOCK, seq, pseq=seq - 1)
        await wait_until(lambda: seen == [1, 2, 3])
        probe.gate.clear()
        probe.entered.clear()
        await _tick_until(clock, probe.entered.is_set)  # timed flush -> blocks inside fsync
        for seq in (4, 5):
            conn.event(STOCK, seq, pseq=seq - 1)
        conn.replay_done(CREDIT, 7)  # replay_done flush request while the timed write is in flight
        await wait_until(lambda: seen == [1, 2, 3, 4, 5] and cli.cursors.get(CREDIT) == 7)
        assert cli.state is ClientState.LIVE
        closing = asyncio.create_task(cli.close())  # close flush on top
        await asyncio.sleep(0.05)
        assert not closing.done()
        probe.gate.set()
        await asyncio.wait_for(closing, 5)
    assert probe.max_active == 1
    assert _read(store)["accounts"] == {STOCK: {"epoch": EPOCH_A, "seq": 5}, CREDIT: {"epoch": EPOCH_A, "seq": 7}}
    assert _tmp_files(store) == []


_LOCK_SCRIPT = """
import asyncio, os, sys
from qmt_gateway.sdk import GatewayClient, SeqStoreError

async def main() -> None:
    c = GatewayClient("tcp://127.0.0.1:9", "alpha1", os.environ["QGW_TEST_SECRET"], accounts=["htsc_stock_01"],
                      seq_store_path=sys.argv[1])
    try:
        await c.start()
    except SeqStoreError as exc:
        print("LOCKED", exc)
        return
    print("STARTED")
    await c.close()

asyncio.run(main())
"""


async def test_nb_sdk_27_store_locked_by_other_process_and_same_process(tmp_path: Path) -> None:
    store = tmp_path / "seq.json"

    def client() -> GatewayClient:
        return GatewayClient(
            "tcp://127.0.0.1:9", "alpha1", SECRET, accounts=[STOCK], seq_store_path=str(store), clock=FakeClock()
        )

    a = client()
    await a.start()
    b = client()
    with pytest.raises(SeqStoreError, match="locked"):
        await b.start()
    assert b.state is ClientState.CLOSED
    proc = await run_python("-c", _LOCK_SCRIPT, str(store), env={"QGW_TEST_SECRET": SECRET})
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.startswith("LOCKED"), proc.stdout
    await a.close()

    proc = await run_python("-c", _LOCK_SCRIPT, str(store), env={"QGW_TEST_SECRET": SECRET})
    assert proc.returncode == 0 and proc.stdout.startswith("STARTED"), (proc.stdout, proc.stderr)
    c = client()
    await c.start()
    await c.close()


async def test_nb_sdk_28_corrupt_store_fails_start_without_overwrite(tmp_path: Path) -> None:
    good = _doc({STOCK: (EPOCH_A, 5)})
    variants: list[bytes] = [
        b"not json{",
        b"",
        b'{"v":1}',
        json.dumps({**good, "v": 2}).encode(),
        json.dumps({**good, "strategy_id": "beta2"}).encode(),
        json.dumps(_doc({STOCK: (EPOCH_A, -1)})).encode(),
        json.dumps(_doc({STOCK: ("db-xyz", 1)})).encode(),
        json.dumps(_doc({STOCK: (EPOCH_A, True)})).encode(),  # type: ignore[dict-item]
        b'{"v":1,"v":1,' + json.dumps(good).encode()[1:],
    ]
    for i, raw in enumerate(variants):
        store = tmp_path / f"bad{i}.json"
        store.write_bytes(raw)
        cli = GatewayClient(
            "tcp://127.0.0.1:9", "alpha1", SECRET, accounts=[STOCK], seq_store_path=str(store), clock=FakeClock()
        )
        with pytest.raises(SeqStoreError):
            await cli.start()
        assert store.read_bytes() == raw and _tmp_files(store) == []
        probe = SeqStore(str(store) + ".probe", "alpha1")  # the lock of the failed client was released
        assert not cli._store.locked and probe.open() is None
        probe.close()

    # expected_gateway_id contradicts the stored gateway id: start fails.
    store = tmp_path / "gw.json"
    raw = _write(store, _doc({STOCK: (EPOCH_A, 5)}, gateway_id="qgw-a"))
    cli = GatewayClient(
        "tcp://127.0.0.1:9",
        "alpha1",
        SECRET,
        accounts=[STOCK],
        seq_store_path=str(store),
        expected_gateway_id="qgw-b",
        clock=FakeClock(),
    )
    with pytest.raises(SeqStoreError):
        await cli.start()
    assert store.read_bytes() == raw

    # The peer names another gateway than the store. The challenge is unauthenticated: a peer that cannot prove the
    # hello_ack only causes a bounded (auth-class) delay; a verified hello_ack naming another gateway -> FAILED
    # before the session starts, file untouched.
    async with FakeNbServer("tcp", gateway_id="qgw-fake") as srv:
        store = tmp_path / "other.json"
        raw = _write(store, _doc({STOCK: (EPOCH_A, 5)}, gateway_id="qgw-other"))
        srv.on_hello = lambda c: c.ack(seq_epoch=EPOCH_A, proof="A" * 43 if c.index == 1 else None)
        clock = FakeClock()
        cli2 = sdk_client(srv, clock=clock, seq_store_path=str(store))
        await cli2.start()
        await wait_until(lambda: cli2.stats.session_ends == ["server_auth_failed"])
        assert cli2.state is ClientState.BACKOFF and cli2.failure is None
        await _tick_until(clock, lambda: cli2.state is ClientState.FAILED, step=1.0)
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli2.wait_closed(), 5)
        assert ei.value.reason == "seq_store" and srv.handshakes == 2 and cli2.stats.sessions == 0
        assert isinstance(ei.value, SeqStoreFailedError) and isinstance(ei.value, SeqStoreError)
        await cli2.close()
        assert store.read_bytes() == raw and _tmp_files(store) == []


# ============================================================================================ 29 / 30 / 55


async def test_nb_sdk_29_store_write_failure_enters_failed(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    fail = [False]

    def hook(stage: str) -> None:
        if fail[0] and stage == "fsync":
            raise OSError(5, "injected EIO")

    seen: list[NbEvent] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv, clock, store, hooks=ClientHooks(store_write_hook=hook), handlers=ClientHandlers(on_event=seen.append)
        )
        await wait_until(lambda: _seq(store, STOCK) == 0)
        before = store.read_bytes()
        fail[0] = True
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        await _tick_until(clock, lambda: cli.state is ClientState.FAILED)
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "seq_store" and isinstance(ei.value.__cause__, SeqStoreError)
        assert isinstance(ei.value, SeqStoreFailedError) and isinstance(ei.value, SeqStoreError)
        assert cli.state is ClientState.FAILED
        await conn.wait_closed()
        with pytest.raises(GatewayError) as ge:
            await cli.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=100000)
        assert ge.value.data["outcome"] == "not_sent" and "client_order_id" in ge.value.data
        await cli.close()
        assert store.read_bytes() == before and _tmp_files(store) == []

    # A flush cancelled by the session teardown whose writer thread fails afterwards: FAILED, no reconnect.
    store2 = tmp_path / "seq2.json"
    gate = threading.Event()
    entered = threading.Event()
    arm = [False]

    def late_fail(stage: str) -> None:
        if arm[0] and stage == "fsync":
            entered.set()
            assert gate.wait(10)
            raise OSError(5, "injected EIO after cancel")

    seen.clear()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            store2,
            hooks=ClientHooks(store_write_hook=late_fail),
            handlers=ClientHandlers(on_event=seen.append),
        )
        await wait_until(lambda: _seq(store2, STOCK) == 0)
        arm[0] = True
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        await _tick_until(clock, entered.is_set)  # timed flush blocked inside fsync
        conn.abort()
        await asyncio.sleep(0.05)
        assert cli.state is not ClientState.FAILED  # teardown waits for the writer thread
        gate.set()
        await _tick_until(clock, lambda: cli.state is ClientState.FAILED or srv.connections > 1)
        assert cli.state is ClientState.FAILED and srv.connections == 1
        with pytest.raises(SeqStoreError) as se:  # `except SeqStoreError` catches every FAILED("seq_store")
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert isinstance(se.value, ClientFailedError) and se.value.reason == "seq_store"
        assert isinstance(se.value.__cause__, SeqStoreError)
        await cli.close()

    # The final snapshot of close() cannot be written: close() returns, wait_closed() raises (FAILED).
    store3 = tmp_path / "seq3.json"
    broken = [False]

    def final_fail(stage: str) -> None:
        if broken[0] and stage == "write":
            raise OSError(28, "injected ENOSPC")

    seen.clear()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            store3,
            hooks=ClientHooks(store_write_hook=final_fail),
            handlers=ClientHandlers(on_event=seen.append),
        )
        await wait_until(lambda: _seq(store3, STOCK) == 0)
        broken[0] = True
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        await asyncio.wait_for(cli.close(), 5)
        assert cli.state is ClientState.FAILED
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "seq_store" and isinstance(ei.value.__cause__, SeqStoreError)
        assert isinstance(ei.value, SeqStoreFailedError) and isinstance(ei.value, SeqStoreError)
        await cli.close()  # still idempotent
    assert _seq(store3, STOCK) == 0 and _tmp_files(store3) == []

    # Already REPLACED when close() runs and the final snapshot cannot be written: the persistence failure is
    # still logged and recorded (FAILED("seq_store")), never reported as a clean CLOSED.
    store4 = tmp_path / "seq4.json"
    broken4 = [False]

    def final_fail4(stage: str) -> None:
        if broken4[0] and stage == "write":
            raise OSError(28, "injected ENOSPC")

    seen.clear()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            store4,
            hooks=ClientHooks(store_write_hook=final_fail4),
            handlers=ClientHandlers(on_event=seen.append),
        )
        await wait_until(lambda: _seq(store4, STOCK) == 0)
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: len(seen) == 1)
        conn.bye(E_SESSION_REPLACED, "replaced")
        await wait_until(lambda: cli.state is ClientState.REPLACED)
        assert _seq(store4, STOCK) == 1  # the teardown flush still worked
        cli._store._last_written = None  # the final snapshot is not known to be on disk: close() must write it
        broken4[0] = True
        caplog.clear()
        with caplog.at_level(logging.ERROR, logger="qmt_gateway.sdk"):
            await asyncio.wait_for(cli.close(), 5)
        assert cli.state is ClientState.FAILED and cli.state_detail == "seq_store"
        assert any("final cursor snapshot could not be written" in r.getMessage() for r in caplog.records)
        with pytest.raises(SeqStoreFailedError) as ei4:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert isinstance(ei4.value.__cause__, SeqStoreError)
    assert _seq(store4, STOCK) == 1 and _tmp_files(store4) == []


_WIN_LOCK_SCRIPT = """
import sys
from qmt_gateway.sdk.seqstore import SeqStore
from qmt_gateway.sdk.errors import SeqStoreError
s = SeqStore(sys.argv[1], "alpha1")
try:
    s.open()
except SeqStoreError:
    print("LOCKED")
else:
    print("OPENED")
    s.close()
"""


@pytest.mark.skipif(sys.platform != "win32", reason="Windows lock path: msvcrt.locking on the first byte of .lock")
async def test_nb_sdk_30_windows_lock_path(tmp_path: Path) -> None:
    path = tmp_path / "seq.json"
    lock = Path(str(path) + ".lock")
    lock.write_bytes(b"\0" * 16)  # a non-empty lock file: the lock still targets byte 0 (lseek before locking)
    a = SeqStore(str(path), "alpha1")
    assert a.open() is None and a.locked
    with pytest.raises(SeqStoreError):
        SeqStore(str(path), "alpha1").open()
    proc = await run_python("-c", _WIN_LOCK_SCRIPT, str(path))
    assert proc.stdout.startswith("LOCKED"), (proc.stdout, proc.stderr)
    a.close()
    proc = await run_python("-c", _WIN_LOCK_SCRIPT, str(path))
    assert proc.stdout.startswith("OPENED"), (proc.stdout, proc.stderr)
    b = SeqStore(str(path), "alpha1")
    assert b.open() is None
    st = StoreState("alpha1", "qgw-fake", False, EPOCH_A, {STOCK: AccountRecord(EPOCH_A, 3)})
    assert await b.write(lambda: st)
    assert _read(path)["accounts"][STOCK]["seq"] == 3 and _tmp_files(path) == []

    # A reader holding the store open without FILE_SHARE_DELETE (plain open()) makes os.replace fail with
    # WinError 5/32: a short hold is ridden out by the bounded retry, one outlasting it fails the write.
    with open(path, "rb"):
        writing = asyncio.create_task(b.write(lambda: _state(4)))
        await asyncio.sleep(0.15)
        assert not writing.done()
    assert await asyncio.wait_for(writing, 5) is True
    assert _read(path)["accounts"][STOCK]["seq"] == 4 and _tmp_files(path) == []
    with open(path, "rb"):
        with pytest.raises(SeqStoreError):
            await asyncio.wait_for(b.write(lambda: _state(5)), 10)
    b.close()
    assert _read(path)["accounts"][STOCK]["seq"] == 4 and _tmp_files(path) == []


def _state(seq: int) -> StoreState:
    return StoreState("alpha1", "qgw-fake", False, EPOCH_A, {STOCK: AccountRecord(EPOCH_A, seq)})


async def test_nb_sdk_55_cancelled_write_drains_before_newer_snapshot(tmp_path: Path) -> None:
    path = tmp_path / "seq.json"
    probe = _WriteProbe("replace")
    store = SeqStore(str(path), "alpha1", write_hook=probe)
    assert store.open() is None
    probe.gate.clear()
    snap: Callable[[int], Callable[[], StoreState]] = lambda n: lambda: _state(n)  # noqa: E731
    w1 = asyncio.create_task(store.write(snap(1)))
    assert await asyncio.to_thread(probe.entered.wait, 5)  # thread is about to os.replace snapshot 1
    w1.cancel()
    await asyncio.sleep(0.05)
    assert not w1.done()  # the writer lock is held until the thread really finished
    w2 = asyncio.create_task(store.write(snap(2)))
    await asyncio.sleep(0.05)
    assert not w2.done() and probe.stages.count("write") == 1  # the newer write has not started
    probe.gate.set()
    with pytest.raises(asyncio.CancelledError):
        await w1
    assert await asyncio.wait_for(w2, 5) is True
    assert probe.stages == ["write", "fsync", "replace", "write", "fsync", "replace"]
    assert _read(path)["accounts"][STOCK]["seq"] == 2 and _tmp_files(path) == []
    store.close()

    # close() returns only after an in-flight write ended (and then writes the final snapshot).
    clock = FakeClock()
    cstore = tmp_path / "client.json"
    cprobe = _WriteProbe("replace")
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await _live(
            srv,
            clock,
            cstore,
            hooks=ClientHooks(store_write_hook=cprobe),
            handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)),
        )
        await wait_until(lambda: _seq(cstore, STOCK) == 0)
        cprobe.gate.clear()
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: seen == [1])
        await _tick_until(clock, cprobe.entered.is_set)
        conn.event(STOCK, 2, pseq=1)
        await wait_until(lambda: seen == [1, 2])
        closing = asyncio.create_task(cli.close())
        await asyncio.sleep(0.05)
        assert not closing.done()
        cprobe.gate.set()
        await asyncio.wait_for(closing, 5)
        assert cprobe.max_active == 1
    assert _read(cstore)["accounts"][STOCK]["seq"] == 2 and _tmp_files(cstore) == []
