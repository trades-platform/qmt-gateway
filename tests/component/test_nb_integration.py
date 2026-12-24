"""Regression boundary of the northbound change (tasks §23.2): a Gateway configured without a ``northbound`` section
starts exactly like before the change — same listening sockets, same asyncio tasks, no northbound object (T-NB-PRO-35).
"""

from __future__ import annotations

import asyncio
import gc
import os
import signal
import socket
import stat
import sys
from asyncio import proactor_events
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

import qmt_gateway.__main__ as gw_main
from qmt_gateway.northbound import runtime
from qmt_gateway.service import GatewayService
from tests.helpers.nb_harness import CREDIT, STOCK
from tests.helpers.scripted_agent import TOK_A

# Tasks a started Gateway owns before the northbound change: `git show HEAD:src/qmt_gateway/app.py` creates only the
# maintenance ticker in `GatewayApp.start()`, and HEAD `run_gateway` creates none (signals → service → wait). The
# change left `GatewayApp.start()` untouched and added northbound tasks (`nb-ticker`, replay pumps, policy timers,
# `nb-tls-poll-reload`, `nb-sighup-reload`, …) that only exist once `start_northbound` returns a handle.
BASELINE_TASKS = {"qgw-ticker": "GatewayApp._ticker_loop"}
# Windows' default ProactorEventLoop runs one loop-internal ``IocpProactor.accept.<locals>.accept_coro`` task per
# listening socket while it accepts (``asyncio/windows_events.py``), named ``Task-N`` afresh on every accept; it
# belongs to the event loop, not the Gateway. Selector loops and uvloop have none.
_PROACTOR_ACCEPT_TASK = "IocpProactor.accept.<locals>.accept_coro"
_ENTRY_SIGNALS = tuple(
    getattr(signal, name) for name in ("SIGINT", "SIGTERM", "SIGBREAK", "SIGHUP") if hasattr(signal, name)
)
_SO_ACCEPTCON = 0x10000  # /proc/net/unix "Flags": socket is listening


def _config_file(tmp_path: Path) -> Path:
    """A pre-change Gateway configuration: one Agent listener on an ephemeral port, no ``northbound``/``strategies``."""
    tree: dict[str, Any] = {
        "node_id": "1",
        "database": {"path": (tmp_path / "gw.db").as_posix()},
        "agent_listen": {"endpoints": ["tcp://127.0.0.1:0"]},
        "agents": {"htsc-01": {"provider": "htsc", "auth_token": TOK_A}},
        "accounts": {
            STOCK: {"agent_id": "htsc-01", "broker_account_id": "8880001", "account_type": "STOCK"},
            CREDIT: {"agent_id": "htsc-01", "broker_account_id": "8880002", "account_type": "CREDIT"},
        },
    }
    path = tmp_path / "gateway.yaml"
    path.write_text(yaml.safe_dump(tree, sort_keys=False), encoding="utf-8")
    return path


def _proc_addr(hex_addr: str) -> str:
    host, port = hex_addr.split(":")
    raw = bytes.fromhex(host)
    if len(raw) == 4:
        return f"{socket.inet_ntop(socket.AF_INET, raw[::-1])}:{int(port, 16)}"
    words = b"".join(raw[i : i + 4][::-1] for i in range(0, 16, 4))
    return f"[{socket.inet_ntop(socket.AF_INET6, words)}]:{int(port, 16)}"


def _listening_sockets() -> set[str]:
    """``"<kind> <local address>"`` of every listening socket this process owns.

    Linux: kernel view — ``/proc/self/fd`` socket inodes matched against LISTEN rows of ``/proc/self/net/{tcp,tcp6}``
    and accepting rows of ``/proc/self/net/unix`` (covers sockets owned by C libraries too). Elsewhere: every live
    ``socket.socket`` with ``SO_ACCEPTCONN`` set.
    """
    out: set[str] = set()
    if sys.platform.startswith("linux"):
        inodes: set[str] = set()
        for fd in os.listdir("/proc/self/fd"):
            try:
                target = os.readlink(f"/proc/self/fd/{fd}")
            except OSError:
                continue
            if target.startswith("socket:["):
                inodes.add(target[len("socket:[") : -1])
        for kind in ("tcp", "tcp6"):
            with open(f"/proc/self/net/{kind}", encoding="ascii") as f:
                for row in f.read().splitlines()[1:]:
                    cols = row.split()
                    if cols[3] == "0A" and cols[9] in inodes:
                        out.add(f"tcp {_proc_addr(cols[1])}")
        with open("/proc/self/net/unix", encoding="utf-8", errors="replace") as f:
            for row in f.read().splitlines()[1:]:
                cols = row.split()
                if int(cols[3], 16) & _SO_ACCEPTCON and cols[6] in inodes:
                    out.add(f"unix {cols[7] if len(cols) > 7 else '<unnamed>'}")
        return out
    accept_opt = getattr(socket, "SO_ACCEPTCONN", None)
    for obj in gc.get_objects():
        if not isinstance(obj, socket.socket) or obj.fileno() == -1 or obj.type != socket.SOCK_STREAM:
            continue
        try:
            if accept_opt is not None:
                listening = bool(obj.getsockopt(socket.SOL_SOCKET, accept_opt))
            else:
                obj.getpeername()
                listening = False
        except OSError:
            listening = accept_opt is None
        if listening:
            name = obj.getsockname()
            if isinstance(name, tuple):
                host = f"[{name[0]}]" if ":" in name[0] else name[0]
                out.add(f"tcp {host}:{name[1]}")
            else:
                out.add(f"unix {name or '<unnamed>'}")
    return out


def _assert_single_loopback_tcp(bound: list[str]) -> None:
    """Fixture configures one ``tcp://127.0.0.1:0`` endpoint: assert exactly one loopback TCP address with port > 0."""
    assert len(bound) == 1, f"expected 1 bound loopback TCP listener, got {bound!r}"
    url = bound[0]
    assert url.startswith("tcp://127.0.0.1:"), f"expected loopback TCP listener, got {url!r}"
    port = int(url[len("tcp://127.0.0.1:") :])
    assert 1 <= port <= 65535, f"expected nonzero bound port, got {url!r}"


def _expected_listeners(bound: list[str]) -> set[str]:
    out = set()
    for url in bound:
        assert url.startswith("tcp://"), url
        out.add(f"tcp {url[len('tcp://') :]}")
    return out


def _task_shape(tasks: set[asyncio.Task[Any]], *, listeners: int) -> dict[str, str]:
    """``{task name: coroutine qualname}``; fails on a task whose coroutine lives in ``qmt_gateway.northbound``.

    Proactor accept tasks are not part of the shape: there must be exactly one per listening socket on a Proactor
    loop (``listeners``) and none elsewhere."""
    accepts = {t for t in tasks if getattr(t.get_coro(), "__qualname__", None) == _PROACTOR_ACCEPT_TASK}
    proactor = isinstance(asyncio.get_running_loop(), proactor_events.BaseProactorEventLoop)
    assert len(accepts) == (listeners if proactor else 0), sorted(t.get_name() for t in accepts)
    tasks = tasks - accepts
    shape: dict[str, str] = {}
    for task in tasks:
        coro: Any = task.get_coro()
        module = coro.cr_frame.f_globals.get("__name__", "") if getattr(coro, "cr_frame", None) else ""
        assert not module.startswith("qmt_gateway.northbound"), f"northbound task {task.get_name()} ({module})"
        assert not task.get_name().startswith("nb-"), f"northbound task {task.get_name()}"
        shape[task.get_name()] = getattr(coro, "__qualname__", repr(coro))
    assert len(shape) == len(tasks), f"duplicate task names: {sorted(t.get_name() for t in tasks)}"
    return shape


async def _settle(rounds: int = 5) -> None:
    for _ in range(rounds):
        await asyncio.sleep(0.01)


def _socket_files(root: Path) -> list[Path]:
    return [p for p in root.rglob("*") if stat.S_ISSOCK(p.lstat().st_mode)]


async def test_nb_pro_35_no_northbound_section_binds_nothing_new_and_keeps_task_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-PRO-35: a configuration without ``northbound`` started through the production entry
    (``load_entry_config`` → ``run_gateway``: signals → ``GatewayService.start`` → ``start_northbound``) listens only
    on the configured Agent endpoint — the kernel's listening-socket set grows by exactly the service's
    ``bound_addresses``, no unix socket is bound and no socket file appears; the extra asyncio tasks are exactly the
    pre-change set (:data:`BASELINE_TASKS`) and equal, by name and coroutine, those of a bare ``GatewayService.start``
    (the HEAD entry body); ``start_northbound`` ran once and returned ``None`` without constructing a hub or handle,
    no ``SIGHUP`` hook was installed and the ``SIGHUP`` disposition is unchanged. After the stop request every
    listener is released again."""
    # The process-wide log redaction filter would outlive this test (it opens no socket and starts no task).
    monkeypatch.setattr(gw_main, "install_process_log_redaction", lambda *_a, **_kw: None)
    loaded = gw_main.load_entry_config(str(_config_file(tmp_path)))
    assert loaded is not None and loaded.config.northbound is None
    cfg = loaded.config

    sock_before = _listening_sockets()
    tasks_before = set(asyncio.all_tasks())

    # HEAD-equivalent entry body: the service alone (hands off the lifecycle lock acquired by load_entry_config).
    try:
        bare = await GatewayService.start(
            cfg,
            account_provenance=loaded.provenance,
            lifecycle_lock=loaded.lifecycle_lock,
        )
    except BaseException:
        if loaded.lifecycle_lock is not None:
            loaded.lifecycle_lock.release()
        raise
    try:
        await _settle()
        _assert_single_loopback_tcp(bare.bound_addresses)
        bare_shape = _task_shape(set(asyncio.all_tasks()) - tasks_before, listeners=len(bare.bound_addresses))
        assert _listening_sockets() - sock_before == _expected_listeners(bare.bound_addresses)
    finally:
        await bare.stop(grace_s=0.2)
    await _settle()
    assert bare_shape == BASELINE_TASKS
    assert _listening_sockets() - sock_before == set()

    nb_results: list[object] = []
    services: list[GatewayService] = []
    stop_events: list[asyncio.Event] = []
    forbidden: list[str] = []
    real_start_nb = runtime.start_northbound
    real_service_start = GatewayService.start
    real_install = gw_main.install_shutdown_signals

    async def spy_start_nb(*a: Any, **kw: Any) -> Any:
        handle = await real_start_nb(*a, **kw)
        nb_results.append(handle)
        return handle

    async def spy_service_start(*a: Any, **kw: Any) -> GatewayService:
        svc = await real_service_start(*a, **kw)
        services.append(svc)
        return svc

    def spy_install(loop: asyncio.AbstractEventLoop, ev: asyncio.Event) -> None:
        stop_events.append(ev)
        real_install(loop, ev)

    def forbid(name: str) -> Callable[..., Any]:
        def _ctor(*_a: Any, **_kw: Any) -> Any:
            forbidden.append(name)
            raise AssertionError(f"{name} constructed without a northbound section")

        return _ctor

    monkeypatch.setattr(runtime, "start_northbound", spy_start_nb)
    monkeypatch.setattr(runtime, "NorthboundHub", forbid("NorthboundHub"))
    monkeypatch.setattr(runtime, "NorthboundHandle", forbid("NorthboundHandle"))
    monkeypatch.setattr(runtime, "install_sighup_reload", forbid("install_sighup_reload"))
    monkeypatch.setattr(GatewayService, "start", spy_service_start)
    monkeypatch.setattr(gw_main, "install_shutdown_signals", spy_install)

    loop = asyncio.get_running_loop()
    saved_signals = {sig: signal.getsignal(sig) for sig in _ENTRY_SIGNALS}
    guard = gw_main.StartupGuard("qmt-gateway")
    entry = asyncio.create_task(
        gw_main.run_gateway(cfg, account_provenance=loaded.provenance, guard=guard),
        name="test-entry",
    )
    try:
        for _ in range(1000):
            if guard.serving or entry.done():
                break
            await asyncio.sleep(0.01)
        assert guard.serving, f"entry did not reach serving: {entry.exception() if entry.done() else 'timeout'}"
        await _settle()

        assert forbidden == [] and nb_results == [None] and len(services) == 1 and len(stop_events) == 1
        _assert_single_loopback_tcp(services[0].bound_addresses)
        entry_shape = _task_shape(
            set(asyncio.all_tasks()) - tasks_before - {entry}, listeners=len(services[0].bound_addresses)
        )
        assert entry_shape == bare_shape == BASELINE_TASKS
        new_listeners = _listening_sockets() - sock_before
        assert new_listeners == _expected_listeners(services[0].bound_addresses)
        assert not any(s.startswith("unix ") for s in new_listeners)
        assert _socket_files(tmp_path) == []
        if hasattr(signal, "SIGHUP"):
            assert signal.getsignal(signal.SIGHUP) == saved_signals[signal.SIGHUP]

        stop_events[0].set()
        await asyncio.wait_for(entry, timeout=15.0)
    finally:
        if not entry.done():
            entry.cancel()
            await asyncio.gather(entry, return_exceptions=True)
        if sys.platform != "win32":
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(sig)
        for sig, handler in saved_signals.items():
            if signal.getsignal(sig) != handler and handler is not None:
                signal.signal(sig, handler)

    await _settle()
    assert forbidden == []
    assert _listening_sockets() - sock_before == set()
    assert set(asyncio.all_tasks()) - tasks_before == set()
    assert _socket_files(tmp_path) == []
