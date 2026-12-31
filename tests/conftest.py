"""Pytest session setup — isolate process-wide agent registry state and flag leaked qgw-* threads."""

from __future__ import annotations

from collections.abc import Iterator
import asyncio
import os
from pathlib import Path
import sys
import threading
import warnings

import pytest

from tests.helpers.pki import pki  # noqa: F401  (session-scoped runtime test PKI fixture)

_ZMQ_SELECTOR_FILES = frozenset(
    {
        "test_nb_zmq_caps.py",
        "test_nb_zmq_session.py",
        "test_nb_qch.py",
        "test_nb_sdk_zmq.py",
        "test_nb_zmq_e2e.py",
    }
)
# Tests inside the ZMQ files that intentionally validate non-ZMQ or Proactor-rejection behavior
# and MUST still run under the default Windows ProactorEventLoop CI job.
_ZMQ_PROACTOR_OK_TESTS = frozenset(
    {
        "test_zmq_proactor_event_loop_rejected_with_config_error",
        "test_sdk_zmq_proactor_loop_fails_fast_without_hang",
        "test_nb_zmq_21_non_zmq_runtime_never_loads_zmq",
        "test_nb_zmq_60_plaintext_remote_rejected_at_construction",
        "test_nb_zmq_61_missing_pyzmq_permanent_config_error",
        "test_nb_zmq_62_curve_session_rejects_cert_sha256_binding",
    }
)


def is_win_proactor_run() -> bool:
    """True on Windows when running under the default ProactorEventLoop (QGW_WIN_LOOP != 'selector')."""
    return sys.platform == "win32" and os.environ.get("QGW_WIN_LOOP", "").lower() != "selector"


def pytest_configure(config: pytest.Config) -> None:
    """Keep every gateway offline, including those in child processes.

    Also allow Windows CI to run a dedicated SelectorEventLoop job via QGW_WIN_LOOP=selector.
    """
    os.environ["QGW_CALENDAR_SYNC"] = "off"
    config.addinivalue_line(
        "markers",
        "trading_days(*open, closed=()): days the official calendar knows; any other weekday stays unknown",
    )
    config.addinivalue_line(
        "markers",
        "zmq_selector: ZMQ async runtime test requiring WindowsSelectorEventLoopPolicy on Windows",
    )
    if sys.platform == "win32" and os.environ.get("QGW_WIN_LOOP", "").lower() == "selector":
        policy = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
        if policy is not None:
            asyncio.set_event_loop_policy(policy())


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip Selector-only ZMQ runtime tests on Windows Proactor while keeping Proactor negative tests active."""
    if not is_win_proactor_run():
        return
    skip_selector = pytest.mark.skip(
        reason="ZMQ async runtime requires WindowsSelectorEventLoopPolicy on Windows (run with QGW_WIN_LOOP=selector)"
    )
    for item in items:
        fname = Path(str(item.path)).name
        orig_name = getattr(item, "originalname", item.name)
        if item.get_closest_marker("zmq_selector") is not None:
            item.add_marker(skip_selector)
            continue
        if fname in _ZMQ_SELECTOR_FILES and orig_name not in _ZMQ_PROACTOR_OK_TESTS:
            item.add_marker(skip_selector)
            continue
        if fname == "test_nb_transport_matrix.py" and "[zmq+" in item.nodeid:
            item.add_marker(skip_selector)
            continue
        if orig_name == "test_nb_qch_30_split_1000_sessions_cpu_lte_multiplexed":
            item.add_marker(skip_selector)


@pytest.fixture(autouse=True)
def _official_calendar(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    mark = request.node.get_closest_marker("trading_days")
    if mark is not None:
        from qmt_gateway.core.exchange_calendar import ExchangeCalendar

        days = dict.fromkeys(mark.args, True) | dict.fromkeys(mark.kwargs.get("closed", ()), False)
        monkeypatch.setattr(ExchangeCalendar, "is_open", lambda _self, day: days.get(day))


@pytest.fixture(autouse=True)
def _isolate_process_state() -> Iterator[None]:
    """Clean up sys._qgw_agents and warn on leaked qgw-* threads (e.g. gateway npipe reactors)."""
    yield
    reg = getattr(sys, "_qgw_agents", None)
    if isinstance(reg, dict) and reg:
        for aid in list(reg.keys()):
            rt = reg.pop(aid, None)
            if rt is not None:
                try:
                    rt.stop_sync("conftest_cleanup", timeout_s=2.0)
                except Exception:
                    pass

    leaked = [t for t in threading.enumerate() if t.is_alive() and t.name.startswith("qgw-")]
    if leaked:
        for t in leaked:
            t.join(2.0)
        still_alive = [t.name for t in leaked if t.is_alive()]
        if still_alive:
            warnings.warn(f"Leaked qgw-* threads after test: {still_alive}", RuntimeWarning, stacklevel=1)
