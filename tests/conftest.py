"""Pytest session setup — configure WindowsSelectorEventLoopPolicy and isolate process state."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
import sys
import threading
import warnings

import pytest

if sys.platform == "win32":
    _policy_cls = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if _policy_cls is not None:
        asyncio.set_event_loop_policy(_policy_cls())


@pytest.fixture(autouse=True)
def _isolate_process_state() -> Iterator[None]:
    """Restore sys.getswitchinterval(), clean up sys._qgw_agents, and warn on leaked threads."""
    before_iv = sys.getswitchinterval()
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
    if sys.getswitchinterval() != before_iv:
        sys.setswitchinterval(before_iv)

    leaked = [
        t
        for t in threading.enumerate()
        if t.is_alive() and (t.name.startswith("qgw-") or t.name.startswith("mock-"))
    ]
    if leaked:
        for t in leaked:
            t.join(2.0)
        still_alive = [t.name for t in leaked if t.is_alive()]
        if still_alive:
            warnings.warn(f"Leaked agent/mock threads after test: {still_alive}", RuntimeWarning, stacklevel=1)
