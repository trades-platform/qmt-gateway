"""Pytest session setup — isolate process-wide agent registry state and flag leaked qgw-* threads."""

from __future__ import annotations

from collections.abc import Iterator
import sys
import threading
import warnings

import pytest

from tests.helpers.pki import pki  # noqa: F401  (session-scoped runtime test PKI fixture)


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
