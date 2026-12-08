"""The README northbound SDK example runs as documented (T-NB-DOC-04, tasks §19.3).

The python block under ``### 5. Minimal SDK client`` is executed verbatim except for the substitution rule stated in
the README comment right above it: the URL literal ``tcp://127.0.0.1:7201`` becomes the test listener's ephemeral
loopback address, ``QGW_STRAT_ALPHA1_SECRET`` is set to the test secret and the working directory is a temporary
directory. The example calls ``asyncio.run`` itself, so the Gateway (``NbHarness``: service + northbound hub +
scripted QMT Agent) runs on its own event loop in a helper thread.
"""

from __future__ import annotations

import asyncio
import json
import re
import threading
from pathlib import Path
from types import TracebackType
from typing import Any

import pytest

from tests.helpers.nb_harness import STOCK, NbHarness

REPO_ROOT = Path(__file__).resolve().parents[2]
README = REPO_ROOT / "README.md"
SECTION = "### 5. Minimal SDK client"
DOC_URL = "tcp://127.0.0.1:7201"


def _readme_sdk_block(text: str) -> str:
    """The first fenced ``python`` block of the README SDK section."""
    lines = text.splitlines()
    start = lines.index(SECTION)
    fence = next(i for i in range(start + 1, len(lines)) if lines[i].startswith("```"))
    assert lines[fence] == "```python"
    assert not any(ln.startswith("#") for ln in lines[start + 1 : fence]), "SDK block left its README section"
    end = next(i for i in range(fence + 1, len(lines)) if lines[i] == "```")
    return "\n".join(lines[fence + 1 : end]) + "\n"


class _GatewayThread:
    """``NbHarness`` on a private event loop in a helper thread (started in ``__enter__``, stopped in ``__exit__``)."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.url = ""
        self.secret = ""
        self.agent_orders: list[dict[str, Any]] = []
        self.error: BaseException | None = None
        self._ready = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop: asyncio.Event | None = None
        self._thread = threading.Thread(target=lambda: asyncio.run(self._main()), name="doc04-gateway", daemon=True)

    def __enter__(self) -> _GatewayThread:
        self._thread.start()
        assert self._ready.wait(20), "gateway thread did not start"
        if self.error is not None:
            raise self.error
        return self

    def __exit__(self, et: type[BaseException] | None, ev: BaseException | None, tb: TracebackType | None) -> None:
        if self._loop is not None and self._stop is not None:
            self._loop.call_soon_threadsafe(self._stop.set)
        self._thread.join(20)
        assert not self._thread.is_alive(), "gateway thread did not stop"
        if self.error is not None and et is None:
            raise self.error

    async def _main(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        try:
            async with NbHarness(self.tmp_path) as h:
                self.url = h.url()
                self.secret = h.secret("alpha1")
                self._ready.set()
                await self._stop.wait()
                assert h.agent is not None
                self.agent_orders = [p for _, m, p in h.agent.rpc_reqs if m == "place_order"]
        except BaseException as exc:
            self.error = exc
        finally:
            self._ready.set()


def test_nb_doc_04_readme_sdk_example_runs_on_loopback_tcp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-DOC-04: the README SDK example runs unchanged (apart from the documented substitutions) against a loopback
    ``tcp://`` Gateway: ``wait_ready`` returns (``LIVE``), the order reaches the scripted QMT Agent, the result is
    printed and ``close()`` leaves the persisted cursor file in the working directory."""
    code = _readme_sdk_block(README.read_text(encoding="utf-8"))
    assert code.count(DOC_URL) == 1 and code.rstrip().endswith("asyncio.run(main())")
    work = tmp_path / "strategy"
    work.mkdir()
    with _GatewayThread(tmp_path) as gw:
        assert gw.url.startswith("tcp://127.0.0.1:")
        monkeypatch.setenv("QGW_STRAT_ALPHA1_SECRET", gw.secret)
        monkeypatch.chdir(work)
        exec(compile(code.replace(DOC_URL, gw.url), str(README), "exec"), {"__name__": "__main__"})
    out = capsys.readouterr().out
    m = re.search(r"^order (\d+) (\S+)$", out, re.M)
    assert m is not None, out
    (order,) = gw.agent_orders
    assert (order["symbol"], order["volume"], order["price"]) == ("600000.SH", 100, 10.23)
    store = json.loads((work / "alpha1_seq.json").read_text(encoding="utf-8"))
    assert store["v"] == 1 and store["strategy_id"] == "alpha1" and set(store["accounts"]) == {STOCK}
