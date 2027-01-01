"""Background Agent RTT pinger (every 3000ms, ring of 20 samples, paused during Agent bench, §5.5)."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
import logging
import math
import time

from qmt_gateway.constants import E_INTERNAL
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.telemetry import set_origin
from qmt_gateway.web.views import WORKBENCH_CALLER, PingView

log = logging.getLogger("qmt_gateway.web.pinger")

PING_INTERVAL_S: float = 3.0
PING_TIMEOUT_S: float = 2.0
PING_RING_SIZE: int = 20


class AgentPinger:
    """Periodically measures sys.ping RTT for each connected Agent."""

    def __init__(
        self,
        svc: GatewayService,
        *,
        is_agent_benching: Callable[[str], bool],
        interval_s: float = PING_INTERVAL_S,
        timeout_s: float = PING_TIMEOUT_S,
    ) -> None:
        self._svc = svc
        self._is_agent_benching = is_agent_benching
        self._interval_s = interval_s
        self._timeout_s = timeout_s
        self._samples: dict[str, deque[int]] = {}
        self._latest: dict[str, PingView] = {}
        self._last_attempt: dict[str, float] = {}
        self._task: asyncio.Task[None] | None = None
        self._running: bool = False

    def get(self, agent_id: str) -> PingView | None:
        return self._latest.get(agent_id)

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.get_running_loop().create_task(self._loop(), name="wb-pinger")

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _loop(self) -> None:
        set_origin("diag")
        try:
            while self._running:
                try:
                    now_m = time.perf_counter()
                    statuses = self._svc.agents_status()
                    for st in statuses:
                        if not self._running:
                            break
                        aid = st.agent_id
                        if not st.connected:
                            self._last_attempt.pop(aid, None)
                            continue
                        if self._is_agent_benching(aid):
                            continue
                        prev = self._last_attempt.get(aid)
                        if prev is not None and (now_m - prev) < self._interval_s:
                            continue
                        self._last_attempt[aid] = time.perf_counter()
                        await self._ping_once(aid)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("unexpected error in agent pinger loop")
                await asyncio.sleep(0.25)
        except asyncio.CancelledError:
            pass

    async def _ping_once(self, agent_id: str) -> None:
        dq = self._samples.setdefault(agent_id, deque(maxlen=PING_RING_SIZE))
        t0 = time.perf_counter_ns()
        try:
            await self._svc.diag_rpc(
                WORKBENCH_CALLER,
                "sys.ping",
                agent_id=agent_id,
                timeout_s=self._timeout_s,
            )
            rtt_us = max(1, (time.perf_counter_ns() - t0) // 1_000)
            dq.append(rtt_us)
            p50 = _p50(dq)
            self._latest[agent_id] = PingView(
                last_rtt_us=rtt_us,
                p50_rtt_us=p50,
                samples=len(dq),
                ok=True,
                error_code=None,
                ts_us=self._svc.now_us(),
            )
        except GatewayError as exc:
            self._latest[agent_id] = PingView(
                last_rtt_us=None,
                p50_rtt_us=_p50(dq),
                samples=len(dq),
                ok=False,
                error_code=exc.code,
                ts_us=self._svc.now_us(),
            )
        except Exception:
            log.exception("unexpected pinger error on %s", agent_id)
            self._latest[agent_id] = PingView(
                last_rtt_us=None,
                p50_rtt_us=_p50(dq),
                samples=len(dq),
                ok=False,
                error_code=E_INTERNAL,
                ts_us=self._svc.now_us(),
            )


def _p50(samples: deque[int]) -> int | None:
    if not samples:
        return None
    s = sorted(samples)
    return s[max(0, math.ceil(0.5 * len(s)) - 1)]
