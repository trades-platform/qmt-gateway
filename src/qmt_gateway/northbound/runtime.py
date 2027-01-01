"""Northbound runtime assembly (design D20): atomic start, stop fence, ordered stop, 100 ms ticker.

Start (atomic admission): both admission pools closed → listeners built → ``await srv.start()`` one after the other
(each TLS / proxy-certificate snapshot is built inside its listener's ``start()``, still with admission closed; a
started listener accepts at OS level but refuses every connection with ``admission_closed``) → quote sink, account-
status consumer and ticker → startup grace armed → admission opened (one ``now`` for both). Any failure rolls back in
reverse (``hub.stop()`` over the listeners that did start) and re-raises, so a failed start never admits a session.

Stop: ``begin_shutdown()`` (synchronous fence; the entries call it from the signal callback) → ticker and SIGHUP
reloads cancelled → ``hub.stop()`` (every hub task cancelled and awaited, sinks/owners released, ``bye{server_stop}``,
listeners closed within ``grace_s``); total budget ``grace_s + 2 s``, after which the listeners are aborted.

Embedding contract: callers that use ``GatewayService`` directly must ``await handle.stop()`` before
``service.stop()`` (``GatewayService.stop()`` does not know about the northbound layer).
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from collections.abc import Callable, Iterable
from typing import Any

from qmt_gateway.clock import Clock
from qmt_gateway.config import GatewayConfig, validate_config
from qmt_gateway.northbound.hub import NbListener, NorthboundHub
from qmt_gateway.northbound.session import NbSessionStatus
from qmt_gateway.service import GatewayService

log = logging.getLogger("qmt_gateway.northbound.runtime")

TICK_INTERVAL_S = 0.1
STOP_EXTRA_BUDGET_S = 2.0
ROLLBACK_GRACE_S = 0.2
ABORT_TIMEOUT_S = 1.0


class NorthboundHandle:
    """Operator/entrypoint handle of a running northbound hub."""

    def __init__(self, hub: NorthboundHub, *, run_ticker: bool = True) -> None:
        self.hub = hub
        self.clock: Clock = hub.clock
        self.run_ticker = run_ticker
        self._ticker: asyncio.Task[None] | None = None
        self._started: list[NbListener] = []
        self._aux: set[asyncio.Task[Any]] = set()  # e.g. SIGHUP reloads; cancelled and awaited by stop()
        self._stop_task: asyncio.Task[None] | None = None

    # ---- lifecycle

    async def _start(self) -> None:
        """D20 order: admission closed → listeners built → ``start()`` each (TLS snapshots load there) → hooks +
        ticker → startup grace → admission open. Any failure rolls back in reverse and re-raises."""
        hub = self.hub
        hub.set_admission(False)
        try:
            for lst in hub.build_listeners():
                await lst.srv.start()
                self._started.append(lst)
            if hub.quote_channel is not None:
                await hub.quote_channel.start()
            hub.warn_lan_exposure()
            hub.fanout.attach()
            hub.service.telemetry.registry.add_collector(hub.collect_gauges)
            if self.run_ticker:
                self._ticker = asyncio.get_running_loop().create_task(self._run_ticker(), name="nb-ticker")
            now = self.clock.mono()
            hub.policy.arm_startup_grace(now)
            hub.open_admission(now)
        except BaseException:
            await self._rollback()
            raise

    async def _rollback(self) -> None:
        hub = self.hub
        hub.begin_shutdown()
        # Never-started listeners own nothing to release (a failing ``start()`` cleans up after itself).
        del hub.listeners[len(self._started) :]
        self._stop_task = asyncio.get_running_loop().create_task(self._stop(ROLLBACK_GRACE_S), name="nb-rollback")
        await asyncio.shield(self._stop_task)

    async def _run_ticker(self) -> None:
        while True:
            await asyncio.sleep(TICK_INTERVAL_S)
            try:
                self.hub.tick(self.clock.mono())
            except Exception:
                log.exception("northbound tick failed")

    def _own(self, task: asyncio.Task[Any]) -> None:
        self._aux.add(task)
        task.add_done_callback(self._aux.discard)

    @staticmethod
    async def _cancel(tasks: Iterable[asyncio.Task[Any]]) -> None:
        pending = [t for t in tasks if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    def begin_shutdown(self) -> None:
        """Synchronous, idempotent stop fence (call it from the signal callback before any await): admission closed,
        grace timers disarmed without a decision, new ``rpc_req`` → ``E_BUSY{stopping}``."""
        self.hub.begin_shutdown()

    async def stop(self, grace_s: float = 2.0) -> None:
        """Fence → cancel ticker, SIGHUP reloads and every hub-owned task and await them → detach sinks/owners →
        ``bye{server_stop}`` → close listeners (drain within ``grace_s``, then abort). Total budget ``grace_s + 2 s``.
        Idempotent; concurrent callers wait for the same stop (it also completes if a caller is cancelled)."""
        self.begin_shutdown()
        if self._stop_task is None:
            self._stop_task = asyncio.get_running_loop().create_task(self._stop(grace_s), name="nb-stop")
        await asyncio.shield(self._stop_task)

    async def _stop(self, grace_s: float) -> None:
        t, self._ticker = self._ticker, None
        await self._cancel([t] if t is not None else [])
        await self._cancel(self._aux)
        budget = grace_s + STOP_EXTRA_BUDGET_S
        try:
            # Not wait_for(): on CPython 3.11 it runs hub.stop() in an extra, unnamed task; the timeout scope keeps
            # the whole ordered stop inside this nb-stop / nb-rollback task on every version.
            async with asyncio.timeout(budget):
                await self.hub.stop(grace_s)
            return
        except TimeoutError:
            log.error("northbound stop exceeded its %.1f s budget; aborting the listeners", budget)
        except Exception:
            log.exception("northbound stop failed; aborting the listeners")
        for lst in reversed(self.hub.listeners):
            try:
                await asyncio.wait_for(lst.srv.stop(0.0), timeout=ABORT_TIMEOUT_S)
            except Exception:
                log.exception("northbound listener abort failed for %s", lst.url)
        if self.hub.quote_channel is not None:
            try:
                await asyncio.wait_for(self.hub.quote_channel.stop(0.0), timeout=ABORT_TIMEOUT_S)
            except Exception:
                log.exception("northbound quote channel abort failed")

    # ---- operations

    async def reload_tls(self, *, revoke_inflight: bool = False) -> dict[str, bool]:
        """Reload every ``tls``/``wss`` context holder and every proxy-certificate holder independently; returns
        ``{listener URL (as in bound_addresses): published}``. A failed holder keeps its previous material and
        generation (``TLS_RELOAD_FAILED``). ``revoke_inflight=True`` (revocation, D12): each holder that published
        raises its own ``min_admissible_tls_gen`` and aborts its older-generation pre-ACTIVE connections."""
        return await self.hub.reload_tls(revoke_inflight=revoke_inflight)

    def close_sessions(
        self, *, strategy_id: str | None = None, client_cert_sha256: str | None = None, reason: str = "revoked"
    ) -> int:
        """Revocation (D12): ``client_cert_sha256`` joins the revocation set (4096 entries, never evicted; a new
        fingerprint on a full set raises ``GatewayError(E_BUSY)`` without any state change); matching ACTIVE sessions
        get ``bye{E_SESSION_CLOSED, revoked}``, matching pre-ACTIVE connections are aborted. The filters are a union:
        a connection matches if its strategy is ``strategy_id`` OR its client certificate fingerprint is
        ``client_cert_sha256``; neither given → 0. Returns the number of connections closed."""
        return self.hub.close_sessions(strategy_id=strategy_id, client_cert_sha256=client_cert_sha256, reason=reason)

    def clear_revoked(self, fingerprints: Iterable[str]) -> int:
        """Remove fingerprints from the revocation set (after the CRL covers them); returns how many were present."""
        return self.hub.clear_revoked(fingerprints)

    def sessions_status(self) -> list[NbSessionStatus]:
        return self.hub.sessions_status()

    def metrics_snapshot(self) -> dict[str, float]:
        return self.hub.metrics_snapshot()

    @property
    def bound_addresses(self) -> list[str]:
        return self.hub.bound_addresses

    def tick(self) -> None:
        """One ticker step (tests with ``run_ticker=False`` drive it with a FakeClock)."""
        self.hub.tick(self.clock.mono())


async def start_northbound(
    service: GatewayService,
    cfg: GatewayConfig,
    *,
    clock: Clock | None = None,
    run_ticker: bool = True,
) -> NorthboundHandle | None:
    """Start the northbound layer on top of a started ``GatewayService``; ``None`` when no listener is configured.

    ``clock`` defaults to ``service.clock`` (FakeClock tests stay consistent); ``run_ticker=False`` leaves every
    time-driven behaviour to :meth:`NorthboundHandle.tick`. On failure everything started so far is rolled back and
    the error is re-raised (no session was admitted). Embedding contract: ``await handle.stop()`` before
    ``service.stop()`` — ``GatewayService.stop()`` does not know about the northbound layer.

    ``cfg`` is validated again here (``validate_config``) before anything is built: a programmatically constructed
    configuration that bypassed ``load_config`` (e.g. a plaintext non-loopback listener, ``wan`` without mTLS /
    TLS 1.3) fails with ``ConfigError`` before any socket exists.
    """
    validate_config(cfg)
    nb = cfg.northbound
    if nb is None or not nb.listeners:
        return None
    hub = NorthboundHub(service, cfg, clock=clock or service.clock)
    handle = NorthboundHandle(hub, run_ticker=run_ticker)
    await handle._start()
    return handle


def _no_sighup() -> None:
    return None


def install_sighup_reload(loop: asyncio.AbstractEventLoop, handle: NorthboundHandle) -> Callable[[], None]:
    """Entry hook (D20): POSIX ``SIGHUP`` → ``handle.reload_tls()`` over every TLS / proxy-certificate holder (rolling
    reload, never ``revoke_inflight``). Returns the idempotent remover — call it before ``await handle.stop()``; it
    also cancels reloads still in flight and leaves ``SIGHUP`` ignored (removing a loop signal handler restores the
    default action, which would terminate the stopping process). No-op on Windows and on event loops without
    signal-handler support."""
    if sys.platform != "win32":
        sighup = signal.SIGHUP
        tasks: set[asyncio.Task[dict[str, bool]]] = set()
        removed = False

        def _done(task: asyncio.Task[dict[str, bool]]) -> None:
            tasks.discard(task)
            if not task.cancelled() and task.exception() is not None:
                log.error("SIGHUP TLS reload failed: %r", task.exception())

        def _on_sighup() -> None:
            log.info("SIGHUP received: reloading northbound TLS material")
            task = loop.create_task(handle.reload_tls(), name="nb-sighup-reload")
            tasks.add(task)
            task.add_done_callback(_done)
            handle._own(task)  # stop() also cancels and awaits a reload still running

        def _remove() -> None:
            nonlocal removed
            if removed:
                return
            removed = True
            try:
                loop.remove_signal_handler(sighup)
            except (RuntimeError, ValueError):
                log.debug("SIGHUP handler already gone (loop closed)")
            try:
                signal.signal(sighup, signal.SIG_IGN)
            except ValueError:  # not the main thread: the loop could not have installed the handler either
                log.debug("SIGHUP disposition left unchanged (not the main thread)")
            for task in list(tasks):
                task.cancel()

        try:
            loop.add_signal_handler(sighup, _on_sighup)
        except NotImplementedError:
            log.warning("event loop has no signal-handler support; SIGHUP TLS reload disabled")
            return _no_sighup
        return _remove
    return _no_sighup
