"""Hub-level TLS hot reload and client-certificate revocation (design D5/D12/D20, doc §20.4).

``NorthboundHub`` delegates ``reload_tls`` / ``close_sessions`` / ``clear_revoked`` and the ``tls_reload_check_s``
change detection of its ``tick()`` to :class:`NbTlsOps`.

* Every reload (explicit, ``SIGHUP``, polling) covers all material holders: the ``TlsContextHolder`` of each
  ``tls``/``wss`` listener and the ``ProxyCertHolder`` of each loopback ``ws`` proxy listener with
  ``proxy.cert_files``. Holders reload concurrently and independently; the result maps each listener URL to whether
  that holder published new material. A failed holder keeps its previous snapshot and generation and raises
  ``TLS_RELOAD_FAILED`` itself (rate limited per error category).
* ``revoke_inflight=True``: the intent is recorded with the holder's reload request (kept when requests coalesce or
  the caller is cancelled). In the very event-loop step in which a ``TlsContextHolder`` publishes the build covering
  it — before any waiter resumes — its own ``min_admissible_tls_gen`` is raised and every connection of that holder
  handshaken with an older generation that is not ``ACTIVE`` yet (TLS gates, ``wss`` upgrades, ``PREAUTH*``
  sessions) is aborted — never counted as an authentication failure, never a disconnect-policy event.
  Proxy-certificate candidates take no part in the fence.
* ``close_sessions`` registers the fingerprint in the bounded, never-evicting revocation set first (a full set
  rejects a new fingerprint with ``E_BUSY`` before any state changes), then evicts matching ``ACTIVE`` sessions with
  ``bye{E_SESSION_CLOSED, revoked}`` as the last HI frame (``terminal_kind="revoked"`` → disconnect policy applies) and
  aborts matching pre-``ACTIVE`` connections.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from qmt_gateway.constants import E_SESSION_CLOSED
from qmt_gateway.northbound.session import PREAUTH_STATES, TK_REVOKED, NbState
from qmt_gateway.transport.tcp import TcpServerTransport
from qmt_gateway.transport.tls import ProxyCertHolder, TlsContextHolder
from qmt_gateway.transport.ws import WsServerTransport

if TYPE_CHECKING:
    from qmt_gateway.northbound.hub import NorthboundHub

log = logging.getLogger("qmt_gateway.northbound.tls")

REVOKE_REASON = "revoked"
_FP_RE = re.compile(r"[0-9a-f]{64}")


def normalize_fingerprint(fingerprint: str) -> str:
    """Lowercase hex SHA-256 of a certificate's DER; the colon-separated upper-case form printed by
    ``openssl x509 -fingerprint -sha256`` is accepted too."""
    fp = fingerprint.strip().replace(":", "").lower()
    if not _FP_RE.fullmatch(fp):
        raise ValueError("client_cert_sha256 must be a SHA-256 fingerprint (64 hex digits)")
    return fp


@dataclass(frozen=True, slots=True)
class MaterialHolder:
    """One reloadable material holder; ``url`` (the listener's bound URL) is its key in ``reload_tls`` results."""

    url: str
    srv: TcpServerTransport
    holder: TlsContextHolder | ProxyCertHolder


class NbTlsOps:
    def __init__(self, hub: NorthboundHub) -> None:
        self.hub = hub
        self.check_s = float(hub.nb_cfg.tls_reload_check_s)
        self._next_check: float | None = hub.clock.mono() + self.check_s if self.check_s > 0 else None
        self._poll_task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------------ holders

    def holders(self) -> list[MaterialHolder]:
        out: list[MaterialHolder] = []
        for lst in self.hub.listeners:
            srv = lst.srv
            if not isinstance(srv, TcpServerTransport):
                continue
            if srv.tls_holder is not None:
                out.append(MaterialHolder(srv.bound_address, srv, srv.tls_holder))
            if isinstance(srv, WsServerTransport) and srv.proxy_cert_holder is not None:
                out.append(MaterialHolder(srv.bound_address, srv, srv.proxy_cert_holder))
        return out

    # ------------------------------------------------------------------ reload (D5/D12)

    async def reload_tls(self, *, revoke_inflight: bool = False) -> dict[str, bool]:
        targets = self.holders()
        if not targets:
            return {}
        oks = await asyncio.gather(*(self._reload_one(t, revoke_inflight) for t in targets))
        result = {t.url: ok for t, ok in zip(targets, oks, strict=True)}
        log.info(
            "northbound TLS material reload (revoke_inflight=%s): %s",
            revoke_inflight,
            ", ".join(f"{url}={'ok' if ok else 'failed'}" for url, ok in result.items()),
        )
        return result

    async def _reload_one(self, t: MaterialHolder, revoke_inflight: bool) -> bool:
        holder = t.holder
        revoke = revoke_inflight and isinstance(holder, TlsContextHolder)
        if isinstance(holder, TlsContextHolder):
            # The fence runs inside the holder's publishing step (same loop callback as the snapshot swap), so no
            # older-generation handshake can reach ACTIVE between the new generation and the raised floor.
            holder.fence_hook = functools.partial(self._fence, t.srv, holder, t.url)
        try:
            return await holder.reload(revoke_inflight=revoke)
        except Exception:
            log.exception("TLS material reload crashed for %s", t.url)
            return False

    def _fence(self, srv: TcpServerTransport, holder: TlsContextHolder, url: str) -> None:
        """Synchronous revocation fence of one holder: raise its floor, then abort its older-generation
        pre-ACTIVE connections (gates and pre-handler upgrades in the transport, ``PREAUTH*`` sessions here)."""
        floor = holder.raise_min_admissible()
        n = srv.sweep_tls_generation()
        for s in self.hub.sessions():
            gen = s.security.tls_gen
            if s.state in PREAUTH_STATES and s.security.tls_holder is holder and gen is not None and gen < floor:
                s.close(REVOKE_REASON, kind=TK_REVOKED)
                n += 1
        if n:
            log.warning("TLS revocation reload aborted %d pre-ACTIVE connection(s) on %s", n, url)

    # ------------------------------------------------------------------ revocation set (D12)

    def close_sessions(
        self, *, strategy_id: str | None = None, client_cert_sha256: str | None = None, reason: str = REVOKE_REASON
    ) -> int:
        """Revoke and close; filters are a union: a connection matches if its strategy equals ``strategy_id`` OR its
        client certificate fingerprint equals ``fp`` (so no ACTIVE session presenting ``fp`` survives, whatever its
        strategy). Returns the number of connections closed. Raises ``GatewayError(E_BUSY)`` (no state change) when
        the set is full and ``fp`` is new."""
        if reason != REVOKE_REASON:
            raise ValueError("close_sessions supports reason='revoked' only")
        fp = normalize_fingerprint(client_cert_sha256) if client_cert_sha256 else None
        hub = self.hub
        if fp is not None:
            hub.revoked_fps.add(fp)
        if strategy_id is None and fp is None:
            return 0
        n = 0
        for s in hub.sessions():
            if s.state is NbState.CLOSED:
                continue
            by_strategy = strategy_id is not None and s.strategy_id == strategy_id
            if not by_strategy and (fp is None or s.security.client_cert_sha256 != fp):
                continue
            if s.state is NbState.ACTIVE:
                hub.evict(s, TK_REVOKED, hub._bye(s, E_SESSION_CLOSED, REVOKE_REASON))
            else:
                s.close(REVOKE_REASON, kind=TK_REVOKED)
            n += 1
        if fp is not None:
            for lst in hub.listeners:
                if isinstance(lst.srv, TcpServerTransport):
                    n += lst.srv.sweep_client_cert(fp)
        if n:
            log.warning(
                "northbound revocation closed %d connection(s) (strategy filter=%s, fingerprint filter=%s)",
                n,
                strategy_id is not None,
                fp is not None,
            )
        elif fp is not None:
            log.info("northbound revocation registered a client certificate fingerprint (no matching connection)")
        return n

    def clear_revoked(self, fingerprints: Iterable[str]) -> int:
        items = [fingerprints] if isinstance(fingerprints, str) else list(fingerprints)
        return self.hub.revoked_fps.discard_many(f.strip().replace(":", "") for f in items)

    # ------------------------------------------------------------------ change detection (tick)

    def tick(self, now: float) -> None:
        """Every ``tls_reload_check_s`` (0 = off): if any holder's material files changed since its last capture,
        reload all holders (one polling reload in flight at a time)."""
        nxt = self._next_check
        if nxt is None or now < nxt or self.hub.stopping:
            return
        self._next_check = now + self.check_s
        task = self._poll_task
        if task is not None and not task.done():
            return
        changed = [t.url for t in self.holders() if not t.holder.stopped and t.holder.files_changed()]
        if not changed:
            return
        log.info("TLS material change detected on %s; reloading every holder", ", ".join(changed))
        self._poll_task = asyncio.get_running_loop().create_task(self._poll_reload(), name="nb-tls-poll-reload")

    async def _poll_reload(self) -> None:
        try:
            await self.reload_tls()
        except Exception:
            log.exception("polling TLS reload failed")

    @property
    def poll_reloading(self) -> bool:
        """A reload triggered by change detection is still running."""
        task = self._poll_task
        return task is not None and not task.done()

    async def stop(self) -> None:
        task, self._poll_task = self._poll_task, None
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
