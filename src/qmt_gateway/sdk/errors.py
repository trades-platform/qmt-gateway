"""SDK error types (design D21).

* :class:`~qmt_gateway.errors.GatewayError` (re-exported) — server errors (``rpc_resp.e``) and local RPC outcomes;
  trade calls carry ``data["outcome"]`` = ``"not_sent"`` / ``"unknown"``.
* :class:`~qmt_gateway.errors.ConfigError` (re-exported) — invalid constructor arguments (permanent, never retried).
* :class:`SdkUsageError` — an API called where it cannot work (``wait_ready()``/``close()``/``wait_closed()`` inside a
  handler, ``start()`` twice, ...).
* :class:`SeqStoreError` — cursor store locked by another client, corrupt, owned by another strategy/gateway, or a
  failed write (the client then fails closed).
* :class:`ClientFailedError` — raised by ``wait_ready()``/``wait_closed()`` once the client entered ``FAILED``;
  ``reason`` is the failure detail (``no_progress``, ``event_too_large``, ``handler_error``, ``seq_store``, ...) and
  ``__cause__`` the original exception, if any.
* :class:`SeqStoreFailedError` — the ``ClientFailedError`` of every ``FAILED("seq_store")`` (runtime flush failure,
  failed final snapshot in ``close()``, verified ``hello_ack`` of another gateway than the store); it is also a
  :class:`SeqStoreError`, so ``except SeqStoreError`` catches it as well.
"""

from __future__ import annotations

from qmt_gateway.errors import ConfigError, GatewayError


class SdkUsageError(RuntimeError):
    """The SDK API was used in a context where it cannot complete."""


class SeqStoreError(Exception):
    """Cursor store problem (locked, corrupt, foreign strategy/gateway, write failure)."""


class ClientFailedError(Exception):
    """The client stopped permanently (state ``FAILED``); ``reason`` names the cause."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"client failed: {reason}" + (f" ({detail})" if detail else ""))
        self.reason = reason
        self.detail = detail


class SeqStoreFailedError(ClientFailedError, SeqStoreError):
    """``FAILED`` because of the cursor store (``reason == "seq_store"``; ``__cause__`` = the original error)."""

    def __init__(self, detail: str = "") -> None:
        super().__init__("seq_store", detail)


__all__ = ["ClientFailedError", "ConfigError", "GatewayError", "SdkUsageError", "SeqStoreError", "SeqStoreFailedError"]
