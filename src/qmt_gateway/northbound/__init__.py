"""Northbound (strategy-facing) protocol layer: session hub, handshake, RPC, fan-out, policies (design §20).

Entry point: :func:`qmt_gateway.northbound.runtime.start_northbound`. Module map:

* ``session``   — ``NbSession`` state machine, tasks, ordered graceful close.
* ``handshake`` — challenge / hello checks / hello_ack (D9).
* ``hub``       — ``NorthboundHub``: transport ``ServerHandler``, admission pools, duplicate-session hand-off (D12),
  heartbeats, ``tick()`` (D20).
* ``rpc``       — static method table + ``NbRpcDispatcher``.
* ``events``    — ``StrategyEventSink``, epoch/cursor table, replay pump (D13).
* ``fanout``    — ``NbQuoteFanout`` and ``AccountStatusProjector`` (D14).
* ``policy``    — ``DisconnectPolicy`` (D15).
* ``errors`` / ``limits`` / ``metrics`` — error exit, token buckets, metric catalog.
* ``runtime``   — ``start_northbound`` / ``NorthboundHandle`` (D20).
"""
