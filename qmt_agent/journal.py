# -*- coding: utf-8 -*-
"""DispatchJournal for exact-once passorder deduplication and sys.dispatch_status (Py3.6, §5.5)."""

from collections import deque
import threading

from qmt_agent.constants import (
    JOURNAL_DEADLINE,
    JOURNAL_DONE_ERR,
    JOURNAL_DONE_OK,
    JOURNAL_DROPPED_STALE,
    JOURNAL_STALE,
)

TERMINAL_JOURNAL_STATES = frozenset((
    JOURNAL_STALE,
    JOURNAL_DROPPED_STALE,
    JOURNAL_DEADLINE,
    JOURNAL_DONE_OK,
    JOURNAL_DONE_ERR,
))


class JournalEntry(object):
    __slots__ = (
        "key",
        "req_id",
        "sid",
        "conn_gen",
        "method",
        "state",
        "err_code",
        "err_msg",
        "result",
        "waiters",
        "t_recv_us",
        "t_start_us",
        "t_done_us",
        "callback_order_ref",
    )

    def __init__(self, key, req_id, sid, conn_gen, method, state, t_recv_us):
        self.key = key
        self.req_id = req_id
        self.sid = sid
        self.conn_gen = conn_gen
        self.method = method
        self.state = state
        self.err_code = None
        self.err_msg = None
        self.result = None
        self.waiters = []
        self.t_recv_us = t_recv_us
        self.t_start_us = None
        self.t_done_us = None
        # (local day, (local ID, broker ID)); None instead of the pair marks a split for that day.
        self.callback_order_ref = None

    def to_status_dict(self):
        d = {
            "state": self.state,
            "sid": self.sid,
            "t_recv_us": self.t_recv_us,
        }
        if self.t_done_us is not None:
            d["t_done_us"] = self.t_done_us
        if self.err_code is not None:
            d["err_code"] = self.err_code
        if self.err_msg is not None:
            d["err_msg"] = self.err_msg
        return d


class DispatchJournal(object):
    """Thread-safe bounded journal tracking place_order/cancel_order execution states."""

    def __init__(self, capacity=65536):
        self.lock = threading.Lock()
        self.capacity = int(capacity)
        self._map = {}
        self._order = deque()
        self.evicted = 0

    def get(self, key):
        return self._map.get(key)

    def put(self, key, state, req_id, sid, conn_gen, method, t_recv_us):
        """Must be called with self.lock held."""
        self._evict_if_needed()
        je = JournalEntry(key, req_id, sid, conn_gen, method, state, t_recv_us)
        self._map[key] = je
        self._order.append(key)
        return je

    def _evict_if_needed(self):
        if len(self._map) < self.capacity:
            return
        scanned = 0
        total = len(self._order)
        while len(self._map) >= self.capacity and self._order and scanned < total:
            oldest_key = self._order.popleft()
            scanned += 1
            entry = self._map.get(oldest_key)
            if entry is None:
                continue
            if entry.state in TERMINAL_JOURNAL_STATES:
                del self._map[oldest_key]
                self.evicted += 1
                return
            self._order.append(oldest_key)

    def snapshot_keys(self, keys):
        out = {}
        with self.lock:
            evicted = self.evicted
            for k in keys:
                je = self._map.get(k)
                if je is not None:
                    out[k] = je.to_status_dict()
        return evicted, out
