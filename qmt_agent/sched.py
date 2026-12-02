# -*- coding: utf-8 -*-
"""Threaded dual-priority scheduler for qmt_agent (Python 3.6 compatible, §3.9, §5.9)."""

from collections import OrderedDict, deque
import threading


class ThreadedDualPriorityScheduler(object):
    """Per-connection HI FIFO + LO coalescing OrderedDict scheduler backed by threading.Condition."""

    __slots__ = (
        "cv",
        "hi",
        "hi_bytes",
        "hi_max",
        "lo",
        "lo_max_keys",
        "coalesced",
        "lo_evicted",
        "closed",
        "_inbox_lock",
        "_whole_inbox",
    )

    def __init__(self, hi_max_bytes=33554432, lo_max_keys=10000):
        self.cv = threading.Condition(threading.Lock())
        self.hi = deque()
        self.hi_bytes = 0
        self.hi_max = int(hi_max_bytes)
        self.lo = OrderedDict()
        self.lo_max_keys = int(lo_max_keys)
        self.coalesced = 0
        self.lo_evicted = 0
        self.closed = False
        self._inbox_lock = threading.Lock()
        self._whole_inbox = {}

    def push_hi(self, item, size_bytes):
        """Append a HI item. Returns False if hi_bytes exceeds hi_max (caller disconnects outside lock)."""
        with self.cv:
            if self.closed:
                return True
            self.hi.append((item, int(size_bytes)))
            self.hi_bytes += int(size_bytes)
            ok = self.hi_bytes <= self.hi_max
            self.cv.notify()
            return ok

    def push_lo(self, key, item):
        """Insert or update LO item in-place (O(1)), preserving queue position."""
        with self.cv:
            if self.closed:
                return
            if key in self.lo:
                self.coalesced += 1
            elif len(self.lo) >= self.lo_max_keys:
                if self.lo_max_keys <= 0:
                    self.lo_evicted += 1
                    return
                self.lo.popitem(last=False)
                self.lo_evicted += 1
            self.lo[key] = item
            self.cv.notify()

    def update_whole_inbox(self, data_dict):
        """Fast M-thread whole-market tick inbox merge (O(len(data_dict)), §5.9)."""
        with self._inbox_lock:
            self._whole_inbox.update(data_dict)
        with self.cv:
            if not self.closed:
                self.cv.notify()

    def take_whole_inbox(self):
        with self._inbox_lock:
            if not self._whole_inbox:
                return None
            batch = self._whole_inbox
            self._whole_inbox = {}
            return batch

    def drop_lo(self, keys):
        n = 0
        with self.cv:
            for k in keys:
                if self.lo.pop(k, None) is not None:
                    n += 1
        return n

    def clear_lo(self):
        with self.cv:
            self.lo.clear()

    def pop_next(self, max_lo_quotes=64, timeout_s=None):
        """Block until work arrives or closed.

        Returns:
          ("hi", item)
          ("whole", raw_dict)
          ("lo_quotes", [row, ...])
          ("lo_state", (etype, payload))
          (None, None) when closed (or timeout)
        """
        with self.cv:
            while not self.closed:
                if self.hi:
                    item, sz = self.hi.popleft()
                    self.hi_bytes -= sz
                    return ("hi", item)
                if self._whole_inbox:
                    break
                if self.lo:
                    first_k, first_v = self.lo.popitem(last=False)
                    kind = first_v[0]
                    if kind == "quote":
                        rows = [first_v[1]]
                        while len(rows) < max_lo_quotes and self.lo:
                            # Peek next item
                            next_k = next(iter(self.lo))
                            if self.lo[next_k][0] != "quote":
                                break
                            _k, next_v = self.lo.popitem(last=False)
                            rows.append(next_v[1])
                        return ("lo_quotes", rows)
                    return ("lo_state", first_v)
                self.cv.wait(timeout_s)
                if timeout_s is not None and not self.hi and not self.lo and not self._whole_inbox and not self.closed:
                    return (None, None)
            if self.closed:
                return (None, None)
        whole = self.take_whole_inbox()
        if whole is not None:
            return ("whole", whole)
        return (None, None)

    def close(self):
        with self.cv:
            self.closed = True
            self.cv.notify_all()
