# -*- coding: utf-8 -*-
"""Single-thread resident outbound buffer for qmt_agent (Py3.6, §3.9, §5.9)."""

from collections import OrderedDict, deque
import threading

from qmt_agent.constants import QUOTE_BATCH_MAX_ROWS
from qmt_agent.framing import FrameError, TransportClosed, encode_frame


class OutboundBuffer(object):
    """Single-thread two-tier outbound buffer for the resident pump (Issue #4, nonblocking sends on the pump thread).

    - HI FIFO (register / rpc_resp / reliable ev / hb / alert / bye) with ``hi_max_bytes``
      overflow signaling (push_hi returns False => caller disconnects).
    - LO coalescing OrderedDict (``q:<symbol>`` quotes, ``acct:``/``pos:`` state) + whole-quote inbox,
      encoded into frames only when HI is empty and no partially-sent frame is in flight. LO/whole mutations
      are guarded by a short private lock (drop_lo may run off the pump thread).
    - flush_nonblocking() writes the in-flight frame tail (``_tx_head[_tx_off:]``) via one non-blocking
      send() per call, preserving exact frame bytes across short writes.
    - close() is cross-thread safe: it only flips ``closed`` (stop()/boot() may call it while the pump thread is
      inside flush_nonblocking); containers are released by the owning pump thread via reset_owner().
    """

    __slots__ = (
        "hi",
        "hi_bytes",
        "hi_max",
        "lo",
        "lo_max_keys",
        "coalesced",
        "lo_evicted",
        "closed",
        "_lo_lock",
        "_whole_inbox",
        "_lo_frames",
        "_tx_head",
        "_tx_off",
        "tx_stalled_since",
        "bytes_sent",
    )

    def __init__(self, hi_max_bytes=33554432, lo_max_keys=10000):
        self.hi = deque()
        self.hi_bytes = 0
        self.hi_max = int(hi_max_bytes)
        self.lo = OrderedDict()
        self.lo_max_keys = int(lo_max_keys)
        self.coalesced = 0
        self.lo_evicted = 0
        self.closed = False
        self._lo_lock = threading.Lock()
        self._whole_inbox = OrderedDict()
        self._lo_frames = deque()
        self._tx_head = None
        self._tx_off = 0
        self.tx_stalled_since = None
        self.bytes_sent = 0

    # ---- producer API ----

    def push_hi(self, item, size_bytes):
        if self.closed:
            return True
        self.hi.append((item, int(size_bytes)))
        self.hi_bytes += int(size_bytes)
        return self.hi_bytes <= self.hi_max

    def push_lo(self, key, item):
        with self._lo_lock:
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

    def update_whole_inbox(self, data_dict):
        with self._lo_lock:
            if not self.closed:
                self._whole_inbox.update(data_dict)

    def take_whole_inbox(self, max_items=256):
        with self._lo_lock:
            count = min(max_items, len(self._whole_inbox))
            if count <= 0:
                return None
            return dict(self._whole_inbox.popitem(last=False) for _ in range(count))

    def clear_whole_inbox(self):
        with self._lo_lock:
            self._whole_inbox.clear()
        self._lo_frames.clear()

    def drop_lo(self, keys):
        n = 0
        with self._lo_lock:
            for k in keys:
                if self.lo.pop(k, None) is not None:
                    n += 1
        return n

    def clear_lo(self):
        with self._lo_lock:
            self.lo.clear()

    def close(self):
        """Cross-thread safe: only marks the buffer closed; the pump thread stops flushing on its next check."""
        self.closed = True

    def reset_owner(self):
        """Pump (owner) thread only: release every queued item after the connection is gone."""
        self.closed = True
        self.hi.clear()
        self.hi_bytes = 0
        with self._lo_lock:
            self.lo.clear()
            self._whole_inbox = OrderedDict()
        self._lo_frames.clear()
        self._tx_head = None
        self._tx_off = 0

    # ---- pump-side API ----

    def has_pending_bytes(self):
        return self._tx_head is not None or bool(self._lo_frames)

    def has_pending(self):
        if self.closed:
            return False
        return bool(self._tx_head is not None or self._lo_frames or self.hi or self.lo or self._whole_inbox)

    def _pop_lo_payload(self, link, conn):
        with self._lo_lock:
            if not self.lo:
                return None
            _first_k, first_v = self.lo.popitem(last=False)
            if first_v[0] != "quote":
                state = first_v
                rows = None
            else:
                state = None
                rows = [first_v[1]]
                while len(rows) < QUOTE_BATCH_MAX_ROWS and self.lo:
                    next_k = next(iter(self.lo))
                    if self.lo[next_k][0] != "quote":
                        break
                    _k, next_v = self.lo.popitem(last=False)
                    rows.append(next_v[1])
        if rows is not None:
            return link.encode_quote_rows(conn, rows)
        return link.encode_state(conn, state)

    def _next_payload(self, link, conn, whole_budget, allow_low=True):
        """Return the next encoded payload (without length header) by priority, or None when idle."""
        while self.hi and not self.closed:
            try:
                item, sz = self.hi.popleft()
            except IndexError:
                break
            self.hi_bytes -= sz
            payload = link.encode_hi_item(conn, item)
            if payload is not None:
                return payload
        if self.closed or not allow_low:
            return None
        if self._lo_frames:
            try:
                return self._lo_frames.popleft()
            except IndexError:
                return None
        whole = self.take_whole_inbox(whole_budget[0])
        if whole is not None:
            whole_budget[0] -= len(whole)
            payloads = link.whole_batch_payloads(conn, whole)
            if payloads:
                self._lo_frames.extend(payloads[1:])
                return payloads[0]
        return self._pop_lo_payload(link, conn)

    def flush_nonblocking(self, transport, link, conn, now, stall_timeout_s, max_bytes=2097152,
                          max_whole_items=256, strict_byte_limit=False, allow_low=True):
        """Write pending frames with non-blocking send(); raise TransportClosed on stall >= stall_timeout_s."""
        whole_budget = [max_whole_items]
        sent_total = 0
        progressed = False
        while sent_total < max_bytes and not self.closed:
            head = self._tx_head
            off = self._tx_off
            if head is None:
                payload = self._next_payload(link, conn, whole_budget, allow_low)
                if payload is None:
                    break
                try:
                    framed = encode_frame(payload, max_frame_bytes=conn.max_frame_bytes)
                except FrameError as exc:
                    raise TransportClosed("bad_outbound_frame: %s" % exc)
                head = memoryview(framed)
                off = 0
                self._tx_head = head
                self._tx_off = 0
            end = off + max_bytes - sent_total if strict_byte_limit else len(head)
            n = transport.send_nonblocking(head[off:end])
            if n <= 0:
                break
            progressed = True
            sent_total += n
            off += n
            if off >= len(head):
                self._tx_head = None
                self._tx_off = 0
            else:
                self._tx_off = off
        self.bytes_sent += sent_total
        if self._tx_head is not None and not progressed and not self.closed:
            if self.tx_stalled_since is None:
                self.tx_stalled_since = now
            elif (now - self.tx_stalled_since) >= stall_timeout_s:
                raise TransportClosed("send_timeout")
        else:
            self.tx_stalled_since = None
        return sent_total
