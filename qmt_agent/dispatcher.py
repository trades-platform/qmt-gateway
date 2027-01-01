# -*- coding: utf-8 -*-
"""RPC dispatcher for the resident pump: whitelist, fencing, journal, priority heap, readonly coalescing (Py3.6)."""

import heapq
import json
import logging
import threading
import traceback

from qmt_agent.codec import encode_envelope
from qmt_agent.compat import mono, now_us
from qmt_agent.constants import (
    E_BUSY,
    E_DEADLINE_EXCEEDED,
    E_INTERNAL,
    E_METHOD_NOT_FOUND,
    E_PAYLOAD_TOO_LARGE,
    E_QMT_EXCEPTION,
    E_SESSION_EXPIRED,
    JOURNAL_DEADLINE,
    JOURNAL_DISPATCHING,
    JOURNAL_DONE_ERR,
    JOURNAL_DONE_OK,
    JOURNAL_DROPPED_STALE,
    JOURNAL_RECEIVED,
    JOURNAL_STALE,
    MSG_RPC_RESP,
    PROTOCOL_VERSION,
)
from qmt_agent.journal import DispatchJournal
from qmt_agent.logsink import _mask_account
from qmt_agent.methods import RpcError, classify_host_exc, get_method, validate

log = logging.getLogger("qmt_agent.dispatcher")
QUEUE_MAX_SIZE = 1024
COALESCE_SCAN_LIMIT = 64
LOG_TEXT_MAX = 300


class _DispatchItem(object):
    __slots__ = (
        "prio",
        "seq",
        "conn",
        "conn_gen",
        "req_id",
        "sid",
        "spec",
        "params",
        "journal_key",
        "deadline_mono",
        "coalesce_key",
        "duplicates",
        "cancelled",
    )

    def __init__(self, prio, seq, conn, req_id, sid, spec, params, journal_key, deadline_mono):
        self.prio = prio
        self.seq = seq
        self.conn = conn
        self.conn_gen = conn.gen
        self.req_id = req_id
        self.sid = sid
        self.spec = spec
        self.params = params
        self.journal_key = journal_key
        self.deadline_mono = deadline_mono
        self.cancelled = False
        self.coalesce_key = None
        self.duplicates = []


class Dispatcher(object):
    """Executes whitelisted RPC methods with session epoch fencing, deduplication, and priority scheduling."""

    def __init__(self, runtime, logger=None):
        self.rt = runtime
        self.log = logger if logger is not None else log
        self.config = runtime.config
        self.journal = DispatchJournal(capacity=self.config.journal_capacity)

        self._seq = 0
        self._lock = threading.Lock()
        self._heap = []

    def queue_depth(self):
        with self._lock:
            return len(self._heap)

    def _log_text(self, text, params=None):
        """Mask account ids (host exceptions may echo them) before truncating, so no partial id survives."""
        out = str(text or "")
        ids = {a["broker_account_id"] for a in self.config.accounts}
        if isinstance(params, dict):
            ids.add(params.get("broker_account_id"))
        for acc in sorted((i for i in ids if isinstance(i, str) and i), key=len, reverse=True):
            out = out.replace(acc, _mask_account(acc))
        return out[:LOG_TEXT_MAX]

    def _log_failed(self, spec, req_id, code, msg, params):
        self.log.warning("rpc failed %s req_id=%s code=%s msg=%s", spec.name, req_id, code, self._log_text(msg, params))

    def _fence_ok(self, conn, req_sid):
        if conn.sid == 0 or not conn.live or conn.closed:
            return False
        if req_sid != conn.sid:
            return False
        return self.rt.link.is_current_live(conn)

    def submit(self, conn, env):
        """Called on the pump thread; MUST return in O(1) without blocking."""
        req_id = env.get("id")
        method = env.get("m")
        req_sid = env.get("sid")
        params = env.get("p")
        if params is None:
            params = {}

        spec = get_method(method)
        if spec is None:
            self.log.warning("rpc rejected: unknown method %s req_id=%s", self._log_text(repr(method)), req_id)
            self._send_err(conn, req_id, E_METHOD_NOT_FOUND, "method not allowed: %r" % (method,))
            return

        if not self._fence_ok(conn, req_sid):
            self._reject_stale(conn, req_id, req_sid, spec, params)
            return

        try:
            validate(spec, params)
        except RpcError as exc:
            self._send_err(conn, req_id, exc.code, exc.msg, exc.data)
            return

        if not spec.needs_api:
            self._run_inline(conn, req_id, spec, params)
            return

        jkey = spec.journal_key(params) if spec.journal_key is not None else None
        if jkey is not None:
            with self.journal.lock:
                je = self.journal.get(jkey)
                if je is not None and je.state in (JOURNAL_RECEIVED, JOURNAL_DISPATCHING):
                    je.waiters.append((req_id, conn))
                    return
                if je is not None and je.state in (JOURNAL_DONE_OK, JOURNAL_DONE_ERR):
                    res_ok = je.state == JOURNAL_DONE_OK
                    result = je.result
                    err_code = je.err_code
                    err_msg = je.err_msg
                    # Reply outside lock
                    reused = (res_ok, result, err_code, err_msg)
                else:
                    reused = None
                    self.journal.put(
                        jkey,
                        JOURNAL_RECEIVED,
                        req_id,
                        req_sid,
                        conn.gen,
                        spec.name,
                        now_us(),
                    )
            if reused is not None:
                res_ok, result, err_code, err_msg = reused
                if res_ok:
                    self._send_ok(conn, req_id, result)
                else:
                    self._send_err(conn, req_id, err_code or E_QMT_EXCEPTION, err_msg or "")
                return

        ttl_ms = params.get("ttl_ms")
        deadline_mono = (mono() + ttl_ms / 1000.0) if ttl_ms is not None else None

        item = _DispatchItem(
            spec.prio,
            0,
            conn,
            req_id,
            req_sid,
            spec,
            params,
            jkey,
            deadline_mono,
        )
        if spec.coalesce and self.config.readonly_coalesce:
            param_key = json.dumps({k: v for k, v in params.items() if k != "ttl_ms"}, sort_keys=True)
            item.coalesce_key = (spec.name, param_key, conn.gen, req_sid)
        with self._lock:
            if len(self._heap) >= QUEUE_MAX_SIZE:
                self._abort_queued_journal(jkey, JOURNAL_DROPPED_STALE)
                self.log.warning(
                    "rpc rejected: %s queue full %s req_id=%s depth=%d", E_BUSY, spec.name, req_id, len(self._heap)
                )
                self._send_err(conn, req_id, E_BUSY, "dispatch queue full")
                return
            self._seq += 1
            item.seq = self._seq
            heapq.heappush(self._heap, (item.prio, item.seq, item))

    # ---- Resident single-thread pump API: heap is drained in-place by the pump thread ----

    def peek_resident(self, min_prio=None):
        """Return the highest-priority queued item without removing it (None when empty)."""
        with self._lock:
            if not self._heap:
                return None
            if min_prio is None:
                return self._heap[0][2]
            entry = min((e for e in self._heap if e[0] >= min_prio), default=None)
            return None if entry is None else entry[2]

    def pop_resident(self, seq=None):
        with self._lock:
            if not self._heap:
                return None
            if seq is None:
                _p, _s, item = heapq.heappop(self._heap)
            else:
                idx = next((i for i, entry in enumerate(self._heap) if entry[1] == seq), None)
                if idx is None:
                    return None
                _p, _s, item = self._heap.pop(idx)
                heapq.heapify(self._heap)
            if item.coalesce_key is not None:
                skipped = []
                for _ in range(min(COALESCE_SCAN_LIMIT, len(self._heap))):
                    entry = heapq.heappop(self._heap)
                    peer = entry[2]
                    if peer.coalesce_key == item.coalesce_key:
                        item.duplicates.append(peer)
                    else:
                        skipped.append(entry)
                    # Lower-priority items cannot have the same method.
                    if peer.prio > item.prio:
                        break
                for entry in skipped:
                    heapq.heappush(self._heap, entry)
            return item

    def execute_resident(self, item):
        """Execute one RPC synchronously on the pump thread and enqueue its response; returns elapsed ms."""
        t0 = mono()
        outcomes = self._invoke_coalesced(item)
        elapsed_ms = (mono() - t0) * 1000.0
        for target, outcome in outcomes:
            self._finish_item(target, *outcome)
        return elapsed_ms

    def _abort_queued_journal(self, jkey, state):
        if jkey is None:
            return
        with self.journal.lock:
            je = self.journal.get(jkey)
            if je is not None and je.state == JOURNAL_RECEIVED:
                je.state = state
                je.t_done_us = now_us()

    def _reject_stale(self, conn, req_id, req_sid, spec, params):
        if spec.name == "place_order" and isinstance(params, dict):
            tag = params.get("broker_tag")
            if isinstance(tag, str) and tag:
                with self.journal.lock:
                    if self.journal.get(tag) is None:
                        je = self.journal.put(
                            tag,
                            JOURNAL_STALE,
                            req_id,
                            req_sid or 0,
                            conn.gen,
                            spec.name,
                            now_us(),
                        )
                        je.t_done_us = je.t_recv_us
        self.log.warning(
            "rpc rejected: stale session %s req_id=%s req_sid=%s conn_sid=%s", spec.name, req_id, req_sid, conn.sid
        )
        self._send_err(conn, req_id, E_SESSION_EXPIRED, "stale session epoch")

    def on_conn_lost(self, conn_gen):
        """Mark queued-but-unstarted items from dead conn_gen as DROPPED_STALE and notify waiters (§5.5, P2-8)."""
        dropped_items = []
        with self._lock:
            for _prio, _seq, item in self._heap:
                if item.conn_gen == conn_gen:
                    item.cancelled = True
                    dropped_items.append(item)

        if dropped_items:
            ts = now_us()
            waiters_to_notify = []
            with self.journal.lock:
                for item in dropped_items:
                    if item.journal_key is None:
                        continue
                    je = self.journal.get(item.journal_key)
                    if je is not None and je.state == JOURNAL_RECEIVED:
                        if item.spec.name == "place_order":
                            je.state = JOURNAL_DROPPED_STALE
                        else:
                            je.state = JOURNAL_DONE_ERR
                            je.err_code = E_SESSION_EXPIRED
                            je.err_msg = "connection lost before dispatch"
                        je.t_done_us = ts
                        if je.waiters:
                            waiters_to_notify.extend(je.waiters)
                            je.waiters = []
            for req_id, wconn in waiters_to_notify:
                self._send_err(wconn, req_id, E_SESSION_EXPIRED, "connection lost before dispatch")

    def _run_inline(self, conn, req_id, spec, params):
        try:
            res = spec.fn(self.rt, params)
            self.log.debug("rpc ok %s req_id=%s", spec.name, req_id)
            self._send_ok(conn, req_id, res)
        except RpcError as exc:
            self._log_failed(spec, req_id, exc.code, exc.msg, params)
            self._send_err(conn, req_id, exc.code, exc.msg, exc.data)
        except Exception as exc:
            code = classify_host_exc(exc)
            msg = "%s: %s" % (type(exc).__name__, str(exc)[:500])
            self._log_failed(spec, req_id, code, msg, params)
            self._send_err(conn, req_id, code, msg)

    def _invoke_coalesced(self, item):
        if not item.duplicates:
            return [(item, self._invoke_item(item))]
        now = mono()
        result = None
        outcomes = []
        for target in [item] + item.duplicates:
            if target.cancelled or not self._fence_ok(target.conn, target.sid):
                outcome = (False, None, E_SESSION_EXPIRED, "stale session", None)
            elif target.deadline_mono is not None and now >= target.deadline_mono:
                outcome = (False, None, E_DEADLINE_EXCEEDED, "ttl expired before dispatch", None)
            else:
                if result is None:
                    result = self._invoke_item(target, dispatch_mono=now)
                outcome = result
            outcomes.append((target, outcome))
        return outcomes

    def _invoke_item(self, item, dispatch_mono=None):
        """Execute a single RPC item. Returns (ok_bool, result, err_code, err_msg, err_data)."""
        if item.cancelled or not self._fence_ok(item.conn, item.sid):
            if item.journal_key is not None and item.spec.name == "place_order":
                with self.journal.lock:
                    je = self.journal.get(item.journal_key)
                    if je is not None and je.state == JOURNAL_RECEIVED:
                        je.state = JOURNAL_DROPPED_STALE
                        je.t_done_us = now_us()
            return (False, None, E_SESSION_EXPIRED, "stale session", None)

        if item.deadline_mono is not None and (
            (mono() if dispatch_mono is None else dispatch_mono) >= item.deadline_mono
        ):
            if item.journal_key is not None:
                with self.journal.lock:
                    je = self.journal.get(item.journal_key)
                    if je is not None and je.state == JOURNAL_RECEIVED:
                        je.state = JOURNAL_DEADLINE
                        je.err_code = E_DEADLINE_EXCEEDED
                        je.err_msg = "ttl expired before dispatch"
                        je.t_done_us = now_us()
            return (False, None, E_DEADLINE_EXCEEDED, "ttl expired before dispatch", None)

        if item.journal_key is not None:
            with self.journal.lock:
                je = self.journal.get(item.journal_key)
                if je is not None:
                    je.state = JOURNAL_DISPATCHING
                    je.t_start_us = now_us()

        try:
            res = item.spec.fn(self.rt, item.params)
            return (True, res, None, None, None)
        except RpcError as exc:
            return (False, None, exc.code, exc.msg, exc.data)
        except Exception as exc:
            msg = "%s: %s" % (type(exc).__name__, str(exc)[:500])
            data = None
            if self.config.debug_tracebacks:
                data = {"traceback": traceback.format_exc()[:2048]}
            return (False, None, classify_host_exc(exc), msg, data)

    def _finish_item(self, item, ok, result, err_code, err_msg, err_data):
        waiters = []
        if item.journal_key is not None:
            with self.journal.lock:
                je = self.journal.get(item.journal_key)
                if je is not None:
                    if je.state not in (JOURNAL_DROPPED_STALE, JOURNAL_DEADLINE, JOURNAL_STALE):
                        je.state = JOURNAL_DONE_OK if ok else JOURNAL_DONE_ERR
                        je.result = result if ok else None
                        je.err_code = None if ok else err_code
                        je.err_msg = None if ok else err_msg
                        je.t_done_us = now_us()
                    waiters = list(je.waiters)
                    je.waiters = []

        if ok:
            self.log.debug("rpc ok %s req_id=%s", item.spec.name, item.req_id)
        else:
            self._log_failed(item.spec, item.req_id, err_code or E_QMT_EXCEPTION, err_msg, item.params)

        targets = [(item.req_id, item.conn)] + waiters
        for req_id, conn in targets:
            if ok:
                self._send_ok(conn, req_id, result)
            else:
                self._send_err(conn, req_id, err_code or E_QMT_EXCEPTION, err_msg or "", err_data)

    def _send_ok(self, conn, req_id, result):
        if conn.closed or not self.rt.link.is_current_live(conn):
            return
        env = {
            "v": PROTOCOL_VERSION,
            "t": MSG_RPC_RESP,
            "id": req_id,
            "ts_us": now_us(),
            "p": result,
        }
        try:
            raw = encode_envelope(env, codec=conn.codec)
        except Exception as exc:
            self.log.exception("failed to encode rpc_resp ok for req_id=%s", req_id)
            self._send_err(conn, req_id, E_INTERNAL, "response encode failed: %s" % str(exc)[:300])
            return
        if len(raw) > conn.max_frame_bytes:
            self._send_err(
                conn,
                req_id,
                E_PAYLOAD_TOO_LARGE,
                "rpc_resp size %d exceeds max_frame_bytes %d" % (len(raw), conn.max_frame_bytes),
            )
            return
        self.rt.link.enqueue_rpc_resp_bytes(conn, raw)

    def _send_err(self, conn, req_id, code, msg, data=None):
        if conn.closed:
            return
        err = {"code": code, "msg": msg}
        if data is not None:
            err["data"] = data
        env = {
            "v": PROTOCOL_VERSION,
            "t": MSG_RPC_RESP,
            "id": req_id,
            "ts_us": now_us(),
            "e": err,
        }
        try:
            raw = encode_envelope(env, codec=conn.codec)
        except Exception:
            # Strip non-serializable data and retry minimal error envelope (Opus P2-7)
            env["e"] = {"code": code, "msg": str(msg)[:300]}
            raw = encode_envelope(env, codec=conn.codec)
        self.rt.link.enqueue_rpc_resp_bytes(conn, raw)
