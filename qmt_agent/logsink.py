# -*- coding: utf-8 -*-
"""Sandbox-safe logging sinks: MemoryRingHandler, SafeRotatingFileHandler, redact_text (Py3.6, §4.4)."""

from collections import deque
import copy
import logging
import logging.handlers
import sys
import threading

from qmt_agent.compat import now_us

_MAX_MSG_LEN = 2000


def redact_text(text, secrets):
    if text is None:
        return ""
    out = text if isinstance(text, str) else str(text)
    if secrets:
        for s in secrets:
            if s and s in out:
                out = out.replace(s, "***")
    return out


class RedactingQueueHandler(logging.handlers.QueueHandler):
    """QueueHandler that redacts formatted messages (including exc_info/non-str args) and clears exc_text."""

    def __init__(self, log_queue, secrets_fn=None):
        super(RedactingQueueHandler, self).__init__(log_queue)
        self._secrets_fn = secrets_fn

    def _secrets(self):
        if self._secrets_fn is None:
            return ()
        try:
            return self._secrets_fn() or ()
        except Exception:
            return ()

    def prepare(self, record):
        record = copy.copy(record)
        msg = redact_text(self.format(record), self._secrets())
        record.message = record.msg = msg
        record.args = None
        record.exc_info = None
        record.exc_text = None
        record.stack_info = None
        return record


class DirectRedactingHandler(logging.Handler):
    """Synchronous zero-thread handler for resident mode (Issue #4): no QueueListener background thread.

    Each record is redacted once (same contract as RedactingQueueHandler.prepare) and handed synchronously to
    the in-memory targets (MemoryRingHandler) honoring their levels. File output never happens inline: prepared
    records are buffered (bounded) and written by the pump via flush_file() in small slices, keeping disk I/O
    (antivirus scans, rollover) off the trading hot path. Re-entrant emits/flushes are dropped, never recursed.
    """

    def __init__(self, targets, secrets_fn=None, file_handler=None, file_buffer_cap=4096):
        super(DirectRedactingHandler, self).__init__()
        self._targets = [t for t in targets if t is not None]
        self._secrets_fn = secrets_fn
        self._file_handler = file_handler
        self._file_q = deque()
        self._file_cap = max(1, int(file_buffer_cap))
        self.file_dropped = 0
        self._emitting = threading.local()
        self._q_lock = threading.Lock()
        self._flush_lock = threading.Lock()

    def _secrets(self):
        if self._secrets_fn is None:
            return ()
        try:
            return self._secrets_fn() or ()
        except Exception:
            return ()

    def prepare(self, record):
        record = copy.copy(record)
        msg = redact_text(self.format(record), self._secrets())
        record.message = record.msg = msg
        record.args = None
        record.exc_info = None
        record.exc_text = None
        record.stack_info = None
        return record

    def emit(self, record):
        if getattr(self._emitting, "active", False):
            return
        self._emitting.active = True
        try:
            prepared = self.prepare(record)
            for target in list(self._targets):
                if prepared.levelno >= target.level:
                    target.handle(prepared)
            fh = self._file_handler
            if fh is not None and prepared.levelno >= fh.level:
                with self._q_lock:
                    if len(self._file_q) >= self._file_cap:
                        self.file_dropped += 1
                    else:
                        self._file_q.append(prepared)
        except Exception:
            pass
        finally:
            self._emitting.active = False

    def pending_file_records(self):
        return len(self._file_q)

    def flush_file(self, max_records=64, block=False):
        """Write up to max_records buffered records to the file sink (None = all); returns the count written.

        Never blocks by default: if another thread is already flushing, this call is a no-op.
        """
        if not self._flush_lock.acquire(block):
            return 0
        written = 0
        try:
            fh = self._file_handler
            if fh is None:
                return 0
            while max_records is None or written < max_records:
                with self._q_lock:
                    if not self._file_q:
                        break
                    rec = self._file_q.popleft()
                try:
                    fh.handle(rec)
                except Exception:
                    pass
                written += 1
        finally:
            self._flush_lock.release()
        return written

    def handleError(self, record):
        pass

    def detach_targets(self, flush_max=None):
        """Detach sinks; flush at most ``flush_max`` buffered file records first (None = all), drop the rest."""
        self.flush_file(max_records=flush_max, block=True)
        self._targets = []
        with self._q_lock:
            self.file_dropped += len(self._file_q)
            self._file_q.clear()
        self._file_handler = None


class MemoryRingHandler(logging.Handler):
    """In-memory ring buffer logging handler with secret redaction, pagination, and M-thread console drain."""

    def __init__(self, capacity, secrets_fn=None):
        super(MemoryRingHandler, self).__init__()
        self._lock = threading.Lock()
        self._capacity = max(1, int(capacity))
        self._buf = deque(maxlen=self._capacity)
        self._secrets_fn = secrets_fn
        self._seq = 0
        self._dropped = 0
        self.setFormatter(logging.Formatter("%(message)s"))

    def _secrets(self):
        if self._secrets_fn is None:
            return ()
        try:
            return self._secrets_fn() or ()
        except Exception:
            return ()

    @property
    def dropped(self):
        with self._lock:
            return self._dropped

    def emit(self, record):
        try:
            formatted = self.format(record)
            text = redact_text(formatted, self._secrets())
            if len(text) > _MAX_MSG_LEN:
                text = text[:_MAX_MSG_LEN]
            ts_us = now_us()
            with self._lock:
                if len(self._buf) == self._capacity:
                    self._dropped += 1
                self._seq += 1
                self._buf.append((self._seq, ts_us, record.levelno, record.levelname, record.name, text))
        except Exception:
            pass

    def handleError(self, record):
        pass

    def snapshot(self, since_seq=0, min_levelno=20, limit=100):
        secrets = self._secrets()
        records = []
        with self._lock:
            cur_seq = self._seq
            dropped = self._dropped
            items = list(self._buf)

        truncated = False
        next_seq = cur_seq
        for seq, ts_us, levelno, levelname, logger_name, msg in items:
            if seq <= since_seq:
                continue
            if levelno < min_levelno:
                continue
            if len(records) >= limit:
                truncated = True
                break
            records.append([seq, ts_us, levelname, logger_name, redact_text(msg, secrets)])
        if truncated and records:
            next_seq = records[-1][0]
        elif cur_seq < since_seq:
            next_seq = since_seq
        return records, next_seq, dropped

    def drain_console(self, cursor, min_levelno, max_lines):
        secrets = self._secrets()
        lines = []
        with self._lock:
            items = list(self._buf)
        new_cursor = cursor
        for seq, _ts_us, levelno, levelname, logger_name, msg in items:
            if seq <= cursor:
                continue
            if levelno >= min_levelno:
                if len(lines) >= max_lines:
                    break
                lines.append("[qmt_agent] %s %s: %s" % (levelname, logger_name, redact_text(msg, secrets)))
                new_cursor = seq
            else:
                new_cursor = seq
        return lines, new_cursor


class SafeRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """RotatingFileHandler (delay=True) that degrades silently to memory-only mode on any I/O failure."""

    def __init__(self, path, max_bytes, backup_count, on_fail, secrets_fn=None):
        super(SafeRotatingFileHandler, self).__init__(
            path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
            delay=True,
        )
        self._on_fail = on_fail
        self._secrets_fn = secrets_fn
        self._fail_lock = threading.Lock()
        self._dead = False

    def _secrets(self):
        if self._secrets_fn is None:
            return ()
        try:
            return self._secrets_fn() or ()
        except Exception:
            return ()

    def format(self, record):
        raw = super(SafeRotatingFileHandler, self).format(record)
        return redact_text(raw, self._secrets())

    def _fail(self, exc):
        with self._fail_lock:
            if self._dead:
                return
            self._dead = True
        try:
            if self.stream is not None:
                self.stream.close()
        except Exception:
            pass
        self.stream = None
        if self._on_fail is not None:
            try:
                self._on_fail(exc)
            except Exception:
                pass

    def emit(self, record):
        if self._dead:
            return
        try:
            super(SafeRotatingFileHandler, self).emit(record)
        except Exception as exc:
            self._fail(exc)

    def doRollover(self):
        if self._dead:
            return
        try:
            super(SafeRotatingFileHandler, self).doRollover()
        except Exception as exc:
            self._fail(exc)

    def close(self):
        self.acquire()
        try:
            with self._fail_lock:
                self._dead = True
            super(SafeRotatingFileHandler, self).close()
        finally:
            self.release()

    def handleError(self, record):
        exc = sys.exc_info()[1]
        if exc is None:
            exc = RuntimeError("file handler error")
        self._fail(exc)
