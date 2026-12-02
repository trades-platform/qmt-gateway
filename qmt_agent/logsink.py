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
