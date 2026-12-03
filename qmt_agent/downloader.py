# -*- coding: utf-8 -*-
"""Asynchronous history download worker (Python 3.6 compatible, zero third-party deps, D-13, §5.2)."""

from collections import OrderedDict, deque
import threading
import uuid

from qmt_agent.compat import mono, now_us
from qmt_agent.constants import E_BUSY, E_NOT_FOUND, E_QMT_EXCEPTION
from qmt_agent.methods import RpcError, classify_host_exc

_CLIENT_JOB_DEDUP_CAP = 64
_FINISHED_JOB_CAP = 32
_FAILED_CAP = 50
_SLOW_SYMBOL_S = 60.0
_MAIN_STEP_INTERVAL_S = 0.2


class _DownloadJob(object):
    __slots__ = (
        "job_id",
        "symbols",
        "period",
        "start_date",
        "end_date",
        "client_job_id",
        "state",
        "total",
        "done",
        "failed",
        "failed_count",
        "current_symbol",
        "queued_us",
        "started_us",
        "finished_us",
        "_idx",
    )

    def __init__(self, job_id, symbols, period, start_date, end_date, client_job_id, queued_us):
        self.job_id = job_id
        self.symbols = list(symbols)
        self.period = period
        self.start_date = start_date
        self.end_date = end_date
        self.client_job_id = client_job_id
        self.state = "QUEUED"
        self.total = len(self.symbols)
        self.done = 0
        self.failed = []
        self.failed_count = 0
        self.current_symbol = None
        self.queued_us = queued_us
        self.started_us = None
        self.finished_us = None
        self._idx = 0

    def to_status_dict(self):
        return {
            "job_id": self.job_id,
            "state": self.state,
            "total": self.total,
            "done": self.done,
            "failed": [list(item) for item in self.failed[:_FAILED_CAP]],
            "current_symbol": self.current_symbol,
            "queued_us": self.queued_us,
            "started_us": self.started_us,
            "finished_us": self.finished_us,
        }


class DownloadWorker(object):
    """Runs download_history_data jobs asynchronously without holding api_lock or watchdog slots (D-13)."""

    def __init__(self, rt):
        self._rt = rt
        self._lock = threading.Lock()
        self._cv = threading.Condition(self._lock)
        self._queue = deque()
        self._active = None
        self._jobs = {}  # job_id -> _DownloadJob (queued/running)
        self._finished = OrderedDict()  # job_id -> _DownloadJob (max _FINISHED_JOB_CAP)
        self._client_ids = OrderedDict()  # client_job_id -> job_id (max _CLIENT_JOB_DEDUP_CAP)
        self._thread = None
        self._stopping = False
        self._last_main_step_mono = -1e9

    def queue_len(self):
        with self._lock:
            return len(self._queue) + (1 if self._active is not None else 0)

    def next_main_step_due(self):
        """Monotonic time of the next step_main() slot, or None when nothing is queued/running."""
        with self._lock:
            if self._stopping or (self._active is None and not self._queue):
                return None
            return self._last_main_step_mono + _MAIN_STEP_INTERVAL_S

    def _lookup_locked(self, job_id):
        job = self._jobs.get(job_id)
        if job is not None:
            return job
        return self._finished.get(job_id)

    def _archive_locked(self, job):
        self._jobs.pop(job.job_id, None)
        self._finished[job.job_id] = job
        self._finished.move_to_end(job.job_id)
        while len(self._finished) > _FINISHED_JOB_CAP:
            self._finished.popitem(last=False)

    def _ensure_worker_thread_locked(self):
        if self._rt.config.download_thread != "worker":
            return
        if self._thread is not None and self._thread.is_alive():
            return
        t = threading.Thread(
            target=self._worker_loop,
            name="qgw-dl-%s" % self._rt.config.agent_id,
            daemon=True,
        )
        self._thread = t
        t.start()

    def submit(self, symbols, period, start, end, client_job_id=None):
        with self._cv:
            if client_job_id is not None:
                prev_id = self._client_ids.get(client_job_id)
                if prev_id is not None:
                    prev_job = self._lookup_locked(prev_id)
                    if prev_job is not None:
                        return {
                            "job_id": prev_job.job_id,
                            "state": prev_job.state,
                            "total": prev_job.total,
                            "deduped": True,
                        }
            if len(self._queue) >= self._rt.config.download_queue_max:
                raise RpcError(E_BUSY, "download queue full (%d)" % self._rt.config.download_queue_max)

            job_id = "dl-" + uuid.uuid4().hex[:12]
            job = _DownloadJob(job_id, symbols, period, start, end, client_job_id, now_us())
            self._jobs[job_id] = job
            self._queue.append(job)
            if client_job_id is not None:
                self._client_ids[client_job_id] = job_id
                self._client_ids.move_to_end(client_job_id)
                while len(self._client_ids) > _CLIENT_JOB_DEDUP_CAP:
                    self._client_ids.popitem(last=False)
            self._ensure_worker_thread_locked()
            self._cv.notify_all()
            return {
                "job_id": job.job_id,
                "state": job.state,
                "total": job.total,
                "deduped": False,
            }

    def status(self, job_id):
        with self._lock:
            job = self._lookup_locked(job_id)
            if job is None:
                raise RpcError(E_NOT_FOUND, "download job not found: %s" % job_id)
            return job.to_status_dict()

    def _run_one_symbol(self, job, sym):
        t0 = mono()
        err_entry = None
        try:
            ok = self._rt.backend.download_history_data(sym, job.period, job.start_date, job.end_date)
            if ok is False:
                err_entry = [sym, E_QMT_EXCEPTION, "download_history_data returned False"]
        except RpcError as exc:
            err_entry = [sym, exc.code, str(exc.msg)[:200]]
        except Exception as exc:
            err_entry = [sym, classify_host_exc(exc), ("%s: %s" % (type(exc).__name__, str(exc)))[:200]]
        elapsed = mono() - t0
        if elapsed > _SLOW_SYMBOL_S:
            try:
                self._rt.queue_alert(
                    "DOWNLOAD_SLOW",
                    msg="download %s took %.1fs" % (sym, elapsed),
                    level="WARNING",
                    data={"job_id": job.job_id, "symbol": sym, "elapsed_s": round(elapsed, 2)},
                )
            except Exception:
                pass
        return err_entry

    def _finalize_job_locked(self, job):
        job.current_symbol = None
        job.finished_us = now_us()
        if self._stopping and job.done < job.total:
            job.state = "CANCELLED"
        elif job.failed_count == 0:
            job.state = "SUCCEEDED"
        elif job.failed_count >= job.total and job.total > 0:
            job.state = "FAILED"
        else:
            job.state = "PARTIAL"
        self._archive_locked(job)

    def _worker_loop(self):
        while True:
            with self._cv:
                while not self._stopping and not self._queue:
                    self._cv.wait(0.5)
                if self._stopping:
                    break
                job = self._queue.popleft()
                if job.state == "CANCELLED":
                    continue
                job.state = "RUNNING"
                job.started_us = now_us()
                self._active = job

            for sym in job.symbols:
                with self._lock:
                    if self._stopping:
                        break
                    job.current_symbol = sym
                err_entry = self._run_one_symbol(job, sym)
                with self._lock:
                    if err_entry is not None:
                        job.failed_count += 1
                        if len(job.failed) < _FAILED_CAP:
                            job.failed.append(err_entry)
                    job.done += 1

            with self._lock:
                self._finalize_job_locked(job)
                if self._active is job:
                    self._active = None

    def step_main(self):
        """Fallback M-thread download execution (download_thread='main'): max 1 symbol every >=200ms."""
        now_m = mono()
        if (now_m - self._last_main_step_mono) < _MAIN_STEP_INTERVAL_S:
            return
        with self._lock:
            if self._stopping:
                return
            job = self._active
            if job is None:
                if not self._queue:
                    return
                job = self._queue.popleft()
                if job.state == "CANCELLED":
                    return
                job.state = "RUNNING"
                job.started_us = now_us()
                self._active = job
            if job._idx >= len(job.symbols):
                self._finalize_job_locked(job)
                self._active = None
                return
            sym = job.symbols[job._idx]
            job.current_symbol = sym

        acquired = False
        if self._rt.config.dispatch_mode == "direct":
            acquired = self._rt.dispatcher.api_lock.acquire(False)
            if not acquired:
                return
        try:
            err_entry = self._run_one_symbol(job, sym)
        finally:
            if acquired:
                self._rt.dispatcher.api_lock.release()

        self._last_main_step_mono = mono()
        with self._lock:
            if err_entry is not None:
                job.failed_count += 1
                if len(job.failed) < _FAILED_CAP:
                    job.failed.append(err_entry)
            job.done += 1
            job._idx += 1
            if job._idx >= len(job.symbols) or self._stopping:
                self._finalize_job_locked(job)
                if self._active is job:
                    self._active = None

    def stop(self):
        with self._cv:
            self._stopping = True
            ts = now_us()
            while self._queue:
                job = self._queue.popleft()
                job.state = "CANCELLED"
                job.finished_us = ts
                self._archive_locked(job)
            self._cv.notify_all()
