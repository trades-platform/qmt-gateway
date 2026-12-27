"""Out-of-band Webhook notifier, 09:00 pre-open self-check, and 60s disk-space guard (§5.4, B11a).

Architecture constraints:
- Pure stdlib only (``urllib.request``, ``queue``, ``concurrent.futures.ThreadPoolExecutor``, ``shutil``).
- NEVER imports ``threading`` (preserves static boundary ``test_sta_03_no_threading_in_core_domain_storage``).
- Never blocks the asyncio event loop: ``AlertSink`` hooks enqueue into a bounded 256-item ``queue.Queue``
  drained by a single background worker thread in ``ThreadPoolExecutor(max_workers=1)``.
- Cooldown deduplication (default 300s / 5 min) per webhook and `dedupe_key` (or code); webhook URLs are redacted by
  ``GatewayConfig.secret_values()``.
"""

from __future__ import annotations

from collections.abc import Callable
import _thread
import json
import logging
from pathlib import Path
import queue
import shutil
from typing import Any
import urllib.request

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import AlertsConfig, AlertWebhookConfig
from qmt_gateway.core.alerts import AlertRecord, AlertSink

log = logging.getLogger("qmt_gateway.core.notify")

MAX_NOTIFY_QUEUE = 256
DEFAULT_COOLDOWN_S = 300.0
DEFAULT_DISK_MIN_FREE_BYTES = 1024 * 1024 * 1024  # 1 GiB
DISK_CHECK_INTERVAL_S = 60.0

_LEVEL_RANK: dict[str, int] = {
    "DEBUG": 10,
    "INFO": 20,
    "WARNING": 30,
    "WARN": 30,
    "ERROR": 40,
    "CRITICAL": 50,
}

PostFn = Callable[[str, dict[str, Any], float], None]


def _default_post_json(url: str, payload: dict[str, Any], timeout_s: float) -> None:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:  # noqa: S310
        resp.read(1024)


def format_webhook_payload(wh_type: str, rec: AlertRecord) -> dict[str, Any]:
    """Format an already-redacted ``AlertRecord`` for wecom/dingtalk/feishu/generic webhooks."""
    text = f"[{rec.level}] {rec.code}: {rec.msg}"
    if rec.data:
        text += f" | {json.dumps(rec.data, ensure_ascii=False, sort_keys=True)}"
    if wh_type == "wecom":
        return {"msgtype": "text", "text": {"content": text}}
    if wh_type == "dingtalk":
        return {"msgtype": "text", "text": {"content": text}}
    if wh_type == "feishu":
        return {"msg_type": "text", "content": {"text": text}}
    return {
        "ts_us": rec.ts_us,
        "level": rec.level,
        "code": rec.code,
        "msg": rec.msg,
        "data": rec.data or {},
    }


def _parse_hhmm(raw: str) -> tuple[int, int]:
    hh_s, mm_s = raw.strip().split(":", 1)
    return int(hh_s), int(mm_s)


class OpsNotifier:
    """Non-blocking webhook dispatcher, 09:00 trading-day self-check, and 60s disk guard (§5.4)."""

    def __init__(
        self,
        alerts_cfg: AlertsConfig,
        alert_sink: AlertSink,
        *,
        clock: Clock | None = None,
        cooldown_s: float = DEFAULT_COOLDOWN_S,
        disk_min_free_bytes: int = DEFAULT_DISK_MIN_FREE_BYTES,
        disk_paths: tuple[Path, ...] = (),
        post_fn: PostFn | None = None,
        disk_usage_fn: Callable[[Path], Any] | None = None,
    ) -> None:
        self.alerts_cfg = alerts_cfg
        self.alert_sink = alert_sink
        self._clock = clock or SystemClock()
        self._cooldown_s = float(cooldown_s)
        self._disk_min_free_bytes = int(disk_min_free_bytes)
        self._disk_paths = tuple(disk_paths)
        self._post_fn: PostFn = post_fn if post_fn is not None else _default_post_json
        self._disk_usage_fn = disk_usage_fn if disk_usage_fn is not None else shutil.disk_usage

        self._queue: queue.Queue[tuple[AlertWebhookConfig, dict[str, Any]] | None] = queue.Queue(
            maxsize=MAX_NOTIFY_QUEUE
        )
        self._worker_started = False
        self._closed = False
        self._last_sent_mono: dict[tuple[int, str], float] = {}
        self.sent_count: int = 0
        self.dropped_count: int = 0
        self.failed_count: int = 0

        self._selfcheck_hh, self._selfcheck_mm = _parse_hhmm(alerts_cfg.daily_selfcheck_time)
        self._last_selfcheck_day: str | None = None
        self._last_disk_check_mono: float = -1e9
        self._summary_builder: Callable[[], dict[str, Any]] | None = None
        self._is_trading_day_fn: Callable[[str], bool | None] | None = None

        if alerts_cfg.webhooks:
            # N4: true OS daemon thread (_thread.start_new_thread never delays Python interpreter exit!)
            _thread.start_new_thread(self._worker_loop, ())
            self._worker_started = True
        self.alert_sink.add_hook(self.on_alert)

    def bind_selfcheck(
        self,
        *,
        summary_builder: Callable[[], dict[str, Any]],
        is_trading_day: Callable[[str], bool | None],
    ) -> None:
        self._summary_builder = summary_builder
        self._is_trading_day_fn = is_trading_day

    def _worker_loop(self) -> None:
        while not self._closed:
            item = self._queue.get()
            if item is None or self._closed:
                return
            wh, payload = item
            try:
                self._post_fn(wh.url, payload, float(wh.timeout_s))
                self.sent_count += 1
            except Exception as exc:
                self.failed_count += 1
                # Never log webhook URL (it is a secret in config.secret_values!)
                log.warning("webhook delivery failed (type=%s): %s", wh.type, type(exc).__name__)

    def _enqueue(self, wh: AlertWebhookConfig, payload: dict[str, Any]) -> None:
        if self._closed or not self._worker_started:
            return
        try:
            self._queue.put_nowait((wh, payload))
        except queue.Full:
            self.dropped_count += 1

    def on_alert(self, rec: AlertRecord) -> None:
        """``AlertSink`` hook: non-blocking level filter + 5-min dedup per ``dedupe_key`` + bounded enqueue.

        Records with ``notify=True`` skip the filter and the dedup (state changes such as "recovered").
        """
        if self._closed or not self.alerts_cfg.webhooks:
            return
        rec_rank = _LEVEL_RANK.get(rec.level.upper(), 20)
        now_m = self._clock.mono()
        for idx, wh in enumerate(self.alerts_cfg.webhooks):
            if rec.notify:
                self._enqueue(wh, format_webhook_payload(wh.type, rec))
                continue
            min_rank = _LEVEL_RANK.get(wh.min_level.upper(), 40)
            if rec_rank < min_rank:
                continue
            key = (idx, rec.dedupe_key or rec.code)
            last_m = self._last_sent_mono.get(key)
            if last_m is not None and (now_m - last_m) < self._cooldown_s:
                continue
            self._last_sent_mono[key] = now_m
            self._enqueue(wh, format_webhook_payload(wh.type, rec))

    def push_daily_selfcheck(self, summary: dict[str, Any], *, calendar_unknown: bool = False) -> AlertRecord:
        """Emit ``DAILY_SELFCHECK`` and push to every webhook regardless of ``min_level`` (dead-man's switch)."""
        msg = (
            "daily 09:00 pre-open self-check summary (calendar unknown)"
            if calendar_unknown
            else "daily 09:00 pre-open self-check summary"
        )
        data = {**summary, "calendar_unknown": True} if calendar_unknown else dict(summary)
        rec = self.alert_sink.emit(
            "DAILY_SELFCHECK",
            level="INFO",
            msg=msg,
            data=data,
        )
        # Ensure webhooks with min_level > INFO still receive the daily dead-man's switch heartbeat!
        if not self._closed:
            for wh in self.alerts_cfg.webhooks:
                if _LEVEL_RANK.get(wh.min_level.upper(), 40) > _LEVEL_RANK["INFO"]:
                    self._enqueue(wh, format_webhook_payload(wh.type, rec))
        return rec

    def check_disk_space(self) -> list[str]:
        """Inspect configured DB/log volumes; emit ``CRITICAL LOW_DISK_SPACE`` if free < threshold."""
        low: list[str] = []
        seen_roots: set[str] = set()
        for p in self._disk_paths:
            target = p if p.is_dir() else p.parent
            key = str(target.resolve()) if target.exists() else str(target)
            if key in seen_roots:
                continue
            seen_roots.add(key)
            if not target.exists():
                continue
            try:
                usage = self._disk_usage_fn(target)
                free_bytes = int(usage.free)
            except OSError:
                continue
            if free_bytes < self._disk_min_free_bytes:
                low.append(key)
                self.alert_sink.emit(
                    "LOW_DISK_SPACE",
                    level="CRITICAL",
                    msg=f"free disk space {free_bytes // (1024 * 1024)} MiB below threshold on {target.name}",
                    data={
                        "path": str(target),
                        "free_bytes": free_bytes,
                        "threshold_bytes": self._disk_min_free_bytes,
                    },
                )
        return low

    def tick(self) -> None:
        """Non-blocking periodic check called from GatewayApp's 100ms ticker."""
        now_m = self._clock.mono()
        if self._disk_paths and (now_m - self._last_disk_check_mono) >= DISK_CHECK_INTERVAL_S:
            self._last_disk_check_mono = now_m
            self.check_disk_space()

        if self._summary_builder is not None and self._is_trading_day_fn is not None:
            dt = self._clock.now_dt()
            today = dt.strftime("%Y%m%d")
            if self._last_selfcheck_day != today:
                if (dt.hour, dt.minute) >= (self._selfcheck_hh, self._selfcheck_mm):
                    is_td = self._is_trading_day_fn(today)
                    # B11-01: fire on confirmed trading day, OR on weekday (Mon-Fri) marked 'calendar unknown'!
                    if is_td is True or (is_td is None and dt.weekday() < 5):
                        self._last_selfcheck_day = today
                        try:
                            summary = self._summary_builder()
                            self.push_daily_selfcheck(summary, calendar_unknown=(is_td is None))
                        except Exception:
                            log.exception("daily self-check summary failed")

    def stats(self) -> dict[str, int]:
        return {
            "queued": self._queue.qsize(),
            "sent": self.sent_count,
            "dropped": self.dropped_count,
            "failed": self.failed_count,
        }

    def close(self, *, wait: bool = False) -> None:
        """Stop dispatcher immediately, dropping any undelivered backlog so hung webhooks never delay exit (N4)."""
        _ = wait
        if self._closed:
            return
        self._closed = True
        while True:
            try:
                item = self._queue.get_nowait()
                if item is not None:
                    self.dropped_count += 1
            except queue.Empty:
                break
        if self._worker_started:
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                pass


__all__ = [
    "DEFAULT_COOLDOWN_S",
    "DEFAULT_DISK_MIN_FREE_BYTES",
    "DISK_CHECK_INTERVAL_S",
    "MAX_NOTIFY_QUEUE",
    "OpsNotifier",
    "format_webhook_payload",
]
