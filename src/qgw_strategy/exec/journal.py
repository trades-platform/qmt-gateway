"""Append-only ``exec.jsonl`` journal with ``O_APPEND + fsync`` and atomic compaction (I6, doc §5.1)."""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Protocol


class ExecJournalProtocol(Protocol):
    """Persistence interface used by ``ExecutionManager`` before placing orders (I6)."""

    def append_sync(self, record: Mapping[str, Any]) -> None: ...
    def load_all(self) -> list[dict[str, Any]]: ...
    def compact_atomic(self, records: Sequence[Mapping[str, Any]]) -> None: ...


class MemoryExecJournal:
    """In-memory ``exec.jsonl`` stand-in for deterministic unit tests."""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def append_sync(self, record: Mapping[str, Any]) -> None:
        self.records.append(dict(record))

    def load_all(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self.records]

    def compact_atomic(self, records: Sequence[Mapping[str, Any]]) -> None:
        self.records = [dict(r) for r in records]


class FileExecJournal:
    """Durable ``exec.jsonl`` writer using ``O_APPEND + fsync`` and atomic ``tmp -> fsync -> replace`` compaction."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def append_sync(self, record: Mapping[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        raw = (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if sys.platform == "win32":
            flags |= os.O_BINARY
        fd = os.open(self.path, flags, 0o600)
        try:
            view = memoryview(raw)
            written = 0
            while written < len(raw):
                n = os.write(fd, view[written:])
                if n <= 0:
                    raise OSError("short write to exec.jsonl")
                written += n
            os.fsync(fd)
        finally:
            os.close(fd)

    def load_all(self) -> list[dict[str, Any]]:
        if not self.path.is_file():
            return []
        out: list[dict[str, Any]] = []
        for raw_line in self.path.read_bytes().splitlines():
            s = raw_line.strip()
            if not s:
                continue
            try:
                obj = json.loads(s.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if isinstance(obj, dict):
                out.append(obj)
        return out

    def compact_atomic(self, records: Sequence[Mapping[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lines = [(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8") for rec in records]
        blob = b"".join(lines)
        tmp = self.path.parent / f".exec.{os.getpid()}.{time.monotonic_ns()}.tmp"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if sys.platform == "win32":
            flags |= os.O_BINARY
        fd = os.open(tmp, flags, 0o600)
        try:
            if blob:
                view = memoryview(blob)
                written = 0
                while written < len(blob):
                    n = os.write(fd, view[written:])
                    if n <= 0:
                        raise OSError("short write to exec.jsonl tmp")
                    written += n
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.path)


ExecJournal = FileExecJournal

__all__ = [
    "ExecJournal",
    "ExecJournalProtocol",
    "FileExecJournal",
    "MemoryExecJournal",
]
