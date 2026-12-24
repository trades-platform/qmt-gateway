"""Pure (synchronous) cursor, de-duplication, gap and no-progress bookkeeping of the SDK (design D21).

``CursorBook`` owns the in-memory store image (``latest_epoch``, persisted ``observe_all``, per-account
``{epoch, seq}`` records) and the per-session state::

    begin_session(): owner_last.clear(); per account
        rec.epoch == latest_epoch -> N = rec.seq,  cursor = base = N
        rec (other epoch)         -> N = -2,       expect_resync
        no rec, earliest          -> N = 0,        cursor = base = 0
        no rec, live              -> N = -1        (cursor/base from replay_done)
    on_hello_ack(): latest_epoch = ack epoch; persisted observe_all != ack.observe_all -> visibility marker
    check_event()/commit_event(), commit_resync(), on_replay_done(), on_hb()   (exact D21 formulas)
    end_session(): no-progress accounting per (epoch, account)

Records are split in two views: ``mem`` (used for the next ``hello``) and ``records`` (persisted). An account that
sent a stored cursor takes the session epoch only after its ``resync``/``replay_done`` passed verification, so a
crash never pairs a new epoch with an old cursor; when the ``hello_ack`` epoch differs from the epoch of the cursor
just sent (``N > 0``), the account's old cursor is dropped from the session and a ``resync`` is required before any
event or ``replay_done`` (a server omitting it is a protocol error). An account sending ``N == 0`` (first
``earliest`` replay, or a stored cursor 0) has no old cursor and is replayed from the start of the session epoch: it
is persistable from ``hello_ack`` on, so a crash mid-replay keeps the processed cursor of that epoch (a later epoch
change is then announced by the server ``resync``).

Every inbound ``seq``/``pseq``/head is range-checked (int64, never ``bool``) and, without ``observe_all``, an event
must carry ``own == strategy_id``; violations are ``"protocol"``.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from qmt_gateway.sdk.seqstore import AccountRecord, StoreState

Verdict = Literal["deliver", "drop", "gap", "protocol"]
MarkerVerdict = Literal["ok", "gap", "protocol"]
NO_PROGRESS_LIMIT = 3
INT64_MAX = 2**63 - 1


def _int64(value: object, low: int) -> bool:
    return type(value) is int and low <= value <= INT64_MAX


def _utf8_sorted(items: Iterable[str]) -> list[str]:
    return sorted(items, key=lambda s: s.encode("utf-8"))


@dataclass(slots=True)
class StallTracker:
    """``(epoch, acc) -> (cursor, n)``: consecutive sessions that ended with deterministic failure evidence while the
    account was not yet verified live, at an unchanged cursor."""

    limit: int = NO_PROGRESS_LIMIT
    entries: dict[tuple[str, str], tuple[int, int]] = field(default_factory=dict)

    def record(self, epoch: str, acc: str, cursor: int) -> int:
        key = (epoch, acc)
        prev = self.entries.get(key)
        n = prev[1] + 1 if prev is not None and prev[0] == cursor else 1
        self.entries[key] = (cursor, n)
        return n

    def clear(self, acc: str) -> None:
        for key in [k for k in self.entries if k[1] == acc]:
            del self.entries[key]

    def count(self, epoch: str, acc: str) -> int:
        entry = self.entries.get((epoch, acc))
        return 0 if entry is None else entry[1]


@dataclass(frozen=True, slots=True)
class VisibilityMarker:
    """Accounts (sorted) and their stored cursors to announce with ``on_resync(acc, seq + 1, "visibility_changed")``;
    ``observe_all`` is the new value persisted only after every callback succeeded."""

    accounts: tuple[tuple[str, int], ...]
    observe_all: bool


class CursorBook:
    def __init__(
        self,
        strategy_id: str,
        accounts: Sequence[str],
        *,
        initial_replay: str = "live",
        stored: StoreState | None = None,
        stall_limit: int = NO_PROGRESS_LIMIT,
    ) -> None:
        self.strategy_id = strategy_id
        self.accounts: tuple[str, ...] = tuple(_utf8_sorted(accounts))
        self.initial_replay = initial_replay
        self.store_exists = stored is not None
        self.gateway_id: str | None = stored.gateway_id if stored is not None else None
        self.latest_epoch: str = stored.latest_epoch if stored is not None else ""
        self.persisted_observe_all: bool | None = stored.observe_all if stored is not None else None
        self.records: dict[str, AccountRecord] = dict(stored.accounts) if stored is not None else {}
        self.mem: dict[str, AccountRecord] = dict(self.records)
        self.dirty = False
        self.stall = StallTracker(limit=stall_limit)
        # ---- per session
        self.established = False
        self.session_epoch = ""
        self.observe_all = False
        self.sent: dict[str, int] = {}
        self.cursor: dict[str, int] = {}
        self.base: dict[str, int] = {}
        self.owner_last: dict[str, int] = {}
        self.expect_resync: set[str] = set()
        self.live: set[str] = set()
        self.acc_epoch: dict[str, str] = {}
        self.persistable: set[str] = set()
        self.decode_failure = False
        self.gap_accs: set[str] = set()
        self.proto_accs: set[str] = set()

    # ------------------------------------------------------------------ session start

    def begin_session(self, *, omit_cursors: bool = False) -> tuple[dict[str, int], str | None]:
        """Reset per-session state; returns ``(hello.last_seq_map, hello.seq_epoch or None)``."""
        self.established = False
        self.session_epoch = ""
        self.observe_all = False
        self.sent = {}
        self.cursor = {}
        self.base = {}
        self.owner_last = {}
        self.expect_resync = set()
        self.live = set()
        self.acc_epoch = {}
        self.persistable = set()
        self.decode_failure = False
        self.gap_accs = set()
        self.proto_accs = set()
        if omit_cursors:
            return {}, None
        # B6-01 + B7-N1 (§9.7): in negotiated mode after a process restart (self.accounts is empty before hello_ack),
        # seed the initial last_seq_map from ACTIVE persisted cursor records (skipping inactive/removed accounts!).
        target_accs = (
            self.accounts
            if self.accounts
            else tuple(_utf8_sorted(k for k, r in self.mem.items() if r.active))
        )
        for acc in target_accs:
            rec = self.mem.get(acc)
            if rec is not None and rec.epoch == self.latest_epoch:
                n = rec.seq
                self.cursor[acc] = self.base[acc] = n
                self.acc_epoch[acc] = rec.epoch
                stored = self.records.get(acc)
                if stored is not None and stored.epoch == rec.epoch:
                    self.persistable.add(acc)
            elif rec is not None:
                n = -2
                self.expect_resync.add(acc)
            elif self.initial_replay == "earliest":
                n = 0
                self.cursor[acc] = self.base[acc] = 0
            else:
                n = -1
            self.sent[acc] = n
        return dict(self.sent), (self.latest_epoch or None)

    def adopt_negotiated_accounts(
        self,
        ack_accounts: Sequence[str],
        *,
        omitted_cursors: bool = False,
    ) -> list[tuple[str, int]]:
        """Update ``self.accounts`` from ``hello_ack.accounts`` in negotiated mode (§9.7).

        Returns ``[(account_id, next_seq), ...]`` requiring ``on_resync(..., "server_resync")``
        (any acked account that has a stored cursor which was not sent in ``hello.last_seq_map``,
        plus newly added accounts).
        """
        _ = omitted_cursors
        prev_set = set(self.accounts)
        new_accs = tuple(_utf8_sorted(ack_accounts))
        self.accounts = new_accs
        resync_list: list[tuple[str, int]] = []
        for acc in new_accs:
            if acc not in self.sent:
                if self.initial_replay == "earliest":
                    self.sent[acc] = 0
                    self.cursor[acc] = self.base[acc] = 0
                else:
                    self.sent[acc] = -1
                stored_rec = self.records.get(acc)
                if stored_rec is not None:
                    resync_list.append((acc, stored_rec.seq + 1))
                elif prev_set and acc not in prev_set:
                    resync_list.append((acc, 1))
        # Keep removed account records locally marked active=False (§9.7, B7-N1):
        # - subsequent restarts do NOT send inactive accounts in last_seq_map (preserving B6 N6);
        # - if the account is later re-added, stored_rec still exists and triggers on_resync!
        active_set = set(new_accs)
        for k in list(self.sent):
            if k not in active_set:
                self.sent.pop(k, None)
                self.cursor.pop(k, None)
                self.base.pop(k, None)
                self.expect_resync.discard(k)
                self.persistable.discard(k)
                self.acc_epoch.pop(k, None)
        for k, rec in list(self.mem.items()):
            if k not in active_set and rec.active:
                self.mem[k] = AccountRecord(epoch=rec.epoch, seq=rec.seq, active=False)
            elif k in active_set and not rec.active:
                self.mem[k] = AccountRecord(epoch=rec.epoch, seq=rec.seq, active=True)
        for k, rec in list(self.records.items()):
            if k not in active_set and rec.active:
                self.records[k] = AccountRecord(epoch=rec.epoch, seq=rec.seq, active=False)
                self.dirty = True
            elif k in active_set and not rec.active:
                self.records[k] = AccountRecord(epoch=rec.epoch, seq=rec.seq, active=True)
                self.dirty = True
        return resync_list

    def on_hello_ack(self, *, gateway_id: str, seq_epoch: str, observe_all: bool) -> VisibilityMarker | None:
        """Session established (``server_proof`` verified). Returns the visibility marker to queue first, if any."""
        self.established = True
        self.gateway_id = gateway_id
        self.session_epoch = seq_epoch
        self.observe_all = observe_all
        if self.latest_epoch != seq_epoch:
            self.latest_epoch = seq_epoch
            self.dirty = True
        for acc in self.accounts:
            n = self.sent.get(acc, -1)
            if acc in self.cursor and (acc not in self.acc_epoch or n == 0):
                # N == 0 (earliest without record, or a stored cursor 0): no old cursor to protect and the server
                # replays this epoch from its start without resync, so progress is persistable in this epoch
                self.acc_epoch[acc] = seq_epoch
                self.persistable.add(acc)
            elif n > 0 and self.acc_epoch.get(acc) != seq_epoch:
                # stored cursor of another epoch was sent: it is void until the server's resync arrives
                self.expect_resync.add(acc)
                self.persistable.discard(acc)
                self.cursor.pop(acc, None)
                self.base.pop(acc, None)
                self.acc_epoch.pop(acc, None)
        marker: VisibilityMarker | None = None
        if self.store_exists and self.persisted_observe_all is not None and self.persisted_observe_all != observe_all:
            marker = VisibilityMarker(
                accounts=tuple((acc, self.records[acc].seq) for acc in _utf8_sorted(self.records)),
                observe_all=observe_all,
            )
        elif self.persisted_observe_all is None:
            self.persisted_observe_all = observe_all
            self.dirty = True
        self.store_exists = True
        return marker

    def visibility_done(self, marker: VisibilityMarker) -> None:
        self.persisted_observe_all = marker.observe_all
        self.dirty = True

    # ------------------------------------------------------------------ events and markers

    def check_event(self, acc: str, seq: int, pseq: int, own: str | None = None) -> Verdict:
        if acc not in self.sent or acc not in self.cursor or acc in self.expect_resync:
            self.proto_accs.add(acc)
            return "protocol"
        if (
            not _int64(seq, 1)
            or not _int64(pseq, 0)
            or pseq >= seq
            or (not self.observe_all and own != self.strategy_id)
        ):
            self.proto_accs.add(acc)
            return "protocol"
        cur = self.cursor[acc]
        if seq <= cur:
            return "drop"
        if self.observe_all:
            gap = seq != cur + 1
        else:
            prev = self.owner_last.get(acc)
            gap = pseq > self.base[acc] if prev is None else pseq != prev
        if gap:
            self.gap_accs.add(acc)
            return "gap"
        return "deliver"

    def commit_event(self, acc: str, seq: int, own: str | None = None) -> None:
        old = self.cursor[acc]
        self.cursor[acc] = seq
        if not self.observe_all or own == self.strategy_id:
            self.owner_last[acc] = seq
        epoch = self.acc_epoch.get(acc, self.session_epoch)
        self.mem[acc] = AccountRecord(epoch=epoch, seq=seq)
        if acc in self.persistable:
            self.records[acc] = AccountRecord(epoch=epoch, seq=seq)
            self.dirty = True
        if seq > old:
            self.stall.clear(acc)

    def check_resync(self, acc: str, seq: int) -> bool:
        if acc not in self.sent or not _int64(seq, 1):
            self.proto_accs.add(acc)
            return False
        return True

    def commit_resync(self, acc: str, seq: int) -> None:
        self.cursor[acc] = self.base[acc] = seq - 1
        self.owner_last.pop(acc, None)
        self.expect_resync.discard(acc)
        self.acc_epoch[acc] = self.session_epoch
        self.persistable.add(acc)
        rec = AccountRecord(epoch=self.session_epoch, seq=seq - 1)
        self.mem[acc] = self.records[acc] = rec
        self.dirty = True

    def on_replay_done(self, acc: str, head: int, owner_head: int) -> MarkerVerdict:
        if (
            acc not in self.sent
            or acc in self.expect_resync
            or not _int64(head, 0)
            or not _int64(owner_head, 0)
            or owner_head > head
        ):
            self.proto_accs.add(acc)
            return "protocol"
        if acc not in self.cursor:
            self.base[acc] = self.cursor[acc] = head
        elif self.observe_all and self.cursor[acc] != head:
            self.gap_accs.add(acc)
            return "gap"
        elif not self.observe_all and owner_head > max(self.owner_last.get(acc, -1), self.base[acc]):
            self.gap_accs.add(acc)
            return "gap"
        self.cursor[acc] = max(self.cursor[acc], head)
        self.acc_epoch[acc] = self.session_epoch
        self.persistable.add(acc)
        rec = AccountRecord(epoch=self.session_epoch, seq=self.cursor[acc])
        self.mem[acc] = self.records[acc] = rec
        self.live.add(acc)
        self.dirty = True
        self.stall.clear(acc)
        return "ok"

    def on_hb(self, owner_heads: Mapping[str, int], account_heads: Mapping[str, int] | None) -> list[str]:
        """Accounts whose ``hb`` head reveals a missing tail (LIVE accounts only)."""
        gaps: list[str] = []
        for acc in _utf8_sorted(self.live):
            if self.observe_all:
                h = (account_heads or {}).get(acc)
                if h is not None and h > self.cursor[acc]:
                    gaps.append(acc)
            else:
                h = owner_heads.get(acc)
                if h is not None and h > max(self.owner_last.get(acc, -1), self.base[acc]):
                    gaps.append(acc)
        self.gap_accs.update(gaps)
        return gaps

    @property
    def all_live(self) -> bool:
        return bool(self.accounts) and all(acc in self.live for acc in self.accounts)

    def hb_last_seq_map(self) -> dict[str, int]:
        return {acc: self.cursor[acc] for acc in self.accounts if acc in self.cursor}

    # ------------------------------------------------------------------ session end

    def end_session(self) -> str | None:
        """No-progress accounting; returns the first account that reached the limit (``FAILED("no_progress")``)."""
        if not self.established:
            return None
        failed: str | None = None
        for acc in self.accounts:
            if acc in self.live:
                continue
            if not (self.decode_failure or acc in self.gap_accs or acc in self.proto_accs):
                continue
            cur = self.cursor.get(acc, self.sent.get(acc, -1))
            if self.stall.record(self.session_epoch, acc, cur) >= self.stall.limit and failed is None:
                failed = acc
        self.established = False
        return failed

    # ------------------------------------------------------------------ persistence

    def snapshot(self) -> StoreState | None:
        if self.gateway_id is None or self.persisted_observe_all is None:
            return None
        return StoreState(
            strategy_id=self.strategy_id,
            gateway_id=self.gateway_id,
            observe_all=self.persisted_observe_all,
            latest_epoch=self.latest_epoch,
            accounts=dict(self.records),
        )


__all__ = [
    "INT64_MAX",
    "CursorBook",
    "MarkerVerdict",
    "NO_PROGRESS_LIMIT",
    "StallTracker",
    "Verdict",
    "VisibilityMarker",
]
