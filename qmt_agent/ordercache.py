# -*- coding: utf-8 -*-
"""Bounded, day-local correlation for order, deal and order-error callbacks."""

from collections import OrderedDict
from datetime import date
import itertools
import re
import threading


def _order_id(value):
    value = "" if value is None else str(value).strip()
    return "" if value in ("0", "-1") else value


def _domain(row):
    symbol = row.get("symbol") or ""
    exchange = row.get("exchange") or symbol.partition(".")[2]
    if symbol and exchange and "." not in symbol:
        symbol += "." + exchange
    return (row.get("account_type") or "", row.get("broker_account_id") or "", exchange, symbol)


def _merge_fields(left, right):
    """Merge complementary fields, returning None if both rows supply different values."""
    if any(a and b and a != b for a, b in zip(left, right)):
        return None
    return tuple(a or b for a, b in zip(left, right))


class OrderCallbackCache(object):
    def __init__(self, journal, capacity=4096, today=None):
        self._journal = journal
        self._capacity = capacity
        self._today = today or (lambda: date.today().strftime("%Y%m%d"))
        self._day = None
        self._lock = threading.Lock()
        self._rows = OrderedDict()
        self._index = {}
        self._seq = itertools.count()

    def _current_day(self, row):
        day = self._today()
        if day != self._day:
            self._day = day
            self._rows.clear()
            self._index.clear()
        business_day = row.get("insert_date") or row.get("trade_date")
        return not business_day or business_day >= day

    def _unambiguous_tag(self, tag, ids=None):
        """Keep split evidence with the bounded dispatch journal, even when the order row is evicted."""
        if not tag or not re.fullmatch(r"[0-9A-Z]{11}", tag):
            return False
        journal = self._journal
        with journal.lock:
            entry = journal.get(tag)
            if entry is None or entry.method != "place_order" or entry.t_start_us is None:
                return False
            evidence = entry.callback_order_ref
            if evidence is None or evidence[0] != self._day:
                if ids is None:
                    return False
                entry.callback_order_ref = (self._day, ids)
                return True
            known_ids = evidence[1]
            if known_ids is None:
                return False
            if ids is None:
                return True
            merged = _merge_fields(known_ids, ids)
            entry.callback_order_ref = (self._day, merged)
            return merged is not None

    @staticmethod
    def _keys(domain, local_id, broker_id):
        return [(domain, kind, value) for kind, value in (("local", local_id), ("broker", broker_id)) if value]

    def _matches(self, keys):
        matches = set()
        for key in keys:
            matches.update(self._index.get(key, ()))
        return matches

    def _remove(self, seq):
        domain, local_id, broker_id, _tag = self._rows.pop(seq)
        for key in self._keys(domain, local_id, broker_id):
            bucket = self._index[key]
            bucket.remove(seq)
            if not bucket:
                del self._index[key]

    def _merge_matches(self, matches, fields):
        if len(matches) == 2:
            local_id, broker_id, _tag = fields
            # Only a row carrying both IDs can unite two previously disjoint index entries.
            if not local_id or not broker_id or {self._rows[seq][1:3] for seq in matches} != {
                (local_id, ""), ("", broker_id),
            }:
                return None
        elif len(matches) != 1:
            return None
        for seq in matches:
            fields = _merge_fields(fields, self._rows[seq][1:])
            if fields is None:
                return None
        return fields

    def observe(self, row):
        domain = _domain(row)
        local_id = _order_id(row.get("order_id"))
        broker_id = _order_id(row.get("order_sys_id"))
        keys = self._keys(domain, local_id, broker_id)
        tag = row.get("remark") or ""
        with self._lock:
            if not self._current_day(row) or not keys or not all(domain):
                return
            matches = self._matches(keys)
            for match in matches:
                if self._rows[match] == (domain, local_id, broker_id, tag):
                    self._unambiguous_tag(tag, (local_id, broker_id))
                    self._rows.move_to_end(match)
                    return
            merged = self._merge_matches(matches, (local_id, broker_id, tag))
            if merged is None:
                seq = next(self._seq)
            else:
                seq = min(matches)
                local_id, broker_id, tag = merged
                for match in matches:
                    self._remove(match)
            self._unambiguous_tag(tag, (local_id, broker_id))
            self._rows[seq] = (domain, local_id, broker_id, tag)
            for key in self._keys(domain, local_id, broker_id):
                self._index.setdefault(key, set()).add(seq)
            while len(self._rows) > self._capacity:
                self._remove(next(iter(self._rows)))

    def backfill(self, row):
        domain = _domain(row)
        local_id = _order_id(row.get("order_id"))
        broker_id = _order_id(row.get("order_sys_id"))
        with self._lock:
            if not self._current_day(row):
                return
            matches = self._matches(self._keys(domain, local_id, broker_id))
            if len(matches) != 1:
                return
            _, known_local, known_broker, tag = self._rows[next(iter(matches))]
            if not self._unambiguous_tag(tag):
                return
            if ((local_id and known_local and local_id != known_local)
                    or (broker_id and known_broker and broker_id != known_broker)
                    or (row.get("remark") and row["remark"] != tag)):
                return
            for key, value in (("remark", tag), ("order_id", known_local), ("order_sys_id", known_broker)):
                if value and not row.get(key):
                    row[key] = value
