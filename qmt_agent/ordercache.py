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

    def _unambiguous_tag(self, tag, local_id=None):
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
                if local_id is None:
                    return False
                entry.callback_order_ref = (self._day, local_id)
                return True
            first_id = evidence[1]
            if first_id is None:
                return False
            if local_id and local_id != first_id:
                entry.callback_order_ref = (self._day, None if first_id else local_id)
                return not first_id
            return True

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
            seq = None
            for match in matches:
                old = self._rows[match]
                if old == (domain, local_id, broker_id, tag):
                    self._unambiguous_tag(tag, local_id)
                    self._rows.move_to_end(match)
                    return
            if len(matches) == 1:
                candidate = next(iter(matches))
                _, old_local, old_broker, old_tag = self._rows[candidate]
                if all(not new or not old or new == old for new, old in (
                    (local_id, old_local), (broker_id, old_broker), (tag, old_tag),
                )):
                    seq = candidate
                    local_id, broker_id, tag = local_id or old_local, broker_id or old_broker, tag or old_tag
                    self._remove(seq)
            if seq is None:
                seq = next(self._seq)
            self._unambiguous_tag(tag, local_id)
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
