# -*- coding: utf-8 -*-
"""Resident trade pull-diff (Issue #4): order_update / trade events synthesized from get_trade_detail_data snapshots.

Python 3.6 compatible, zero third-party deps; every host call goes through ``rt.backend``. Runs only on the resident
pump thread. Push sources (callback caches / hooks) keep priority: once an account delivered a real push event the
pull only fills gaps that persist for ``trade_pull_gap_grace_s``. Trades are only ever taken from real DEAL rows and
never synthesized from ORDER.traded_volume; the pull never emits order_error.
"""

from collections import OrderedDict
import logging

from qmt_agent.compat import mono
from qmt_agent.constants import (
    STATUS_PART_SUCC,
    STATUS_PARTSUCC_CANCEL,
    STATUS_REPORTED,
    STATUS_REPORTED_CANCEL,
    STATUS_UNREPORTED,
    STATUS_WAIT_REPORTING,
)
from qmt_agent.normalize import (
    _MISSING,
    _ORDER_ATTRS,
    _TRADE_ATTRS,
    _clean_str,
    _safe_getattr,
    _split_symbol,
    clean_sysid,
    normalize_date,
    normalize_order,
    normalize_trade,
)

log = logging.getLogger("qmt_agent.pulldiff")

OPEN_ORDER_STATUSES = frozenset((
    STATUS_UNREPORTED,
    STATUS_WAIT_REPORTING,
    STATUS_REPORTED,
    STATUS_REPORTED_CANCEL,
    STATUS_PARTSUCC_CANCEL,
    STATUS_PART_SUCC,
))
PULL_FIRST_DELAY_S = 0.015
PULL_HOT_WINDOW_S = 5.0
PULL_COST_FACTOR = 5.0
PULL_COST_ALPHA = 0.2
PULL_SLOW_MS = 20.0
PULL_ALERT_INTERVAL_S = 10.0
ORDER_KEYS_CAP = 8192
DEAL_KEYS_CAP = 65536
LOCAL_TAGS_CAP = 4096

_ORDER_CANDS = dict(_ORDER_ATTRS)
_TRADE_CANDS = dict(_TRADE_ATTRS)
# Raw fingerprint columns; indexes 0..4 identify the row, 5..10 carry its diffable state.
_ORDER_FP = tuple(
    _ORDER_CANDS[n]
    for n in (
        "order_sys_id",
        "remark",
        "insert_date",
        "exchange",
        "instrument",
        "status",
        "traded_volume",
        "left_volume",
        "traded_amount",
        "traded_price",
        "cancel_info",
    )
)
_DEAL_FP = tuple(
    _TRADE_CANDS[n] for n in ("trade_id", "order_sys_id", "trade_date", "exchange", "instrument", "remark")
)


def _read_fp(obj, table):
    """First present candidate per column (same precedence as normalize._extract_table), as a hashable tuple.

    NaN is folded to None: NaN != NaN would otherwise make every row_cache lookup of that row miss."""
    out = []
    if isinstance(obj, dict):
        for cands in table:
            val = None
            for name in cands:
                if name in obj:
                    val = obj[name]
                    break
            if isinstance(val, float) and val != val:
                val = None
            out.append(val)
    else:
        for cands in table:
            val = None
            for name in cands:
                v = _safe_getattr(obj, name)
                if v is not _MISSING:
                    val = v
                    break
            if isinstance(val, float) and val != val:
                val = None
            out.append(val)
    return tuple(out)


def _upper(raw):
    s = _clean_str(raw)
    return s.upper() if s else ""


def _date_ok(st, want, have):
    """A pushed order's insert_date ``want`` may resolve to a pull key dated ``have``: same day, or a date-less
    push onto a key of the current order day (never onto an older day's reused sysid)."""
    if not have:
        return True
    if want:
        return have == want
    return have >= st.order_day


def order_dstate(norm):
    """Diffable order state; traded_amount/traded_price are included so an amount-only completion still ships."""
    return (
        norm.get("status"),
        norm.get("traded_volume"),
        norm.get("left_volume"),
        norm.get("traded_amount"),
        norm.get("traded_price"),
        norm.get("cancel_info") or "",
    )


class _Acct(object):
    __slots__ = (
        "baid",
        "atype",
        "seeded",
        "next_due",
        "hot_until",
        "push_active",
        "orders",
        "emitted",
        "pending",
        "open_keys",
        "row_cache",
        "sid_index",
        "sid_exchs",
        "rem_index",
        "order_day",
        "order_roll",
        "deal_seen",
        "deal_ids",
        "deal_pending",
        "deal_cache",
        "deal_day",
        "deal_roll",
        "cost_ewma",
        "pulls",
    )

    def __init__(self, baid, atype):
        self.baid = baid
        self.atype = atype
        self.seeded = False
        self.next_due = 0.0
        self.hot_until = -1e9
        self.push_active = False
        self.orders = OrderedDict()  # key -> latest host dstate
        self.emitted = {}  # key -> last dstate shipped by any source (pull or push)
        self.pending = {}  # key -> (dstate, first_seen, emitted_at_start) gap candidates while push_active
        self.open_keys = set()
        self.row_cache = {}  # raw ORDER fingerprint -> key (rows unchanged since the last pull)
        self.sid_index = {}  # (exchange, sysid) -> key (SH/SZ number their contracts independently)
        self.sid_exchs = set()  # exchanges present in sid_index (exchange-less push lookups probe these)
        self.rem_index = {}  # remark -> sysid-less placeholder key (date, exch, "R:"+remark)
        self.order_day = ""
        self.order_roll = False  # older-day keys still listed by the host: purge once they leave the snapshot
        self.deal_seen = OrderedDict()  # dkey -> True
        self.deal_ids = OrderedDict()  # trade_id -> [(trade_date, exchange, sysid)] observed from push sources
        self.deal_pending = {}  # dkey -> first_seen while push_active
        self.deal_cache = {}  # raw DEAL fingerprint -> dkey
        self.deal_day = ""
        self.deal_roll = False
        self.cost_ewma = 0.0
        self.pulls = 0


class TradePullDiff(object):
    """Per-account ORDER/DEAL snapshot diff with independent tiered timers (HOT / OPEN / IDLE)."""

    def __init__(self, rt, clock=None, logger=None):
        self.rt = rt
        self.log = logger if logger is not None else log
        cfg = rt.config
        self.config = cfg
        self.clock = clock or mono
        self.enabled = cfg.trade_pull_mode != "off"
        self.hot_s = cfg.trade_pull_hot_ms / 1000.0
        self.open_s = cfg.trade_pull_open_ms / 1000.0
        self.idle_s = cfg.trade_pull_idle_ms / 1000.0
        self.grace_s = cfg.trade_pull_gap_grace_s
        self.unseen_s = cfg.trade_pull_place_unseen_s
        self.placeholders = cfg.sysid_placeholders
        self.include_raw = cfg.normalize_include_raw
        self._accts = OrderedDict()
        self._by_baid = {}
        for a in cfg.accounts:
            st = _Acct(a["broker_account_id"], a["account_type"])
            self._accts[(st.baid, st.atype)] = st
            self._by_baid.setdefault(st.baid, []).append(st)
        self._pull_keys = tuple(self._accts)
        self._pull_cursor = 0
        self._local_tags = OrderedDict()  # tag -> [acct or None, placed_mono, seen]
        self._alert_at = {}
        self.pulls = 0
        self.host_calls = 0
        self.emits_order = 0
        self.emits_deal = 0
        self.gapfills = 0
        self.migrations = 0
        self.errors = 0
        self.place_not_seen = 0

    # ---- scheduling ----

    def next_due(self):
        if not self.enabled or not self._accts:
            return None
        return min(st.next_due for st in self._accts.values())

    def maybe_pull(self, now=None, max_accounts=None):
        """Pull due accounts. A bounded timer tick rotates so hot accounts cannot starve their peers."""
        if not self.enabled:
            return 0
        now = self.clock() if now is None else now
        n = 0
        if max_accounts is None:
            for st in self._accts.values():
                if now >= st.next_due:
                    self._pull_account(st, now)
                    n += 1
            return n
        count = len(self._pull_keys)
        for _ in range(count):
            if n >= max_accounts:
                break
            key = self._pull_keys[self._pull_cursor]
            self._pull_cursor = (self._pull_cursor + 1) % count
            st = self._accts[key]
            if now >= st.next_due:
                self._pull_account(st, now)
                n += 1
        return n

    def seed_all(self):
        """Before the first connect: absorb every existing order/trade into the baseline without emitting."""
        if not self.enabled:
            return
        now = self.clock()
        for st in self._accts.values():
            self._pull_account(st, now)
        self.log.info(
            "trade pull-diff seeded: %s",
            ", ".join(
                "%s/%s=%s(%d orders, %d deals)"
                % (_mask(st.baid), st.atype, "ok" if st.seeded else "retry", len(st.orders), len(st.deal_seen))
                for st in self._accts.values()
            ),
        )

    def on_trade_rpc(self, params, now, hot_window_s=PULL_HOT_WINDOW_S):
        """place_order / cancel_order executed: HOT tier for the RPC's account, first pull after 15ms (never 0ms)."""
        if not self.enabled:
            return
        accts = []
        if isinstance(params, dict) and params.get("broker_account_id"):
            accts = self._resolve(params.get("broker_account_id"), params.get("account_type"))
        if not accts:
            accts = list(self._accts.values())
        for st in accts:
            if now + hot_window_s > st.hot_until:
                st.hot_until = now + hot_window_s
            first = now + PULL_FIRST_DELAY_S
            if first < st.next_due:
                st.next_due = first

    def _interval(self, st, now):
        if now < st.hot_until:
            base = self.hot_s
        elif st.open_keys:
            base = self.open_s
        else:
            base = self.idle_s
        return max(base, PULL_COST_FACTOR * st.cost_ewma)

    # ---- local placements (delayed-seed protection + PLACE_NOT_SEEN) ----

    def note_placed(self, tag, broker_account_id, account_type):
        if not self.enabled or not tag:
            return
        accts = self._resolve(broker_account_id, account_type)
        tags = self._local_tags
        key = tag.strip().upper()
        tags[key] = [accts[0] if len(accts) == 1 else None, self.clock(), False]
        tags.move_to_end(key)
        while len(tags) > LOCAL_TAGS_CAP:
            tags.popitem(last=False)

    def forget_placed(self, tag):
        if tag:
            self._local_tags.pop(tag.strip().upper(), None)

    def _check_unseen(self, st, now):
        tags = self._local_tags
        if not tags:
            return
        for tag, ent in list(tags.items()):
            if ent[0] is not None and ent[0] is not st:
                continue
            if ent[2]:
                del tags[tag]
            elif (now - ent[1]) >= self.unseen_s:
                del tags[tag]
                self.place_not_seen += 1
                age = round(now - ent[1], 3)
                self.log.warning("placed order %s not visible in ORDER snapshot after %.1fs", tag, age)
                self._defer_alert(
                    "PLACE_NOT_SEEN",
                    "placed order %s not visible in ORDER snapshot after %.1fs" % (tag, age),
                    {"broker_tag": tag, "broker_account_mask": _mask(st.baid), "account_type": st.atype, "age_s": age},
                )

    # ---- push observation ----

    def _resolve(self, broker_account_id, account_type):
        baid = broker_account_id or ""
        if account_type:
            st = self._accts.get((baid, account_type))
            return [st] if st is not None else []
        return list(self._by_baid.get(baid, ()))

    def observe_push(self, kind, norm):
        """A hook/cache event was emitted: the account turns push_active and the pull records it as shipped."""
        if not self.enabled:
            return
        accts = self._resolve(norm.get("broker_account_id"), norm.get("account_type"))
        for st in accts:
            if not st.push_active:
                st.push_active = True
                self.log.info(
                    "trade pull-diff: %s/%s push source active; pull switches to gap-fill only",
                    _mask(st.baid),
                    st.atype,
                )
        if len(accts) != 1:
            return
        st = accts[0]
        if kind == "order":
            key = self._key_from_norm(st, norm)
            if key is not None:
                st.emitted[key] = order_dstate(norm)
        elif kind == "deal":
            tid = norm.get("trade_id") or ""
            if not tid or tid.startswith("SYNTH:"):
                return
            sysid = norm.get("order_sys_id") or ""
            date = norm.get("trade_date") or ""
            exch = norm.get("exchange") or ""
            dkey = (date, exch, tid, sysid)
            self._mark_deal(st, dkey)
            ids = st.deal_ids
            ent = (date, exch, sysid)
            lst = ids.get(tid)
            if lst is None:
                ids[tid] = [ent]
            elif ent not in lst:
                lst.append(ent)
            ids.move_to_end(tid)
            while len(ids) > DEAL_KEYS_CAP:
                ids.popitem(last=False)
            st.deal_pending.pop(dkey, None)

    def _sid_lookup(self, st, exch, sysid):
        """(exchange, sysid) -> key. A host row without exchange is reachable from any exchange; an exchange-less
        push only resolves when exactly one market holds that sysid."""
        idx = st.sid_index
        if exch:
            hit = idx.get((exch, sysid))
            return hit if hit is not None else idx.get(("", sysid))
        hits = [idx[(e, sysid)] for e in st.sid_exchs if (e, sysid) in idx]
        return hits[0] if len(hits) == 1 else None

    def _key_from_norm(self, st, norm):
        """Map a pushed order onto the pull key space (insert_date, exchange, sysid | "R:"+remark)."""
        sysid = norm.get("order_sys_id") or ""
        remark = (norm.get("remark") or "").strip().upper()
        if not sysid and not remark:
            return None
        date = norm.get("insert_date") or ""
        exch = norm.get("exchange") or ""
        ident = sysid if sysid else "R:" + remark
        key = (date, exch, ident)
        if key in st.orders:
            return key
        if sysid:
            alt = self._sid_lookup(st, exch, sysid)
            if alt is not None and _date_ok(st, date, alt[0]):
                return alt
        if remark:
            # Native strategies stamp every order with their strategyName, so a remark only identifies a still
            # sysid-less placeholder of this very order, never another order (with its own sysid) sharing it.
            alt = st.rem_index.get(remark)
            if (
                alt is not None
                and alt[2] == "R:" + remark
                and _date_ok(st, date, alt[0])
                and (not exch or not alt[1] or alt[1] == exch)
            ):
                return (alt[0] or date, alt[1] or exch, ident)
        return key

    # ---- one account pull ----

    def _pull_account(self, st, now):
        st.next_due = now + self.idle_s  # pre-advance: an unexpected error never turns into a 0ms busy loop
        absorb = not st.seeded
        t0 = mono()
        ok_orders = self._scan_orders(st, now, absorb)
        ok_deals = self._scan_deals(st, now, absorb) if ok_orders else False
        if absorb and ok_orders and ok_deals:
            st.seeded = True
        if ok_orders and st.seeded:
            self._check_unseen(st, now)
        cost = mono() - t0
        if not absorb:
            # Seed scans (cold normalisation of the whole history) never feed the steady-state cost EWMA.
            st.cost_ewma = cost if st.pulls == 0 else (PULL_COST_ALPHA * cost + (1.0 - PULL_COST_ALPHA) * st.cost_ewma)
            st.pulls += 1
        self.pulls += 1
        if st.cost_ewma * 1000.0 > PULL_SLOW_MS:
            self._rate_alert(
                "TRADE_PULL_SLOW",
                "trade pull %s/%s cost_ewma=%.1fms" % (_mask(st.baid), st.atype, st.cost_ewma * 1000.0),
                {"account_type": st.atype, "cost_ms": round(st.cost_ewma * 1000.0, 3)},
                now,
            )
        st.next_due = now + self._interval(st, now)

    def _fetch(self, st, data_type, now):
        try:
            rows = self.rt.backend.get_trade_detail_data(st.baid, st.atype, data_type)
        except Exception as exc:
            self.errors += 1
            code = "TRADE_PULL_SEED_FAILED" if not st.seeded else "TRADE_PULL_ERROR"
            msg = "get_trade_detail_data(%s) failed for %s/%s: %s" % (
                data_type,
                _mask(st.baid),
                st.atype,
                str(exc)[:200],
            )
            self._rate_alert(code, msg, {"data_type": data_type, "account_type": st.atype}, now)
            return None
        self.host_calls += 1
        return list(rows) if rows else []

    def _row_error(self, data_type, exc, now):
        self.errors += 1
        self._rate_alert(
            "TRADE_PULL_ERROR",
            "trade pull %s row failed: %s" % (data_type, str(exc)[:200]),
            {"data_type": data_type},
            now,
        )

    # ---- ORDER diff ----

    def _order_key(self, fp):
        sysid = clean_sysid(fp[0], self.placeholders)
        remark = _upper(fp[1])
        if sysid:
            ident = sysid
        elif remark:
            ident = "R:" + remark
        else:
            return None, remark, None
        date = normalize_date(fp[2]) or ""
        exch = _split_symbol(fp[3], fp[4])[0] or ""
        return (date, exch, ident), remark, sysid

    def _scan_orders(self, st, now, absorb):
        rows = self._fetch(st, "ORDER", now)
        if rows is None:
            return False
        if not rows:
            return True  # an empty snapshot never clears the baseline
        cache = st.row_cache
        new_cache = {}
        present = set()
        migrate = []
        day_max = ""
        for obj in rows:
            try:
                fp = _read_fp(obj, _ORDER_FP)
                try:
                    key = cache.get(fp)
                    hashable = True
                except TypeError:
                    key = None
                    hashable = False
                if key is not None:
                    if key in present:
                        continue
                    present.add(key)
                    new_cache[fp] = key
                    if key[0] > day_max:
                        day_max = key[0]
                    if st.push_active:
                        host = st.orders.get(key)
                        if host is not None:
                            self._decide_order(st, key, host, obj, None, now)
                    continue
                key, remark, sysid = self._order_key(fp)
                if key is None or key in present:
                    continue
                present.add(key)
                if hashable:
                    new_cache[fp] = key
                if key[0] > day_max:
                    day_max = key[0]
                self._index_and_migrate(st, key, sysid, remark, migrate)
                norm = normalize_order(
                    obj,
                    config=self.config,
                    fallback_account_type=st.atype,
                    placeholders=self.placeholders,
                    include_raw=self.include_raw,
                    include_order_id=True,
                )
                dstate = order_dstate(norm)
                st.orders[key] = dstate
                st.orders.move_to_end(key)
                if dstate[0] in OPEN_ORDER_STATUSES:
                    st.open_keys.add(key)
                else:
                    st.open_keys.discard(key)
                local = self._local_tags.get(remark) if remark else None
                if local is not None:
                    local[2] = True
                if absorb and local is None and key not in st.emitted:
                    st.emitted[key] = dstate
                    continue
                self._decide_order(st, key, dstate, obj, norm, now)
            except Exception as exc:
                self._row_error("ORDER", exc, now)
        st.row_cache = new_cache
        for rkey in migrate:
            if rkey not in present:
                self._retire_placeholder(st, rkey)
        st.open_keys.intersection_update(present)
        if st.pending:
            for k in [k for k in st.pending if k not in present]:
                del st.pending[k]
        if day_max > st.order_day:
            if st.order_day:
                st.order_roll = True
                # Date-less push slots never folded into a key belong to the previous day.
                for k in [k for k in st.emitted if not k[0] and k not in st.orders]:
                    del st.emitted[k]
            st.order_day = day_max
        if st.order_roll:
            st.order_roll = self._roll_order_day(st, st.order_day, present)
        self._cap_orders(st, present)
        return True

    def _decide_order(self, st, key, dstate, obj, norm, now):
        em = st.emitted.get(key)
        if dstate == em:
            if st.pending:
                st.pending.pop(key, None)
            return
        if not st.push_active:
            self._emit_order(st, key, obj, norm)
            return
        pend = st.pending.get(key)
        if pend is None or pend[0] != dstate or pend[2] != em:
            st.pending[key] = (dstate, now, em)
            return
        if (now - pend[1]) >= self.grace_s:
            self._emit_order(st, key, obj, norm)
            self.gapfills += 1

    def _emit_order(self, st, key, obj, norm):
        if norm is None:
            norm = normalize_order(
                obj,
                config=self.config,
                fallback_account_type=st.atype,
                placeholders=self.placeholders,
                include_raw=self.include_raw,
                include_order_id=True,
            )
        self.rt._emit_pull_order(norm)
        self.emits_order += 1
        st.emitted[key] = order_dstate(norm)
        st.pending.pop(key, None)

    def _index_and_migrate(self, st, key, sysid, remark, migrate):
        """Index a newly seen row and fold push-side slots of the same order into ``key``.

        R:<remark> -> sysid (48 without sysid -> 50 with sysid): the placeholder slot is only queued in ``migrate``
        and retired after the scan if it left the snapshot (another order sharing the remark may still be listed
        under it). Its shipped state is never copied: order_dstate carries no sysid, so copying it would swallow a
        same-state 50(None) -> 50(sysid) that must still deliver the contract number to the gateway."""
        em = st.emitted
        ident = key[2]
        if sysid:
            st.sid_index[(key[1], sysid)] = key
            st.sid_exchs.add(key[1])
            if remark:
                migrate.append((key[0], key[1], "R:" + remark))
        elif remark:
            st.rem_index[remark] = key
        # observe_push() keys a push without insert_date (or exchange) by what it carried: adopt that shipped
        # state once the full key is known, otherwise the pull would gap-fill a transition push already sent.
        for part in (("", key[1], ident), ("", "", ident)):
            if part != key and part in em:
                state = em.pop(part)
                if key not in em:
                    em[key] = state

    def _retire_placeholder(self, st, rkey):
        """Drop a pull-observed R:<remark> slot whose row now carries a sysid (single baseline slot per order).

        A push-only placeholder (never listed by the host) is kept: it may belong to another order sharing the
        remark that the snapshot has not shown yet."""
        if rkey not in st.orders:
            return
        del st.orders[rkey]
        st.emitted.pop(rkey, None)
        st.pending.pop(rkey, None)
        st.open_keys.discard(rkey)
        remark = rkey[2][2:]
        if st.rem_index.get(remark) == rkey:
            del st.rem_index[remark]
        self.migrations += 1

    def _roll_order_day(self, st, day, present):
        """Cross-night: forget older-day keys no longer in the snapshot (sysids may restart from 1 every day).

        Returns True while some older-day key is still listed by the host (the purge must run again later)."""
        kept = False
        for k in [k for k in st.orders if k[0] and k[0] < day]:
            if k in present:
                kept = True
                continue
            del st.orders[k]
            st.emitted.pop(k, None)
            st.pending.pop(k, None)
            st.open_keys.discard(k)
        for k in [k for k in st.emitted if k[0] and k[0] < day and k not in present]:
            del st.emitted[k]
        st.sid_index = dict((s, k) for s, k in st.sid_index.items() if k in st.orders)
        st.rem_index = dict((r, k) for r, k in st.rem_index.items() if k in st.orders)
        return kept

    def _cap_orders(self, st, present):
        if len(st.orders) > ORDER_KEYS_CAP:
            for k in list(st.orders):
                if len(st.orders) <= ORDER_KEYS_CAP:
                    break
                if k in present:
                    continue
                del st.orders[k]
                st.emitted.pop(k, None)
                st.pending.pop(k, None)
                st.open_keys.discard(k)
        if len(st.emitted) > 2 * ORDER_KEYS_CAP:
            for k in [k for k in st.emitted if k not in st.orders]:
                del st.emitted[k]
            st.sid_index = dict((s, k) for s, k in st.sid_index.items() if k in st.orders)
            st.rem_index = dict((r, k) for r, k in st.rem_index.items() if k in st.orders)

    # ---- DEAL diff (real rows only) ----

    def _deal_known(self, st, dkey, strong):
        """True when the pull row ``dkey`` was already shipped (pull) or delivered by a push source.

        A push entry only matches the same trade day and exchange (an empty push field is a wildcard; a date-less
        push never reaches past the current deal day), so a trade_id the counter reuses the next morning or that
        the other market numbers identically is never swallowed."""
        if dkey in st.deal_seen:
            return True
        if not strong:
            return False
        ents = st.deal_ids.get(dkey[2])
        if not ents:
            return False
        for date, exch, sysid in ents:
            if date:
                if date != dkey[0]:
                    continue
            elif dkey[0] > st.deal_day:
                continue
            if exch and exch != dkey[1]:
                continue
            if sysid and sysid != dkey[3]:
                continue
            return True
        return False

    def _mark_deal(self, st, dkey):
        seen = st.deal_seen
        seen[dkey] = True
        seen.move_to_end(dkey)
        while len(seen) > DEAL_KEYS_CAP:
            seen.popitem(last=False)

    def _roll_deal_ids(self, st, day):
        """New trade day: drop push entries of older days and every date-less one (it predates the roll)."""
        ids = st.deal_ids
        for tid in list(ids):
            keep = [e for e in ids[tid] if e[0] and e[0] >= day]
            if keep:
                ids[tid] = keep
            else:
                del ids[tid]

    def _scan_deals(self, st, now, absorb):
        rows = self._fetch(st, "DEAL", now)
        if rows is None:
            return False
        if not rows:
            return True
        cache = st.deal_cache
        new_cache = {}
        present = set()
        synth = {}
        day_max = ""
        for obj in rows:
            try:
                fp = _read_fp(obj, _DEAL_FP)
                try:
                    dkey = cache.get(fp)
                    hashable = True
                except TypeError:
                    dkey = None
                    hashable = False
                if dkey is not None:
                    new_cache[fp] = dkey
                    present.add(dkey)
                    if dkey[0] > day_max:
                        day_max = dkey[0]
                    continue
                tid = _clean_str(fp[0]) or ""
                norm = None
                if tid:
                    dkey = (
                        normalize_date(fp[2]) or "",
                        _split_symbol(fp[3], fp[4])[0] or "",
                        tid,
                        clean_sysid(fp[1], self.placeholders) or "",
                    )
                else:
                    # Same SYNTH:<base>[:n] numbering as m_query_trades so both paths name anonymous fills alike.
                    norm = self._normalize_deal(st, obj)
                    skey = (norm.get("order_sys_id") or "", norm["trade_id"])
                    cnt = synth.get(skey, 0) + 1
                    synth[skey] = cnt
                    if cnt > 1:
                        norm["trade_id"] = "%s:%d" % (norm["trade_id"], cnt)
                    dkey = (
                        norm.get("trade_date") or "",
                        norm.get("exchange") or "",
                        norm["trade_id"],
                        norm.get("order_sys_id") or "",
                    )
                present.add(dkey)
                if dkey[0] > day_max:
                    day_max = dkey[0]
                strong = bool(tid)
                if not self._deal_known(st, dkey, strong):
                    remark = _upper(fp[5])
                    local = bool(remark) and remark in self._local_tags
                    if absorb and not local:
                        self._mark_deal(st, dkey)
                    elif not st.push_active:
                        self._emit_deal(st, dkey, obj, norm)
                    elif strong:
                        first = st.deal_pending.get(dkey)
                        if first is None:
                            st.deal_pending[dkey] = now
                        elif (now - first) >= self.grace_s:
                            self._emit_deal(st, dkey, obj, norm)
                            self.gapfills += 1
                    else:
                        # Weak fills while a push source is active are left to gateway reconciliation (no SYNTH
                        # numbering mismatch between sources, no double count).
                        self._mark_deal(st, dkey)
                if strong and hashable and self._deal_known(st, dkey, strong):
                    new_cache[fp] = dkey
            except Exception as exc:
                self._row_error("DEAL", exc, now)
        st.deal_cache = new_cache
        if st.deal_pending:
            for k in [k for k in st.deal_pending if k not in present]:
                del st.deal_pending[k]
        if day_max > st.deal_day:
            if st.deal_day:
                st.deal_roll = True
                self._roll_deal_ids(st, day_max)
            st.deal_day = day_max
        if st.deal_roll:
            kept = False
            for k in [k for k in st.deal_seen if k[0] and k[0] < st.deal_day]:
                if k in present:
                    kept = True
                else:
                    del st.deal_seen[k]
            st.deal_roll = kept
        return True

    def _normalize_deal(self, st, obj):
        return normalize_trade(
            obj,
            config=self.config,
            fallback_account_type=st.atype,
            placeholders=self.placeholders,
            include_raw=self.include_raw,
            include_order_id=True,
        )

    def _emit_deal(self, st, dkey, obj, norm):
        if norm is None:
            norm = self._normalize_deal(st, obj)
        if self.rt._emit_pull_deal(norm):
            self.emits_deal += 1
        self._mark_deal(st, dkey)
        st.deal_pending.pop(dkey, None)

    # ---- alerts & stats ----

    def _defer_alert(self, code, msg, data):
        try:
            self.rt._deferred_alerts.append((code, msg, "WARNING", data))
        except Exception:
            pass

    def _rate_alert(self, code, msg, data, now):
        last = self._alert_at.get(code)
        if last is not None and (now - last) < PULL_ALERT_INTERVAL_S:
            return
        self._alert_at[code] = now
        self.log.warning("%s: %s", code, msg)
        self._defer_alert(code, msg, data)

    def stats(self):
        accts = list(self._accts.values())
        return {
            "mode": self.config.trade_pull_mode,
            "seeded": sum(1 for st in accts if st.seeded),
            "accounts": len(accts),
            "push_active": sum(1 for st in accts if st.push_active),
            "pulls": self.pulls,
            "host_calls": self.host_calls,
            "emits_order": self.emits_order,
            "emits_deal": self.emits_deal,
            "gapfills": self.gapfills,
            "migrations": self.migrations,
            "errors": self.errors,
            "place_not_seen": self.place_not_seen,
            "open_orders": sum(len(st.open_keys) for st in accts),
            "cost_ms_ewma": round(max([st.cost_ewma for st in accts] or [0.0]) * 1000.0, 3),
        }


def _mask(baid):
    s = baid or ""
    return ("***" + s[-4:]) if len(s) > 4 else s
