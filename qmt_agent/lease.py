# -*- coding: utf-8 -*-
"""Process-level generation lease for the resident pump (Issue #4, Py3.6).

State lives on ``sys`` (never on strategy/module globals) so it survives strategy reruns that re-execute
module top-level code and single-file bundle reloads that pop ``sys.modules["qmt_agent*"]``.
``gen`` and ``stop_gen`` are monotonic per agent_id and are never reset.
"""

import sys
import threading
import weakref

from qmt_agent.compat import mono

ABI_VERSION = 1


def registry_lock():
    lock = getattr(sys, "_qgw_registry_lock", None)
    return lock if lock is not None else sys.__dict__.setdefault("_qgw_registry_lock", threading.RLock())


def get_process_registry():
    return sys.__dict__.setdefault("_qgw_agents", {})


def _table_lock():
    lock = getattr(sys, "_qgw_lease_lock", None)
    return lock if lock is not None else sys.__dict__.setdefault("_qgw_lease_lock", threading.Lock())


def account_keys(config):
    return {(a["broker_account_id"], a["account_type"]) for a in config.accounts}


def claim_accounts(config, rt):
    """Claim every configured pair or return the live conflicting runtime, without partial claims.

    Boot holds registry_lock across both the claim and registration so another boot never sees
    an unregistered reservation. A legacy bundle can be present without a claim table.
    """
    with registry_lock():
        claims = sys.__dict__.setdefault("_qgw_accounts", {})
        reg = get_process_registry()
        keys = account_keys(config)
        for key in sorted(keys):
            entry = claims.get(key)
            owner = entry["rt"]() if entry is not None else None
            if (owner is not None and entry["agent_id"] != config.agent_id
                    and not owner._stopping and reg.get(entry["agent_id"]) is owner):
                return owner
        for aid, owner in list(reg.items()):
            if aid != config.agent_id and not owner._stopping and keys & account_keys(owner.config):
                return owner
        entry = {
            "agent_id": config.agent_id, "instance_id": rt.instance_id, "rt": weakref.ref(rt), "since": mono(),
        }
        for key in keys:
            claims[key] = entry
        return None


def release_accounts(rt):
    with registry_lock():
        claims = getattr(sys, "_qgw_accounts", {})
        for key in account_keys(rt.config):
            entry = claims.get(key)
            if entry is not None and entry["rt"]() is rt:
                del claims[key]


def accounts_claimed(rt):
    with registry_lock():
        claims = getattr(sys, "_qgw_accounts", {})
        count = 0
        for key in account_keys(rt.config):
            entry = claims.get(key)
            if entry is not None and entry["rt"]() is rt:
                count += 1
        return count


def unregister_runtime(rt):
    with registry_lock():
        reg = get_process_registry()
        aid = rt.config.agent_id
        if reg.get(aid) is rt:
            del reg[aid]


def _lease_entry(agent_id):
    table = getattr(sys, "_qgw_lease", None)
    if not isinstance(table, dict):
        with _table_lock():
            table = getattr(sys, "_qgw_lease", None)
            if not isinstance(table, dict):
                table = {}
                setattr(sys, "_qgw_lease", table)
    entry = table.get(agent_id)
    if entry is None:
        with _table_lock():
            entry = table.get(agent_id)
            if entry is None:
                entry = {"gen": 0, "stop_gen": 0, "lock": threading.Lock(), "last_rt": None, "last_stop_mono": None}
                table[agent_id] = entry
    return entry


def claim_lease(agent_id):
    """Claim a new generation for agent_id; every older generation becomes inactive immediately."""
    entry = _lease_entry(agent_id)
    with entry["lock"]:
        entry["gen"] += 1
        return entry["gen"]


def revoke_lease(agent_id, up_to_gen=None):
    """Stop every generation <= up_to_gen (default: the current generation). Never lowers stop_gen."""
    entry = _lease_entry(agent_id)
    with entry["lock"]:
        target = entry["gen"] if up_to_gen is None else int(up_to_gen)
        if target > entry["stop_gen"]:
            entry["stop_gen"] = target
        return entry["stop_gen"]


def note_stop(agent_id, rt):
    """Remember the most recently stopped runtime (weakly) so a "stop then paste" boot() can still hand over."""
    entry = _lease_entry(agent_id)
    try:
        ref = weakref.ref(rt)
    except TypeError:
        ref = None
    with entry["lock"]:
        entry["last_rt"] = ref
        entry["last_stop_mono"] = mono()


def last_stopped(agent_id):
    """Return (runtime_or_None, stop_mono_or_None) recorded by the latest note_stop()."""
    entry = _lease_entry(agent_id)
    with entry["lock"]:
        ref = entry.get("last_rt")
        stop_mono = entry.get("last_stop_mono")
    rt = ref() if ref is not None else None
    return rt, stop_mono


def lease_state(agent_id):
    entry = _lease_entry(agent_id)
    return entry["gen"], entry["stop_gen"]


def is_lease_active(agent_id, gen, rt):
    """True iff rt still owns generation ``gen`` and has not been stopped or superseded."""
    if gen is None or getattr(rt, "_stopping", True):
        return False
    entry = _lease_entry(agent_id)
    if entry["gen"] != gen or entry["stop_gen"] >= gen:
        return False
    if getattr(rt, "_registered", False):
        return get_process_registry().get(agent_id) is rt
    return True
