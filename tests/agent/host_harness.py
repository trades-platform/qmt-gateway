# -*- coding: utf-8 -*-
"""Test helper loading entry_template.py STRATEGY section onto a MockQmtHost (Py3.6, §6.2)."""

import os

import qmt_agent

_STRATEGY_BEGIN = "# --- QGW-STRATEGY-BEGIN ---"
_STRATEGY_END = "# --- QGW-STRATEGY-END ---"


def load_entry_strategy(host, inline_config, *, x_module=None, extra_globals=None):
    """Execute entry_template.py STRATEGY block in host.make_globals(), override INLINE_CONFIG, and bind sink."""
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    entry_path = os.path.join(repo_root, "qmt_agent", "entry_template.py")
    with open(entry_path, "r", encoding="utf-8") as fh:
        src = fh.read()
    s0 = src.find(_STRATEGY_BEGIN)
    s1 = src.find(_STRATEGY_END)
    if s0 < 0 or s1 < 0 or s1 <= s0:
        raise RuntimeError("entry_template.py missing QGW-STRATEGY markers")
    strategy_src = src[s0 + len(_STRATEGY_BEGIN) : s1]

    extra = {"qmt_agent": qmt_agent, "__name__": "__qgw_test_strategy__"}
    if extra_globals:
        extra.update(extra_globals)
    ns = host.make_globals(extra)
    exec(compile(strategy_src, entry_path, "exec"), ns)
    ns["INLINE_CONFIG"] = dict(inline_config) if isinstance(inline_config, dict) else inline_config
    ns["CONFIG_PATH"] = None
    ns["X_MODULE"] = x_module if x_module is not None else host.x_module
    host.load_strategy(ns)
    return ns
