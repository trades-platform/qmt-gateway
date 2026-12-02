"""Pytest session setup — configure WindowsSelectorEventLoopPolicy for pyzmq on Windows."""

from __future__ import annotations

import asyncio
import sys

if sys.platform == "win32":
    _policy_cls = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if _policy_cls is not None:
        asyncio.set_event_loop_policy(_policy_cls())
