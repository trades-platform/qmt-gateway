"""Allow ``python -m qgw_worker ...`` invocation."""

from __future__ import annotations

from qgw_worker.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
