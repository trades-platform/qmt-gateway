"""Allow ``python -m qgw_strategy ...`` invocation."""

from __future__ import annotations

from qgw_strategy.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
