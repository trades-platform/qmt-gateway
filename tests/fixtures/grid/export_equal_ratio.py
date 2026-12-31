"""Record what the research engine's ``EqualRatioGrid`` does on synthetic price paths.

Writes ``equal_ratio.json`` next to this file, read by ``tests/strategy/test_grid_rules.py``. The research code is taken
from one fixed commit with ``git archive``, so the working tree of that repository does not matter. To run it again::

    uv run --no-project --with numpy==2.5.3 --with pandas==3.0.6 \
        python tests/fixtures/grid/export_equal_ratio.py ~/code/quant-strategies
"""

from __future__ import annotations

import json
import math
import subprocess
import sys
import tarfile
import tempfile
from io import BytesIO
from pathlib import Path
from typing import Any

COMMIT = "5d8c1c28d95dfc3d9e38dc474c930e8411335379"
CAPITAL = 1_000_000.0
BARS_PER_DAY = 48

PATHS: dict[str, dict[str, Any]] = {
    # Up and down through several rungs, one of the falls faster than one rung per bar.
    "swings": {
        "grid": {"step_pct": 0.03, "w0": 0.35, "max_grids": 25, "step_weight": 0.05, "max_weight": 1.0},
        "knots": [4.0, 3.55, 3.95, 3.4, 4.3, 4.6, 3.7, 4.1],
        "bars_between": [30, 40, 5, 60, 25, 9, 35],
    },
    # Straight down: the position limit, taken from current equity, cuts and then stops the buying.
    "capped": {
        "grid": {"step_pct": 0.03, "w0": 0.2, "max_grids": 25, "step_weight": 0.05, "max_weight": 0.4},
        "knots": [4.0, 3.2],
        "bars_between": [90],
    },
    # So little volume that orders fill in part.
    "partial": {
        "grid": {"step_pct": 0.03, "w0": 0.2, "max_grids": 25, "step_weight": 0.05, "max_weight": 1.0},
        "knots": [4.0, 3.7, 4.2],
        "bars_between": [40, 50],
        "volume": 200_000,
        "max_participation": 0.05,
    },
}


def closes(knots: list[float], bars_between: list[int]) -> list[float]:
    out = [knots[0], knots[0]]
    for start, end, n in zip(knots, knots[1:], bars_between, strict=False):
        out += [round(start + (end - start) * i / n, 3) for i in range(1, n + 1)]
    return out


def export(source: Path) -> dict[str, Any]:
    sys.path.insert(0, str(source))
    import numpy as np
    import pandas as pd
    from backtest.costs import PctSlippage, RateCommission  # type: ignore[import-not-found]
    from backtest.data import InMemorySource  # type: ignore[import-not-found]
    from backtest.event import run_event  # type: ignore[import-not-found]
    from backtest.rules import SymbolRule  # type: ignore[import-not-found]
    from backtest.strategies.grid import EqualRatioGrid  # type: ignore[import-not-found]
    from backtest.tests.helpers import flat_bars  # type: ignore[import-not-found]

    class Recorder(EqualRatioGrid):  # type: ignore[misc]
        """Notes the rung before each bar's decision and the order it leads to."""

        def __init__(self, **kw: Any) -> None:
            super().__init__(**kw)
            self.bar, self.seen = -1, []

        def on_bar(self, ctx: Any) -> None:
            self.bar += 1
            super().on_bar(ctx)
            if self._pending is not None:
                self.seen.append({"bar": self.bar, "kind": self._pending.kind, "k": self._k})

    result: dict[str, Any] = {}
    for name, spec in PATHS.items():
        px = closes(spec["knots"], spec["bars_between"])
        days = pd.bdate_range("2024-01-02", periods=math.ceil(len(px) / BARS_PER_DAY))
        minutes = [*range(575, 695, 5), *range(785, 905, 5)]
        index = pd.DatetimeIndex([d + pd.Timedelta(minutes=m) for d in days for m in minutes][: len(px)])
        bars = flat_bars(np.array(px), index=index, volume=float(spec.get("volume", 1_000_000)))
        # Same-day sales are allowed: T+1 is a market rule both sides obey, not part of the grid.
        rule = SymbolRule(lot_size=100, t_plus=0, max_participation=spec.get("max_participation"))
        strategy = Recorder(**spec["grid"])
        run = run_event(
            strategy,
            InMemorySource({"ETF": {"5m": bars}}, price_basis="adjusted"),
            ["ETF"],
            "5m",
            capital=CAPITAL,
            fill="next_close",
            quantity="shares",
            commission=RateCommission(0.0),
            slippage=PctSlippage(0.0),
            rules={"ETF": rule},
        )
        orders = run.orders.to_dict("records")
        prices = {t["order_id"]: float(t["fill_price"]) for t in run.trades.to_dict("records")}
        assert len(orders) == len(strategy.seen)
        actions = [
            {
                **seen,
                "requested": None if math.isnan(o["requested_quantity"]) else int(abs(o["requested_quantity"])),
                "filled": int(abs(o["filled_quantity"])),
                "fill_price": prices.get(o["order_id"]),
            }
            for seen, o in zip(strategy.seen, orders, strict=True)
        ]
        result[name] = {"params": {**spec, "capital": CAPITAL}, "closes": px, "actions": actions, "last_k": strategy._k}
    return result


def main() -> None:
    repo = Path(sys.argv[1]).expanduser()
    archive = subprocess.run(["git", "-C", str(repo), "archive", COMMIT, "backtest"], check=True, capture_output=True)
    with tempfile.TemporaryDirectory() as tmp:
        with tarfile.open(fileobj=BytesIO(archive.stdout)) as tar:
            tar.extractall(tmp, filter="data")
        paths = export(Path(tmp))
    out = {"source": "quant-strategies", "commit": COMMIT, "bars_per_day": BARS_PER_DAY, "paths": paths}
    target = Path(__file__).with_name("equal_ratio.json")
    target.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    print({name: len(p["actions"]) for name, p in paths.items()}, target)


if __name__ == "__main__":
    main()
