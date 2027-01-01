"""Readers for the metric registry: non-zero values by label values, in declaration order."""

from __future__ import annotations

from qmt_gateway.telemetry import COUNT_SLOT, Registry


def counts(registry: Registry, name: str) -> dict[tuple[str, ...], int]:
    return {values: n for (metric, values), n in registry.totals().counters.items() if metric == name and n}


def samples(registry: Registry, name: str) -> dict[tuple[str, ...], int]:
    return {
        values: cell[COUNT_SLOT]
        for (metric, values), cell in registry.totals().histograms.items()
        if metric == name and cell[COUNT_SLOT]
    }
