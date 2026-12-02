# qmt-gateway

Multi-broker, multi-account QMT trading gateway (Phase 1).

See [doc/design.md](doc/design.md) for the complete architecture specification.

## Quickstart

```bash
uv sync --all-extras --dev
uv run pytest -q
```

## Quality Gates

```bash
uv run ruff check src qmt_agent tests tools
uv run mypy src
uv run vermin -t=3.6- --no-tips --violations qmt_agent
uv run lint-imports
uv run pytest -q
```

## Run Gateway

```bash
uv run python -m qmt_gateway -c config/gateway.example.yaml
```
