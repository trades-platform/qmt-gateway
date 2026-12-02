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

## Web Workbench (Phase 2A)

The optional Web Workbench runs on the same process and asyncio loop as `GatewayService` (requires the `[web]` extra).

### One-Command Demo (Dual Mock Agents + Live Simulated Quotes)

```bash
uv sync --all-extras --dev
uv run --extra web python tools/run_workbench_demo.py
```

Open the printed `http://127.0.0.1:8780/#token=...` URL (or run `npm --prefix web run dev` for Vite hot reload against `127.0.0.1:8780`).

### Production CLI (`qmt-gateway-web`)

```bash
# Build frontend static bundle (one-time)
npm --prefix web ci && npm --prefix web run build

# Start Gateway + Workbench (Bearer token >= 32 chars required; binds 127.0.0.1 by default)
QGW_WEB_TOKEN="replace_with_32_char_random_secret_token" \
  uv run --extra web qmt-gateway-web -c config/gateway.example.yaml --port 8780
```
