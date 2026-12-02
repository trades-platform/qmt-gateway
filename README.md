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
uv run python tools/package_agent.py --single-file
uv run vermin -t=3.6- --no-tips --violations qmt_agent tools/qmt_probe tests/agent dist/qmt_agent_singlefile.py
uv run python -m unittest discover -s tests/agent
uv run ruff check src qmt_agent tests tools
uv run mypy src
uv run lint-imports
uv run pytest -q
```

## Deploy Big-QMT Agent (Two Modes)

Choose either deployment mode for big-QMT's Python 3.6 Strategy Editor (always run in **live** mode; backtest mode is automatically blocked fail-closed):

### Option A: Zero-File-I/O Single-File Paste (Recommended for Sandboxed QMT)

```bash
# Generic template (edit INLINE_CONFIG inside big-QMT editor)
uv run python tools/package_agent.py --single-file -o dist/qmt_agent_singlefile.py

# Or embed a local agent.json directly into INLINE_CONFIG on your build machine
uv run python tools/package_agent.py --single-file \
  --inline-config /path/to/agent.json \
  -o dist/qmt_agent_singlefile.py
```

- Paste the generated `dist/qmt_agent_singlefile.py` directly into big-QMT Strategy Editor. It uses an in-memory `MetaPathFinder` with zero file reads/writes and zero `sys.path` mutations; when file I/O is blocked, logs automatically degrade to an in-memory ring buffer (`sys.logs`) and emit a `SANDBOX_FILEIO_DISABLED` alert.
- **Token safety**: When `--inline-config` is used or `INLINE_CONFIG["auth_token"]` is edited, the resulting script contains your live secret token (`>= 32` chars). `dist/` is gitignored — **never commit or share generated files containing live tokens**.

### Option B: Zip Package + External `agent.json`

```bash
uv run python tools/package_agent.py -o dist/qmt_agent-1.0.0.zip
```

Unzip into `C:\qgw\agent`, configure `agent.json` (see `config/agent.example.json`), set `CONFIG_PATH = r"C:\qgw\agent\agent.json"` in `qmt_agent/entry_template.py`, and paste the entry script into big-QMT Strategy Editor.

### Historical Download Threading Note

- By default `download_thread` is `"worker"`, executing `download_history_data` on a dedicated daemon thread (`qgw-dl-<agent_id>`) without holding `api_lock` or tripping the dispatch watchdog.
- **Warning**: Setting `download_thread: "main"` runs downloads on the big-QMT M thread (1 symbol per `>=200ms` tick) and **blocks the M thread** during each host call. Enable it only as a fallback if live verification (`V-07`) proves cross-thread calls to `download_history_data` are unsafe in your broker terminal.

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
