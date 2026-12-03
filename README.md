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

### Resident Single-Thread Pump (Default, Issue #4/#5)

- Big-QMT's host engine can hold the GIL for seconds, so helper threads only get leftover scheduling and RPCs time out under load. With the default `dispatch_mode: "resident"`, `init(ContextInfo)` calls `rt.run_forever()` and never returns: one pump on the init thread serves Gateway RPCs in place (priority: cancel > place > query > refdata > market data), drains `get_order/deal/ordererror_callback_cache` every tick (hooks are only an opportunistic fast path, de-duplicated across sources), polls `get_full_tick` as a quote fallback, and steps history downloads. **Zero self-created threads** (no `QueueListener`, no `qgw-*` workers); pure `socket` with `settimeout` + incremental framing (no `select` module).
- A strategy rerun or single-file reload is fenced by a process-level generation lease (`sys._qgw_lease`): the old pump stops before it can answer the Gateway's duplicate probe, and stale `stop()` calls never kill the newer generation.
- Heartbeats keep the existing wire format: `gil_lag_p99_ms` now carries the pump tick jitter p99 (`mode: "resident"`); `PUMP_JITTER` / `DISPATCH_SLOW` alerts flag degradation.
- Before the first production run, paste `tools/qmt_probe/probe_resident_init.py` into the target terminal (Step 0, default 300s) and post its `[PROBE_RESIDENT] ===== SUMMARY` block to Issue #4.
- Deployment rules (#7): start QMT through the hook launcher that disables `utils!isAllowedIP` TCP enforcement, verify the `[qmt_agent] boot ... bundle_sha=...` fingerprint line in the QMT log window after pasting (the engine may run a cached strategy file), and stop the old strategy before pasting a new one.
- `bridge` / `direct` remain available for compatibility (`zmq+tcp://` requires one of them because the ZMQ transport needs an I/O thread).

### Historical Download Threading Note

- In the default resident mode downloads always step inside the pump (`download_thread` is forced to `"main"`, at most 1 symbol per `>=200ms`, only when no RPC is queued).
- In the legacy `bridge`/`direct` modes `download_thread` defaults to `"worker"`, executing `download_history_data` on a dedicated daemon thread (`qgw-dl-<agent_id>`) without holding `api_lock` or tripping the dispatch watchdog.
- **Warning** (legacy modes): Setting `download_thread: "main"` runs downloads on the big-QMT M thread (1 symbol per `>=200ms` tick) and **blocks the M thread** during each host call. Enable it only as a fallback if live verification (`V-07`) proves cross-thread calls to `download_history_data` are unsafe in your broker terminal.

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
