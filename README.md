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
SDK_WHL=$(uv run python tools/package_sdk.py -o dist) && uv run python tools/package_sdk.py --verify "${SDK_WHL#Built SDK wheel -> }"
uv run ruff check src qmt_agent tests tools
uv run mypy src
uv run mypy --platform win32 src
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

### Resident Single-Thread Pump (Only Agent Execution Model)

- Big-QMT's host engine can hold the GIL for seconds, so helper threads only get leftover scheduling and RPCs time out under load. `qmt_agent` runs strictly in single-thread `resident` mode (drivers: `blocking` default where `init(ContextInfo)` calls `rt.run_forever()`, `manual` via `pump_once()`, or `timer` via `schedule_run`/`run_time`/`handlebar` fallback): one pump on the init/boot thread serves Gateway RPCs in place (priority: cancel > place > query > refdata > market data), drains `get_order/deal/ordererror_callback_cache` every tick (hooks are only an opportunistic fast path, de-duplicated across sources), polls `get_full_tick` as a quote fallback, and steps history downloads. **Zero self-created threads** (no `QueueListener`, no `qgw-*` workers); pure `socket` with `settimeout` + incremental framing (`select` is only used with timeout 0 for nonblocking TCP connect completion).
- A strategy rerun or single-file reload is fenced by a process-level generation lease (`sys._qgw_lease`): the old pump stops before it can answer the Gateway's duplicate probe, and stale `stop()` calls never kill the newer generation.
- Heartbeats keep the existing v1 wire format: `gil_lag_p99_ms` carries the pump tick jitter p99 (`mode: "resident"`); `PUMP_JITTER` / `DISPATCH_SLOW` alerts flag degradation.
- Before the first production run, paste `tools/qmt_probe/probe_resident_init.py` into the target terminal (Step 0, default 300s) and post its `[PROBE_RESIDENT] ===== SUMMARY` block to Issue #4.
- Deployment rules (#7): start QMT through the hook launcher (or use the `npipe://` transport below on the same host) that disables `utils!isAllowedIP` TCP enforcement, verify the `[qmt_agent] boot ... bundle_sha=...` fingerprint line in the QMT log window after pasting (the engine may run a cached strategy file), and stop the old strategy before pasting a new one.
- **Migration from legacy configs:** `dispatch_mode: "bridge"` / `"direct"` and agent `zmq+tcp://` URLs have been removed and now fail closed at startup. Migrate existing deployments to `tcp://` or `npipe://` and omit `dispatch_mode` (or set `"resident"` with `resident_driver: "blocking" | "manual" | "timer"`). Timer drivers bind the host ContextInfo for trade calls made in scheduler callbacks (Issue #30); qualify each terminal with `tools/qmt_probe/probe_trade_session.py` and use the default blocking driver if it reports `AGENT_EXPECT=blocking_only` or the agent raises `TIMER_TRADE_CONTEXT_UNAVAILABLE`. Removed legacy knobs (`subscribe_thread`, `gil_switch_interval_s`, `bridge_*`, `download_thread`, `dispatch_hang_ms`) are accepted and ignored with a single startup `WARNING`.

### Same-Host Named Pipe Transport (`npipe://`, Windows)

- When QMT and the Gateway run on the same Windows host, `npipe://./pipe/<name>` avoids Winsock entirely, so it keeps working when the `isAllowedIP` hook fails. The Agent uses the built-in `_winapi` overlapped I/O (no `_ctypes.pyd`, no `builtins.open`, no `socket`/`select`) and works in `resident` mode. Only the local host `.` is accepted (remote pipes would go over SMB).
- Gateway: add the endpoint next to TCP, e.g. `endpoints: ["tcp://127.0.0.1:7101", "npipe://./pipe/qgw"]` (tuning under `agent_listen.npipe`). Startup fails closed if another process already owns the pipe name; at runtime the Gateway always keeps at least one pipe instance open (a CRITICAL `NPIPE_SQUATTED` alert fires if the name is ever lost). The default DACL allows SYSTEM, Administrators and the Gateway's run-as user (network logons denied, Medium integrity label); if the Gateway runs as a service account or another user, set `agent_listen.npipe.sddl` so the QMT user can connect (an Agent `access denied` error points to this mismatch).
- Agent, one-line switch: `"gateway_url": "npipe://./pipe/qgw"`. Automatic fallback without stopping the strategy: keep `"gateway_url": "tcp://127.0.0.1:7101"` and add `"gateway_fallback_urls": ["npipe://./pipe/qgw"]` -- 3 consecutive connect failures (or disconnects / handshake timeouts before `register_ack`) rotate to the next URL (sticky, no automatic switch-back; auth/business rejections never trigger it) and an `INFO` `TRANSPORT_FAILOVER` alert reaches the Gateway. Only the first pass over untried URLs reconnects immediately; while every URL is down the rotation keeps the exponential backoff up to `reconnect.cap_s`, and the offline failover alerts are merged into one.
- Admission gate (#7): run `tools/qmt_probe/probe_resident_init.py` in the target terminal and confirm `(h) npipe_selftest result=PASS` in its SUMMARY before relying on the pipe fallback.

### Historical Download Execution Note

- History downloads (`download_history_data`) always step inside the resident pump (at most 1 symbol per `>=200ms`, only during low-priority chores when no RPC is queued; timer driver additionally gates steps by `download_main_interval_s` and tick deadline).

## Run Gateway

```bash
uv run python -m qmt_gateway -c config/gateway.example.yaml
```

## Northbound Strategy Access (Phase 2C)

Strategy processes connect to the Gateway's northbound listeners with the official SDK (`qmt_gateway.sdk.GatewayClient`). Secrets never travel on the wire (HMAC challenge/response, verified server proof); plaintext is allowed on loopback only. Full design: [doc/design.md §20](doc/design.md).

### 1. Generate secrets

```bash
uv run python tools/gen_token.py -n 1      # one 43-char secret per strategy
export QGW_STRAT_ALPHA1_SECRET="<generated secret>"
```

Every Agent token, strategy secret, proxy secret and `QGW_WEB_TOKEN` must be distinct: the Gateway refuses duplicates at startup (`qmt-gateway-web` exits with code 2 before opening any listener) and never echoes a secret in errors or logs.

### 2. Register the strategy and enable a listener

`config/gateway.example.yaml` carries a commented `northbound` / `strategies` example; only the loopback `tcp://` listener is enabled:

```yaml
northbound:
  listeners:
    - url: "tcp://127.0.0.1:7201"            # same host, any OS (loopback literals only)
    # - url: "unix:///run/qgw/nb.sock"     # same host, Linux/POSIX: parent dir 0750 owned by the gateway user
    #   unix: {mode: "0600"}
    # - url: "npipe://./pipe/qgw-nb"       # same host, Windows
strategies:
  alpha1:
    secret: "${ENV:QGW_STRAT_ALPHA1_SECRET}"
    allowed_accounts: [htsc_stock_01, htsc_credit_01]
    can_trade: true                          # required, no default
```

Omitting `northbound` (or `listeners: []`) starts no northbound listener at all.

### 3. Cross-host access over `tls://`

Generate a CA and a server certificate **outside the repository** (EC P-256 commands in [doc/design.md §15.4](doc/design.md); e.g. into `/etc/qgw/tls`, key `0600`), then enable the listener:

```yaml
    - url: "tls://10.8.0.5:7443"
      exposure: lan                          # tls/wss/proxied ws must declare lan | wan
      tls:
        cert_file: /etc/qgw/tls/server.crt
        key_file: /etc/qgw/tls/server.key
        client_auth: optional                # none | optional | required (mTLS; needs client_ca_file)
        client_ca_file: /etc/qgw/tls/clients-ca.crt
```

TLS 1.3 is the default (`TLSv1_2` is allowed for `exposure: lan` only); `exposure: wan` (`wss://`) requires mTLS. Restrict a strategy further with `allowed_ips` and `tls_client_cert_sha256` pinning. Certificates are hot-reloaded on `kill -HUP <pid>` (POSIX), every `tls_reload_check_s` seconds, or via `NorthboundHandle.reload_tls()`; a failed reload keeps the previous material and raises `TLS_RELOAD_FAILED`. Public-internet deployments behind a same-host Nginx/Caddy edge are described in §20.6.

### 4. Run

`python -m qmt_gateway` and `qmt-gateway-web` start the northbound layer right after the core service. SIGINT/SIGTERM first fence it synchronously (no new trading RPCs, no disconnect-cancel decisions during shutdown or a slow Web drain), then each session receives `bye{server_stop}` before the service stops. Embedding `GatewayService` directly: `nb = await start_northbound(service, cfg)` and `await nb.stop()` before `await service.stop()`.

### 5. Minimal SDK client

<!-- T-NB-DOC-04 executes the python block below verbatim against a loopback test gateway (scripted QMT Agent).
     Substitution rule: the URL literal "tcp://127.0.0.1:7201" is replaced by the test listener's ephemeral
     tcp://127.0.0.1:<port>, QGW_STRAT_ALPHA1_SECRET is set to the test secret and the working directory is a temporary
     directory (alpha1_seq.json is written there). Keep the block runnable. -->
```python
import asyncio
import os

from qmt_gateway.sdk import ClientHandlers, GatewayClient


async def main() -> None:
    client = GatewayClient(
        "tcp://127.0.0.1:7201",  # or "unix:///run/qgw/nb.sock", "tls://gw.example.lan:7443" (+ tls=TlsClientSettings(...))
        "alpha1",
        os.environ["QGW_STRAT_ALPHA1_SECRET"],
        accounts=["htsc_stock_01"],
        seq_store_path="alpha1_seq.json",  # persisted cursors: at-least-once events across restarts
        handlers=ClientHandlers(on_event=lambda ev: print("event", ev.acc, ev.seq, ev.type)),
    )
    await client.start()
    try:
        await client.wait_ready(timeout=30)
        res = await client.place_order(
            account_id="htsc_stock_01",
            client_order_id=client.new_client_order_id(),  # idempotency key: retry with the same id
            biz="BUY",
            symbol="600000.SH",
            qty=100,
            price_type="LIMIT",
            price_e4=102300,  # 10.23 CNY as fixed-point _e4
        )
        print("order", res.order.order_uid, res.order.state)
    finally:
        await client.close()


asyncio.run(main())
```

Trading calls (`place_order`, `cancel_order`, `cancel_all`) are never re-sent automatically; `GatewayError.data["outcome"]` reports what happened locally: `"not_sent"` = the request never entered the send queue (nothing was executed), `"unknown"` = it was sent but no response arrived (disconnect, local timeout, cancellation). After `unknown`, retry `place_order`/`cancel_order` with the same `client_order_id`/`client_cancel_id` (idempotent) or look the order up with `get_order`/`query_orders`. `cancel_all` is **not** idempotent — it cancels whatever is open when it executes, including orders placed after the lost call — so query `query_orders` first and only then decide deliberately whether to send it again or to cancel single orders. Full SDK reference: [doc/design.md §20.11](doc/design.md).

For high-volume cross-host quote fanout (`nb-zmq` extra installed), connect with `zmq+tcp://` + `ZmqClientSettings` and/or `channel_mode="split"` so quotes arrive on the isolated XPUB/SUB channel without delaying order RPCs or events:

```python
from qmt_gateway.sdk import ClientHandlers, GatewayClient, ZmqClientSettings

client = GatewayClient(
    "zmq+tcp://10.8.0.5:7211",
    "alpha1",
    os.environ["QGW_STRAT_ALPHA1_SECRET"],
    accounts=["htsc_stock_01"],
    zmq=ZmqClientSettings(
        server_public_key="<40-char Z85 server pubkey>",
        public_key_file="/etc/qgw/curve/alpha1.pub",
        secret_key_file="/etc/qgw/curve/alpha1.key",
    ),
    channel_mode="split",
    handlers=ClientHandlers(on_quote=lambda q: print("quote", q.symbol, q.last_e4)),
)
```

### 6. Use the SDK from another repository (standalone wheel)

External strategy repositories can install the slim pure-Python `qmt-gateway-sdk` wheel without checking out `qmt-gateway` or installing Gateway server/service packages (`app`/`config`/`service`/`core`/`storage`/`northbound`/`web`, `pyyaml`, or `[web]`):

```bash
# Build from a qmt-gateway checkout (stdlib-only, deterministic; clean stale wheels in dist/ first) ...
uv run python tools/package_sdk.py -o dist        # -> dist/qmt_gateway_sdk-0.2.0-py3-none-any.whl
uv run python tools/package_sdk.py --verify dist/qmt_gateway_sdk-0.2.0-py3-none-any.whl

# ... or download the CI artifact (includes SHA256SUMS; verify the checksum before installing)
gh run download <run-id> -R trades-platform/qmt-gateway -n qmt-gateway-sdk-wheel -D vendor/

# Install into the strategy repository (record an immutable vendor path + SHA-256 for reproducible locks)
uv add ./vendor/qmt_gateway_sdk-0.2.0-py3-none-any.whl    # writes [tool.uv.sources] path entry
pip install ./vendor/qmt_gateway_sdk-0.2.0-py3-none-any.whl
```

- **Import path unchanged**: `from qmt_gateway.sdk import ClientHandlers, GatewayClient, TlsClientSettings` (same API as §5).
- **Runtime & typing**: Python `>=3.11`, single runtime dependency (`msgspec>=0.18.6`; optional `pyzmq>=26` if connecting over `zmq+tcp://` or `channel_mode="split"`), PEP 561 typed (`qmt_gateway/py.typed`), universal `py3-none-any` wheel.
- **Supported URLs by OS**: `tcp://` and `ws://` (canonical loopback IP literals only) plus `tls://` and `wss://` on all OSes; `unix://` on Linux/macOS (POSIX); `npipe://./pipe/<name>` on Windows; `zmq+tcp://` (and `channel_mode="split"`) when `pyzmq>=26` is installed.
- **One distribution per environment**: do **not** install `qmt-gateway-sdk` alongside the full `qmt-gateway` package in the same virtualenv — both install under `site-packages/qmt_gateway/` (the full `qmt-gateway` wheel already includes the SDK), so uninstalling or upgrading either can break the other. If both were installed in one env, recreate a clean virtualenv and install only one.
- **Snapshot updates**: pre-release CI artifacts share the release version (`0.2.0`) and are identified by workflow run / commit SHA plus `SHA256SUMS`. When replacing a local same-version wheel file, run `uv sync --reinstall-package qmt-gateway-sdk` or `pip install --force-reinstall ./vendor/...` (or vendor under an immutable digest-tagged directory).
- **Read-only account catalog (`allow_account_catalog: true`)**: Strategies explicitly opted into `allow_account_catalog: true` (recommended on a dedicated `can_trade: false` principal) can call `await client.get_account_mappings(...)` and `await client.get_discovered_accounts(...)` for masked, read-only mapping and unverified declaration views without broadening `allowed_accounts`.
## Web Workbench (Phase 2A)

The optional Web Workbench runs on the same process and asyncio loop as `GatewayService` (requires the `[web]` extra). It always talks to real big-QMT Agents; there is no mock/demo backend.

### Production CLI (`qmt-gateway-web`)

```bash
# Build frontend static bundle (one-time)
npm --prefix web ci && npm --prefix web run build

# Start Gateway + Workbench (Bearer token >= 32 chars required; binds 127.0.0.1 by default)
QGW_WEB_TOKEN="replace_with_32_char_random_secret_token" \
  uv run --extra web qmt-gateway-web -c config/gateway.example.yaml --port 8780
```

Open `http://127.0.0.1:8780/#token=<QGW_WEB_TOKEN>` (or run `npm --prefix web run dev` for Vite hot reload proxied to `127.0.0.1:8780`).

### Account Discovery & Mapping Approval (Issue #40)

- Gateway never probes big-QMT for account lists; unverified account facts come strictly from authenticated Agent `register.accounts` declarations that fail the exact-set check (`auth_fail E_FORBIDDEN`, unchanged fail-closed behavior).
- Pending declarations appear under `/api/v1/account-discovery` (Workbench **账户发现与映射**). Approving requires manual double-confirmation of `account_type` (never defaulting to the declared value), writes an `ACTIVE` overlay row to `gateway.db` (`account_mappings`) + `audit_log` atomically, and takes effect after restarting the Gateway (Agent reconnects automatically).
- `strategies.<id>.allowed_accounts` is never modified automatically. If an overlay row later conflicts with `gateway.yaml` at startup, resolve it offline with `uv run python tools/account_mappings.py <gateway.db> list|revoke|export`.

### Mode 2 · L1 batch-subscribe benchmark (`l1_subscribe_300`)

Resolves a QMT sector (default `沪深300`) via `get_sector_stocks`, keeps the first `symbol_count` (default 300, max 500) unique SH/SZ A-shares, and batch-subscribes them through `QuoteHub`. Each measured round is a read-only `get_full_tick` for the whole batch under that subscription load, while Agent HB peaks are tracked. The selected Agent must be the active quote source (`quotes.source_agents`) and expose `get_full_tick`, otherwise the request is rejected before anything is subscribed. Setup never waits for a live tick: it prefills the LVC and reports coverage, so the benchmark also runs off-hours (then push updates are typically 0). Teardown runs on DONE, FAILED, and ABORTED, and the run only finishes (and frees the single-benchmark slot) after it completes, even when aborted or shut down mid-release. It immediately unsubscribes the symbols only this benchmark held and leaves symbols other callers still subscribe to untouched; if no quote source is ready at that moment, the release is reported as deferred and retried once a source is available.

## Strategies & Shared-Account Allocation

Gateway includes a built-in process manager (`StrategyProcessManager`), DB-backed strategy & config revision registry (`SCHEMA_VERSION = 1`, including optional human-readable `display_name`), thin strategy host (`qgw-strategy` / `src/qgw_strategy/`), deterministic integer shared-account sub-ledger (`AllocationEngine`, plus default-OFF CREDIT financing sub-ledger), locked EOD backups + out-of-DB `ops-journal.jsonl` + restore checklist, and Web Workbench pages (`/strategies`, `/allocations`, `/restore`).

- Full architecture & invariants: [doc/strategy-runtime.md](doc/strategy-runtime.md) and [doc/shared-account-allocation.md](doc/shared-account-allocation.md).
- Thin strategy CLI: `uv run qgw-strategy describe`, `uv run qgw-strategy check`, `uv run qgw-strategy run <sid> --managed`.
- Out-of-band alerting (`core/notify.py`): configure `alerts.webhooks` (`wecom`/`dingtalk`/`feishu`/`generic`) and `alerts.daily_selfcheck_time: "09:00"`. Every trading day at 09:00 Gateway pushes a dead-man's switch self-check summary; 60s disk-space checks emit `CRITICAL LOW_DISK_SPACE` below 1 GiB free.

### Windows Zero-NSSM Resident Deployment & Host Baseline

NSSM has been removed. On Windows, run `qmt-gateway-web` via built-in Task Scheduler (`deploy/windows/install_gateway_task.ps1`, Mode A `-AtLogOn` + `Interactive` with unlimited `ExecutionTimeLimit`, battery stops off, and explicit `-WorkingDirectory` so `npipe://` DACLs match the big-QMT user session, `strategies/` resolves cleanly, and `Ctrl+C` performs graceful D20 shutdown):

```powershell
.\deploy\windows\install_gateway_task.ps1 `
  -ExePath "C:\qgw\.venv\Scripts\qmt-gateway-web.exe" `
  -ConfigPath "C:\qgw\gateway.yaml" `
  -WorkingDirectory "C:\qgw" `
  -Port 8780
```

Host baseline before live trading:
- **Disable sleep & automatic reboot**: set Windows Power Plan to High Performance (sleep = Never; Gateway also calls `SetThreadExecutionState` while running) and disable Windows Update active-hours automatic restarts.
- **Exclude DB/WAL from antivirus real-time scanning**: add `gateway.db`, `-wal`, `-shm`, `backup_dir`, and `strategy_log_root` to Windows Defender exclusions to prevent `SQLITE_BUSY` / lock stalls.
- **Clock sync (`w32time`)**: verify NTP sync (`w32tm /query /status`) so trading-session guards, EOD rollover, and log timestamps stay accurate.
- **Planned shutdown**: in Web `/strategies`, click **STOP-ALL**, wait until `safe_to_shutdown` reports safe, then press `Ctrl+C` (Windows) or `systemctl stop` (Linux).

### B12 Live Windows QMT Manual Verification Checklist (Requires Real Windows QMT Terminal)

The following two gates cannot be simulated on headless Linux and must be executed manually on a live Windows host with big-QMT before enabling real-money shared-account trading (`doc/shared-account-allocation.md` §9.2):

- **VERIFY-1 (Windows Host & Process Lifecycle)**:
  1. Install `qmt-gateway-web` via `deploy/windows/install_gateway_task.ps1`, verify `npipe://` Agent registration and Web `/strategies` live status.
  2. Start a managed `live` strategy, verify `WindowsProcessJob` (`job_protected=true`) kills the child process tree immediately when Gateway is forcefully terminated (`taskkill /F`).
  3. Trigger a `stop:cancel` and a disconnect past `disconnect_grace_ms`, confirming cancel jobs drain open orders on big-QMT and `safe_to_shutdown` transitions to `true`.
  4. Verify `SetThreadExecutionState` active (`powercfg /requests`), Defender WAL exclusion active, and 09:00 webhook self-check received.
- **VERIFY-2 (Live Shared-Account Ledger & Broker Facts)**:
  1. Enable shared mode on a real STOCK account with 2 strategies (1 lot / minimal notional); confirm `UNASSIGNED` funding transfer, BUY/SELL fills, fee deduction, T+1 rollover on next trading day, and zero drift freeze.
  2. Place one manual external order directly in big-QMT client; verify `EXTERNAL` trade does NOT block `UNASSIGNED` transfers, while an unexpected `DRIFT` freezes the symbol and requires explicit per-reason unfreeze after `ADJUST`.
  3. Trigger EOD locked backup, copy backup to a test path, boot with restore lock, verify `REDO` (including R3 rule ① `GLOBAL` pause/resume), acknowledge any historical `ORPHAN`, and unlock with `RESTORE-OK`.

### C5 / VC-1…VC-12 Live Big-QMT Credit Verification Checklist (`credit_enabled = false` Default OFF)

Shared `CREDIT` financing allocation (R7.5-C rev5, Batches C1–C4) is compiled into `SCHEMA_VERSION = 1` and remains **disabled by default (`credit_enabled = false`)** until all required broker capability gates (`VC-1…VC-12`) are empirically verified on the real Windows big-QMT host and the live cash-flow watermark producer (`flow_wm_json.cutoff_us`) is connected:

- **S0 Shadow Baseline (`S0_open = VC1 ∧ VC2 ∧ VC4 ∧ VC6a ∧ VC10 ∧ VC11.identify ∧ VC12`)**:
  - `VC-1`: Verify own-cash formula (`available` vs `available + frozen`), repay-cash vs buy-cash fields, and `cash_flow_atomic`.
  - `VC-2`: Verify `total_asset` / `fin_quota_*` / `available_margin` / `collateral_buy_available`, maintenance ratio scale (`maint_scale_verified`) & zero-debt sentinel, and `asset_trade_atomic`.
  - `VC-4`: Verify whether `total_debt` includes accrued interest and confirm `SUM(contracts)` closes against `CreditAsset`.
  - `VC-6a`: Verify `get_unclosed_compacts` contract ID uniqueness, order/trade-to-contract linkage key, and repayment flow breakdown.
  - `VC-10` / `VC-12`: Verify cash-flow retention days (interest accrual/deduction/renewal/payoff/reversal) and recovery coverage window.
  - `VC-11.identify`: Confirm reliable detection of external manual orders, net-zero debt swaps, forced liquidation, and auto-repay.
- **S1 Single-Debt-Owner Gate (`S1_open = S0_open ∧ VC11.exclusive ∧ (VC7 ∨ VC9)`)**:
  - `VC-3` & `VC-8` (for `MARGIN_BUY(27)`): Verify per-symbol margin ratio source, `fee_mode` (`CASH` vs `FINANCED`), and broker `op_type` echo.
  - `VC-5` (for `COLLATERAL_SELL(34)`): Confirm `auto_repay_34 = NEVER` before enabling `34`.
  - `VC-7` (for `DIRECT_REPAY(32)`) and/or `VC-9` (for `SELL_TO_REPAY(31)`): Verify unique `direct_repay_encoding`, partial-repay / cancel semantics, sell-repay deduction order, and tail-cash timing.
  - `VC-11.exclusive`: Confirm exclusive broker entry (no unmanaged external credit trading) and zero open non-CLOSED contracts before transitioning `S0 → S1`.
  - `VC-6b` (S2 only): Contract-specific repayment targeting (deferred beyond S1).

