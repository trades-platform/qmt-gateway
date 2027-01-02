# 策略独立进程运行、托管与 Web 运维设计（R7.4）

> **版本**：R7.4（在 R7.2 + R3 签核定稿之上，**策略配置全部改为数据库存储**，见 §9；已按 T-140 审阅意见修订，待复签，对应实施批次 B1–B12）
> **基线**：`qmt-gateway@773ed34`（Phase 1 + Phase 2A Web Workbench + Phase 2C 北向 `qgw-nb/1`）
> **配套文档**：
> - 网关核心与北向基础设计：[doc/design.md](design.md)
> - 单账户多策略共享分账与实施批次（B1–B12）：[doc/shared-account-allocation.md](shared-account-allocation.md)

---

## 1. 架构目标与进程拓扑

本设计面向「在 `qmt-gateway` 仓内落地自有实盘策略、每策略独立 OS 进程容错、统一在 Web 端控制与查看日志、Windows 零第三方服务包装器（无 NSSM）」的生产交付目标。

### 1.1 核心架构选择

1. **一策略一 OS 进程**：每个策略运行独立的 Python 进程（`qgw-strategy run <sid>`），隔离 GIL、CPU/内存泄漏、第三方 C 扩展崩溃与研发迭代重启，绝不把策略代码放进 `qmt-gateway` 的单 asyncio 事件循环（`doc/design.md` §1.3）。
2. **Gateway 内置轻量托管器（SPM）+ Web 统一控制**：在 Gateway 内新增约 400 行纯标准库模块 `qmt_gateway/core/strategy_procs.py`（`StrategyProcessManager`），由 Web Workbench 统一启停、重启、暂停、恢复、查看状态与日志，日常运维不需要终端。
3. **零额外中间进程与零自研控制协议**：不引入独立监督器守护进程，不重建 `qp-exec`/`qp-ctl`/`qp-link`/wheelhouse。SPM 与子进程仅通过「`stdin` 停止管道 + 退出码 + 日志/状态文件」协作；业务交互仍全部走既有的 `qgw-nb/1` 北向协议。
4. **Windows 零 NSSM**：策略进程全部由 Gateway 内 SPM 托管，不提供 Windows 的外部策略服务单元（自行运行的北向 SDK 程序仍可照常连接，§9.2）；Gateway 自身通过 Windows 自带任务计划程序（`schtasks /SC ONLOGON /IT`）或「启动」文件夹（`shell:startup`）随交互式桌面登录常驻（§3）。
5. **策略配置只存数据库**：策略、共享账户归属、分账参数与费率全部存于 `gateway.db`，在 Web 上增删改并保留版本历史；YAML 只保留主机级设置，旧 `strategies:` 段仅在升级时导入一次（§9）。
6. **安全裁决全在 Gateway**：断线撤单（`cancel_on_disconnect`）、接管门（`confirm_takeover`）、清撤任务（`cancel_jobs`）、重复会话拒绝（`duplicate_session: reject`）、账户/策略风控、Kill Switch、备份恢复锁与分账全部由 Gateway 强制裁决。

### 1.2 常驻进程拓扑（`2 + N + M`）

```mermaid
flowchart TB
  WEBUI["浏览器 Web 控制台<br/>启停 / 重启 / 暂停 / 日志 SSE<br/>分账 / 恢复核对"]

  subgraph GW["qmt-gateway-web（单进程、单 asyncio 循环）"]
    WAPI["Web API / SSE<br/>Bearer + guards.py"]
    LOGR["StrategyLogReader<br/>独立 2 线程池有界读"]
    SPM["StrategyProcessManager<br/>纯 stdlib 托管 + 2 线程池"]
    CORE["领域核心层<br/>OMS / Risk / Allocation<br/>Takeover / CancelJobs"]
    NB["NorthboundHub<br/>qgw-nb/1 监听与断线策略"]
    DB[("SQLite WAL FULL<br/>gateway.db")]
    WAPI --> LOGR
    WAPI --> SPM
    WAPI --> CORE
    NB --> CORE
    CORE --> DB
    SPM --> DB
  end

  subgraph STRAT["策略进程（每策略 1 个独立 OS 进程）"]
    S1["qgw-strategy run s1<br/>独立 GIL / 独立崩溃域"]
    S2["qgw-strategy run s2<br/>独立 GIL / 独立崩溃域"]
  end

  subgraph FS["本机隔离目录（按 sid 分目录）"]
    LG["共享日志目录 log_root<br/>app-seg.jsonl / stderr-seq.log<br/>status.json"]
    ST["状态目录 state_root<br/>run.lock / seq.json<br/>state.db"]
  end

  subgraph WIN["Windows 交互式桌面"]
    QMT["大 QMT 终端 + qmt_agent<br/>Python 3.6，resident 单线程泵"]
  end

  BRK["券商柜台"]

  WEBUI <-->|"HTTP / SSE"| WAPI
  SPM -->|"Popen / stdin stop / 退出码"| S1
  SPM -->|"Popen / stdin stop / 退出码"| S2
  NB <-->|"qgw-nb/1（下单跳 1）"| S1
  NB <-->|"qgw-nb/1（下单跳 1）"| S2
  S1 --> ST
  S2 --> ST
  S1 --> LG
  S2 --> LG
  LOGR -.->|"只读、不跟随链接"| LG
  CORE <-->|"tcp 或 npipe（下单跳 2）"| QMT
  QMT <-->|"passorder / 回报"| BRK
```

- **常驻进程数**：大 QMT(+Agent) + Gateway(+Web) + N 个策略进程 + M 个运行中的后台服务 = **`2 + N + M`**。后台服务不交易，不在图中，也不经过 SPM，见 [background-workers.md](background-workers.md)。
- **停机顺序**：停机信号同时禁止策略与后台服务的启动；随后两者**并行**停止，再停 Web、北向与网关其余部分。后台服务的宽限期取 `worker_runner.stop_grace_s` 与 `strategy_runner.stop_grace_s` 中较小者，因此不会延长停机。它被强制终止只记日志，不计入停机错误，`spm_clean_stop_us` 照常写入，次日策略的自动恢复不受影响。停机检查的 `blockers` 也不含后台服务，运行中的服务列在 `notices` 中。
- **下单热路径**：策略进程 —(`qgw-nb/1`)→ `qmt-gateway` —(`tcp`/`npipe`)→ `qmt_agent` → 柜台（仅 **2 跳**，日志与 Web 均不在热路径上）。

---

## 2. Gateway 内置进程托管器（`StrategyProcessManager`）

### 2.1 边界与配置

- **代码归属**：`src/qmt_gateway/core/strategy_procs.py`（纯 stdlib）、`src/qmt_gateway/core/childproc.py`（启动、停止指令与终止进程树等子进程底层函数）与 `src/qmt_gateway/core/winjob.py`（Windows Job Object，`ctypes` 全部置于 `if sys.platform == "win32":` 保护下，须同时通过 `mypy src` 与 `mypy --platform win32 src`）。
- **单向零导入边界**：SPM 仅以字符串形式执行 `[python, "-m", "qgw_strategy", "run", sid, "--managed", "--log-dir", L, "--state-dir", S]`，配置经 `stdin` 首行下发（§9.7），**严禁** import `qgw_strategy` 或 `strategies`（由 `import-linter` 契约 `gateway-no-strategy` 强制）。`python` 默认取 `sys.executable`，也可指向独立 venv 的解释器作为依赖隔离接缝。
- **门面暴露**：两个入口（`python -m qmt_gateway` 与 `qmt-gateway-web`）均装配 SPM，并经 `GatewayService` 暴露只读与写操作门面，Web 层严禁绕过门面直访 `app`。

```yaml
logging:
  strategy_log_root: /var/log/qgw/strategies      # 缺省 <数据库所在目录>/strategy_logs
strategy_runner:                                  # 整段可省略，等同 enabled: auto
  enabled: auto                                   # auto | true | false，见下表
  state_root: /var/lib/qgw/strategies             # 缺省 <数据库所在目录>/strategy_state；不能与日志目录相同
  python: ""                                      # 空 = sys.executable
  restore_stagger_ms: 1000                        # 恢复时逐个错开拉起间隔
  crash_loop: {max_crashes: 5, window_s: 300}
  backoff_s: [5, 10, 20, 40, 60]
  stop_grace_s: 20                                # 严格大于子进程内部 12s 上限（留足 8s 余量）
  windows_job: required                           # required | best_effort
  stderr_run_max_mb: 200                          # 单次运行 stderr 上限，超限停止该次运行
  takeover_timeout_s: 60                          # 接管确认超时（§5.1）
  cancel_job_per_sec: 20                          # 每账户清撤任务限速（§5.2）
  env_allowlist: [TICKFLOW_TOKEN]                 # 允许策略引用的环境变量名；策略只能从中选取（§9.6）
```

以上均为主机级设置。**YAML 中不再有任何策略条目**（旧 `strategies:` 段仅在升级时导入一次，§9.10）；策略的账户、权限、参数、限额、运行类型、停止方式等全部在数据库中（§9）。

**托管是否可用**：启动时由 `config.resolve_strategy_runner` 解析一次，其他代码只读取解析结果（`"auto"` 是真值字符串，不能直接当布尔值判断）。

| `enabled` | 有本机北向监听 | 没有本机北向监听 |
|---|---|---|
| `auto`（缺省） | 可用；数据库为 `:memory:` 时不可用（`memory_db`） | 不可用（`no_local_northbound`），网关正常启动 |
| `true` | 可用；数据库为 `:memory:` 时须显式配置两个目录 | 拒绝启动 |
| `false` | 不可用（`disabled_by_config`） | 不可用（`disabled_by_config`） |

- 本机北向监听指回环 `tcp`、`unix` 或 `npipe`，SPM 用它为子进程生成连接地址，没有时不会猜测地址；
- `GET /api/v1/strategies` 返回 `runner_enabled` 与 `runner_disabled_reason`，策略页据此说明原因并禁用启动、重启与恢复；
- 启动日志记录解析结果与两个目录。`auto` 不可用、但存在开启自动恢复的托管策略时，发出 `ERROR` 告警 `STRATEGY_RUNNER_UNAVAILABLE`；
- `false` 只禁止启动策略进程，不是代码执行的安全边界：读取策略定义与校验参数仍会在子进程中导入策略代码。

**升级说明**（以前省略 `strategy_runner` 等于关闭）：
- 省略该段且有本机北向监听的部署，升级后托管变为可用。数据库中已开启自动恢复的托管策略，在满足 §2.3 的条件后会自动启动。不需要托管时，请显式设置 `enabled: false`；
- **策略独占模式（`exclusive_accounts`）已移除**。以前靠独占运行的实盘策略，升级后会拒绝启动，直到其账户启用共享分账、策略成为成员并划拨资金或持仓；网关不会自动迁移，因为划拨金额须由人决定。启用分账要求账户没有未完成委托，请在盘前或收盘后操作。历史版本中的该字段会被忽略，不必重新保存；新配置传入 `true` 返回 `422`；
- **账户日报撤上限有了缺省值**：没有配置 `max_daily_actions` 的账户（包括没有策略的账户）当日申报加撤单达到 15000 笔后拒绝新单，12000 笔时告警；撤单不受限。交易所对程序化交易的高频认定线是单日 20000 笔，且网关外的委托不计入，因此留有余量。需要其他数值时在 `risk.accounts.<账户>` 中设置；显式设为 `null` 表示不限，此时实盘策略拒绝启动；
- **实盘策略不再需要在 YAML 中设置 `session_guard`、`self_trade` 与 `max_daily_actions`**，账户启用共享分账即可满足；
- **运行中停用分账后，实盘策略在该账户上的新单会被拒绝**（`E_ACCOUNT_NOT_READY`，`reason=alloc_disabled`），即使停用时已在 `confirm_traders` 中确认它继续交易。撤单不受影响；
- 未配置 `strategy_log_root` 时，Web 改为从 `<数据库所在目录>/strategy_logs` 读取策略日志（以前读 `<logging.dir>/strategies`）。日志仍写在旧位置的外部策略，请显式配置 `strategy_log_root`。

**实盘启动前检查**（`core/live_preflight.py`，仅托管 `live`）：启动、重启、恢复与退避重启都先检查，未通过时返回 `409`（`reason=preflight_blocked`，附全部 `blockers`），不写入 `run_id` 与 `effective_rev`，重启时也不停止旧进程。没有操作者等待结果的退避重启与恢复，把原因显示在策略行上。

| 类别 | 代码 |
|---|---|
| 阻止启动（静态配置） | `alloc_not_enabled`、`alloc_enable_pending`、`alloc_disable_pending`、`not_active_owner`、`daily_actions_unlimited`、`env_missing`（`env_passthrough` 中的变量在网关进程中不存在）、`no_quote_source`（`quotes.source_agents` 为空） |
| 仅警告（会自行变化） | `agent_offline`、`quote_source_offline`、`calendar_unknown`、`no_cash` |

检查通过不代表策略一定能就绪：握手、鉴权、策略自身的异常仍在子进程中发生。

**启动校验（违反抛 `ConfigError`）**：
- 托管可用时，策略状态目录与日志目录不可相同；
- `env_allowlist` 只能为合法环境变量名，且不得以 `QGW_` 开头；
- **跨平台目录名唯一性**（创建策略时校验，含已归档的策略）：所有 `sid` 做 Windows 归一化（转小写、去尾部 `.`）后必须互不冲突，并拒绝 `CON`、`NUL`、`PRN`、`AUX`、`COM1..9`、`LPT1..9` 等 Windows 保留设备名。

### 2.2 子进程拉起（`spawn`）与热路径隔离

1. **安全执行**：参数列表传给 `subprocess.Popen(..., shell=False, close_fds=True)`，命令行参数中**绝不携带任何秘钥**。
2. **先登记 `run_id`、后放行**：每次拉起前生成 UUID `run_id`，在 `Popen` **之前**持久化写入 `strategy_desired.run_id`，并在同一事务发布本次动作固化的 `target_rev`（§9.3），通过环境变量 `QGW_RUN_ID` 传给子进程。子进程必须凭当前有效 `run_id` 完成接管确认（§5.1）才能下单，未登记或已取消的运行即使短暂存活也无法发单。
3. **环境变量白名单**：不继承 Gateway 环境（杜绝泄漏 `QGW_WEB_TOKEN`、Agent 口令及其他策略秘钥）：
   - POSIX：`PATH`、`HOME`、`LANG`、`TZ`；
   - Windows：`SYSTEMROOT`、`PATH`、`TEMP`、`TMP`、`USERPROFILE`、`PATHEXT`；
   - 公共：`PYTHONUNBUFFERED=1`、`PYTHONIOENCODING=utf-8`、`QGW_RUN_ID`、`QGW_STRATEGY_SECRET`（Gateway 为**本次运行**临时生成，不落盘，§9.6）、`env_passthrough` 列出的变量，以及 `QGW_REDACT_ENV_KEYS`（`env_passthrough` 变量名逗号列表，只传名不传值）。
4. **stderr 独占捕获与 FD 零泄漏**：
   - 拉起前在 `<log_dir>/<sid>/` 下逐级不跟随符号链接/Junction 校验路径，独占创建本次运行专属文件 `stderr-<seq:08d>.log`（`O_WRONLY|O_CREAT|O_EXCL|O_APPEND`, `0o640`，`seq = max_existing + 1`，保留最近 10 个）；
   - 直接使用同一文件描述符 `with os.fdopen(fd, "ab") as f: proc = Popen(..., stdout=f, stderr=f)`，离开 `with` 立即关闭父进程 FD，避免 FD 泄漏及 Windows 文件占用；
   - Python 启动前错误（解释器路径错、venv 损坏、模块缺失）天然落入该文件并在 Web 可见；每 60s 巡检大小，超 `stderr_run_max_mb` 即按崩溃停掉本次运行并置 `FAILED(stderr_flood)` + CRITICAL 告警。
5. **进程组与子孙进程清理**：
   - **POSIX**：`start_new_session=True` 建立独立进程组；强杀用 `os.killpg(pgid, SIGKILL)`，正常退出后亦对进程组补清残留子孙进程；systemd 下另有 cgroup 兜底。
   - **Windows**：`CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW`；为**每次运行**创建独立 Job Object（`CreateJobObjectW(NULL, NULL)`，句柄默认不可继承，`close_fds=True` 确保子进程绝不继承 Job 句柄，防止引用计数泄漏使 `KILL_ON_JOB_CLOSE` 失效）。`AssignProcessToJobObject` 失败时：`windows_job: required`（默认）立即关 stdin 并 `TerminateProcess` → `FAILED(job_assign_failed)` + CRITICAL；`best_effort` 记 WARNING 并在 Web 标示「无 Job 兜底」。
6. **不阻塞 Gateway 单事件循环**：`Popen` 与停止指令写入均在 SPM 专用 2 线程池执行，首行配置由该子进程的专属线程写入（§9.7），每个子进程配 1 个守护线程执行 `wait()`，退出结果经 `loop.call_soon_threadsafe` 交回主循环。
   - *架构注记*：Windows 启用 ZMQ 端点时 Gateway 切换为 `WindowsSelectorEventLoopPolicy`（`qmt_gateway/__main__.py:100-104`），该 loop 不支持 `asyncio.create_subprocess_exec`，因此必须保持 `Popen` + 线程模型，禁止改为 asyncio 子进程。
7. **拉起与停机竞态双查**：提交 `Popen` **之前**与 `Popen` 返回回到 loop **之后**，两次检查 `_stopping` 及该 sid 的 `(action_rev, run_id)`；若期间触发停机或动作已被取消，立即在线程池关 stdin 并 `killpg(SIGKILL)` / `TerminateJobObject`，不入进程表，杜绝孤儿。

### 2.3 统一停止协议与状态机

```mermaid
stateDiagram-v2
  [*] --> STOPPED
  STOPPED --> STARTING : Web start 或恢复
  STARTING --> RUNNING : Popen 成功
  STARTING --> FAILED : Popen 或 Job 失败
  RUNNING --> STOPPING : stop 或停机
  RUNNING --> RESTART_WAIT : restart，封单清撤
  RUNNING --> STOPPED : exit 0
  RUNNING --> FAILED : exit 2/3/4 或 stderr 超限
  RUNNING --> BACKOFF : exit 1 或信号崩溃
  STOPPING --> STOPPED : 退出或 20s 强杀
  RESTART_WAIT --> STARTING : 旧进程退出且清撤离 OPEN
  RESTART_WAIT --> STOPPED : stop 打断
  BACKOFF --> STARTING : 退避到期
  BACKOFF --> FAILED : 300s 内崩溃 5 次
  BACKOFF --> STOPPED : stop 或停机
  FAILED --> STARTING : Web start
```

- **封单先于停止**：Web 执行 `stop`/`restart` 时，SPM 在同一 SQLite `UnitOfWork` 中写入期望状态、`action`、`action_rev + 1`，并在 `stop_orders: cancel`（取当前 `effective_rev`，不取目标版本）时同事务创建 `STOP` 清撤任务；提交后在同一个同步段内**撤销该 sid 的接管确认**。旧运行（含 `on_stop` 回调）此后发出的任何新单立即被接管门拒收。
- **撤单职责**：托管模式下由 Gateway 的清撤任务（§5.2）负责撤单，托管子进程自身不再撤单。`stop_orders: leave` 不建 `STOP` 任务，但会话断开后仍受断线与接管期限约束（超时仍由 Gateway 清撤），仅适合快速重启，**不是长期留单开关**。
- **跨平台停止信号**：SPM 在线程池向子进程 `stdin` 写 `stop:leave\n` → `flush()` → `close()`（捕获 `(BrokenPipeError, OSError)`），**不使用 `CTRL_BREAK`**（无控制台任务下 `GenerateConsoleCtrlEvent` 不可靠）。超时 `stop_grace_s`（20s）仍未退出则 POSIX `killpg(SIGKILL)` / Windows `TerminateJobObject`。
- **持久化状态与双条件 `restart_wait`**：表 `strategy_desired(sid, desired, action, action_rev, target_rev, run_id, reason, actor, updated_us)` 持久化期望状态与意图版本。Web CAS 同时校验 `(expected_rev, expected_run_id)`。
  - **退出事件严格按 `run_id` 消费**（不比较 `action_rev`，因 stop/restart 已递增 `action_rev`）：
    - 非当前 `run_id` → 仅记审计；
    - Gateway `_stopping=True` → 清空 `run_id` 记审计，期望状态保持不变，不退避不重拉；
    - `action=stop` → 不论退出码（含强杀）直接进入 `STOPPED`；
    - `action=restart` → 无论退出码进入 `action=restart_wait`；仅当「旧进程已退出」与「该 sid 的清撤任务均离开 `OPEN`」双条件汇合时，在单 UoW 内写新 `run_id` 并 `action=none`，按点击时固化的 `target_rev` 拉起恰好一次（目标版本移除账户时另须满足 §9.4）；`stop` 可随时打断 `restart`/`restart_wait`；
    - `action=none`：退出码 `0` → `STOPPED` 且期望改写为 `stopped(exited_clean)`；退出码 `2/3/4` → `FAILED`（退出 `2/3` 的原因取自 `status.json.exit_reason`，仅当其中的 `run_id`、`state=exited` 与 `exit_code` 都与本次运行一致时采用，经脱敏、去除控制字符并截断到 500 字，否则记为 `exit_N`；退出 `4` 的原因只取自本次运行的 stderr 文件，因为此时 `status.json` 属于占用锁的另一进程），**不重启**且同事务将期望状态改写为 `stopped`；退出码 `1` 或被信号杀死 → 按 `5/10/20/40/60s` 退避（定时器绑定 `(action_rev, run_id)` 过期即作废），原因同样取自 `status.json`，记为 `crash_rc_1:<原因>`；300s 内崩溃 5 次 → `FAILED(crash_loop:<原因>)` + CRITICAL `STRATEGY_CRASH_LOOP` + 期望改写为 `stopped`。
- **Gateway 启动（冷启动默认 fail-closed）**：启动时清空全部 `run_id`。未完成的动作按 §9.4 归一：**受限切换**（`start`/`restart`/`restart_wait`）转为 `switch_wait`，保留 `target_rev` 与 `action_rev`；**已经是 `switch_wait` 的原样保留**（含这两个版本号），连续多次重启也不清除；外部策略的 `apply` 同样原样保留。以上各项都继续封锁新单，其余动作才重置为 `action=none`。「可恢复的策略」= `desired=running` ∩ `action=none` ∩ 未归档 ∩ `kind=managed` ∩ `restorable_rev` 非空且仍有效 ∩ 恢复不会扩大权限（§9.3），已手动停止的策略不在其中。默认不自动拉起任何策略，仅生成「上次运行清单」供 Web 一键确认恢复。仅当策略属于可恢复的策略、在 Web 上打开了「自动恢复」（`strategy_configs.auto_restore`，默认关闭）**且**以下 **7 项条件全部满足**时才错峰自动恢复：① `not db.safe_mode`；② 上次停机与当前为同一交易日；③ 上次为清洁停机（`meta.spm_clean_stop_us` 存在，启动时清除）；④ 该 sid 非 `FAILED`；⑤ 无恢复锁（§5.3）；⑥ 今日明确为交易日（未知不算）；⑦ Web 监听已就绪。**两种恢复都使用最后一次成功就绪的版本**（`restorable_rev`，§9.3），不会带入未启用或未能就绪的修改。
- **Gateway 停机与 `StopReport`**：信号回调中同步注册 `stop_event.add_fence(spm.begin_shutdown)` 与 `nb.begin_shutdown` 并列。`spm.begin_shutdown()` 同步置 `_stopping=True`、取消全部退避定时器，新控制请求一律回 `409 E_CONFLICT{reason:"shutting_down"}`。随后顺序：`await spm.stop_all()`（并行发 `stop:leave`，≤20s）→ `web.stop()` → `nb.stop()` → `svc.stop()`。`GatewayApp.stop()` 收集全部子组件关闭与 WAL 检查点异常返回 `StopReport`，**仅当 `spm`/`web`/`nb`/`app` 均零错误时**才在关库前写入 `meta.spm_clean_stop_us`。

### 2.4 外部模式（可选，仅 Linux systemd）

本节只适用于 `kind=external_host`。`unmanaged_sdk`（用户自行运行的 SDK 程序）不限平台，不使用本节的单元、目录与日志约定。`external_host` 在 Linux 使用模板单元 `deploy/linux/qgw-strategy@.service`（`User=qgw-strat`、`Group=qgw-logs`、`UMask=0027`、`LogsDirectory=qgw-strategies/%i`、`LogsDirectoryMode=0750`、`Restart=on-failure`、`RestartSec=10`、`RestartPreventExitStatus=2 3 4`、`StartLimitBurst=5/300s`、`TimeoutStopSec=20`、`After/Wants=qmt-gateway.service`，不加 `PartOf`/`BindsTo`）。Gateway 单元补充 `SupplementaryGroups=qgw-logs` 只读日志。本机接入默认走 `tcp://127.0.0.1:<port>` + `allowed_ips: ["127.0.0.1/32"]`（若用 `unix://` 须配共享组 + `mode: "0660"`）。这两类外部策略在 Web 上支持 `pause`/`resume` 与应用配置，`external_host` 另可观测日志/状态；`start`/`stop`/`restart` 返回 `409 E_CONFLICT{reason:"not_managed"}`。

---

## 3. Windows 无 NSSM 常驻与运维规程

NSSM 为第三方包装器，已从本仓库彻底移除（`773ed34`）。Windows 下策略全由 Gateway SPM 托管，Gateway（`qmt-gateway-web`）自身使用系统自带工具常驻（安装脚本见 `deploy/windows/install_gateway_task.ps1`）：

| 方式 | Windows 自带机制 | 适用场景 | 启停与退出语义 |
|---|---|---|---|
| **方式 A（推荐）交互登录启动** | 任务计划程序：`Register-ScheduledTask`（`-AtLogOn` + `LogonType Interactive` + `-WorkingDirectory C:\qgw` + `ExecutionTimeLimit = [TimeSpan]::Zero` 防默认 72 小时强停 + 禁用电池限制，见 `deploy/windows/install_gateway_task.ps1`） | 大 QMT 本身必须运行在已登录交互桌面会话（`doc/design.md` §15.3），同用户启动使 `npipe://` DACL 天然匹配，且工作目录指向仓库/部署根目录以正确发现 `strategies/` | 带控制台窗口，按 `Ctrl+C` 触发 `SIGINT` 走完整 D20 优雅停机 |
| 方式 B：开机即启动 | `Register-ScheduledTask`（`-AtStartup` + 重启策略 + QMT 用户身份） | 需先于桌面登录启动 Gateway 时使用 | **注意**：`Stop-ScheduledTask` 等价强杀（不触发优雅停机），按崩溃语义恢复（WAL + Job 回收 + 接管期限清撤） |

- **Linux Gateway**：继续使用 `deploy/linux/qmt-gateway.service`（启用 Web 控制时 `ExecStart` 运行 `qmt-gateway-web`，`TimeoutStopSec` 调整为 `45`）。
- **计划停机标准规程**：先在 Web 点击「全部停止」（`POST /api/v1/strategies/stop-all`），**等待页面顶部的停机状态变为绿色「可安全停机」（即 `safe_to_shutdown=true`，挂单已清零）**，再对 Gateway 发 `Ctrl+C`（Windows 方式 A）或 `systemctl stop`（Linux）。

---

## 4. 单策略进程契约（`qgw_strategy.host`）

CLI 入口：`qgw-strategy run <sid> --managed`（由 SPM 拉起，从 `stdin` 读取配置）、`qgw-strategy describe`（列出可用策略入口与 Params 结构）、`qgw-strategy check`（从 `stdin` 读取配置，离线校验导入与 Params）。外部模式用 `run <sid>`，连接信息与口令取自环境变量，配置从 Gateway 读取（§9.7）。开发调试可用 `run <sid> --config-file <json>`，仅限 `mode: paper` 与 `observe`，同样需要在 Web 签发的外部口令；`describe` 与 `check` 不需要口令。

### 4.1 退出码语义

| 退出码 | 含义 | SPM/systemd 是否自动重启 |
|---|---|---|
| `0` | 正常停止 | 否 |
| `1` | 运行期异常崩溃，或纯传输层不可达超时 | **是**（指数退避，防风暴上限） |
| `2` | 配置/导入/Params 错误、`--managed` 下发现明文 secret、`seq.json` 损坏或身份不符、本地状态库不可用、状态无法保存（含启动提交不可序列化与正常停机保存失败） | 否 |
| `3` | 安全拒启：启动核验失败，或鉴权类快失败（`E_AUTH_FAILED`/`E_FORBIDDEN`/`E_INVALID_PARAM`/`E_UNSUPPORTED_VERSION`/`E_UNAUTHENTICATED`/`E_BAD_FRAME`/`server_auth_failed`/`gateway_id_mismatch`/`bye:revoked`/`SeqStoreFailedError`）；SDK 内部已重试的旧游标拒绝不算（§9.7） | 否（防止反复鉴权失败触发 `auth_fail_ban` 封禁 `127.0.0.1`）。`bye:revoked` 仅托管模式归入此类，外部模式见 `5` |
| `4` | 已有实例：`run.lock` 被占用，或跨机 `auth_fail:E_DUPLICATE_SESSION` | 否 |
| `5` | 仅外部模式：已发布的配置版本变化，或会话被 `bye:revoked` 断开，需要重新加载（§9.7） | **是**（systemd）；托管模式不产生此码，若出现按 `1` 处理 |

### 4.2 进程生命周期（严格顺序）

```mermaid
sequenceDiagram
  participant SPM as Gateway SPM
  participant Host as 策略进程 Host
  participant NB as Gateway NB / OMS
  participant Strat as 策略实现 Strategy

  SPM->>Host: Popen（argv、stdin 管道、stderr 文件）<br/>环境变量 QGW_RUN_ID、QGW_STRATEGY_SECRET
  SPM->>Host: stdin 首行下发配置 JSON（含 config_rev）
  Host->>Host: 第 0 步 抢 run.lock<br/>失败仅写自身 stderr 并退出 4
  Host->>Host: 注入脱敏器并删除 env 中的秘钥
  Host->>Host: 开启分段 JSONL 与 status.json
  Host->>Host: 第 1 步 解析 stdin 配置<br/>并 import 用户策略
  Host->>NB: 第 3 步 GatewayClient 握手
  NB-->>Host: 握手结果（auth_fail 快失败退出 3 或 4）
  Host->>NB: 第 4 步 get_session_policy 启动核验<br/>不通过退出 3
  Host->>NB: 第 5 步 游标分页 query_orders<br/>再取 get_allocation 或 get_asset
  Host->>NB: confirm_takeover<br/>session_id、takeover_id、run_id、basis
  NB-->>Host: accepted = true<br/>先清理本地意图再开放下单
  Host->>Strat: on_start(ctx, snapshot)
  Host->>Host: 同事务提交策略状态与宿主元数据
  NB-->>Host: quote / event<br/>SDK 回调仅入队并标 takeover_id
  Host->>Strat: 串行 worker 派发回调<br/>换代丢弃旧信号
  SPM->>Host: stdin 写 stop:leave 并关闭管道<br/>（同事务已封单并建清撤）
  Host->>Strat: on_stop（内部限时 12s）<br/>刷 state.db 与游标后退出 0
```

0. **先抢实例锁，再开日志与脱敏**：
   - 创建 `<state_root>/<sid>/`（显式 `0700`）并独占锁定 `run.lock`（POSIX `flock` / Windows `msvcrt.locking`）。**拿不到锁时仅向本次运行自己的 stderr 写一行原因并立即退出 `4`，严禁触碰在跑实例的 `status.json`、JSONL 或 stderr 文件**（此为「任何退出均写生命周期记录」的唯一例外）。
   - 托管模式：立即读取 `QGW_STRATEGY_SECRET`（+ 计算 6 种派生形式，与 `redaction.py:36-42` 一致）及 `QGW_REDACT_ENV_KEYS` 对应变量值注入脱敏器，随即从 `os.environ` 删除 `QGW_STRATEGY_SECRET`；启动独立读线程读取 `stdin`：首行为配置，其后监听停止指令/EOF；不重复 `dup2` stderr。外部模式新建 `stderr-<seq:08d>.log` 并 `dup2` 至 fd 2。
   - 启用 `faulthandler.enable()`，替换 `sys.stderr` 为脱敏包装文本流，`sys.excepthook` 改为脱敏后写入分段 JSONL（段号从 `max_seg + 1` 开始），并写 `status.json{state:"starting"}`。
1. **配置加载与策略导入**：托管模式从 `stdin` 首行读取配置 JSON（10s 内未收到或格式错误退出 `2`）；外部模式先执行第 3 步，握手后经 `get_session_policy(with_config=true)` 取得配置，再执行本步其余内容。随后展开其中的 `${ENV:…}` 引用（只能引用本策略已声明的变量），校验 Params（失败退出 `2`；配置错误消息只含字段路径、绝不回显值）。秘钥只从 `QGW_STRATEGY_SECRET` 读取，配置中出现 `secret` 字段即退出 `2`。在 `import` 用户策略模块前把全部 `${ENV:…}` 展开值注入脱敏器；导入失败写脱敏 traceback 到 JSONL 后退出 `2`。
2. **状态文件隔离**：`<state_root>/<sid>/` 含 `run.lock`、`seq.json`（SDK 游标及 `seq.json.lock`）、`state.db`（每策略独立的 SQLite WAL + `synchronous=FULL` 状态库，收拢策略键值状态、发单前本地意图与上次成功启动的 `seq_epoch` 等宿主恢复元数据；在连网关前完成自检与写探测，不可用时退出 `2`）。
3. **客户端建连与快失败**：构造 `GatewayClient(..., expected_gateway_id=…, seq_store_path=…/seq.json, initial_replay="live")`；托管模式显式传入配置中的账户，外部模式传 `accounts=None` 由服务端返回（§9.7）。等待 `wait_ready(timeout=60s)` 期间通过 `GatewayClient.last_end` 实时监听连接结束原因：命中退出码 `3` 或 `4` 类别则**立即** `close()` 退出，仅纯传输层不可达超时才退出 `1`。
4. **启动核验（fail-closed，不通过退出 `3`；每次换代重验）**：外部模式先比较 `config_rev`，与构造策略时不同则以 `5` 退出。
   - `mode: live`：要求 `session_info.can_trade=True`、账户集匹配、`expected_gateway_id` 已配，且 `get_session_policy()` 返回 `cancel_on_disconnect=true`、`duplicate_session="reject"`、`takeover_required=true`、`session_guard="enforce"`、`disconnect_grace_ms ≤ 配置上限`（默认 10000；网关在保存、发布和启动时先按 10000 校验，返回 `data.field=disconnect_grace_ms`），每个账户 `mode = shared`（已启用共享分账）、`self_trade != "off"`、`daily_actions_limited=true`。未满足的要求一次全部列出。
     - `session_guard` 是对本会话实际生效的值：全局为 `enforce`，或会话的全部账户都是 `ACTIVE` 共享账户（共享账户始终校验交易时段）；
     - 账户正在启用或停用分账时拒绝启动，原因为 `alloc_enable_pending` 或 `alloc_disable_pending`；
     - 启动之后仍有保护：OMS 对实盘策略（托管与 `external_host`）的每笔新单要求账户分账为 `ACTIVE`。
   - `mode: paper`：要求 `can_trade=false`（服务端硬防实盘误下单）。`mode: observe`：仅要求账户一致。
5. **按模式启动与对账**：
   - `live`：执行分页对账：①按 `on_start_orders`（默认 `cancel`）清挂单或 `adopt`（无委托号 `UNKNOWN` 单不等待，随 `adopt_uids` 上报）；②以 `query_orders(strategy_id=sid, states=非终态, after_uid=0, limit=1000)` 升序翻页，取首页 `as_of` 为本轮基准（禁止用降序 `OFFSET` 避免翻页漏单）；③按 `client_order_ids`（≤100/批）精确核对 `state.db` 中的未结意图（同 `seq_epoch` 未见标 `ABANDONED`；`seq_epoch` 已变列入 `unresolved` 上报）；④共享账户调 `get_allocation` 记 `owner_version`，未启用分账的账户（仅 `paper`/`observe`）调 `get_asset`/`get_positions(with_req_start=true)` 且要求 `req_start_us > 基准 ts_us`；⑤提交 `confirm_takeover` 被接受后，**先原子清理本地意图再开放下单**（读取或清理失败则保持不可下单并停机以 `1` 退出，重连亦不重试）；随后调用 `strategy.on_start(ctx, snapshot)`，仅在 `on_start` 成功返回后把当前策略状态与新的宿主恢复元数据同事务提交到 `state.db`（`restored=True` 至少送达一次成功的 `on_start`，策略对恢复的处理须可重复执行，`on_start` 中已发出的委托不会因本地未提交而撤回）。宿主除 `on_start` 成功后与正常停机两处外，不自行自动保存状态。
   - `paper`/`observe`：跳过撤单与接管确认，`paper` 由进程内 `PaperBroker` 提供初始快照。
6. **串行 worker 派发与代次绑定**：
   - SDK 回调（`on_event`/`on_quote`/`on_resync`/`on_account_status`）**只做非阻塞入队或置位，绝不抛异常回 SDK consumer**（防客户端进入 `FAILED(handler_error)`）。
   - 串行 worker 执行策略回调；每条入队事件/行情/定时器均打上当时的 `takeover_id`，取出时若已换代直接丢弃；回调开始时把该条目代次写入 `contextvars`，派生任务继承它，`place` 发现代次不符立即抛 `NotLive`。
   - `on_order` 为尽力通知语义（worker 丢弃 `seq ≤ 快照 owner_seq` 的事件、只派发本 sid 事件）；队列上限 10000，溢出时封锁下单并触发同会话新一轮换代对账。
7. **限时停机（内部上限 12s < 外部 20s）**：停接收新回调 → 外部模式按 `stop_orders` 在 ≤8s 内游标撤单（托管模式跳过，由 Gateway 清撤）→ ≤4s 内 `on_stop` + 刷盘 `state.db`（`on_start` 失败或启动提交失败进入停机时跳过自动保存；停机保存失败写 `ev:"state_save_error"`，且原本为 `0` 的退出码改为 `2`、原因为 `state_save_failed`，避免自动拉起后用旧状态交易）+ `client.close()` + 关闭 `state.db` → 写 `ev:"exit"` 与 `status.json{state:"exited"}` 后退出（信号停机为 `0`，策略异常为 `1`）。

### 4.3 策略本地状态库运维（`qgw-strategy state`）

策略状态库 `<state_root>/<sid>/state.db` **不在网关日终备份范围之内**（网关 `core/backup.py` 只备份 `gateway.db`），需另行安排定时在线备份：可用下文的后台服务，也可由运维自行定时执行 `qgw-strategy state backup`。所有子命令均通过 `--state-root`（或环境变量 `QGW_STATE_ROOT`，缺省 `.qgw_state`）定位状态目录，同一策略下运维命令通过 `<state_dir>/ops.lock` 互斥，失败时退出码为 `2`：

```bash
# 只读查看当前已保存的状态、意图与宿主恢复元数据（策略运行中可用）
qgw-strategy state dump <sid> --state-root /var/lib/qgw/strategies

# 在线一致性备份（策略运行中可用；目标文件不得已存在，内部经临时文件与 quick_check 原子落位）
qgw-strategy state backup <sid> /backup/s1-20261228.db --state-root /var/lib/qgw/strategies
```

**用后台服务定时备份**（`workers/maintenance.py`，后台服务的一般说明见 [background-workers.md](background-workers.md)）：

1. 在工作台「后台服务」页新建服务，入口选「策略状态库备份」（`workers.maintenance:StateBackup`），填写参数：

   | 参数 | 说明 |
   |---|---|
   | `strategies` | 要备份的策略标识，至少一个；新增策略后须在这里补上 |
   | `state_root` | 策略状态目录，绝对路径，与 `strategy_runner.state_root` 相同 |
   | `dest_dir` | 备份目录，绝对路径，不存在时自动创建。解析符号链接后位于状态目录内时，运行直接失败 |
   | `keep` | 每个策略保留的份数，默认 14 |

2. 启动服务，对任务「备份策略状态库」点「立即运行」，确认结果为成功、备份目录中已有文件，再启用定时（建议规则为每天 16:30）。

- 服务逐个调用上面的 `state backup` 命令，因此策略运行中也可备份，且不会覆盖已有文件。文件名为 `<sid>-<YYYYMMDD-HHMMSS>.db`，取本机时间。
- 某个策略失败时其余照常备份，但该次运行记为失败并列出失败的策略，定时运行会按后台服务的规则告警。失败的策略不清理旧备份。重试会重新备份全部策略，多出的文件同样计入 `keep`。
- 只清理上述命名的文件，备份目录中的其他文件不受影响。
- 备份只是普通的状态库文件，恢复步骤不变，见本节末尾「从备份恢复与固有风险」。停用该服务后须恢复人工安排。

- **严禁事项**：
  1. 禁止直接 `cp`/`mv` 复制或移动正在运行中的 `state.db`（WAL 模式下最新提交可能仅在 `-wal` 中，直接拷贝会丢数据或得到坏库）；
  2. 禁止对运行中的 `state.db` 开启写事务；
  3. 禁止将状态目录放在 NFS/SMB 等网络文件系统上（锁与 WAL 共享内存均要求本机文件系统）；
  4. 禁止在策略运行期间用 `qgw-strategy state` 以外的工具（如外部 `sqlite3` 客户端）打开状态库。
- **状态库损坏或为零字节时的人工处理**：宿主以退出码 `2` 拒启且不自动重建。先停止策略，**务必把 `state.db`、`state.db-wal`、`state.db-shm`、`state.db-journal` 全部一起移走保全**（只移走 `state.db` 留下附属文件会被孤立附属文件检查拒启，防止旧 WAL 静默覆盖新库），对照网关委托核对并处理所有未完成委托后再启动（空状态启动，`restored=False`）。
- **从备份恢复与固有风险**：先停止策略 → 将原目录中的 `state.db`、`state.db-wal`、`state.db-shm`、`state.db-journal` 全部移走清空（**目标位置不得残留任何旧附属文件**）→ 复制备份文件为 `state.db` 并保持 `0600` 权限 → 启动。**固有风险**：备份时间点之后发出的下单意图在备份库中不存在，恢复前必须人工对照网关中的当日委托与持仓核对，确认无未决重复下单风险。

---

## 5. 运行时安全机制

### 5.1 接管确认（`core/takeover.py`）与接管门

当 `StrategyConfig.takeover_required=true`（`live` 核验强制开启）时，Gateway 内存维护 `TakeoverRegistry`（Gateway 重启后全部需重新确认）：

- **接管门**：`OMS.place_order` 在 cid 幂等检查之后校验该 sid 存在有效确认且请求携带的 `takeover_id` 一致；不满足返回 `E_TAKEOVER_PENDING`（4018，不落库）。撤单、查询及同 cid 幂等重发不受影响。
- **【R7.2+R3 签核定稿 ②】无效确认不得撤销有效确认（校验顺序硬规则）**：
  - 收到 `confirm_takeover(session_id, takeover_id, run_id, ...)` 时，**必须先按以下顺序执行前置合法性校验，全部通过后，才允许合法新一轮撤销该 sid 当前已生效的确认并重新评估基准**：
    1. 承载本请求的会话 ID 必须等于参数中的 `session_id`（否则返回 `accepted:false, reason:"stale_session"`，**绝不撤销现有确认**）；
    2. 托管 sid 必须满足期望状态为 `running`、无进行中的 stop/restart，且 `run_id` 等于当前在跑 `run_id`（否则返回 `stopping` / `stale_run`，**绝不撤销现有确认**）；
    3. 该 `takeover_id` 不得是已被本会话更新轮次淘汰的旧轮次（否则返回 `stale_session`，**绝不撤销现有确认**）。
  - 仅当前置校验全部通过且本请求为**合法新轮次**时，才撤销旧确认并原子检查剩余条件：未决 cid 分批是否收齐（否则 `collecting`）、`owner_seq` / `owner_version` 基准是否一致（否则 `stale_basis`）、是否存在覆盖本 sid 的 `OPEN` 清撤任务（否则 `cancel_in_progress`）、是否漏列非终态订单（否则 `missing_orders`）、是否存在未核对的 `unresolved` cid（否则 `unresolved_intents`）。
- **同轮幂等与分批**：同一有效轮次以相同 `(basis, adopt_uids, unresolved_total)` 重试直接重放原结论及核对结果；参数不同报 `E_IDEMPOTENCY_CONFLICT`。`unresolved` 超过 100 条时分批携带 `unresolved_total`，按不同 cid 计满后再评估。
- **唯一绝对期限 `t0`**：有非终态订单且失去已确认会话（断线/停止/Gateway 启动）时记 `t0`（**重连不重置 `t0`**）：`t0 + grace` 未连 → 建 `DISCONNECT` 清撤任务；`t0 + grace + takeover_timeout_s` 未确认 → 建 `TAKEOVER` 清撤任务 + CRITICAL `STRATEGY_TAKEOVER_TIMEOUT`。清撤与接管互斥，任务离开 `OPEN` 后方可重新对账确认。

### 5.2 清撤任务（`core/cancel_jobs.py`）与 `safe_to_shutdown`

- 表 `cancel_jobs(job_id, kind, scope, scope_id, max_order_uid, state, actor, reason, created_us, updated_us)` 与触发状态（停止/暂停/熔断/接管超时）在**同一 UoW** 写入；同范围已有非 `DONE` 同类任务时仅抬高 `max_order_uid` 并置回 `OPEN`。
- 来源映射（复用现有 `cancel_requests.source` CHECK）：`STOP`/`PAUSE` → `KILL`；`TAKEOVER`/`DISCONNECT` → `DISCONNECT`。
- 由 Gateway 100ms ticker 每秒推进，每账户限速 `cancel_job_per_sec`：SENT/ACCEPTED/DEFERRED 不重发；FAILED 退避 2s 换新请求（不带旧 `client_cancel_id`）；ACCEPTED 超 30s 先向柜台核实再重试。
- 状态：`OPEN`（有可撤目标）→ `WAITING_BROKER`（仅剩无委托号 `UNKNOWN` 单，已登记 DEFERRED；不阻塞策略重启但**禁止停机**）→ `DONE`（全部目标终态）。
- **统一禁撤窗口**：`session_guard="enforce"` 或共享账户在 `no_cancel_windows` 内，所有撤单路径（策略直撤、DEFERRED 补发、启动核验、清撤任务，含 `flush_deferred_cancels_for_order`）一律只登记为 DEFERRED，窗口结束后由 `cancel_tick` 补发。
- **`safe_to_shutdown=true` 四项充分条件**（全满足才允许停机，否则 Web 在停机清单中逐项列阻因；策略正常运行只显示蓝色「运行中」，点击可查看停机清单，异常或未收尾的事项才显示黄色横幅）：
  1. 无非 `DONE` 的清撤任务；
  2. 所有托管及 `takeover_required` 的 sid（含已停止）均无非终态订单；
  3. 无正在计时的接管期限；
  4. 无托管进程处于运行/启动/退避/等待重启，且无待执行错峰恢复。

### 5.3 备份、操作日志与恢复锁（`core/backup.py`、`core/ops_journal.py`）

- **掉电保护**：存在托管策略（未归档）或启用分账时，SQLite 写连接升级为 `PRAGMA synchronous = FULL`；创建首个托管策略时在写入前升级。仅可用而没有托管策略时保持 `NORMAL`。
- **只追加保护**：全部可写连接（Gateway、迁移、备份临时库、离线工具）统一设置并读回验证 `PRAGMA recursive_triggers = ON`，详见 `doc/shared-account-allocation.md` §3.3。
- **发布即带锁的自动备份**：在每次 schema 升级前（失败拒绝升级、原库不动）及每个交易日 EOD 后，通过独立只读连接 `sqlite3.Connection.backup()` 写临时库 → 写入 `risk_switches(GLOBAL,'*',paused=1,reason='RESTORE_PENDING')`、原 GLOBAL 行存入 `meta.restore_prev_global`、写 `meta.restore_pending`（值为本次备份的唯一标识）、调用公共模块 `storage/seq_epoch.py` 轮换事件纪元、v3 库清空 `spm_clean_stop_us`、将期望状态置 `stopped`、`action` 置 `none`，并把 `strategy_credentials` 全部置为 `REVOKED`、`key_hex` 置空后执行 `PRAGMA secure_delete=ON` + `VACUUM`（备份不含任何可用口令，也不残留在空闲页，§9.6）→ `integrity_check` + `foreign_key_check` + fsync → 原子发布（保留 30 份）。即使回退到 v2 旧程序打开备份，旧程序也会加载并执行该 GLOBAL 暂停锁。
- **库外操作日志 `ops-journal.jsonl`**（置于 `backup_dir`）：覆盖划拨、调整、公司行为、核销、退役、重新启用、停用分账、暂停、恢复，以及**全部策略与分账配置变更**（§9），并分别记录两类版本事件：`publish{sid, rev}`（每次 `effective_rev` 变化）与 `ready{sid, rev, run_id 或 session_id}`（每次 `restorable_rev` 推进）。`unmanaged_sdk` 发布即就绪，同一事务内记录两条。配置变更记录完整的非敏感内容与产生的版本号；口令签发只记录 `{sid, 口令版本}`。每笔操作带统一 `request_id`（同 UoW 写 `alloc_requests`）：UoW 前先写 `phase:"intent"` 并 fsync，提交后补写 `committed`，回滚补写 `aborted`。正常启动自动按 DB 补记未结 `intent`；**带恢复锁启动时不自动补记**，留给人工核对。意图写失败时人工操作直接拒绝。**系统自动产生的事件是例外**，包括熔断暂停、自动恢复与 `switch_wait` 完成时的 `publish`、以及 `ready`。例如熔断在柜台回报所在的 UoW 内才判定（`core/reconciler.py:471-474`），无法在 UoW 之前写意图。这类事件在业务事务中写 `alloc_requests` 与 `audit_log`，提交后经 `after_commit_io` 直接补写 `committed`，写失败只发 CRITICAL，下次正常启动按 `audit_log` 补记，绝不因日志失败回滚业务事实。
- **恢复批次与持久进度**：带恢复锁首次启动时，以 `meta.restore_pending` 的值为 `batch_id`，在一个事务中写入 `meta.restore_target_global = {batch_id, paused, reason, actor}` 并把待办写入 `restore_items`：操作日志中 DB 缺失的操作（`OP`，按日志顺序）、需要核对的策略（`PARTICIPANT`）、需要重新签发的口令（`CREDENTIAL`）。再次崩溃后从中继续，不重新生成；重做「新建策略」时在同一事务追加该策略的核对与口令待办。
  - **批次一致性**：没有 `restore_target_global` 才初始化；已存在时，其 `batch_id` 与全部未完成待办的 `batch_id` 必须都等于 `restore_pending`，否则保持恢复锁、禁止重做与解锁，并发 CRITICAL `RESTORE_BATCH_MISMATCH`，不得当作「已初始化且无待办」继续。每次重做与解锁前在事务内再次核对。
  - **恢复锁期间不发布新的恢复备份**：EOD 自动备份跳过并告警 `BACKUP_SKIPPED_RESTORE`，解锁后立即补做一次。否则新备份会把恢复锁本身当成原 GLOBAL 状态，并带走旧批次的进度。带锁的 v2 备份由新程序升级时，只保留一份**原样副本**（批次号与锁都不变），不另生成恢复批次。
- **Web 恢复核对清单（6 项全清方可输入 `RESTORE-OK` 解锁）**：
  1. 全账户完成全量对账且分账 5 项自检通过；
  2. 带本网关 tag 但 DB 缺失的委托/成交逐笔确认并 ADJUST；
  3. `ops-journal.jsonl` 中 DB 缺失的操作逐条处理：`committed` 选择 `REDO`（复用原 `request_id`）或 `DISCARD`（写 `DISCARDED` 请求头）；仅 `intent` 结局未定项必须人工核实后再决断。**按日志原顺序处理**，前一项未决时不能处理后一项，从而依次重建版本、成员、限额与已发布版本；配置版本须正好等于 `current_rev + 1`，否则转人工。重做「发布」与「就绪」只恢复各自的版本指针（见下），**不启动任何策略**。口令签发不走 `REDO`，归入第 6 步；
     - **重做带回收的归档与退役**：按备份中的**当前**余额回收，但只处理日志中 `reclaim_owner_version(s)` 授权过的账户。归档时当前 `ACTIVE` 共享账户须是授权集合的子集，否则返回 `409 reclaim_accounts_mismatch`；退役时该账户须仍是 `ACTIVE` owner，否则返回 `409 not_active_owner`；两者都保持该项 `OPEN`。实际回收额与日志记录不同时，在审计中附加 `journaled_reclaimed`，不阻塞。日志没有回收字段的按原规则重做，仍要求零余额；
  4. 未决 cid（`intent_checks`）：恢复锁期间允许启动策略（但禁下单），策略上报 `unresolved` 后运维逐条标 `NOT_SENT`/`ACCOUNTED`，全部标记后策略每 5s 重试确认即通过；
  5. 逐个核对 `PARTICIPANT`（策略本地状态库可能新于 DB），范围为本批次中未归档且曾经就绪或在操作日志中发布过的策略：
     - `managed`、`external_host`：`status.json` 的 `restored=true` 即通过；状态库中没有宿主恢复元数据（状态目录丢失）时为 `false`，由运维核对后填写依据并确认；
     - 从未运行或已归档：标为 `NA`；
     - `unmanaged_sdk`：没有宿主恢复元数据，由运维确认其已重新对账；
     - 离线或暂不启动的策略：标为 `DEFERRED`，解锁事务同时写入该策略的 `STRATEGY` 暂停（`RESTORE_DEFERRED`），以后首次启动并核对后再由运维恢复；
  6. 核对暂停开关状态，以及各策略的配置版本：旧备份中的参数、限额可能不是最新，缺失的变更已列在第 3 步。每个外部策略须重新签发口令（可在第 4、5 步之前进行，否则无法连接），或标为 `DEFERRED`、归档。
- **【R7.2+R3 签核定稿 ①】恢复期间重做 GLOBAL 暂停/恢复时的最终态规则**：
  - 恢复锁生效期间，数据库实际 `risk_switches(GLOBAL,'*')` **始终维持暂停**，普通 `service.resume(GLOBAL)` 返回 `409 restore_pending`；
  - 若运维在第 3 步对操作日志中的 GLOBAL `pause`/`resume` 选择了 `REDO`，**只更新「解锁后的目标 GLOBAL 状态」**（初值取自 `meta.restore_prev_global`，每笔重做的 GLOBAL 开关按序覆盖该目标状态），不提前解除恢复锁；
  - 最终执行 `POST /api/v1/restore/release`（输入 `RESTORE-OK`）解锁时，**必须将重做后的最终目标 GLOBAL 状态写入 `risk_switches(GLOBAL,'*')`**（而非机械还原备份时的 `restore_prev_global`），避免刚重做的 GLOBAL 暂停在解锁瞬间被静默撤销！
  - **持久化**：目标状态存于 `meta.restore_target_global`，与该笔重做的业务写入、`alloc_requests`、`restore_items` 状态在**同一事务**提交，因此重做后再次崩溃不会丢失目标或重复执行；解锁时写入目标、删除各恢复键也在同一事务。
  - **发布与就绪是两类证据**：重做 `publish` 只写 `effective_rev`，重做 `ready` 才写 `restorable_rev`，且要求其版本等于当时的 `effective_rev`。没有 `ready` 记录就**不提升** `restorable_rev`。例如 rev7 已就绪、rev8 已发布：就绪前失败应恢复为 `(effective, restorable) = (8, 7)`，成功接管应恢复为 `(8, 8)`。
  - 恢复锁期间禁止自动恢复；手动启动仅用于第 4、5 步核对，不能下单。
- **回退 v2**：须停机并确认无未终态单，用升级前备份启动旧程序后人工核平，再离线执行 `tools/restore_admin.py release-v2`（需确认词）解锁。

### 5.4 站外告警、每日自检与主机护栏（`core/notify.py`）

- **Webhook 推送**：经 `AlertSink.add_hook` 注册（内容已脱敏），守护线程 + 256 有界队列 + stdlib `urllib`，支持 `wecom`/`dingtalk`/`feishu`/`generic`，URL 纳入脱敏集合，同告警码 5 分钟合并（分账告警按告警码、账户、标的分别合并），丢弃/失败计数入 `health`。
- **每日 09:00 自检**：交易日 09:00 自动推送系统摘要（Agent、账户、分账就绪、策略、冻结、未决撤单、最近备份时间）；未收到须立即人工排查。
- **磁盘与休眠**：60s 巡检 DB 与日志卷剩余空间，`< 1 GiB` 发 CRITICAL `LOW_DISK_SPACE`；Windows 主线程运行期调用 `SetThreadExecutionState(ES_CONTINUOUS|ES_SYSTEM_REQUIRED)` 防系统自动休眠（电源计划仍须按手册关闭睡眠与自动重启）。

---

## 6. 薄策略契约、`mode: paper` 与北向 RPC 增量

### 6.1 策略接口（`src/qgw_strategy/api.py`）

- **价格与金额统一用元（`float`）**：行情、K 线、合约、委托、持仓与资产中的所有价格与金额均为以元为单位的 `float`（时间戳仍为微秒 `*_us`、数量为股、费率/偏离为基点 `*_bp`）。100 亿元以内的同一价格在各视图中具有完全相同的浮点值，可以直接比较；策略层不暴露内部整数单位。DTO 包含 `OrderRef(account, cid, order_uid)`、`OrderView`、`PositionView`、`AssetView`、`QuoteView`、`Bar`、`InstrumentView`（涨跌停、最小价位、停牌标记；网关未提供或给出非正最小价位时 `price_tick` 为 `None`，策略须显式处理缺失；模拟盘与离线 broker 同样不补缺省值，测试须用 `set_instrument` 显式配置）。
- **`BrokerAdapter`**：`live`、`place(account, symbol, side, qty, *, price, cid=None)`、`cancel(ref: OrderRef)`、`open_orders()`（内部分页全量）、`positions(account)`、`asset(account)`、`bars(symbol, period, count, *, dividend_type="none")` / `bars_batch(…)`（批量 ≤50 标的，减少 `heavy_concurrency=2` 争用）、`instrument(symbol, *, fresh=False)`（`fresh=True` 不接受任何缓存）、`account_ready(account)`、`subscribe(symbols)`、`unsubscribe(symbols)`。
  - `place()` 的 `price` 必须按关键字传入（单位元），拒绝 NaN、无穷大、非正数、换算后归零的极小正数以及超过 4 位小数的价格（允许不超过 `1e-7` 元的浮点运算噪声），不静默改价；价格非法时抛出 `OrderRejected("E_INVALID_PARAM", …)`，既不写意图记录也不发送请求。
  - 下单与撤单的异常：`NotLive`、`RiskPausedError`、`OrderRejected`、`OrderOutcomeUnknown`、`OrderNotSent`。带错误码的异常**必须按 `exc.code` 判断处理**；网关与券商返回的 `exc.msg` 原样透传供人工排查，不保证文本格式与数值单位。
  - 容易混淆的三种异常：

    | 异常 | 含义 | 策略应做 |
    |---|---|---|
    | `OrderNotSent` | 下单前写本地意图失败，请求没有发出 | 可以回滚自己的意图；只有这一种可以 |
    | `OrderOutcomeUnknown` | 下单或撤单超时、连接中断，结果不明 | 不得换编号重发，按编号查询确认 |
    | `QueryFailed`（带 `code`） | 查询失败 | 不得当作空结果；查询成功但没有数据时返回空，不抛异常 |

- **供实盘策略核对用的只读方法**（在 `BrokerAdapter` 中非抽象，自定义 broker 未实现时抛 `NotImplementedError`）：

  | 方法 | 返回 |
  |---|---|
  | `query_open_orders(account)` | 本策略在该账户的全部未完成委托，带水位 |
  | `query_orders_by_cids(account, cids)` | 按编号查询，含终态委托，带水位；不存在的编号不出现。编号须为 1～100 个，否则抛 `ValueError` 且不发请求 |
  | `has_order_history(account)` | 本策略在该账户是否有过任何委托（含终态） |
  | `account_snapshot(account)` | 同一时点的资产、持仓、未核销、冻结、交易日、就绪、水位与版本；实盘取自分账快照，只适用于已启用分账的账户 |
  | `corporate_actions(symbol, *, start_day, end_day)` | 区间内的除权事件（每股现金、送股、转增、配股比例与配股价）；不含除权系数 |
  | `trading_dates(start_day, end_day)`、`trading_day()` | 升序交易日；当前交易日 |
  | `session_generation()`、`request_resync()` | 见下文「会话代次与重同步」 |

- **水位**：本策略在该账户的委托事件序号，委托查询与账户快照同源。几次读取的水位相同，说明期间没有委托事件，可以当作同一时点使用；不同则应整轮丢弃重读。不经成交的持仓变更（如公司行为登记）不改变水位，只改变账户快照的 `version`。`OrderQueryResult.watermark` 为 `None` 表示 broker 不提供水位。
- **会话代次与重同步**：`session_generation()` 返回数据代次 `seq_epoch`、接管标识与轮次，只能比较是否相等，不能比较大小（网关重启后轮次从 1 重新计）。`request_resync()` 立即返回，由宿主重新执行接管核对；完成前下单抛 `NotLive`，完成后接管标识或轮次改变、数据代次不变，并对每个账户回调一次 `on_resync(reason="requested")`。期间的委托回报可能被丢弃，策略应在该回调里重读委托与持仓。携带旧接管代次的下单会被网关拒绝。
- **K 线时间**：`Bar.ts_us` 是该根 K 线的结束时刻；日线及更长周期取当日 15:00。时间索引无法识别时为 0，分钟线只给出日期时也为 0。
- **行情的两种时间**：`exch_ts_us` 是交易所时间，行情源未提供时为 `None`；`recv_ts_us` 是接收时间。`ts_us` 含义不变：有交易所时间取交易所时间，否则取接收时间，不能用来判断行情属于哪一天。`pre_close` 为昨收，缺失时为 `None`。
- **`round_price(price, tick, direction)`**：从 `qgw_strategy.api` 导出，`direction` 必填 `"down"` 或 `"up"`，用于把计算价精确对齐到最小价位（常见做法为买入向下、卖出向上）；价格、最小价位、方向非法或对齐后为 0 / 超出范围时抛 `ValueError`：

  ```python
  from qgw_strategy.api import round_price

  buy_px = round_price(1.3 / 1.025, 0.001, "down")   # 1.268
  sell_px = round_price(1.3 * 1.025, 0.001, "up")    # 1.333
  ```

- **浮点比较注意事项**：来自行情、委托、持仓等边界的同一价格可直接比较；经过算术计算得到的浮点值不要直接用 `==`，也不要用固定容差判断两个计算值的大小（多次累加后，微小的真实差会被固定容差误判为相等）。需要精确比较时，可用 `Fraction(repr(float(price)))` 做有理数运算（参照 `strategies/_common/ticks.py` 的 `exact`），或确认容差严格小于业务可能出现的最小真实差。
- **`Context`**：`strategy_id`、`accounts`、`params`、`broker`、`state`、`log`、`now_us()`、`is_trading_day() -> bool | None`、`market_phase() -> MarketPhase`、`call_every(seconds, name, *, jitter_s=0)`（默认仅交易日触发，可显式声明非交易日运行）。
- **`Strategy`**：`Params`、`on_start`、`on_quote`（可选）、`on_timer`（可选；K 线策略用 `on_timer + broker.bars()`）、`on_order`、`on_resync`、`on_stop`。
- **Params 语义类型**：`Symbol`（大写 `600519.SH` / `000001.SZ`）、`SymbolList`（非空、不重复、最多 500 个，可用 `max_length` 收紧）、`BarPeriod`（`1m/5m/15m/30m/60m/1d/1w/1mon`；`15m/30m/60m` 由本地 `1m/5m` 数据合成，需先有相应数据）。策略也可以直接使用自己的 `Literal` 或枚举，无需修改网关。
- **`param_meta(...)`**：为字段附加标题、约束与表单提示，写入 Schema 的 `x-qgw-widget/group/options/unit/placeholder`。可用的 `widget`：`symbol`、`symbol-list`、`period`、`segmented`（分段按钮）、`select`、`account`，其他值按普通输入框显示；`group` 为 `primary` 的字段显示在弹窗最上方，`advanced` 的默认折叠。提示只影响显示，取值范围以类型为准，例如：

  ```python
  period: Annotated[
      Literal["15m", "30m"],
      param_meta(title="K 线周期", group="primary", widget="period"),
  ] = "15m"
  ```

- **`two_sided_orders`**：策略类属性，默认 `False`；同一标的会同时挂买单和卖单的策略（如网格）应设为 `True`。新启用分账的账户默认 `self_trade=reject_crossable`，允许这类策略双向挂单；设为 `reject_any` 的账户会拒绝其反向委托，新建策略时界面会提示，并可在「分账设置」中修改。
- **更换标的**：状态目录按策略 ID 保存，更换标的后旧状态仍在。策略应在状态中保存标的代码，启动时发现不一致就报错退出。
- **`mode: paper` 与 `FakeBroker`**：`paper` 使用独立只读 sid（`can_trade: false`，与实盘 sid 并存）连接真实 Gateway，消费实时行情与有效日历，走完整托管/日志/Web 链路，但交易委托路由至进程内 `PaperBroker`（按 `bid1`/`ask1` 撮合、遵守 T+1 与费用，涨停无卖盘不成交，对外接口为元、内部仍用整数记账）；`FakeBroker` 用于无 QMT 的确定性离线单测。
  - **两者共同的委托规则**：在途买单占用资金（含费用），在途卖单占用可卖数量，不足时拒绝；撤单成功产生一次 `CANCELLED` 回报（含已成交数量），对终态委托撤单不再产生回报。
  - **模拟盘换日**：未完成委托当日有效。交易日切换时，旧委托置为 `EXPIRED` 并回报，清除上一日行情，持仓变为可卖，然后才接受新行情。回报与其他回调经同一队列派发，不会与正在执行的回调并发。
  - **模拟盘与实盘的偏差**：触价即全部成交，不模拟排队与部分成交，结果偏乐观；不按公司行为调整持仓；账本只在内存中，进程重启后清空，因此每次启动的数据代次都不同。
  - **`FakeBroker` 注入**：数据用 `set_*` 与 `push_quote`，部分成交用 `fill_order(uid, qty=…)`，换日用 `start_trading_day`，重同步用 `complete_resync`；故障用 `fail_next_place` / `fail_next_cancel` / `fail_next_query`、`before_next_query`（在两次读取之间插入动作）、`late_fill`、`revive_order` 与 `inject_error`（风控暂停类错误码）。`asset()` 报告的冻结资金沿用旧口径，不含费用。
- **适配层兼容性例外**（其余行为与此前相同）：
  1. 模拟盘委托在交易日切换时过期，上一日行情不再用于撮合；
  2. 撤单超时或结果不明改抛 `OrderOutcomeUnknown`（原为 `OrderRejected` 或 `NotLive`）；
  3. 下单前写本地意图失败改抛 `OrderNotSent`（原为 `StateDbError`，现为其 `__cause__`）；
  4. 模拟盘与离线 broker 不再为缺失的最小价位补 `0.01`；
  5. 离线 broker 在途占用不足时拒绝委托；
  6. 实盘既有查询方法（`open_orders`、`positions`、`asset`、`bars`、`bars_batch`、`instrument`）失败时改抛 `QueryFailed`（原为 SDK 的 `GatewayError`）；
  7. 模拟盘与离线 broker 的撤单会触发 `on_order` 回报（原先没有）。
- **从旧整数接口升级（对照表）**：

  | 位置 | 旧名称 | 新名称（元） |
  |---|---|---|
  | `QuoteView` | `last_price_e4` / `bid1_e4` / `ask1_e4` / `amount_e4` | `last_price` / `bid1` / `ask1` / `amount` |
  | `Bar` | `open_e4` / `high_e4` / `low_e4` / `close_e4` / `amount_e4` | `open` / `high` / `low` / `close` / `amount` |
  | `InstrumentView` | `price_tick_e4` / `up_limit_e4` / `down_limit_e4` / `pre_close_e4` | `price_tick`（可 `None`） / `up_limit` / `down_limit` / `pre_close` |
  | `OrderView` | `price_e4` / `filled_amount_e4` | `price` / `filled_amount` |
  | `PositionView` | `cost_e4` / `cost_price_e4` | `cost` / `cost_price` |
  | `AssetView` | `cash_e4` / `reserved_cash_e4` / `free_cash_e4` | `cash` / `reserved_cash` / `free_cash` |
  | `BrokerAdapter.place` | 位置参数 `price_e4` | 仅关键字参数 `*, price: float` |
  | `FakeBroker` / `PaperBroker` | `initial_cash_e4` / `cost_e4` / `fill_price_e4` | `initial_cash` / `cost` / `fill_price` |

### 6.2 SDK 公有化与北向 RPC（一次定型，方法数 29 → 32）

- **SDK 公有属性**：`GatewayClient.session_info -> SessionInfo | None`（G1，取代私有属性 `_gen`/`_book` 访问）；`GatewayClient.last_end -> EndInfo | None`（G1b，供快失败判定）；`GatewayClient(accounts=None)` 协商账户模式（§9.7），现有显式账户用法不变。
- **新增 3 个北向 RPC**（不改动 `HelloAck` 与握手转录）：
  1. `get_session_policy`（`any`，可选参数 `with_config: bool = false`，为 true 时附带**本策略自己**已发布的 `config_rev` 与配置，只读，使用 §9.6 的非敏感投影）：返回断线策略、接管策略、托管标记、`session_guard`、各账户 `{mode: shared|none（`exclusive` 已弃用，不再返回）, self_trade, daily_actions_limited, alloc_state?}` 与 Gateway 有效日历 `{trading_day, is_trading_day, order_windows, no_cancel_windows, ts_us}`；
  2. `get_allocation`（`read`，`account_id, owner?`）：纯 DB/内存读取共享账户分账视图（详规见 `doc/shared-account-allocation.md` §8）；
  3. `confirm_takeover`（`trade`，归入 SDK 5s `trade` 超时类，有副作用不报 `E_PAYLOAD_TOO_LARGE`）：携带 `session_id`、`takeover_id`、`run_id?`、`basis`、`adopt_uids`（≤2000）、`unresolved`（≤100）、`unresolved_total`，返回 `{accepted, reason?, missing_uids(≤100), missing_count, intents(≤100)}`。
- **现有 RPC 零破坏兼容扩展**（旧请求不带新参数时响应与现状逐字节一致）：
  - `place_order`：可选参数 `takeover_id`；
  - `query_orders`：可选参数 `after_uid`（传 0 即按 uid 升序）、`client_order_ids`（≤100），三者与非零 `offset` 互斥；仅当带这两个参数之一时结果附加 `as_of: {acc: {owner_seq, ts_us}}`；
  - `get_asset` / `get_positions`：可选参数 `with_req_start: bool = false`，为 true 时返回前置采样 `req_start_us`。

### 6.3 等比网格策略（`strategies/grid.py`）

入口 `strategies.grid:GridStrategy`，单账户单标的。每格买卖同样的金额，低买高卖；除权后自动缩放继续运行，不停机。委托安全（`strategies/_common/desk.py`）与除权处理（`strategies/_common/exright.py`）是公共模块，其他策略可以直接使用。

**上线前提**：账户须已启用分账，且 `self_trade` 设为 `reject_crossable`。策略会同时挂买单和卖单，`reject_any` 会拒绝反向委托，策略此时写错误日志并至少退避 10 分钟。先用 `observe` 查看各档价格与数量，再用 `paper` 试运行。

#### 参数

“研究源默认”是回测所用 `EqualRatioGrid` 的默认值，仅供对照；两列不同时以“本策略默认”为准。

| 参数 | 研究源默认 | 本策略默认 | 说明 |
|---|---|---|---|
| `account` | 无 | 必填 | 网关逻辑账户编号 |
| `symbol` | 无 | 必填 | 标的，如 `510300.SH`；更换标的须新建策略 |
| `capital_yuan` | 无 | 必填 | 网格本金（元）。每格金额与仓位上限按它计算，不随账户权益变化 |
| `base_mode` | 无 | 必填 | `adopt`：把现有持仓当作初始库存，不发底仓买单；`buy`：先补买到底仓比例 |
| `keep_pct` | 无 | 空 | 保底仓位（%）。`adopt` 必须填写，可以填 0；`buy` 不填按 0 |
| `grid_bp` | 250 | 300 | 格距（基点），300 表示 3% |
| `rung_pct` | 5 | 5 | 每格金额占本金（%） |
| `base_pct` | 50 | 20 | 底仓占本金（%），仅 `buy` 使用。常用 20～35：越高越能跟上上涨，回撤也越大 |
| `max_pos_pct` | 100 | 75 | 总持仓市值占本金的上限（%），只限制买入 |
| `max_rungs` | 25 | 25 | 锚价上下各最多多少格 |
| `anchor_price` | 无 | 0 | 锚价（元），0 取建网时的现价 |
| `post_band_bp` | 无 | 200 | 格线距现价不超过多少基点才挂单；0 表示越线后才下单，且同时最多一笔委托 |
| `cooldown_s` | 无 | 60 | 有成交的委托结束后，同方向隔多少秒再下单 |
| `max_rungs_per_day` | 无 | 4 | 每侧每日最多移动多少格 |
| `reset_seq` | 无 | 0 | 重建序号，用法见下文 |
| `price_tick` | 无 | 0 | 最小价位（元）。合约信息缺失时使用；两者都有且不同时以合约为准 |
| `reconcile_s` | 无 | 5 | 核对间隔（秒） |
| `merge_ack_day` | 无 | 空 | 缩股确认：除权日 `YYYYMMDD` |
| `merge_ack_qty` | 无 | 空 | 缩股确认：本策略应得股数；0 是合法值，与不填不同 |

字段取值非法在读取配置时报错；参数组合非法（如 `adopt` 未填保底、最高一档不足一手、格距不够付往返费用）在启动时报错，不撤单也不下单；锚价取现价时，与锚价有关的检查在建网时进行。

#### 运行规则

- **档位坐标**：锚价为 0 格，下一格为 -1。坐标只由网格委托的成交推出，部分成交按比例移动，不从持仓反推。同样的持仓可以对应不同档位，因为低买高卖的数量不同，差额会留在持仓里。
- **底仓可以卖**：初始库存会随价格上涨逐格卖出，只有保底部分不卖。保底股数每次按 `keep_pct × 本金 ÷ 当前锚价` 现算，拆分后自动加倍。
- **买入上限有两层**：下行格数限制净投入，默认参数下为 11 格；总持仓市值（含除权后尚未入账的股份）不得超过 `max_pos_pct`。超限只停止买入，不会卖出。
- **挂单**：每侧最多一笔，价格靠近格线才挂出，挂出后当日不因价格远离而撤。价格已越过格线时按对手价成交，不会差于格线价。
- **买入底仓**（`buy`）：以卖一价限价买入差额，补足前不挂网格单；价格涨到锚价上一格时停止补买，按已有数量开始。

#### 等待与停机

等待会自动恢复，不需要人工处理。当前原因见日志，也可用 `qgw-strategy state` 查看状态键 `grid` 的 `waiting`。

| 等待原因 | 含义与处理 |
|---|---|
| `price tick is unknown…` | 合约没有最小价位；等待合约给出，或填写 `price_tick` |
| `no quote with today's exchange time yet`、`no daily bar…`、`previous close…` | 当日除权核对的数据不全；每 60 秒重试，长时间不恢复须检查行情源与日线 |
| `share merge on…` | 缩股等待账本，见下文 |
| `outcome unknown…` | 有委托结果不明；30 秒后自动请求重新接管核对，证明委托不会再到达后继续 |
| `unproven orders…` | 有未核销委托；当日核销后，账实相符才继续，到下一交易日仍未核销则停机。人工核销为已成交时，若账实存在差额会停机 `order_integrity`，须核实后重建 |
| `orders and account not verified…` | 委托与账本的读取失败或前后不一致；期间撤掉挂单并重试 |

停机会撤掉挂单，进程保持运行但不再下单，重启不会解除。除权、数据缺失和账本滞后都不会造成停机。

| 停机原因 | 含义 |
|---|---|
| `state_missing` | 本地状态为空，但网关里有本策略的历史委托；先确认状态目录是否配错或被清空 |
| `idempotency_conflict` | 委托编号已被另一笔委托使用 |
| `order_integrity` | 委托前后矛盾：见过的委托消失、成交减少或超量、终态复活，或未核销解除后账实仍有差额 |
| `invariant` | 将要提交的委托本身有错，如买价不低于自己的卖价 |
| `unproven_order` | 未核销委托隔日仍未结清 |

- **`reset_seq` 的用法**：改变网格形状的参数（本金、格距、每格比例、格数、底仓方式与比例、仓位上限、锚价），或查明停机原因后要恢复时，把 `reset_seq` 加一并重启。策略会撤掉旧挂单，按当前持仓重新建网，坐标归零。想保留原来的格线，须同时把 `anchor_price` 填成原锚价。只改参数而不加一会在启动时报错；其余参数可以直接改。
- **未决期间不要划转**：存在结果不明或未核销的委托时，不要对该标的做划转、公司行为登记或其他账本调整。策略要靠账实相符来判断委托是否成交，此时改账本会使它一直等待，或停机 `order_integrity`；遇到这种情况，把账本改回，或核实后重建。
- **网关数据被恢复后**：宿主会先要求在恢复页面裁定找不到的委托，之后策略仍会停机，须人工核对后重建。
- **模拟盘重启**：模拟账本只在内存中，重启后持仓归零而坐标仍在；要重新开始，把 `reset_seq` 加一。

#### 除权

每个交易日首次下单前核对昨收。行情快照与合约信息的昨收须一致，且快照的交易所时间属于当天。

- **分红、送转、拆分、配股**：锚价按比例下调，坐标与每格金额不变，当日照常交易。账本尚未登记新股份时，卖出受旧的可卖数量限制，买入上限会计入应得股份；公司行为记录缺失或与价格对不上时只停止买入，每个交易日重查。
- **缩股（合并）**：撤掉挂单，等待账本。必须按以下顺序操作：
  1. **先调整分账账本**，使本策略的持仓等于应得股数；
  2. **再填写参数** `merge_ack_day`（除权日）与 `merge_ack_qty`，然后重启。

  `merge_ack_qty` 是**本策略**按正式公告应得的整数股数，不是账户合计；全部折为现金时填 0。只有账本持仓与它完全相等、可卖数量不超过总持仓且标的没有冻结时才恢复，锚价同时按比例上调。不要在账本调整之前填写：若填成缩股前的股数，策略会把旧持仓当成已核平而直接恢复。
- **小比例缩股**：合并比例带来的涨幅不超过涨停幅度时，策略无法与数据错误区分，会一直等待；确认公告后用同样两个参数处理。

---

## 7. Web 统一控制与有界日志查看

### 7.1 策略日志采集与有界读取（`qgw_strategy.logsink` + `core/strategy_logs.py` + `core/log_reader.py`）

- **不走 `qgw-nb/1`**：策略进程直接写本机共享日志目录 `<log_dir>/<sid>/`，连接前崩溃（退出 2/3/4）与导入异常均可完整捕获，交易热路径零侵入。
- **写入端**：
  - `app-<seg:08d>.jsonl`：启动从 `max_seg + 1` 开新段（永不覆盖历史段），单段 10MiB、最多保留 10 段（≤100MiB），切段删除失败留待下次重试；单行 ≤16KiB，一次 `write()` 写完并以 `\n` 结尾；`QueueHandler(10k)` + `QueueListener` 写盘，满队丢弃每 5s 写 `ev:"log_dropped"`，写盘失败只计入 `status.json.log_errors`，不影响交易。
  - `stderr-<seq:08d>.log`：每次运行独占一文件，不轮转不改名，保留 10 个，托管模式单次上限 `stderr_run_max_mb`；建议与 DB 分卷（同卷启动发 WARNING）。
  - `status.json`：`{host, run_id, pid, started_us, hb_us, state, exit_code?, exit_reason?, log_errors, version, config_rev, restored?}`，必须用 `os.open(tmp, O_WRONLY|O_CREAT|O_EXCL, 0o640)`（**禁止 `tempfile`/`mkstemp` 默认 `0o600`**）→ fsync → `os.replace`（Windows 复用 `WinError 5/32` 约 1s 有界重试）；运行期每 10s 更新 `hb_us`。
- **读取端（Gateway 经门面）**：
  - **路径安全**：`sid` 须满足 `STRATEGY_ID_RE` 且存在于 `strategy_configs`（含已归档）；文件名严格白名单 `^app-\d{8}\.jsonl$`、`^stderr-\d{8}\.log$`、`status.json`；`cursor` 严格 `^\d{1,8}:\d{1,12}$`。POSIX 用 `dir_fd` 逐级 `O_RDONLY|O_DIRECTORY|O_NOFOLLOW` 到文件 `O_NOFOLLOW|O_NONBLOCK` + `S_ISREG`（消目录 TOCTOU 与 FIFO 阻塞）；Windows 逐级 `os.lstat` 检查 `FILE_ATTRIBUTE_REPARSE_POINT == 0` + `realpath` 包含 + `S_ISREG`。每次读完即关句柄。
  - **读取与二次脱敏**：专用 `ThreadPoolExecutor(max_workers=2)`，单次读 ≤256KiB 且 ≤500 行，单响应 ≤1MiB；前向只消费完整 `\n` 行，反向（含 level 过滤）单请求最多扫 256KiB；SSE 全局最多 8 条 / 单 sid 最多 2 条（超限 `429 E_BUSY`），每秒轮询，落后超 256KiB 跳尾发 `gap`；`WebHandle.stop()` 前调用 `strategy_logs_begin_shutdown()` 广播 `event: end{server_stop}`，`try/finally` 释放槽位，`GatewayApp.stop()` 关线程池。返回前用进程级 `SecretRedactor` 二次脱敏，其秘钥集合随每次运行的临时口令动态增加（`redaction.py:56-70` 目前在构造时固定，需增加线程安全的追加方法）。
  - **状态判定（全程禁止调用 `os.kill`）**：①活跃北向会话 → `running/connected`；②`status.json.state=="exited"` → `exited(code, reason)`；③`now - hb_us ≤ 35s` → `running/not-connected`，否则 `stale`；跨主机按 `host`/非回环标 `remote-mounted` 或 `remote-unavailable`；无读权限时 `/status` 仍返 `200` 带 `logs_status:"permission_denied"`，`/logs` 返 `403`。

### 7.2 Web 控制接口与防护（`web/api_strategies.py`、`web/api_strategy_logs.py`、`web/api_restore.py`）

- **页面结构**（`web/src/pages/strategies/`）：
  - `/strategies` 是策略列表，放跨策略的操作：新建、全部停止、停机状态、恢复上次运行。每行显示今日收益、累计收益（或所选统计区间的收益）和最大回撤，金额下面是收益率，最大回撤下面是年化收益率（不足 120 天的没有）；按钮只有启停和「详情」，列表页不连接日志。列表默认只显示使用中的策略，可切换到已归档或全部，并按名称、ID、策略入口、运行状态、模式、托管方式和账户筛选。筛选只在前端进行，不影响全部停止、停机状态和恢复上次运行，它们始终针对全部策略；有异常策略未显示时，页面会提醒。筛选在进入详情再返回时保留，新建策略或刷新页面后恢复默认。列表上方的「组合业绩」按运行中、使用中、当前筛选或全部策略汇总收益、回撤和本金，默认看运行中；统计区间在这里切换，同时作用于列表。「当前筛选」只在有筛选条件或查看已归档时出现，最多 200 个策略。未运行但账本里仍有资金的策略在面板底部提醒，点「查看」即可筛出。业绩由独立的 10s 轮询（`/strategies/performance`）取得，变慢或出错不影响 4s 的状态轮询；失败时保留旧值并标明数据停在几点。
  - `/strategies/~portfolio?group=running|active|all` 或 `?sids=a,b` 是组合的历史收益，从「组合业绩」的「历史收益」进入，与策略详情的收益标签共用同一套回看。组合按当前名单回看；`sids` 是固定名单，不随列表筛选变化，其中有策略已删除时可以去掉后继续查看。
  - `/strategies/{sid}?tab=<id>` 是单个策略的详情页，标签有概览 `overview`（依次为收益，与列表共用同一份数据；核心参数，即标的、`primary` 参数和周期，取生效版本；各授权账户的资金与持仓，取自共享分账账本，每 10s 刷新；运行状态）、收益 `pnl`（历史回看：按日、月、年看收益、收益率、净值和回撤，点月份或年份可下钻；下面是逐笔的本金进出。周期、时间范围、口径、账户都在网址里，每分钟刷新；点列表中的收益金额可直达）、委托与成交 `orders`（活跃挂单每 4s 刷新；委托与成交可按交易日和账户查看，看今天时每 10s 刷新）、日志 `logs`、配置与版本 `config`、限额与凭证 `limits`。启动、停止、重启固定在顶部，任何标签下都可操作。日志只在「日志」标签打开时连接，离开即断开；上翻回看会暂停跟随。可选日期查看某一天，选历史日期时不跟随，切回「全部日期」或今天后恢复。
  - 新增标签：在 `detail/` 下新建组件，并在 `detail/tabs.ts` 追加一项。`sid` 可以取任意合法名称，因此不要增加 `/strategies/new` 这类固定子路径；确实需要时以 `~` 开头（如 `~portfolio`），策略 ID 不允许这个字符。
- **路由清单**（策略配置的增删改查见 §9.9）：
  - `GET /api/v1/strategies`、`GET /api/v1/strategies/{sid}/status`
  - `GET /api/v1/strategies/{sid}/preflight?rev=<版本>`：只读的启动前检查，省略 `rev` 时检查「启动」会使用的版本，返回 `{sid, rev, ok, blockers[], warnings[]}`
  - `GET /api/v1/strategies/pnl`、`GET /api/v1/strategies/{sid}/pnl/daily?from=&to=&account_id=`：策略收益（口径见 `doc/shared-account-allocation.md` §11）
  - `GET /api/v1/strategies/performance?window=&sids=`、`GET /api/v1/strategies/performance/history?sid=|group=|sids=&period=&from=&to=&page_to=&basis=&account_id=`：策略与组合的收益率、回撤，以及按日、月、年回看。口径、参数与错误见 `doc/shared-account-allocation.md` §11.1–§11.2；跨页取数必须按其中的四元组校验
  - `GET /api/v1/strategies/{sid}/orders?trading_day=&active_only=&account_id=&limit=&offset=`、`GET /api/v1/strategies/{sid}/trades?trading_day=&account_id=&limit=&offset=`：只读，最新的在前，返回 `{sid, trading_day, items[], limit, offset, has_more}`。`trading_day` 省略时为今日；但 `active_only=true` 且省略日期时不限日期，以免漏掉以前未了结的挂单。`limit` 默认 200，最大 500，越界返回 `422`
  - `POST /api/v1/strategies/{sid}/start|stop|restart|pause|resume`。没有单独的撤单接口：页面的「暂停并全部撤单」调用 `pause` 并带 `cancel_open=true`，会同时暂停该策略的全部新委托
  - `POST /api/v1/strategies/restore-last-run`、`POST /api/v1/strategies/stop-all`
  - `GET /api/v1/cancel-jobs`
  - `GET /api/v1/restore`、`POST /api/v1/restore/intents/{sid}/{cid}`、`POST /api/v1/restore/ops/{op_id}`、`POST /api/v1/restore/release`
  - `GET /api/v1/strategies/{sid}/logs?stream=&cursor=&direction=&limit=&level=&day=`：`day` 为 `YYYYMMDD`（北京时间），翻页不跨天，格式不对返回 `422`；响应的 `available_days` 按日期降序。文件名中的 8 位数字是序号不是日期，因此 `app` 按每行的 `ts_us` 归日（段内二分查找，不全文扫描）；`stderr` 没有时间戳，整个文件按最后写入日归类
  - `GET /api/v1/strategies/{sid}/logs/stream`（SSE：`log`/`seg`/`gap`/`end`）
- **纵深防护（公共模块 `web/guards.py`）**：Bearer 鉴权（`sessionStorage` 发送，无 cookie）；全部写请求（`POST`/`PUT`）校验 `Origin == Host`（`403`）与 `Content-Type: application/json`（`415`）+ `Cache-Control: no-store`；`stop`/`restart`/`pause` 要求 `confirm_sid == sid`（`422`），`stop-all` 要求 `STOP-ALL`，恢复解锁要求 `RESTORE-OK`；`(sid, action, request_id)` 10 分钟 LRU 幂等；`stop`/`restart` 校验 `(expected_rev, expected_run_id)`（过期 `409 E_CONFLICT{stale_rev}`）；动作锁冲突 `409 E_CONFLICT{action_in_progress}`（`stop` 可打断 `restart`/`restart_wait`）；限流 6 次/分/sid、30 次/分全局（`429 E_BUSY`）；全量写 `audit_log`；`POST /start` 响应返回 `risk_paused: bool` 提醒风控暂停仍生效；Workbench `order_loop` 拒绝已启用共享分账的账户（`403 E_FORBIDDEN`）。

---

## 8. 目录结构、边界契约与退出条件

```mermaid
flowchart TB
  subgraph USER["仓库顶层（不进 wheel）"]
    US["strategies/<br/>用户策略代码"]
  end

  subgraph FW["src/qgw_strategy/（策略运行框架）"]
    CLI["cli / __main__"]
    HOST["host / logsink"]
    LIVE["live（GatewayBroker）"]
    TEST["testing<br/>FakeBroker / PaperBroker"]
    STDB["statedb<br/>本地 SQLite 状态库"]
    CFG["config"]
    API["api<br/>Strategy / BrokerAdapter / DTO / round_price"]
    MONEY["_money<br/>内部单位换算与对齐"]
    CLI --> HOST
    CLI --> STDB
    HOST --> LIVE
    HOST --> TEST
    HOST --> STDB
    HOST --> MONEY
    LIVE --> STDB
    LIVE --> CFG
    LIVE --> MONEY
    TEST --> CFG
    TEST --> MONEY
    STDB --> API
    CFG --> API
    API --> MONEY
  end

  subgraph GW["src/qmt_gateway/（网关核心与 SDK）"]
    SDK["qmt_gateway.sdk"]
    WEB["qmt_gateway.web"]
    SVC["qmt_gateway.service"]
    CORE["qmt_gateway.core（含 SPM）"]
    WEB --> SVC
    SVC --> CORE
  end

  US --> API
  US --> TEST
  LIVE --> SDK
  US -.->|"import-linter 禁止导入"| SDK
  US -.->|"strategies-no-internal-money 禁止直导"| MONEY
  CORE -.->|"仅 subprocess 字符串启动，禁止导入"| CLI
  CORE -.->|"gateway-no-strategy 禁止导入"| US
```

```text
src/qgw_strategy/                              # 框架（进 qmt-gateway wheel，依赖仅 stdlib/msgspec/qmt_gateway.sdk）
  api.py  _money.py  statedb.py  testing.py  live.py  host.py  logsink.py  config.py  cli.py  __main__.py
strategies/                                    # 用户策略（仓顶层，不进 wheel；只允许 import qgw_strategy.api / .testing）
  grid.py  _grid/  _common/
src/qmt_gateway/core/                          # strategy_registry.py / strategy_procs.py / childproc.py / winjob.py / takeover.py / cancel_jobs.py / strategy_logs.py / log_reader.py / backup.py / notify.py / calendar.py
src/qmt_gateway/web/                           # guards.py / api_strategies.py / api_strategy_config.py / api_strategy_logs.py / api_allocations.py / api_restore.py
deploy/windows/install_gateway_task.ps1        # Windows 自带 schtasks 安装脚本（零 NSSM）
deploy/linux/qgw-strategy@.service             # 可选外部模式（仅 Linux）
```

- **打包与 `import-linter`（5 条策略侧契约，全仓共 12 条 + SDK 防护）**：
  1. `strategy-runtime-sdk-only`：`qgw_strategy` 禁导 Gateway 核心/服务端/Web 模块与 `fastapi`/`starlette`/`uvicorn`/`pydantic`/`zmq`；
  2. `strategies-api-only`：`strategies` 禁导 `qmt_gateway` 及 `qgw_strategy.{live,host,logsink,cli,config,statedb}`；
  3. `strategies-no-internal-money`：`strategies` 禁止直接导入 `qgw_strategy._money`（开启 `allow_indirect_imports = "True"` 允许经 `api` 间接依赖）；
  4. `qgw-strategy-layers`：`cli > host > live | testing | logsink > statedb > config > api > _money`，且仅 `live` 允许导入 `qmt_gateway.sdk`；
  5. `gateway-no-strategy`：`qmt_gateway` 禁导 `qgw_strategy` 与 `strategies`（保护 INV-13）；
  6. `tools/package_sdk.py` 的 `FORBIDDEN_MODULE_PREFIXES` 加入 `qgw_strategy` 与 `strategies`；策略重依赖仅放 `[project.optional-dependencies] strategy = []`，永不混装 `qmt-gateway` 与 `qmt-gateway-sdk` 于同一 venv。
- **架构退出条件**（触发任一条即评估独立仓或外置执行层）：
  1. 需支持 CREDIT 账户共享、T+0 品种共享或隔夜委托；
  2. 策略依赖冲突需不同 Python 版本或独立发版（先用独立 venv 装完整 `qmt-gateway`，再视需要拆 `qgw-strategy` wheel）；
  3. 多策略重复拉同一外部高频行情或 `heavy_concurrency=2` 不足；
  4. 需 TWAP/追单等拆单算法与跨策略撤单优先级调度；
  5. 策略数量超出每进程/会话运维阈值（如 >20 或受 `max_connections_per_source=16` 约束）；
  6. 跨主机策略成为常态且需 Web 远程起停或集中日志；
  7. 需运行不可信/第三方策略并要求强 OS 用户隔离（切换 Linux 外部模式或独立宿主）。

---

## 9. 策略配置全量入库（R7.4）

> 需求：「策略配置不走 yaml，全部设计成数据库存储的形式」。DDL 见 [doc/shared-account-allocation.md](shared-account-allocation.md) §3，与其他新表同属一次 v3 迁移。

### 9.1 配置归属

| 存储 | 内容 | 修改方式 |
|---|---|---|
| **数据库** | 策略：运行类型、入口、模式、Params、账户与权限、断线与接管、环境变量引用、接入限制；每策略限额；自动恢复开关；共享账户的成员、自成交模式、漂移与快照参数、费率 | Web，无需重启 Gateway（唯一例外：CURVE 公钥，见 §9.5） |
| **YAML** | 主机级：`node_id`、数据库与备份路径、监听端点与 TLS、Agent 与账户映射、日志目录、`strategy_runner`、告警推送、交易时段日历、账户级风控（`risk`，含 `control_groups` 与日报撤阈值） | 改文件并重启 Gateway |

YAML 仍需保留的原因：数据库路径本身无法存进数据库；监听端点、Agent 口令等在打开数据库之前或建立信任之前就要用到。

- 运行时统一经 `core/strategy_registry.py` 的 `StrategyRegistry` 读取不可变快照（§9.5）。现有直接读取 `cfg.strategies` 的位置全部改用它：`northbound/{handshake,policy,hub,fanout,quote_channel}.py`、`redaction.py`。
- `northbound.listeners` 非空时不再要求至少有一个策略（`config.py:990-991`），否则空库无法启动并创建第一个策略。
- **INV-20**：策略与分账配置的唯一来源是数据库，只有 Web 门面可以修改；北向 RPC 与策略进程不能修改任何配置。**唯一例外**是 §9.10 的一次性 YAML 导入。
- **版本 JSON 格式**：顶层含整数 `schema`；UTF-8、键按字节序排序、无多余空白；金额 `*_e4`、时长 `*_ms`/`*_s` 均为整数，浮点数只允许出现在 `params` 内；保存时把全部默认值展开写入，以后调整默认值不影响旧版本。

### 9.2 三种运行类型（`kind`）

`kind` 随版本保存在 `strategy_config_revs`，不由托管开关或平台推断：

| `kind` | 含义 | 必需配置 | 进程由谁启停 |
|---|---|---|---|
| `managed` | 使用 `qgw_strategy` 框架，由 SPM 托管 | `entry`、`mode`、Params、账户等全部字段 | Gateway |
| `external_host` | 使用同一框架，由 Linux systemd 运行（§2.4） | 同上 | systemd |
| `unmanaged_sdk` | 任意使用北向 SDK 的程序，Windows、Linux 或远端均可 | 只有现有 `StrategyConfig` 的字段（`config.py:469-482`，口令除外） | 用户自己 |

- `unmanaged_sdk` **不要求** `entry`、`mode`、Params 或接管确认，允许 `can_trade=true` 且 `cancel_on_disconnect=false`、`duplicate_session=replace`，行为与 v2 完全一致。
- 它可以显式打开 `takeover_required`，前提是用户程序已升级并会调用 `confirm_takeover`。只有同时满足 `takeover_required=true`、`cancel_on_disconnect=true`、`duplicate_session=reject` 才能发布对共享账户的交易授权。
- `live` 强制项（`can_trade`、`cancel_on_disconnect`、`takeover_required`、`duplicate_session=reject`）只对 `managed` 与 `external_host` 由服务端固定；这两类的 `paper` 固定 `can_trade=false`。
- 切换 `kind` 是普通的新版本，但发布时必须已停止、无会话、无非终态订单与未决占用。

### 9.3 版本指针与动作

配置每次保存都新增一个不可变版本，不覆盖旧版本。保存只产生草稿，不影响运行。

| 字段 | 含义 |
|---|---|
| `current_rev` | 最新保存的版本（草稿或已发布） |
| `effective_rev` | 已发布的版本；鉴权、权限、断线与停止规则都以它为准 |
| `restorable_rev` | 最后一次**成功就绪**的版本；恢复只用它 |
| `strategy_desired.target_rev` | 本次动作要使用的版本，在点击时固化 |

| 操作 | 规则 |
|---|---|
| Web 启动、重启 | 请求携带页面所见的 `target_rev`，只能是 `current_rev`、`effective_rev` 或 `restorable_rev`，写入 `strategy_desired` 后**不再读取 `current_rev`**。等待撤单期间他人保存的新版本不会被带入 |
| 实际拉起 | 写 `run_id` 的同一事务中置 `effective_rev = target_rev` 并发布（§9.5） |
| 崩溃后自动重拉 | 沿用本次动作的 `target_rev` |
| 就绪 | `live` 为接管确认成功，`paper`/`observe` 为本次运行首次建立会话；此时置 `restorable_rev = effective_rev`（有变化才写） |
| 拉起失败或就绪前退出 | `restorable_rev` 不变，Web 显示「版本 N 未能就绪」，可选择以 `restorable_rev` 启动 |
| 恢复上次运行、自动恢复 | `target_rev = restorable_rev`；为空则不可恢复。若它相对 `effective_rev` 会增加可交易账户、恢复交易权限或改变 `kind`，则**不参加**一键与自动恢复，只能由用户明确选择该版本启动 |
| 外部策略「应用配置」 | `action=apply`、`target_rev` 固化；经 §9.4 屏障后发布 |

- 停止与重启时的撤单方式（`stop_orders`）取**旧的** `effective_rev`，不取目标版本。
- 对 `unmanaged_sdk`，发布即视为就绪，`restorable_rev = effective_rev`。
- 回滚 = 以旧版本内容新建一个版本，历史不改写。
- **不属于版本、保存后立即生效**：每策略限额、自动恢复开关。各有独立版本号（§9.9）。
- 草稿只做结构校验，允许尚不满足成员关系并在页面标明缺少的条件；**发布时**才按最终有效状态完整校验（共享账户的规则见 `doc/shared-account-allocation.md` §2）。
- 启动 Gateway 时，若某个策略因环境变化而失效（例如所用的非共享账户已从 YAML 移除），只在运行诊断中标为 `INVALID` 并告警，不能启动或登录，不影响其他策略。`INVALID` 不写库，持久状态只有 `ACTIVE`、`ARCHIVED`。**共享账户缺失或物理身份不一致优先判定，直接拒绝启动 Gateway。**

### 9.4 切换屏障

以下操作不能在有在途委托时直接换版本，必须依次执行「封新单 → 按旧范围清理 → 同步复核并切换」：移除账户、取消交易权限、切换 `kind`、启用或停用共享。前三种称为**受限切换**，由 `effective_rev` 与 `target_rev` 的差异判定，不另存标志。归档不等待，条件不满足直接返回 `409`（§9.9）。

1. **封新单**：在同一事务写入持久标记（策略级为 `strategy_desired.action`，账户级为 `alloc_accounts.state = ENABLING | DISABLING`）。提交后，新委托返回 `E_ACCOUNT_NOT_READY{reason:"config_switching"}`，账户级沿用 `alloc_enable_pending`/`alloc_disable_pending`；同 cid 幂等重发、撤单与查询不受影响。标记随库持久化，Gateway 重启后仍然封锁（见下方「切换期间重启」）。
2. **按旧范围清理**：`effective_rev` 在此期间保持旧值，断线、接管超时与停止撤单都按旧账户范围执行，不会漏掉被移除账户上的挂单。被移除的账户须满足：无非终态订单，且该策略无 `unproven_qty` 占用。
3. **切换**：在一个事务中复核第 2 步的条件与全部版本号，写新版本并发布。条件不满足则继续等待，Web 列出原因；用户可以取消，取消后解除封锁、版本不变。

**切换期间 Gateway 重启**（托管策略）：
- 启动归一把未完成的受限切换写成 `action=switch_wait`，保留 `target_rev` 与 `action_rev`，并继续按旧 `effective_rev` 的范围清理。
- `switch_wait` 期间，手动启动、重启、恢复上次运行与自动恢复一律返回 `409 E_CONFLICT{switch_pending}` 或跳过该策略，不能绕过屏障。
- 被移除的账户须先完成重启后的首次全量对账，才能复核第 2 步条件；对账前视为不满足。
- 条件满足后，在一个事务中置 `effective_rev = target_rev`、`action = none`、`desired = stopped` 并发布。**不自动拉起**，Web 提示「已切换到版本 N，请手动启动」。
- 用户也可以明确取消：`action = none`、`desired = stopped`，版本不变；此时的「停止」等同取消。
- 发布备份时未完成的策略切换一律取消（§5.3 将 `action` 置 `none`），恢复后须重新发起；账户级的 `ENABLING`、`DISABLING` 原样保留。

- 适用于所有状态：运行中、`BACKOFF`、`RESTART_WAIT`、已停止、外部会话。`restart_wait` 若目标版本移除了账户，除 §2.3 的双条件外还须满足第 2 步。
- 没有移除账户或权限的外部「应用配置」不必等待清空订单，直接执行第 3 步并断开会话。
- **与下单的先后**：`OMS.place_order` 与切换事务都是事件循环上不含 `await` 的同步段（`core/oms.py`、`storage/db.py`）。封锁标记与账户归属在 `place_order` 的 cid 幂等检查之后**再次检查**，因此两者只有一个先成功：先下单，则切换看到该挂单并等待；先切换，则下单被拒。
- **Workbench**：`web/order_loop.py` 的预检与下单之间会等待行情（`:497`、`:546`），预检结果可能过时，所以「`wb_*` 不得在共享账户下单」以 `OMS.place_order` 内的检查为准，预检只用于提示。
- 切换后，若迟到回报使已移除账户上的旧订单重新变为未终态，不自动扩大策略权限，发 CRITICAL 告警由运维撤单（与 `doc/design.md` §20.10 的 `skipped.out_of_scope` 一致）。

### 9.5 发布代：所有组件同时切换

`StrategyRegistry` 持有一个不可变的 `ConfigGeneration`：各策略的已发布配置、口令版本、限额、共享账户参数与成员。

- **提交前**：在 `before_commit` 中构造并校验新一代，失败则整个事务回滚。外键为延迟检查，只是最后防线：若在 `COMMIT` 时才失败，会进入 `SAFE_MODE`（`storage/db.py`），所以引用必须在此之前由代码校验。
- **提交后**：在 `after_commit_state` 的同一同步段内替换唯一引用，并通知握手、断线策略、接管、风控与行情配额。这些组件不得自行缓存策略字典。
- **发布失败**：`after_commit_state` 抛错时现有机制进入 `SAFE_MODE` 并安排重建（`storage/db.py:331-337`）；`GatewayApp._rebuild_indices_safe` 须增加从数据库重建 `StrategyRegistry` 与风控开关。`SAFE_MODE` 期间禁止新单，不会出现一半组件用旧配置的情况。
- **握手中的连接**：候选会话记录校验时的 `(effective_rev, 口令版本)`。每个 `await` 之后的提交点与 `activate` 前重新比较（`northbound/hub.py:675-704,759-782`），不一致则关闭候选，不计入鉴权失败。
- **已建立的会话**：其权限在激活时固定，因此 `effective_rev` 或口令变化时，在同一同步段内断开该策略的会话并作废接管确认。只改限额不断开会话。
- **限额**：限额与计数器分开存放。修改、重启、回滚都不重置当日买入额、挂单数或废单计数。新阈值低于当前用量时：买入额与挂单数超限只拒绝新单，不撤已有挂单；若 `consecutive ≥ 新的 max_consecutive_rejects`，则在保存的同一事务内触发熔断暂停，响应中注明 `breaker_tripped`。
- **需要重启 Gateway 的唯一项**：`zmq_curve_public_keys`。ZMQ 监听器与独立行情通道在构造时复制公钥（`northbound/hub.py:289-290`、`northbound/quote_channel.py:174`）。Web 标明「重启 Gateway 后生效」；重启前 `split` 模式是否可用按监听器**实际加载**的公钥判断。紧急撤销沿用 `doc/design.md` §15 的现有做法。

### 9.6 秘钥

- **托管策略：无需配置口令。** SPM 每次拉起前用 `secrets.token_urlsafe(48)` 生成本次运行专用口令，只在内存中登记，经 `QGW_STRATEGY_SECRET` 传给子进程；该次运行退出或 `run_id` 被替换后立即失效。口令不写数据库、文件或日志，拉起前先加入脱敏集合。
- **外部策略（`external_host`、`unmanaged_sdk`）**：在 Web 上签发，**口令只显示一次**。`strategy_credentials` 只存派生密钥 K（`protocol/nb_auth.py:106-108`），不存原文。
- **签发结果的重放**：数据库与操作日志只记录 `{sid, 口令版本, 状态}`。同一 `request_id` 重试只返回 `already_issued` 与版本号，**不再显示口令，也不再次更换**。没收到响应时，须用新的 `request_id` 重新签发。
- **失效时点**：更换、吊销、归档或切换为 `managed` 时，旧 K 在提交后立即失效，已有会话与握手中的连接同时断开。没有新旧并存期。断线后若 `cancel_on_disconnect=true`，宽限期内未重连会撤单，因此页面建议先停策略再更换。
- **跨主体唯一（INV-15）**：导入与启动时比较各主体的派生密钥 K（Agent、代理口令、Web 令牌同样派生后比较），冲突则拒绝启动。
- **策略私有秘钥**（如行情令牌）：配置里只写引用 `"${ENV:TICKFLOW_TOKEN}"`。变量名必须在 YAML 的 `strategy_runner.env_allowlist` 中，防止通过 Web 把 `QGW_WEB_TOKEN` 等 Gateway 秘钥传给策略。Params 中这类字段须声明为引用类型，填写明文即校验失败。
- **代码入口受限**：`entry` 必须匹配 `strategies.<模块>:<类>`，只能选择主机上已部署的代码。Web 不能上传或填写任意代码。
- **存储保护**：K 等同于登录凭据，十六进制只是编码，**本设计不提供数据库静态加密**；有此要求的部署使用磁盘加密（BitLocker、LUKS）。数据库、`-wal`/`-shm`、临时备份、备份与操作日志所在目录在 POSIX 上为 `0700`、文件 `0600`；现有代码只对主库文件在打开后 `chmod`（`storage/db.py:151-156`），新部署由安装脚本先建好私有目录。Windows 上目录 ACL 只允许运行用户、`SYSTEM` 与 `Administrators`。启动时自动收紧上述文件的权限；目录过宽只告警，不阻止已有部署启动。文件权限无法收紧时，拒绝签发外部口令；升级导入则在预检阶段（改动数据库之前）报错。
- **统一的非敏感展示**：版本历史、差异、审计、日志、导出与 `with_config` 响应都使用同一投影，只含引用名，不含展开值、K 或口令。
- **脱敏保留**：失效的临时口令在脱敏集合中保留到 Gateway 退出，最多 1024 个，超出时淘汰最旧的。

### 9.7 配置下发与外部启动

**托管策略**
- SPM 在 `stdin` 首行写入一行 JSON：`{type:"config", config_rev, gateway:{url, gateway_id}, config:{…}}`，之后同一管道用于停止指令。配置不进命令行，也不落临时文件。
- 单个策略配置上限 256 KiB。写入在该子进程专属线程中进行，10s 未被读走则终止本次运行（`FAILED(config_timeout)`）。
- 连接地址由 SPM 从本机监听端点生成。host 用配置中的账户列表显式构造 `GatewayClient`。

**`external_host`**
- 单元文件只提供 `QGW_URL`、`QGW_GATEWAY_ID` 与 `QGW_STRATEGY_SECRET`（`EnvironmentFile`，`0600`）。启动时还不知道账户，因此使用下述 SDK 协商模式连接，再经 `get_session_policy(with_config=true)` 读取自己的已发布配置，然后导入策略、校验 Params、对账并接管。
- **每次重连先比较 `config_rev`**。与构造策略时的版本不同，就不再接管，执行 `on_stop` 后以退出码 `5` 退出，由 systemd 重新启动完整流程。不得用旧的策略实例或 Params 继续运行。
- 「应用配置」与更换口令在线协议上都表现为 `bye{E_SESSION_CLOSED, revoked}`。原因枚举是冻结的（`domain/nb_wire.py:100`），新增值会使旧 SDK 报协议错误，所以不新增。host 在外部模式收到它时也以 `5` 退出；若口令确已失效，重启后握手得到 `E_AUTH_FAILED`，以 `3` 停止，不会反复重试。

**SDK 协商账户模式（B6）**
- `GatewayClient(accounts=None)`：`hello` 省略 `accounts`，服务端返回该策略的全部授权账户（线协议已支持：`domain/nb_wire.py:134-141`、`northbound/handshake.py:273-275`）。会话账户以 `hello_ack` 为准，经 `session_info.accounts` 公布，会话内不变。显式传入 1–64 个账户的现有用法完全不变。
- 首次连接：没有本地游标时不带 `last_seq_map`，按 `initial_replay` 处理。
- 重连：带上仍在上次会话账户集内的游标。若其中有账户已被移除，服务端会以 `E_INVALID_PARAM{field:"last_seq_map"}` 拒绝（`northbound/handshake.py` 的 `authorize`，不计入鉴权失败）；SDK 在内部立即不带游标重连**一次**，并对仍授权且已有游标的账户触发 `on_resync`，要求完整对账。
  - 触发条件必须精确：协商模式、本次确实带了游标、错误为 `E_INVALID_PARAM` 且 `data.field == "last_seq_map"`。现有 `decode_auth_fail` 只保留错误码（`sdk/backoff.py:62-65,96`），B6 须一并保留 `data.field`。
  - 这次内部重试**不更新 `last_end`**，也不进入鉴权类退避，所以 host 不会因此以 `3` 退出。第二次仍失败，或错误属于其他字段，才公布 `last_end` 并按快失败处理。
- 新增账户按 `initial_replay` 开始并触发 `on_resync`；移除账户的排队事件丢弃，游标记录保留在本地但不再发送。

**`unmanaged_sdk`**：可忽略 `with_config`。使用显式账户列表的程序，在移除账户后会得到 `E_FORBIDDEN{unexpected}`，新增账户也不会自动出现，须由用户修改程序；发布前 Web 会提示。旧 SDK 收到断开后约 30s 重连（`sdk/backoff.py`），长于默认断线宽限 3s，开启 `cancel_on_disconnect` 时会撤单，发布前同样提示。

`config_rev` 写入 `status.json` 与审计，便于确认每次运行使用的版本。

### 9.8 Params 校验与表单

Gateway 不能导入策略代码（`gateway-no-strategy`），所以由子进程完成：
- `qgw-strategy describe` 返回可用入口及其 Params 的 JSON Schema，Web 据此生成表单；枚举按代码中的声明顺序输出，每个入口另带 `two_sided_orders`；无法加载的策略文件列在 `errors`（模块名 → 原因），不影响其他入口；
- 保存 `managed` 或 `external_host` 版本前运行 `qgw-strategy check`，成功时返回解析出的标的 `symbols`（`[{path, kind, values}]`，`kind` 为 `single` 或 `list`），失败时返回 `error` 与字段路径 `field`（如 `params.symbols[1]`），不回显原值，不通过则不保存；请求可附带 `previous_params`、`previous_entry`（被替换的版本），此时另返回 `previous_symbols`，对旧参数只提取、不校验；对秘钥引用只检查变量名与类型，不展开；
- 两者都在 SPM 线程池中执行，限时 15s，使用不含秘钥的环境，不连接 Gateway；
- **需要确认的修改**：保存与回滚走同一检查，未带正确的 `confirm_sid` 时返回 `422`（`data.field=confirm_sid`），且不写操作日志。范围：账户、`can_trade`、`mode`、`kind`；策略发布过之后，还包括更换入口、移除或更换标的。`data` 列出 `removed`、`added`，以及遗留的 `positions` 与 `open_orders`。共享账户的持仓按策略归属（`scope=strategy`）；其他账户无法区分归属，列出整个账户中该标的的持仓（`scope=account`），无快照的账户列入 `positions_unavailable`；
- 可下单的 `managed` 策略移除标的时，`on_start_orders` 必须为 `cancel`，否则返回 `422`（`data.field=on_start_orders`），确认也不能跳过。外部策略不受此限，应先停机并撤单；
- 校验期间不持有事务。返回后在最终事务内重新检查版本号、策略状态、账户与幂等头，任何一项变化即返回 `409`。

### 9.9 Web 接口与并发控制

- `GET /api/v1/strategy-entries`：可用入口与 Params 结构
- `POST /api/v1/strategies`：新建；`GET|PUT /api/v1/strategies/{sid}/config`：读取与保存草稿
- `GET /api/v1/strategies/{sid}/config/revisions`：历史与差异；`POST …/config/rollback`：回滚；`POST …/config/apply`、`…/config/apply/cancel`：外部策略应用配置；取消进行中的切换（外部 `apply` 与托管 `switch_wait` 共用）
- `PUT /api/v1/strategies/{sid}/limits`、`PUT …/auto-restore`：立即生效
- `POST /api/v1/strategies/{sid}/credentials`、`POST …/credentials/revoke`：签发、更换与吊销；`POST …/archive|unarchive`
- `GET /api/v1/strategies/{sid}/exit-plan[?account_id=…]`：归档预览，带 `account_id` 时为该账户的退役预览；返回将回收的余额、版本号与全部阻塞原因。只读，不访问 Agent
- `GET|PUT /api/v1/accounts/{acc}/fees`：读取与保存账户三档费率（`stock`/`fund`/`bond`，未启用共享亦可预配）
- `GET /api/v1/accounts/{acc}/allocations/config/revisions`：分账参数历史
- `POST /api/v1/accounts/{acc}/allocations/enable|disable|cancel-transition`、`PUT …/allocations/config`、`POST …/allocations/owners`、`POST …/allocations/owners/{sid}/retire|reactivate`：共享启停、分账参数、成员（`fee_ver` 已废弃为可选兼容项；`GET|POST /api/v1/fee-schedules` 保留为 deprecated）

每类资源使用自己的版本号，互不影响；不一致返回 `409 E_CONFLICT{stale_rev, resource}`：

| 资源 | 请求必须携带 |
|---|---|
| 策略配置（保存、回滚） | `expected_config_rev` ↔ `current_rev` |
| 启动、重启、停止、应用、归档 | `expected_rev` ↔ `action_rev`、`expected_run_id`；启动、重启、应用另带 `target_rev` |
| 限额 | `expected_limits_version` ↔ `strategy_limits.version` |
| 自动恢复 | `expected_auto_restore_version` ↔ `auto_restore_version` |
| 口令 | `expected_credential_version` ↔ `strategy_credentials.version` |
| 账户分档费率 | `expected_rev` ↔ `MAX(account_fee_revs.rev)`（未配置为 0） |
| 分账参数 | `expected_alloc_config_rev` ↔ `alloc_accounts.config_rev` |
| 共享成员、退役、启用与停用 | `expected_members_version` ↔ `alloc_accounts.members_version` |
| 归档、退役时回收余额 | `reclaim_owner_versions`（账户 → 版本，须等于全部 `ACTIVE` owner）、`reclaim_owner_version` ↔ `alloc_owners.version`；此时 `request_id` 必填 |

- 更新一律写成 `UPDATE … SET version = version + 1 WHERE … AND version = ?` 并检查命中 1 行。
- 全部写操作复用 `web/guards.py`，带 `request_id` 幂等。改变账户、交易权限、模式或运行类型时要求输入 sid 确认。
- 每次变更在同一事务写版本、`alloc_requests` 与 `audit_log`（操作人、前后差异），并按 §5.3 先记库外操作日志。`SAFE_MODE` 下拒绝修改。
- **归档**要求已停止（没有等待自动重启，也没有排队启动）、无会话、无动作进行中、无非终态订单、无未证实委托。未证实的分账委托始终阻塞；非分账的只在当日阻塞，跨日后不再影响归档。仍是 ACTIVE owner 时，须在同一事务内经授权回收余额并退役（`doc/shared-account-allocation.md` §2），否则拒绝。同一事务内把 `desired` 置 `stopped`、`action` 置 `none`、关闭自动恢复并吊销口令；归档后拒绝启动、应用与登录。**取消归档只恢复可编辑状态**，不恢复自动恢复开关、口令、共享账户份额或原运行意图。`sid` 不可改名，归档后也不能被新策略复用，因为委托幂等键以它为前缀。

### 9.10 从现有 YAML 导入（仅一次）

已有部署的 `gateway.yaml` 中可能有 `strategies:` 段。**启动顺序**：

1. 解析 YAML 后**先取出 `strategies` 原始子树**，只对其余部分展开环境变量并做**结构校验**（字段、类型、数据库路径），得到数据库路径。此时不做跨段引用校验，因为 `risk.accounts` 等可能引用只存在于映射覆盖层的账户（`config.py:1147-1149`）。现有流程先展开整棵树（`config.py:1296-1303`），须改为此顺序，否则已停用的策略段会因缺少旧环境变量而阻止启动。
2. 取得数据库生命周期锁（由 `app.py:103` 提前到入口，并移交给 `GatewayApp`），在锁内只读加载账户映射覆盖层与导入标记 `meta.yaml_strategies_digest`；合并覆盖层后再对主机配置做完整的交叉校验（与现有 `config.py:1416-1422` 的先合并后校验一致）。
3. 按下表处理。需要导入时，先在**备份与迁移之前**完成展开与全部校验；失败则拒绝启动且数据库未改动，修正后可重试，也可继续用旧版本。
4. 升级前备份 → v3 迁移 → **在一个事务中写入全部策略与导入标记** → 加载配置 → 打开监听。迁移已提交但导入中断时标记不存在，下次启动重新执行导入；在导入完成前不打开任何监听。

| 导入标记 | YAML `strategies` | 处理 |
|---|---|---|
| 无 | 没有该键 | 标记写为 `absent`，不导入 |
| 无 | `{}` 或 `null` | 写入空段摘要，不导入 |
| 无 | 非空 | 展开、校验、导入，写入摘要 |
| 有 | 没有该键、`{}` 或 `null` | 正常启动 |
| 有 | 非空且摘要相同（包括删除后又原样放回） | 告警 `YAML_STRATEGIES_IGNORED`，不展开、不校验、不导入 |
| 有 | 非空且摘要不同（包括标记为 `absent` 后新增） | `ConfigError`，提示到 Web 修改 |

- **摘要**：对**未展开**的子树做规范化 JSON（键排序、UTF-8、无空白）后取 SHA-256，`"${ENV:X}"` 按原文计算；出现非 JSON 标量直接报错。因此导入后更换环境变量中的口令不会生效，须在 Web 更换。
- **导入结果**：`kind=unmanaged_sdk`，全部字段原样保留，`current_rev = effective_rev = restorable_rev = 1`，口令只存 K，限额为空（不限）。现有 SDK 程序无需改动。
- **校验范围**：现有全部规则，加上 `sid` 的 Windows 归一化冲突与保留设备名。任一策略不合格则整批不导入，并一次列出全部问题。例如 `Alpha` 与 `alpha` 在 v2 合法、在 v3 冲突，需先改名。
- `:memory:` 数据库没有标记，每次启动都导入，现有测试无需改动。
- v3 备份自带导入标记，恢复后不会再次导入。升级前的 v2 备份没有标记，用新程序打开会在恢复锁下重新导入，之后的变更由操作日志核对补回（§5.3）。
- 回退到 v2 时，升级前的 `gateway.yaml` 须与升级前备份一起保留。
- `allocation:` 段从未发布，直接不提供。
