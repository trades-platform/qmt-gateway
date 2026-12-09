# QMT 多券商多账户交易网关 — 设计文档（doc/design.md）

> **版本**：v1.0（架构评审定稿版）
> 标记 **【VERIFY-n】** 的条目是对迅投大 QMT 内置 Python 行为的设计假设，须在 Stage 2 用目标券商终端实测（§18），代码中必须做成可配置项或容错分支。
> 标记 **〔P2+〕** 的内容属于后续阶段（Phase 2+）架构设计预留（策略接入层与 FastAPI 管理面）：本期只做设计，**不建任何代码文件、不引入任何 Web 依赖**。

---

## 0. 文档导读

### 0.1 交付范围：Phase 1 实现 vs Phase 2+ 预留（RB §1.0）

| 能力 | Phase 1（本期编码） | Phase 2+（仅设计预留，§13） |
|---|:-:|:-:|
| 传输层 SPI + `TcpTransport`（Gateway 服务端 / Agent 同步客户端） | ✔ | |
| `NpipeTransport`（Windows 同机命名管道，§3.10） | ✔ | |
| `UdsTransport`、行情 `ZmqXPubQuotePublisher`、策略侧 `multiplexed/split` 监听器 | | ✔ |
| 协议层：`register` 鉴权、心跳、RPC、Agent 事件（`order_update/trade/order_error/quote`） | ✔ | |
| 协议层：策略 `hello`、网络重放会话、策略心跳 | | ✔ |
| 执行调度层 `qmt_agent/`（Py3.6 零依赖） | ✔ | |
| 领域与核心层：AgentManager（账户四元组路由）、OMS、RiskEngine、EventBus、Reconciler、QuoteHub(Level-1 LVC)、SQLite WAL | ✔ | |
| 管理与接入层：`GatewayService` Python async 服务接口（下单、撤单、行情订阅/快照/流、合约、K 线、账户事件查询与流、风控开关、对账） | ✔ | |
| FastAPI / uvicorn 管理与调试 HTTP 接口、管理页 | | ✔ |
| `StrategyHub`、`StrategyClient` SDK、策略断线撤单 | | ✔ |
| 正式设计文档 `doc/design.md`（本文） | ✔ | |

Phase 1 的端到端闭环：**调用方（集成测试 / 同进程嵌入脚本）→ `GatewayService`（Python async）→ 领域与核心层 → AgentLink(TCP/npipe) → qmt_agent → 真实大 QMT**，无需任何 Web 框架或策略 SDK 即可完成下单、撤单、回报、对账、行情、事件流的全部验收（§17）。仓库不提供任何 Mock/Demo QMT 后端或模拟行情/持仓数据，涉及宿主的验收一律在真实大 QMT 上进行。

### 0.2 术语表（消歧约定）

| 术语 | 含义 | 禁止的写法 |
|---|---|---|
| 传输层 / 协议层 / 执行调度层 / 领域与核心层 / 管理与接入层 | 本系统五个软件分层（§1.2） | **禁止** 缩写为 L1/L2/L3/L4/L5（RB §1.7） |
| Level-1 行情（`LEVEL_1`） | 五档 Tick 快照，本期实现 | 不写作 "L1 快照" |
| Level-2 行情（`LEVEL_2`） | 十档/逐笔，仅做枚举与错误码预留，请求即返回 `E_UNSUPPORTED_QUOTE_LEVEL` | |
| `account_id` | Gateway 全局 **逻辑** 账户 ID（如 `htsc_credit_01`） | 不得直接使用柜台资金号作主键 |
| `broker_account_id` | 柜台 **物理** 资金账号（如 `8880002`），只在 Agent 边界出现 | |
| 账户四元组 | `account_id ↔ {provider, agent_id, broker_account_id, account_type}`（§6.3） | |
| `broker_tag` | Gateway 为每笔委托分配的 11 字符投资备注（`userOrderId → m_strRemark`，§6.6） | |
| `broker_order_id` | 柜台合同编号 `m_strOrderSysID`（`""`、`"0"` 一律视为空） | |
| `seq` / `pseq` | 账户事件日志序号 / 同一 owner 的上一条序号（§7.6） | |
| `aseq` | Agent 实例内可靠事件序号（§4.8） | |
| `instance_gen` / `link_epoch` / `query_seq` | Agent 新实例代数 / 会话纪元 / 对账查询序号；`ObsKey=(instance_gen, aseq, query_seq)`（§7.3） | |
| `*_e4` | int64 定点金额/价格，`1 元 = 10_000`（§6.2） | 核心与 DB 中禁止 float 金额 |
| `*_us` / `*_ms` | int64 Unix 时间戳：微秒 / 毫秒（交易所原生时间用 `_ms`） | 禁止无后缀的 `ts` |
| `CallerContext` | 领域服务的去会话化调用方身份（§7.4） | 核心服务禁止引用任何会话对象 |

### 0.3 全局不变量

| ID | 不变量 | 保障机制 |
|---|---|---|
| INV-1 | 领域与核心层、协议层不得 import `zmq`/`socket`/具体传输类，只依赖传输层 SPI（〔P2+〕XPUB 亦仅限传输层） | import-linter 契约 |
| INV-2 | Gateway 单进程单 asyncio 事件循环；领域状态只在 loop 线程变更；领域处理函数为同步 `def`，UoW 内禁止 `await` | 同步 `UnitOfWork` |
| INV-3 | 先落库（`SUBMITTING`）再发 Agent；先提交再扇出；`after_commit_state` 先于 `after_commit_io` | UoW 双钩子（§7.1） |
| INV-4 | 每个 `account_id` 的 `seq` 严格 +1、无空洞、提交后可见；扇出顺序 == seq 顺序 | 单线程分配 + 回滚恢复 |
| INV-5 | HI 帧永不静默丢弃；慢消费者超过硬上限即断开（由重传/对账/补发恢复） | `DualPriorityScheduler` + 写缓冲水位 |
| INV-6 | 同一 `(strategy_id, client_order_id)` 最多一次 `passorder` | UNIQUE + 会话纪元栅栏 + 投递日志 + 从不自动重发 |
| INV-7 | 对账认领只用 `broker_tag` 全等或 `(account_id, trading_day, exchange, broker_order_id)`，并按业务类别做一致性校验；禁止启发式自动认领 | §6.6–6.7、§7.8 |
| INV-8 | 网关推断的状态永远可被柜台事实覆盖；柜台事实之间按 `ObsKey` 裁决；非单调转移必须观测更新 | §7.3 |
| INV-9 | Agent 只执行 `@rpc_method` 白名单；无 `eval/exec/getattr(外部字符串)` | 注册表 + AST 检查 |
| INV-10 | `qmt_agent/` 仅依赖 Python 3.6 标准库即可运行；msgpack 为可选插件 | vermin + python:3.6 容器 |
| INV-11 | 未鉴权连接不得触达业务处理器；预鉴权连接数受限 | 握手状态门 + 连接上限 |
| INV-12 | 金额/价格/敞口在核心与 SQLite 中一律 int64 `_e4`；float 只出现在 Agent 边界一跳 | §6.2 |
| INV-13 | 线协议、配置与 SQLite 语言中立（JSON 数据模型子集、显式单位后缀、`payload_json TEXT`），Gateway 可被 Rust 零侵入替换 | §12 + 黄金向量测试 |
| INV-14 | OMS/RiskEngine/QuoteHub/EventBus 只接收 `CallerContext` 与纯数据命令 | §7.4 |
| INV-15 | 每个主体（Agent；〔P2+〕管理面令牌与策略）独立口令且互不相同；无共享口令 | 配置校验 |

### 0.4 v1 → v2 主要变化

* 严格切分 Phase 1 / Phase 2+；核心服务去会话化（`CallerContext`）；Phase 1 以 `GatewayService` Python async 接口补齐下单、行情、合约、K 线、事件查询/流；FastAPI 管理面与策略接入层一并归入 Phase 2+（Phase 1 不引入 Web 依赖）。
* 账户四元组与 `UNIQUE(provider, broker_account_id, account_type)`；`orders` 唯一键纳入 `exchange`；取消共享口令；重复 Agent 实例探测 + 翻动熔断。
* 全面 int64 `_e4` 定点；确定性 `req_fingerprint v1`；`DIRECT_REPAY` 全链路打通；风控 `REDUCE` 集合与纯函数差值更新。
* ZMQ：每连接唯一 `ROUTING_ID`、`RECONNECT_IVL=-1`、`MAXMSGSIZE`、`SNDHWM=64/RCVHWM=256`、`staged_frame`；Agent 端 ZMQ 严格实现同步传输 SPI。（2026-12 随 Agent 链路 ZMQ 一并移除，见 §3.8。）
* Agent：单线程 resident 泵（零自建线程，§5.3a）、锁序固定、连接代际隔离、`shutdown(SHUT_RDWR)`、重复 tag 等待者、按 `agent_id` 的进程注册表、`RetxBuffer` 4096 条；历史 `bridge`/`direct` 已移除。
* 状态机：`ObsKey` 三元组、`CANCEL_PENDING` 守卫、`order_sys_id` 清洗、`TagConflict` 不回滚、宽限期持久化进入点、T4 离线守卫。
* 语言中立契约章节：全部 DTO 字段表、`payload_json`、时间戳后缀、YAML AST 后展开环境变量、〔P2+〕REST 统一错误包络预留、黄金测试向量。
* 精简：移除 `auto` 自检、`parallel_readonly_worker`、`PENDING_SUBMIT` 离线囤单、行情全推双向切换、资金/持仓事件的 aseq 刷盘、20ms 确认定时器。

---

## 1. 总体架构

### 1.1 部署拓扑（图 1）

```mermaid
flowchart LR
  subgraph P2["策略集群（Phase 2+ 预留）"]
    S1["策略进程 A<br/>StrategyClient SDK"]
    S2["策略进程 B<br/>StrategyClient SDK"]
  end
  OPS["运维人员 / 浏览器<br/>（Phase 2+）"]
  TEST["集成测试 / 同进程嵌入脚本<br/>（Phase 1）"]
  subgraph HOST["Linux 主机（或单机 Windows）"]
    subgraph GW["qmt-gateway：单进程、单 asyncio 事件循环"]
      SVC["GatewayService<br/>Python async 服务接口（Phase 1）"]
      ADM["FastAPI 管理控制面<br/>Phase 2+ 预留"]
      SH["StrategyHub<br/>Phase 2+ 预留"]
      CORE["领域与核心层<br/>OMS / RiskEngine / EventBus<br/>QuoteHub / Reconciler"]
      AM["AgentManager<br/>账户四元组路由"]
      DB[("SQLite WAL<br/>gateway.db")]
    end
  end
  subgraph W1["Windows VM：券商 HTSC"]
    Q1["大 QMT 终端<br/>内置 Python 3.6"] --- A1["qmt_agent<br/>agent_id = htsc-01<br/>8880001 STOCK / 8880002 CREDIT"]
  end
  subgraph W2["Windows 物理机：券商 GJ"]
    Q2["大 QMT 终端<br/>内置 Python 3.6"] --- A2["qmt_agent<br/>agent_id = gj-01<br/>8880001 STOCK"]
  end
  TEST -->|"进程内 async 调用 + CallerContext"| SVC
  SVC --> CORE
  CORE --> AM
  CORE --> DB
  A1 -->|"tcp:// 7101 或 npipe://./pipe/qgw<br/>register / RPC / 事件"| AM
  A2 -->|"tcp:// 7101"| AM
  OPS -.->|"Phase 2+：REST + Bearer"| ADM
  ADM -.-> SVC
  S1 -.->|"Phase 2+：tcp / unix<br/>multiplexed 或 split（行情可选 XPUB）"| SH
  S2 -.-> SH
  SH -.-> SVC
```

* 图中两家券商使用了相同的柜台资金号 `8880001`：通过逻辑账户 `htsc_stock_01` 与 `gj_stock_01` 隔离（§6.3）。
* 一个大 QMT 终端运行一个 Agent（一个 `agent_id`），可承载该终端已登录的多个资金账号（普通 + 信用）。
* 纯单机部署：Gateway 以 NSSM 服务运行，Agent 连 `tcp://127.0.0.1:7101`（§15）。

### 1.2 五层解耦架构（图 2）

```mermaid
flowchart LR
  subgraph GWS["中心 Gateway（Python 3.11+；可被 Rust 零侵入替换）"]
    direction TB
    G5["管理与接入层<br/>GatewayService Python async 接口（Phase 1）<br/>FastAPI 管理面 / StrategyHub / SDK（Phase 2+ 预留）"]
    G4["领域与核心层<br/>OMS · RiskEngine · EventBus · QuoteHub<br/>Reconciler · AgentManager · SQLite WAL"]
    G2["协议层<br/>信封 · 编解码协商 · register 鉴权<br/>RPC 关联 · 心跳 · aseq 去重"]
    G1["传输层<br/>Transport SPI · TcpTransport · NpipeTransport<br/>双优先级发送调度"]
    G5 --> G4 --> G2 --> G1
  end
  subgraph AGS["大 QMT 内 qmt_agent（Python 3.6，零第三方依赖）"]
    direction TB
    A1["传输层<br/>SyncTcpTransport · SyncNamedPipeTransport"]
    A2["协议层<br/>register · 心跳 · RPC 响应 · RetxBuffer"]
    A3["执行调度层<br/>@rpc_method 白名单 · resident 单线程泵<br/>投递日志 · 会话纪元栅栏"]
    A4["大 QMT 内置 API 与回调<br/>passorder · cancel · get_trade_detail_data"]
    A1 --> A2 --> A3 --> A4
  end
  G1 <-->|"uint32_be 长度前缀帧<br/>JSON 或 MessagePack"| A1
```

| 层 | Gateway 侧模块 | Agent 侧模块 | 职责 |
|---|---|---|---|
| 传输层 | `qmt_gateway.transport` | `qmt_agent.transport_*`、`sched` | 连接生命周期、成帧、收发、背压、双优先级调度 |
| 协议层 | `qmt_gateway.protocol` | `qmt_agent.codec`、`link`、`retx` | 信封、编解码、握手鉴权、RPC 关联、心跳、aseq 可靠事件 |
| 执行调度层 | —（不在 Gateway） | `qmt_agent.dispatcher`、`pump`、`driver`、`methods`、`journal`、`normalize` | 白名单调度、resident 单线程泵、异常隔离、对象规范化 |
| 领域与核心层 | `qmt_gateway.domain`、`core`、`storage` | — | 账户路由、状态机、seq、对账、风控、LVC、持久化 |
| 管理与接入层 | `qmt_gateway.service`（〔P2+〕`admin`、`strategy_hub`、`sdk`） | — | Python async 服务门面；〔P2+〕REST 管理面与策略接入 |

### 1.3 Gateway 并发模型

* 单 `asyncio` loop（Linux 可选 uvloop）。SQLite 写连接在 loop 线程同步调用（WAL + NORMAL 单次提交约 20–150µs）。
* 只读大查询（历史订单/成交/事件分页导出 >10k 行）经 `asyncio.to_thread` 在只读连接执行，不触碰领域内存对象。
* 日志：`QueueHandler` → 后台 `QueueListener` 落盘。
* 定时：单个 `Ticker` 协程（100ms）负责 RPC 超时扫描、心跳判活、宽限期跟进、日切；令牌桶惰性补充无需定时器。

---

## 2. 仓库目录与模块划分（Phase 1）

### 2.1 目录树（只含 Phase 1 文件）

```
qmt-gateway/
├── pyproject.toml / uv.lock / README.md
├── doc/
│   └── design.md                  # 本文（APPROVED 后发布）
├── config/
│   ├── gateway.example.yaml       # §11
│   └── agent.example.json         # §5.12
├── src/qmt_gateway/
│   ├── __init__.py / __main__.py  # `python -m qmt_gateway -c gateway.yaml`
│   ├── app.py                     # GatewayApp 组合根：装配、启动/停止顺序、信号
│   ├── config.py                  # YAML 安全解析 → AST 环境变量展开 → msgspec 严格转换 → 交叉校验
│   ├── clock.py                   # Clock 接口（可注入假时钟）、now_us()、trading_day()
│   ├── constants.py               # 协议常量（与 qmt_agent/constants.py 一致性测试）
│   ├── transport/
│   │   ├── spi.py                 # Endpoint, Prio, PeerSession, ServerTransport, ServerHandler, ClientTransport
│   │   ├── framing.py             # encode_frame / FrameDecoder（uint32_be 长度前缀）
│   │   ├── sched.py               # DualPriorityScheduler（drop_lo、lo_max_keys、单一唤醒事件）
│   │   ├── tcp.py                 # TcpServerTransport / TcpClientTransport（客户端供测试）
│   │   ├── npipe.py               # NpipeReactor / NpipeServerTransport / NpipeClientTransport（§3.10，平台无关）
│   │   ├── npipe_backend.py       # PipeServerBackend 协议、PipeError、Win32 错误码（平台无关）
│   │   ├── npipe_win.py           # WinIocpBackend（_overlapped + 私有 ctypes WinDLL；仅 win32 守卫块内）
│   │   ├── limits.py              # 连接总数 / 预鉴权 / 单 IP 上限与封禁表
│   │   ├── sockopts.py / backoff.py / registry.py
│   ├── protocol/
│   │   ├── envelope.py / codec.py / errors.py / rpc.py / handshake.py
│   │   └── dto.py                 # §12 全部线上 DTO（msgspec.Struct，map 编码）
│   ├── domain/                    # 纯逻辑，零 I/O
│   │   ├── enums.py               # AccountType, OrderBiz, RiskClass, Side, PriceType, OrderState, CancelState, QuoteLevel
│   │   ├── money.py               # _e4 定点转换、tick 校验、均价
│   │   ├── accounts.py            # AccountRef 四元组与双向映射
│   │   ├── mapping.py             # passorder 映射与合法性矩阵
│   │   ├── symbols.py             # 代码、品种类别、申报单位、价格合理性
│   │   ├── broker_tag.py          # 生成/解析/校验
│   │   ├── fingerprint.py         # req_fingerprint v1
│   │   ├── models.py              # Order, Trade, Position, StockAsset, CreditAsset, CreditDebt
│   │   └── state_machine.py       # ObsKey、apply_order_obs、apply_trade（纯函数）
│   ├── storage/
│   │   ├── db.py                  # Database、PRAGMA、UnitOfWork（after_commit_state / after_commit_io）
│   │   ├── schema.sql / migrate.py / repos.py
│   ├── core/
│   │   ├── caller.py              # CallerContext
│   │   ├── agent_manager.py       # AgentLink、注册与重复实例探测、账户就绪状态机、四元组翻译
│   │   ├── oms.py                 # 下单/撤单/回报应用/幂等
│   │   ├── event_bus.py           # seq、payload_json、EventSubscriber、追赶式重放
│   │   ├── reconciler.py          # 对账、宽限期、增量短路、EOD
│   │   ├── risk.py                # RiskEngine（_e4、纯函数差值）
│   │   ├── quotes.py              # QuoteHub（Level-1 LVC、订阅聚合、重连差量同步）
│   │   └── account_cache.py       # 资金/持仓/负债缓存
│   ├── service.py                 # GatewayService：Python async 服务门面（管理与接入层，§10）
│   └── errors.py                  # GatewayError(code, msg, data)
├── qmt_agent/                     # ★ 可整目录拷入大 QMT（Py3.6 + 零依赖，单线程 resident）
│   ├── __init__.py                # boot(), shutdown(), on_* 钩子
│   ├── constants.py / compat.py / config.py
│   ├── framing.py / codec.py / sockopts.py
│   ├── transport_tcp.py           # SyncTcpTransport
│   ├── transport_npipe.py         # SyncNamedPipeTransport（内建 _winapi Overlapped，§3.10）
│   ├── sched.py                   # 单线程 OutboundBuffer（HI FIFO + LO 合并 + 非阻塞部分写）
│   ├── link.py                    # 连接代际、register、心跳、RetxBuffer、emit_lock
│   ├── pump.py / driver.py / lease.py / pulldiff.py / ordercache.py
│   ├── journal.py / dispatcher.py / methods.py / normalize.py
│   ├── backend.py
│   └── entry_template.py          # 粘贴进 QMT 策略编辑器的入口
├── tests/
│   ├── unit/ component/ agent/ e2e/ contract/ perf/
│   ├── agent/fake_npfs.py         # 假 NPFS 内核（Py3.6）：Agent PipeIo + Gateway IOCP 后端，UAF/句柄泄漏探针（§3.10.6）
│   └── fixtures/wire_golden/      # 语言中立黄金向量（§12.8）
├── typings/_overlapped.pyi        # typeshed 缺失的 _overlapped 最小 stub（mypy --platform win32）
├── tools/
│   ├── package_agent.py / gen_token.py
│   ├── qmt_probe/probe_strategy.py  # Py3.6 探针：关闭 VERIFY 项
│   ├── qmt_probe/probe_resident_init.py  # 常驻 init 探针，含 (h) npipe_selftest
│   ├── qmt_probe/probe_coop_timer.py  # Phase 0 主探针：协作定时器与非阻塞 I/O
│   └── qmt_probe/probe_coop_peer.py  # Phase 0 伴随探针：同进程策略隔离与共存
└── deploy/
    ├── windows/README_NSSM.md, install_gateway_service.ps1
    └── linux/qmt-gateway.service
```

〔P2+〕不在本期目录中的模块：`admin/`（FastAPI 管理面）、`core/strategy_hub.py`、`core/policies.py`（策略断线撤单）、`transport/uds.py`、`transport/zmq_pubsub.py`、`sdk/`。

### 2.2 `pyproject.toml`

```toml
[project]
name = "qmt-gateway"
version = "0.1.0"
requires-python = ">=3.11"
dependencies = [                        # 核心运行时只有两个依赖；Web 框架仅在 web extra 中
  "msgspec>=0.18.6",                    # 线协议编解码、DTO、配置严格转换
  "pyyaml>=6.0.1",                      # YAML 解析（safe_load）
]

[project.optional-dependencies]
uvloop = ["uvloop>=0.19; sys_platform != 'win32'"]
web = ["fastapi>=0.115", "uvicorn>=0.30"]

[project.scripts]
qmt-gateway = "qmt_gateway.__main__:main"

[dependency-groups]
dev = [
  "pytest>=8.2", "pytest-asyncio>=0.23", "pytest-timeout>=2.3",
  "hypothesis>=6.100",
  "ruff>=0.5", "mypy>=1.10", "vermin>=1.6", "import-linter>=2.0",
  "coverage[toml]>=7.5",
]

[build-system]
requires = ["hatchling>=1.24"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/qmt_gateway"]          # qmt_agent 由 tools/package_agent.py 单独打包

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]
pythonpath = ["src", "."]
timeout = 60
markers = ["e2e", "perf", "py36", "contract", "web", "npipe"]

[tool.ruff]
target-version = "py311"
extend-exclude = ["qmt_agent"]          # qmt_agent 由 vermin 以 3.6 规则把关

[tool.mypy]
python_version = "3.11"
strict = true
packages = ["qmt_gateway"]

[[tool.mypy.overrides]]
module = ["uvloop", "uvloop.*"]
ignore_missing_imports = true

[tool.importlinter]
root_packages = ["qmt_gateway"]
include_external_packages = true
[[tool.importlinter.contracts]]
name = "layers"
type = "layers"
layers = [
  "qmt_gateway.web",
  "qmt_gateway.service",
  "qmt_gateway.core",
  "qmt_gateway.storage",
  "qmt_gateway.protocol | qmt_gateway.domain",
  "qmt_gateway.transport",
]
[[tool.importlinter.contracts]]
name = "no-zmq-above-transport"
type = "forbidden"
source_modules = ["qmt_gateway.core", "qmt_gateway.domain", "qmt_gateway.storage", "qmt_gateway.protocol", "qmt_gateway.service", "qmt_gateway.web"]
forbidden_modules = ["zmq"]
```

常用命令：`uv sync`；`uv run pytest -m "not perf"`；`uv run vermin -t=3.6- --no-tips --violations qmt_agent/`；`docker run --rm -v $PWD:/w -w /w python:3.6-slim python -m unittest discover -s tests/agent`。

### 2.3 依赖规则

* `qmt_gateway` 不 import `qmt_agent`（仅 `tests/`、`tools/` 可以），反之亦然；两侧协议常量各自定义，`tests/contract/test_protocol_parity.py` 逐项比对。
* `domain` 无 I/O；`storage` 只依赖 `domain`；`core` 组合一切；`service` 只调用 `core` 的公开服务。

### 2.4 `qmt_agent` 的 Python 3.6 兼容硬规则

| 禁用（3.7+） | 替代 |
|---|---|
| `dataclasses`、`from __future__ import annotations`、`typing.Protocol/Literal/TypedDict` | 普通类 + `__slots__` |
| `time.time_ns()`、`time.monotonic_ns()` | `int(time.time() * 1e6)`、`time.monotonic()` |
| `queue.SimpleQueue`、`contextvars`、`asyncio.run` | `collections.deque` + `threading.Condition`；Agent 不用 asyncio |
| 海象运算符、仅位置参数 `/`、`f"{x=}"`、dict `\|` 合并 | 常规写法 |
| Windows 上的 `socket.TCP_KEEPIDLE` | `sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, idle_ms, intvl_ms))` |

可选插件 `msgpack` 须有 cp36-win_amd64 wheel（版本在 Stage 2 核对后锁定【VERIFY-12】）；`import` 失败时 `json`/TCP 照常工作，并在 `register.caps` 如实上报。

---

## 3. 传输层（Transport Layer）

### 3.1 端点与插件

| URL | 插件 | 阶段 | 说明 |
|---|---|:-:|---|
| `tcp://0.0.0.0:7101` | `TcpServerTransport` / Agent `SyncTcpTransport` | P1 | 原生 TCP + 4B 帧，零依赖 |
| `npipe://./pipe/qgw` | `NpipeServerTransport` / Agent `SyncNamedPipeTransport` | P1 | Windows 同机命名管道，零依赖；不经 Winsock/Hook；仅本机 `.`（§3.10） |
| `unix:///run/qgw/s.sock` | `UdsServerTransport` | 〔P2+〕 | 策略同机接入 |
| `zmqpub+tcp://…` / `zmqpub+ipc://…` | `ZmqXPubQuotePublisher` | 〔P2+〕 | split 行情通道 |

`registry.py`：`register_scheme(scheme, server_factory, client_factory)`；`create_server(url, opts, handler)`。`zmq+*` 端点已于 2026-12 移除；旧配置及直接调用传输工厂均报 `ConfigError`（消息含 `removed`）。`npipe` 始终注册（不覆盖测试注入的工厂）；默认后端在非 Windows 上 `start()` 抛 `ConfigError("npipe:// endpoints require Windows")`，因此 Linux 上可做配置校验与 Fake 后端测试。

### 3.2 异步 SPI（Gateway，Python 3.11+）

```python
# qmt_gateway/transport/spi.py
class Prio(IntEnum):
    HI = 0      # 可靠 FIFO：rpc_req/rpc_resp/register_ack/ev_ack/hb/可靠事件
    LO = 1      # 可合并：quote、account_update、position_update（必须带 coalesce_key）

@dataclass(frozen=True, slots=True)
class TransportOptions:
    max_frame_bytes: int = 32 << 20           # 认证后单帧上限（Agent 链路）
    preauth_max_frame_bytes: int = 64 << 10
    hi_queue_max_bytes: int = 64 << 20        # 超过 → SlowConsumer → 关闭会话（INV-5）
    lo_max_keys: int = 10_000                 # LO 合并表键数上限
    lo_write_watermark: int = 64 << 10        # 用户态写缓冲 ≥ 此值不写 LO
    hi_write_watermark: int = 1 << 20         # 用户态写缓冲 ≥ 此值连 HI 也等待
    sndbuf: int | None = 256 << 10
    keepalive_idle_s: int = 10; keepalive_intvl_s: int = 3; keepalive_cnt: int = 3
    tcp_user_timeout_ms: int = 15_000         # 仅 Linux
    max_total_connections: int = 256          # §3.6
    max_preauth_connections: int = 32
    max_connections_per_ip: int = 16

class PeerSession(abc.ABC):
    """一条逻辑连接（TCP 连接或命名管道实例）。仅在 loop 线程使用。"""
    peer_id: str; remote_ip: str; transport_name: str
    @abc.abstractmethod
    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> None:
        """非阻塞入队（frame 为不含 4B 头的 payload）。已关闭 → 丢弃并计数；HI 超限 → 内部 close('slow_consumer')。"""
    @abc.abstractmethod
    def drop_lo(self, keys: Iterable[str]) -> int: """退订时清理尚未写出的 LO 残留"""
    @abc.abstractmethod
    def pause_reading(self) -> None: """入站背压：协议层在途请求超限时调用"""
    @abc.abstractmethod
    def resume_reading(self) -> None: ...
    @abc.abstractmethod
    def set_max_frame_bytes(self, n: int) -> None: """握手成功后放宽"""
    @abc.abstractmethod
    def close(self, reason: str) -> None: """幂等；最终恰好触发一次 handler.on_disconnect"""
    @property
    @abc.abstractmethod
    def closed(self) -> bool: ...
    @abc.abstractmethod
    def hi_backlog_bytes(self) -> int: ...
    @abc.abstractmethod
    async def wait_hi_below(self, nbytes: int) -> None: """流控；会话关闭抛 SessionClosed"""
    def stats(self) -> SessionStats: ...

class ServerHandler(Protocol):
    def on_connect(self, s: PeerSession) -> None: ...
    def on_frame(self, s: PeerSession, frame: bytes) -> None: ...      # 同步、不得阻塞
    def on_disconnect(self, s: PeerSession, reason: str) -> None: ...  # 每会话恰好一次

class ServerTransport(abc.ABC):
    def __init__(self, ep: Endpoint, opts: TransportOptions, handler: ServerHandler): ...
    async def start(self) -> None: ...
    async def stop(self, grace_s: float = 1.0) -> None: ...
    @property
    def bound_address(self) -> str: ...

class ClientTransport(abc.ABC):          # Phase 1 仅供测试与工具；〔P2+〕SDK 复用
    async def connect(self, timeout_s: float) -> None: ...
    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> None: ...
    def close(self, reason: str) -> None: ...
```
重连不在传输插件内部实现：每次重连都是 **新会话**，必须重新 `register`（TCP 与 npipe 语义一致）。

### 3.3 常驻单线程传输 SPI（大 QMT Agent，Python 3.6）

```python
class SyncTransport(object):
    """单连接、一次性对象（断开后不可复用，重连须新建实例）。
    由 ResidentPump 单线程驱动；close 可由任意线程调用（幂等），必须使阻塞中的 recv_some/connect 在有限时间内抛 TransportClosed/ConnectError。"""
    def connect(self, timeout_s): raise NotImplementedError                    # 阻塞建连（blocking/manual auto）；失败抛 ConnectError
    def begin_connect(self, deadline_mono): raise NotImplementedError          # 非阻塞建连发起（timer 强制，blocking/manual 可选）
    def poll_connect(self): raise NotImplementedError                          # 返回 "pending" | "connected"；失败抛 ConnectError
    def extend_connect_deadline(self, delta_s): ...                            # 饥饿时钟补偿
    def recv_some(self, timeout_s, max_bytes=65536): raise NotImplementedError # 有界/零等待读字节；超时返回 None，EOF/错误抛 TransportClosed
    def send_nonblocking(self, data): raise NotImplementedError                # 单次非阻塞写，返回已写字节数（0 表示满）
    def close(self, reason): raise NotImplementedError
    def set_max_frame_bytes(self, n): raise NotImplementedError
    def is_closed(self): raise NotImplementedError
```
`SyncTcpTransport` 与 `SyncNamedPipeTransport`（§3.10）实现上述常驻泵 SPI；`SyncNamedPipeTransport` 另保留阻塞 `send_frame`/`recv_frame` 便利方法供探针 `npipe_selftest` 与传输测试使用。ZMQ 传输已移除（§3.8）。

### 3.4 成帧

```
+----------------------+-------------------------------+
| length: uint32 BE    | payload（length 字节）          |
+----------------------+-------------------------------+
length ∈ [1, max_frame_bytes]，不含 4B 头
payload 首字节：0x7B '{' → JSON（禁止前导空白）；0x80–0x8F / 0xDE / 0xDF → MessagePack map（顶层必须是 map）
```
* `length == 0` 或超过上限（握手前 64 KiB，握手后 32 MiB 可配）→ 立即关闭，**不分配** payload 缓冲。
* Gateway 解码器基于 `asyncio.Protocol.data_received` + `bytearray` 读偏移，摊还 O(1) 压缩；Agent 侧 `_recv_exact()` 用预分配 `bytearray` + `memoryview` + `recv_into`，长度校验通过后才分配。

### 3.5 Socket 选项与阻塞 Socket 规则

| 选项 | Linux | Windows（Agent / 单机 Gateway） |
|---|---|---|
| `TCP_NODELAY` | 1 | 1 |
| keepalive | `SO_KEEPALIVE=1`，`TCP_KEEPIDLE=10`、`TCP_KEEPINTVL=3`、`TCP_KEEPCNT=3` | `sock.ioctl(SIO_KEEPALIVE_VALS, (1, 10000, 3000))` |
| `TCP_USER_TIMEOUT` | 15000 ms | 不支持（由下列阻塞规则与应用心跳兜底） |
| 监听端口复用 | `SO_REUSEADDR=1` | 不设 `SO_REUSEADDR`，改设 `SO_EXCLUSIVEADDRUSE` |

**Agent `SyncTcpTransport` 阻塞 socket 规则**（解决 Windows 半开连接下 `sendall` 长时间阻塞与跨线程 `close` 竞态）：
1. `sock.settimeout(io_timeout_s)`（默认 5.0s）。`recv_frame` 遇 `socket.timeout`：若 `_closed` 为真抛 `TransportClosed`，否则继续累积读取（已读字节不丢）。
2. `send_frame` 中 `sendall` 遇 `socket.timeout` → **连接致命**（可能已部分写出，帧边界不可信）→ `close("send_timeout")` 并抛 `TransportClosed`。
3. `close(reason)`：在 `_close_lock` 下置 `_closed=True`；`sock.shutdown(socket.SHUT_RDWR)`（忽略 `OSError`）；`sock.close()`；把 `self._sock` 置 `None`，阻断句柄复用串扰。`shutdown` 能可靠唤醒另一线程中阻塞的 `recv/sendall`。
4. 每个 `SyncTcpTransport` 实例只服务一个连接（一次性对象），重连必建新实例（与 §5.2 连接代际配合）。

### 3.6 连接上限与预鉴权防洪

| 参数 | 默认 | 超限处理 |
|---|---|---|
| `max_total_connections` | 256 | accept 后立即关闭，计数 `conn_rejected_total` |
| `max_preauth_connections` | 32 | 同上（防 Slowloris 空连接耗尽） |
| `max_connections_per_ip` | 16 | 同上 |
| `auth_timeout_ms` | 3000 | 断开，并 **计入** `auth_fail_ban` 失败次数 |
| `auth_fail_ban` | 60s 内 5 次 → 封禁 300s | 封禁期 accept 即关 |

npipe 监听端（§3.10）与 TCP 共用同一个 `ConnectionLimiter`；其 `remote_ip` 为 `npipe:pid=<GetNamedPipeClientProcessId>`（取不到时 `npipe:pid=?`），与 `127.0.0.1` 命名空间隔离：一个 token 配错的 npipe Agent 不会封禁回环 TCP Agent，Hook 引起的 TCP 封禁也不会波及 npipe 兜底链路。PID 可被同信任域进程伪造，只作公平性计数桶，不作身份。

### 3.7 重连退避（指数 + Full Jitter）

```python
class Backoff:
    def __init__(self, base=0.2, cap=5.0, floor=0.05, stable_reset_s=10.0, rng=random.random): ...
    def next_delay(self) -> float:
        d = min(self.cap, self.base * (2 ** self.attempt)); self.attempt += 1
        return max(self.floor, rng() * d)
    def on_handshake_ok(self, now): self._ok_at = now        # 成功 = register_ack，而非 TCP connect
    def maybe_reset(self, now):
        if self._ok_at is not None and now - self._ok_at >= self.stable_reset_s: self.attempt = 0
```
Agent：base 0.2s、cap 5s、永不放弃。收到 `E_AUTH_FAILED` → 退避直接置 cap；收到 `E_DUPLICATE_AGENT_INSTANCE` → 固定 30s 重试并 CRITICAL 日志；收到 `E_AGENT_QUARANTINED` → 按 `data.retry_after_ms` 等待。

### 3.8 ZmqTransport（已移除，2026-12）

Agent 链路已移除 ROUTER/DEALER。resident 单线程泵无法依赖后台 `qgw-zmq-io` 线程（VERIFY-5/6 观察到子线程饥饿）；同机改用 npipe，跨机使用 TCP 配合鉴权和失败封禁。ZAP 仅提供 IP 白名单，收益有限，而 pyzmq 的 Python 3.6 wheel 与 Windows Selector 事件循环增加了维护成本。保留本节编号，以免 §3.9 和 §3.10 的引用失效。

### 3.9 双优先级发送调度与通道模式（图 3）

```mermaid
flowchart LR
  subgraph MUX["multiplexed：单连接复用（Phase 1 用于 Agent 链路，Phase 2+ 用于策略链路）"]
    direction LR
    PH["生产者：回报 / RPC 响应 / 心跳"] -->|"push_hi"| HI["HI 可靠 FIFO<br/>deque，永不丢弃<br/>超过 hi_queue_max_bytes 即断开"]
    PL["生产者：Level-1 行情 / 资金持仓通知"] -->|"push_lo，key = symbol"| LO["LO 合并表<br/>OrderedDict：key → 最新帧<br/>原位 O(1) 覆盖，lo_max_keys 上限"]
    UNSUB["退订"] -->|"drop_lo(keys)"| LO
    HI -->|"永远优先"| WR["写出者<br/>按写缓冲水位调度"]
    LO -->|"仅当 HI 为空且缓冲浅"| WR
    WR --> CONN["单条 TCP 或 npipe 连接"]
  end
  subgraph SPLIT["split：双通道物理隔离（Phase 2+ 预留）"]
    direction LR
    TX["交易 / 控制 / 回报"] --> MAIN["主通道<br/>TCP 或 UDS<br/>只有 HI"]
    QX["Level-1 行情"] --> QCH["行情通道<br/>独立 TCP/UDS 订阅流或 ZMQ XPUB-SUB（〔P2+〕）<br/>主题 q.代码#124; 与 q.__hb__#124;"]
  end
```

| 维度 | multiplexed | split〔P2+〕 |
|---|---|---|
| 连接数 | 1 | 2（主通道 + 行情通道） |
| 队头阻塞防护 | 应用层双优先级：HI 先行，LO 合并 | 物理隔离；行情通道内部仍用 LO 合并 |
| 慢消费者行情 | 同 symbol 只保留最新帧 | TCP 流：同左；XPUB：超 HWM 丢弃 + 消费侧合并 |
| 适用 | Agent 上行链路（Phase 1）；同机/低带宽策略 | 跨机、大量行情的策略 |

```python
# qmt_gateway/transport/sched.py（Agent 侧使用单线程非阻塞 OutboundBuffer，见 §5.3a）
class DualPriorityScheduler:
    __slots__ = ("hi", "hi_bytes", "hi_max", "lo", "lo_max_keys", "coalesced", "lo_evicted", "_wake")
    def __init__(self, hi_max_bytes: int, lo_max_keys: int, wake: Callable[[], None]):
        self.hi: deque[bytes] = deque(); self.hi_bytes = 0; self.hi_max = hi_max_bytes
        self.lo: OrderedDict[str, bytes] = OrderedDict(); self.lo_max_keys = lo_max_keys
        self.coalesced = 0; self.lo_evicted = 0; self._wake = wake
    def push_hi(self, frame: bytes) -> bool:            # 返回 False = 超限（调用方在锁外断开）
        self.hi.append(frame); self.hi_bytes += len(frame); self._wake()
        return self.hi_bytes <= self.hi_max
    def push_lo(self, key: str, frame: bytes) -> None:
        if key in self.lo: self.coalesced += 1          # 原位覆盖，保持排队位置
        elif len(self.lo) >= self.lo_max_keys:
            self.lo.popitem(last=False); self.lo_evicted += 1   # 淘汰最老键并计数告警
        self.lo[key] = frame; self._wake()
    def drop_lo(self, keys: Iterable[str]) -> int:
        n = 0
        for k in keys:
            if self.lo.pop(k, None) is not None: n += 1
        return n
    def clear_lo(self) -> None: self.lo.clear()
    def pop_hi(self) -> bytes | None:
        if not self.hi: return None
        f = self.hi.popleft(); self.hi_bytes -= len(f); return f
    def pop_lo(self) -> bytes | None:
        return self.lo.popitem(last=False)[1] if self.lo else None    # OrderedDict 队首弹出 O(1)
    def has_hi(self) -> bool: return bool(self.hi)
    def has_lo(self) -> bool: return bool(self.lo)
```
* **复杂度陷阱**：不得用普通 `dict` + `next(iter(d))` + `del` 做队首弹出（CPython 删除首元素留空洞，连续弹出退化为 O(n²)）；`OrderedDict.popitem(last=False)` 与已存在键赋值均 O(1)。
* **原位覆盖保持位置**：热点标的不会被挤到队尾饿死，每个 key 每轮最多发送一次且总是最新值。
* `push_hi` **不在内部关闭连接**，只返回超限标志，由调用方在释放所有锁后断开（避免 §5.9 所述锁重入死锁）。

**TCP 写出协程（Gateway，单一唤醒事件，零 `create_task`/`asyncio.wait`）**：

```python
class TcpPeerSession(PeerSession, asyncio.Protocol):
    # pause_writing/resume_writing/push_*/close 都只调用 self._writer_wake.set()
    async def _writer_loop(self) -> None:
        t, s, o = self._transport, self._sched, self._opts
        high = min(o.lo_write_watermark, o.hi_write_watermark) - 1  # asyncio 在 size > high 才 pause，减 1 对齐 >= 水位
        t.set_write_buffer_limits(high=high, low=min(high, max(1, o.lo_write_watermark // 4)))
        while not self._closed:
            f = self._next_frame(t.get_write_buffer_size())
            if f is None:
                self._writer_wake.clear()
                if self._closed or self._next_ready(t.get_write_buffer_size()):
                    continue                              # clear 之后二次检查，防丢唤醒
                await self._writer_wake.wait()
                continue
            t.writelines((_LEN.pack(len(f)), f))
    def _next_frame(self, buffered: int) -> bytes | None:
        s, o = self._sched, self._opts
        if s.has_hi():
            return s.pop_hi() if buffered < o.hi_write_watermark else None
        if s.has_lo() and buffered < o.lo_write_watermark:
            return s.pop_lo()
        return None
```
* **HOL 消除论证**：HI 帧入队后，前方最多只有 `lo_write_watermark`（64 KiB）用户态缓冲 + `SO_SNDBUF`（256 KiB）内核缓冲；其余行情全部留在合并表中，HI 永远插到它们之前。
* 指标：`hi_backlog_bytes`、`lo_keys`、`coalesced_total`、`lo_evicted_total`、`hi_queue_delay_p99`。

---

### 3.10 Windows 命名管道传输（`npipe://`）

同机 Agent 不经 Winsock（因此不受 QMT `utils!isAllowedIP` Hook 影响）连接网关的零依赖通道，既可单独使用，也可作为 `gateway_fallback_urls` 的自动兜底（§5.12）。

#### 3.10.1 URI 与配置

* 唯一规范形 `npipe://./pipe/<name>`，`name` 匹配 `NPIPE_NAME_PATTERN = ^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$`（`re.fullmatch`；常量双端同步并纳入 T-CON-08 parity）。host 只允许 `.`：远程主机会走 SMB 并可能发送 NTLM 凭据，故拒绝；同时拒绝 `%?#;@\`、空白/控制字符、userinfo/port、非 `/pipe/` 前缀与路径分隔符。
* Gateway `Endpoint` 追加 `path`（管道名）与 `pipe_path`（`\\.\pipe\<name>`）；`validate_config` 对管道名 `casefold()` 去重（名字大小写不敏感，否则第二个端点会被自己的 `FILE_FLAG_FIRST_PIPE_INSTANCE` 拒绝）。
* `agent_listen.npipe`：`backlog`（预投递监听实例 1..16，默认 4）、`buffer_bytes`（4096..1048576，默认 65536）、`sddl`（空 = 自动 DACL）、`close_linger_ms`（优雅关闭写排空上限 100..30000，默认 2000）。
* 分帧：`PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT`，与 TCP 完全相同的 uint32_be 帧；读写切片 ≤ 64 KiB、每方向至多一个在途写。不使用 MESSAGE 模式（32 MiB 单条消息占用内核内存、且破坏 `OutboundBuffer` 的偏移续写）。

#### 3.10.2 Gateway：IOCP 反应器 + asyncio 适配器

不使用 `loop.start_serving_pipe`（Selector loop 上不可用，且无法设置 REJECT_REMOTE/DACL/预投递实例）。每个端点一个 `qgw-npipe-<name>` 反应器线程独占所有 Win32 句柄、overlapped op 与完成端口；loop 线程只经 `deque + 唤醒包` 投递命令（write/close/abort/kick/stop），反应器经 `call_soon_threadsafe` 回送事件，因此与 Selector/Proactor/uvloop 无关。`_NpipeStreamTransport(asyncio.Transport)` 让 `NpipePeerSession(TcpPeerSession)` 原样复用 HI/LO 写调度、慢消费者 abort、关闭前冲刷 HI 控制帧与统计。

| 规则 | 内容 |
|---|---|
| R1 | 已发起的 op 一直登记在 `_inflight`，直到其完成包出队（未设 SKIP_COMPLETION_PORT_ON_SUCCESS：同步成功也会投递完成包） |
| R2/R3 | 发起即失败（ReadFile 109、ConnectNamedPipe 232）与 `ERROR_PIPE_CONNECTED` 均无完成包，就地处理 |
| R4 | 唤醒包使用非 0 cookie、completion key 0（`_overlapped` 的 GQCS 遇 NULL overlapped 抛错；key 0 不会被误当句柄关闭） |
| R6/R7 | 仅反应器线程调用 Win32；CloseHandle 时允许仍有在途 op，其完成包照常到达 |
| 锚定不变量 | 先补位再交付/关闭：失败或断开的实例只在其替补实例创建后才关闭；关闭本进程最后一个实例前先无视退避强制补位一次，仍失败则把它留作 `_anchor_h`（不再读写，替补建成后才 CloseHandle），运行期名字恒由本进程 ≥1 个实例占住、不存在可被抢注的 0 实例窗口；万一实例数归零，重建时重新带 FIRST 标志，若被抢注则停止接入并经 `ServerTransport.alert_fn` 上报 CRITICAL `NPIPE_SQUATTED`（`GatewayApp` 接入 `AlertSink`） |
| 读额度 | `RX_CREDIT = 1 MiB`：反应器只写 `posted`，loop 只写 `consumed`；`pause_reading` 不再消费，额度耗尽即停止发起读（双重检查 `blocked` 防丢唤醒），asyncio pause 语义严格成立 |
| 读/EOF | EOF 只由 109/232/233/64 表示：成功读到 0 字节是对端的 0 长度写，重新发起读；带数据的 109 先投递尾包再 EOF；发起读即遇 EOF（R2）与完成包 EOF 同走 `pipe_eof`，暂停期间已缓冲的帧在 `resume_reading` 后先交付再 `eof_received`；非 EOF 读写错误以 `OSError(reason)` 传给 `connection_lost` |
| 写水位 | 适配器在缓冲 `>= high`（而非 asyncio 的 `> high`）时 `pause_writing`，与 `TcpPeerSession` 仅在 `< lo_write_watermark` 时发 LO 严格互补（恰好 64 KiB 不会卡死 LO）；`NpipePeerSession` 另登记 `hi_write_watermark` 唤醒，写完成跨越该水位时唤醒写协程 |
| 关闭 | 优雅关闭：取消读 → 排空写队列（`close_linger_ms` 超时转 abort）→ CloseHandle，**不** DisconnectNamedPipe（会丢弃已缓冲的 auth_fail/bye）；abort：CancelIoEx + DisconnectNamedPipe + CloseHandle |
| 停止 | stop_listen → 会话优雅关闭（grace）→ abort 剩余 → 反应器取消全部 I/O 并等待 `_inflight` 清空（≤5s，超时的 op 移入 `_LEAKED` 永久持有，宁泄漏不 UAF）→ 关闭端口 → join 线程 |

`start()` 在反应器线程启动前以 `FILE_FLAG_FIRST_PIPE_INSTANCE` 创建首实例：名字已被占用（ACCESS_DENIED）即 `ConfigError("npipe name ... already in use")`，fail-closed；`GatewayApp.start` 会释放此前已绑定的监听端点再抛出。`WinIocpBackend` 仅在 `transport/npipe_win.py` 的 `if sys.platform == "win32":` 块内使用 `_overlapped` 与私有 `ctypes.WinDLL(..., use_last_error=True)`（显式 argtypes/restype），由 `mypy --platform win32 src` 与 `typings/_overlapped.pyi` 类型检查（T-STA-11）。

#### 3.10.3 Agent：`SyncNamedPipeTransport`（内建 `_winapi`）

主后端是 CPython 内建（编进 python3x.dll）的 `_winapi` overlapped I/O，而非可能被嵌入式发行版裁掉的 `_ctypes.pyd`；不调 `builtins.open`（S1/S2 沙箱可用）、不 import `socket/select`（T-STA-10）。`pipe_io` 构造参数与 `set_default_pipe_io(factory)` 是跨平台测试接缝；非 Windows 且未注入时 `connect` 抛 `ConnectError` 并走正常退避。API 与 `SyncTcpTransport` 同形：resident 用 `recv_some`/`send_nonblocking`（零线程），bridge/direct 用 `recv_frame`（reader）与 `send_frame`（writer）并发（必须 `FILE_FLAG_OVERLAPPED`，同步句柄会串行化同一文件对象上的所有 I/O）。

| # | 3.6 `_winapi` 语义陷阱 | 规则 |
|---|---|---|
| W1 | `cancel()` 立即清 `pending`，内核可能尚未完成取消 | cancel 后必须 `WaitForSingleObject(op.event)` 确认完成才可丢弃 op |
| W2 | `GetOverlappedResult` 遇 109 抛异常 | 包装为 `PipeIoError(winerror)` 并映射 EOF（109/232/233/64） |
| W3 | 同步成功后直接 `getbuffer()` 抛 ValueError | 同步完成也先 `GetOverlappedResult(False)` |
| W4 | ReadFile 发起即失败直接抛 | 映射为 EOF/错误关闭 |
| W5 | 主线程 `WaitForMultipleObjects` 混入 SIGINT 事件 | 只用 `WaitForSingleObject` |
| W6 | 句柄关闭后 dealloc 仍释放 op | 顺序固定：cancel → 等待 → CloseHandle → 丢弃 |
| W7 | 每个 Overlapped 自带手动复位事件 | 无需另行管理事件 |

生命周期不变量：I1 句柄只在 `users == 0` 后关闭一次（`_enter/_leave` 引用计数，最后离开者回收）；I2 op 在内核确认完成前始终被 `_rx_op/_tx_op/_GRAVEYARD` 引用；I3 发起与登记在同一把锁内、关闭后不再发起；I4 每方向至多一个在途 op。`recv_some(0.0)` 超时不取消在途读，下一拍直接等待同一个 op；该 op 按发起时的 `max_bytes` 分配，超出本次 `max_bytes` 的字节暂存、下次优先返回；非我方 995 重新发起读；写在途超过 `io_timeout_s` → `send_timeout`。`send_frame` 是阻塞 sendall 语义：每片（含最后一片）都等到写完成才继续/返回（每片 `io_timeout_s` 零进展判 `send_timeout`），随后的 `close()` 不会截断已返回的帧。打开参数 `GENERIC_READ | FILE_WRITE_DATA`（`GENERIC_WRITE` 隐含 `FILE_CREATE_PIPE_INSTANCE`）与 `SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION`（伪服务端无法冒充 QMT 用户）；`PIPE_BUSY` 时以 ≤100ms 切片 `WaitNamedPipe`（不可中断、不传 0）后重试 CreateFile。

#### 3.10.4 安全

`PIPE_REJECT_REMOTE_CLIENTS` + DACL 拒绝 `NU` + Agent 只接受 host `.` 三层远程隔离；自动 SDDL `D:P(D;;GA;;;NU)(A;;GA;;;SY)(A;;GA;;;BA)(A;;GA;;;<网关运行用户 SID>)S:(ML;;NW;;;ME)`（用运行用户 SID 而非 OW，Medium 标签使网关是否提权不影响结果）；网关以服务账号等其他用户运行时用 `agent_listen.npipe.sddl` 覆盖并加入 QMT 运行用户（授予第三方请用 `0x12008b` 而非 `GA`，防植入伪实例）。句柄不可继承；`ACCESS_DENIED` 时 Agent 提示"运行用户或提权状态可能与 QMT 不一致"。

#### 3.10.5 跨平台可测性

`tests/agent/fake_npfs.py`（Py3.6 语法）是一份假 NPFS 内核：同时提供 Agent 侧 `FakeAgentPipeIo`（复刻 W1–W4）与网关侧 `FakeServerBackend`（IOCP 完成包语义），带配额的字节队列、`PIPE_BUSY`/`WaitNamedPipe`、抢注、断开、`force_pending`、`max_read_chunk` 半包、`delay_completion_ms`、`spurious_abort`、`cancel_stuck`、0 长度写、`fold_eof_tail`（109 携带尾包）等注入；每个 op 注册 `weakref.finalize`，内核仍持有时被回收即记为 UAF，Agent 带在途 op 关句柄、完成端口带未完成 op 关闭与句柄泄漏都会在 `assert_clean()` 中失败。Linux 跑全部 Fake 用例（T-NP-01..18），Windows CI 另跑真内核管道、Selector/Proactor 双 loop（T-NP-11）、200 次建连句柄数回归（T-NP-12）与 S1/S2 沙箱（T-NP-15）。实机准入：`tools/qmt_probe/probe_resident_init.py` 的 `(h) npipe_selftest` 在 QMT 进程内完成一次本地管道回环，PASS 后才能宣称"Hook 失效可由 npipe 兜底"；探针异常路径同样遵守 W6（未完成的 `ConnectNamedPipe`/读写 op 先 cancel → 等待 → `GetOverlappedResult` 再 CloseHandle，2s 内无法确认则连同句柄收入 `_PROBE_PARKED` 永不关闭）。

## 4. 协议层（Protocol Layer）

### 4.1 统一信封与线协议硬规则

| 键 | 类型 | 出现条件 | 语义 |
|---|---|---|---|
| `v` | int | 必填 | 协议主版本 `1` |
| `t` | string | 必填 | 消息类型（§4.3） |
| `ts_us` | int64 | 必填 | 发送方 Unix 微秒 |
| `id` | int64 | 握手、`rpc_req`、`rpc_resp` | `req_id`，每连接每方向从 1 单调递增 |
| `sid` | int64 | Gateway→Agent 的 `rpc_req` | 会话纪元 `link_epoch`（§5.5 栅栏） |
| `m` | string | `rpc_req` | 白名单方法名 |
| `aseq` | int64 | Agent→Gateway 可靠事件 | Agent 实例内严格递增 |
| `acc` / `seq` / `pseq` | string / int64 / int64 | 〔P2+〕面向策略的持久化事件 | 逻辑账户、账户序号、owner 前序号 |
| `p` | object | 可选 | payload |
| `e` | `{code, msg, data}` | 失败的 `rpc_resp`、`auth_fail` | 错误体 |

```python
class ErrorBody(msgspec.Struct, omit_defaults=True):
    code: str; msg: str = ""; data: Any = None

class Envelope(msgspec.Struct, omit_defaults=True):   # map 编码；未知字段忽略（前向兼容）
    v: int; t: str; ts_us: int
    id: int | None = None; sid: int | None = None; m: str | None = None
    aseq: int | None = None
    acc: str | None = None; seq: int | None = None; pseq: int | None = None   # 〔P2+〕
    p: msgspec.Raw | None = None          # 延迟解码：先看 t/m，再用对应 DTO Decoder 解 p
    e: ErrorBody | None = None
```

**线协议硬规则（语言中立，Rust 实现必须逐条遵守，§12）**：
1. 帧 = `uint32_be` 长度 + payload；禁止 pickle、Python repr 或任何语言私有格式。
2. JSON payload：UTF-8、无 BOM、**首字节必须为 `{`（无前导空白）**；MessagePack payload：**顶层必须是 map**，键只能是 str，禁止 ext/bin 类型。
3. 只使用 JSON 数据模型子集：对象（字符串键）、数组、字符串、int64、有限 float64、bool、null；**禁止 NaN/±Inf**。
4. 枚举为大写下划线字符串；错误码为 `E_*` 字符串（数值码见 §4.7）。
5. 时间戳全部 int64 且字段名带单位后缀：网关时间 `*_us`（Unix 微秒），交易所原生时间 `*_ms`。
6. 金额/价格在 Gateway DTO 中全部为 int64 `*_e4`；**仅** Gateway↔Agent 链路上 `place_order.price/volume` 与柜台观测（`Broker*` DTO）中出现 float，由 Gateway 在入口/出口一跳完成转换（§6.2）。
7. 接收方忽略未知字段；缺失必填字段 → `E_BAD_FRAME`（帧级）或 `E_INVALID_PARAM`（方法级）。

### 4.2 编解码协商

* Gateway↔Agent 默认 `json`（Agent 纯标准库），兼容 `msgpack`（Agent 能 `import msgpack` 时）。〔P2+〕Gateway↔策略默认 `msgpack`。
* 握手帧（`register`、`register_ack`、`auth_fail`）固定 JSON；`register.codecs` 给出偏好序，Gateway 取"服务端偏好 ∩ 客户端支持"的第一个写入 `register_ack.codec`，此后发送方使用协商编码。
* 接收方对每帧按首字节嗅探（`0x7B` → JSON；`0x80–0x8F/0xDE/0xDF` → msgpack；其他 → `E_BAD_FRAME` 断开），编码切换无竞态窗口。
* Agent JSON 编码：`json.dumps(obj, separators=(',',':'), ensure_ascii=False, allow_nan=False, default=_json_default).encode('utf-8')`；`_json_default` 见 §5.9。

### 4.3 消息目录（Phase 1：Gateway↔Agent 链路）

| `t` | 方向 | 优先级 | aseq | 说明 |
|---|---|---|:-:|---|
| `register` / `register_ack` | Agent→GW / GW→Agent | HI | | §4.4 |
| `auth_fail` | GW→Agent | HI | | 带 `e`，随后断开 |
| `bye` | 双向 | HI | | 优雅关闭 |
| `hb` | 双向 | HI | | §4.6 |
| `rpc_req` / `rpc_resp` | GW→Agent / Agent→GW | HI | | §4.5（`sys.ping` 双向可用） |
| `order_update` | Agent→GW | HI | ✔ | 柜台委托观测 `BrokerOrder` |
| `trade` | Agent→GW | HI | ✔ | 柜台成交观测 `BrokerTrade` |
| `order_error` | Agent→GW | HI | ✔ | `orderError_callback` → `BrokerOrderError` |
| `account_update` | Agent→GW | LO，key=`acct:<broker_account_id>:<type>` | | 状态型通知，只更新内存缓存 |
| `position_update` | Agent→GW | LO，key=`pos:<broker_account_id>:<type>:<symbol>` | | 同上 |
| `quote` | Agent→GW | LO（按 symbol 合并，批量成帧） | | Level-1 行情行（§12.6） |
| `ev_ack` | GW→Agent | HI | | `p:{aseq}` 累计确认 |
| `alert` | Agent→GW | HI | | 运维告警 |

Phase 1A 的 `order_update`、`trade` 和 `order_error` 载荷可携带字符串 `order_id`（宿主本地委托标识）。`order_error` 还可携带 `order_sys_id`（柜台委托标识）、`exchange`（市场）和 `insert_date`（`YYYYMMDD`）。这些字段可省略；成交与错单的去重仍基于回填前的归一化字段。

〔P2+〕面向策略的消息（`hello`、`ack`、事件推送、`replay_done` 等）见 §13.3.3。

### 4.4 握手与鉴权

#### 4.4.1 连接状态门

```
PREAUTH ──合法 register 且校验全部通过──▶ ACTIVE ──close / 心跳超时──▶ CLOSED
PREAUTH ──重复实例探测中──▶ PREAUTH_PENDING（≤500ms）──▶ ACTIVE 或 CLOSED
PREAUTH ──auth_timeout_ms 到期 / 非 register 帧 / 校验失败 / 第二次握手──▶ CLOSED
```
PREAUTH 期间最大帧 64 KiB；只接受 `register`；其他 `t` → `E_UNAUTHENTICATED` 后断开；**业务处理器从未被调用**（INV-11）。每连接只允许一次握手。

#### 4.4.2 口令（每主体独立，无共享口令）

```python
class Authenticator:
    def __init__(self, tokens: Mapping[tuple[str, str], str]):   # (kind, principal_id) → token
        self._tokens = dict(tokens); self._dummy = secrets.token_bytes(32)
    def verify(self, kind: str, pid: str, presented: str) -> bool:
        expected = self._tokens.get((kind, pid))
        exp = expected.encode() if expected is not None else self._dummy
        got = presented.encode("utf-8", "surrogatepass")[:1024]
        ok = hmac.compare_digest(exp, got)        # 未知主体也执行一次常量时间比较
        return ok and expected is not None
```
* 主体：Phase 1 为 `("agent", agent_id)`；〔P2+〕`("admin", token_name)`、`("strategy", strategy_id)`。配置校验：每个 token ≥32 字符且全局互不相同；不存在 `shared_token` 配置项（`forbid_unknown_fields` 直接拒绝）。
* 失败：随机延迟 200–500ms 后 `auth_fail{E_AUTH_FAILED}` 并关闭；计入 `auth_fail_ban`（§3.6）。日志（及〔P2+〕管理面）永不输出 token。

#### 4.4.3 `register`（Agent → Gateway）

```json
{"v":1,"t":"register","id":1,"ts_us":1764633600123456,
 "p":{"agent_id":"htsc-01","provider":"htsc","instance_id":"5f0c1e8a9b...","auth_token":"<token>",
      "accounts":[{"broker_account_id":"8880001","account_type":"STOCK"},
                  {"broker_account_id":"8880002","account_type":"CREDIT"}],
      "codecs":["json","msgpack"],"agent_version":"1.0.0","py_version":"3.6.8",
      "dispatch_mode":"resident","caps":["msgpack","get_market_data_ex","resident_pump"],"missing_api":[],
      "aseq_head":1834,"retx_low_aseq":1790,"retx_overflow":false,
      "active_quote_subs":["600000.SH","000001.SZ"],"whole_quote_active":false,
      "boot_us":1764630000000000,"host":"WIN-QMT-01"}}
```
注：线协议 v1 冻结（§12.1），`dispatch_mode` 与心跳 `mode` 仍为必填不透明字符串；当前 Agent 固定发送 `"resident"`，Gateway 仍接受历史标签（`"bridge"`/`"direct"`）以兼容旧版 Agent。

Gateway 按以下顺序校验，任一失败即 `auth_fail` 并关闭：

| # | 校验 | 失败码 |
|---|---|---|
| 1 | `Authenticator.verify("agent", agent_id, auth_token)`（口令与 `agent_id` 绑定） | `E_AUTH_FAILED` |
| 2 | `agent_id` 已配置且 `provider` 与配置一致 | `E_FORBIDDEN` |
| 3 | 上报账户集合 `{(broker_account_id, account_type)}` **精确等于** 配置中分配给该 `agent_id` 的集合（多报、少报、类型不符均拒绝；`e.data = {missing, unexpected}`） | `E_FORBIDDEN` |
| 4 | 该 `agent_id` 不在隔离期 | `E_AGENT_QUARANTINED`（`data.retry_after_ms`） |
| 5 | 重复实例探测（下节） | `E_DUPLICATE_AGENT_INSTANCE` |

#### 4.4.4 重复实例探测与翻动熔断（防互踢风暴）

```
on_register(new) 且 agent_id 已有 ACTIVE 会话 old：
  if new.instance_id == old.instance_id:          # 同一进程重连（旧连接已被它放弃）
      old.close("superseded"); 接受 new
  else:
      new.state = PREAUTH_PENDING
      pong = await old.rpc("sys.ping", timeout=0.5)
      if pong 成功:                               # 两个存活进程争抢同一 agent_id
          new: auth_fail(E_DUPLICATE_AGENT_INSTANCE); close
          alert(AGENT_DUPLICATE, CRITICAL, old=old.instance_id, new=new.instance_id, new_ip)
          # 绝不踢掉正常工作的旧会话
      else:                                       # 旧会话半开/已死
          old.close("replaced"); 接受 new
  每次 replaced/superseded 记入 flap[agent_id]；30s 内 ≥3 次 → 隔离 60s：
      该 agent_id 新 register 一律 E_AGENT_QUARANTINED；alert(AGENT_FLAPPING)；现存会话不受影响
```
**注册后短时掉线检测（#7，`link_churn`）**：仅 `tcp` 会话计数（`npipe` 永不计入）。已注册链路因网络级原因结束（`eof`、`hb_timeout` 或 `conn_error:*`；网关主动关闭如 `gateway_stop/bad_frame/duplicate_register/peer_bye/slow_consumer` 不计）且"注册→断开"存活 ≤ `short_lived_s`（默认 60s）记一次；`window_s`（180s）内累计 ≥ `threshold`（4）次 → `AGENT_LINK_CHURN`（ERROR，提示 QMT TCP 执法 `utils!isAllowedIP`、Hook 启动器与 `npipe://` 替代）。同一 agent `cooldown_s`（300s）内不重复告警，期间其短命掉线不再逐条发 `AGENT_OFFLINE`（合并计数记入下一条 `AGENT_LINK_CHURN`，或恢复逐条上报后首条 `AGENT_OFFLINE` 的 `data.suppressed_offline`，结清即清零、不跨轮次），保证 `recent_alerts` 不被刷屏；触发告警时清空已计入的掉线样本，故 `cooldown_s ≤ window_s` 时冷却期满后的孤立单次掉线不会被旧样本重复触发。执法掐线时 socket 通常先关闭（`on_disconnect`）再重连，故不经顶替计数；仅半开时才走翻动熔断，此时 `AGENT_FLAPPING` 在 TCP 下附同样提示。

效果：误用同一份 `agent.json` 的第二个终端被稳定拒绝（30s 重试一次），不会产生 200ms 级互踢，也不会反复触发 `register` 全量对账冲击柜台。

#### 4.4.5 `register_ack`

```json
{"v":1,"t":"register_ack","id":1,"ts_us":...,
 "p":{"session_id":"a-7f2c","link_epoch":7,"instance_gen":3,"codec":"json","last_aseq":1789,
      "hb_interval_ms":1000,"hb_timeout_ms":5000,"max_frame_bytes":33554432,"server_us":...,"node_id":"1"}}
```
`link_epoch`：每次接受 register 持久化 +1；`instance_gen`：见到新 `instance_id` 时持久化 +1（`ObsKey` 高位）；`last_aseq`：Gateway 已应用的该实例最大 aseq（新实例为 0）。

### 4.5 RPC 语义

* 请求方维护 `pending[id] = (future, method, deadline_mono)`；单 `Ticker` 扫描超时。响应可乱序，按 `id` 关联。
* 超时 → `E_TIMEOUT`；迟到响应丢弃并计数，**例外**：`place_order`/`cancel_order` 的迟到响应仍交给 OMS（幂等应用）。
* 会话关闭 → 全部 pending 以 `E_AGENT_OFFLINE` 失败；订单状态不因此改变（交给对账，§7.9）。
* Agent 链路在途上限 256：下单在落库前检查（§7.4），超限直接返回 `E_BUSY`，不落库。
* 默认超时：`place_order/cancel_order` 3s；`query_orders/query_trades` 10s；`query_positions/query_account` 5s；`get_instrument_detail` 5s；`get_market_data` 30s；`sys.*` 1s（重复实例探测固定 0.5s）。

### 4.6 心跳与判活

| 方向 | 间隔 | 超时 | payload |
|---|---|---|---|
| Agent→GW | 1000ms | 5000ms | `{aseq_head, retx_len, retx_overflow, disp_q, disp_busy_ms, gil_lag_p99_ms, last_cb_us, mode, degraded}` |
| GW→Agent | 1000ms | 5000ms | `{ack_aseq}` |

任何入站帧刷新存活；`Ticker` 每 500ms 扫描。`gil_lag`：Agent 心跳线程测量 `wait(1.0)` 的实际唤醒延迟，滑动 p99 >20ms 告警（§5.3）。

### 4.7 错误码（数值码 + 〔P2+〕REST HTTP 映射）

| code | 数值 | HTTP〔P2+〕 | 可重试 | 含义 |
|---|---|---|:-:|---|
| `E_BAD_FRAME` | 1000 | — | 否 | 帧/编码非法，随后断开 |
| `E_UNSUPPORTED_VERSION` | 1001 | — | 否 | |
| `E_UNAUTHENTICATED` | 1002 | 401 | 否 | 未握手即发业务帧（〔P2+〕REST 缺令牌） |
| `E_AUTH_FAILED` | 1003 | 401 | 否 | |
| `E_FORBIDDEN` | 1004 | 403 | 否 | 账户/方法/角色无权限；Agent 账户集合不符 |
| `E_INVALID_PARAM` | 1005 | 422 | 否 | 参数校验失败（不落库） |
| `E_METHOD_NOT_FOUND` | 1006 | 404 | 否 | 非白名单方法 |
| `E_TIMEOUT` | 1007 | 504 | 是 | 结果未知 |
| `E_BUSY` | 1008 | 429 | 是 | 在途/队列上限 |
| `E_SESSION_CLOSED` / `E_SESSION_EXPIRED` / `E_SESSION_REPLACED` | 1009–1011 | — | 是 | |
| `E_PAYLOAD_TOO_LARGE` | 1012 | 413 | 否 | 结果超过帧上限 |
| `E_DUPLICATE_AGENT_INSTANCE` | 1013 | — | 否（30s 后再试） | 同 `agent_id` 已有存活实例 |
| `E_AGENT_QUARANTINED` | 1014 | — | 是（按 `retry_after_ms`） | 翻动熔断中 |
| `E_TOO_MANY_CONNECTIONS` | 1015 | 503 | 是 | |
| `E_NOT_FOUND` | 1016 | 404 | 否 | 资源不存在（服务接口查询；〔P2+〕REST） |
| `E_INTERNAL` | 1099 | 500 | 视情况 | |
| `E_UNKNOWN_ACCOUNT` | 2001 | 404 | 否 | |
| `E_AGENT_OFFLINE` | 2002 | 503 | 是 | |
| `E_ACCOUNT_NOT_READY` | 2003 | 503 | 是 | 对账中 |
| `E_AGENT_DEGRADED` | 2004 | 503 | 是 | |
| `E_SAFE_MODE` | 2005 | 503 | 否 | 持久化故障，拒绝新单 |
| `E_UNSUPPORTED_QUOTE_LEVEL` | 2101 | 400 | 否 | 请求 `LEVEL_2`（RB §1.7 的 `ERR_UNSUPPORTED_QUOTE_LEVEL`） |
| `E_QUOTE_SOURCE_UNAVAILABLE` | 2102 | 503 | 是 | 无可用行情源 Agent |
| `E_IDEMPOTENCY_CONFLICT` | 3001 | 409 | 否 | 同 cid 参数不同 |
| `E_ORDER_NOT_FOUND` | 3002 | 404 | 否 | |
| `E_ORDER_TERMINAL` | 3003 | 409 | 否 | 对终态订单撤单 |
| `E_RISK_PAUSED` | 4001 | 409 | 是（瞬时，不落库） | Kill Switch |
| `E_RISK_RATE` / `E_RISK_CANCEL_RATE` | 4002 / 4012 | 429 | 是（瞬时，不落库） | 频率 |

**订单拒绝原因码**（出现在 `OrderSnapshot.reject_code`，不是 RPC/HTTP 错误）：`E_NOT_DELIVERED`(3101)、`E_DEADLINE_EXCEEDED`(3102)、`E_QMT_EXCEPTION`(3103)、`E_QMT_REJECTED`(3104)、`E_QMT_CANCEL_FAILED`(3105，撤单结果)、`E_RECON_NOT_FOUND_EOD`(3106)、`E_MANUAL_RESOLVED`(3107)、`E_QMT_API_UNAVAILABLE`(3108)、`E_EOD_EXPIRED`(3109)，以及决策类风控码 `E_RISK_BLACKLIST`(4003)、`E_RISK_NO_REF_PRICE`(4004)、`E_RISK_NOTIONAL`(4005)、`E_RISK_QTY`(4006)、`E_RISK_PRICE_BAND`(4007)、`E_RISK_DAILY_BUY`(4008)、`E_RISK_EXPOSURE`(4009)、`E_RISK_MARGIN_RATIO`(4010)、`E_RISK_OPEN_ORDERS`(4011)。

### 4.8 Agent→Gateway 可靠事件（aseq）

1. **范围收敛**：只有 `order_update`、`trade`、`order_error` 分配 aseq 并进入 `RetxBuffer`；资金/持仓通知为 LO 状态型消息，不刷盘、不重传（对账时全量刷新）。
2. **RetxBuffer**：`collections.deque(maxlen=4096)`（约 <2 MiB）。追加时若队满且最旧条目尚未被确认 → 置 `retx_overflow=True`（register/hb 上报），Gateway 据此强制全量对账。
3. **原子入队**：`emit_lock` 保护「aseq 分配 + RetxBuffer 追加 + 当前连接 live 判定 + 入该连接 HI 队列」，并与「重注册后重传入队 + 置 live」互斥，保证每条连接上可靠事件严格按 aseq 升序（锁序与死锁规避见 §5.9）。
4. **确认**：Gateway 每应用 128 条可靠事件发一次 `ev_ack{aseq}`，并在每个 `hb` 携带 `ack_aseq`（无独立定时器）；Agent 据此把 `aseq ≤ ack` 视为已确认（`retx_low_aseq` 前移）。
5. **重连**：`register_ack.last_aseq = L` → Agent reader 在处理任何后续帧前，于 `emit_lock` 内把 RetxBuffer 中 `aseq > L` 的事件按序入新连接 HI 队列并置 live。因此 Gateway 随后收到的任何 `rpc_resp`（含对账查询结果）都排在重传事件之后（对账屏障，§7.9）。
6. **Gateway 去重**：`aseq ≤ last_aseq` 丢弃；`aseq > last_aseq + 1`（仅溢出后可能）照常应用 + `needs_full_recon` + 告警。`agent_ingest.last_aseq` 与业务效果在同一 UoW 中提交（恰好一次效果）。
7. Agent 进程重启 → 新 `instance_id`、aseq 从 1 开始；旧实例未送达的事件由对账补齐。

---

## 5. 执行调度层（qmt_agent，大 QMT 内置 Python 3.6）

### 5.1 大 QMT 内置 Python 运行机制（设计依据）

| # | 事实 / 假设 | 设计应对 |
|---|---|---|
| F1 | 策略文件运行在 QMT 客户端进程内嵌 CPython 3.6（win_amd64）；生命周期 `init(C)`、`handlebar(C)`、`stop(C)` | `init` 中启动 Agent 且 <5ms 返回；`stop` 中非阻塞关闭 |
| F2 | 交易回调 `account_callback / order_callback / deal_callback / position_callback / orderError_callback` 需在 `init` 中对每个资金号 `C.set_account(acc)`【VERIFY-16】 | 按配置逐一 `set_account` |
| F3 | handlebar、交易回调、行情回调、`run_time` 定时回调由 QMT 在 **同一策略线程（M 线程）串行** 调用【VERIFY-1】 | 回调内只做规范化 + 入队（目标 ≤50µs），绝不做网络 I/O；线程一致 ≠ 交易上下文可用（帧局部 ContextInfo，见 F11） |
| F4 | `passorder/cancel/get_trade_detail_data/...` 注入在策略模块全局命名空间，被 import 的包不可直接访问【VERIFY-2】 | 入口模板 `qmt_agent.boot(ContextInfo, cfg, globals(), ...)` 传入策略命名空间，由 `ApiResolver` 按 G（含 builtins 回退）/C/CTX/X 层解析（§5.11） |
| F5 | `passorder(opType, orderType, accountid, orderCode, prType, price, volume, strategyName, quickTrade, userOrderId, C)` 无同步委托号；`userOrderId` 回显为委托/成交对象的 `m_strRemark`【VERIFY-3】 | broker_tag 认领（§6.6）；下单 RPC 成功仅表示"已交给 QMT" |
| F6 | `quickTrade=2` 在回调/定时器/非 handlebar 上下文立即下单【VERIFY-4】 | 固定传 2 |
| F7 | 非 M 线程调用 QMT API 的线程安全性未文档化；实测子线程只能捡漏调度（忙时饿死 3s+）【VERIFY-5 已证伪，#8】 | 唯一执行模型 `resident`（§5.3a：`init`/boot 线程单线程泵，零自建线程）；历史 `bridge` \| `direct` 已移除 |
| F8 | 宿主只在回调期间持有 GIL【VERIFY-6 已证伪：`gil_lag_p99=3308ms`，#8】 | resident 单线程模型不创建子线程；心跳 `gil_lag_p99_ms` 字段改报泵拍抖动 p99 |
| F9 | 同一 QMT 进程内重启策略会重新执行模块，旧运行时/旧 socket 仍存活【VERIFY-7】 | 进程级注册表 `sys._qgw_agents[agent_id]` + 代数租约 `sys._qgw_lease`（§5.3a、§5.10） |
| F10 | `C.run_time(funcName, period, startTime)` 最小周期为秒级【VERIFY-8】 | 仅作 `resident_driver="timer"` 显式 `timer_fallback="run_time"` 的宿主回调安全网（沿用 `qgw_bridge_tick` 名称）；历史 bridge 模式已移除 |
| F11 | 宿主 G 层交易族（无 C 形参的 `get_trade_detail_data`、`get_unclosed_compacts`、`can_cancel_order` 等）调用时沿当前 Python 调用栈查找策略上下文：参考实现（`qmttools.functions.fetch_ContextInfo`）逐帧扫描 `f_locals` 的直接值并按类型匹配，找不到即 `AttributeError: 'NoneType' object has no attribute 'request_id'`。`init/after_init/handlebar(ContextInfo)` 入口天然满足；变参 `schedule_run`/`run_time` 回调仅把上下文放在 `*args` 元组、实例属性或字典中时不满足（#30）；#25 P0-4 与 CFQUANT_LITE 因调用帧持有直接局部而成功。原生扫描深度、名称/类型判据及实盘额外限制以 VERIFY-25 为准【VERIFY-25】 | timer/run_time 拍由 `TimerDriver` 校验回调 `args[0]`（与 boot C 同类型才采用，否则回退 boot C），`RealQmtBackend._invoke` 在冷/缓存两条宿主调用路径的同一帧绑定直接局部 `ContextInfo`；engine 与 blocking/manual 不绑定；仍命中 → `TIMER_TRADE_CONTEXT_UNAVAILABLE`，改用 blocking |

### 5.2 单线程执行模型与连接代际

Agent **零自建线程**（由静态契约 T-STA-14 守卫）：所有建连、收帧、解码、RPC 执行、回调缓存/pull-diff、行情、下载步进、心跳与日志刷盘均由 `ResidentPump` 在策略 boot/M 线程上完成（日志写入内存环同步完成，文件由 `InlineRedactingHandler` 缓冲并分片落盘）。

| 角色 | 运行上下文 | 职责 |
|---|---|---|
| **M / boot 线程（`ResidentPump`）** | `init`（blocking）、调用方（manual）或 `schedule_run`/`run_time`/`handlebar`（timer） | 建连/非阻塞步进建连、`recv_some` + `FrameDecoder`、`OutboundBuffer.flush_nonblocking`、RPC 优先级堆就地执行、心跳与抖动观测、callback cache / pull-diff、行情/下载/孤儿退订/日志落盘 |
| **宿主回调钩子（`on_*`）** | QMT M 线程 | 纯 Python 规范化 + 无锁收件箱入队（目标 ≤50µs），绝不做网络 I/O 或宿主调用 |
| **外线程 `stop()`** | QMT UI/重跑线程 | 仅撤租约 + 关传输唤醒 `recv_some` + 分离日志；宿主机退订与 finalize 交由 M/boot 线程完成（§5.3a） |

```python
class Conn(object):                       # 一条连接 = 一个代际，所有连接态挂在它上面
    __slots__ = ("gen", "transport", "sched", "sid", "live", "closed", "codec",
                 "max_frame_bytes", "last_rx_mono", "session_id", "instance_gen", "acked", "started_mono")
    # sid=0 直到收到 register_ack；sched 为该连接专属的单线程 OutboundBuffer
```
* **代际隔离**：每条连接拥有独立的 `SyncTransport` 与 `OutboundBuffer`；断线时同步清空 `link.current`、置 `conn.live=False / conn.sid=0`、关闭 transport 与 buffer，并调用 `dispatcher.on_conn_lost(conn.gen)` 取消该代际尚未执行的排队请求。
* RPC 响应绑定其请求所属 `conn`：完成时若该连接已不是当前 live 连接 → 丢弃响应（结果保留在投递日志，§5.5）。

### 5.3 调度模型：`resident`（唯一）

Agent 仅保留单线程 `resident` 调度模型（§5.3a），通过 `resident_driver` 选择三种驱动：

| 驱动（`resident_driver`） | 入口行为 | 延迟 | 适用 |
|---|---|---|---|
| `blocking`（默认） | `init(C)` 调用 `rt.run_forever()` 阻塞泵循环 | 帧到达即唤醒 `recv`，下单 RPC 往返 < 10ms | 大 QMT 生产默认形态（Issue #4/#5） |
| `manual` | `init(C)` 返回，由调用方/测试逐拍调用 `rt.pump_once(timeout_s)` | 取决于调用节奏 | 离线单测与自定义驱动 |
| `timer` | `init(C)` 注册 `schedule_run` 后返回（<5ms），由宿主定时拍驱动 `ResidentPump.step` | 约 15.6ms 量化周期（5ms 软预算） | 同终端多策略协作（Phase 1B，§5.3a） |

* **历史模式已移除（T-23）**：配置中显式指定 `dispatch_mode: "bridge"` 或 `"direct"` 会在启动期 fail-closed 报错 `AgentConfigError`；`dispatch_mode` 缺省或 `"resident"` 均合法。已移除的旧配置键（`subscribe_thread`、`gil_switch_interval_s`、`bridge_*`、`download_thread`、`dispatch_hang_ms`）被静默忽略并在 `start()` 记录单条 `WARNING`。
* **无方法级 `affinity` / `QMT_API_LOCK` / `sys.setswitchinterval`**：全部宿主 API 都在 pump 线程串行执行。
* **优先级堆（小者先执行）**：`0 cancel_order` < `1 place_order` < `2 query_* / get_full_tick / get_etf_iopv` < `3 subscribe_* / get_instrument_detail / refdata` < `4 get_market_data`。

### 5.3a 常驻单线程泵：`resident`（Issue #4 + #5，唯一执行模型）

实测（#8）大 QMT 宿主 C++ 会长时间持有 GIL，唯一可靠被调度的是 `init(ContextInfo)` 线程。默认 blocking 驱动在 `init` 中调用 `rt.run_forever()`，直到 stop 或被新代顶替；该路径的所有职责由 `qmt_agent/pump.py` 的 `ResidentPump` 在该线程上单线程完成：

* **零自建线程**：不创建任何后台工作线程，日志使用同步 `InlineRedactingHandler`（内存在线写入，文件由泵分片刷盘），下载始终在泵的杂务阶段步进；`zmq+tcp://` 已移除并在配置期直接拒绝。由静态契约 T-STA-14 与单测共同守卫。
* **收发仍是纯 socket**：`select.select(..., 0)` 只用于非阻塞建连完成判定（P0-11，T-STA-12）。blocking 驱动中，每拍 `sock.settimeout(wait)` + 单次 `recv(65536)`（帧到达内核即返回），随后 `recv_some(0.0)` 非阻塞收干（每拍 ≤2MB）；`FrameDecoder` 增量拼帧、逐帧 `pop_frame()`（`register_ack` 先抬高 `max_frame_bytes` 再取下一帧），半包跨拍保留、永不为半包阻塞，半包 `io_timeout_s` 无进展判 `partial_frame_timeout` 断连。发送走 `OutboundBuffer`：HI FIFO（register/rpc_resp/可靠事件/hb/alert，溢出契约同线程版调度器）+ LO 合并（行情/状态，仅在 HI 空且无在途半帧时编码），`settimeout(0.0)` + 单次 `send()` 记录在途帧偏移，`io_timeout_s` 零进展判 `send_timeout`；有待发字节时下一拍 `recv` 等待收紧到 2ms 防全双工死锁。建连 `connect(timeout=min(1.0, io_timeout_s))`，断线退避按 ≤0.2s 切片休眠以便 `stop()`/重跑及时生效。
* **一拍顺序**：租约栅栏 → 断线且退避到期则建连并发 `register` → 自适应等待 `recv` 并收干 → **再次租约栅栏** → 逐帧处理（控制帧与 `needs_api=False` 的 `sys.*` 就地执行，`sys.ping` 永不饿死；业务 RPC 校验 + 投递日志后入优先级堆）→ **收干之后**判心跳超时并按期发 hb（慢调用期间到达的网关 hb 已在内核缓冲中，不会误判断连）→ flush → 按优先级执行 RPC（prio≤1 每拍 ≤32 个/100ms，每笔下单/撤单后立即 flush 响应、立即拉 cache、非阻塞收包让新到的撤单插队；prio 2 每拍 ≤16 个/40ms；prio≥3 每拍 ≤1 个，交易刚发生或突发拉取到期时最多推迟 200ms）→ hook 收件箱 + `get_*_callback_cache` 排水 → 交易 pull-diff（到期账户）→ 行情 → 堆空时做下载步进/孤儿退订/console/延迟告警 → flush。
* **自适应等待**：有就绪工作 0；有待发字节 2ms；下单/撤单后 5s 内或突发拉取（+15/+40/+100ms）待执行为 HOT 20ms；存在 10s 内活跃的非终态委托（`_hot_orders`，终态同时清 remark 与 sysid 两个键）为 WARM 50ms；否则 IDLE `pump_interval_s`（默认 0.2s）；并夹紧到 hb/行情轮询/pull-diff/退避/半包超时的下一到期时间，下载步进到期时间仅在 RPC 堆为空时计入；延迟告警每拍排空，重型 RPC 被推迟期间不会 0ms 空转。
* **代数租约（防双泵）**：`sys._qgw_lease[agent_id] = {gen, stop_gen, lock}` 挂在 `sys` 上（策略重跑重新执行模块、单文件包 SHA 变化弹出 `sys.modules["qmt_agent*"]` 都不会重置），`gen`/`stop_gen` 只增不减。`boot()` 发现旧实例时 **先** `revoke_lease` 再 `old.begin_shutdown("reboot")`（关闭旧 socket，使网关先看到 EOF，旧泵绝不会应答重复探测 `sys.ping`），随后新实例 `claim_lease`；若首次注册仍撞上 `E_DUPLICATE_AGENT_INSTANCE`，在本进程刚顶替前任的前提下只快速重试一次（0.5s 而非 30s）。注册表清理与 `shutdown(agent_id, reason, rt=...)` 均为 CAS（仅当 `reg[agent_id] is rt` 才弹出），陈旧 `stop()` 不会误杀新一代。
* **停止与自愈**：`stop()` 可能来自其他线程（UI）：只做 `revoke` + 关闭传输唤醒 `recv`（`OutboundBuffer.close()` 跨线程只置 `closed` 标志，容器由泵线程 `reset_owner()` 清理；`drop_quote_lo` 在 `emit_lock` + 缓冲内部锁下执行），**不**把活跃行情订阅提前扔进孤儿账本；收尾（断连、在 M 线程上按 `quote_release_budget_ms` 退订并回收同 `C` 孤儿、仅超预算部分记账、日志全量落盘关闭、CAS 出注册表）由泵线程在 `finalize()` 自身完成；未在运行的实例由 `begin_shutdown` 就地收尾。入口模板 `stop(ContextInfo)` 调用 `qmt_agent.stop_strategy(ContextInfo, agent_id, rt=_RT)`：`ContextInfo` 与 `_RT` 绑定的不一致且该代启动不足 10s 时视为延迟到达的旧 `stop` 并忽略（不误杀新一代），超出窗口则告警后照常停止（不依赖 pybind 包装对象的身份稳定性，探针 (e) 打印 `same_context_object` 供实机确认）。**先停后贴**：`begin_shutdown` 把 `last_rt`/`last_stop_mono` 记入 `sys._qgw_lease`，若 `stop()` 已弹出注册表而旧泵仍在慢调用中（或 10s 内刚停），新 `boot()` 依然解绑前任日志句柄（仅小批量刷盘，不阻塞 `boot`）并启用一次 0.5s 的 `E_DUPLICATE` 快重试。单拍异常只捕获 `Exception`：毒化当前连接（帧边界不可信）后继续，60s 内超过 10 次则响亮停止；`KeyboardInterrupt/SystemExit` 等 `BaseException` 从不吞掉。
* **交易回报双路径（#5）**：`trade_callback_mode` 默认 `hybrid`（resident 下），启动调用 `set_auto_trade_callback(True)`；每个活跃拍排水三个 `get_*_callback_cache`（权威保底，`ordererror` 支持 `(orderArgs, errMsg)` 二元组/dict/对象，单拍最多处理 200 条）；hooks 为机会主义快路径：可能从不派发、可能在宿主调用内同线程重入、也可能由宿主线程在 `recv` 释放 GIL 时派发，因此 hook 内只做纯 Python 规范化 + `deque.append` + 置脏标志，绝不碰 socket/`emit_lock`/宿主 API。`cache_poll` 模式下交易 hook 只唤醒泵，cache 为唯一事件源。
* **交易 pull-diff（Issue #4，`qmt_agent/pulldiff.py`，`trade_pull_mode="auto"` 为 resident 默认）**：sim 柜台 `get_*_callback_cache` 恒空、hook 在 resident 下不保证派发，故泵按账户对 `get_trade_detail_data(acc, type, "ORDER"/"DEAL")` 做快照比对并合成 `order_update`/`trade`。
  * **独立计时器**（与拍数解耦，`sys.ping` 压测不放大宿主调用）：HOT `trade_pull_hot_ms`=20（该账户下单/撤单后 5s 内；首拉在 RPC 后 +15ms，绝不在 0ms 内联拉取）→ OPEN `trade_pull_open_ms`=80（baseline 存在 48/49/50/51/52/55 未终态单，不依赖 `_hot_orders` 10s 过期，被动成交最坏 ≈ 80+16.6+2ms < 200ms 守住 VERIFY-103）→ IDLE `trade_pull_idle_ms`=300；实际间隔 ≥ 5×单次拉取耗时 EWMA（占空比 ≤20%；seed/延迟 seed 冷扫描不计入 EWMA），EWMA>20ms 限频告警 `TRADE_PULL_SLOW`。链路非 live 时暂停（不撑 RetxBuffer），同实例重连沿用 baseline、不重新 seed。
  * **两级快路径**：ORDER 先读 11 个原始字段为指纹，指纹未变直接跳过 `normalize_order`；diff 状态为 `(status, 成交量, 剩余量, traded_amount, traded_price, cancel_info)`（同量补额也会发出）；DEAL 以强 `trade_id` 指纹跳过已见行；pull 从不回填合约名（不调 `get_instrument_detail`）。
  * **键**：委托 `(insert_date, 交易所, sysid 或 "R:"+remark)`（无 sysid 的 57 废单经 remark 键发出；48→50 拿到 sysid 时 `R:` 槽位迁移为 sysid 槽位）、成交 `(trade_date, 交易所, trade_id, sysid)`；含日期防跨夜 sysid 复用，日期翻转后仅清理**已从快照消失**的旧日期键，空快照 `[]` 与宿主异常永不清 baseline。匿名成交按单次快照 `(sysid, SYNTH 基)` 计数编号 `SYNTH:…[:n]`，与 `query_trades` 一致；规范化统一传 `fallback_account_type`=配置类型。
  * **红线**：`trade` 只来自真实 DEAL 行，**绝不**由 `ORDER.traded_volume` 增量捏造；pull 从不发 `order_error`。
  * **push 优先（抑制接管）**：pull 发射不经 hook/cache 2 槽信用表（避免 `"pull"` 与 `"cache"` 撞槽）；任一 hook/cache 事件发出即把该账户标为 `push_active` 并把该状态记为"已发"。`push_active` 账户上 pull 只做补洞：快照状态与已发状态不同且**持续** `trade_pull_gap_grace_s`=3s（期间已发状态未变）才发一次，陈旧快照（如 cache 已发 `50->51->50` 而快照短暂停在 51）永不发出；强键成交同理 3s 后补洞，弱键（SYNTH）成交在 push 账户上一律交网关对账。pull 发出的强键成交写入共享强键 LRU（任何 `trade_callback_mode` 均生效，含 `hooks`），切换窗口内随后到达的 hook/cache 副本被抑制（反之亦然）；同态委托一次性重复由网关 `visible_diff` 幂等吸收。
  * **身份归并**：委托键 `(insert_date, 交易所, sysid 或 "R:"+remark)`；push 委托按 `(交易所, sysid)` 归并到 pull 键（缺交易所时仅全市场唯一命中才归并，缺 `insert_date` 的槽在 pull 首见完整键时迁入），remark 只归并到**尚无 sysid 的占位键**（大 QMT 原生策略把 `strategyName` 写入所有委托的 remark，绝不把同 remark 的另一笔单当作同一单）。`R:remark -> sysid` 迁移只退役 pull 见过且已离开快照的占位槽、**不继承**其已发状态，同态补合同号（`50(None) -> 50(sysid)`）照常发出。push 成交按 `(trade_date, 交易所, trade_id, sysid)` 记录（空字段为通配，缺日期的记录不跨越当前成交日，换日即清理），跨夜复用编号或沪深撞号的成交绝不被吞。
  * **seed**：blocking/manual 在 `_start_resident()` 中、timer 在 after_init 或首拍，均在 `set_account` 之后、首次建连之前同步全量吸收（不发事件，此时网关不可能下单）；某账户失败则后续到期时重试，且 `m_place_order` 在 `passorder` 前登记的本地 `broker_tag`（`local_placed_tags`）在延迟 seed 时照常发出、绝不吸收（建连后至延迟 seed 完成前的外部人工单会被吸收，由网关 T1/T2 对账覆盖）。本地登记的 tag 在 `trade_pull_place_unseen_s`=10s 内仍未出现在 ORDER 快照 → 一次 `PLACE_NOT_SEEN` WARNING（仅告警，不改订单状态）。
  * 单账户/单数据类型/单行异常均就地隔离并限频告警 `TRADE_PULL_ERROR`/`TRADE_PULL_SEED_FAILED`，绝不冒泡到泵拍（否则会毒化连接）。`sys.info.trade_pull` 报告 `seeded/push_active/pulls/host_calls/emits_*/gapfills/open_orders/cost_ms_ewma` 等计数。
* **去重（hybrid 与 resident 通用）**：委托是**可回访状态机**（撤单被拒 `50 -> 51 -> 50`、`55 -> 52 -> 55`），因此委托不再用全生命周期集合去重：身份 `("O", 账户, 类型, 交易所, sysid 或 "R:"+remark)` 下按 `(来源, 身份)` 只丢弃**同源连续重复**的完全相同快照 `(status, 成交量, 剩余量, cancel_info)`，跨源（hook vs cache）同一迁移经信用表 1:1 抵消；成交强键 `("D", 账户, 类型, 交易所, trade_date, trade_id, sysid)`（含成交日，与网关 `ux_trades_key` 一致，柜台次日复用编号不被误抑制）、废单强键 `("E", 账户, 类型, remark, err_msg[:120])` 走 8192 LRU；弱键（sysid 与 remark 皆空的委托、空或 `SYNTH:` 成交号、无 remark 的废单）只走 **跨源信用表**。信用表每条信用带**独立过期时间**（`deque` 存 `now + 15s`，泵空闲时分批清理），同源周期性事件不会无限续期陈旧信用；同源的两笔相同事件（同秒同价同量两笔分笔、两笔无 remark 的相同拒单）全部发出、绝不吞事件。
* **行情双路径**：`subscribe_quote` hook 规范化后连同 hook 时间戳入收件箱（hook 内不写共享状态，泵在确认仍订阅后才记录时间戳，避免并发退订后"复活"）；`get_full_tick` 按 `quote_poll_interval_s`（默认 0.2s）轮询保底，跳过 2s 内收到过 hook 的标的，每片 ≤100 只、单拍 ≤15ms 轮转；整市场订阅仅轮询显式 `filter_symbols`，整市场 hook 批次经裸代码映射 + 过滤产出行后才为**被关注标的**记录 hook 时间戳与指纹（绝不为 2.6 万只未过滤代码建表）。指纹为 `row[1:]`（除标的外全部字段），未变化不发送；新订阅、退订、整市场释放（`codes=[]`）/缩窄过滤集以及重连 `register_ack` 时清空相应指纹（并丢弃排队中的旧行），新会话/重订阅必得最新快照。
* **心跳**：协议不变，`HbAgentDTO.gil_lag_p99_ms` 填泵拍抖动 p99（`recv` 超时的实际等待 − 计划等待，滚动 120 拍），另附 `pump_jitter_p99_ms`、`mode="resident"`、`disp_q`（堆深）、`disp_busy_ms`（上次 hb 以来最长 RPC 耗时）；p99 > 500ms 时每 10s 至多一次 `PUMP_JITTER` 告警。宿主调用耗时 ≥ `dispatch_slow_ms` 立即发 `DISPATCH_SLOW`。
* **第零步实机验证**：`tools/qmt_probe/probe_resident_init.py` 在真实终端阻塞 `init` `DURATION_S`（默认 300s），验证 (a) 泵拍抖动、(b) 无强制中断、(c) handlebar/`run_time` 是否仍派发、(d) 行情回调 vs `get_full_tick`、(e) `stop()` 线程与重跑代数、(f) 回调缓存形态与是否破坏式读取、(g) 常用宿主调用耗时基线，输出 `[PROBE_RESIDENT] ===== SUMMARY` 块回贴 Issue #4。

#### Phase 1B：协作定时驱动（显式 `resident_driver="timer"`）

`init` 在安装定时器后返回（本地目标 <5ms）。默认仍为 blocking；手工驱动沿用 `pump_once`。定时器固定使用 boot 的 C 层 `schedule_run`，首选 datetime + timedelta，10ms 请求在华泰实测约 15.6ms。安装失败时默认按 `is_last_bar() is True` 门控 handlebar，距上拍至少半个估计周期；缺少 API 时须见过定时器拍才允许辅助。显式 `run_time` 降级沿用宿主回调名 `qgw_bridge_tick`（历史名称，宿主 ABI 保留）；after_init 可重试安装一次。基线见 §18.3。

* **预算与互斥**：所有 resident 驱动先尝试进程门，重入或并发直接跳过。timer 的 `ResidentPump.step` 用 5ms 软预算：步进建连 → 零等待收包、逐帧处理 → 判活/心跳 → flush → RPC → 交易/行情/杂务 → flush。在截止前，每拍 RX/TX 各最多 256 KiB；连续服务时 32 MiB 帧传输约 2s。prio≤1 至少前进一项，至多 8 项；prio2 至多 4 项；prio≥3 至多 1 项，需 ≥3ms 余量且距上笔交易 RPC ≥200ms，连续推迟 500ms 后强制放行。单次宿主调用不可抢占。进程内 Agent 占用达到 50ms/100ms 窗时，拍仍处理连接、优先交易及其收件箱，跳过行情、杂务和低优先级 RPC。
* **建连**：默认强制非阻塞。TCP 每个 socket 仅调用一次 `connect_ex`，之后用零超时 select 的可写/异常集与一次 `SO_ERROR` 判断；已挂起时先查就绪再查 deadline。npipe 每拍一次 CreateFileW，先尝试再判 BUSY 超时，无网络模块、无 WaitNamedPipe；断开时保留既有重叠 I/O 取消和完成确认。退避、前任沉降和异常退避均以时间戳推进。
* **饥饿与长拍**：tick_gap 从拍开始到下一拍开始，反映定时保真度；idle_gap 从拍结束到下一拍开始，衡量没被调度的时间；tick_ms 是自身计算耗时。idle_gap ≥1s 记 `TICK_STARVED`；idle p99 >250ms（滚动 120 拍，≥64 样本、2s 预热）进入节流，暂停下载并将行情轮询周期翻倍，p99 <125ms 连续 10s 退出。自身拍 >4×预算计 overrun。timer 不发 `PUMP_JITTER`。idle_gap ≥250ms 时，按 `max(0, idle_gap − period_est)` 平移在途建连、未完成握手、接收判活、半包和发送停滞的时钟；退避、hb 到期时间和 RPC TTL 不挪动。邻居阻塞超过网关 5s 判活时限时，网关离线是实际不可服务；Agent 恢复后补发 hb 或正常重连。
* **收件箱与 seed**：非阻塞 init 按 hooks + pull-diff 启动。seed 在 after_init（或首拍）完成，早于建连及 RPC。交易事件 FIFO ≤100 条/拍，资金和持仓按类型与键合并、≤50 条/拍；显式使用 cache 时按 HOT/WARM/IDLE 20/50/200ms 或 dirty 触发，每拍处理 ≤200 条，pull-diff 每拍最多一个到期账户。行情 hooks ≤200 行，whole ≤256 只（软预算 2ms），回退轮询每拍 ≤25 只；下载步进至少间隔 0.5s。
* **交易上下文（#30，F11）**：调度器回调不再丢弃宿主实参：`_tick_cb(*args)` 把 `args[0]`、`on_timer_tick` 把 `qgw_bridge_tick(ContextInfo)` 的实参交给 `tick`；`_run_tick` 仅对 `timer/run_time` 选定上下文（`type(arg) is type(boot C)` 用回调对象，否则 boot C），经 `backend.bind_call_context()` 作用于本拍 seed+step，`finally` 还原。`self._C`、`context_ref()`、resolver 绑定方法、显式传 C 的形态、订阅/孤儿账本、定时器取消、租约与 stop 匹配始终是 boot 代际对象。无停车、无金丝雀、无状态机；拍内 G 层调用仍报 `request_id` 时计 `sys.info.driver.call_ctx.misses` 并 60s 限频发 `TIMER_TRADE_CONTEXT_UNAVAILABLE`（CRITICAL，提示 `resident_driver="blocking"`）。合入前门槛见 §18.3 PB-6。
* **两阶段 stop**：任意线程撤租、清除注册和账户占用、关闭传输、停分派/下载并分离日志（A）；启动线程按 int id 取消、限时退订并 finalize（B）。外线程 stop 把活跃订阅以原三元组记账，下一拍与新代回收按对象身份互斥。宿主已清理定时器时取消返回 False 很正常，只记一次 INFO。直接重跑时 boot 先用旧 C 取消旧 id，非 True 再试新 C；旧闭包失租后最多自取消一次，其余只累加 zombie 计数。

### 5.4 异常隔离与慢调用监测

* 每个 `on_*` 钩子 `try/except Exception` → 延迟告警 + 限频日志；**绝不向 QMT 宿主抛异常**。
* RPC：`RpcError` 原样返回；其他 `Exception` → `E_QMT_EXCEPTION`（`msg="%s: %s" % (type(e).__name__, str(e)[:500])`，`debug_tracebacks=true` 时附 ≤2 KiB 回溯）。
* 泵拍异常隔离：单拍捕获 `Exception` 后毒化当前连接（帧边界不可信）继续重试；60s 内超过 10 次崩溃则响亮停止；`BaseException`（如 `KeyboardInterrupt`/`SystemExit`）从不吞掉。
* 慢调用告警：单次 RPC 执行耗时 ≥ `dispatch_slow_ms`(500) → 泵立即发出 `alert{DISPATCH_SLOW}`；心跳 `degraded` 字段保留于 v1 线协议（resident 固定报 `false`，Gateway 仍对旧版 Agent 的 `degraded=true` 响应）。
* 单一优先级分派堆上限 1024 → `E_BUSY`。

### 5.5 会话纪元栅栏、投递日志与 TTL

* **栅栏**：请求只有在 `conn.sid != 0 且 req.sid == conn.sid 且 conn 为当前 live 连接` 时才执行；否则回 `E_SESSION_EXPIRED`，对 `place_order` 在日志中记 `STALE`（**不执行**）。`sid` 在断线清理与发起 `register` 之前已被同步置 0（§5.2），堵住"重注册窗口内旧纪元请求被误执行"的漏洞。
* **断线时未执行请求**：`dispatcher.on_conn_lost(gen)` 在分派锁下把该代际排队未开始的 `place_order` 标记 `DROPPED_STALE`、`cancel_order` 丢弃（均 **不执行**）；正在执行者完成后结果写入日志。
* **TTL**：`deadline = mono_at_recv + ttl_ms/1000`（Agent 本地单调钟，不依赖跨机时钟）；出队时已过期 → `DEADLINE`，回 `E_DEADLINE_EXCEEDED`，不执行。

```python
class JournalEntry(object):
    __slots__ = ("key", "req_id", "sid", "conn_gen", "method", "state", "err_code", "err_msg",
                 "result", "waiters", "t_recv_us", "t_start_us", "t_done_us")
# state: RECEIVED → { STALE | DROPPED_STALE | DEADLINE | DISPATCHING → (DONE_OK | DONE_ERR) }
# waiters: [(req_id, conn_gen)]  同 key 重复请求的等待者，完成后统一回复
class DispatchJournal(object):
    def __init__(self, capacity=65536): self.lock = threading.Lock(); self._map = {}; self._order = deque(); self.evicted = 0
```
* key：`place_order` 用 `broker_tag`；`cancel_order` 用 `"C:" + cancel_key`。满时只淘汰最旧的已终结条目，计数 `evicted`。
* **重复 key 不阻塞收帧**（`submit` 在泵线程的帧处理循环中执行，必须 O(1) 返回）：

```python
def submit(self, conn, env):                                   # 泵线程
    spec = _REGISTRY.get(env.m)
    if spec is None:                     return self.reply_err(conn, env, E_METHOD_NOT_FOUND)
    if not self.fence_ok(conn, env):     return self.reject_stale(conn, env, spec)
    try: validate(spec, env.p)
    except RpcError as e:                return self.reply_err(conn, env, e.code, e.msg)
    if not spec.needs_api:               return self.run_inline(conn, env, spec)     # sys.*
    key = spec.journal_key(env.p) if spec.journal_key else None
    if key is not None:
        with self.journal.lock:
            je = self.journal.get(key)
            if je is not None and je.state in (RECEIVED, DISPATCHING):
                je.waiters.append((env.id, conn.gen)); return                     # 挂起等待，不阻塞
            if je is not None and je.state in (DONE_OK, DONE_ERR):
                return self.reply_from_journal(conn, env, je)                      # 已执行：直接复用结果
            self.journal.put(key, RECEIVED, env, conn.gen)
    self.enqueue_heap(conn, env, spec)                                             # 入优先级堆
```
* **`sys.dispatch_status{keys:[...]}`**（inline）→ `{instance_id, evicted, boot_us, entries:{key:{state, err_code, err_msg, sid, t_recv_us, t_done_us}}}`；不存在的 key 不出现。Gateway 判定表见 §7.9.4。

### 5.6 `@rpc_method` 白名单注册表

```python
_REGISTRY = {}

class MethodSpec(object):
    __slots__ = ("name", "fn", "prio", "params", "post_validate", "journal_key", "needs_api", "coalesce")

def rpc_method(name, prio, params, post_validate=None, journal_key=None, needs_api=True, coalesce=False):
    def deco(fn):
        if name in _REGISTRY:
            raise RuntimeError("duplicate rpc method: %s" % name)
        _REGISTRY[name] = MethodSpec(name, fn, prio, params, post_validate, journal_key, needs_api, coalesce)
        return fn
    return deco

def validate(spec, p):
    if not isinstance(p, dict): raise RpcError(E_INVALID_PARAM, "params must be object")
    for k, (types, required, check) in spec.params.items():
        if k not in p:
            if required: raise RpcError(E_INVALID_PARAM, "missing %s" % k)
            continue
        v = p[k]
        if type(v) is bool and bool not in types: raise RpcError(E_INVALID_PARAM, "bad type %s" % k)
        if not isinstance(v, types):              raise RpcError(E_INVALID_PARAM, "bad type %s" % k)
        if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
            raise RpcError(E_INVALID_PARAM, "non-finite %s" % k)
        if check is not None and not check(v):    raise RpcError(E_INVALID_PARAM, "bad value %s" % k)
    extra = set(p) - set(spec.params)
    if extra: raise RpcError(E_INVALID_PARAM, "unknown params %s" % sorted(extra))
    if spec.post_validate is not None: spec.post_validate(p)          # 跨字段条件校验
```
分派只有 `_REGISTRY.get(method)` 字典查找；**无 eval/exec/getattr(外部字符串)**（INV-9）。

### 5.7 白名单方法契约

公共参数 `P_ACC = {broker_account_id: str 必填, account_type: "STOCK"|"CREDIT" 必填}`（Agent 只认柜台原生账户，逻辑 `account_id` 由 Gateway 翻译）。所有返回值附 `aseq_at`（调用 **开始前** 的 `aseq_head`）。

**`place_order`**（prio 1，journal_key=`broker_tag`）：

| 参数 | 类型 | 规则 |
|---|---|---|
| P_ACC | | |
| `op_type` | int | ∈ {23,24,27,28,29,30,31,32,33,34} |
| `order_type` | int | ∈ {1101,1102} |
| `symbol` | str | `op_type==32`：`^[0-9A-Za-z._]{0,16}$`（可为空串，或券商指定还款代码）；其他：`^\d{6}\.(SH\|SZ)$` |
| `pr_type` | int | ∈ {5,11,42,43,44,45,46,47,48} |
| `price` | int\|float | 有限且 ≥0；`pr_type==11 且 op_type ∉ {30,32}` 时必须 >0；`op_type ∈ {30,32}` 时必须为 0 |
| `volume` | int\|float | `op_type==32`：有限正数（金额，元，按 `direct_repay_encoding` 可为带分的小数）；其他：int >0 |
| `strategy_name` | str | ≤32 ASCII |
| `broker_tag` | str | `^[0-9A-Z]{11}$` |
| `quick_trade` | int | ==2 |
| `ttl_ms` | int | ∈ [100, 60000] |

QMT 调用：`passorder(op_type, order_type, broker_account_id, symbol, pr_type, price, volume, strategy_name, quick_trade, broker_tag, C)`；返回 `{dispatched: true, broker_tag, aseq_at}`。上述跨字段规则由 `post_validate` 实现。

| 方法 | prio | 参数 | QMT 调用 | 返回 |
|---|---|---|---|---|
| `cancel_order` | 0 | P_ACC + `broker_order_id`、`cancel_key` | `cancel(broker_order_id, broker_account_id, account_type, C)`（**合同号在第 1 位**，Issue #4 E3/E4 真机实测；失败且 `cancel_precheck="on_fail"` 时调用 `can_cancel_order(sysid, acc, type)` 复核） | `{accepted: bool, cancellable?: bool, aseq_at}` |
| `can_cancel_order` | 2 | P_ACC + `broker_order_id` | `can_cancel_order(broker_order_id, broker_account_id, account_type)` | `{cancellable: bool, aseq_at}` |
| `query_orders` | 2 | P_ACC + 可选 `only_tags:[str]≤1000`、`only_sysids:[str]≤1000` | `get_trade_detail_data(acc, type, "ORDER")`（**3 参优先**；4 参 `(…, C)` 仅兼容回退——官方第 4 参为 `strategyName:str`，真机传 `C` 抛 `TypeError`，V-02）；有过滤参数时先按 remark/sysid 过滤再规范化 | `{orders:[BrokerOrder], count, total_seen, aseq_at}` |
| `query_trades` | 2 | 同上 | `get_trade_detail_data(acc, type, "DEAL")` | `{trades:[BrokerTrade], count, total_seen, aseq_at}` |
| `query_positions` | 2 | P_ACC | `get_trade_detail_data(acc, type, "POSITION")` | `{positions:[BrokerPosition], aseq_at}` |
| `query_account` | 2 | P_ACC + `include_debts:bool=false` | `get_trade_detail_data(acc, type, "ACCOUNT")`；CREDIT 负债走官方专用接口 `get_unclosed_compacts(acc, "CREDIT")`（G 层，仅 2 参单一形态；签名不匹配抛 `E_QMT_EXCEPTION`，绝不静默回退；宿主返回非序列（标量/字符串/dict）按空列表处理）——真机证实 `"COMPACT"` 不是 `get_trade_detail_data` 的数据类型、返回空列表（VERIFY-11，#11）；宿主无该接口时才回退 `get_trade_detail_data(acc, "CREDIT", credit_compact_kind)`（默认 `"COMPACT"`，形态随其 3 参优先探测）。合约行除 #11 字段外另带 `year_rate`（合约年利率，小数）、`repaid_balance`/`repaid_interest`（已还金额/已还息费）、`business_interest`（合约息费）、`renewal_status`（展期状态原始码 48..54，独立于 `compact_status`、不参与了结判定）、`defer_times`（展期次数）（#21）。先剔除已了结合约（状态未知保留）再诊断：走旧形态回退、整批行映射不出剩余金额/数量（字段漂移）、或合约为空而同次资金快照 `total_debt/fin_debt/slo_debt` 任一 >0（以上三项基于全部行）；**保留的融资合约**（`compact_type ∈ {0,48}`，融券与未知类型跳过）在三项齐全（任一为 null 即跳过，绝不按 0 计）时违反柜台恒等式「合约 = 已还 + 未还」（金额 `business_balance = repaid_balance + real_compact_balance`、息费 `business_interest = repaid_interest + real_compact_interest`，偏差 > 0.015 元：三项各按分舍入时真实偏差只可能 ∈ {0, ±0.01}）；保留行 `year_rate` 越出 `[0, 1]`（疑似百分数口径，Gateway 置 `rate_bp=null`）——每运行时实例每原因一次 WARNING 并排入 `CREDIT_DEBTS_DEGRADED` 告警（`data.reason ∈ {legacy_compact, shape_drift, empty_with_debt, identity_mismatch, rate_out_of_range}`；只含行类型名/属性名、来源名与计数，不含字段值、资金号、合约号与金额） | `{account: BrokerAccount, debts?:[BrokerDebt], debts_closed_dropped?:int, aseq_at}` |
| `subscribe_quote` | 3 | `symbols:[str]≤500`、`period:"tick"`、`level:"LEVEL_1"`（其他值 → `E_UNSUPPORTED_QUOTE_LEVEL`） | 位置参数：`subscribe_quote(code, "tick", "none", "dict", cb)` 或 4 参回退（C/CTX 自动探测） | `{subscribed:{code:sub_id}, already:[...], failed?:{code:err}, aseq_at}` |
| `unsubscribe_quote` | 3 | `symbols:[str]` | 同层 `unsubscribe_quote(sub_id)` | `{unsubscribed:[...], aseq_at}` |
| `subscribe_whole_quote` | 3 | `codes:[str]`、`filter_symbols:[str]\|null`、`level:"LEVEL_1"` | 位置参数：`subscribe_whole_quote(codes, whole_cb)`；`codes==[]` 表示释放 | `{sub_id, released?:bool, aseq_at}` |
| `get_full_tick` | 2 | `symbols:[str] 1..500` | `get_full_tick(symbols)`（C/CTX/X） | `{f:1, rows:[f1 行], missing:[str], aseq_at}` |
| `get_instrument_detail` | 3 | `symbol` | `get_instrument_detail` / `get_instrumentdetail(symbol)`（C/CTX/X，经 `sanitize_tree`，宿主 `DBL_MAX` 未设置哨兵 → `null`；键名原样（含官方错拼 `FloatVolumn`）） | `{detail: object, aseq_at}` |
| `get_market_data` | 4 | `symbols:[str]≤50`、`period`、`start_time`、`end_time`、`count`、`fields`、`dividend_type`、`fill_data` | 优先 `C.get_market_data_ex(...)`，缺失回退 `C.get_market_data(...)`（唯一允许 kwargs 的包装调用） | `{data:{code:{columns, index, rows}}, aseq_at}`；单元格 > `max_cells` → `E_PAYLOAD_TOO_LARGE` |
| `get_etf_iopv` | 2 | `symbols:1..200`、`with_tick=true`、`with_nav=true` | G 层 `get_etf_iopv(sym)` + 单次 `get_full_tick` + 进程内 300s 缓存 `get_etf_info(sym)` | `{items:{sym:{iopv, tick, nav, nav_trading_day}}, missing, errors?, nav_errors?, aseq_at}` |
| `get_etf_info` | 3 | `symbol`、`include_stocks=false` | G/X 层单参 `get_etf_info(sym)` | `{info:{…}, aseq_at}` |
| `get_sector_list` / `get_sector_stocks` | 3 | `category=""` / `sector` | G 层 `get_sector_list(cat)` / G,X 层 `get_stock_list_in_sector(sec)` | `{sectors}` / `{sector, symbols}` |
| `get_divid_factors` | 3 | `symbol`、`start_date?`、`end_date?` | C/CTX/X 层严格单参 `get_divid_factors(sym)`，Python 端区间裁剪 | `{symbol, columns:[9], rows, aseq_at}` |
| `get_trading_dates` | 3 | `market`、`start_date`、`end_date`、`count=-1` | CTX/C 层 5 参或 X 层 4 参 | `{market, dates:[YYYYMMDD], aseq_at}` |
| `get_bond_info` | 3 | `symbol`、`include_cb=true`、`strict_cb=false` | G 层 12 个 `get_bond_*`（形态缓存）+ 可选 X 层 `get_cb_info`；数值 ≤0/哨兵（模拟盘 `get_bond_facevalue→-1.0`）、空串（`get_bond_market→''`）、日期 0 视为未就绪：该字段不进 `bond`、记 `errors[field]="E_QMT_DATA_NOT_READY"`；无任何有效字段（或仅剩孤立的 `is_municipal`）→ `E_QMT_DATA_NOT_READY`；但若此时没有任何字段未就绪、全为宿主异常/权限错误，则保留 `E_QMT_EXCEPTION`（其次 `E_QMT_PERMISSION`），不降级为跳过 | `{bond, errors, cb, cb_state, aseq_at}` |
| `download_history_data` / `download_status` | 4 / inline | `symbols, period, start_date, end_date, client_job_id?` / `job_id` | `DownloadWorker` 作业队列，在泵内杂务阶段步进（≥200ms/标的，timer 额外受 `download_main_interval_s` 与拍预算约束） | `{job_id, state, total, deduped, aseq_at}` / 状态快照 |
| `sys.ping` / `sys.info` / `sys.dispatch_status` / `sys.logs` | 0 / inline | — | — | §5.5 与内存环形日志分页 |

DataFrame 转换不 import pandas：`obj.columns.tolist()`、`obj.index.tolist()`、`obj.values.tolist()`（鸭子类型），日期类对象由 `_json_default` 处理（§5.9）。

### 5.8 回调钩子与字段规范化（`normalize.py`）

* 钩子：`on_order / on_deal / on_account / on_position / on_order_error / on_tick_main`；交易/状态钩子内只做纯 Python 规范化并入无锁收件箱，由泵线程统一去重并调用 `link.emit_reliable(...)`（委托/成交/废单）或 `link.emit_state(...)`（资金/持仓，LO）；`on_tick_main` 仅在 timer 驱动启用 handlebar 辅助时调用 `driver.assist()`。
* 读取方式：每类对象一张 `(std_key, (候选属性…))` 表，`getattr(obj, name, _MISSING)` 取第一个存在者（属性名为代码常量）。所有候选名须经 `tools/qmt_probe` 的 `dir()` 导出校准【VERIFY-9】。资金表与负债表例外：逐候选清洗并取**第一个清洗后可用**的值（`None`/空串视为不可用，继续下一拼写；全部不可用时取首个存在者的清洗值），避免 `DBL_MAX`/`NaN`/`0` 日期/空编号的先序拼写遮蔽后序有效拼写（负债 #11；资金 #21——信用 `ACCOUNT` 返回的 `CCreditAccountDetail` 未实现 double 恒为 `DBL_MAX`，如 `m_dInstrumentValue` 遮蔽 `m_dStockValue`、`m_dBalance` 遮蔽 `m_dAsset`；资金号与账户类型仍取首个存在者）。
* **清洗规则**（Agent 与 Gateway 入口各执行一次，纵深防御）：

| 规则 | 实现 |
|---|---|
| 合同编号占位值 | `s = (raw or "").strip()`；`s in ("", "0")`（及配置 `sysid_placeholders`）→ `None` |
| 投资备注 | `remark.strip()`（Gateway 再 `.upper()` 后与 broker_tag 全等比较） |
| 交易所 | `SH\|SSE → SH`；`SZ\|SZSE → SZ`；`symbol = instrument + "." + exchange` |
| 账户类型 | 有 `m_nAccountType` 时按 `{2:"STOCK", 3:"CREDIT"}` 映射【VERIFY-23】；否则用 Agent 配置中该资金号的唯一类型；仍不能确定 → `null` |
| 日期 | int/str `YYYYMMDD` → 8 位字符串；`0`、非法值 → `None` |
| 浮点 | `NaN/±Inf → None`；`\|x\| ≥ 1e300`（宿主 C++ `DBL_MAX`=1.7976931348623157e308 "未设置"哨兵及其取负/缩放变体，#6）→ `None`；**仅作用于浮点**，整数（时间戳、成交量、流通量）不经 float 转换、原样保留；Agent 线编码 `sanitize_for_wire` 对 `raw`/表格单元格同样兜底 |
| 整型语义区间 | 两融合约 `renewal_status ∈ [0, 255]`、`defer_times ∈ [0, 999]`，越界（如宿主未初始化 `INT_MAX`、`-1`）→ `None`，Gateway 入口再守一次（#21）；年利率 `year_rate` 由 Gateway 仅在 `[0, 1]` 内转 `rate_bp`，越界 → `null`，不猜单位 |
| 方向 `side` | ① `op_type` 属性（候选 `m_nOpType`）：{23,33,27,29}→BUY，{24,34,28,31}→SELL，{30,32}→NONE；② `m_nDirection`：48→BUY，49→SELL【VERIFY-9】；③ `m_strOptName` 含"买"→BUY、含"卖"→SELL、含"还"→NONE；④ 否则 `null` |

| BrokerOrder 键 | 候选属性 | BrokerTrade 键 | 候选属性 |
|---|---|---|---|
| broker_account_id / account_type | m_strAccountID / m_nAccountType | broker_account_id / account_type | m_strAccountID / m_nAccountType |
| order_sys_id | m_strOrderSysID | trade_id | m_strTradeID |
| exchange / instrument / name | m_strExchangeID / m_strInstrumentID / m_strInstrumentName | order_sys_id | m_strOrderSysID |
| status | m_nOrderStatus | exchange / instrument / name | m_strExchangeID / m_strInstrumentID / m_strInstrumentName |
| price | m_dLimitPrice | price | m_dPrice |
| volume / traded_volume / left_volume | m_nVolumeTotalOriginal / m_nVolumeTraded / m_nVolumeTotal | volume | m_nVolume |
| traded_price / traded_amount | m_dTradedPrice / m_dTradeAmount | amount | m_dTradeAmount |
| op_type / op_name / side | m_nOpType / m_strOptName / 派生 | op_type / op_name / side | m_nOpType / m_strOptName / 派生 |
| remark / cancel_info | m_strRemark / m_strCancelInfo | remark / commission | m_strRemark / m_dComssion, m_dCommission |
| insert_date / insert_time | m_strInsertDate / m_strInsertTime | trade_date / trade_time | m_strTradeDate / m_strTradeTime |

资金、信用资金、持仓、负债的候选表见 §12.5（与 DTO 字段表合并）。`order_error`：`remark←(remark, userOrderId, m_strRemark, strRemark)`、`broker_account_id←(accountID, accountId, m_strAccountID)`、`symbol←(orderCode, stockCode, m_strInstrumentID)`、`op_type←(opType, m_nOpType)`、`volume`、`price`、`err_msg=errMsg`，**始终附 raw**【VERIFY-15】。

### 5.9 Agent 发送路径：锁序、编码职责与 JSON 回退

**锁序（固定，禁止反向）**：`emit_lock` → `conn.sched._lo_lock`。`journal.lock` 与上述两把锁不嵌套。

```python
def emit_reliable(self, etype, obj):                  # 泵线程（委托/成交/废单）
    overflow_conn = None
    with self.emit_lock:
        self.aseq += 1
        if len(self.retx) == self.retx.maxlen and self.retx[0][0] > self.acked_aseq:
            self.retx_overflow = True                 # 将挤出未确认事件
        self.retx.append((self.aseq, etype, obj))
        conn = self.current
        if conn is not None and conn.live:
            if not conn.sched.push_hi(("ev", (self.aseq, etype, obj)), 1024):
                overflow_conn = conn                  # 只记录，不在锁内断开
    if overflow_conn is not None:
        self.request_disconnect(overflow_conn, "hi_overflow")   # 仅 transport.close()，不取任何 Agent 锁
```
* 断线清理（泵线程 `_disconnect`）与外线程 `begin_shutdown` 才获取 `emit_lock`，而 `request_disconnect` 从不获取它，不存在持锁重入自死锁。
* **编码职责**（均在泵线程完成）：
  * `rpc_resp`：由 `Dispatcher._send_ok/_send_err` 在泵线程就地编码为 `bytes`，**当场** 检查 `len(frame) > max_frame_bytes` → 替换为 `E_PAYLOAD_TOO_LARGE` 错误帧；HI 字节计数使用真实 `len(frame)`。
  * 可靠事件：小型定形 dict，由 `OutboundBuffer.flush_nonblocking` 在出队发送前编码；HI 计数按 1 KiB 估算（数量受 RetxBuffer 4096 约束）。
  * 行情：单标的回调规范化后入 `_hook_quote_inbox`，由泵线程指纹去重后 `push_lo("q:"+symbol, ("quote", row))`；全推回调先合并入 `_whole_latest`，泵线程每拍最多取 256 只转入 `OutboundBuffer` 并在 HI 为空时每帧 ≤64 行编码写出。
  * 资金/持仓：`push_lo("acct:...", dict)` / `push_lo("pos:...", dict)`，断线即丢弃。
* `hi_max_bytes` 默认 32 MiB；超限 → 主动断开重连（与 Gateway 侧 INV-5 对称）。
* **`_json_default`**（不 import pandas/numpy，鸭子类型）：

```python
def _json_default(o):
    iso = getattr(o, "isoformat", None)                 # datetime / date / pandas.Timestamp
    if iso is not None:
        s = iso()
        return None if s == "NaT" else s
    item = getattr(o, "item", None)                     # numpy 标量 / numpy.datetime64
    if item is not None:
        v = item()
        if v is None or isinstance(v, (bool, int, float, str)):
            return None if isinstance(v, float) and (v != v or v in (_INF, -_INF)) else v
        iso2 = getattr(v, "isoformat", None)
        return iso2() if iso2 is not None else str(v)
    if isinstance(o, (bytes, bytearray)):
        try: return bytes(o).decode("gbk")
        except UnicodeDecodeError: return bytes(o).decode("latin-1")
    if type(o).__name__ == "datetime64": return str(o)
    raise TypeError("not JSON serializable: %s" % type(o).__name__)
```

### 5.10 入口模板、启动与进程注册表

支持两种部署形态（零文件 I/O 沙箱优先使用单文件粘贴模式）：
1. **单文件模式（推荐）**：运行 `python tools/package_agent.py --single-file [-o dist/qmt_agent_singlefile.py] [--inline-config agent.json]`，生成内嵌 `_QGW_SOURCES` 与 `_QgwFinder`（带 `_qgw_bundle_sha` 去重标记）的单文件策略；零文件读写、零 `sys.path` 改动，直接粘贴进大 QMT 策略编辑器运行。
2. **包模式**：运行 `python tools/package_agent.py -o dist/qmt_agent-1.0.0.zip`，解压后按 `entry_template.py` 前导代码引入 `qmt_agent`。

```python
# -*- coding: utf-8 -*-
# qgw_agent_strategy.py —— 大 QMT「策略编辑器」新建 Python 策略并粘贴；以"实盘"运行
import uuid as _qgw_uuid

INLINE_CONFIG = { ... }  # 含 auth_token（≥32 字符）；也可改用 CONFIG_PATH 指向外部 agent.json
CONFIG_PATH = None
X_MODULE = None          # 可选外部行情扩展模块句柄，需同时设置 x_layer_enabled=True
_QGW_OWNER = "%s#%s" % (__name__, _qgw_uuid.uuid4().hex[:12])
_AGENT_ID = None
_RT = None

def init(ContextInfo):
    global _AGENT_ID, _RT
    rt = qmt_agent.boot(
        ContextInfo,
        INLINE_CONFIG if CONFIG_PATH is None else CONFIG_PATH,
        globals(),
        owner_tag=_QGW_OWNER,
        x_module=X_MODULE,
        template_api=2,
    )
    _AGENT_ID = rt.config.agent_id
    _RT = rt
    if rt.is_resident and rt.config.resident_blocking:   # resident（默认）：init 永不返回（§5.3a）
        rt.run_forever()
def after_init(ContextInfo):                        qmt_agent.on_after_init(ContextInfo, agent_id=_AGENT_ID, rt=_RT)
def handlebar(ContextInfo):                         qmt_agent.on_tick_main(ContextInfo, agent_id=_AGENT_ID, rt=_RT)
def account_callback(ContextInfo, accountInfo):     qmt_agent.on_account(ContextInfo, accountInfo, agent_id=_AGENT_ID, rt=_RT)
def order_callback(ContextInfo, orderInfo):         qmt_agent.on_order(ContextInfo, orderInfo, agent_id=_AGENT_ID, rt=_RT)
def deal_callback(ContextInfo, dealInfo):           qmt_agent.on_deal(ContextInfo, dealInfo, agent_id=_AGENT_ID, rt=_RT)
def position_callback(ContextInfo, positionInfo):   qmt_agent.on_position(ContextInfo, positionInfo, agent_id=_AGENT_ID, rt=_RT)
def orderError_callback(ContextInfo, orderArgs, errMsg):
    qmt_agent.on_order_error(ContextInfo, orderArgs, errMsg, agent_id=_AGENT_ID, rt=_RT)
def qgw_bridge_tick(ContextInfo):                   # 历史回调名（宿主 ABI，供 timer run_time 降级使用）
    qmt_agent.on_timer_tick(ContextInfo, agent_id=_AGENT_ID, rt=_RT)
def stop(ContextInfo):          # ContextInfo 校验：延迟到达的旧 stop 不会误杀新一代 _RT（§5.3a）
    qmt_agent.stop_strategy(ContextInfo, agent_id=_AGENT_ID, rt=_RT, owner_tag=_QGW_OWNER)
```

`boot(C, config_or_path, api_bundle=None, backend=None, owner_tag=None, x_module=None, template_api=1)` 由 M 线程调用。默认 blocking 驱动由模板调用 `rt.run_forever()`；`resident_blocking=false`（或 `resident_driver="manual"`）保留手工逐拍；`resident_driver="timer"` 在 `boot()` 中安装定时器并立即返回。

1. **回测拦截**：`C.do_back_test` 为真或读取失败时返回无操作的 `_BlockedRuntime("backtest")`，不注册、不建连。模块级钩子同样过滤回测上下文。
2. 解析配置与 G 命名空间；通过 `ApiResolver` 静态查找 G / C / CTX / X 白名单，构造后端时不调用宿主。
3. 在进程内原子认领 `config.accounts` 的 `(broker_account_id, account_type)`、更新 `sys._qgw_agents` 并分配新租约。异 Agent 占用时返回 `_BlockedRuntime("account_claim_conflict")`，不调用宿主，向占有者排入 `ACCOUNT_CLAIM_CONFLICT`。同 ID 后来者胜；旧代停止只释放仍指向自身的占用。共享注册表 ABI 为 `sys._qgw_abi=1`。
4. 新代注册后，先前的同 ID 实例失去路由与租约；以共享的 2ms 截止时间停止旧代并回收同 `C` 的孤儿订阅。孤儿账本 `sys._qgw_orphan_subs` 保持 `(seq, ctx_ref, layer)` 元组。普通停止沿用 `quote_release_budget_ms`（默认 20ms）及 10s 的旧 `stop(ContextInfo)` 防护。
5. 初始化实例日志（同步 `InlineRedactingHandler`）、执行 `set_account`、按回调模式启用 `set_auto_trade_callback(True)`，并在显式配置时调用 `register_callback(arg)`，随后准备 `ResidentPump` 与所选驱动（`BlockingDriver` 或 `TimerDriver`）。面板账户不匹配时报告 `ACCOUNT_PANEL_MISMATCH`。
6. 打印并记录部署指纹：`agent_id`、`mode=resident`、单文件 SHA 前 12 位（包模式为 `pkg`）、版本、租约与掩码账户。

模板 API 2 用每次执行唯一的 `_QGW_OWNER` 和 `rt=_RT` 路由钩子；陈旧或已停止的运行时丢弃并计数，旧模板按 `agent_id` 兼容。未提供实例和 ID 时仅在单实例下路由，多实例时告警一次并丢弃。新模板需搭配支持 `template_api` 的包；打包器直接嵌入同一个策略段。`after_init` 每实例只执行一次，重放 hybrid/cache_poll 的自动回调开关及显式配置的注册调用（timer 驱动还会触发 seed 与定时器安装重试）；停止后到达时不执行宿主调用。`qgw_bridge_tick` 作为宿主 ABI 回调名保留，供 `resident_driver="timer"` 显式 `timer_fallback="run_time"` 路由。

### 5.11 `QmtBackend` 抽象与 `RealQmtBackend`

```python
class QmtBackend(object):                          # qmt_agent/backend.py
    # 交易
    def set_account(self, broker_account_id): raise NotImplementedError
    def passorder(self, op_type, order_type, broker_account_id, symbol, pr_type, price, volume,
                  strategy_name, quick_trade, user_order_id): raise NotImplementedError
    def cancel(self, broker_account_id, account_type, order_sys_id): raise NotImplementedError        # -> bool；内部签名 (acc, type, sysid)，宿主实参序为 (sysid, acc, type, C)
    def can_cancel_order(self, broker_account_id, account_type, order_sys_id): raise NotImplementedError
    def get_trade_detail_data(self, broker_account_id, account_type, data_type): raise NotImplementedError
    def get_credit_debts(self, broker_account_id, account_type="CREDIT"): raise NotImplementedError   # 返回原始未了结合约行（宿主有 get_unclosed_compacts 时用之，否则回退 credit_compact_kind 查询）
    def credit_debts_source(self): return None                                                         # "get_unclosed_compacts" | "legacy_compact" | None（未知）
    # 行情
    def subscribe_quote(self, symbol, period, callback): raise NotImplementedError                     # -> int seq
    def subscribe_whole_quote(self, codes, callback): raise NotImplementedError                        # -> int seq
    def unsubscribe_quote(self, sub_id): raise NotImplementedError
    def unsubscribe_seq(self, seq, layer): raise NotImplementedError
    def seq_layer(self, seq): raise NotImplementedError
    def context_ref(self): raise NotImplementedError
    def get_full_tick(self, symbols): raise NotImplementedError
    def get_instrument_detail(self, symbol): raise NotImplementedError
    def get_market_data(self, fields, symbols, period, start_time, end_time, count,
                        dividend_type, fill_data): raise NotImplementedError
    def register_timer(self, func_name, period): raise NotImplementedError
    # 参考数据与异步下载
    def has_api(self, canonical): raise NotImplementedError
    def get_etf_iopv(self, symbol): raise NotImplementedError
    def get_etf_info(self, symbol): raise NotImplementedError
    def get_sector_list(self, category): raise NotImplementedError
    def get_sector_stocks(self, sector): raise NotImplementedError
    def get_divid_factors(self, symbol): raise NotImplementedError
    def get_trading_dates(self, market, start, end, count): raise NotImplementedError
    def get_bond_field(self, canonical, symbol): raise NotImplementedError
    def get_cb_info(self, symbol): raise NotImplementedError
    def download_history_data(self, symbol, period, start, end): raise NotImplementedError
    # hybrid 回调缓存
    def set_auto_trade_callback(self, enabled): raise NotImplementedError
    def drain_callback_cache(self, kind): raise NotImplementedError
    def capabilities(self): raise NotImplementedError
```
`RealQmtBackend(context_info, resolver, g_ns, cfg)` 通过唯一通道 `_invoke()` 以纯位置参数调用宿主函数并缓存已确认形态（`set_auto_trade_callback` 兼容 `(C, enabled)`/`(enabled)`；`get_*_callback_cache` 兼容原地填充 `(list, C)` 与返回列表的 `(C)`）（唯一例外是 `get_market_data` 调用 Python 包装层 kwargs）：仅当 `resolver.all(canonical)` 为空时抛 `E_QMT_API_UNAVAILABLE`(3108)；已解析但所有形态签名不匹配时抛 `E_QMT_EXCEPTION`(3103)；缓存命中后只调用一次且异常原样上抛。`passorder` 在 `sync_strategy_remark=True` 且宿主已注入 `strategyRemark` 时同步设置并在 `finally` 恢复。`get_trade_detail_data` 形态序 `(acc, type, kind)` → `(acc, type, kind, C)`（V-02）；全部 11 个二参 `get_bond_*` 在 `_bond2_idx` 未定时均依次探测 `(inst, mkt)`/`(symbol, mkt)`，任一字段首个有效值即锁定 `_bond2_idx`（其后只传锁定的单一形态）；包括单参 `get_bond_market` 在内的全部 `get_bond_*` 均以 `_valid_bond_value`（先解包 numpy/Decimal/bytes 标量，再要求有限且 `0 < x < 1e300`、非空串）为 `accept`，哨兵结果不写入形态缓存。`get_credit_debts` 由无状态 `credit_debts_source()`（`resolver.has("get_unclosed_compacts")`）选源：有专用接口时仅以 `(acc, type)` 单一形态调用，异常原样上抛，非序列返回值（`None`/标量/字符串/dict）归一为 `[]`；否则回退 `get_trade_detail_data(acc, type, credit_compact_kind)`。`_invoke` 在调度器拍作用域内把 `bind_call_context()` 指定的宿主上下文绑定为同帧直接局部 `ContextInfo`（F11）；该值从不作为实参、不写入 `_C`。

`RealQmtBackend` 是唯一实现：仓库不提供 `MockQmtBackend` / `MockQmtHost` / Demo 后端（及原 `tools/run_mock_agent.py`、`tools/run_sandbox_agent.py`、`tools/run_workbench_demo.py`），也不内置任何模拟行情或持仓数据。凡依赖 QMT 宿主行为（撮合、回调、两融、参考数据、resident 泵与宿主线程模型）的验证一律在真实大 QMT 上进行（§18.1 `V-01..V-14` 与 `tools/qmt_probe/`）；离线测试只覆盖不依赖宿主的纯逻辑、协议、存储、传输、静态边界与打包。

### 5.12 Agent 配置（`agent.json` 或 `INLINE_CONFIG`，标准库 json 解析）

```json
{
  "agent_id": "htsc-01",
  "provider": "htsc",
  "gateway_url": "tcp://192.168.1.10:7101",
  "gateway_fallback_urls": [],
  "auth_token": "<≥32 chars>",
  "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"},
               {"broker_account_id": "8880002", "account_type": "CREDIT"}],
  "codecs": ["json", "msgpack"],
  "resident_blocking": true,
  "pump_interval_s": 0.2,
  "quote_poll_interval_s": 0.2,
  "dispatch_slow_ms": 500,
  "journal_capacity": 65536,
  "hi_max_bytes": 33554432,
  "max_frame_bytes": 33554432,
  "max_cells": 2000000,
  "io_timeout_s": 5.0,
  "sysid_placeholders": ["", "0"],
  "normalize_include_raw": false,
  "debug_tracebacks": false,
  "reconnect": {"base_s": 0.2, "cap_s": 5.0, "stable_reset_s": 10.0},
  "keepalive": {"idle_ms": 10000, "interval_ms": 3000},
  "log_dir": "C:\\qgw\\agent\\logs",
  "log_level": "INFO",
  "log_ring_capacity": 1000,
  "log_console_level": "WARNING",
  "x_layer_enabled": false,
  "credit_compact_kind": "COMPACT",
  "sync_strategy_remark": true,
  "cancel_precheck": "on_fail",
  "trade_callback_mode": "hybrid",
  "trade_pull_mode": "auto",
  "download_queue_max": 8,
  "quote_release_budget_ms": 20
}
```
网关地址：`gateway_url` 仅支持 `tcp://` 与 `npipe://./pipe/<name>`（§3.10，同机 Windows 命名管道，单行切换即可绕开 Winsock Hook）；`zmq+tcp://` 在主备地址中均直接报错拒绝。可选 `gateway_fallback_urls`（≤8 个，默认 `[]`，与 `gateway_url` 同样校验、去重）构成有序候选列表：当前地址连续 3 次建连失败、或在收到 `register_ack` 之前即断开，就轮转到下一个候选（循环），粘滞保持、不自动回切；任何 `auth_fail`（`E_AUTH_FAILED`/`E_FORBIDDEN`/`E_DUPLICATE_AGENT_INSTANCE`/`E_AGENT_QUARANTINED` 等）与 `register_ack`（即使随后本地重放 RetxBuffer 触发 `hi_overflow`）都证明链路可达并清零计数，因此鉴权/业务拒绝永不触发切换；鉴权前 `max(10s, io_timeout_s)` 收不到 `register_ack` 判 `handshake_timeout` 计一次失败，本地停机打断建连不计失败。本轮离线首次切到尚未尝试的候选时退避清零、以 50ms 下限立即重连；所有候选都失败一轮（网关整体不可达）后继续轮转但保持指数退避增长至 `reconnect.cap_s`。每次切换缓冲一条 `INFO` 级 `TRANSPORT_FAILOVER` 告警（`data={from,to,initial_from,reason,failovers,switches}`），离线期间按 code 原地合并为一条（保留首次 `initial_from` 与最新 `to`，不挤占 64 条离线告警缓冲），在新链路 `register_ack` 后送达；`sys.info` 报告 `gateway_url_active` 与 `transport_failovers`。`gateway_fallback_urls` 去重按 scheme/host 小写与管道名 `casefold()` 归一。典型兜底：`"gateway_url": "tcp://127.0.0.1:7101", "gateway_fallback_urls": ["npipe://./pipe/qgw"]`（网关同时监听两者）。
调度与兼容策略：`dispatch_mode` 可省略或填 `"resident"`；显式填写 `"bridge"` / `"direct"` 或非法值均在配置校验期 fail-closed 抛 `AgentConfigError`。已移除的历史配置键（`subscribe_thread`、`gil_switch_interval_s`、`bridge_timer_period`、`bridge_drain_budget_ms`、`bridge_pump_symbols`、`download_thread`、`dispatch_hang_ms`）仍可被旧 resident 配置文件携带，启动时忽略不校验并在 `AgentRuntime.start()` 记录一条 `WARNING`。驱动由 `resident_driver`（`"blocking"` 默认 / `"manual"` / `"timer"`）或兼容别名 `resident_blocking` 控制；`pump_interval_s`（IDLE 拍上限，默认 0.2）、`quote_poll_interval_s`（`get_full_tick` 保底轮询周期，默认 0.2）；`trade_callback_mode` 在 blocking/manual 下默认 `hybrid`、在 timer 下默认 `hooks`（另可选 `cache_poll`：cache 为唯一事件源）；`trade_pull_mode` 默认 `auto`（`off` 关闭 pull-diff），可调 `trade_pull_hot_ms`(5..1000，默认 20)、`trade_pull_open_ms`(10..1000，默认 80)、`trade_pull_idle_ms`(20..5000，默认 300)、`trade_pull_gap_grace_s`(0.5..60，默认 3.0)、`trade_pull_place_unseen_s`(1..600，默认 10.0)。
其余可选配置项：`log_ring_capacity`(100..10000)、`log_console_level`(DEBUG/INFO/WARNING/ERROR/OFF)、`x_layer_enabled`(bool)、`credit_compact_kind`(非空 ≤32 字符；仅用于无 `get_unclosed_compacts` 宿主的负债回退查询，#11)、`sync_strategy_remark`(bool)、`cancel_precheck`(`off`/`on_fail`)、`download_queue_max`(1..64)、`quote_release_budget_ms`(1..200，仅 `stop()` 路径；`boot()` 路径固定 2ms)。`RetxBuffer` 容量固定 4096。同一资金号在一个 Agent 内只能配置一种类型，除非确认回调携带 `m_nAccountType`（`caps` 含 `account_type_in_callbacks`）。

---

## 6. 领域模型：普通证券（STOCK）+ 两融信用（CREDIT）

### 6.1 枚举（全部以大写字符串上线，语言中立）

```python
class AccountType(StrEnum): STOCK = "STOCK"; CREDIT = "CREDIT"
class Side(StrEnum): BUY = "BUY"; SELL = "SELL"; NONE = "NONE"
class OrderBiz(StrEnum):
    BUY = "BUY"; SELL = "SELL"
    COLLATERAL_BUY = "COLLATERAL_BUY"; COLLATERAL_SELL = "COLLATERAL_SELL"
    MARGIN_BUY = "MARGIN_BUY"; SHORT_SELL = "SHORT_SELL"
    SELL_TO_REPAY = "SELL_TO_REPAY"; BUY_TO_RETURN = "BUY_TO_RETURN"
    RETURN_STOCK = "RETURN_STOCK"; DIRECT_REPAY = "DIRECT_REPAY"
class RiskClass(StrEnum):
    OPEN_LONG = "OPEN_LONG"     # BUY, COLLATERAL_BUY, MARGIN_BUY
    OPEN_SHORT = "OPEN_SHORT"   # SHORT_SELL
    REDUCE = "REDUCE"           # SELL, COLLATERAL_SELL, SELL_TO_REPAY, BUY_TO_RETURN
    NON_TRADE = "NON_TRADE"     # RETURN_STOCK, DIRECT_REPAY
class PriceType(StrEnum):
    LIMIT = "LIMIT"; LATEST = "LATEST"
    SH_BEST5_IOC = "SH_BEST5_IOC"; SH_BEST5_TO_LIMIT = "SH_BEST5_TO_LIMIT"
    COUNTER_BEST = "COUNTER_BEST"; OWN_BEST = "OWN_BEST"
    SZ_IOC = "SZ_IOC"; SZ_BEST5_IOC = "SZ_BEST5_IOC"; SZ_FOK = "SZ_FOK"
class InstrumentClass(StrEnum):
    MAIN = "MAIN"; STAR = "STAR"; GEM = "GEM"; ETF = "ETF"; CB = "CB"
class OrderState(StrEnum):
    SUBMITTING = "SUBMITTING"; SUBMITTED = "SUBMITTED"; ACCEPTED = "ACCEPTED"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"; CANCEL_PENDING = "CANCEL_PENDING"
    UNKNOWN = "UNKNOWN"                                          # 非终态，受控人工核查
    FILLED = "FILLED"; CANCELLED = "CANCELLED"; REJECTED = "REJECTED"; EXPIRED = "EXPIRED"   # 终态
class StateSource(StrEnum): GATEWAY = "GATEWAY"; BROKER = "BROKER"
class CancelState(StrEnum):
    NONE = "NONE"; DEFERRED = "DEFERRED"; SENT = "SENT"; ACCEPTED = "ACCEPTED"; FAILED = "FAILED"; DONE = "DONE"
class QuoteLevel(StrEnum): LEVEL_1 = "LEVEL_1"; LEVEL_2 = "LEVEL_2"   # LEVEL_2 仅预留
```
不存在 `PENDING_SUBMIT`：委托落库初始态唯一为 `SUBMITTING`（满足 RB §2.2 "先落库再发往 Agent"），账户不可用时直接失败、不囤单。

### 6.2 int64 定点金额（`_e4`）

| 规则 | 定义 |
|---|---|
| 单位 | `1 元 = 10_000`（`E4`）；字段后缀 `_e4`；int64 可表达 ±9.22×10¹⁴ 元 |
| 覆盖范围 | 价格、保护价、金额、名义金额、成交额、手续费、资产负债字段、风控累加器、SQLite 对应列（`INTEGER`） |
| Python 服务入口 | 命令对象直接携带 `price_e4 / protect_price_e4 / amount_e4`；辅助函数 `to_e4("10.23")` 只接受十进制字符串或 `Decimal`，小数位 >4 → `E_INVALID_PARAM` |
| Agent 观测入口（float → e4） | `e4 = round_half_up(Decimal(shortest_repr(x)) × 10⁴)`；`shortest_repr` 为 float64 的最短可往返十进制表示（Python `repr`，Rust `ryu`），两种语言逐位一致；NaN/Inf/None → `None` |
| Agent 出口（e4 → float） | 仅 `place_order.price/volume`：`v_e4 / 10000`（float64 除法），JSON 编码输出最短表示 |
| tick 校验 | 精确整数：`price_e4 % tick_e4 == 0`（股票 `tick_e4=100`，ETF/可转债 `10`，以合约详情 `PriceTick` 覆盖） |
| 名义金额 | `notional_e4 = price_e4 × qty`（价格 ≤10⁶ 元、数量 ≤10⁷ 时 <10¹⁷，不溢出） |
| 均价 | `avg_price_e4 = (2·amount_e4 + qty) // (2·qty)`（qty>0，正数四舍五入） |
| 成交额回退 | 柜台观测 `traded_amount` 缺失或为 0 而 `traded_price>0 且 traded_volume>0` → `traded_amount_e4 = traded_price_e4 × traded_volume`（N-M7） |

### 6.3 账户四元组模型

```python
@dataclass(frozen=True, slots=True)
class AccountRef:
    account_id: str             # 逻辑 ID，^[a-z0-9_]{1,32}$，Gateway 全域唯一主键
    provider: str               # 券商/柜台提供方标识，^[a-z0-9_]{1,16}$（如 htsc、gjzq、htsc_sim）
    agent_id: str               # 承载该账户的大 QMT 终端 Agent
    broker_account_id: str      # 柜台物理资金号，只在 Agent 边界出现
    account_type: AccountType
```
* **翻译边界**：Gateway 全域（OMS、SQLite、EventBus、RiskEngine、服务接口、〔P2+〕策略协议）一律使用逻辑 `account_id`；Agent 侧（`agent.json`、`register`、RPC 参数、回调、`passorder`）一律使用 `{broker_account_id, account_type}`。`AgentManager` 维护三张 O(1) 映射：`by_logical[account_id]`、`by_physical[(agent_id, broker_account_id, account_type)]`、`by_agent_number[(agent_id, broker_account_id)]`（仅当该 Agent 内资金号唯一时存在）。
* **入站路由**：Agent 事件带 `account_type` → `by_physical`；缺失 → `by_agent_number`；仍无法解析 → `alert ROUTING_UNRESOLVED`（配置校验保证正常情况下不可能发生）。
* **唯一性**：`UNIQUE(provider, broker_account_id, account_type)`——不同券商允许相同资金号（`htsc/8880001` 与 `gjzq/8880001` 共存），同一券商同一物理账户不得映射到两个逻辑账户（防止风控双计）。Agent 的 `provider` 来自配置，其名下全部账户继承该 provider。
* **启动同步**：配置 → `accounts` 表 UPSERT；配置中已删除的账户标 `enabled=0`（历史外键保留，不删除）；既有 `account_id` 的四元组若与配置不同 → **拒绝启动**，除非显式 `--allow-account-remap`（写审计日志）。

### 6.4 `passorder` 精确映射

#### 6.4.1 业务类型 → opType

| OrderBiz | 中文 | STOCK | CREDIT | opType | Side | RiskClass |
|---|---|:-:|:-:|:-:|:-:|---|
| BUY | 普通买入 | ✔ 23 | 别名 → COLLATERAL_BUY | 23 / 33 | BUY | OPEN_LONG |
| SELL | 普通卖出 | ✔ 24 | 别名 → COLLATERAL_SELL | 24 / 34 | SELL | REDUCE |
| COLLATERAL_BUY | 担保品买入 | ✘ | ✔ | 33 | BUY | OPEN_LONG |
| COLLATERAL_SELL | 担保品卖出 | ✘ | ✔ | 34 | SELL | REDUCE |
| MARGIN_BUY | 融资买入 | ✘ | ✔ | 27 | BUY | OPEN_LONG |
| SHORT_SELL | 融券卖出 | ✘ | ✔ | 28 | SELL | OPEN_SHORT |
| BUY_TO_RETURN | 买券还券 | ✘ | ✔ | 29 | BUY | **REDUCE**（平空） |
| RETURN_STOCK | 现券还券（直接还券） | ✘ | ✔ | 30 | NONE | NON_TRADE |
| SELL_TO_REPAY | 卖券还款 | ✘ | ✔ | 31 | SELL | REDUCE |
| DIRECT_REPAY | 直接还款 | ✘ | ✔ | 32 | NONE | NON_TRADE |

STOCK 账户请求两融业务 → `E_INVALID_PARAM`（不落库）；CREDIT 账户 `BUY/SELL` 按 `credit_alias_plain_buy_sell: true`（默认）归一后再计算指纹与落库。

#### 6.4.2 passorder 参数来源

| 参数 | 交易类 | RETURN_STOCK | DIRECT_REPAY |
|---|---|---|---|
| opType | 上表 | 30 | 32 |
| orderType | 1101 | 1101 | 按 `direct_repay_encoding`：`amount_float_1102`（默认）→1102；`amount_float_1101`/`amount_int_1101` →1101【VERIFY-18】 |
| accountid | `broker_account_id` | 同 | 同 |
| orderCode | `symbol` | `symbol`（必填） | 命令中的 `symbol`，缺省取账户配置 `direct_repay_symbol`（可为空串） |
| prType | §6.4.3 | 11 | 11 |
| price | `price_e4/1e4`（市价类为保护价或 0） | **0.0（豁免 >0 与 tick 校验）** | **0.0（同上豁免）** |
| volume | `qty`（int） | `qty`（int） | `amount_e4/1e4`（float，分精度）；`amount_int_1101` 时要求 `amount_e4 % 10000 == 0` 否则 `E_INVALID_PARAM`，**绝不静默取整** |
| strategyName / quickTrade / userOrderId | `qmt_strategy_name` / 2 / `broker_tag` | 同 | 同 |

DIRECT_REPAY 命令约束：`amount_e4 > 0` 且 `amount_e4 % 100 == 0`（精确到分）；`qty` 必须为空；`price_type` 固定 `LIMIT`。

#### 6.4.3 报价类型 × 品种 × 交易所合法性

| PriceType | prType | SH 主板/ETF | SH 科创板 | SZ 主板/创业板/ETF | 可转债（沪深） | `price_e4` 语义 |
|---|:-:|:-:|:-:|:-:|:-:|---|
| LIMIT | 11 | ✔ | ✔ | ✔ | ✔ | 限价（>0、tick 对齐） |
| LATEST | 5 | ✔* | ✔* | ✔* | ✘ | *需 `allow_latest_price: true` |
| SH_BEST5_IOC | 42 | ✔ | ✔（保护价必填） | ✘ | ✘ | 保护价或 0 |
| SH_BEST5_TO_LIMIT | 43 | ✔ | ✔（保护价必填） | ✘ | ✘ | 同上 |
| COUNTER_BEST | 44 | 配置† | 配置† | ✔ | ✘ | 同上 |
| OWN_BEST | 45 | 配置† | 配置† | ✔ | ✘ | 同上 |
| SZ_IOC | 46 | ✘ | ✘ | ✔ | ✘ | 0 |
| SZ_BEST5_IOC | 47 | ✘ | ✘ | ✔ | ✘ | 0 |
| SZ_FOK | 48 | ✘ | ✘ | ✔ | ✘ | 0 |

† `price_types.sh_best_enabled`（默认 false）。保护价传递方式【VERIFY-19】，`market_requires_protect_price: [STAR]` 可配。**可转债只允许 LIMIT**（N-N3）。非法组合 → `E_INVALID_PARAM`（不落库）。

#### 6.4.4 `EBrokerPriceType` 成员名不可信（V-03 真机实测）

真机（2026-12-02，华泰模拟盘）导出 `EBrokerPriceType`：名为 `'76'` 的成员 `.value == 92`、名为 `'92'` 的成员 `.value == 76`（**名值错位**），另有单字母成员 `j=106, w=119, x=120, y=121, z=122`（与其 ASCII 码同值）。因此：

* `prType` 一律使用 §6.4.3 表中的**整数字面量**（`constants.PR_*`：5/11/42/43/44/45/46/47/48），或宿主枚举对象的整数 `.value`；**禁止**按成员名（`getattr(EBrokerPriceType, "42")`、`EBrokerPriceType["76"]`）或 `str(member)` 反查/拼接价格类型。
* 宿主全局命名空间中的纯数字/单字母"枚举垃圾键"（`'48'`、`'49'`、`'j'`、`'w'`…）由 `ApiResolver` 过滤，绝不作为 API 名或价格类型来源（T-P2B-08）。
* `price_types.sh_best_enabled` 等配置只开关 §6.4.3 合法性矩阵，不改变 `prType` 数值；扩展新价格类型须以整数常量入 `constants.py`（Gateway/Agent 双端 parity）并补真机冒烟。

### 6.5 代码、品种、申报单位与价格合理性

* 规范代码 `^\d{6}\.(SH|SZ)$`；`.BJ` 首期拒绝。品种识别（前缀，可配置覆盖）：SH 主板 `600/601/603/605`；科创板 `688/689`；SH ETF `51x/56x/58x`；SH 可转债 `110/111/113/118`；SZ 主板 `000/001/002/003`；创业板 `300/301`；SZ ETF `159`；SZ 可转债 `123/127/128`。
* 买入数量：主板/创业板/ETF 100 整数倍；科创板 ≥200 且步长 1；可转债 10 整数倍；卖出只要求 `qty>0`；单笔上限 `max_order_qty`。
* **涨跌停价合理性**（N-N3）：合约详情的 `up_limit/down_limit` 只有满足 `0 < down_limit_e4 < up_limit_e4 < 10⁶ 元×E4` 才视为有效；否则（新股无涨跌幅限制期常见 0 或极大占位值）视为"无价格笼子"：跳过价格带校验，市价参考价回退到 LVC 对手一档（§8.2）。

### 6.6 broker_tag（投资备注）紧凑唯一映射

`userOrderId → m_strRemark` 在多数柜台有字节上限（常见 24~32 ASCII），外部 `client_order_id` 任意长度（≤128B UTF-8）。Gateway 为每笔委托分配与 cid 无关的短标签，并在同一事务中持久化映射链：

```
(strategy_id, client_order_id) ──UNIQUE──▶ order_uid ──UNIQUE──▶ broker_tag ──柜台回显 m_strRemark──▶ broker_order_id
```

| 段 | 长度 | 内容 |
|---|:-:|---|
| prefix | 1 | `broker_tag.prefix`（默认 `Q`） |
| node | 1 | `node_id`（`[0-9A-Z]`，部署内唯一） |
| day | 3 | `base36((trading_day − 2020‑01‑01).days)`，有效至 2147‑09‑27 |
| counter | 5 | `base36(n)`，每 `(node, trading_day)` 自 1 递增，日容量 60,466,175 |
| check | 1 | ISO 7064 MOD 37,36 校验字符（检出全部单字符替换与相邻换位） |

示例：`node=1`、`trading_day=2026‑12‑02`（day=2527→`1Y7`）、counter=1 → **`Q11Y700001G`**。

```python
B36 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"; EPOCH = date(2020, 1, 1); TAG_LEN = 11
def check_char(body: str) -> str:                      # ISO 7064 MOD 37,36（hybrid，M=36）
    p = 36
    for ch in body:
        s = (p + B36.index(ch)) % 36 or 36
        p = (s * 2) % 37
    return B36[(37 - p) % 36]
def make_tag(prefix: str, node: str, day: date, counter: int) -> str:
    body = prefix + node + _b36((day - EPOCH).days, 3) + _b36(counter, 5)
    return body + check_char(body)
def parse_tag(remark: str | None, prefix: str) -> ParsedTag | None:
    """remark.strip().upper()；长度 11、字母表、前缀、校验位全部通过才返回"""
```
* **分配**：在下单 UoW 内从 `tag_alloc(node_id, trading_day)` 取号并 +1（与订单插入同事务）。
* **唯一性**：同节点同日由持久化计数器保证；跨日由 day 段、跨节点由 node 段保证；**数据库丢失后的同日防碰撞**：账户进入 READY 前必须完成对账，对账时解析柜台当日全部本节点标签并 `next_counter = max(next_counter, max_seen + 1)`（§7.9.3）。
* **截断检测**：启动校验 `remark_max_len ≥ 11`；运行中观测到 remark 是本地某标签的真前缀 → `alert REMARK_TRUNCATED` 并将账户置 `DEGRADED`。
* **匹配**：`remark.strip().upper()` 与 `broker_tag` 全等；不做模糊认领（INV-7）。

### 6.7 认领一致性规则（按业务类别）

| 类别 | 业务 | 认领条件（在 tag 或合同编号命中之后） |
|---|---|---|
| 交易类 | opType ∉ {30, 32} | `symbol` 相等；柜台 `side` 已知时须相等；`volume == qty` |
| 现券还券 | 30 | `symbol` 相等；`volume == qty` |
| 直接还款 | 32 | **只** 以 `broker_tag` 全等认领；柜台 `side ∈ {NONE, null}`；不比较 symbol/qty/side |

任一条件不满足或同一订单出现不同合同编号 → 抛 `TagConflict`，由摄取层捕获：柜台记录转存 `broker_orders_external(conflict=1)`、`alert TAG_CONFLICT`，**不回滚** 本次 UoW（`agent_ingest` 照常前进，§7.8）。

### 6.8 资金、负债、持仓标准结构（全部定点 / 显式时间后缀）

```python
class Position(msgspec.Struct, kw_only=True):
    account_id: str; symbol: str
    total_qty: int; available_qty: int
    frozen_qty: int | None; yesterday_qty: int | None
    today_qty: int | None                    # max(0, total - yesterday)；yesterday 未知则 None
    on_road_qty: int | None
    cost_price_e4: int | None; last_price_e4: int | None
    market_value_e4: int | None; unrealized_pnl_e4: int | None
    obs_us: int

class StockAsset(msgspec.Struct, kw_only=True):
    account_id: str; account_type: str = "STOCK"
    total_asset_e4: int | None; available_cash_e4: int | None; frozen_cash_e4: int | None
    market_value_e4: int | None; withdrawable_e4: int | None; position_pnl_e4: int | None
    obs_us: int

class CreditAsset(msgspec.Struct, kw_only=True):
    account_id: str; account_type: str = "CREDIT"
    total_asset_e4: int | None; available_cash_e4: int | None; market_value_e4: int | None
    net_asset_e4: int | None; total_debt_e4: int | None
    fin_debt_e4: int | None; slo_debt_e4: int | None; slo_market_value_e4: int | None
    maintenance_ratio_bp: int | None         # 维持担保比例，万分比整数（2.35 → 23500；源值 scale 可配【VERIFY-10】）
    available_margin_e4: int | None
    fin_quota_max_e4: int | None; fin_quota_available_e4: int | None; fin_quota_used_e4: int | None
    slo_quota_max_e4: int | None; slo_quota_available_e4: int | None; slo_quota_used_e4: int | None
    slo_sell_balance_e4: int | None; used_slo_sell_balance_e4: int | None; surplus_slo_sell_balance_e4: int | None
    collateral_buy_available_e4: int | None
    fin_fee_e4: int | None; slo_fee_e4: int | None   # 仅 m_dFinFee/m_dSloFee（CCreditDetail 查柜台口径）；ACCOUNT 快照无 → None
    fin_interest_e4: int | None; slo_interest_e4: int | None  # m_dFinCompactInterest/m_dSloCompactInterest 合约利息（累计、不含费用，#21）
    withdrawable_e4: int | None
    obs_us: int

class CreditDebt(msgspec.Struct, kw_only=True):
    compact_id: str | None; kind: str                  # "FIN" | "SLO"
    symbol: str | None
    open_date: str | None; due_date: str | None        # 8 位 "YYYYMMDD"（Agent 已把 int 日期规范化）
    orig_qty: int | None; remaining_qty: int | None
    orig_amount_e4: int | None; remaining_amount_e4: int | None; interest_e4: int | None
    repaid_amount_e4: int | None                       # 已还金额（#21；融资合约：合约金额 = 已还 + 未还）
    total_interest_e4: int | None; repaid_interest_e4: int | None  # 合约息费 / 已还息费（合约息费 = 已还 + 未还 interest_e4）
    rate_bp: int | None                                # 合约年利率万分比（0.0329 → 329，ROUND_HALF_UP）；源值不在 [0, 1] → None
    renewal_status: int | None                         # 展期状态原始码 48..54（可申请…已取消），独立于合约状态，不参与了结/风控
    defer_times: int | None                            # 展期次数（0..999，越界 → None）
```
缺失字段为 `None`，不臆造；两融净持仓 = 担保品多头持仓 − `CreditDebt(kind=SLO).remaining_qty`。`AccountCache` 由状态型通知与查询刷新，`max_age_ms` 控制是否穿透到 Agent。

---

## 7. 订单状态机、SQLite WAL 持久化、seq 事件与重连对账闭环

### 7.1 SQLite 与工作单元

写连接（loop 线程独占，`isolation_level=None` 显式事务）：
```sql
PRAGMA journal_mode = WAL;          -- 启动断言返回 'wal'，否则拒绝启动
PRAGMA synchronous = NORMAL;        -- 进程崩溃不丢已提交事务；掉电可能丢最近少量事务（RB 接受）
PRAGMA busy_timeout = 5000;
PRAGMA foreign_keys = ON;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536;
PRAGMA mmap_size = 268435456;
PRAGMA wal_autocheckpoint = 1000;
PRAGMA journal_size_limit = 67108864;
```
只读连接（`file:<path>?mode=ro` + `PRAGMA query_only=ON`）供大查询在线程池中使用。

```python
class UnitOfWork:                         # 同步上下文管理器（INV-2）
    def __enter__(self):
        assert not self.db.in_tx; self.db.in_tx = True
        self.db.conn.execute("BEGIN IMMEDIATE"); self._state, self._io, self._undo = [], [], []
        return self
    def after_commit_state(self, fn): self._state.append(fn)   # 纯内存：索引、订单对象替换、风控差值、事件环
    def after_commit_io(self, fn): self._io.append(fn)         # 副作用：事件投递、发往 Agent、告警
    def on_rollback(self, fn): self._undo.append(fn)
    def __exit__(self, et, ev, tb):
        self.db.in_tx = False
        if et is not None: self._rollback(); return False
        try: self.db.conn.execute("COMMIT")
        except sqlite3.Error: self._rollback(); self.db.enter_safe_mode(); raise
        for fn in self._state:                                  # 必须不抛；若抛 → 内存与库不一致
            try: fn()
            except Exception:
                self.db.log.critical("after_commit_state failed"); self.db.enter_safe_mode()
                self.db.schedule_index_rebuild(); break
        for fn in self._io:                                     # 逐条隔离：一条失败不影响其余
            try: fn()
            except Exception: self.db.log.exception("after_commit_io failed")
        return False
```
* 顺序保证：内存索引（`by_tag`、`cid_index`、`by_broker`）先于网络发送与事件投递更新 —— 即使发送抛异常，紧随而来的柜台回报也能命中索引（N-B5）。
* `COMMIT` 失败 → **SAFE_MODE**：拒绝新单（`E_SAFE_MODE`），撤单与查询照常，CRITICAL 告警，不自动退出。
* 检查点：空闲每 60s `wal_checkpoint(PASSIVE)`；日切后 `wal_checkpoint(TRUNCATE)` + `PRAGMA optimize`。

### 7.2 存储模型（图 6）与 DDL

```mermaid
erDiagram
  AGENTS ||--o{ ACCOUNTS : "承载"
  AGENTS ||--o{ AGENT_INGEST : "实例摄取位点"
  ACCOUNTS ||--o{ ORDERS : "account_id"
  ACCOUNTS ||--o{ ACCOUNT_EVENTS : "account_id"
  ACCOUNTS ||--o{ BROKER_ORDERS_EXTERNAL : "account_id"
  ORDERS ||--o{ TRADES : "order_uid"
  ORDERS ||--o{ CANCEL_REQUESTS : "order_uid"
  ORDERS ||--o{ ACCOUNT_EVENTS : "order_uid"
  AGENTS {
    TEXT agent_id PK
    TEXT provider
    INTEGER link_epoch "每次 register 加 1"
    INTEGER instance_gen "新 instance_id 加 1"
    TEXT last_instance_id
  }
  ACCOUNTS {
    TEXT account_id PK "逻辑账户"
    TEXT provider UK "UNIQUE 三元组之一"
    TEXT broker_account_id UK "柜台资金号"
    TEXT account_type UK "STOCK 或 CREDIT"
    TEXT agent_id FK
    INTEGER enabled
  }
  AGENT_INGEST {
    TEXT agent_id PK
    TEXT instance_id PK
    INTEGER last_aseq
  }
  ORDERS {
    INTEGER order_uid PK
    TEXT strategy_id UK "幂等键之一"
    TEXT client_order_id UK "幂等键之一"
    TEXT account_id FK
    TEXT trading_day
    TEXT exchange "SH SZ NA"
    TEXT broker_tag UK
    TEXT broker_order_id "UNIQUE 含 exchange"
    TEXT state
    TEXT state_source "GATEWAY 或 BROKER"
    INTEGER price_e4
    INTEGER qty
    INTEGER amount_e4
    INTEGER filled_qty
    INTEGER filled_amount_e4
    INTEGER last_obs_gen
    INTEGER last_obs_aseq
    INTEGER last_obs_qseq
    INTEGER grace_enter_gen
    INTEGER grace_enter_aseq
  }
  TRADES {
    INTEGER trade_uid PK
    TEXT account_id
    TEXT trading_day
    TEXT exchange
    TEXT broker_trade_id
    TEXT broker_order_id
    INTEGER order_uid FK
    INTEGER price_e4
    INTEGER qty
    INTEGER amount_e4
  }
  ACCOUNT_EVENTS {
    TEXT account_id PK
    INTEGER seq PK
    TEXT owner_strategy_id
    INTEGER owner_prev_seq
    TEXT type "ack order_update trade"
    INTEGER order_uid FK
    TEXT payload_json "UTF-8 JSON 文本"
  }
  CANCEL_REQUESTS {
    INTEGER cancel_uid PK
    INTEGER order_uid FK
    TEXT source
    TEXT state
  }
  BROKER_ORDERS_EXTERNAL {
    TEXT account_id PK
    TEXT trading_day PK
    TEXT exchange PK
    TEXT broker_order_id PK
    INTEGER conflict
  }
  TAG_ALLOC {
    TEXT node_id PK
    TEXT trading_day PK
    INTEGER next_counter
  }
  RISK_SWITCHES {
    TEXT scope PK
    TEXT scope_id PK
    INTEGER paused
  }
```

```sql
-- storage/schema.sql   PRAGMA user_version = 1
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;   -- schema_version, db_uuid(seq_epoch), node_id

CREATE TABLE agents (
  agent_id TEXT PRIMARY KEY, provider TEXT NOT NULL,
  link_epoch INTEGER NOT NULL DEFAULT 0, instance_gen INTEGER NOT NULL DEFAULT 0,
  last_instance_id TEXT, last_register_us INTEGER, host TEXT, agent_version TEXT, py_version TEXT, dispatch_mode TEXT
) WITHOUT ROWID;

CREATE TABLE accounts (
  account_id        TEXT PRIMARY KEY,
  provider          TEXT NOT NULL,
  agent_id          TEXT NOT NULL REFERENCES agents(agent_id),
  broker_account_id TEXT NOT NULL,
  account_type      TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  enabled           INTEGER NOT NULL DEFAULT 1,
  created_us        INTEGER NOT NULL,
  updated_us        INTEGER NOT NULL,
  UNIQUE (provider, broker_account_id, account_type)
) WITHOUT ROWID;

CREATE TABLE agent_ingest (
  agent_id TEXT NOT NULL, instance_id TEXT NOT NULL, instance_gen INTEGER NOT NULL,
  last_aseq INTEGER NOT NULL DEFAULT 0, updated_us INTEGER NOT NULL,
  PRIMARY KEY (agent_id, instance_id)
) WITHOUT ROWID;

CREATE TABLE tag_alloc (
  node_id TEXT NOT NULL, trading_day TEXT NOT NULL, next_counter INTEGER NOT NULL,
  PRIMARY KEY (node_id, trading_day)
) WITHOUT ROWID;

CREATE TABLE orders (
  order_uid              INTEGER PRIMARY KEY AUTOINCREMENT,
  strategy_id            TEXT    NOT NULL,
  client_order_id        TEXT    NOT NULL,
  account_id             TEXT    NOT NULL REFERENCES accounts(account_id),
  account_type           TEXT    NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  trading_day            TEXT    NOT NULL,                       -- YYYYMMDD
  exchange               TEXT    NOT NULL CHECK (exchange IN ('SH','SZ','NA')),   -- NA：无代码的直接还款
  symbol                 TEXT    NOT NULL,                       -- 直接还款可为 ''
  biz                    TEXT    NOT NULL,
  risk_class             TEXT    NOT NULL,
  side                   TEXT    NOT NULL CHECK (side IN ('BUY','SELL','NONE')),
  price_type             TEXT    NOT NULL,
  price_e4               INTEGER NOT NULL DEFAULT 0,
  protect_price_e4       INTEGER,
  qty                    INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0),
  amount_e4              INTEGER,                                -- 仅 DIRECT_REPAY
  op_type                INTEGER NOT NULL,
  order_type             INTEGER NOT NULL,
  pr_type                INTEGER NOT NULL,
  ref_price_e4           INTEGER,
  notional_e4            INTEGER NOT NULL DEFAULT 0,
  broker_tag             TEXT    NOT NULL,
  broker_order_id        TEXT,
  state                  TEXT    NOT NULL,
  state_source           TEXT    NOT NULL DEFAULT 'GATEWAY' CHECK (state_source IN ('GATEWAY','BROKER')),
  broker_status          INTEGER,
  filled_qty             INTEGER NOT NULL DEFAULT 0,
  filled_amount_e4       INTEGER NOT NULL DEFAULT 0,
  avg_price_e4           INTEGER,
  status_filled_qty      INTEGER NOT NULL DEFAULT 0,
  status_filled_amount_e4 INTEGER NOT NULL DEFAULT 0,
  trade_qty_sum          INTEGER NOT NULL DEFAULT 0,
  trade_amount_sum_e4    INTEGER NOT NULL DEFAULT 0,
  cancel_state           TEXT    NOT NULL DEFAULT 'NONE',
  reject_code            TEXT,
  reject_msg             TEXT,
  recon_flag             TEXT,          -- NULL | PROBE | GRACE | NOT_FOUND | SUSPECT | RESURRECTED | MANUAL
  grace_enter_gen        INTEGER,
  grace_enter_aseq       INTEGER,
  grace_deadline_us      INTEGER,
  grace_misses           INTEGER NOT NULL DEFAULT 0,
  req_fingerprint        TEXT    NOT NULL,                       -- §7.4 v1 算法
  agent_id               TEXT    NOT NULL,
  agent_instance_id      TEXT,
  link_epoch             INTEGER,
  agent_req_id           INTEGER,
  last_obs_gen           INTEGER NOT NULL DEFAULT 0,
  last_obs_aseq          INTEGER NOT NULL DEFAULT 0,
  last_obs_qseq          INTEGER NOT NULL DEFAULT 0,
  ack_seq                INTEGER,
  tags_json              TEXT,
  created_us             INTEGER NOT NULL,
  sent_us                INTEGER,
  dispatched_us          INTEGER,
  broker_ack_us          INTEGER,
  updated_us             INTEGER NOT NULL,
  terminal_us            INTEGER,
  version                INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX ux_orders_idem   ON orders(strategy_id, client_order_id);
CREATE UNIQUE INDEX ux_orders_tag    ON orders(broker_tag);
CREATE UNIQUE INDEX ux_orders_broker ON orders(account_id, trading_day, exchange, broker_order_id)
       WHERE broker_order_id IS NOT NULL;
CREATE INDEX ix_orders_open ON orders(account_id, state)
       WHERE state NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED');
CREATE INDEX ix_orders_day  ON orders(trading_day, account_id, strategy_id);

CREATE TABLE trades (
  trade_uid INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id TEXT NOT NULL, trading_day TEXT NOT NULL,
  exchange TEXT NOT NULL CHECK (exchange IN ('SH','SZ','NA')),
  broker_trade_id TEXT NOT NULL, broker_order_id TEXT NOT NULL,
  order_uid INTEGER REFERENCES orders(order_uid),
  link_state TEXT NOT NULL CHECK (link_state IN ('LINKED','ORPHAN','EXTERNAL')),
  symbol TEXT NOT NULL, side TEXT, biz TEXT,
  price_e4 INTEGER NOT NULL, qty INTEGER NOT NULL, amount_e4 INTEGER NOT NULL, commission_e4 INTEGER,
  remark TEXT, trade_time TEXT,
  source TEXT NOT NULL CHECK (source IN ('CALLBACK','RECON')),
  recv_us INTEGER NOT NULL
);
CREATE UNIQUE INDEX ux_trades_key ON trades(account_id, trading_day, exchange, broker_trade_id, broker_order_id);
CREATE INDEX ix_trades_order  ON trades(order_uid);
CREATE INDEX ix_trades_orphan ON trades(account_id, trading_day, exchange, broker_order_id) WHERE link_state = 'ORPHAN';

CREATE TABLE account_events (
  account_id        TEXT    NOT NULL,
  seq               INTEGER NOT NULL,
  owner_strategy_id TEXT,                         -- NULL：外部委托等账户级事件
  owner_prev_seq    INTEGER NOT NULL,             -- pseq
  type              TEXT    NOT NULL CHECK (type IN ('ack','order_update','trade')),
  order_uid         INTEGER,
  trading_day       TEXT    NOT NULL,
  ts_us             INTEGER NOT NULL,
  payload_json      TEXT    NOT NULL,             -- 紧凑 UTF-8 JSON（§12），可用 json_extract() 排障
  PRIMARY KEY (account_id, seq)
) WITHOUT ROWID;
CREATE INDEX ix_events_owner ON account_events(account_id, owner_strategy_id, seq);
CREATE INDEX ix_events_day   ON account_events(trading_day);

CREATE TABLE cancel_requests (
  cancel_uid INTEGER PRIMARY KEY AUTOINCREMENT,
  order_uid INTEGER NOT NULL REFERENCES orders(order_uid),
  strategy_id TEXT, client_cancel_id TEXT,
  source TEXT NOT NULL CHECK (source IN ('CALLER','KILL','ADMIN','STRATEGY','DISCONNECT')),   -- 后三者为 Phase 2+ 预留值
  state TEXT NOT NULL CHECK (state IN ('DEFERRED','SENT','ACCEPTED','FAILED','DONE','ABANDONED')),
  err_code TEXT, err_msg TEXT, created_us INTEGER NOT NULL, updated_us INTEGER NOT NULL
);
CREATE UNIQUE INDEX ux_cancel_idem ON cancel_requests(strategy_id, client_cancel_id) WHERE client_cancel_id IS NOT NULL;
CREATE INDEX ix_cancel_order ON cancel_requests(order_uid);

CREATE TABLE broker_orders_external (
  account_id TEXT NOT NULL, trading_day TEXT NOT NULL, exchange TEXT NOT NULL, broker_order_id TEXT NOT NULL,
  symbol TEXT, remark TEXT, status INTEGER, volume INTEGER, traded_volume INTEGER, price_e4 INTEGER,
  op_name TEXT, conflict INTEGER NOT NULL DEFAULT 0, last_obs_json TEXT, updated_us INTEGER NOT NULL,
  PRIMARY KEY (account_id, trading_day, exchange, broker_order_id)
) WITHOUT ROWID;

CREATE TABLE risk_switches (
  scope TEXT NOT NULL CHECK (scope IN ('GLOBAL','ACCOUNT','STRATEGY')), scope_id TEXT NOT NULL,
  paused INTEGER NOT NULL, reason TEXT, actor TEXT, ts_us INTEGER NOT NULL,
  PRIMARY KEY (scope, scope_id)
) WITHOUT ROWID;

CREATE TABLE recon_runs (
  run_id INTEGER PRIMARY KEY AUTOINCREMENT, account_id TEXT NOT NULL, trigger TEXT NOT NULL,
  query_seq INTEGER, started_us INTEGER NOT NULL, finished_us INTEGER, result TEXT, stats_json TEXT
);
CREATE TABLE audit_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT, ts_us INTEGER NOT NULL, actor TEXT NOT NULL,
  action TEXT NOT NULL, target TEXT, detail_json TEXT
);
```

### 7.3 订单状态机（图 5）

```mermaid
stateDiagram-v2
  direction LR
  state "UNKNOWN（受控人工核查，非终态）" as UNK
  state "REJECTED（GATEWAY 推断，可复活）" as REJ_GW
  state "REJECTED（BROKER 事实，吸收）" as REJ_BK
  state "EXPIRED（GATEWAY 推断，可复活）" as EXP_GW
  [*] --> SUBMITTING: 幂等与风控通过，UoW 落库
  [*] --> REJ_GW: 风控决策拒绝，落库并发 ack
  SUBMITTING --> SUBMITTED: rpc_resp 成功或柜台 48/49
  SUBMITTING --> ACCEPTED: 柜台 50 先于响应到达
  SUBMITTED --> ACCEPTED: 柜台 50
  SUBMITTING --> REJ_GW: RPC 错误或可证明未执行
  SUBMITTING --> REJ_BK: order_error 或 57
  SUBMITTED --> REJ_BK: order_error 或 57
  ACCEPTED --> REJ_BK: 57 废单
  SUBMITTING --> UNK: GRACE 期满
  SUBMITTED --> UNK: GRACE 期满
  UNK --> ACCEPTED: 迟到认领，按柜台状态推进
  UNK --> REJ_GW: 人工裁决
  UNK --> EXP_GW: 收盘终对账仍未见
  ACCEPTED --> PARTIALLY_FILLED: 成交或 55
  ACCEPTED --> CANCEL_PENDING: 51，要求 ObsKey 更新
  PARTIALLY_FILLED --> CANCEL_PENDING: 52，要求 ObsKey 更新
  CANCEL_PENDING --> ACCEPTED: 撤单被拒 50，要求 ObsKey 更新
  CANCEL_PENDING --> PARTIALLY_FILLED: 撤单被拒 55，要求 ObsKey 更新
  CANCEL_PENDING --> CANCELLED: 53 或 54
  CANCEL_PENDING --> FILLED: 56 或成交累计满额
  ACCEPTED --> FILLED: 56 或成交满额
  PARTIALLY_FILLED --> FILLED: 56 或成交满额
  ACCEPTED --> EXP_GW: 收盘后柜台仍非终态
  PARTIALLY_FILLED --> EXP_GW: 收盘后柜台仍非终态
  REJ_GW --> ACCEPTED: RESURRECTED 柜台事实覆盖
  EXP_GW --> CANCELLED: RESURRECTED 柜台确认已撤
  FILLED --> [*]
  CANCELLED --> [*]
  REJ_BK --> [*]
  note right of CANCEL_PENDING
    ObsKey = (instance_gen, aseq, query_seq) 字典序比较
    进入与退出 CANCEL_PENDING 都要求观测更新
    cancel_state 为 FAILED 时忽略旧的 51 或 52 快照
  end note
```

#### 7.3.1 状态、秩、来源

| 状态 | 秩 | 终态 | 说明 |
|---|:-:|:-:|---|
| SUBMITTING | 1 | | 已落库并写入 Agent 链路 |
| SUBMITTED | 2 | | passorder 已执行 / 柜台 48–49 |
| UNKNOWN | 2* | | 宽限期满仍未见；*任何柜台事实均可覆盖 |
| ACCEPTED | 3 | | 柜台 50 |
| PARTIALLY_FILLED | 4 | | |
| CANCEL_PENDING | 5 | | 51/52（与 3/4 之间存在环：撤单被拒） |
| FILLED / CANCELLED / REJECTED / EXPIRED | 9 | ✔ | |

**终态吸收规则**：`state_source=BROKER` 的终态绝对吸收；`state_source=GATEWAY` 的终态（风控决策拒绝除外，见下）可被柜台事实覆盖 → `recon_flag=RESURRECTED`、CRITICAL 告警、风控重新计入（INV-8）。风控决策拒绝的订单从未发往 Agent，柜台不可能出现其 tag，故该规则对其无实际影响。

#### 7.3.2 柜台状态码映射（`m_nOrderStatus`）

| 码 | 含义 | 目标 | | 码 | 含义 | 目标 |
|:-:|---|---|---|:-:|---|---|
| 48 | 未报 | SUBMITTED | | 53 | 部撤 | CANCELLED（filled>0） |
| 49 | 待报 | SUBMITTED | | 54 | 已撤 | CANCELLED |
| 50 | 已报 | ACCEPTED（filled>0 → PARTIALLY_FILLED） | | 55 | 部成 | PARTIALLY_FILLED |
| 51 | 已报待撤 | CANCEL_PENDING | | 56 | 已成 | FILLED |
| 52 | 部成待撤 | CANCEL_PENDING | | 57 | 废单 | REJECTED（`E_QMT_REJECTED`，msg=cancel_info） |
| 其他 | 未知（含 255） | 不改状态，记录并告警 `UNKNOWN_BROKER_STATUS` | | | | |

#### 7.3.3 观测序 `ObsKey = (instance_gen, aseq, query_seq)`

| 观测来源 | `instance_gen` | `aseq` | `query_seq` |
|---|---|---|---|
| 回调（`order_update/trade/order_error`） | 当前 Agent 实例代数 | 事件自身 aseq | 0 |
| 对账查询结果 | 同上 | 查询 **开始前** 的 `aseq_at` | Gateway 全局单调递增 ≥1（启动时取 `MAX(orders.last_obs_qseq)`） |
| RPC 结果 / 网关推断 | — | — | 不参与比较（只影响单调部分） |

字典序比较的含义：更晚的回调 `(1,101,0)` 优先于更早发起的查询 `(1,100,5)`；在相同 `aseq_at` 上后发的查询 `(1,100,6)` 优先于先发查询与同 aseq 回调 `(1,100,0)` —— 因此"撤单被拒回调丢失"会被下一次查询修复（N-M2），而"迟到的旧查询快照"不能倒退状态（C-B4）。

#### 7.3.4 委托观测应用算法（纯函数）

```python
def apply_order_obs(o: Order, b: BrokerOrderObs, obs: ObsKey) -> Order | None:
    n = o.evolve()
    sysid = clean_sysid(b.order_sys_id)                       # "" / "0" → None（N-B5）
    if sysid is not None:
        if n.broker_order_id is None: n.broker_order_id = sysid; n.broker_ack_us = now_us()
        elif n.broker_order_id != sysid: raise TagConflict(o, b)          # 由摄取层捕获，不回滚
    if b.traded_volume is not None:
        amt = b.traded_amount_e4 or (b.traded_price_e4 * b.traded_volume if b.traded_price_e4 else 0)   # N-M7 回退
        if b.traded_volume > n.status_filled_qty:
            n.status_filled_qty, n.status_filled_amount_e4 = b.traded_volume, amt
        elif b.traded_volume == n.status_filled_qty and n.status_filled_amount_e4 == 0 and amt > 0:
            n.status_filled_amount_e4 = amt                   # 同成交量下单调补全成交额
    n.recompute_fills()
    tgt = STATUS_MAP.get(b.status)
    newer = obs > o.last_obs                                  # 三元组字典序
    if tgt is None:
        n.alerts.append("UNKNOWN_BROKER_STATUS")
    elif o.is_terminal and o.state_source is StateSource.BROKER:
        if tgt.is_terminal and tgt is not o.state: n.alerts.append("STATE_CONFLICT")
    elif tgt.is_terminal:
        n.set_state(tgt, StateSource.BROKER)                  # 柜台终态无条件生效
        if o.is_terminal: n.mark_resurrected()
    elif tgt is OrderState.CANCEL_PENDING:
        if o.is_terminal:                                     # GATEWAY 推断终态被"待撤"事实复活
            n.set_state(OrderState.CANCEL_PENDING, StateSource.BROKER); n.mark_resurrected()
        elif o.cancel_state is CancelState.FAILED and not newer:
            pass                                              # 已知撤单被拒，忽略旧 51/52 快照
        elif newer or o.state is OrderState.UNKNOWN:
            n.set_state(OrderState.CANCEL_PENDING, StateSource.BROKER)
    else:                                                     # SUBMITTED / ACCEPTED / PARTIALLY_FILLED
        t2 = OrderState.PARTIALLY_FILLED if n.filled_qty > 0 and tgt.rank < 4 else tgt
        if o.is_terminal:
            n.set_state(t2, StateSource.BROKER); n.mark_resurrected()
        elif o.state is OrderState.CANCEL_PENDING:
            if newer:                                         # 撤单被拒（R4）
                n.set_state(t2, StateSource.BROKER); n.cancel_state = CancelState.FAILED
                n.alerts.append("CANCEL_REJECTED")
        elif o.state is OrderState.UNKNOWN or t2.rank > o.state.rank:
            n.set_state(t2, StateSource.BROKER)               # 只升不降
    if not n.is_terminal and n.qty > 0 and n.filled_qty >= n.qty:
        n.set_state(OrderState.FILLED, StateSource.BROKER)
    if newer:
        n.last_obs = obs; n.broker_status = b.status
    if n.state is OrderState.CANCELLED and n.cancel_state in (CancelState.SENT, CancelState.ACCEPTED):
        n.cancel_state = CancelState.DONE
    if n.state is OrderState.FILLED and n.cancel_state in (CancelState.SENT, CancelState.ACCEPTED):
        n.cancel_state = CancelState.FAILED
    return n if n.visible_diff(o) else None                  # 无可见变化 → 不产生事件
```

#### 7.3.5 成交应用算法

```python
def apply_trade(o: Order, t: BrokerTradeObs) -> Order:
    # 调用方已 INSERT OR IGNORE 写入 trades；重复（rowcount==0）不会调用本函数
    n = o.evolve()
    sysid = clean_sysid(t.order_sys_id)
    if n.broker_order_id is None and sysid is not None: n.broker_order_id = sysid
    n.trade_qty_sum += t.volume; n.trade_amount_sum_e4 += t.amount_e4
    n.recompute_fills()
    if n.qty > 0 and n.trade_qty_sum > n.qty: n.alerts.append("OVERFILL")
    resurrect = o.is_terminal and o.state_source is StateSource.GATEWAY
    if o.is_terminal and o.state_source is StateSource.BROKER:
        pass                                                  # 终态后迟到成交：只增成交量
    elif n.qty > 0 and n.filled_qty >= n.qty:                 # qty>0 守卫（非交易类不由成交推进）
        n.set_state(OrderState.FILLED, StateSource.BROKER)
    elif o.state is OrderState.CANCEL_PENDING:
        pass                                                  # 撤单中成交：保持待撤
    elif resurrect or o.state is OrderState.UNKNOWN or o.state.rank < OrderState.PARTIALLY_FILLED.rank:
        n.set_state(OrderState.PARTIALLY_FILLED, StateSource.BROKER)
    if resurrect: n.mark_resurrected()
    return n
```
`recompute_fills()`：`trade_qty_sum ≥ status_filled_qty` 时用成交明细的量与额，否则用委托状态的量与额；`avg_price_e4` 按 §6.2 整数四舍五入。

#### 7.3.6 竞态目录

| # | 竞态 | 处理 |
|---|---|---|
| R1 | 成交回报早于委托确认 | 按 remark→tag 或合同编号认领；直接升至 PARTIALLY_FILLED/FILLED；随后的 `50` 秩低，只补身份 |
| R2 | 成交到达时无法匹配 | 存为 `ORPHAN`；认领合同编号的同一事务内链接孤儿并逐条 `apply_trade` |
| R3 | 撤单中成交 | 保持 CANCEL_PENDING、成交量增长；最终 53→CANCELLED 或 56→FILLED(`cancel_state=FAILED`) |
| R4 | 撤单被拒（51 后回到 50/55） | 仅 ObsKey 更新的观测可退出 CANCEL_PENDING；`cancel_state=FAILED` |
| R5 | 重复回报 | 委托：无可见差异不产生事件；成交：唯一键去重 |
| R6 | 部分成交累计 | 明细与状态取 max；整数均价 |
| R7 | 终态后迟到成交 | 只记成交与推 trade；状态不变 |
| R8 | 旧查询快照晚到 | 非终态只升不降；环路转移要求 ObsKey 更新 |
| R9 | `rpc_resp ok` 晚于回调 | 只在 SUBMITTING 时推进，否则只记 `dispatched_us` |
| R10 | passorder 抛异常但柜台已收单 | GATEWAY 终态被柜台事实复活 |
| R11 | 撤单时尚无合同编号 | `cancel_state=DEFERRED`；认领事务的 `after_commit_io` 自动发撤单 |
| R12 | 同 tag 不同合同编号 / 一致性校验失败 | `TagConflict` → 外部单 + 告警，不回滚（§6.7） |
| R13 | `order_error` 与 57 双到 | 第二个无可见变化 |
| R14 | 48/49 阶段合同编号为 `"0"` | 清洗为 `None`，不写唯一索引、不触发冲突 |
| R15 | 撤单被拒回调丢失 | 后续对账查询的 `query_seq` 使其成为更新观测，订单退出 CANCEL_PENDING |
| R16 | 对账等待期间收到 `order_error` | 悬空裁决前重新加载订单，已终态则跳过（§7.9.4） |

### 7.4 去会话化服务入口：`CallerContext` 与下单幂等

```python
@dataclass(frozen=True, slots=True)
class CallerContext:                                  # core/caller.py（INV-14）
    caller_id: str                                    # Phase 1："internal:<name>"；〔P2+〕"admin:<令牌名>"、"strategy:<id>"
    caller_kind: Literal["internal", "admin", "strategy"]
    allowed_accounts: frozenset[str] | None           # None = 全部逻辑账户
    allowed_owners: frozenset[str] | None             # 可作为订单 owner 的 strategy_id；None = 任意
    can_trade: bool
    observe_all: bool

@dataclass(frozen=True, slots=True)
class PlaceOrderCmd:
    strategy_id: str                                  # 订单 owner，^[A-Za-z0-9_.-]{1,64}$
    client_order_id: str                              # ≤128B UTF-8，唯一范围 (strategy_id, 全部历史)
    account_id: str
    biz: OrderBiz
    symbol: str | None = None                         # DIRECT_REPAY 可空
    qty: int | None = None                            # DIRECT_REPAY 必须为空
    amount_e4: int | None = None                      # 仅 DIRECT_REPAY
    price_type: PriceType = PriceType.LIMIT
    price_e4: int | None = None
    protect_price_e4: int | None = None
    tags: Mapping[str, str] | None = None             # ≤1 KiB，不参与指纹
```

**`req_fingerprint` v1（跨语言逐字节一致）**：对 **归一化后**（别名替换、symbol 大写；**不** 填充配置默认值）的命令拼接
`"v1|{account_id}|{symbol or ''}|{biz}|{price_type}|{qty or 0}|{price_e4 or 0}|{protect_price_e4 or 0}|{amount_e4 or 0}"`，
取 UTF-8 字节的 SHA-256 小写 hex 前 32 位。黄金向量：

| 规范串 | fingerprint |
|---|---|
| `v1\|htsc_credit_01\|600000.SH\|MARGIN_BUY\|LIMIT\|1000\|102300\|0\|0` | `209d4644e1dce621c0d52b28aea1b119` |
| `v1\|htsc_credit_01\|\|DIRECT_REPAY\|LIMIT\|0\|0\|0\|123456700` | `d2fea7b0cdee549a3dc27fc9900e9c36` |

```python
def place_order(self, ctx: CallerContext, cmd: PlaceOrderCmd) -> PlaceOrderResult:   # 同步段（无 await）
    self._authorize(ctx, cmd)                         # can_trade、allowed_accounts、allowed_owners → E_FORBIDDEN
    acct = self.accounts.get(cmd.account_id)          # E_UNKNOWN_ACCOUNT
    norm = normalize_and_validate(acct, cmd, self.instruments)   # E_INVALID_PARAM（不落库）
    fp = fingerprint_v1(norm)
    uid = self.cid_index.get((cmd.strategy_id, cmd.client_order_id)) \
          or self.repo.find_uid_by_cid(cmd.strategy_id, cmd.client_order_id)
    if uid is not None:
        o = self.orders.get_or_load(uid)
        if o.req_fingerprint != fp: raise GatewayError("E_IDEMPOTENCY_CONFLICT", data=o.snapshot())
        return PlaceOrderResult(order=o.snapshot(), ack_seq=o.ack_seq, duplicate=True)    # 绝不重复报单
    self._check_available(acct)                       # E_SAFE_MODE / E_AGENT_OFFLINE / E_ACCOUNT_NOT_READY / E_AGENT_DEGRADED / E_BUSY
    decision = self.risk.check(acct, norm)            # 瞬时类 E_RISK_PAUSED / E_RISK_RATE 直接抛出（不落库）
    with UnitOfWork(self.db) as uow:
        tag = self.tags.allocate(uow, acct.trading_day())
        if decision.ok:
            link = self.agents.link_for(acct); req_id = link.reserve_req_id()
            o = self.repo.insert(uow, norm, tag=tag, fp=fp, state="SUBMITTING", agent_req_id=req_id,
                                 agent_instance_id=link.instance_id, link_epoch=link.epoch, sent_us=now_us())
            ev = self.bus.emit(uow, acct.account_id, cmd.strategy_id, "ack", o.uid, AckPayload.place(True, o))
            uow.after_commit_state(lambda: (self.index_new(o), self.risk.apply_delta(None, o)))
            uow.after_commit_io(lambda: link.send_place_order(req_id, to_agent_params(acct, o)))   # INV-3
        else:
            o = self.repo.insert(uow, norm, tag=tag, fp=fp, state="REJECTED", state_source="GATEWAY",
                                 reject_code=decision.code, reject_msg=decision.msg)
            ev = self.bus.emit(uow, acct.account_id, cmd.strategy_id, "ack", o.uid, AckPayload.place(False, o))
            uow.after_commit_state(lambda: self.index_new(o))
        self.repo.set_ack_seq(uow, o.uid, ev.seq)
    return PlaceOrderResult(order=o.snapshot(), ack_seq=ev.seq, duplicate=False)
```
* **拒绝分类**：不落库（同 cid 可直接重试）：`E_INVALID_PARAM`、`E_FORBIDDEN`、`E_UNKNOWN_ACCOUNT`、`E_SAFE_MODE`、`E_AGENT_OFFLINE`、`E_ACCOUNT_NOT_READY`、`E_AGENT_DEGRADED`、`E_BUSY`、`E_RISK_PAUSED`、`E_RISK_RATE`；落库为 REJECTED + `ack(accepted=false)`：其余 `E_RISK_*` 决策码（同 cid 重试返回同一拒绝快照）。
* Agent 响应：`pending_place[req_id] → order_uid`；成功 → SUBMITTED（仅当仍为 SUBMITTING）；失败 → REJECTED/GATEWAY；超时或断开 → 不改状态、`recon_flag=PROBE`，触发 `sys.dispatch_status` 探测（§7.9.4）。
* **幂等闭环（INV-6）**：UNIQUE(strategy_id, client_order_id) + 内存索引；链路 `sid` 栅栏与断线丢弃；Agent 投递日志去重；Gateway **从不自动重发** SUBMITTING 订单。

### 7.5 撤单

1. 归属校验（`allowed_owners`）；终态 → `E_ORDER_TERMINAL`；`cancel_state ∈ {SENT, ACCEPTED}` 且距上次发送 < `cancel_resend_ms`(3000；≥ 实测柜台撤单传播 ~1.9s，Issue #4) → 幂等返回；`client_cancel_id` 唯一索引保证重试幂等。
2. UoW：插入 `cancel_requests`；有合同编号且账户 READY/DEGRADED → `SENT`，否则 `DEFERRED`；emit `ack(kind="cancel")`；`after_commit_io` 发送 `cancel_order{broker_order_id, cancel_key=str(cancel_uid)}`。
3. Agent 返回 `accepted=true` → `ACCEPTED`（等待 51/54）；`false` 或异常 → `FAILED`（`E_QMT_CANCEL_FAILED`）+ order_update。
4. DEFERRED 触发点：认领合同编号的事务、账户转 READY；订单已终态 → `ABANDONED`。

### 7.6 seq 分配与事件总线

```python
class EventSubscriber(Protocol):                     # Phase 1：QueueEventSubscriber；〔P2+〕StrategySession / SSE
    subscriber_id: str
    def can_see(self, ev: "StoredEvent") -> bool: ...
    def is_live(self, account_id: str) -> bool: ...
    def deliver(self, ev: "StoredEvent") -> bool: ...   # False = 订阅者积压超限 → 总线将其摘除并关闭
    async def wait_capacity(self) -> None: ...

class EventBus:
    head: dict[str, int]                              # account → 最后 seq（启动：SELECT MAX(seq)）
    owner_last: dict[tuple[str, str | None], int]     # (account, owner) → 最后 seq
    ring: dict[str, deque["StoredEvent"]]             # 每账户最近 50,000 条
    subs: dict[str, set[EventSubscriber]]

    def emit(self, uow, acc, owner, etype, order_uid, payload) -> "StoredEvent":
        prev_head = self.head.get(acc, 0); prev_owner = self.owner_last.get((acc, owner), 0)
        seq = prev_head + 1
        text = msgspec.json.encode(payload).decode()  # 紧凑 JSON，字段契约见 §12
        uow.execute("INSERT INTO account_events(account_id,seq,owner_strategy_id,owner_prev_seq,type,"
                    "order_uid,trading_day,ts_us,payload_json) VALUES(?,?,?,?,?,?,?,?,?)",
                    (acc, seq, owner, prev_owner, etype, order_uid, trading_day(), now_us(), text))
        self.head[acc] = seq; self.owner_last[(acc, owner)] = seq
        uow.on_rollback(lambda: self._restore(acc, owner, prev_head, prev_owner))
        ev = StoredEvent(acc, seq, prev_owner, owner, etype, order_uid, text)
        uow.after_commit_state(lambda: self.ring[acc].append(ev))
        uow.after_commit_io(lambda: self._publish(ev))
        return ev

    def _publish(self, ev) -> None:                   # 提交后按 seq 顺序执行（INV-4）
        for sub in list(self.subs.get(ev.account_id, ())):
            if sub.can_see(ev) and sub.is_live(ev.account_id) and not sub.deliver(ev):
                self.detach(sub, reason="overflow")
```
单线程 + UoW 内无 await ⇒ seq 分配无锁且连续；回滚恢复计数器 ⇒ 无空洞。〔P2+〕向策略网络推送时由 `StoredEvent.frame(codec)` 按编码惰性缓存（每种编码只编码一次）。

### 7.7 事件补发 → 实时的无锁原子衔接

Phase 1 由 `GatewayService.stream_events()`（§10）使用；〔P2+〕策略 `hello(last_seq_map)` 复用同一算法。

```python
async def attach(self, sub: EventSubscriber, acc: str, after_seq: int) -> None:
    st = sub.stream(acc); st.mode = "REPLAYING"; st.cursor = after_seq
    while True:
        head = self.head.get(acc, 0)                              # (a)
        if st.cursor >= head:
            st.mode = "LIVE"                                      # (b) 与 (a) 同一同步段
            sub.deliver_marker("replay_done", acc, head); return
        hi = min(head, st.cursor + 500)
        for ev in self.read_range(acc, st.cursor + 1, hi, viewer=sub):   # 环形缓存或 DB，同步
            if not sub.deliver(ev): self.detach(sub, "overflow"); return
        st.cursor = hi                                            # 按扫描区间推进（含不可见事件）
        await sub.wait_capacity()                                 # 流控，此处才让出 loop
```
**正确性**：(a)(b) 之间无 await，故不可能有事件在两者之间提交 ⇒ seq ≤ head 的事件由补发区间连续覆盖，seq > head 的事件由 `_publish` 实时推送（不漏）；REPLAYING 期间 `_publish` 跳过该订阅者（不重）；补发帧在 (b) 前按 seq 升序入队，实时帧在 (b) 后按提交序入队（不乱序）；正确性只依赖"单线程 + 同步段无 await"，无锁、无额外缓冲。
可见性：`owner_strategy_id ∈ allowed_owners`（或 `observe_all`）；`after_seq = -1` 直接实时；`after_seq + 1 < retention_low` → 先投递 `resync` 标记再从保留下界补发。

### 7.8 Agent 事件摄取

```python
def on_agent_event(self, link: AgentLink, env: Envelope) -> None:           # 同步，on_frame 调用
    if env.aseq <= link.ingest_last: return
    gap = env.aseq > link.ingest_last + 1
    obs = ObsKey(link.instance_gen, env.aseq, 0)
    with UnitOfWork(self.db) as uow:
        acct = self.agents.route_inbound(link, env.p)                       # 四元组入站翻译（§6.3）
        if env.t == "order_update":  self._ingest_order(uow, acct, decode(BrokerOrder, env.p), obs, "CALLBACK")
        elif env.t == "trade":       self._ingest_trade(uow, acct, decode(BrokerTrade, env.p), "CALLBACK")
        elif env.t == "order_error": self._ingest_order_error(uow, acct, decode(BrokerOrderError, env.p))
        self.repo.set_ingest(uow, link.agent_id, link.instance_id, env.aseq)
    link.ingest_last = env.aseq; link.ack_counter_tick(env.aseq)            # 每 128 条发 ev_ack
    if gap: self.reconciler.request(link, "aseq_gap")

def _ingest_order(self, uow, acct, b, obs, source) -> None:
    o = self._match(acct, b)        # ① (account, day, exchange, sysid) → ② parse_tag(remark) 命中 by_tag → ③ None
    if o is None:
        self.repo.upsert_external(uow, acct, b); return
    try:
        self._check_claim_consistency(o, b)                                 # §6.7
        n = apply_order_obs(o, b, obs)
    except TagConflict:
        self.repo.upsert_external(uow, acct, b, conflict=True)
        uow.after_commit_io(lambda: self.alert("TAG_CONFLICT", order_uid=o.uid, broker=b)); return
    if n is not None: self._commit_order_change(uow, o, n)                  # 落库 + order_update 事件 + 双钩子
```
`_ingest_trade`：`INSERT OR IGNORE`（重复直接返回）→ 匹配（合同编号 → remark tag → 孤儿/外部）→ `apply_trade` → emit `trade` + `order_update`。`account_update/position_update` 不走 UoW，直接更新 `AccountCache`（C-M4）。

### 7.9 重连对账闭环

#### 7.9.1 核心交易闭环与异常重连对账时序（图 4）

```mermaid
sequenceDiagram
  autonumber
  participant C as 调用方 GatewayService
  participant GW as 领域与核心层
  participant DB as SQLite WAL
  participant AG as qmt_agent
  participant QMT as 大 QMT 与柜台
  C->>GW: place_order(ctx, client_order_id ...)
  GW->>GW: 幂等索引命中则直接返回既有快照
  GW->>GW: 风控检查（e4 定点整数）
  GW->>DB: UoW 写入 orders(SUBMITTING, broker_tag) 与 ack 事件 seq=n
  DB-->>GW: COMMIT 成功
  GW-->>C: ack seq=n 与订单快照
  GW->>AG: rpc_req place_order(sid, broker_tag, ttl_ms)
  AG->>AG: 投递日志 RECEIVED 到 DISPATCHING
  AG->>QMT: passorder(..., userOrderId=broker_tag)
  Note over GW,AG: 网络闪断，链路断开
  AG--xGW: rpc_resp 成功（丢失）
  QMT-->>AG: order_callback 50（m_strRemark=broker_tag）
  AG->>AG: 分配 aseq 并存入 RetxBuffer（无 live 连接，仅缓存）
  AG->>GW: 新连接 register(instance_id, aseq_head)
  GW-->>AG: register_ack(link_epoch, last_aseq)
  AG->>GW: 重传 aseq 大于 last_aseq 的事件
  GW->>DB: 认领 broker_order_id，order_update seq=n+1
  GW->>AG: sys.dispatch_status(仍悬空的 broker_tag)
  AG-->>GW: 投递日志条目
  GW->>AG: query_orders 与 query_trades（全量）
  AG->>QMT: get_trade_detail_data ORDER 与 DEAL
  AG-->>GW: 委托与成交快照（aseq_at）
  alt 柜台可见该 tag
    GW->>DB: 认领并推进状态，补发 trade 与 order_update 事件
  else 投递日志可证明未执行
    GW->>DB: REJECTED，E_NOT_DELIVERED
  else 已执行但柜台未见
    GW->>DB: 进入 GRACE，持久化 grace_enter_gen 与 grace_enter_aseq
    loop 每 5 秒增量跟进（only_tags）
      GW->>AG: query_orders(only_tags)
      AG-->>GW: 过滤后的快照
    end
    GW->>DB: 30 秒且连续 3 次未命中，转 UNKNOWN 并告警
  end
  GW->>GW: 账户 READY，对齐行情订阅差量
```

#### 7.9.2 账户就绪状态机与触发

```
OFFLINE ──register 成功──▶ RECONCILING ──全量对账成功──▶ READY ⇄ DEGRADED（hb.degraded）
   ▲          │ 失败：退避 1,2,4…30s，3 次失败告警 RECON_FAILED                    │
   └──────────────────────────── 链路断开（任意状态）─────────────────────────────┘
```
仅 READY 接受新单；撤单在 READY/DEGRADED 直接发送，否则 DEFERRED。状态变化推送 `agent_status`（非 seq，Phase 1 经服务接口的状态订阅获得）。

| 触发 | 范围 | 查询 | 阻塞新单 |
|---|---|---|:-:|
| T1 register（首连/重连/实例重启） | 该 Agent 全部账户 | 全量 | 是 |
| T2 周期（`recon.periodic_s`=300，交易时段） | READY 账户 | 全量 + 增量短路 | 否 |
| T3 宽限期跟进（每 `requery_ms`=5000） | 有 GRACE 订单的账户 | `only_tags` 过滤 | 否 |
| T4 收盘终对账（`eod_time`="15:40"） | 全部 READY 账户 | 全量 | 否 |
| T5 服务接口手动触发 | 指定账户 | 全量 | 否 |
| T6 aseq 缺口 / `retx_overflow` | 该 Agent | 全量 | 否 |
| T7 下单 RPC 超时 | 单订单 | 仅 `sys.dispatch_status` | 否 |

#### 7.9.3 对账过程（含增量短路）

```python
async def reconcile(self, acct: AccountRef, trigger: str) -> None:
    link = self.agents.link_for(acct)
    full = trigger != "grace"
    dangling = [o for o in self.oms.open_orders(acct.account_id)
                if o.broker_order_id is None and o.state in ("SUBMITTING", "SUBMITTED", "UNKNOWN")]
    js = await link.call("sys.dispatch_status", {"keys": [o.broker_tag for o in dangling]}) if dangling else None
    filt = {} if full else {"only_tags": self.grace_tags(acct)}
    orders = await link.call("query_orders", {**link.p_acc(acct), **filt})   # 屏障：重传事件已先于此响应应用（§4.8）
    trades = await link.call("query_trades", {**link.p_acc(acct), **filt})
    qseq = self.next_query_seq()
    obs = ObsKey(link.instance_gen, orders["aseq_at"], qseq)
    new_trades = [t for t in trades["trades"] if trade_key(acct, t) not in self.seen_trades]         # O(1) 短路
    chg_orders = [b for b in orders["orders"]
                  if clean_sysid(b.order_sys_id) is None or self.digest.get(order_key(acct, b)) != digest(b)]
    for batch in chunks(new_trades, 500):
        with UnitOfWork(self.db) as uow:
            for t in batch: self.oms._ingest_trade(uow, acct, t, "RECON")
        await asyncio.sleep(0)                          # 批间让出 loop（每批独立原子；ObsKey 保证与并发回调一致）
    for batch in chunks(chg_orders, 500):
        with UnitOfWork(self.db) as uow:
            for b in batch: self.oms._ingest_order(uow, acct, b, obs, "RECON")
        await asyncio.sleep(0)
    with UnitOfWork(self.db) as uow:
        if full: self.tags.raise_floor(uow, acct, orders["orders"])        # §6.6 唯一性
        for o in dangling:
            fresh = self.oms.reload(o.uid)
            if fresh.broker_order_id is None and not fresh.is_terminal:    # 终态守卫（R16）
                self._decide_dangling(uow, acct, fresh, js, link, obs)
        self._advance_grace(uow, acct, obs)                                 # §7.9.5
        if full: self._flag_missing_known(uow, acct, orders["orders"])     # 有合同编号却查不到 → SUSPECT 告警
        if trigger == "eod": self._eod_finalize(uow, acct)                  # §7.11
        self.repo.finish_recon_run(uow, acct, trigger, qseq)
    if full: await self.cache.refresh(acct)                                 # query_account + query_positions
    if self.agents.current_link(acct.agent_id) is not link:
        return                                                                    # 连接已更替，丢弃旧对账收尾
    if trigger == "register":
        acct_state.set(acct, "READY"); await self.quotes.sync_after_ready(link)   # 行情差量对齐（§9）
```
`seen_trades` 与 `digest` 在每次应用观测（回调或对账）后更新，日切清空；万单账户的周期/跟进对账只把变化项送入 UoW，主循环单批停顿 <5ms。

#### 7.9.4 悬空订单裁决表

前置：`broker_order_id is None and not is_terminal`（重新加载后判断）。记 `same = (o.agent_instance_id == link.instance_id)`，`J = js.entries.get(o.broker_tag)`，`ev = js.evicted`。

| # | 条件 | 裁决 | 理由 |
|---|---|---|---|
| D1 | `same` 且 `J` 不存在 且 `ev == 0` | REJECTED/GATEWAY(`E_NOT_DELIVERED`) | 同一 Agent 进程从未接收（或被栅栏拒绝）→ 可证明未调用 passorder |
| D2 | `same` 且 `J.state ∈ {STALE, DROPPED_STALE}` | REJECTED/GATEWAY(`E_NOT_DELIVERED`) | 明确未执行 |
| D3 | `same` 且 `J.state == DEADLINE` | REJECTED/GATEWAY(`E_DEADLINE_EXCEEDED`) | 明确未执行 |
| D4 | `same` 且 `J.state == DONE_ERR` | REJECTED/GATEWAY(`E_QMT_EXCEPTION`, J.err) | 若柜台事后出现则复活（R10） |
| D5 | `same` 且 `J.state ∈ {RECEIVED, DISPATCHING}` | 保持；1s 后重新探测 | 仍在执行，**不计入** 宽限期 |
| D6 | `same` 且 `J.state == DONE_OK` | 进入 GRACE | passorder 已执行 |
| D7 | `not same`（Agent 已重启）或（`J` 不存在 且 `ev > 0`） | 进入 GRACE | 无法证明是否执行 |

**已知边界（Issue #4）**：大 QMT 本地静默拒单（`passorder` 正常返回、不抛异常，柜台无 `COrderDetail` 行，且 sim 下 `ordererror` 缓存恒空）对 Agent 不可观测：pull-diff 看不到不存在的行，`place_order` RPC 已返回 `dispatched=True` → 订单停在 `SUBMITTED`，直到 T2 周期对账（300s）走 D6 → GRACE（30s + 3×5s），最坏约 330s 才转 `UNKNOWN`。Agent 仅在 `trade_pull_place_unseen_s` 后发 `PLACE_NOT_SEEN` 告警（data 含 `broker_tag` 与脱敏 `broker_account_mask`，不含原始资金号）；"`SUBMITTED` 且无 `broker_order_id` 超过阈值即触发 `only_tags` 探测进入 GRACE"的网关侧缩短窗口留作独立增强项。柜台废单（57，含无 sysid）由 pull-diff 覆盖；`passorder` 抛异常走 RPC 错误路径（<10ms `REJECTED`）。

#### 7.9.5 宽限期（防误判窗口，进入点持久化）

```
进入 GRACE：recon_flag=GRACE；grace_enter_gen = link.instance_gen；grace_enter_aseq = 当次查询 aseq_at；
           grace_deadline_us = max(now, dispatched_us or sent_us) + grace_ms(30000)；grace_misses = 0（全部落库）
跟进（T3）：only_tags 查询；命中 → 认领（recon_flag 清空）；未命中 → grace_misses += 1
任意回调携带该 tag → 立即认领
同时满足以下条件才转 UNKNOWN：
  (1) now ≥ grace_deadline_us
  (2) grace_misses ≥ confirm_queries(3)（连续、间隔 ≥ requery_ms）
  (3) same 时最新 J.state ∉ {RECEIVED, DISPATCHING}
  (4) (link.instance_gen, 最近查询 aseq_at) ≥ (grace_enter_gen, grace_enter_aseq)   ← 二元组比较，Agent 重启后天然成立
→ UNKNOWN/GATEWAY，recon_flag=NOT_FOUND，emit order_update，alert ORDER_UNKNOWN
```
* UNKNOWN 非终态：风控按未成交挂单 **保守计入**；周期对账与所有回调持续迟到认领；出口：柜台事实、人工裁决（服务接口 `resolve_order`）、收盘终对账（§7.11）。
* 进入点与计数全部持久化：Gateway 重启后宽限期从库中恢复继续推进。

#### 7.9.6 外部委托与孤儿成交

柜台上无匹配的委托写 `broker_orders_external`（不进入事件流；`publish_external: true` 时以 owner=NULL 事件发给 observe_all 订阅者）；其成交写 `trades(link_state=EXTERNAL)`。孤儿成交在认领时链接；EOD 仍为孤儿者告警 `ORPHAN_TRADE_EOD`。

### 7.10 Gateway 重启恢复

1. 打开 DB、校验 PRAGMA、迁移；读 `meta.db_uuid`；按配置同步 `accounts`（§6.3 重映射保护）。
2. 加载：`risk_switches`、`head[acc]=MAX(seq)`、`owner_last`、`tag_alloc`、`agents`（link_epoch、instance_gen）、`agent_ingest`、`query_seq = MAX(last_obs_qseq)`、事件保留下界。
3. 加载非终态与当日订单到内存索引（`cid_index`、`by_tag`、`by_broker`、`pending_place`）；由当日订单/成交以纯函数重算风控累加器（§8.1）。
4. 全部账户 OFFLINE；SUBMITTING 订单等待 Agent 注册后按 §7.9.4 裁决；GRACE 订单从持久化进入点继续。
5. 启动顺序：Agent 监听 → Ticker；停止顺序相反，停止前向全部 Agent 会话发 `bye`。

**崩溃一致性**：订单提交先于链路写出 ⇒ 崩溃只会产生"已落库未发送"（同实例 → D1 安全拒单）或"已发送"（日志/柜台裁决）；事件提交先于投递 ⇒ 订阅者从未见过未持久化事件 ⇒ seq 不回退。

### 7.11 日切与收盘终对账

* `trading_day` = 下单时刻 Asia/Shanghai 日期 `YYYYMMDD`；`day_rollover_time`（06:00）：风控日内统计换键、`cid_index` 收缩、`seen_trades/digest` 清空、按 `event_retention_days` 分批（每批 5,000 行一事务，批间让出 loop）清理事件、`wal_checkpoint(TRUNCATE)`。
* **T4 终结（离线守卫，N-N1）**：只有本次全量 `query_orders/query_trades` **成功** 的账户才执行 `_eod_finalize`：柜台仍非终态的当日订单 → EXPIRED/GATEWAY(`E_EOD_EXPIRED`)，UNKNOWN → EXPIRED/GATEWAY(`E_RECON_NOT_FOUND_EOD`)。Agent 离线或查询失败的账户 **不做任何终结**，只发 `EOD_RECON_SKIPPED_OFFLINE` 告警；其 `trading_day < today` 的非终态订单在下一次成功的全量对账（任意触发）中按同一规则终结。所有 EOD 推断结果均可被柜台事实覆盖（次日柜台显示 54 → CANCELLED）。

---

## 8. 集中风控（RiskEngine）

### 8.1 风险集合与零漂移累加器

| 集合 | 业务 | 参与规则 |
|---|---|---|
| `OPEN_LONG` | BUY、COLLATERAL_BUY、MARGIN_BUY | 单笔、价格带、日内买入、总敞口、两融比例（仅 MARGIN_BUY） |
| `OPEN_SHORT` | SHORT_SELL | 单笔、价格带、总敞口、两融比例 |
| `REDUCE` | SELL、COLLATERAL_SELL、SELL_TO_REPAY、**BUY_TO_RETURN** | 单笔、价格带；**豁免** 日内买入与总敞口（平仓/平空止损永不被敞口规则阻断） |
| `NON_TRADE` | RETURN_STOCK、DIRECT_REPAY | 仅暂停与频率 |
| `DAILY_BUY` | `OPEN_LONG` ∪（`count_buy_to_return_in_daily_buy: true` 时再加 BUY_TO_RETURN，默认 false） | 日内买入 |

```python
@dataclass(frozen=True, slots=True)
class RiskContrib:                       # 单笔订单对账户累加器的贡献（全部 int64 _e4）
    open_long_e4: int; open_short_e4: int; day_buy_open_e4: int; day_buy_filled_e4: int; open_orders: int

def contrib(o: Order | None, today: str) -> RiskContrib:
    if o is None: return ZERO
    live = not o.is_terminal                               # UNKNOWN 视为未终态（保守）
    rem = (o.ref_price_e4 or 0) * max(0, o.qty - o.filled_qty) if live else 0
    daily = o.biz in DAILY_BUY and o.trading_day == today
    return RiskContrib(
        open_long_e4=rem if o.risk_class is RiskClass.OPEN_LONG else 0,
        open_short_e4=rem if o.risk_class is RiskClass.OPEN_SHORT else 0,
        day_buy_open_e4=rem if daily else 0,
        day_buy_filled_e4=o.filled_amount_e4 if daily else 0,
        open_orders=1 if live else 0)

def apply_delta(self, old: Order | None, new: Order) -> None:   # after_commit_state 中调用
    self.state[new.account_id] += contrib(new, self.today) - contrib(old, self.today)
```
* 累加器 = Σ contrib(订单)，每次变更只加"新贡献 − 旧贡献"：部分成交、撤单、复活、重启重算结果逐位一致，整数运算零漂移（性质测试 T-FIX-04）。
* `ref_price_e4` 在下单时确定并持久化（§8.2 规则 4），之后不变，保证差值可逆。
* 账户市值：`long_mv_e4 = Σ positions.market_value_e4`；`short_mv_e4`：STOCK 恒为 0；CREDIT 取 `slo_market_value_e4`，缺失回退 `slo_debt_e4`，再缺失回退 `Σ CreditDebt(kind=SLO).remaining_amount_e4`，无融券负债为 0。
* 令牌桶（账户与 owner 两级）惰性补充，无定时器。

### 8.2 检查顺序与规则

| # | 规则 | 适用集合 | 配置键（金额以元为单位的十进制字符串，加载时转 e4） | 拒绝码 | 落库 |
|---|---|---|---|---|:-:|
| 1 | Kill Switch：GLOBAL / ACCOUNT / STRATEGY（按订单 owner） | 全部 | `risk_switches` 表（服务接口维护） | `E_RISK_PAUSED` | ✘ |
| 2 | 报单频率（账户、owner 两级） | 全部 | `orders_per_sec`, `burst` | `E_RISK_RATE` | ✘ |
| 3 | 标的黑名单（全局 ∪ 账户） | 交易类 | `blacklist` | `E_RISK_BLACKLIST` | ✔ |
| 4 | 参考价 `ref_price_e4`：LIMIT=价格；买方向市价 = 保护价 > 有效涨停价 > LVC 卖一×(1+滑点) > LVC 最新×(1+滑点)；卖方向市价 = 保护价 > LVC 最新 > LVC 买一 > 有效跌停价 | 交易类 | `market_slippage_bp` | `E_RISK_NO_REF_PRICE` | ✔ |
| 5 | 单笔数量 / 单笔名义金额 | 交易类 | `max_order_qty`, `max_order_notional_yuan` | `E_RISK_QTY` / `E_RISK_NOTIONAL` | ✔ |
| 6 | 价格带：限价须在有效 [跌停, 涨停] 内（§6.5 合理性校验无效则跳过）且偏离最新价 ≤ `max_price_deviation_bp` | 交易类 | 同名 | `E_RISK_PRICE_BAND` | ✔ |
| 7 | 日内买入：`day_buy_filled + day_buy_open + notional ≤ max_daily_buy_notional` | `DAILY_BUY` | `max_daily_buy_notional_yuan` | `E_RISK_DAILY_BUY` | ✔ |
| 8 | 总敞口：`long_mv + short_mv + open_long + open_short + notional ≤ max_gross_exposure`；`require_position_snapshot=true` 且从未取得快照 → 拒绝 | `OPEN_LONG` ∪ `OPEN_SHORT` | `max_gross_exposure_yuan` | `E_RISK_EXPOSURE` | ✔ |
| 9 | 两融开仓：`maintenance_ratio_bp ≥ min_maintenance_ratio_bp` | MARGIN_BUY、SHORT_SELL | `min_maintenance_ratio`（如 "1.6"） | `E_RISK_MARGIN_RATIO` | ✔ |
| 10 | 账户未终态订单数 | 全部 | `max_open_orders` | `E_RISK_OPEN_ORDERS` | ✔ |
| 11 | 撤单频率 | 撤单 | `cancels_per_sec` | `E_RISK_CANCEL_RATE` | ✘ |

* 滑点为万分比整数：买方向 `ceil(x × (10000 + bp) / 10000)`，卖方向 `floor(x × (10000 − bp) / 10000)`。
* Kill Switch 生效时 **撤单永远允许**；`pause(..., cancel_open=True)` 额外以 `source=KILL` 撤销范围内全部未终态订单；暂停状态持久化，重启保持。
* 敞口基线：每次全量对账后刷新资金/持仓/负债缓存，之后由状态型通知与成交维护；缓存超过 60s 未刷新时继续使用旧值并告警。

---

## 9. 行情：Level-1 LVC 与订阅聚合（QuoteHub）

* **级别**：本期只实现 `LEVEL_1`。所有行情入口（订阅、退订、快照、流）带 `level: QuoteLevel = LEVEL_1` 参数；传入 `LEVEL_2` 立即返回 `E_UNSUPPORTED_QUOTE_LEVEL`（不触达 Agent）。`QuoteSnapshot` DTO 带 `level` 字段并预留 Level-2 扩展字段位（§12.6）。
* **LVC**：`lvc: dict[symbol, LvcEntry{q: QuoteSnapshot, updated_us, stale}]`；Agent `quote` 批帧逐行（§12.6 固定布局 `f=1`）解码、float→e4 转换、O(1) 更新。
* **订阅聚合**：按 `subscriber_id` 引用计数（Phase 1 订阅者为服务调用方 `ctx.caller_id` 与配置 `static_symbols` 的 `"config"`）；0→1 时向行情源 Agent 批量 `subscribe_quote`（≤500/次，`SubscribeResult.newly_subscribed` 列出本次 0→1 标的、`failed` 汇总 QMT 逐只拒绝）；1→0 时延迟 `unsubscribe_linger_s`（60s）再退订（防抖），同时对所有本地流订阅者执行 `drop_lo(symbols)`——**仅限 1→0 标的**，其他调用方仍持有的同标的流不受影响。`release_now(ctx, symbols)`（`GatewayService.release_quotes_now`，返回 `ReleaseResult{released, deferred, retained}`）对调用方独占（释放后无持有者）的标的跳过 linger 立即上游退订、共享标的仅减引用。防抖期内的 linger 标的仍属期望集合；防抖到期或被 `release_now` 立即释放后转入独立的**待退订队列** `_pending_unsub`（**不属于**期望集合，重同步绝不会把它们重新 `subscribe_quote`，远端残留反而经 `reported − desired` 立即退订并出队；新订阅同一标的时出队并重新上游订阅）。上游退订永不因一次失败而丢弃：未发出且仍无持有者的标的写回待退订队列——内联刷新立即重试、Ticker 后台按 `max(1s, min(5s, unsubscribe_linger_s))` 退避重试并告警 `QUOTE_UNSUB_FAILED`；无 READY 行情源（如唯一源 `DEGRADED`）时不发 RPC、不假装成功（`deferred`）。超过 500 只分片退订时每片发出前重检，前一片在途期间被重新订阅 / 重新进入防抖 / 重新排队的标的不会被误退（`sync_after_ready` 的补订 / 退订分片同样按实时期望集合重检）。`on_agent_degraded`、`on_agent_disconnected`、`sync_after_ready` 及订阅时的换源对齐经 `_sync_lock` 串行化（内部调用走不加锁的 `_sync_after_ready_locked`，避免重入死锁）：Agent 由 `DEGRADED` 恢复（HB `degraded` true→false）触发的重同步必定在在途的降级清理完成并更新本地远端订阅状态之后执行；降级事件若在 Agent 已恢复后才处理则不做任何降级清理。
* **订阅预填**：`subscribe(..., prefill=True)` 默认按 `prefill_on_subscribe` 后台 `get_full_tick` 预填 LVC；调用方自行计时预填时传 `prefill=False` 避免重复的批量拉取。
* **QuoteSink 挂载**：`GatewayService.attach_quote_sink(ctx, sink, push_only=…)` / `detach_quote_sink(sink)`；`push_only=True` 的 sink 只接收 Agent 推送帧写入 LVC 的更新，不含 `get_full_tick` 等主动拉取刷新（Workbench 推送计数用）。`quote_source_status()` 无副作用地返回当前（或即将选中的）行情源、`source_agents` 与 `sub_mode`。
* **订阅模式静态配置**：`quotes.sub_mode: per_symbol | whole_market`（不做运行期双向切换）。`whole_market`：行情源 READY 后一次 `subscribe_whole_quote(["SH","SZ"], filter_symbols=当前聚合集合)`，过滤集合变化时只更新过滤表。
* **重连差量对齐（N-N2）**：行情源 Agent 转 READY 后，以 `register.active_quote_subs` 为实际集合 A、聚合集合为期望集合 D：`subscribe(D − A)`、`unsubscribe(A − D)`；`whole_market` 模式下 `whole_quote_active=false` 则重新全推订阅。Agent 退订时同步 `drop_lo` 本连接调度器中该标的的残留行。
* **行情源选择与故障切换**：`quotes.source_agents` 优先级列表中首个 READY 的 Agent；源断线 → 全部 LVC 条目置 `stale`，切到下一个源并重放订阅集合；恢复后不回切（避免抖动）。无可用源 → `E_QUOTE_SOURCE_UNAVAILABLE`。
* **快照**：`get_snapshot` 返回 `{q, age_ms, stale}`；`fallback=true` 且 LVC 缺失 → 源 Agent 有 `get_full_tick` 时按 ≤500 批量拉取，否则 `get_market_data(period="tick", count=1)` 按 ≤50 只分片即查并回填（对齐 Agent 单次上限）。
* **流式**：`stream_quotes()`（§10）为每个调用方建立一个 `LatestValueQueue`（按 symbol 覆盖合并，与 LO 语义一致）；〔P2+〕策略网络推送实现同一 `QuoteSink` 接口。
* 行情不分配 seq、不持久化、不补发（有损语义，以 LVC 与快照恢复）。

---

## 10. 管理与接入层（Phase 1：`GatewayService` Python async 服务接口）

Phase 1 不引入任何 Web 依赖。`qmt_gateway/service.py` 提供干净的 async 门面，供集成测试、运维脚本（同进程嵌入）与未来上层（〔P2+〕FastAPI 管理面、StrategyHub）调用。门面只做参数整形与 `CallerContext` 透传，业务全部在领域与核心层。

```python
class GatewayService:
    # 生命周期
    @classmethod
    async def start(cls, config: GatewayConfig, *, clock: Clock | None = None) -> "GatewayService": ...
    async def stop(self, grace_s: float = 5.0) -> None: ...
    # 交易
    async def place_order(self, ctx: CallerContext, cmd: PlaceOrderCmd) -> PlaceOrderResult: ...
    async def cancel_order(self, ctx: CallerContext, account_id: str, *, order_uid: int | None = None,
                           strategy_id: str | None = None, client_order_id: str | None = None,
                           client_cancel_id: str | None = None) -> CancelResult: ...
    async def cancel_all(self, ctx: CallerContext, *, account_id: str | None = None,
                         strategy_id: str | None = None, symbol: str | None = None) -> CancelAllResult: ...
    async def get_order(self, ctx: CallerContext, order_uid: int) -> OrderSnapshot: ...
    async def query_orders(self, ctx: CallerContext, q: OrderQuery) -> list[OrderSnapshot]: ...
    async def query_trades(self, ctx: CallerContext, q: TradeQuery) -> list[TradeReport]: ...
    async def resolve_order(self, ctx: CallerContext, order_uid: int, action: Literal["reject", "requery"],
                            note: str) -> OrderSnapshot: ...
    # 账户
    async def get_asset(self, ctx: CallerContext, account_id: str, max_age_ms: int = 1000) -> StockAsset | CreditAsset: ...
    async def get_positions(self, ctx: CallerContext, account_id: str, max_age_ms: int = 1000) -> list[Position]: ...
    async def get_debts(self, ctx: CallerContext, account_id: str, max_age_ms: int = 1000) -> list[CreditDebt]: ...
    async def reconcile(self, ctx: CallerContext, account_id: str) -> ReconResult: ...
    # 账户事件（seq）
    async def read_events(self, ctx: CallerContext, account_id: str, after_seq: int,
                          limit: int = 500, owner: str | None = None) -> list[EventRecord]: ...
    def stream_events(self, ctx: CallerContext, account_id: str, after_seq: int) -> AsyncIterator[EventRecord | StreamMarker]: ...
    # 行情（Level-1）
    async def subscribe_quotes(self, ctx: CallerContext, symbols: list[str],
                               level: QuoteLevel = QuoteLevel.LEVEL_1) -> SubscribeResult: ...
    async def unsubscribe_quotes(self, ctx: CallerContext, symbols: list[str],
                                 level: QuoteLevel = QuoteLevel.LEVEL_1) -> list[str]: ...
    async def get_snapshot(self, ctx: CallerContext, symbols: list[str], level: QuoteLevel = QuoteLevel.LEVEL_1,
                           fallback: bool = False) -> dict[str, SnapshotEntry]: ...
    def stream_quotes(self, ctx: CallerContext, symbols: list[str],
                      level: QuoteLevel = QuoteLevel.LEVEL_1) -> AsyncIterator[QuoteSnapshot]: ...
    async def get_instrument_detail(self, ctx: CallerContext, symbol: str, max_age_s: int = 3600) -> InstrumentDetail: ...
    async def get_market_data(self, ctx: CallerContext, q: MarketDataQuery) -> MarketDataResult: ...
    # 风控与运维
    async def pause(self, ctx: CallerContext, scope: str, scope_id: str, reason: str, cancel_open: bool = False) -> None: ...
    async def resume(self, ctx: CallerContext, scope: str, scope_id: str) -> None: ...
    def risk_status(self, ctx: CallerContext) -> RiskStatus: ...
    def agents_status(self) -> list[AgentStatus]: ...
    def account_status_changes(self) -> AsyncIterator[AccountStatusEvent]: ...
    def health(self) -> Health: ...
    def metrics_snapshot(self) -> dict[str, float]: ...
```
* 错误统一抛出 `GatewayError(code: str, msg: str, data: Any = None)`（`code` 取 §4.7）；〔P2+〕REST 层把它映射为 HTTP 状态与统一错误包络（§13.2）。
* `CallerContext.internal(name)` 工厂：全部账户、`can_trade=True`、`allowed_owners=None`；测试与运维脚本使用。
* 变更类操作（`pause/resume/resolve_order/cancel_all/reconcile`）写 `audit_log(actor=ctx.caller_id)`。
* `stream_events` 基于 `QueueEventSubscriber`（有界 10,000）+ §7.7 追赶式重放；积压超限时迭代器以 `GatewayError(E_BUSY)` 结束，调用方用最后 `seq` 重新订阅即可无缝续接。
* 网关主入口 `python -m qmt_gateway -c gateway.yaml`：加载配置、`GatewayService.start()`、等待 SIGINT/SIGTERM（Windows：SIGINT/SIGBREAK）后 `stop()`。

---

## 11. 配置（YAML，语言中立）

### 11.1 解析流程

1. `yaml.safe_load(text)` 得到纯数据树（仅 map/list/str/int/float/bool/null）。
2. **在树上** 展开环境变量：只处理 **字符串标量值**（不处理键），把其中 `${ENV:NAME}` 替换为环境变量原文；不重新解析 YAML，因此口令中的 `#`、`:`、`"`、`*`、`!` 等字符不会破坏结构；变量缺失 → `ConfigError("missing env NAME")`（不输出值）。
3. `msgspec.convert(tree, GatewayConfig)`：所有 Struct `forbid_unknown_fields=True`、`frozen=True`；未知键（含旧版 `shared_token`、Phase 2+ 的 `strategies`/`strategy_channels`/`admin`）一律拒绝。
4. 交叉校验（§11.3），金额字符串转 e4。

### 11.2 完整示例（`config/gateway.example.yaml`）

```yaml
node_id: "1"                              # broker_tag 节点段，[0-9A-Z]
timezone: Asia/Shanghai
database:
  path: /var/lib/qgw/gateway.db
  event_retention_days: 5
agent_listen:
  endpoints: ["tcp://0.0.0.0:7101"]       # 同机兜底可加 "npipe://./pipe/qgw"
  codec_preference: [json, msgpack]
  max_frame_bytes: 33554432
  hb_interval_ms: 1000
  hb_timeout_ms: 5000
  auth_timeout_ms: 3000
  limits: {max_total_connections: 256, max_preauth_connections: 32, max_connections_per_ip: 16}
  auth_fail_ban: {max_failures: 5, window_s: 60, ban_s: 300}
  duplicate_probe_timeout_ms: 500
  flap: {max_replacements: 3, window_s: 30, quarantine_s: 60}
  link_churn: {threshold: 4, window_s: 180, short_lived_s: 60, cooldown_s: 300}   # TCP 注册后短时断开告警（疑似 utils!isAllowedIP 执法）；npipe 不计
  rpc_timeouts_ms: {place_order: 3000, cancel_order: 3000, query_orders: 10000, query_trades: 10000,
                    query_positions: 5000, query_account: 5000, get_market_data: 30000,
                    subscribe_quote: 15000, unsubscribe_quote: 15000, subscribe_whole_quote: 15000, default: 5000}
  npipe: {backlog: 4, buffer_bytes: 65536, sddl: "", close_linger_ms: 2000}   # 仅 npipe:// 端点生效；sddl 空=自动
agents:
  htsc-01: {provider: htsc, auth_token: "${ENV:QGW_AGENT_HTSC01_TOKEN}"}
  gj-01:   {provider: gjzq, auth_token: "${ENV:QGW_AGENT_GJ01_TOKEN}"}
accounts:                                  # 逻辑 account_id → 四元组（provider 继承自 agent）
  htsc_stock_01:  {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}
  htsc_credit_01: {agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT, direct_repay_symbol: ""}
  gj_stock_01:    {agent_id: gj-01,   broker_account_id: "8880001", account_type: STOCK}   # 与 htsc 同号，合法
orders:
  qmt_strategy_name: QGW
  broker_tag_prefix: Q
  remark_max_len: 24                       # ≥ 11
  agent_place_ttl_ms: 5000
  credit_alias_plain_buy_sell: true
  allow_latest_price: false
  direct_repay_encoding: amount_float_1102 # | amount_float_1101 | amount_int_1101【VERIFY-18】
  price_types: {sh_best_enabled: false, market_requires_protect_price: [STAR]}
  max_order_qty: 1000000
  cancel_resend_ms: 3000
  publish_external: false
recon:
  grace_ms: 30000
  requery_ms: 5000
  confirm_queries: 3
  periodic_s: 300
  trading_hours: ["09:15-11:30", "13:00-15:30"]
  eod_time: "15:40"
  day_rollover_time: "06:00"
risk:
  global: {orders_per_sec: 200, burst: 400, blacklist: []}
  count_buy_to_return_in_daily_buy: false
  accounts:
    htsc_stock_01:
      max_order_qty: 100000
      max_order_notional_yuan: "500000"
      max_daily_buy_notional_yuan: "5000000"
      max_gross_exposure_yuan: "10000000"
      max_open_orders: 500
      orders_per_sec: 20
      burst: 40
      cancels_per_sec: 40
      max_price_deviation_bp: 500
      market_slippage_bp: 200
      require_position_snapshot: true
    htsc_credit_01:
      max_order_notional_yuan: "300000"
      max_daily_buy_notional_yuan: "3000000"
      max_gross_exposure_yuan: "6000000"
      min_maintenance_ratio: "1.6"
quotes:
  source_agents: [htsc-01, gj-01]
  sub_mode: per_symbol                     # | whole_market（静态，不做运行期切换）
  static_symbols: []
  unsubscribe_linger_s: 60
  stale_after_ms: 10000
logging: {dir: /var/log/qgw, level: INFO, json: true}
```

### 11.3 交叉校验

`node_id` 匹配 `^[0-9A-Z]$`；每个 `auth_token` ≥32 字符且全局互不相同；逻辑 `account_id` 匹配 `^[a-z0-9_]{1,32}$`；`(provider, broker_account_id, account_type)` 全局唯一；同一 Agent 内同一资金号只能出现一种类型；账户引用的 Agent 必须存在；`remark_max_len ≥ 11`；`zmq+*` 端点已移除，配置即报错，`agent_listen.zmq_allow_ips` 不再是合法键；`npipe://` 端点为规范形且管道名大小写不敏感去重，`agent_listen.npipe` 取值在范围内（§3.10.1）；`trading_hours` 格式正确且不重叠；`grace_ms ≥ 2 × requery_ms`；风控账户键必须是已配置的逻辑账户；金额字符串为非负十进制且 ≤4 位小数；`quotes.source_agents` 必须存在。

Agent 侧 `agent.json` 用标准库 json 解析与手写校验（§5.12），其账户集合须与 Gateway 配置精确一致，否则注册被拒（§4.4.3）。

**升级迁移**：先在旧 Gateway 启用 TCP 或同机 npipe，并切换 Agent 的 `gateway_url` 与 `gateway_fallback_urls`。确认新链路注册成功后，从 Gateway 配置删除 `zmq+tcp://` 端点与 `agent_listen.zmq_allow_ips`，从部署命令移除 `--extra zmq`，再升级 Gateway。若防火墙仍放行旧 ZMQ 监听端口，可关闭该规则。

Phase 1A 新增 Agent 键（`agent.json` 与 `INLINE_CONFIG` 通用）：

| 键 | 默认 | 行为 |
|---|---|---|
| `callback_account_filter` | `"configured"` | 按配置账户过滤回调、缓存和拉取事件；无账户号放行，无类型时仅匹配账户号。`"all"` 恢复原有过滤行为，账户占用仍生效。 |
| `readonly_coalesce` | `true` | resident 优先级堆出队时在最多 64 条候选项内合并同方法、参数、连接代和会话的只读查询；每条请求独立回包。 |
| `connect_mode` | `"auto"` | timer 的 `"auto"` 强制 nonblocking，显式 `"blocking"` 报 `AgentConfigError`；blocking/manual 的 `"auto"` 仍阻塞，显式 `"nonblocking"` 可启用步进建连。 |
| `connect_timeout_s` | `min(1.0, io_timeout_s)` | 非阻塞建连总时限；显式值范围 0.05–10 秒。TCP 数值地址无需 DNS，主机名首次解析可能阻塞，解析结果缓存 300 秒；管道每次只尝试一次打开，BUSY 重试，NOT_FOUND 立即失败。 |
| `register_callback_arg` | `null` | 设为整数且宿主提供 API 时，在启动和首次 `after_init` 各注册一次；缺 API 时每实例只记录一次 WARNING。 |

`query_account`、`query_positions`、`query_orders`、`query_trades` 可带整数 `ttl_ms`（100–60000 毫秒），出队过期回 `E_DEADLINE_EXCEEDED`。TTL 不参与合并键，且可独立于合并使用。能力位追加 `readonly_coalesce` 与 `readonly_ttl`，既有 `dispatch_mode` 线值保持不变。

Phase 1B 新增 Agent 键：

| 键 | 默认 | 约束与行为 |
|---|---|---|
| `resident_driver` | `"blocking"` | 允许 blocking/manual/timer。没写时用旧 `resident_blocking` 推导：true 或缺省→blocking，false→manual。显式 timer 忽略旧键，其他显式 driver 与旧键冲突时报错。 |
| `timer_interval_ms` | 10 | 1..1000；请求周期，宿主可能量化。 |
| `timer_first_delay_ms` | 50 | 0..1000；首拍延迟。 |
| `tick_budget_ms` | 5 | 1..50；单拍软截止。 |
| `tick_heavy_min_ms` | 3 | 0..tick_budget_ms；默认至多等于预算；启用重 RPC 所需的余量。 |
| `global_mthread_cap_ms` | 50 | 5..100；全部 Agent 在同一 100ms 窗内的累计占用上限。 |
| `handlebar_assist` | true | bool；仅通过末 bar/半拍间隔门控才补拍。 |
| `timer_fallback` | `"handlebar"` | run_time/handlebar/none；仅显式 run_time 才注册该 API。 |
| `timer_fallback_period` | `"1nSecond"` | 非空字符串；仅 run_time 降级使用。 |
| `allow_blocking_fallback` | false | bool；无可用回调驱动才允许显式回退旧阻塞循环。 |
| `download_main_interval_s` | 0.5 | 0.05..10 秒；timer 两次主线程下载步进的最小间隔。 |
| `contention_gap_ms` | 250 | 20..5000；idle_gap p99 进入节流的阈值；低于一半持续 10s 退出。 |
| `trade_callback_mode`（既有） | timer 为 hooks，blocking/manual 为 hybrid | 显式 hooks/hybrid/cache_poll 均可；`trade_pull_mode=auto` 为默认。 |

timer 的注册能力位追加 `resident_timer`；`dispatch_mode` 和 hb 的 `mode` 仍为 `"resident"`。

---

## 12. 语言中立契约（Gateway 可被 Rust 零侵入替换，RB §2.5）

### 12.1 冻结范围

未来以 Rust（`tokio + serde_json/rmp-serde + rusqlite`）重写中心 Gateway 时，**大 QMT Agent 与（〔P2+〕）策略端零改动**、**同一份 YAML 与同一个 `gateway.db` 直接复用**。为此冻结三类契约：线协议（§4.1 硬规则 + 本章 DTO）、配置（§11，纯 YAML 数据树 + 显式单位）、持久化（§7.2 DDL，只用 `INTEGER/TEXT`，JSON 列为 UTF-8 文本）。

### 12.2 类型映射

| 契约类型 | JSON | MessagePack | Python（msgspec） | Rust（serde） | SQLite |
|---|---|---|---|---|---|
| int64（含 `_e4`、`_us`、`_ms`、seq） | number（整数） | int | `int` | `i64` | INTEGER |
| float64（仅 Agent 链路观测/下单） | number | float64 | `float` | `f64` | — |
| string | string | str | `str` | `String` | TEXT |
| bool | true/false | bool | `bool` | `bool` | INTEGER 0/1 |
| enum | 大写字符串 | str | `StrEnum` | `#[serde(rename_all="SCREAMING_SNAKE_CASE")] enum` | TEXT |
| nullable | null 或省略 | nil 或省略 | `T \| None = None`（`omit_defaults`） | `Option<T>` + `skip_serializing_if = "Option::is_none"` | NULL |
| object（DTO） | object | **map**（禁止数组编码） | `msgspec.Struct`（默认 map） | `rmp_serde::to_vec_named` | TEXT（JSON） |

规则：键名 snake_case；接收方忽略未知键；新增 **可选** 字段属兼容变更；删除/改名/改类型须升级协议主版本 `v`（Gateway 同时支持新旧版本一个发布周期）；DB 迁移只用纯 SQL 脚本 + `PRAGMA user_version`。

### 12.3 事件载荷 DTO（`account_events.payload_json` 与〔P2+〕策略推送共用）

**OrderSnapshot**

| 字段 | 类型 | 可空 | 说明 |
|---|---|:-:|---|
| `order_uid` / `version` | int64 | | 订单主键 / 每次可见变化 +1 |
| `strategy_id` / `client_order_id` | string | | owner 与幂等键 |
| `account_id` / `account_type` | string / AccountType | | 逻辑账户 |
| `symbol` / `exchange` | string / `SH\|SZ\|NA` | | 直接还款可为 `""` / `NA` |
| `biz` / `risk_class` / `side` / `price_type` | enum | | |
| `price_e4` | int64 | | 市价与非交易类为 0 |
| `protect_price_e4` | int64 | ✔ | |
| `qty` | int64 | | DIRECT_REPAY 为 0 |
| `amount_e4` | int64 | ✔ | 仅 DIRECT_REPAY |
| `state` / `state_source` / `cancel_state` | enum | | |
| `filled_qty` / `filled_amount_e4` | int64 | | |
| `avg_price_e4` | int64 | ✔ | |
| `broker_tag` | string | | |
| `broker_order_id` / `broker_status` | string / int32 | ✔ | |
| `reject_code` / `reject_msg` / `recon_flag` | string | ✔ | |
| `created_us` / `updated_us` | int64 | | |
| `tags` | object<string,string> | ✔ | |

**TradeReport**

| 字段 | 类型 | 可空 | 说明 |
|---|---|:-:|---|
| `trade_uid` | int64 | | |
| `order_uid` / `strategy_id` / `client_order_id` | int64 / string / string | ✔ | 外部成交为空 |
| `account_id` / `symbol` / `exchange` / `trading_day` | string | | |
| `side` / `biz` | enum | ✔ | |
| `price_e4` / `qty` / `amount_e4` | int64 | | |
| `commission_e4` | int64 | ✔ | |
| `broker_trade_id` / `broker_order_id` | string | | |
| `trade_time` | string | ✔ | 柜台原样（如 `"093015"`） |
| `source` | `CALLBACK\|RECON` | | |
| `recv_us` | int64 | | |

**AckPayload**：`kind: "PLACE"|"CANCEL"`、`accepted: bool`、`order: OrderSnapshot`、`cancel_uid: int64?`、`reason_code: string?`、`reason_msg: string?`。
**EventRecord**（`read_events` 返回、〔P2+〕网络推送信封映射）：`account_id`、`seq`、`pseq`、`owner_strategy_id?`、`type`（`ack|order_update|trade`）、`order_uid?`、`ts_us`、`payload`（上述对象之一）。

### 12.4 Gateway↔Agent DTO

| DTO | 字段（类型；`?` 表示可空/可省略） |
|---|---|
| `Register` | §4.4.3 示例中全部字段：`agent_id, provider, instance_id, auth_token, accounts:[{broker_account_id, account_type}], codecs:[str], agent_version, py_version, dispatch_mode, caps:[str], missing_api:[str], aseq_head:int, retx_low_aseq:int, retx_overflow:bool, active_quote_subs:[str], whole_quote_active:bool, boot_us:int, host` |
| `RegisterAck` | `session_id, link_epoch:int, instance_gen:int, codec, last_aseq:int, hb_interval_ms:int, hb_timeout_ms:int, max_frame_bytes:int, server_us:int, node_id` |
| `HbAgent` / `HbGateway` | §4.6 |
| `DispatchStatus` | `instance_id, evicted:int, boot_us:int, entries:{key:{state, err_code?, err_msg?, sid:int, t_recv_us:int, t_done_us?:int}}` |
| `BrokerOrder` | `broker_account_id, account_type?, order_sys_id?, exchange?, instrument?, symbol?, name?, status?:int, price?:float, volume?:int, traded_volume?:int, left_volume?:int, traded_price?:float, traded_amount?:float, price_type?:int, op_type?:int, op_name?, side?, remark?, cancel_info?, insert_date?, insert_time?, raw?:object` |
| `BrokerTrade` | `broker_account_id, account_type?, trade_id, order_sys_id?, exchange?, instrument?, symbol?, name?, price:float, volume:int, amount?:float, commission?:float, trade_date?, trade_time?, remark?, op_type?:int, op_name?, side?, raw?` |
| `BrokerOrderError` | `broker_account_id?, account_type?, symbol?, remark?, op_type?:int, volume?:number, price?:float, err_msg, raw:object` |
| `BrokerPosition` | `broker_account_id, account_type?, exchange, instrument, symbol, name?, volume:int, can_use_volume:int, frozen_volume?, yesterday_volume?, on_road_volume?, open_price?, position_cost?, market_value?, last_price?, position_profit?` |
| `BrokerAccount` | `broker_account_id, account_type, total_asset?, available?, frozen?, market_value?, withdrawable?, position_profit?, commission?` + CREDIT 扩展字段（§12.5，含 #21 `fin_interest?, slo_interest?`） |
| `BrokerDebt` | `compact_id?, compact_type?:int, compact_status?:int（get_unclosed_compacts 行恒为 null）, exchange?, instrument?, symbol?, name?, open_date?, due_date?, business_vol?, real_compact_vol?, business_balance?, real_compact_balance?, real_compact_interest?, year_rate?:float, repaid_balance?, repaid_interest?, business_interest?, renewal_status?:int, defer_times?:int`（后 6 项 #21，均可选；旧 Agent 不发、旧 Gateway 忽略未知键） |

Gateway 入口统一执行：合同编号清洗、日期 8 位字符串校验、float→e4 转换（§6.2）、`traded_amount` 回退、四元组入站翻译。

### 12.5 柜台对象候选属性表（资金、信用、持仓、负债）

| 标准键 | 候选属性（按序） | | 标准键 | 候选属性（按序） |
|---|---|---|---|---|
| total_asset | m_dBalance, m_dAsset | | net_asset | m_dAssureAsset |
| available | m_dAvailable | | total_debt | m_dTotalDebt |
| frozen | m_dFrozenCash | | fin_debt / slo_debt | m_dFinDebt / m_dSloDebt |
| market_value | m_dInstrumentValue, m_dStockValue, m_dMarketValue | | slo_market_value | m_dSloMarketValue |
| withdrawable | m_dFetchBalance | | maintenance_ratio | m_dPerAssurescaleValue |
| position_profit | m_dPositionProfit, m_dFloatProfit | | available_margin | m_dEnableBailBalance |
| commission | m_dCommission | | fin_quota_max/enable/used | m_dFinMaxQuota / m_dFinEnableQuota / m_dFinUsedQuota |
| volume / can_use_volume | m_nVolume / m_nCanUseVolume | | slo_quota_max/enable/used | m_dSloMaxQuota / m_dSloEnableQuota / m_dSloUsedQuota |
| frozen_volume / yesterday_volume / on_road_volume | m_nFrozenVolume / m_nYesterdayVolume / m_nOnRoadVolume | | slo_sell_balance / used / surplus | m_dSloSellBalance / m_dUsedSloSellBalance / m_dSurplusSloSellBalance |
| open_price / position_cost | m_dOpenPrice / m_dPositionCost | | assure_enbuy_balance | m_dAssureEnbuyBalance |
| last_price | m_dLastPrice, m_dSettlementPrice | | fin_fee / slo_fee | m_dFinFee / m_dSloFee（仅 `CCreditDetail` 查柜台口径；`CCreditAccountDetail` 无此属性 → null；**禁止**把利息或 m_dFinCompactFare 别名进来） |
| fin_interest / slo_interest | m_dFinCompactInterest / m_dSloCompactInterest（合约利息，累计口径、不含费用，#21） | | | |
| compact_id / compact_type | m_strCompactId, m_strCompactID / m_eCompactType（48/0 融资，49/1 融券；32 不限制等未知值 → Gateway 按 FIN 并告警 UNKNOWN_DEBT_KIND） | | open_date / due_date | m_nOpenDate / m_nRetEndDate, m_nRetendDate（int → "YYYYMMDD"） |
| business_vol / real_compact_vol | m_nBusinessVol / m_nRealCompactVol | | business_balance / real_compact_balance / real_compact_interest | m_dBusinessBalance / m_dRealCompactBalance / m_dRealCompactFare, m_dRealCompactInterest |
| year_rate | m_dYearRate（合约年利率小数，0.0329 = 3.29%；Gateway → `rate_bp`） | | repaid_balance / repaid_interest | m_dRepaidBalance / m_dRepaidFare（已还金额 / 已还息费；**不**回退 m_dRepaidInterest——StkCompacts「已还利息」口径不含费用） |
| business_interest | m_dBusinessFare（合约息费 = 已还 + 未还；Gateway → `total_interest_e4`） | | renewal_status / defer_times | m_eCompactRenewalStatus（48 可申请 / 49 已申请 / 50 审批通过 / 51 审批不通过 / 52 不可申请 / 53 已执行 / 54 已取消）/ m_nDeferTimes（#21） |
| compact_status | m_eCompactStatus, m_nCompactStatus（CStkUnclosedCompacts 无此属性 → null，按未知保留；展期状态 m_eCompactRenewalStatus 现映射到独立的 `renewal_status`，仍**禁止**进入 compact_status——其 50..53 会被误判为已了结） | | | |

全部候选名【VERIFY-9/10/11】；维持担保比例源值 scale 由 `maintenance_ratio_scale` 配置（默认源值为倍数，如 2.35）。资金表与负债表按清洗后首个可用值取值（§5.8）。

### 12.6 行情 DTO

**Agent→Gateway `quote` 行布局（位置数组，带版本号 `f`，冻结）**：帧 `{"t":"quote","ts_us":…,"p":{"f":1,"rows":[row, …]}}`

| 下标 | 字段 | 类型 | 来源（QMT tick 字典） |
|:-:|---|---|---|
| 0 | symbol | str | 键 |
| 1 | exch_ts_ms | int | `time`（缺失时按固定 +08:00 解析 `timetag` `"YYYYMMDD HH:MM:SS[.fff]"`） |
| 2–6 | last, open, high, low, pre_close | float\|null | `lastPrice, open, high, low, lastClose` |
| 7 | volume | int\|null | `volume`（缺失时置 `null`，**不**回退 `pvolume`；单位【VERIFY-24 / V-11】） |
| 8 | amount | float\|null | `amount` |
| 9 | bid_px | [float×5] | `bidPrice` |
| 10 | bid_vol | [int×5] | `bidVol` |
| 11 | ask_px | [float×5] | `askPrice` |
| 12 | ask_vol | [int×5] | `askVol` |
| 13 | status | int\|null | `stockStatus` |

`get_full_tick` 响应复用上述 `f=1` 的 14 列行布局，本期不引入 `f=2`。未知 `f` → 丢弃并告警；未来新增字段只能以 `f=2` 追加在末尾，Gateway 同时解析 1 与 2。

**QuoteSnapshot（Gateway DTO，map 编码，不使用位置数组）**：`symbol`、`level`（`"LEVEL_1"`）、`exch_ts_ms`、`recv_us`、`last_e4?`、`open_e4?`、`high_e4?`、`low_e4?`、`pre_close_e4?`、`volume?`、`amount_e4?`、`bid_px_e4:[int×5]`、`bid_vol:[int×5]`、`ask_px_e4:[int×5]`、`ask_vol:[int×5]`、`status?`、`stale:bool`、`l2?:object`（Level-2 预留，本期恒为空）。

**InstrumentDetail**：`symbol`、`name?`、`exchange`、`instrument_class?`、`price_tick_e4?`、`up_limit_e4?`、`down_limit_e4?`（未通过 §6.5 合理性校验则为空）、`pre_close_e4?`、`float_volume?`、`total_volume?`（取自 `FloatVolume`→`FloatVolumn`、`TotalVolume`→`TotalVolumn`（官方错拼）中第一个有效值；仅接受 `0..INT64_MAX` 的整数/有限浮点/纯数字串，bool/NaN/`DBL_MAX`/负数跳过）、`open_date?`、`expire_date?`、`suspended?:bool`、`raw:object`。

**Phase 2B 参考数据与作业 DTO（map 编码）**：`EtfValuation`（`last_e4`/`iopv_e4`/`nav_e4`/`iopv_premium_ratio_bp`/`nav_premium_ratio_bp`/`nav_trading_day`）、`EtfInfo`（PCF 与 `max_cash_ratio_bp`/`*_qty`）、`DividendFactor`（`interest_e4`/`allot_price_e4`/`*_bp`/`dr_e8: int | None`/`gugai_e8`）、`BondDetail`（静态属性与 `cb_state`/`conv_price_e4`/`conv_value_e4`/`conv_premium_ratio_bp`）、`DownloadJob`。

### 12.7 时间、金额与因子命名

* 所有时间戳字段名必须以 `_us`（网关 Unix 微秒）或 `_ms`（交易所原生毫秒）结尾；日期为 8 位字符串 `YYYYMMDD`（`trading_day`、`open_date`、`ex_date` 等）；时长/超时配置以 `_ms` 或 `_s` 结尾。
* 所有金额/价格字段名以 `_e4` 结尾（1 元 = 10⁴，Agent 链路的 float 观测字段除外，它们只存在于 `Broker*` DTO 与 `place_order` 参数）；比例用 `_bp`（万分比整数，= 比例 × 10⁴）；高精度无量纲因子（如复权因子 `dr_e8`、`gugai_e8`）以 `_e8` 结尾（= 值 × 10⁸，缺失/NaN/≤0 时 `dr_e8` 置 `None` 绝不归零）。
* 契约测试 `tests/contract/test_naming.py` 反射全部 DTO 与 DDL（含 `_e8` 后缀豁免），违反命名即失败。

### 12.8 黄金测试向量（`tests/fixtures/wire_golden/`）

| 文件 | 内容 |
|---|---|
| `frames/*.json`、`frames/*.msgpack` | register、register_ack、hb、每个白名单方法的 rpc_req/rpc_resp、order_update、trade、order_error、quote（f=1）、ev_ack 的成对样本 |
| `events/*.json` | AckPayload、OrderSnapshot、TradeReport 样本 |
| `fingerprint.csv` | §7.4 规范串 → fingerprint |
| `e4.csv` | float/十进制字符串 → e4（含 `0.30000000000000004 → 3000`、`3.14159 → 31416`） |
| `broker_tag.csv` | (prefix, node, day, counter) → tag，及非法 tag 样本 |
| `sample.db` | 执行 §7.2 DDL 并写入覆盖全部表的样本行的 SQLite 库 |
| `config/*.yaml` | 合法配置与各类非法配置（含特殊字符口令） |

Python 实现必须对这些向量逐字节（JSON 按字段集合与取值、msgpack 按解码后结构）通过；未来 Rust 实现以同一目录作为零侵入回归基线。

---

## 13. 后续阶段（Phase 2+）架构设计预留

本章内容 **本期不编码、不引入依赖**，只固化接口与约束，保证后续接入不需要重构 Phase 1 代码（Phase 1 核心服务已经去会话化，§7.4、§10）。

### 13.1 预留总览

| 组件 | 复用的 Phase 1 能力 | 新增依赖 |
|---|---|---|
| FastAPI 管理与调试面（§13.2） | `GatewayService` 全部方法、`CallerContext`、`GatewayError` | `fastapi`、`uvicorn` |
| StrategyHub 策略接入层（§13.3） | `EventBus.attach`（§7.7）、`QuoteSink`、`DualPriorityScheduler`、传输层 SPI、协议层信封 | 无（UDS 用标准库） |
| StrategyClient SDK（§13.3.5） | 协议层、传输层 SPI、DTO | `msgspec`（+ 可选 `pyzmq`，仅用于 split 的 XPUB 行情订阅，〔P2+〕） |

### 13.2 管理面（FastAPI，Phase 2+）

* **同 loop 嵌入**：`uvicorn.Server` 子类覆盖 `install_signal_handlers()`（uvicorn < 0.29）与 `capture_signals()`（≥ 0.29）为空操作，以 `asyncio.create_task(server.serve())` 运行在 Gateway 同一事件循环；`Config(loop="none", lifespan="on", access_log=False)`。
* **鉴权**：`Authorization: Bearer <token>`；配置 `admin.tokens: {name: {token, role: admin|trader|viewer, allowed_accounts?, allowed_owners?}}` → `CallerContext(caller_kind="admin", can_trade=role in {admin, trader})`；口令独立且全局唯一（INV-15）；默认只绑定 `127.0.0.1`。
* **统一错误包络**：覆盖 `RequestValidationError` 与 `HTTPException` 处理器，所有错误响应体为 `{"error": {"code": "E_...", "msg": "...", "data": null}}`，HTTP 状态取 §4.7。
* **端点与服务方法一一对应**：

| 方法 | 路径 | `GatewayService` 方法 |
|---|---|---|
| POST | `/api/v1/orders` | `place_order`（新建 201，幂等重复 200） |
| GET | `/api/v1/orders`、`/api/v1/orders/{order_uid}` | `query_orders`、`get_order` |
| POST | `/api/v1/orders/{order_uid}/cancel`、`/api/v1/orders/cancel_all` | `cancel_order`、`cancel_all` |
| POST | `/api/v1/orders/{order_uid}/resolve` | `resolve_order` |
| GET | `/api/v1/trades` | `query_trades` |
| GET | `/api/v1/accounts/{id}/asset`、`/positions`、`/debts` | `get_asset`、`get_positions`、`get_debts` |
| POST | `/api/v1/accounts/{id}/reconcile` | `reconcile` |
| GET | `/api/v1/accounts/{id}/events?after_seq=&limit=&owner=` | `read_events` |
| GET | `/api/v1/accounts/{id}/events/stream`（SSE，`Last-Event-ID` = seq 续传） | `stream_events` |
| POST | `/api/v1/quotes/subscribe`、`/api/v1/quotes/unsubscribe`（body 含 `level`） | `subscribe_quotes`、`unsubscribe_quotes`（`LEVEL_2` → 400 `E_UNSUPPORTED_QUOTE_LEVEL`） |
| GET | `/api/v1/quotes/snapshot?symbols=&level=&fallback=` | `get_snapshot` |
| GET | `/api/v1/instruments/{symbol}`；POST `/api/v1/market-data` | `get_instrument_detail`、`get_market_data` |
| POST | `/api/v1/risk/pause`、`/api/v1/risk/resume`；GET `/api/v1/risk` | `pause`、`resume`、`risk_status` |
| GET | `/api/v1/agents`、`/api/v1/health`、`/metrics` | `agents_status`、`health`、`metrics_snapshot` |

* REST 请求体中的价格/金额接受十进制字符串（如 `"10.23"`）或 `*_e4` 整数；响应只输出 `*_e4`。

### 13.3 策略接入层（StrategyHub + SDK，Phase 2+）

#### 13.3.1 握手 `hello`

```json
{"v":1,"t":"hello","id":1,"ts_us":...,
 "p":{"strategy_id":"alpha1","auth_token":"...","client_instance_id":"c2a9...",
      "accounts":["htsc_stock_01","htsc_credit_01"],
      "last_seq_map":{"htsc_stock_01":1203,"htsc_credit_01":-1},"seq_epoch":"db-3b9e...",
      "codecs":["msgpack","json"],"channel_mode":"multiplexed","sdk_version":"0.2.0"}}
```
* `last_seq`：`-1` 不补发；`0` 补发保留期内全部；`N` 补发 `seq > N`；`seq_epoch` 与 `meta.db_uuid` 不同 → 全部按 `-1` 处理并发 `resync`。
* 校验：口令绑定 `strategy_id`；`accounts ⊆` 配置授权；同 `strategy_id` 已有会话按 `duplicate_session: replace|reject`。
* 服务端构造 `CallerContext(caller_kind="strategy", allowed_accounts=配置, allowed_owners={strategy_id}, observe_all=配置)` 调用 Phase 1 领域服务，补发使用 `EventBus.attach`（§7.7），不需要任何新的一致性机制。

#### 13.3.2 通道模式（见图 3）

* `multiplexed`：单连接（`tcp://` 或 `unix://`），交易/回报 HI + 行情 LO 合并（§3.9）。
* `split`：主通道为 `tcp://` 或 `unix://`，只承载 HI；行情通道二选一：① 原生 TCP/UDS 订阅流（第二条连接 `hello{role:"quote", session_id, quote_bind_token}` 绑定主会话，token 32B 随机、60s 有效、`compare_digest` 校验）；② ZMQ `XPUB/SUB`：两帧消息 `[b"q.<code>|", payload]`，心跳 `[b"q.__hb__|", …]` 每秒一次，尾部 `|` 防前缀误匹配；**不使用 `CONFLATE`**（全 socket 只留最后一条且不支持多帧，会丢其他标的）；`XPUB SNDHWM=20000` + SDK 消费侧合并。
* **XPUB 安全**：未配置 CURVE 加密鉴权时只允许绑定 `127.0.0.1` 或 `zmqpub+ipc://`；权威订阅集合只来自已鉴权主通道的 `subscribe` RPC，XPUB 订阅消息仅作指标。
* `QuoteStreamSink` SPI：`on_quote(snapshot)`、`drop(symbols)`、`close()`；`QuoteHub` 只面向该接口，不感知 XPUB/TCP 差异（ZMQ 细节封装在传输层插件内）。

〔P2+〕若实现 `ZmqXPubQuotePublisher`，仅为独立行情通道引入新 extra（如 `quotes-zmq = ["pyzmq>=26"]`）。Gateway 的 ZMQ 实现限于 `qmt_gateway.transport.zmq_pubsub`，届时同步更新模块与 extra 的静态门禁并保留 `no-zmq-above-transport`。Windows 上仅配置 `zmqpub+*` 时才启用 Selector，并回归验证 TCP 服务端在该循环下的行为。未配置 CURVE 时仍限于回环地址或 IPC；Agent 无需安装 pyzmq。

#### 13.3.3 策略消息目录

| `t` | 方向 | 优先级 | seq | 说明 |
|---|---|---|:-:|---|
| `hello` / `hello_ack` | SDK↔GW | HI | | |
| `ack` / `order_update` / `trade` | GW→SDK | HI | ✔ | `acc`、`seq`、`pseq` 信封字段；payload 见 §12.3 |
| `replay_done` / `resync` | GW→SDK | HI | | 补发结束 / 需全量重建 |
| `quote` | GW→SDK | LO（key=symbol） | | `QuoteSnapshot` |
| `agent_status` / `risk_status` / `alert` | GW→SDK | HI | | 非持久化 |
| `hb` | 双向 | HI | | GW→SDK 携带 `owner_heads:{acc: 该策略最后 seq}` 供端到端查漏 |
| `rpc_req` / `rpc_resp` | 双向 | HI | | 方法与 §10 服务接口一一对应 |

#### 13.3.4 策略断线策略

默认 **只告警不撤单**（RB §1.7）；`strategies.<id>.cancel_on_disconnect: true` 时，断线 `disconnect_grace_ms`（3000）内未重连 → 以 `source=DISCONNECT` 撤销该策略自己的未终态订单（无合同编号者 DEFERRED）；会话被替换不触发；Gateway 重启后 `startup_disconnect_grace_s`（30）内未重连同样触发。

#### 13.3.5 SDK 接口草案

`GatewayClient(main_url, strategy_id, auth_token, accounts, channel_mode="auto", codecs=("msgpack","json"), seq_store_path=None)`：`start/close`、`place_order/cancel_order/cancel_all/query_*`、`subscribe(symbols, level="LEVEL_1")`、`get_snapshot`、回调 `on_order_update/on_trade/on_quote/on_ack/on_connection`；至少一次投递：先回调用户再推进并原子持久化 `last_seq_map`；`pseq` 链与 `hb.owner_heads` 双重查漏，异常即自动重连补发。

#### 13.3.6 预留配置键与测试

配置键 `strategies`、`strategy_channels`、`admin` 在 Phase 1 被 `forbid_unknown_fields` 拒绝，Phase 2+ 引入时以新的配置 Struct 版本加入。预留测试族：`T2-HUB-*`（hello、补发切换、重复会话）、`T2-CH-*`（`{tcp, uds} × {multiplexed, split}` 主通道矩阵、split 的 XPUB 主题隔离与安全绑定）、`T2-SDK-*`（至少一次、查漏自愈）、`T2-DSC-*`（断线撤单）、`T2-API-*`（REST 契约、错误包络、SSE 续传、`LEVEL_2` 400）。

---

## 14. 可观测性（Phase 1）

* **日志**：JSON 行（`ts_us, level, comp, event, account_id, agent_id, order_uid, client_order_id, broker_tag, seq, aseq …`）；订单全生命周期以 `order_uid` 串联；`logging.Filter` 屏蔽口令等敏感字段；Agent 侧 `QueueHandler` 异步落盘，M 线程不做文件 I/O。
* **指标**：`GatewayService.metrics_snapshot()` 返回扁平字典（Prometheus 文本端点属〔P2+〕管理面）：`order_latency_us{stage}`（入口→提交→写链路→dispatched→broker_ack 直方图摘要）、`orders_total{state}`、`agent_link_hi_backlog_bytes`、`quotes_coalesced_total`、`lo_evicted_total`、`rpc_timeouts_total{method}`、`agent_gil_lag_ms`、`agent_retx_len`、`recon_runs_total{trigger,result}`、`recon_changed_items`、`unknown_orders`、`sqlite_commit_us`、`conn_rejected_total{reason}`。
* **告警目录**：`AGENT_OFFLINE, AGENT_DEGRADED, AGENT_DUPLICATE, AGENT_FLAPPING, AGENT_LINK_CHURN, DISPATCH_SLOW, GIL_LAG, RETX_OVERFLOW, ASEQ_GAP, RECON_FAILED, EOD_RECON_SKIPPED_OFFLINE, ORDER_UNKNOWN, ORDER_RESURRECTED, TAG_CONFLICT, REMARK_TRUNCATED, REMARK_NOT_ECHOED, ROUTING_UNRESOLVED, STATE_CONFLICT, UNKNOWN_BROKER_STATUS, OVERFILL, CANCEL_REJECTED, ORPHAN_TRADE_EOD, SLOW_CONSUMER_KICKED, AUTH_FAIL_BAN, SAFE_MODE, QUOTE_SOURCE_FAILOVER, CREDIT_DEBTS_DEGRADED`（后者由 Agent 发出：两融负债走旧 `COMPACT` 回退、字段漂移、资金报负债而合约为空、保留融资合约违反「合约 = 已还 + 未还」恒等式（金额/息费，容差 0.015 元）、或合约年利率越出 `[0, 1]`，`data.reason` 依次为 `legacy_compact`/`shape_drift`/`empty_with_debt`/`identity_mismatch`/`rate_out_of_range`，每运行时实例每原因一次，只含计数与来源名）。投递：日志 + 内存环形缓冲（经 `health().recent_alerts` 读取）；Workbench TopBar 告警中心按 `level` 着色（CRITICAL/ERROR→danger，WARNING→warn，其它→muted），浏览器本地按 `db_uuid` 记录已读水位（开窗与关窗时推进至最新；水位超前于 `server_us` 视为失效自愈）。
* **Phase 1A Agent 隔离指标**：`sys.info` 返回 `foreign_account_events`、`stale_hook_drops`、`after_init_seen`、`accounts_claimed`（本实例当前认领数量）及 `abi`（1）。实例组件日志写入各自的日志与内存环，包级日志由进程当前日志所有者接收一次，交接后仍脱敏。
* **Phase 1A Agent 告警**：`ACCOUNT_CLAIM_CONFLICT`（CRITICAL，拒启新 Agent，已有占用者接收告警）、`BUNDLE_SKEW`（INFO，检测同进程不同包 SHA）、`DUPLICATE_LOCAL_AGENT_ID`（WARNING，同 ID 的存活旧实例与新实例使用不同 ContextInfo，后来者接管）。
* **Phase 1B Agent 告警**：`TICK_STARVED`（WARNING，idle_gap ≥1000ms，10s 限频；带 idle_gap_ms、prev_tick_ms）；`MTHREAD_CONTENTION`（WARNING，idle p99 超过阈值，60s 限频）；`TIMER_DRIVER_DEGRADED`（CRITICAL，安装降级）；`CALLBACK_CACHE_SHARED`（WARNING，预留给确认 cache 跨策略破坏式消费后的显式 cache/hybrid 配置，见 PB-1）；`TIMER_TRADE_CONTEXT_UNAVAILABLE`（CRITICAL，60s 限频；timer/run_time 拍内 G 层调用仍报 `request_id`；data: api/source/misses/hint）。告警码不进入协议 parity。
* **Phase 1B 指标**：`sys.info.resident_driver` 与 `sys.info.driver` 区分驱动、安装方式（`timer_api/id/name/layer/form`）、频率和降级目标；记录 `ticks/timer_ticks/handlebar_ticks`、门跳过/重入、`lean_ticks/overruns/tick_crashes`、`after_init_seen`、`tick_ms_p99/tick_period_ms`、`tick_gap_ms/idle_gap_ms{p50,p99,max}`、`contention{state,since}`、`starved_ticks/starved_s/credit_applied_s`、`cancel{stop_false,self_ok,self_false,supersede_old,supersede_new}`、`zombie_ticks/pred_zombie_ticks`、`driver.call_ctx{callback,boot,misses}`。timer hb 附 `driver/tick_gap_p99_ms/tick_ms_p99/tick_period_ms/idle_gap_p99_ms/starved_ticks`；`gil_lag_p99_ms` 与 `pump_jitter_p99_ms` 均为 `max(0, p99(tick_gap) − p50(tick_gap))`。
* 同标的订阅使用代际栅栏保留同步首包，并丢弃已退订的回调。全市场回调无需求时不复制，resident 按标的保留最新值并每拍最多编码 256 只。成交和错单只按账户、市场、标的及委托 ID 的唯一命中回填本实例已提交订单；缓存按本地日期清空并拒绝拆单歧义。
* `REMARK_NOT_ECHOED` 检测：订单 DONE_OK 后 10s 内无任何带其 tag 的回报，但同账户出现 symbol/side/qty 一致且 remark 为空或不同的外部委托 → 告警（柜台不回显投资备注；**不自动认领**）。

---

## 15. 部署

### 15.1 拓扑 A：Linux Gateway + Windows/VM 大 QMT（推荐）

* Gateway：`uv sync [--extra uvloop]`；systemd 运行 `python -m qmt_gateway -c /etc/qgw/gateway.yaml`；Phase 1 **只开放 Agent 监听端口**（7101），没有任何 HTTP 端口。
* 防火墙：7101 只允许 QMT 主机 IP；跨网段建议 WireGuard（首期不内建 TLS）。
* 时间：各机 NTP 同步仅影响日志对齐；正确性不依赖跨机时钟（TTL 用 Agent 本地单调钟，宽限期用 Gateway 时钟）。

### 15.2 拓扑 B：纯单机 Windows

* Gateway 以 NSSM 服务运行，Agent 连 `tcp://127.0.0.1:7101`。
* Gateway 使用默认 Proactor 事件循环；npipe 的反应器线程不依赖事件循环类型。
* 信号：Windows 无 `loop.add_signal_handler`，以 `signal.signal(SIGINT/SIGBREAK, h)` + `loop.call_soon_threadsafe(stop_event.set)` 优雅停止。

```powershell
nssm install qmt-gateway "C:\qgw\gateway\.venv\Scripts\python.exe" "-m qmt_gateway -c C:\qgw\gateway\gateway.yaml"
nssm set qmt-gateway AppDirectory C:\qgw\gateway
nssm set qmt-gateway AppEnvironmentExtra QGW_AGENT_HTSC01_TOKEN=... QGW_AGENT_GJ01_TOKEN=...
nssm set qmt-gateway AppStdout C:\qgw\gateway\logs\stdout.log
nssm set qmt-gateway AppStderr C:\qgw\gateway\logs\stderr.log
nssm set qmt-gateway AppRotateFiles 1
nssm set qmt-gateway AppRotateBytes 52428800
nssm set qmt-gateway AppStopMethodConsole 5000
nssm set qmt-gateway AppExit Default Restart
nssm set qmt-gateway AppRestartDelay 3000
nssm set qmt-gateway Start SERVICE_AUTO_START
nssm start qmt-gateway
```

### 15.3 大 QMT Agent 部署

1. 解压 `qmt_agent-<ver>.zip` 到 `C:\qgw\agent`，编辑 `agent.json`（`agent_id`、`provider`、口令、`broker_account_id` 列表、`gateway_url`）；账户集合必须与 Gateway 配置精确一致。
2. 大 QMT 登录目标资金账号；策略编辑器新建 Python 策略，粘贴 `entry_template.py`，修改 `QGW_HOME/CONFIG_PATH`，以 **实盘** 模式运行。
3. 大 QMT 是 GUI 程序，必须运行在已登录的交互式会话中（不能作为 Windows 服务）：Windows 自动登录 + QMT 启动项 + 策略随终端自动运行（若支持【VERIFY-20】）。
4. 首次上线：先在目标终端运行 `tools/qmt_probe/probe_resident_init.py`（第零步，§5.3a）并把 SUMMARY 回贴 Issue #4，确认阻塞 `init` 的引擎行为后以 resident 模式运行（默认 `resident_driver="blocking"`，多策略协作可选 `"timer"`）。历史 `bridge`/`direct` 模式与 Agent 端 `zmq+tcp://` 已移除。
5. 每个终端使用独立的 `agent_id` 与口令；误把同一份 `agent.json` 部署到两个终端时，第二个会被 `E_DUPLICATE_AGENT_INSTANCE` 稳定拒绝（§4.4.4）。
6. **TCP 执法（#7）**：模拟/实盘模式下 QMT 会校验并掐断策略进程的"非法"外连（`utils!isAllowedIP`），须以 hook 注入方式启动 QMT（运维侧启动器把该校验补丁为恒真）。忘启 Hook 或 QMT 升级致 Hook 失效时，网关侧会报 `AGENT_LINK_CHURN`（注册后短时反复断开，§4.4.4）或在半开顶替时报 `AGENT_FLAPPING`（30s 内 3 次顶替 → 隔离 60s，TCP 下附同样提示），二者均在 Workbench TopBar 告警中心可见。**同机部署的根治方案**：改用 `npipe://./pipe/<name>`（§3.10，零 Winsock，不经 `utils!isAllowedIP`），或保留 TCP 主地址并配置 `gateway_fallback_urls: ["npipe://./pipe/<name>"]`——注意自动切换只由"建连失败/注册前断开"触发，注册后被周期性掐断不会自动切换。
7. **部署指纹核对（#7）**：引擎存在策略文件缓存（"拷了没生效"）。`bundle_sha` 是 `tools/package_agent.py` 对**按模块名排序**的各模块 `module_name + "\0" + 源码(LF)` **逐模块拼接**计算的 sha256，完整 64 位十六进制写在单文件 `dist/qmt_agent_singlefile.py` **第 4 行** `# sha256: <64hex>`；QMT 日志 boot 行 `[qmt_agent] boot … bundle_sha=<12hex>` 打印其**前 12 位**。核对：`sed -n 4p dist/qmt_agent_singlefile.py` 的前 12 位与 boot 行一致即部署正确。**不要**对整文件 `sha256sum`（整文件另含 loader、`INLINE_CONFIG` 与策略段，必然不同；同理仅改 `INLINE_CONFIG` 不会改变 `bundle_sha`）。实测 `31ceb95dd4ad` 一致（#7）。
8. **先停后贴（#7）**：更换策略时先停止旧策略（`stop()` → 旧泵收尾）、确认网关侧 Agent 掉线，再粘贴运行新策略；resident 代数租约（§5.3a）是兜底而非替代。

### 15.4 安全基线

口令仅经环境变量注入、每主体独立且互不相同；DB 文件 0600；日志脱敏；Agent 账户集合精确校验（防误登账户串单）；跨机 TCP 由防火墙或 WireGuard 限制访问，并保留鉴权失败封禁；预鉴权连接数与单 IP 连接数受限（§3.6）。

---

## 16. 性能预算（设计目标值，待 T-PERF 真机/基准验证）

| 阶段 | p50 | p99 |
|---|---|---|
| `GatewayService.place_order` 校验 + 幂等 + 风控（进程内调用） | 15µs | 40µs |
| SQLite UoW 提交（2 insert + 1 update，WAL+NORMAL） | 60µs | 300µs |
| 编码 + 写 Agent 链路 | 10µs | 30µs |
| 千兆 LAN | 100µs | 300µs |
| Agent 解码（json，Py3.6）+ submit + 分派（历史 `direct` 基线目标；`resident blocking` 就地执行待实测） | 80µs | 500µs |
| **服务调用 → passorder 被调用（不含 QMT 内部；历史 `direct` 目标，`resident blocking` 端到端待 T-PERF-01 实测）** | **≤0.3ms** | **≤1.5ms** |
| `resident timer` 驱动附加 | 距下一次定时拍的时间（华泰盘外实测 15.6ms 量化周期，§18.3） | |

吞吐：Gateway 持续 ≥2000 单/秒（SQLite 约束）；Agent 行情上行 ≥20k 行/秒（批量成帧）。Agent 链路 HOL：行情洪泛 + Gateway 慢读取下，HI 帧入队到写出 p99 <5ms（TCP 与 npipe）。对账：10,000 委托 / 15,000 成交账户的周期对账，增量短路后每批主循环停顿 <5ms。

---

## 17. 测试矩阵（仅 Phase 1）与需求追溯

层级：U=单元，C=组件（真实 socket/SQLite，进程内），E=端到端（`GatewayService` + 真 `qmt_agent` + 真实大 QMT，实机执行），K=契约（黄金向量），P=性能，S=静态检查。时间相关用例使用可注入假时钟。端到端驱动方是 `GatewayService`（不依赖任何 Web 框架或策略 SDK）。

> 注：Mock/Demo QMT 后端及依赖它的离线用例已全部移除。下表中凡以 Mock 宿主执行的用例（T-AGT、T-ACC、T-E2E、T-P2B 等引用 Mock 的条目）改为在真实大 QMT 上实机验收，表内“通过”为移除前的历史记录。

### 17.1 静态与契约

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-STA-01 | S | 无 `xtquant/miniQMT` 引用；`qmt_agent` 无 `eval/exec/__import__/getattr(非常量)` | AST/grep 为 0 |
| T-STA-02 | S | import-linter 契约（分层、zmq 不越过传输层） | 通过 |
| T-STA-03 | S | `core/domain/storage` 无 `threading` | 0 |
| T-STA-04 | S | Phase 1 边界：Web 依赖仅在 `web` extra 与 Web 层；无 `strategy_hub/sdk/uds/zmq_pubsub` 模块；Gateway 与 Agent 均禁导入 zmq，且禁止重新引入已移除的传输模块 | 0 |
| T-STA-05 | S | 代码标识符中无 `QuoteL1` 等 `L<n>` 分层/行情缩写；`doc/design.md` 中不出现 `L<n> 传输层/协议层/执行层` 形式（§0.2 术语表与本条的否定性说明除外） | 0 |
| T-STA-06 | S | 未安装 `[web]` extra 时核心包可导入且 `qmt_gateway.web.__main__` 返回退出码 2 | 通过 |
| T-STA-07 | S | `qmt_agent/**` 零 `ContextInfo`/`ContextInfo.context` 属性写入与 `setattr` 写入 | 0；`self._C` 仅在 `RealQmtBackend.__init__` 赋值，`ContextInfo` 名称赋值仅在 `_invoke`，`_call_ctx` 仅在 `__init__`/`bind_call_context` |
| T-STA-08 | S | `backend.py`/`downloader.py`/`resolver.py` 中宿主可调用对象一律位置传参（`get_market_data` 除外），`_invoke` 无 `**kwargs`/kwonlyargs（含合成片段门禁自检） | 0 |
| T-STA-09 | S | `resolver._API_SPECS` 为纯字面量元组且 canonical 名唯一 | 通过 |
| T-CON-01 | K | 黄金帧往返（JSON 与 msgpack，含 Phase 2B 13 对增量且原 14 对零改动） | 与夹具一致 |
| T-CON-02 | K | `payload_json` 可被 `json_extract()` 读取并按 §12.3 DTO 解码 | 通过 |
| T-CON-03 | K | 命名规则（`_us/_ms/_e4/_bp/_e8`）反射检查全部 DTO 与 DDL | 0 违例 |
| T-CON-04 | K | `req_fingerprint` 黄金向量 | 逐字节一致 |
| T-CON-05 | K | e4 转换黄金向量 | 一致 |
| T-CON-06 | K | `sample.db` 与 DDL 一致；Gateway 打开样本库可完整恢复 | 通过 |
| T-CON-07 | K | 线协议硬规则：JSON 首字节 `{`、msgpack 顶层 map、NaN 拒绝、未知字段忽略 | 通过 |
| T-CON-08 | K | Gateway / Agent 协议常量一致性 | 一致 |

### 17.2 传输层

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-FRM-01 | U | 帧在任意字节边界切分（hypothesis） | 全部正确 |
| T-FRM-02 | U | 长度 0 / 超限 → 不分配缓冲即断开（tracemalloc 峰值 <1 MiB） | 通过 |
| T-FRM-03 | C | 握手前 64 KiB、握手后配置上限 | 通过 |
| T-FRM-04 | U | Agent 与 Gateway 成帧逐字节一致（含 py3.6 容器） | 一致 |
| T-SCH-01 | U | HI 永远先于 LO | 通过 |
| T-SCH-02 | U | LO 同键覆盖保持位置、出队为最新值、合并计数 | 通过 |
| T-SCH-03 | U | hypothesis 随机操作：HI 严格 FIFO 零丢失；LO 出队值为当时最新 | 通过 |
| T-SCH-04 | P | 5000 键 × 10⁶ 次 push/pop 线性 | 斜率稳定 |
| T-SCH-05 | U | `drop_lo`/`clear_lo` 清除残留 | 通过 |
| T-SCH-06 | U | `lo_max_keys` 超限淘汰最老键并计数 | 通过 |
| T-SCH-07 | U | `push_hi` 超限只返回标志、不在内部关闭 | 通过 |
| T-TRN-01 | C | `TCP_NODELAY`/keepalive/`TCP_USER_TIMEOUT` 生效 | 通过 |
| T-TRN-02 | C | `on_connect/on_frame/on_disconnect` 恰好一次（RST、半关闭、重入 close） | 通过 |
| T-TRN-03 | U | Backoff 抖动区间、上限、稳定归零；`E_DUPLICATE_AGENT_INSTANCE` 固定 30s | 通过 |
| T-TRN-04 | C | 写出协程：单一唤醒事件，长时间运行任务数恒定；clear 后二次检查无丢唤醒 | 通过 |
| T-TRN-05 | C | HOL：行情洪泛 + 慢读取下 HI p99 <5ms | 通过 |
| T-TRN-06 | C | HI 超 `hi_queue_max_bytes` → `slow_consumer` 断开，重连后对账补齐 | 通过 |
| T-TRN-07 | C | 连接总数/预鉴权/单 IP 上限；空连接超时计入封禁 | 通过 |
| T-TRN-08 | C | `pause_reading/resume_reading` 入站背压 | 通过 |
| T-ZMQ-01..08 | — | 随 Agent 链路 ZMQ 于 2026-12 移除 | 已删除 |

### 17.3 协议与鉴权

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-PRO-01 | U | 信封往返、未知字段忽略 | 通过 |
| T-PRO-02 | C | 编码协商（Agent 默认 json、msgpack 回退） | 通过 |
| T-PRO-03 | U | 混合编码帧首字节嗅探 | 通过 |
| T-PRO-04 | C | RPC 超时；迟到响应丢弃（place/cancel 交 OMS）；会话关闭 pending 失败 | 通过 |
| T-PRO-05 | C | 在途上限 → `E_BUSY` 且不落库 | 通过 |
| T-PRO-06 | C | 心跳超时断开；任意帧刷新存活 | 通过 |
| T-PRO-07 | C | 版本不符 → `E_UNSUPPORTED_VERSION` | 通过 |
| T-PRO-08 | U | `_json_default`：`Timestamp/datetime/date/datetime64/NaT/numpy 标量/GBK bytes/NaN` | 全部可序列化 |
| T-AUT-01 | C | 错误口令 → `auth_fail`；业务处理器调用 0 次 | 通过 |
| T-AUT-02 | C | 3s 未握手断开 | 通过 |
| T-AUT-03 | C | 握手前业务帧 → `E_UNAUTHENTICATED` | 通过 |
| T-AUT-04 | U | 已知/未知主体都调用 `hmac.compare_digest` | 通过 |
| T-AUT-05 | C | 60s 内 5 次失败 → 封禁 300s | 通过 |
| T-AUT-06 | C | 口令与 `agent_id` 绑定：A 的口令不能注册为 B | 通过 |
| T-AUT-07 | C | 账户集合多报/少报/类型不符 → `E_FORBIDDEN` + diff | 通过 |
| T-AUT-08 | E | 旧实例存活时新实例 → `E_DUPLICATE_AGENT_INSTANCE`，旧会话不受影响 | 通过 |
| T-AUT-09 | C | 旧会话半开 → 500ms 内被替换；同 `instance_id` 重连直接接管不探测 | 通过 |
| T-AUT-10 | C | 30s 内 3 次替换 → 隔离 60s（`E_AGENT_QUARANTINED`） | 通过 |
| T-AUT-11 | U | 配置拒绝 `shared_token`、重复口令、<32 字符口令 | 通过 |

### 17.4 执行调度层（qmt_agent）

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-AGT-01 | U | 非白名单 → `E_METHOD_NOT_FOUND`；注册表恰为 11 个业务方法 + `sys.*` | 通过 |
| T-AGT-02 | U | 参数校验：bool 冒充 int、NaN、未知参数；`DIRECT_REPAY` 条件规则（空 symbol、小数金额、price=0）；`RETURN_STOCK` price=0 | 通过 |
| T-AGT-03 | C | passorder 抛异常 → `E_QMT_EXCEPTION`，Agent 继续服务 | 通过 |
| T-AGT-04 | C | 回调规范化异常不传播到宿主 + alert | 通过 |
| T-AGT-05 | C | resident 优先级堆：撤单先于排队查询且合并读看到撤单后状态 | 通过 |
| T-AGT-06 | C | TTL 过期 → `E_DEADLINE_EXCEEDED`，passorder 0 次 | 通过 |
| T-AGT-07 | C | 重注册窗口（新连接已建、`register_ack` 未到）注入旧纪元请求 → 不执行；断线时排队请求 `DROPPED_STALE` | 通过 |
| T-AGT-08 | C | 同 `broker_tag` 重复请求：passorder 1 次；全部等待者收到响应 | 通过 |
| T-AGT-09 | C | `sys.dispatch_status` inline、不被排队查询阻塞 | 通过 |
| T-AGT-10 | C | 慢 RPC 超过 `dispatch_slow_ms` 发 `DISPATCH_SLOW` 告警 | 通过 |
| T-AGT-11 | C | （已移除，T-23：bridge 模式已删除） | — |
| T-AGT-12 | C | （已移除，T-23：direct 模式与 `subscribe_thread` 配置已删除） | — |
| T-AGT-13 | C | 进程注册表：两个 `agent_id` 并存；重启其一不影响另一；旧运行时线程卡死时 `boot()` 仍 <5ms 返回 | 通过 |
| T-AGT-14 | C | 断链重传：Gateway 恰好一次应用 | 通过 |
| T-AGT-15 | C | RetxBuffer 4096 溢出 → `retx_overflow` + 全量对账；资金/持仓通知不分配 aseq、不刷盘 | 通过 |
| T-AGT-16 | S/C | vermin `-t=3.6-` 通过；python:3.6 容器跑 `tests/agent`；基础模式零第三方 import | 通过 |
| T-AGT-17 | C | 全推 5000 代码回调在 M 线程 <2ms；过滤正确 | 通过 |
| T-AGT-18 | U | 规范化：候选名回退、合同编号 `"0"`→None、int 日期→字符串、`side` 派生、`m_nAccountType` 映射 | 通过 |
| T-AGT-19 | C | Mock M 线程忙循环时 `gil_lag` 上报告警 | 通过 |
| T-AGT-20 | C | 重注册重传期间 M 线程并发产生事件：每连接 aseq 严格递增、无缺口告警 | 通过 |
| T-AGT-21 | C | 持 `emit_lock` 期间 HI 超限 → 断开重连无死锁（看门狗 10s 内完成） | 通过 |
| T-AGT-22 | C | 连接代际隔离：旧 writer 阻塞在半开 socket 时新连接帧不经旧 socket、旧帧不进新 socket；`shutdown(SHUT_RDWR)` 使旧 writer ≤`io_timeout_s` 退出 | 通过 |
| T-AGT-23 | C | `rpc_resp` 超帧上限 → 同步替换为 `E_PAYLOAD_TOO_LARGE`；HI 计数按真实字节 | 通过 |
| T-AGT-24 | C | `query_orders/query_trades` 的 `only_tags/only_sysids` 过滤 | 通过 |
| T-AGT-25（CFG/INST/SEED/ZERO） | U/C | 驱动矩阵、C 层注册/降级、seed 时序、零线程/休眠、缺失回调 API | `tests/agent/test_timer_driver.py` |
| T-AGT-26（STARVE/CREDIT/HB） | U/C | 假时钟区分饥饿/长拍；补偿建连及进度时钟；竞争滞回与 hb 公式 | 同上 |
| T-AGT-27（STOP/SUPERSEDE/ASSIST/CAP） | U/C | 两阶段停止与账本恰好一次、旧 C 退订、自取消、末 bar 门、双实例全局占空 | 同上 |
| T-STA-12 | S | Agent 仅 TCP `_poll_inflight` 可惰性导入 select；恰好一处零超时 select 与一处 connect_ex | 静态契约 + Linux/Windows 真实回环 |
| T-STA-13 | S | 仅两个 blocking helper 可 sleep；driver 禁 join/wait/WaitNamedPipe；step 不走同步等待 | 静态契约 |
| T-STA-14 | S | `qmt_agent/**` 零自建线程（禁 `Thread/Timer/Condition/_thread/concurrent.futures/QueueListener/QueueHandler/queue/zmq/setswitchinterval`）、无 `transport_zmq.py`、非 `config.py` 无 `"bridge"`/`"direct"` 常量、含 `bridge` 标识符仅允许 `qgw_bridge_tick` | 静态契约 + 正反自检 |
| T-AGT-28（T-23 兼容/拒绝） | U/C | 显式 `dispatch_mode="bridge"\|"direct"` 与 `zmq+tcp://` 启动期 fail-closed；7 个已移除旧键静默忽略并在 `start()` 发单条 WARNING；resident TCP 完整往返（register→ACK→RPC→ev_ack→断链清旧代）；Gateway 兼容旧版标签注册与心跳 | `test_resident_pump.py` / `test_phase1a.py` / `test_protocol_auth.py` |
| T-AGT-29（CTXLOCAL） | C | 帧遍历假宿主：变参 timer 无局部基线失败；同类回调包装器、0 参/异类实参回退 boot；冷/缓存 `_invoke` 同帧 `ContextInfo`；run_time 命名入口；engine 不绑定；boot 身份稳定；重入/异常还原；诊断限频 | `tests/agent/test_timer_trade_context.py` |
| T-PRB-TS | U | `probe_trade_session.py` 矩阵/判定/脱敏/有限截止/幂等收尾 | `tests/agent/test_qmt_probe_trade_session.py` |


### 17.5 领域模型

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-MAP-01 | U | biz × account_type → opType 全表（含别名、STOCK 拒两融） | 与 §6.4.1 一致 |
| T-MAP-02 | U | 报价类型 × 品种 × 交易所矩阵（可转债仅限价） | 与 §6.4.3 一致 |
| T-MAP-03 | U | 申报单位与整数 tick 校验 | 通过 |
| T-MAP-04 | U | `DIRECT_REPAY` 三种编码；分精度；`amount_int_1101` 非整元拒绝、绝不取整 | 通过 |
| T-MAP-05 | U | 新股涨跌停占位值 → 视为无价格笼子，参考价回退 LVC | 通过 |
| T-FIX-01 | U | `to_e4`：十进制字符串 ≤4 位小数、float 最短表示、四舍五入 | 通过 |
| T-FIX-02 | U | 整数均价四舍五入 | 通过 |
| T-FIX-03 | U | 指纹确定性；CREDIT 别名归一前后指纹相同 | 通过 |
| T-FIX-04 | U | hypothesis：任意事件序列下风控累加器增量结果 == 从头重算 | 恒等 |
| T-ACC-01 | E | 两券商同资金号共存，订单/事件/风控完全隔离 | 通过 |
| T-ACC-02 | U | 同 provider 同物理账户映射两个逻辑账户 → 配置拒绝 | 通过 |
| T-ACC-03 | C | 四元组重映射 → 拒绝启动；删除账户 → `enabled=0` 历史保留 | 通过 |
| T-ACC-04 | C | 入站路由（有/无 `account_type`）；同 Agent 同号双类型无 caps → 配置拒绝 | 通过 |
| T-ACC-05 | E | 出站翻译：Mock 收到的 `accountid` 为 `broker_account_id` | 通过 |
| T-TAG-01 | U | 格式、长度、校验位；穷举单字符替换与相邻换位 | 0 漏检 |
| T-TAG-02 | C | Gateway 重启后计数器连续 | 通过 |
| T-TAG-03 | E | 盘中删库重启 → 对账抬升下界 → 新 tag 不与柜台冲突 | 通过 |
| T-TAG-04 | E | `remark_max_len=8` → `REMARK_TRUNCATED` + DEGRADED | 通过 |
| T-TAG-05 | U | `parse_tag` 拒绝错前缀/节点/校验；空白与大小写归一 | 通过 |
| T-TAG-06 | E | 人工单同 tag 不同 symbol → `TAG_CONFLICT`、不认领 | 通过 |
| T-OSM-01 | U | 表驱动：全部状态 × 全部柜台码 | 与 §7.3 一致 |
| T-OSM-02 | U | R1 成交早于确认 | 通过 |
| T-OSM-03 | U | R2 孤儿成交链接 | 通过 |
| T-OSM-04 | U | R3 撤单中成交 | 通过 |
| T-OSM-05 | U | R4 撤单被拒只认更新观测 | 通过 |
| T-OSM-06 | U | 乱序 `[50(newer), 51(older 查询)]` → 不回到 CANCEL_PENDING；FAILED 后忽略旧 51 | 通过 |
| T-OSM-07 | U | 撤单被拒回调丢失 → 下一次查询（更大 `query_seq`）修复 | 通过 |
| T-OSM-08 | U | R5 重复回报无事件 | 通过 |
| T-OSM-09 | U | R6/R7 部成累计、终态后迟到成交 | 通过 |
| T-OSM-10 | U | hypothesis：同一观测集合任意重排/重复 → 最终状态与成交量收敛（含撤单环与复活） | 通过 |
| T-OSM-11 | U | GATEWAY 终态复活（含复活到 CANCEL_PENDING）；BROKER 终态吸收 | 通过 |
| T-OSM-12 | C | 两笔订单 48 阶段合同编号均为 `"0"` → 无唯一索引冲突 | 通过 |
| T-OSM-13 | C | 同一合同编号分属 SH 与 SZ → 两单共存 | 通过 |
| T-OSM-14 | C | `TagConflict` → 外部单 + 告警；UoW 提交、aseq 前进、无重传死循环 | 通过 |
| T-OSM-15 | U | `traded_amount=0` → 价×量回退；同量单调补全 | 通过 |
| T-OSM-16 | U | `apply_trade` 的 `qty>0` 守卫（非交易类） | 通过 |

### 17.6 持久化、事件、对账

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-DB-01 | C | PRAGMA 生效（wal / synchronous=1 / busy_timeout=5000） | 通过 |
| T-DB-02 | C | UoW 注入失败回滚：seq 计数恢复、无空洞 | 通过 |
| T-DB-03 | E | 1000 单负载下在钩子点 kill -9 Gateway 后重启 | 无残留 SUBMITTING；每 tag passorder ≤1；seq 连续 |
| T-DB-04 | C | 重启恢复 head、owner_last、tag 计数、`query_seq`、风控累加器、Kill Switch、GRACE 进入点 | 通过 |
| T-DB-05 | C | COMMIT 失败 → SAFE_MODE | 通过 |
| T-DB-06 | C | 同 cid 重发 → `duplicate=True`；参数不同 → `E_IDEMPOTENCY_CONFLICT`；passorder 1 次 | 通过 |
| T-DB-07 | C | `after_commit_io` 发送抛异常 → 内存索引已更新，随后回报命中订单而非外部单 | 通过 |
| T-SEQ-01 | C | 并发下每账户 seq 严格 +1 | 通过 |
| T-SEQ-02 | C | 5k 事件/秒下随机 100 个时点 `stream_events(after_seq)` → 恰好期望集合、升序、无重复 | 通过 |
| T-SEQ-03 | C | 超出环形缓存从 DB 补发、分页与流控 | 通过 |
| T-SEQ-04 | C | 截断 → `resync` 标记 | 通过 |
| T-SEQ-05 | C | 可见性：`allowed_owners` / `observe_all` | 通过 |
| T-SEQ-06 | C | 订阅者溢出被摘除 → 以最后 seq 重新订阅无缝续接 | 通过 |
| T-SEQ-07 | C | `read_events` 分页与 owner 过滤 | 通过 |
| T-REC-01 | E | passorder 后断链（同实例）→ D6 GRACE → 认领 | 通过 |
| T-REC-02 | E | 提交后写出前 Gateway 崩溃（同 Agent 实例）→ D1 `E_NOT_DELIVERED`，passorder 0 次 | 通过 |
| T-REC-03 | E | 排队中断链 → `DROPPED_STALE` → D2 | 通过 |
| T-REC-04 | E | TTL 过期 → D3 | 通过 |
| T-REC-05 | E | passorder 抛错 → D4；柜台随后出现 → 复活 | 通过 |
| T-REC-06 | E | passorder 卡住 → D5，完成前宽限期不计时 | 通过 |
| T-REC-07 | E | Agent 进程重启 + 在途单隐藏 12s → D7 → 认领，未进入 UNKNOWN | 通过 |
| T-REC-08 | E | `lose_after_passorder`：<30s 或 <3 次未命中绝不 UNKNOWN；满足后 UNKNOWN；EOD → EXPIRED | 通过 |
| T-REC-09 | E | UNKNOWN 后迟到回调 → 复活 | 通过 |
| T-REC-10 | E | 断链期间回调丢失（已成交）→ 对账生成 trade + order_update 并分配 seq | 事件流无缺口 |
| T-REC-11 | E | 对账屏障：重传事件先于查询响应被应用 | 通过 |
| T-REC-12 | E | DEFERRED 撤单在认领后自动发送 | 通过 |
| T-REC-13 | C | 对账中新单 `E_ACCOUNT_NOT_READY`，完成后 READY | 通过 |
| T-REC-14 | E | 柜台人工委托记为外部单 | 通过 |
| T-REC-15 | E | 对账查询失败退避重试，3 次告警 | 通过 |
| T-REC-16 | P | 万单账户周期对账：只有变化项进入 UoW；每批停顿 <5ms；不阻塞下单 | 通过 |
| T-REC-17 | E | 对账 await 期间收到 `order_error` → 悬空裁决跳过（终态守卫） | 通过 |
| T-REC-18 | E | GRACE 跨 Agent 重启（`instance_gen` 比较）与跨 Gateway 重启（持久化进入点）均能按时转 UNKNOWN | 通过 |
| T-REC-19 | E | T4 时 Agent 离线 → 不终结、告警；下一次成功全量对账终结往日订单 | 通过 |
| T-REC-20 | C | T3 跟进使用 `only_tags` | 通过 |

### 17.7 风控、行情、服务接口、配置、端到端、性能

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-RSK-01..11 | U/C | §8.2 每条规则正反例；瞬时类不落库、决策类落库 + ack | 通过 |
| T-RSK-12 | C | 敞口/日内买入已满时 `BUY_TO_RETURN` 与各类卖出仍被放行；挂单中的 `BUY_TO_RETURN` 不增加敞口 | 通过 |
| T-RSK-13 | U | `short_mv` 回退链（STOCK=0、CREDIT 字段缺失回退） | 通过 |
| T-RSK-14 | C | Kill Switch 三级；暂停中撤单允许；`cancel_open` | 通过 |
| T-RSK-15 | C | 重启恢复累加器与暂停；UNKNOWN 计入敞口 | 通过 |
| T-QTE-01 | C | LVC 更新、age/stale、fallback 即查 | 通过 |
| T-QTE-02 | E | 两调用方同订 → Agent 只订一次；linger 后才退 | 通过 |
| T-QTE-03 | E | 行情源故障切换、stale、重放订阅 | 通过 |
| T-QTE-04 | C | `LEVEL_2` 在订阅/退订/快照/流 → `E_UNSUPPORTED_QUOTE_LEVEL`，Agent 调用 0 次 | 通过 |
| T-QTE-05 | E | `whole_market` 静态模式；运行期无订阅模式切换 | 通过 |
| T-QTE-06 | E | Agent 闪断重连后差量对齐：僵尸订阅被退订、缺失订阅被补订 | 通过 |
| T-QTE-07 | C | 退订清除 Agent 调度器与流队列中的 LO 残留 | 通过 |
| T-QTE-08 | U | 行布局 `f=1` 解码；未知 `f` 丢弃告警 | 通过 |
| T-SVC-01 | E | `GatewayService.start/stop` 生命周期与资源释放 | 通过 |
| T-SVC-02 | C | `CallerContext` 授权（`allowed_accounts/allowed_owners/can_trade`） | 通过 |
| T-SVC-03 | C | `GatewayError` 码与 §4.7 一致 | 通过 |
| T-SVC-04 | C | 变更类操作写 `audit_log` | 通过 |
| T-SVC-05 | C | 主入口信号处理优雅停止（Linux SIGTERM / Windows SIGBREAK） | 通过 |
| T-CFG-01 | U | 示例配置通过；未知键（`shared_token/admin/strategies`）拒绝 | 通过 |
| T-CFG-02 | U | 解析后展开环境变量：含 `#:"*!` 的口令原样生效；缺失变量报错不泄露值 | 通过 |
| T-CFG-03 | U | §11.3 交叉校验各条 | 通过 |
| T-E2E-01 | E | STOCK 全生命周期：限价买 → ack → SUBMITTED → ACCEPTED → 部成 → 全成；持仓更新 | 通过 |
| T-E2E-02 | E | CREDIT 8 类业务（含分精度直接还款、现券还券）：Mock 收到 opType/orderType/volume 正确、负债变化正确 | 通过 |
| T-E2E-03 | E | 矩阵：Agent 传输 {tcp, npipe} × 编码 {json, msgpack} × 驱动 {blocking, manual, timer} | 待验证（目标：全绿；完整 12 组合矩阵待 Windows/真机验收） |
| T-E2E-04 | E | 2 Agent × 3 账户（含跨券商同号）路由隔离 | 通过 |
| T-E2E-05 | E | 市价类型按交易所映射到 prType | 通过 |
| T-E2E-06 | E | Agent 运行于真实 Python 3.6（docker）对接宿主 Gateway | 通过 |
| T-E2E-07 | E | 10 分钟混沌：随机断链、半开、Agent 崩溃、Gateway 重启 | 每 cid ≤1 次 passorder；终态与 Mock 真相一致；事件流无缺口 |
| T-E2E-08 | E | 同一 `agent.json` 双进程 → 第二个稳定被拒，无翻动、无额外全量对账 | 通过 |
| T-PERF-01 | P | 服务调用 → passorder 被调用延迟（resident） | 待验证（目标：达 §16；历史记录为已移除的 direct 基线） |
| T-PERF-02 | P | 下单吞吐 | ≥2000/s |
| T-PERF-03 | P | Agent 链路 HOL（TCP 与 npipe） | HI p99 <5ms |
| T-PERF-04 | P | Py3.6 Agent：M 回调耗时、JSON 编码吞吐 | 回调 ≤50µs |
| T-PERF-05 | P | 万单账户对账增量短路 | 每批 <5ms |

### 17.7.1 Phase 2B 真机协议与沙箱对齐测试矩阵（`T-P2B-01..30`）

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-P2B-01 | U | 宿主 `cancel(sysid, acc, type, C)` / `can_cancel_order(sysid, acc, type)` 实参顺序（Issue #4 E3/E4 真机实测更正：原记录的 `(acc, type, sysid, C)` 为错序，三参均为 `str` 不触发 `TypeError` 且 `cancel()` 对不存在的 sysid 仍返回 True；现由 `tests/agent/test_agent_core.py::TestRealBackendCancelArgOrder` 覆盖） | 通过 |
| T-P2B-02 | U | C 4 参 / CTX 5 参位置订阅、无效 seq 拒绝、部分失败回报 `failed`、全推更换 codes 与释放 | 通过 |
| T-P2B-03 | U | 订阅释放、跨线程入孤儿账本、跨 `C` 丢弃、boot 2ms / stop 20ms 预算与 `on_tick_main` 渐进回收 | 通过 |
| T-P2B-04 | U | 两融负债优先走 `get_unclosed_compacts(acc, "CREDIT")` G 层 2 参单一形态且不调用 `"COMPACT"`（签名漂移抛 `E_QMT_EXCEPTION` 不静默回退；非序列返回值归一为 `[]`），`mock_backend` 与 `real_on_mock_host` 负债一致（Mock 保留夹具显式 `m_dRealCompactFare`）；无专用接口时回退 `"COMPACT"` 3 参查询（V-02，绝不先试 `(…, C)`）并每运行时一次 WARNING + `CREDIT_DEBTS_DEGRADED`；`m_dRealCompactFare`/`m_strCompactID`/`m_nRetendDate` 双拼写取清洗后首个可用值（`DBL_MAX`/NaN 不遮蔽、0 为有效值）、展期状态不入 `compact_status`；已了结过滤（余额或息费 >0 保留、量额全缺保留）；字段漂移日志/告警只列行类型名与属性名（在类上判定、零实例 getter 求值、损坏属性仍列名、方法剔除，取前 8 行首个有属性名的样本）；合约为空而资金报负债 >0 时一次 `empty_with_debt`（不含资金号与金额）；STOCK 不调宿主、`get_credit_debts` 单参契约 | 通过 |
| T-P2B-05 | U | pybind 对象无 `__dict__` 时 `_raw_dict`、`PybindEnum`、`PoisonAttr`、NaN 归空、`timetag` 回退 | 通过 |
| T-P2B-06 | U | 经 sink 真实钩子的回测 fail-closed 拦截与回调过滤，不影响同名实盘运行时 | 通过 |
| T-P2B-07 | U | `passorder` 期间 `strategyRemark` 同步与恢复、未注入时不新建、MockContextInfo 只读 | 通过 |
| T-P2B-08 | U | `ApiResolver` 别名/层优先序、X 层默认关闭、枚举垃圾键过滤、未登记 canonical 抛 `ValueError` | 通过 |
| T-P2B-09 | U | 日志目录不可写降级 `memory` 模式、含异常栈三重脱敏、运行期 rollover 降级、`sys.logs` 分页 | 通过 |
| T-P2B-10 | U | ETF `with_nav` 300s 缓存、板块、单参复权、交易日历、债券形态缓存与转债守卫、异步下载不阻塞下单与状态机 | 通过 |
| T-P2B-11 | U | `ratio_bp`/`float_to_e8`/`conv_value_e4`、200 只 ETF 仅 1 次 `get_etf_iopv` RPC 零 N+1、`dr_e8: int\|None`、Gateway 二次守卫 | 通过 |
| T-P2B-12 | C | `get_full_tick` 五档回退与 caps 降级、订阅预填 LVC、降级源 `whole_quote_release` 门控 | 通过 |
| T-P2B-13 | C | 撤单返回 `cancellable=False` 触发 `Reconciler._probe_order_at_broker` 收敛终态（零 `sys.dispatch_status`）、`cancel_precheck="off"` 反例、HTTP 403/503/501 映射 | 通过 |
| T-P2B-14 | E | `test_e2e_full` 关键用例按 `{mock_backend, real_on_mock_host}` 双模式参数化全通 | 通过 |
| T-P2B-15 | E | 沙箱子进程（S1 受限 `__builtins__` / S2 补丁 file I/O）加载单文件包完成下单成交、`log_mode=="memory"`、`SANDBOX_FILEIO_DISABLED`、零 token 泄漏 | 通过 |
| T-P2B-16 | U | 单文件包可复现、Py3.6 AST 合法、无 `sys.path`、无函数体内 `qmt_agent` 导入、子进程 Finder 去重 | 通过 |
| T-P2B-17 | C | Workbench 23 项探针契约（17 selftest + 6 手动固定夹具）与前端 vitest | 通过 |
| T-P2B-18 | U | resident 泵杂务：M 线程 `pump_console` 打印 stdout、下载 `step_main` 在泵内步进、孤儿退订渐进回收（历史 `_needs_main_timer()` 随 bridge/direct 移除，T-23） | 通过 |
| T-P2B-19 | U/C | `_invoke` 空解析 3108 / 签名全不匹配 3103 / 缓存命中零重试 / 语义 TypeError 上抛 / accept 回退；Workbench 3108→SKIP vs 3103→FAIL | 通过 |
| T-P2B-20 | U | `trade_callback_mode="hybrid"` 钩子+缓存双路 LRU 去重、>200 条 backlog 跨 tick 排空无丢失 | 通过 |
| T-P2B-21 | U | `DBL_MAX`/`-DBL_MAX`/缩放哨兵 → `null`、整数不转 float、超大整数不抛溢出；Gateway `FloatVolume/FloatVolumn` 双拼写与 INT64 守卫 | 通过 |
| T-P2B-22 | U | 债券哨兵（`-1.0`/`''`/`0`/`-1`）字段级 `E_QMT_DATA_NOT_READY`、全未就绪整体 `E_QMT_DATA_NOT_READY`、形态不缓存；Gateway 缺面值按 100 估值 | 通过 |
| T-P2B-23 | C | TCP 注册后短时断开 4 次 → `AGENT_LINK_CHURN` 单条、冷却期合并 `AGENT_OFFLINE`、`npipe` 不计 | 通过 |
| T-P2B-24 | C | Workbench：bench `query_positions/query_trades/get_market_data`；K 线探针区间参数校验与区间过滤；前端告警中心纯函数 vitest | 通过 |
| T-P2B-25 | C | Workbench bench `l1_subscribe_300`：板块/数量校验、行情源一致性与 `get_full_tick` 能力前置守卫（422/503/501）、成分股规范化截取、建链/推送/退订指标（QMT 拒绝订阅不计入持有数）、真实 QuoteHub 下建链仅 1 次 `get_full_tick`、退订期间重复取消/中止/关停必等退订落盘后才发 `end` 并释放互斥、中止与源切换后独占订阅立即释放且共享订阅不受影响、无源时延迟回收如实上报；`QuoteHub.release_now`、1→0 才 `drop`、push-only sink、待退订队列不入期望集合且重同步只退不补、退订失败退避重试（含在途重订阅不误退）、跨 500 分片在途重订不误退、降级清理与恢复重同步串行化、`get_market_data` 回退 50 分片、唯一源 `DEGRADED` 恢复后重同步；前端 vitest（含错误条） | 通过 |
| T-P2B-26 | U | 两融合约 #21 新字段：真机 `CStkUnclosedCompacts` 样本 `m_dYearRate/m_dRepaidBalance/m_dRepaidFare/m_dBusinessFare/m_eCompactRenewalStatus/m_nDeferTimes` 规范化；展期状态 50..53 不入 `compact_status` 且不被 `filter_open_compacts` 剔除；`±DBL_MAX`/NaN → null、`0.0` 为有效值；`defer_times`/`renewal_status` 越界（`INT_MAX`/`-1`/上界+1）→ null；旧 `COMPACT` 行新键全 null | 通过 |
| T-P2B-27 | U | 信用资金 `m_dFinCompactInterest/m_dSloCompactInterest` → `fin_interest/slo_interest`（`0.0` 保留、`DBL_MAX` → null）；`m_dFinFee` 缺失 → `fin_fee` null（不别名利息）；资金表取清洗后首个可用值（`m_dInstrumentValue`/`m_dBalance`=`DBL_MAX` 不遮蔽 `m_dStockValue`/`m_dAsset`；首拼写可用仍优先）；输出键集只增不减 | 通过 |
| T-P2B-28 | U | 恒等式对账：仅融资合约、仅过滤后保留行、三项齐全才校验（None 不按 0 计）；1 分偏差不报、2 分报，金额/息费分别计数；融券/未知类型跳过；`identity_mismatch` 与 `rate_out_of_range` 各每运行时一次 `CREDIT_DEBTS_DEGRADED`，日志/告警不含资金号、合约号、标的、金额与利率值；已了结行恒等式不成立亦不告警 | 通过 |
| T-P2B-29 | C | Gateway 领域映射：`rate_bp` ROUND_HALF_UP（`0.0329→329`、`0.04555→456`、`0.06995→700`、`0→0`、`1.0→10000`；负值/`>1`/NaN/Inf/`DBL_MAX` → null）；`repaid_amount_e4/repaid_interest_e4/total_interest_e4` 定点；`renewal_status`/`defer_times` 区间守卫；`fin_interest_e4/slo_interest_e4`；旧 Agent 行与未知键兼容且新键不上线 | 通过 |
| T-P2B-30 | C | Workbench：`query_debts` 新增已还金额/合约息费/已还息费/年利率/展期次数/展期状态列（定宽）、融资合约对账偏差 >0.015 元告警色与偏差说明、统计条条件追加「年利率」（单值/区间）与「对账异常」；`query_account` 分组「利息费用与快照时间」、合约利息常显、旧息费字段存在才显示（vitest） | 通过 |

### 17.8 需求追溯（RB → 设计 → 验收）

| RB 条目 | 设计章节 | 验收 |
|---|---|---|
| §1.0 Phase 1 范围、`doc/design.md` 交付 | §0.1、§2、§10、§13、§19；本文 | T-STA-04、T-SVC-*、文档评审 |
| §1.1 移除 miniQMT/xtquant | §2、§5 | T-STA-01 |
| §1.2 传输层 SPI / 协议层 / 执行调度层、无慢定时器 | §3、§4、§5.3 | T-STA-02、T-TRN-*、T-AGT-05/11/12、T-PERF-01 |
| §1.3 multiplexed / split、双优先级调度 | §3.9（Phase 1 用于 Agent 链路）、§13.3.2（策略链路） | T-SCH-*、T-TRN-05；〔P2+〕T2-CH-* |
| §1.4 STOCK + CREDIT、opType 映射 | §6 | T-MAP-*、T-E2E-02 |
| §1.5 部署与口令鉴权 | §4.4、§6.3、§15 | T-AUT-*、T-ACC-* |
| §1.6 函数白名单 | §5.6、§5.7 | T-AGT-01/02/24 |
| §1.7 风控、断线、Level-1 / Level-2 预留、分层命名 | §8、§9、§0.2、§13.3.4 | T-RSK-*、T-QTE-04、T-STA-05；〔P2+〕T2-DSC-* |
| §2.1 下单幂等 | §7.4、§5.5 | T-DB-06、T-AGT-08、T-E2E-07 |
| §2.2 先落库再转发、PRAGMA、重启恢复 | §7.1、§7.4、§7.10 | T-DB-01/03/04、T-REC-02 |
| §2.3 账户 seq 与无损补发 | §7.6、§7.7、§13.3.1 | T-SEQ-*；〔P2+〕T2-HUB-* |
| §2.4 broker_tag 认领、重连对账、防误判窗口 | §6.6、§6.7、§7.9 | T-TAG-*、T-REC-* |
| §2.5 单 loop、Rust 零侵入替换契约 | §1.3、§4.1、§6.2、§11、§12 | T-STA-03、T-CON-*、T-FIX-* |

---

## 18. 待实测确认清单（VERIFY）与风险

Stage 2 交付 `tools/qmt_probe/probe_strategy.py`（Py3.6，粘贴进大 QMT 运行）：打印各回调线程 id、`dir()` 对象属性、注入函数清单、remark 回显、`m_nAccountType` 取值；可选"冒烟模式"（需人工确认开关）下一笔远离市价的限价单并撤单。Stage-2 真机实测结论见 §18.2（历史：下表中引用 `bridge`/`direct` 的旧预案项对应移除前的背景记录，`bridge`/`direct` 已在 T-23 中移除）。

| ID | 待确认 | 方法 | 不成立时的预案 |
|---|---|---|---|
| VERIFY-1 | 回调、行情回调、定时回调同一线程串行 | 探针记录线程 id | 钩子已线程安全（只入队），无需改动；线程一致不代表 G 层交易上下文可用，见 VERIFY-25 |
| VERIFY-2 | QMT API 注入在策略全局命名空间 | `ApiResolver`（G 层含 builtins 回退） | 已显式传递，兼容 builtins |
| VERIFY-3 | passorder 无同步委托号；userOrderId 回显到委托/成交/查询的 `m_strRemark` | 冒烟 | 不回显 → `REMARK_NOT_ECHOED`；悬空单走人工核查 |
| VERIFY-4 | `quickTrade=2` 在非 handlebar 上下文立即下单 | 冒烟 | 只用 bridge 且在 handlebar 中执行 |
| VERIFY-5 | 非 M 线程调用 passorder/cancel/查询的安全性 | direct 冒烟 + 压测 | 保持 `bridge` |
| VERIFY-6 | 回调间宿主释放 GIL | `gil_lag` | bridge + 行情泵 |
| VERIFY-7 | 重启策略后旧线程存活 | 探针 | 进程注册表已覆盖 |
| VERIFY-8 | `run_time` 最小周期 | 探针 | `bridge_timer_period` 可配 |
| VERIFY-9 | 委托/成交对象属性名、方向码、字符串编码 | `dir()` 导出 | 更新候选表 |
| VERIFY-10 | 普通/信用资金字段、`get_trade_detail_data(acc,"CREDIT","ACCOUNT")`、维持担保比例单位 | 探针 | 更新候选表与 `maintenance_ratio_scale`；`CCreditAccountDetail` 110 字段与 `_ACCOUNT_NUM_ATTRS` 全部候选逐项比对（V-21c，#21） |
| VERIFY-11 | 两融负债合约 API 名称与字段 | 探针 | 已定（§18.2，#11）：`get_unclosed_compacts(acc,"CREDIT")`；无该接口回退 `credit_compact_kind`；#21 已核 `m_dYearRate`/`m_dRepaidBalance`/`m_dRepaidFare`/`m_dBusinessFare` 与展期字段；融券字段待真机样本 |
| VERIFY-12 | msgpack 的 cp36-win_amd64 wheel 版本 | PyPI 核对 + 探针 | 锁定版本；不可用时用 JSON |
| VERIFY-13 | `subscribe_quote` 签名、`result_type`、回调线程、退订方式 | 探针 | 调整 methods 实现 |
| VERIFY-14 | `get_instrumentdetail` 键与停牌字段语义 | 探针 | 更新映射 |
| VERIFY-15 | `orderError_callback` 的 orderArgs 属性 | 冒烟（故意非法单） | 无 remark 时仅告警 |
| VERIFY-16 | 多次 `set_account` 接收多账户回调 | 探针 | 每账户一个 Agent 策略（不同 `agent_id`，注册表已支持并存） |
| VERIFY-17 | direct 模式使用 `init` 保存的 ContextInfo 是否有效 | 冒烟 | 保持 bridge |
| VERIFY-18 | 现券还券/直接还款参数语义（orderType、金额位置与精度） | 券商仿真环境 | `direct_repay_encoding` 三选一 |
| VERIFY-19 | 市价单保护价传递方式 | 券商文档/仿真 | 配置化 |
| VERIFY-20 | QMT 启动自动运行策略 | 终端设置 | 运维手册手动启动 |
| VERIFY-21 | 各券商 remark 字节上限 | 冒烟 | `remark_max_len ≥ 11` 校验 + 截断检测 |
| VERIFY-22 | `m_nOrderStatus` 码集合是否有额外值 | 长期观测 | 未知码告警已覆盖 |
| VERIFY-23 | 回调对象是否携带 `m_nAccountType`（取值 2/3） | 探针 | 同 Agent 内资金号保持唯一类型 |
| VERIFY-24 | tick 字典 `volume` 单位（股/手） | 探针对照柜台 | 行布局升级或单位换算配置 |
| VERIFY-25 | G 层交易族在 `schedule_run`/`run_time` 回调中的上下文可用性（回调实参 vs boot C、名称 vs 类型、外层 vs 内层、扫描深度） | `tools/qmt_probe/probe_trade_session.py`（Gate A，实盘只读） | 帧局部仍失败 → 该终端 timer 交易不受支持，用 `resident_driver="blocking"` |
| VERIFY-COOP | ◐ 盘外完成（#25）；盘中、直接重跑、P0-11b、P0-12b 待补 | 先粘贴 `tools/qmt_probe/probe_coop_peer.py` 到 Tab B，再在 Tab A 运行 `tools/qmt_probe/probe_coop_timer.py`；盘中与盘外各跑一次，保留 SUMMARY/STOP/PREV。A 停止后重跑 5 次、直接重跑 5 次，每次等待 PREV；另用 `PEER_BLOCK_INIT_S=20` 复测启动阻塞（先启动 B，在其阻塞窗口内启动 A）。将两边日志及 `probe_strategy.py` 的 V-15..V-17 回贴 Issue #25 | Phase 1B 参数见 §18.3；P2 按 PB-1..PB-3 准入 |

可选交易回报核验：只在模拟账户开启主探针的 `ENABLE_ORDER_SMOKE`，设置远离市价的限价并确认撤单结果；B 分别绑定相同账户和不同账户各跑一次。

### 18.1 Phase 2B 真机只读核验清单（`V-01..V-14`，`probe_strategy.py` `PROBE_P2B` 段）

| ID | 待确认内容 | 未通过时的回退开关 |
|---|---|---|
| V-01 | C 与 `C.context` 上 `subscribe_quote` 的实际参数个数；回调 `datas` 的键是否带市场后缀 | `_invoke` 自动适配形态；裸代码键映射 |
| V-02 | `get_trade_detail_data` 第 4 参是否接受 `C`；`"COMPACT"` 返回类型与 `dir()`；`EXTCompactStatus` 取值；get_unclosed_compacts 存在性、行数与 CStkUnclosedCompacts 属性（#11） | 回退 3 参形态；"COMPACT" 非合法数据类型，负债改走 get_unclosed_compacts，credit_compact_kind 仅作无该接口宿主的回退 |
| V-03 | `EBrokerPriceType` 全部成员 | 市价单 `pr_type` 维持现状，只发告警 |
| V-04 | `get_bond_*` 的参数形态；coupon/paymentdate 首参语义 | `_bond2_idx` 形态缓存；本期不接入异形首参函数 |
| V-05 | 回调缓存与顶层钩子是否重复投递 | 保持 `trade_callback_mode="hooks"` |
| V-06 | 沙箱 fileIO 屏蔽机制；`exec/compile/importlib` 是否可用；策略编辑器单文件体积上限 | 改用包模式（zip + `sys.path`） |
| V-07 | G 层 `download_history_data` 跨线程调用是否安全及耗时 | `download_thread="main"`（阻塞 M 线程） |
| V-08 | `get_trading_dates` 的日期格式与锚点代码 | 改走 X 层（需 `x_layer_enabled`） |
| V-09 | `maxCashRatio` 单位；`nav` 更新时点；`get_etf_info` 单次耗时（决定 NAV 缓存 TTL） | §5.3.3 换算规则；Agent 端 NAV 缓存 300s |
| V-10 | `do_back_test` 在模拟、实盘、回测三种状态下的类型与取值 | fail-closed |
| V-11 | `get_full_tick` 的完整键集（含 `pvolume/stockStatus/time/volume`） | `timetag` 兜底；`volume` 缺失置 null |
| V-12 | X 层外部行情扩展 IPC 在沙箱内的稳定性 | 保持 `x_layer_enabled=False` |
| V-13 | `get_cb_info` 的 `stockCode` 格式（裸 6 位 / 带后缀 / `SH600000`）；未转股期与 VIP 受限时 `bondConvPrice` 取值 | `_cb_underlying` 三种形态全覆盖；`LOCKED_OR_EMPTY` |
| V-14 | `can_cancel_order` 对已终态单、已报待撤单的返回值；`run_time` 重复注册是否叠加 | 撤单探测最多 2 次；以 `sys.info.main_timer` 观测 |

| 风险 | 影响 | 缓解 |
|---|---|---|
| 跨线程调用 QMT API 不安全（历史：bridge/direct 已移除，T-23） | 崩溃/卡死 | 唯一执行模型为单线程 `resident` 泵（零自建线程，T-STA-14 守卫） |
| 柜台不回显投资备注 | 悬空单无法自动认领 | 检测告警 + UNKNOWN 人工流程；合同编号仍可关联在线回报 |
| GIL 饥饿（历史：bridge/direct 已移除，T-23） | 报单延迟 | resident 单线程泵在 M/init 线程就地执行；心跳上报泵拍抖动/timer 饥饿补偿 |
| 同一 `agent.json` 被部署两份 | 互踢与柜台查询风暴 | 存活探测 + `E_DUPLICATE_AGENT_INSTANCE` + 翻动熔断 |
| SQLite 磁盘故障 | 无法落库 | SAFE_MODE（拒新单、保撤单） |
| Agent 链路慢读取 | 内存膨胀 | HI 上限断开 + 重传/对账恢复；LO 合并 |

### 18.2 Stage-2 真机实测结论（2026-12-02/03/04）

环境：华泰大 QMT 模拟盘（账户 666639732389，simulation mode），内嵌 CPython 3.6.8（MSC v.1900 64 bit）；工具 `probe_strategy.py`（V-01..V-14）、`probe_resident_init.py`（Step-0，300s）、单文件 Agent（`bundle_sha=31ceb95dd4ad`）+ 网关 + Workbench。来源 #4 #5 #6 #7 #8 #9 #11；#11 负债核验在华泰 QMT 实盘终端 2.1.31.3（CPython 3.6.8，2026-12-04）完成；#21 信用资金与合约字段核验在华泰大 QMT 实盘（CPython 3.6.8，2026-12-08）完成。

| 项 | 结论 | 实测证据 | 落地 |
|---|---|---|---|
| VERIFY-1 | ✅ 关闭（线程一致）；交易上下文另见 VERIFY-25（#30） | init/handlebar/run_time/subscribe_quote_cb/subscribe_whole_quote_cb 同一 thread_id；阻塞 init 返回后 `run_time` 与 `handlebar` 在 init 线程 3788 补发 | 钩子只入队，不变 |
| VERIFY-2 | ✅ | 13 个候选 API `missing=[]`，注入于策略全局命名空间 | — |
| VERIFY-5 | ❌ 证伪 | M 线程忙时子线程泵饿死，RPC 全 `E_TIMEOUT`（`query_positions` 5s 超时，`sys.ping` 4.4s） | 默认 `dispatch_mode="resident"`（§5.3a） |
| VERIFY-6 | ❌ 证伪 | 旧线程模型 `gil_lag_p99_ms=3308` | 同上 |
| VERIFY-7 | ◐ 部分 | 先停后贴：停止→网关收到优雅 EOF→重跑 `lease_gen=2`（`instance_gen=2/link_epoch=2`）接管，无 `E_DUPLICATE_AGENT_INSTANCE`、无翻动熔断；"不停直接重跑"与 `stop()` 线程/`same_context_object`（探针 (e)）未测 | 代数租约 |
| VERIFY-8 | ◐ | 阻塞 init 300s 内 `run_time`（1nSecond）0 次派发；返回后同线程仅补发 1 次（不积压）；P0-12：在 schedule_run 拍内注册的 run_time（5ms/500ms/1s）为 0 次 | timer 默认降级用 handlebar；PB-4 复核 init 内注册 |
| VERIFY-10 | ◐ 部分 | 普通账户 `query_account` 可用（见下方网关链路 RPC 行）；2026-12-08 华泰实盘（#21）：信用 `get_trade_detail_data(acc,"CREDIT","ACCOUNT")` 返回 `CCreditAccountDetail`（110 字段），**无** `m_dFinFee/m_dSloFee`（官方仅「查柜台」`CCreditDetail` 有），`m_dFinCompactInterest=1161.19` 有值，多处未实现 double 为 `DBL_MAX`；维持担保比例单位未单独核验 | 资金表取清洗后首个可用值（§5.8）；新增 `fin_interest/slo_interest`，`fin_fee/slo_fee` 保留原口径（§12.5）；`maintenance_ratio_scale` 维持配置化；110 字段逐项比对待 V-21c |
| VERIFY-13 / V-01 | ✅ 形态 · ⏳ 回调 | `ContextInfo.subscribe_quote` 仅接受 4 参（5 参 `TypeError: incompatible function arguments`），模块全局 `C` 支持 5 参；`subscribe_quote(600000.SH)→269`、`(000001.SZ)→272`；阻塞 init 期间回调是否派发待盘中 (d) | `_invoke` 形态自适应 + 缓存；`get_full_tick` 保底 |
| VERIFY-14 | ◐ | `get_instrumentdetail` 未设置 double（`SettlementPrice/LongMarginRatio/ShortMarginRatio`）= `DBL_MAX`；`FloatVolumn`（官方错拼）与 `FloatVolume` 并存；p50/p99 0.02/0.02ms | §5.8 哨兵规则；§12.6 双拼写 |
| VERIFY-19 | ⏳ 未测 | 市价单保护价传递方式需盘中/券商仿真下市价单验证（V-03 只核验了枚举成员） | 维持配置化（`market_requires_protect_price`） |
| V-02 | ✅ | `get_trade_detail_data(acc,atype,dtype,C)`→`TypeError`；3 参成功（ACCOUNT/DEAL/ORDER/POSITION p99 ≤0.08ms） | 3 参优先（§5.7） |
| VERIFY-11 / V-02（#11） | ✅ 融资 · ⏳ 融券 | 实盘 2.1.31.3：`get_trade_detail_data(…,"COMPACT")` 返回空列表（"COMPACT" 非合法 `strDatatype`，不抛异常）；`get_unclosed_compacts(acc,"CREDIT")`（G 层 2 参，`CStkUnclosedCompacts`）返回全部未了结融资合约，`m_dRealCompactBalance` 汇总与资金接口融资负债相差 <1%，`m_dRealCompactFare`（未还息费）有值，`m_nRealCompactVol ≤ m_nBusinessVol` 全部成立；官方结构无 `m_eCompactStatus`；融券负债无真机样本。2026-12-08 华泰大 QMT 实盘（#21）：`CStkUnclosedCompacts` 23 成员，44 条融资合约 `m_dYearRate=0.0329` 全部有值，`m_dRepaidBalance`/`m_dRepaidFare` 有值，`m_dBusinessFare = m_dRepaidFare + m_dRealCompactFare`（如 31.64 = 14.59 + 17.05）成立，含 `m_eCompactRenewalStatus`/`m_nDeferTimes`；另证 `get_trade_detail_data(acc,"CREDIT","UNCLOSED_COMPACTS")` 亦返回 `CStkUnclosedCompacts` | 负债专用接口（§5.7）；双拼写取首个可用值（§12.5）；`CREDIT_DEBTS_DEGRADED`；#21 新增已还/息费/年利率/展期字段与融资合约恒等式对账（`identity_mismatch`/`rate_out_of_range`） |
| V-03 | ✅（名不可信） | `'76'.value=92`、`'92'.value=76`；`j=106,w=119,x=120,y=121,z=122` | §6.4.4 |
| V-04 | ◐ 模拟盘未就绪 | `get_bond_facevalue('113050','SH')`/`('113050.SH','SH')→-1.0`；`get_bond_market→''` | 字段级/整体 `E_QMT_DATA_NOT_READY`；转股价值缺面值按 100 |
| V-05 / #5 | ◐ | 三个 `get_*_callback_cache` 均 `fn(list, C)`，各 578 次 0 错误；`set_auto_trade_callback(C, True)` 接受（返回 None）；破坏式 vs 累积式未投票（无委托） | 待开盘模拟单冒烟 |
| V-06 | ✅ | `compile/exec/importlib` 可用，`open` 在 builtins；单文件 AST(Py3.6) 合法 | 沙箱 S1/S2 前提成立 |
| V-08 | ◐ 模拟盘 | `get_trading_dates`（C 与 CTX）→ `[]`；根因：init 返回前数据未就绪（P0-9），blocking 驱动下恒为空 | `E_QMT_DATA_NOT_READY` + 下载补救提示（既有）；timer 可在 init 返回后查询 |
| V-09 | ✅ | `get_etf_iopv(510300.SH)=4.1515`；nav/maxCashRatio 正常；模拟盘 `preTradingDay=0` | `_yyyymmdd(0)→None` |
| V-10 | ✅ | `do_back_test` 为 bool，非回测 `False` | fail-closed 不变 |
| V-11 | ✅ | C/CTX `get_full_tick` 均返回完整 18 字段；`get_full_tick(2)` p50/p99 0.01/0.03ms | `volume` 单位（VERIFY-24）待盘中 |
| V-12 | ✅ | 无 `X_MODULE` 注入 | 保持 `x_layer_enabled=False` |
| V-14 | ✅ | `can_cancel_order`、`run_time` 可用 | — |
| 泵拍抖动 (a) | ✅ | 阻塞 init 303.9s/1444 拍：p50 10.05 / p95 15.26 / **p99 16.63** / max 22.45 ms；网关心跳 `gil_lag_p99_ms=14.44` | resident 可行 |
| 阻塞 init 容忍 (b) | ✅ | 无 BaseException/异常，`reason=duration_elapsed` | — |
| 宿主调用基线 (g) | ✅ | `get_market_data(1d,20)` p50/p99 0.85/1.50ms；`get_instrument_detail` 0.02/0.02；其余 ≤0.08ms | 泵预算充裕 |
| 本地缓存深度（510300.SH，未下载） | 记录 | 1d 500 根触 count 上限（≥2024-11-13，≈2 年）；1m 500 根触上限（≈2 交易日）；5m 仅 87 根（≈1.8 交易日，缓存硬顶） | 深历史走 `download_history_data → download_status → get_market_data`；K 线探针区间参数（#9）用于精确标定 |
| 网关链路 RPC（TCP loopback） | ✅ | `sys.ping` p50 618µs；`query_account` 0.88ms；`query_positions` 2.5ms（17 只）；`query_orders` 1.4ms；`get_market_data` 1m/5m/1d 2.5–3.8ms；下载步进 38ms `SUCCEEDED 1/1` | — |
| npipe 链路（#9） | ✅ | `sys.ping` p50 384µs / p99 871µs；`query_account` p50 527µs；泵拍抖动 15.12ms（与 TCP 同量级） | 价值在部署层（零 Winsock） |
| 部署指纹（#7） | ✅ | boot `bundle_sha=31ceb95dd4ad` 与单文件第 4 行 `# sha256:` 前 12 位一致 | §15.3 |

**未闭环（盘中/后续）**：(d) 阻塞 init 期间 `subscribe_quote` 回调派发与 `quote_cb_thread`；(e) 中途手动 `stop()` 线程/`same_context_object`/BaseException 注入、不停直接重跑；(f) 回调缓存破坏式 vs 累积式（`ENABLE_ORDER_SMOKE=True` 远价限价 + 撤单）与 `ordererror` 结构采样；下单/撤单写路径端到端耗时（目标 <10ms）与回报到达延迟；行情上行（subscribe_quote/LVC，`whole_quote` 风暴下抖动 p99）；msgpack 编码；深历史"下载→可读"闭环；VERIFY-3/4/10（信用账户资金与维保比例单位）/11（融券合约真机样本）/15/19（市价单保护价）/21/24；TCP 执法与重连相关性（以 `AGENT_LINK_CHURN` 现场确认）；#21 真机复核：V-21a（`query_debts` 44 行均有 `rate_bp`/已还/合约息费且无「对账异常」、Agent 无 `identity_mismatch`）、V-21b（`fin_interest_e4` 与 Σ融资合约息费 / Σ未还息费比对，定稿「累计 vs 未还」口径与 UI 文案；`market_value_e4/total_asset_e4` 非空）、V-21c（`CCreditAccountDetail` 110 字段与资金候选表逐项比对，重点 `m_dTotalDebt`/`m_dSloDebt`/`m_dSurplusSloSellBalance`/`m_dFinCompactFare`）、V-21d（有融券合约后复核恒等式，成立则放开 FIN-only 门控）。#21 拆出的后续：`_clean_int` 全局 int64 守卫与 `normalize_order_error` 体积分支；Gateway `core/quotes.py` 裸 `int()` 与 `protocol/codec.py` 未拦 `|x| ≥ 1e300`；`m_dPerAssurescaleValue=9999.0`（无负债「无穷」维保比例）语义标注；legacy 回退默认 `credit_compact_kind` 改 `"UNCLOSED_COMPACTS"` 评估；`m_dFinCompactFare/m_dSloCompactFare`（合约费用）是否接入（待 V-21c）；`UNKNOWN_DEBT_KIND` 逐行告警限频。

### 18.3 VERIFY-COOP 实机基线（Issue #25，2026-12-11 盘外）

来源：[Issue #25](https://github.com/trades-platform/qmt-gateway/issues/25)，华泰大 QMT 仿真盘，CPython 3.6.8 x64，22:06–22:50，`tick_activity=0`。init、after_init、定时器、handlebar 和 stop 均在线程 21124。

| 探针 | 实测 | 结论 | Phase 1B 落地 |
|---|---|---|---|
| P0-1 / V-15 | C/CTX 有 `schedule_run`，G 无；6 种回调 × 时间形态各触发 3 次，返回 int；回调参数为 `__PyContext`；+1s 的 datetime 首拍约 1006–1010ms | CTX 是原始 6 参签名；字符串时间截断到秒 | 固定 C 层，首选 datetime/timedelta 形态；保存 boot 的 C |
| P0-2 | 请求 1/5/10ms 的 p99 为 15.74/15.75/15.78ms；20ms 档 p99 31.13ms | 拍周期量化下限约 15.6ms | 请求 10ms，软预算 5ms，拍周期由间隔样本估计 |
| P0-3 | 5ms 定时器内耗时 30ms，p99 45.77/60.46ms；补拍窗口近正常速率、nested=0、concurrent=0 | 错过的触发会合并 | 不主动补拍；保留非阻塞进程门 |
| P0-4 | 宿主调用无重入；`get_market_data_ex(1m,500)` 33.16ms，ACCOUNT 1.34ms；盘外无同步行情首包 | 单次宿主调用可越过预算 | 软预算、overrun、`DISPATCH_SLOW`；保留订阅首包栅栏 |
| P0-5 | id/name/self/alias 均能取消；取消不存在目标为 False；同名可对应两个 id；C 不能取消 peer 策略的定时器 | id/name 作用域是策略，name 非唯一 | 正常路径只按 int id 取消 |
| P0-6 / P-06 | 7 次停止后重跑，前代定时器与故意留下的 zombie 均清除；没测不停直接重跑 | 停策略由宿主兜底，直接接管仍需实测 | 旧 C/新 C best-effort 取消，旧回调租约栅栏和 zombie 指标 |
| P0-7 | 邻居每秒阻塞 100ms 时本方 p99 115.53ms；启动突发约 213ms；邻居 init 阻塞 20s，本方等待后才进入 init；本方首次阻塞 init 3.5s 令 peer 停顿 3.735s | M 线程串行；被饿时 Agent 尚未运行，和自身长拍不同 | idle p99 250/125ms 滞回；饥饿补偿；默认部署仍由用户选 timer |
| P0-8 / V-15 | 三层均无 `register_callback`；`set_auto_trade_callback` 仅 G 层，cache 为 bool/0/0，盘外无委托 | 共享破坏式 cache 未证实 | timer 缺省 hooks + pull-diff，`register_callback_arg=null`；PB-1 复核 |
| P0-9 / V-08 | `get_trading_dates` init 返回 0 条，after_init/首拍/handlebar 返回 7 条；mdex、inst 在 init 可用 | 部分数据在 init 返回之后才就绪 | timer 的 seed 放到 after_init 或首拍，早于建连 |
| P0-10 | 盘外无 tick，未得到盘中回调延迟与首包样本 | 交易回报时序需盘中确认 | 保持 hooks + pull-diff 保底，见 PB-1 |
| P0-11 | TCP 成功 10035→10056；拒连及黑洞第二次均为 10022、`SO_ERROR=0`；拒连两次 select 都未就绪；TCP 调用最大 767.7µs，npipe NOT_FOUND/BUSY/成功约 720/16/27µs | 旧探针提前终止；零超时 select 可用；npipe 适合同机 | 单次 `connect_ex`，只在就绪时读 `SO_ERROR`；P0-11b 用同一判定 |
| P0-12 | 在 schedule_run 拍内注册 5ms/500ms/1s，返回 None、均触发 0 次 | 该注册时机不足以支持降级 | 默认 handlebar；保留显式 run_time，PB-4 测 init 内注册 |
| P0-13 / V-17 | 启动约 6050 次 handlebar，耗时 98–135ms，只有最后一拍为 `is_last_bar=True`，单次 p99 6.5–9.8µs | 历史 bar 必须过滤 | 严格布尔检查，再以半拍间隔去抖 |
| P0-14 / V-16 | 同线程 after_init 早于首个定时器和 handlebar；通常距 init 6.5–7.9ms | 可在 init 返回后 seed | 优先 after_init，保留首拍兜底 |
| P0-15 | 定时器回调异常后仍触发 64 次 | 宿主继续派发并打印 traceback | 自行记录异常与崩溃窗；timer 退避不 sleep |
| P0-16 | stop 在 init 线程，参数为同一 C；31 次取消均 False，50–104µs，只读查询仍可用 | 宿主通常已清理策略定时器 | stop False 走正常路径，继续退订和 finalize |
| #30 / VERIFY-25 | 实盘 init/handlebar ✅、变参 schedule_run/run_time ❌（`request_id`）；#25 P0-4（仿真）timer 拍内帧局部 `C` ✅；CFQUANT_LITE timer 回调 `context = args[0]` ✅ | 线程一致 ≠ 上下文可用；帧局部假说待 Gate A | F11 帧局部绑定；PB-6 |

**权威 DECISION**：取 Issue #25 首条评论 22:10:32 的 gen1 完整 SUMMARY（`DECISION driver=timer … cancel_by=id name_scope=per_strategy connect=sliced …`）。gen2–gen8 的 `driver=blocking` 来自专测启动阻塞、停止与重跑的部分运行，不能覆盖 gen1 的定时器结论。最终参数见下表，建连项以修正后的证据为准。

**P0-11 判读**：Winsock 连接挂起时再次调用 connect，可返回 WSAEINVAL（10022），不足以证明失败。拒连在 15ms 时既不可写也无异常，黑洞在相同时间给出同一返回码，且两者 `SO_ERROR=0`；只有继续观察 writefds/exceptfds 才能区分成功、拒绝与仍在等待。因此 gen1 的 `connect=sliced`、`select_ok=no` 和 `tcp_enforced=suspect` 是旧探针伪影。P0-11b 在拒连上等待最多 3s（期望 exceptfds/10061），黑洞最多 1s；通过应得到 `DECISION connect=select`。已知该 QMT 的 IP 检查已由运维处理；其他发行版若缺少 `select.pyd`，建议同机走 `npipe://`。

| 1B 参数 | 定稿 |
|---|---|
| `resident_driver` / `resident_blocking` | 默认 blocking；旧 false 对应 manual；timer 必须显式开启。P3 只考虑两个键都缺省的情况 |
| `timer_interval_ms` / `timer_first_delay_ms` | 10 / 50；实际间隔约 15.6ms；首拍用 datetime |
| `tick_budget_ms` / `tick_heavy_min_ms` | 5 / 3；软预算，单个重调用不抢占 |
| `global_mthread_cap_ms` | 50ms/100ms 共享窗口；单实例满载约 32%，双实例满载会让步 |
| `contention_gap_ms` | 250；idle_gap p99，≥64 样本、boot 后 2s；低于 125ms 连续 10s 退出 |
| 饥饿 / overrun | idle_gap ≥1000ms 告警（10s 限频），≥250ms 可补偿；tick_ms >4×budget 只计 overrun |
| `timer_fallback` / `timer_fallback_period` / `allow_blocking_fallback` | handlebar / 1nSecond（仅显式 run_time）/ false |
| `handlebar_assist` | true；严格 `is_last_bar() is True`、半拍间隔，缺 API 时须先见过定时拍 |
| `trade_callback_mode` / `trade_pull_mode` / `register_callback_arg` | timer 下 hooks（待 PB-1）/ resident 下 auto / null |
| `connect_mode` / `connect_timeout_s` | timer 强制 nonblocking；blocking/manual 的 auto 仍阻塞；`min(1.0, io_timeout_s)` |
| 每拍收发 / `download_main_interval_s` | RX 和 TX 各 256 KiB；连续服务下 32 MiB 约 2s；下载间隔 0.5s |

| 待补 | 项目与通过标准 | 阻塞 |
|---|---|---|
| ⏳ PB-1 | 盘中 P0-2/P0-10/P0-13/whole；同、异账户各跑 `ENABLE_ORDER_SMOKE`，核验 cache scope/cross_steal、回报延迟、旧订阅是否自动释放 | P2 |
| ⏳ PB-2 | 不停直接重跑 ×5；看存活前代 timer 的跨 C 取消结果、PREV 和 `pred_zombie_ticks` | P2 |
| ⏳ PB-3 | P0-11b，拒连从就绪事件得到 10061，黑洞到期；复核 `connect=select` | P2、blocking 驱动 auto 是否切换 |
| ⏳ PB-4 | P0-12b，在 init 内注册 `run_time(…, "1nSecond", …)`，核验周期触发及 bridge 安全网 | 无 |
| ⏳ PB-5 | 测量 `subscribe_whole_quote` 单次宿主耗时与 gen1 826ms 停顿来源；慢调用由 `DISPATCH_SLOW` 观测 | 无 |
| ⏳ PB-6 | **合入前（实盘只读，#30）**：在受影响终端、同一账户、同一主图盘中/盘外各跑一次 `tools/qmt_probe/probe_trade_session.py`；要求 `sched` 的 `none` 基线为 FAIL（`sig`）或 `global_ok`、`AGENT_EXPECT=ok`、ACCOUNT/ORDER/DEAL/POSITION（及 CREDIT 合约）全 OK 并回贴 SUMMARY 原文。随后以单文件包 `resident_driver="timer"` 运行 ≥10 分钟，同时满足：`sys.info.driver.call_ctx.misses == 0` 且 `callback + boot > 0`；`trade_pull.errors` 不随 `pulls` 增长且 `host_calls` 持续增长；注册对账通过、`query_positions` 返回持仓且 `query_orders`/`query_trades`/`query_account` 均 OK；断线重连后对账通过；未出现 `TIMER_TRADE_CONTEXT_UNAVAILABLE`。结论处理：`AGENT_EXPECT=blocking_only` 时代码照常合入，文档将该终端标为仅支持 blocking（不声明 timer 交易）；`AGENT_EXPECT=rerun` 时重跑探针，期间不写能力声明 | 合入 #30 timer 交易能力声明 |
| ⏳ PB-7 | **仿真写路径（#30）**：timer 驱动下远离市价挂一笔限价单并撤单（`passorder`/`cancel` 仍显式传 boot C）；回报经 hook 或 pull 送达且撤单被接受；仅显式声明 `hybrid`/`cache_poll` 的构建验证 cache 排水。实盘环境不做任何写操作 | timer 写路径确认 |


---

## 19. Phase 1 实施里程碑

| 里程碑 | 内容 | 退出标准 |
|---|---|---|
| M0 | 本文经复审 `APPROVED` 后发布为 `doc/design.md` | 文档入库；6 张 Mermaid 图渲染通过 |
| M1 | `domain`（枚举、money、accounts、mapping、symbols、broker_tag、fingerprint、state_machine）、`storage`（DDL、UoW 双钩子、repos）、`transport/framing+sched` | T-MAP、T-FIX、T-TAG-01/05、T-OSM、T-FRM、T-SCH、T-DB-01/02 绿 |
| M2 | 传输层 TCP + ZMQ（含连接上限；ZMQ 已于 2026-12 移除）、协议层（信封、编解码、握手、重复实例探测、RPC、心跳、aseq） | T-TRN、T-PRO、T-AUT 绿 |
| M3 | `qmt_agent` 全部（连接代际、调度器、RetxBuffer、投递日志、分派器、方法、规范化、注册表）+ Py3.6 校验 | T-AGT 全绿；vermin 通过；python:3.6 容器通过 |
| M4 | AgentManager（四元组路由、就绪状态机）、OMS、EventBus、Reconciler（增量短路、宽限期、EOD） | T-ACC、T-SEQ、T-REC、T-DB-03/04/06/07、T-E2E-01/02 绿 |
| M5 | RiskEngine、QuoteHub、`GatewayService`、配置加载与主入口 | T-RSK、T-QTE、T-SVC、T-CFG、T-E2E-03/04/05/08 绿 |
| M6 | 契约黄金向量、混沌测试、性能基准、部署脚本（systemd/NSSM）、`tools/package_agent.py` | T-CON、T-STA、T-E2E-06/07、T-PERF 达标 |
| M7 | `tools/qmt_probe` 在目标券商大 QMT 实测，关闭 VERIFY 项并定型默认配置（历史：后续 T-23 已收敛为 resident-only） | VERIFY 清单逐项结论入库 |
