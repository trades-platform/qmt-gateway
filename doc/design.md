# QMT 多券商多账户交易网关 — 设计文档（doc/design.md）

> **版本**：v1.0（架构评审定稿版）
> 标记 **【VERIFY-n】** 的条目是对迅投大 QMT 内置 Python 行为的设计假设，须在 Stage 2 用目标券商终端实测（§18），代码中必须做成可配置项或容错分支。
> 标记 **〔P2+〕** 的内容属于后续阶段（Phase 2+）架构设计预留（策略接入层与 FastAPI 管理面）：本期只做设计，**不建任何代码文件、不引入任何 Web 依赖**。

---

## 0. 文档导读

### 0.1 交付范围：Phase 1 实现 vs Phase 2+ 预留（RB §1.0）

| 能力 | Phase 1（本期编码） | Phase 2C 北向（§20） | Phase 2+（仅设计预留，§13） |
|---|:-:|:-:|:-:|
| 传输层 SPI + `TcpTransport`（Gateway 服务端 / Agent 同步客户端） | ✔ | | |
| `NpipeTransport`（Windows 同机命名管道，§3.10） | ✔ | | |
| 北向传输：`unix://`（`UnixServerTransport`）、`npipe://`、回环 `tcp://`/`ws://`、`tls://`、`wss://`、同机受信代理（§3.11–§3.14、§20.2–§20.6） | | ✔ | |
| 北向准入：`local`/`remote` 准入实例、准入票据、统一预鉴权截止、每轮入站工作预算（§3.6、§20.7） | | ✔ | |
| 行情 `ZmqXPubQuotePublisher`、策略侧 `split` 双通道 | | ✘（不做，线上保留 `channel_mode`） | ✔ |
| 北向 `zmq+tcp` | | ✘（否决，§20.2） | |
| 协议层：`register` 鉴权、心跳、RPC、Agent 事件（`order_update/trade/order_error/quote`） | ✔ | | |
| 北向协议层：质询-应答 HMAC 握手、会话与补发、策略心跳（§20.8–§20.9） | | ✔ | |
| 执行调度层 `qmt_agent/`（Py3.6 零依赖） | ✔ | | |
| 领域与核心层：AgentManager（账户四元组路由）、OMS、RiskEngine、EventBus、Reconciler、QuoteHub(Level-1 LVC)、SQLite WAL | ✔ | | |
| 管理与接入层：`GatewayService` Python async 服务接口（下单、撤单、行情订阅/快照/流、合约、K 线、账户事件查询与流、风控开关、对账） | ✔ | | |
| FastAPI / uvicorn 管理与调试 HTTP 接口、管理页 | | | ✔ |
| `NorthboundHub`（原 `StrategyHub`）、策略断线撤单、北向运行时与入口装配（§20.8–§20.10） | | ✔ | |
| `GatewayClient` SDK：连接校验与通道绑定、重连退避、至少一次投递与游标存储、类型化 RPC 与 `not_sent`/`unknown` 语义（§20.11） | | ✔ | |
| 正式设计文档 `doc/design.md`（本文） | ✔ | | |

图例：✔ 已实现；✘ 明确不做。北向（策略侧）不复用 §13 的草案，以 §20 为准。

> **后续专题设计（R7.4，尚未编码，待按 B1–B12 分批实施）**。本文仍描述**现行实现（schema v2）**；策略配置改为数据库存储后受影响的章节已在 §11、§12、§20.10、§21.3 标注：
> - 策略独立进程运行、Gateway 内置托管（SPM）与 Web 统管日志：[doc/strategy-runtime.md](strategy-runtime.md)
> - 单账户多策略共享分账（`STOCK` 单事务）与统一实施路线图（B1–B12）：[doc/shared-account-allocation.md](shared-account-allocation.md)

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
| INV-1 | 领域与核心层、协议层、北向层（`qmt_gateway.northbound`）与 SDK（`qmt_gateway.sdk`）不得 import `zmq`/`socket`/具体传输类，只依赖传输层 SPI；北向 Hub 与 SDK 只经带 scheme 白名单（`NB_SCHEMES`）的 `registry.create_server/create_client(..., allowed_schemes=)` 构造传输；〔P2+〕XPUB 亦仅限传输层 | import-linter 契约（§2.2）+ 白名单先于动态导入（§20.1） |
| INV-2 | Gateway 单进程单 asyncio 事件循环；领域状态只在 loop 线程变更；领域处理函数为同步 `def`，UoW 内禁止 `await` | 同步 `UnitOfWork` |
| INV-3 | 先落库（`SUBMITTING`）再发 Agent；先提交再扇出；`after_commit_state` 先于 `after_commit_io` | UoW 双钩子（§7.1） |
| INV-4 | 每个 `account_id` 的 `seq` 严格 +1、无空洞、提交后可见；扇出顺序 == seq 顺序 | 单线程分配 + 回滚恢复 |
| INV-5 | HI 帧永不静默丢弃；慢消费者超过硬上限即断开（由重传/对账/补发恢复） | `DualPriorityScheduler` + 写缓冲水位 |
| INV-6 | 同一 `(strategy_id, client_order_id)` 最多一次 `passorder` | UNIQUE + 会话纪元栅栏 + 投递日志 + 从不自动重发 |
| INV-7 | 对账认领只用 `broker_tag` 全等或 `(account_id, trading_day, exchange, broker_order_id)`，并按业务类别做一致性校验；禁止启发式自动认领 | §6.6–6.7、§7.8 |
| INV-8 | 网关推断的状态永远可被柜台事实覆盖；柜台事实之间按 `ObsKey` 裁决；非单调转移必须观测更新 | §7.3 |
| INV-9 | Agent 只执行 `@rpc_method` 白名单；无 `eval/exec/getattr(外部字符串)` | 注册表 + AST 检查 |
| INV-10 | `qmt_agent/` 仅依赖 Python 3.6 标准库即可运行；msgpack 为可选插件 | vermin + python:3.6 容器 |
| INV-11 | 未鉴权连接不得触达业务处理器；预鉴权连接数受限；北向预鉴权（TLS 握手、WS 升级、`hello`）共享自 accept 起的唯一截止时间，北向 `local`/`remote` 准入实例相互隔离且与 Agent 链路准入实例互不影响 | 握手状态门 + 连接上限 + 准入票据 + `tick()` 统一截止（§3.6、§20.7） |
| INV-12 | 金额/价格/敞口在核心与 SQLite 中一律 int64 `_e4`；float 只出现在 Agent 边界一跳 | §6.2 |
| INV-13 | 线协议、配置与 SQLite 语言中立（JSON 数据模型子集、显式单位后缀、`payload_json TEXT`），Gateway 可被 Rust 零侵入替换 | §12 + 黄金向量测试 |
| INV-14 | OMS/RiskEngine/QuoteHub/EventBus 只接收 `CallerContext` 与纯数据命令 | §7.4 |
| INV-15 | 每个主体（Agent、北向策略、同机代理口令 `proxy.secret`、Web 令牌 `QGW_WEB_TOKEN`）独立口令且两两不同；无共享口令 | 配置校验 |
| INV-16 | 跨主机北向流量必须加密（`tls`/`wss`，或同机边缘终止 TLS 后经回环 `ws` 上游）；明文 `tcp`/`ws` 监听只允许回环字面量且无放宽开关；口令永不上线（只传输 HMAC 证明） | 配置期明文暴露守卫（§20.2）+ 质询-应答握手（§20.8） |
| INV-17 | 策略只以自身 `strategy_id` 为 owner 交易；运维方法（`pause/resume/reconcile/...`）不经北向暴露 | 每会话 `CallerContext(allowed_owners={sid})` + 北向静态方法目录（§20.9） |
| INV-18 | 同一 `db_uuid` 内每个账户的 `seq` 跨裁剪与重启严格单调（不复用已发布序号） | 裁剪保留水位行 + `meta ev_low:*`/`seq_head:*` 纪元守卫 + 数据库生命周期锁（§7.7、§20.9） |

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
  subgraph P2["策略进程（Phase 2C 北向）"]
    S1["本机策略 A<br/>GatewayClient SDK"]
    S2["跨机策略 B<br/>GatewayClient SDK"]
  end
  OPS["运维人员 / 浏览器<br/>（Phase 2+）"]
  TEST["集成测试 / 同进程嵌入脚本<br/>（Phase 1）"]
  subgraph HOST["Linux 主机（或单机 Windows）"]
    subgraph GW["qmt-gateway：单进程、单 asyncio 事件循环"]
      SVC["GatewayService<br/>Python async 服务接口（Phase 1）"]
      ADM["FastAPI 管理控制面<br/>Phase 2+ 预留"]
      SH["NorthboundHub<br/>northbound（Phase 2C）<br/>会话 / 鉴权 / RPC / 补发 / 行情扇出"]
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
  S1 -->|"unix:// | npipe:// | tcp://127.0.0.1<br/>local 准入池"| SH
  S2 -->|"tls:// | wss://（或同机代理 ws://）<br/>remote 准入池"| SH
  SH -->|"只经门面 + 会话级 CallerContext"| SVC
```

* 图中两家券商使用了相同的柜台资金号 `8880001`：通过逻辑账户 `htsc_stock_01` 与 `gj_stock_01` 隔离（§6.3）。
* 一个大 QMT 终端运行一个 Agent（一个 `agent_id`），可承载该终端已登录的多个资金账号（普通 + 信用）。
* 纯单机部署：Windows 下 Gateway 通过系统自带任务计划程序（`schtasks /SC ONLOGON /IT`）或「启动」文件夹（`shell:startup`）快捷方式随交互式桌面登录常驻运行，Agent 连 `tcp://127.0.0.1:7101` 或同机 `npipe://./pipe/qgw`（§15.2）。
* 北向（Phase 2C，§20）：策略进程以 `qmt_gateway.sdk.GatewayClient` 接入 `NorthboundHub`；本机走 `unix://`/`npipe://`/回环 `tcp://`，跨机走 `tls://`/`wss://`（或同机反向代理后的回环 `ws://`），口令永不上线（HMAC 挑战应答）。北向与 Agent 链路使用独立的准入实例，Hub 只经 `GatewayService` 门面访问核心；省略 `northbound` 配置时没有任何北向监听。

### 1.2 五层解耦架构（图 2）

```mermaid
flowchart LR
  subgraph GWS["中心 Gateway（Python 3.11+；可被 Rust 零侵入替换）"]
    direction TB
    G5["管理与接入层<br/>GatewayService Python async 门面（Phase 1）<br/>北向 NorthboundHub（Phase 2C）· Web Workbench（Phase 2A）"]
    G4["领域与核心层<br/>OMS · RiskEngine · EventBus · QuoteHub<br/>Reconciler · AgentManager · SQLite WAL"]
    G2["协议层<br/>信封 · 编解码协商 · register 鉴权<br/>RPC 关联 · 心跳 · aseq 去重 · 北向握手转录 nb_auth"]
    G1["传输层<br/>Transport SPI · tcp · npipe<br/>北向 tls · unix · ws · wss · 受信代理<br/>双优先级发送调度"]
    G5 --> G4 --> G2 --> G1
  end
  subgraph SDKS["策略进程内 qmt_gateway.sdk（Phase 2C）"]
    direction TB
    K3["GatewayClient<br/>重连 · 游标持久化 · 缺口检测 · 处理器"]
    K2["协议层<br/>nb_auth 握手 · 信封 · nb_wire DTO"]
    K1["传输层<br/>tcp · unix · npipe · tls · wss 客户端"]
    K3 --> K2 --> K1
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
  K1 <-->|"北向帧（同一信封；WS 子集或长度前缀）"| G1
```

| 层 | Gateway 侧模块 | Agent 侧模块 | 职责 |
|---|---|---|---|
| 传输层 | `qmt_gateway.transport` | `qmt_agent.transport_*`、`sched` | 连接生命周期、成帧、收发、背压、双优先级调度 |
| 协议层 | `qmt_gateway.protocol` | `qmt_agent.codec`、`link`、`retx` | 信封、编解码、握手鉴权、RPC 关联、心跳、aseq 可靠事件 |
| 执行调度层 | —（不在 Gateway） | `qmt_agent.dispatcher`、`pump`、`driver`、`methods`、`journal`、`normalize` | 白名单调度、resident 单线程泵、异常隔离、对象规范化 |
| 领域与核心层 | `qmt_gateway.domain`、`core`、`storage` | — | 账户路由、状态机、seq、对账、风控、LVC、持久化 |
| 管理与接入层 | `qmt_gateway.service`、`northbound`（Phase 2C）、`web`（Phase 2A）（〔P2+〕`admin`） | — | Python async 服务门面；北向策略接入（会话、鉴权、RPC、事件补发、行情扇出、断线策略，只经门面访问核心）；Workbench |

北向客户端 SDK `qmt_gateway.sdk` 运行在策略进程内，只依赖 `protocol`、`domain`、`transport`（import-linter `sdk-client-boundary`），Gateway 运行时任何模块都不导入它（`gateway-runtime-no-sdk`）；北向线上 DTO 在 `domain/nb_wire.py`、握手转录与 HMAC 在 `protocol/nb_auth.py`（§20.1）。

### 1.3 Gateway 并发模型

* 单 `asyncio` loop（Linux 可选 uvloop）。SQLite 写连接在 loop 线程同步调用（WAL + NORMAL 单次提交约 20–150µs）。
* 只读大查询（历史订单/成交/事件分页导出 >10k 行）经 `asyncio.to_thread` 在只读连接执行，不触碰领域内存对象。
* 日志：`QueueHandler` → 后台 `QueueListener` 落盘。
* 定时：单个 `Ticker` 协程（100ms）负责 RPC 超时扫描、心跳判活、宽限期跟进、日切；令牌桶惰性补充无需定时器。

---

## 2. 仓库目录与模块划分（Phase 1）

### 2.1 目录树（只含 Phase 1 文件）

Phase 2C 北向新增或承担北向职责的文件以〔2C〕标注（§20），〔2A〕为 Web Workbench。

```
qmt-gateway/
├── pyproject.toml / uv.lock / README.md
├── doc/
│   └── design.md                  # 本文（APPROVED 后发布）
├── config/
│   ├── gateway.example.yaml       # §11（含 northbound/strategies 示例：只启用回环 tcp，其余以注释给出）
│   └── agent.example.json         # §5.12
├── src/qmt_gateway/
│   ├── __init__.py / __main__.py  # `python -m qmt_gateway -c gateway.yaml`
│   ├── py.typed                   # PEP 561 顶层类型标记（全量 wheel 与独立 SDK wheel 共用）
│   ├── app.py                     # GatewayApp 组合根：装配、启动/停止顺序、信号
│   ├── config.py                  # YAML 安全解析 → AST 环境变量展开 → msgspec 严格转换 → 交叉校验
│   ├── clock.py                   # Clock 接口（可注入假时钟）、now_us()、trading_day()
│   ├── constants.py               # 协议常量（与 qmt_agent/constants.py 一致性测试）
│   ├── redaction.py               # 〔2C〕终态文本日志脱敏过滤器（Agent/策略/代理口令与派生密钥，D22、§14）
│   ├── transport/
│   │   ├── spi.py                 # Endpoint, Prio, PeerSession, ServerTransport, ServerHandler, ClientTransport
│   │   ├── framing.py             # encode_frame / FrameDecoder（uint32_be 长度前缀）
│   │   ├── sched.py               # DualPriorityScheduler（drop_lo、lo_max_keys、单一唤醒事件）
│   │   ├── tcp.py                 # TcpServerTransport / TcpClientTransport（客户端供测试）
│   │   ├── npipe.py               # NpipeReactor / NpipeServerTransport / NpipeClientTransport（§3.10，平台无关）
│   │   ├── npipe_backend.py       # PipeServerBackend 协议、PipeError、Win32 错误码（平台无关）
│   │   ├── npipe_win.py           # WinIocpBackend（_overlapped + 私有 ctypes WinDLL；仅 win32 守卫块内）
│   │   ├── limits.py              # 连接总数 / 预鉴权 / 单 IP 上限与封禁表；〔2C〕准入票据、admission_open、IPv6 /64 分桶
│   │   ├── tls.py                 # 〔2C〕TlsContextHolder / ProxyCertHolder 暂存快照热加载、吊销集合、客户端上下文（§20.4）
│   │   ├── ws.py                  # 〔2C〕RFC 6455 子集：升级解析、帧状态机、WsServer/ClientTransport（§20.5）
│   │   ├── unix.py                # 〔2C〕UnixServer/ClientTransport：锚定安全绑定、无覆盖发布、对端凭据（§20.3，仅 POSIX）
│   │   ├── proxy.py               # 〔2C〕受信代理纯函数：CIDR、XFF 最右不受信、代理口令比较（§20.6）
│   │   ├── sockopts.py / backoff.py / registry.py   # registry：〔2C〕tls/unix/ws/wss 与 allowed_schemes 白名单
│   ├── protocol/
│   │   ├── envelope.py / codec.py / errors.py / rpc.py / handshake.py
│   │   ├── dto.py                 # §12 全部线上 DTO（msgspec.Struct，map 编码）
│   │   └── nb_auth.py             # 〔2C〕北向握手转录、密钥派生与 HMAC 证明（§20.8，与 nb_wire 互不导入）
│   ├── domain/                    # 纯逻辑，零 I/O
│   │   ├── enums.py               # AccountType, OrderBiz, RiskClass, Side, PriceType, OrderState, CancelState, QuoteLevel
│   │   ├── money.py               # _e4 定点转换、tick 校验、均价
│   │   ├── accounts.py            # AccountRef 四元组与双向映射
│   │   ├── mapping.py             # passorder 映射与合法性矩阵
│   │   ├── symbols.py             # 代码、品种类别、申报单位、价格合理性
│   │   ├── broker_tag.py          # 生成/解析/校验
│   │   ├── fingerprint.py         # req_fingerprint v1
│   │   ├── models.py              # Order, Trade, Position, StockAsset, CreditAsset, CreditDebt
│   │   ├── nb_wire.py             # 〔2C〕北向线上 DTO：challenge/hello/hello_ack、RPC 参数与结果、bye 组合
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
│   ├── northbound/                # 〔2C〕北向接入层（只经 GatewayService 门面访问核心，§20）
│   │   ├── hub.py                 # NorthboundHub：ServerHandler、会话表、握手与重复会话移交、心跳、tick()、stop()
│   │   ├── session.py             # NbSession 状态机、终态种类、NbSessionStatus
│   │   ├── handshake.py           # challenge、hello 解析与证明校验、授权、hello_ack / auth_fail
│   │   ├── rpc.py                 # 静态方法表 NB_METHODS 与 NbRpcDispatcher（限额、授权、南向闸门、结果大小）
│   │   ├── errors.py              # 错误出口：固定文本与 data 白名单
│   │   ├── limits.py              # 每会话令牌桶与在途额度、light/heavy 南向闸门
│   │   ├── events.py              # 事件帧缓存、每会话事件汇、纪元表与补发泵、hb 边界
│   │   ├── fanout.py              # 行情扇出与订阅生命周期、账户状态投影
│   │   ├── policy.py              # 断线与启动宽限撤单（DisconnectPolicy）
│   │   ├── tlsops.py              # TLS 热加载与证书吊销处置（reload_tls / close_sessions / clear_revoked）
│   │   ├── metrics.py             # D22 指标目录与标签编码
│   │   └── runtime.py             # start_northbound / NorthboundHandle：原子启动、停止栅栏、停止顺序、ticker、SIGHUP
│   ├── sdk/                       # 〔2C〕策略侧 GatewayClient（只依赖 protocol/domain/transport，§20.11）
│   ├── web/                       # 〔2A〕Web Workbench；__main__.py = `qmt-gateway-web`（可选 [web] 依赖）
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
│   ├── helpers/                   # 〔2C〕nb_client.py（北向测试客户端）、nb_harness.py（FakeClock Hub 装置）、pki.py（运行期测试 PKI）
│   └── fixtures/wire_golden/      # 语言中立黄金向量（§12.8）
├── typings/_overlapped.pyi        # typeshed 缺失的 _overlapped 最小 stub（mypy --platform win32）
├── tools/
│   ├── package_agent.py / gen_token.py   # gen_token：Agent / 策略 / 代理口令
│   ├── package_sdk.py             # 〔2C〕独立 qmt-gateway-sdk 纯 Python wheel 构建与校验器（仅标准库，确定性构建）
│   ├── sdk_consumer_smoke.py      # 〔2C〕无源码签出隔离环境 SDK 消费端冒烟脚本（python -I）
│   ├── sdk_typing_probe.py        # 〔2C〕独立 SDK wheel 的 mypy --strict PEP 561 类型探针
│   ├── rotate_seq_epoch.py        # 〔2C〕事件纪元轮换（备份恢复、降级后再升级，§15.5）
│   ├── qmt_probe/probe_strategy.py  # Py3.6 探针：关闭 VERIFY 项
│   ├── qmt_probe/probe_resident_init.py  # 常驻 init 探针，含 (h) npipe_selftest
│   ├── qmt_probe/probe_coop_timer.py  # Phase 0 主探针：协作定时器与非阻塞 I/O
│   └── qmt_probe/probe_coop_peer.py  # Phase 0 伴随探针：同进程策略隔离与共存
└── deploy/
    └── linux/qmt-gateway.service
```

〔P2+〕不在本期目录中的模块：`admin/`（FastAPI 管理面）。早期草案中的 `core/strategy_hub.py`、`core/policies.py`（策略断线撤单）、`transport/uds.py`、`transport/zmq_pubsub.py` 与仓库根 `sdk/` 不会出现（`T-STA-04` 断言其不存在）：北向层在 `src/qmt_gateway/northbound/`（断线策略为 `northbound/policy.py`），客户端 SDK 在 `src/qmt_gateway/sdk/`，UDS 在 `transport/unix.py`（§20.1）。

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
  "websockets>=13",                     # 仅 dev：北向 WebSocket 互通基准（T-NB-WS-39），运行时禁止导入
  "cryptography>=42",                   # 仅 dev：测试 PKI 动态生成（tests/helpers/pki.py），运行时禁止导入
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
```

**import-linter 契约全文**（与仓库 `pyproject.toml` 的 `[tool.importlinter]` 段逐字一致；北向变更在 `layers` 中插入 `qmt_gateway.northbound`，新增 `northbound-through-service-facade`、`sdk-client-boundary`、`gateway-runtime-no-sdk`，并把 `qmt_gateway.northbound`、`qmt_gateway.sdk` 追加进 `no-zmq-above-transport` 与 `core-runtime-no-web-deps` 的 `source_modules`；`websockets`、`cryptography` 只在 dev 组，被 `core-runtime-no-web-deps`、`sdk-client-boundary` 与 `T-NB-STA-02` 禁止导入）：

```toml
[tool.importlinter]
root_packages = ["qmt_gateway"]
include_external_packages = true

[[tool.importlinter.contracts]]
name = "layers"
type = "layers"
layers = [
  "qmt_gateway.web",
  "qmt_gateway.northbound",
  "qmt_gateway.service",
  "qmt_gateway.core",
  "qmt_gateway.storage",
  "qmt_gateway.protocol | qmt_gateway.domain",
  "qmt_gateway.transport",
]

[[tool.importlinter.contracts]]
name = "no-zmq-above-transport"
type = "forbidden"
source_modules = [
  "qmt_gateway.core",
  "qmt_gateway.domain",
  "qmt_gateway.storage",
  "qmt_gateway.protocol",
  "qmt_gateway.service",
  "qmt_gateway.web",
  "qmt_gateway.northbound",
  "qmt_gateway.sdk",
]
forbidden_modules = ["zmq"]

[[tool.importlinter.contracts]]
name = "core-runtime-no-web-deps"
type = "forbidden"
source_modules = [
  "qmt_gateway.app",
  "qmt_gateway.config",
  "qmt_gateway.service",
  "qmt_gateway.core",
  "qmt_gateway.domain",
  "qmt_gateway.storage",
  "qmt_gateway.protocol",
  "qmt_gateway.transport",
  "qmt_gateway.clock",
  "qmt_gateway.constants",
  "qmt_gateway.errors",
  "qmt_gateway.__main__",
  "qmt_gateway.northbound",
  "qmt_gateway.sdk",
]
forbidden_modules = ["fastapi", "starlette", "uvicorn", "pydantic", "websockets", "cryptography"]

[[tool.importlinter.contracts]]
name = "web-through-service-facade"
type = "forbidden"
allow_indirect_imports = "True"
source_modules = ["qmt_gateway.web"]
forbidden_modules = [
  "qmt_gateway.app",
  "qmt_gateway.storage",
  "qmt_gateway.transport",
  "qmt_gateway.protocol",
  "qmt_gateway.core.agent_manager",
  "qmt_gateway.core.account_cache",
  "qmt_gateway.core.reconciler",
  "qmt_gateway.core.refdata",
  "qmt_gateway.core.risk",
  "pydantic",
]

[[tool.importlinter.contracts]]
name = "northbound-through-service-facade"
type = "forbidden"
allow_indirect_imports = "True"
source_modules = ["qmt_gateway.northbound"]
forbidden_modules = [
  "qmt_gateway.app",
  "qmt_gateway.storage",
  "qmt_gateway.core.agent_manager",
  "qmt_gateway.core.account_cache",
  "qmt_gateway.core.reconciler",
  "qmt_gateway.core.refdata",
  "qmt_gateway.core.risk",
  "qmt_gateway.sdk",
]

[[tool.importlinter.contracts]]
name = "sdk-client-boundary"
type = "forbidden"
source_modules = ["qmt_gateway.sdk"]
forbidden_modules = [
  "qmt_gateway.app",
  "qmt_gateway.config",
  "qmt_gateway.service",
  "qmt_gateway.core",
  "qmt_gateway.storage",
  "qmt_gateway.northbound",
  "qmt_gateway.web",
  "qmt_gateway.__main__",
  "fastapi",
  "starlette",
  "uvicorn",
  "pydantic",
  "zmq",
  "websockets",
  "cryptography",
]

[[tool.importlinter.contracts]]
name = "gateway-runtime-no-sdk"
type = "forbidden"
source_modules = [
  "qmt_gateway.app",
  "qmt_gateway.config",
  "qmt_gateway.service",
  "qmt_gateway.core",
  "qmt_gateway.domain",
  "qmt_gateway.storage",
  "qmt_gateway.protocol",
  "qmt_gateway.transport",
  "qmt_gateway.northbound",
  "qmt_gateway.web",
  "qmt_gateway.__main__",
]
forbidden_modules = ["qmt_gateway.sdk"]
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
| `tcp://0.0.0.0:7101` | `TcpServerTransport` / Agent `SyncTcpTransport` | P1 | 原生 TCP + 4B 帧，零依赖；北向 `tcp://` 只允许回环字面量（`local` 池，§20.2） |
| `npipe://./pipe/qgw` | `NpipeServerTransport` / Agent `SyncNamedPipeTransport` | P1 | Windows 同机命名管道，零依赖；不经 Winsock/Hook；仅本机 `.`（§3.10）；北向复用（`local` 池） |
| `unix:///run/qgw/nb.sock` | `UnixServerTransport` / `UnixClientTransport` | 2C | 北向 Linux/POSIX 同机最低延迟；安全绑定与对端凭据（§3.13、§20.3）；win32 导出占位类，`start()/connect()` 抛 `ConfigError`（Windows 用 `npipe://`） |
| `tls://10.8.0.5:7443` | `TcpServerTransport`（经 `_TlsAcceptGate`）/ `TcpClientTransport` | 2C | 北向长度前缀流 + TLS1.3（可 mTLS），ALPN `qgw-nb/1`（§3.11、§20.4）；`remote` 池 |
| `ws://127.0.0.1:7280/qgw` | `WsServerTransport` / `WsClientTransport` | 2C | 北向 RFC 6455 最小子集（子协议 `qgw.nb.v1`，§3.12、§20.5）；只允许回环；无 `proxy` 时 `local` 池，配置同机受信代理时 `remote` 池（§3.14、§20.6） |
| `wss://0.0.0.0:8443/qgw` | `WsServerTransport`（经 `_TlsAcceptGate`）/ `WsClientTransport` | 2C | 北向公网直连（TLS1.3 + `exposure: wan` 强制 mTLS）；禁止 `proxy`；`remote` 池 |
| `zmq+tcp://0.0.0.0:7211` | `ZmqSessionServerTransport` / `ZmqClientTransport` | 2C+ | 北向 ZMQ 会话通道（`nb-zmq` extra 按需加载）；ROUTER/DEALER + ZAP + CURVE（非回环强制），回环可明文（`local` 池），非回环 `remote` 池（§20.12.1） |
| `zmqpub+tcp://0.0.0.0:7311` | `ZmqQuotePublisher` | 〔P2+〕 | split 行情通道（XPUB，§20.12.2） |

`registry.py`：`register_scheme(scheme, server_factory, client_factory)`；`create_server(url, opts, handler, *, limiter=, clock=, allowed_schemes=)` / `create_client(url, opts, handler, *, clock=, allowed_schemes=)`。`allowed_schemes` 非空时（北向传 `NB_SCHEMES = {"unix","npipe","tcp","ws","tls","wss","zmq+tcp"}`）白名单外 scheme（含 `zmq+ipc`、`zmqpub+tcp`）在任何动态导入之前即 `ConfigError`（`T-NB-EP-09`：`zmq` 不会被导入），仅当通过白名单且 scheme 为 `zmq+tcp` 时才由 `importlib` 按需加载 `qmt_gateway.transport.zmq_nb`；非 ZMQ 配置进程永不加载 `zmq`。北向明文 `tcp`/`ws` 与未配 CURVE 的 `zmq+tcp` 客户端只接受规范回环字面量。Agent 链路 `zmq+*` 已于 2026-12 移除且保持禁用。`npipe` 始终注册（不覆盖测试注入的工厂）；默认后端在非 Windows 上 `start()` 抛 `ConfigError("npipe:// endpoints require Windows")`，因此 Linux 上可做配置校验与 Fake 后端测试。

`Endpoint.parse` 北向增量（`T-NB-EP-01..08`）：支持 `tls`、`ws`、`wss`、`unix`、`zmq+tcp`、`zmqpub+tcp` 与 IPv6 方括号主机（`bound_address` 对 IPv6 同样加方括号）；拒绝 URL userinfo、IPv6 zone、非规范 IP 字面量、查询/片段/参数及 `zmq+ipc` 等其余 `zmq+*` 变体；WS 路径匹配 `^/[A-Za-z0-9._~/-]{0,127}$` 且无 `.`/`..`/空段；`unix` 为绝对路径、无点段与空段、≤ 100 字节（监听另受 §3.13 的 92 字节预算约束）；`tls`/`zmq+tcp`/`zmqpub+tcp` 不带路径；客户端 `tls`/`wss` 允许 DNS 主机名（SNI 与主机名校验所需）。服务端监听 host 的"规范 IP 字面量"与明文回环规则由配置层执行（§20.2）；既有 `tcp`/`npipe` 解析结果逐字段不变。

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
    # ---- 北向增量（全部默认"关闭"，Agent 链路行为不变；§20）----
    auth_timeout_ms: int | None = None        # 自 accept 起的统一预鉴权截止（TLS 握手 + WS 升级 + hello）；None = Agent 链路
    inbound_frames_per_turn: int | None = None   # 每会话每轮入站工作预算（§20.7）；None = 不启用
    inbound_bytes_per_turn: int | None = None
    close_flush_timeout_ms: int = 1000        # 有序优雅关闭的冲刷上限
    early_data_cap: int | None = None         # TLS 闸门早到字节上限；None = min(preauth_max_frame_bytes, ws.max_handshake_bytes)
    exposure: str = "local"                   # local | lan | wan（运维声明，§20.2）
    tls: TlsServerSettings | None = None      # §20.4
    tls_client: TlsClientSettings | None = None
    ws: WsSettings | None = None              # §20.5
    proxy: ProxySettings | None = None        # §20.6，仅回环 ws
    unix: UnixSettings | None = None          # §20.3

class PeerSession(abc.ABC):
    """一条逻辑连接（TCP 连接或命名管道实例）。仅在 loop 线程使用。"""
    peer_id: str; remote_ip: str; transport_name: str
    accepted_mono: float = 0.0                # accept 时刻单调钟（统一截止起点）；无此概念的传输为 0.0
    @abc.abstractmethod
    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
        """非阻塞入队（frame 为不含 4B 头的 payload）。True = 已入队；False = 会话已关闭/关闭中，
        或本次 HI 入队超过 hi_queue_max_bytes 而内部 close('slow_consumer')。既有调用方可忽略返回值。"""
    @abc.abstractmethod
    def drop_lo(self, keys: Iterable[str]) -> int: """退订时清理尚未写出的 LO 残留"""
    @abc.abstractmethod
    def pause_reading(self) -> None: """入站背压：协议层在途请求超限时调用"""
    @abc.abstractmethod
    def resume_reading(self) -> None: ...
    @abc.abstractmethod
    def set_max_frame_bytes(self, n: int) -> None: """握手成功后放宽"""
    @abc.abstractmethod
    def close(self, reason: str, terminal: bytes | None = None) -> None:
        """幂等；最终恰好触发一次 handler.on_disconnect。terminal（auth_fail/bye）作为最后一个 HI 帧
        冲刷后才关闭传输（有序优雅关闭，受 close_flush_timeout_ms 约束，§20.5）"""
    @property
    @abc.abstractmethod
    def closed(self) -> bool: ...
    @abc.abstractmethod
    def hi_backlog_bytes(self) -> int: ...
    @abc.abstractmethod
    async def wait_hi_below(self, nbytes: int) -> None: """流控；总让出至少一次事件循环；会话关闭抛 SessionClosed"""
    def stats(self) -> SessionStats: ...
    def mark_authenticated(self) -> None: """通知准入实例：本会话离开预鉴权（票据 mark_authenticated）"""
    @property
    def limiter_key(self) -> str: """准入来源键（单来源计数/封禁），默认 = remote_ip"""
    def security(self) -> SessionSecurity: """只读安全上下文（非抽象默认：明文、按 remote_ip 推断回环）"""

class ServerHandler(Protocol):
    def on_connect(self, s: PeerSession) -> None: ...
    def on_frame(self, s: PeerSession, frame: bytes) -> None: ...      # 同步、不得阻塞
    def on_disconnect(self, s: PeerSession, reason: str) -> None: ...  # 每会话恰好一次

class ServerTransport(abc.ABC):
    def __init__(self, ep: Endpoint, opts: TransportOptions, handler: ServerHandler): ...
    async def start(self) -> None: ...        # 返回时已在 OS 层服务；是否接纳由准入开关 admission_open 决定
    async def stop(self, grace_s: float = 1.0) -> None: ...
    @property
    def bound_address(self) -> str: ...
    def tick(self, now_mono: float) -> None: """关闭超过统一截止仍未交给协议层的连接（默认空操作）"""

class ClientTransport(abc.ABC):          # Phase 1 仅供测试与工具；北向 SDK 复用
    async def connect(self, timeout_s: float) -> None: ...
    def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> None: ...
    def close(self, reason: str) -> None: ...
    def security(self) -> SessionSecurity: ...   # 默认 transport="unknown"
    def pause_reading(self) -> None: ...         # 默认空操作；tcp/tls/ws/wss/unix/npipe 客户端真实委托
    def resume_reading(self) -> None: ...
```
重连不在传输插件内部实现：每次重连都是 **新会话**，必须重新 `register`（TCP 与 npipe 语义一致）。

**北向 SPI 增量（Phase 2C）**：北向协议层只面向 `ServerHandler`/`PeerSession`/`ClientTransport` 与只读 `SessionSecurity`，对 6 种传输无条件分支（安全策略除外）。`SessionSecurity` 把准入来源键与有效客户端 IP 设计为两个独立字段（IPC 会话有效 IP 为空；`remote` 池的 IPv6 键是 `/64` 桶；经代理会话的键在重绑定后改为有效 IP 桶）：

```python
@dataclass(frozen=True, slots=True)
class SessionSecurity:
    transport: str                         # tcp | tls | ws | wss | unix | npipe
    encrypted: bool = False                # tls/wss = True
    local_ipc: bool = False                # unix/npipe = True
    loopback: bool = False
    effective_ip: str | None = None        # allowed_ips 判定所用；IPC 为 None；经代理 = XFF 有效 IP
    proxied: bool = False
    tls_version: str | None = None         # 如 "TLSv1.3"
    alpn: str | None = None                # tls 为 "qgw-nb/1"；wss 为 "http/1.1" 或 None
    cb_type: str = "none"                  # 直连 tls/wss 与配置 proxy.cert_files 的代理监听为 "qgw-cert-sha256"
    cb_candidates: tuple[bytes, ...] = ()  # 证书端点绑定候选（服务端叶证书 DER 的 SHA-256 原始 32 字节）
    client_cert_sha256: str | None = None  # 经验证的客户端证书指纹（小写十六进制）；经代理恒为 None
    unix_uid: int | None = None            # SO_PEERCRED
    peer_pid: int | None = None
    limiter_key: str | None = None         # 准入来源键（unix:pid=<pid> / npipe:pid=<pid> / IP 或 /64 桶）
    tls_gen: int | None = None             # 握手所用快照代次（只与同一持有者比较，§20.4）
    tls_holder: TlsGenSource | None = None
```

`npipe` 会话报告 `local_ipc=True`、`effective_ip=None`、`limiter_key="npipe:pid=<pid>"`（`T-NB-TRN-01`）。既有 `T-TRN-*`、`T-NP-*` 不改动全部通过。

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

**北向准入（Phase 2C，详见 §20.7）**：北向使用与 Agent 链路实例互不影响的两个独立 `ConnectionLimiter` 实例——`local`（`unix`、`npipe`、无 `proxy` 的回环 `tcp`/`ws`；默认 64/16/16）与 `remote`（`tls`、`wss`、有 `proxy` 的 `ws`；默认 256/32/8，另每监听预鉴权子上限 `max_preauth_per_listener=16`，非回环 IPv6 按 `/64` 分桶）。每个连接持有唯一 `AdmissionTicket`（`admit → [rebind] → [mark_authenticated] → release`，释放恰好生效一次，只递减实际计入的来源键）；`exempt=True` 只由**该连接所在监听**的 `proxy.trusted` 匹配直接对端时传入（不计单来源、不查封禁），代理流水线以 `rebind(ticket, 有效IP桶)` 补做封禁与单来源检查，不存在跨监听的全局豁免。`admission_open` 开关为 `False` 时 `admit`/`try_accept` 一律以 `admission_closed` 拒绝（不计失败）；`_failures`（LRU）与 `_banned_until` 各至多 `max_tracked_sources`（默认 16384）项，过期清理摊还（每次插入 ≤ 64 项、每秒 `tick()` ≤ 1024 项）。旧签名 `try_accept(ip)`/`release(ip, was_authenticated=)` 保留为票据 API 的兼容包装，Agent 链路与 `T-TRN-07` 行为不变（`T-NB-LIM-01..11`）。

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

### 3.11 北向 TLS 传输（`tls://`、`wss://` 共用，Phase 2C）

`transport/tls.py` + `tcp.py` 的 `_TlsAcceptGate`，完整规则见 §20.4。要点：

* **不把业务会话交给 `loop.start_tls()`**：accept 时由闸门对象 `_TlsAcceptGate` 取准入票据、同步 `pause_reading()`、设置 TCP 选项、记录当时的上下文快照与 `tls_gen`，以统一截止的剩余预算 `start_tls(..., ssl_handshake_timeout=剩余)`；握手期间早到的已解密字节有界暂存；成功且复核截止/传输/票据/代次/吊销集合/ALPN 均通过后才 `set_protocol` + `connection_made` 移交给 `TcpPeerSession`/`WsPeerSession` 并按序重放暂存字节。票据由闸门对象持有，经 `task.add_done_callback` 触发的幂等 `finalize()` 释放（覆盖首次调度前即被取消的任务）。
* **服务端上下文**：TLS1.3 默认（TLS1.2 只允许 `exposure: lan` 显式选择，套件限 `ECDHE+AESGCM:ECDHE+CHACHA20`）、禁压缩/重协商、无会话票据（`num_tickets=0`）；`client_auth: none|optional|required`（mTLS）+ `client_ca_file`；`crl_file` 启用叶证书 CRL 检查。ALPN：`tls` 必须选中 `qgw-nb/1`；`wss` 接受 `http/1.1` 或 `None`。
* **快照一致热加载**：每个 `tls`/`wss` 监听一个 `TlsContextHolder`，以**父目录句柄锚定捕获**一次取得全部材料字节：配置路径不做 `abspath`/`normpath` 前置词法归一化（以分隔符结尾或最终组件为空/`.`/`..` 即 `ConfigError`），按原字符串拆为 `raw_parent = os.path.dirname(p) or "."` 与 `name`，捕获、复核与轮询都只对原字符串做系统调用（由内核解析符号链接与 `..`）。POSIX 上以 `raw_parent` **原字符串**为锚点键，先于任何材料对每个不同字符串恰好一次 `os.open(raw_parent, O_RDONLY|O_DIRECTORY)`（不做跨字符串的 inode 归并），再按 `(raw_parent, name)` 去重以 `O_NOFOLLOW|O_NONBLOCK` 相对打开各材料（合并 PEM 只读一次）、在已打开 fd 上 `fstat`（常规文件；`key_file` 槽位 fd 做私钥属主/权限检查），全部读完后复核每个材料的 `(st_dev, st_ino, st_size, st_mtime_ns)` 与每个 `raw_parent` 恰一次的 `os.stat == fstat(dir_fd)`，任一变化整组重试（≤ 3 次）——同一 `raw_parent` 字符串下的材料必为同一版本。**捕获边界**：复核之前的替换重试或失败保旧，复核通过之后磁盘再切换则本次以已验证字节发布、由下一轮变化检测收敛。Windows 以二进制 `open(p, "rb")` + `os.fstat(fh.fileno())` 与前后路径 `stat` 比对（不拒绝最终组件链接）。随后写入私有 `0700` 暂存目录后只按路径从副本加载，指纹由同一份字节计算；`asyncio.to_thread` 单线程串行、请求合并、只发布最新代次、停止后丢弃迟到结果；失败保留旧快照并发 `TLS_RELOAD_FAILED`（同一错误 60 s 限一次）；轮询对原路径 `os.stat` 并以已发布快照的捕获身份为基线；代理监听的 `ProxyCertHolder` 复用同一捕获函数与 `tls_reload_timeout_s`（§20.4）。
* **自动原子多文件轮换的前提**：同组材料置于同一版本目录、以**完全相同的 `raw_parent` 字符串**配置（如统一 `/etc/qgw/tls/current/<name>`）并原子切换目录符号链接。`raw_parent` 字符串不同（不同目录，或 `…/current` 与 `…/./current` 等价别名）视为跨父目录材料、不作同代承诺；这类联动更新以及 Windows 上任何多文件更新都走手动流程：`tls_reload_check_s: 0` 关闭轮询 → 写完全部材料并确认落盘稳定 → 显式 `reload_tls()`（POSIX 亦可 `SIGHUP`；Windows 无 `SIGHUP`，或重启进程）（§20.4）。
* **滚动轮换 vs 吊销处置**：常规重载不中断已建立会话；吊销以 `reload_tls(revoke_inflight=True)` 提升本持有者的 `min_admissible_tls_gen` 并清扫旧代 pre-ACTIVE 连接，`close_sessions(client_cert_sha256=…)` 把指纹加入上限 4096、从不淘汰的吊销集合（§20.4）。
* POSIX 私钥须属运行用户或 root 且至多 `0640`（`(st_mode & 0o037) == 0`）；Windows 依赖 NTFS ACL（§15.4 `icacls` 基线）。

### 3.12 北向 WebSocket 传输（`ws://`、`wss://`，Phase 2C）

`transport/ws.py` 以标准库实现 RFC 6455 最小子集（`websockets` 只在 dev 组作互通基准），完整规则见 §20.5。要点：

* **对称状态机**：`WsPeerSession(TcpPeerSession)` 只覆写入站字节处理（`_on_bytes`）、出站成帧（`_wire_bytes`，每个 payload 一条 `FIN=1, opcode=0x2` 无掩码帧）与 Close 尾帧，HI/LO 调度、写水位、慢消费者、统计全部复用；状态 `UPGRADING → OPEN → CLOSING → CLOSED`，协议层只在写出 `101` 之后才看到会话。
* **升级解析器**：按首个 `\r\n\r\n` 的结束位置限长（默认 8 KiB）、请求行 ≤ 2048 字节、头部行 ≤ 64、单值头重复与任何请求体头即 `400`，路径精确匹配、子协议 `qgw.nb.v1`、`Origin` 白名单（`403` 不计失败）；错误响应固定格式且从不回显任何请求头。
* **帧规则与关闭码**：协议违规 `1002`、非法 UTF-8 `1007`、策略违规/超时/控制帧与 ping 洪泛 `1008`、过大 `1009`（§20.5 关闭码表与 `T-NB-WS-13..27` 一一对应）；预鉴权控制帧 ≤ 8、鉴权后 ping ≤ 20/s（突发 40）、分片 ≤ 128、组帧期限 30 s。
* **有序优雅关闭**：终止帧（`bye`/`auth_fail`）冲刷后才写 Close 帧，Close 之后不再写任何数据帧；`slow_consumer`/`flood` 直接中止。

### 3.13 北向 UDS 传输（`unix://`，Phase 2C）

`transport/unix.py` 的 `UnixServerTransport(TcpServerTransport)` 与 `UnixClientTransport`，完整算法与步骤 ↔ `T-NB-UDS-01..20` 对照表见 §20.3。要点：

* **安全绑定**：URL 路径 ≤ 92 字节、`realpath` 后最终路径与暂存路径 ≤ 103 字节（否则 `ConfigError`）；父目录以 `O_DIRECTORY | O_NOFOLLOW` 打开并以 `(st_dev, st_ino)` 锚定，父目录属运行用户或 root 且组/其他不可写，祖先可写时必须带粘滞位；`<name>.lock` 独占 `flock` 持有到停止；残留套接字只有在存活探测被拒且 inode 未变时才删除；在私有 `0700` 暂存目录中 `bind → chmod → listen` 后以 `os.link` **无覆盖**发布；任一步失败逆序清理；停止时 inode 一致才删除发布名。
* **对端凭据**：Linux `SO_PEERCRED` → `(pid, uid, gid)`；`unix.allowed_uids` 非空时其余 uid 在预鉴权前关闭且不计失败；准入键 `unix:pid=<pid>`（取不到时连接级 `unix:conn=<序号>`）只是短期计数桶，从不作为鉴权主体。
* **部署**：推荐专用目录 `/run/qgw`（`0750`，属 Gateway 运行用户），套接字默认 `0600`；Windows 无 UDS 实现——同名占位类 `start()/connect()` 抛 `ConfigError("unix:// endpoints require POSIX")`，同机接入改用 `npipe://`（§3.10）。

### 3.14 同机受信反向代理（回环 `ws://` + `proxy`，Phase 2C）

`transport/proxy.py`（纯函数）+ `WsPeerSession` 代理流水线，完整规则、受支持拓扑表与 Nginx/Caddy 示例见 §20.6。要点：

* `proxy` 段只允许出现在回环 `ws://` 监听上（`tls`/`wss`/`tcp`/`unix`/`npipe` 配置 `proxy` 即 `ConfigError`），`proxy.trusted` 只能是回环 CIDR，`proxy.secret` 必填高熵口令且与全部 Agent/策略口令两两不同。
* 升级时依次：直接对端 ∉ `proxy.trusted` → `403`（不解析任何转发头）；`X-QGW-Proxy-Secret` 常量时间比较不符 → `403`（告警 `NB_PROXY_SECRET_MISMATCH`，60 s 限一次）；`X-Forwarded-For` 缺失/空项/超过 16 项/非法字面量/全受信 → `400`；有效 IP = 自右向左第一个不受信项，`rebind` 被封 → `403`、超限 → `503`；全部在 `101` 之前完成。
* Gateway 只认证**同机最后一跳**：边缘必须**覆盖写**单项 `X-Forwarded-For`；追加未验证 XFF 链的部署不受支持（§20.6 拓扑表 P1/P2）。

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

北向（策略侧）消息（`challenge`、`hello`、`hello_ack`、事件推送、`replay_done` 等）属北向协议层，见 §20（握手 §20.8、消息目录 §20.9）。

### 4.4 握手与鉴权

#### 4.4.1 连接状态门

```
PREAUTH ──合法 register 且校验全部通过──▶ ACTIVE ──close / 心跳超时──▶ CLOSED
PREAUTH ──重复实例探测中──▶ PREAUTH_PENDING（≤500ms）──▶ ACTIVE 或 CLOSED
PREAUTH ──auth_timeout_ms 到期 / 非 register 帧 / 校验失败 / 第二次握手──▶ CLOSED
```
PREAUTH 期间最大帧 64 KiB；只接受 `register`；其他 `t` → `E_UNAUTHENTICATED` 后断开；**业务处理器从未被调用**（INV-11）。每连接只允许一次握手。（注：Issue #40 在通过口令 #1 与 agent/provider #2 认证后、校验 #3 拒绝前，对 `unexpected` 账户声明执行有界只读事实入库与节流记录，属于握手鉴权门内已认证主体的有界副作用，不触发任何业务处理器、不建立链路、不影响路由。）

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
| `E_MARKET_CLOSED` | 4017 | 409 | 是（瞬时，不落库） | 非交易日、日历未知或不在申报时段 |
| `E_TAKEOVER_PENDING` | 4018 | 409 | 是（瞬时，不落库） | 无有效接管确认或 `takeover_id` 不符 |
| `E_RISK_DAILY_ACTIONS` | 4019 | 409 | 否（瞬时，不落库） | 当日报撤次数达上限 |

**订单拒绝原因码**（出现在 `OrderSnapshot.reject_code`，不是 RPC/HTTP 错误）：`E_NOT_DELIVERED`(3101)、`E_DEADLINE_EXCEEDED`(3102)、`E_QMT_EXCEPTION`(3103)、`E_QMT_REJECTED`(3104)、`E_QMT_CANCEL_FAILED`(3105，撤单结果)、`E_RECON_NOT_FOUND_EOD`(3106)、`E_MANUAL_RESOLVED`(3107)、`E_QMT_API_UNAVAILABLE`(3108)、`E_EOD_EXPIRED`(3109)，以及决策类风控与分账码 `E_RISK_BLACKLIST`(4003)、`E_RISK_NO_REF_PRICE`(4004)、`E_RISK_NOTIONAL`(4005)、`E_RISK_QTY`(4006)、`E_RISK_PRICE_BAND`(4007)、`E_RISK_DAILY_BUY`(4008)、`E_RISK_EXPOSURE`(4009)、`E_RISK_MARGIN_RATIO`(4010)、`E_RISK_OPEN_ORDERS`(4011)、`E_ALLOC_CASH`(4013)、`E_ALLOC_QTY`(4014)、`E_ALLOC_FROZEN`(4015)、`E_RISK_SELF_TRADE`(4016)。

**北向专用错误码**（独立表 `constants.NB_ERROR_CODE_NUMBERS`；不并入 Gateway↔Agent 共享的 `ERROR_CODE_NUMBERS`，不进入 T-CON-08 常量一致性清单，`qmt_agent` 不感知；两表数值不相交，`T-NB-STA-01`）：

| code | 数值 | 可重试 | 含义 |
|---|---|:-:|---|
| `E_DUPLICATE_SESSION` | 1017 | 是（退避） | 同一 `strategy_id` 的另一实例存活（`duplicate_session: reject` 存活探测成功），或该策略已有探测进行中的握手（§20.10） |
| `E_SESSION_QUARANTINED` | 1018 | 是（按 `e.data.retry_after_ms`） | 会话翻动隔离中：`flap.window_s` 内取代次数达到上限（§20.10） |

`GatewayError.numeric_code` 的查找顺序固定：先查共享表 `ERROR_CODE_NUMBERS`，未命中再查 `NB_ERROR_CODE_NUMBERS`，仍未命中取 `1099`。因此 `GatewayError("E_DUPLICATE_SESSION").numeric_code == 1017`，而既有码的数值与 Agent 侧完全不变。北向错误一律为 `e={code, msg, data}`，`data` 的形状按错误码固定（§20.9 错误数据表）。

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
缺失字段为 `None`，不臆造；两融净持仓 = 担保品多头持仓 − `CreditDebt(kind=SLO).remaining_qty`。`AccountCache` 由状态型通知与查询刷新，`max_age_ms` 控制是否穿透到 Agent；穿透刷新按 `(account_id, kind)`（`asset` / `positions` / `debts`）single-flight：并发调用方共享一次由缓存自有任务执行的 Agent 请求，各自 `await asyncio.shield(shared)`，单个调用方被取消或超时不会取消该请求。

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
    def before_commit(self, key, fn): self._pre[key] = fn      # 事务内、COMMIT 前执行；同键后注册者覆盖（如 seq_head）
    def after_commit_state(self, fn): self._state.append(fn)   # 纯内存：索引、订单对象替换、风控差值、事件环
    def after_commit_io(self, fn): self._io.append(fn)         # 副作用：事件投递、发往 Agent、告警
    def on_rollback(self, fn): self._undo.append(fn)
    def __exit__(self, et, ev, tb):
        if et is None:
            try: [fn() for fn in self._pre.values()]           # 抛错 → 回滚（不进 SAFE_MODE），异常上抛
            except BaseException: self.db.in_tx = False; self._rollback(); raise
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
        if o.req_fingerprint != fp:                   # 旧单不在 ctx 账户范围或不可见 → data 只有 {"reason":"conflict_out_of_scope"}
            raise GatewayError("E_IDEMPOTENCY_CONFLICT", data=o.snapshot() if in_scope(ctx, o) else OUT_OF_SCOPE)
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

1. 检查顺序（固定）：账户范围 → 订单查找（不存在/账户不符 → `E_ORDER_NOT_FOUND`）→ `check_trade`（`can_trade`、`allowed_accounts`、`allowed_owners`；仅 `KILL` 跳过）→ **`client_cancel_id` 幂等查找**（同键同单返回首次 `cancel_uid` 与当前订单快照，不新建请求、不消耗也不受频控、订单已因该撤单终态亦然；同键异单 → `E_IDEMPOTENCY_CONFLICT`，旧单账户不在调用方范围或不可见时 `data` 只有 `{"reason":"conflict_out_of_scope"}`，否则 `{existing_order_uid, cancel_uid}`）→ 撤单频控 `check_cancel_rate`（来源 `KILL` 与 `DISCONNECT` 豁免——`DISCONNECT`（北向断线宽限到期撤单）**只**免频控，`check_trade` 照常）→ 终态 → `E_ORDER_TERMINAL` → `cancel_state ∈ {SENT, ACCEPTED}` 且距上次发送 < `cancel_resend_ms`(3000；≥ 实测柜台撤单传播 ~1.9s，Issue #4) → 返回 `cancel_uid=0`（已有在途撤单，未新建）。来源：内部/运维调用方 `CALLER`，策略调用方（`caller_kind="strategy"`）`STRATEGY`，暂停联动 `KILL`，断线宽限 `DISCONNECT`。
2. UoW：插入 `cancel_requests`；有合同编号且账户 READY/DEGRADED → `SENT`（同一 UoW 写投递目标锚点 `meta('cancel_target:<cancel_uid>') = "<instance_id>:<instance_gen>"`，离开 `SENT` 的 UoW 删除），否则 `DEFERRED`；emit `ack(kind="cancel")`；`after_commit_io` 发送 `cancel_order{broker_order_id, cancel_key=str(cancel_uid)}`。帧未能入队（链路已关闭、在途达 `max_inflight`、本次 HI 入队触发 `hi_queue_max_bytes` 关闭——`PeerSession.send()` 返回 `False` 时 `send_request` 移除 pending 并抛 `E_AGENT_OFFLINE`）→ 后续 UoW 把请求与订单转回 `DEFERRED` 并发 `order_update`（该 UoW 失败时记入内存待回退集合，由周期任务先重做），返回值的 `cancel_state` 为 `DEFERRED`。
3. Agent 返回 `accepted=true` → `ACCEPTED`（等待 51/54）；`false` 或异常 → `FAILED`（`E_QMT_CANCEL_FAILED`）+ order_update。
4. DEFERRED 触发点：认领合同编号的事务、账户转 READY、1 s 周期任务（READY/DEGRADED 账户、链路在途未满）；订单已终态 → `ABANDONED`。
5. **崩溃恢复（启动时仍为 `SENT`）**：结局不确定，绝不直接转回 `DEFERRED`。`load_from_db()` 只结算终态订单上的 `SENT`（`CANCELLED` → `DONE`，其余 → `ABANDONED`）；未终态订单上的 `SENT` 登记待核实，在 register 对账之后由 READY 钩子（先于 DEFERRED 冲刷）与 1 s 周期任务核实：订单终态 → 结算并删锚点；`CANCEL_PENDING` → 保持；锚点缺失（升级前遗留）或与当前链路 `instance_id:instance_gen` 不一致 → 不确定；一致时查 `sys.dispatch_status(["C:<cancel_uid>"])`：无条目且 `evicted == 0` → 删锚点、转 `DEFERRED` 以原 `cancel_uid` 重派发（若该订单此时已有更新的撤单请求——例如重启后新建并在 READY 时先行冲刷——则按"最新者胜"把旧请求置 `ABANDONED`、不重发，订单 `cancel_state` 交由更新的请求决定）；`DONE_ERR`/`DROPPED_STALE` → `FAILED`（`err_msg` 取条目或 `"agent queue full"`），不重发；`DONE_OK`（无结果字段）、`RECEIVED/DISPATCHING` 超过 `rpc_timeouts_ms.cancel_order`、`evicted > 0`、状态 RPC 连续失败、未知状态 → 不确定。不确定分支保持 `SENT` 与锚点、调用 `request_order_probe`、发一次 `CANCEL_OUTCOME_UNCERTAIN`（WARNING，`data={order_uid, cancel_uid, reason}`），之后只等订单终态再结算（每个 `cancel_uid` 一次性，不再查询、不再告警）。

### 7.6 seq 分配与事件总线

```python
class EventSubscriber(Protocol):                     # Phase 1：QueueEventSubscriber；北向：StrategyEventSink（§20）
    subscriber_id: str
    @property
    def ctx(self) -> CallerContext: ...               # 可见性（read_range 下推到 SQL）；can_see 逐条复核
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
        uow.before_commit(("seq_head", acc), lambda: upsert_meta(f"seq_head:{acc}", f"{seq}:{ts_us}"))  # 纪元守卫（§7.11）
        ev = StoredEvent(acc, seq, prev_owner, owner, etype, order_uid, text)
        uow.after_commit_state(lambda: self.ring[acc].append(ev))
        uow.after_commit_io(lambda: self._publish(ev))
        return ev

    def _publish(self, ev) -> None:                   # 提交后按 seq 顺序执行（INV-4）
        for sub in list(self.subs.get(ev.account_id, ())):
            if sub.can_see(ev) and sub.is_live(ev.account_id) and not sub.deliver(ev):
                self.detach(sub, reason="overflow")
```
单线程 + UoW 内无 await ⇒ seq 分配无锁且连续；回滚恢复计数器 ⇒ 无空洞。向策略网络推送时由北向 Hub 级帧缓存 `(acc, seq, codec) → bytes`（按字节 LRU，§20.9）按编码只编码一次。

### 7.7 事件补发 → 实时的无锁原子衔接

Phase 1 由 `GatewayService.stream_events()`（§10）使用；北向会话（§20）复用同一算法。`attach()` 拆为**纯同步**的 `begin_attach()` 与异步的 `continue_replay()`，`attach()` 保留为二者组合（`stream_events` 与 Workbench 行为不变）：

```python
def begin_attach(self, sub, acc, after_seq) -> "live" | "replaying":     # 纯同步：返回前订阅者已登记
    self.subs[acc].add(sub); st = sub.stream(acc); head = self.head.get(acc, 0)
    if after_seq < 0: st.cursor = head; st.mode = "LIVE"; sub.deliver_marker("replay_done", acc, head); return "live"
    st.mode = "REPLAYING"; st.cursor = after_seq; low = self.retention_low.get(acc, 1)
    if head > 0 and after_seq + 1 < low: sub.deliver_marker("resync", acc, low); st.cursor = low - 1
    if st.cursor >= head: st.mode = "LIVE"; sub.deliver_marker("replay_done", acc, head); return "live"
    return "replaying"

def replay_step(self, sub, acc, *, max_bytes=None, frame_size=None) -> "live" | "replaying" | "detached":
    low = self.retention_low.get(acc, 1)                          # 每批开头复核保留下界
    if st.cursor + 1 < low: sub.deliver_marker("resync", acc, low); st.cursor = low - 1
    head = self.head.get(acc, 0)                                  # (a)
    if st.cursor >= head:
        st.mode = "LIVE"                                          # (b) 与 (a) 同一同步段
        sub.deliver_marker("replay_done", acc, head); return "live"
    hi = min(head, st.cursor + 500)
    for ev in self.read_range(acc, st.cursor + 1, hi, viewer=sub, limit=500):   # 环形缓存或 DB（可见性下推 SQL）
        if max_bytes and sent > 0 and sent + frame_size(ev) > max_bytes: hi = ev.seq - 1; break   # 发送前判定字节预算
        if not sub.deliver(ev): self.detach(sub, "overflow"); return "detached"
    st.cursor = hi                                                # 按扫描区间推进（含不可见事件）
    return "replaying"

async def continue_replay(self, sub, acc, *, max_batches=None, ...) -> "live" | "replaying" | "detached":
    while (state := self.replay_step(sub, acc, ...)) == "replaying":
        await sub.wait_capacity()                                 # 流控，此处才让出 loop（每批至少一次）
        if max_batches reached: return "replaying"                # 轮转补发泵传 max_batches=1
    return state
```
**正确性**：(a)(b) 之间无 await，故不可能有事件在两者之间提交 ⇒ seq ≤ head 的事件由补发区间连续覆盖，seq > head 的事件由 `_publish` 实时推送（不漏）；REPLAYING 期间 `_publish` 跳过该订阅者（不重）；补发帧在 (b) 前按 seq 升序入队，实时帧在 (b) 后按提交序入队（不乱序）；正确性只依赖"单线程 + 同步段无 await"，无锁、无额外缓冲。`begin_attach` 返回前订阅者已登记，因此调用方可在同一循环轮次内为全部账户登记（北向在发送握手应答的同一轮次内完成），其后提交的事件不会落在登记之前。裁剪在两批之间（`wait_capacity` 期间）越过游标时，下一批开头先投递 `resync{新下界}` 再继续，绝不静默跳过（§7.11）。
可见性：`owner_strategy_id ∈ allowed_owners`（或 `observe_all`）；`EventSubscriber.ctx` 描述订阅者可见性，`read_range` 据此把 `owner_strategy_id IN (...)`/`IS NOT NULL` 下推到 SQL 并带 `LIMIT`（每批至多物化 500 行，稀疏可见的补发与 `read_events` 分页不再整段读取），`can_see` 仍逐条复核；`after_seq = -1` 直接实时；`after_seq + 1 < retention_low` → 先投递 `resync` 标记再从保留下界补发；`read_range`/`read_events` 的起点一律截断到 `retention_low`。
门面（§10）：`attach_event_subscriber_sync(ctx, sub, acc, after_seq)`（`check_account` + `begin_attach`）、`continue_event_replay(sub, acc, *, max_batches, max_bytes, frame_size)`、`detach_event_subscriber(sub)`、`event_cursor(acc) -> (head, retention_low)`、`owner_head(acc, owner)`、`seq_epoch`（`meta.db_uuid`）；纪元与游标判定（`resync{head+1}`）由北向 Hub 在 `begin_attach` 之前的同一同步段完成（§20）。

**北向会话的用法**（§20.9）：Hub 在发出 `hello_ack` 的同一同步段内为会话全部账户逐一做纪元判定并 `begin_attach`（同步注册），订阅者 `StrategyEventSink` 的 `deliver` = 取 Hub 级帧缓存后入会话 HI 队列（帧长超过客户端 `max_frame_bytes` → `bye{event_too_large}`；HI 溢出 → `slow_consumer`），`deliver_marker` 发 `replay_done{acc, seq=head, p.owner_head}`/`resync{acc, seq}`，`wait_capacity` = `wait_hi_below(replay_hi_watermark_bytes)`。每会话只有一个补发任务，按账户轮转调用 `continue_event_replay(max_batches=1, max_bytes=replay_batch_max_bytes, frame_size=帧长)`。`_publish` 在提交后同步入队、标记与 `hb` 在读取 head 的同一同步段入队，由此得到 HI 屏障：带 head `H` 的 `replay_done`/`hb` 之前，本会话可见、基线之上且 `seq ≤ H` 的事件都已入队；`resync` 规则表、查漏边界与流控上界见 §20.9。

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

1. 取得数据库生命周期锁 `<real_db_path>.lock`（锁文件位于解析最终符号链接后的真实数据库路径旁——不存在时为真实父目录下的同名路径；Gateway 与轮换工具共用同一规范化函数并以该真实路径打开 SQLite，经符号链接别名访问同一数据库也争用同一把锁；非阻塞独占，POSIX `flock`、Windows `msvcrt.locking` 首字节；第二个 Gateway 或 `tools/rotate_seq_epoch.py` 在此即以"database is in use"失败，不触碰数据库；`db.close()` 之后与构造失败路径中释放）；打开 DB、校验 PRAGMA、迁移；读 `meta.db_uuid`；按配置同步 `accounts`（§6.3 重映射保护）。
2. 加载：`risk_switches`、`head[acc]=MAX(seq)`、`owner_last`（二者来自裁剪永不删除的水位行）、`tag_alloc`、`agents`（link_epoch、instance_gen）、`agent_ingest`、`query_seq = MAX(last_obs_qseq)`、事件保留下界（优先 `meta('ev_low:<acc>')`，缺失取 `MIN(seq)`）；加载前执行事件序号纪元守卫 G1–G3（§7.11），不通过即 `ConfigError` 拒绝启动、不打开任何监听。
3. 加载非终态与当日订单到内存索引（`cid_index`、`by_tag`、`by_broker`、`pending_place`）；由当日订单/成交以纯函数重算风控累加器（§8.1）。
4. 全部账户 OFFLINE；SUBMITTING 订单等待 Agent 注册后按 §7.9.4 裁决；GRACE 订单从持久化进入点继续。
5. 启动顺序：Agent 监听 → Ticker；停止顺序相反，停止前向全部 Agent 会话发 `bye`。

**崩溃一致性**：订单提交先于链路写出 ⇒ 崩溃只会产生"已落库未发送"（同实例 → D1 安全拒单）或"已发送"（日志/柜台裁决）；事件提交先于投递 ⇒ 订阅者从未见过未持久化事件 ⇒ seq 不回退。

### 7.11 日切与收盘终对账

* `trading_day` = 下单时刻 Asia/Shanghai 日期 `YYYYMMDD`；`day_rollover_time`（06:00）：风控日内统计换键、`cid_index` 收缩、`seen_trades/digest` 清空、按 `event_retention_days` 分批（每批 5,000 行一事务，批间让出 loop）清理事件、`wal_checkpoint(TRUNCATE)`。
* **水位安全裁剪（零 DDL，只用既有 `meta`）**：`prune_old_events_batch` 只删除 `trading_day < cutoff` **且非水位行**的事件（水位行 = 每个 `(account_id, owner_strategy_id)` 分组中 `seq` 最大的行，`ix_events_owner` 支持查找），因此账户 head 与各 owner 末行永不删除，冷启动恢复的 `head`/`owner_last` 不回退，同一 `db_uuid` 内 `seq` 严格单调、`pseq` 链不断。同一事务写 `meta('ev_low:<acc>') = max(旧值, 本批该账户最大删除 seq + 1)`；**逐批** `after_commit_state` 上调内存 `retention_low` 并裁剪 ring，补发在两批之间即可看到新下界：每批开头复核，越过游标时先 `resync{新下界}`（§7.7）。`read_range`/`read_events` 截断到下界，下界以下残留的稀疏水位行对外不可见。
* **事件序号纪元守卫**：写事件的 UoW 在同一事务内（提交前钩子，每账户每 UoW 一次，取最后一条）UPSERT `meta('seq_head:<acc>') = "<seq>:<ts_us>"`；首次以本版本打开（无 `meta('nb_seq_guard')`）时以各账户 head 行初始化并写 `nb_seq_guard='1'`。此后每次启动对有 `seq_head`/`ev_low` 的账户校验 **G1** 守卫行仍存在且 `ts_us` 一致、`head ≥ seq_g`；**G2** `ev_low ≤ head + 1`；**G3** `[ev_low, head]` 连续（`ev_low` 缺失取 `MIN(seq)`）。全部通过 → 以当前 head 行重写守卫（容忍旧版本只追加）；任一不符 → `ConfigError("event sequence guard mismatch: run tools/rotate_seq_epoch.py")`，不打开任何监听。它发现旧版本裁剪后从 1 重编（G1）、旧版本无视 `ev_low` 删除下界以上的行（G3）与下界越过 head（G2）。
* **备份恢复与降级后再升级 → 轮换纪元**：恢复旧快照与其守卫自洽，守卫无法识别，运维**必须**在恢复后、启动前执行 `tools/rotate_seq_epoch.py <db>`；降级再升级时守卫 fail-closed 迫使执行同一工具（步骤见 §15.5）。工具持同一把生命周期锁，在 `BEGIN IMMEDIATE` 内逐账户令 `s` 为以 head 结尾的最长连续后缀起点、`ev_low' = max(s, min(L, head + 1))`（`L` 为原 `ev_low`，缺失取 `s`；空账户得 `head + 1`），以当前 head 重写 `seq_head:*`（无事件账户删除）与 `nb_seq_guard`、删除 `meta.db_uuid`，逐账户报告因下界上移而不可再补发的条数，不删除任何事件行；`COMMIT` 前复验 G1–G3，不通过即回滚并非零退出。下次启动生成新 `db_uuid`（新纪元），旧纪元游标的客户端收到纪元 `resync`，`earliest` 客户端从新下界补发。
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
* **订阅聚合**：按 `subscriber_id` 引用计数（Phase 1 订阅者为服务调用方 `ctx.caller_id` 与配置 `static_symbols` 的 `"config"`）；0→1 时向行情源 Agent 批量 `subscribe_quote`（≤500/次，`SubscribeResult.newly_subscribed` 列出本次 0→1 标的、`failed` 汇总 QMT 逐只拒绝）；1→0 时（仅上游已确认的标的，见下条）延迟 `unsubscribe_linger_s`（60s）再退订（防抖），同时对所有本地流订阅者执行 `drop_lo(symbols)`——**仅限 1→0 标的**，其他调用方仍持有的同标的流不受影响。`release_now(ctx, symbols)`（`GatewayService.release_quotes_now`，返回 `ReleaseResult{released, deferred, retained}`）对调用方独占（释放后无持有者）的标的跳过 linger 立即上游退订、共享标的仅减引用。防抖期内的 linger 标的仍属期望集合；防抖到期或被 `release_now` 立即释放后转入独立的**待退订队列** `_pending_unsub`（**不属于**期望集合，重同步绝不会把它们重新 `subscribe_quote`，远端残留反而经 `reported − desired` 立即退订并出队；新订阅同一标的时出队并重新上游订阅）。上游退订永不因一次失败而丢弃：未发出且仍无持有者的标的写回待退订队列——内联刷新立即重试、Ticker 后台按 `max(1s, min(5s, unsubscribe_linger_s))` 退避重试并告警 `QUOTE_UNSUB_FAILED`；无 READY 行情源（如唯一源 `DEGRADED`）时不发 RPC、不假装成功（`deferred`）。超过 500 只分片退订时每片发出前重检，前一片在途期间被重新订阅 / 重新进入防抖 / 重新排队的标的不会被误退（`sync_after_ready` 的补订 / 退订分片同样按实时期望集合重检）。`on_agent_degraded`、`on_agent_disconnected`、`sync_after_ready` 及订阅时的换源对齐经 `_sync_lock` 串行化（内部调用走不加锁的 `_sync_after_ready_locked`，避免重入死锁）：Agent 由 `DEGRADED` 恢复（HB `degraded` true→false）触发的重同步必定在在途的降级清理完成并更新本地远端订阅状态之后执行；降级事件若在 Agent 已恢复后才处理则不做任何降级清理。
* **订阅事务、共享单飞与上游确认（northbound D14）**：
  * **上游确认** `_confirmed_upstream`：只有当前行情源确认成功的标的才算"已订阅"——`subscribe_quote` 成功且不在应答 `failed`、覆盖该键的 `whole_market` 过滤更新成功、`_sync_after_ready_locked` 中 `reported_subs ∩ desired`（排除当前源逐只拒绝过的键，故 legacy 调用方仍持有的被拒键不会因本地记账被误判）与本次同步 `subscribe_quote` 成功、不在 `failed` 且此刻仍在期望集合的键。行情源断开 / 降级 / 切换时整体清空（由随后的就绪同步重新确认）；`_pop_expired_lingers()` 弹出到期防抖键时（在 `tick()` 中同步、先于异步上游退订）与进入 `_pending_unsub` 时立即移除。订阅判定 `was_active = sym ∈ _confirmed_upstream`，**不看** `_sub_owners`（持有意图从不证明上游成功）：未确认时加入在途 Future 或发起真实上游订阅，因此他人保留的失败标的、换源后尚未重同步的标的、防抖到期退订（在途或已完成）或已排队退订的标的被再次订阅时都会真实触达上游。
  * **共享 0→1 单飞**：每个正在上游 0→1 的标的登记 `_upstream_inflight[sym] → Future`，上游批次由 QuoteHub 自有任务执行（不运行在调用方任务中）；后来者登记 owner 后 `await asyncio.shield(future)` 与发起者得到同一结果（成功 → 都持有；整单异常 → 各自回滚并收到同一错误对象；逐只 `failed` → 各自按自己的 `rollback_failed` 处理）。任一调用方被取消只回滚它自己的 owner，不取消共享任务。`whole_market` 模式下过滤集更新由自有任务经 `_sync_lock` 串行执行并带单调 `filter_gen`：调用方等待第一个目标代次 ≥ 其请求代次的更新，失败 → 该批等待者回滚并收到错误；防抖到期的过滤缩减同样走该串行通道。
  * **事务与回滚**：`subscribe(ctx, symbols, *, level, prefill, rollback_failed=False)` 记录 `added_by_this_call`（调用前 `ctx.caller_id` 不持有的标的）与被弹出的 linger / pending 截止；整单失败（无可用源、上游 RPC 异常、调用方被取消）只回滚 `added_by_this_call` 后重抛，调用前已持有的标的永不回滚，owner 因回滚变空时恢复原 linger / pending 截止。`rollback_failed=True`（北向经 `GatewayService.subscribe_quotes(..., rollback_failed=True)`）另回滚 `failed ∩ added_by_this_call`、不把 `failed` 键记入 `agent_subs_updater(added=)`，并从返回的 `subscribed` / `newly_subscribed` 剔除全部 `failed` 键（二者严格不相交）；默认 `False`（Workbench）保持原语义：失败标的继续持有并照常记入 `agent_subs_updater`，`release_now` 照常上游退订，单次调用的返回值与记账不变。
  * **1→0 释放规则**：已确认 → 进入 linger 防抖；仍在途 → 暂不登记，由共享任务完成时决定（成功 → 确认并 linger；明确失败 → 不确认、不 linger，已记入 `agent_subs_updater` 的键进入 `_pending_unsub`；结果未知（超时 / 链路断开）→ `_pending_unsub` 尽力退订）；从未确认（如 legacy 保留的失败标的）→ 直接进入 `_pending_unsub`（幂等上游退订，不再属于期望集合）。
  * **本地释放与上游解耦**：`unsubscribe()` 与新增的同步 `release_caller(caller_id) -> list[str]`（`GatewayService.release_quote_caller(ctx)`，释放该 owner 全部已订阅与在途等待的标的，会话关闭时调用；在途共享任务不受影响）只做本地引用变更并登记防抖 / 待退订；过期退订的上游 RPC 只由 `tick()` 异步执行，失败写回待退订队列并告警，从不使某次退订 / 释放失败（`release_now` 仍为内联立即退订）。
* **订阅预填**：`subscribe(..., prefill=True)` 默认按 `prefill_on_subscribe` 后台 `get_full_tick` 预填 LVC；调用方自行计时预填时传 `prefill=False` 避免重复的批量拉取。
* **QuoteSink 挂载**：`GatewayService.attach_quote_sink(ctx, sink, push_only=…)` / `detach_quote_sink(sink)`；`push_only=True` 的 sink 只接收 Agent 推送帧写入 LVC 的更新，不含 `get_full_tick` 等主动拉取刷新（Workbench 推送计数用）。`quote_source_status()` 无副作用地返回当前（或即将选中的）行情源、`source_agents` 与 `sub_mode`。
* **北向扇出与会话级订阅（northbound D14，`northbound/fanout.py`，线上契约见 §20.9 "行情与账户状态"）**：北向 Hub 只挂载一个 `QuoteSink`（`NbQuoteFanout`，运行时启动第 ④ 步与账户状态消费任务一起注册，停止 / 启动回滚时解除），按自身的 `symbol → {会话}` 索引过滤，只推送会话经它订阅的标的——QuoteHub 的 `whole_market` 推送、行情源切换与 `static_symbols` 都不会把未订阅标的推给会话；每次 LVC 更新按编码（JSON / MessagePack）各编码一次，同编码会话共享同一帧字节，以 LO、合并键 `q:<symbol>` 入队；扇出异常只记日志，绝不传回 QuoteHub 的 sink 分发循环。订阅 owner 是会话的 `ctx.caller_id = "strategy:<sid>:<session_id>"`，旧会话的迟到清理不会释放新会话的订阅。每会话一把 `quote_lock` 串行化订阅变更：`subscribe_quotes` 在 RPC 任务内同步完成 `LEVEL_2` 拒绝 → 规范化去重 → 配额预留（`NbQuoteFanout.reserve`：`max_quote_symbols` 按 `已订阅 ∪ 在途预留` 计，超限 `E_FORBIDDEN{reason:"max_quote_symbols"}`），再按请求到达顺序取锁，只有门面 `subscribe_quotes(..., prefill=True, rollback_failed=True)` 调用本身占用 `light` 许可（D16）；`unsubscribe_quotes` 持锁按"移出索引 → `drop_lo(q:*)` → 本地释放（`unsubscribe_quotes`）→ 应答"执行，上游退订由 QuoteHub `tick()` 在防抖期满后异步完成。会话关闭（任何原因）同步移出索引并 `release_quote_caller`；在会话关闭后才完成的订阅由处理器再次释放、结果丢弃。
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
    # 生命周期与时钟
    @classmethod
    async def start(cls, config: GatewayConfig, *, clock: Clock | None = None, allow_account_remap: bool = False,
                    auth_fail_delay_range: tuple[float, float] = (0.2, 0.5),
                    run_ticker: bool = True,
                    account_provenance: AccountProvenance | None = None,
                    lifecycle_lock: DbLifecycleLock | None = None,
                    yaml_import_plan: YamlStrategiesImportPlan | None = None,
                    extra_principal_secrets: Iterable[str] = ()) -> "GatewayService": ...
    async def stop(self, grace_s: float = 5.0, *, external_errors: Sequence[str] = ()) -> StopReport: ...
    @property
    def strategy_registry(self) -> StrategyRegistry: ...   # DB 策略与分账配置注册表（v3）
    @property
    def allocation(self) -> AllocationEngine: ...          # 单事务共享分账核心引擎（v3）
    @property
    def ops_journal(self) -> OpsJournal | None: ...        # 库外只追加操作日志（v3）
    @property
    def takeover(self) -> TakeoverRegistry: ...            # 接管确认注册表与下单门（v3）
    @property
    def cancel_jobs(self) -> CancelJobExecutor: ...        # 持久清撤执行器与停机检查（v3）
    @property
    def spm(self) -> StrategyProcessManager: ...           # 内置策略进程托管器（v3）
    def begin_spm_shutdown(self) -> None: ...              # 同步停机围栏（v3）
    def strategy_procs_overview(self) -> list[StrategyProcView]: ...  # 托管策略运行概览（v3）
    async def start_strategy(self, sid: str, *, target_rev: int | None = None, expected_rev: int, expected_run_id: str | None, actor: str) -> StrategyProcView: ...  # 启动托管策略（v3）
    async def stop_strategy(self, sid: str, *, expected_rev: int, expected_run_id: str | None, actor: str, reason: str = "manual_stop") -> StrategyProcView: ...  # 停止托管策略（v3）
    async def restart_strategy(self, sid: str, *, target_rev: int | None = None, expected_rev: int, expected_run_id: str | None, actor: str, reason: str = "restart") -> StrategyProcView: ...  # 重启托管策略（v3）
    async def restore_last_run(self, *, actor: str, sids: Sequence[str] | None = None) -> list[str]: ...  # 一键恢复上次运行（v3）
    async def run_auto_restore(self, *, web_ready: bool) -> list[str]: ...  # 7 项门控启动自动恢复（v3）
    async def stop_all_strategies(self, *, grace_s: float | None = None) -> StopReport: ...  # 全部停机（v3）
    def configure_strategy_logs(self, *, extra_secrets: Iterable[str] = ()) -> None: ...  # 策略日志附加脱敏秘钥（v3）
    def strategy_logs_begin_shutdown(self) -> None: ...  # 策略日志 SSE 停机广播（v3）
    async def read_strategy_logs(self, sid: str, *, stream: LogStream = "app", cursor: str | None = None, direction: LogDirection = "backward", limit: int = 200, level: str | None = None) -> dict[str, Any]: ...  # 有界分页读策略日志（v3）
    def open_strategy_log_stream(self, sid: str, *, stream: LogStream = "app", cursor: str | None = None, level: str | None = None, poll_interval_s: float = 1.0) -> AsyncIterator[tuple[str, Any]]: ...  # 策略日志 SSE 跟随（v3）
    def list_strategies_summary(self) -> dict[str, Any]: ...  # 策略列表与总览（v3）
    async def strategy_full_status(self, sid: str) -> dict[str, Any]: ...  # 策略完整运行状态（v3）
    def list_cancel_jobs(self, *, limit: int = 100) -> list[dict[str, Any]]: ...  # 清撤任务列表（v3）
    async def stop_all_managed_strategies(self, *, actor: str, reason: str = "stop_all") -> dict[str, Any]: ...  # 一键停止全部托管策略（v3）
    async def describe_strategy_entries(self) -> dict[str, Any]: ...  # 描述可用策略入口与 Params Schema（v3）
    async def create_strategy_web(self, *, sid: str, config: dict[str, Any], request_id: str, actor: str, publish: bool = False, note: str | None = None, display_name: str | None = None) -> dict[str, Any]: ...  # Web 新建策略（v3）
    def set_strategy_display_name_web(self, sid: str, display_name: str | None, *, actor: str = "web:operator") -> dict[str, Any]: ...  # 更新策略显示名称（原地更新不递增 rev）
    def get_strategy_config_web(self, sid: str) -> dict[str, Any]: ...  # 读取策略配置与版本指针（v3）
    async def save_strategy_config_web(self, sid: str, *, config: dict[str, Any], expected_config_rev: int, request_id: str, actor: str, note: str | None = None) -> dict[str, Any]: ...  # 保存策略草稿版本（v3）
    def list_strategy_revisions_web(self, sid: str) -> dict[str, Any]: ...  # 策略配置历史与差异（v3）
    def rollback_strategy_config_web(self, sid: str, *, from_rev: int, expected_config_rev: int, request_id: str, actor: str, note: str | None = None) -> dict[str, Any]: ...  # 回滚创建新版本（v3）
    def apply_strategy_config_web(self, sid: str, *, target_rev: int, expected_rev: int, expected_run_id: str | None, actor: str, reason: str | None = None, request_id: str | None = None) -> dict[str, Any]: ...  # 外部策略应用配置（v3）
    def cancel_strategy_apply_web(self, sid: str, *, expected_rev: int, expected_run_id: str | None, actor: str, request_id: str | None = None) -> dict[str, Any]: ...  # 取消切换屏障（v3）
    def update_strategy_limits_web(self, sid: str, *, max_daily_buy_notional_e4: int | None, max_open_orders: int | None, max_consecutive_rejects: int | None, expected_limits_version: int, actor: str, request_id: str | None = None) -> dict[str, Any]: ...  # 热更新策略限额（v3）
    def update_strategy_auto_restore_web(self, sid: str, *, auto_restore: bool, expected_auto_restore_version: int, actor: str, request_id: str | None = None) -> dict[str, Any]: ...  # 更新自动恢复开关（v3）
    def issue_strategy_credential_web(self, sid: str, *, expected_credential_version: int | None, request_id: str, actor: str) -> dict[str, Any]: ...  # 签发/轮换外部口令（仅显一次，v3）
    def revoke_strategy_credential_web(self, sid: str, *, expected_credential_version: int, actor: str, request_id: str | None = None) -> dict[str, Any]: ...  # 吊销外部口令（v3）
    def archive_strategy_web(self, sid: str, *, expected_rev: int, expected_run_id: str | None, actor: str, request_id: str | None = None) -> dict[str, Any]: ...  # 归档策略（v3）
    def unarchive_strategy_web(self, sid: str, *, actor: str, request_id: str | None = None) -> dict[str, Any]: ...  # 取消归档策略（v3）
    def list_fee_schedules_web(self) -> list[dict[str, Any]]: ...  # 费率模板列表（v3）
    def create_fee_schedule_web(self, *, commission_ppm: int = 250, min_commission_e4: int = 50_000, stamp_duty_ppm: int = 500, transfer_fee_ppm: int = 10, request_id: str | None = None, actor: str = "web:operator") -> dict[str, Any]: ...  # 创建费率模板（v3）
    def get_account_allocations_web(self, account_id: str) -> dict[str, Any]: ...  # 账户分账与浮盈视图（v3）
    def list_alloc_config_revisions_web(self, account_id: str) -> list[dict[str, Any]]: ...  # 分账配置历史（v3）
    def update_alloc_config_web(self, account_id: str, *, alloc_cfg: dict[str, Any], fee_ver: int, expected_alloc_config_rev: int, request_id: str, actor: str, note: str | None = None) -> dict[str, Any]: ...  # 更新分账参数与费率（v3）
    async def alloc_transfer_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 分账资金/持仓划拨（v3）
    async def alloc_adjust_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 分账人工调整（v3）
    async def alloc_corp_action_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 分账公司行为（v3）
    async def alloc_unfreeze_web(self, account_id: str, *, symbol: str, reason: FreezeReason, request_id: str, actor: str, note: str = "") -> dict[str, Any]: ...  # 分账按原因解冻（v3）
    async def alloc_settle_order_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 分账订单人工核销（v3）
    def alloc_credit_contracts_web(self, account_id: str, *, owner: str | None = None, include_closed: bool = False) -> list[dict[str, Any]]: ...  # 信用合约列表（SCHEMA_VERSION=1，C4a）
    def alloc_credit_limit_transfer_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 信用融资额度划拨（SCHEMA_VERSION=1，C4a）
    def alloc_credit_unblock_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 信用阻断 CAS 解除（SCHEMA_VERSION=1，C4a）
    def alloc_credit_switch_debt_owner_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 信用 S1 负债主切换（SCHEMA_VERSION=1，C4a）
    def credit_preflight_web(self, account_id: str) -> dict[str, Any]: ...  # 两融共享启用只读预检（E1）
    def enable_credit_allocation_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 两融共享原子启用（E1）
    def update_credit_caps_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 两融能力凭证更新（E1）
    def disable_credit_allocation_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 两融共享安全停用（E1）
    def alloc_credit_apply_fact_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 两融人工事实录入（E3）
    def alloc_credit_settle_order_web(self, account_id: str, *, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 两融订单人工核销与释锁（E3）
    def alloc_lifecycle_web(self, account_id: str, *, op: str, payload: dict[str, Any], actor: str) -> dict[str, Any]: ...  # 共享账户启停与成员管理（v3）
    def get_restore_status(self) -> dict[str, Any]: ...  # 恢复锁核对清单状态（v3）
    def resolve_restore_item(self, item_id: str, *, action: str, actor: str, batch_id: str | None = None, note: str | None = None) -> dict[str, Any]: ...  # 处理恢复待办（REDO/SKIP/REISSUE，v3）
    def resolve_restore_intent(self, sid: str, client_order_id: str, *, state: str, actor: str, note: str | None = None) -> dict[str, Any]: ...  # 处理未决下单意图（v3）
    def acknowledge_restore_orphan(self, account_id: str, broker_trade_id: str, *, resolution: Literal["EXTERNAL", "ADJUSTED"] = "EXTERNAL", actor: str, note: str) -> dict[str, Any]: ...  # 恢复期确认 ORPHAN 成交（v3）
    def unlock_restore(self, *, confirm: str, actor: str, batch_id: str | None = None) -> dict[str, Any]: ...  # 解锁恢复锁（应用目标 GLOBAL，v3）
    def confirm_takeover(self, req: TakeoverConfirmRequest) -> TakeoverConfirmResult: ...  # 接管确认（R3 规则②，v3）
    def safe_to_shutdown(self) -> ShutdownReadiness: ...   # 四条件安全停机检查（v3）
    def on_strategy_session_active(self, strategy_id: str, session_id: str) -> None: ...   # 北向会话激活同步（v3）
    def on_strategy_session_closed(self, strategy_id: str, session_id: str, *, stopping: bool = False) -> None: ...  # 北向会话断开同步（v3）
    def bind_shutdown_grace_probe(self, probe: Callable[[], list[str]]) -> None: ...       # 绑定断线宽限期停机探针（v3）
    def get_session_policy(self, strategy_id: str, accounts: Collection[str], *, with_config: bool = False) -> GetSessionPolicyResultDTO: ...  # 会话策略与有效日历（v3）
    def get_allocation_view(self, ctx: CallerContext, account_id: str, *, owner: str | None = None) -> GetAllocationResultDTO: ...  # 共享分账只读视图（v3）
    def query_orders_as_of(self, accounts: Collection[str], strategy_id: str) -> dict[str, QueryOrdersAsOfDTO]: ...  # 查单水位快照（v3）
    def snapshot_meta(self, account_id: str, kind: Literal["asset", "positions"], max_age_ms: int) -> tuple[int | None, int | None, bool]: ...  # 快照前置采样元数据（v3）
    def config_generation(self) -> ConfigGeneration: ...   # 当前已发布不可变配置代（v3）
    def is_workbench_account_forbidden(self, account_id: str) -> bool: ...  # Workbench 下单禁入预检（v3）
    @property
    def bound_addresses(self) -> list[str]: ...            # Agent 链路实际监听地址
    @property
    def clock(self) -> Clock: ...                          # 服务时钟（只读）；北向 Hub 的截止/心跳/宽限计时取自它
    @property
    def seq_epoch(self) -> str: ...                        # 事件 seq 纪元（meta.db_uuid；仅纪元轮换后改变，§7.11）
    def now_us(self) -> int: ...
    # 交易
    async def place_order(self, ctx: CallerContext, cmd: PlaceOrderCmd) -> PlaceOrderResult: ...
    async def cancel_order(self, ctx: CallerContext, account_id: str, *, order_uid: int | None = None,
                           strategy_id: str | None = None, client_order_id: str | None = None,
                           client_cancel_id: str | None = None) -> CancelResult: ...
    async def cancel_all(self, ctx: CallerContext, *, account_id: str | None = None,
                         strategy_id: str | None = None, symbol: str | None = None) -> CancelAllResult: ...
    def cancel_orders_on_disconnect(self, sid: str, allowed_accounts: Collection[str]) -> DisconnectCancelReport: ...
    def open_order_counts_by_strategy(self, scopes: Mapping[str, Collection[str]] | None = None) -> dict[str, int]: ...
    async def get_order(self, ctx: CallerContext, order_uid: int) -> OrderSnapshot: ...
    async def query_orders(self, ctx: CallerContext, q: OrderQuery) -> list[OrderSnapshot]: ...
    async def query_trades(self, ctx: CallerContext, q: TradeQuery) -> list[TradeReport]: ...
    async def resolve_order(self, ctx: CallerContext, order_uid: int, action: Literal["reject", "requery"],
                            note: str) -> OrderSnapshot: ...
    # 账户
    async def get_asset(self, ctx: CallerContext, account_id: str, max_age_ms: int = 1000) -> StockAsset | CreditAsset: ...
    async def get_positions(self, ctx: CallerContext, account_id: str, max_age_ms: int = 1000) -> list[Position]: ...
    async def get_debts(self, ctx: CallerContext, account_id: str, max_age_ms: int = 1000) -> list[CreditDebt]: ...
    def peek_asset(self, ctx: CallerContext, account_id: str, max_age_ms: int) -> StockAsset | CreditAsset | None: ...
    def peek_positions(self, ctx: CallerContext, account_id: str, max_age_ms: int) -> list[Position] | None: ...
    def peek_debts(self, ctx: CallerContext, account_id: str, max_age_ms: int) -> list[CreditDebt] | None: ...
    def debts_snapshot(self, ctx: CallerContext, account_id: str) -> tuple[list[CreditDebt], int] | None: ...
    async def reconcile(self, ctx: CallerContext, account_id: str) -> ReconResult: ...
    def accounts_overview(self, ctx: CallerContext) -> list[AccountInfo]: ...
    # 账户事件（seq）
    async def read_events(self, ctx: CallerContext, account_id: str, after_seq: int,
                          limit: int = 500, owner: str | None = None) -> list[EventRecord]: ...
    async def stream_events(self, ctx: CallerContext, account_id: str, after_seq: int, *,
                            maxsize: int = 10_000) -> AsyncIterator[EventRecord | StreamMarker]: ...  # 异步生成器
    def attach_event_subscriber_sync(self, ctx: CallerContext, sub: EventSubscriber, account_id: str,
                                     after_seq: int) -> Literal["live", "replaying"]: ...
    async def continue_event_replay(self, sub: EventSubscriber, account_id: str, *, max_batches: int | None = None,
                                    max_bytes: int | None = None,
                                    frame_size: Callable[[StoredEvent], int] | None = None,
                                    ) -> Literal["live", "replaying", "detached"]: ...
    def detach_event_subscriber(self, sub: EventSubscriber, reason: str = "closed") -> None: ...
    def event_cursor(self, account_id: str) -> EventCursor: ...    # EventCursor(head, retention_low)
    def owner_head(self, account_id: str, owner_strategy_id: str | None) -> int: ...
    # 行情（Level-1）
    async def subscribe_quotes(self, ctx: CallerContext, symbols: list[str], level: QuoteLevel = QuoteLevel.LEVEL_1, *,
                               prefill: bool = True, rollback_failed: bool = False) -> SubscribeResult: ...
    async def unsubscribe_quotes(self, ctx: CallerContext, symbols: list[str],
                                 level: QuoteLevel = QuoteLevel.LEVEL_1) -> list[str]: ...
    def release_quote_caller(self, ctx: CallerContext) -> list[str]: ...
    async def release_quotes_now(self, ctx: CallerContext, symbols: list[str],
                                 level: QuoteLevel = QuoteLevel.LEVEL_1) -> ReleaseResult: ...
    def quote_source_status(self) -> QuoteSourceStatus: ...
    def attach_quote_sink(self, ctx: CallerContext, sink: QuoteSink, *, push_only: bool = False) -> None: ...
    def detach_quote_sink(self, sink: QuoteSink) -> None: ...
    async def get_snapshot(self, ctx: CallerContext, symbols: list[str], level: QuoteLevel = QuoteLevel.LEVEL_1,
                           fallback: bool = False) -> dict[str, SnapshotEntry]: ...
    def stream_quotes(self, ctx: CallerContext, symbols: list[str],
                      level: QuoteLevel = QuoteLevel.LEVEL_1) -> AsyncIterator[QuoteSnapshot]: ...
    async def fetch_ticks(self, ctx: CallerContext, symbols: list[str]) -> dict[str, QuoteSnapshot]: ...
    # 参考数据与历史行情
    async def get_instrument_detail(self, ctx: CallerContext, symbol: str, max_age_s: int = 3600) -> InstrumentDetail: ...
    async def get_market_data(self, ctx: CallerContext, q: MarketDataQuery) -> MarketDataResult: ...
    def agent_caps(self, ctx: CallerContext, agent_id: str | None = None) -> list[str]: ...
    async def get_etf_valuations(self, ctx: CallerContext, symbols: list[str]) -> dict[str, EtfValuation]: ...
    async def get_etf_iopv(self, ctx: CallerContext, symbol: str) -> EtfValuation: ...
    async def get_etf_info(self, ctx: CallerContext, symbol: str, *, include_stocks: bool = False) -> EtfInfo: ...
    def peek_etf_info(self, ctx: CallerContext, symbol: str) -> EtfInfo | None: ...
    async def list_sectors(self, ctx: CallerContext, category: str = "") -> list[str]: ...
    async def get_sector_symbols(self, ctx: CallerContext, sector: str) -> list[str]: ...
    async def get_divid_factors(self, ctx: CallerContext, symbol: str, *, start_date: str | None = None,
                                end_date: str | None = None) -> list[DividendFactor]: ...
    async def get_trading_dates(self, ctx: CallerContext, market: str, start_date: str, end_date: str) -> list[str]: ...
    async def get_bond_info(self, ctx: CallerContext, symbol: str) -> BondDetail: ...
    async def download_history_data(self, ctx: CallerContext, symbols: list[str], period: str, start_date: str,
                                    end_date: str = "", *, agent_id: str | None = None,
                                    wait_s: float = 0.0) -> DownloadJob: ...
    async def download_status(self, ctx: CallerContext, agent_id: str, job_id: str) -> DownloadJob: ...
    # 风控与运维
    async def pause(self, ctx: CallerContext, scope: str, scope_id: str, reason: str, cancel_open: bool = False, *, request_id: str | None = None) -> None: ...
    async def resume(self, ctx: CallerContext, scope: str, scope_id: str, *, request_id: str | None = None) -> None: ...
    def risk_status(self, ctx: CallerContext) -> RiskStatus: ...
    def agents_status(self) -> list[AgentStatus]: ...
    async def diag_rpc(self, ctx: CallerContext, method: str, *, agent_id: str | None = None,
                       account_id: str | None = None, params: dict[str, Any] | None = None,
                       timeout_s: float | None = None) -> DiagRpcResult: ...
    def account_status_changes(self) -> AsyncIterator[AccountStatusEvent]: ...
    # 账户声明发现与映射审批（Issue #40，§21）
    def account_discovery_overview(self, ctx: CallerContext, *, status: str = "pending",
                                   agent_id: str | None = None) -> DiscoveryOverview: ...
    def get_discovered_account(self, ctx: CallerContext, discovery_id: int) -> DiscoveredAccountDetail: ...
    async def approve_discovered_account(self, ctx: CallerContext, cmd: ApproveDiscoveredCmd) -> ApproveResult: ...
    async def ignore_discovered_account(self, ctx: CallerContext, cmd: DiscoveryDecisionCmd) -> DiscoveredAccountInfo: ...
    async def unignore_discovered_account(self, ctx: CallerContext,
                                          cmd: DiscoveryDecisionCmd) -> DiscoveredAccountInfo: ...
    def list_account_mappings(self, ctx: CallerContext) -> list[AccountMappingInfo]: ...
    async def modify_account_mapping(self, ctx: CallerContext, cmd: ModifyMappingCmd) -> AccountMappingInfo: ...
    async def revoke_account_mapping(self, ctx: CallerContext, cmd: RevokeMappingCmd) -> AccountMappingInfo: ...
    def account_mapping_audit(self, ctx: CallerContext, *, target: str | None = None,
                              limit: int = 100) -> list[AuditEntry]: ...
    def emit_alert(self, code: str, *, level: str = "WARNING", msg: str = "",
                   data: dict[str, Any] | None = None) -> None: ...
    def health(self) -> Health: ...
    def metrics_snapshot(self) -> dict[str, float]: ...
```
* 上面的代码块是 `GatewayService` 公有方法的**完整清单**（名称、同步/异步/属性/类方法、参数名、仅关键字参数与缺省值的有无），由 `T-NB-SVC-11` 与反射逐项比对；新增或修改公有方法必须同步更新本节。
* 错误统一抛出 `GatewayError(code: str, msg: str, data: Any = None)`（`code` 取 §4.7）；〔P2+〕REST 层把它映射为 HTTP 状态与统一错误包络（§13.2）。
* `CallerContext.internal(name)` 工厂：全部账户、`can_trade=True`、`allowed_owners=None`；测试与运维脚本使用。
* 变更类操作（`pause/resume/resolve_order/cancel_all/reconcile`）写 `audit_log(actor=ctx.caller_id)`。
* `stream_events` 基于 `QueueEventSubscriber`（有界 10,000）+ §7.7 追赶式重放；积压超限时迭代器以 `GatewayError(E_BUSY)` 结束，调用方用最后 `seq` 重新订阅即可无缝续接。
* 网关主入口 `python -m qmt_gateway -c gateway.yaml`：加载配置、`GatewayService.start()`、等待 SIGINT/SIGTERM（Windows：SIGINT/SIGBREAK）后 `stop()`。
* **北向门面**（§20；北向层只经由下列公有方法访问网关，零 `._app` 访问，design D1）：
  * `clock`：只读属性，返回服务启动时注入的同一 `Clock`（测试中为 `FakeClock`）；`seq_epoch`：只读属性，即 `meta.db_uuid`。
  * `attach_event_subscriber_sync(ctx, sub, account_id, after_seq)`：先 `check_account` 再 `router.get`，随后同步 `EventBus.begin_attach()`（无 `await`；返回前订阅者已登记，同一轮次之后提交的事件实时投递，§7.7）；返回 `"live"` 或 `"replaying"`。`sub` 须提供只读 `ctx`（补发读取据此把可见性下推到 SQL）。
  * `continue_event_replay(sub, account_id, *, max_batches, max_bytes, frame_size)`：异步补发泵一步或多步（北向按会话轮转时传 `max_batches=1`、`max_bytes=replay_batch_max_bytes`；每批开头复核 `retention_low`，越过游标时先投 `resync`）；返回 `"live"`/`"replaying"`/`"detached"`。`detach_event_subscriber(sub, reason="closed")` 幂等摘除并回调 `on_detach`。
  * `event_cursor(account_id) -> EventCursor(head, retention_low)`（空账户为 `(0, 1)`）与 `owner_head(account_id, owner_strategy_id)`：纪元/游标校验、`replay_done.p.owner_head` 与 `hb.owner_heads` 的数据来源（§7.11）。
  * `cancel_orders_on_disconnect(sid, allowed_accounts) -> DisconnectCancelReport`：同步；以受限上下文（`allowed_accounts`/`allowed_owners={sid}`，`check_trade` 照常执行）冻结并逐单处理该策略的未终态订单，逐单分类 `existing/sent/deferred/skipped{code}`，写审计 `DISCONNECT_CANCEL`；撤单来源 `DISCONNECT` 仅豁免撤单频控（§7.5）。告警由断线策略经 `emit_alert` 发出。`open_order_counts_by_strategy(scopes=None) -> dict[str, int]` 供宽限撤单与运维观察。
  * `subscribe_quotes(..., rollback_failed=True)`：北向使用的整单回滚语义（失败 symbol 不持有、不计入 `subscribed`，§9）；`release_quote_caller(ctx)`：同步本地释放该调用方的全部订阅与在途订阅，上游退订只由 `tick()` 执行（§9）。
  * `emit_alert(code, *, level="WARNING", msg="", data=None)`：写入 `AlertSink`（日志 + `health().recent_alerts`），`msg`/`data` 在保存前递归脱敏（design D22）。
  * 查询与存在性隐藏：`query_orders/query_trades` 把 `allowed_accounts` 与（`observe_all=false` 时）`strategy_id=sid` 下推到 SQL，请求他人 `strategy_id` 返回 `[]`；`get_order` 对不存在/他账户/不可见订单统一 `E_ORDER_NOT_FOUND("order not found")`；`read_events` 先 `check_account` 后查账户。策略调用方（`caller_kind="strategy"`）的撤单来源记为 `STRATEGY`。
  * 只读缓存探查 `peek_asset/peek_positions/peek_debts(ctx, account_id, max_age_ms)` 与 `peek_etf_info(ctx, symbol)`：同步、从不触达 Agent；返回对应 `get_*`（`get_etf_info` 为 `include_stocks=False`）在不发起 Agent 请求时会返回的缓存值，否则 `None`（`check_account` 与账户查找同 `get_*`）。北向据此实现"缓存命中不占用南向闸门"（§20.9，design D16）：命中直接作答，未命中才取 `light` 许可后调用 `get_*`。

---

## 11. 配置（YAML，语言中立）

> **v3 变更（R7.4，已实施 B1）**：`strategies` 段改为仅在升级时导入一次，之后策略只存数据库；加载时先分离该段，再对其余部分展开环境变量；`listeners` 非空时不再要求 `strategies` 非空。见 [doc/strategy-runtime.md](strategy-runtime.md) §9.10。

### 11.1 解析流程

1. `yaml.safe_load(text)` 得到纯数据树（仅 map/list/str/int/float/bool/null）。语法错误 → `ConfigError("YAML parse error at line L, column C")`：只报行列号，不含 PyYAML 的问题描述与源行片段（该行可能是口令）。
2. **在树上** 展开环境变量：只处理 **字符串标量值**（不处理键），把其中 `${ENV:NAME}` 替换为环境变量原文；不重新解析 YAML，因此口令中的 `#`、`:`、`"`、`*`、`!` 等字符不会破坏结构；变量缺失 → `ConfigError("missing env NAME")`（不输出值）。策略口令同样经此注入，例如 `secret: "${ENV:QGW_STRAT_ALPHA1_SECRET}"`。
3. `msgspec.convert(tree, GatewayConfig, strict=True)`：所有 Struct `forbid_unknown_fields=True`、`frozen=True`；`northbound`（§20）与 `strategies` 为已定义段（二者内部的未知键同样拒绝，`strategies.<id>.can_trade` 无默认值、缺失即错）；其余未知键（含旧版 `shared_token`、`admin`、`strategy_channels`）一律拒绝。schema 错误 → `ConfigError("config schema error at <字段路径>: expected <类型>, got <类型>")`（或 `missing required field '<键>'` / `unknown field`），只含字段路径、键名与期望类型，从不含取值；映射键只在为短标识符（≤ 31 字符，任何合法口令都更长）时出现在路径或"未知键"说明中。
4. 交叉校验（§11.3），金额字符串转 e4；`load_config_text(text, *, env=None, platform=None)` 的 `platform` 缺省为 `sys.platform`（测试以 `"win32"`/`"linux"` 覆盖两个平台的校验分支）。

**错误不回显输入**（D22）：步骤 1、3 的 `ConfigError` 在 `except` 块之外以 `from None` 抛出，`__cause__` 与 `__context__` 均为 `None`，不携带可能含源文本的异常链；交叉校验消息只含字段路径、主体标识（Agent/策略/账户 ID）与键名，从不回显取值（含口令、URL、地址与资金号）。加载发生在任何日志过滤器安装之前，因此不依赖过滤器；进程入口只打印 `str(exc)`、不打印回溯。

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
accounts:                                  # 逻辑 account_id -> 四元组（provider 继承自 agent；亦可在 Workbench 审批写入 gateway.db 覆盖层，重启生效）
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
northbound:                                # 北向（策略接入）；省略本段或 listeners: [] 即不启用
  # gateway_id: "qgw-1"                    # 缺省 "qgw-" + node_id；^[A-Za-z0-9_.-]{1,64}$
  listeners:
    - url: "tcp://127.0.0.1:7201"          # 跨平台本机明文（只允许回环字面量；示例中唯一启用的监听）
    # - url: "tls://10.8.0.5:7443"         # 局域网直连：显式启用，证书路径按部署替换
    #   exposure: lan                      # tls/wss/带 proxy 的 ws 必填 lan | wan
    #   tls:
    #     cert_file: /etc/qgw/tls/server.crt
    #     key_file: /etc/qgw/tls/server.key  # POSIX：属主为运行用户或 root，至多 0640
    #     client_auth: optional              # none | optional | required（≠ none 时 client_ca_file 必填）
    #     client_ca_file: /etc/qgw/tls/clients-ca.crt
    #     crl_file: ""                       # 非空要求 client_auth ≠ none
    #     min_version: TLSv1_3               # TLSv1_2 仅允许 exposure: lan
    #     require_alpn: true
    #   tuning: {sndbuf: 262144, lo_write_watermark: 65536, hi_write_watermark: 1048576}
    # - url: "unix:///run/qgw/nb.sock"     # 仅 Linux/POSIX（win32 加载即拒绝）；父目录 0750 属 qgw 用户
    #   unix: {mode: "0600", allowed_uids: []}   # mode 不得含 other 位
    # - url: "npipe://./pipe/qgw-nb"       # 仅 Windows；npipe 段沿用 agent_listen.npipe 结构
    #   npipe: {sddl: ""}
    # - url: "wss://0.0.0.0:8443/qgw"      # 公网直连：exposure wan 强制 mTLS + TLS1.3，禁止 proxy
    #   exposure: wan
    #   tls: {cert_file: /etc/qgw/tls/server.crt, key_file: /etc/qgw/tls/server.key,
    #         client_auth: required, client_ca_file: /etc/qgw/tls/clients-ca.crt}
    #   tuning: {sndbuf: 65536, lo_write_watermark: 16384}
    # - url: "ws://127.0.0.1:7280/qgw"     # 同机反向代理上游（proxy 只允许在回环 ws:// 监听）
    #   exposure: wan
    #   proxy:
    #     trusted: ["127.0.0.1/32", "::1/128"]   # 非空且全为回环 CIDR
    #     secret: "${ENV:QGW_PROXY_SECRET}"     # 规则同策略口令，且与全部 Agent/策略口令两两不同
    #     cert_files: ["/etc/caddy/certs/gw.example.com.crt"]   # ≤ 4 个边缘证书
    #   ws: {allowed_origins: [], max_handshake_bytes: 8192}
    # - url: "zmq+tcp://0.0.0.0:7211"      # ZMQ 会话通道（需 nb-zmq extra；非回环强制 CURVE + lan|wan）
    #   exposure: lan
    #   zmq:
    #     curve:
    #       public_key_file: /etc/qgw/curve/server.pub
    #       secret_key_file: /etc/qgw/curve/server.key
    #     sndhwm: 1000
    #     rcvhwm: 1000
    #     heartbeat_ivl_ms: 1000
  # quote_channel:                         # 可选 split 行情通道（XPUB，仅 zmqpub+tcp；非回环强制 CURVE）
  #   url: "zmqpub+tcp://0.0.0.0:7311"
  #   exposure: lan
  #   curve:
  #     public_key_file: /etc/qgw/curve/quote.pub
  #     secret_key_file: /etc/qgw/curve/quote.key
  #   sndhwm: 10000
  #   hb_interval_ms: 1000
  #   max_subscribers: 256
  codec_preference: [msgpack, json]
  hb_interval_ms: 1000                     # [200, 10000]
  hb_timeout_ms: 10000                     # [3 × hb_interval_ms, 120000]
  auth_timeout_ms: 5000                    # [1000, 30000]，自 accept 起
  preauth_max_frame_bytes: 16384           # [4096, 65536]
  max_frame_bytes: 1048576                 # [65536, 33554432]（入站）
  limits:
    local:  {max_total_connections: 64,  max_preauth_connections: 16, max_connections_per_source: 16}
    remote: {max_total_connections: 256, max_preauth_connections: 32, max_connections_per_source: 8,
             max_preauth_per_listener: 16}
  auth_fail_ban: {max_failures: 5, window_s: 60, ban_s: 300, max_tracked_sources: 16384}
  duplicate_probe_timeout_ms: 1500         # ≥ hb_interval_ms + 500
  flap: {max_replacements: 3, window_s: 30, quarantine_s: 60}
  session: {max_inflight_rpcs: 64, max_inflight_priority_rpcs: 16, rpc_rate_per_s: 200, rpc_burst: 400,
            priority_rate_per_s: 50, priority_burst: 100, hi_queue_max_bytes: 16777216, lo_max_keys: 10000,
            replay_hi_watermark_bytes: 1048576, replay_batch_max_bytes: 1048576,
            inbound_frames_per_turn: 256, inbound_bytes_per_turn: 1048576,
            inbound_misc_rate_per_s: 100, inbound_misc_burst: 200, close_flush_timeout_ms: 1000}
  frame_cache_max_bytes: 16777216
  agent_bound: {light_concurrency: 8, heavy_concurrency: 2}
  min_account_refresh_ms: 1000
  account_status_reconcile_s: 5            # [1, 60]
  account_status_refresh_s: 30             # [5, 300]
  startup_disconnect_grace_s: 30
  tls_reload_check_s: 60                   # 0 = 关闭轮询（SIGHUP/API 仍可用）
  tls_reload_timeout_s: 10
strategies:                                # 北向调用方；northbound.listeners 非空时至少一个；strategies: {} 合法
  alpha1:                                  # ^[A-Za-z][A-Za-z0-9_.-]{0,63}$，wb_ 前缀保留给 Workbench
    secret: "${ENV:QGW_STRAT_ALPHA1_SECRET}"  # tools/gen_token.py 生成；^[A-Za-z0-9_-]{43,256}$ 且 ≥ 16 种字符
    allowed_accounts: [htsc_stock_01, htsc_credit_01]
    can_trade: true                        # 必填，无默认
    observe_all: false
    allowed_ips: ["127.0.0.1/32", "::1/128", "local"]   # null = 不限；local 只匹配 unix/npipe；可加 "10.8.0.0/24"
    tls_client_cert_sha256: []             # 非空即强制经验证客户端证书且指纹（64 位小写十六进制）匹配
    zmq_curve_public_keys: []              # 非回环 ZMQ 会话 / CURVE 行情通道允许的 40 位 Z85 公钥（跨策略唯一）
    cancel_on_disconnect: false            # true 要求 can_trade: true
    disconnect_grace_ms: 3000              # [500, 600000]
    duplicate_session: reject              # reject | replace
    max_quote_symbols: 2000                # [0, 20000]
    allow_download: false
    allow_account_catalog: false           # 只读账户目录（get_account_mappings / get_discovered_accounts），建议仅授予 can_trade: false 的独立主体
```

示例只启用本机 `tcp://127.0.0.1:7201`（无机器相关文件路径，Linux 与 Windows 均可加载并启动）；`tls`/`unix`/`npipe`/`wss`/受信代理 `ws` 以注释给出，启用时按部署替换证书路径与口令环境变量（`unix` 仅 POSIX，`npipe` 仅 Windows）。加载示例需注入 `QGW_AGENT_HTSC01_TOKEN`、`QGW_AGENT_GJ01_TOKEN` 与 `QGW_STRAT_ALPHA1_SECRET`。北向各段语义见 §20.2–§20.7。

### 11.3 交叉校验

`node_id` 匹配 `^[0-9A-Z]$`；每个 `auth_token` ≥32 字符且全局互不相同；逻辑 `account_id` 匹配 `^[a-z0-9_]{1,32}$`；`(provider, broker_account_id, account_type)` 全局唯一；同一 Agent 内同一资金号只能出现一种类型；账户引用的 Agent 必须存在；`remark_max_len ≥ 11`；`agent_listen.endpoints` 只接受 `tcp`/`npipe`（北向 `tls`/`ws`/`wss`/`unix` 出现即错）；`zmq+*` 端点已移除，配置即报错，`agent_listen.zmq_allow_ips` 不再是合法键；`npipe://` 端点为规范形且管道名大小写不敏感去重，`agent_listen.npipe` 取值在范围内（§3.10.1）；`trading_hours` 格式正确且不重叠；`grace_ms ≥ 2 × requery_ms`；风控账户键必须是已配置的逻辑账户；金额字符串为非负十进制且 ≤4 位小数；`quotes.source_agents` 必须存在。

**北向监听（`northbound.listeners`，D6/D19，纯结构校验；文件存在性、权限与端口占用在 `start()` 时检查）**：

- scheme 白名单 `NB_SCHEMES = {unix, npipe, tcp, ws, tls, wss, zmq+tcp}`；非 `zmq+tcp` 的 `zmq+*` 变体（如 `zmq+ipc`、`zmqpub+tcp` 出现在 `listeners`）→ `ConfigError`；其他 scheme 拒绝。`northbound.quote_channel.url` 只接受 `zmqpub+tcp`。配置了任何 ZMQ 端点但未安装 `pyzmq` 时报 `ConfigError("... nb-zmq")`。
- 服务端 host 必须是规范 IP 字面量（`str(ip_address(h)) == h`）：拒绝主机名（含 `localhost`）、`127.1`/前导零、非规范 IPv6、IPv4 映射、zone、userinfo；`ws`/`wss` 路径匹配 `^/[A-Za-z0-9._~/-]{0,127}$` 且无 `.`/`..`/空段；`zmq+tcp`/`zmqpub+tcp` 不得带路径。明文 `tcp`/`ws` 与未配置 `curve` 的 ZMQ 端点只允许 `127.0.0.0/8` 或 `::1`（无逃生开关）。
- `exposure`：`tls`/`wss`、带 `proxy` 的 `ws`、非回环 `zmq+tcp` 与非回环 `quote_channel` 必填 `lan`/`wan`；其余监听与回环 ZMQ 恒 `local`（显式写 `lan`/`wan` 即错，写 `local` 允许）。`wan` 的 `tls`/`wss` ⇒ `tls.client_auth: required` 且 `tls.min_version: TLSv1_3`；非回环 ZMQ 端点必须配置 `curve`（`public_key_file`/`secret_key_file` 非空且合法路径）；`tls`/`wss` 必须有 `tls` 段且 `cert_file`/`key_file` 非空；`client_auth ∈ {none, optional, required}`，≠ `none` ⇒ `client_ca_file` 非空；`crl_file` 非空 ⇒ `client_auth ≠ none`；`min_version ∈ {TLSv1_2, TLSv1_3}`。
- 段落归属：`tls` 只在 `tls`/`wss`，`ws` 只在 `ws`/`wss`，`proxy` 只在 `ws`（因此 `tls`/`wss`/`tcp` 带 `proxy` 即错），`unix` 只在 `unix`，`npipe` 只在 `npipe`（沿用 `agent_listen.npipe` 结构与范围），`zmq` 只在 `zmq+tcp`（`sndhwm`/`rcvhwm ∈ [1, 1000000]`、`heartbeat_ivl_ms ∈ [100, 30000]`），`tuning` 只在 `tcp`/`tls`/`ws`/`wss`。`quote_channel`：`hb_interval_ms ∈ [200, 10000]`、`sndhwm ∈ [1000, 1000000]`、`max_subscribers ∈ [1, 2048]`。
- `proxy.trusted` 非空且每项为回环 CIDR（`127.0.0.0/8` 内或 `::1/128`，拒绝映射地址）；`proxy.secret` 必填且满足策略口令规则；`proxy.cert_files` ≤ 4 项且非空路径。`ws.max_handshake_bytes ∈ [2048, 65536]`，`ws.allowed_origins` ≤ 64 项可打印 ASCII。
- `unix`：win32 上加载即拒绝（提示改用 `npipe://`）；URL 路径为绝对路径、≤ 92 字节（§20.3）；`unix.mode` 匹配 `^0?[0-7]{3}$` 且无 other 位；`allowed_uids` 为非负 uid。
- `tuning`：`sndbuf ∈ [16384, 8388608]`，`lo_write_watermark ∈ [1024, 16 MiB]`，`hi_write_watermark ∈ [lo_write_watermark, 64 MiB]`。
- **端点冲突**：`agent_listen.endpoints` 与北向 TCP 类监听及行情发布端（`tcp`/`tls`/`ws`/`wss`/`zmq+tcp`/`zmqpub+tcp`）按 `(地址族, 端口)` 比较，同端口上地址相等或任一方为该族通配（`0.0.0.0`/`::`）即冲突；Agent 端点为主机名时与北向同端口一律冲突；北向内部同规则去重；端口 `0`（临时端口）不参与比较。`npipe` 名在 Agent 链路与北向之间大小写不敏感唯一；`unix` 路径唯一。南向既有端点解析不变。

**北向全局数值**：`gateway_id` 匹配 `^[A-Za-z0-9_.-]{1,64}$`（缺省 `"qgw-" + node_id`）；`codec_preference` 1–2 项、去重、⊆ `{json, msgpack}`；`hb_interval_ms ∈ [200, 10000]`、`hb_timeout_ms ∈ [3 × hb_interval_ms, 120000]`、`auth_timeout_ms ∈ [1000, 30000]`、`preauth_max_frame_bytes ∈ [4096, 65536]`、`max_frame_bytes ∈ [65536, 33554432]`、`duplicate_probe_timeout_ms ∈ [hb_interval_ms + 500, 60000]`；`account_status_reconcile_s ∈ [1, 60]`、`account_status_refresh_s ∈ [5, 300]`；`auth_fail_ban`、`flap`、`agent_bound`（各 `[1, 64]`）、`min_account_refresh_ms ∈ [0, 60000]`、`startup_disconnect_grace_s ∈ [0, 3600]`、`tls_reload_check_s ∈ [0, 86400]`（0 = 关闭轮询）、`tls_reload_timeout_s ∈ [1, 300]` 为正的有界值；会话令牌桶速率 > 0、突发与在途上限 ≥ 1。

**资源区间与依赖**（保证 D13/D16 的上界）：每个池 `max_preauth_connections ≤ max_total_connections`、`max_connections_per_source ≤ max_total_connections`；`remote.max_preauth_per_listener ≤ remote.max_preauth_connections`；`local.max_total_connections + remote.max_total_connections ≤ 2048`；`max_frame_bytes ≤ session.hi_queue_max_bytes`；`replay_hi_watermark_bytes + replay_batch_max_bytes ≤ hi_queue_max_bytes / 2`（二者各 ≥ 65536）；`frame_cache_max_bytes ∈ [replay_batch_max_bytes, 1 GiB]`；`lo_max_keys ∈ [100, 16384]`；`inbound_bytes_per_turn ∈ [65536, max(max_frame_bytes, 1048576)]`、`inbound_frames_per_turn ∈ [16, 4096]`；`hi_queue_max_bytes ∈ [1 MiB, 256 MiB]`。

**策略（`strategies.<strategy_id>`）**：省略 `northbound` 或 `listeners: []` ⇒ 北向不启用，`strategies: {}` 合法；`listeners` 非空 ⇒ `strategies` 非空。`strategy_id` 匹配 `^[A-Za-z][A-Za-z0-9_.-]{0,63}$` 且不以 `wb_`（大小写不敏感，Workbench 保留）开头；`secret`、`allowed_accounts`、`can_trade` 必填；`secret` 与 `proxy.secret` 匹配 `^[A-Za-z0-9_-]{43,256}$` 且 ≥ 16 种字符（格式只是启发式门槛，口令必须由 `tools/gen_token.py` 等密码学安全随机源生成）；**全部 Agent `auth_token`、策略 `secret` 与 `proxy.secret` 两两不同**（消息只指明两个持有者，如 `strategies.alpha1.secret must differ from agents.htsc-01.auth_token`）；`allowed_accounts` 非空、无重复且均为已配置逻辑账户；`allowed_ips` 为 `null`（不限）或 CIDR（主机位为零）/`local` 列表；`tls_client_cert_sha256` 各项为 64 位小写十六进制；`zmq_curve_public_keys` 各项为 40 位 Z85 公钥、列表内无重复且跨策略唯一（错误消息不回显公钥）；`cancel_on_disconnect: true` ⇒ `can_trade: true`；`disconnect_grace_ms ∈ [500, 600000]`、`duplicate_session ∈ {reject, replace}`、`max_quote_symbols ∈ [0, 20000]`。可选项缺省：`observe_all: false`、`allowed_ips: null`、`tls_client_cert_sha256: []`、`zmq_curve_public_keys: []`、`cancel_on_disconnect: false`、`disconnect_grace_ms: 3000`、`duplicate_session: reject`、`max_quote_symbols: 2000`、`allow_download: false`、`allow_account_catalog: false`。`QGW_WEB_TOKEN` 与上述口令的冲突在 Workbench 启动时校验。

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

> **v3 变更（R7.4，已实施 B1）**：「同一份 YAML 与同一个 `gateway.db`」仍然成立，策略与分账配置的契约由 YAML 移至 v3 表与版本 JSON（只用 `INTEGER`/`TEXT`）。

### 12.1 冻结范围

未来以 Rust（`tokio + serde_json/rmp-serde + rusqlite`）重写中心 Gateway 时，**大 QMT Agent 与（〔P2+〕）策略端零改动**、**同一份 YAML 与同一个 `gateway.db` 直接复用**。为此冻结三类契约：线协议（§4.1 硬规则 + 本章 DTO）、配置（§11，纯 YAML 数据树 + 显式单位）、持久化（§7.2 DDL，只用 `INTEGER/TEXT`，JSON 列为 UTF-8 文本）。

北向（策略接入）线协议同属冻结范围（§20.8–§20.9）：统一信封与 `own`、严格入站解码（深度 ≤ 32、任意深度重复键拒绝）、握手帧与规范转录 `T_c`/`T_s`（逐字节）、`bye` 原因组合、RPC 方法目录与全部北向 DTO。北向 DTO 位于 `qmt_gateway.domain.nb_wire`，其语言中立 JSON Schema（`northbound/nb_wire.schema.json`，由 `msgspec.json.schema_components()` 生成）是结果键、类型、必填/可选、默认值、`null` 可否、整数上下界与枚举值域的唯一权威；删除、改名或改变已有字段的类型与语义属破坏性变更，须提升协议版本，新增可选字段与新增 `t` 为兼容变更。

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
| `northbound/frames/*.json`、`*.msgpack` | 北向会话期成对样本：事件帧（含 `own`/`pseq`）、`quote`、`account_status`、`replay_done`、`resync`、双向 `hb`、全部 `bye` 组合、29 个 RPC 方法各一对请求/成功响应、截断的 `cancel_all`、服务端发起的 `sys.ping`、典型错误应答（`data` 形状） |
| `northbound/handshake/*` | 握手帧 JSON 正向样本（含真实 `proof`/`server_proof`）与必须得到 `E_BAD_FRAME` 的负向样本（MessagePack 握手帧、任意深度重复键、33 层嵌套） |
| `northbound/manifest.json` | 每个北向帧样本的方向、`t`/`m`、`p` 与 `e.data` 的 schema 类型名、期望结果 |
| `northbound/nb_auth_vectors.json` | 握手转录与证明（`K`、`params`、`T_c`、`proof`、`T_s`、`server_proof`）：全部转录字段单点变异、`null`≡省略、空纪元、`-1`/`-2` 游标、两个合成通道绑定候选、base64url 正负例（含非零尾比特） |
| `northbound/ws_vectors.json` | RFC 6455 示例帧（掩码、分片、控制帧、126/127 长度头）、关闭帧、`Sec-WebSocket-Accept` 与 101 响应 |
| `northbound/nb_wire.schema.json` | 全部北向线上类型的语言中立 JSON Schema（含嵌套复用的领域类型、方法与消息索引、错误 `data` 索引） |
| `northbound/README.md` | 北向向量的比对方式与 schema 用法 |

Python 实现必须对这些向量逐字节（JSON 按字段集合与取值、msgpack 按解码后结构）通过；未来 Rust 实现以同一目录作为零侵入回归基线。北向向量区分两种比对：转录、证明、base64url 与 WebSocket 成帧**逐字节**比对；常规 map 帧（JSON 与 MessagePack）按解码后的结构（键集合与取值）比对，不要求键序或整数宽度一致。向量中的通道绑定数据全部是合成字节（固定标签的 SHA-256），目录内不含任何证书或私钥（`T-NB-STA-04`）。`tools/gen_golden_vectors.py` 确定性生成全部文件（`sample.db` 的 `meta.db_uuid` 固定），重复运行不产生任何差异；`nb_wire.schema.json` 与 DTO 生成结果逐字节一致由 `T-NB-CON-08` 守护。

---

## 13. 后续阶段（Phase 2+）架构设计预留

本章内容 **本期不编码、不引入依赖**，只固化接口与约束，保证后续接入不需要重构 Phase 1 代码（Phase 1 核心服务已经去会话化，§7.4、§10）。

### 13.1 预留总览

| 组件 | 复用的 Phase 1 能力 | 新增依赖 |
|---|---|---|
| FastAPI 管理与调试面（§13.2） | `GatewayService` 全部方法、`CallerContext`、`GatewayError` | `fastapi`、`uvicorn` |
| 北向策略接入层（Phase 2C，已移至 §20） | `EventBus.attach`（§7.7）、`QuoteSink`、`DualPriorityScheduler`、传输层 SPI、协议层信封 | 无（UDS/TLS/WebSocket 均用标准库；`websockets`/`cryptography` 仅 dev） |
| 北向客户端 SDK（Phase 2C，§20.11） | 协议层、传输层 SPI、DTO | 无（`msgspec` 已是运行时依赖） |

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

### 13.3 策略接入层（已移至 §20）

原 Phase 2+ 策略接入层草案（`hello` 握手、通道模式、策略消息目录、断线策略、SDK 接口与预留配置键）已整体作废，由 Phase 2C 北向设计取代，以 §20「北向协议层与传输层」为准：传输与端点暴露见 §20.1–§20.7，鉴权握手（服务端先发质询、全字段双向 HMAC、口令永不上线）见 §20.8，会话、消息目录与事件补发见 §20.9，断线策略、配置与运行时见 §20.10，客户端 SDK 见 §20.11，北向 ZMQ 主通道与 `split` 行情通道（可选 extra `nb-zmq = ["pyzmq>=26"]`）见 §20.12。原 `T2-HUB-*`/`T2-CH-*`/`T2-SDK-*`/`T2-DSC-*` 预留测试族由 `T-NB-*`（§17.9）取代；`T2-API-*` 仍随 §13.2 管理面预留。

---

## 14. 可观测性（Phase 1）

* **日志**：JSON 行（`ts_us, level, comp, event, account_id, agent_id, order_uid, client_order_id, broker_tag, seq, aseq …`）；订单全生命周期以 `order_uid` 串联；`logging.Filter` 屏蔽口令等敏感字段；Agent 侧 `QueueHandler` 异步落盘，M 线程不做文件 I/O。Gateway 侧脱敏为终态文本过滤器（`qmt_gateway/redaction.py`，D22）：敏感集合 = Agent `auth_token`、策略 `secret`、`proxy.secret` 及各策略派生密钥 `K` 的 hex/base64url 形式；先渲染 `msg % args`、异常堆栈与 `stack_info` 再替换为 `***` 并写回；`GatewayApp.start()` 无论 `logging.dir` 是否为空都挂到根 logger、`qmt_gateway` 与 `qmt_gateway.*` 子 logger 的全部 handler 及 `logging.lastResort`，`stop()` 末步逐对移除；两个进程入口在配置加载后另装进程级过滤器，Web 入口在 uvicorn 配置日志后调用 `refresh_log_redaction()` 覆盖后加的 handler；JSON 格式器只输出固定字段（含脱敏后的 `exc`/`stack`）；`AlertSink` 保存前递归脱敏 `msg`/`data`。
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
* 防火墙：7101 只允许 QMT 主机 IP；**Agent 链路**（Gateway↔`qmt_agent`）不内建 TLS，跨网段请用 WireGuard 等隧道承载（本条不因北向变更而改变）。
* 北向（策略侧）跨主机接入与 Agent 链路无关，必须加密：局域网直连 `tls://`、公网直连 `wss://`（强制 mTLS + TLS1.3）或同机边缘代理终止 TLS 后经回环 `ws://` 上游，见 §20.4 与 §20.6；安全基线见 §15.4。
* 时间：各机 NTP 同步仅影响日志对齐；正确性不依赖跨机时钟（TTL 用 Agent 本地单调钟，宽限期用 Gateway 时钟）。

### 15.2 拓扑 B：纯单机 Windows

* 不需要安装第三方服务包装器（无需 NSSM）。由于大 QMT 本身必须运行在已登录的交互式桌面会话中（§15.3），Gateway 推荐通过 Windows 自带的**任务计划程序**（`schtasks /SC ONLOGON /IT`）或「启动」文件夹（`shell:startup`）快捷方式随同一 QMT 用户登录启动，Agent 连 `tcp://127.0.0.1:7101` 或同机 `npipe://./pipe/qgw`（DACL 天然匹配同一登录用户）。
* Gateway 使用默认 Proactor 事件循环；npipe 的反应器线程不依赖事件循环类型。
* 信号：Windows 无 `loop.add_signal_handler`，以 `signal.signal(SIGINT/SIGBREAK, h)` + `loop.call_soon_threadsafe(stop_event.set)` 优雅停止（交互式控制台按 `Ctrl+C` 触发 `SIGINT`）。

```powershell
# 方式 A（推荐）：Windows 自带任务计划程序，随 QMT 交互式用户登录自动启动
schtasks /Create /SC ONLOGON /RU <QMT_USER> /IT /TN qmt-gateway `
  /TR "C:\qgw\gateway\.venv\Scripts\python.exe -m qmt_gateway -c C:\qgw\gateway\gateway.yaml"
# 如需同时启用 Web Workbench，可将命令替换为：
#   C:\qgw\gateway\.venv\Scripts\qmt-gateway-web.exe -c C:\qgw\gateway\gateway.yaml
# 也可直接将同一命令做成快捷方式放入 shell:startup（「启动」文件夹）。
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

口令仅经环境变量注入、每主体独立且互不相同（INV-15）；DB 文件 0600；日志脱敏；Agent 账户集合精确校验（防误登账户串单）；跨机 TCP 由防火墙或 WireGuard 限制访问，并保留鉴权失败封禁；预鉴权连接数与单 IP 连接数受限（§3.6）。

**北向基线（Phase 2C，§20）**：

* **加密与暴露**（INV-16）：明文 `tcp`/`ws` 只允许回环字面量；跨主机一律 `tls://`/`wss://` 或同机边缘终止 TLS。TLS1.3 为默认且是 `exposure: wan` 的唯一选择；TLS1.2（仅 ECDHE+AEAD 套件）只允许 `exposure: lan` 显式开启。`exposure: wan` 强制 `client_auth: required`（mTLS）；`lan` 可选 `none|optional|required`；`client_auth ≠ none` 须配 `client_ca_file`，吊销用 `crl_file`（要求 `client_auth ≠ none`）。公网可达主机上的直连监听必须声明 `wan` 并配合网络 ACL。
* **口令与代理口令生成**：策略口令用 `uv run python tools/gen_token.py -n 1`；同机代理口令（`proxy.secret`，经 `X-QGW-Proxy-Secret` 携带）同样须高熵且与全部 Agent/策略口令两两不同，例如 `python -c "import secrets;print(secrets.token_urlsafe(32))"`，以环境变量（如 `QGW_PROXY_SECRET`）注入 Gateway 与边缘代理，永不写入仓库。
* **证书生成**：所有证书与私钥都输出到**仓库外**目录（下例 `$HOME/qgw-pki`；生产建议 `/etc/qgw/tls`，属 Gateway 运行用户、`0700`），仓库中永不出现私钥（`T-NB-STA-04` 扫描全部已跟踪文件）。EC P-256、服务端 SAN 含 `127.0.0.1`、`::1`、`localhost`（按实际主机名/IP 追加）：

```bash
PKI="$HOME/qgw-pki"                      # 仓库外；生产可用 /etc/qgw/tls
mkdir -p "$PKI" && chmod 700 "$PKI" && cd "$PKI"
umask 077
# 1) 私有 CA（同时作为 mTLS 客户端 CA）
openssl req -x509 -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout ca.key -out ca.crt -days 3650 -subj "/CN=qgw-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
# 2) 服务端证书
printf '%s\n' "basicConstraints=critical,CA:FALSE" "keyUsage=critical,digitalSignature" \
  "extendedKeyUsage=serverAuth" "subjectAltName=IP:127.0.0.1,IP:::1,DNS:localhost" > server.ext
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout server.key -out server.csr -subj "/CN=qgw-server"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 825 -sha256 -extfile server.ext
# 3) 客户端证书（mTLS，每个策略一张）
printf '%s\n' "basicConstraints=critical,CA:FALSE" "keyUsage=critical,digitalSignature" \
  "extendedKeyUsage=clientAuth" > client.ext
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout client.key -out client.csr -subj "/CN=alpha1"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 825 -sha256 -extfile client.ext
# 4) 权限与核对
chmod 600 ca.key server.key client.key && chmod 644 ca.crt server.crt client.crt
openssl verify -CAfile ca.crt server.crt client.crt
# 客户端证书指纹（strategies.<id>.tls_client_cert_sha256 / SDK 钉扎用，64 位小写十六进制）
openssl x509 -in client.crt -outform DER | sha256sum | cut -d' ' -f1
```

`ca.key` 只用于签发，签发完成后应离线保存，不放在 Gateway 主机。按上述命令生成的材料已以 `T-NB-TLS-06` 同等流程核对：`tls://127.0.0.1` 监听（`client_auth: required`）接受 TLS1.3 + ALPN `qgw-nb/1` 的 mTLS 客户端、拒绝最高版本为 TLS1.2 的客户端。

* **私钥权限**：POSIX 上 `key_file` 须属 Gateway 运行用户或 root 且至多 `0640`（`(st_mode & 0o037) == 0`，推荐 `chmod 600`），否则启动 `ConfigError`、重载 `TLS_RELOAD_FAILED`。Windows 不做模式检查，依赖 NTFS ACL，基线为"关闭继承，只保留 SYSTEM、Administrators 与 Gateway 服务账号"：

```powershell
$key = "C:\qgw\tls\server.key"           # 仓库外目录
icacls $key /inheritance:r
icacls $key /grant:r "*S-1-5-18:(R)" "*S-1-5-32-544:(F)" "$env:COMPUTERNAME\qgw-svc:(R)"   # SYSTEM、Administrators、服务账号
icacls $key                              # 核对：只剩上述三项，无 Users/Everyone/Authenticated Users
```

* **证书轮换与吊销**：多文件更新经版本化目录符号链接原子切换（§20.4）；常规轮换 `kill -HUP <pid>` 或等待 `tls_reload_check_s`；吊销按"更新 CRL → `reload_tls(revoke_inflight=True)` → `close_sessions(client_cert_sha256=…)` → 新 CRL 覆盖后 `clear_revoked(...)`"顺序处置。
* **反向代理**：只支持同机边缘（Nginx/Caddy）终止 TLS 后经回环 `ws://` 上游，边缘必须覆盖写单项 `X-Forwarded-For` 并携带 `X-QGW-Proxy-Secret`；示例与受支持拓扑见 §20.6。
* **UDS**：套接字父目录专用（推荐 `/run/qgw`，`0750` 属运行用户），默认套接字权限 `0600`，可用 `unix.allowed_uids` 进一步限定对端 uid（§20.3）。
* **CURVE 密钥生成与撤销（ZMQ 北向）**：安装 `nb-zmq` extra 后，在**仓库外**目录（如 `/etc/qgw/curve` 或 `$HOME/qgw-curve`）用 `tools/gen_curve_keypair.py` 生成 Z85 公私钥对（私钥固定 `0600`，标准输出只打印公钥，拒绝写入仓库目录）；仓库中同样严禁任何 CURVE 证书私钥段（`T-NB-ZMQ-03`）：

```bash
uv run --extra nb-zmq python tools/gen_curve_keypair.py --out-dir "$HOME/qgw-curve" --name server
uv run --extra nb-zmq python tools/gen_curve_keypair.py --out-dir "$HOME/qgw-curve" --name alpha1
```

  将 `alpha1.pub` 的 40 字符 Z85 公钥填入 `strategies.alpha1.zmq_curve_public_keys`。CURVE 密钥撤销需更新配置后重启 Gateway；紧急处置先执行 `close_sessions(strategy=...)` 再配合防火墙隔离。

### 15.5 运维手册：数据库备份恢复、降级后再升级与事件纪元轮换

数据库真实路径（`database.path` 解析最终符号链接后）旁的 `<real_db_path>.lock` 是生命周期锁文件（运行期间被 Gateway 独占，勿删除；它不含数据，不必备份）。第二个 Gateway 或轮换工具在 Gateway 运行或启动期间一律以"database is in use"失败，不触碰数据库。

**备份**：停机时复制 `gateway.db`（先确认已无 `-wal` 残留，或连同 `-wal`/`-shm` 一并复制）；在线备份用 `sqlite3 gateway.db ".backup /backup/gateway-YYYYMMDD.db"`。

**从备份恢复（必须轮换纪元）**：旧快照与其事件序号守卫自洽，启动守卫无法识别；若不轮换，客户端持有的较新游标会在旧快照上静默跳过事件（这是"忘记轮换"的残余风险，只能由本流程消除）。步骤：

```bash
systemctl stop qmt-gateway                                   # Windows：在 Gateway 控制台按 Ctrl+C 优雅停止
cp /backup/gateway-YYYYMMDD.db /var/lib/qgw/gateway.db       # 同时删除目标处遗留的 gateway.db-wal / -shm
uv run python tools/rotate_seq_epoch.py /var/lib/qgw/gateway.db   # 退出码 0 才继续
systemctl start qmt-gateway
```

**降级到不含北向的旧版本后再升级**：旧版本的裁剪会删除 head 行、重启后从 `seq=1` 重编，或无视 `ev_low` 删除下界以上的行。再次升级时启动以 `ConfigError: event sequence guard mismatch: run tools/rotate_seq_epoch.py` 拒绝（任何北向客户端连上之前 fail-closed）；停机状态下执行同一工具后再启动。旧版本只追加、未裁剪时守卫自动通过并更新，不需要轮换。

**工具行为**（`tools/rotate_seq_epoch.py <db>`）：持锁后在单个 `BEGIN IMMEDIATE` 事务内逐账户重算保留下界 `ev_low' = max(s, min(L, head + 1))`、重写 `seq_head:*` 与 `nb_seq_guard`、删除 `meta.db_uuid`，并在提交前复验守卫；从不删除事件行。输出逐账户一行 `<acc>: head=<head> ev_low <原值|-> -> <新值> no_longer_replayable=<n>`（`n` 为因下界上移而不可再补发的条数，非零时提示受影响策略以快照/查询对账）。退出码：`0` 成功；`2` 文件不存在或不是 Gateway 数据库；`3` 数据库被占用（先停 Gateway）；`4` 复验失败已回滚（数据库与纪元均未改变，保留现场并上报）。下次启动生成新纪元：旧纪元游标的客户端收到纪元 `resync{head+1}` 后只推送新事件，`earliest`（游标 0）客户端从新下界起补发。

---

## 16. 性能预算（设计目标值，待 T-PERF / T-NB-PERF 真机/基准验证）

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

### 16.1 北向性能冒烟（`T-NB-PERF-01..03`，Phase 2C）

用例 `tests/perf/test_nb_perf.py`（`pytest -m perf -k nb_perf -s` 打印指标与测量边界）。**条件**：`GatewayService` + 北向 Hub（FakeClock、无 ticker，排除心跳/定时器干扰）+ 脚本化 Agent + 原始协议测试客户端（`tests/helpers/nb_client.py`，非 SDK）同进程、同一 asyncio 事件循环（默认 `_UnixSelectorEventLoop`，非 uvloop），经真实回环套接字通信——RTT 含两端 CPU、不含跨进程调度。**参考机实测**（2026-12-08）：AMD Ryzen 9 9900X（12C/24T）、Linux 7.0 x86_64、CPython 3.12.3、ext4/NVMe；区间为 6 次顺序运行与 4 进程并发运行的范围。目标值即 CI 断言阈值，取实测最差值的 3–5 倍（冒烟防回归，不是基准测试）。

| ID | 指标 | 目标值（= 断言） | 参考机实测 | 测量边界 |
|---|---|---|---|---|
| T-NB-PERF-01 | 回环 `sys.ping` RTT p99（客户端发起：D17 优先通道、任何会话可调；D12 的服务端探测只在重复会话交接时出现，帧对相同、方向相反），预热 200 次后顺序 3000 次/传输 | `unix`、`tcp` 各 < 0.3 ms | `unix` p50 0.038 / p99 0.050–0.071 ms；`tcp` p50 0.040 / p99 0.055–0.073 ms；其中服务端份额 p99 0.016–0.024 ms | 客户端编码 `rpc_req` → 客户端 `on_frame` 解出对应 `rpc_resp`（同一 loop） |
| T-NB-PERF-02 | `tls`（mTLS、TLSv1.3）`place_order` 网关内开销 p99，预热 100 单后顺序 1000 单，脚本化 Agent 并发回执 | < 1.5 ms（与上表"服务调用 → passorder p99 ≤1.5ms"一致） | p50 0.16 / p99 0.28–0.44 ms；其中北向自身（扣除 `GatewayService.place_order`）p50 0.035 / p99 0.07–0.10 ms，门面 p99 0.22–0.32 ms | 入站 `rpc_req` 信封解码完成（`NbRpcDispatcher.on_request` 入口）→ `rpc_resp` 入队（`NbSession.send` 返回）；含参数解码、检查、任务交接、OMS（校验/幂等/风控/SQLite 提交/写 Agent 链路）与结果编码；断言轮次暂停 WAL 自动检查点 |
| 〃（生产 pragma，仅报告） | 同一路径，`wal_autocheckpoint=1000` | 不断言 | p50 0.15 / p99 4.4–4.9 ms：约 1.5% 请求（约每 48 单一次）在提交路径内承担 WAL 自动检查点 fsync（单次 4.4–4.8 ms）；偶发 gen2 GC 暂停 8–27 ms | 同上 |
| T-NB-PERF-03 | 5 万事件补发吞吐：环形缓存清空（冷启动 SQL 路径，每批 ≤500 行，默认 1 MiB 补发预算），每编解码器各一次全量补发 | > 6,000 事件/s，且无漏、无重、有序 | json 22.9k–26.7k 事件/s；msgpack 45.5k–70k 事件/s | 客户端收到 `hello_ack` → 客户端解出 `replay_done`（含客户端逐帧解码） |
| 〃 | 20 会话（10 json + 10 msgpack）× 300 symbol 行情扇出的编码次数 | 每次行情更新每编解码器恰 1 次（D14） | 900 次更新 → 1800 次编码（非按会话的 18000 次），18000 帧入队；同编解码器各会话收到的字节相同；各会话收敛到每个 symbol 最新值 | `QuoteHub.ingest_rows` → `NbQuoteFanout`（`encode_envelope` 计数） |
| 〃 | 扇出同步开销（每次更新 → 20 个会话 LO 入队） | 每更新 < 0.14 ms（10 轮每轮 300 次更新均值的中位数） | 中位数 0.027–0.034 ms，最差轮 0.044 ms | `ingest_rows(300 行)` 墙钟 ÷ 300 |
| T-NB-QCH-30 | `split`（ZMQ `XPUB`）1000 会话 × 300 symbol 扇出 CPU 对比同规模 `multiplexed`（5 轮，预热 2 轮） | `split` 发布端 CPU ≤ `multiplexed` | `multiplexed` 0.770s / `split` 0.572s（0.74×，CPython 3.11.18，Ryzen 9 9900X） | `QuoteHub.ingest_rows(300 行)` × 5 轮进程 CPU 时间（`time.process_time()`）；`split` 走真实 `XPUB` 发送，`multiplexed` 走 `DualPriorityScheduler.push_lo` |

- **计时接缝**：`NbRpcDispatcher.timing_probe`（默认 `None`），非空时在 `"decoded"`（`on_request` 入口）与 `"enqueued"`（每个 `rpc_resp` 经 `NbSession.send` 入队后，含错误应答）两点回调 `probe(session, id, phase)`；生产路径每请求/应答只多一次属性判空。`nb_rpc_latency_us_p50/_p99`（D22）同样以 `on_request` 为起点，但用 Hub 时钟、在入队前取样。
- **SQLite WAL 自动检查点**：`wal_autocheckpoint=1000` 页在提交路径上同步执行检查点（`synchronous=NORMAL` 下含 fsync），持续下单时约每 48 单一次、单次约 4–5 ms（参考机 NVMe）。上表"SQLite UoW 提交 p99 300µs"在持续下单时因此不成立，北向 `place_order` 的端到端 p99 随之由检查点决定；本变更不改动存储行为，由存储层后续评估（例如由 ticker 在空闲时执行 PASSIVE 检查点）。
- **北向 HOL（估算，非验收项）**：`multiplexed` 单连接上，HI 帧前最多排着用户态 `lo_write_watermark` + 内核 `SO_SNDBUF`（+ TLS 记录缓冲），故 **HOL ≈ (`lo_write_watermark` + `sndbuf`) × 8 ÷ 链路带宽**（估算）。默认 64 KiB + 256 KiB、10 Mbps 链路约 262 ms；WAN 监听调为 `tuning: {lo_write_watermark: 16384, sndbuf: 65536}` 后约 66 ms。该式忽略内核实际缓冲（Linux 报告值为请求值的 2 倍）、TLS 记录、代理队列、已排队 HI、对端停读与重传，只作调参参考；验收只测可控边界：`T-NB-TRN-10`（LO 洪泛 + 慢读下 HI "入队 → 写入传输"进程内调度延迟 p99 < 5 ms，`tls`、`wss` 必测）。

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
| T-PKG-01 | S | `qmt_gateway.sdk` 静态 AST 传递闭包精确等于 42 模块锁表（含 6 个懒加载传输目标）、零禁止服务端前缀、仅 `msgspec` 必选依赖（`zmq` 仅限可选 ZMQ 传输模块）、零动态导入（含合成树正负自检） | 通过 |
| T-PKG-02 | S | 独立 SDK wheel 双次构建逐字节可复现、ZIP/RECORD 独立核验（46 条目、无重复）、全部 42 模块及 `py.typed` 与 `src/` 逐字节一致 | 通过 |
| T-PKG-03 | S | SDK wheel 元数据单源来自 `pyproject.toml` 与 `__version__`（仅 `msgspec`，无 `pyyaml`/extras），且校验器对注入服务端模块、篡改/缺失/重复 ZIP/RECORD 与重算哈希后的非法 METADATA/WHEEL 头均报错 | 通过 |
| T-PKG-04 | C | 无仓库源码路径的隔离 venv（仅 `qmt-gateway-sdk` + `msgspec`）以 `python -I` 运行 `tools/sdk_consumer_smoke.py`：来源在 purelib、无服务端模块与 `yaml`、6 协议注册、URL 校验与离线退避/游标锁全通过 | 通过 |
| T-PKG-05 | C | 隔离 wheel 子进程客户端对仓库 `FakeNbServer` 完成跨进程握手 + `sys.ping` RPC（`tcp`/`ws`/`tls`/`wss` + POSIX `unix` / Windows 真 `npipe`） | 全部通过 |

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
| §1.3 multiplexed / split、双优先级调度 | §3.9（Phase 1 用于 Agent 链路）、§20.7（北向 multiplexed；split 不做） | T-SCH-*、T-TRN-05；T-NB-TRN-10..13 |
| §1.4 STOCK + CREDIT、opType 映射 | §6 | T-MAP-*、T-E2E-02 |
| §1.5 部署与口令鉴权 | §4.4、§6.3、§15 | T-AUT-*、T-ACC-* |
| §1.6 函数白名单 | §5.6、§5.7 | T-AGT-01/02/24 |
| §1.7 风控、断线、Level-1 / Level-2 预留、分层命名 | §8、§9、§0.2、§20.10（北向断线策略） | T-RSK-*、T-QTE-04、T-STA-05；T-NB-DSC-* |
| §2.1 下单幂等 | §7.4、§5.5 | T-DB-06、T-AGT-08、T-E2E-07 |
| §2.2 先落库再转发、PRAGMA、重启恢复 | §7.1、§7.4、§7.10 | T-DB-01/03/04、T-REC-02 |
| §2.3 账户 seq 与无损补发 | §7.6、§7.7、§20.9（北向补发） | T-SEQ-*；T-NB-EVT-* |
| §2.4 broker_tag 认领、重连对账、防误判窗口 | §6.6、§6.7、§7.9 | T-TAG-*、T-REC-* |
| §2.5 单 loop、Rust 零侵入替换契约 | §1.3、§4.1、§6.2、§11、§12 | T-STA-03、T-CON-*、T-FIX-* |


### 17.9 北向协议层与传输层（Phase 2C，`T-NB-*`）

测试函数名以小写 ID 开头（如 `test_nb_ws_35_bad_accept`），`pytest -k nb_ws_35` 恰好选中该用例；ID 语义以 `openspec/changes/northbound-protocol-transport/tasks.md` 为准。下表覆盖 `tasks.md` 中定义的全部 `T-NB-*` ID（传输、协议、握手、授权、事件、行情、断线策略、运行时、客户端 SDK（§20.11）、安全渗透、端到端与性能）；`T-NB-DOC-05` 以脚本校验追溯闭合，按 `tasks.md` 是否存在分两种模式且都不 skip：本地存在 `tasks.md` 时（完整模式）校验 `tasks.md` 定义、本表与 `pytest --collect-only` 三者 1:1 一致；`openspec/` 被 `.gitignore` 忽略，干净 Git 检出中没有 `tasks.md`（已跟踪模式），此时以本表展开后的 ID 集合为权威全集（非空、无重复）并与 `pytest --collect-only` 严格 1:1 比对。

| ID | 级 | 用例 | 通过标准 |
|---|---|---|---|
| T-NB-STA-01 | S | `NB_ERROR_CODE_NUMBERS` 与 `ERROR_CODE_NUMBERS` 数值不相交、新增码不在 T-CON-08 清单；`E_DUPLICATE_SESSION`→1017、`E_SESSION_QUARANTINED`→1018 | 通过 |
| T-NB-STA-02..06 | S | `02` `src/qmt_gateway/**` 不导入 `websockets`/`cryptography`；`03` `northbound/`、`sdk/` 无 `._app` 访问；`04` `git ls-files` 全部已跟踪文件无 PEM 私钥头；`05` `northbound/` 对 `core.*` 只导入 D1 白名单符号、无动态导入旁路（附违约样例）；`06` `fcntl/AF_UNIX/SO_PEERCRED/SIGHUP/O_DIRECTORY/O_NOFOLLOW/geteuid` 只在 `sys.platform != "win32"` 分支、`msvcrt` 只在 win32 分支（附违约样例） | 0 违例 |
| T-NB-DOC-01 | S | §13.3 只含指向 §20 的摘要（无 `####` 子节）；任何代码块都不同时含 `hello` 与 `auth_token` | 通过 |
| T-NB-DOC-06 | S | 文档代码块不含追加式 XFF 变量；每个 `nginx` 代理示例含 `proxy_set_header X-Forwarded-For $remote_addr;` 与 `X-QGW-Proxy-Secret`，每个 `caddyfile` 代理示例含覆盖写 XFF 与 `header_up X-QGW-Proxy-Secret`（附违约样例） | 通过 |
| T-NB-PKI-01 | U | `tests/helpers/pki.py` 运行期生成的 EC P-256 CA/服务端/客户端/CRL 可被 `ssl.SSLContext` 加载、链校验通过、CRL 生效，无需 `openssl` CLI | 通过 |
| T-NB-EP-01..08 | U | `Endpoint.parse`：`01` 合法矩阵、`02` IPv6 方括号与端口、`03` userinfo 拒绝、`04` zone 拒绝、`05` WS 路径 `..`/`//`/查询拒绝、`06` unix 路径规则、`07` 客户端 `tls`/`wss` 主机名允许、`08` 既有 `tcp`/`npipe` 与 `zmq+tcp`/`zmqpub+tcp` 解析 | 通过 |
| T-NB-EP-09 | U | `allowed_schemes=NB_SCHEMES` 创建 `zmq+ipc`/`zmqpub+tcp` → `ConfigError` 且 `zmq` 未导入 | 通过 |
| T-NB-LIM-01..11 | U | 准入票据：`01` 豁免只计总数与预鉴权、`02` 重绑定封禁/超限被拒且不计数、`03` 释放恰好一次、`04` 无跨监听豁免、`05` IPv6 `/64` 分桶不影响 `allowed_ips`、`06` 10 万伪造来源下两表 ≤ 16384、`07` 封禁与到期、`08` 旧 API 与 T-TRN-07 一致、`09` `admission_open=False` 拒绝且不计失败、`10` 每监听预鉴权子上限、`11` 单次插入清理 ≤ 64 项 | 通过 |
| T-NB-TRN-01 | C | Fake npipe 会话安全上下文：`local_ipc=True`、`effective_ip=None`、`limiter_key="npipe:pid=<pid>"` | 通过 |
| T-NB-TRN-02..06 | C | `02` `wait_hi_below` 总让出；`03` `tcp://[::1]:0` 收发且 `bound_address` 带方括号；`04` IPv4 映射地址规范化后进入 limiter；`05` FakeClock：未交接连接到期关闭、计一次失败、预鉴权归零；`06` `tcp` 与 Fake `npipe` 客户端 `pause_reading/resume_reading` | 通过 |
| T-NB-TRN-07..09 | C | 跨传输矩阵（`unix`/`tcp`/`tls`/`ws`/`wss`/Fake `npipe`）：`07` 回调恰好一次且 payload 逐字节一致、`08` `set_max_frame_bytes` 生效、`09` 服务端读暂停/恢复 | 通过 |
| T-NB-TRN-10..13 | C/P | `10` LO 洪泛 + 慢读下 HI "入队→写入传输"本地调度延迟 p99 < 5 ms（`tls`、`wss` 必测）、`11` 同键只保留最新、`12` HI 超限 `slow_consumer`、`13` 监听 `tuning` 水位生效 | 通过 |
| T-NB-TRN-14 | C | Windows CI（Proactor 与 Selector）运行 `tls/ws/wss/npipe` 矩阵子集 | 通过 |
| T-NB-TRN-15..18 | C | `15` 一次写入 10,000 个最小帧分多轮处理且他会话 `hb`/RPC 完成；`16` 带终止帧关闭按序写出后才关闭传输、之后 `send()` 丢弃；`17` 对端停读时 `close_flush_timeout_ms` 内中止；`18` 4 MiB 合法帧单轮完成、后续小帧按预算分轮 | 通过 |
| T-NB-UDS-01..20 | C | UDS 安全绑定与对端凭据，逐 ID 与 §20.3 算法步骤对照（Linux；Windows 整组 skip） | 通过 |
| T-NB-TLS-01..05、22、23 | U | `01` 上下文参数与无会话票据、`02` 指纹 = DER 的 SHA-256、`03` 私钥 0644 拒绝/0640 接受/Windows 跳过、`04` 重载失败保留旧快照且告警 60 s 限一次、`05` 读后身份复核之前替换证书被检测并整组重试、无证书/指纹错配；`22` 捕获后切换再切回：加载字节 = 被哈希字节；`23` 只发布最新代次、至多一个构建线程、`stop()` 后结果丢弃 | 通过 |
| T-NB-TLS-06..17、24、28..31 | C | 接入闸门（§20.4）：`06` 默认拒 TLS1.2、`07` `lan` 允许 TLS1.2、`08` ALPN 缺失关闭且早到字节未处理、`09` required 无证书失败、`10` optional 无证书指纹为空、`11` CRL 吊销失败、`12` 握手超时计一次失败、`13` 零字节 EOF/重置不计、`14` 升级请求与 Finished 同飞行被完整处理、`15` 早到字节超限中止计失败、`16` 40 个失败握手后预鉴权归零、`17` 握手中停机计数归零；`24` 首次调度前取消票据恰好释放一次；`28` TLS 完成后零应用字节 EOF 不计失败；`29` 截止后、下一 `tick()` 前完成的握手不移交并计超时；`30` ALPN 规则（`wss` 接受 `None`、仅 `h2` 得 `400`、`tls` 未选中 `qgw-nb/1` 关闭）；`31` raw 首步前丢失 / 移交抛错时票据恰好释放 | 通过 |
| T-NB-TLS-34 | C | PEM 多证书 CA 包 + PEM CRL 实际启动 `client_auth: required`；版本化目录符号链接切换到新 CRL 后重载生效；捕获期间切换触发重试、不发布混代快照 | 通过（符号链接切换与捕获期间切换仅 POSIX，D5；Windows 以普通目录替换文件后显式重载） |
| T-NB-TLS-35 | U | 父目录句柄锚定捕获（§20.4；①–⑧ POSIX，⑨ 仅 Windows CI；版本目录 A/B 经 `current` 引用、四份材料同一父目录字符串 `…/current/<name>`、逐文件同尺寸，`cB` 只由 B 的 CA 签发、`cR` 只在 A 的 CRL 中吊销）：`①` 打开 A 的证书与私钥后切到 B、读完后复核前切回 A → 快照全为 A，A 的客户端证书握手成功、`cB` 与 `cR` 均失败；`②` 切到 B 并保持 → 锚点复核失败、整组重试 1 次后发布完整 B；`③` 证书 fd 打开后证书名被原子替换为同尺寸另一证书 → 复核失败重试，证书字节与指纹一致；`④` `key_file` 最终组件为符号链接或 FIFO → 启动 `ConfigError`、重载 `TLS_RELOAD_FAILED` 保旧，FIFO 不阻塞构建线程；`⑤` 打开前私钥名被换成 `0644` 同内容文件 → 按已打开 fd 拒绝；合并 PEM `0644` 启动 `ConfigError` 且只打开一次；`⑥` 切到同尺寸同 mtime（`cp -p`）的 B → 变化检测触发、重载后为 B；`⑦` `…/current/../client-ca.pem` 按内核真实解析（启动、重载与轮询一致）、同一 `raw_parent` 字符串恰一次 `O_DIRECTORY` 打开与一次读后 `os.stat`、`…/current` 与 `…/./current` 各自打开复核不归并、以 `/` 或 `/..` 结尾配置期 `ConfigError`；`⑧` 复核通过后（暂存加载期间）切到 B → 本次发布完整 A、下一次变化检测发布完整 B；`⑨` CRLF PEM 二进制捕获、长度等于文件大小、一次成功 | 通过 |
| T-NB-TLS-18..21、25..27、32、33 | C | 热加载与吊销处置的 Hub 级 API（`reload_tls`、`close_sessions`、`clear_revoked`、`SIGHUP`）：轮换后新连接见新证书、错配私钥告警续服、代理证书候选重载、吊销关闭与入口拒绝、常规重载不影响在途、按监听隔离代次、吊销集合 4096 满 `E_BUSY` | 通过 |
| T-NB-WS-01..12、40、41 | U | 升级解析（§20.5）：`01` 缺子协议 400、`02` Origin 403、`03` 路径 404、`04` 查询串 400、`05` 方法 405、`06` 版本 426、`07` 头部过大 431、`08` RFC 6455 Accept 示例向量、`09` 重复 `Origin`/`Host` 400、`10` 任何 `Content-Length`/`Transfer-Encoding` 400、`11` 扩展被忽略、`12` 缺 `Host` 400；`40` 9000 字节以终止符结尾的请求一次到达或任意切分均 431；`41` 错误响应不含任何请求头值（含代理口令） | 通过 |
| T-NB-WS-13..30 | U | 帧状态机：`13..27` 见 §20.5 关闭码表；`28` 分片中插入 ping 回 pong 且正确重组、`29` 多个未答 ping 只回最近一个、`30` hypothesis 任意切分/变异不崩溃且行为一致 | 关闭码与 §20.5 一致 |
| T-NB-WS-31..34、42..44 | C | `31` `wss` 经 TLS 闸门升级、`32` 预鉴权分片 16 KiB 上限、`33` 32 条慢速升级在截止时关闭各计一次失败、`34` 升级与数据帧同段到达时数据帧在 `on_connect` 后交付；`42` 待写事件、`bye`、Close(1009) 依序且 Close 后无帧（`auth_fail` 先于 Close(1008) 同理）；`43` 慢读时带 `bye` 的关闭在 `close_flush_timeout_ms` 内中止；`44` 升级完成恰在截止之后不写 `101` 并计超时 | 通过 |
| T-NB-WS-35..39 | C | 客户端：`35` 错误 Accept 关闭、`36` 覆盖保留头/含 CR/LF 构造失败、`37` IPv6 `Host: [ip]:port`、`38` 钉扎不符时未写出任何应用字节、`39` 与 `websockets` 双向互通（含 1 MiB 消息与分片） | 通过 |
| T-NB-PXY-01..08 | U | `transport/proxy.py`：`01` 最右不受信、`02` 缺失、`03` 空项、`04` 17 项、`05` 全受信均报错、`06` 非法字面量/端口/方括号/zone/主机名/前导零 IPv4 报错、`07` IPv4 映射与大写 IPv6 规范化、`08` 多个同名头按序拼接 | 通过 |
| T-NB-PRO-01..04、36..38 | U/S | 北向信封与 codec：`own` 字段、严格入站解码（深度 ≤ 32、任意深度重复键）、`negotiate_codec_strict`、握手帧 `decode_json_strict_nodup`（§20.9） | 通过 |
| T-NB-AUTH-01..08 | U | `protocol/nb_auth.py`：随机数与严格 base64url、`derive_key`、规范转录逐字节、证明与全候选常量时间校验（§20.8） | 通过 |
| T-NB-CON-01..09、DOC-02、DOC-03 | S | `nb_wire` 契约、黄金向量与 JSON Schema、§20.9 样例帧严格解码、§11.2 示例 YAML 可加载 | 通过 |
| T-NB-CFG-01..24、26、28、29 | U | `northbound`/`strategies` 配置交叉校验（D6/D19 全表）、`unix` 平台参数化、错误消息不回显取值（§11.3） | 通过 |
| T-NB-CFG-25、27 | C | 示例配置以 `start_northbound` 启动且只绑定回环；取消注释的 `tls://` 段以临时 PKI 启动并以 `GatewayClient`（`channel_binding="required"`、`expected_gateway_id`）完成握手进入 `LIVE` | 通过 |
| T-NB-EVT-01..06、27..31、36..38 | C | `begin_attach`/`continue_replay`、水位安全裁剪、纪元守卫 G1–G3、轮换工具与数据库生命周期锁；03/06/27/37 另以真实北向会话核验线上 `resync`（§7.7、§15.5） | 通过 |
| T-NB-SVC-01..16 | C | 门面修正：查询下推、存在性统一、幂等冲突脱敏、`DISCONNECT` 撤单频控豁免、撤单 `DEFERRED` 回退与崩溃恢复核实（§7.5、§10） | 通过 |
| T-NB-QTE-01..03、18..20、24 | C | `QuoteHub` 回滚范围、跨会话上游单飞与 `_confirmed_upstream`、`release_caller`；`account_cache` single-flight（§9） | 通过 |
| T-NB-SEC-01、02、22..25 | C | 终态文本脱敏覆盖面、口令/派生密钥不入日志、入口 `ConfigError` 净化（§14） | 通过 |
| T-NB-PRO-05..13 | C | 会话：`challenge` 立即下发、PREAUTH 截止恰计一次失败、关闭后缓冲帧不处理、`admission_closed`；心跳周期、`hb_timeout`、未知 `t` 计数、迟到 `rpc_resp`、`id` 越界 `bad_frame`（§20.8） | 通过 |
| T-NB-AUTH-09..29、41..43 | C | 握手（§20.8 校验顺序表）：合法/重放/篡改、未知策略与错误口令等价工作量、结构错误 `E_BAD_FRAME`、失败延迟与恰好一次记账、授权错误不计失败、来源与钉扎、`fail_at` 时序 | 错误码与 §20.8 一致 |
| T-NB-AUTH-30..40、44 | C | 重复会话与代际栅栏（§20.8）：reject/replace/supersede、存活探测、`E_DUPLICATE_SESSION`、翻动隔离、身份栅栏、提交点单次读钟与不可失败提交 | 通过 |
| T-NB-PRO-14..27、39、40 | C/S | RPC 目录（§20.9）：乱序、在途重复 `id`、参数边界与值域、区间上限、`E_PAYLOAD_TOO_LARGE`、`cancel_all` 截断、未知方法；下单幂等 23..26；文档方法表反射比对 27 | 通过 |
| T-NB-AUZ-01..17 | C | 授权与错误出口（D11）：owner 强制、交易权限先于查找、存在性隐藏逐字节相同、运维方法不暴露、下载作业映射、`observe_all` 只读、固定 `msg` 与 `data` 白名单 | 通过 |
| T-NB-DOS-01..13 | C | 会话限额（D16）：`E_BUSY{rate/inflight/agent_busy}`、优先通道、`light`/`heavy` 许可持有到 Agent 请求结束、刷新合并、配额在途预留、`flood`、混合压力下本机策略重连与撤单时延 | 通过 |
| T-NB-EVT-07..26、32..35 | C | 事件（§7.7、§20.9）：帧缓存字节一致与上限、`event_too_large`、纪元规则表、同轮次注册、单一轮转补发泵与发送前字节预算、HI 屏障、`owner_heads`/`account_heads` 仅 LIVE；`10` 服务端 `bye{event_too_large}` 且 SDK 进入 `FAILED` 不再重连 | 通过 |
| T-NB-QTE-04..17、21..23 | C | 行情扇出与账户状态（§9、§20.9）：每编码一次编码、`q:<symbol>`、串行化订阅与回滚、本地释放、配额、`LEVEL_2`、`state_ver` 单调收敛与周期重发；`22` SDK 接受更大 `state_ver`、去重按会话重置 | 通过 |
| T-NB-DSC-01..20 | C | 断线与启动宽限撤单（§20.10）：`deadline_mono` 唯一判据、先决策后激活、冻结集合、`existing/sent/deferred/skipped` 入队后判定、停机栅栏、吊销关闭计时 | 通过 |
| T-NB-PRO-28..34、41..44 | C | 运行时（§20.10）：原子开放准入与回滚、停止顺序、ticker 子步骤隔离、手动 `tick()`、指标键集合有界、停机栅栏 `E_BUSY{stopping}`；入口 Web 令牌唯一性、端口占用逆序清理、SIGTERM 慢排空不撤单 | 通过 |
| T-NB-PXY-09..16 | C | 代理流水线（§20.6）：`09` 非受信对端 403 且不解析转发头、`10` 口令缺失/错误 403 且告警限频、日志不含口令、`11` 合法链得到有效 IP、`12` 有效 IP 被封 403、`13` 超限 503、`14` 经代理安全上下文与通道绑定候选、`15` 同一边缘两访客封禁互不影响、`16` 代理监听 16 条慢速升级占满子上限后直连 `tls` mTLS 客户端仍被接纳 | 通过 |
| T-NB-SDK-01..09 | C | SDK 连接校验：`01` 明文远程 URL 构造即失败、`02` 平台不支持 scheme 构造失败且运行期配置错误不重连、`03` 默认拒绝仅 TLS1.2 服务端且零应用字节、`04` 钉扎不符（tls/wss）零应用字节无升级请求、`05` 网关标识不符不发 hello、`06` challenge 重复键中止、`07` required 下 cb none 中止、`08` allow_none 放行、`09` server_proof 错误或 hello_ack 被篡改 → server_auth_failed 且纪元不持久化 | 通过 |
| T-NB-SDK-10..14 | C | 任务模型：`10` 异步处理器阻塞且队列未满时 500 ms 内应答 sys.ping、`11` 空闲 30 s 不触发 hb_timeout（伪服务端与真实 Hub；无入站帧时对照触发）、`12` 读暂停 15 s 不自断且持续发 hb、恢复后存活计时重置、`13` 队列满（条数/字节/大量小帧）暂停读取且无事件丢失、`14` 行情处理器阻塞不延迟 order_update 且每 symbol 只收最新行情 | 通过 |
| T-NB-SDK-15..19 | C | `15` 真实 Hub 三次断线（含他策略事件）不丢不重、`16` 自有链断裂（含会话首事件 pseq>base）重连、`17` 补发尾部缺失不推进到 H 并最终补齐、`18` hb.owner_heads 尾部缺失重连且 hb 按序比较、`19` -1 只要实时（含 observe_all）不误报 | 通过 |
| T-NB-SDK-20..23 | C | `20` observe_all 他人事件缺失按连续性检出（事件与 hb.account_heads）、`21` observe_all replay_done.seq≠游标（大于/小于）检出、`22` resync 先回调 (acc,S,"server_resync")（三位置参数）后交付事件且游标为 S-1、纪元持久化、`23` observe_all 双向变化对每个已存账户回调 visibility_changed 且先于 on_event，之后才持久化 | 通过 |
| T-NB-SDK-24..30 | C | 游标存储：`24` 崩溃后按持久化值补发（伪服务端与真实 Hub）、`25` 纪元切换中途崩溃后发 -2 并 on_resync、`26` 定时/replay_done/close 刷新串行且最终最新、`27` 他进程与同进程第二客户端锁冲突、`28` 损坏或身份不符启动失败不覆盖、`29` 写失败 FAILED、`30` Windows 首字节锁与 `os.replace` 瞬态共享冲突有界重试 | 通过（30 仅 Windows CI） |
| T-NB-SDK-31..35 | C | `31` 默认 live 发 -1 且不补发历史（真实 Hub）、`32` earliest 省略纪元发 0 全量补发、`33` 真实 Hub 口令错误 240 s 内任意 60 s 尝试 ≤2、退避 30–32 s、从未被封禁、`34` 隔离按 retry_after_ms 等待、`35` bye{replaced}/{superseded} 进入 REPLACED 不再重连（含真实 Hub replace），鉴权前 bye 仅 revoked/server_stop 生效、其余按协议错误普通退避 | 通过 |
| T-NB-SDK-36..39 | C | `36` on_event 异常 FAILED、游标不推进、不重连，重启后重投（另含 on_account_status 异常）、`37` 1200 symbol 按 500/500/200 重订阅且 LIVE 不等待（伪服务端与真实 Hub）、`38` 真实 Hub 行情源不可用时重订阅 E_QUOTE_SOURCE_UNAVAILABLE 回调、会话保持 LIVE，恢复后自动完成、`39` 未知 t（REPLAYING/LIVE）被忽略 | 通过 |
| T-NB-SDK-40..45 | C | `40` BACKOFF 期间查询恢复后返回、`41` 下单断线 unknown 含自动 client_order_id 不重发且重试 duplicate、`42` 撤单本地超时 unknown 迟到响应丢弃、`43` FAILED 时交易 not_sent、`44` 重复 close 立即返回且任务与锁释放、`45` 两账户 replay_done 后 LIVE（伪服务端与真实 Hub） | 通过 |
| T-NB-SDK-46 | C | 仅 msgspec/pyyaml 的隔离 venv 中导入 SDK 成功且不加载运行时模块 | 通过 |
| T-NB-SDK-47..50 | C | `47` 队列达软上限时处理器内 get_positions 在响应后 1 s 内返回、`48` 1000×64 KiB 帧按 32 MiB 暂停且不超硬上限；有在途 RPC 时超硬上限以 client_overflow 重连、未推进游标补发不丢不重、`49` 消费任务检出缺口（事件/hb）后监督任务 join 本代再开下一代无自等待、`50` REPLAYING 期间 on_resync 内 query_orders 立即发出并返回，on_event 内 wait_ready/close/wait_closed 立即 SdkUsageError | 通过 |
| T-NB-SDK-51..54 | C | `51` A 完成 B 未完成时崩溃（处理器异常与进程镜像两种）observe_all 不变、重启后 A、B 再次回调、`52` observe_all+earliest 无存储首连 seq=1 与空账户 replay_done{0} 进 LIVE（伪服务端与真实 Hub）、`53` -2 账户缺 resync 的 replay_done 不推进游标/纪元、普通退避后重连、`54` 真实 Hub 纪元变化：旧纪元账户 server_resync、新增 earliest 账户从 seq=1 补发 | 通过 |
| T-NB-SDK-55 | C | 写线程替换期间取消：新写入等待旧写入结束、最终为新快照；close 返回前在途写入结束 | 通过 |
| T-NB-SDK-56 | C | 鉴权前 E_SESSION_QUARANTINED{86400000} 至多等待 120.5 s；字符串/小数/负数/越界/布尔/缺失/多键按协议错误普通退避 | 通过 |
| T-NB-SDK-57 | C | 补发阶段同一游标连续 3 次确定性失败（超长长度前缀、WS 超长帧/1009/1002、同一 seq 缺口）→ FAILED("no_progress") 且停止重连；bye{event_too_large} 立即 FAILED | 通过 |
| T-NB-SDK-58 | C | 后台重订阅批次在途时退订 600000.SH，批次失败重试不再订阅且不再收到其行情；整体拒绝不移除此前已订阅 symbol | 通过 |
| T-NB-SDK-59 | C | cancel_all 入队后断线 unknown、重连不重发；文档不宣称可安全重复 | 通过 |
| T-NB-SDK-60 | C | 无进展精确计数：LIVE 后断网 5 次、hello_ack 后 replay_done 前断开 5 次均不计数；确定性失败间夹普通断线第 3 次才 FAILED；replay_done 通过清零；A/B 账户与纪元切换前后不合并；-1 账户断线从不计数；统计列表有界 | 通过 |
| T-NB-SDK-61 | C | max_frame_bytes=8 MiB：4 MiB 事件帧完整交付，随后 rpc_resp 在下一轮完成，300 小帧分轮（≤256 帧/1 MiB）全部处理，无进展计数不变 | 通过 |
| T-NB-SDK-62 | C | 公开参数 `ws_headers`（§20.11）：`tls://`/`tcp://`/`unix://` 传非空值构造即 `ConfigError` 且不重连；保留头大小写变体（`Sec-WebSocket-*`、`Origin`、`Host`）、`X-QGW-Proxy-Secret`、值含 CR/LF/NUL、其他控制字符（`\x01`、`\x7f`）或非 ASCII（全角破折号、`é`、零宽空格）、裸 `str`/`bytes` 容器、非二元组元素或非 `str` 键值 → 构造即 `ConfigError`（`str`/`repr` 不含头值）且未发起连接，直接构造 `WsClientTransport` 同样拒绝；`Bearer\tabc 123` 等可见 ASCII + SP + HTAB 值构造成功并逐字节出现在升级请求中；`wss` 钉扎匹配时首连与断线重连的升级请求都携带全部自定义头，钉扎不符时服务端在 TLS 握手后未收到任何应用字节；`repr(client)` 与日志不含头值 | 通过 |
| T-NB-SEC-03 | C | WireCapture 捕获 unix/tls/wss 完整握手、RPC 与心跳（原始客户端与 SDK 各一轮）的应用层明文帧并扫描口令与 K | 各腿帧序列非空且两端一致；口令与 K 的原文/hex/base64/base64url（含任意对齐）均不出现 |
| T-NB-SEC-04 | C | 反射/伪服务端：伪 Gateway 把客户端 proof 原样作为 server_proof，或以他口令密钥计算；服务端侧以截获 server_proof 或服务端标签 HMAC 作为 proof | SDK server_auth_failed、关闭连接、不进入 REPLAYING、纪元不持久化（正确密钥对照 LIVE）；服务端 E_AUTH_FAILED |
| T-NB-SEC-05 | C | 受信伪造 CA 证书中间人终止 tls/wss 并转发到真实服务端 | E_AUTH_FAILED（proof）、无会话；中继明文无口令/K；重放截获 hello 失败；透明中继对照成功 |
| T-NB-SEC-06 | C | 中间人把 challenge.cb_type 改写为 none（直连 tls/wss 与代理边缘之前） | 服务端按自身 cb_type 与候选校验，E_AUTH_FAILED；轮换重叠期边缘证书对照成功 |
| T-NB-SEC-07 | C | 代理证书轮换重叠期（cert_files 新旧两张），SDK 经边缘 A/B 连接 | 两者均 LIVE；proof 与 server_proof 仅对所见候选成立；列表外证书 E_AUTH_FAILED |
| T-NB-SEC-08 | C | allow_none 经边缘之后的篡改中继逐一改写 hello_ack 受保护字段（含 server_proof） | SDK 全部 server_auth_failed、无会话、伪造与真实纪元均不持久化；改 server_us 与未篡改对照 LIVE |
| T-NB-SEC-09 | C | 同一来源连续 5 次错误证明 | 封禁并告警 AUTH_FAIL_BAN{northbound,local}，封禁期 accept 即关、到期恢复；同机 Agent 链路保持、重连被接纳、订单可达 |
| T-NB-SEC-10 | C | 受信代理后单访客连续失败 | 该访客升级 403、无会话；同代理其他访客鉴权成功、既有会话不受影响；代理本机地址未被封 |
| T-NB-SEC-11 | C | 钉扎策略口令泄露但无钉扎证书（单向 TLS、他证书 mTLS、unix、经代理） | 均 E_AUTH_FAILED，与错误口令响应除 ts_us 外一致、同延迟、计入失败；钉扎证书对照成功 |
| T-NB-SEC-12 | C | 慢速 TLS / WS 升级 / hello 三阶段持续推进 | 截止前 1 ms 均存活，统一截止时同时关闭（无 101/auth_fail），各计一次失败且不重复 |
| T-NB-SEC-13 | C | 预鉴权超大帧（tcp/unix/tls/ws/wss，含 4 GiB 与 2^40 声明长度） | 仅凭帧头立即关闭（WS 1009），计一次 bad_frame；后随 8 MiB 时堆峰值增长 < 2 MiB |
| T-NB-SEC-14 | C | 32 条慢速连接占满 remote 预鉴权池时本机 unix 策略断线重连 | 第 33 条 remote 被拒；本机重连成功；越过宽限仍无断线撤单、Agent 无撤单 |
| T-NB-SEC-15 | C | 同一 /64 内 IPv6 地址轮换 | 共享单来源上限（第 9 个 503）与失败计数（封整个 /64，403）；allowed_ips 仍按 128 位；其他 /64 不受影响 |
| T-NB-SEC-16 | C | 同机进程无代理口令伪造 XFF / Forwarded / X-Real-IP | 固定 403、无会话、不计失败、告警限流；改走本地监听按真实地址鉴权失败；真实边缘成功 |
| T-NB-SEC-17..20 | C | 配置层渗透：非回环明文、主机名/非规范/映射/zone/userinfo；wan 无强制 mTLS 或降级 TLS；口令格式/多样性/重复；tls/wss/tcp 配 proxy | 真实入口退出码 2、单行净化消息、无端口绑定、消息与异常链不含口令；运行期 wan 只放行 mTLS1.3，直连监听忽略转发头 |
| T-NB-SEC-21 | C | umask 0022 新进程：运行期 PKI + TLS 组件流程 + T-NB-STA-04 | 私钥 0600、0644 私钥被拒、mTLS 握手与 RPC 成功、跟踪文件无私钥；Windows CI 跳过模式检查 |
| T-NB-E2E-01..04、06 | E | 真实栈（GatewayService + 北向 + 脚本柜台 Agent + SDK）分别经 `01` unix、`02` npipe(Fake)、`03` tcp、`04` tls（mTLS）、`06` wss（`05` 经 P1 边缘代理见下行，共用同一故事驱动）跑完整故事：鉴权 → 下单 → 回报（ack/order_update/trade）→ 撤单 → 断开 → 期间产生事件 → 重连补发 → 游标持久化 → 新 SDK 实例续传 → Gateway 重启（同库同地址）续传 | 两个 SDK 实例与重启全程事件 seq 恰好一次、与库中本策略事件一致且 1..N 连续；每次 hello 携带已处理游标与同一纪元；存储末值 = N；无 resync；各传输会话安全上下文符合预期 |
| T-NB-E2E-05 | E | P1 拓扑：SDK 以 wss 连测试内边缘（运行期 PKI、仅 TLS1.3），边缘覆盖写单项 XFF 并注入代理口令转发至回环 ws 代理监听（cert_files = 边缘证书） | required 通道绑定成功（候选 = 边缘叶证书）；SDK 从不持有代理口令；客户端伪造 XFF/Forwarded/X-Real-IP/口令不被采信，会话地址 = 边缘所见真实地址（allowed_ips 精确放行）；TLS1.2 客户端被边缘拒绝 |
| T-NB-E2E-07 | E | cancel_on_disconnect 策略在 wss 上被强制断网（双向 RST） | 宽限前 1 ms 无撤单；到期 tick 决策并撤单、柜台恰收一次（来源 DISCONNECT）；重连补发含该撤单 ack（cancel_uid 一致）与 CANCELLED，无漏无重 |
| T-NB-E2E-08 | E | 有未结订单时 Gateway 重启（同库） | server_stop 不武装断线宽限；新进程准入时武装 startup 计时；到期前无撤单、到期撤单一次；SDK 补发看到撤单 ack 与 CANCELLED |
| T-NB-E2E-09 | E | 次交易日全量裁剪（仅余水位行）并重启 | head 保持、新事件 seq 接续（重启对账的 EXPIRED 事件经补发送达）；SDK 续传无 resync、1..N 无漏无重；无存储 earliest 客户端得 resync{low}（对照） |
| T-NB-E2E-10 | E | cancel_all 撤销 A 后响应丢失（注入断线），随后下单 B | SDK 报 outcome=unknown 且不自动重发（请求计数 1、柜台只撤 A），B 保持 ACCEPTED；调用方显式再调 cancel_all 才撤 B |
| T-NB-E2E-11 | E | cancel_order{client_cancel_id} 响应丢失后以同一键重试（撤单未完成时与完成后） | unknown 含 client_cancel_id；重试均返回首个 cancel_uid，撤单记录仅一行，柜台只收到一次撤单 |
| T-NB-PERF-01 | P | 回环 `unix`/`tcp` 上客户端发起 `sys.ping` RTT p99（顺序 3000 次；边界：客户端编码请求 → 客户端解出应答，同一 loop） | 各传输 p99 < 0.3 ms 并打印指标 |
| T-NB-PERF-02 | P | `tls`（mTLS）上 `place_order` 网关内开销 p99（边界：入站帧解码完成 → `rpc_resp` 入队，`NbRpcDispatcher.timing_probe`；WAL 自动检查点不在断言窗口内，生产 pragma 结果另行打印） | p99 < 1.5 ms 并打印指标 |
| T-NB-PERF-03 | P | 5 万事件冷补发吞吐（json/msgpack）与 20 会话 × 300 symbol 行情扇出编码次数 | 补发 > 6000 事件/s 且无漏无重；每次更新每编解码器恰 1 次编码；扇出每更新中位数 < 0.14 ms |
| T-NB-DOC-04 | C | README SDK 示例按注释中的替换规则（URL/口令环境变量/工作目录）在回环 `tcp://` 上原样执行：wait_ready 进入 LIVE、下单到达脚本 Agent、close 写出游标文件 | 通过 |
| T-NB-DOC-05 | S | `tools/check_nb_traceability.py` 双模式（均不 skip、缺少 `tasks.md` 不报错）：**完整模式**（本地存在 `tasks.md`）[a] tasks.md 每个 `T-NB-*` 恰定义一次、引用均已定义、族清单一致，[b] §17 表行恰覆盖全部 ID 且无多余/重复，[c] `--collect-only -q` 每个 ID 恰一个 `test_<id>_` 函数且 `-k` 只选中它、无未知 ID 测试，[d] tasks.md `-k` 无方括号/正则/范围写法；**已跟踪模式**（干净 Git 检出无 `openspec/`）以本表展开集合为全集（非空、每 ID 恰一次）并与收集到的 `T-NB-*` 测试 1:1 相等；两种模式各以合成违约样例自证检出缺漏/孤儿/重复，并以同一次收集结果在只含已跟踪 `doc/design.md` 的模拟干净检出目录中实跑已跟踪模式 | 0 违例 |
| T-NB-PRO-35 | C | 未配置 `northbound` 经生产入口（`load_entry_config` → `run_gateway`）启动：进程监听套接字只增加 Agent 端点（Linux `/proc` inode 匹配，其余平台 `SO_ACCEPTCONN`）、无 unix 监听/套接字文件；新增 asyncio 任务与变更前基线（仅 `qgw-ticker`）及裸 `GatewayService.start` 逐名一致、无 `nb-*`/northbound 协程（Windows Proactor 事件循环空闲态每个监听套接字另有一个循环内部 `IocpProactor.accept` 任务，按监听数计数、不计入基线）；`start_northbound` 返回 `None` 且未构造 Hub/Handle、未装 `SIGHUP`；停止后全部释放 | 通过 |
| T-NB-ZMQ-01 | C | libzmq 能力探针（未安装 pyzmq 跳过）：`zmq.has("curve")`、ZAP `User-Id` 与 `X-Qgw-Ticket`、`Peer-Address`、`ROUTER_NOTIFY`/`ZMQ_SRCFD`+`EVENT_DISCONNECTED`、XPUB 前缀投递、Windows 循环兼容 | 通过 |
| T-NB-ZMQ-02..03 | S | `02` AST：全仓仅 `transport/zmq_nb.py` 与 `transport/zmq_pubsub.py` 可导入 `zmq`（含 `northbound`/`sdk`/`core`/`web`/`qmt_agent` 负向自检）；`03` 已跟踪文件无 CURVE 证书私钥段（附负向自检） | 0 违例 |
| T-NB-ZMQ-04 | U | `tools/gen_curve_keypair.py` 在仓库外写出 Z85 公钥与 `0600` 私钥、stdout 只打印公钥、拒绝写入仓库目录 | 通过 |
| T-NB-ZMQ-10..19 | U | ZMQ 配置校验（§11.3）：scheme 矩阵、回环明文守卫、暴露级别、非回环强制 CURVE、Z85 格式与跨策略唯一（不回显公钥）、`zmq` 段落归属、端点冲突与 `quote_channel` 数值边界、缺失 pyzmq 报 `nb-zmq` | 通过 |
| T-NB-ZMQ-20 | C | Windows `configure_event_loop_policy(cfg)`：配置 ZMQ 端点选 Selector、未配置保持 Proactor；Linux 保持 uvloop | 通过 |
| T-NB-ZMQ-21..26 | C | ZMQ 按需加载与 ZAP 准入：`21` 无 ZMQ 配置全程不加载 `zmq`；`22` 未知公钥；`23` 已知公钥带出 `User-Id`；`24` 封禁来源拒；`25` 与 TLS 共享 `remote` 单来源上限；`26` 回环明文拒非回环 | 通过 |
| T-NB-ZMQ-30..38 | C | ZMQ 会话与票据：`30` 单帧往返、`31` 多帧 `bad_frame`、`32` 预鉴权超限帧 `auth_fail{E_BAD_FRAME}`、`33` CURVE 安全上下文、`34` 回环明文安全上下文、`35` 握手中断开释放、`36` 逻辑关闭不断开仍占票据、`37` 静默到期计 `nb_preauth_timeout_total`、`38` 1000 次循环池计数归零 | 通过 |
| T-NB-ZMQ-40..46 | C | ZMQ 调度、墓碑、心跳与 DEALER：`40` 慢读 HI 零丢失、`41` HI 超限 `slow_consumer`、`42` LO 洪泛 HI 延迟 ≤ 2× `tcp`、`43` 被取代墓碑丢弃计数、`44` ZMTP 心跳 ≤ `2×hb_timeout_ms` 断连、`45` 墓碑上限逐出、`46` 服务端公钥不符 CURVE 握手失败不发北向帧 | 通过 |
| T-NB-ZMQ-50..53 | C | CURVE 安全与模式授权：`50` CURVE 中间人被拒、`51` 借用他人密钥被拒（不暴露持有者）、`52` 未配置行情通道请求 split 回 `E_INVALID_PARAM{supported:["multiplexed"]}`、`53` 错误证明时不泄露 `supported` | 通过 |
| T-NB-QCH-01..15 | C | split 行情通道：`01` 非回环缺 CURVE 拒、`02` 回环发布端、`03` 未知公钥拒、`04` 订阅者总数上限、`05` split 主通道无 `quote`、`06` 帧载荷与 multiplexed 逐字节一致、`07` 他人订阅不外溢、`08` 退订后立即停发、`09` 吊销后停发与停心跳、`10` DEBUG 日志与指标无令牌、`11` split 调用 `get_quote_channel` 且重连换令牌、`12` 非 split 调用回 `E_FORBIDDEN`、`13` 心跳周期与信封格式、`14` 慢订阅者达 HWM 只丢自身行情且不拖累他人与主通道 HI 延迟、`15` 发布端绑定失败回滚已启动监听 | 通过 |
| T-NB-ZMQ-60..63 | C | SDK ZMQ 接入：`60` 明文远程 `zmq+tcp` 构造失败、`61` 未安装 pyzmq 构造失败、`62` CURVE 会话收到 `qgw-cert-sha256` 中止、`63` 完整 RPC 往返与断线重连 | 通过 |
| T-NB-QCH-20..23 | C | SDK split 行情通道：`20` 会话重连后行情自愈、`21` 仅行情通道中断时主通道不断连并补齐快照、`22` 退订返回后处理器不再收到在途行情、`23` 行情处理器阻塞不延迟事件投递 | 通过 |
| T-NB-ZMQ-70 | E2E | CURVE `zmq+tcp` 下单/撤单/断线补发/全量重放 + `tls://` 主通道加 CURVE `split` 行情通道端到端 | 通过 |
| T-NB-QCH-30 | Perf | 1000 个 `split` 会话 × 300 symbol 扇出发布端 CPU ≤ 同规模 `multiplexed` | 通过 |
| T-NB-CAT-01..06 | C | 北向只读账户目录：`01` 缺 `allow_account_catalog` 解码前 `E_FORBIDDEN`、`02` 全部 7 个管理/写门面方法不在北向表（`E_METHOD_NOT_FOUND`）、`03` 授权会话查映射与发现（掩码/无 PII/`in_scope`/排序/过滤）、`04` `in_scope=false` 账户仍禁交易与查询且只读零变更、`05` `SAFE_MODE` 照常读与非法 `status`/`agent_id` 回 `E_INVALID_PARAM`、`06` SDK 端到端往返与旧服务端 `E_METHOD_NOT_FOUND` | 通过 |
| T-NB-STR-01..06 | C | 策略托管与分账北向增量（29→32）：`01` `get_session_policy`（含 `with_config` 脱敏投影与只读/paper 会话）、`02` `get_allocation`（自有/`observe_all`/`UNASSIGNED` 纯内存读）、`03` `confirm_takeover`（承载会话强绑定、分批 `unresolved_total`、R3 规则②与 `place_order(takeover_id)`）、`04` `query_orders`（`after_uid` 升序/`client_order_ids`/`include_unproven`/`as_of` 与旧请求逐字节一致）、`05` `get_asset`/`get_positions`（`with_req_start` 与旧请求逐字节一致）、`06` SDK 协商账户模式（`accounts=None`、`session_info`、`last_end` 与移除账户 `last_seq_map` 内部单次静默重试不改 `last_end`） | 通过 |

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

---

## 20. 北向协议层与传输层

本章是 Phase 2C 北向（策略侧）接入的定稿设计，取代 §13.3 的作废草案。设计依据为 OpenSpec 变更 `northbound-protocol-transport`（`design.md` D1–D25 与 `specs/northbound-{transport,security,protocol,client-sdk}`）；`Dnn` 指该设计的决策编号。§20.1–§20.10（传输层、端点暴露与准入、握手、会话与消息、断线策略与运行时）与 §20.11（客户端 SDK）均已实现。

### 20.1 架构与分层

```mermaid
flowchart LR
  subgraph HOST["Gateway 主机"]
    subgraph GW["qmt-gateway 单进程单 loop"]
      NB["northbound.NorthboundHub<br/>会话/鉴权/RPC/补发/行情扇出/断线策略"]
      SVC["GatewayService（门面）"]
      CORE["core：OMS · EventBus · QuoteHub · RiskEngine · AgentManager"]
      NB --> SVC --> CORE
    end
    L1["本机策略<br/>GatewayClient"] -->|"unix:// | npipe:// | tcp://127.0.0.1 | ws://127.0.0.1（local 准入池）"| NB
    RP["同机边缘 Nginx / Caddy<br/>终止 TLS（TLS1.3/可选 mTLS）<br/>覆盖写单项 X-Forwarded-For"] -->|"ws://127.0.0.1:7280/qgw<br/>X-QGW-Proxy-Secret + 单项 X-Forwarded-For（remote 准入池）"| NB
  end
  LAN["局域网策略机"] -->|"tls://gw:7443（TLS1.3，可选 mTLS；remote 准入池）"| NB
  WAN1["公网策略机"] -->|"wss://gw:8443/qgw（TLS1.3 + 强制 mTLS；remote 准入池）"| NB
  WAN2["公网策略机（拓扑 P1）"] -->|"wss://gw.example.com/qgw"| RP
  CORE -->|"既有 Agent 链路（零改动，独立准入实例）"| AG["qmt_agent（Py3.6）"]
```

**分层**（import-linter `layers` 契约全文见 §2.2）：`web → northbound → service → core → storage → (protocol | domain) → transport`。

* `qmt_gateway.northbound` 位于 `web` 与 `service` 之间：Hub 必须经 `GatewayService` 门面（审计、可见性、`get_order`/`read_events` 校验）访问核心，`northbound-through-service-facade` 契约禁止其导入 `app`、`storage`、`core.agent_manager/account_cache/reconciler/refdata/risk` 与 `sdk`；对 `core.*` 的符号级白名单由 `T-NB-STA-05` 以 AST 补足。
* `qmt_gateway.sdk` 不在 `layers` 中，只依赖 `protocol`、`domain`、`transport`（`sdk-client-boundary`）；Gateway 运行时任何模块都不得导入 `sdk`（`gateway-runtime-no-sdk`）。
* 北向线上 DTO 放 `domain/nb_wire.py`，握手转录与 HMAC 放 `protocol/nb_auth.py`，二者互不导入（§20.8）。
* 运行时依赖仍只有 `msgspec`、`pyyaml`：TLS 用标准库 `ssl`，WebSocket 为自实现 RFC 6455 子集；`websockets`、`cryptography` 只在 dev 组（互通基准、测试 PKI），被 `core-runtime-no-web-deps`、`sdk-client-boundary` 与 `T-NB-STA-02` 禁止导入。`northbound`、`sdk` 禁止 `threading`（`T-STA-03`）；平台相关名字只在对应 `sys.platform` 分支出现（`T-NB-STA-06`）。
* Hub 与 SDK 只经 `registry.create_server/create_client(..., allowed_schemes=NB_SCHEMES)` 构造传输，白名单外 scheme 在任何动态导入之前 `ConfigError`，北向运行路径不可能加载 ZMQ（`T-NB-EP-09`）。

**传输层模块**（北向变更新增或修改）：

| 模块 | 职责 |
|---|---|
| `transport/spi.py` | `Endpoint.parse` 北向 scheme 与 IPv6；`SessionSecurity`；`PeerSession.send -> bool`、`close(reason, terminal=)`、`accepted_mono`/`limiter_key`/`security()`；`ServerTransport.tick()`；`ClientTransport.security()/pause_reading()/resume_reading()`；`TransportOptions` 北向字段（§3.2） |
| `transport/limits.py` | `AdmissionTicket` 与 `admit/rebind/mark_authenticated/release/record_auth_failure/bucket`；`admission_open`；每监听预鉴权子上限；IPv6 `/64` 分桶；有界失败/封禁表（§20.7） |
| `transport/tcp.py` | `_on_bytes()`/`_wire_bytes()` 钩子；票据化准入；按地址族建 socket（IPv6 `V6ONLY`、`bound_address` 加方括号）；`_TlsAcceptGate`（§20.4）；入站每轮工作预算；有序优雅关闭；`wait_hi_below()` 总让出；`tick()` 预就绪连接截止 |
| `transport/tls.py` | `TlsServerSettings`、`TlsContextHolder`、`ProxyCertHolder`、`RevokedFingerprints`、`TlsClientSettings`、`build_client_context()`、指纹工具（§20.4） |
| `transport/ws.py` | 升级解析器、帧编解码状态机、`WsPeerSession`、`WsServerTransport`、`WsClientTransport`（§20.5） |
| `transport/unix.py` | `UnixServerTransport`、`UnixClientTransport`；win32 同名占位类（§20.3） |
| `transport/proxy.py` | CIDR 集合、XFF 条目解析与规范化、严格最右不受信、代理口令常量时间比较（纯函数，§20.6） |
| `transport/npipe.py` | `NpipePeerSession.security()`（`local_ipc=True`、`limiter_key="npipe:pid=<pid>"`）、票据化准入、客户端真实 `pause_reading/resume_reading` |
| `transport/registry.py` | 注册 `tls`、`unix`、`ws`、`wss`；`allowed_schemes` 白名单 |

### 20.2 端点与暴露

**scheme 矩阵**（`NB_SCHEMES = {"unix","npipe","tcp","ws","tls","wss"}`；北向配置出现 `zmq+*` 即 `ConfigError("northbound does not support zmq")`；`agent_listen.endpoints` 仍只接受 `tcp`/`npipe`）：

| scheme | 服务端 | 客户端 | 机密性 | 准入池 | `exposure` | 典型用途 |
|---|:-:|:-:|---|---|---|---|
| `unix:///abs/path` | ✔ | ✔ | 内核 IPC + 套接字权限 `0600` | local | 恒 `local` | Linux 同机最低延迟（win32 拒绝） |
| `npipe://./pipe/<n>` | ✔（复用 §3.10） | ✔ | 内核 IPC + DACL | local | 恒 `local` | Windows 同机 |
| `tcp://127.0.0.1:p` | ✔（仅回环） | ✔（仅回环） | 无 | local | 恒 `local` | 同机通用、调试 |
| `ws://127.0.0.1:p/path`（无 `proxy`） | ✔（仅回环） | ✔（仅回环） | 无 | local | 恒 `local` | 同机非 Python 客户端 |
| `ws://127.0.0.1:p/path`（有 `proxy`） | ✔（仅回环） | — | 边缘 TLS 由同机代理承担 | remote | 必填 `lan`/`wan` | 同机 Nginx/Caddy 上游（§20.6） |
| `tls://host:p` | ✔ | ✔ | TLS1.3（可 mTLS） | remote | 必填 `lan`/`wan` | 局域网/公网直连最低开销 |
| `wss://host:p/path` | ✔（禁止 `proxy`） | ✔ | TLS1.3（可 mTLS） | remote | 必填 `lan`/`wan` | 公网直连、穿越企业代理/CDN 的客户端侧 |
| `zmq+tcp`（北向） | ✘ | ✘ | — | — | — | 否决：无单连接准入，无法承载预鉴权限额与 mTLS 身份 |
| `split` / XPUB | ✘ | ✘ | — | — | — | 推迟（线上保留 `channel_mode`） |

`tls` 是零额外解析的长度前缀流（与 Agent 链路相同的 4B 成帧），延迟最低；`wss` 穿越 NAT、企业 HTTP 代理与 CDN，并让非 Python 客户端以标准库接入。二者共享 TLS 上下文持有者、接入闸门、准入与协议层。

**明文暴露守卫**（配置期判定，无 DNS 解析、无逃生开关，INV-16）：服务端监听 host 必须是**规范 IP 字面量**（`str(ipaddress.ip_address(host)) == host`），拒绝 `127.1`、前导零、十六进制、大写 IPv6 等非规范拼写，拒绝 IPv4 映射 IPv6（`::ffff:a.b.c.d`）、zone（`%eth0`）、userinfo 与主机名（含 `localhost`）。明文回环 = `127.0.0.0/8` 或 `::1`。

| 监听 | host 规则 | `exposure` | 额外约束 |
|---|---|---|---|
| `unix`/`npipe` | — | 恒 `local`（显式写 `lan`/`wan` → 错） | `unix` 在 win32 → 错 |
| `tcp` | 回环字面量 | 恒 `local` | 不允许 `proxy`/`tls`/`ws` 段 |
| `ws`（无 `proxy`） | 回环字面量 | 恒 `local` | — |
| `ws`（有 `proxy`） | 回环字面量 | 必填 `lan`/`wan` | `proxy.trusted` 非空且全为回环 CIDR、`proxy.secret` 必填（§20.6） |
| `tls`/`wss` | 任意规范 IP 字面量 | 必填 `lan`/`wan` | **禁止 `proxy`**；`wan` ⇒ `client_auth: required` 且 `min_version: TLSv1_3`；`client_auth ≠ none` ⇒ `client_ca_file` 非空；`crl_file` 非空 ⇒ `client_auth ≠ none` |

`exposure` 由运维声明（Gateway 无法判断地址是否公网可达）：`exposure: lan` 绑定通配地址（`0.0.0.0`/`::`）时启动记 WARNING 并置 `nb_lan_wildcard_listener=1`；绑定的地址不属于私有/本地网段（IPv4 RFC 1918、CGNAT `100.64.0.0/10`、链路本地、回环；IPv6 ULA `fc00::/7`、链路本地、回环）时同样 WARNING 并置 `nb_lan_public_listener=1`。公网可达主机上的直连监听必须声明 `wan` 并配合网络 ACL。

客户端（SDK）对 `tls`/`wss` 允许 DNS 主机名（SNI 与主机名校验所需）；明文 `tcp`/`ws` 客户端同样只接受规范回环字面量。"规范 IP 字面量"规则只用于配置中的监听 host；运行时对端地址与 `X-Forwarded-For` 条目使用独立的解析规则（§20.6），二者由不同函数实现。IPv6 监听设 `IPV6_V6ONLY=1`，对端 IPv4 映射地址在进入准入实例前规范化为 IPv4（`T-NB-TRN-03/04`）。

### 20.3 UDS（`unix://`）

**算法**（`UnixServerTransport.start()/stop()`，仅 `sys.platform != "win32"`；任一步异常 → 逆序清理本次已获得的资源后以 `ConfigError` 抛出）：

| 步骤 | 内容 | 验收 |
|:-:|---|---|
| 1 | URL 校验：绝对路径、无 `.`/`..`/空段、无 query/fragment、非抽象，`len(os.fsencode(path)) ≤ 92`（保证 `dirname ≤ 90`、暂存路径 `parent + "/.qXXXX/s" ≤ 99`） | T-NB-UDS-14 |
| 2 | `parent = realpath(dirname(path))`（解析祖先符号链接，检查与绑定都作用于真实路径）；`len(final) > 103` 或 `len(parent) + 9 > 103` → `ConfigError("unix socket path too long after realpath")`，不创建任何文件（103 = Linux 108 与 BSD/macOS 104 的较小可用 `sun_path`） | T-NB-UDS-03、T-NB-UDS-15 |
| 3 | `dfd = open(parent, O_RDONLY \| O_DIRECTORY \| O_NOFOLLOW)`，记录锚点 `(st_dev, st_ino)`；父目录须为目录、属主 ∈ {有效 uid, root}、`(st_mode & 0o022) == 0`（组与其他均不可写） | T-NB-UDS-02 |
| 4 | 祖先链（自 `/` 起）：属主 ∈ {有效 uid, root}；组/其他可写的祖先必须带粘滞位 | T-NB-UDS-02、T-NB-UDS-03 |
| 5 | `<name>.lock`（`O_NOFOLLOW`、`0600`、`dir_fd=dfd`）上 `flock(LOCK_EX \| LOCK_NB)`，失败即 `ConfigError("unix socket path locked by another gateway")`；锁持有到 `stop()`，保证两个 Gateway 不会在"一方已 bind 未发布"窗口互删 | T-NB-UDS-06 |
| 6 | 残留检查：目标名已存在且不是套接字或属主不是本 uid → `ConfigError`，**不删除** | T-NB-UDS-04、T-NB-UDS-17 |
| 7 | 复核锚点后以 0.5 s 超时探测 `connect(final)`：成功 → `ConfigError("unix socket in use")`；超时 / `EACCES` / `EAGAIN` / 其他 `OSError` → 无法证明陈旧，拒绝启动且不删除；`FileNotFoundError` → 竞态已消失 | T-NB-UDS-05、T-NB-UDS-13、T-NB-UDS-17 |
| 8 | 探测被拒（`ConnectionRefusedError`）：再次 `lstat`，`(st_dev, st_ino)` 与探测前一致且锚点未变才 `unlink(name, dir_fd=dfd)`；节点已变化 → `ConfigError`，不删除 | T-NB-UDS-07、T-NB-UDS-20 |
| 9 | 在 `dir_fd` 下创建私有暂存目录 `.qXXXX`（`0700`，重名换名 ≤ 8 次），复核锚点后 `bind(parent/.qXXXX/s)` → 复核锚点 → `lstat` 校验为本 uid 套接字 → `chmod(unix.mode)`（默认 `0600`）→ `listen(128)`：套接字自对外可见起即为配置权限，无需修改进程级 `umask` | T-NB-UDS-01、T-NB-UDS-10 |
| 10 | `os.link("s", name, src_dir_fd=暂存, dst_dir_fd=dfd)` 硬链接**无覆盖**发布；目标已存在 → `FileExistsError` → `ConfigError`，不触碰该节点（`rename` 会覆盖，弃用） | T-NB-UDS-16 |
| 11 | 删除暂存名与暂存目录，记录发布 inode；`create_unix_server(sock=...)`（Python ≥ 3.13 另传 `cleanup_socket=False`）——`start()` 返回即在 OS 层服务，是否接纳由准入开关 `admission_open` 决定 | T-NB-UDS-19 |
| 12 | 失败清理：关闭套接字 → 删除暂存名与暂存目录 → 已发布且 inode 等于本次才删除发布名 → 解锁并关闭锁 fd、暂存 fd、目录 fd（逐项 `try`，幂等） | T-NB-UDS-16、T-NB-UDS-18 |
| 13 | `stop()`：关闭监听并等待 → `lstat(name, dir_fd=dfd)` 的 inode 等于本次发布才删除（容忍 `FileNotFoundError`，不删继任者）→ 解锁 → 关闭 fd | T-NB-UDS-08、T-NB-UDS-09 |
| 14 | 会话凭据：Linux `SO_PEERCRED` → `(pid, uid, gid)`；`unix.allowed_uids` 非空且 uid 不在列表 → 预鉴权前关闭、**不计**鉴权失败（计 `nb_unix_uid_rejected_total`） | T-NB-UDS-11 |
| 15 | 准入键 `unix:pid=<pid>`（取不到 pid 时 `unix:conn=<连接序号>`，不跨连接共享）：失败计数与封禁按该桶生效，同 uid 的其他进程不受牵连 | T-NB-UDS-12 |

上表覆盖 `T-NB-UDS-01..20` 全部 ID（每个 ID 至少对应一个步骤，组件测试以命名钩子 `after_probe`、`after_residual_check`、`before_bind`、`before_listen`、`before_publish` 在步骤之间注入竞态与失败）。

**权限与信任边界**：父目录必须专用于 Gateway，且只有 Gateway 运行用户与 root 可写（第 3、4 步强制）。能在该目录写入的同 uid 或 root 进程属于可信计算基：`lstat → unlink` 之间以 `(st_dev, st_ino)` 复核把误删窗口缩到最小，但不是原子操作，不提供针对它们的保证。`unix.mode` 不允许任何 other 位。

**对端凭据**：会话安全上下文 `transport="unix"`、`local_ipc=True`、`encrypted=False`、`cb_type="none"`、`effective_ip=None`、`unix_uid=<uid>`、`peer_pid=<pid>`、`limiter_key="unix:pid=<pid>"`。`unix:pid=<pid>` 只是短期的连接/速率计数桶键（PID 可被复用），从不作为鉴权主体——鉴权恒由 HMAC 握手完成（§20.8），进程级过滤只靠 `unix.allowed_uids`。非 Linux POSIX 无法取得 uid 时若配置了 `allowed_uids` → 启动 `ConfigError("unix.allowed_uids requires SO_PEERCRED (Linux)")`。

**推荐部署**：

```bash
# 专用父目录 /run/qgw：0750，属 Gateway 运行用户（systemd 可用 RuntimeDirectory=qgw 与 RuntimeDirectoryMode=0750）
sudo install -d -m 0750 -o qgw -g qgw /run/qgw
# 监听：unix:///run/qgw/nb.sock，unix: {mode: "0600", allowed_uids: []}
# 策略以其他用户运行时：将其加入 qgw 组、mode 设为 "0660"，并用 allowed_uids 列出允许的 uid
```

`/var/run` 等祖先符号链接经 `realpath` 解析后检查真实路径（`unix:///var/run/qgw/nb.sock` 在 `/var/run → /run` 时作用于 `/run/qgw`）。**Windows**：`transport/unix.py` 的 win32 分支导出同名占位类，`registry` 导入、`mypy --platform win32` 与全包导入均通过，但 `start()/connect()` 抛 `ConfigError("unix:// endpoints require POSIX")`；配置层在 win32 上先行拒绝 `unix://`，同机接入改用 `npipe://./pipe/<name>`（§3.10，`local` 池、`limiter_key="npipe:pid=<pid>"`）。

### 20.4 TLS（`tls://`、`wss://`）

**服务端上下文**（`build_server_context`）：`SSLContext(PROTOCOL_TLS_SERVER)`；`minimum_version = TLSv1_3`（`TLSv1_2` 仅 `exposure: lan` 可选，此时 `set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20")`）；`OP_NO_COMPRESSION | OP_NO_RENEGOTIATION | OP_CIPHER_SERVER_PREFERENCE`，无会话票据（`num_tickets = 0`，不支持 0-RTT/会话恢复）；`client_auth: optional|required` → `CERT_OPTIONAL/CERT_REQUIRED` 并信任 `client_ca_file`；`crl_file` 非空 → 追加加载并设 `VERIFY_CRL_CHECK_LEAF`。ALPN：`tls` 监听通告 `["qgw-nb/1"]`，`wss` 监听通告 `["http/1.1"]`。

**接入闸门 `_TlsAcceptGate`**：CPython `start_tls()` 在握手完成时**同步**把早到的已解密字节交给"应用协议"（早于 `await start_tls()` 恢复，uvloop 则延迟一拍）；若把业务会话直接交给 `start_tls`，未 `connection_made` 的会话会丢弃这些字节（`wss` 的升级请求常与 TLS Finished 同一飞行），预置为已接纳又会绕过 ALPN 门禁。因此业务会话永不交给 `start_tls`，由独立的闸门对象承担 raw 协议与握手期应用协议两个角色：

1. `connection_made(raw)`：记录 `accepted_mono`，`limiter.admit(peer, listener=…)`；被拒 → `raw.abort()`，不发任何字节、不登记会话对象。
2. 接纳：同步 `raw.pause_reading()`；对 `AF_INET/AF_INET6` 套接字设置 TCP 选项（`TCP_NODELAY`、keepalive 等，握手前即生效）；捕获持有者当前快照 `(ssl_ctx, cert_sha256, tls_gen)`；创建闸门任务并登记 `server._inflight`，`task.add_done_callback(→ gate.finalize())`。
3. 任务首步与每个 `await` 之后检查 `_raw_lost`（raw 在任务首步之前丢失 → 不调用 `start_tls`、直接返回）。
4. `start_tls(raw, gate, snapshot.ctx, server_side=True, ssl_handshake_timeout=统一截止的剩余预算)`（下限 0.05 s，仅为满足 asyncio 参数要求的实时兜底）。握手期间闸门的 `data_received` 有界暂存早到字节，上限 `early_data_cap`（默认 `min(preauth_max_frame_bytes, ws.max_handshake_bytes)`；`tls` 监听无 `ws` 段时取 `preauth_max_frame_bytes`），超限立即中止并计一次失败；`eof_received`/`connection_lost` 只置标志。
5. 握手失败分类（每连接至多记一次）：`ssl.SSLError`（不含 `SSLEOFError`/`SSLZeroReturnError`）、超时、早到字节超限 → 计失败（`nb_tls_handshake_fail_total{kind=ssl_error|timeout|early_data}`）；零字节 EOF、`ConnectionResetError`、`SSLEOFError` → 四层健康检查，不计（`nb_tls_handshake_eof_total`）。
6. 移交入口逐项复核，任一不满足即不移交、由 `finalize()` 回收：未收到 EOF/丢失、早到字节未超限、票据未释放；`clock.mono() < accepted_mono + auth_timeout_ms/1000`（否则按 `timeout` 计一次失败——越过截止后才完成的握手不会因 `tick()` 尚未运行而被放行）；`tls_gen ≥ 本持有者 min_admissible_tls_gen`（否则 `nb_tls_revoked_inflight_total`，不计失败）；ALPN（`tls` 在 `require_alpn: true`（默认）时 MUST `selected_alpn_protocol() == "qgw-nb/1"`；`wss` 接受 `"http/1.1"` 或 `None`——CPython 无法区分"未提供 ALPN"与"无交集"，只提供 `h2` 的客户端得到 `None`，随后因不是合法 WS 升级被 `400` 拒绝）；客户端叶证书指纹不在进程内吊销集合（否则 `nb_tls_revoked_cert_total`）。
7. 构造 `SessionSecurity`（`encrypted=True`、`tls_version`、`alpn`、`cb_type="qgw-cert-sha256"`、`cb_candidates=(快照证书指纹,)`、`client_cert_sha256`、`tls_gen`、持有者），`ssl_transport.set_protocol(session)` + `session.connection_made(ssl_transport)`（票据移交给会话），再按序重放暂存字节；`wss` 随后进入升级解析（§20.5）。移交抛错时票据恰好释放、连接中止、无会话残留。
8. `finalize()` 幂等：从 `_inflight` 移除；未移交 → `release(ticket)` 恰好一次 + 中止 TLS 与 raw 传输。该回调在任务正常结束、异常、以及**在首次调度前即被取消**（协程 `finally` 不会执行）时都会触发。`TcpServerTransport.stop()` 先关闭监听，再取消并等待全部 `_inflight` 闸门任务，最后处理已移交会话。

**快照一致构建**（`TlsContextHolder`，每个 `tls`/`wss` 监听一个；加载的字节 = 被哈希的字节）：

1. **路径语义**：材料路径（`cert_file`、`key_file`、`client_ca_file`、`crl_file`、`proxy.cert_files[i]`）**不**经 `abspath`/`normpath` 词法归一化（经过符号链接时词法折叠 `..` 会改变所指文件）；以分隔符结尾或最终组件为空/`.`/`..` → 配置期 `ConfigError`（捕获函数防御性同样拒绝，`invalid_path`）。每个路径拆为 `raw_parent = os.path.dirname(p) or "."` 与 `name = os.path.basename(p)`，捕获、复核与轮询都只对原字符串做系统调用，由内核按真实文件系统顺序解析符号链接与 `..`——例：`current → versions/A` 时 `…/current/../client-ca.pem` 指 `…/versions/client-ca.pem`（与 `os.stat(p)` 一致），即使 `…/client-ca.pem` 存在也不会被使用。
2. **锚定捕获（POSIX）**：先对每个**不同的 `raw_parent` 字符串**恰好执行一次 `os.open(raw_parent, O_RDONLY | O_DIRECTORY)` 得到目录句柄（全部锚点先于任何材料打开；不按 inode 归并不同字符串）；再按 `(raw_parent, name)` 去重，以 `os.open(name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK, dir_fd=…)` 打开每个文件一次（合并 PEM 的 `cert_file == key_file` 只打开读取一次，各槽位映射回同一份字节与 `fstat`），在已打开 fd 上 `fstat` 并要求常规文件，读至 EOF 且长度等于 `st_size`；全部读完后复核：每个材料 `os.lstat(name, dir_fd=…)` 的 `(st_dev, st_ino, st_size, st_mtime_ns)` 与读前 `fstat` 一致，且每个 `raw_parent` 恰好一次 `os.stat(raw_parent)` 的 `(st_dev, st_ino)` 等于该目录句柄的 `fstat`；任一不等即关闭全部 fd 后整组重试，至多 3 次后失败（`files_changing`）。最终组件为符号链接（`O_NOFOLLOW` → `ELOOP`）、FIFO、设备等非常规文件 → 立即失败不重试（`not_regular_file`；`O_NONBLOCK` 保证 FIFO 不阻塞构建线程）——这是 POSIX 专属约束。因此同一 `raw_parent` 字符串下的材料只能是完整 A、（重试后的）完整 B，或失败保旧：读取间隙把版本链接切到 B 再切回 A、或把目录内某文件换成同尺寸的另一份，都不会混代（`T-NB-TLS-05`、`T-NB-TLS-22`、`T-NB-TLS-34`、`T-NB-TLS-35`）。**捕获边界**：复核之前的替换按上述规则重试或失败保旧；复核通过之后（暂存与加载期间）磁盘再切换，本次仍以已验证的字节发布，新版本由下一轮轮询或显式重载收敛。
   **Windows**（无 `dir_fd`/`O_NOFOLLOW`）：逐个以二进制 `open(p, "rb")` 打开（文本模式换行转换会使长度不等），`os.fstat(fh.fileno())` 须为常规文件且四元组与打开前的路径 `stat` 一致，读取长度等于 `st_size`，全部读完后再次路径 `stat` 比对，任一变化整组重试（≤ 3 次）；不拒绝最终组件链接（打开与 `stat` 都跟随到同一目标）。
3. POSIX 私钥检查作用于 `key_file` 槽位**实际打开的 fd** 的 `fstat`（合并 PEM 与 `cert_file` 共用同一 fd 时同样检查）：属主须为有效 uid 或 root，且 `(st_mode & 0o037) == 0`（至多 `0640`），否则启动 `ConfigError`、重载 `TLS_RELOAD_FAILED`；Windows 不做模式检查（§15.4 `icacls` 基线）。
4. 把捕获的字节写入私有 `mkdtemp()`（`0700`）暂存目录中的 `0600` 文件，`SSLContext` 只按**文件路径**从暂存副本加载（`load_cert_chain(staged_cert, staged_key)`、`load_verify_locations(cafile=staged_ca)`、`load_verify_locations(cafile=staged_crl)`；不把 PEM 以 `bytes` 传给 `cadata`），构建完毕删除暂存目录。私钥与证书错配由 `load_cert_chain` 拒绝并保留旧快照。
5. 证书指纹由同一份捕获字节的第一段 PEM 计算（DER 的 SHA-256 原始 32 字节；对外展示小写十六进制）。结合锚定捕获，路径层 ABA（读 A → 切 B → 切回 A）与同一版本目录内的跨文件混代都不可能产生"上下文为一版而指纹/CA/CRL 为另一版"的组合（`T-NB-TLS-05`、`T-NB-TLS-22`、`T-NB-TLS-35`）。
6. 构建在 `asyncio.to_thread()` 中执行，受 `tls_reload_timeout_s`（默认 10；`ProxyCertHolder` 同样受其约束）约束，超时视为失败；交易 loop 只做不可变快照的引用替换。每个持有者同一时刻至多一个构建线程：重载请求单调编号，构建进行中再来的请求合并为一次后续构建；超时的线程不复用、也不再启动新线程直到它实际结束；结果只在其代次等于最新已请求代次且持有者未停止时发布，发布时本持有者 `tls_gen += 1`，陈旧或 `stop()` 后到达的结果被丢弃（`T-NB-TLS-23`）。
7. 任何失败保留旧快照并发 `TLS_RELOAD_FAILED`（同一错误类别 60 s 内限一次告警，`T-NB-TLS-04`）。每个已发布快照记录各材料的**捕获身份**（读前 `fstat` 四元组）作为轮询基线。

**重载触发**：POSIX `SIGHUP`（入口在北向启动后以 `install_sighup_reload(loop, nb)` 安装，并在 `await nb.stop()` 之前调用其返回的移除函数，移除时取消仍在途的信号重载并把 `SIGHUP` 置为忽略——仅移除循环处理器会恢复默认的终止动作，停止期间到达的 `SIGHUP` 会杀死进程；事件循环不支持信号处理器时只记警告、不安装；仅 `sys.platform != "win32"`）、Hub `tick()` 每 `tls_reload_check_s`（默认 60，`0` = 关闭轮询）对每个原配置路径 `p`（不做词法归一化）以 `os.stat`（跟随链接）取 `(st_dev, st_ino, st_size, st_mtime_ns)`，与该持有者已发布快照的捕获身份比较、任一不同即触发（捕获锚定在切换前的版本、或新版本材料与旧版同尺寸同 mtime（如 `cp -p`）时，下一周期仍会收敛到当前版本）、显式 `NorthboundHandle.reload_tls()`。三种触发都遍历**全部持有者**：每个 `tls`/`wss` 监听的 `TlsContextHolder`，以及每个 `proxy.cert_files` 非空的回环 `ws` 代理监听的 `ProxyCertHolder`（同一捕获规则发布候选指纹快照，只服务证书端点绑定，**不**参与 TLS 代次栅栏）——轮询发现任一持有者的文件变化即对全部持有者重载一次（同一时刻至多一个轮询重载在途），`SIGHUP` 与轮询都是滚动重载（`revoke_inflight=False`）。各持有者并发且相互独立地重载，`reload_tls()` 返回 `{监听 URL: 是否发布}`，键与 `bound_addresses` 中的字符串相同（配置端口非 0 时即配置 URL，端口 0 时为实际端口，保证多个监听的键互不冲突）；既无 TLS 也无代理证书的监听不出现在结果中。失败的持有者保留旧快照与旧代次并发 `TLS_RELOAD_FAILED`；只要材料仍与上次成功捕获不同，后续每个轮询周期都会重试（告警仍按错误类别 60 s 限一次），文件修复后的下一周期自动生效（`T-NB-TLS-18`、`T-NB-TLS-19`、`T-NB-TLS-20`）。

**多文件原子更新（布局约束）**：单文件以原子 `rename` 替换；POSIX 上多文件 PKI（证书 + 私钥 + CA + CRL）须把共同轮换的材料置于同一版本目录，并以**完全相同的 `raw_parent` 字符串**配置（如统一写作 `/etc/qgw/tls/current/<name>`），原子切换该目录的符号链接——这是**自动原子多文件轮换的前提**：锚点只解析该字符串一次，一次切换要么整体落在捕获之前、要么触发整组重试（`T-NB-TLS-34`、`T-NB-TLS-35`）。符号链接只支持在目录层；逐文件符号链接布局（如 certbot `live/`）须由部署钩子把材料复制进新版本目录再切换。`raw_parent` 字符串不同的材料——包括 `…/current` 与 `…/./current` 这类等价别名、以及不同目录——一律视为**跨父目录材料**：各字符串独立解析与复核、不按 inode 归并，系统不对其联动更新作同代承诺。

**手动更新流程**（POSIX 跨父目录材料（含别名拼写）的联动更新、Windows 上任何多文件更新都须采用）：部署时以 `tls_reload_check_s: 0` 关闭轮询 → 写完全部材料并确认落盘稳定（更新与捕获不重叠）→ 显式重载（POSIX `SIGHUP` 或 `NorthboundHandle.reload_tls()`；Windows 无 `SIGHUP`，经 `reload_tls()` 或重启进程）。

```bash
# 配置：cert_file: /etc/qgw/tls/current/server.crt、key_file: /etc/qgw/tls/current/server.key、
#       client_ca_file: /etc/qgw/tls/current/clients-ca.crt、crl_file: /etc/qgw/tls/current/clients.crl
install -d -m 0700 /etc/qgw/tls/v42
cp server.crt server.key clients-ca.crt clients.crl /etc/qgw/tls/v42/ && chmod 600 /etc/qgw/tls/v42/server.key
ln -sfn v42 /etc/qgw/tls/current.next && mv -T /etc/qgw/tls/current.next /etc/qgw/tls/current   # 原子切换
systemctl kill -s HUP qmt-gateway        # 或等待 tls_reload_check_s 轮询
```

**代次按持有者隔离**：闸门与会话记录 `(holder, tls_gen)`，复核只与**同一持有者**的 `min_admissible_tls_gen` 比较，不同监听的代次从不互相比较；`tcp`/`ws`（含经代理）/`unix`/`npipe` 会话没有 TLS 代次，不做代次复核（吊销指纹集合仍对携带客户端证书的会话生效）。

**滚动轮换 vs 吊销处置**：

| | 滚动轮换 | 吊销处置（可线性化） |
|---|---|---|
| 触发 | 替换文件后 `SIGHUP`/轮询/`reload_tls()` | 更新 CRL → `reload_tls(revoke_inflight=True)` → `close_sessions(client_cert_sha256=…)` →（新 CRL 已覆盖后）`clear_revoked(...)` |
| 已建立会话 | 不中断，继续收发 | 指纹匹配的 `ACTIVE` 会话先摘除，再以 `bye{E_SESSION_CLOSED, reason:"revoked"}` 为最后一个 HI 帧关闭 |
| 在途握手 / 预鉴权 | 不受影响 | 成功重载的持有者把**自己的** `min_admissible_tls_gen` 提升到新 `tls_gen`，以旧代上下文完成握手、尚未 `ACTIVE` 的闸门与 `PREAUTH*` 会话被中止（不计失败、不触发断线策略） |
| 新连接 | 见新证书，通道绑定候选随之更新 | 携带已吊销指纹的连接在移交与 `ACTIVE` 入口被拒，即使 CRL 尚未更新 |
| 失败 | 保留旧快照 + `TLS_RELOAD_FAILED` | 每个持有者独立：失败者保留旧快照与旧代次并告警，返回值中该监听为 `False`，其余监听不受影响 |

吊销集合（`RevokedFingerprints`）是进程内存，上限 4096 项且**从不自动淘汰**（淘汰会让已吊销证书重新可用）；满时 `close_sessions` 对新指纹以 `E_BUSY` 失败且不改变任何状态（不登记、不关闭任何连接；已在集合中的指纹仍可再次调用）；条目只由运维在确认新 CRL/CA 已覆盖（或证书已过期）后以 `clear_revoked(fingerprints)` 显式移除，重启后依赖 CRL。

**运维接口**（`NorthboundHandle`，实现于 `northbound/tlsops.py`；`close_sessions`/`clear_revoked` 与 `reload_tls` 的栅栏步骤都在事件循环内同步执行，与握手处理串行）：

| 接口 | 语义 |
|---|---|
| `await reload_tls(revoke_inflight=False) -> dict[str, bool]` | 全部持有者独立重载，结果键为监听 URL。`revoke_inflight=True` 的意图登记在持有者的重载请求上（与普通请求合并时保留，调用方被取消也不丢失）：覆盖该请求的构建**发布快照的同一事件循环回调**内（先于任何等待者恢复），该 `TlsContextHolder` 把**自己的** `min_admissible_tls_gen` 提升到新 `tls_gen`，并中止经自身以更早代次握手、尚未 `ACTIVE` 的连接：在途闸门与已移交但仍在 WS 升级的 `wss` 连接（`TcpServerTransport.sweep_tls_generation()`）、`PREAUTH`/`PREAUTH_CONSUMED`/`PREAUTH_FAIL_DELAY`/`PREAUTH_PENDING` 会话（无 `bye`、不计失败、不触发断线策略；`PREAUTH_PENDING` 的探测随之取消，旧会话保持不变）。失败的持有者不提升下限；已 `ACTIVE` 的会话不受影响（由 `close_sessions` 处置）。 |
| `close_sessions(*, strategy_id=None, client_cert_sha256=None, reason="revoked") -> int` | 指纹接受十六进制（大小写均可）或 `openssl x509 -fingerprint -sha256` 的冒号形式，规范化为小写十六进制后**先**登记吊销集合（满且为新指纹 → `E_BUSY`，无任何状态变化）；两个过滤条件取**并集**：策略等于 `strategy_id` **或**客户端证书指纹等于该指纹的连接都匹配（因此返回后不存在任何策略下指纹为该值的 `ACTIVE` 会话，D12 线性化点），都缺省时返回 0；`reason` 只接受 `"revoked"`，非法指纹或原因 → `ValueError`（无状态变化）。匹配的 `ACTIVE` 会话 `evict(nb, "revoked", bye{E_SESSION_CLOSED, revoked})`：先同步摘除（`terminal_kind="revoked"`），`bye` 为最后一个 HI 帧，随后的断开回调对该策略最后一个 `ACTIVE` 会话启动断线策略（与 `normal` 相同）；匹配的 `PREAUTH*` 会话与仍在升级的 `wss` 连接（`TcpServerTransport.sweep_client_cert()`）被中止；在途闸门此刻尚无对端证书，于移交入口按吊销集合拒绝（`nb_tls_revoked_cert_total`），`ACTIVE` 入口再独立复核一次（`bye{revoked}`，不计失败）。返回关闭的连接数。 |
| `clear_revoked(fingerprints) -> int` | 同样规范化后移除，返回实际移除的条数（不在集合中的不计）。 |

对应用例 `T-NB-TLS-18..21`、`T-NB-TLS-25..27`、`T-NB-TLS-32`、`T-NB-TLS-33` 位于 `tests/component/test_nb_tls_hub.py`。

**客户端**（`TlsClientSettings` + `build_client_context()`）：`CERT_REQUIRED` + `check_hostname`；`ca_file` 非空时替换系统信任库；默认 TLS1.3，可显式选择 TLS1.2；可选客户端证书（mTLS）；ALPN `tls` 为 `qgw-nb/1`、`wss` 为 `http/1.1`；可选证书指纹钉扎——`wss` 的钉扎在 TLS 握手后、写出升级请求**之前**校验（`T-NB-WS-38`）。

### 20.5 WebSocket（`ws://`、`wss://`）

**会话状态机**（`WsPeerSession`）：

| 状态 | 进入条件 | 行为 |
|---|---|---|
| `UPGRADING` | accept（`ws`）或 TLS 闸门移交（`wss`） | 只运行升级解析器（受统一截止约束）；会话尚未交给协议层；此时 `close()` 直接中止、不写 Close 帧、不调用 `on_disconnect` |
| `OPEN` | 全部检查通过且截止未到，写出 `101` | `handler.on_connect(self)`，再把 `\r\n\r\n` 之后同批到达的尾随字节送入帧解析器（受预鉴权帧上限与每轮工作预算约束，`T-NB-WS-34`） |
| `CLOSING` | 写协程冲刷到终止帧后写出 Close 帧 | 之后不再写任何数据帧 |
| `CLOSED` | 传输 `connection_lost` | `on_disconnect` 恰好一次 |

**升级请求解析**（自上次扫描位置回退 3 字节增量查找**首个** `\r\n\r\n`；全部检查通过且统一截止未到后才写 `101`）：

| 检查 | 失败响应 | 验收 |
|---|---|---|
| 首个终止符的结束位置 > `ws.max_handshake_bytes`（默认 8192，只计升级头），或未找到终止符且缓冲已超限（即使超长头与终止符在同一次读取中到达） | `431` | T-NB-WS-07、T-NB-WS-40 |
| 头部行 > 64 | `431` | — |
| 请求行 > 2048 字节、非 ASCII 或不是三段 | `400` | — |
| 头部名非 RFC 7230 token、值含 SP/HTAB/可见 ASCII 以外字符、obs-fold | `400` | — |
| 单值头（`Host`、`Origin`、`Upgrade`、`Sec-WebSocket-Key`、`Sec-WebSocket-Version`、`X-QGW-Proxy-Secret`）重复 | `400` | T-NB-WS-09 |
| 方法不是 `GET` | `405` | T-NB-WS-05 |
| 版本不是 `HTTP/1.1` | `400` | — |
| 目标含 `?` 或 `#` | `400` | T-NB-WS-04 |
| 目标（origin-form）与监听路径不**精确**相等 | `404` | T-NB-WS-03 |
| 出现任何 `Content-Length`（含 `0`、空值、重复）或 `Transfer-Encoding` | `400` | T-NB-WS-10 |
| 缺 `Host`（不校验取值） | `400` | T-NB-WS-12 |
| `Upgrade` 不等于 `websocket`（大小写不敏感）或 `Connection` 不含 token `upgrade` | `400` | — |
| `Sec-WebSocket-Version` 不是 `13` | `426`（带 `Sec-WebSocket-Version: 13`） | T-NB-WS-06 |
| `Sec-WebSocket-Key` 不是恰好解码为 16 字节的 base64 | `400` | — |
| `Sec-WebSocket-Protocol` 不含 `qgw.nb.v1` | `400` | T-NB-WS-01 |
| `Origin` 存在且不在 `ws.allowed_origins` | `403`（不计失败，防恶意网页诱封回环） | T-NB-WS-02 |
| 代理流水线（仅 `proxy` 监听） | `403`/`400`/`503`（§20.6） | T-NB-PXY-09..13 |
| 统一截止已过 | 不写 `101`，按超时中止并计一次失败 | T-NB-WS-33、T-NB-WS-44 |

`101` 响应只含 `Upgrade: websocket`、`Connection: Upgrade`、`Sec-WebSocket-Accept`（RFC 6455 §4.2.2，`T-NB-WS-08`）与 `Sec-WebSocket-Protocol: qgw.nb.v1`，**不**回 `Sec-WebSocket-Extensions`（扩展被忽略，`T-NB-WS-11`）。错误响应统一为 `HTTP/1.1 <code> <reason>\r\nConnection: close\r\nContent-Length: 0\r\n\r\n` 后关闭，响应与日志从不回显任何请求头；`X-QGW-Proxy-Secret` 在解析出单值后立即从头表移除（`T-NB-WS-41`）。升级失败计 `nb_ws_upgrade_fail_total{status=<code>|timeout}`。

**帧规则与关闭码**（`WsFrameParser`；`qgw.nb.v1` 是 RFC 6455 的受限子集：数据帧与续帧载荷 MUST 非空；扩展长度必须最短编码，64 位长度最高位须为 0；长度在分配前判定）：

| 条件 | 处置 | 验收 |
|---|---|---|
| 未掩码帧（服务端只收掩码帧） | Close `1002`（先发 Close 帧再关闭） | T-NB-WS-13 |
| RSV1-3 ≠ 0 | Close `1002` | T-NB-WS-14 |
| 未知 opcode | Close `1002` | T-NB-WS-15 |
| 扩展长度非最短编码（含 64 位长度最高位为 1） | Close `1002` | T-NB-WS-16 |
| 控制帧 payload > 125 或 FIN=0 | Close `1002` | T-NB-WS-17 |
| 续帧无起始消息 | Close `1002` | T-NB-WS-18 |
| 未完成消息中出现新的起始帧 | Close `1002` | T-NB-WS-19 |
| 数据帧（起始或续帧）payload 长度为 0 | Close `1002` | T-NB-WS-20 |
| 单条消息分片数 > 128 | Close `1009` | T-NB-WS-21 |
| 长度头使"已重组字节 + 本帧"超过当前帧上限 | Close `1009`（分配前判定，tracemalloc 峰值 < 1 MiB） | T-NB-WS-22 |
| 文本消息重组后非 UTF-8 | Close `1007` | T-NB-WS-23 |
| close 帧 payload 长度为 1、状态码不在 `{1000-1003, 1007-1011, 3000-4999}`、reason 非 UTF-8 | Close `1002` | T-NB-WS-24 |
| 预鉴权阶段控制帧累计 > 8（第 9 个） | Close `1008` | T-NB-WS-25 |
| 鉴权后 ping 速率 > 20/s（令牌桶，突发 40） | Close `1008` | T-NB-WS-26 |
| 分片消息自首帧起 30 s 未完成（预鉴权阶段为统一截止时间；由 `tick()` 判定） | Close `1008` | T-NB-WS-27 |
| 合法 close | 回显状态码的 Close 后关闭 | — |
| ping | 回 pong；pong 待发槽只保留最近一个 ping 的 payload（RFC 6455 §5.5.3），写协程在下一帧边界优先写出 | T-NB-WS-28、T-NB-WS-29 |
| pong | 忽略（不续期任何期限） | — |

**会话关闭原因 → Close 状态码**（服务端主动关闭且写缓冲未超限时先发对应 Close 帧）：服务停止 `1001`；协议错误（含传输层非法帧 `bad_frame`）`1002`；非法数据 `1007`；鉴权失败、鉴权/心跳超时、被顶替、吊销、WS 控制帧/ping 洪泛与组帧期限（`ws_policy`）`1008`；事件或消息过大 `1009`；内部错误 `1011`；对端发起的 close 回显其状态码；其余正常关闭 `1000`。`slow_consumer` 与会话级 `flood` 直接中止（不写 Close 帧）。

**资源上限**：

| 项 | 上限 |
|---|---|
| 升级头 | `ws.max_handshake_bytes` = 8 KiB；请求行 ≤ 2048 字节；头部行 ≤ 64 |
| 预鉴权消息 | `preauth_max_frame_bytes`（北向默认 16 KiB）；超限 `1009`，累计缓冲不超过上限（`T-NB-WS-32`） |
| 鉴权后消息 | 协商的 `max_frame_bytes`（北向默认 1 MiB，`set_max_frame_bytes` 放宽） |
| 分片 | 每条消息 ≤ 128；组帧期限 30 s（预鉴权为统一截止） |
| 控制帧 | 预鉴权累计 ≤ 8；鉴权后 ping ≤ 20/s、突发 40；控制帧计入每轮入站工作预算（1 帧 + 其载荷） |
| 客户端响应头 | ≤ 8 KiB |

**出站与有序优雅关闭**（`TcpPeerSession` 与 `WsPeerSession` 共用，全部北向传输一致）：出站每个 payload 一条 `FIN=1, opcode=0x2` 帧，无掩码。`close(reason, terminal=None)` 先把可选的协议终止帧（`auth_fail` 或 `bye`）作为最后一个 HI 帧入队，并立即置 `closing`（此后 `send()` 返回 `False` 并丢弃、LO 队列清空、不再处理入站）；写协程按 FIFO 冲刷 HI 队列直到并包括该终止帧，之后（WS）只写一条 Close 帧再 `transport.close()`；`tcp`/`tls`/`unix`/`npipe` 冲刷后直接 `transport.close()`。冲刷受 `close_flush_timeout_ms`（默认 1000）与写缓冲不超过 `hi_write_watermark` 约束，超时或缓冲已超限则中止（终止帧可能未送达，客户端不得依赖 `bye` 必达）。因此 WS Close 帧永远在 `bye`/`auth_fail` 之后写出，Close 之后不再写任何数据帧（`T-NB-TRN-16`、`T-NB-TRN-17`、`T-NB-WS-42`、`T-NB-WS-43`）。

**客户端**（`WsClientTransport`）：随机 16 字节 key，`os.urandom(4)` 掩码；校验 `101`、`Upgrade`、`Connection`、`Sec-WebSocket-Accept`、子协议恰为 `qgw.nb.v1`、无 `Sec-WebSocket-Extensions`，响应头 ≤ 8 KiB。允许附加自定义头（如访问网关的服务令牌；SDK 经公开参数 `GatewayClient(ws_headers=…)` 提供，§20.11），由 `validate_client_headers()` 统一校验：输入须为非 `str`/`bytes` 的 `(str, str)` 二元组序列，名称必须是 token，值只允许可见 ASCII 与 SP、HTAB（`^[\t\x20-\x7e]*$`，与服务端头值语法一致；升级请求以 `ascii` 编码），且大小写不敏感地拒绝覆盖保留头 `Host`、`Upgrade`、`Connection`、`Sec-WebSocket-*`、`Content-Length`、`Transfer-Encoding`、`Origin` 以及代理口令头 `X-QGW-Proxy-Secret`；任何违反都在构造期抛只含头名、从不回显头值的 `ConfigError`（含 CR/LF/NUL 时消息保留 `CR/LF/NUL` 字样）（`T-NB-WS-36`、`T-NB-SDK-62`）。IPv6 字面量主机生成 `Host: [<ip>]:<port>`（`T-NB-WS-37`）；`wss` 复用 TLS 客户端上下文；真实 `pause_reading`。与 `websockets`（dev 依赖）双向互通由 `T-NB-WS-39` 覆盖。

### 20.6 同机受信代理

**配置约束**：`proxy` 段只允许出现在回环 `ws://` 监听上（`tls`/`wss`/`tcp`/`unix`/`npipe` 配置 `proxy` → `ConfigError`；`wss` 监听构造时同样拒绝）；`proxy.trusted` 非空且每项为回环 CIDR（如 `127.0.0.1/32`、`::1/128`）；`proxy.secret` 必填，满足策略口令同等的格式与强度规则，并与全部 Agent 口令、策略口令及其他代理口令两两不同（INV-15）；`proxy.cert_files` ≤ 4 个 PEM（边缘证书，作为证书端点绑定候选，§20.8）。经代理的 `ws` 监听使用 `remote` 准入池，`exposure` 必填 `lan`/`wan`。

**流水线**（全部在写 `101` 之前完成；拒绝只计指标 `nb_proxy_reject_total{reason}`，不计鉴权失败）：

```
on accept(peer):
  if peer ∈ proxy.trusted: ticket = admit(peer, exempt=True)          # 只计总数与预鉴权，不查封禁、不计单来源
  else:                    ticket = admit(peer)                       # 计数，升级时 403
on upgrade request（§20.5 其余检查已通过）:
  if peer ∉ proxy.trusted: 403                                        # 不解析任何转发头
  secret = X-QGW-Proxy-Secret                                         # 解析出单值后立即移出头表
  if not compare_digest(secret or "", proxy.secret): 403             # 告警 NB_PROXY_SECRET_MISMATCH（60 s 限一次），不含口令
  items = 按出现顺序拼接全部 X-Forwarded-For 头后按逗号切分并去空白
  len(items) == 0、任一项为空、len(items) > 16 → 400
  每项须为 ipaddress.ip_address() 可解析的纯 IPv4/IPv6 字面量，否则 400
     （拒绝端口、方括号、zone、主机名、前导零 IPv4；IPv4 映射地址 → IPv4，IPv6 → 压缩小写）
  eff = 自右向左第一个 ∉ proxy.trusted 的项；不存在（全受信）→ 400   # 永不回退到 peer
  r = rebind(ticket, bucket(eff))：banned → 403；max_per_source → 503
  security.effective_ip = eff；proxied = True；client_cert_sha256 = None
  → 101
```

只解析 `X-Forwarded-For`；`Forwarded`、`X-Real-IP` 忽略。代理口令关闭了"同机其他进程连回环端口伪造 XFF"的路径：信任的是"知道代理口令的直接对端"，回环 CIDR 只是附加条件。经代理会话 `client_cert_sha256` 恒为 `None`，因此配置了 `tls_client_cert_sha256` 钉扎的策略不能经代理鉴权。

**Gateway 只认证同机最后一跳**：访客身份的正确性取决于边缘配置，下列受支持拓扑的边缘要求是**硬前提**，不满足者不在支持矩阵内：

| 拓扑 | 链路 | 边缘（同机 Nginx/Caddy）必须做到 | Gateway 看到的 XFF |
|---|---|---|---|
| P1 直达同机边缘 | 客户端 → 边缘（TLS1.3，可 mTLS）→ 回环 `ws://` | **覆盖写**而非追加：Nginx `proxy_set_header X-Forwarded-For $remote_addr;`；Caddy `header_up X-Forwarded-For {remote_host}`（且不配置 `trusted_proxies`）；携带 `X-QGW-Proxy-Secret`；上游超时 > `hb_timeout_ms` | 单项 = TCP 直接对端 = 访客（客户端无法伪造） |
| P2 经 CDN/多跳 | 客户端 → CDN → 边缘 → 回环 `ws://` | 见下方 P2 硬前提清单 | 单项 = 边缘解析出的访客 IP |
| 不支持 | 边缘把访客自带的 XFF 链原样保留再追加（追加式转发未验证的上游链），或 CDN 未做认证回源 | — | 最右不受信项为 CDN 节点或伪造值：全部访客共享一个桶/封禁且 `allowed_ips` 失真 |

**Gateway 侧上游监听**（路径、子协议与 `proxy.trusted` 与 `T-NB-PXY-11` 用例配置一致：`ws://127.0.0.1:<port>/qgw`、子协议 `qgw.nb.v1`、`trusted = 127.0.0.1/32, ::1/128`）：

```yaml
northbound:
  listeners:
    - url: "ws://127.0.0.1:7280/qgw"       # 同机反向代理上游（只允许回环）
      exposure: wan
      proxy:
        trusted: ["127.0.0.1/32", "::1/128"]
        secret: "${ENV:QGW_PROXY_SECRET}"   # 与边缘配置中的代理口令相同
        cert_files: ["/etc/nginx/certs/gw.example.com.crt"]   # 边缘服务端证书（证书端点绑定候选）
      ws: {allowed_origins: [], max_handshake_bytes: 8192}
```

**P1 Nginx 示例**（边缘终止 TLS1.3，可选 mTLS；`proxy_pass` 不带 URI，原样转发 `/qgw`；客户端的 `Sec-WebSocket-Protocol: qgw.nb.v1` 原样透传）：

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 443 ssl;
    listen [::]:443 ssl;
    server_name gw.example.com;

    ssl_certificate     /etc/nginx/certs/gw.example.com.crt;   # 与 Gateway proxy.cert_files 为同一文件
    ssl_certificate_key /etc/nginx/certs/gw.example.com.key;   # 仓库外，0600
    ssl_protocols TLSv1.3;
    ssl_session_tickets off;
    # 可选边缘 mTLS：
    # ssl_client_certificate /etc/nginx/certs/clients-ca.crt;
    # ssl_verify_client on;

    location = /qgw {
        proxy_pass http://127.0.0.1:7280;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection $connection_upgrade;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $remote_addr;      # 覆盖写单项：TCP 直接对端 = 访客
        proxy_set_header X-QGW-Proxy-Secret "<secret>";     # = Gateway proxy.secret（QGW_PROXY_SECRET）
        proxy_read_timeout 75s;                             # > hb_timeout_ms（默认 10 s）
        proxy_send_timeout 75s;
        proxy_buffering off;
    }
}
```

`proxy_set_header` 会替换客户端自带的同名请求头，因此访客伪造的 `X-Forwarded-For`/`X-QGW-Proxy-Secret` 不会到达 Gateway；`<secret>` 用 §15.4 的命令生成，配置文件权限 `0600`，不入库。

**P1 Caddy 示例**（显式证书文件，便于 `proxy.cert_files` 引用同一证书；不配置 `trusted_proxies`，`{remote_host}` 即 TCP 直接对端；Caddy 对已升级的 WebSocket 流默认不设读超时，满足 > `hb_timeout_ms`，若另设 `transport http { read_timeout … }` 须大于 `hb_timeout_ms`）：

```caddyfile
gw.example.com {
	tls /etc/caddy/certs/gw.example.com.crt /etc/caddy/certs/gw.example.com.key {
		protocols tls1.3
		# 可选边缘 mTLS（Caddy ≥ 2.8 语法）：
		# client_auth {
		# 	mode require_and_verify
		# 	trust_pool file /etc/caddy/certs/clients-ca.crt
		# }
	}
	@qgw path /qgw
	handle @qgw {
		reverse_proxy 127.0.0.1:7280 {
			header_up X-Forwarded-For {remote_host}
			header_up X-QGW-Proxy-Secret {env.QGW_PROXY_SECRET}
		}
	}
	handle {
		respond 404
	}
}
```

使用 Caddy 时 `proxy.cert_files` 改为 `/etc/caddy/certs/gw.example.com.crt`。若边缘证书无法预知（如由 CDN 终止 TLS），`proxy.cert_files` 留空，经代理会话 `cb_type=none`，SDK 须显式 `allow_none`（§20.8）。

**P2（经 CDN/多跳）硬前提清单**——只有运维能逐项提供证据时才启用，否则不在支持矩阵内：

1. CDN → 边缘必须是**认证回源**：CDN 客户端证书的 mTLS 回源（边缘 `ssl_verify_client on` 并只信任 CDN 回源 CA），或仅 CDN 网段可达的专线/网络 ACL；边缘拒绝其他一切来源。
2. 边缘按**受信 CDN 网段**提取真实访客地址：Nginx `set_real_ip_from <CDN 网段>;`（逐个网段）、`real_ip_header X-Forwarded-For;`（或 CDN 专用头，如 `CF-Connecting-IP`）、`real_ip_recursive on;`；Caddy 以全局 `servers { trusted_proxies static <CDN 网段> }` 配合 `client_ip_headers`。
3. 提取之后再以访客地址**覆盖写**单项 XFF：Nginx 仍是 `proxy_set_header X-Forwarded-For $remote_addr;`（此时 `$remote_addr` 已被 realip 模块替换为访客地址）；Caddy 改用 `header_up X-Forwarded-For {client_ip}`；代理口令头与 P1 相同。
4. 不得把未验证的上游 XFF 链追加转发；Gateway 的"自右向左第一个不受信项"规则在 P1/P2 下都恰好取到边缘写入的单一访客地址，追加式部署下会取到 CDN 节点或伪造值。

### 20.7 准入、统一截止与工作预算

**两个独立准入实例**（与 Agent 链路实例三者互不影响）：

| 实例 | 适用监听 | 默认上限（总/预鉴权/单来源） | 来源键 |
|---|---|---|---|
| `local` | `unix`、`npipe`、无 `proxy` 的回环 `tcp`/`ws` | 64 / 16 / 16 | `unix:pid=<pid>`、`npipe:pid=<pid>`、回环 IP |
| `remote` | `tls`、`wss`、有 `proxy` 的 `ws` | 256 / 32 / 8；另每监听预鉴权 ≤ 16 | 有效客户端 IP；非回环 IPv6 归一到 `/64` 前缀 |

公网洪泛最多耗尽 `remote` 池，永远不能阻止本机 IPC 重连（进而不会因准入失败触发断线宽限撤单）；同一主机上错误配置的策略在北向 `local` 池被封禁，不影响同机 Agent 经 Agent 链路注册。`remote` 池的**每监听预鉴权子上限** `max_preauth_per_listener`（默认 16，≤ 池预鉴权上限）防止代理入口（重绑定前处于来源豁免阶段）的慢速升级占满全部 `remote` 预鉴权位、挤掉直连 mTLS 监听（`T-NB-PXY-16`）。封禁参数 `auth_fail_ban`（默认 60 s 内 5 次 → 封禁 300 s）两实例共用配置、各自计数。

**准入票据**（`transport/limits.py`）：

```python
@dataclass
class AdmissionTicket:
    counted_key: str | None      # 计入单来源与封禁的键；None = 受信代理豁免阶段
    authenticated: bool = False
    released: bool = False

class ConnectionLimiter:
    admission_open: bool = True                                                     # False → admit/try_accept 一律拒绝 "admission_closed"
    def admit(self, key: str, *, exempt: bool = False,
              listener: str | None = None) -> AdmissionTicket | str                 # str = 拒绝原因；listener 用于每监听预鉴权子上限
    def rebind(self, t: AdmissionTicket, new_key: str) -> str | None                # None = 成功；"banned"/单来源超限原因
    def mark_authenticated(self, t: AdmissionTicket) -> None                         # 幂等
    def release(self, t: AdmissionTicket) -> None                                    # 幂等，恰好一次生效
    def record_auth_failure(self, key: str) -> bool                                  # True = 新封禁
    def bucket(self, ip_or_key: str) -> str                                          # IPv6 /64（实例开启时）
```

* `exempt=True` 只由**该连接所在监听**的 `proxy.trusted` 匹配其直接对端时传入：计总数与预鉴权数，不查封禁、不计单来源（`counted_key=None`）。`rebind` 对新键做封禁与单来源检查，成功才计数并设 `counted_key`；`release` 只在 `counted_key is not None` 时递减单来源计数。不存在全局豁免函数，豁免不会泄露给同实例的其他监听（`T-NB-LIM-01..04`）。
* 有界状态：`_failures`（LRU）与 `_banned_until` 各至多 `max_tracked_sources`（默认 16384）项；清理为摊还——每次插入至多顺带清理 64 个过期项，`tick()` 每秒再清理至多 1024 项；满时淘汰最久未更新的失败桶 / 最早到期的封禁项，任何单次插入都不做全表扫描（`T-NB-LIM-06`、`T-NB-LIM-11`）。
* `admission_open`：Hub 启动期两实例均置 `False`，全部监听 `start()` 成功且门面钩子与 ticker 就绪后才置 `True`；停止/计划停机第一步置回 `False`。该开关在 `admit`（及兼容包装 `try_accept`）入口判定，对 `unix`、`npipe` reactor、TLS 闸门与普通 TCP 接入统一生效，传输层无需"开始服务"方法；被拒计 `nb_conn_rejected_total{reason=admission_closed}`、不计失败（`T-NB-LIM-09`）。单独创建并启动的监听准入默认开放（`T-NB-UDS-19`）。
* IPv6 `/64` 分桶只在北向 `remote` 实例开启（策略 `allowed_ips` 仍按 128 位原始地址精确匹配，`T-NB-LIM-05`）；被拒连接不登记任何会话对象（闸门/升级阶段的连接只在 `_inflight`/`_pending` 中，结束即移除）。

**统一截止时间与 `tick()`**：`TransportOptions.auth_timeout_ms`（北向必填、默认配置 5000 ms；Agent 链路为 `None` 保持现状）。从 accept 的 `accepted_mono` 起，TLS 握手、WS 升级、`hello` 鉴权共享唯一截止 `accepted_mono + auth_timeout_ms/1000`，并在每个阶段成功转换的入口复核：TLS 完成 → 移交、升级完成 → 写 `101`、证明通过 → `ACTIVE`；任一入口 `clock.mono() ≥ deadline` 即按 `timeout` 关闭并按下表记账，不依赖下一个 `tick()` 补救。`ServerTransport.tick(now_mono)` 关闭尚未 `on_connect` 的超期连接（含 TLS 闸门与 `UPGRADING` 会话、WS 组帧期限），`on_connect` 之后由 Hub `tick()` 以同一 `accepted_mono` 判定 `PREAUTH`；全部可由 `FakeClock` 驱动（`T-NB-TRN-05`、`T-NB-TLS-12`、`T-NB-TLS-29`、`T-NB-WS-27`、`T-NB-WS-33`、`T-NB-WS-44`）。

**分阶段失败记账**（每连接至多记一次：会话/闸门对象上的 `auth_fail_recorded` 标志）：

| 阶段 | 事件 | 记账键 | 计入失败 |
|---|---|---|---|
| accept | 准入拒绝 | — | 否（只计 `nb_conn_rejected_total{reason}`） |
| TLS 握手 | `ssl.SSLError`（不含 `SSLEOFError`/`SSLZeroReturnError`）、超时、早到字节超限 | 直接对端 | 是 |
| TLS 握手 | 零字节 EOF、`ConnectionResetError`、`SSLEOFError`；TLS 完成后零应用字节即 EOF | — | 否（四层健康检查） |
| WS 升级 | `400/404/405/426/431` 格式错误 | — | 否 |
| WS 升级 | `Origin` 被拒 `403` | — | 否（防恶意网页诱封回环） |
| WS 升级 | 截止时间到（慢速升级） | 票据 `counted_key`：非 `None` 即计（直连监听的直接对端、代理监听上的非受信回环对端、或已重绑定的有效 IP）；为 `None`（受信代理豁免阶段）则不计 | 是 / 否 |
| 代理流水线 | 非受信对端 `403`、代理口令不符 `403`、XFF 非法 `400` | — | 否（只计指标；口令不符另发 `NB_PROXY_SECRET_MISMATCH`，60 s 限一次） |
| 代理流水线 | 有效 IP 被封 `403` / 超限 `503` | — | 否 |
| 鉴权 | 结构错误、凭据失败、截止时间到（`PREAUTH`）、传输层因超长/非法帧关闭处于 `PREAUTH` 的会话 | 票据 `counted_key` | 是 |
| 鉴权 | 证明已通过后的授权/会话错误、`PREAUTH_PENDING` 中超时 | — | 否 |

**帧上限与每轮工作预算**：预鉴权入站帧上限 `preauth_max_frame_bytes`（北向默认 16384），对长度前缀与 WebSocket 消息一致生效，超限立即关闭并计一次失败；鉴权成功后放宽为 `max_frame_bytes`（北向默认 1 MiB）。帧解码器跨多次读取累积字节（只受协商的帧上限约束）；每个事件循环轮次**至少分发 1 个完整帧**——单个合法帧即使大于字节预算也在一次解码中完成——之后累计已分发帧数达 `inbound_frames_per_turn`（默认 256）或累计已分发载荷字节达 `inbound_bytes_per_turn`（默认 1 MiB）即停止本轮分发，剩余部分留在缓冲、`pause_reading()` 并 `call_soon` 续处理，缓冲排空后恢复读取。计量对象：`tcp`/`tls`/`unix`/`npipe` 为长度前缀之后的帧载荷，WS 为重组后的消息载荷，控制帧计 1 帧及其载荷。因此任一会话在一次循环轮次中的同步工作量有上界（帧数 ≤ `inbound_frames_per_turn`，载荷字节 < `inbound_bytes_per_turn + max_frame_bytes`），与其他会话、监听和交易路径交替执行（`T-NB-TRN-15`、`T-NB-TRN-18`）。Agent 链路不启用该预算。

**HI/LO 与背压**：每个北向会话复用 §3.9 双优先级调度（HI 可靠 FIFO、永不静默丢弃，积压超 `hi_queue_max_bytes` 以 `slow_consumer` 关闭；LO 按合并键原位覆盖、仅在写缓冲低于 `lo_write_watermark` 时写出），在 `tls`、`ws`、`wss`、`unix`、`npipe`、`tcp` 上一致，水位与 `sndbuf` 可按监听 `tuning` 调整；`wait_hi_below()` 即使积压已低于阈值也至少让出一次事件循环（`T-NB-TRN-02`、`T-NB-TRN-10..13`）。会话级令牌桶、在途上限与 `E_BUSY`/`flood` 规则属协议层（§20.9）。

**指标**（传输层）：`nb_conn_rejected_total{pool,reason}`、`nb_tls_handshake_fail_total{kind=ssl_error|timeout|early_data|alpn}`、`nb_tls_handshake_eof_total`、`nb_tls_revoked_inflight_total`、`nb_tls_revoked_cert_total`、`nb_ws_upgrade_fail_total{status}`、`nb_proxy_reject_total{reason}`、`nb_unix_uid_rejected_total`、`nb_lan_wildcard_listener`、`nb_lan_public_listener`。

### 20.8 鉴权握手

> 本小节给出握手的线上契约：帧与编码、`hello` 字段约束、规范转录与双向证明、证书端点绑定；节末给出服务端运行时（`northbound/session.py`、`handshake.py`、`hub.py`）：会话状态机、校验顺序与错误码、失败记账时序、重复会话/代际栅栏/翻动、心跳与 `bye`。线上基础：`protocol/nb_auth.py`（转录、证明、严格 base64url、全候选常量时间校验）、`protocol/codec.decode_json_strict_nodup`（握手严格解码）与 `domain/nb_wire.py` 的 `Challenge`/`Hello`/`HelloAck`。

**流程**：传输就绪（TLS 握手 / WS 升级完成）后服务端立即发送 `challenge{proto, gateway_id, server_nonce, codecs, cb_type, auth}`，`server_nonce` 为每连接新生成的 32 字节 CSPRNG、只对本连接有效。客户端严格解码、钉扎 `gateway_id`、按 `cb_type` 策略计算 `cb_data`，发送 `hello{strategy_id, client_instance_id, client_nonce, accounts?, last_seq_map?, seq_epoch?, codecs, channel_mode?, max_frame_bytes?, sdk?, proof}`。服务端结构校验 → 全候选常量时间 HMAC 校验（不短路）→ 仅证明通过后检查来源与证书钉扎 → 授权/会话检查 → `hello_ack{session_id, codec, gateway_id, seq_epoch, accounts, can_trade, observe_all, hb_interval_ms, hb_timeout_ms, max_frame_bytes, server_us, server_proof}`；任何失败为 `auth_fail{e}` 后关闭（凭据失败统一 `E_AUTH_FAILED` 与固定文本）。客户端在使用 `hello_ack` 任何字段或处理任何其他帧之前，以常量时间校验 `server_proof` 并校验 `hello_ack.gateway_id == challenge.gateway_id`。策略口令只在两端本地参与 HMAC，任何帧都不携带口令或派生密钥（INV-16）。

**编码**：`challenge`、`hello`、`hello_ack`、`auth_fail` 固定 JSON（首字节 `{`），以 `decode_json_strict_nodup` 解码：先线性预扫嵌套深度 ≤ 32（顶层信封 map 计 1 层），再以 `json.loads(object_pairs_hook=…)` 拒绝任意深度的重复键；MessagePack 握手帧、重复键、超深嵌套、`NaN`/`Infinity`、非有限数与非法 UTF-8 一律 `E_BAD_FRAME`（10,000 层嵌套同样只得到 `E_BAD_FRAME`，`T-NB-PRO-38`）。信封 `v` 不为 1 → `E_UNSUPPORTED_VERSION`；首帧 `t` 不为 `hello` → `E_UNAUTHENTICATED`。信封 `ts_us` 与 `hello.sdk` 不参与任何安全或状态决策。

样例帧（示意（含占位））——尖括号处为占位符，实际值按下文转录计算；可逐字节复算的握手帧见黄金向量 `tests/fixtures/wire_golden/northbound/handshake/` 与 `nb_auth_vectors.json`：

```json
{"v":1,"t":"challenge","ts_us":1765000000000001,
 "p":{"proto":"qgw-nb/1","gateway_id":"qgw-1","server_nonce":"<43 字符 base64url>",
      "codecs":["msgpack","json"],"cb_type":"qgw-cert-sha256","auth":["hmac-sha256"]}}
{"v":1,"t":"hello","ts_us":1765000000000123,
 "p":{"strategy_id":"alpha1","client_instance_id":"c2a9f0e1b3d4a5f6","client_nonce":"<43 字符 base64url>",
      "accounts":["htsc_stock_01","htsc_credit_01"],"last_seq_map":{"htsc_stock_01":1203,"htsc_credit_01":-1},
      "seq_epoch":"db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9","codecs":["msgpack","json"],"channel_mode":"multiplexed",
      "max_frame_bytes":33554432,"sdk":"qgw-sdk-py/0.2.0","proof":"<43 字符 base64url>"}}
{"v":1,"t":"hello_ack","ts_us":1765000000000456,
 "p":{"session_id":"s-9f1c2a7b0d3e4f56","codec":"msgpack","gateway_id":"qgw-1",
      "seq_epoch":"db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9","accounts":["htsc_credit_01","htsc_stock_01"],
      "can_trade":true,"observe_all":false,"hb_interval_ms":1000,"hb_timeout_ms":10000,
      "max_frame_bytes":1048576,"server_us":1765000000000450,"server_proof":"<43 字符 base64url>"}}
{"v":1,"t":"auth_fail","ts_us":1765000000300000,"e":{"code":"E_AUTH_FAILED","msg":"authentication failed"}}
```

授权/会话类 `auth_fail` 的 `data`（不计鉴权失败、立即回复）：

```json
{"v":1,"t":"auth_fail","ts_us":1765000000000001,"e":{"code":"E_FORBIDDEN","msg":"forbidden","data":{"unexpected":["gj_stock_01"]}}}
{"v":1,"t":"auth_fail","ts_us":1765000000000001,"e":{"code":"E_INVALID_PARAM","msg":"invalid parameter","data":{"supported":["multiplexed"]}}}
{"v":1,"t":"auth_fail","ts_us":1765000000000001,"e":{"code":"E_SESSION_QUARANTINED","msg":"session quarantined","data":{"retry_after_ms":45000}}}
{"v":1,"t":"auth_fail","ts_us":1765000000000001,"e":{"code":"E_DUPLICATE_SESSION","msg":"duplicate session"}}
```

**`hello` 字段约束与规范化**（任一不符属结构错误 → `auth_fail{E_BAD_FRAME}`，计一次鉴权失败；`Hello` DTO 以 `Meta` 表达其中的正则、长度与上下界）：

| 字段 | 规则 | `null` / 省略 |
|---|---|---|
| `strategy_id` | `^[A-Za-z][A-Za-z0-9_.-]{0,63}$` | 必填 |
| `client_instance_id` | `^[A-Za-z0-9_-]{8,64}$` | 必填 |
| `client_nonce`、`proof` | 恰 43 字符 `^[A-Za-z0-9_-]{43}$`，解码恰 32 字节，且 `urlsafe_b64encode(raw).rstrip(b"=") == 输入`（拒绝非零尾比特） | 必填 |
| `accounts` | 1–64 项、无重复、各项匹配逻辑账户正则 `^[a-z0-9_]{1,32}$`；`[]` → `E_BAD_FRAME` | `null` ≡ 省略 ≡ 全部 `allowed_accounts`（`A="*"`） |
| `last_seq_map` | ≤ 64 项；键匹配逻辑账户正则；值为整数 `-2`、`-1` 或 `0..2^63-1` | `null` ≡ 省略 ≡ `{}`（`L=""`） |
| `seq_epoch` | `^(db-[0-9a-f]{32})?$` | `null` ≡ 省略 ≡ `""` |
| `codecs` | 1–2 项 ⊆ `{json, msgpack}` 且无重复 | 必填 |
| `channel_mode` | `^[a-z0-9_-]{1,32}$`（结构校验即检查，保证转录长度有界） | `null` ≡ 省略 ≡ `"multiplexed"` |
| `max_frame_bytes` | 整数 `[1048576, 33554432]` | `null` ≡ 省略 ≡ `33554432` |
| `sdk` | ≤ 64 个可打印 ASCII；**不进入转录**，只以转义截断形式写入 DEBUG 日志，不进入指标标签，任何决策不得依赖 | 可省略 |
| 信封 `v` / `t` / `ts_us` | `v` 必须为 1（否则 `E_UNSUPPORTED_VERSION`）；`t` 必须为 `hello`（否则 `E_UNAUTHENTICATED`）；`ts_us` 无安全语义 | — |
| 整帧 | 首字节 `{`；任意深度重复键或嵌套 > 32 → `E_BAD_FRAME`；帧长 ≤ `preauth_max_frame_bytes` | — |

`gateway_id` 取 `^[A-Za-z0-9_.-]{1,64}$`（配置 `northbound.gateway_id`，缺省 `"qgw-" + node_id`）。"`last_seq_map` 的键须属于协商账户集合"属授权检查（`E_INVALID_PARAM`，不计失败）。SDK 对 `challenge`/`hello_ack`/`auth_fail` 执行同等严格解码（重复键、正则、长度）。`nb_wire` 中的正则以 `$(?!\n)` 结尾：Python 的 `$` 也匹配结尾换行之前的位置，后行断言堵住该缺口，在 ECMA-262（JSON Schema）正则中为空操作。

**规范转录（逐字节，语言中立；`protocol/nb_auth.py`）**：

```text
u16(n)  := 2 字节大端无符号整数
enc(x)  := u16(len(x)) ‖ x                   # x 为字节串（字符串取 UTF-8）；字段约束保证 len(x) ≤ 65535
dec(n)  := 十进制 ASCII，无前导零，负数以 "-" 开头（只出现 -1、-2）
b(x)    := "1" if x else "0"
sorted  := 按 UTF-8 字节序升序
K       := HMAC-SHA256(key = UTF8(secret), msg = "qgw-nb/1 key")
A       := "*"（accounts 省略/null）| join(",", sorted(accounts))
L       := join(",", [acc ‖ ":" ‖ dec(seq) for (acc, seq) in sorted(last_seq_map.items())])
params  := "a=" A "\n" "l=" L "\n" "e=" seq_epoch "\n" "c=" join(",", client_codecs) "\n"
           "m=" channel_mode "\n" "f=" dec(client_max_frame_bytes)          # 规范化后的取值；client_codecs 保持客户端顺序
T_c     := enc("qgw-nb/1 client") ‖ u16(1)
           ‖ enc(proto) ‖ enc(gateway_id) ‖ enc(server_nonce) ‖ enc(join(",", server_codecs)) ‖ enc(join(",", auth))
           ‖ enc(cb_type) ‖ enc(cb_data)
           ‖ enc(client_nonce) ‖ enc(strategy_id) ‖ enc(client_instance_id) ‖ enc(params)
proof   := HMAC-SHA256(K, T_c)
T_s     := enc("qgw-nb/1 server") ‖ u16(1)
           ‖ enc(SHA-256(T_c*))
           ‖ enc(session_id) ‖ enc(codec) ‖ enc(gateway_id) ‖ enc(seq_epoch_server)
           ‖ enc(join(",", sorted(ack_accounts))) ‖ enc(b(can_trade)) ‖ enc(b(observe_all))
           ‖ enc(dec(hb_interval_ms)) ‖ enc(dec(hb_timeout_ms)) ‖ enc(dec(server_max_frame_bytes))
server_proof := HMAC-SHA256(K, T_s)          # T_c* 为与 proof 匹配的那个 cb 候选的 T_c
```

- `server_nonce`/`client_nonce`/`proof`/`server_proof` 线上为无填充 base64url（`nb_auth.b64url_decode_32` 严格解码），转录中使用解码后的 32 原始字节；`server_codecs` 与 `auth` 取 `challenge` 中的列表原序；`cb_type ∈ {"none","qgw-cert-sha256","qgw-curve-server-key"}`，`qgw-cert-sha256` 时 `cb_data` 为 **32 字节原始 SHA-256 摘要**，`qgw-curve-server-key` 时为服务端 CURVE 公钥的 **32 字节原始值**，`none` 时为 0 字节。
- `hello` 可选字段取 `null` 与省略等价，并在 `params` 中使用相同的规范值（`a=*`、`l=`、`e=`、`m=multiplexed`、`f=33554432`）；显式给出与全部授权账户相同的 `accounts` 仍得到不同于 `*` 的 `A`。
- `hello_ack` 中除 `server_us` 外的全部字段都进入 `T_s`；`server_us` 仅供展示时钟偏差，SDK 不得据此做任何决策。`T_s` 以 `SHA-256(T_c*)` 承载客户端侧全部协商内容（含 `proof` 的全部输入），把应答绑定到本次握手。
- 三个域标签（`qgw-nb/1 key`、`qgw-nb/1 client`、`qgw-nb/1 server`）互不相同：把 `proof` 原样反射为 `server_proof` 必然校验失败（`T-NB-AUTH-05`）；`T_c`/`T_s` 任一字段单点变异都改变对应证明（`T-NB-AUTH-06`、`T-NB-AUTH-07`）。

**证书与 CURVE 端点绑定 `qgw-cert-sha256` / `qgw-curve-server-key`**（D10、Z7）：直连 `tls`/`wss` 的 `cb_data` 为服务端叶证书 DER 的 SHA-256（客户端从 `getpeercert(binary_form=True)` 计算，服务端以闸门捕获快照中的自身证书计算，不采信客户端声明）；经代理的回环 `ws` 在 `proxy.cert_files`（≤ 4 个边缘证书）非空时以其指纹为候选、`cb_type=qgw-cert-sha256`，为空则 `none`；启用 CURVE 的 `zmq+tcp` 监听 `cb_type=qgw-curve-server-key`、`cb_data` 为服务端 CURVE 公钥的 32 字节原始值（客户端使用其配置的服务端公钥，服务端以自身加载的公钥计算）；本机 IPC 与无代理/无 CURVE 的回环明文为 `none`。SDK 默认 `channel_binding="required"`：经 `tls`/`wss` 或带 CURVE 的 `zmq+tcp` 而 `cb_type=none`（或类型与当前传输安全机制不匹配）时在发送 `hello` 之前中止，`allow_none` 须显式配置。该机制是端点密钥绑定而非连接唯一绑定：使持有其他证书或其他 CURVE 服务端密钥的中间人鉴权失败，但不防持有同一证书私钥或同一 CURVE 服务端私钥的实体（含被授权的 TLS 终止代理），部署须把 TLS/CURVE 私钥持有者视为可信计算基。

**全候选常量时间校验**：`nb_auth.verify_client_proof(key, candidates, proof)` 对本会话每个 `cb` 候选（1–4 个，数量由监听决定、与策略无关）各计算一次 HMAC 与一次 `hmac.compare_digest`，不提前退出，返回首个匹配候选的下标或 `-1`；未知 `strategy_id` 使用进程启动时随机生成的哑密钥执行相同工作量。HMAC 与比较经模块级接缝 `_hmac_sha256`/`_compare` 调用，`T-NB-AUTH-08` 以计数桩验证比较次数恒等于候选数。客户端以 `verify_server_proof` 常量时间校验 `server_proof`。

**文档样例与黄金向量的区别**：本节与 §20.9 中标注"示意（含占位）"的样例只保证是结构合法的信封（`T-NB-DOC-02` 仅以 `decode_envelope` 做结构解码），其中的随机数与证明是占位符，不能用于复算；其余样例帧必须能以对应 DTO 严格解码。逐字节可复算的握手帧、转录与证明以黄金向量为准（§12.8 `northbound/`：`handshake/*.json` 携带真实 `proof`/`server_proof`，`nb_auth_vectors.json` 覆盖全部转录字段的单点变异、`null`/省略、空纪元、`-1`/`-2` 游标、两个合成通道绑定候选与非零尾比特负例）。

**会话状态机（`northbound/session.py`）**：每连接一个 `NbSession`（单调 `gen`、`terminal_kind`、`auth_fail_recorded`、`deadline = accepted_mono + auth_timeout_ms`、在途 RPC 任务表 `rpc_tasks` 与其他任务集合 `tasks`）。Hub 是全部会话任务（RPC 调用、补发泵、重复会话探测）的唯一所有者；进入 `CLOSED` 即同步取消全部任务、释放探测等待者，此后传输层仍交付的已缓冲入站帧一律丢弃（`T-NB-PRO-07`）。每连接只允许一次握手。

```mermaid
stateDiagram-v2
  [*] --> PREAUTH: on_connect（立即发送 challenge）
  PREAUTH --> PREAUTH_CONSUMED: 首个入站帧（同步，server_nonce 作废）
  PREAUTH --> CLOSED: 截止到期（计 1 次 timeout）/ 传输以 bad_frame 关闭（计 1 次）/ 对端断开（不计）
  PREAUTH_CONSUMED --> PREAUTH_FAIL_DELAY: 结构或凭据失败（先同步记账）
  PREAUTH_CONSUMED --> CLOSED: 授权/会话错误（立即 auth_fail，不计）/ 提交点不可接纳
  PREAUTH_CONSUMED --> PREAUTH_PENDING: reject 策略且存在旧会话（存活探测）
  PREAUTH_CONSUMED --> ACTIVE: commit_handoff（无旧会话 / 顶替 / 取代）
  PREAUTH_PENDING --> ACTIVE: 探测后提交点可接纳且旧会话失联或已断开
  PREAUTH_PENDING --> CLOSED: 旧会话存活 → E_DUPLICATE_SESSION / 截止到期（不计）/ 候选断开
  PREAUTH_FAIL_DELAY --> CLOSED: tick 中 now ≥ fail_at → auth_fail 后关闭 / 任何入站帧 → 关闭（不回复、不重复记账）
  ACTIVE --> CLOSED: bye（replaced/superseded/server_stop/revoked/event_too_large）或 hb_timeout/slow_consumer/bad_frame/flood/对端断开
```

**服务端校验顺序与错误码（`northbound/handshake.py`）**：① 首帧同步置 `PREAUTH_CONSUMED`；② 结构：`decode_json_strict_nodup`（MessagePack、重复键、嵌套 > 32、非 `{` 开头 → `E_BAD_FRAME`）→ 信封 `v`（非整数 → `E_BAD_FRAME`，≠ 1 → `E_UNSUPPORTED_VERSION`）→ `t`（≠ `hello` → `E_UNAUTHENTICATED`）→ `msgspec.convert(p, Hello, strict=True)` 与 `Meta` 外的检查（`accounts`/`codecs` 去重、`accounts: []`、`client_nonce`/`proof` 规范 base64url）→ `E_BAD_FRAME`；③ 凭据：`nb_auth.verify_client_proof` 对本连接全部 `cb` 候选各做一次 HMAC 与比较（未知策略用等长哑密钥，工作量相同）；仅当 `known ∧ proof_ok` 才依次执行 `check_source`（`allowed_ips`；`null` 不限，`local` 只匹配 `unix`/`npipe`，CIDR 按有效客户端 IP——经代理为 XFF 解析出的 IP——精确匹配，回环 TCP 须显式 `127.0.0.1/32`）与 `check_pin`（`tls_client_cert_sha256` 非空时要求经验证的客户端证书且指纹在列表中；单向 TLS、`unix`、经代理一律不符）；④ 授权/会话错误（立即回复、不计失败）：账户越权、`channel_mode`、编码交集、`last_seq_map` 键、隔离中、同策略探测进行中；⑤ 重复会话（下文）。`hello.sdk` 只以转义截断形式进入 DEBUG 日志；DEBUG 失败日志只含原因码与转义截断的 `strategy_id`。

| 情形 | `auth_fail.e` | 计入失败（`nb_auth_fail_total{reason}`） | 测试 |
|---|---|---|---|
| 结构错误：MessagePack `hello`、任意深度重复键、深度 33、随机数 16 字节/非零尾比特/填充、超长 `channel_mode`、`accounts: []`、字段类型/正则不符 | `E_BAD_FRAME` | 是（`bad_frame`） | `T-NB-AUTH-16..20` |
| 信封 `v ≠ 1` | `E_UNSUPPORTED_VERSION` | 是（`version`） | `T-NB-AUTH-26` |
| 首帧不是 `hello`（如 `rpc_req`） | `E_UNAUTHENTICATED` | 是（`unauthenticated`） | `T-NB-AUTH-14` |
| 未知策略 / 证明错误（重放、`hello` 参数或 `challenge` 声明被篡改） | `E_AUTH_FAILED`（固定文本 `authentication failed`，两者逐字节相同） | 是（`unknown` / `proof`） | `T-NB-AUTH-10..13` |
| 证明通过但来源不在 `allowed_ips` / 证书钉扎不符 | `E_AUTH_FAILED` | 是（`ip` / `pin`） | `T-NB-AUTH-11`、`27..29` |
| 账户越权 | `E_FORBIDDEN{unexpected}` | 否 | `T-NB-AUTH-24` |
| `last_seq_map` 键不在协商账户 / `channel_mode ≠ multiplexed` / 编码交集为空 | `E_INVALID_PARAM{field}` / `{supported:["multiplexed"]}` / `{field:"codecs", supported}` | 否 | `T-NB-AUTH-25` |
| 隔离中 / 同策略探测进行中或旧会话存活 | `E_SESSION_QUARANTINED{retry_after_ms}` / `E_DUPLICATE_SESSION` | 否 | `T-NB-AUTH-30`、`35`、`36` |

**失败记账时序**：结构或凭据失败在任何延迟与 `await` 之前同步调用一次 `record_auth_failure`（连接票据的 `counted_key`；新封禁发 `AUTH_FAIL_BAN{listener:"northbound", pool}`），置 `auth_fail_recorded`，再进入 `PREAUTH_FAIL_DELAY`：`fail_at = min(t_hello + U(0.2, 0.5) s, deadline)`，`auth_fail` 帧（JSON、固定文本）在 `tick()` 中首个 `now ≥ fail_at` 的轮次作为最后一个 HI 帧发出后关闭（实际发送 ∈ `[fail_at, fail_at + 100 ms)` 且不晚于截止，`T-NB-AUTH-42`）。`tick()` 对每个会话**先**处理 `PREAUTH_FAIL_DELAY` 到点、**后**处理 `PREAUTH*` 截止，因此 `fail_at == deadline` 时仍先发出 `auth_fail`（`T-NB-AUTH-41`）。延迟期间对端断开、截止到期、第二条 `hello`（直接关闭、不校验、不回复）与停机都不再记账（`T-NB-AUTH-15`、`21`、`23`）；同一来源 5 次失败即在第 5 次记账时封禁，之后的连接在 accept 即被拒（`T-NB-AUTH-22`）。`PREAUTH` 截止到期计 1 次 `timeout`；传输层因超长/非法帧（`bad_frame`、`ws_policy`）关闭处于 `PREAUTH` 的连接在 `on_disconnect` 计 1 次 `bad_frame`；`PREAUTH_PENDING` 中的截止到期与证明已通过后的授权/会话错误不计。证明通过时恰已过统一截止（`tick()` 尚未运行）按超时关闭、不发 `hello_ack`（`T-NB-AUTH-43`；无旧会话且未进入 `PREAUTH_PENDING` 时按 `PREAUTH` 截止计 1 次 `timeout`，涉及旧会话的复核失败不计）。

**重复会话、代际栅栏与翻动（D12，`northbound/hub.py`）**：证明通过后的同步段入口只读一次 `now = clock.mono()`，先以 `admissible(new, now)`（未关闭、未停机、`now < deadline`、TLS 会话 `tls_gen ≥` 同一持有者的 `min_admissible_tls_gen`、客户端证书指纹不在吊销集合）判定候选，失败只拒候选（截止 → 超时关闭；代次/吊销 → `bye{E_SESSION_CLOSED, revoked}`；停机 → `bye{E_SESSION_CLOSED, server_stop}`），旧会话、翻动计数与宽限计时都不受影响。通过后：无旧会话 → 提交；同 `client_instance_id` → 顶替（旧会话收到 `bye{E_SESSION_CLOSED, superseded}`）；`duplicate_session: replace` → 取代（`bye{E_SESSION_REPLACED, replaced}`）；`reject`（默认）→ 候选进入 `PREAUTH_PENDING` 并登记 `pending[sid]`（`try/finally` 清除），向旧会话发服务端 `rpc_req{m:"sys.ping"}`（服务端→客户端 `id` 空间独立），在 `duplicate_probe_timeout_ms` 内收到其应答**或任何入站帧**即为存活；探测超时由 `tick()` 判定（FakeClock 可驱动）。探测返回后复核 `new.closed`，再以新的唯一 `now` 判定 `admissible` 与 `active.get(sid)`：仍是旧会话且存活 → `E_DUPLICATE_SESSION` + `STRATEGY_DUPLICATE`（CRITICAL）；仍是旧会话但失联 → 取代；已无会话（旧会话探测期间自然断开）→ 直接提交且不记翻动；另一会话已就位 → `E_DUPLICATE_SESSION`。提交段 `commit_handoff(new, old, now)` 不可失败、不再读钟、不复核期限：`policy.settle_expired(sid, now)`（`now ≥` 宽限截止则先执行撤单决策）→ `evict(old)`（`detach`：按对象身份移出活跃表、解除事件订阅与行情 owner、取消在途任务；随后以 `bye` 为最后 HI 帧有序关闭）+ `flap.record(sid, now)` → 激活新会话（`mark_authenticated`、放宽帧上限、`hello_ack` 后切换编码、同一轮次 `begin_attach` 全部协商账户、发送账户状态）。即使清理回调推进了时钟，已接纳的新会话仍被激活（`T-NB-AUTH-44`）。`on_disconnect` 以对象身份为栅栏：只有 `active.get(sid) is nb` 时才修改活跃表；只有 `terminal_kind ∈ {normal, revoked}`、未在停机且该策略已无活跃会话时才调用断线策略（迟到的 `eof` 回调既不删除新会话也不启动宽限，`T-NB-AUTH-39`）。翻动：`flap.window_s` 内第 `flap.max_replacements` 次取代/顶替触发 `flap.quarantine_s` 隔离（`STRATEGY_FLAPPING`），隔离期内新鉴权得到 `E_SESSION_QUARANTINED{retry_after_ms}`，现存会话不受影响（`T-NB-AUTH-35`）。

**心跳与 `bye`**：服务端对每个 `ACTIVE` 会话每 `hb_interval_ms` 发送 `hb{owner_heads, account_heads?}`（会话编码；只含 LIVE 账户，`account_heads` 仅 `observe_all`）；任何入站帧刷新存活，`hb_timeout_ms` 内无入站帧 → 以 `hb_timeout` 关闭（无 `bye`，按 `normal` 进入断线策略）。会话期入站帧以 `decode_envelope(strict_inbound=True)` 解码，失败 → `bad_frame` 关闭；`rpc_req.id` 缺失或不在 `[1, 2^53-1]`（含 `0`、负数、浮点、布尔、超大整数）→ `bad_frame` 关闭且不发任何 `rpc_resp`（`T-NB-PRO-13`）；未知 `t` 计 `nb_unknown_msg_total`，无匹配在途请求的 `rpc_resp`（含已结束探测的迟到应答）计 `nb_unmatched_rpc_resp_total`，二者与 `hb` 都消耗非 RPC 令牌桶（`inbound_misc_rate_per_s/burst`），耗尽 → `flood` 关闭并计 `nb_flood_close_total{kind=misc_frames}`（`T-NB-PRO-11`、`12`）。服务端主动结束会话时 `bye{code, reason, data?}` 只取 `nb_wire.BYE_COMBINATIONS` 中的组合，经有序优雅关闭作为最后一个 HI 帧发送（WS 上 Close 帧在其后）；送达是尽力而为。

### 20.9 会话、消息目录与事件补发

> 本小节给出会话期线上契约：信封与严格入站解码、消息目录、`bye` 原因、事件补发与实时衔接（同步注册、`resync` 规则表、补发泵与流控、帧缓存、查漏边界与 HI 屏障；裁剪水位与 `seq` 纪元守卫见 §7.11，INV-18）、RPC 方法目录与参数约束（权限与存在性隐藏、数值例外、值域与区间上限）、RPC 分发次序与会话限额、南向保护闸门、错误 `data` 形状与错误出口规则、样例帧（`domain/nb_wire.py`、`northbound/rpc.py` 的静态方法表、`northbound/limits.py`、`northbound/errors.py`）、行情扇出与账户状态投影（会话级订阅、配额与回滚、合并键、版本化收敛）。

**信封与编码**：复用 §4.1 统一信封（`v=1`、`t`、`ts_us`、`id`、`m`、`acc`、`seq`、`pseq`、`p`、`e`），新增可选 `own`（事件 owner，空值省略）；`encode_envelope(own=None)` 不写出该键，Agent 链路帧逐字节不变（`T-NB-PRO-01`、`T-CON-01`）。握手后服务端按 `hello_ack.codec` 编码出站帧：`negotiate_codec_strict` 取 `northbound.codec_preference` 中第一个出现在 `hello.codecs` 的编码，交集为空返回 `None` → `auth_fail{E_INVALID_PARAM}`，不回退 JSON（Agent 链路的 `negotiate_codec` 回退行为不变）；入站帧逐帧按首字节嗅探编码，客户端可混用。`encode_envelope` 只接受 Gateway 自身产生的 `msgspec.Raw`（落库的 `payload_json`，用于事件帧缓存与 `read_events`）：JSON 帧原样嵌入，MessagePack 帧转码，结果与重新编码等价（`T-NB-PRO-02`）；客户端提供的字节永不以 `Raw` 透传。

**严格入站解码**（`decode_envelope(frame, strict_inbound=True)`，D18）：任何北向入站帧（JSON 与 MessagePack）嵌套深度 > 32（顶层信封 map 计 1 层）或在任意深度出现重复键都是发送方违规——会话期以 `bad_frame` 关闭，不取任一重复值继续处理；握手期为 `auth_fail{E_BAD_FRAME}`。JSON 经线性深度预扫 + `json.loads(object_pairs_hook=…)`；MessagePack 经单次迭代扫描，同时检查深度、键类型（只允许 str）、重复键、bin/ext/保留类型、非有限浮点与声明长度；`RecursionError` 一律兜底为 `BadFrameError`。Agent 链路默认 `strict_inbound=False`，取最后值等行为不变，仅 JSON 数据模型校验由递归改为迭代——约 1.5 KB、1500 层嵌套的帧在两种模式下都只会得到 `BadFrameError` 或成功解码（`T-NB-PRO-36`、`T-NB-PRO-37`）。

**整数与请求 `id`**：入站整数一律 `Annotated[int, Meta(ge, le)]` 且不超出 int64；参数以 `msgspec` `strict=True` 解码（禁止 bool/float/字符串 → 整数），越界或类型不符回复 `E_INVALID_PARAM{field}`（`T-NB-CON-01`）。`rpc_req.id ∈ [1, 2^53-1]`（`nb_wire.RpcReqHead`），缺失、越界或与本会话仍在途的客户端请求重复 → `bad_frame` 关闭且不发送任何 `rpc_resp`。客户端→服务端与服务端→客户端（仅 `sys.ping` 存活探测）的 `id` 空间相互独立；无对应在途请求的 `rpc_resp` 静默忽略并计 `nb_unmatched_rpc_resp_total`；鉴权后的未知 `t` 忽略并计 `nb_unknown_msg_total`，不关闭会话。

**消息目录**（服务端发出的帧除 `quote` 为 LO 外均为 HI；`p` 列为 `domain/nb_wire.py` 或复用的 `domain/models.py` 类型，`nb_wire.MESSAGE_TYPES` 为机器可读索引）：

| `t` | 方向 | 信封字段 | `p` |
|---|---|---|---|
| `challenge` / `hello` / `hello_ack` / `auth_fail` | 握手（§20.8） | — | `Challenge` / `Hello` / `HelloAck` / 无（`e`） |
| `ack` / `order_update` / `trade` | S→C | `acc`、`seq`、`pseq`、`own?` | `AckPayload` / `OrderSnapshot` / `TradeReport` |
| `replay_done` | S→C | `acc`、`seq` | `ReplayDoneP{owner_head}` |
| `resync` | S→C | `acc`、`seq` | 省略 |
| `account_status` | S→C | — | `AccountStatusDTO{account_id, account_type, readiness, state_ver, ts_us}` |
| `quote` | S→C（LO，合并键 `q:<symbol>`） | — | `QuoteSnapshot` |
| `hb` | S→C | — | `HbServer{owner_heads, account_heads?}`（`account_heads` 仅 `observe_all`） |
| `hb` | C→S | — | `HbClient{last_seq_map?}`（仅用于 `nb_client_lag_events` 指标） |
| `rpc_req` / `rpc_resp` | 双向 | `id`；请求带 `m` | 方法参数 / 结果（见方法目录）；失败为 `e={code, msg, data?}`，`p` 与 `e` 只含其一 |
| `bye` | S→C（会话最后一个 HI 帧） | — | `Bye{code, reason, data?}` |

`pseq` 为同一 owner 在该账户的上一条 `seq`（无则 0），构成每个 `(acc, own)` 的前驱链；owner 为空的事件省略 `own`。同一事件发往不同会话的帧内容相同。`t="bar"` 与合并键 `b:<period>:<symbol>` 预留给 K 线推送；`channel_mode="split"` 与 Level-2 保留；新增可选字段与新增 `t` 属兼容变更，不提升 `v`。

**`bye` 原因与 SDK 行为**（`nb_wire.BYE_COMBINATIONS`；只有 `event_too_large` 带 `data={acc, seq}`）：

| `bye.code` | `reason` | 服务端触发 | SDK 行为 | WS 关闭码 |
|---|---|---|---|---|
| `E_SESSION_REPLACED` | `replaced` | `duplicate_session: replace` 取代 | 停止重连，`REPLACED` | 1008 |
| `E_SESSION_CLOSED` | `superseded` | 同 `client_instance_id` 新会话顶替 | 不重连（新会话已在本实例另一连接上） | 1008 |
| `E_SESSION_CLOSED` | `server_stop` | 计划停机 | 普通退避重连 | 1001 |
| `E_SESSION_CLOSED` | `revoked` | `close_sessions(...)` 吊销处置 | 鉴权类退避（30 s + 抖动） | 1008 |
| `E_PAYLOAD_TOO_LARGE` | `event_too_large` | 必交事件超过客户端收帧上限 | `FAILED`（永久，需提升 `max_frame_bytes`） | 1009 |
| （无 `bye`） | `hb_timeout`/`slow_consumer`/`bad_frame`/`flood` | 传输级关闭 | 普通退避重连（仅确定性解码/协议失败计入毒事件检测） | 见 §20.5 |

`bye` 经有序优雅关闭发送（§20.5）：WS 上 Close 帧只在其冲刷之后写出；送达是尽力而为，SDK 不依赖其必达。

**事件补发与实时衔接**（D13；`northbound/events.py`；总线算法见 §7.7，裁剪水位与纪元守卫见 §7.11）：

- **同步注册**：Hub 在 `hello_ack` 入队之后的同一同步段内（零 `await`）由 `EventDelivery.attach_all` 为全部协商账户依次完成纪元判定与 `attach_event_subscriber_sync`（`check_account` + `begin_attach`），订阅者是会话的 `StrategyEventSink`；此后提交的事件对 LIVE 账户经 `_publish` 实时入队、对 REPLAYING 账户由补发覆盖，因此 `hello_ack` 同轮次提交的事件不丢失，且排在只要实时账户的 `replay_done` 之后（`T-NB-EVT-13`）。`N = -1`（`last_seq_map` 缺省该账户）只要实时：立即 `replay_done{seq=head, p.owner_head}`，不起补发任务（`T-NB-EVT-12`）；`N > 0`、纪元相同且 `N ≤ head` 时续传 `seq > N`，补发期间提交的事件由补发覆盖、不重不漏，`replay_done` 后转实时（`T-NB-EVT-11`）。
- **`resync` 规则表**（`N = hello.last_seq_map.get(acc, -1)`，`E = hello.seq_epoch`（省略即空串），`H` = 账户 head，`L` = 保留下界 `retention_low`；`resync{H+1}` 之后发 `replay_done{H}` 并只推送新事件；`resync{L}` 之后从 `L` 起补发；每个 `resync` 计 `nb_gap_resync_total{kind}`）：

| 规则 | 条件（逐账户判定） | 该账户的服务端帧 | `kind` | 用例 |
|---|---|---|---|---|
| 纪元变化 | `N > 0` 且 `E` 为空或 `E ≠ seq_epoch` | `resync{H+1}` → `replay_done{H}` → 实时 | `epoch` | `T-NB-EVT-14` |
| 首次连接 | `N = 0`、`E` 省略或为空、`L = 1` | 从 `seq=1` 全量补发 → `replay_done`，无 `resync` | — | `T-NB-EVT-15` |
| 旧纪元待重置 | `N = -2`（不论 `E`） | `resync{H+1}` → `replay_done{H}` → 实时 | `stale_epoch` | `T-NB-EVT-16` |
| 游标超前 | `N > H`（纪元相同） | `resync{H+1}` → `replay_done{H}` → 实时 | `ahead` | `T-NB-EVT-17` |
| 超出保留期 | `0 < N ≤ H`（纪元相同）且 `N + 1 < L` | `resync{L}` → 从 `L` 补发 → `replay_done` | `retention` | `T-NB-EVT-18` |
| 同一 `hello` 混合 | 纪元已变：旧纪元已存账户 A 的 `N > 0`，新增 earliest 账户 B 的 `N = 0` | A：`resync{H_A+1}`；B：无 `resync`，从 `seq=1` 全量补发 | `epoch`（仅 A） | `T-NB-EVT-33` |
| `N = 0` 与纪元无关 | `N = 0`，`E` 为空、相同或不同 | `L = 1`：从 `seq=1` 补发、无 `resync`；`L > 1`：`resync{L}` → 从 `L` 补发 | `retention`（仅 `L > 1`） | `T-NB-EVT-34` |

判定顺序为 `N = -1` → `N = 0` → `N = -2` → `E` 为空或不符 → `N > H` → 续传（`begin_attach` 内 `N + 1 < L` 时先 `resync{L}`）；`E` 不符时 `N > H` 计为 `epoch`（旧纪元的游标在新纪元中无意义）。`N = -2` 是 SDK 声明"该账户持久化游标属于旧纪元、尚未完成 `resync`"（D21），服务端必然先发 `resync{H+1}`；`N = 0` 恒为"当前纪元最早可得处"，只有无存储记录的 earliest 账户或从未处理过事件的账户会发送 0。
- **补发泵与流控**：每会话至多一个补发任务（`nb-replay-<session_id>`），按账户轮转，每次对一个账户调用 `continue_event_replay(max_batches=1, max_bytes=replay_batch_max_bytes, frame_size=帧长)`：每批至多 500 行（可见性下推 SQL 并带 `LIMIT`，`observe_all=false` 的稀疏补发只物化可见行），字节预算在**发送前**判定（本批已发字节 + 下一帧超限时该帧留到下一批；单帧大于预算时独占一批，`T-NB-EVT-35`），每批之后 `wait_capacity()` = `peer.wait_hi_below(replay_hi_watermark_bytes)`（总让出至少一次）。因此补发阶段 HI 积压不超过 `replay_hi_watermark_bytes + max(replay_batch_max_bytes, 客户端 max_frame_bytes)`，多账户也不叠加（`T-NB-EVT-19`、`T-NB-EVT-22`），稀疏补发期间其他会话的心跳与 RPC 照常处理（`T-NB-EVT-20`）。会话关闭时取消补发任务并 `detach_event_subscriber`。
- **帧缓存与事件帧**：Hub 级 `EventFrameEncoder` 维护 `(acc, seq, codec) → bytes` 的 LRU，按帧字节总和限额 `frame_cache_max_bytes`（每次插入即淘汰最久未用项；单帧超过限额时照常返回但不缓存，`T-NB-EVT-09`）。JSON 帧以 `msgspec.Raw(payload_json)` 拼接 `p`，MessagePack 帧对其转码；`ts_us` 为事件提交时间、owner 为空时省略 `own`，因此同一事件发往任何会话（实时或补发）的帧字节相同、每种编码只编码一次（`T-NB-EVT-07`），且与 `wire_golden/northbound/frames` 的 `ack`/`order_update`/`trade` 样本一致（`T-NB-EVT-08`）。
- **关闭与计数**（每会话至多计一种关闭原因）：事件帧长度超过会话 `hello.max_frame_bytes` → 有序优雅关闭并以 `bye{E_PAYLOAD_TOO_LARGE, event_too_large, data:{acc, seq}}` 为最后一帧（WS 关闭码 1009），实时与补发同样处理、不跳过该事件，计 `nb_event_too_large_total`（`T-NB-EVT-10`）；总线随后的 `on_detach("overflow")` 因会话已在关闭中不再计 `nb_slow_consumer_total`（对端已断开但 Hub 尚未处理断开时同样不计，`T-NB-EVT-32`）。实时阶段 HI 入队超过 `hi_queue_max_bytes` → 传输以 `slow_consumer` 关闭（无 `bye`），计 `nb_slow_consumer_total`，事件不被静默丢弃，客户端以游标重连补齐（`T-NB-EVT-21`）。
- **查漏边界**：`replay_done{acc, seq=H, p.owner_head}` 的 `owner_head = owner_last[(acc, strategy_id)]`（无则 0）与 `H` 在同一同步点读取；服务端 `hb.owner_heads` 与 `observe_all=true` 会话的 `hb.account_heads` 只含 LIVE 账户，补发中的账户两者都不出现（`T-NB-EVT-24`、`T-NB-EVT-25`）。本会话某账户的**基线**为补发起点 `N`（`resync{L}` 之后为 `L-1`），只要实时或 `resync{H+1}` 时为当时的 `H`；`observe_all=false` 会话的补发与实时都不含他人事件，`pseq` 链只沿自身 owner（`T-NB-EVT-23`）。客户端 `hb.last_seq_map` 只用于指标 `nb_client_lag_events{strategy}`：对已报告游标 `N ≥ 0` 的 LIVE 账户求和 `max(0, H' − N)`（`observe_all` 会话 `H'` 为账户 head，否则为自身 owner 最新 `seq`），格式不符时忽略、不关闭会话。
- **HI 屏障**：事件在 UoW 提交后的 `after_commit_io` 中同步 `_publish` 进入会话 HI 队列；`hb`（`tick()` 内）与 `replay_done`（`begin_attach` 或补发批次内）在读取 head 的同一同步段入队，HI 为 FIFO ⇒ 帧携带 `H` 时，本会话可见、`基线 < seq ≤ H` 的事件都已先于该帧入队。SDK 的查漏比较以 `max(…, base[acc])` 为下限（D21），因此只要实时或续传跳过的历史不会误报（随机交错下的性质测试 `T-NB-EVT-26`）。

**RPC 方法目录与参数约束**（D17；`northbound/rpc.py` 的 `NB_METHODS` 为唯一静态方法表——下表与之逐行反射比对，`T-NB-PRO-27`；参数与结果 Struct 见 `nb_wire.RPC_TYPES`，键、类型、默认值、可空与上下界以 `nb_wire.schema.json` 为权威；北向不提供目录外方法，分发只经显式的方法 → 处理器映射，运维方法 `pause/resume/resolve_order/reconcile/diag_rpc/release_quotes_now/agents_status/risk_status/health/metrics_snapshot/fetch_ticks/agent_caps` 不在表中 → `E_METHOD_NOT_FOUND`，无审计、无副作用，INV-17）。"类别"列的 `·优先` 表示优先通道（`NB_PRIORITY_METHODS`）；"Agent / 南向"列给出是否可能触达 Agent（`✔` 总是、`仅 fallback` 只在 `fallback=true` 时）及其占用的全局闸门；"副作用"列即 `NbMethodSpec.side_effect`：

| `m` | `p`（括号内为约束与默认值） | 类别 | Agent / 南向 | 副作用 | 结果 `p` |
|---|---|---|---|---|---|
| `place_order` | `account_id, client_order_id(^[A-Za-z0-9_.:-]{1,64}$), biz, symbol?, qty?(≥1), amount_e4?(≥1), price_type="LIMIT", price_e4?(≥1), protect_price_e4?(≥1), tags?(≤8 项，键值各 ≤32), takeover_id?, round?` | trade | — | ✔ | `{order, ack_seq?, duplicate}` |
| `cancel_order` | `account_id, order_uid?(≥1), client_order_id?, client_cancel_id?`（`order_uid` 与 `client_order_id` 恰给其一） | trade·优先 | — | ✔ | `{cancel_uid, order, cancel_state, ack_seq?}` |
| `cancel_all` | `account_id?, symbol?` | trade·优先 | — | ✔ | `{cancelled:[{order_uid, cancel_uid, cancel_state}], cancelled_count, skipped, truncated}` |
| `get_order` | `order_uid(≥1)` | read | — | — | `{order}` |
| `query_orders` | `account_id?, strategy_id?, symbol?, trading_day?(YYYYMMDD), states?(≤16), limit(1..1000)=100, offset(0..100000)=0, after_uid?(≥0), client_order_ids?(1..100 项), include_unproven=false` | read | — | — | `{orders, as_of?}` |
| `query_trades` | `account_id?, order_uid?, strategy_id?, symbol?, trading_day?, limit(1..1000)=100, offset(0..100000)=0` | read | — | — | `{trades}` |
| `get_asset` | `account_id, max_age_ms(0..86400000)=1000, with_req_start=false` | read | ✔ / light | — | `{account_type, stock?, credit?, req_start_us?, link_epoch?, stale?}` |
| `get_positions` | `account_id, max_age_ms(0..86400000)=1000, with_req_start=false` | read | ✔ / light | — | `{positions, req_start_us?, link_epoch?, stale?}` |
| `get_debts` | `account_id, max_age_ms(0..86400000)=1000` | read | ✔ / light | — | `{debts}` |
| `get_account_status` | `{}` | read | — | — | `{accounts:[AccountStatusDTO]}` |
| `read_events` | `account_id, after_seq(0..2^63-1), limit(1..500)=500, owner?` | read | — | — | `{events:[{account_id, seq, pseq, own?, type, order_uid?, ts_us, payload}]}` |
| `subscribe_quotes` | `symbols(1..500 项), level="LEVEL_1"` | quote | ✔ / light | ✔ | `{subscribed, newly_subscribed, failed}` |
| `unsubscribe_quotes` | `symbols(1..500 项), level="LEVEL_1"` | quote | — | ✔ | `{unsubscribed}` |
| `get_snapshot` | `symbols(1..500 项), level="LEVEL_1", fallback=false` | quote | 仅 fallback / light | — | `{entries:{sym:{q?, age_ms?, stale}}}` |
| `get_instrument_detail` | `symbol, max_age_s(0..86400)=3600` | quote | ✔ / light | — | `{detail}`（无 `raw`） |
| `get_market_data` | `symbols(1..50 项), period(∈ PERIODS), start_time(^(\d{8}(\d{6})?)?$)="", end_time(同)="", count(-1 或 1..100000)=-1, fields?(≤32 项，各 ≤32), dividend_type(∈ DIVIDEND_TYPES)="none", fill_data=true` | quote | ✔ / heavy | — | `{data:{sym:{columns, index, rows}}}`（无 `source_agent_id`） |
| `download_history_data` | `symbols(1..500 项), period(∈ PERIODS), start_date(YYYYMMDD), end_date(YYYYMMDD)` | download | ✔ / heavy | ✔ | `{job}`（无 `agent_id`） |
| `download_status` | `job_id(1..64)` | download | ✔ / heavy | — | `{job}` |
| `get_etf_info` | `symbol`（无 `include_stocks`，携带按未知字段忽略） | quote | ✔ / light | — | `{etf}`（无 `constituents_raw`） |
| `get_etf_valuation` | `symbols(1..500 项)` | quote | ✔ / light | — | `{valuations:{sym:EtfValuation}}` |
| `get_bond_info` | `symbol` | quote | ✔ / light | — | `{bond}` |
| `get_sector_list` | `category(≤64)=""` | quote | ✔ / heavy | — | `{sectors}` |
| `get_sector_stocks` | `sector(1..64)` | quote | ✔ / heavy | — | `{symbols}` |
| `get_divid_factors` | `symbol, start_date(^(\d{8})?$)="", end_date(同)=""`（空串 = 不限该端） | quote | ✔ / light | — | `{factors}` |
| `get_trading_dates` | `market(^[A-Z]{2,4}$), start_date(YYYYMMDD), end_date(YYYYMMDD)` | quote | ✔ / light | — | `{dates}` |
| `get_quote_channel` | `{}` | quote | — | — | `{url, server_curve_public_key?, topic_prefix, hb_topic, codec, hb_interval_ms}` |
| `sys.ping` | `{}` | any·优先 | — | — | `{server_us}` |
| `get_account_mappings` | `include_revoked=false, agent_id?(1..64)` | catalog | — | — | `{mappings, server_us}` |
| `get_discovered_accounts` | `status∈{pending,ignored,approved,all}="pending", agent_id?(1..64)` | catalog | — | — | `{agents, items, server_us}` |
| `get_session_policy` | `with_config=false` | any | — | — | `{cancel_on_disconnect, disconnect_grace_ms, duplicate_session, takeover_required, managed, session_guard, account_modes, daily_actions_limited, effective_calendar, config_rev?, config?}` |
| `get_allocation` | `account_id, owner?` | read | — | — | `{account_id, owner, owner_version, owner_seq, ts_us, account_day, ready, not_ready_reason?, cash_e4, reserved_cash_e4, free_cash_e4, frozen, unproven, positions, credit?}` |
| `confirm_takeover` | `session_id(1..64), takeover_id, run_id?(1..64), basis={}, adopt_uids(≤2000)=[], unresolved(≤100)=[], unresolved_total=0, batch_seq(≥1)=1` | trade | — | ✔ | `{accepted, reason?, takeover_id, round, missing_uids, missing_count, intents, collected_unresolved, unresolved_total, replayed}` |

- **权限**（D11）：`trade` 需 `can_trade`，`download` 需 `allow_download`，`catalog` 需 `allow_account_catalog`——三者在参数解码与任何查找之前判定（未授权策略即使参数非法也回 `E_FORBIDDEN`，无落库、审计与 Agent 调用）；`read`/`quote` 只需已鉴权。`catalog` 类严格只读，且仅作用于两个目录方法（`AccountMappingDTO`/`DiscoveredAccountDTO`/`DiscoveryAgentDTO` 允许 `agent_id` 作为目录控制面关联键的唯一窄豁免，资金号一律掩码，不含操作者/IP/UA/备注/他策略 id）；`catalog` 能力不扩大 `allowed_accounts`，对 `in_scope=false` 账户的交易或资金/持仓/事件查询仍返回 `E_FORBIDDEN`。显式 `account_id` 必须属于会话协商账户，否则 `E_FORBIDDEN`——未授权的已配置账户与不存在的账户逐字节相同。下单 owner 恒为会话 `strategy_id`（参数 Struct 无 owner/`strategy_id`/`source`/`agent_id`，携带按未知字段忽略）；`cancel_order` 次序固定为 ① 交易权限 ② 恰给其一 ③ 账户范围 ④ `order_uid` 路径经 `get_order`（不存在/他账户/不可见与账户不符统一 `E_ORDER_NOT_FOUND`，仅可见的他人订单为 `E_FORBIDDEN`），`client_order_id` 路径只在本策略命名空间查找；`cancel_all` 的范围 = 会话账户 ∩ owner=sid，越权账户在扫描与审计之前拒绝。`observe_all` 只扩大读取（订单、成交、事件），`observe_all=false` 时请求他人 `strategy_id`/`owner` 返回空列表。下载作业按策略映射（`job_id → agent_id`，跨会话共享、进程内 LRU 256、重启清空），他人作业、已淘汰与未知作业统一 `E_NOT_FOUND`，结果不含 `agent_id`。
- **字符串参数**：`account_id` 匹配逻辑账户正则 `^[a-z0-9_]{1,32}$`，`strategy_id`/`owner` 匹配策略正则，`symbol` 1–32 字符；越界一律 `E_INVALID_PARAM{field}`。
- **数值契约与例外**：请求中的价格、金额、数量为 int64（`*_e4`），浮点、十进制字符串、布尔或超出 int64 → `E_INVALID_PARAM{field}`，不落库。例外仅限：`get_market_data` 返回的 QMT **原始行情表**（`columns/index/rows`，单元为有限 float64，NaN/Inf 一律输出 `null`，与 `Broker*` DTO 同属原始表例外，整数化 K 线由 `bar` 引入）；查询用日期时间字符串 `trading_day/start_time/end_time/start_date/end_date`；嵌套复用领域类型按原定义输出的字段；QMT 原拼写的 `period`、`dividend_type`。
- **查询值域（冻结）**：`PERIODS = {tick, 1m, 5m, 15m, 30m, 60m, 1d, 1w, 1mon, 1q, 1hy, 1y}`、`DIVIDEND_TYPES = {none, front, back, front_ratio, back_ratio}`（`Literal` 值域，QMT 原拼写），值域外 → `E_INVALID_PARAM{field, supported}`。`get_market_data` 的 `count=0` → `{field:"count"}`；`count=-1` 时 `start_time` 必填（缺失 → `{field:"start_time"}`），且区间按**自然日闭区间计数** `(end_date − start_date).days + 1`（取两端的日期部分；`end_time=""` 以 Gateway 时区的当日计）不超过 `tick` 1 日、`1m/5m/15m/30m/60m` 31 日、其余周期 3660 日，越界 → `E_INVALID_PARAM{field:"start_time"}`；`count=-1` 时日期/时间不成立（如 `20261340`、`25` 时）→ 对应 `{field}`；起止颠倒不视为越界（不报错，结果为空由 Agent 决定）。以上全部在 Hub 内判定，零 Agent 调用；`count ≥ 1` 不受区间上限约束（行数天然 ≤ `count × len(symbols)`）。
- **结果**：全部结果 `p` 为 map；只读方法（副作用列为 `—`）结果编码后超过客户端 `hello.max_frame_bytes` → `E_PAYLOAD_TOO_LARGE`（会话保持），有副作用方法永不返回该码（结果构造紧凑，`cancel_all` 可截断）。`cancel_all` 结果是非多态静态类型 `CancelAllResultDTO`：`cancelled` 恒为数组（按 `order_uid` 升序），未截断时 `truncated=false` 且 `cancelled_count == len(cancelled)`，超出客户端收帧上限时以二分取能装入帧的最长前缀（可能为 `[]`）、`cancelled_count` 为精确总数、`truncated=true`（`T-NB-CON-09`、`T-NB-PRO-21`）。`cancel_all` 不是幂等命令，结果未知时须先 `query_orders` 再决定是否重发。`place_order` 以 `(sid, client_order_id)` 幂等：相同参数重试返回原订单、`duplicate=true`、原 `ack_seq`，不产生新 `ack`；LIVE 账户上新建订单的 `ack` 事件帧先于其 `rpc_resp` 入队（同步提交 → 总线实时投递 → 应答）。
- `read_events` 元素 `EventRecordDTO.payload` 为受信 `Raw`，按同级 `type ∈ {ack, order_update, trade}` 解码为 `AckPayload`/`OrderSnapshot`/`TradeReport`。北向结果视图 `NbInstrumentDetail`、`NbEtfInfo`、`NbDownloadJob`、`NbMarketData` 不含内部或原始字段（`T-NB-CON-02`）。

**RPC 分发次序与会话限额**（D16，`northbound/rpc.py` + `northbound/limits.py`）：`on_frame` 内同步执行 ① `id` 缺失/越界/与在途请求重复 → `bad_frame` 关闭、不回任何 `rpc_resp`（在途 = 已受理且尚未应答，含尚未开始执行的请求）② `begin_shutdown()` 之后 → `E_BUSY{stopping}`（不执行）③ 通道令牌（优先方法用 `priority_rate_per_s/priority_burst`，其余——含目录外名称——用 `rpc_rate_per_s/rpc_burst`）不足 → `E_BUSY{rate}` ④ 目录外 → `E_METHOD_NOT_FOUND` ⑤ 方法权限 ⑥ 严格参数解码 ⑦ 跨字段与区间校验 ⑧ 账户范围；随后处理器在 Hub 自有任务中运行（登记于 `s.rpc_tasks`，会话关闭即取消），开始时占用本通道的在途名额——普通 `max_inflight_rpcs`、优先 `max_inflight_priority_rpcs` 各自独立，满 → 立即 `E_BUSY{inflight}`，**从不暂停读取**。在途按"已开始、未应答"计：不挂起即完成的处理器（数据库读、交易命令）不占名额，所以一批廉价请求只受令牌桶约束，而等待 Agent 的请求一直计数到应答。每个 `E_BUSY` 应答消耗 `busy_replies` 令牌（容量与每秒补充均为 `rpc_burst`），耗尽 → `flood` 关闭（`nb_flood_close_total{kind=busy_replies}`）；非 RPC 入站帧的 `misc_frames` 闸门见 §20.8。任一会话的令牌、在途与洪泛关闭都不影响其他会话。

**南向保护闸门**：`light`/`heavy` 是 Hub 级全局 FIFO 许可（`agent_bound.light_concurrency/heavy_concurrency`，默认 8/2），成员即上表"Agent / 南向"列；交易与对账路径（下单、撤单、`cancel_all`、断线撤单）从不经过闸门。缓存命中不占许可：`get_asset/get_positions/get_debts` 先经门面 `peek_*`（§10）以抬升后的 `max_age_ms` 探查账户缓存，`get_etf_info` 先探查日内缓存，`get_snapshot{fallback:false}` 只读 LVC；未命中才取许可。许可在 RPC 任务中获取，等待上限为该方法对应 Agent 请求的链路超时（`agent_listen.rpc_timeouts_ms`：`get_market_data` 30 s、`get_instrument_detail` 5 s 等），到期由 `tick()` 判定 → `E_BUSY{agent_busy}`（该请求从未发往 Agent）；取得后由 Hub 自有任务执行门面调用并**持有许可直到该调用实际结束**（Agent 应答、链路级超时或断开）——客户端本地超时、会话关闭或 RPC 任务被取消都不释放许可，因此任一时刻北向查询在一条 Agent 链路上的在途数 ≤ `light + heavy`（另加 QuoteHub 至多 1 个行情预填充）。`subscribe_quotes` 先同步预留配额（`fanout.reserve`：`LEVEL_2`、规范化与 `max_quote_symbols` 按"已订阅 ∪ 在途预留"计，超限 `E_FORBIDDEN{reason:"max_quote_symbols"}`，零 Agent 调用），在会话订阅锁内只对门面调用取 `light` 许可；该调用若在会话关闭后才结束，Hub 任务再次 `release_quote_caller`。账户读取的 `max_age_ms` 抬升到不低于 `min_account_refresh_ms`（默认 1000），同一 `(账户, 类别)` 的并发刷新由 `AccountCache` 合并为一次 Agent 请求。

**错误 `data` 形状**（`nb_wire.ERROR_DATA_TYPES`；`msg` 取按错误码固定的文本，未列出的错误码不带 `data`）：

| code | `data` |
|---|---|
| `E_INVALID_PARAM` | `{field?, supported?}`（参数越界 `field`；值域外另带 `supported`；`channel_mode` 不支持时只有 `supported:["multiplexed"]`） |
| `E_FORBIDDEN` | `{unexpected?, reason?}`（握手账户越权列出 `unexpected`；行情配额超限 `reason:"max_quote_symbols"`） |
| `E_SESSION_QUARANTINED` | `{retry_after_ms}` |
| `E_BUSY` | `{reason}`，`reason ∈ {inflight, rate, agent_busy, stopping}` |
| `E_IDEMPOTENCY_CONFLICT` | 以 `reason` 判别：`{reason:"conflict_out_of_scope"}`（不含账户、订单号或快照）、`{reason:"conflict", existing:<OrderSnapshot>}`（下单）、`{reason:"conflict", existing_order_uid, cancel_uid}`（`client_cancel_id`） |

**错误出口规则**（D11，`northbound/errors.py`；`T-NB-AUZ-16`）：所有 `rpc_resp.e` 与 `auth_fail.e` 都由 `error_body(code, data)` 构造——`msg` 只取 `NB_ERROR_MESSAGES[code]`（与北向黄金向量一致的固定英文短语，如 `E_INVALID_PARAM` → `"invalid parameter"`、`E_ORDER_NOT_FOUND` → `"order not found"`；表中未显式列出的码由码名派生，如 `E_QMT_DATA_NOT_READY` → `"qmt data not ready"`），从不携带内部消息、账户名、订单号或堆栈；未知码收敛为 `E_INTERNAL`；未预期异常 → `E_INTERNAL` 且无 `data`（只写日志）。`data` 按上表白名单重建：其它键丢弃、形状不符整体丢弃；`E_BUSY` 恒带 `reason`（Hub 以下产生的 `E_BUSY`——Agent 链路在途饱和——记为 `agent_busy`）；`E_FORBIDDEN.reason` 只允许 `max_quote_symbols`；`E_INVALID_PARAM.field` 只能是该方法的参数名，`supported` 只随 `period`/`dividend_type`（握手为 `channel_mode`）出现；`E_IDEMPOTENCY_CONFLICT` 只有能证明在会话范围内的冲突带 `existing` 或 `existing_order_uid + cancel_uid`，其余一律 `conflict_out_of_scope`。Agent 侧的已知错误码原样透传（`code` 不变、`msg` 为该码的固定文本、无 `data`）。

**样例帧**（以对应 DTO 严格解码，`T-NB-DOC-02`；同一代码块内的 `rpc_resp` 按 `id` 对应前面的 `rpc_req`）：

```json
{"v":1,"t":"trade","ts_us":1765000000001001,"acc":"htsc_stock_01","seq":1206,"pseq":1205,"own":"alpha1","p":{"trade_uid":1,"order_uid":1,"strategy_id":"alpha1","client_order_id":"cid-001","account_id":"htsc_stock_01","symbol":"600000.SH","exchange":"SH","trading_day":"20261202","side":"BUY","biz":"BUY","price_e4":102300,"qty":500,"amount_e4":51150000,"commission_e4":15345,"broker_trade_id":"T500001","broker_order_id":"100001","trade_time":"093005","source":"CALLBACK","recv_us":1765000000001000}}
{"v":1,"t":"replay_done","ts_us":1765000000000001,"acc":"htsc_stock_01","seq":1207,"p":{"owner_head":1206}}
{"v":1,"t":"resync","ts_us":1765000000000001,"acc":"htsc_stock_01","seq":1300}
{"v":1,"t":"account_status","ts_us":1765000000000001,"p":{"account_id":"htsc_stock_01","account_type":"STOCK","readiness":"READY","state_ver":5,"ts_us":1765000000000001}}
{"v":1,"t":"hb","ts_us":1765000000000001,"p":{"owner_heads":{"htsc_stock_01":1206,"htsc_credit_01":0},"account_heads":{"htsc_stock_01":1207,"htsc_credit_01":0}}}
{"v":1,"t":"hb","ts_us":1765000000000001,"p":{"last_seq_map":{"htsc_stock_01":1206,"htsc_credit_01":-1}}}
{"v":1,"t":"bye","ts_us":1765000000000001,"p":{"code":"E_SESSION_CLOSED","reason":"superseded"}}
{"v":1,"t":"bye","ts_us":1765000000000001,"p":{"code":"E_PAYLOAD_TOO_LARGE","reason":"event_too_large","data":{"acc":"htsc_stock_01","seq":1208}}}
```

```json
{"v":1,"t":"rpc_req","ts_us":1765000000000001,"id":10,"m":"get_account_status","p":{}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":10,"p":{"accounts":[{"account_id":"htsc_credit_01","account_type":"CREDIT","readiness":"RECONCILING","state_ver":2,"ts_us":1765000000000001},{"account_id":"htsc_stock_01","account_type":"STOCK","readiness":"READY","state_ver":5,"ts_us":1765000000000001}]}}
{"v":1,"t":"rpc_req","ts_us":1765000000000001,"id":11,"m":"subscribe_quotes","p":{"symbols":["600000.SH","000001.SZ"]}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":11,"p":{"subscribed":["600000.SH"],"newly_subscribed":["600000.SH"],"failed":{"000001.SZ":"E_QMT_REJECTED"}}}
{"v":1,"t":"rpc_req","ts_us":1765000000000001,"id":12,"m":"cancel_all","p":{"account_id":"htsc_stock_01","symbol":"600000.SH"}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":12,"p":{"cancelled":[{"order_uid":1,"cancel_uid":2,"cancel_state":"SENT"}],"cancelled_count":5000,"skipped":0,"truncated":true}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":13,"e":{"code":"E_INVALID_PARAM","msg":"invalid parameter","data":{"field":"period","supported":["tick","1m","5m","15m","30m","60m","1d","1w","1mon","1q","1hy","1y"]}}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":14,"e":{"code":"E_IDEMPOTENCY_CONFLICT","msg":"idempotency conflict","data":{"reason":"conflict_out_of_scope"}}}
```

服务端发起的存活探测（服务端→客户端独立 `id` 空间）：

```json
{"v":1,"t":"rpc_req","ts_us":1765000000000001,"id":1,"m":"sys.ping","p":{}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":1,"p":{"server_us":1765000000000001}}
```

**行情与账户状态**（`northbound/fanout.py`，D14；QuoteHub 侧的订阅事务、共享单飞与上游确认见 §9）：

- **扇出与合并键**：Hub 级唯一 `QuoteSink`（`NbQuoteFanout`）按自身 `symbol → {会话}` 索引过滤，只向订阅了该标的的会话推送 `t="quote"`（`p` 为 map 编码的 `QuoteSnapshot`，价格 / 金额字段为 `*_e4`，信封不带 `acc`/`seq`）；每次 LVC 更新按编码各编码一次，同编码会话共享帧字节；优先级 LO、合并键 `q:<symbol>`（未写出的旧帧被同键新帧原位替换，计 `nb_quotes_coalesced_total`；会话 LO 键数达 `lo_max_keys` 时逐出最旧键）。`t="bar"` 与合并键 `b:<period>:<symbol>` 预留给 K 线推送（Issue #10），本期不使用。
- **会话 owner 与串行化订阅**：订阅归属会话 `ctx.caller_id = "strategy:<sid>:<session_id>"`；同一会话的 `subscribe_quotes`/`unsubscribe_quotes` 按到达顺序持会话订阅锁执行——订阅后紧接退订时，退订等待订阅完成，两个应答按序到达，退订应答之后不再有该标的行情。`subscribe_quotes` 在任何 Agent 调用之前同步应答以下拒绝且不改变已有订阅：`level=LEVEL_2` → `E_UNSUPPORTED_QUOTE_LEVEL`；非法标的 → `E_INVALID_PARAM{field:"symbols"}`；规范化（大小写归一、重复项只计一个配额单位）后按 `已订阅 ∪ 在途预留` 计算的标的数超过 `max_quote_symbols` → `E_FORBIDDEN{reason:"max_quote_symbols"}`。通过后经 `light` 许可调用 `subscribe_quotes(..., prefill=True, rollback_failed=True)`，预留在调用结束时归还。
- **回滚与本地释放**：上游整单失败（超时、链路断开、调用方取消）只回滚本次调用新增的 owner，会话调用前已持有的标的照常持有并继续推送；逐只失败的标的不被持有，结果 `subscribed` 与 `failed` 严格不相交。`unsubscribe_quotes` 按"① 移出索引 → ② `drop_lo(q:*)` 清除该会话尚未写出的 LO 帧 → ③ 本地释放 owner → ④ `rpc_resp`"执行；上游退订在 `unsubscribe_linger_s` 防抖期满后由 QuoteHub 后台完成，其失败不影响北向退订。会话关闭同步移出索引并 `release_quote_caller`（已订阅与在途等待）；会话关闭后才完成的订阅由处理器再次释放、结果丢弃。新会话须重新订阅：防抖期内命中上游已确认的订阅（不触达 Agent），防抖到期（退订在途或已完成）之后的订阅真实触达上游。
- **账户状态投影**：Hub 为每个账户维护最新值 `(readiness, account_type, state_ver)`；`state_ver` 是 Hub 进程内的单调整数，每次重读得到的值与当前值不同即 +1，从不比较墙钟（`ts_us` 只是观察到该值的时间，墙钟回拨后可能变小）。重读一律调用 `accounts_overview`：单消费者任务读取 `account_status_changes()` 后按账户重读（通知内容不被信任，迟到的旧通知不会使状态回退），`tick()` 每 `account_status_reconcile_s` 全量重读一次（弥补队列溢出丢失的通知）。投递：`hello_ack` 之后立即为每个协商账户发送一次当前值；之后每个 `tick()` 对 `state_ver > sent_ver[acc]` 的账户至多发一帧（同一 tick 内的中间状态被合并，最终状态必达）；另按各会话自身节奏每 `account_status_refresh_s` 无条件重发全部账户的当前值（逐会话，无全局去重）。`account_status` 为 HI 帧，永不被行情 LO 逐出，慢读会话在行情洪泛中仍收敛到最新状态（持续不读者按 `slow_consumer` 断开，重连后获得初始快照）。`get_account_status` 返回同一投影（先重读所请求的账户）。`state_ver` 只在同一 Gateway 进程内可比较：客户端在每个新会话的 `hello_ack` 之后重新开始按 `(account_id, state_ver)` 取较新者。
- **帧上界**：`quote` 帧 ≤ 4 KiB、`account_status` 帧 ≤ 1 KiB（`QUOTE_FRAME_MAX_BYTES`、`ACCOUNT_STATUS_FRAME_MAX_BYTES`，由 DTO 构造保证：Agent 行解码器固定 5 档、推送的标的均为规范代码、账户 ID ≤ 32 字符、整数不超出 64 位），因此每会话 LO 内存 ≤ `lo_max_keys` × 4 KiB；超出上界或无法编码的快照不入队（计数并以指数间隔记 WARNING 日志）。

```json
{"v":1,"t":"quote","ts_us":1765000000000001,"p":{"symbol":"600000.SH","level":"LEVEL_1","exch_ts_ms":1765000000000,"recv_us":1765000000000001,"last_e4":105000,"open_e4":104000,"high_e4":106000,"low_e4":103000,"pre_close_e4":104500,"volume":120000,"amount_e4":12600000000,"bid_px_e4":[104900,104800,104700,104600,104500],"bid_vol":[100,200,300,400,500],"ask_px_e4":[105100,105200,105300,105400,105500],"ask_vol":[100,200,300,400,500],"status":0,"stale":false}}
{"v":1,"t":"rpc_req","ts_us":1765000000000001,"id":21,"m":"subscribe_quotes","p":{"symbols":["600000.SH","600519.SH","000001.SZ"]}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":21,"e":{"code":"E_FORBIDDEN","msg":"forbidden","data":{"reason":"max_quote_symbols"}}}
{"v":1,"t":"rpc_req","ts_us":1765000000000001,"id":22,"m":"unsubscribe_quotes","p":{"symbols":["600000.sh"]}}
{"v":1,"t":"rpc_resp","ts_us":1765000000000001,"id":22,"p":{"unsubscribed":["600000.SH"]}}
```

### 20.10 断线策略、配置与运行时

> **v3 变更（R7.4，已实施 B1）**：本节「当前配置」指数据库中已发布的 `effective_rev`；移除账户须先清空该账户的在途委托（[doc/strategy-runtime.md](strategy-runtime.md) §9.4）。

**断线策略（`northbound/policy.py`，D15）**：`DisconnectPolicy` 为每个策略维护一个状态机（`policy.state(sid)` ∈ `idle`/`active`/`grace`/`startup_grace`/`offline`/`decided`），全部钩子同步执行，只经门面 `cancel_orders_on_disconnect`、`open_order_counts_by_strategy`、`emit_alert` 访问核心。Hub 的调用点：`commit_handoff` 首步 `settle_expired(sid, now)`（D12 提交点读取的同一 `now`，先于驱逐旧会话与激活新会话）；`activate` 末尾 `on_session_active(sid, now)`；`on_disconnect` 对最后一个 `ACTIVE` 会话调用 `on_session_closed(session, now)`（Hub 已保证 `terminal_kind ∈ {normal, revoked}`、未在停机、该策略已无 `ACTIVE` 会话，策略侧再复核一次）；`tick()` 第 4 步 `tick(now)`；`begin_shutdown()`；运行时在开放准入前一刻以同一 `now` 调用 `arm_startup_grace(now)` 与 `open_admission(now)`。

```mermaid
stateDiagram-v2
  [*] --> Idle
  [*] --> StartupGrace: ① 开放准入时有范围内未终态订单 ∧ cancel_on_disconnect
  Idle --> Active: ② 会话激活
  Active --> Active: ③ 取代/顶替/server_stop 或 begin_shutdown 之后的关闭（不计时、无告警）
  Active --> Grace: ④ 最后 ACTIVE 会话关闭 ∧ terminal_kind ∈ {normal, revoked} ∧ ¬stopping ∧ cancel_on_disconnect
  Active --> Offline: ⑤ 同上但 cancel_on_disconnect=false（仅 STRATEGY_OFFLINE）
  Offline --> Active: ⑥ 重连
  Grace --> Active: ⑦ 激活入口 now < deadline（取消计时）
  StartupGrace --> Active: ⑧ 首次激活入口 now < deadline（取消计时）
  Grace --> Decided: ⑨ 首个 now ≥ deadline 的 tick()（复核无 ACTIVE 会话）
  Grace --> Decided: ⑩ 激活入口 now ≥ deadline（先决策、后激活）
  StartupGrace --> Decided: ⑪ 首个 now ≥ deadline 的 tick() 或激活入口
  Decided --> Active: ⑫ 同一同步段内随后激活迟到会话 / 之后重连（已提交意图不撤回）
  Grace --> Idle: ⑬ begin_shutdown（解除，不决策）
  StartupGrace --> Idle: ⑬ begin_shutdown（解除，不决策）
```

| 转移 | 覆盖用例 |
|---|---|
| ① 启动宽限布防，起点为开放准入时刻；未开 `cancel_on_disconnect` 或无范围内未终态订单的策略不布防 | `T-NB-DSC-08`、`09`、`14` |
| ② 会话激活 | 全部 `T-NB-DSC-*` |
| ③ 取代、顶替、服务停止与停机后的关闭不计时、无告警 | `T-NB-DSC-05`、`14` |
| ④ 最后会话以 `hb_timeout`、对端断开或吊销（`revoked`）关闭启动宽限，且恰好一次 | `T-NB-DSC-01`、`02`、`20` |
| ⑤ 默认关闭只发 `STRATEGY_OFFLINE`（`normal` 与 `revoked` 各一次） | `T-NB-DSC-06` |
| ⑥ 离线后重连 | `T-NB-DSC-06` |
| ⑦ 截止前激活取消计时，此后的到期 tick 不决策 | `T-NB-DSC-01`、`11` |
| ⑧ 截止前首次鉴权取消启动宽限 | `T-NB-DSC-09` |
| ⑨ tick 决策（`now == deadline` 视为到期；`PREAUTH`/`PREAUTH_PENDING` 连接不算重连） | `T-NB-DSC-02`、`03`、`04`、`07`、`10`、`12`、`13`、`16`、`17`、`18`、`19`、`20` |
| ⑩ 激活入口决策（截止后、下一 tick 前鉴权；恰在截止时刻鉴权） | `T-NB-DSC-15`、`16` |
| ⑪ 启动宽限到期决策（tick 与激活入口） | `T-NB-DSC-08`、`09` |
| ⑫ 决策后激活/重连，已提交撤单不撤回，新会话经补发看到撤单 `ack` | `T-NB-DSC-08`、`09`、`10`、`13`、`15`、`16` |
| ⑬ `begin_shutdown` 解除宽限与启动宽限，截止经过也不决策 | `T-NB-DSC-05`、`14` |

- **计时**：`deadline = 布防时刻 + 宽限`（`clock.mono()` 绝对值；断线宽限取策略 `disconnect_grace_ms`，布防时刻为 `on_disconnect` 读钟；启动宽限取 `northbound.startup_disconnect_grace_s`，布防时刻即 `admission_open_mono`）。每个离线期至多一个计时器，重复回调不重布、不延长；`policy.armed` 记录每次布防，`policy.deadline(sid)` 给出当前截止。
- **决策点**：截止时间是唯一判据。决策在 ① `tick()` 中首个 `now ≥ deadline` 的轮次（同一 tick 内按 `(deadline, sid)` 顺序）与 ② 该策略任一会话的激活入口（`settle_expired`，`now ≥ deadline`）中先到者**同步**执行；激活入口先决策、后激活，`now < deadline` 则只取消计时。决策前复核该策略无 `ACTIVE` 会话（有则只丢弃计时）；处于 `PREAUTH`/`PREAUTH_CONSUMED`/`PREAUTH_PENDING` 的连接不算重连，因此在 `hello` 已到达但尚未处理、或重复会话探测尚未返回时到期，撤单照常执行，候选随后激活。决策不可撤回：状态进入 `decided`，之后的重连只把状态带回 `active`；已关闭会话中尚未开始的 RPC 任务（含 `place_order`）在会话关闭时已被取消，不会在决策之后执行。`policy.history` 逐条记录决策（`strategy_id`、`kind ∈ {disconnect, startup}`、`trigger ∈ {tick, activation}`、`deadline`、`now`、报告或错误码）。
- **范围**：门面 `cancel_orders_on_disconnect(sid, allowed_accounts)` 以该策略**当前配置**的 `allowed_accounts` 构造受限上下文 `CallerContext.internal("nb-disconnect:<sid>", allowed_accounts, allowed_owners={sid}, can_trade=True, observe_all=False)`，在同一同步段内冻结 `owner == sid` 的全部未终态订单并逐单以来源 `DISCONNECT` 撤单（仅豁免撤单频控，`check_trade` 照常）；配置中已移除账户上的订单不撤，计入 `skipped.out_of_scope`，从不扩大账户授权（§7.5）。
- **逐单分类与报告语义**：`existing`（已有 `SENT`/`ACCEPTED` 撤单或 `cancel_resend_ms` 内快速重发，未新建请求）、`sent`（新建 `SENT` 且 `after_commit_io` 中 `send_request` 已实际进入 Agent 链路发送队列）、`deferred`（新建即 `DEFERRED`：无合同编号、账户未就绪或无链路；或 `SENT` 提交后入队失败——在途达 `max_inflight`、链路刚断开、本次 HI 入队触发 `hi_queue_max_bytes` 关闭——被同步转回 `DEFERRED`）、`skipped{code}`（门面错误码或 `out_of_scope`）。`sent`/`deferred` 在 `after_commit_io` 之后判定，绝不把未入队的请求计为 `sent`；`DEFERRED` 由账户就绪时的 `flush_deferred_cancels_for_account` 与 1 s 周期重试以原 `cancel_uid` 发出。Gateway 只保证决策瞬间范围内每单都有持久撤单意图或被如实计入 `skipped`，不宣称柜台已接受。
- **告警与审计**：每次决策写一行审计 `DISCONNECT_CANCEL`（门面写入，`detail = {strategy_id, existing, sent, deferred, skipped}`）并发 `STRATEGY_DISCONNECT_CANCEL`（WARNING，`data = {strategy_id, grace, existing, sent, deferred, skipped:{reason: count}}`，`grace ∈ {disconnect, startup}`）；门面调用本身失败时决策仍视为已执行（不重试、不重复撤单），改发 ERROR 级 `STRATEGY_DISCONNECT_CANCEL{strategy_id, grace, error}`，不写审计。`cancel_on_disconnect: false`（默认）时最后会话关闭只发 `STRATEGY_OFFLINE`（WARNING，`data = {strategy_id, terminal_kind}`），每个离线期一次；开启时以宽限与决策告警代替 `STRATEGY_OFFLINE`。告警与审计只含策略 ID、计数与原因码（D22）。
- **停机**：`begin_shutdown()`（D20 停止栅栏，同步、幂等）解除全部宽限与启动宽限（状态回到 `idle`，不执行决策）；此后任何关闭都不布防、不决策、不发 `STRATEGY_OFFLINE`，包括 Web 慢排空期间的客户端断开。

**配置与运行时（`northbound/runtime.py`、两个进程入口，D20）**：

- **配置**：`northbound`/`strategies` 两段的键、默认值与交叉校验见 §11.1–§11.3（`load_config_text()` 在任何日志过滤器之前执行，错误消息只含行列号/字段路径/主体标识，§14）。省略 `northbound` 段或 `listeners: []` 时 `start_northbound()` 返回 `None`：没有任何北向监听、任务或钩子，行为与未引入北向前一致；`listeners` 非空时 `strategies` 至少一项。`config/gateway.example.yaml` 只启用回环 `tcp://127.0.0.1:7201`，`tls`/`unix`/`npipe`/`wss`/`proxy` 以注释给出；示例在 Linux 与 `win32` 上均可加载并经 `start_northbound` 启动（`T-NB-CFG-25`），取消注释的 `tls://` 段指向真实证书后可直接启动并完成握手（`T-NB-CFG-27`）。
- **原子启动**：`start_northbound(service, cfg, *, clock=None, run_ticker=True) -> NorthboundHandle | None`，`clock` 缺省复用 `service.clock`（FakeClock 测试与服务一致）。顺序：两个准入实例（`local`/`remote`）`admission_open=False` → 构建全部监听（只经 `registry.create_server(..., allowed_schemes=NB_SCHEMES)`）→ 逐个 `await srv.start()`（每个监听的 TLS/代理证书快照在其 `start()` 内于线程中构建，仍处于准入关闭状态；`start()` 返回即已在 OS 层接受连接，但期间到达的连接在 `admit()` 以 `admission_closed` 拒绝并关闭，不创建会话对象）→ `fanout.attach()`（`attach_quote_sink` 与账户状态变更消费任务）→ 启动 ticker → 以同一 `now` 调用 `policy.arm_startup_grace(now)` 与 `open_admission(now)`（记录 `admission_open_mono`）。任一步失败（含取消）→ 逆序回滚：停止栅栏、取消 ticker、未启动的监听直接丢弃（失败的 `start()` 自行清理），再以 `hub.stop()` 的同一路径取消并等待全部任务、解除钩子、停止已启动的监听（释放 UDS 锁与文件、npipe 句柄、取消 TLS 闸门），然后原样抛出——失败的启动从未开放准入，因此不会接纳任何会话或交易请求（`T-NB-PRO-28`、`T-NB-PRO-41`）。冷启动时账户可能尚未 `READY`：交易 RPC 返回既有错误码，`account_status` 推送就绪变化。
- **ticker**：`run_ticker=True` 时每 100 ms 调用一次 `hub.tick(clock.mono())`；`tick()` 依次执行 传输 `tick()` → 会话（先 `PREAUTH_FAIL_DELAY` 到点发送 `auth_fail`，再预鉴权统一截止，再探测超时）→ 心跳与 `hb_timeout` → 宽限撤单决策 → 账户状态复核与刷新 → limiter 摊还清理 → 帧缓存整理与南向闸门等待过期 → TLS 文件变更检测；每步独立 `try/except`，异常记 ERROR 日志（`northbound tick step <name> failed`）而不影响其余步骤，ticker 循环本身也吞掉 `tick()` 抛出的异常继续运行（`T-NB-PRO-30`）。`run_ticker=False` 时不创建 ticker 任务，全部时间相关行为（心跳、截止、失败延迟、探测超时、宽限决策、状态刷新、TLS 轮询）只由 `NorthboundHandle.tick()` 推进（`T-NB-PRO-31`）。
- **`NorthboundHandle`**：

| 成员 | 语义 |
|---|---|
| `begin_shutdown()` | 同步、幂等的停止栅栏：`hub._stopping=True`、两个准入实例关闭、解除全部宽限与启动宽限（不决策）；此后新 `rpc_req` 一律 `E_BUSY{reason:"stopping"}`（不执行、无副作用，已在执行的 RPC 照常完成），任何会话关闭都不布防、不发 `STRATEGY_OFFLINE`（`T-NB-PRO-42`） |
| `async stop(grace_s=2.0)` | 先 `begin_shutdown()`；取消并等待 ticker 与仍在途的 `SIGHUP` 重载 → `hub.stop(grace_s)`：取消并 `await` Hub 拥有的全部任务（在途握手探测、RPC、补发泵、南向许可持有任务、账户状态消费任务，含已离开会话表但仍在退出中的任务）→ `detach_quote_sink`、逐会话解除事件订阅与 `release_quote_caller`（本地释放）→ 向 `ACTIVE` 会话发送 `bye{E_SESSION_CLOSED, server_stop}`（`terminal_kind=server_stop`，不触发断线策略）并关闭其余连接 → 逆序停止监听（`grace_s` 内排空，剩余连接 `abort()`）。总预算 `grace_s + 2 s`，超时或异常时记 ERROR 并逐个以 `stop(0)` 中止监听；幂等，并发调用共享同一次停止（调用方被取消时停止仍会完成）（`T-NB-PRO-29`） |
| `reload_tls(*, revoke_inflight=False)`、`close_sessions(...)`、`clear_revoked(...)` | 热加载与吊销处置，见 §20.4"运维接口" |
| `sessions_status()` | 每个连接一行 `NbSessionStatus`（`session_id`、`gen`、`state`、`strategy_id`、`client_instance_id`、`accounts`、`listener`、`pool`、`transport`、`codec`、`effective_ip`、`client_cert_sha256`、`accepted_mono`、`activated_mono`、`terminal_kind`），不含任何口令、随机数或证明 |
| `metrics_snapshot()` | `dict[str, float]`，键为 `name` 或 `name{k=v,...}`（标签按 D22 目录顺序），见下文"可观测性" |
| `bound_addresses`、`tick()` | 实际绑定地址（端口 0 时为实际端口，与 `reload_tls()` 结果的键一致）；一次 ticker 步骤 |

- **入口**（两个入口都在函数内延迟导入北向模块）：
  - `python -m qmt_gateway`（`__main__.run_gateway`）：`GatewayService.start(cfg)` → `nb = start_northbound(service, cfg)` →（`nb` 非空）把 `nb.begin_shutdown` 登记为停止事件的同步栅栏、`if sys.platform != "win32":` 以 `install_sighup_reload(loop, nb)` 安装 `SIGHUP → nb.reload_tls()`（移除后 `SIGHUP` 被忽略，停止期间不会终止进程）→ 等待停止 → `finally`：移除 `SIGHUP` → `await nb.stop()` → `await service.stop()`（嵌套 `try/finally`，任一步异常都不跳过后续步骤）。停止事件是 `ShutdownEvent`：SIGINT/SIGTERM（Windows 为 SIGINT/SIGBREAK）回调调用其 `set()`，`set()` 先同步执行已登记的栅栏再置位，因此栅栏先于任何 `await`；栅栏在停止已被请求之后才登记时立即执行。
  - `qmt-gateway-web`（`web/__main__._run`）：先校验 `QGW_WEB_TOKEN` 不等于任何 Agent `auth_token`、策略 `secret` 与 `proxy.secret`（`GatewayConfig.secret_values()`），冲突即 `ConfigError`、退出码 2，此时尚未安装信号也未启动任何监听，消息不含口令（`T-NB-PRO-33`）；随后 `svc = nb = web = None`，依次启动服务、北向（登记栅栏与 `SIGHUP`）、Workbench。停止信号回调同步执行 `nb.begin_shutdown()`，因此 Web 慢排空期间的客户端断开、既有宽限到期都不撤单、不发 `STRATEGY_OFFLINE`，排空期间的新 `rpc_req` 得到 `E_BUSY{stopping}`（`T-NB-PRO-44`）；`finally` 先再次同步调用 `nb.begin_shutdown()`（覆盖异常退出路径），再逆序 `web.stop()` → 移除 `SIGHUP` → `nb.stop()` → `svc.stop()`，各步嵌套保护。Web 端口被占用等部分启动失败时北向先停、服务后停，不残留北向监听或 UDS 文件（`T-NB-PRO-34`）。
  - 启动错误（安全规范"配置与启动错误不回显输入"）：配置加载失败只打印 `ConfigError` 的净化消息、退出码 2；启动阶段（信号安装 → 服务 → 北向 → `SIGHUP` 钩子 → Workbench）的任何异常先按上述逆序清理已启动部分，再只向 stderr 打印一行：`ConfigError`（TLS 材料、UDS 路径、口令冲突等）为其净化消息、退出码 2，其他异常为 `<程序名>: startup failed (<异常类型>[: errno <名称>])`（如 `qmt-gateway: startup failed (OSError: errno EADDRINUSE)`）、退出码 1；从不打印 `str(exc)`、路径、回溯或异常链（`T-NB-PRO-28`、`T-NB-PRO-34` 以子进程验证）。该行由 `main()` 的 `StartupGuard` 打印；`run_gateway`/`_run` 本身在清理后向嵌入调用方原样重新抛出异常。已安装日志处理器时，详细信息另以 ERROR 记入经脱敏的日志（从不落到 `logging.lastResort`）。稳态运行与停止阶段的异常不在此列。
- **嵌入式契约**：直接使用 `GatewayService` 的调用方必须在 `service.stop()` 之前 `await nb.stop()`（`GatewayService.stop()` 不感知北向）；同一事件循环中的计划停机应先同步调用 `nb.begin_shutdown()`。

```python
service = await GatewayService.start(cfg)
nb = await start_northbound(service, cfg)
try:
    ...
finally:
    if nb is not None:
        await nb.stop()
    await service.stop()
```

- **可观测性**：`metrics_snapshot()` 的键只取 D22 目录中的名称与标签：`nb_sessions_active{pool}`、`nb_preauth_active{pool}`、`nb_conn_rejected_total{pool,reason}`、`nb_auth_fail_total{reason}`、`nb_tls_handshake_fail_total{kind}`、`nb_ws_upgrade_fail_total{status}`、`nb_proxy_reject_total{reason}`、`nb_rpc_total{method,code}`、`nb_rpc_latency_us_p50/_p99{method}`、`nb_events_sent_total`、`nb_replay_events_total`、`nb_quotes_sent_total`、`nb_quotes_coalesced_total`、`nb_slow_consumer_total`、`nb_event_too_large_total`、`nb_flood_close_total{kind}`、`nb_gap_resync_total{kind}`、`nb_unknown_msg_total`、`nb_unmatched_rpc_resp_total`、`nb_client_lag_events{strategy}`、`nb_lan_wildcard_listener`、`nb_lan_public_listener`，另有 §20.7 列出的无标签传输计数（`nb_tls_handshake_eof_total`、`nb_tls_revoked_inflight_total`、`nb_tls_revoked_cert_total`、`nb_unix_uid_rejected_total`）。标签值只来自代码内有限枚举或配置：`pool ∈ {local, remote}`；`method` 为静态方法表中的名称，目录外一律 `_unknown`（延迟分位只对表内方法）；`code` 为已知错误码、`OK` 或 `_other`；`strategy` 只取已配置的 `strategy_id`；`hello.sdk`、请求 `m` 原文、XFF、对端地址等客户端字符串从不进入键名，因此任意多的随机输入都不会使键集合增长（`T-NB-PRO-32`、`T-NB-PRO-43`）。代码侧目录为 `northbound/metrics.py` 的 `METRIC_CATALOG`（与 D22 逐项一致）。告警（`STRATEGY_OFFLINE`、`STRATEGY_DISCONNECT_CANCEL`、`STRATEGY_DUPLICATE`、`STRATEGY_FLAPPING`、`TLS_RELOAD_FAILED`、`NB_PROXY_SECRET_MISMATCH`、`AUTH_FAIL_BAN`）经门面 `emit_alert()` 进入 `AlertSink`，保存前递归脱敏；日志终态文本脱敏见 §14。

### 20.11 客户端 SDK（`qmt_gateway.sdk`）

官方异步客户端 `qmt_gateway.sdk.GatewayClient`（D21）。代码：`src/qmt_gateway/sdk/{client,_conn,cursor,backoff,rpc,seqstore,errors,types}.py`；验收：`tests/component/test_nb_sdk_*.py`（`T-NB-SDK-*`，伪服务端 `tests/helpers/nb_fake_server.py` 运行在真实传输上，部分用例同时对真实 Hub 验证）。本节描述**已实现**的行为；与 D21 文字不同之处集中列在末尾"实现取舍"并给出理由。README §5 的最小示例由 `T-NB-DOC-04` 在回环 `tcp://` 上原样执行。

**导入边界**：SDK 只依赖 `qmt_gateway.{protocol,domain,transport,constants,clock,errors}`、标准库与 `msgspec`；从不导入 Gateway 运行时（`app`、`config`、`service`、`core`、`storage`、`northbound`、`web`、`__main__`），也不导入 Web 框架、`zmq`、`websockets`、`cryptography`；Gateway 运行时同样从不导入 SDK。两条方向分别由 import-linter 契约 `sdk-client-boundary` 与 `gateway-runtime-no-sdk` 守护，并在只安装 `msgspec`/`pyyaml` 的隔离环境中验证可导入且不加载运行时模块（`T-NB-SDK-46`），同时由独立 SDK wheel 隔离消费测试在无 `pyyaml`、无源码路径环境中做更严格的产物级验证（`T-PKG-04`）。平台专属调用（`fcntl`/`msvcrt` 文件锁、目录 `fsync`）都位于 `sys.platform` 分支内。

**分发（独立 SDK wheel）**：`tools/package_sdk.py`（仅标准库，确定性构建）生成纯 Python 通用 wheel `qmt_gateway_sdk-<version>-py3-none-any.whl`（分发名 `qmt-gateway-sdk`，导入路径保持 `qmt_gateway.sdk`，版本与根 `pyproject.toml` 及 `qmt_gateway.__version__` 单源一致），内容严格锁定为 `qmt_gateway.sdk` 的 42 模块静态传递闭包（排除 `app`/`config`/`service`/`core`/`storage`/`northbound`/`web`/`__main__` 等 Gateway 服务端/服务层包；共享传输模块及按需懒加载的 `zmq_nb`/`zmq_pubsub` 随闭包一起打包）+ 顶层 PEP 561 标记 `qmt_gateway/py.typed` + `.dist-info/{METADATA,WHEEL,RECORD}`，唯一必选运行时依赖为根 `pyproject.toml` 中的 `msgspec` 约束（无 `pyyaml`、无 extras；若需 `zmq+tcp://` 或 `channel_mode="split"` 则在消费端额外安装 `pyzmq>=26`）。`qmt-gateway-sdk` 与全量 `qmt-gateway` 共享 `site-packages/qmt_gateway/`，**同一 Python 环境只能安装其中之一**（全量包已包含 SDK；若混装后卸载其一会破坏另一方，需重建干净 venv；同提交构建的共享文件由 `T-PKG-02` 保证与 `src/` 逐字节一致）。CI 由 `sdk-wheel` 与无签出 `sdk-wheel-consumer` 两个作业构建、核验、跨进程 E2E、校验 `msgspec` 下界与 `mypy --strict` 类型探针，并上传产物 `qmt-gateway-sdk-wheel`（含 `SHA256SUMS`，以工作流运行/提交与校验和标识）。

**构造**（全部参数在构造时校验，错误一律 `ConfigError`，属永久错误、从不重试）：

```python
from qmt_gateway.sdk import ClientHandlers, GatewayClient, TlsClientSettings

client = GatewayClient(
    url, strategy_id, secret, *,
    accounts,                                # 1–64 个互不相同的账户 ID；必须与 hello_ack.accounts 完全一致
    tls=None,                                # 仅 tls/wss：TlsClientSettings(ca_file, cert_file, key_file,
                                             #   server_cert_sha256=(), min_version="TLSv1_3" | "TLSv1_2")
    channel_binding="required",              # | "allow_none"
    expected_gateway_id=None,                # challenge.gateway_id 不符则在发送 hello 之前中止
    seq_store_path=None,                     # None = 只在内存中保存游标（无文件、无锁）
    initial_replay="live",                   # | "earliest"；只作用于无存储记录的账户
    handlers=None,                           # ClientHandlers（见下）
    codecs=("msgpack", "json"),              # 1–2 个不同值
    max_frame_bytes=33554432,                # hello.max_frame_bytes，[1 MiB, 32 MiB]
    event_queue_max=10000, event_queue_max_bytes=32 << 20,
    seq_flush_interval_ms=200,
    trade_timeout_s=5, query_timeout_s=15, market_data_timeout_s=35,
    connect_timeout_s=10, handshake_timeout_s=10,
    client_instance_id=None,                 # 缺省 uuid4().hex；[A-Za-z0-9_-]{8,64}
    ws_headers=None,                         # 仅 ws/wss：Sequence[tuple[str, str]] 自定义升级头（见下）
    clock=None, rng=None, _hooks=None,       # 测试接缝，非稳定 API
)
```

- URL：scheme 白名单为 `NB_SCHEMES`；明文 `tcp://`/`ws://` 只允许规范回环 IP 字面量；`npipe://` 只在 Windows、`unix://` 不在 Windows（平台不支持即构造失败）。`tls` 参数只用于 `tls`/`wss`；客户端 TLS 上下文在构造时构建一次（证书/私钥/CA 文件缺失或无效 → `ConfigError`），钉扎值为 64 位十六进制（允许冒号）。
- 口令在构造时立即派生为 `K` 并丢弃引用；`repr()` 只含 `url`、`strategy_id` 与状态，日志不含口令或 `K`。
- `ws_headers`（仅关键字，缺省 `None`）：拓扑 P1 经边缘零信任代理接入 `wss://` 时携带边缘认证头（如 Cloudflare Access 服务令牌）。URL 不是 `ws`/`wss` 而传入非空值 → `ConfigError`（永久，不重连）；否则构造期以 `transport.ws.validate_client_headers()` 校验（§20.5：非 `str`/`bytes` 的 `(str, str)` 二元组序列、token 名称、值匹配 `^[\t\x20-\x7e]*$` 即只含可见 ASCII 与 SP/HTAB、拒绝保留头与 `X-QGW-Proxy-Secret`；违反即只含头名、不回显头值的 `ConfigError` 且不发起连接），结果以元组冻结，每次（重）连接经 `TransportOptions(ws=WsSettings(extra_headers=…))` 原样透传，升级请求以 `ascii` 编码。头值视同凭据：不出现在 `repr()`、日志与异常消息中；`wss` 的 TLS 校验与钉扎先于写出含这些头的升级请求，钉扎不符时头不外泄（`T-NB-SDK-62`）。**信任边界**：升级头在 `server_proof` 之前发出、不受 HMAC 保护——明文 `ws://`（含误连本机其他端口）只放非敏感的本地元数据；可复用的边缘令牌只配置在启用证书校验（建议另加钉扎）的 `wss://` 上，由受信边缘消费或剥离。它区别于从不上线的策略口令，也区别于 SDK 禁止发送、只由同机代理注入的 `X-QGW-Proxy-Secret`（§20.6）。
- 测试接缝：`clock` 可为任意 `Clock`——非 `SystemClock` 时所有计时（退避、游标刷新、心跳、存活、RPC/握手/`wait_ready` 超时）以 `ClientHooks.poll_interval_s`（默认 5 ms 真实时间）轮询该时钟，因此 `FakeClock.advance()` 即可驱动（传输层连接超时仍为真实时间）；`rng`（`random.Random`）驱动全部抖动；`_hooks=ClientHooks(store_write_hook, transport_factory, poll_interval_s)` 提供游标写线程故障注入（在 `write`/`fsync`/`replace` 之前调用）与传输工厂替换（如非 Windows 上的伪 NPFS `npipe` 客户端）。

**处理器（签名冻结；全部可选；除 `on_connection_state` 外均可为同步函数或返回 awaitable）**：

```python
@dataclass(frozen=True, slots=True)
class ClientHandlers:
    on_event: Callable[[NbEvent], MaybeAwaitable] | None = None          # NbEvent(acc, seq, pseq, type, ts_us, payload, own)
    on_resync: Callable[[str, int, Literal["server_resync", "visibility_changed"]], MaybeAwaitable] | None = None
    on_quote: Callable[[QuoteSnapshot], MaybeAwaitable] | None = None
    on_account_status: Callable[[AccountStatusDTO], MaybeAwaitable] | None = None
    on_connection_state: Callable[[ClientState, str | None], None] | None = None   # 同步且必须快速
    on_subscribe_failed: Callable[[list[str], GatewayError], MaybeAwaitable] | None = None
```

- `on_event`：`type ∈ {ack, order_update, trade}`，`payload` 为 `AckPayload | OrderSnapshot | TradeReport`；按账户 `seq` 有序、至少一次（`seq ≤ cursor` 的重复被丢弃）。`on_resync(account_id, next_seq, reason)` 恒为三个位置参数（`server_resync`：服务端 `resync{seq=next_seq}`；`visibility_changed`：`next_seq = 已存游标 + 1`）。`on_quote` 只交付每个 symbol 的最新值（中间值可能被合并）；`on_account_status` 只交付每账户更大的 `state_ver`。
- 同步处理器直接在事件循环中运行，必须快速；耗时工作应写成异步处理器（被 `await`，事件因此保持有序）。`on_connection_state` 以外的处理器抛出异常 → 客户端进入 `FAILED("handler_error")`，该事件的游标不推进（重启后再次交付）；`on_connection_state` 的异常只记录日志。

**公共方法与属性**：

| 成员 | 语义 |
|---|---|
| `await start()` | 获取 `<seq_store_path>.lock` 并严格加载游标存储（被占用、损坏、`strategy_id` 不符，或 `expected_gateway_id` 与存储的 `gateway_id` 不符 → 抛 `SeqStoreError`，客户端保持未启动），然后启动监督任务并立即返回（不等待会话）；只能调用一次，否则 `SdkUsageError` |
| `await wait_ready(timeout=None)` | 等到 `LIVE`；超时 `TimeoutError`；已进入终态时抛终态错误（`ClientFailedError`，或 `REPLACED` 的 `GatewayError`）；`close()` 之后抛 `GatewayError(E_SESSION_CLOSED)` |
| `await close()` | 幂等（并发调用共享同一次关闭）：停止重连 → 取消并 `join` 本代全部任务 → 未完成的调用以 `E_SESSION_CLOSED{outcome:"unknown"}` 结束 → 排空游标写者并写最终快照 → 释放存储锁 → `CLOSED`（最终快照写失败 → `FAILED("seq_store")`，`close()` 仍正常返回，`wait_closed()` 抛 `SeqStoreFailedError`）。`FAILED`/`REPLACED` 之后仍应调用 `close()` 以释放存储锁 |
| `await wait_closed()` | 等到客户端停止：`close()` 后正常返回；`FAILED` 抛 `ClientFailedError(reason, detail)`（`__cause__` 为原始异常；`seq_store` 原因为其子类 `SeqStoreFailedError`，同时也是 `SeqStoreError`）；`REPLACED` 抛 `GatewayError`；未 `start()` 时立即返回；幂等 |
| `state`、`state_detail`、`failure`、`cursors`、`desired_symbols`、`client_instance_id`、`url`、`strategy_id`、`accounts` | 只读；`cursors` 为当前/最近会话已处理完成的游标（无游标的账户不出现） |
| `stats`（`ClientStats`）、`queue_depth()` | 诊断：连接/握手尝试、会话数与每次结束原因、退避时长、读暂停次数、发出的 `hb`、应答的服务端 `sys.ping`、迟到响应、未知帧、已交付事件、重订阅批次；`queue_depth() = (条数, 帧字节, 是否暂停读)` |
| `new_client_order_id()`、`new_client_cancel_id()` | `uuid4().hex` |
| `29 个类型化 RPC` | 与 D17 方法表一一对应的仅关键字异步方法，返回 `nb_wire` 结果 DTO，均接受 `timeout=`（秒）覆盖默认值：交易类 `place_order`、`cancel_order`、`cancel_all`（5 s）；慢类 `get_market_data`、`download_history_data`、`download_status`（35 s）；其余查询类 `get_order`、`query_orders`、`query_trades`、`get_asset`、`get_positions`、`get_debts`、`get_account_status`、`read_events`、`subscribe_quotes(symbols, *, level)`、`unsubscribe_quotes(symbols, *, level)`、`get_snapshot`、`get_instrument_detail`、`get_etf_info`、`get_etf_valuation`、`get_bond_info`、`get_sector_list`、`get_sector_stocks`、`get_divid_factors`、`get_trading_dates`、`get_quote_channel`、`sys_ping()`（即 `sys.ping`）、`get_account_mappings`、`get_discovered_accounts`（15 s） |

`wait_ready()`、`close()`、`wait_closed()` 在处理器中调用 → 立即 `SdkUsageError`（它们需要当前回调先返回）。错误类型：`GatewayError`（服务端 `rpc_resp.e` 与本地生成的 RPC 结果）、`ConfigError`、`SdkUsageError`、`SeqStoreError`、`ClientFailedError`、`SeqStoreFailedError`（`ClientFailedError` 与 `SeqStoreError` 的共同子类），全部从 `qmt_gateway.sdk` 导出。

**连接与校验顺序**（每次连接尝试）：传输连接（`connect_timeout_s`）→（`tls`/`wss`）TLS 握手：`CERT_REQUIRED + check_hostname`（`ca_file` 替换系统信任库）、默认最低 TLS 1.3（显式 `TLSv1_2` 时只用 ECDHE+AEAD）、`OP_NO_COMPRESSION|OP_NO_RENEGOTIATION`、ALPN（`tls` 必须 `qgw-nb/1`，`wss` 为 `http/1.1` 或无）与 `server_cert_sha256` 钉扎——**全部在写出任何应用字节（含 WS 升级请求）之前完成** →（`ws`/`wss`）WS 升级（携带 `ws_headers`）→ 严格解码 `challenge`（自此到 `hello_ack` 受 `handshake_timeout_s` 约束）→ `expected_gateway_id` → `challenge.gateway_id` 与存储的 `gateway_id` 一致（不符 → `FAILED("seq_store")`）→ 通道绑定策略（`tls`/`wss` 且 `required` 而 `cb_type=none` → 中止 `channel_binding_unavailable`；明文传输却收到 `cb_type≠none` → 协议错误）→ 存在公共编码 → 发送 `hello`（`sdk = "qgw-sdk-py/<版本>"`，`last_seq_map`/`seq_epoch` 见下文游标规则）→ 严格解码响应（`auth_fail`、`bye` 或 `hello_ack`）→ 常量时间校验 `server_proof`（通过前不使用 `hello_ack` 的任何字段）→ `hello_ack.accounts` 与请求完全一致且 `codec` 在请求列表内 → 会话建立（`REPLAYING`）。

**状态机（`ClientState`）**：

```text
CLOSED(not_started) --start()--> CONNECTING --hello 已发送--> AUTHENTICATING --server_proof 通过--> REPLAYING --全部账户 replay_done 核验--> LIVE
                                   ^                                                                                                  |
                                   +------------- BACKOFF(detail) <-- 任一连接尝试或会话结束（CONNECTING..LIVE 任一状态）--------------+
终态：REPLACED、FAILED（停止重连，监督任务退出）；CLOSED（close() 完成，从任何状态）
```

| 状态 | 含义 | `state_detail` |
|---|---|---|
| `CLOSED` | 构造后尚未 `start()`，或 `close()` 已完成 | `not_started` / `None` |
| `CONNECTING` | 传输连接、TLS、WS 升级、等待 `challenge` | `None` |
| `AUTHENTICATING` | `hello` 已发出，等待 `hello_ack` | `None` |
| `REPLAYING` | `server_proof` 已核验，补发进行中；非回调上下文中等待会话的 RPC 此时即可发送 | `None` |
| `LIVE` | 每个协商账户都通过了本会话的 `replay_done` 核验；`wait_ready()` 返回 | `None` |
| `BACKOFF` | 等待退避后重连 | 结束原因：`transport:<原因>[:<WS 关闭码>]`、`connect_failed:<异常类型>`、`handshake_timeout`、`protocol:<说明>`、`gap:<acc>:<seq>`、`gap:hb:<acc>`、`gap:replay_done:<acc>`、`hb_timeout`、`client_overflow`、`gateway_id_mismatch`、`channel_binding_unavailable`、`server_auth_failed`、`auth_fail:<code>`、`bye:server_stop`、`bye:revoked` |
| `REPLACED`（终态） | `bye{E_SESSION_REPLACED, replaced}`（后启动者胜）或 `bye{E_SESSION_CLOSED, superseded}`（同 `client_instance_id` 的新连接顶替） | `replaced` / `superseded` |
| `FAILED`（终态） | 永久错误，见"重连退避"表 | `config`、`seq_store`、`no_progress`、`event_too_large`、`handler_error`、`internal_error` |

每次状态变化同步调用 `on_connection_state(state, detail)`。终态错误：`FAILED` → `ClientFailedError(reason, detail)`（`no_progress` 的 `detail` 为账户；`seq_store` 为 `SeqStoreFailedError`，`except SeqStoreError` 亦可捕获）；`replaced` → `GatewayError(E_SESSION_REPLACED)`；`superseded` → `GatewayError(E_SESSION_CLOSED)`。

**任务模型**（每次连接尝试一个代际 `gen`）：

- **监督任务**（代际的唯一所有者）：连接 → 握手 → 创建本代任务 → 等待 `gen.end_evt`（任何本代任务或传输断开回调以首个原因置位）→ 关闭传输、取消并 `join` 本代**其他**全部任务、以 `outcome="unknown"` 结束本代在途调用 → 排空游标写者并在有变更时写快照 → 毒事件计数 → 终态判定或退避 → 下一代。本代任务只"请求结束"然后返回，从不 `join` 自身。
- **读路由**（传输 `on_frame`，同步）：每轮至少处理 1 个完整帧，之后累计 256 帧或 1 MiB 即让出事件循环、剩余帧下一轮继续（预算从不导致停读）。`rpc_resp` 按 `id` 且同一代完成对应 future（否则计为迟到并丢弃）；服务端 `rpc_req{sys.ping}` 立即以 HI 回复（其他方法回 `E_METHOD_NOT_FOUND`）；`quote`/`account_status` 进入最新值缓冲；`ack`/`order_update`/`trade`/`replay_done`/`resync`/`hb` 进入**有序**事件队列；`bye` 结束会话；未知 `t` 忽略（计 `stats.unknown_frames`）；任何入站帧刷新存活时间；帧无法解码 → 以 `protocol` 结束并记为确定性解码失败。传输断开时，已收到但尚未轮到路由的帧先被处理（尾随的 `bye` 因此不会丢）。
- **回调任务**：事件消费（有序处理队列、游标与缺口校验、`on_event`/`on_resync`）、行情消费、账户状态消费、重订阅；**内部任务**：心跳发送（每 `hb_interval_ms` 发 `hb{last_seq_map=已处理游标}`，不受读暂停影响）、存活监视（`hb_timeout_ms` 内无任何入站帧 → `hb_timeout`；SDK 自身暂停读期间挂起，恢复读时重置）、游标刷新。
- **背压（条数与字节双界，永不与在途 RPC 互锁）**：软上限 `event_queue_max` 条**且** `event_queue_max_bytes` 帧字节，硬上限为 2 倍。达到软上限且**没有**在途客户端 RPC 时 `pause_reading()`，降到一半恢复；存在在途 RPC（包括之后在回调中发起的 RPC）时不暂停/立即恢复，保证 `rpc_resp` 总能被读到；超过硬上限 → 以 `client_overflow` 重连，未处理事件不推进游标、重连后按内存游标补发，从不丢事件。
- **回调上下文**（以 `asyncio.current_task()` 识别）：回调中调用的 RPC **不等待**会话——已认证则立即发送，否则立即 `GatewayError(E_SESSION_CLOSED, {outcome:"not_sent"})`；非回调上下文中的 RPC 等待**已认证**会话（`REPLAYING` 或 `LIVE`），受调用超时约束。

**至少一次投递：游标、去重与查漏**（`sdk/cursor.py` 的 `CursorBook`，公式与 D21 一致）：

- 会话开始（发送 `hello` 之前）逐账户确定 `last_seq_map[acc] = N` 与初值：存储记录属于 `latest_epoch` → `N = seq`、`cursor = base = N`；记录属于旧纪元 → `N = -2` 且该账户必须先收到 `resync`；无记录且 `initial_replay="earliest"` → `N = 0`、`cursor = base = 0`；否则 `N = -1`（只要实时，`cursor/base` 由 `replay_done` 赋值）。`hello.seq_epoch = latest_epoch`（无存储时省略）。
- `hello_ack` 核验后 `latest_epoch = hello_ack.seq_epoch`；若存储存在且其 `observe_all` 与 `hello_ack.observe_all` 不同，在读取任何会话帧之前把可见性标记放到事件队列队首：按账户名对每个已存账户调用 `on_resync(acc, seq + 1, "visibility_changed")`，全部成功后才持久化新的 `observe_all`（中途崩溃 → 重启后再次通知全部账户）。
- 事件：游标未定或仍在等待 `resync` → `protocol` 重连；`seq ≤ cursor` → 丢弃（至少一次下的重复）；缺口判定——`observe_all` 时 `seq ≠ cursor + 1`，否则以 `pseq` 链判定（本会话该账户首事件 `pseq > base`，其后 `pseq ≠ 上一条已交付 seq`）；缺口 → `gap` 重连（不交付、不推进）；否则 `await on_event` 返回后才推进 `cursor`。
- `resync{acc, S}`：`await on_resync(acc, S, "server_resync")` 后 `cursor = base = S - 1`、该账户纪元更新为会话纪元。`replay_done{acc, H, owner_head}`：仍在等待 `resync` → `protocol`；游标未定 → `cursor = base = H`；`observe_all` 且 `cursor ≠ H`，或非 `observe_all` 且 `owner_head > max(本会话该账户最后已交付 seq, base)` → `gap`；通过则 `cursor = max(cursor, H)`、账户 live 并立即触发持久化，全部账户 live → `LIVE`。服务端 `hb`（仅对已 live 账户）：`account_heads[acc] > cursor`（`observe_all`）或 `owner_heads[acc] > max(最后已交付 seq, base)` → `gap`。缺口总以**未推进**的游标重连补发。
- **毒事件防循环**：按 `(纪元, 账户)` 维护 `(cursor, n)`，只统计已通过 `server_proof`、该账户本会话尚未 live、且会话结束前观测到确定性失败证据的会话——① 入站帧确定性解码失败（长度前缀超过 `hello.max_frame_bytes`、信封/载荷解码失败、服务端以 WS 1002/1007/1009 关闭）；② 该账户 `gap`（含 `replay_done`/`hb` 核验失败）；③ 该账户 `protocol` 错误。游标未变 → `n += 1`，否则重置为 1；账户 live 或游标推进即清零；普通传输中断（EOF、复位、`hb_timeout`、`client_overflow`）既不计数也不清零。任一账户 `n` 达到 3 → `FAILED("no_progress")`。`bye{event_too_large}` 直接 `FAILED("event_too_large")`；该 `bye` 若因网络丢失，会话表现为普通中断并按普通退避重连，下一次通常即收到同一 `bye`。

**游标存储**（`sdk/seqstore.py`，格式 v1，仅支持本地文件系统）：

```json
{"accounts":{"htsc_stock_01":{"epoch":"db-0123456789abcdef0123456789abcdef","seq":1203}},"gateway_id":"qgw-1","latest_epoch":"db-0123456789abcdef0123456789abcdef","observe_all":false,"strategy_id":"alpha1","v":1}
```

- 紧凑 JSON、键排序、账户按 UTF-8 字节序；加载为严格解码（重复键、未知/缺失键、非法 ID/纪元、`seq` 越界都视为损坏）。损坏、`strategy_id` 不符或 `gateway_id` 不符 → 启动失败（`start()` 抛 `SeqStoreError`，或会话中 `FAILED("seq_store")`），**从不覆盖**该文件。
- 每个账户成对保存 `{epoch, seq}`；某账户的 `epoch` 只在其 `resync`/`replay_done` 通过核验后进入持久化快照（之前的进度只用于本进程内的下一次 `hello`），因此任意时刻崩溃都不会把新纪元与旧游标配对；持久化值从不超过已处理完成的游标。
- **写协议**：单写者 `asyncio.Lock` 串行；每次写入在锁内取当时最新的不可变快照（内容与上次写入相同则跳过）；在线程中 `O_CREAT|O_EXCL`（0600）创建唯一临时文件 `<path>.tmp-<pid>-<n>` → 写入 → `flush` → `fsync` → `os.replace` →（非 Windows）`fsync(目录)`；Windows 上目标文件被未带 `FILE_SHARE_DELETE` 的句柄（普通 `open()` 读者、杀毒/索引扫描）占用时 `os.replace` 报 `WinError 5/32`，该瞬态共享冲突按有界短退避重试（合计约 1 s），仍失败才算写失败。写协程被取消时**继续持有写者锁直到线程中的写入实际结束**，旧代的迟到 `os.replace` 因此不会覆盖新快照；监督任务在开始下一代、`close()` 在写最终快照之前都先排空写者。触发：每 `seq_flush_interval_ms`（若有变更）、每个通过核验的 `replay_done` 与可见性标记完成时、每代结束时、`close()`。任一写失败（含 `close()` 的最终快照）→ `FAILED("seq_store")`（fail closed，`wait_closed()` 抛 `SeqStoreFailedError`——既是 `ClientFailedError` 也是 `SeqStoreError`，`__cause__` 为原始 `SeqStoreError`）。
- **独占锁** `<path>.lock`：`start()` 获取、`close()` 释放。POSIX `fcntl.flock(LOCK_EX|LOCK_NB)`；Windows `os.open(O_RDWR|O_CREAT, 0o600)` → `lseek(0)` → `msvcrt.locking(LK_NBLCK, 1)`（锁首字节，解锁前同样 `lseek(0)`）。另有进程内登记表，同进程第二个客户端也确定性冲突。网络文件系统可能不遵守锁或 `fsync`，不受支持。

**重连退避**（`sdk/backoff.py`；只复用 `transport.backoff.Backoff` 的 `next_delay/on_handshake_ok/maybe_reset`，不使用 `delay_for_error`）：

| 类别 | 触发 | 处理 |
|---|---|---|
| 普通 | 连接失败（含 TLS、ALPN、钉扎失败）、传输中断、握手超时、协议错误（含无法严格解码的 `auth_fail`）、`gateway_id_mismatch`、缺口、`hb_timeout`、`client_overflow`、`bye{server_stop}` | Full Jitter：`max(0.05, U(0,1) · min(5, 0.2 · 2^attempt))` s；`attempt` 只在一个已认证会话持续 ≥ 10 s 后结束时归零 |
| 鉴权类 | `auth_fail{E_AUTH_FAILED / E_FORBIDDEN / E_DUPLICATE_SESSION}`；服务端计入封禁的 `E_BAD_FRAME`、`E_UNAUTHENTICATED`、`E_UNSUPPORTED_VERSION` 与确定性的 `E_INVALID_PARAM`；`server_proof` 失败或 `hello_ack` 畸形（`server_auth_failed`）；`channel_binding_unavailable`；`bye{revoked}` | `30 + U(0, 2)` s（单客户端任意 60 s 窗口内鉴权尝试 ≤ 2） |
| 隔离 | `auth_fail{E_SESSION_QUARANTINED, retry_after_ms}` | `clamp(retry_after_ms, 1000, 120000)/1000 + U(0, 0.5)` s（该提示未经服务端认证，故有上下界） |
| `REPLACED` | `bye{E_SESSION_REPLACED, replaced}`、`bye{E_SESSION_CLOSED, superseded}` | 终态，不再重连 |
| `FAILED` | `bye{E_PAYLOAD_TOO_LARGE, event_too_large}`；毒事件 `no_progress`；游标存储写失败或与 `challenge` 的 `gateway_id` 不符（`seq_store`）；处理器异常（`handler_error`）；连接时传输工厂报 `ConfigError`（`config`）；监督任务内部缺陷（`internal_error`） | 终态，不再重连 |

`auth_fail` 按握手帧严格解码：JSON 无重复键、`e.code` 必须是握手错误码、`retry_after_ms` 必须是 `[0, 2^31-1]` 的整数，否则按服务端协议错误普通退避。

**RPC 结果语义与恢复路径**：`id` 跨代单调递增；迟到响应（不同代或已超时/取消）按 `id` 丢弃并计入 `stats.late_responses`；SDK **从不自动重发任何 RPC**（后台重订阅是唯一的内部订阅通道，见下）。`outcome` 只由 SDK 在本地生成的错误中设置（服务端 `e.data` 从不含 `outcome`）：

| 情形 | 错误 | `data.outcome` |
|---|---|---|
| 未 `start()`、已 `close()`/`FAILED`/`REPLACED`，或回调上下文中没有已认证会话 | `E_SESSION_CLOSED` | `not_sent` |
| 等待已认证会话超出调用超时 | `E_SESSION_CLOSED` | `not_sent` |
| 本地传输拒绝入队（连接已关闭或出站缓冲溢出，`ClientTransport.send()` 返回 `False`；对应 `req_id` 立即注销、不等待超时） | `E_SESSION_CLOSED` | `not_sent` |
| 参数无法编码（含非法枚举值、非法 symbol） | `E_INVALID_PARAM{field?}` | `not_sent` |
| 已进入发送队列后会话结束（断线、`close()`） | `E_SESSION_CLOSED` | `unknown` |
| 已进入发送队列后本地超时 | `E_TIMEOUT` | `unknown` |
| 成功响应无法按结果 DTO 解码 | `E_BAD_FRAME` | `unknown` |
| 调用方取消 | `CancelledError` 原样传播 | — |
| 服务端错误 | 服务端 `code`/`msg`/`data` 原样 | — |

`place_order`/`cancel_order` 未提供 `client_order_id`/`client_cancel_id` 时在**发送前**生成，并在带 `outcome` 的错误 `data` 中返回。恢复路径：`not_sent` 表示请求从未进入发送队列（未执行）；`unknown` 时 `place_order` 以同一 `client_order_id` 与相同参数重试（幂等，返回 `duplicate=true`）或 `get_order`/`query_orders` 查询；`cancel_order` 以同一 `client_cancel_id` 重试（幂等，D11）；**`cancel_all` 不幂等**——它作用于执行瞬间的未终态订单集合、没有业务请求键，结果未知后若期间有新订单，重发会撤掉新订单——调用方必须先 `query_orders` 查清现状，再有意决定是否重发或逐单 `cancel_order`（`T-NB-SDK-59`、`T-NB-E2E-10`）。

**行情订阅与账户状态**：SDK 维护期望集合 `desired: {symbol: gen}`（只跟踪 `LEVEL_1`）；用户 `subscribe_quotes/unsubscribe_quotes` 与后台重订阅经同一 `asyncio.Lock` 串行（每次调用 1–500 个规范化 symbol）。`unsubscribe_quotes` 先自增代次并从 `desired` 移除、丢弃已缓冲的该 symbol 行情，再取锁发送，迟到的确认或重试永远不会复活已退订的 symbol。会话认证后，重订阅任务按 ≤ 500 一批重新订阅本会话尚未确认的 symbol（发送前与收到响应后都按 `desired` 与代次复核）；`GatewayError` 或逐 symbol 失败 → `on_subscribe_failed(symbols, GatewayError(code, data={"failed": …}))`（逐 symbol 原因形如 `E_*` 时即为 `code`，否则 `E_QMT_REJECTED`）并在本会话内按普通抖动退避重试，从不因此断开连接。不在 `desired` 中的 symbol 的行情被丢弃。账户状态按账户只保留并交付更大的 `state_ver`；该去重**每个会话重置**——`state_ver` 只在一个 Gateway 进程内单调（D14，不用墙钟），Gateway 重启后从头计数，新会话的快照因此即使 `state_ver` 不大于此前所见也会交付（`T-NB-QTE-22`）。

**实现取舍（相对 D21 文字）**：

1. **鉴权类退避范围更大**：除 D21 列出的码外，`E_BAD_FRAME`、`E_UNAUTHENTICATED`、`E_UNSUPPORTED_VERSION`（服务端把它们计入失败封禁）与 `E_INVALID_PARAM`（确定性错误，重试不会自愈）也按 30 s 鉴权类退避；畸形 `hello_ack` 与 `server_proof` 失败同等处理（`server_auth_failed`）。理由：按普通退避（最快 0.2 s）重试会迅速触发服务端按 IP/策略的封禁或隔离，反而延长不可用时间。
2. **`bye{superseded}` 也进入 `REPLACED`**（`detail="superseded"`，`wait_closed()` 抛 `GatewayError(E_SESSION_CLOSED)`）。理由：D18 规定该 `bye` "不重连（新会话已在本实例另一连接上）"，D21 只列出了 `E_SESSION_REPLACED`。
3. **非回调上下文的 RPC 等待"已认证会话"（`REPLAYING` 或 `LIVE`）而非 `LIVE`**，受调用超时约束，超时为 `E_SESSION_CLOSED{outcome:"not_sent"}`（`E_TIMEOUT` 只表示请求已入队、结果未知）。理由：D21 的"等待就绪"针对未鉴权状态；若等待 `LIVE`，长补发期间查询与撤单都会被无谓阻塞；需要完整补发屏障的调用方使用 `wait_ready()`。
4. **用户订阅的确定性错误从期望集合移除**：`E_INVALID_PARAM`/`E_FORBIDDEN`/`E_UNSUPPORTED_QUOTE_LEVEL` 或响应中逐 symbol 的 `failed` 不进入后台重试（仍抛给调用方），且只回退到各 symbol 最近一次**已结束**调用的状态（此前已订阅成功或因瞬时错误保留的 symbol 仍保留；仍在途的其他调用的条目从不作为回退依据）；瞬时错误（如 `E_BUSY`、`E_TIMEOUT`、`E_QUOTE_SOURCE_UNAVAILABLE`）保留并重试。理由：永远不会成功的 symbol 不应无限重试。
5. **账户状态去重细化**：同一会话内相等的 `state_ver` 也不重复交付，去重状态每会话重置（理由见上段）。
6. **退避归零时机**：`maybe_reset` 只在一个已认证会话结束时评估（未通过 `server_proof` 的连接从不使退避归零），防止握手即被拒的循环以最短间隔重连。

### 20.12 北向 ZMQ 传输与 split 行情通道

#### 20.12.1 ZMQ 会话通道（`zmq+tcp://`）

- **按需加载与边界**：`pyzmq>=26` 仅通过可选 extra `nb-zmq` 引入；`transport/registry.py` 在 `NB_SCHEMES` 白名单检查通过且目标为 `zmq+tcp` 时才由 `importlib` 延迟导入 `transport/zmq_nb.py`（`T-NB-ZMQ-02` AST 门禁限定全仓仅 `transport/zmq_nb.py` 与 `transport/zmq_pubsub.py` 可导入 `zmq`）。未配置 ZMQ 端点时进程从不加载 `zmq`（`T-NB-ZMQ-21`）。CURVE 私钥文件在 POSIX 上强制要求普通文件、属当前有效 UID 且权限 `≤ 0600`（否则以不回显内容的 `ConfigError` 失败）。
- **共享 Context 与 ZAP 分派**：同一事件循环内的所有北向 ZMQ socket 共用一个 `zmq.asyncio.Context` 与 `inproc://zeromq.zap.01` ZAP 协程，按 `ZMQ_ZAP_DOMAIN` 分派（ZAP 协程捕获单次请求的非 ZMQ 异常并回复 `500`，防止异常中止整个准入循环）。ZAP 依次执行来源封禁与池上限检查（回环入 `local` 池，非回环入 `remote` 池并与 `tls`/`wss` 共享上限）、CURVE 公钥白名单校验（将所属 `strategy_id` 写入 `User-Id`，未知公钥记 `nb_zmq_zap_denied_total{reason=unknown_key}` 并释放票据）、以及回环明文 `NULL` 来源校验，准入后在元数据 `X-Qgw-Ticket` 下发待绑定票据。
- **开场前导帧（`\x00qgw-zmq-open/1`）**：因 ZeroMQ `ROUTER` 在对端发出首帧前不向应用层通知连接建立，官方 SDK（及任何第三方 ZMQ `DEALER` 客户端）在 `EVENT_HANDSHAKE_SUCCEEDED` 后发送单帧 15 字节前导帧 `\x00qgw-zmq-open/1`（以 NUL 字节开头，永不与合法 JSON `{` 或 MessagePack map 帧冲突）以触发服务端绑定票据并立即下发 `challenge`；服务端收到该前导帧作为首帧时消费之而不送入协议层。若对端直接以普通协议帧作为首帧，服务端同样绑定票据并按常规预鉴权帧校验。
- **单帧映射与票据生命周期**：每个北向帧映射为单帧 ZMQ 消息（`[routing_id, frame]`），多帧、空帧或超过 `sess.max_frame_bytes`（预鉴权期软件检查 `preauth_max_frame_bytes`）视作坏帧：预鉴权期回 `auth_fail{E_BAD_FRAME}` 并记失败，会话期以 `bad_frame` 逻辑关闭。首帧到达时通过 `X-Qgw-Ticket` 与 `frame.get(zmq.SRCFD)` 将票据绑定到 `routing_id` 与底层 OS 套接字 fd，同时读取 `Peer-Address`/`User-Id`；此后每条入站帧均核验 `X-Qgw-Ticket` 与 `SRCFD` 一致，防止复用 `routing_id` 劫持已有会话。socket monitor 订阅 `EVENT_ACCEPTED | EVENT_HANDSHAKE_SUCCEEDED | EVENT_HANDSHAKE_FAILED_* | EVENT_DISCONNECTED`：未完成握手或 ZAP 拒绝的探测断连不会污染后续复用的 fd；静默待绑定票据超 `auth_timeout_ms` 由 `tick()` 记一次 `nb_preauth_timeout_total{transport=zmq+tcp}` 并转入过期表拒绝后续入站帧，同时继续保持准入票据直到 TCP 物理断开（`EVENT_DISCONNECTED`）才恰好释放一次。
- **staged HI/LO、墓碑、停机冲刷与 ZMTP 心跳**：ROUTER 写出直接调用底层同步非阻塞 `zmq.Socket.send(..., NOBLOCK)`，遇到 `EAGAIN` 时将当前 HI 帧暂存至 `sess.staged` 并在 `_writer_loop`/`tick()` 按序重试（LO 写出前先 peek 队首，成功才弹出，遇到 `EAGAIN` 保留在队首继续合并）；`hi_queue_max_bytes` 超限触发 `slow_consumer`。逻辑关闭按序冲刷 `bye` 终止帧后把 `routing_id` 记入有界墓碑表（容量等于所属池 `max_total_connections`），丢弃后续入站帧并计 `nb_zmq_tombstone_dropped_total`；`stop(grace_s)` 在 `grace_s` 窗口内先冲刷待发 `bye{server_stop}` 再关闭套接字与释放上下文。两端启用 ZMTP 心跳（`HEARTBEAT_IVL`/`TIMEOUT`/`TTL` 控制在 `≤ 2 × hb_timeout_ms` 内断连）。DEALER 客户端使用 `RECONNECT_IVL=-1` 并在 `connect()` 中等待 `EVENT_HANDSHAKE_SUCCEEDED`，CURVE 公钥不符时在握手期即失败且不发送任何北向帧；Windows `ProactorEventLoop` 下 ZMQ 传输直接以永久 `ConfigError` 失败并安全销毁上下文。

#### 20.12.2 split 行情通道（`zmqpub+tcp://`）

- **模块分工**：`northbound/quote_channel.py`（不导入 `zmq`）维护 `session -> SessionQuoteChannel` 与每会话 128-bit CSPRNG 令牌（无填充 base64url）；`transport/zmq_pubsub.py` 提供 `ZmqQuotePublisher`（XPUB）与 `ZmqQuoteSubscriber`（SUB），与 `zmq_nb` 共用同一循环的 `zmq.asyncio.Context` 与 ZAP 处理器。
- **按会话主题、XPUB_MANUAL 隔离与停止语义**：`topic_prefix = q.<token>.`，`hb_topic = h.<token>|`。发布端启用 `XPUB_MANUAL=1`：`_drain_loop` 仅接受当前活动完整会话令牌前缀（`q.<token>.`、`q.<token>.<symbol>|`、`h.<token>|`），启用 CURVE 时额外校验 `User-Id` 与令牌所属 `strategy_id` 一致，且每个活动会话令牌最多绑定 1 个活跃订阅 fd（`nb_qch_rejected_total{reason=duplicate_token_sub}`），拒绝一切宽泛前缀（`""`、`q.`、`h.` 等）与未知令牌。`NbQuoteFanout.on_quote` 对每个 symbol 的 `msgpack` 信封仅编码一次；`multiplexed` 会话照常走主通道 LO，`split` 会话经 `NbQuoteChannelManager.publish_quote` 向已匹配该主题的订阅者发布 `[q.<token>.<symbol>|, payload]`，主通道从不发 `quote`。`nb_qch_published_total` 仅对已匹配且成功发送的帧计数。`unsubscribe_quotes` 在返回 `rpc_resp` 前已从 `SessionQuoteChannel.symbols` 移除；会话关闭或吊销立即注销令牌，之后不再发布任何行情或心跳；令牌永不写入日志、指标或错误消息。
- **参数下发、心跳与慢订阅者隔离**：`split` 会话通过只读会话方法 `get_quote_channel{}`（类别 `quote`，不触达 Agent，非 split 会话回 `E_FORBIDDEN`）获取 `{url, server_curve_public_key?, topic_prefix, hb_topic, codec:"msgpack", hb_interval_ms}`（`T_s` 与转录版本保持 1）；若发布端绑定通配地址 `0.0.0.0`/`::`，服务端严格按绑定地址族与会话本地接口/路由推导具体可达主机，永不对外通告通配地址、跨族地址或对远程会话回落客户端回环地址，若无法推导绑定地址族的具体主机则以 `E_QUOTE_SOURCE_UNAVAILABLE` 拒绝（`exposure: lan` 绑定通配/公网地址同样纳入启动 WARNING 与 `nb_lan_*_listener` 指标）；客户端可通过 `zmq.quote_server_public_key` 独立钉扎行情通道公钥（`zmq+tcp://` 主通道下 `zmq.server_public_key` 仅钉扎 RPC ROUTER 公钥，未配置 `quote_server_public_key` 时采信经鉴权且通道绑定的 `get_quote_channel` 下发公钥；非 ZMQ 主通道下行情通道钉扎取 `quote_server_public_key` 或 `server_public_key`），钉扎不符时报 `ConfigError`。发布端在 `tick()` 中按 `hb_interval_ms` 向每个活动令牌发布 `{v:1, t:"hb", ts_us, p:{server_us}}`；因每个 split 会话拥有独立令牌主题且每令牌最多 1 个活跃订阅管道，发布端启用 `XPUB_NODROP=1` 使慢订阅者触达 `SNDHWM` 时精确触发 `EAGAIN` 并计入 `nb_qch_dropped_total`，同时绝不影响其他健康订阅者与主通道 HI 延迟。订阅连接准入以单读者 `add_reader` monitor 事件、按源 IP 槽池与 HMAC 签名的 `X-Qgw-Ticket`+`SRCFD` 绑定配对，半开 TCP、被拒、连续未绑定断连或缺少 fd 对端 IP 时均不会积累元数据或窃取其他活跃源的槽位。SDK 行情通道任务对瞬态建连与快照补齐批次失败均自动重试，并以每 symbol 单调 `(exch_ts_ms, recv_us)` 保证陈旧实时行情与陈旧快照均不覆盖更新值。
- **启停原子性**：`NorthboundHandle._start()` 在全部主通道监听 `start()` 之后、开放准入之前启动 `quote_channel`（任一步失败逆序回滚所有已启动监听）；停机时在会话关闭之后停止 `quote_channel`。

---

## 21. 账户声明发现与映射审批（Issue #40）

### 21.1 零大 QMT 探测与事实来源

- **不探测大 QMT，Agent 零改动，无新增线协议字段**：`qmt_agent/` 与 `protocol/dto.py` 保持 v1 冻结不变；不扫描大 QMT 面板全局、不旁路回调、不调用任何 QMT 查询接口。
- **唯一事实来源**：Agent 在既有 `register.p.accounts` 中声明的 `agent.json`/`INLINE_CONFIG` 账户列表。
- **鉴权门有界摄取**：仅当握手通过口令认证（#1）与 `agent_id`/`provider` 校验（#2）后、在 §4.4.3 精确集合校验（#3）发现 `unexpected` 账户时，于发送不变的 `auth_fail(E_FORBIDDEN, {missing, unexpected})` 之前通过 `on_declared_accounts` 同步记录为 `discovered_accounts`（标记 `trust = "UNVERIFIED"`）。#1/#2 失败绝不触发入库；同一 Agent 未变化的 `unexpected` 集合 60 秒内节流写库至多一次；单 Agent 上限 `MAX_DISCOVERED_PER_AGENT = 64`。成功注册时仅更新内存 `last_register = "ACCEPTED"`，不写库。

### 21.2 持久化覆盖层、来源不可变性与历史身份（DDL v2）

- **Schema v2（`PRAGMA user_version = 2`）**：新增 `discovered_accounts`、`account_mappings` 及 `ix_audit_target` / `ix_discovered_status` / `ux_mappings_active_id` / `ux_mappings_active_phys` 索引。`storage/migrate.py` 提供事务化幂等 `1 → 2` 增量迁移，不重置 `meta.db_uuid` 与 `seq_guard`。
- **不回写 `gateway.yaml`**：人工审批通过后在同一 `UnitOfWork` 事务中写入 `account_mappings(state='ACTIVE')`、更新 `discovered_accounts.status='APPROVED'` 并写入 `audit_log`。
- **配置合并与不可变 `AccountProvenance`（D11）**：CLI 入口（`qmt-gateway` / `qmt-gateway-web`）在 `validate_config` 之前通过 `storage/overlay.py` 只读加载 `ACTIVE` 覆盖层并与 YAML `accounts` 合并，一次性生成不可变 `AccountProvenance(yaml_accounts, overlay_merged_ids, overlay_redundant_ids, overlay_rows)` 并显式透传至 `GatewayService.start(..., account_provenance=)` → `GatewayApp` → `AccountDiscoveryService`。YAML 与覆盖层完全一致视为已固化（`overlay_redundant_ids`）；不一致或悬空则 `ConfigError` 拒启（fail-closed），可用离线工具 `tools/account_mappings.py` 解围。
- **物理账户历史身份约束（D12）**：因 `accounts` 表含无条件 `UNIQUE(provider, broker_account_id, account_type)`（覆盖 `enabled=0` 行），审批/改类型前强校验：`account_id` 历史四元组不符返回 `409 account_id_history_conflict`；物理键已被另一历史 `account_id` 占用返回 `409 physical_history_conflict`（须复用原 `account_id`）；跨 Agent 占用同一物理键返回 `409 physical_taken`。

### 21.3 四条安全不变量与重启生效流程

1. **未映射账户 fail-closed 语义不变**：§4.4.3 校验与 `auth_fail` 原样不变；发现表不参与 `AccountRouter`、`AccountCache`、`OMS`、`Reconciler`、`GET /api/v1/accounts` 或北向路径；审批后**不热改**运行期拓扑，须重启 Gateway 后生效。
2. **账户类型不得默认信任上报值**：`approve` 接口强制要求必填无默认的 `account_type` 与 `confirm_account_type` 且两者一致；与 `reported_types` 不同须显式传 `ack_type_mismatch=true`。
3. **审批/忽略/修改/撤销全量落审计**：均在同一 `UnitOfWork` 中写入 `audit_log`（`actor = web:workbench:<operator>`，含 `client_ip`、`user_agent`、前后值与 `type_override`）；`db.safe_mode` 时一律返回 `503 E_SAFE_MODE` 拒绝变更。
4. **北向 `allowed_accounts` 正交**：无任何 API 修改 `strategies.*`；新增 9 个门面方法均拒绝 `caller_kind == "strategy"`（`E_FORBIDDEN`）。（v3 变更，R7.4 已实施 B1：策略配置仅 Web 门面可修改，北向仍不可；账户审批仍不自动授权任何策略，第 1 条的账户映射重启约束不变。）

### 21.4 运维窗口说明（R11）

- 标准流程：① 在 `agent.json` 新增账户并重建/重跑策略（此时该 Agent 会因集合不匹配被网关拒绝并离线，**建议盘后操作**）→ ② Workbench「账户发现与映射」人工核对并双重确认类型后批准 → ③ 重启 Gateway，Agent 自动重连成功；如需回退可随时从 `agent.json` 移除该账户。
- 单文件预检：`tools/verify_singlefile.py` 支持可选 `--gateway-db <gateway.db>` 只读并入 `ACTIVE` 覆盖层映射校验。

### 21.5 北向只读账户目录（`allow_account_catalog` + SDK v0.2.0）

- 为配合跨仓平台侧（`trades-platform/quant-platform#12`）展示「网关已映射但平台未托管」与待映射声明账户，北向协议新增两个严格只读方法 `get_account_mappings` 与 `get_discovered_accounts`（类别 `catalog`，挂在 `sys.ping` 之后，方法总数 27 → 29，不改 `hello`/`hello_ack`/`T_s`）。
- **双层门控**：策略配置须显式开启 `strategies.<id>.allow_account_catalog: true`（默认 `false`；建议仅授予 `can_trade: false` 的独立只读主体），由 `NbRpcDispatcher.permit()`（解码前）与 `GatewayService._require_catalog_reader()` 双重拦截。5 个变更方法、明文详情与审计接口绝不暴露到北向。
- **数据最小化**：仅返回掩码资金号（`****1234`）、`in_scope`（仅反映本会话协商账户）、`source`/`effective`/`pending_restart`/`readiness`/`risk_configured` 与 `trust="UNVERIFIED"` 声明事实；不泄露完整资金号、操作者名、IP、UA、备注或他策略 id；`SAFE_MODE` 下保持可读；新 SDK 对旧服务端调用返回 `GatewayError("E_METHOD_NOT_FOUND")` 不断链。
