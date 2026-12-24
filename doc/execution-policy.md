# 自定义下单执行策略（Custom Execution Policy）设计文档

> 状态：设计收敛稿（Architecture + Challenger 联合评审通过）  
> 适用范围：`qgw_strategy` 策略运行 SDK、`qmt_gateway` 策略配置与 Web 控制台  
> 设计目标：在不破坏网关单事件循环隔离与既有风控/分账/接管语义的前提下，将**信号策略（买什么、买多少）**与**下单执行策略（怎么拆单、如何控滑点与改价）**彻底解耦。

---

## 1. 背景与目标

### 1.1 问题背景

当前信号策略（`qgw_strategy.api.Strategy`）只能通过 `ctx.broker.place(...)` 下达单笔固定价格的限价单。在真实交易中，不同策略对滑点与成交确定性的诉求差异极大，例如：

- **先挂后追（防滑点）**：先用买一价挂单等待 10 秒，若未完全成交则撤单并用卖一价（或加 1 跳）追剩余股数；
- **均匀拆单（TWAP）**：将一笔大单按时间间隔拆为 N 个子单依次执行，控制冲击成本；
- **保护价直挂（Limit）**：按对手价或限价直挂，并在指定超时后自动撤单。

如果把定时器、撤单等待、部分成交扣减、涨跌停裁剪、午休/禁撤窗规避、断线恢复全部写在每个业务策略中，既极易引入超买/超卖与共享分账双倍占用 Bug，也无法在 Web 界面按参数复用。

### 1.2 核心目标

1. **信号与执行解耦**：信号策略只需提交一笔「母单（目标账户、标的、方向、总股数、保护价）」，由可插拔的「执行策略（`ExecPolicy`）」负责拆单、挂价与改单时机。
2. **安全不变量由引擎兜底**：自定义执行策略**严禁**直接操作底层 `BrokerAdapter`，所有防超买/超卖、撤单终态等待、价格裁剪与频控由 SDK 内置执行引擎（`ExecEngine`）统一强制。
3. **内置 + 用户自定义一致**：既提供开箱即用的内置策略，也支持用户在 `exec_policies/` 下用 Python 编写自定义策略，并通过 `msgspec` JSON Schema 自动在 Web 端生成纯中文配置表单。
4. **Live / Paper / 单测同码运行**：同一份执行策略代码无缝运行于 `GatewayBroker`、`PaperBroker` 与 `FakeBroker`。
5. **零网关 DB Schema 破坏**：不修改 `schema.sql`，网关侧继续保持唯一风控、分账预留与撤单仲裁地位。

### 1.3 核心术语

| 术语 | 含义 |
|---|---|
| 信号策略（`Strategy`） | 现有 `qgw_strategy.api.Strategy` 子类，只决策买卖方向、数量与保护价 |
| 执行策略（`ExecPolicy`） | 可插拔执行算法（内置或 `exec_policies/` 用户自定义），只决策如何把母单拆成子单及何时改价/撤单 |
| 母单（Parent / `ExecRequest`） | 信号策略提交给执行引擎的一笔目标指令（含 `parent_id`、`qty`、`limit_price_e4`、`ttl_s` 等） |
| 子单（Child） | 执行引擎经 `BrokerAdapter.place` 发往网关的真实限价委托（`OrderRef` / `OrderView`） |
| 执行引擎（`ExecEngine`） | 运行在策略进程内 `qgw_strategy.exec` 中的宿主托管状态机与不变量守卫 |

---

## 2. 架构定位与职责边界

### 2.1 为什么运行在策略进程（`qgw_strategy.exec`）而非网关

| 维度 | 策略侧 `qgw_strategy.exec`（采用） | 网关侧 Algo 引擎（否定） |
|---|---|---|
| 故障隔离与架构红线 | 严守 `pyproject.toml` 中的 `gateway-no-strategy` 与 `strategies-api-only` 边界，用户自定义代码崩溃/死循环绝不波及网关 OMS、风控与分账 | 用户 Python 进入网关单事件循环，违背 `doc/strategy-runtime.md` §1.1.1；或需新建沙箱进程 |
| Live / Paper / 回测一致 | 引擎仅依赖 `BrokerAdapter`，`GatewayBroker` / `PaperBroker` / `FakeBroker` 行为天然一致 | 回测与模拟盘需另写一套网关算法仿真 |
| 热迭代与零重启 | 新增/修改 `exec_policies/` 下自定义策略只需重启对应策略，无需重启网关 | 改动需重启网关影响全部运行中策略 |
| 行情与接管复用 | 直接复用策略既有 `on_quote` 订阅、`IntentLog`、`confirm_takeover` 与 `current_generation_var` | 网关需维护独立母单表、独立行情订阅与恢复 REDO |
| 最终安全裁决 | 每一笔子单仍逐笔经过网关风控、共享分账预留、接管门、断线撤单与清撤任务 | 同左 |

### 2.2 分层架构图

```mermaid
flowchart LR
  S["信号策略 Strategy<br/>ctx.execute(ExecRequest)"] --> E["ExecEngine（qgw_strategy.exec，策略进程内）<br/>母单 FSM · 安全不变量守卫 · 交易时段计时 · exec.jsonl"]
  E <-->|受控 PolicyContext / 回调| P["ExecPolicy 插件<br/>limit / passive_then_chase / split_twap / exec_policies/*"]
  E -->|BrokerAdapter.place / cancel| B["GatewayBroker / PaperBroker / FakeBroker"]
  B --> G["qmt-gateway OMS（唯一安全裁决者）<br/>风控 · 共享分账预留 · 接管门 · 断线撤单 · 清撤"]
  G -->|order / quote events| B --> E --> S
```

### 2.3 并发与线程模型

- `ExecEngine` 严禁在插件或后台随意创建脱离宿主管理的 `asyncio.create_task`。
- 所有执行回调（`on_start` / `on_quote` / `on_child` / `on_timer` / `on_cancel` / `on_resume`）全部进入 `StrategyHost` 现有的**单线程串行 `worker_queue`**，与策略回调同队列顺序执行。
- 每次调用 `BrokerAdapter.place/cancel` 自动继承当前 `current_generation_var`（`(takeover_id, round)`），在断线换代或待重同步瞬间直接由 `NotLive` 拦截，从结构上杜绝过期代次重复下单。

---

## 3. 核心抽象与生命周期

### 3.1 信号策略侧 API（`Context` 与 `Strategy` 增量，100% 向后兼容）

```python
ParentState = Literal[
    "PENDING",     # 已落盘校验，尚未下首笔子单
    "WORKING",     # 活跃执行中（挂单、等待撤单改价或等待拆单切片）
    "CANCELLING",  # 撤单收敛中（等待全部在途子单终态）
    "SUSPENDED",   # 已挂起（断线/换代/风控暂停/外部撤单/未知结果）
    "DONE",        # 已全部成交（filled_qty == qty）
    "CANCELLED",   # 已撤销且全部子单终态
    "EXPIRED",     # 有效预算耗尽、超最大追价次数、收盘未成或买单余量不足最小买量（below_min_buy_qty），全部子单终态
    "FAILED",      # 插件异常或连续非风控拒单超阈值，全部子单终态
]

class ExecRequest(msgspec.Struct, frozen=True, kw_only=True):
    account: str
    symbol: str
    side: Side                                # "BUY" | "SELL"
    qty: int                                  # 目标总股数（买按板块校验 min_buy_qty/buy_step；卖允许零股一次清仓，见 §4.1 I9）
    limit_price_e4: int | None = None         # 保护价（买上限 / 卖下限；None 仍受涨跌停与滑点保护）
    profile: str | None = None                # 选择配置中的具名执行方式；None 使用 default_profile
    policy: str | None = None                 # 代码内显式指定 policy entry（可选）
    params: Mapping[str, Any] | None = None   # 代码内参数覆盖（运行期按 Params Schema 严格校验）
    ttl_s: int | None = None                  # 有效连续竞价时间预算（秒，仅在 CONTINUOUS 时段扣减；None 表示当日收盘前有效；默认 300s）
    parent_id: str | None = None              # 幂等键；None 由引擎生成 8~16 字节短 hex
    tag: str | None = None                    # 策略备注（日志与 Web 展示）

class ParentRef(msgspec.Struct, frozen=True):
    parent_id: str
    account: str

class ParentOrderView(msgspec.Struct, frozen=True, kw_only=True):
    parent_id: str
    account: str
    symbol: str
    side: Side
    qty: int
    filled_qty: int
    filled_amount_e4: int
    open_child_qty: int
    state: ParentState
    policy: str
    reason: str | None = None
    children: tuple[OrderView, ...] = ()
    created_us: int = 0
    updated_us: int = 0
    ttl_budget_ms: int | None = None          # 有效连续竞价总预算（ms；None 表示不限预算直至收盘）
    active_elapsed_ms: int = 0                # 已消耗的连续竞价有效时长（ms，午休不递增，持久化于 PCKPT）

# Context 增量方法
async def execute(self, req: ExecRequest) -> ParentRef: ...
async def cancel_parent(self, ref: ParentRef, reason: str = "strategy") -> None: ...
def parents(self, *, active_only: bool = True) -> tuple[ParentOrderView, ...]: ...

# Strategy 新增可选回调（默认 no-op）
async def on_parent(self, ctx: Context, parent: ParentOrderView) -> None: ...
```

- 现有 `ctx.broker.place/cancel` 保持不变；`on_order` 仍对子单派发，但使用 `ctx.execute` 的信号策略通常只需关注 `on_parent`。
- 同一 `(account, symbol)` 建议勿混用 `ctx.broker.place` 与 `ctx.execute`（引擎对混用记警告日志，防止资金/持仓争抢或自成交）。

### 3.2 执行策略插件 API（`qgw_strategy.exec.api`）

自定义插件**不持有 `BrokerAdapter`**，只能通过引擎注入的受控 `PolicyContext` 发出动作；所有数量上限、撤单终态门禁、价格裁剪与频控均在引擎侧强制执行，插件代码出错也不会导致超买/超卖或发 0 价单。

```python
class ExecPolicy(ABC):
    Params: type[Params] = Params             # 复用 msgspec Params（forbid_unknown_fields=True）
    name: ClassVar[str] = ""                  # Web 展示中文名（缺省用 entry）

    @abstractmethod
    async def on_start(self, pc: PolicyContext) -> None: ...
    async def on_quote(self, pc: PolicyContext, q: QuoteView) -> None: ...
    async def on_child(self, pc: PolicyContext, child: OrderView) -> None: ...
    async def on_timer(self, pc: PolicyContext, name: str) -> None: ...
    async def on_cancel(self, pc: PolicyContext) -> None:
        await pc.cancel_all_children()
    async def on_resume(self, pc: PolicyContext) -> None:
        await self.on_start(pc)

class PolicyContext(Protocol):
    parent: ParentOrderView                   # 每次回调前刷新的只读快照
    params: Any                               # 已通过 strict 校验的 Params 实例
    state: MutableMapping[str, Any]           # 每母单私有 JSON 状态（引擎自动落盘 checkpoint）
    log: StrategyLogger

    def now_us(self) -> int: ...
    def market_phase(self) -> MarketPhase: ...
    def quote(self) -> QuoteView | None: ...          # 本标的最新 L1（由引擎校验新鲜度）
    def instrument(self) -> InstrumentView: ...       # price_tick_e4 / 涨跌停 / 停牌标记
    def remaining_qty(self) -> int: ...               # qty - filled - Σ非终态子单剩余量
    async def place_child(self, price_e4: int, qty: int | None = None) -> OrderRef | None: ...
    async def cancel_child(self, ref: OrderRef) -> None: ...
    async def cancel_all_children(self) -> None: ...
    def set_timer(self, name: str, delay_s: float) -> None: ...   # 仅在 CONTINUOUS 时段计时
    def clear_timer(self, name: str) -> None: ...
    def finish(self, state: Literal["DONE", "EXPIRED", "FAILED"], reason: str) -> None: ...
```

### 3.3 母单状态机（Mermaid）

```mermaid
stateDiagram-v2
  [*] --> PENDING: execute() 校验通过 + fsync PARENT_NEW
  PENDING --> WORKING: policy.on_start 返回
  WORKING --> WORKING: 子单成交 / 定时器撤改价 / 下一切片
  WORKING --> CANCELLING: cancel_parent / 有效预算耗尽 / 买余量不足min_buy_qty / finish(EXPIRED|FAILED)
  WORKING --> DONE: filled_qty == qty
  WORKING --> SUSPENDED: NotLive / 换代 / RiskPaused / 外部撤单 / OrderOutcomeUnknown
  CANCELLING --> CANCELLED: 全部子单终态且 unproven_qty == 0（撤销路径）
  CANCELLING --> EXPIRED: 全部子单终态且 unproven_qty == 0（预算耗尽/超改单/收盘/余量不足最小买量）
  CANCELLING --> FAILED: 全部子单终态且 unproven_qty == 0（异常/拒单路径）
  CANCELLING --> DONE: 撤单在途恰好全部成交
  SUSPENDED --> WORKING: 显式 resume 或重启策略=resume 且对账安全
  SUSPENDED --> CANCELLING: cancel_parent / 重启策略=cancel / 预算耗尽或已收盘
  DONE --> [*]
  CANCELLED --> [*]
  EXPIRED --> [*]
  FAILED --> [*]
```

- **终态收敛约束**：任何母单进入终态（`DONE` / `CANCELLED` / `EXPIRED` / `FAILED`）之前，必须确保**全部子单均达终态且 `unproven_qty == 0`**。
- **幂等成交汇总**：引擎按 `filled_by_cid: dict[str, int]` 记录每笔子单最新累计成交量，`filled_qty = sum(filled_by_cid.values())`，彻底避免重连或回报重放导致重复累加。

### 3.4 端到端时序图（示例：先挂买一，10s 未成交改挂卖一）

```mermaid
sequenceDiagram
  participant S as Strategy
  participant E as ExecEngine
  participant P as PassiveThenChase
  participant G as qmt-gateway OMS

  S->>E: execute(BUY 1000, limit≤12.50, profile="smart"{wait_s:10})
  E->>E: 软预检 + fsync exec.jsonl(PARENT_NEW)
  E->>P: on_start(pc)
  P->>E: place_child(bid1=12.30, 1000) + set_timer("chase", 10)
  E->>E: 价格裁剪(tick/涨跌停/滑点) + fsync intents.jsonl(cid=ex:p1:001)
  E->>G: place_order(cid=ex:p1:001, BUY 1000 @12.30)
  G-->>E: PARTIALLY_FILLED(filled=300)
  E->>P: on_child(child)
  Note over E: 连续竞价经过 10s（午休暂停计时）
  E->>P: on_timer("chase")
  P->>E: cancel_all_children()（标记 want_chase=True）
  E->>G: cancel_order(ex:p1:001)
  Note over E,G: 撤单在途（CANCEL_PENDING）严禁补单，避免超买与分账双倍占用
  G-->>E: CANCELLED(最终 filled=400, unproven_qty=0)
  E->>E: 更新 filled_by_cid["ex:p1:001"]=400 → remaining=600
  E->>P: on_child(terminal)
  P->>E: place_child(ask1=12.33, remaining=600)
  E->>E: 校验 12.33 ≤ limit(12.50) 且在滑点上限内 → fsync(cid=ex:p1:002)
  E->>G: place_order(cid=ex:p1:002, BUY 600 @12.33)
  G-->>E: FILLED(filled=600)
  E-->>S: on_parent(DONE, filled=1000)
```

---

## 4. 安全不变量与 A 股微结构防护

### 4.1 引擎强制不变量（I1–I9，插件不可绕过）

| 编号 | 不变量 | 引擎强制实现 |
|---|---|---|
| **I1** | **防超买 / 防超卖** | 任意时刻满足 `filled_qty + Σ非终态子单剩余量 + 新子单 ≤ qty`；`place_child` 自动按 `remaining_qty()` 截断，余量为 0 直接返回 `None` |
| **I2** | **撤单在途严禁补单** | 非终态子单集合涵盖全部 `OPEN_ORDER_STATES`（`SUBMITTING` / `SUBMITTED` / `ACCEPTED` / `PARTIALLY_FILLED` / `CANCEL_PENDING` / `UNKNOWN`）及 `unproven_qty > 0`。在共享分账下（`allocation.py:118`），`CANCEL_PENDING` 期间资金与可卖股数仍 100% 占用；必须等子单到达终态且 `unproven_qty == 0` 后，按最新真实 `filled_qty` 重算余量再下新子单。若 `cancel()` 遇 `E_ORDER_TERMINAL`（恰巧已成），不判失败，等待终态 `on_order` 收敛 |
| **I3** | **价格保护与涨跌停/跳价/滑点裁剪** | 1) 停牌（`instrument.suspended`）直接拒绝；2) 严格满足买单 `px ≤ limit_price_e4`、卖单 `px ≥ limit_price_e4`；3) 校验相对首笔参考价 `ref_price_e4` 的硬滑点上限 `max_slippage_bp`；4) 钳位至 `[down_limit_e4, up_limit_e4]` 并按 `price_tick_e4` 取整（`MAIN`/`GEM`/`STAR` 为 `100`=¥0.01，`ETF`/`CB` 为 `10`=¥0.001；买向下、卖向上）；5) **涨停 `ask1=0/None` 或跌停 `bid1=0/None`**：仅当策略显式设置 `chase_to_limit=True` 时回退至涨跌停价，否则挂起等待或按策略结束，严禁下 0 价单 |
| **I4** | **防撤单风暴与频率预算** | 强制 `min_reprice_interval_s`（≥1s）、`max_chases`（默认 `2`，硬上限 `10`）、`max_child_orders_per_parent`（默认 `20`）、`max_active_parents`（默认 `20`），保护券商/交易所撤单率与网关 `max_daily_actions` 限额 |
| **I5** | **默认单活跃子单** | 追价类策略同时至多存在 1 笔非终态子单；拆单类策略受 `max_concurrent_children`（默认 1）约束 |
| **I6** | **先落盘后下单** | `exec.jsonl` 与 `intents.jsonl` 完成 `fsync` 后才调用 `BrokerAdapter.place` |
| **I7** | **代次强绑定** | 每次 `place/cancel` 携带 `current_generation_var`；遇 `NotLive` 立即转 `SUSPENDED` |
| **I8** | **共享分账预检与硬仲裁** | `execute()` 入口用 `AssetView.free_cash_e4` / `PositionView.free_sellable_qty` 做母单软预检；每笔子单最终仍由网关 `order_reserve` 做原子硬校验 |
| **I9** | **分板块申报数量、步长与卖方专用零股规则** | 按 `InstrumentClass` 强制校验买入最小数量与步长（见下表）；**零股仅允许卖出，买方严禁申报零股**。买单部分成交后若剩余量 `< min_buy_qty`（例如科创板买 300 成 150 剩 150 < 200），不再发子单并收敛为 `EXPIRED(reason="below_min_buy_qty")`；若剩余量 `≥ min_buy_qty`，向下按 `min_buy_qty + k × buy_step` 对齐（科创板 `buy_step=1`，剩 250 精确补 250）。卖单若产生零股，必须一次性报出全部剩余零股，不得拆散或丢弃 |

#### 分板块最小数量、步长与最小变动价位对照表（对齐 `qmt_gateway.domain.symbols`）

| 标的类别 (`InstrumentClass`) | 买入最小数量 (`min_buy_qty`) | 买入步长 (`buy_step`) | 默认最小价位 (`price_tick_e4`) | 零股规则 |
|---|---|---|---|---|
| `MAIN`（主板股票） | 100 股 | 100 股 | `100`（¥0.01） | **仅允许卖出零股**（不足 100 股须一次性全部报卖） |
| `GEM`（创业板股票） | 100 股 | 100 股 | `100`（¥0.01） | **仅允许卖出零股**（不足 100 股须一次性全部报卖） |
| `ETF`（交易型基金） | 100 份 | 100 份 | `10`（¥0.001） | **仅允许卖出零股**（不足 100 份须一次性全部报卖） |
| `STAR`（科创板股票） | 200 股 | **1 股**（≥200 后按 1 股递增） | `100`（¥0.01） | **仅允许卖出零股**（不足 200 股须一次性全部报卖） |
| `CB`（可转债） | 10 张 | 10 张 | `10`（¥0.001） | **仅允许卖出零股**（不足 10 张须一次性全部报卖） |

### 4.2 A 股交易时段、有效预算与异常微结构防护

1. **陈旧 L1 行情保护**：`QuoteView.ts_us` 若距 `now_us()` 超过 `max_quote_age_ms`（默认 5000ms）或买一/卖一为空，引擎不以 0 价下单，而是按策略 `no_quote: "wait" | "fail"` 等待新行情或终止。
2. **统一有效连续竞价时间预算（含 `MIDDAY_BREAK` 停表）**：母单超时统一采用**有效连续竞价时间预算模型**（`ttl_budget_ms = ttl_s * 1000`，不使用在提交瞬间锁死的绝对墙钟时间戳）。引擎仅在 `market_phase() == "CONTINUOUS"` 时段递增 `active_elapsed_ms` 并随 `PCKPT` 持久化；11:30–13:00 午休（`MIDDAY_BREAK`）期间自动暂停追价定时器与预算扣减。一旦 `ttl_budget_ms is not None` 且 `active_elapsed_ms >= ttl_budget_ms`，引擎触发撤单收敛至 `EXPIRED(reason="ttl_exhausted")`。
3. **禁撤窗口延迟（`NO_CANCEL`）与 `14:57–15:00` 收盘收敛规则**：
   - 早盘禁撤窗（`09:20–09:25`）与集合竞价阶段：引擎冻结撤改单动作，等待进入 `CONTINUOUS` 后再执行，绝不因撤单延迟而叠加新子单；
   - **尾盘收盘集合竞价（`14:57–15:00`）**：此阶段已无后续连续竞价且交易所禁止撤单。若母单此时仍有在途子单，引擎**不再发起撤改单**，允许子单静候收盘撮合；至 `15:00` 收盘（`market_phase() == "CLOSED"`）且全部子单进入终态（成交或券商日终撤销/过期）后，未完全成交的母单自动收敛为 `EXPIRED(reason="market_close")`（若收盘撮合全成则转 `DONE`）。若 `14:57` 进入禁撤窗时母单无在途子单，则直接收敛为 `EXPIRED(reason="market_close_no_cancel")`，不在禁撤窗补发新单。
4. **`OrderOutcomeUnknown`（`E_TIMEOUT`）处理**：`place_child` 捕获 `OrderOutcomeUnknown` 后，将该子单按全量计入在途并立即把母单置为 `SUSPENDED(reason="unknown_outcome")`，每 2s 通过 `query_orders(client_order_ids=[cid])` 轮询直至可判定，**严禁自动重发**。
5. **外部撤单与风控对抗防护**：若子单出现非引擎发起的撤单或风控拒单（Kill Switch、断线撤单、清撤任务、`RiskPausedError`、`E_TAKEOVER_PENDING`），母单立即转入 `SUSPENDED`，**绝不自动追单对抗网关安全保护**；恢复需人工/策略显式 `resume` 或新母单。普通业务拒单（如价格越界）连续达到 `2` 次则转 `FAILED`。

---

## 5. 持久化、重启与接管对账

### 5.1 本地持久化（零 Gateway DB 改动）

策略状态目录 `<state_root>/<sid>/` 新增 `exec.jsonl`（与 `intents.jsonl` 共享原子写入 `O_APPEND + fsync` 与启动对账后压缩机制）：

- **确定性子单 CID**：`cid = f"ex:{parent_id}:{seq:03d}"`（远小于 128 字节限制），既可在网关回报与日志中直接反查母单，也自动写入现有 `intents.jsonl`（`IntentRecord` 新增向后兼容的可选字段 `parent_id: str | None = None`）。
- **母单日志记录**：
  - `PARENT_NEW`：`execute()` 返回前落盘（同 `parent_id` 重复调用直接幂等返回原 `ParentRef`）；包含 `req`、`policy`、`params`、`ref_price_e4`、`ttl_budget_ms`、`trading_day`、`on_restart`。
  - `CHILD`：`{parent_id, cid, seq}`，与 `intents.jsonl` 前置同序落盘。
  - `PSTATE` / `PCKPT`：母单状态变更、`filled_by_cid` 快照、`active_elapsed_ms` 预算进度及插件 `pc.state`（每回调至多一次）。

### 5.2 断线、重启与接管对账流程

1. **断线兜底**：策略进程若在追单途中崩溃或断网，网关现有 `cancel_on_disconnect=True` + `TakeoverRegistry` 在 `t0 + disconnect_grace_ms` 自动入队 `DISCONNECT` 撤单任务，确保不会遗留无人看管的挂单。
2. **启动对账顺序与未决子单判定**：
   - 第一步：`LiveClientBridge` 按既有 §4.2 完成 `query_open_orders_paginated` + `intents.jsonl` 核对 + `confirm_takeover`（注意：`live.py:1103-1119` 中 `ReconcileOutcome.unresolved_cids` 仅在接管被拒 `accepted=False` 时填充，宿主循环直至接管通过才进入 `on_start`，因此**不得**依赖 `reconcile.unresolved_cids`）。接管通过前，网关已通过 `intent_checks` 拦截未核销的 `SENT` 意图直至其被标记为 `NOT_SENT`（确认未发）或 `ACCOUNTED`（已入账），随后 `LiveClientBridge` 压缩 `intents.jsonl` 并交出 `StartSnapshot`。
   - 第二步：**在调用 `strategy.on_start(ctx, snapshot)` 之前**，宿主执行 `ExecEngine.reconcile_on_start(snapshot, intent_log)`：
     - 从 `exec.jsonl` 重建非终态母单，结合 `snapshot.orders` 与按子单 `cid` 补查的 `query_orders(client_order_ids=...)` 绑定全部 `ex:<parent_id>:*` 子单并刷新 `filled_by_cid`；
     - **未决子单状态推导**：检查压缩后的 `intents.jsonl` 中是否仍残留状态为 `SENT` 且未出现在网关 `orders` 中的 `ex:<parent_id>:*` 记录，并对照网关 `intent_checks` 核销结果：已被核销为 `NOT_SENT` 的子单确认未达券商、不计在途；已命中 `orders` 或核销为 `ACCOUNTED` 的按真实 `filled_qty` 入账；若仍存在未查明且未核销的 `SENT` 记录，立即将该母单冻结为 `SUSPENDED(reason="unresolved_intent")` 并轮询 `query_orders(client_order_ids=[cid])` 直至可判定，绝不重复下单；
     - 按 `execution.on_restart` 收敛：
       - **`"cancel"`（默认，推荐）**：撤销任何存活在途子单并收敛至 `CANCELLED(reason="restart")`（若跨交易日或有效预算已耗尽则转 `EXPIRED`），绝不自动追逐过期信号；信号策略可在 `on_start` 中根据 `ctx.parents(active_only=False)` 自行决定是否发新母单。
       - **`"resume"`（显式开启）**：发布校验强制要求 `on_start_orders == "adopt"`，且仅对**当日有效、未达收盘、`ttl_budget_ms is None or active_elapsed_ms < ttl_budget_ms` 且无未决 `SENT` 子单**的母单触发 `SUSPENDED → on_resume(pc)`。
3. **进程内重连（`on_resync`）**：先暂停所有执行定时器，通过 `broker.open_orders()` 与 `intents.jsonl` 残留 `SENT` 记录重新核对子单真实状态并刷新 `filled_by_cid`，再按 `on_restart` 规则恢复或挂起。

---

## 6. 配置、发现与 Web UI 集成

### 6.1 插件发现与 `qgw-strategy describe`

- **内置执行策略**（`qgw_strategy.exec.builtin`）：
  - `builtin:limit`（保护价直挂）：`price: "limit" | "bid1" | "ask1" | "last"`、`timeout_s?`。
  - `builtin:passive_then_chase`（先挂后追）：`wait_s=10`、`max_chases=2`、`chase_to="opposite_best" | "opposite_best_plus_ticks"`、`extra_ticks=0`、`min_reprice_interval_s=3`、`max_slippage_bp=50`、`chase_to_limit=False`、`no_quote="wait" | "fail"`（买单余量不足 `min_buy_qty` 按 I9 收敛为 `EXPIRED(reason="below_min_buy_qty")`，卖单零股按 I9 一次清仓）。
  - `builtin:split_twap`（均匀拆单 / TWAP）：`slices=5`、`interval_s=60`、`slice_policy="passive_then_chase" | "limit"`、`end_by_hhmm?`、`max_participation_bp?`。
- **用户自定义目录**：仓库根目录新增 `exec_policies/`（规范与 `strategies/` 同构：`exec_policies.<mod>:<Class>`，导入前同样先注入 Step 0 脱敏器）。
- **`qgw-strategy describe` 增量输出**（向后兼容新增顶层 `exec_policies` 键）：
  ```json
  {
    "strategies": { "...": { "..." } },
    "exec_policies": {
      "builtin:passive_then_chase": {
        "entry": "builtin:passive_then_chase",
        "name": "先挂后追（防滑点）",
        "doc": "先按己方一档挂单，超时未成交撤单并追对手价",
        "params_schema": { "$ref": "#/$defs/PassiveThenChaseParams", "$defs": { "..." } },
        "secret_ref_fields": []
      }
    }
  }
  ```

### 6.2 策略配置结构（不污染 `Strategy.Params`）

为避免在 `Strategy.Params` 内塞入多分支 `anyOf` 联合类型导致前端 `ParamsForm` 退化为纯 JSON 文本框，执行策略配置作为可选顶层字段 `execution` 存放在 `StrategyRevConfig`（即现有数据库 `strategy_config_revs.config_json` 内，**无需改表**）：

```json
{
  "execution": {
    "default_profile": "smart",
    "profiles": {
      "smart": {
        "policy": "builtin:passive_then_chase",
        "params": { "wait_s": 10, "max_chases": 2, "max_slippage_bp": 50 }
      },
      "urgent": {
        "policy": "builtin:limit",
        "params": { "price": "ask1" }
      }
    },
    "on_restart": "cancel",
    "max_active_parents": 20,
    "max_child_orders_per_parent": 20
  }
}
```

- `execution` 缺省时表示未启用执行引擎，老策略零影响。
- 校验链：Web 前端实时 Schema 校验 → 后端 `qgw-strategy check` 导入并校验全部 profile 的 `policy` 与 `params`（`msgspec.convert(..., strict=True)`）。切换或新增 `policy` 视为敏感变更（沿用 `confirm_sid` 二次确认），仅调参数无需二次确认。

### 6.3 Web UI 设计（复用现有 `<ParamsForm>`，全中文）

1. **策略配置弹窗新增「下单执行方式」分区**：
   - 支持设置「默认执行方式」与增删具名执行方案（`profiles`）；
   - 每个方案提供「执行策略」下拉框（展示 `exec_policies` 的中文 `name`），选中后**直接复用现有 `<ParamsForm>` 组件**渲染对应中文参数表单（支持表单 / JSON 源码双向切换、可空「不设置」、严格整数校验与未知字段清理）；
   - 提供「重启后在途母单处理」（默认「撤销在途母单（推荐）」/「继续执行」）、最多同时活动母单、单母单最大子单数。
2. **策略详情页新增「母单执行」只读表**：
   - 展示母单号、标的、方向、目标/已成/在途股数、执行策略、中文状态（执行中/已完成/已撤销/已过期/已挂起/失败）及子单明细展开；
   - 数据源复用宿主既有 JSONL 日志事件 `ev:"parent"`（v1 无需新增北向 RPC）。

### 6.4 完整示例：先挂买一，10s 未成交改挂卖一

```python
from __future__ import annotations

from typing import Annotated, Literal
import msgspec
from qgw_strategy.api import OrderView, Params
from qgw_strategy.exec.api import ExecPolicy, PolicyContext


class PassiveThenChaseParams(Params):
    wait_s: Annotated[int, msgspec.Meta(title="挂单等待秒数", description="连续竞价下等待多久未成即撤单改价", ge=1, le=300)] = 10
    max_chases: Annotated[int, msgspec.Meta(title="最大追价次数", description="单笔母单允许撤单改价的次数上限", ge=0, le=10)] = 2
    extra_ticks: Annotated[int, msgspec.Meta(title="追价偏移（跳）", description="追对手价时额外让价的最小变动价位数", ge=0, le=5)] = 0
    max_slippage_bp: Annotated[int, msgspec.Meta(title="最大滑点保护（基点）", description="相对首笔参考价允许的最大滑点，50 表示 0.50%", ge=0, le=500)] = 50
    chase_to_limit: Annotated[bool, msgspec.Meta(title="涨跌停时挂板价", description="无对手盘一档时是否回退挂涨跌停价")] = False
    no_quote: Annotated[Literal["wait", "fail"], msgspec.Meta(title="无有效行情处理", description="行情缺失或陈旧时继续等待还是直接失败")] = "wait"


class PassiveThenChasePolicy(ExecPolicy):
    Params = PassiveThenChaseParams
    name = "先挂后追（防滑点）"

    async def on_start(self, pc: PolicyContext) -> None:
        pc.state.setdefault("chases", 0)
        await self._place_passive(pc)

    async def _place_passive(self, pc: PolicyContext) -> None:
        q = pc.quote()
        px = (q.bid1_e4 if pc.parent.side == "BUY" else q.ask1_e4) if q is not None else None
        if px is None or px <= 0:
            if pc.params.no_quote == "fail":
                pc.finish("FAILED", "no_valid_quote")
            else:
                pc.set_timer("retry_quote", 1.0)
            return
        if await pc.place_child(px) is not None:
            pc.set_timer("chase", pc.params.wait_s)

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        if name == "retry_quote":
            await self._place_passive(pc)
        elif name == "chase" and pc.parent.open_child_qty > 0:
            pc.state["want_chase"] = True
            await pc.cancel_all_children()  # 引擎保证等终态与 unproven_qty==0 后再由 on_child 补单

    async def on_child(self, pc: PolicyContext, child: OrderView) -> None:
        if pc.parent.filled_qty >= pc.parent.qty:
            pc.finish("DONE", "filled")
            return
        if not child.is_terminal or not pc.state.pop("want_chase", False) or pc.parent.open_child_qty > 0:
            return
        if pc.state["chases"] >= pc.params.max_chases:
            pc.finish("EXPIRED", "max_chases_reached")
            return
        pc.state["chases"] += 1
        q = pc.quote()
        inst = pc.instrument()
        opp = (q.ask1_e4 if pc.parent.side == "BUY" else q.bid1_e4) if q is not None else None
        if opp is None or opp <= 0:
            if pc.params.chase_to_limit:
                opp = inst.up_limit_e4 if pc.parent.side == "BUY" else inst.down_limit_e4
            else:
                pc.finish("EXPIRED", "limit_locked_no_opposite_quote")
                return
        delta = pc.params.extra_ticks * inst.price_tick_e4
        px = (opp + delta) if pc.parent.side == "BUY" else (opp - delta)
        if await pc.place_child(px) is not None:  # 引擎自动裁剪涨跌停/保护价/滑点上限/整手与卖零股
            pc.set_timer("chase", pc.params.wait_s)
```

---

## 7. 分阶段实施路线与非目标 / 已知风险

### 7.1 分阶段实施路线

| 阶段 | 交付内容 | 验证重点 |
|---|---|---|
| **Phase 1：SDK 执行内核与内置策略** | `qgw_strategy/exec/{api,engine,journal,builtin}.py`（母单 FSM、I1–I9 守卫、交易时段定时器堆、`exec.jsonl`、3 个内置策略） | `FakeBroker` + 可控时钟单测：撤单在途部分成交、卖零股清仓、涨跌停 `ask1=0`、午休停表、禁撤窗延迟、`OrderOutcomeUnknown`、外部撤单挂起 |
| **Phase 2：Host 集成、恢复对账与配置校验** | `host.py` 串行队列接入、`live.py` `IntentRecord.parent_id`、`config.py` `describe/check` 支持 `exec_policies/`、`StrategyRevConfig.execution` 校验 | 重启 `cancel` vs `resume`、代次换代、`intents.jsonl` 残留 `SENT` 与 `intent_checks` 核销对账、`qgw-strategy check` 严格校验 |
| **Phase 3：Web UI 与 Paper 增强** | `StrategyDialogs.tsx` 接入「下单执行方式」分区并复用 `<ParamsForm>`；策略详情「母单执行」只读表；`PaperBroker` 可选 `trade_through` 成交模型 | Vitest 表单/切换/纯中文校验 + `tsc --noEmit` + 模拟盘 `passive_then_chase` 端到端验证 |
| **Phase 4（可选 v2）** | 网关侧 `place_order(parent_id, parent_qty)` 二次硬防线（防止 SDK 被外部篡改时母单超量） | 网关 OMS 压测与回归 |

### 7.2 明确的非目标（v1 不做）

- 不在 `qmt_gateway` 进程内运行用户自定义 Python 执行策略；
- 不新增网关侧母单持久化数据库表或母单级北向控制 RPC；
- `PaperBroker` 不模拟交易所逐笔订单簿排队位置（仅提供明确披露的 `cross_only` / `trade_through` 模型）；
- 不支持同一母单跨多个逻辑账户或跨多只标的联动拆单（由上层信号策略拆为多个母单）。

### 7.3 已知风险与缓解

1. **混用直连下单与母单引擎**：策略对同一 `(account, symbol)` 同时调用 `ctx.broker.place` 与 `ctx.execute` 可能导致资金/持仓争抢或自成交；引擎输出告警日志并在开发者文档明确建议互斥使用。
2. **自定义插件 `on_resume` 幂等难度**：若用户自定义插件未正确编写 `on_resume` 可能导致重启后逻辑错乱；默认 `on_restart="cancel"`，并在 UI 对选择「继续执行」给出明确风险提示。
3. **模拟盘被动成交率高估**：若开启 `PaperBroker` 的 `trade_through` 模型，未模拟排队位置可能使被动挂单在纸面回测中表现偏乐观；文档与界面须显式标注「模拟盘不模拟排队位置」。
4. **母单频繁改单触及监管撤单率阈值**：通过硬上限 `max_chases`、`min_reprice_interval_s` 与网关既有 `max_daily_actions` 共同约束。
