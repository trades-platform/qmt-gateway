# 单账户多策略共享分账架构设计（R7.4-Δ）

> **版本**：R7.4-Δ（在 R7.2-Δ + R3 签核定稿之上，共享账户归属、分账参数与费率改为数据库存储；已按 T-140 审阅意见修订，待复签，对应统一实施批次 B1–B12）
> **基线**：`qmt-gateway@773ed34`
> **配套文档**：
> - 网关核心与北向基础设计：[doc/design.md](design.md)
> - 策略独立进程运行、托管与 Web 运维：[doc/strategy-runtime.md](strategy-runtime.md)

---

## 1. 架构选型与四条核心原则

为满足「同一物理资金账户支持多策略共享、支持同标的独立持仓与防自成交、零新增中间进程与零双库脑裂」的生产需求，采用 **Gateway 内单事务原子分账（Option 1）**：

1. **占用是订单的纯函数（零双写漂移）**：每个 owner 的冻结资金、冻结可卖量与当日买入额度，均由订单字段与不可变费率快照 `fee_ver` 的纯函数推导出，复用 `RiskContrib` 的 `after_commit_state` 增量模式（`core/risk.py:77-96`，`core/oms.py:2060-2092`）。不仅覆盖未终态订单，也通过 `orders.unproven_qty` 覆盖「已终态但结局未证实」的余量，重启重建与增量更新必然完全一致。
2. **已实现账与订单更新在同一 SQLite 事务内原子落盘**：所有订单变更均经唯一入口 `OMS._commit_order_change`（`core/oms.py:2078`）；同事务按「订单有效累计成交 − `alloc_order_posted` 已入账量」幂等记账，彻底消除外置执行层（双 DB）的脑裂、重放水线与恢复屏障复杂度。
3. **`UNASSIGNED` 仅推导不存储，欠账单列**：`claims = Σ max(0, owner 权益)`，`UNASSIGNED = physical − claims`，欠账 `deficit = Σ max(0, −owner 权益)` 单独列示，不与正权益互相掩盖。任何手工单、分红送转、费用差额自然落入 `UNASSIGNED`；守恒不变量为 `UNASSIGNED ≥ 0` 且无负账行。
4. **严格限域与语言中立（INV-13）**：MVP 仅支持 `STOCK` 账户、`LIMIT` 单、`BUY`/`SELL` 与保守 T+1（`CREDIT` 共享在配置期拒启）。全部新表仅用 `INTEGER`/`TEXT`，全部公式为确定性 int64 `_e4` 整数运算并配黄金向量，确保 Rust 零侵入替换。

```mermaid
flowchart TB
  CACHE["AccountCache 物理快照<br/>available / frozen / positions<br/>前置采样 req_start_us"]
  WEB["Web 分账操作面<br/>划拨 / 调整 / 公司行为<br/>核销 / 逐因解冻"]

  subgraph UOW["单 SQLite UnitOfWork（BEGIN IMMEDIATE）"]
    ORD["orders<br/>fee_ver / unproven_qty<br/>manual_qty / manual_amount_e4"]
    POST["alloc_order_posted<br/>每单累计已入账量"]
    OWN["alloc_owners + alloc_pos<br/>每策略现金与 T+1 持仓"]
    JRN["alloc_journal<br/>只追加流水（5 项启动自检）"]
    FRZ["alloc_freeze<br/>按账户 / 标的 / 原因冻结"]
    ORD --> POST
    POST --> OWN
    OWN --> JRN
  end

  RES["内存纯函数派生占用<br/>reserve / day_buy<br/>after_commit_state 零漂移"]
  UNASS["推导层（永不落库）<br/>claims = 正权益之和，deficit 单列<br/>UNASSIGNED = physical - claims"]

  ORD --> RES
  RES -->|"6b 下单前余额与可卖校验"| ORD
  OWN --> UNASS
  CACHE --> UNASS
  UNASS -.->|"缺口连续 N 次触发"| FRZ
  FRZ -.->|"6b 拦截超额维度"| ORD
  WEB -->|"充分条件满足后显式解除"| FRZ
  WEB -->|"alloc_requests 幂等<br/>+ ops-journal"| OWN
```

---

## 2. 配置、物理身份绑定与生命周期

> **YAML 注意**：配置中字符串 `"off"` 必须加引号（PyYAML 会将裸 `off` 解析为布尔 `False`，严格校验将报 `ConfigError` 拒启）。

```yaml
risk:
  session_guard: "off"                  # "off" | "enforce"；共享账户恒为 enforce
  self_trade:
    mode: "off"                         # "off" | "reject_crossable" | "reject_any"（用于非共享账户）
    control_groups: []                  # 空 = 本 Gateway 全部账户同属一组；非空时，未列出的账户各自独立成组
  accounts:
    acc_main:
      warn_daily_actions: 12000         # 缺省值；当日申报 + 撤单达到后告警
      max_daily_actions: 15000          # 缺省值；达上限拒新单。null 为不限，实盘策略会拒绝启动
      warn_cancel_ratio_pct: null       # 仅观测告警，阈值由运营与券商确认
calendar:
  order_windows: ["09:15-11:30", "13:00-15:00"]       # 左闭右开
  no_cancel_windows: ["09:20-09:25", "14:57-15:00"]   # 左闭右开
```

以上是账户级与市场级设置，保留在 YAML，修改后须重启 Gateway；其中的限额是**账户限额**。**共享账户、策略与每策略限额只存数据库**，在 Web 上维护（`doc/strategy-runtime.md` §9）：

| 内容 | 存储 | 默认值 | 版本号（CAS） |
|---|---|---|---|
| 是否共享 | `alloc_accounts.state` | 无记录或 `DISABLED` = 不共享 | `members_version` |
| 成员（owner） | `alloc_owners` | — | `members_version` |
| 自成交模式 `self_trade` | `alloc_config_revs` | `reject_crossable`（可选 `reject_any`，禁止 `off`；默认值只用于新启用的账户，已保存的设置不变；普通股与两融账户均在 Web「分账设置」中修改） | `config_rev` |
| `drift_confirm_runs`、`cash_drift_tolerance_e4` | `alloc_config_revs` | 2、500000（¥50） | `config_rev` |
| `snapshot_refresh_s`、`snapshot_max_age_s` | `alloc_config_revs` | 60、180 | `config_rev` |
| `workbench` | `alloc_config_revs` | `forbid`（MVP 唯一取值） | `config_rev` |
| 账户分档费率（`STOCK`/`FUND`/`BOND` 三档，各含佣金、最低佣金、印花税、过户费） | `account_fee_revs` + `alloc_fee_schedules`（按账户独立配置，未启用共享亦可预配） | STOCK: 250 ppm / ¥5 / 500 ppm(卖) / 10 ppm；FUND & BOND: 250 ppm / ¥5 / 0 / 0 | `account_fee_revs.rev` |
| 每策略限额 | `strategy_limits` | 不限；新建 `managed` 策略 `max_consecutive_rejects=10` | `strategy_limits.version` |

**参数与费率的生效**（保存后立即生效，不必重启）：
- **费率**：账户费率独立于共享分账启停，通过 `account_fee_revs` 按账户维护 `STOCK`/`FUND`/`BOND` 三档（每档指向 `alloc_fee_schedules` 不可变行；`alloc_config_revs.fee_ver` 仅保留当时的 `stock_fee_ver` 作审计，运行时不用于计费）。共享账户下单时按纯函数 `fee_class(symbol)`（`DIRECT_REPAY` 固定取 `stock_fee_ver`）解析档位并固化至 `orders.fee_ver`；未启用分账的账户，订单 `orders.fee_ver` 始终为 `NULL`。已有订单始终按自己的 `fee_ver` 计费，包括之后的部分成交、隔夜占用与人工核销；只有保存后的新订单使用新费率。历史费率不可修改或删除；订单引用的费率无法读取时进入 `SAFE_MODE`，**不得改用当前费率**。若 YAML 更换同一 `account_id` 的物理身份，旧 `account_fee_revs` 自动失效，绝不跨券商账户沿用。
- **自成交收紧**（如 `reject_crossable` → `reject_any`）：允许切换，不撤已有挂单；响应列出已冲突的反向挂单，在它们终态前，相应方向的新单由 6a 拒绝。`control_groups` 仍须改 YAML 并重启。
- **漂移与快照参数**：从下一次完整快照开始按新值重新累计连续次数；已写入的冻结**不会自动解除**，仍按 §7.1 人工逐因解冻。

**成员与配置的校验规则**

先区分两个概念：
- **版本声明**：策略 `effective_rev` 中写明的账户与 `can_trade`。它不因停止、退役而改变。
- **实际可交易集合 `T(账户)`**：真正能下单的策略，由 `ConfigGeneration` 推导，`OMS.place_order` 以它为准。策略属于 `T(X)` 须同时满足：
  1. 未归档，且版本声明中 `can_trade=true` 并包含 X；
  2. 在 X 上没有被挂起（`alloc_owners.trade_suspended = 0` 或没有 owner 行）；
  3. X 为 `ENABLING`、`ACTIVE` 或 `DISABLING` 时，还须是 X 的 `ACTIVE` owner。

因此 `RETIRED` owner 的旧版本声明仍含该账户是**合法状态**，它只是不在 `T(X)` 中，不影响 Gateway 启动、归档或停用分账。约束是单向的，在**发布交易授权时**检查：

> 发布 `can_trade=true` 且包含 `ACTIVE` 共享账户的版本时，策略必须是该账户的 `ACTIVE` owner，且没有被挂起。

- 反向不要求：owner 可以先加入，再发布授权该账户的配置，此前它只是不能交易。因此给共享账户新增成员分两步即可，不会互相等待：①加入 owner；②发布包含该账户的策略版本。保存草稿不受此约束，页面标明「尚不是该账户的 owner」。
- 加入 owner 要求策略未归档，且不为 `wb_*` 或 `UNASSIGNED`。发布对共享账户的**交易授权**时，另须 `cancel_on_disconnect=true`、`takeover_required=true`、`duplicate_session=reject`。
- `can_trade=false` 的版本（`paper`、`observe` 或只读 SDK）可以包含共享账户，不要求是 owner，也不适用上述要求。
- **策略独占模式已移除**：`exclusive_accounts` 不再存在。实盘策略（托管与 `external_host`）只能使用启用了共享分账的账户，只有一个策略时同样启用分账、作为唯一成员。
- `control_groups` 内账户须存在且不重复（YAML 校验）。
- `RETIRED` owner 与 `ARCHIVED` 策略**不参加**运行校验，但保留结算、历史查询与余额处置；退役后再归档策略不会使启动校验失败。

**物理身份永久绑定**
- 逻辑账户一旦启用过分账，其 `(agent_id, broker_account_id, account_type)` 永久绑定在 `alloc_accounts`；账户发现的审批、改类型、撤销与换绑都须比对，不一致即拒绝（换物理账户须新建 `account_id`）。
- 启动时 `ACTIVE`、`ENABLING`、`DISABLING` 账户若已从 YAML 与映射覆盖层中消失，或物理身份不一致，**拒绝启动 Gateway**。此判定优先于把单个策略标为 `INVALID`。

**启用、退役与停用**（都经 `doc/strategy-runtime.md` §9.4 的切换屏障）
- **启用共享**：请求给出成员与分账参数（`fee_ver` 已废弃为可选兼容项；若账户已有有效 `account_fee_revs` 则直接沿用，未配置且未传 `fee_ver` 则在同一 UoW 内写入三档默认值 `source=DEFAULT`，未配置且显式传 `fee_ver` 则三档同写 `source=LEGACY`；已配置且传入不同 `fee_ver` 返回 `409 fee_ver_deprecated`）→ 写入 `state=ENABLING`，该账户的新单（含 Workbench）返回 `E_ACCOUNT_NOT_READY{reason:"alloc_enable_pending"}` → 满足以下条件后在一个事务中转 `ACTIVE`，并断开相关会话使其重新接管：
  - 账户内没有任何非终态订单（含外部单），没有未决占用，且已取得完整快照；
  - 启用前 `T(X)` 中的策略都在成员名单中，否则列出 `unlisted_traders`；其中外部策略随时可能连接，其 `effective_rev` 还须已满足上述 owner 要求。
- **退役 owner（`RETIRED`）**：停策略 → 预览余额与阻塞原因并确认（`GET /api/v1/strategies/{sid}/exit-plan`）→ 同一事务把全部正余额回收到 `UNASSIGNED` 并退役。归档策略时，对它的每个 `ACTIVE` owner 做同样的回收与退役，全成或全回滚。只有请求带上预览时的 owner 版本才回收；不带时仍要求零余额。以下情况拒绝，不自动核销：策略在运行、等待自动重启、排队启动或仍有会话；有未完结或未证实的委托；资金为负；有融资负债；持仓数量为负或可卖大于总数；账户不是 `ACTIVE`。退役在同一事务中置 `state=RETIRED`、`trade_suspended=1` 并发布新一代，立即移出 `T(X)`；`effective_rev` 不变，也不要求先发布新版本。此后新单返回 `E_ACCOUNT_NOT_READY{reason:"owner_retired"}`，且不能再发布对该账户的交易授权：只有 X 一个账户的策略可直接归档，多账户策略须保存不含 X 的版本后才能再启动；退役后的迟到成交仍记归该 owner 并计入 Σ，不阻止启动但会阻止停用分账。
- **重新启用 owner**：须在 Web 显式操作，要求策略未归档。账户为 `ACTIVE` 时恢复为 `ACTIVE` owner 并置 `trade_suspended=0`；账户已 `DISABLED` 时只解除挂起，表示允许它以非共享方式交易。退役期间迟到入账的余额原样保留。
- **停用分账**：先置 `DISABLING`（新单返回 `alloc_disable_pending`），须全部 owner 已 `RETIRED`、全部账行为零（含退役 owner 残余）、零未决占用、零冻结，才转 `DISABLED`。请求以 `confirm_traders` 列出停用后仍可交易该账户的策略（默认空）。同一事务内先对名单中的原 owner 置 `trade_suspended=0`、其余保持挂起，再按**切换后**的状态（账户 `DISABLED`）计算 `T(X)`，与 `confirm_traders` 完全相等才提交，否则 `409` 并列出差异。原成员因此不会仅凭旧版本声明自动恢复交易权。停用后的迟到事实仍记归原 owner 并发告警，不阻止启动，由运维 ADJUST 冲销。
- **再次启用**已停用的账户要求全部账行为零；名单中的原 owner 恢复为 `ACTIVE` 并解除挂起，未列入的保持 `RETIRED` 与挂起。`ENABLING`、`DISABLING` 可取消，分别回到 `DISABLED` 与 `ACTIVE`。

---

## 3. SQLite Schema（`SCHEMA_VERSION = 1`，开发期原地维护）

系统当前统一使用 `SCHEMA_VERSION = 1`（`PRAGMA user_version = 1`）：部署前在 `storage/schema.sql` 原地演进完整建表语句（含策略配置表 `display_name`、共享分账表与两融 CREDIT 分账表），待首次生产部署后再按版本递增迁移。`schema.sql` 与 `storage/migrate.py` 严格拒绝任何 `user_version != 1` 的不匹配库，并保持 `recursive_triggers = ON` 与 `synchronous = FULL`。

### 3.1 `orders` 扩展与历史回填

```sql
ALTER TABLE orders ADD COLUMN unpriced_qty INTEGER NOT NULL DEFAULT 0;     -- 已收到逐笔、但缺价缺额的数量
ALTER TABLE orders ADD COLUMN unproven_qty INTEGER NOT NULL DEFAULT 0;     -- 终态但结局未证实的数量
ALTER TABLE orders ADD COLUMN unproven_reason TEXT;                        -- EXPIRED_UNSEEN | FILL_QTY_MISSING
ALTER TABLE orders ADD COLUMN manual_qty INTEGER NOT NULL DEFAULT 0;       -- 人工确认的累计成交量
ALTER TABLE orders ADD COLUMN manual_amount_e4 INTEGER NOT NULL DEFAULT 0; -- 人工确认的累计成交本金
ALTER TABLE orders ADD COLUMN fee_ver INTEGER REFERENCES alloc_fee_schedules(fee_ver);  -- 非空 = 分账订单（下单写入永不修改）
ALTER TABLE orders ADD COLUMN breaker_mark INTEGER NOT NULL DEFAULT 0;     -- 位1=已计废单；位2=已清零

UPDATE orders SET unpriced_qty = (
  SELECT COALESCE(SUM(t.qty), 0) FROM trades t
  WHERE t.order_uid = orders.order_uid AND t.link_state = 'LINKED' AND t.price_e4 = 0 AND t.amount_e4 = 0);

CREATE TRIGGER tr_orders_fee_ver_immutable BEFORE UPDATE OF fee_ver ON orders
  WHEN OLD.fee_ver IS NOT NEW.fee_ver
  BEGIN SELECT RAISE(ABORT, 'orders.fee_ver is immutable'); END;
```

### 3.2 分账与账户费率表（`alloc_*`、`account_fee_revs`）

```sql
CREATE TABLE alloc_fee_schedules (          -- 只追加，不可改删；params_json 为规范化 JSON
  fee_ver INTEGER PRIMARY KEY AUTOINCREMENT, params_json TEXT NOT NULL UNIQUE, name TEXT, created_us INTEGER NOT NULL);

CREATE TABLE account_fee_revs (             -- 只追加，不可改删；按账户维护 STOCK/FUND/BOND 三档费率，不外键 alloc_accounts
  account_id TEXT NOT NULL, rev INTEGER NOT NULL CHECK (rev >= 1),
  agent_id TEXT NOT NULL, broker_account_id TEXT NOT NULL, account_type TEXT NOT NULL CHECK (account_type IN ('STOCK','CREDIT')),
  stock_fee_ver INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  fund_fee_ver  INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  bond_fee_ver  INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  source TEXT NOT NULL CHECK (source IN ('OPERATOR','DEFAULT','LEGACY')),
  request_id TEXT NOT NULL, actor TEXT NOT NULL, note TEXT, created_us INTEGER NOT NULL,
  PRIMARY KEY (account_id, rev)) WITHOUT ROWID;

CREATE TABLE alloc_accounts (
  account_id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL, broker_account_id TEXT NOT NULL, account_type TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('ENABLING','ACTIVE','DISABLING','DISABLED')),
  config_rev INTEGER NOT NULL,              -- 生效的分账参数版本；CAS 键
  members_version INTEGER NOT NULL DEFAULT 1,  -- 成员增减、退役、启停共享时 +1；CAS 键
  account_day TEXT NOT NULL,
  last_post_us INTEGER NOT NULL DEFAULT 0,
  enabled_us INTEGER NOT NULL,
  FOREIGN KEY (account_id, config_rev) REFERENCES alloc_config_revs(account_id, rev)
    DEFERRABLE INITIALLY DEFERRED) WITHOUT ROWID;

CREATE TABLE alloc_config_revs (            -- 只追加，不可改删；fee_ver 保留当时的 stock_fee_ver 仅供审计
  account_id TEXT NOT NULL REFERENCES alloc_accounts(account_id) DEFERRABLE INITIALLY DEFERRED,
  rev INTEGER NOT NULL CHECK (rev >= 1),
  fee_ver INTEGER NOT NULL REFERENCES alloc_fee_schedules(fee_ver),
  config_json TEXT NOT NULL, request_id TEXT NOT NULL, actor TEXT NOT NULL, note TEXT, created_us INTEGER NOT NULL,
  PRIMARY KEY (account_id, rev)) WITHOUT ROWID;

CREATE TABLE alloc_owners (
  account_id TEXT NOT NULL REFERENCES alloc_accounts(account_id),
  owner TEXT NOT NULL REFERENCES strategy_configs(sid),
  state TEXT NOT NULL CHECK (state IN ('ACTIVE','RETIRED')),
  trade_suspended INTEGER NOT NULL DEFAULT 0 CHECK (trade_suspended IN (0,1)),  -- 退役时置 1；账户停用后仍有效
  cash_e4 INTEGER NOT NULL DEFAULT 0,
  version INTEGER NOT NULL DEFAULT 0,       -- 账行版本（owner_version），与 members_version 无关
  updated_us INTEGER NOT NULL,
  PRIMARY KEY (account_id, owner),
  CHECK (state = 'RETIRED' OR trade_suspended = 0)) WITHOUT ROWID;

CREATE TABLE alloc_pos (
  account_id TEXT NOT NULL, owner TEXT NOT NULL, symbol TEXT NOT NULL,
  total_qty INTEGER NOT NULL DEFAULT 0, sellable_qty INTEGER NOT NULL DEFAULT 0,
  cost_e4 INTEGER NOT NULL DEFAULT 0,
  pos_epoch INTEGER NOT NULL DEFAULT 0,     -- 任何写入使 total 由正变为 <=0 时 +1；行永不删除
  updated_us INTEGER NOT NULL,
  PRIMARY KEY (account_id, owner, symbol),
  FOREIGN KEY (account_id, owner) REFERENCES alloc_owners(account_id, owner)) WITHOUT ROWID;

CREATE TABLE alloc_order_posted (
  order_uid INTEGER PRIMARY KEY REFERENCES orders(order_uid),
  fill_qty INTEGER NOT NULL DEFAULT 0, principal_e4 INTEGER NOT NULL DEFAULT 0, fee_e4 INTEGER NOT NULL DEFAULT 0,
  pos_epoch INTEGER NOT NULL DEFAULT 0);

CREATE TABLE alloc_freeze (                 -- 每原因一行，生效方向取并集；symbol='*' 表示现金维度
  account_id TEXT NOT NULL REFERENCES alloc_accounts(account_id), symbol TEXT NOT NULL,
  reason TEXT NOT NULL CHECK (reason IN ('DRIFT','NEGATIVE','OVERFILL','SETTLE_CONFLICT','ROLLOVER_UNCONFIRMED','MANUAL')),
  side TEXT NOT NULL CHECK (side IN ('BUY','SELL','BOTH')),
  actor TEXT NOT NULL, ts_us INTEGER NOT NULL,
  PRIMARY KEY (account_id, symbol, reason)) WITHOUT ROWID;

CREATE TABLE alloc_requests (               -- 全部 Web 写操作共用的幂等头；result_json 不得含口令或 K
  request_id TEXT PRIMARY KEY, op TEXT NOT NULL, params_sha256 TEXT NOT NULL,
  result_json TEXT NOT NULL, actor TEXT NOT NULL, ts_us INTEGER NOT NULL) WITHOUT ROWID;

CREATE TABLE alloc_journal (                -- 只追加；同时记录账行差额与订单累计差额
  jid INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id TEXT NOT NULL, owner TEXT NOT NULL, trading_day TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('FILL','TRANSFER','ADJUST','CORP_ACTION','ROLLOVER')),
  symbol TEXT,
  qty_delta INTEGER NOT NULL DEFAULT 0, sellable_delta INTEGER NOT NULL DEFAULT 0,
  cash_delta_e4 INTEGER NOT NULL DEFAULT 0, cost_delta_e4 INTEGER NOT NULL DEFAULT 0,
  fill_qty_delta INTEGER NOT NULL DEFAULT 0, principal_delta_e4 INTEGER NOT NULL DEFAULT 0,
  fee_delta_e4 INTEGER NOT NULL DEFAULT 0,
  order_uid INTEGER REFERENCES orders(order_uid),
  request_id TEXT, actor TEXT NOT NULL, note TEXT, ts_us INTEGER NOT NULL,
  FOREIGN KEY (account_id, owner) REFERENCES alloc_owners(account_id, owner),
  CHECK ((kind = 'FILL') = (order_uid IS NOT NULL)),
  CHECK (kind = 'FILL' OR (fill_qty_delta = 0 AND principal_delta_e4 = 0 AND fee_delta_e4 = 0)));
CREATE INDEX ix_alloc_journal ON alloc_journal(account_id, owner, jid);
CREATE INDEX ix_alloc_journal_order ON alloc_journal(order_uid) WHERE order_uid IS NOT NULL;
CREATE INDEX ix_alloc_journal_req ON alloc_journal(request_id) WHERE request_id IS NOT NULL;

CREATE TRIGGER tr_fee_no_update BEFORE UPDATE ON alloc_fee_schedules
  BEGIN SELECT RAISE(ABORT, 'alloc_fee_schedules is append-only'); END;
CREATE TRIGGER tr_fee_no_delete BEFORE DELETE ON alloc_fee_schedules
  BEGIN SELECT RAISE(ABORT, 'alloc_fee_schedules is append-only'); END;
CREATE TRIGGER tr_alloc_revs_no_update BEFORE UPDATE ON alloc_config_revs
  BEGIN SELECT RAISE(ABORT, 'alloc_config_revs is append-only'); END;
CREATE TRIGGER tr_alloc_revs_no_delete BEFORE DELETE ON alloc_config_revs
  BEGIN SELECT RAISE(ABORT, 'alloc_config_revs is append-only'); END;
```

### 3.3 配套 10 张策略配置/运行时/风控/恢复表与 `meta` 键

```sql
CREATE TABLE strategy_configs (             -- 策略主表；sid 不可改名，归档后不可复用
  sid TEXT PRIMARY KEY,
  sid_norm TEXT NOT NULL UNIQUE,            -- 小写并去尾部 '.'，保证 Windows 目录名唯一
  state TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (state IN ('ACTIVE','ARCHIVED')),
  current_rev INTEGER NOT NULL,             -- 最新保存的版本；CAS 键
  effective_rev INTEGER,                    -- 已发布、Gateway 正在执行的版本；从未发布为 NULL
  restorable_rev INTEGER,                   -- 最后一次成功就绪的版本；恢复只用它
  auto_restore INTEGER NOT NULL DEFAULT 0 CHECK (auto_restore IN (0,1)),
  auto_restore_version INTEGER NOT NULL DEFAULT 1,  -- CAS 键
  created_us INTEGER NOT NULL, updated_us INTEGER NOT NULL,
  FOREIGN KEY (sid, current_rev) REFERENCES strategy_config_revs(sid, rev) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY (sid, effective_rev) REFERENCES strategy_config_revs(sid, rev) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY (sid, restorable_rev) REFERENCES strategy_config_revs(sid, rev) DEFERRABLE INITIALLY DEFERRED
  ) WITHOUT ROWID;

CREATE TABLE strategy_config_revs (         -- 只追加，不可改删
  sid TEXT NOT NULL REFERENCES strategy_configs(sid) DEFERRABLE INITIALLY DEFERRED,
  rev INTEGER NOT NULL CHECK (rev >= 1),
  kind TEXT NOT NULL CHECK (kind IN ('managed','external_host','unmanaged_sdk')),
  config_json TEXT NOT NULL,                -- 规范化 JSON，含 schema 版本号；不得含秘钥值
  request_id TEXT NOT NULL, actor TEXT NOT NULL, note TEXT, created_us INTEGER NOT NULL,
  PRIMARY KEY (sid, rev)) WITHOUT ROWID;

CREATE TABLE strategy_limits (              -- 立即生效；NULL = 不限；创建策略时同事务建行
  sid TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  max_daily_buy_notional_e4 INTEGER, max_open_orders INTEGER, max_consecutive_rejects INTEGER,
  version INTEGER NOT NULL DEFAULT 1,       -- CAS 键
  actor TEXT NOT NULL, updated_us INTEGER NOT NULL) WITHOUT ROWID;

CREATE TABLE strategy_credentials (         -- 仅 external_host 与 unmanaged_sdk；吊销后保留行以延续版本号
  sid TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  state TEXT NOT NULL CHECK (state IN ('ACTIVE','REVOKED')),
  key_hex TEXT,                             -- 派生密钥 K 的十六进制编码（未加密），不存口令原文
  version INTEGER NOT NULL DEFAULT 1,       -- 每次签发、更换或吊销 +1；CAS 键
  actor TEXT NOT NULL, updated_us INTEGER NOT NULL,
  CHECK ((state = 'ACTIVE') = (key_hex IS NOT NULL))) WITHOUT ROWID;

CREATE TABLE strategy_desired (             -- 创建策略时同事务建行；外部策略只使用 action 与 target_rev
  sid TEXT PRIMARY KEY REFERENCES strategy_configs(sid),
  desired TEXT NOT NULL CHECK (desired IN ('running','stopped')),
  action TEXT NOT NULL DEFAULT 'none' CHECK (action IN ('none','start','stop','restart','restart_wait','switch_wait','apply')),
  action_rev INTEGER NOT NULL DEFAULT 0,    -- CAS 键
  target_rev INTEGER,                       -- 本次动作固化的配置版本
  run_id TEXT, reason TEXT, actor TEXT NOT NULL, updated_us INTEGER NOT NULL,
  CHECK (action NOT IN ('start','restart','restart_wait','switch_wait','apply') OR target_rev IS NOT NULL),
  FOREIGN KEY (sid, target_rev) REFERENCES strategy_config_revs(sid, rev)) WITHOUT ROWID;

CREATE TABLE cancel_jobs (
  job_id INTEGER PRIMARY KEY AUTOINCREMENT,
  kind TEXT NOT NULL CHECK (kind IN ('STOP','PAUSE','TAKEOVER','DISCONNECT')),
  scope TEXT NOT NULL CHECK (scope IN ('GLOBAL','ACCOUNT','STRATEGY')),
  scope_id TEXT NOT NULL,
  max_order_uid INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('OPEN','WAITING_BROKER','DONE')),
  actor TEXT NOT NULL, reason TEXT, created_us INTEGER NOT NULL, updated_us INTEGER NOT NULL);
CREATE UNIQUE INDEX ux_cancel_jobs_live ON cancel_jobs(kind, scope, scope_id) WHERE state <> 'DONE';

CREATE TABLE account_daily_actions (
  account_id TEXT NOT NULL, trading_day TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('PLACE','CANCEL')),
  n INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, trading_day, kind)) WITHOUT ROWID;

CREATE TABLE strategy_breaker (             -- 含 wb_* 委托方，因此不引用 strategy_configs
  strategy_id TEXT PRIMARY KEY, trading_day TEXT NOT NULL,
  consecutive INTEGER NOT NULL DEFAULT 0, updated_us INTEGER NOT NULL) WITHOUT ROWID;

CREATE TABLE intent_checks (
  strategy_id TEXT NOT NULL REFERENCES strategy_configs(sid), client_order_id TEXT NOT NULL,
  seq_epoch TEXT NOT NULL, account_id TEXT NOT NULL, symbol TEXT NOT NULL,
  side TEXT NOT NULL CHECK (side IN ('BUY','SELL')), qty INTEGER NOT NULL, price_e4 INTEGER NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('OPEN','NOT_SENT','ACCOUNTED')),
  actor TEXT, note TEXT, created_us INTEGER NOT NULL, resolved_us INTEGER,
  PRIMARY KEY (strategy_id, client_order_id)) WITHOUT ROWID;

CREATE TABLE restore_items (                -- 恢复核对进度；每次恢复一个 batch_id
  batch_id TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('OP','PARTICIPANT','CREDENTIAL')),
  item_key TEXT NOT NULL,                   -- OP = request_id；其余 = sid
  ord INTEGER NOT NULL,                     -- OP 按操作日志顺序，决定重做先后
  state TEXT NOT NULL CHECK (state IN ('OPEN','REDONE','DISCARDED','CONFIRMED','NA','DEFERRED')),
  detail_json TEXT NOT NULL, actor TEXT, note TEXT, updated_us INTEGER NOT NULL,
  PRIMARY KEY (batch_id, kind, item_key)) WITHOUT ROWID;

CREATE TRIGGER tr_strategy_revs_no_update BEFORE UPDATE ON strategy_config_revs
  BEGIN SELECT RAISE(ABORT, 'strategy_config_revs is append-only'); END;
CREATE TRIGGER tr_strategy_revs_no_delete BEFORE DELETE ON strategy_config_revs
  BEGIN SELECT RAISE(ABORT, 'strategy_config_revs is append-only'); END;
```

- `meta` 新增键：`restore_pending`（值为备份标识，兼作恢复批次号）、`restore_prev_global`、`restore_target_global`（解锁后的目标 GLOBAL 状态，内含所属 `batch_id`）、`spm_clean_stop_us`、`yaml_strategies_digest`（YAML 策略段的一次性导入标记）。
- **引用完整性**：版本指针使用延迟复合外键，新建策略时主表与首个版本可在同一事务以任意顺序写入。外键只是最后防线，在 `COMMIT` 时才失败会进入 `SAFE_MODE`，因此门面必须在提交前校验。`strategy_breaker`、`orders`、`trades` 含 `wb_*` 或历史委托方，不引用 `strategy_configs`。
- **只追加表**：`alloc_fee_schedules`、`alloc_config_revs`、`strategy_config_revs` 由触发器禁止更新与删除。SQLite 默认 `recursive_triggers=0`，此时 `INSERT OR REPLACE` 隐含的删除**不触发** `DELETE` 触发器，历史行会被静默替换。因此全部可写连接必须设置并读回验证 `PRAGMA recursive_triggers = ON`（现有 `storage/db.py:158-170` 未设置），不为 1 则拒绝启动；`executescript` 之后与 `foreign_keys` 一样重新设置。仓储层对这三张表只使用普通 `INSERT`，不使用 `REPLACE` 或 `ON CONFLICT DO UPDATE`。
- **启动配置检查**：每个策略都有限额行与 `strategy_desired` 行；全部指针可解析；版本 JSON 可按其 `schema` 解码；`ACTIVE` owner 的策略未归档；`orders.fee_ver` 均有对应费率。仅单个策略的版本 JSON 无法解码时标为 `INVALID`；其他不成立时进入 `SAFE_MODE("config_graph_mismatch")`。
- **不修改** `risk_switches`、`account_events`、`cancel_requests` 的现有 CHECK；账行不设 `>= 0` CHECK，防止柜台异常事实触发 SQLite 报错回滚或进入 `SAFE_MODE`（改为落盘后立即冻结对应维度）。
- **分账订单判定**：仅由 `orders.fee_ver IS NOT NULL` 决定（与当前配置解耦），下单通过检查时与 `alloc_order_posted` 零值行同事务写入。

---

## 4. 订单纯函数、未决占用与柜台缺价/迟到处理

### 4.1 确定性整数公式（进入 B3 黄金向量）

```mermaid
flowchart TB
  OU["order_update 状态回报<br/>status_filled_qty<br/>status_filled_amount"]
  TR["逐笔成交 / ORPHAN 认领<br/>trade_qty_sum / trade_amount_sum<br/>unpriced_qty"]
  EOD["EOD 过期 / 缺量终态<br/>unproven_qty<br/>（原始查询结果判定）"]
  MAN["Web 人工核销 settle_order<br/>manual_qty / manual_amount_e4"]

  PURE["订单纯函数层：eff_qty / eff_amount / open_qty<br/>gap = unpriced_qty + max(0, status_qty - trade_qty)<br/>缺金额时：买按 ref_price 暂扣，卖不预支"]

  MEM["内存纯增量累加器<br/>reserve / day_buy<br/>rem 钳位为非负"]
  COMMIT["单事务入账 _commit_order_change<br/>dq / da / df 差额入 alloc_owners 与 alloc_pos<br/>清仓递增 pos_epoch，写 FILL 流水"]
  ANOM["异常保护（不回滚柜台事实）<br/>OVERFILL 冻 BOTH / NEGATIVE 冻 SELL<br/>SETTLE_CONFLICT 冻 BOTH"]

  OU --> PURE
  TR --> PURE
  EOD --> PURE
  MAN --> PURE
  PURE --> MEM
  PURE --> COMMIT
  COMMIT -.->|"命中超成交、负仓或核销冲突"| ANOM
```

```text
filled        = max(trade_qty_sum, status_filled_qty)
gap           = unpriced_qty + max(0, status_filled_qty - trade_qty_sum)   # 已成交但金额未知
broker_amount = trade_amount_sum                                           若 gap == 0
              = status_filled_amount                                       若 status_filled_qty >= trade_qty_sum
                                                                              且 status_filled_amount > trade_amount_sum
              = trade_amount_sum + (gap * ref_price 若 BUY，否则 0)         其他情况：买保守暂扣，卖不预支

eff_qty(o)    = max(filled, manual_qty)
eff_amount(o) = broker_amount                      若 filled >= manual_qty 且 gap == 0
              = max(manual_amount, broker_amount)  其他情况                # 数量追平但仍缺价时，不覆盖人工本金
rem(o)        = max(0, qty - eff_qty(o))
open_qty(o)   = rem(o) 若未终态，否则 min(unproven_qty, rem(o))            # 余量绝不双重占用

fee(side, amt, ver) = 0 若 amt == 0；否则 max(min_e4, ceil(amt*comm_ppm/1e6)) + ceil(amt*xfer_ppm/1e6) + (SELL: ceil(amt*stamp_ppm/1e6))
reserve(o)    = SELL: open_qty(o) 股
              = BUY : 0 若 open_qty == 0；否则 ref_price*open_qty + max(0, fee(BUY, ref_price*qty, ver) - fee(BUY, eff_amount(o), ver))
day_buy(o)    = ref_price*open_qty(o) + eff_amount(o)                      # 规则 7 账户与每策略共用（全部账户生效）
```

> 以上纯函数彻底封堵了 `domain/models.py:434-441` 中 `status_filled_qty > trade_qty_sum` 且 `status_filled_amount_e4 == 0` 导致 `filled_amount_e4` 归零/倒退引发的买单双花，也封堵了 `OVERFILL` 负占用与 `fee(0)=¥5` 重复收费。所有 `after_commit_state` 累加器必须为全函数（无除法、空值有缺省）。

### 4.2 未决占用（`unproven_qty`）与隔夜保留

| 终态来源 | `unproven_qty` | `unproven_reason` |
|---|---|---|
| 柜台 `FILLED`，但 `filled < qty` | `rem` | `FILL_QTY_MISSING` |
| 柜台 `CANCELLED` / `REJECTED`，回报**带**成交量（含 0） | `0` | `NULL` |
| 柜台 `CANCELLED` / `REJECTED`，回报**不带**成交量 | `rem` | `FILL_QTY_MISSING` |
| EOD / 次日过期，且**本次全量原始查询结果**返回该单并带成交量 | `0` | `NULL` |
| EOD / 次日过期，其他情况（未返回、UNKNOWN、成交量为空） | `rem` | `EXPIRED_UNSEEN` |
| Agent 分发日志证明未执行，或人工 `resolve_order` 拒单 | `0` | `NULL` |
| 迟到事实复活为未终态 | `0`（改由 `rem` 占用） | `NULL` |

- **终态后新证据只减不增**：须将 `unpriced_qty`、`unproven_qty`、`unproven_reason` 加入 `Order.visible_diff`，确保「撤成缺量 → 同终态补报明确 0」被持久化释放，后续缺量回报不再重冻。
- **隔夜保留（三处一致）**：`load_active_and_day_orders`（`storage/repos.py:775-781`）与 `OMS.clear_day_caches`（`core/oms.py:386-399`）的保留条件均增加 `OR (unproven_qty > 0 AND fee_ver IS NOT NULL)`，使昨日过期但未证实的分账单在重启、日切与异常重建后继续占用。未启用分账的账户，其前日未决单不加载。
- **人工核销 `settle_order`（Web 必填依据）**：输入累计成交量与本金写入 `manual_qty`/`manual_amount_e4` 并置 `unproven_qty=0`，经 `_commit_order_change` 入账；数量与金额分别交接给柜台（金额交接须 `gap == 0`），绝不倒冲；柜台完整终态总量小于人工值时写 `SETTLE_CONFLICT(BOTH)`。
- **迟到与缺价事实（对全部账户生效）**：内存索引未命中时按 `ux_orders_broker`/`ux_orders_tag` 回查 DB；`apply_trade` 内部统一累加 `unpriced_qty`（直接回报与 ORPHAN 认领共用）；未定价键不写入 `seen_trades`（避免对账层提前丢弃补价）；同键补价使用条件更新 `UPDATE trades ... WHERE 同键 AND price_e4 = 0 AND amount_e4 = 0`，仅命中 1 行时增加金额并扣减 `unpriced_qty`，跨重启重放绝不重复加钱。

---

## 5. 单事务入账（`_commit_order_change`）与 `pos_epoch`

在 `OMS._commit_order_change` 执行 `repo.update_order` 之后、**同一 `UnitOfWork` 内**：

```text
if order.fee_ver is not None:
    q, a = eff_qty(new), eff_amount(new);  f = fee(side, a, fee_ver)
    dq, da, df = q - posted.fill_qty, a - posted.principal_e4, f - posted.fee_e4
    if dq or da or df:
        BUY : pos.total_qty += dq;  owner.cash_e4 -= da + df
              if 成交日 < alloc_accounts.account_day: pos.sellable_qty += dq
        SELL: tb = pos.total_qty; pos.total_qty -= dq; pos.sellable_qty -= dq; owner.cash_e4 += da - df
        成本结转：
          dq != 0        -> BUY: cost += da + df; SELL: cost -= cost_out(cost, dq, tb); posted.pos_epoch = pos.pos_epoch
          dq == 0 且 BUY -> 若 posted.pos_epoch == pos.pos_epoch 则 cost += da + df，否则计入已实现盈亏不动新仓成本
        清仓检测：若原 total > 0 且新 total <= 0 -> pos.cost_e4 = 0; pos.pos_epoch += 1
        写 alloc_journal(kind='FILL', ...)；更新 alloc_order_posted；owner.version += 1；account.last_post_us = now
    eff_qty > qty                       -> alloc_freeze(acct, sym, 'OVERFILL', 'BOTH')
    total_qty < 0 或 sellable_qty < 0   -> alloc_freeze(acct, sym, 'NEGATIVE', 'SELL')
    cash_e4 < 0                         -> CRITICAL ALLOC_OVERDRAFT
cost_out(c, dq, tb) = 0 if tb <= 0 else (c if dq >= tb else c * dq // tb)
```

- **全路径 `pos_epoch` 守恒**：不仅成交清仓，划拨、ADJUST、公司行为导致 `total_qty` 由正变为 `<= 0` 时同样将 `cost_e4 = 0` 并 `pos_epoch += 1`（行不删除），彻底隔离新旧仓成本。
- **冻结写入幂等**：使用 `INSERT ... ON CONFLICT DO NOTHING`，绝不因重复写冻结而回滚柜台事实。
- **成交日不一致隔离**：逐笔带 `trade_date` 且与 `order.trading_day` 不同时，买入不计入可卖并写 `ROLLOVER_UNCONFIRMED(SELL)`，由日切确认后解除。

---

## 6. 下单前检查、自成交互锁、报撤计数与废单熔断

```mermaid
flowchart TB
  IN["place_order<br/>cid 幂等检查通过"]
  T1["瞬态门（抛异常，不落库）<br/>接管门 4018 / 时段日历 4017<br/>日报撤 4019 / 共享就绪门"]
  R16["基础风控规则 1 至 6<br/>KillSwitch / 限流 / 黑名单<br/>参考价 / 单笔 / 价笼"]
  R6A["6a 自成交互锁 4016<br/>RiskEngine 跨账户 control_groups<br/>默认 reject_crossable"]
  R6BC["6b 分账 + 6c 零股<br/>冻结 4015 / 现金 4013<br/>可卖与零股 4014"]
  R710["规则 7 至 10 + 每策略限额<br/>日买 4008 / 敞口 / 挂单数 4011"]
  OK["单事务落库 SUBMITTING<br/>account_daily_actions 加 1<br/>写零值 posted，再发 Agent"]
  REJ["持久化 REJECTED + ack<br/>strategy_breaker 加 1<br/>连续 10 次同事务暂停并建清撤"]

  IN --> T1
  T1 -->|"通过"| R16
  R16 -->|"通过"| R6A
  R6A -->|"通过"| R6BC
  R6BC -->|"通过"| R710
  R710 -->|"全部通过"| OK
  R16 -.->|"规则 3 至 6 拒绝"| REJ
  R6A -.->|"自成交拒绝"| REJ
  R6BC -.->|"分账或零股拒绝"| REJ
  R710 -.->|"限额拒绝"| REJ
```

### 6.1 瞬态检查（抛 `GatewayError`，不落库，不计废单）
位于 cid 幂等检查之后：
1. **接管门**：无有效接管确认或 `takeover_id` 不符 → `E_TAKEOVER_PENDING`（4018）；
2. **交易时段**（`session_guard="enforce"` 或共享账户）：非交易日、日历未知或不在 `order_windows` → `E_MARKET_CLOSED`（4017）；
3. **日报撤上限**：达 `max_daily_actions` → `E_RISK_DAILY_ACTIONS`（4019，撤单永不拦截）；
4. **共享账户就绪门**（`E_ACCOUNT_NOT_READY{reason}`）：`snapshot_stale`（无当前链路代次完整快照或 `req_start_us` 超 `snapshot_max_age_s`）、`account_day_pending`（`account_day != today`）、`owner_retired`、`alloc_enable_pending`、`alloc_disable_pending`；实盘策略（托管与 `external_host`）在未启用或已停用分账的账户下单为 `alloc_disabled`；策略正在切换配置时为 `config_switching`（`doc/strategy-runtime.md` §9.4）。`wb_*` 在共享账户下单返回 `E_FORBIDDEN`，在此处检查而不只依赖 Workbench 预检。Gateway 每 `snapshot_refresh_s` 刷新一次快照，连续失败超最大年龄停止放行新单。

### 6.2 决策检查（持久化 `REJECTED` + ack，插在风控规则 6 之后）
- **6a 自成交（`E_RISK_SELF_TRADE` 4016）**：反向挂单索引归属 `RiskEngine`，覆盖全部账户全部未终态 Gateway 订单（含 `wb_*`），按「本账户 + 同 `control_group` 其他账户」查重；两账户模式不同时取更严（`off < reject_crossable < reject_any`）；共享账户默认 `reject_crossable`，非共享账户取 `risk.self_trade.mode`（默认 `off`）；`reject_crossable` 在任一侧市价单或买价 ≥ 卖价时拒绝。外部手工单仅告警。
- **6b 分账**：命中 `alloc_freeze` → `E_ALLOC_FROZEN`（4015）；BUY 校验 `cash − Σreserve ≥ ref_price*qty + fee`（否则 `E_ALLOC_CASH` 4013）；SELL 校验 `sellable − Σreserve ≥ qty`（否则 `E_ALLOC_QTY` 4014）。
- **6c 零股校验**（共享账户 SELL）：非整手卖出时，零股部分必须等于**物理账户**该标的全部零股，否则 `E_ALLOC_QTY` 提示先归集。
- **每策略限额**：`max_daily_buy_notional_e4` 与 `max_open_orders` 按策略跨账户合计（复用 4008、4011）；修改限额、重启与回滚都不重置用量（`doc/strategy-runtime.md` §9.5）。共享账户只接受 `LIMIT` + `BUY`/`SELL`（否则 `E_INVALID_PARAM`）。

### 6.3 废单熔断、报撤计数与错误码对等
- **废单熔断**：表 `strategy_breaker` 与 `orders.breaker_mark`（位 1 计废单、位 2 计清零）随订单变更**同事务持久化**，覆盖下单直接决策拒单与后续转 `REJECTED` 两条路径（排除链路/队列/超时等基础设施瞬态拒单如 `E_NOT_DELIVERED`、`E_BUSY`、`E_DEADLINE_EXCEEDED` 及运维人工 `E_MANUAL_RESOLVED`）；订单首次被柜台受理（含携带 `broker_order_id` 的非 `REJECTED` 回报）或成交时清零。连续达 `max_consecutive_rejects`（新建 `managed` 策略默认 10，导入的 SDK 策略默认不限）在**当前 UoW 内**写 `STRATEGY` 暂停并建 `PAUSE` 清撤任务（不嵌套 UoW），发 CRITICAL `STRATEGY_REJECT_STORM`。跨日清零；`resume(STRATEGY)` 只清零该策略自己的计数，`resume` 其他范围不影响。
- **报撤计数**：表 `account_daily_actions` 在下单转 `SUBMITTING`、撤单转 `SENT` 时**同 UoW、下发前** +1（覆盖 KILL/DISCONNECT/清撤任务与重试，跨重启持久）。
- **错误码对等**：4013–4019 同步写入 `src/qmt_gateway/constants.py` 与 `qmt_agent/constants.py`；其中 4013–4016 为持久化决策 `reject_code`，4017–4019 为抛出异常并在 `web/errors.py` 映射 `409`。

---

## 7. `UNASSIGNED` 推导、漂移冻结与交易日历日切

### 7.1 推导公式与缺口冻结

```text
claims_cash   = Σ max(0, cash_e4)              deficit_cash   = Σ max(0, -cash_e4)    # 遍历 alloc_owners 全部行（含 RETIRED）
claims_qty[s] = Σ max(0, total_qty)            claims_sell[s] = Σ max(0, sellable_qty)
phys_cash     = available_cash_e4 + frozen_cash_e4
U_cash        = phys_cash - claims_cash
U_qty[s]      = phys.total_qty - claims_qty[s]
U_sell[s]     = min(U_qty[s], phys.available_qty - claims_sell[s])
U_locked[s]   = min(U_qty[s], (phys.total_qty - phys.available_qty) - (claims_qty[s] - claims_sell[s]))
```

资金部分以上为 `STOCK` 口径；`CREDIT` 用可分配容量代替 `phys_cash`，偏差处理与告警以 §10 为准（只告警，不冻结）。

- **缺口判定**（仅当完整快照前置采样 **`req_start_us > last_post_us`** 时执行）：
  - 现金缺口：`phys_cash + Σ open BUY reserve < claims_cash − tol`；
  - 数量缺口：`phys.total_qty + Σ open SELL qty < claims_qty[s]`；
  - 可卖缺口：`phys.available_qty + Σ open SELL qty < claims_sell[s]`。
  - 首次判出 → 施加内存临时限制并于 5s 后复查；连续 `drift_confirm_runs` 次 → 写 `alloc_freeze(DRIFT)` + CRITICAL 告警；`available` 或 `frozen` 为 `None` 视为未知（持续 15 分钟告警并临时限 BUY）；`−tol ≤ U_cash < 0` 仅发 WARNING。
- **人工逐因解冻（无自动解冻）**：须刷新当前链路代次与当日完整快照且 `req_start_us > last_post_us`，并同时满足：该维度无任何未终态订单（含外部单）、无未决占用、无未认领 ORPHAN、无负账行；现金维 `available`/`frozen` 均非空且 `phys_cash ≥ claims_cash − tol`，标的维 `phys.total ≥ claims_qty` 且 `phys.available ≥ claims_sell`。

### 7.2 交易日历（`core/calendar.py`）与账日推进

- **三态日历（交易日 / 非交易日 / 未知）**：周末为非交易日 → 深交所官网日历（`core/exchange_calendar.py` 自动同步，缓存在 `meta` 表，覆盖到的月份以它为准）→ 未覆盖时直查 Agent `get_trading_dates(SH, D-14, D)`（绕开缓存空列表 1 小时的 `refdata`），空列表/失败/仅早于 D 均判「未知」（按非交易日禁新单，每 60s 重查并告警）。
- **账日日切**：仅当今天为交易日且已取得今日完整快照时，在单 UoW 内执行：对每条 `sellable_qty ≠ total_qty` 的持仓写 `ROLLOVER` 日志（`sellable_delta = total_qty − sellable_qty`）→ 更新 `sellable_qty = total_qty` → 对柜台可卖不足的标的同事务写 `ROLLOVER_UNCONFIRMED(SELL)` → 推进 `account_day`（提交后才刷新内存，无中间态）。自然日定时与 `load_from_db` 不直接日切；周末/节假日重启不提前解锁 T+1。

---

## 8. Web 划拨/调整、5 项自检（INV-19）与北向接口

### 8.1 运维写操作 5 步流与约束（`/api/v1/accounts/{acc}/allocations…`）

1. 先查 `alloc_requests`：同 `request_id` + 同操作 + 同参数摘要直接重放原结果（**离线也可用**）；参数不同返回 `409 E_CONFLICT{request_id_reused}`；
2. 刷新完整快照（校验 `req_start_us > last_post_us`）；
3. 向 `ops-journal.jsonl` 追加 `phase:"intent"` 并 fsync（写失败则拒绝执行）；
4. 单同步 UoW 内再查一次 `alloc_requests`，按最新账行/挂单/快照重验，落盘请求头、`alloc_journal`、账行与 `audit_log`；
5. 提交或回滚后在 `ops-journal.jsonl` 补记结局。

以上适用于人工操作；柜台回报事务内触发的自动暂停在提交后补写日志（`doc/strategy-runtime.md` §5.3）。

> **【R7.2+R3 签核定稿 ①】关联规则**：在恢复旧备份流程中重做（`REDO`）`ops-journal.jsonl` 里的 GLOBAL 暂停/恢复操作时，仅更新「解锁后的目标 GLOBAL 状态」（与该笔重做同事务写入 `meta.restore_target_global`），最终 `RESTORE-OK` 解锁时应用该最终目标状态（详见 `doc/strategy-runtime.md` §5.3）。

| 操作 | 核心约束 |
|---|---|
| 现金 `UNASSIGNED → sid` | `STOCK`：`amount ≤ min(U_cash, available_cash_e4 − Σ max(0, owner 可用现金))`；`CREDIT`：`amount ≤ 容量 − claims_cash`（§10），容量未知时拒绝；无未认领 ORPHAN 及该维未决占用 |
| 现金 `sid → UNASSIGNED` / `sid → sid'` | `amount ≤ cash − Σreserve` |
| 持仓 `UNASSIGNED → sid` | 分别指定可卖 `x ≤ U_sell`、不可卖 `y ≤ U_locked`、`x + y ≤ U_qty`（均 ≥0）；须提供成本或柜台 `cost_price`，均无则拒绝 |
| 持仓 `sid → UNASSIGNED` / `sid → sid'` | `x ≤ sellable − Σreserve`、`y ≤ total − sellable`；按 `cost_out` 结转，双边守恒 |
| 所有持仓划拨 | `(账户, 标的)` 无任何未终态订单（含外部单）；整手或包含该方全部零股 |
| 退出回收（退役 / 归档） | 无未完结或未证实委托（非分账的未证实委托只在当日阻塞）；资金与持仓非负、可卖不超过总数；负债为零。不需要快照，也不要求交易端在线：减少正认领只会使 `UNASSIGNED` 增大。整行转出，不校验整手，记 `TRANSFER` 日志 |
| `ADJUST` | 必填原因；增认领受 `U_*` 约束；减认领不超可用且不使负账更负；「锁定转可卖」不受 `U_qty` 限制，上限 `min(total − sellable, phys.available − claims_sell)` 且无未终态单 |
| `CORP_ACTION` | 按权益登记日日终持仓由日志重算按比例分配（总成本不变、余数留 `UNASSIGNED`）；日志起点晚于登记日时禁用 |

### 8.2 启动 5 项自检与 INV-19

启动任一项不成立即进入 `SAFE_MODE("alloc_ledger_mismatch")`：
1. **账行 ↔ 日志**：`alloc_owners.cash_e4` 与 `alloc_pos.{total,sellable,cost}` 等于日志之和，日志中出现的 owner/标的均有账行；
2. **已入账 ↔ 日志**：每单 `Σ(fill_qty_delta, principal_delta, fee_delta)` 分别等于 `alloc_order_posted` 三列；
3. **已入账 ↔ 订单**：三列分别等于 `eff_qty`、`eff_amount`、`fee(...)`；
4. **FILL 行内恒等式**：BUY `cash = −(principal + fee)`、`qty = +fill_qty`；SELL `cash = principal − fee`、`qty = −fill_qty`；
5. **双向孤行**：分账订单与 `alloc_order_posted` 一一对应，非零 posted 必有 FILL 行，FILL 行必对应分账订单。

- **INV-19**：账行只在三类 UoW 中变更：①`_commit_order_change`（成交与人工核销）；②日切；③划拨、调整、公司行为、成员退出回收、停用清零。凡改动账行必须自增 `alloc_owners.version`，退出回收据此发现预览后的变化。占用只由订单推导；`UNASSIGNED` 只能推导不得存储。
- **北向 `get_allocation(account_id, owner?)`**（`read`，不访 Agent）：返回 `{account_id, owner, owner_version, owner_seq, ts_us, account_day, ready, not_ready_reason, cash_e4, reserved_cash_e4, free_cash_e4, frozen[], unproven[], positions[]}`；`observe_all` 可查其他 owner 或 `UNASSIGNED`。`qgw_strategy` 共享账户适配器每 5s 轮询 `owner_version` 刷新本地视图，下单裁决始终在 Gateway。Web「账户分账」页复用 `QuoteHub` 最新价展示浮盈（缺失标 `stale`）并承接全部划拨/核销/解冻操作。

---

## 9. 统一实施路线图（B1–B12）与上线门禁

### 9.1 依赖 DAG 与批次总览

```mermaid
flowchart TB
  B1["B1 基础<br/>配置入库 / Schema v1 / 备份 / 码表"]
  B2["B2 柜台事实与风控<br/>纯函数 / 日历 / 熔断 / 建任务"]
  B3["B3 分账核心<br/>allocation.py / 黄金向量"]
  B4["B4 分账接入<br/>OMS / Risk / Cache / ops-journal"]
  B5["B5 清撤与接管（含 R3 定稿 2）<br/>cancel_jobs / takeover"]
  B6["B6 北向契约（RPC 29 增至 32）<br/>SDK / 黄金向量"]
  B7["B7 策略包<br/>qgw_strategy / paper / logsink"]
  B8["B8 策略托管<br/>SPM / winjob / StopReport"]
  B9["B9 Web 后端（含 R3 定稿 1）<br/>控制 / 日志 / 分账 / 恢复"]
  B10["B10 Web 前端<br/>strategies / allocations / restore"]
  B11a["B11a 运维基础<br/>Webhook / 盘前自检 / EOD 备份"]
  B11b["B11b 恢复联测与安装<br/>restore_admin / schtasks / 手册"]
  B12["B12 端到端与上线门禁<br/>e2e + VERIFY-1 / VERIFY-2"]

  B1 --> B2
  B2 --> B3
  B3 --> B4
  B4 --> B5
  B5 --> B6
  B6 --> B7
  B7 --> B8
  B8 --> B9
  B9 --> B10
  B10 --> B12
  B2 --> B11a
  B11a --> B9
  B9 --> B11b
  B11b --> B12
```

*新功能默认全关；仅 B2 的柜台缺价/缺量/迟到回查对所有账户默认生效。B7 中 `api`/`testing`/示例策略可提前并行。*

| 批次 | 主题 | 核心交付与验收要点 |
|---|---|---|
| **B1** | 基础：配置入库、Schema v1、备份、错误码 | `core/strategy_registry.py` 取代全部 `cfg.strategies` 读取点；三种 `kind`、版本指针与各资源 CAS；`ConfigGeneration` 发布与失败重建；YAML 策略段一次性导入（先分离后展开；覆盖空库、无段、空段、删段后重现、内容变化、导入中断重试、缺少旧环境变量重启、映射覆盖层、归一化冲突整批失败；现有 SDK 策略用原口令与原行为仍可登录）；空策略库可启动；主机级 YAML 完整夹具校验；备份文件逐字节扫描不含任何 K；`SCHEMA_VERSION = 1` 原地建表与带锁备份、版本不匹配拒开；4013–4019 双仓常量对等；配置引用完整性、版本与费率不可改删；离线工具可查看恢复状态；目录与文件权限检查；同步标注 `doc/design.md` §10–§12；全部可写连接 `recursive_triggers=ON` 并读回验证，三张只追加表的 `INSERT OR REPLACE` 被拒；仅存在于覆盖层的账户被 YAML 风控引用时可正常启动 |
| **B2** | 柜台事实与风控 | `domain/{models,state_machine}` 纯函数与 `unproven_qty`/`unpriced_qty`；DB 回查、条件补价、隔夜保留加载；`core/calendar.py`；时段/自成交 `control_groups`/每策略限额/报撤计数/`strategy_breaker` 废单熔断；`cancel_jobs` 建任务接口；限额热改后立即生效且用量、熔断计数连续，阈值低于现值时结果确定；自动暂停的日志例外 |
| **B3** | 分账核心 | `core/allocation.py` + 黄金向量：纯函数占用、同事务入账、`settle_order` 核销、`pos_epoch`、5 项自检、划拨守恒与随机序列测试；历史费率：F1 下单 → F2 生效 → 旧单部分成交、隔夜、核销仍用 F1 → 重启一致 → 新单用 F2 |
| **B4** | 分账接入 | 接入 OMS/Risk/Reconciler/AccountCache（前置 `req_start_us`）/AccountDiscovery（禁换绑）；`core/ops_journal.py`；`synchronous=FULL`；双 owner 同标的集成测试与 `place_order` p99 性能基准；成员加入、退役、重新启用、启停共享与归档的完整顺序；停用后迟到入账；`place_order` 内复核账户归属，Workbench 预检后账户被启用共享时下单被拒；「只授权 X 的策略 → 退役 → 重启 Gateway → 归档或停用分账」全程可达，停用后不自动恢复交易权；同账户的只读 `paper` 可发布 |
| **B5** | 清撤任务与接管 | `core/cancel_jobs.py` 执行器与 `core/takeover.py`；统一禁撤窗口、`WAITING_BROKER`、`safe_to_shutdown`；**含 R3 签核定稿 ②**（`confirm_takeover` 先校验会话/`run_id`/已淘汰轮次再允许合法新轮撤销有效确认，附后置断言）；切换屏障（封单、旧范围清理、同步复核）与接管、清撤并发；配置换代作废旧接管确认；受限切换等待未决占用时重启 Gateway，仍封锁新单并按旧范围清理 |
| **B6** | 北向契约（29 → 32） | 一次交付 `get_session_policy`/`get_allocation`/`confirm_takeover` 及 4 个现有方法零破坏兼容扩展；SDK `session_info`/`last_end`；黄金向量、`nb_wire.schema.json`、`check_nb_traceability.py`、`package_sdk.py --verify`；SDK 协商账户模式：首连、重连游标、账户增删与 `last_seq_map` 拒绝后的完整对账；`with_config` 返回已发布版本；旧游标被拒时 SDK 内部只重试一次且不更新 `last_end`，其他字段错误立即快失败 |
| **B7** | 策略包 | `src/qgw_strategy/*`、`strategies/`、4 条 `import-linter` 契约、`logsink`、`mode: paper`、信号绑定 `takeover_id` 代次、分批未决 cid、`restored` 推导；`describe`/`check`、从 `stdin` 读取配置；外部模式首次启动、配置换版后以退出码 `5` 重建策略；引用型 Params 无值校验 |
| **B8** | 策略托管（SPM） | `core/{strategy_procs,winjob}.py`、`StopReport`、`spm_clean_stop_us`、`restart_wait`、双查竞态、`stderr-<seq>` 独占创建与洪泛上限、7 项自动恢复门槛、`mypy --platform win32 src`；每次运行的临时口令（退出即失效、不落盘、已脱敏）；`target_rev` 固化：`restart_wait` 期间保存新版本不被带入；拉起失败后仍能以 `restorable_rev` 恢复；手动停止的策略不自动恢复；`switch_wait` 连续重启两次仍封单，且 `target_rev`、`action_rev` 不变；期间手动启动、一键恢复与自动恢复都不能越过屏障，完成后不自动拉起；会扩大权限的 `restorable_rev` 不参加一键与自动恢复 |
| **B9** | Web 后端 | `web/{guards,api_strategies,api_strategy_config,api_strategy_logs,api_allocations,api_restore}.py`、`core/strategy_logs.py`（2 线程池/无跟随安全打开/停机广播 `end`）；**含 R3 签核定稿 ①**（恢复解锁应用重做后最终目标 GLOBAL 状态，加正反回归用例）；配置接口：各资源并发 CAS（两人同改限额只有一人成功）、校验期间状态变化返回 409、丢失响应后重试、越权环境变量与非法入口被拒；口令只返回一次且重放不更换；退役、重新启用、停用、费率选择与历史读取接口；归档与应用竞争 |
| **B10** | Web 前端 | `web/src/pages/{strategies,allocations,restore}/*`（策略新建与配置表单、版本对比与回滚、分别展示草稿/已发布/可恢复版本与切换等待原因、确认框、SSE cursor 重连、逐因解冻阻因、欠账单列、浮盈 `stale`、`safe_to_shutdown` 指示）、vitest + `npm run build`；更新 `core/account_discovery.py:960-966` 与 `ApproveDialog.tsx:141-145` 中「编辑 `gateway.yaml`」的旧引导 |
| **B11a** | 通知、主机、定时备份 | `core/notify.py`、交易日 09:00 自检、60s 磁盘巡检、EOD 自动备份触发、Windows 防休眠；备份失败与配置发布失败告警；恢复锁期间跳过 EOD 备份并告警，解锁后补做 |
| **B11b** | 恢复联测、安装与手册 | `tools/restore_admin.py`、`deploy/windows/install_gateway_task.ps1`、同日备份恢复全流程联测（含 R3 签核定稿 ① 端到端验证、配置按序重做、重做后再次崩溃仍解锁到正确的 GLOBAL 状态、口令重新签发、`DEFERRED` 策略）、README 与运维手册；发布后未就绪恢复为 `(8,7)`、成功接管恢复为 `(8,8)`；批次号不一致时拒绝重做与解锁 |
| **B12** | 端到端与真机门禁 | `tests/e2e/test_shared_account.py` 全链路演练（漂移冻结→ADJUST→解冻、日切、登记日分红、停机清撤接管、旧备份恢复）；「旧 SDK 导入 → 升级接管 → 共享 → 改费率与限额 → 重启 → 旧备份恢复 → 退役停用」全链路+ 真机 VERIFY |

### 9.2 真机 VERIFY 门禁与三阶段上线顺序

- **【VERIFY-1】（`mode: paper` 只读阶段核实）**：`get_trading_dates` 盘前是否已含当日；券商回报 `frozen_cash` 是否总有值；大 QMT 每日登录与弹窗行为。
- **【VERIFY-2】（单成员共享账户小资金实盘核实）**：收市边界与盘后委托的真实成交日；禁撤窗口内撤单的柜台表现；逐笔 `commission` 是否含印花税/过户费；由运营向券商确认报撤阈值与程序化交易报备口径。
- **三阶段上线**：① B1–B12 合入 → 用只读 `paper` sid 跑满 ≥1 个完整交易日 → ② 单策略小资金 `live`（账户启用共享分账、仅一个成员，核对 `max_daily_actions`/`self_trade`/`control_groups`，核对 EOD/备份/告警/清撤/【VERIFY-2】）→ ③ 增加第二个策略（核平挂单 → Web 分配 → 双策略小资金运行，每日核对 `UNASSIGNED`、冻结与未决占用）。任一步出现 `alloc_ledger_mismatch`、无法解释的漂移或未决占用即停步排查。
- **后置清单**：首批实盘稳定后补齐「策略健康度（队列年龄/回调进度，无人值守前必填）」「代码版本指纹」「多令牌操作人身份」「Linux 外部模式模板」；更长期项（每策略净值曲线、交割单费用 true-up、公司行为数据源、T+0、自检基线、跨主机托管）按退出条件演进。

---

## 10. 两融（`CREDIT`）共享分账与统一纯告警运行模型

普通股票（`STOCK`）与两融信用（`CREDIT`）共享账户采用**同一套轻量虚拟分账模型**（复用 `SCHEMA_VERSION = 1`，未启用分账的账户不受影响）：

- **无单一债务主 & 完全隔离用户存量资产/负债**：
  - 允许多策略在同一两融账户下各自独立分配初始资金、初始已有持仓，并发下达担保品买卖（33/34）、融资买入（27）、卖券还款（31）与直接还款（32）；融券业务（28/29/30）统一拒绝。
  - 用户原有的手工持仓与存量融资合约（无论笔数与金额）完全保留在未归属/账户级监控视图中，**绝不归属或承接给任何策略**，也不阻断共享启用。
- **启动前一次性校对（`GET/POST .../allocations/precheck` + `POST .../allocations/enable`）**：
  - `STOCK` 校验：`Σ(初始现金) <= 券商可用资金` 且各标的 `Σ(总股数/可卖股数) <= 券商持仓`。
  - `CREDIT` 校验：持仓校验同上；资金按整数基点公式核定容量 `容量 = max(0, 可用现金) + ΔL_max`，其中 `ΔL_max = min(剩余可融额度, max(0, (总资产 × 10000 - 最低担保比 × 总负债) // (最低担保比 - 10000)))`（`最低担保比` 取 `[110%, 1000%]`，默认 `150%`），允许在可用现金不足时按担保比可融空间分配策略预算。
- **逐策略并发准入、维保仅禁买守卫与逻辑本金过账**：
  - 策略账本在 `alloc_owners` 维护虚拟购买力预算 `cash_e4` 与逻辑融资本金 `fin_debt_e4`（不向策略分摊券商利息），通过 `alloc_order_posted.debt_posted_e4` 与 `alloc_journal.debt_delta_e4` 幂等入账：`27` 扣预算增本金、`31` 增预算减本金（超额仅发告警）、`32` 在柜台终态 `FILLED` 仅减本金不动预算（下单前在 `risk.py` `NON_TRADE` 早退前校验 `0 < 金额 <= fin_debt - 在途32`）。
  - 实时维持担保比例由自算 `A × 10000 // L` 判定：跌破 `r_min_bp`（或资产/负债未知、快照陈旧）时**仅拦截新买入（33/27）**，继续放行卖出与还款（34/31/32）；`L = 0` 直接放行；通过 `PUT .../allocations/config` 修改阈值立即生效。
- **零运行时全局冻结与随时停用**：
  - 彻底移除 `alloc_freeze` 与 `alloc_credit_*` 全局阻断表/触发器；现金/持仓/负债偏差、柜台拒单、维保预警、存量合约临期、融券提示均仅记录日志并推送 `AlertSink` 告警，绝不冻结其他策略。
  - **资金核对口径**（`derive_budget`，漂移检查、划拨、`ADJUST`、恢复重做、Web 与北向 `UNASSIGNED` 共用）：`STOCK` 用实际资金（可用 + 冻结）；`CREDIT` 用上述「容量」，从不退回纯现金。`CREDIT` 依次判断：
    1. 维持担保比低于 `r_min_bp`：只报 `ALLOC_MAINT_BELOW_R_MIN`，资金核对暂停，已有告警状态保持不变；
    2. 总资产、总负债、可融资额度或可用资金缺失：报 `ALLOC_CREDIT_CAPACITY_UNKNOWN`。只缺可融资额度时，仍可按可用资金分配（与启用前校验一致）；
    3. `容量 + 在途买单 < 份额合计 − max(¥50, 份额合计 × 5%)`：报 `ALLOC_CREDIT_BUDGET_EXCEEDED`。
  - 后两项连续 `drift_confirm_runs` 次才报；`STOCK` 与持仓偏差（`ALLOC_DRIFT_ALERT`）首次即报。保证金可用余额只写入告警数据，不限制容量。
  - **重复与恢复**：同一问题每 30 分钟重报一次。差额比已报过的最大值再扩大 `max(容差, 10%)` 时提前重报，最短间隔 5 分钟。连续 `drift_confirm_runs` 次正常后清除状态，并记一条 INFO `ALLOC_DRIFT_RECOVERED`。融券、负债偏差与合约临期提醒也是每 30 分钟一次。
  - 券商主动推送的两融资产若缺少可融资额度、总资产或总负债，沿用上次的值；主动查询的结果不沿用。
  - 停用共享分账仅要求当前无未终结共享单即可随时执行（自动清零各策略虚拟台账，不影响柜台存量持仓与融资合约）。

---

## 11. 策略收益统计（`core/strategy_pnl.py` 口径、`core/pnl_service.py` 取价与存储）

收益完全由 `alloc_journal` 和价格推导，只统计启用了共享分账的策略。统计表丢失后可以重算，出错也不影响交易。

- **公式**（`STOCK` 与 `CREDIT` 相同，全程整数 e4）：
  - 权益 `E = Σ cash_delta + Σ 持仓股数 × 价格`；累计收益 `C = E − Σ 外部净流入`。
  - `CREDIT` 的 `cash_e4` 是买入额度，融资买入时已扣过本金，因此**不再减 `fin_debt`**。收益未扣融资利息。
  - `TRANSFER`、`ADJUST` 算本金进出，其中持仓按**划转当时的市价**计；`FILL`、`CORP_ACTION` 算收益。
  - 今日、本月、今年 = `C(现在) − C(上一交易日 / 上月末 / 上年末的最后交易日收盘)`。收益率与回撤见 §11.1。
- **归属**：流水按其 `trading_day` 计入当天，成交即订单交易日。迟到的成交会改写它自己那天，不会算进次日；非交易日的流水并入下一交易日。`jid_upto` 只用来发现迟到流水。
- **期初锚点**必须是日历确认的那个交易日。日历未知时返回 `null`，不用更早的一天代替。缺上一交易日收盘价时，今日收益改用行情中的昨收价并标为估算；该价在除权日已调整，不写入 `pnl_marks`。
- **取价顺序**：新鲜行情 → 券商持仓现价 → 较旧行情 → 最近收盘价；收盘后优先用当日收盘价。任一持仓无价时整项为 `null`，并列出缺价标的，不返回残缺合计。
- **划转市价**：定时扫描补记，不进入交易事务。策略间划转按 `request_id` 配对，两边用同一价格。恢复流程重放的划转，以及超过 2 分钟才发现的划转，用当日收盘价并标为估算。
- **存量策略**：历史划入查不到收盘价时，从首个可算日收盘重新起算，`since_day` 给出该日，`since_limited` 列出受影响的指标。
- **三张统计表**（`storage/pnl_schema.sql`）：`pnl_daily`、`pnl_marks`、`pnl_flow_marks`。新库、旧库每次启动都执行 `CREATE TABLE IF NOT EXISTS`，无需重建数据库；不设指向账本表的外键。
- **时点**：15:40 日终对账后、备份前写当日收盘价与日终行；其余由每分钟的定时任务补齐。历史交易日与 1d 不复权收盘价向 Agent 查询，**可下单时段内不查 K 线**，避免占用下单线程。
- **隔离**：统计使用独立事务，不用 `UnitOfWork`（它提交失败会进入 `SAFE_MODE`）。出错时发 `STRATEGY_PNL_FAILED`（每小时至多一条），暂停 1 分钟后重试。
- **接口状态** `status`：`ok`、`estimated`（含估算）、`partial`（部分指标缺失）、`unavailable`、`not_tracked`（未启用分账、模拟盘或只读）。`reasons` 取值：`no_price`、`backfilling`（等待补价）、`history_gap`（券商没有该历史）、`calendar_unknown`、`initializing`、`internal_error`、`not_shared`、`paper`、`observe`。`ex_rights_symbols` 为疑似除权但尚未录入公司行为的标的。

### 11.1 收益率与回撤（`core/strategy_stats.py`）

单个策略和策略组合用同一套规则，由收盘序列现算，不落库。金额沿用上文。

- **日收益率** `r = P / (B + I)`：`P` 是当日收益，`B` 是上一收盘的权益，`I` 是当日外部流入。流入算日初，流出算日末；这是约定，不是精确的时间加权收益率，`flow_days` 给出受影响的天数。
- **区间收益率**是净值之比，净值按日链接。客户端不得用 `nav_e6` 或日收益率自行连乘。
- **年化收益率** `(末净值 / 起点净值) ^ (365 / D) − 1`，只对区间给出，只含已收盘日，盘中不变：
  - `D`（`annualized_span_days`）是区间收益率实际覆盖的自然日数，从 `effective_from` 到 `to_day`。中途没有资金的日子也计入；`from_kind` 为 `close` 时不含起点当日，其余两种含当日。
  - `D` 不足 120 天时为 `null`，原因 `short_span`。因此 `30d`、`90d` 区间恒为空。不足一年的值是外推，显示时必须同时给出 `D`。
  - 收益率为空时年化也为空，`annualized_null_reason` 与 `null_reason` 相同。其他情况不另设限制：起点缩短、末端缺价、估算等沿用同一区间的标记。
  - 它由净值直接算出，不由 `return_ppm` 折算。`D = 365` 且区间只有一步时，两者可以相差 1 ppm。
  - 它是历史收益率的折算，不是预期收益，也不是资金加权收益率（IRR）。客户端不得自行折算。
- **组合**是当前名单按各成员的完整历史回看（`membership_policy = current_snapshot`），名单一变，整条历史随之改变。成员之间的划转按 `(account_id, request_id, 资产)` 配对抵消；两腿对不上时按外部流计，标 `flow_pairing_mismatch`。
- **缺收盘价**：缺口内没有外部流时，给出跨缺口的累计收益率，但不算作某一天的收益；有外部流时断链，净值从 1 重新开始。回撤不跨任何缺口。
- **没有资金的日子**不算样本，也不显示 0%。撤空后再注资，净值接续；亏尽后再注资，开新段。
- **回撤**按每日收盘计算，正数表示幅度。`max_drawdown_ppm` 的峰从区间起点起算；`drawdown_ppm` 是距该段历史高点的回撤，两者可以不同。
- **口径** `basis`：
  - `cash`：现金账户。
  - `credit_limit`：两融账户。权益是「剩余买入额度 + 持仓市值」，不是净资产；融资买入已从额度扣过本金，不再减负债；融资利息不计。因此它是**额度收益率，不是净资产收益率**。
  - `mixed`：两种账户都有。只给合计金额，不给整体比率，两种口径的比率各自给出。
- **今日收益率与今日金额可以一个为空、一个有值**：缺上一交易日收盘价时，金额改用行情昨收价估算，`return_today_ppm` 则为 `null`，原因 `gap`。
- **状态** `status` 比上文多一个 `no_capital`（没有资金，不是故障）。指标为空的原因：列表在 `nulls`，区间在 `null_reason`。`reasons` 在上文之外的取值：

| 类别 | 取值 |
| --- | --- |
| 收盘序列 | `gap`（缺收盘点）、`negative_equity`、`zero_base`、`wiped_out`（亏尽）、`rebased`（重新起算）、`no_common_point`（成员没有共同的收盘点） |
| 区间 | `no_capital`、`no_closed_day`（区间内还没有收盘日）；`short_span`（不足 120 天，不年化）只出现在 `annualized_null_reason`，不影响 `status` |
| 范围 | `empty`（空组合）、`members_excluded`（有成员缺数被排除）、`mixed_basis`、`mixed_as_of_day` |
| 运行 | `warming`（还没来得及计算，稍后再取）、`overflow`（超出 JS 安全整数，该字段为 `null`） |

- **标志** `flags`（有值但需要说明）：`price_estimated`、`flow_timing_assumed`（区间内有外部流）、`flow_pairing_mismatch`、`gap_bridged`（含跨缺口的一步）、`suspected_ex_rights`、`not_finalized`（账户尚未日切）、`credit_limit_basis`、`legacy_ledger`（现为模拟盘或只读，仍有实盘旧账本）、`rebased_capital`（`net_capital_e4` 是重新起算的基准）。
- **起点不完整**：本月、今年、累计有值但没有从应有的起点算起时，列入 `since_limited`，实际起算日在 `since`，状态至少是 `partial`。今日和自然日、月、年不放宽，缺前收就是 `null`；唯一例外是账本在该月、年内重新起算，此时从那天收盘起算并标 `partial`。

### 11.2 业绩接口

两个接口都只读，鉴权与其他策略接口相同，响应带 `Cache-Control: no-store`。`GET /api/v1/strategies/pnl` 与 `/{sid}/pnl/daily` 不变。

单位：`*_ppm` 为百万分之一（1% = 10000），`nav_e6` 为净值 × 10⁶，`*_e4` 为万分之一元，日期为 `YYYYMMDD`。字段恒出现，算不出或不适用时为 `null`，数组和映射可以为空。完整字段见 `web/src/api/strategies.ts` 的 `StrategiesPerformanceResp` 与 `HistoryResp`。

#### `GET /api/v1/strategies/performance`

列表用：一次返回全部策略，以及 `running`、`active`（未归档）、`all`（含已归档）、`selected` 四个组合。四个组合可以重叠，不能相加。

| 参数 | 说明 |
| --- | --- |
| `window` | `all`（默认）、`ytd`、`1y`、`90d`、`30d`。只影响 `rates.window`，不影响今日、本月、今年、累计 |
| `sids` | 逗号分隔，即 `selected` 的成员。不传时 `groups.selected = null`；传空值是空组合（`unavailable`，原因 `empty`），不会变成全部 |

- `sids` 含空段、重复、未知策略，或超过 200 个、8000 个字符时，整个请求返回 `422`，不截断名单。`data.reason` 为 `empty_segment`、`duplicate`、`unknown`、`too_many`、`too_long`，`data.sids` 列出重复或未知的策略。
- `items[].status_group`：已归档为 `null`；配置无效，或进程为 `FAILED`、`BACKOFF` 时为 `problem`；进程在运行、启动、停止或等待重启，或外部策略已连接时为 `running`；其余为 `idle`。风控暂停不影响分组。
- `items[].pnl` 与 `/strategies/pnl` 的条目相同。`perf.basis = "mixed"` 时 `perf.rates` 为 `null`，两种口径在 `perf.by_basis`。
- 年化收益率在 `rates.window` 的 `annualized_return_ppm`、`annualized_span_days`、`annualized_null_reason`，随 `window` 变化。混合口径在 `by_basis` 的两块里各有一份，没有合并值。
- 区间 `rates.window` 只含已收盘日；今日、本月、今年、累计在盘中含实时一步，即 `rates.live`。收盘到当日日终行生成之前，这四项为 `null`，原因 `gap`，不会拿昨天的值代替。
- `warming = true` 表示本次计算时间用完，部分策略稍后才有，按原间隔再取即可。
- `not_running_with_capital` 列出未归档、未运行的策略，三个名单互不重叠：`sids` 仍有资金；`unknown_sids` 有账本但权益算不出；`untracked_sids` 没有账本。后两种都不能当作没有资金。`by_basis` 按口径给出权益和市值，某口径全部算不出时为 `null`，没有账本时为 0。
- **启动后流水尚未读完时**仍返回 `200`：`perf` 为 `unavailable`，原因 `initializing`；未运行的策略因为还不知道有没有账本，全部列入 `unknown_sids`，`by_basis` 的金额为 `null`，不是 0（没有未运行的策略时才是 0）。读完后恢复正常。读流水失败返回 `500`，`data.reason = "pnl_read_failed"`。

#### `GET /api/v1/strategies/performance/history`

回看用：按日、月、年列出一个策略或组合的收益金额、收益率和回撤。

| 参数 | 说明 |
| --- | --- |
| `sid` / `group` / `sids` | 必须恰好给一个。`group` 为 `running`、`active`、`all` |
| `period` | `day`（默认）、`month`、`year` |
| `from`、`to` | `YYYYMMDD`；`from=all` 表示无下界。`to` 默认今天；`from` 在日周期默认 `to` 前 366 天，月、年周期默认 `all` |
| `page_to` | 只用于翻页，见下 |
| `basis` | `cash` 或 `credit_limit`。两种口径都有而不指定时为 `mixed`，只有金额 |
| `account_id` | 只能与 `sid` 同用 |

- **区间**：月、年周期先把 `from`、`to` 扩到整月、整年，再把 `to` 封顶到 `closed_date`（最近一个已收盘的自然日，每天 15:01 前进），结果在 `normalized`。`range`（区间统计）、`breaks`（断点）、`coverage` 都描述整个区间，不是当前页。
- **年化收益率**在 `range` 的同名三个字段，覆盖整个区间，每页相同；桶里没有。
- **桶** `buckets` 按时间升序，还没有收盘日的月、年不生成。缺收盘价的日子 `kind = "gap"`，只有流入、流出。`partial` 表示该期未结束或序列从该期才开始；`finalized` 表示账户已日切。
- **断点** `breaks`：`segment` 处净值从 1 重新开始，画图要断开净值线和回撤线；`bridge` 是跨缺价日的一步，只断开回撤线，`span_*` 是这一步的累计值，不属于任何一天。
- **实时** `live` 只在 `to` 不早于 `as_of_day` 且正在交易时给出。
- **混合口径**不指定 `basis` 时，比率、`days`、`range`、`live` 为 `null`，`breaks` 为空。桶里的 `equity_e4` 是现金权益与买入额度之和，不宜展示；要看比率，按 `basis_available` 分别再取。
- **没有可算的序列**（空组合、不统计、全部被排除）时返回 `200`，`coverage`、`page`、`series_start`、`range`、`live`、`basis` 为 `null`，`buckets`、`breaks`、`basis_available` 为空数组。

**翻页**：每页至多 1000 日、240 月或 50 年，先给最新的一页。`truncated = true` 时，以 `page_to = next_page_to` 取更早的一页，其他参数不变；`to` 必须用第一页回显的 `request.to`，因为默认的「今天」跨日会变。

**翻页校验（客户端必须做）**：同一次回看的各页，以下四元组必须逐项相同，`null` 也参与比较：

```
(coverage.ledger_hash, coverage.series_rev, normalized.from, normalized.to)
```

任一项不同，就丢弃已取的全部页，不带 `page_to` 从头重取，不得拼接。任何跨页取数的封装都要遵守。服务端不保存会话，不会发现混页。只比较两个指纹不够：翻页途中跨过 15:01 时，可能只有 `normalized.to` 前进一天，而旧页的数字已经不对。`finalized` 和 `live` 按请求时刻现算，不受这项校验保护。

| 指纹 | 何时变化 |
| --- | --- |
| `member_hash` | 名单变化 |
| `ledger_hash` | 实际参与计算的账本变化，例如某成员补齐价格后重新计入 |
| `series_rev` | 收盘数据、外部流、序列起点或交易日历变化；网关升级改变算法（`method`，现为 `daily_linked_v3`）时也会变 |

**错误**：参数错误为 `422 E_INVALID_PARAM`，`data.field` 指出参数。

| 情况 | 响应 |
| --- | --- |
| `sid`、`group`、`sids` 没给或多于一个 | `field = "target"` |
| `group`、`period`、`basis`、`sids` 取值不对，或日期格式不对 | `field` 为该参数；`sids` 同上一接口 |
| 范围内没有所选口径的账本 | `field = "basis"`，`reason = "basis_unavailable"`，`basis_available` 列出可用口径 |
| `from` 晚于 `to` | `field = "from"` |
| `account_id` 没有与 `sid` 同用 | `field = "account_id"` |
| 策略不存在，或在该账户上没有账本 | `404 E_NOT_FOUND`；后者 `field = "account_id"` |
| 流水尚未读完 | `503 E_ACCOUNT_NOT_READY`，`reason = "pnl_initializing"` |
| 读流水失败 | `500 E_INTERNAL`，`reason = "pnl_read_failed"` |
