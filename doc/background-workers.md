# 后台服务说明

后台服务是由网关拉起的常驻进程，用来做数据同步、报表、备份这类**不交易**的工作。代码放在仓库的 `workers/`，每个文件可以有一个或多个服务。服务与网关使用同一系统用户，独立进程只隔离故障，不是安全沙箱，合入前须经代码审查。

第 1～5 节面向编写服务的人，第 6～10 节说明网关如何运行服务，第 11 节是页面与接口，第 12 节介绍内置服务，第 13 节是升级前的检查。

## 1. 编写服务

```python
# workers/report_demo.py
"""示例：收盘后生成日报。"""

from typing import Annotated

import msgspec

from qgw_worker.api import Params, Result, Run, Worker, every, task, times


class ReportParams(Params):
    keep: Annotated[int, msgspec.Meta(title="保留份数", ge=1)] = 14


class DailyReport(Worker):
    """每日报表"""

    Params = ReportParams
    params: ReportParams

    async def setup(self) -> None:
        self.log.info("准备完成", keep=self.params.keep)

    @task(title="生成日报", triggers=[times("15:30", days="trading")])
    def build(self, run: Run) -> Result:
        day = run.slot.strftime("%Y%m%d") if run.slot else "manual"
        written = []
        for i, name in enumerate(("orders", "trades"), start=1):
            run.check_cancelled()
            path = self.state_dir / f"{day}-{name}.txt"
            path.write_text(name, encoding="utf-8")
            written.append(path.name)
            run.progress(f"已写入 {path.name}", current=i, total=2)
        return Result(f"生成 {len(written)} 个文件", {"files": written})

    @task(title="检查数据源", triggers=[every(300, windows=["09:30-11:30", "13:00-15:00"], days="trading")])
    async def probe(self, run: Run) -> None:
        self.health(None)
```

- 服务文件只能导入标准库、第三方包、`qgw_worker.api` 和 `workers/` 内的公共代码。以 `_` 开头的文件不作为入口，适合放公共代码。
- 文件名用小写字母、数字和下划线。导入时不要做耗时操作或产生副作用，因为列出入口和校验参数都会导入文件。
- `async def` 在事件循环中运行，不能有阻塞调用；普通函数自动放入线程。
- `serve()` 是可选的常驻循环，与任务同时运行。它一返回进程就结束，网关会按异常退出重启。需要在网页上管理时间的工作应写成任务，不要在 `serve()` 里自行 `sleep`：那样没有「下次运行」，也没有历史。
- `setup()` 成功后服务才算运行中；`teardown()` 在全部任务结束后执行，`setup()` 失败时不执行。
- `max_parallel` 是同时执行的任务数上限，默认 1，最大 8。只有确认各任务可以安全共用 `self` 时才调大。
- `self.state_dir` 是本服务独占的目录。
- `self.health("数据源断开")` 上报业务异常，`self.health(None)` 表示恢复。它只影响显示与告警，不会重启进程。

### 任务结果

返回 `None` 或 `Result(摘要, 数据)`。抛出异常即为失败；部分失败时返回 `Result(..., ok=False)`，摘要和数据都会保留。摘要最多 500 个字符，数据须能转成 JSON 且不超过 16 KiB，否则只丢弃数据，不影响成败。

### 触发规则

`triggers` 只是默认建议。任务首次出现时是停用的，由用户在页面上确认或修改后启用。

- `times("09:00", "15:10")`：一天中的多个时刻。
- `every(300, windows=["09:30-11:30"])`：每 300 秒，从时段起点推算，两端都包含；省略时段表示全天。
- 两者都可加 `days="trading"`（仅交易日）或 `"closed"`（仅休市日），以及 `weekdays=[1, 5]` 或 `month_days=[1, -1]`，后两者不能同时使用。
- `after_eod()`：交易日的日终对账完成，且至少一个账户对账成功后触发，每天最多一次。`run.slot` 为当天零点，`run.failed_accounts` 是没有对账成功的账户，由任务决定如何处理。全部账户失败、当天休市，或网关在对账时间之后才启动而没有执行对账时，不触发。

### `run.slot`：该处理哪一天的数据

`run.slot` 是**计划时刻**，带网关时区。补跑、排队和重试都会让实际开始时间晚于计划，甚至跨过零点，所以数据日期应取自 `run.slot`，不要用当前时间。手动运行没有计划时刻，值为 `None`，任务要自行决定默认日期。

`run.attempt` 是第几次尝试，`run.catch_up` 表示是否补跑。开启重试的任务必须可以安全地重复执行。

### 参数与密钥

- 服务参数继承 `Params`，赋给类属性 `Params`；任务参数写在 `@task(params=...)`，通过 `run.params` 读取。标题和取值范围用 `msgspec.Meta` 声明。
- 密钥字段的类型写 `SecretRef`，只能放在参数的顶层，配置时只能填 `${ENV:名称}`。变量值须不少于 8 个字符，否则拒绝启动。
- 日志和上报内容会遮盖传入的环境变量值，但**少于 8 个字符的值不遮盖**，因此不要用短密钥。

### 读取网关数据

服务可以只读访问网关的账户、行情与历史数据，**永远不能交易**。在参数类中加入 `gateway_access` 字段，用户在页面上选择账户后生效：

```python
# workers/holdings_demo.py
"""示例：收盘后统计持仓市值。"""

from qgw_worker.api import GatewayAccess, GatewayQueryError, Params, Result, Run, Worker, after_eod, task


class HoldingsParams(Params):
    gateway_access: GatewayAccess


class Holdings(Worker):
    """持仓市值"""

    Params = HoldingsParams
    params: HoldingsParams

    @task(title="统计市值", triggers=[after_eod()])
    async def total(self, run: Run) -> Result:
        values = {}
        for account in self.gateway.accounts:
            try:
                positions = await self.gateway.get_positions(account)
            except GatewayQueryError as exc:
                self.log.error("查询失败", account=account, error=str(exc))
                continue
            values[account] = sum(p.market_value or 0 for p in positions)
        return Result(f"统计了 {len(values)} 个账户", values, ok=len(values) == len(self.gateway.accounts))
```

| `self.gateway` 的方法 | 返回 |
|---|---|
| `get_account_status()` | 各账户的类型与是否就绪 |
| `get_asset(账户)` | 资产；信用账户另有净资产、总负债与维持担保比 |
| `get_positions(账户)` | 持仓 |
| `get_debts(账户)` | 信用账户的未了结合约；普通账户返回空列表 |
| `get_market_data(代码, 周期, ...)` | 历史 K 线，按起止时间或最近 `count` 根，一次至多 50 个代码 |
| `download_history(...)`、`download_status(任务号)` | 下载历史数据及其进度，须允许下载 |

- 都是 `async` 方法，只能在 `async def` 中使用。金额单位为元，比率为小数。券商没有给出的值为 `None`，不要当作 0。
- 连接在 `setup()` 之前建立，10 秒内连不上则进程退出并由网关稍后重启。之后断线会自动重连。查询失败抛出 `GatewayQueryError`，`code` 与 `reason` 说明原因。
- **可下单时段内不能查询 K 线、下载数据或查询板块**，返回 `E_FORBIDDEN`，`reason` 为 `market_hours`，避免占用下单线程。当天是否开市未知时按开市处理。时段取自 `calendar.order_windows`；资产、持仓、合约与下载进度不受限制。
- 只能读取声明的账户，在这些账户内可以看到全部策略的委托与成交。`accounts` 中有未配置的账户、写了 `can_trade` 等其他字段，保存时返回 `422`。
- 网关只看页面上保存的参数，不看代码中的默认值；没有填写时，使用 `self.gateway` 会抛出 `RuntimeError`。

服务可以继承 `GatewayAccess` 来收窄表单，两项都只影响页面，不改变校验：

- `accounts: Annotated[AccountList, msgspec.Meta(extra_json_schema={"x-qgw-account-type": "CREDIT"})]`：下拉框只列出信用账户，普通账户为 `STOCK`。
- `allow_download: Annotated[bool, msgspec.Meta(extra_json_schema={"const": False})] = False`：不显示下载开关，页面始终保存 `false`。`const` 也可用于其他字段。

身份名为 `wk_<服务标识>`，口令每次启动重新生成，进程结束即失效，只经标准输入传给服务。它只能在本机使用：网关须有回环 `tcp://`、`unix://` 或 `npipe://` 北向监听，否则服务为 `FAILED`（`no_local_northbound`）；`ws://` 不算，因为经反向代理的连接看起来也来自本机。名称与已有策略相同时，服务同样为 `FAILED`（`identity_conflict`）。

### 日志

- 用 `self.log.info("消息", 字段=值)` 写结构化日志。`print` 也会进入日志。
- 任务执行期间的日志会标明所属运行。自行创建的 `threading.Thread` 不带这个标记，请改用 `asyncio.to_thread`。
- 子进程和 C 扩展的输出只进入原始标准错误文件，不区分运行。子进程的标准输入为空。

## 2. 取消与超时

用户取消和执行超时用的是同一种方式，效果取决于任务的写法：

| 写法 | 取消时发生什么 |
|---|---|
| `async def` | 在下一个 `await` 处抛出 `asyncio.CancelledError` |
| 普通函数，定期调用 `run.check_cancelled()` | 在下一次调用处抛出 `RunCancelled` |
| 普通函数，从不调用 | **无法取消**，只能重启服务 |

- 清理工作放在 `finally` 中。不要吞掉这两个异常；它们都不是 `Exception` 的子类，`except Exception` 不会拦住它们。
- 取消发出时任务恰好完成，仍记为成功。
- 用户取消后任务没有响应，页面只作提示，由用户决定是否重启。超时后 10 秒仍未结束，网关会重启服务，同服务其他正在执行的任务会随之中断。

## 3. 何时单独成一个服务

同一服务内的任务共用一个进程。遇到以下情况应拆开：

- 有长时间占用 CPU 的计算，或可能卡住且无法取消的调用；
- 任务之间不能接受因对方超时而一起重启；
- 需要不同的参数、密钥或启停时间。

反过来，共用连接或缓存的任务适合放在一起。也可以用 `asyncio.create_subprocess_exec` 把重计算放进子进程，取消时自行终止它。

## 4. 本地检查

在仓库根目录执行，不需要网关：

```bash
uv run python -m qgw_worker describe     # 列出全部入口、参数与任务；加载失败的文件在 errors 中
echo '{"entry": "workers.report_demo:DailyReport", "params": {"keep": 7}}' | uv run python -m qgw_worker check
```

`check` 还接受 `tasks`（任务名到任务参数）和 `env_passthrough`（允许引用的变量名），不读取任何密钥值。`run` 命令由网关调用，配置和控制消息经标准输入传入。

## 5. 退出码

| 退出码 | 含义 | 网关的处理 |
|---|---|---|
| 0 | 正常结束 | 用户要求停止时为已停止；否则按异常退出重启 |
| 1 | `setup()`、`serve()` 或 `teardown()` 出错，或停止时有任务没有结束 | 等待后重启，短时间内多次则停止重启 |
| 2 | 入口无法加载、参数不符或环境变量有误 | 不重试，标为失败并给出原因 |
| 4 | 同一数据目录已有进程在运行，服务代码没有执行 | 等待后重启 |

任务失败不会使进程退出。网关消失时（标准输入关闭），服务会执行正常的停止流程，并在停止宽限期内连同子进程一起结束。

## 6. 进程状态

| 状态 | 含义 | 可以做的操作 |
|---|---|---|
| `STOPPED` | 没有进程 | 启动、归档 |
| `STARTING` | 进程已拉起，`setup()` 未完成 | 停止、重启 |
| `RUNNING` | 就绪，可以执行任务 | 停止、重启 |
| `UNHEALTHY` | 无响应或服务自报异常，不派发新任务 | 停止、重启 |
| `STOPPING` | 正在停止，进程尚未结束 | 停止（取消随后的重启）、强制终止 |
| `BACKOFF` | 异常退出，等待自动重启 | 启动（立即）、停止 |
| `FAILED` | 配置错误或反复崩溃，不再自动重启 | 启动、停止 |

- **自动重启**：没有要求停止而退出，不论退出码都算异常，依次等待 5、10、20、40、60 秒后重启，之后保持 60 秒。进程就绪并运行满 300 秒后，重新从 5 秒算起。
- **反复崩溃**：300 秒内第 5 次异常结束（含启动超时、无响应、任务卡死、标准错误文件过大）进入 `FAILED`。用户启动会清空计数。`FAILED` 时期望状态仍为运行，网关下次启动会再试一次；不想再试就点停止。
- **无响应**：服务每 5 秒上报心跳。30 秒没有心跳，或事件循环被占住超过 60 秒，标为 `UNHEALTHY`；持续 300 秒则强制重启。`self.health(...)` 上报的异常只显示，不会重启。
- **停止**：先通知服务有序退出，15 秒后仍未结束就终止它和全部子孙进程。
- **参数版本**：保存参数产生新版本，用户启动或重启后才生效。自动重启与网关重启沿用上次启动的版本。
- **与网关的关系**：网关就绪后逐个拉起期望运行的服务，间隔 1 秒；网关停止时一并停止，下次启动时恢复。`SAFE_MODE` 与恢复锁期间不启动服务，也不派发任务。

## 7. 任务何时执行

规则保存后立即生效，不重启进程，正在执行的运行不受影响，旧规则产生的等待项取消。时刻按网关的 `timezone` 计算，与服务何时启动无关。

每个任务最多一个在执行、一个在等待：

| 到点时的情况 | 定点、日终对账后 | 周期 | 立即运行 |
|---|---|---|---|
| 上次还在执行 | 等待，直到上次结束或超过启动截止时间 | 跳过 | 拒绝 |
| 已有等待项 | 取代它 | 跳过 | 拒绝 |
| 正在等待重试 | 取代重试 | 取代重试 | 取代重试 |
| 同服务并行数已满，或服务暂时不可用 | 等到启动截止时间 | 最多等到自己的下一时刻 | 并行数已满时等待；服务未运行时拒绝 |
| 服务为 `FAILED` | 跳过 | 跳过 | 拒绝 |

- **补跑**：网关没有运行而错过的时刻，恢复后每个任务最多补一个，且必须仍在启动截止时间内；有定点取最近的定点，否则取最近的周期时刻。其余记为错过。
- **不补跑**：服务被停止、任务被停用或定时被暂停期间的时刻，既不执行也没有记录；恢复备份并解锁之前的时刻也不执行。
- **重试**：`FAILED`、`TIMED_OUT` 和不是用户停止造成的 `INTERRUPTED` 才重试。截止时间从预定的重试时间重新计算。手动运行不重试。`run.slot` 保持不变，`run.attempt` 加一。
- **每个时刻最多自动开始一次**：先写记录再通知服务。通知 15 秒内没有开始就作废，记为跳过（`dispatch_timeout`）。

任务设置：

| 设置 | 范围 | 默认 |
|---|---|---|
| `timeout_s` 执行超时 | 10～86400 | 1800 |
| `start_deadline_s` 启动截止时间 | 60～86400 | 600 |
| `max_attempts` 尝试次数 | 1～5 | 1（不重试） |
| `retry_interval_s` 重试间隔 | 1～86400 | 60 |

`retry_interval_s` 是任务失败后的重试间隔，与主机配置中进程重启用的 `worker_runner.backoff_s` 无关。

### 运行记录中的原因

| 原因 | 含义 |
|---|---|
| `missed` | 网关没有运行而错过 |
| `busy`、`already_queued`、`parallel_limit` | 上次未完成；已有等待项；并行数已满 |
| `superseded` | 被新的时刻或手动运行取代 |
| `calendar_unknown` | 截止时间落在启动后等待首次日历同步的期间，仍不知道当天是否开市 |
| `service_unavailable`、`service_failed` | 服务未就绪；服务为 `FAILED` |
| `dispatch_timeout`、`not_dispatched` | 服务没有在限期内开始；网关没有在截止时间前派发（例如记录暂时写不进去） |
| `rule_changed`、`task_disabled`、`sched_paused`、`task_missing` | 规则已修改；任务已停用；定时已暂停；代码中已没有该任务 |
| `user_cancel`、`cancelled_before_start`、`timeout` | 用户取消；开始前已取消；执行超时 |
| `service_stopped`、`service_restarted`、`service_crashed` | 用户停止服务；用户重启服务；进程异常退出 |
| `service_unresponsive`、`service_task_stuck`、`service_stderr_flood` | 网关因无响应、某个任务卡死或标准错误文件过大而重启服务 |
| `gateway_stopped`、`gateway_crashed`、`restored` | 网关停止；网关异常退出；来自恢复的备份 |

同一天内连续、原因相同且没有经过等待的跳过合并为一条，带次数与最近时刻。每个任务保留最近 2000 条且不超过 30 天，最近一次成功与失败始终保留。

## 8. 交易日历

`days="trading"` 与 `"closed"` 依赖交易日历。日历自动维护，不需要配置，也不需要每年更新。按以下顺序判断：

1. 周末休市。
2. 深交所官网公布的日历（沪深北休市安排相同），同步后保存在网关数据库中，重启和断网时仍可用。
3. 所在月份没有同步过时，向券商查询当天。查询只能确认已经开市的日子，因此节假日会一直未知。

网关启动后先读取当月，再补齐当年；11 月起同时读取次年，未公布则次日再试。每天 06:00 重新读取当月，以跟上临时休市。内容不完整或明显不合理时不采用，保留已有日历。深交所读取失败时，改用港交所官网的沪深港通交易日历（CSV）补齐缺少的月份，不覆盖已有月份。失败后每小时重试深交所，当月也没有时每 5 分钟重试。同步需要网关主机能直接访问 `https://www.szse.cn` 或 `https://www.hkex.com.hk`（不支持代理）；都不能访问时退回第 3 步。环境变量 `QGW_CALENDAR_SYNC=off` 可关闭同步。

**到点时仍不知道是否开市，按交易日处理**：`"trading"` 的任务照常执行，`"closed"` 的不执行，两者不会同时执行，日志中有一条说明；页面与预览仍显示未知。日终对账后的任务同样如此。网关刚启动时最多等待首次同步 30 秒，期间到点的任务显示为等待交易日历。因此有外部影响的任务（如推送）须能承受在节假日多执行一次。

这一放宽只针对后台任务。日历未知时，共享账户或启用了 `session_guard` 的下单仍会被拒绝，账日不推进，策略也不自动恢复。

> **升级**：配置项 `calendar.closed_days` 与 `calendar.open_days` 已移除。升级前须从 `gateway.yaml` 中删除，否则网关会因未知字段拒绝启动。

手动运行不受日历限制。

## 9. 主机配置

`gateway.yaml` 的 `worker_runner` 段可以整段省略，各项说明见 `config/gateway.example.yaml`：

| 配置 | 默认 |
|---|---|
| `enabled` | `auto`：内存数据库下不可用，其余可用 |
| `state_root`、`log_root` | 数据库所在目录下的 `worker_state`、`worker_logs` |
| `start_timeout_s`、`stop_grace_s` | 60、15 |
| `unresponsive_restart_s` | 300，0 表示不自动重启 |
| `backoff_s` | `[5, 10, 20, 40, 60]` |
| `crash_loop` | 300 秒内 5 次 |
| `log_segment_mb`、`log_max_segments`、`stderr_max_mb` | 10、20、200 |
| `runs_retention_days` | 30 |
| `env_allowlist` | `[]` |

服务只得到固定的基础环境变量，加上参数中引用或 `env_passthrough` 列出、且在 `env_allowlist` 中的变量。网关的令牌与口令不会传入。

日志按服务分目录，日期按网关时区划分。查看时再遮盖一次：先遮盖网关自身的口令，再遮盖传给该服务的变量值。每个服务的遮盖集合互相独立，因此 `DEBUG=1` 之类的短值不会影响其他日志。连接网关的口令及其派生形式，在网关与服务两侧都会遮盖。

## 10. 告警

| 告警 | 级别 | 何时产生 | 处理 |
|---|---|---|---|
| `WORKER_CRASHED` | WARNING | 异常结束，将自动重启 | 偶发可忽略；频繁时查看该服务的日志与启停历史 |
| `WORKER_FAILED` | CRITICAL | 进入 `FAILED` | 按原因修正参数、环境变量或代码，然后启动 |
| `WORKER_UNHEALTHY` | ERROR | 连续 60 秒 `UNHEALTHY` | 自报异常查外部依赖；无响应查是否有阻塞调用 |
| `WORKER_TASK_FAILED` | ERROR | 某时刻最后一次尝试失败，或重试没能开始 | 查看该次运行的日志；持续失败每 24 小时至多再告警一次 |
| `WORKER_TASK_SKIPPED` | WARNING | 定点时刻被跳过，或日历未知；每个任务每天至多一次 | 按原因调整时刻或截止时间 |
| `WORKER_TASK_MISSING` | WARNING | 代码中已没有该任务 | 确认是有意删除；配置与历史保留 |
| `WORKER_STORE_FAILED` | ERROR | 记录写不进数据库，或数据表不可用 | 检查磁盘空间与数据库；60 秒后自动重试，已完成的结果会补写 |
| `WORKER_RECOVERED` | INFO | 前述失败或异常恢复 | 无需处理；不受 Webhook 级别与冷却限制 |

用户取消、停用任务、修改规则或停止服务不会产生任务告警；服务 `FAILED` 期间也不逐次告警。每日自检摘要含期望运行与实际运行的服务数。

## 11. 页面与接口

### 页面

工作台左侧的「后台服务」（`/workers`）是列表，点进去是单个服务（`/workers/<服务标识>`）。列表每 4 秒、详情每 2 秒刷新一次，浏览器标签页不可见时暂停。时间都按网关的 `timezone` 显示。

| 标签 | 内容 |
|---|---|
| 任务 | 规则、下次触发、正在执行与等待的运行；立即运行、编辑、启用或停用 |
| 运行历史 | 按任务、状态、日期筛选；可打开某次运行的日志 |
| 日志 | 按级别、日期查看，或只看某次运行；可实时跟随 |
| 启停历史 | 每个进程的启动原因、参数版本与结束原因 |
| 参数 | 保存为新版本，启动或重启后生效 |

四种停止方式的影响范围不同，页面上悬停按钮或点击后的确认弹窗中有简要说明：

| 操作 | 影响 |
|---|---|
| 取消 | 只结束正在执行或等待的这一次，之后照常触发 |
| 停用 | 这一个任务不再自动触发 |
| 暂停定时 | 全部任务不再自动触发；进程继续运行，仍可手动运行 |
| 停止 | 结束进程，正在执行的任务被中断；确认前会列出这些任务 |

「强制终止」只在停止过程中出现。新建的服务是停止状态，任务全部停用。归档后不能再启动，标识也不能再次使用，历史与日志仍可查看。

**访问范围与内存**：列表与详情都显示参数中声明的账户和是否可下载历史数据，没有声明则不显示。修改后须重启服务才生效。内存是服务进程自身的常驻内存（Windows 上为工作集），随心跳每 5 秒更新，不含它启动的子进程；没有进程或读取不到时不显示。接口字段为 `gateway_access` 与 `rss_bytes`。

编辑规则时，时间按 24 小时制分别选择时与分。定点的「快捷」加入一个常用时刻；周期的「常用」会**替换**已有时段，「全天」即清空时段。预览中的次数与时刻由网关计算，与实际触发是同一套算法。标为「待确认」的时刻取决于当天是否开市。

### 接口

全部使用工作台的 Bearer 令牌。写接口只接受同源的 JSON 请求，拒绝未知字段；没有任何字段可以传入命令、路径或解释器。

| 方法与路径 | 说明 |
|---|---|
| `GET /api/v1/worker-entries` | `workers/` 中可用的入口、参数与任务定义，以及 `env_allowlist`。每次调用启动一个子进程 |
| `POST /api/v1/worker-schedule/preview` | 预览规则：`triggers`、可选 `timeout_s`。不保存任何内容 |
| `GET /api/v1/workers` | 全部服务，以及功能是否可用、当天的交易日历状态 |
| `POST /api/v1/workers` | 新建：`worker_id`、`entry`、`params`、`env_passthrough`、`display_name` |
| `GET /api/v1/workers/{worker_id}` | 单个服务 |
| `PUT /api/v1/workers/{worker_id}/params` | 保存参数：`base_rev`、`params`、`env_passthrough`、可选 `note` |
| `POST /api/v1/workers/{worker_id}/start` | 启动 |
| `POST /api/v1/workers/{worker_id}/stop` | 停止，须带 `expected_proc_id` |
| `POST /api/v1/workers/{worker_id}/restart` | 重启，须带 `expected_proc_id` |
| `POST /api/v1/workers/{worker_id}/kill` | 停止过程中强制终止，须带 `expected_proc_id` |
| `POST /api/v1/workers/{worker_id}/pause` | 暂停定时 |
| `POST /api/v1/workers/{worker_id}/resume` | 恢复定时 |
| `POST /api/v1/workers/{worker_id}/archive` | 归档已停止的服务 |
| `PUT /api/v1/workers/{worker_id}/tasks/{task}` | 修改任务：`base_version`，以及 `enabled` 或完整的 `settings`（第 7 节的任务设置加 `triggers`、`params`） |
| `POST /api/v1/workers/{worker_id}/tasks/{task}/run` | 立即运行 |
| `GET /api/v1/workers/{worker_id}/runs` | 运行历史：`task`、`state`（逗号分隔）、`day`（`YYYYMMDD`）、`limit`（至多 200）、`before` |
| `POST /api/v1/workers/{worker_id}/runs/{run_id}/cancel` | 取消一次运行 |
| `GET /api/v1/workers/{worker_id}/procs` | 启停历史：`limit`、`before` |
| `GET /api/v1/workers/{worker_id}/logs` | 日志：`stream`、`level`、`day`、`cursor`、`direction`、`limit`；带 `run_id` 时只返回该次运行，不能再加前三项 |
| `GET /api/v1/workers/{worker_id}/logs/stream` | 实时日志（SSE）：`stream`、`level`、`cursor` 或 `run_id` |

- **去重**：写请求可带 `request_id`，重复送达时返回第一次的结果。立即运行的 `request_id` 随运行记录保存，网关重启后仍然有效；其余保留 10 分钟。
- **并发修改**：`base_rev`、`base_version` 不是最新，或 `expected_proc_id` 不是当前进程时返回 `409`，`data.reason` 为 `stale_rev` 或 `stale_proc`。没有进程时 `expected_proc_id` 填 `null`。
- **限流**：同一服务每分钟最多 6 次写操作，全部服务合计 30 次，超过返回 `429`。预览不计入。
- **翻页**：把返回的 `next_before` 作为下一页的 `before`，为 `null` 表示没有更早的记录。翻页期间产生的新记录不影响后面的页。
- **实时日志**：全部服务最多 4 路，每个服务最多 2 路，与策略日志分别计数。网关停止时流以 `end` 事件结束；按 `run_id` 跟随时，该次运行结束且日志发完后结束。
- **审计**：每项修改写入 `audit_log`，动作以 `WORKER_` 开头；参数与任务的修改包含前后内容。密钥只以 `${ENV:名称}` 出现。

## 12. 内置服务

### 策略状态库备份（`workers.maintenance:StateBackup`）

定时备份策略的 `state.db`。参数为策略标识、`strategy_runner.state_root`、备份目录与保留份数，默认建议每天 16:30 执行。恢复步骤见 [strategy-runtime.md](strategy-runtime.md) §4.3。

### 信用账户高利率合约巡检（`workers.credit_rate_watch:CreditRateWatch`）

逐个查询信用账户的未了结合约，年利率**严格高于**阈值的逐笔通知。**通知系统尚未接入，目前以 WARNING 日志代替**，日志以「[通知占位，待接入通知系统]」开头，含账户、合约编号、证券、年利率、未还本金与未还利息。

| 参数 | 说明 |
|---|---|
| `gateway_access.accounts` | 要巡检的信用账户，从网关的信用账户中选择 |
| `gateway_access.allow_download` | 不需要，页面不显示并固定为 `false` |
| `min_year_rate` | 年利率阈值，小数，0～1，默认 `0.05`（5%） |

使用步骤：在 `/workers` 新建服务并选择该入口，选择账户，启动；再编辑任务「检查合约年利率」，确认触发规则并启用。默认建议为交易日 15:45，可以改成多个定点、周期或日终对账后。该查询不受可下单时段限制。

- 运行结果的数据含 `accounts_checked`、`total_compacts`、`high_rate_count`、`high_rate_compacts`（至多列出 40 笔，日志中是全部）、`unknown_rate_count` 与 `failed_accounts`。
- 某个账户查询失败或不是信用账户时，其余账户照常检查，本次运行记为失败。
- 券商没有给出年利率，或给出的值不在 0～1 之间时，不通知，但计入 `unknown_rate_count` 并写一条警告。
- 网关把年利率四舍五入到 0.01%，因此实际为 5.004% 的合约按 5.00% 处理，不会通知。
- 每次运行都会通知全部符合条件的合约，不记录哪些已经通知过。

## 13. 升级前检查 `wk_` 策略

`wk_`（不区分大小写）现在保留给后台服务，不能再新建以它开头的策略。

- **数据库中已有的 `wk_` 策略**照常启动、连接与编辑，不受后台服务的限制。只是同名的后台服务不能访问网关，例如有策略 `wk_sync` 时的服务 `sync`，已归档的策略也算。可用下面的语句检查：

  ```sql
  SELECT sid, state FROM strategy_configs WHERE sid_norm LIKE 'wk\_%' ESCAPE '\';
  ```

- **`gateway.yaml` 中仍写着 `strategies.wk_*`**：如果这份内容还没有导入过数据库，新版本会拒绝启动。升级前先用旧版本启动一次完成导入，或改名。已经导入过且内容未变的不再校验，建议直接从 YAML 中删除。
