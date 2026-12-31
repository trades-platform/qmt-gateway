# 后台服务开发说明

后台服务是由网关拉起的常驻进程，用来做数据同步、报表、备份这类**不交易**的工作。代码放在仓库的 `workers/`，每个文件可以有一个或多个服务。服务与网关使用同一系统用户，独立进程只隔离故障，不是安全沙箱，合入前须经代码审查。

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

### `run.slot`：该处理哪一天的数据

`run.slot` 是**计划时刻**，带网关时区。补跑、排队和重试都会让实际开始时间晚于计划，甚至跨过零点，所以数据日期应取自 `run.slot`，不要用当前时间。手动运行没有计划时刻，值为 `None`，任务要自行决定默认日期。

`run.attempt` 是第几次尝试，`run.catch_up` 表示是否补跑。开启重试的任务必须可以安全地重复执行。

### 参数与密钥

- 服务参数继承 `Params`，赋给类属性 `Params`；任务参数写在 `@task(params=...)`，通过 `run.params` 读取。标题和取值范围用 `msgspec.Meta` 声明。
- 密钥字段的类型写 `SecretRef`，只能放在参数的顶层，配置时只能填 `${ENV:名称}`。变量值须不少于 8 个字符，否则拒绝启动。
- 日志和上报内容会遮盖传入的环境变量值，但**少于 8 个字符的值不遮盖**，因此不要用短密钥。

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
