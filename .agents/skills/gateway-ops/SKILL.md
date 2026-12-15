---
name: gateway-ops
description: qmt-gateway 本地运维:启动 gateway(Web workbench + 核心一体)、构建/部署 QMT agent singlefile、以及 agent 连不上的排查。当用户要求"启动 gateway / 起 gateway / 打开 workbench / 重新打包 agent / 生成 singlefile / agent 连不上 / QMT 连接报错"时使用,也包括"gateway 起不来 / 重启或停掉 gateway / agent 掉线 / 被封禁 / 端口被占";English requests 同样适用,如 "start / restart / stop the gateway"、"open the workbench"、"rebuild the agent bundle"、"agent offline or not connecting"、"port in use"。
---

# qmt-gateway 本地运维

## 配置文件(只有三份,全部在 local/;`.gitignore` 的 `/local/` 保证它们不进版本库)

| 文件 | 作用 |
|---|---|
| `local/gateway.yaml` | gateway 配置:监听、agents(经 `${ENV:VAR}` 引 token)、accounts、风控 |
| `local/agent.json` | **agent 配置唯一权威**(token + accounts + 运行参数);gateway 的 token env 和 singlefile 的 `--inline-config` 都从这里取 |
| `local/web_token.txt` | workbench 登录 token(QGW_WEB_TOKEN),固定复用 |

日志与排障证据:

- gateway 侧: `local/logs/gateway.log`(JSONL)。
- agent 侧、agent 在线:经 workbench 拉它的内存日志(`sys.logs`,命令见"启动后验证")。环形缓冲在 agent 进程里,断线期间攒下的失败记录在它重新连上之后仍然读得到,适合事后补看。
- agent 侧、agent 连不上:没有链路就拉不到,只剩 QMT 控制台输出(`log_console_level` 及以上)。`log_dir` 为空时 agent 不写日志文件(当前 `local/agent.json` 就是空的,`log_mode` 为 `memory`),所以 `local/agent_logs/` 里不会有新内容;想留档就把它设成绝对路径(相对路径按 QMT 进程的 cwd 解析),再重建 singlefile。

`dist/` 只放构建产物(`qmt_agent_singlefile.py`),**不放任何配置副本**;含 token 的产物永不提交、不发截图/外部。

## 启动 gateway(qmt-gateway-web 单进程 = 核心 + Web workbench)

准备(仅首次,或 pull 改了 `pyproject.toml` / `uv.lock` 之后):

```bash
uv sync --extra web   # 要用 zmq 端点时加 --extra nb-zmq
```

启动:

```bash
QGW_WEB_TOKEN=$(cat local/web_token.txt) \
QGW_AGENT_HTSC01_TOKEN=$(python -c "import json;print(json.load(open('local/agent.json', encoding='utf-8-sig'))['auth_token'])") \
  uv run --no-sync qmt-gateway-web -c local/gateway.yaml --port 8780
```

- token 环境变量名以 `local/gateway.yaml` 里 `agents.<id>.auth_token: "${ENV:VAR}"` 引用的为准,每个 agent 一个。
- workbench: `http://127.0.0.1:8780/#token=<QGW_WEB_TOKEN 的值>`;agent 南向监听端点见 gateway.yaml `agent_listen.endpoints`。
- 启动和打包命令一律带 `--no-sync`:`uv run` 默认会把 venv 同步成命令行上列出的 extras,`uv run --extra web` 会顺手卸载 `pyzmq`,不带 `--extra` 则连 fastapi/uvicorn 一起卸掉。启动和打包都不该改环境,同步只放在上面的准备步骤里。
- 读 `local/agent.json` 要带 `encoding='utf-8-sig'`,与 `tools/package_agent.py` 一致:文件带 BOM 时两边必须同成同败,否则 singlefile 建得出、gateway 却读不到 token,只报一句误导人的 `auth_token for agent htsc-01 must be >= 32 chars`。
- 这是前台常驻进程:用 shell 工具的后台模式启动,不要在前台等它退出。启动成功的标志是 `local/logs/gateway.log` 新出现一行 `qmt-gateway listening on`。
- 前端是否过期: `find web/src -newer web/dist/index.html -type f | head -1`,有输出或 `web/dist` 不存在就构建 `npm --prefix web ci && npm --prefix web run build`。gateway 只在启动时决定挂不挂静态目录:从"没构建"到"构建好"要重启 gateway,之后的重建刷新浏览器即可。

**禁止** 同时运行 `uv run python -m qmt_gateway`:那是无 Web 的核心单进程,与 qmt-gateway-web 抢 `local/gateway.db.lock`,后启动的 exit 报 "database is in use by another gateway or tool"。

## 停止 / 重启 gateway

```bash
netstat -ano | grep -E ":(8780|7101)\s.*LISTENING"   # 取 PID,两个端口是同一个进程
taskkill //PID <PID> //F                             # Git Bash 里必须双斜杠,单斜杠会被改写成路径
```

- 杀的一定是监听端口上的那个 PID:它是真正干活的子进程,上面还有启动器包装层;只杀包装层会留下孤儿进程,继续占着 `local/gateway.db.lock` 和端口。
- 能操作它的终端时 Ctrl+C 更好(SIGINT 走优雅停机)。`taskkill /F` 是强杀:数据库是 SQLite WAL,锁随进程消失,之后可以直接启动。
- 旧进程没停就启动新的,新的会 exit 2 报 `database is in use by another gateway or tool`。

## 构建 QMT agent singlefile

```bash
uv run --no-sync python tools/package_agent.py --single-file \
  --inline-config local/agent.json \
  -o dist/qmt_agent_singlefile.py
```

部署前静态校验(无需启动 QMT):

```bash
uv run --no-sync python tools/verify_singlefile.py
```

- 静态解析产物(不执行、不打印 token),核对内嵌 `INLINE_CONFIG`、`local/agent.json` 一致性、`local/gateway.yaml` 账号集合与监听端点匹配以及 `bundle_sha` 代码指纹;确认输出 `RESULT: OK` 后再复制到 QMT 运行。
- 生成物内嵌完整 INLINE_CONFIG(token、accounts),QMT 策略编辑器粘贴整个文件,`CONFIG_PATH` 保持 `None`。
- 是否过期: `find qmt_agent -name "*.py" -newer dist/qmt_agent_singlefile.py | head -1`,有输出就该重建。pull 了 gateway/qmt_agent 新代码后需重建,并在 QMT 里重新粘贴、重跑策略(旧内嵌代码可能与新网关 wire 协议不兼容,典型报错 `E_UNSUPPORTED_VERSION`)。

## 多账号 / 多终端模型

- **一个 QMT 终端 = 一个 agent = 一份 agent 配置 = 一次粘贴**。单终端多账号(如同机 STOCK + CREDIT 信用账户)不需要多个 singlefile:一份 `local/agent.json` 的 `accounts` 数组列全部账号,构建一份 singlefile;`local/gateway.yaml` 的 `accounts:` 逐账号登记(条目名自取,`broker_account_id` + `account_type` + 所属 `agent_id` 必须与 agent 上报完全一致,见原则 2)。
- **多个 QMT 终端 / 多个券商**:每个终端一套独立 agent 配置 —— 不同的 `agent_id` **和**不同的 `auth_token`(gateway 启动即拒绝重复 token;两个终端粘同一份 singlefile 就是同一个 agent_id,gateway 只认先连上的实例,后注册的会被拒 `E_DUPLICATE_AGENT_INSTANCE`、每 30s 重试一次,一直上不了线)。落地方式:默认终端沿用 `local/agent.json`,其余终端每家一份 `local/agent-<id>.json` 各建各的 singlefile;`gateway.yaml` 的 `agents:` 每个条目各引一个 `${ENV:VAR}`,`accounts:` 逐条登记。校验其余终端产物时显式传入产物路径与配置: `uv run --no-sync python tools/verify_singlefile.py dist/qmt_agent_<id>_singlefile.py --agent-config local/agent-<id>.json`。
- 账号一致性(原则 2)对每个 agent 分别成立:某终端多报/漏报账号,只影响它自己的注册。

## 注意事项(一致性三原则)

1. **token 一致**:gateway 的 env token、`local/agent.json`、QMT 内嵌 INLINE_CONFIG 三处同源(都派生自 `local/agent.json`)。不一致 → 认证失败 → 5 次触发 `AUTH_FAIL_BAN` 封 IP → agent 侧循环 `WinError 10053/10054`。换 token 时三处一起换。
2. **账号一致**:`local/gateway.yaml` 的 `accounts:` 与 `local/agent.json` 的 `accounts` 逐账号完全一致(agent 上报集合须精确匹配)。不一致 → register 被拒 `E_FORBIDDEN: reported account set does not match configuration`,该错误**不计入封禁**,gateway 日志安静、agent 却一直 OFFLINE,最难发现。
3. **改 `local/agent.json` 后三处同步**:重启 gateway + 重建 singlefile + QMT 重新粘贴重跑。QMT 内嵌的旧 token/旧账号不会自动更新。

## 启动后验证

```bash
TOKEN=$(cat local/web_token.txt)
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8780/api/v1/health; echo   # ok:true 且 agents_connected == agents_total
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8780/api/v1/agents; echo   # agent ONLINE, 各账号 READY
# 排障时看 agent 侧的内存日志(agent 须在线)。curl 不补换行,所以上面每条后面跟了个 echo。
# 记录格式是 [seq, ts_us, level, logger, message],这里压成"时间 级别 消息"一行:
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"probe":"sys.logs","agent_id":"htsc-01","params":{"limit":100,"min_level":"WARNING"}}' \
  http://127.0.0.1:8780/api/v1/workbench/probe \
  | python -c "import json,sys,datetime;sys.stdout.reconfigure(encoding='utf-8',errors='replace');[print(datetime.datetime.fromtimestamp(r[1]/1e6).strftime('%H:%M:%S'),r[2],r[4]) for r in json.loads(sys.stdin.buffer.read().decode('utf-8'))['result']['records']]"
```

启动后先等约 10s 再验证:agent 重连的退避上限约 5s,刚启动就查会把正常状态误读成 OFFLINE。agent 掉线后自动重连,修好配置重启 gateway 即可,无需动 QMT 侧(QMT 侧只在 token/账号/代码变更时才需要重新粘贴)。

## 排查对照表

| 症状 | 根因 | 处理 |
|---|---|---|
| 启动即退出 exit 2,`missing env ..._TOKEN` | 未导出 gateway.yaml 引用的 agent token env | 按上面命令导出 |
| `database is in use by another gateway or tool` | 另一个 gateway 进程(偶尔是 `tools/rotate_seq_epoch.py`)占着 `local/gateway.db.lock` | 按"停止 / 重启 gateway"先停掉旧进程 |
| gateway 日志出现 `ALERT AUTH_FAIL_BAN`,QMT 侧循环 `WinError 10053/10054`(`sys.logs` 里看得到) | token 不一致(见原则 1)。`AUTH_FAIL_BAN` 到第 5 次失败才报一条,之后约每 5 分钟一条,前 4 次完全静默:日志里没有它不能排除 token 问题 | 统一 token;重启 gateway 清内存封禁(封禁为内存态) |
| 日志安静、agent 一直 OFFLINE、无 AUTH_FAIL | 账号集不一致(见原则 2)。gateway 不记这条拒绝,但 agent 侧控制台会打出 `auth_fail from gateway: {'code': 'E_FORBIDDEN', 'msg': 'reported account set does not match configuration', ...}` | 看那行里的 `missing` / `unexpected`,对齐 `local/gateway.yaml` 与 `local/agent.json` 的 accounts |
| workbench 端口无法访问 | 只起了无 Web 的核心进程,或 web 进程没起 | 用 qmt-gateway-web 启动;`netstat -ano` 确认端口 LISTENING |
| `AGENT_OFFLINE (eof)` | agent 那一侧先关闭了连接:QMT 策略被停止或重跑 | QMT 控制台确认策略是否还在跑;人为重跑属正常 |
| `AGENT_OFFLINE (hb_timeout)`,之前有 `heartbeat timeout` | TCP 没断,但 agent 5s 内没有任何帧:agent 的 pump 没在跑(策略被暂停、QMT 主线程繁忙等) | 看 QMT 侧状态;恢复后自动重连 |
| 连上又掉并反复,随后约 60s 被拒 `E_AGENT_QUARANTINED`;日志有 CRITICAL `AGENT_FLAPPING` | 抖动隔离:30s 内 3 次带顶替的注册(例如连续快速重跑策略) | 等 60s 自动解除,期间不要反复重跑 |
| TCP 链路注册后很快(≤60s)断开并反复;日志有 ERROR `AGENT_LINK_CHURN`,之后约 5 分钟内短命链路的掉线不再报 `AGENT_OFFLINE` | 链路抖动(180s 内 4 次)。网关怀疑是 QMT 掐断了策略的外连 TCP | 按 `AGENT_LINK_CHURN` 告警里的 hint 处理;冷却期内日志安静不代表没事 |

诊断技巧:探针验证 gateway 侧 credential —— 用 `local/agent.json` 的 token/账号向 `agent_listen` 的 tcp 端点发 register 帧(TCP 帧格式:**4 字节大端长度前缀 + JSON envelope**,裸 JSON 会被当成非法长度直接断开;DTO 见 `src/qmt_gateway/protocol/dto.py`,编码见 `protocol/codec.py`)。

探针的规矩(违反会把真实 agent 一起封掉):失败计数按 IP 算,不豁免 127.0.0.1,而真实 agent 也从这个地址连入,60s 内满 5 次就封 300s。计入失败的是 token 错,以及"连上后 3s(`auth_timeout_ms`)内没发出 register 帧"。所以每分钟最多试 4 次,每次连上立刻发完整帧,不要用交互式 `telnet` / `nc` 挂着。`instance_id` 必须用临时值:复用在线实例的 `instance_id` 会把真实 agent 顶下线。

读返回:`E_AUTH_FAILED` = token 错(计一次失败)。`E_FORBIDDEN` 看 `msg`:`reported account set does not match configuration` 是账号集不一致(差异在 `data.missing` / `data.unexpected`),`unknown agent_id or provider mismatch` 是 agent_id 或 provider 配错。`E_DUPLICATE_AGENT_INSTANCE` 说明 token、账号全对,只是真实 agent 已在线:它在线时正常拿到的就是这条而不是 `register_ack`,gateway 同时会记一条 CRITICAL `AGENT_DUPLICATE`,属预期。`register_ack` = 全对,且当前没有在线实例。
