# 北向黄金向量（`northbound/`）

由 `tools/gen_golden_vectors.py` 确定性生成（`uv run python tools/gen_golden_vectors.py`，重复运行无差异），
是 `qgw-nb/1` 北向线协议（doc/design.md §20.8–§20.9，设计 D2/D4/D9/D17/D18）的语言中立回归基线。
任何改变本目录内容的修改都必须同时提交重新生成的文件，并按协议版本规则评审。

目录内容（括号内为比对方式）：

- `frames/<name>.json` + `frames/<name>.msgpack`（**结构比对**）：会话期消息成对样本——事件帧
  （`ack`/`order_update`/`trade`，含 `own`/`pseq`）、`quote`、`account_status`、`replay_done`、`resync`、
  双向 `hb`、全部 `bye` 组合、26 个 RPC 方法各一对 `rpc_req`/`rpc_resp`、截断的 `cancel_all`、
  服务端发起的 `sys.ping` 与典型错误应答。
- `handshake/<name>.json`（严格解码 + 结构比对）：握手帧 JSON 正向样本（`challenge`/`hello`/`hello_ack`/
  `auth_fail` 及其错误 `data` 形状）；`hello.proof` 与 `hello_ack.server_proof` 是 `nb_auth_vectors.json`
  基准用例的真实值。
- `handshake/neg_*`（必须得到 `E_BAD_FRAME`）：MessagePack 编码的握手帧、任意深度重复键、嵌套深度 33。
- `manifest.json`：每个帧样本的方向、`t`/`m`、`p` 与 `e.data` 对应的 schema `$defs` 名称与期望结果。
- `nb_auth_vectors.json`（**逐字节**）：握手转录 `T_c`/`T_s`、`params`、`K`、`proof`/`server_proof`——
  全部转录字段单点变异、`null`≡省略、空纪元、`-1`/`-2` 游标、两个合成通道绑定候选、base64url 正负例。
- `ws_vectors.json`（**逐字节**）：RFC 6455 示例帧（掩码、分片、控制帧、126/127 长度头）、关闭帧、
  `Sec-WebSocket-Accept` 与 101 响应。
- `nb_wire.schema.json`（文件逐字节）：全部北向线上类型的 JSON Schema（draft 2020-12）。

## 比对方式

- **逐字节**：转录、HMAC 证明、base64url 文本、WebSocket 成帧与 Accept 不允许任何实现差异；以十六进制
  （`*_hex`）或无填充 base64url 给出。独立实现必须按 `inputs` 重算并与 `outputs` 完全相等。
- **结构比对**：常规 map 帧（JSON 与 MessagePack）按解码后的结构比较——键集合与取值相同即通过，不要求键序、
  空白或 MessagePack 整数宽度相同。同名 `.json` 与 `.msgpack` 解码结果必须相等。接收方忽略未知字段；
  带默认值的键可省略（`omit_defaults`），`null` 与省略在 schema 标注为可空的键上等价。
- **严格解码**：Gateway 对北向入站帧（握手与会话期）拒绝任意深度的重复键与超过 32 层的嵌套（顶层信封 map
  计 1 层）；握手帧只接受 JSON。

## `nb_auth_vectors.json` 用法

每个 `cases[i]` 给出 `inputs`（口令、`challenge.p`、客户端所见 `cb_data_hex`、去掉 `proof` 的 `hello.p`
原文——键缺失表示省略、`null` 表示显式 `null`——以及去掉 `server_proof` 的 `hello_ack.p`）与 `outputs`
（`key_hex`、`params`、`t_c_hex`、`proof`、`t_s_hex`、`server_proof`）。`expect` 说明该用例与基准的关系
（`equals_base`、`differs_from_base:<输出字段>` 等，见文件内 `expect_legend`）。`cb_candidates` 给出服务端
两个候选指纹与客户端分别看到 A/B/C 时的匹配下标（`-1` 表示失败）与绑定到匹配候选的 `server_proof`。
`b64url_32` 的负例（非零尾比特、长度、填充、标准字母表、16 字节随机数、空白）必须被拒绝。
全部通道绑定字节都是合成值（固定标签的 SHA-256），本目录不含任何证书或私钥。

## `nb_wire.schema.json` 用法

- `$defs`：每个北向 DTO 及其嵌套复用的领域类型；`properties` 给出键与类型，`required` 为必填键，
  `default` 为省略时的取值，可空键为 `anyOf [..., {"type": "null"}]`，整数上下界为 `minimum`/`maximum`，
  值域为 `enum`。
- `x-qgw-methods`：方法名 → `params`/`result` 的 `$ref`（26 个方法，与 `northbound/rpc.py` 方法表一致）。
- `x-qgw-messages`：消息类型 → `p` 的 `$ref`（`hb.server`/`hb.client` 区分方向；`null` 表示无 `p`；
  `rpc_req`/`rpc_resp` 的 `p` 见 `x-qgw-methods`）。
- `x-qgw-envelope`：信封级约束（`rpc_req` 的 `id ∈ [1, 2^53-1]` 与 `m`）。
- `x-qgw-error-data`：错误码 → `e.data` 的 `$ref`；未列出的错误码不带 `data`。
- 正则以 `$(?!\\n)` 结尾：Python 的 `$` 也匹配结尾换行之前的位置，后行断言堵住该缺口；在 ECMA-262 正则中
  它是空操作。`EventRecordDTO.payload` 为 `{}`（任意 JSON 值），按同级 `type` 解释为 `AckPayload`、
  `OrderSnapshot` 或 `TradeReport`。
