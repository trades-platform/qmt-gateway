/* QMT 柜台码值与领域枚举 → 中文 + 语义色（零 React/DOM 依赖）。
 * 码值核自 qmt_agent/constants.py、domain/enums.py、core/reconciler.py、qmt_agent/{methods,downloader}.py。 */

import type { GuardId, LoopBiz, LoopView, ProbeId, StageId } from "../api/types";

export type Tone = "up" | "down" | "ok" | "warn" | "danger" | "accent" | "muted" | "unknown";

export interface EnumMeta {
  label: string;
  tone: Tone;
}

export type EnumTable = Readonly<Record<string, EnumMeta>>;

export interface EnumHit {
  label: string;
  tone: Tone;
  /** 悬停溯源：原始码值 */
  title: string;
  known: boolean;
}

/** 码值 → 中文。命中返回映射；未命中返回 `${prefix}(${raw})` + unknown 色，原值绝不吞掉。 */
export function enumZh(table: EnumTable, raw: unknown, prefix = "未知"): EnumHit {
  if (raw === null || raw === undefined || raw === "") return { label: "--", tone: "muted", title: "", known: false };
  const key = String(raw);
  const hit = table[key];
  if (hit) return { label: hit.label, tone: hit.tone, title: key, known: true };
  return { label: `${prefix}(${key})`, tone: "unknown", title: key, known: false };
}

/** QMT 柜台委托状态（constants.py STATUS_* 48..57）。 */
export const QMT_ORDER_STATUS: EnumTable = {
  "48": { label: "未报", tone: "muted" },
  "49": { label: "待报", tone: "muted" },
  "50": { label: "已报", tone: "accent" },
  "51": { label: "已报待撤", tone: "warn" },
  "52": { label: "部成待撤", tone: "warn" },
  "53": { label: "部撤", tone: "muted" },
  "54": { label: "已撤", tone: "muted" },
  "55": { label: "部成", tone: "accent" },
  "56": { label: "已成", tone: "ok" },
  "57": { label: "废单", tone: "danger" },
};

/** 未终态柜台状态码（筛选芯片「未终态」）。 */
export const QMT_STATUS_OPEN = ["48", "49", "50", "51", "52", "55"] as const;

/** QMT 委托操作码（constants.py OP_* 23..34）。 */
export const QMT_OP_TYPE: EnumTable = {
  "23": { label: "买入", tone: "up" },
  "24": { label: "卖出", tone: "down" },
  "27": { label: "融资买入", tone: "up" },
  "28": { label: "融券卖出", tone: "down" },
  "29": { label: "买券还券", tone: "up" },
  "30": { label: "直接还券", tone: "muted" },
  "31": { label: "卖券还款", tone: "down" },
  "32": { label: "直接还款", tone: "muted" },
  "33": { label: "担保品买入", tone: "up" },
  "34": { label: "担保品卖出", tone: "down" },
};

/** QMT 报价类型（constants.py PR_* 与 enums.PriceType 名称双键）。 */
export const QMT_PRICE_TYPE: EnumTable = {
  "5": { label: "最新价", tone: "muted" },
  "11": { label: "限价", tone: "muted" },
  "42": { label: "上交五档即成剩撤", tone: "muted" },
  "43": { label: "上交五档剩转限", tone: "muted" },
  "44": { label: "对手方最优", tone: "muted" },
  "45": { label: "本方最优", tone: "muted" },
  "46": { label: "深交即成剩撤", tone: "muted" },
  "47": { label: "深交五档即成剩撤", tone: "muted" },
  "48": { label: "深交全成或撤", tone: "muted" },
  LATEST: { label: "最新价", tone: "muted" },
  LIMIT: { label: "限价", tone: "muted" },
  SH_BEST5_IOC: { label: "上交五档即成剩撤", tone: "muted" },
  SH_BEST5_TO_LIMIT: { label: "上交五档剩转限", tone: "muted" },
  COUNTER_BEST: { label: "对手方最优", tone: "muted" },
  OWN_BEST: { label: "本方最优", tone: "muted" },
  SZ_IOC: { label: "深交即成剩撤", tone: "muted" },
  SZ_BEST5_IOC: { label: "深交五档即成剩撤", tone: "muted" },
  SZ_FOK: { label: "深交全成或撤", tone: "muted" },
};

export const SIDE: EnumTable = {
  BUY: { label: "买", tone: "up" },
  SELL: { label: "卖", tone: "down" },
  NONE: { label: "无", tone: "muted" },
};

export const ACCOUNT_TYPE: EnumTable = {
  STOCK: { label: "普通账户", tone: "muted" },
  CREDIT: { label: "两融账户", tone: "accent" },
};

export const DEBT_KIND: EnumTable = {
  FIN: { label: "融资", tone: "accent" },
  SLO: { label: "融券", tone: "warn" },
  "0": { label: "融资", tone: "accent" },
  "1": { label: "融券", tone: "warn" },
  "48": { label: "融资", tone: "accent" },
  "49": { label: "融券", tone: "warn" },
};

/** 两融合约展期状态 m_eCompactRenewalStatus（官方 get_unclosed_compacts 文档 48..54）；与合约状态无关，绝不参与了结判定。 */
export const QMT_COMPACT_RENEWAL_STATUS: EnumTable = {
  "48": { label: "可申请", tone: "muted" },
  "49": { label: "已申请", tone: "accent" },
  "50": { label: "审批通过", tone: "ok" },
  "51": { label: "审批不通过", tone: "danger" },
  "52": { label: "不可申请", tone: "warn" },
  "53": { label: "已执行", tone: "ok" },
  "54": { label: "已取消", tone: "muted" },
};

export const INSTRUMENT_CLASS: EnumTable = {
  MAIN: { label: "主板", tone: "muted" },
  STAR: { label: "科创板", tone: "accent" },
  GEM: { label: "创业板", tone: "accent" },
  ETF: { label: "ETF", tone: "muted" },
  CB: { label: "可转债", tone: "warn" },
};

export const EXCHANGE: EnumTable = {
  SH: { label: "上交所", tone: "muted" },
  SZ: { label: "深交所", tone: "muted" },
  BJ: { label: "北交所", tone: "muted" },
};

/** 领域订单状态（enums.OrderState，10 态）。 */
export const ORDER_STATE: EnumTable = {
  SUBMITTING: { label: "提交中", tone: "muted" },
  SUBMITTED: { label: "已报送", tone: "accent" },
  ACCEPTED: { label: "已受理", tone: "accent" },
  PARTIALLY_FILLED: { label: "部分成交", tone: "warn" },
  CANCEL_PENDING: { label: "待撤单", tone: "warn" },
  UNKNOWN: { label: "未知悬空", tone: "unknown" },
  FILLED: { label: "全部成交", tone: "ok" },
  CANCELLED: { label: "已撤单", tone: "muted" },
  REJECTED: { label: "已拒单", tone: "danger" },
  EXPIRED: { label: "已过期", tone: "muted" },
};

/** 领域委托业务（enums.OrderBiz）。 */
export const ORDER_BIZ: EnumTable = {
  BUY: { label: "买入", tone: "up" },
  SELL: { label: "卖出", tone: "down" },
  COLLATERAL_BUY: { label: "担保品买入", tone: "up" },
  COLLATERAL_SELL: { label: "担保品卖出", tone: "down" },
  MARGIN_BUY: { label: "融资买入", tone: "up" },
  SHORT_SELL: { label: "融券卖出", tone: "down" },
  SELL_TO_REPAY: { label: "卖券还款", tone: "down" },
  BUY_TO_RETURN: { label: "买券还券", tone: "up" },
  RETURN_STOCK: { label: "直接还券", tone: "muted" },
  DIRECT_REPAY: { label: "直接还款", tone: "muted" },
};

/** 领域报价方式（enums.PriceType）。 */
export const PRICE_TYPE: EnumTable = {
  LIMIT: { label: "限价", tone: "muted" },
  LATEST: { label: "最新价", tone: "muted" },
  SH_BEST5_IOC: { label: "五档即成剩撤", tone: "muted" },
  SH_BEST5_TO_LIMIT: { label: "五档即成剩转限价", tone: "muted" },
  COUNTER_BEST: { label: "对手方最优", tone: "muted" },
  OWN_BEST: { label: "本方最优", tone: "muted" },
  SZ_IOC: { label: "即成剩撤", tone: "muted" },
  SZ_BEST5_IOC: { label: "五档即成剩撤", tone: "muted" },
  SZ_FOK: { label: "全额成交或撤销", tone: "muted" },
};

/** 撤单进度（enums.CancelState）。 */
export const CANCEL_STATE: EnumTable = {
  NONE: { label: "未撤单", tone: "muted" },
  DEFERRED: { label: "撤单待发送", tone: "warn" },
  SENT: { label: "撤单已发送", tone: "accent" },
  ACCEPTED: { label: "撤单已受理", tone: "accent" },
  FAILED: { label: "撤单失败", tone: "danger" },
  DONE: { label: "撤单完成", tone: "ok" },
};

/** Agent DispatchJournal 状态（constants.py JOURNAL_*）。 */
export const JOURNAL_STATE: EnumTable = {
  RECEIVED: { label: "已接收", tone: "muted" },
  DISPATCHING: { label: "分发中", tone: "accent" },
  DONE_OK: { label: "执行成功", tone: "ok" },
  DONE_ERR: { label: "执行失败", tone: "danger" },
  STALE: { label: "连接失效", tone: "warn" },
  DROPPED_STALE: { label: "过期丢弃", tone: "warn" },
  DEADLINE: { label: "超期未发", tone: "danger" },
};

export const RECON_RESULT: EnumTable = {
  OK: { label: "正常", tone: "ok" },
  STALE: { label: "链路切换已弃", tone: "warn" },
  SKIPPED: { label: "跳过", tone: "muted" },
};

export const RECON_TRIGGER: EnumTable = {
  manual: { label: "手动", tone: "muted" },
  register: { label: "注册", tone: "muted" },
  periodic: { label: "定时", tone: "muted" },
  grace: { label: "宽限复核", tone: "muted" },
  eod: { label: "日终", tone: "muted" },
  cancel_probe: { label: "撤单探测", tone: "muted" },
};

export const CB_STATE: EnumTable = {
  OK: { label: "正常（含转股估值）", tone: "ok" },
  LOCKED_OR_EMPTY: { label: "无权限或非转债", tone: "warn" },
  UNAVAILABLE: { label: "接口不可用", tone: "muted" },
  SKIPPED: { label: "已跳过", tone: "muted" },
};

/** DownloadJob.state（qmt_agent/downloader.py）。 */
export const DOWNLOAD_STATE: EnumTable = {
  QUEUED: { label: "排队中", tone: "muted" },
  RUNNING: { label: "下载中", tone: "accent" },
  SUCCEEDED: { label: "已完成", tone: "ok" },
  PARTIAL: { label: "部分失败", tone: "warn" },
  FAILED: { label: "失败", tone: "danger" },
  CANCELLED: { label: "已取消", tone: "muted" },
};

/** ETF 成份股现金替代标志。 */
export const ETF_CASH_REPLACE_FLAG: EnumTable = {
  "0": { label: "禁止替代", tone: "muted" },
  "1": { label: "允许替代", tone: "accent" },
  "2": { label: "必须替代", tone: "warn" },
  "3": { label: "跨市退补", tone: "muted" },
  "4": { label: "跨市必须", tone: "warn" },
};

export const LOG_LEVEL: EnumTable = {
  DEBUG: { label: "DEBUG", tone: "muted" },
  INFO: { label: "INFO", tone: "accent" },
  WARNING: { label: "WARNING", tone: "warn" },
  WARN: { label: "WARN", tone: "warn" },
  ERROR: { label: "ERROR", tone: "danger" },
  CRITICAL: { label: "CRITICAL", tone: "danger" },
};

export const DISPATCH_MODE: EnumTable = {
  resident: { label: "常驻单线程", tone: "muted" },
};

export const RESIDENT_DRIVER: EnumTable = {
  blocking: { label: "阻塞常驻（init 内循环）", tone: "muted" },
  manual: { label: "手动泵（pump_once）", tone: "muted" },
  timer: { label: "定时器驱动", tone: "accent" },
};

export const LOG_MODE: EnumTable = {
  memory: { label: "仅内存环缓冲", tone: "muted" },
  "file+memory": { label: "文件+内存", tone: "muted" },
};

/** api_layers 解析层（"LAYER:actualName"）。 */
export const API_LAYER: EnumTable = {
  G: { label: "G", tone: "muted" },
  C: { label: "C", tone: "accent" },
  CTX: { label: "CTX", tone: "ok" },
  X: { label: "X", tone: "warn" },
};

export const KLINE_PERIOD: EnumTable = {
  "1d": { label: "日线 (1d)", tone: "muted" },
  "5m": { label: "5 分钟 (5m)", tone: "muted" },
  "1m": { label: "1 分钟 (1m)", tone: "muted" },
  tick: { label: "分笔 (tick)", tone: "muted" },
};

/** 点测响应状态（ResultPane 头部）。 */
export const PROBE_STATUS: Readonly<Record<"OK" | "FAIL" | "SKIP", string>> = {
  OK: "成功",
  FAIL: "失败",
  SKIP: "跳过",
};

/** 23 项点测中文标题（≡ probes.py ProbeDef.label）。 */
export const PROBE_TITLE: Readonly<Record<ProbeId, string>> = {
  "sys.ping": "链路心跳",
  "sys.info": "Agent 信息",
  "sys.dispatch_status": "分发日志",
  query_account: "资金（普通/两融）",
  query_positions: "持仓",
  query_debts: "两融负债",
  query_orders: "柜台委托",
  query_trades: "柜台成交",
  get_instrument_detail: "合约详情",
  get_market_data: "K 线",
  quote_snapshot: "订阅+L1 五档",
  reconcile: "对账",
  "sys.logs": "Agent 内存日志",
  get_full_tick: "主动快照",
  etf_valuation: "ETF IOPV / 双口径溢价",
  etf_info: "ETF 申赎清单",
  sector_list: "板块列表",
  sector_stocks: "板块成份",
  divid_factors: "除权因子",
  trading_dates: "交易日历",
  bond_info: "债券 / 转债",
  can_cancel_order: "可撤预检",
  download_history: "补历史数据",
};

/** 点测阶段步骤名（ProbeStep.name）→ 中文；点测同名步骤回退中文点测名。 */
export const STEP_ZH: Readonly<Record<string, string>> = {
  subscribe: "订阅",
  prefill: "预填快照",
  first_tick: "首帧到达",
};

export function stepZh(name: string): string {
  return STEP_ZH[name] ?? (PROBE_TITLE as Record<string, string>)[name] ?? name;
}

/* ---------- 受控挂撤单闭环 ---------- */

export const LOOP_STATE_META: Readonly<Record<LoopView["state"], EnumMeta>> = {
  RUNNING: { label: "运行中", tone: "accent" },
  PASSED: { label: "闭环通过", tone: "ok" },
  FAILED: { label: "闭环失败", tone: "danger" },
  ABORTED: { label: "已中止", tone: "warn" },
};

export const LOOP_STAGE_META: Readonly<Record<StageId, { index: number; label: string }>> = {
  PERSISTED: { index: 1, label: "已落库" },
  SUBMITTED: { index: 2, label: "已报送" },
  ACCEPTED: { index: 3, label: "柜台受理" },
  TAG_VERIFIED: { index: 4, label: "备注核验" },
  CANCEL_SENT: { index: 5, label: "已发撤单" },
  CANCELLED: { index: 6, label: "已撤终态" },
};

export const GUARD_META: Readonly<Record<GuardId, { label: string }>> = {
  G_ACCOUNT_READY: { label: "账户就绪" },
  G_NOT_SUSPENDED: { label: "标的未停牌" },
  G_LIMITS_KNOWN: { label: "涨跌停已知" },
  G_QUOTE_FRESH: { label: "行情新鲜" },
  G_TICK_ALIGNED: { label: "价位对齐" },
  G_PRICE_BAND: { label: "涨跌停内" },
  G_BELOW_BID: { label: "低于买一98%" },
};

export const LOOP_BIZ_LABEL: Readonly<Record<LoopBiz, string>> = {
  BUY: "买入",
  COLLATERAL_BUY: "担保品买入",
  MARGIN_BUY: "融资买入",
};
