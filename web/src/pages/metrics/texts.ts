/* 调用监控页的数字、时长和代码的说法。 */

import { ApiHttpError } from "../../api/client";
import type { MetricsResp, MetricsStoreView, MetricsWindow } from "../../api/metrics";
import { fmtEpochUs, fmtInt } from "../../lib/format";

/** 最后两个区间没有更细的上限：只能说超过 10 秒 */
const TOP_BOUND_US = 30_000_000;

/** 耗时（微秒）。值是所在区间的上限。 */
export function latencyText(us: number | null): string {
  if (us === null) return "—";
  if (us >= TOP_BOUND_US) return "> 10 s";
  return us >= 1e6 ? `${us / 1e6} s` : `${us / 1e3} ms`;
}

/** 距今多久 */
export function ageText(ms: number | null): string {
  if (ms === null) return "—";
  if (ms < 10_000) return `${Math.round(ms / 100) / 10} 秒`;
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s} 秒`;
  if (s < 3600) return `${Math.floor(s / 60)} 分${s % 60 ? ` ${s % 60} 秒` : ""}`;
  const m = Math.floor(s / 60);
  if (m < 1440) return `${Math.floor(m / 60)} 小时${m % 60 ? ` ${m % 60} 分` : ""}`;
  return `${Math.floor(m / 1440)} 天`;
}

/** 大号计时：1:47，超过一小时为 1:02:05 */
export function clockText(ms: number): string {
  const s = Math.floor(ms / 1000);
  const p2 = (n: number): string => String(n).padStart(2, "0");
  return s < 3600
    ? `${Math.floor(s / 60)}:${p2(s % 60)}`
    : `${Math.floor(s / 3600)}:${p2(Math.floor(s / 60) % 60)}:${p2(s % 60)}`;
}

export const WINDOW_TEXT: Readonly<Record<MetricsWindow, string>> = {
  "1m": "1 分钟",
  "5m": "5 分钟",
  "15m": "15 分钟",
  day: "今日",
};

const CODE_TEXT: Readonly<Record<string, string>> = {
  E_RISK_RATE: "下单过快",
  E_RISK_OPEN_ORDERS: "未完结委托过多",
  E_RISK_NOTIONAL: "单笔金额超限",
  E_RISK_QTY: "单笔数量超限",
  E_RISK_PRICE_BAND: "价格超出范围",
  E_RISK_NO_REF_PRICE: "没有参考价",
  E_RISK_DAILY_BUY: "当日买入超限",
  E_RISK_DAILY_ACTIONS: "当日报撤单过多",
  E_RISK_EXPOSURE: "持仓敞口超限",
  E_RISK_MARGIN_RATIO: "担保比例不足",
  E_RISK_PAUSED: "风控暂停",
  E_RISK_BLACKLIST: "禁止交易的标的",
  E_RISK_SELF_TRADE: "可能自成交",
  E_RISK_QUOTE_STANDBY: "正在用备用行情",
  E_ALLOC_CASH: "可用资金不足",
  E_ALLOC_QTY: "可卖数量不足",
  E_ALLOC_FROZEN: "分账已冻结",
  E_AGENT_OFFLINE: "Agent 离线",
  E_AGENT_DEGRADED: "Agent 降级",
  E_ACCOUNT_NOT_READY: "账户未就绪",
  E_SAFE_MODE: "网关处于安全模式",
  E_MARKET_CLOSED: "不在交易时间",
  rate: "频率过高",
  inflight: "并发过多",
  agent_busy: "Agent 忙",
  stopping: "网关正在停止",
  other: "其他",
};

/** 未登记的代码原样显示 */
export function codeText(code: string): string {
  return CODE_TEXT[code] ?? code;
}

const DAY_PARTIAL_TEXT: Readonly<Record<string, string>> = {
  recovering: "正在加载今天早些时候的数据",
  no_store: "历史没有保存，只有本次启动后的数据",
  lost_batches: "有几分钟的数据丢失，累计数偏少",
  incomplete_batches: "部分时段切分不准",
  late_cut: "零点前后的数据无法拆分",
  epoch_changed: "今天恢复过数据库，恢复前的数据没有计入",
};

/** 数据没有覆盖整个窗口时的说明；完整时为 null。 */
export function coverageText(v: MetricsResp): string | null {
  if (!v.partial) return null;
  if (v.window !== "day") return `网关 ${ageText(v.covered_ms)}前启动，目前只有这段数据`;
  const parts = v.partial_reasons.flatMap((r) => DAY_PARTIAL_TEXT[r] ?? []);
  // 加载完之前，缺的时长还不准
  if (v.partial_reasons.includes("downtime") && !v.partial_reasons.includes("recovering") && v.uncovered_ms >= 1000) {
    parts.unshift(`今天有 ${ageText(Math.floor(v.uncovered_ms / 1000) * 1000)}没有采集，累计数偏少`);
  }
  return parts.join("；") || null;
}

const STORE_REASON_TEXT: Readonly<Record<string, string>> = {
  over_cap: "文件已达容量上限",
  cap_not_enforced: "无法限制文件大小",
  corrupt: "文件已损坏",
  foreign_file: "同名文件不是指标库",
  foreign_owner: "文件属于另一个网关",
  schema_version: "文件版本不兼容",
  locked: "文件被另一个进程占用",
  same_as_main: "路径与主库相同",
  in_backup_dir: "路径在备份目录里",
};

export interface StoreText {
  ok: boolean;
  text: string;
}

/** 历史写入是否正常。停止写入不影响交易和实时数据。 */
export function storeText(s: MetricsStoreView, serverUs: number): StoreText {
  const lost = s.dropped_batches + s.failed_batches + s.skipped_batches;
  const tail = `积压 ${fmtInt(s.pending)}，丢失 ${fmtInt(lost)}`;
  const last = s.last_ok_us === null ? "还没有写入" : `${ageText(Math.max(0, serverUs - s.last_ok_us) / 1000)}前`;
  switch (s.state) {
    case "ok":
      return { ok: lost === 0, text: `${last}，${tail}` };
    case "opening":
      return { ok: true, text: "正在打开" };
    case "paused_low_disk":
      return { ok: false, text: `磁盘空间不足，已暂停，${tail}` };
    case "paused_disk_full":
      return { ok: false, text: `磁盘已满，已暂停，${tail}` };
    case "backoff":
      return { ok: false, text: `写入出错，稍后重试，${tail}` };
    default:
      return { ok: false, text: `没有保存：${STORE_REASON_TEXT[s.reason ?? ""] ?? s.reason ?? "已关闭"}` };
  }
}

export function metricsDisabled(e: unknown): boolean {
  return e instanceof ApiHttpError && e.status === 404;
}

export function queryErrorText(e: unknown): string {
  if (e instanceof ApiHttpError) {
    if (e.status === 413) return "数据太多，请缩短时间段";
    if (e.status === 429) return "查询太多，稍后自动重试";
    if (e.status === 504) return "查询超时";
    return e.message;
  }
  return "网络错误或响应超时";
}

/** 北京时间 "MM-DD HH:MM" */
export function dayTime(tS: number): string {
  return fmtEpochUs(tS * 1e6, "datetime_hm").slice(5);
}

export function dateOf(tS: number): string {
  return fmtEpochUs(tS * 1e6, "date");
}
