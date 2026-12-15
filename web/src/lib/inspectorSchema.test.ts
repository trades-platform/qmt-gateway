import { describe, expect, it } from "vitest";

import type { LoopView, ProbeId, ProbeResp, StageId, StageView } from "../api/types";
import {
  buildProbeView,
  type Cell,
  changeBp,
  type ChipDef,
  compareSortValues,
  filterRows,
  genericCell,
  guardLabel,
  type KlineVM,
  type KvVM,
  loopStateBadge,
  loopSummary,
  maintenanceTone,
  nextSort,
  orderRows,
  parseApiLayers,
  parseEtfConstituents,
  parseLogRecord,
  PROBE_BUILDERS,
  type ProbeVM,
  type QuoteVM,
  remarkMatchesTag,
  resolveChip,
  resolveSort,
  sortRows,
  stageDisplay,
  sumInt,
  type TableVM,
  virtualWindow,
} from "./inspectorSchema";
import {
  enumZh,
  GUARD_META,
  LOOP_STAGE_META,
  LOOP_STATE_META,
  ORDER_STATE,
  PROBE_TITLE,
  QMT_OP_TYPE,
  QMT_ORDER_STATUS,
  QMT_PRICE_TYPE,
  stepZh,
} from "./qmtEnums";
import { nextScrollTop, VT_ROW_H } from "./virtual";

/* ---------- 夹具：真实 payload 形态（核自 probes.py / qmt_agent / domain/models.py） ---------- */

const ALL_PROBES: ProbeId[] = [
  "sys.ping", "sys.info", "sys.dispatch_status",
  "query_account", "query_positions", "query_debts", "query_orders", "query_trades",
  "get_instrument_detail", "get_market_data", "quote_snapshot", "reconcile",
  "sys.logs", "get_full_tick", "etf_valuation", "etf_info", "sector_list", "sector_stocks",
  "divid_factors", "trading_dates", "bond_info", "can_cancel_order", "download_history",
];

const OBS_US = 1_796_390_000_000_000; // 2026-12-04 21:13:20 +08:00
const QUOTE = {
  symbol: "510300.SH",
  level: "L1",
  exch_ts_ms: 0,
  recv_us: OBS_US,
  last_e4: 39_850,
  open_e4: 39_700,
  high_e4: 39_900,
  low_e4: 39_650,
  pre_close_e4: 39_800,
  volume: 1_234_500,
  amount_e4: 49_000_000_000,
  bid_px_e4: [39_840, 39_830, 39_820, 39_810, 39_800],
  bid_vol: [100, 200, 300, 400, 500],
  ask_px_e4: [39_850, 39_860, 39_870, 39_880, 39_890],
  ask_vol: [150, 250, 350, 450, 550],
  status: 0,
  stale: false,
};

function mkBars(n: number): Record<string, number>[] {
  const out: Record<string, number>[] = [];
  let c = 20_000;
  for (let i = 0; i < n; i += 1) {
    const o = c;
    c = 20_000 + ((i * 37) % 200) - 100;
    out.push({ t_ms: 1_781_541_005_000 + i * 60_000, o_e4: o, h_e4: Math.max(o, c) + 10, l_e4: Math.min(o, c) - 10, c_e4: c, v: 100 + i, a_e4: 1_000_000 * (i + 1) });
  }
  return out;
}

const FIXTURES = {
  "sys.ping": { pong: true, instance_id: "abcdef0123456789", aseq_at: 4321 },
  "sys.info": {
    agent_id: "qmt-a", provider: "qmt", instance_id: "abcdef0123456789", agent_version: "2.3.0", py_version: "3.6.8",
    dispatch_mode: "resident", resident_driver: "blocking", boot_us: OBS_US, aseq_head: 99, missing_api: ["get_etf_info"],
    active_quote_subs: ["510300.SH", "000001.SZ"], whole_quote_active: false, log_mode: "memory", log_error: null,
    log_ring_dropped: 3, api_layers: { order_stock: "C:order_stock", passorder: "G:passorder", get_full_tick: "CTX:get_full_tick" },
    x_layer_enabled: false, orphan_subs_pending: 0, orphan_subs_reclaimed: 2, orphan_subs_discarded: 0,
    boot_inline_unsub_us: 1234, main_timer: true, main_timer_reused: false, download_queue: 0,
    trade_callback_mode: "push", lease_gen: 7,
    pump: { ticks: 1000, rpcs_executed: 50, pump_jitter_p99_ms: 1.25, rx_bytes: 204_800, running: true, connected: true, disconnects: 1, last_disconnect_reason: "eof" },
    driver: { kind: "blocking", ticks: 1000, gate_skips: 0, reentry_skips: 2 },
    gateway_url_active: "tcp://127.0.0.1:8781", transport_failovers: 0,
  },
  "sys.dispatch_status": {
    instance_id: "abcdef0123456789", evicted: 2, boot_us: OBS_US, aseq_at: 10,
    entries: {
      Q10AB0001Z7: { state: "DONE_OK", sid: 3, t_recv_us: OBS_US, t_done_us: OBS_US + 1500 },
      "C:42": { state: "DONE_ERR", sid: 3, t_recv_us: OBS_US, t_done_us: OBS_US + 900, err_code: "E_QMT_REJECT", err_msg: "柜台拒绝" },
      Q10AB0002Z1: { state: "DISPATCHING", sid: 4, t_recv_us: OBS_US },
    },
  },
  query_account: { account_id: "A1", account_type: "STOCK", total_asset_e4: 1_000_000_000, available_cash_e4: 500_000_000, obs_us: OBS_US },
  query_positions: {
    positions: [
      { account_id: "A1", symbol: "510300.SH", name: "沪深300ETF", total_qty: 1000, available_qty: 1000, cost_price_e4: 39_000, last_price_e4: 39_850, market_value_e4: 39_850_000, unrealized_pnl_e4: 850_000, obs_us: OBS_US },
      { account_id: "A1", symbol: "000001.SZ", name: "平安银行", total_qty: 200, available_qty: 100, cost_price_e4: 120_000, last_price_e4: 110_000, market_value_e4: 22_000_000, unrealized_pnl_e4: -2_000_000, obs_us: OBS_US },
    ],
  },
  query_debts: {
    debts: [
      { compact_id: "C1", kind: "FIN", symbol: "600000.SH", name: "浦发银行", open_date: "20261101", due_date: "20270501", orig_qty: 1000, remaining_qty: 1000, orig_amount_e4: 100_000_000, remaining_amount_e4: 80_000_000, interest_e4: 1_000_000 },
      { compact_id: "C2", kind: "SLO", symbol: "000001.SZ", orig_qty: 500, remaining_qty: 500, remaining_amount_e4: 20_000_000, interest_e4: 500_000 },
    ],
  },
  query_orders: {
    count: 2,
    total_seen: 5,
    orders: [
      {
        broker_account_id: "88001", account_type: "STOCK", order_sys_id: "1001", exchange: "SH", instrument: "510300", symbol: "510300.SH", name: "沪深300ETF",
        status: 50, price: 3.585, price_e4: 35_850, volume: 100, traded_volume: 0, left_volume: 100, traded_price: 0, traded_price_e4: 0,
        traded_amount: 0, traded_amount_e4: 0, price_type: 11, op_type: 23, op_name: "买入", side: "BUY", remark: "Q10AB0001Z7",
        cancel_info: "", insert_date: "20261204", insert_time: "93005", raw: { m_nOrderStatus: 50 }, future_field: 42,
      },
      {
        broker_account_id: "88001", account_type: "STOCK", order_sys_id: "1002", exchange: "SZ", instrument: "000001", symbol: "000001.SZ",
        status: 57, price: 11.0, volume: 200, traded_volume: 0, left_volume: 0, price_type: 11, op_type: 24, op_name: "卖出", side: "SELL",
        remark: "manual", cancel_info: "资金不足", insert_date: "20261204", insert_time: "100102",
      },
    ],
  },
  query_trades: {
    count: 1,
    total_seen: 1,
    trades: [
      {
        broker_account_id: "88001", account_type: "STOCK", trade_id: "SYNTH:1001:1", order_sys_id: "1001", exchange: "SH", instrument: "510300",
        symbol: "510300.SH", name: "沪深300ETF", price: 3.585, price_e4: 35_850, volume: 100, amount: 358.5, amount_e4: 3_585_000, commission: 0.1, commission_e4: 1000,
        trade_date: "20261204", trade_time: "093010", remark: "Q10AB0001Z7", op_type: 23, op_name: "买入", side: "BUY",
      },
    ],
  },
  get_instrument_detail: {
    symbol: "510300.SH", exchange: "SH", name: "沪深300ETF", instrument_class: "ETF", price_tick_e4: 10, up_limit_e4: 43_840,
    down_limit_e4: 35_870, pre_close_e4: 39_850, float_volume: 1_000_000, total_volume: 2_000_000, open_date: "20120528", suspended: false,
    raw: { PriceTick: 0.001, InstrumentName: "沪深300ETF", OpenDate: "20120528", IsTrading: true },
  },
  get_market_data: {
    symbol: "510300.SH", period: "1m", tick_e4: 10, start_time: "", end_time: "", count: 10, n_bars: 3, truncated: false,
    first_t_ms: 1_781_541_005_000, last_t_ms: 1_781_541_125_000,
    bars: [
      { t_ms: 1_781_541_065_000, o_e4: 20_000, h_e4: 20_010, l_e4: 19_990, c_e4: 20_001, v: 10, a_e4: 200_000 },
      { t_ms: 1_781_541_005_000, o_e4: 20_000, h_e4: 20_010, l_e4: 19_990, c_e4: 20_000, v: 10, a_e4: 200_000 },
      { t_ms: 1_781_541_125_000, o_e4: 20_001, h_e4: 20_010, l_e4: 19_990, c_e4: 19_000, v: 10, a_e4: null },
    ],
    table: { columns: ["open"], index: [], rows: [] },
  },
  quote_snapshot: {
    subscribed: ["510300.SH"], source_agent_id: "qmt-a", first_tick_ms: 30.5,
    entry: { quote: QUOTE, age_ms: 12, stale: false },
  },
  reconcile: { account_id: "A1", trigger: "manual", query_seq: 9, total_orders_seen: 5, changed_orders: 1, total_trades_seen: 3, new_trades: 0, result: "OK" },
  "sys.logs": {
    records: [
      [101, OBS_US, "INFO", "qmt_agent.link", "connected to gateway"],
      [102, OBS_US + 1000, "ERROR", "qmt_agent.dispatch", "boom\nTraceback line"],
      [103, OBS_US + 2000, "CRITICAL", "qmt_agent.pump", "fatal"],
      { seq: 104, ts_us: OBS_US + 3000, level: "WARNING", logger: "qmt_agent.quotes", msg: "stale quote", thread: "main" },
    ],
    next_seq: 104, dropped: 0, log_mode: "memory", aseq_at: 77,
  },
  get_full_tick: { row: [1, 2, 3, "x"], quote: { ...QUOTE, stale: true } },
  etf_valuation: {
    symbol: "510300.SH", exch_ts_ms: 0, recv_us: OBS_US, last_e4: 39_850, iopv_e4: 39_830, nav_e4: 39_800,
    iopv_premium_ratio_bp: 5, nav_premium_ratio_bp: -13, nav_trading_day: "20261203",
  },
  etf_info: { symbol: "510300.SH", exchange: "SH", stocks_count: 300, nav_e4: 39_800, report_unit_qty: 900_000, enable_creation: true, enable_redemption: false },
  sector_list: { sectors: ["沪深300", "上证50", "创业板指"], aseq_at: 5 },
  sector_stocks: { sector: "沪深300", symbols: ["600000.SH", "000001.SZ", "000002.SZ"], names: { "600000.SH": "浦发银行", "000001.SZ": "平安银行" }, aseq_at: 5 },
  divid_factors: {
    symbol: "600000.SH",
    factors: [
      { ex_date: "20250715", ex_ts_ms: 0, interest_e4: 3_200, allot_price_e4: 0, stock_bonus_bp: 0, stock_gift_bp: 0, allot_num_bp: 0, dr_e8: 102_150_000, gugai_e8: 100_000_000 },
      { ex_date: "20240712", ex_ts_ms: 1_720_713_600_000, interest_e4: 3_000, allot_price_e4: 0, stock_bonus_bp: 3000, stock_gift_bp: 0, allot_num_bp: 0, dr_e8: 101_000_000 },
    ],
  },
  trading_dates: { market: "SH", dates: ["20261030", "20261102", "20261103", "20261204"] },
  bond_info: {
    symbol: "113050.SH", exchange: "SH", obs_us: OBS_US, cb_state: "OK", face_value_e4: 1_000_000, conv_price_e4: 120_000,
    bond_last_e4: 1_234_560, underlying_symbol: "600000.SH", underlying_last_e4: 100_000, conv_value_e4: 833_300, conv_premium_ratio_bp: 4815,
    due_date: "20300101", ipo_date: "20240101", is_municipal: false,
  },
  can_cancel_order: { cancellable: true, aseq_at: 88 },
  download_history: { job_id: "job-1", agent_id: "qmt-a", state: "PARTIAL", total: 3, done: 3, failed: [["000001.SZ", "E_QMT_EXCEPTION", "download_history_data returned False"]], queued_us: OBS_US, started_us: OBS_US + 1000, finished_us: OBS_US + 2_501_000 },
} satisfies Record<ProbeId, unknown>;

function mkResp(probe: ProbeId, result: unknown, patch: Partial<ProbeResp> = {}): ProbeResp {
  return {
    probe,
    status: "OK",
    agent_id: "qmt-a",
    account_id: "A1",
    symbol: null,
    started_us: OBS_US,
    latency_us: 1234,
    steps: [],
    summary: `${probe} ok`,
    result,
    error: null,
    ...patch,
  };
}

function view(probe: ProbeId, result: unknown = FIXTURES[probe], sessionTag: string | null = null): ProbeVM {
  return buildProbeView(mkResp(probe, result), { sessionTag });
}

function table(vm: ProbeVM, tab = 0): TableVM {
  const b = vm.tabs[tab]!.body;
  if (b.kind === "table") return b;
  if (b.kind === "kline") return b.table;
  throw new Error(`tab ${tab} is ${b.kind}`);
}

function kv(vm: ProbeVM, tab = 0): KvVM {
  const b = vm.tabs[tab]!.body;
  if (b.kind !== "kv") throw new Error(`tab ${tab} is ${b.kind}`);
  return b;
}

function colIds(t: TableVM): string[] {
  return t.columns.map((c) => c.id);
}

function cell(t: TableVM, row: number, col: string): Cell {
  return t.rows[row]!.cells[col]!;
}

function kvItem(k: KvVM, rawKey: string): Cell {
  for (const g of k.groups) for (const it of g.items) if (it.rawKey === rawKey) return it.value;
  throw new Error(`no kv item ${rawKey}`);
}

function kpi(vm: ProbeVM, rawKey: string): Cell {
  const it = vm.kpis.find((s) => s.rawKey === rawKey);
  if (!it) throw new Error(`no kpi ${rawKey}`);
  return it.value;
}

/** 递归收集视图模型中全部展示文本（用于「零 JSON Blob」断言）。 */
function allTexts(x: unknown, out: string[] = []): string[] {
  if (Array.isArray(x)) for (const v of x) allTexts(v, out);
  else if (x && typeof x === "object") {
    for (const [k, v] of Object.entries(x)) {
      if (k === "text" && typeof v === "string") out.push(v);
      else if (k !== "bars") allTexts(v, out);
    }
  }
  return out;
}

const CJK = /[\u4e00-\u9fff]/;

describe("23 项点测全覆盖", () => {
  it("PROBE_BUILDERS 与 ProbeId 一一对应", () => {
    expect(Object.keys(PROBE_BUILDERS).sort()).toEqual([...ALL_PROBES].sort());
    expect(ALL_PROBES).toHaveLength(23);
    expect(Object.keys(PROBE_TITLE).sort()).toEqual([...ALL_PROBES].sort());
  });

  it.each(ALL_PROBES)("%s：真实形态 payload 结构化成功（≥1 个子视图，非兜底空态）", (probe) => {
    const vm = view(probe);
    expect(vm.notice).toBeUndefined();
    expect(vm.tabs.length).toBeGreaterThan(0);
    for (const t of vm.tabs) expect(t.body.kind).not.toBe("empty");
  });

  it.each(ALL_PROBES)("%s：中文表头 / 键值标签均带 rawKey 溯源", (probe) => {
    const vm = view(probe);
    for (const s of vm.kpis) expect(s.rawKey).not.toBe("");
    for (const t of vm.tabs) {
      const b = t.body;
      const tb = b.kind === "table" ? b : b.kind === "kline" ? b.table : null;
      if (tb) {
        for (const c of tb.columns) {
          expect(c.rawKey).not.toBe("");
          if (!c.extra) expect(c.title).toMatch(CJK);
        }
      }
      if (b.kind === "kv") {
        for (const g of b.groups) {
          for (const it of g.items) {
            expect(it.rawKey).not.toBe("");
            if (g.id !== "extra") expect(it.label).toMatch(CJK);
          }
        }
      }
    }
  });

  it("结构异常的 result 不抛错，提示查看原始 JSON", () => {
    const vm = view("query_orders", "not-an-object");
    expect(vm.tabs[0]!.body).toEqual({ kind: "empty", text: "结果结构无法识别，请查看「原始 JSON」" });
  });
});

describe("零 JSON Blob：嵌套结构全部结构化展开", () => {
  it.each(["sys.logs", "sys.info", "sys.dispatch_status", "get_instrument_detail", "etf_info", "get_full_tick", "bond_info"] as ProbeId[])(
    "%s 不再出现 JSON.stringify 片段",
    (probe) => {
      for (const s of allTexts(view(probe))) expect(s).not.toContain('{"');
    },
  );

  it("etf_info 含非空 constituents_raw（dict 嵌套对象）时成份股表无 JSON 片段", () => {
    const stocks = {
      "600000.SH": { componentName: "浦发银行", componentVolume: 1000, cashReplaceFlag: 1, premiumRatio: 0.1, cashReplaceAmount: 0 },
      "000001.SZ": { componentName: "平安银行", componentVolume: 500, cashReplaceFlag: 0, premiumRatio: 0.1, cashReplaceAmount: 1234.5 },
    };
    const vm = view("etf_info", { ...FIXTURES.etf_info, constituents_raw: { stocks, extra: { nested: 1 } } });
    // 非空转：确认嵌套篮子确实被展开成第 2 个子标签的表格
    expect(vm.tabs.map((t) => t.label)).toEqual(["申赎概况", "成份股清单 (2)"]);
    expect(table(vm, 1).rows).toHaveLength(2);
    for (const s of allTexts(vm)) expect(s).not.toContain('{"');
  });

  it("bond_info 含非空 field_errors 时诊断表无 JSON 片段", () => {
    const vm = view("bond_info", { ...FIXTURES.bond_info, field_errors: { rating: "E_NO_FIELD", industry: "E_TYPE" } });
    expect(vm.tabs.map((t) => t.label)).toEqual(["债券与转债详情", "字段缺失/报错 (2)"]);
    expect(table(vm, 1).rows).toHaveLength(2);
    for (const s of allTexts(vm)) expect(s).not.toContain('{"');
  });
});

describe("epoch 时刻 vs 耗时分流（Bug B 主修复）", () => {
  it("query_positions.obs_us → 北京时间（title 完整日期），绝不输出 1,796,390", () => {
    const t = table(view("query_positions"));
    const c = cell(t, 0, "obs_us");
    expect(c.text).toBe("21:13:20");
    expect(c.title).toBe("2026-12-04 21:13:20.000");
  });

  it("sys.info：boot_us 为启动时刻，boot_inline_unsub_us 为耗时", () => {
    const k = kv(view("sys.info"));
    expect(kvItem(k, "boot_us").text).toBe("2026-12-04 21:13:20.000");
    expect(kvItem(k, "boot_inline_unsub_us").text).toBe("1.234 ms");
  });

  it("sys.dispatch_status：t_recv/t_done 为时刻，衍生「处理耗时」为耗时；未完成 --", () => {
    const t = table(view("sys.dispatch_status"));
    expect(t.rows).toHaveLength(3);
    expect(colIds(t)).toEqual(["key", "state", "sid", "t_recv_us", "t_done_us", "dur", "err_code", "err_msg"]);
    expect(cell(t, 0, "key").text).toBe("Q10AB0001Z7");
    expect(cell(t, 0, "state")).toMatchObject({ text: "执行成功", tone: "ok", as: "dot", title: "DONE_OK" });
    expect(cell(t, 0, "t_recv_us").text).toBe("21:13:20.000");
    expect(cell(t, 0, "t_done_us").text).toBe("21:13:20.001");
    expect(cell(t, 0, "dur").text).toBe("1.500 ms");
    expect(cell(t, 1, "err_code")).toMatchObject({ text: "E_QMT_REJECT", tone: "danger" });
    expect(cell(t, 2, "dur").text).toBe("--");
    expect(t.columns.find((c) => c.id === "dur")!.rawKey).toBe("t_done_us - t_recv_us");
  });

  it("download_history：入队/开始/完成为时刻，执行耗时为差值", () => {
    const vm = view("download_history");
    const k = kv(vm);
    expect(kvItem(k, "queued_us").text).toBe("2026-12-04 21:13:20.000");
    expect(kvItem(k, "finished_us − started_us").text).toBe("2500.000 ms");
    expect(kpi(vm, "state")).toMatchObject({ text: "部分失败", tone: "warn", as: "tag" });
    expect(kpi(vm, "done / total").text).toBe("3 / 3 (100%)");
    expect(kpi(vm, "failed.length")).toMatchObject({ text: "1", tone: "danger" });
  });

  it("exch_ts_ms / ex_ts_ms = 0 → --（绝不输出 1970-01-01）", () => {
    const ev = kv(view("etf_valuation"));
    expect(kvItem(ev, "exch_ts_ms").text).toBe("--");
    expect(kvItem(ev, "recv_us").text).toBe("2026-12-04 21:13:20.000");
    const df = table(view("divid_factors"));
    const texts = df.rows.map((r) => r.cells["ex_ts_ms"]!.text);
    expect(texts).toContain("--");
    expect(texts).toContain("2024-07-12");
    for (const s of allTexts(view("quote_snapshot"))) expect(s).not.toContain("1970");
  });
});

describe("divid_factors：_e8 定点与默认倒序", () => {
  it("dr_e8 / gugai_e8 按 1e8 格式化；缺失 --", () => {
    const t = table(view("divid_factors"));
    // rows 恒升序（2024 → 2025）
    expect(cell(t, 0, "ex_date").text).toBe("2024-07-12");
    expect(cell(t, 1, "dr_e8").text).toBe("1.021500");
    expect(cell(t, 1, "gugai_e8").text).toBe("1.000000");
    expect(cell(t, 0, "gugai_e8").text).toBe("--");
    expect(cell(t, 0, "stock_bonus_bp").text).toBe("30.00%");
    expect(cell(t, 1, "interest_e4").text).toBe("0.3200");
    expect(t.order).toEqual({ default: "desc", asc: "时间升序 ↑", desc: "最新在前 ↓" });
    expect(orderRows(t.rows, "desc")[0]!.cells["ex_date"]!.text).toBe("2025-07-15");
    expect(t.columns.find((c) => c.id === "stock_bonus_bp")!.hint).toContain("10送3");
  });
});

describe("query_orders：去重、中文枚举、本会话高亮、扩展字段", () => {
  const TAG = "Q10AB0001Z7";

  it("隐藏浮点重复列与冗余列，保留 _e4", () => {
    const ids = colIds(table(view("query_orders", FIXTURES.query_orders, TAG)));
    for (const hidden of ["price", "traded_price", "traded_amount", "exchange", "instrument", "instrument_name", "op_name", "insert_date", "raw", "broker_account_id", "account_type"]) {
      expect(ids).not.toContain(hidden);
      expect(ids).not.toContain(`x:${hidden}`);
    }
    expect(ids.slice(0, 16)).toEqual([
      "symbol", "name", "insert_time", "side", "op_type", "status", "price_type", "price_e4", "volume", "traded_volume",
      "left_volume", "traded_price_e4", "traded_amount_e4", "order_sys_id", "remark", "cancel_info",
    ]);
  });

  it("柜台状态 / 操作 / 报价类型中文化，title 保留原始码值", () => {
    const t = table(view("query_orders"));
    expect(cell(t, 0, "status")).toMatchObject({ text: "已报", as: "dot", title: "status=50" });
    expect(cell(t, 1, "status")).toMatchObject({ text: "废单", tone: "danger", title: "status=57" });
    expect(cell(t, 0, "op_type")).toMatchObject({ text: "买入", tone: "up" });
    expect(cell(t, 0, "op_type").title).toBe("op_type=23 · op_name=买入");
    expect(cell(t, 0, "price_type")).toMatchObject({ text: "限价", title: "price_type=11" });
    expect(cell(t, 0, "side")).toMatchObject({ text: "买", tone: "up" });
    expect(cell(t, 1, "side")).toMatchObject({ text: "卖", tone: "down" });
    expect(cell(t, 0, "insert_time")).toEqual({ text: "09:30:05", title: "2026-12-04 09:30:05" });
    expect(cell(t, 1, "cancel_info")).toMatchObject({ text: "资金不足", tone: "danger" });
  });

  it("委托价统一列小数位；_e4 缺失时回退浮点；未成交均价 --", () => {
    const t = table(view("query_orders"));
    expect(cell(t, 0, "price_e4").text).toBe("3.585");
    expect(cell(t, 1, "price_e4")).toEqual({ text: "11", title: "price（浮点回退）" });
    expect(cell(t, 0, "traded_price_e4").text).toBe("--");
    expect(cell(t, 0, "traded_amount_e4").text).toBe("0.00");
  });

  it("未成交均价 --：traded_volume 为 null 或仅有浮点 traded_price=0 时同样判定", () => {
    const t = table(
      view("query_orders", {
        orders: [
          { symbol: "A", traded_volume: null, traded_price_e4: 0 },
          { symbol: "B", traded_volume: 0, traded_price: 0 },
          { symbol: "C", traded_price: 0 },
          { symbol: "D", traded_volume: 100, traded_price_e4: 35_850 },
        ],
      }),
    );
    expect(t.rows.map((r) => r.cells["traded_price_e4"]!.text)).toEqual(["--", "--", "--", "3.585"]);
  });

  it("remark 与 broker_tag 按 strip().upper() 归一比对（对齐 order_loop.py）", () => {
    expect(remarkMatchesTag(" q10ab0001z7 ", "Q10AB0001Z7")).toBe(true);
    expect(remarkMatchesTag("Q10AB0001Z7", " q10ab0001z7")).toBe(true);
    expect(remarkMatchesTag("Q10AB0001Z8", "Q10AB0001Z7")).toBe(false);
    expect(remarkMatchesTag("", "")).toBe(false);
    expect(remarkMatchesTag("Q10AB0001Z7", null)).toBe(false);
    const orders = [{ ...FIXTURES.query_orders.orders[0], remark: "q10ab0001z7 " }, FIXTURES.query_orders.orders[1]];
    const t = table(view("query_orders", { ...FIXTURES.query_orders, orders }, TAG));
    expect(t.rows.map((r) => r.highlight)).toEqual([true, false]);
    expect(cell(t, 0, "remark")).toMatchObject({ as: "tag", tone: "accent" });
    expect(filterRows(t.rows, "", t.chips!.find((c) => c.id === "session"))).toHaveLength(1);
    const trades = [{ ...FIXTURES.query_trades.trades[0], remark: " Q10AB0001Z7" }];
    const tt = table(view("query_trades", { ...FIXTURES.query_trades, trades }, TAG));
    expect(tt.rows[0]!.highlight).toBe(true);
  });

  it("本会话 broker_tag：整行高亮 + 备注徽章 + 「仅本会话 Tag」芯片", () => {
    const t = table(view("query_orders", FIXTURES.query_orders, TAG));
    expect(t.rows.map((r) => r.highlight)).toEqual([true, false]);
    expect(cell(t, 0, "remark")).toMatchObject({ as: "tag", tone: "accent", text: TAG });
    const chip = t.chips!.find((c) => c.id === "session")!;
    expect(filterRows(t.rows, "", chip)).toHaveLength(1);
    const noTag = table(view("query_orders"));
    expect(noTag.rows.every((r) => !r.highlight)).toBe(true);
    expect(noTag.chips!.some((c) => c.id === "session")).toBe(false);
  });

  it("状态芯片与检索", () => {
    const t = table(view("query_orders"));
    const byId = (id: string): ChipDef => t.chips!.find((c) => c.id === id)!;
    expect(filterRows(t.rows, "", byId("open")).map((r) => r.cells["order_sys_id"]!.text)).toEqual(["1001"]);
    expect(filterRows(t.rows, "", byId("junk")).map((r) => r.cells["order_sys_id"]!.text)).toEqual(["1002"]);
    expect(filterRows(t.rows, "", byId("filled"))).toHaveLength(0);
    expect(filterRows(t.rows, "000001", byId("all"))).toHaveLength(1);
    expect(filterRows(t.rows, "沪深300", byId("all"))).toHaveLength(1);
    expect(cell(t, 0, "name").text).toBe("沪深300ETF");
    expect(cell(t, 1, "name").text).toBe("--");
    expect(filterRows(t.rows, "manual", null)).toHaveLength(1);
    expect(t.stats.map((s) => [s.label, s.value.text])).toEqual([
      ["返回", "2 条"],
      ["柜台共见", "5 条"],
    ]);
  });

  it("未登记新字段追加在列尾，表头即原始键名", () => {
    const t = table(view("query_orders"));
    const last = t.columns[t.columns.length - 1]!;
    expect(last).toMatchObject({ id: "x:future_field", title: "future_field", rawKey: "future_field", extra: true, numeric: true });
    expect(cell(t, 0, "x:future_field").text).toBe("42");
    expect(cell(t, 1, "x:future_field").text).toBe("--");
  });

  it("多柜台账户时补显 柜台账户 / 账户类型", () => {
    const orders = [...FIXTURES.query_orders.orders, { ...FIXTURES.query_orders.orders[0], broker_account_id: "88002", order_sys_id: "1003" }];
    const t = table(view("query_orders", { ...FIXTURES.query_orders, orders }));
    expect(colIds(t)).toContain("broker_account_id");
    expect(t.columns.find((c) => c.id === "broker_account_id")!.title).toBe("柜台账户");
  });

  it("未知码优雅回退并保留原值", () => {
    expect(enumZh(QMT_ORDER_STATUS, 56).label).toBe("已成");
    expect(enumZh(QMT_ORDER_STATUS, 99)).toEqual({ label: "未知(99)", tone: "unknown", title: "99", known: false });
    expect(enumZh(QMT_OP_TYPE, 27).label).toBe("融资买入");
    expect(enumZh(QMT_PRICE_TYPE, 48).label).toBe("深交全成或撤");
    expect(enumZh(QMT_PRICE_TYPE, "LIMIT").label).toBe("限价");
    const t = table(view("query_orders", { orders: [{ symbol: "X", status: 99, op_type: 99, op_name: "神秘操作" }] }));
    expect(cell(t, 0, "status").text).toBe("未知(99)");
    expect(cell(t, 0, "op_type").text).toBe("神秘操作");
  });
});

describe("query_trades", () => {
  it("隐藏浮点重复列；合成成交号带说明；本会话高亮；整数汇总", () => {
    const t = table(view("query_trades", FIXTURES.query_trades, "Q10AB0001Z7"));
    const ids = colIds(t);
    for (const hidden of ["price", "amount", "commission", "trade_date", "op_name", "exchange", "instrument", "instrument_name"]) {
      expect(ids).not.toContain(hidden);
      expect(ids).not.toContain(`x:${hidden}`);
    }
    expect(ids.slice(0, 2)).toEqual(["symbol", "name"]);
    expect(cell(t, 0, "name").text).toBe("沪深300ETF");
    expect(filterRows(t.rows, "沪深300", null)).toHaveLength(1);
    expect(cell(t, 0, "price_e4").text).toBe("3.585");
    expect(cell(t, 0, "amount_e4").text).toBe("358.50");
    expect(cell(t, 0, "commission_e4").text).toBe("0.10");
    expect(cell(t, 0, "trade_id").title).toBe("券商未返回成交号，由 Agent 合成");
    expect(cell(t, 0, "trade_time").title).toBe("2026-12-04 09:30:10");
    expect(t.rows[0]!.highlight).toBe(true);
    expect(t.stats.find((s) => s.rawKey === "Σ amount_e4")!.value.text).toBe("358.50");
  });
});

describe("持仓 / 负债 / 资金", () => {
  it("query_positions：单账户隐藏账户列，含名称列，统一价格精度，带符号盈亏着色，整数汇总", () => {
    const t = table(view("query_positions"));
    expect(colIds(t).slice(0, 2)).toEqual(["symbol", "name"]);
    expect(t.columns[0]!.sticky).toBe(true);
    expect(cell(t, 0, "name").text).toBe("沪深300ETF");
    expect(cell(t, 1, "name").text).toBe("平安银行");
    expect(cell(t, 0, "cost_price_e4").text).toBe("3.900");
    expect(cell(t, 1, "cost_price_e4").text).toBe("12.000");
    expect(cell(t, 0, "unrealized_pnl_e4")).toEqual({ text: "+85.00", tone: "up" });
    expect(cell(t, 1, "unrealized_pnl_e4")).toEqual({ text: "-200.00", tone: "down" });
    expect(t.stats.map((s) => s.value.text)).toEqual(["6,185.00", "-115.00"]);
    expect(filterRows(t.rows, "510300", null)).toHaveLength(1);
    expect(filterRows(t.rows, "平安银行", null)).toHaveLength(1);
  });

  it("query_positions 多账户：账户列置尾，首列恒为冻结的「标的」", () => {
    const positions = [...FIXTURES.query_positions.positions, { ...FIXTURES.query_positions.positions[0], account_id: "A2" }];
    const t = table(view("query_positions", { positions }));
    expect(t.columns[0]).toMatchObject({ id: "symbol", sticky: true });
    expect(t.columns.filter((c) => c.sticky).map((c) => c.id)).toEqual(["symbol"]);
    expect(colIds(t)[colIds(t).length - 1]).toBe("account_id");
    expect(cell(t, 2, "account_id").text).toBe("A2");
  });

  it("query_positions 列排序：数值列默认降序、文本列默认升序、缺失值恒置底、同值保持稳定次序", () => {
    const positions = [
      {
        account_id: "A10",
        symbol: "600000.SH",
        total_qty: 500,
        available_qty: 500,
        frozen_qty: null,
        cost_price_e4: 100_000,
        last_price_e4: 100_000,
        market_value_e4: 50_000_000, // 5,000.00（字符序 > "22,000.00"，数值序 < 22,000.00）
        unrealized_pnl_e4: 0,
        obs_us: 0,
      },
      {
        account_id: "A2",
        symbol: "000001.SZ",
        total_qty: 200,
        available_qty: 100,
        frozen_qty: 100,
        cost_price_e4: 120_000,
        last_price_e4: 110_000,
        market_value_e4: 220_000_000, // 22,000.00
        unrealized_pnl_e4: -2_000_000,
        obs_us: OBS_US + 1000,
      },
      {
        account_id: "A2",
        symbol: "510300.SH",
        total_qty: 1000,
        available_qty: 1000,
        frozen_qty: 0,
        cost_price_e4: 39_000,
        last_price_e4: 39_850,
        market_value_e4: null,
        unrealized_pnl_e4: 850_000,
        obs_us: OBS_US,
      },
      {
        account_id: "A1",
        symbol: "159915.SZ",
        total_qty: 500,
        available_qty: 500,
        frozen_qty: null,
        market_value_e4: null,
        unrealized_pnl_e4: null,
        obs_us: OBS_US,
      },
    ];
    const t = table(view("query_positions", { positions }));
    const byCol = Object.fromEntries(t.columns.map((c) => [c.id, c.defaultSort]));
    expect(byCol["symbol"]).toBe("asc");
    expect(byCol["name"]).toBe("asc");
    expect(byCol["account_id"]).toBe("asc");
    for (const numCol of [
      "total_qty",
      "available_qty",
      "frozen_qty",
      "yesterday_qty",
      "today_qty",
      "on_road_qty",
      "cost_price_e4",
      "last_price_e4",
      "market_value_e4",
      "unrealized_pnl_e4",
      "obs_us",
    ]) {
      expect(byCol[numCol], numCol).toBe("desc");
    }

    const syms = (s: { key: string; dir: "asc" | "desc" } | null): string[] =>
      sortRows(t.rows, s).map((r) => r.cells["symbol"]!.text);

    // 未排序返回同一引用
    expect(sortRows(t.rows, null)).toBe(t.rows);
    // 市值：按定点整数而非千分位字符串排序，null 升/降序均置底且同为 null 保持原次序
    expect(syms({ key: "market_value_e4", dir: "desc" })).toEqual(["000001.SZ", "600000.SH", "510300.SH", "159915.SZ"]);
    expect(syms({ key: "market_value_e4", dir: "asc" })).toEqual(["600000.SH", "000001.SZ", "510300.SH", "159915.SZ"]);
    // 浮动盈亏：正 > 0 > 负，null 恒置底
    expect(syms({ key: "unrealized_pnl_e4", dir: "desc" })).toEqual(["510300.SH", "600000.SH", "000001.SZ", "159915.SZ"]);
    expect(syms({ key: "unrealized_pnl_e4", dir: "asc" })).toEqual(["000001.SZ", "600000.SH", "510300.SH", "159915.SZ"]);
    // 总持仓：同为 500 的两行保持输入相对顺序（600000.SH 在 159915.SZ 前）
    expect(syms({ key: "total_qty", dir: "desc" })).toEqual(["510300.SH", "600000.SH", "159915.SZ", "000001.SZ"]);
    // 观测时间：obs_us <= 0 哨兵同 "--" 归入缺失值置底
    expect(syms({ key: "obs_us", dir: "asc" })).toEqual(["510300.SH", "159915.SZ", "000001.SZ", "600000.SH"]);
    // 标的 / 账户字符串排序（含自然数字序 A1 < A2 < A10）
    expect(syms({ key: "symbol", dir: "asc" })).toEqual(["000001.SZ", "159915.SZ", "510300.SH", "600000.SH"]);
    expect(syms({ key: "account_id", dir: "asc" })).toEqual(["159915.SZ", "000001.SZ", "510300.SH", "600000.SH"]);
  });

  it("query_debts：名称列 + 类型徽章 + 融资/融券芯片 + 汇总", () => {
    const t = table(view("query_debts"));
    expect(colIds(t).slice(0, 2)).toEqual(["symbol", "name"]);
    expect(cell(t, 0, "name").text).toBe("浦发银行");
    expect(cell(t, 1, "name").text).toBe("--");
    expect(filterRows(t.rows, "浦发", null)).toHaveLength(1);
    expect(cell(t, 0, "kind")).toMatchObject({ text: "融资", as: "tag", tone: "accent", title: "FIN" });
    expect(cell(t, 0, "open_date")).toEqual({ text: "2026-11-01", title: "20261101" });
    expect(cell(t, 1, "open_date").text).toBe("--");
    expect(filterRows(t.rows, "", t.chips!.find((c) => c.id === "SLO"))).toHaveLength(1);
    expect(t.stats.map((s) => s.value.text)).toEqual(["1 / 1", "10,000.00", "150.00", "2 条"]);
    expect(t.stats[3]!.label).toBe("缺利率");
  });

  it("query_account STOCK：仅基础资产，未知键进入「其他字段」", () => {
    const vm = view("query_account", { ...FIXTURES.query_account, future_ratio: 7 });
    const k = kv(vm);
    expect(k.groups.map((g) => g.title)).toEqual(["基础资产", "快照时间", "其他字段"]);
    expect(kvItem(k, "account_type")).toMatchObject({ text: "普通账户", as: "tag", title: "STOCK" });
    expect(kvItem(k, "total_asset_e4").text).toBe("100,000.00");
    expect(kvItem(k, "frozen_cash_e4").text).toBe("--");
    expect(kvItem(k, "future_ratio").text).toBe("7");
    expect(k.groups[2]!.items[0]!.label).toBe("future_ratio");
  });

  it("query_account CREDIT：两融分组 + 维保比例分级着色", () => {
    const vm = view("query_account", { account_id: "C1", account_type: "CREDIT", maintenance_ratio_bp: 14000, net_asset_e4: 1, obs_us: OBS_US });
    const k = kv(vm);
    expect(k.groups.map((g) => g.title)).toEqual(["基础资产", "两融核心与负债", "两融额度与专户", "利息费用与快照时间"]);
    expect(kvItem(k, "maintenance_ratio_bp")).toEqual({ text: "140.00%", tone: "warn" });
    expect(kpi(vm, "maintenance_ratio_bp").tone).toBe("warn");
    expect(maintenanceTone(12_999)).toBe("danger");
    expect(maintenanceTone(15_000)).toBe("ok");
  });

  it("query_account CREDIT：柜台未返回冻结资金 / 持仓盈亏时不显示空「--」行；返回时照常显示", () => {
    const base = { account_id: "C1", account_type: "CREDIT", total_asset_e4: 1, net_asset_e4: 1, obs_us: OBS_US };
    const rawKeys = (k: KvVM): string[] => k.groups.flatMap((g) => g.items.map((i) => i.rawKey));
    const absent = rawKeys(kv(view("query_account", base)));
    expect(absent).not.toContain("position_pnl_e4");
    expect(absent).not.toContain("frozen_cash_e4");
    expect(absent).toContain("total_asset_e4");
    const present = kv(view("query_account", { ...base, position_pnl_e4: -10_000, frozen_cash_e4: 0 }));
    expect(kvItem(present, "position_pnl_e4")).toEqual({ text: "-1.00", tone: "down" });
    expect(kvItem(present, "frozen_cash_e4").text).toBe("0.00");
  });

  it("query_account CREDIT：合约利息常显、息费旧字段存在才显示（#21）", () => {
    const base = { account_id: "C1", account_type: "CREDIT", net_asset_e4: 1, fin_interest_e4: 11_611_900, obs_us: OBS_US };
    const rawKeys = (k: KvVM): string[] => k.groups.flatMap((g) => g.items.map((i) => i.rawKey));
    const k = kv(view("query_account", { ...base, future_x: 1 }));
    expect(kvItem(k, "fin_interest_e4").text).toBe("1,161.19");
    expect(kvItem(k, "fin_interest_e4").title).toContain("m_dFinCompactInterest");
    expect(kvItem(k, "slo_interest_e4")).toEqual({ text: "--" });
    expect(rawKeys(k)).not.toContain("fin_fee_e4");
    expect(rawKeys(k)).not.toContain("slo_fee_e4");
    expect(k.groups.find((g) => g.id === "extra")!.items.map((i) => i.rawKey)).toEqual(["future_x"]);

    const withFee = kv(view("query_account", { ...base, fin_fee_e4: 0 }));
    expect(kvItem(withFee, "fin_fee_e4").text).toBe("0.00");
    expect(withFee.groups.find((g) => g.id === "fee")!.items.map((i) => i.rawKey)).toEqual([
      "fin_interest_e4",
      "slo_interest_e4",
      "fin_fee_e4",
      "obs_us",
    ]);
  });

  it("query_debts：已还 / 息费 / 年利率 / 展期列 + 对账标记（#21）", () => {
    const fin = {
      compact_id: "C1", kind: "FIN", symbol: "600000.SH",
      orig_amount_e4: 106_697_700 + 80_000_000 + 200, repaid_amount_e4: 106_697_700, remaining_amount_e4: 80_000_000,
      total_interest_e4: 316_400, repaid_interest_e4: 145_900, interest_e4: 170_500,
      rate_bp: 329, defer_times: 1, renewal_status: 50,
    };
    const finPenny = { ...fin, compact_id: "C2", orig_amount_e4: 106_697_700 + 80_000_000 + 100, renewal_status: 60 };
    const slo = { ...fin, compact_id: "C3", kind: "SLO", orig_amount_e4: 999_999_999 };
    const t = table(view("query_debts", { debts: [fin, finPenny, slo] }));
    const ids = colIds(t);
    expect(ids.slice(ids.indexOf("orig_amount_e4"), ids.indexOf("renewal_status") + 1)).toEqual([
      "orig_amount_e4",
      "repaid_amount_e4",
      "remaining_amount_e4",
      "total_interest_e4",
      "repaid_interest_e4",
      "interest_e4",
      "rate_bp",
      "defer_times",
      "renewal_status",
    ]);
    expect(cell(t, 0, "rate_bp").text).toBe("3.29%");
    expect(cell(t, 0, "renewal_status")).toEqual({ text: "审批通过", as: "tag", tone: "ok", title: "50" });
    expect(cell(t, 1, "renewal_status").text).toBe("未知(60)");
    expect(cell(t, 0, "defer_times").text).toBe("1");
    expect(cell(t, 0, "total_interest_e4").text).toBe("31.64");

    // 金额偏差 2 分 → 告警色 + 偏差说明；息费恒等成立 → 无色；1 分舍入与融券行一律不标
    expect(cell(t, 0, "repaid_amount_e4")).toMatchObject({ text: "10,669.77", tone: "warn" });
    expect(cell(t, 0, "repaid_amount_e4").title).toContain("对账偏差 +0.02");
    expect(cell(t, 0, "repaid_interest_e4")).toEqual({ text: "14.59" });
    expect(cell(t, 1, "repaid_amount_e4").tone).toBeUndefined();
    expect(cell(t, 2, "repaid_amount_e4").tone).toBeUndefined();
    expect(t.stats.slice(-2).map((s) => s.value.text)).toEqual(["3.29%", "1 条"]);
    expect(t.stats[t.stats.length - 1]!.value.tone).toBe("warn");

    const ranged = table(view("query_debts", { debts: [{ ...fin, rate_bp: 835 }, { ...finPenny, rate_bp: 0 }, { ...slo, rate_bp: null }] }));
    expect(cell(ranged, 1, "rate_bp").text).toBe("0.00%");
    expect(cell(ranged, 2, "rate_bp").text).toBe("--");
    expect(ranged.stats.find((s) => s.label === "年利率")!.value.text).toBe("0.00% ~ 8.35%");

    // 息费负偏差（-0.02）→ repaid_interest_e4 标 warn；极端安全整数相减溢出不抛错
    const feeBad = { ...finPenny, total_interest_e4: 316_200 };
    const safeGuard = { ...finPenny, orig_amount_e4: Number.MAX_SAFE_INTEGER, repaid_amount_e4: -1000, remaining_amount_e4: 0 };
    const tEdge = table(view("query_debts", { debts: [feeBad, safeGuard] }));
    expect(cell(tEdge, 0, "repaid_interest_e4")).toMatchObject({ text: "14.59", tone: "warn" });
    expect(cell(tEdge, 0, "repaid_interest_e4").title).toContain("息费对账偏差 -0.02");
    expect(cell(tEdge, 1, "repaid_amount_e4").tone).toBeUndefined();
  });
});

describe("sys.logs：5 元位置数组为主、对象形态兜底", () => {
  it("parseLogRecord", () => {
    expect(parseLogRecord([1, OBS_US, "INFO", "a.b", "hi"])).toEqual({ seq: 1, ts_us: OBS_US, level: "INFO", logger: "a.b", message: "hi", extra: {} });
    expect(parseLogRecord({ seq: 2, ts_ms: 5, levelname: "WARN", name: "n", message: "m", k: 1 })).toEqual({
      seq: 2, ts_us: 5000, level: "WARN", logger: "n", message: "m", extra: { k: 1 },
    });
    expect(parseLogRecord([3])).toMatchObject({ seq: 3, ts_us: null, level: "", message: "" });
    expect(parseLogRecord("junk")).toBeNull();
  });

  it("中文列、换行日志列（禁虚拟化）、级别芯片、检索、对象扩展键追加", () => {
    const vm = view("sys.logs");
    const t = table(vm);
    expect(t.rows).toHaveLength(4);
    expect(t.virtualize).toBe(false);
    expect(t.columns.find((c) => c.id === "message")).toMatchObject({ title: "日志内容", wrap: true, rawKey: "record[4] (message)" });
    expect(cell(t, 0, "ts").text).toBe("21:13:20.000");
    expect(cell(t, 1, "level")).toMatchObject({ text: "ERROR", as: "tag", tone: "danger" });
    expect(cell(t, 1, "message").text).toBe("boom\nTraceback line");
    const chip = (id: string): ChipDef => t.chips!.find((c) => c.id === id)!;
    expect(filterRows(t.rows, "", chip("ERROR")).map((r) => r.key)).toEqual(["s102#1", "s103#2"]);
    expect(filterRows(t.rows, "", chip("WARNING"))).toHaveLength(1);
    expect(filterRows(t.rows, "pump", chip("all"))).toHaveLength(1);
    expect(colIds(t)).toContain("x:thread");
    expect(kpi(vm, "log_mode")).toMatchObject({ text: "仅内存环缓冲", title: "memory" });
  });
});

describe("sys.info：分组、API 路由表、泵统计", () => {
  it("api_layers 拆分为 标准 API | 解析层 | 宿主绑定名（排序）", () => {
    expect(parseApiLayers({ b: "C:x", a: "G:y:z", c: "plain" })).toEqual([
      { canonical: "a", layer: "G", actual: "y:z" },
      { canonical: "b", layer: "C", actual: "x" },
      { canonical: "c", layer: "", actual: "plain" },
    ]);
    const vm = view("sys.info");
    expect(vm.tabs.map((t) => t.label)).toEqual(["运行概况", "API 路由表 (3)"]);
    const t = table(vm, 1);
    expect(t.columns.map((c) => c.title)).toEqual(["标准 API", "解析层", "宿主绑定名"]);
    expect(cell(t, 0, "canonical").text).toBe("get_full_tick");
    expect(cell(t, 0, "layer")).toMatchObject({ text: "CTX", as: "tag", tone: "ok" });
    expect(filterRows(t.rows, "passorder", null)).toHaveLength(1);
  });

  it("pump 8 字段展开；driver 统计分组；pump=null 显示未启用；缺失 API 红色芯片；caps 缺省不显示", () => {
    const k = kv(view("sys.info"));
    expect(k.groups.map((g) => g.title)).toEqual([
      "身份与运行",
      "日志与任务队列",
      "行情订阅与孤儿回收",
      "能力与缺失",
      "常驻泵统计（pump）",
      "驱动统计（driver）",
    ]);
    expect(k.groups[4]!.items).toHaveLength(8);
    expect(kvItem(k, "pump_jitter_p99_ms").text).toBe("1.25 ms");
    expect(kvItem(k, "rx_bytes").text).toBe("204,800 B");
    const miss = kvItem(k, "missing_api");
    expect(miss.chips!.map((c) => [c.text, c.tone])).toEqual([["get_etf_info", "danger"]]);
    expect(kvItem(k, "dispatch_mode")).toMatchObject({ text: "常驻单线程", title: "resident" });
    expect(kvItem(k, "resident_driver")).toMatchObject({ text: "阻塞常驻（init 内循环）", title: "blocking" });
    expect(k.groups[5]!.items.some((i) => i.rawKey === "driver.ticks")).toBe(true);
    expect(kvItem(k, "log_ring_dropped").tone).toBe("warn");
    expect(k.groups.flatMap((g) => g.items).some((i) => i.rawKey === "caps")).toBe(false);
    const k2 = kv(view("sys.info", { ...FIXTURES["sys.info"], pump: null, driver: null, caps: ["x"], missing_api: [] }));
    expect(kvItem(k2, "pump").text).toBe("未启用（pump=null）");
    expect(k2.groups.some((g) => g.title === "驱动统计（driver）")).toBe(false);
    expect(kvItem(k2, "caps").chips).toHaveLength(1);
    expect(kvItem(k2, "missing_api")).toEqual({ text: "无", tone: "ok" });
  });

  it("未知/旧版 dispatch_mode 走 rawFallback 原样透传；无 resident_driver 的旧载荷回退为破折号且保留透传字段", () => {
    const legacyBridgeVm = view("sys.info", { ...FIXTURES["sys.info"], dispatch_mode: "bridge" });
    expect(kvItem(kv(legacyBridgeVm), "dispatch_mode")).toEqual({ text: "bridge", title: "bridge", tone: "muted" });
    expect(kpi(legacyBridgeVm, "dispatch_mode")).toEqual({ text: "bridge", title: "bridge", tone: "muted" });

    const { resident_driver: _dropDriver, driver: _dropStats, ...rest } = FIXTURES["sys.info"];
    void _dropDriver;
    void _dropStats;
    const legacyPayload = { ...rest, dispatch_mode: "direct", subscribe_thread: "main" };
    const kLegacy = kv(view("sys.info", legacyPayload));
    expect(kvItem(kLegacy, "dispatch_mode")).toEqual({ text: "direct", title: "direct", tone: "muted" });
    expect(kvItem(kLegacy, "resident_driver")).toEqual({ text: "--" });
    expect(kLegacy.groups.some((g) => g.title === "驱动统计（driver）")).toBe(false);
    const extra = kLegacy.groups.find((g) => g.title === "其他字段");
    expect(extra?.items.some((i) => i.rawKey === "subscribe_thread" && i.value.text === "main")).toBe(true);
  });
});

describe("ETF / 债券", () => {
  it("etf_info 未拉成份股：单标签 + 提示", () => {
    const vm = view("etf_info");
    expect(vm.tabs.map((t) => t.label)).toEqual(["申赎概况"]);
    expect(kv(vm).note).toContain("include_stocks");
    expect(kpi(vm, "enable_redemption")).toMatchObject({ text: "禁止", tone: "danger" });
  });

  it("etf_info 已拉成份股但篮子为空：不提示改 include_stocks", () => {
    for (const raw of [{ stocks: {} }, { stocks: [] }, {}]) {
      const vm = view("etf_info", { ...FIXTURES.etf_info, constituents_raw: raw });
      expect(vm.tabs.map((t) => t.label)).toEqual(["申赎概况"]);
      expect(kv(vm).note).toBeUndefined();
    }
  });

  it("etf_info 成份股：dict 形态", () => {
    const stocks = { "600000.SH": { componentName: "浦发银行", componentVolume: 1000, cashReplaceFlag: 1, extra_k: "e" }, "000001.SZ": 500 };
    const vm = view("etf_info", { ...FIXTURES.etf_info, constituents_raw: { stocks } });
    expect(vm.tabs.map((t) => t.label)).toEqual(["申赎概况", "成份股清单 (2)"]);
    const t = table(vm, 1);
    expect(t.columns.map((c) => c.title)).toEqual(["成份股代码", "名称", "成份股数量", "现金替代标志", "extra_k"]);
    expect(t.columns[2]!.rawKey).toBe("volume / componentVolume");
    expect(cell(t, 0, "volume").text).toBe("1,000");
    expect(cell(t, 1, "volume").text).toBe("500");
    expect(cell(t, 0, "flag")).toMatchObject({ text: "允许替代", title: "1" });
    expect(cell(t, 1, "symbol").text).toBe("000001.SZ");
    expect(filterRows(t.rows, "浦发", null)).toHaveLength(1);
  });

  it("etf_info 成份股：array 形态（字符串 + 对象，即使行内无名称仍保留名称列并支持 names 映射）", () => {
    expect(parseEtfConstituents(["600000.SH", { code: "000001.SZ", volume: 3 }, 7])).toEqual([
      { symbol: "600000.SH" },
      { code: "000001.SZ", volume: 3, symbol: "000001.SZ" },
    ]);
    const vm = view("etf_info", {
      ...FIXTURES.etf_info,
      constituents_raw: { stocks: ["600000.SH", { code: "000001.SZ", volume: 3 }], names: { "600000.SH": "浦发银行" } },
    });
    const t = table(vm, 1);
    expect(t.columns.map((c) => c.title)).toEqual(["成份股代码", "名称", "成份股数量"]);
    expect(t.rows).toHaveLength(2);
    expect(cell(t, 0, "name").text).toBe("浦发银行");
    expect(cell(t, 1, "name").text).toBe("--");
    expect(cell(t, 1, "volume").text).toBe("3");
    expect(filterRows(t.rows, "浦发", null)).toHaveLength(1);
    expect(parseEtfConstituents(undefined)).toEqual([]);
  });

  it("bond_info：分组中文键值；field_errors 非空拆出诊断表", () => {
    const vm = view("bond_info");
    expect(vm.tabs).toHaveLength(1);
    const k = kv(vm);
    expect(k.groups.map((g) => g.title)).toEqual(["可转债实时估值", "债券静态要素"]);
    expect(kvItem(k, "cb_state")).toMatchObject({ text: "正常（含转股估值）", as: "tag", tone: "ok" });
    expect(kvItem(k, "bond_last_e4").text).toBe("123.456");
    expect(kvItem(k, "conv_premium_ratio_bp")).toEqual({ text: "+48.15%", tone: "up" });
    expect(kvItem(k, "is_municipal")).toEqual({ text: "否", title: "false" });
    const vm2 = view("bond_info", { ...FIXTURES.bond_info, field_errors: { rating: "E_NO_FIELD", WeirdField: "boom" } });
    expect(vm2.tabs.map((t) => t.label)).toEqual(["债券与转债详情", "字段缺失/报错 (2)"]);
    const t = table(vm2, 1);
    expect(cell(t, 0, "field")).toEqual({ text: "信用评级 (rating)", title: "rating" });
    expect(cell(t, 1, "field").text).toBe("WeirdField");
    expect(cell(t, 0, "err").tone).toBe("danger");
  });

  it("bond_info：债价 / 正股 / 转股价按值精度展示，3~4 位小数不被截断", () => {
    const vm = view("bond_info", {
      ...FIXTURES.bond_info,
      bond_last_e4: 1_234_567,
      underlying_symbol: "510300.SH",
      underlying_last_e4: 39_850,
      conv_price_e4: 123_456,
      conv_value_e4: 1_000_000,
    });
    const k = kv(vm);
    expect(kvItem(k, "bond_last_e4").text).toBe("123.4567");
    expect(kvItem(k, "underlying_last_e4").text).toBe("3.985");
    expect(kvItem(k, "conv_price_e4").text).toBe("12.3456");
    expect(kvItem(k, "conv_value_e4").text).toBe("100.00");
    expect(kpi(vm, "bond_last_e4").text).toBe("123.4567");
    expect(kpi(vm, "conv_price_e4").text).toBe("12.3456");
    expect(kpi(vm, "underlying_symbol / underlying_last_e4").text).toBe("510300.SH 3.985");
  });

  it("etf_valuation：带符号折溢价着色", () => {
    const vm = view("etf_valuation");
    expect(kpi(vm, "iopv_premium_ratio_bp")).toEqual({ text: "+0.05%", tone: "up" });
    expect(kpi(vm, "nav_premium_ratio_bp")).toEqual({ text: "-0.13%", tone: "down" });
    expect(kvItem(kv(vm), "nav_trading_day").text).toBe("2026-12-03");
  });
});

describe("get_market_data：中文 K 线表、整数涨跌幅、排序、虚拟化", () => {
  it("changeBp：纯整数 round-half-away-from-zero（浮点路径在此处会算错）", () => {
    // 浮点：(19999/20000 − 1) × 10000 = −0.49999999999994493 → Math.round → −0（错，应为 −1bp）
    expect(Math.round((19_999 / 20_000 - 1) * 10_000)).toBe(-0);
    expect(changeBp(20_001, 20_000)).toBe(1);
    expect(changeBp(19_999, 20_000)).toBe(-1);
    expect(changeBp(30_015, 30_000)).toBe(5);
    expect(changeBp(20_000, 20_000)).toBe(0);
    expect(changeBp(10, 0)).toBeNull();
    expect(changeBp(1.5, 1)).toBeNull();
  });

  it("行按时间升序，首根涨跌幅 --，收盘相对前收红涨绿跌", () => {
    const vm = view("get_market_data");
    const b = vm.tabs[0]!.body as KlineVM;
    expect(b.kind).toBe("kline");
    expect(b.bars.map((x) => x.t_ms)).toEqual([1_781_541_005_000, 1_781_541_065_000, 1_781_541_125_000]);
    const t = b.table;
    expect(t.columns.map((c) => c.title)).toEqual(["时间", "开盘", "最高", "最低", "收盘", "涨跌幅", "成交量", "成交额(元)"]);
    expect(cell(t, 0, "t_ms").text).toBe("2026-06-16 00:30");
    expect(cell(t, 0, "chg").text).toBe("--");
    expect(cell(t, 1, "chg")).toEqual({ text: "+0.01%", tone: "up" });
    expect(cell(t, 1, "c_e4")).toEqual({ text: "2.000", tone: "up" });
    expect(cell(t, 2, "chg")).toEqual({ text: "-5.00%", tone: "down" });
    expect(cell(t, 2, "a_e4").text).toBe("--");
    expect(colIds(t)).not.toContain("x:prev_c_e4");
    expect(orderRows(t.rows, "desc")[0]!.key).toBe("1781541125000#2");
    expect(t.order!.default).toBe("desc");
    expect(kpi(vm, "period").text).toBe("1 分钟 (1m)");
  });

  it("日线时间列仅日期；5000 根自动虚拟化 + 截断提示", () => {
    const bars = mkBars(5000);
    const vm = view("get_market_data", { ...FIXTURES.get_market_data, period: "1d", bars, n_bars: 6000, truncated: true });
    const t = table(vm);
    expect(t.rows).toHaveLength(5000);
    expect(t.virtualize).toBeUndefined();
    expect(t.columns.some((c) => c.wrap)).toBe(false);
    expect(cell(t, 0, "t_ms").text).toBe("2026-06-16");
    expect(kpi(vm, "truncated")).toMatchObject({ tone: "warn", as: "tag", text: "已截断，仅显示最近 5,000 根" });
    expect(kpi(vm, "n_bars").text).toBe("6,000（显示 5,000）");
  });
});

describe("quote_snapshot / get_full_tick 复用五档视图", () => {
  it("subscribed 为 string[]；行情摘要含涨跌额/涨跌幅；交易所时间 0 → --", () => {
    const q = view("quote_snapshot").tabs[0]!.body as QuoteVM;
    expect(q.kind).toBe("quote");
    expect(q.mode).toBe("subscribe");
    expect(q.dp).toBe(3);
    const head = Object.fromEntries(q.head.map((s) => [s.label, s.value.text]));
    expect(head["最新价"]).toBe("3.985");
    expect(head["涨跌额"]).toBe("+0.005");
    expect(head["涨跌幅"]).toBe("+0.13%");
    expect(head["今开"]).toBe("3.970");
    expect(head["首帧耗时"]).toBe("30.50 ms");
    expect(head["行情延迟"]).toBe("12 ms");
    const foot = Object.fromEntries(q.foot.map((s) => [s.label, s.value.text]));
    expect(foot["订阅标的"]).toBe("510300.SH");
    expect(foot["交易所时间"]).toBe("--");
    expect(foot["网关接收"]).toBe("2026-12-04 21:13:20.000");
    expect(q.book.bidPx).toHaveLength(5);
  });

  it("get_full_tick：主动拉取标注 + 原始 tick 行保留折叠", () => {
    const q = view("get_full_tick").tabs[0]!.body as QuoteVM;
    expect(q.mode).toBe("active_pull");
    expect(q.rawRow).toEqual([1, 2, 3, "x"]);
    expect(q.head.find((s) => s.label === "新鲜度")!.value).toMatchObject({ text: "陈旧", tone: "warn" });
    expect(q.head.some((s) => s.label === "首帧耗时")).toBe(false);
  });

  function quoteHead(patch: Record<string, unknown>): Record<string, Cell> {
    const q = view("get_full_tick", { quote: { ...QUOTE, ...patch } }).tabs[0]!.body as QuoteVM;
    return Object.fromEntries(q.head.map((s) => [s.label, s.value]));
  }

  it("集合竞价前 / 停牌 0 价哨兵 → --，绝不出现「-100.00%」假跌停", () => {
    const h = quoteHead({ last_e4: 0, open_e4: 0, high_e4: 0, low_e4: 0, pre_close_e4: 39_800 });
    for (const k of ["最新价", "涨跌额", "涨跌幅", "今开", "最高", "最低"]) expect(h[k], k).toEqual({ text: "--" });
    expect(h["昨收"]!.text).toBe("3.980");
    for (const c of Object.values(h)) expect(c.text).not.toContain("-100");
  });

  it("昨收缺失（0）时涨跌额 / 涨跌幅为 --，最新价照常且不着色", () => {
    const h = quoteHead({ pre_close_e4: 0 });
    expect(h["涨跌额"]).toEqual({ text: "--" });
    expect(h["涨跌幅"]).toEqual({ text: "--" });
    expect(h["昨收"]).toEqual({ text: "--" });
    expect(h["最新价"]).toEqual({ text: "3.985" });
  });
});

describe("板块 / 交易日 / 对账 / 可撤 / 心跳", () => {
  it("sector_list / sector_stocks：序号 + 名称列 + 中文列 + 市场推导", () => {
    const sl = table(view("sector_list"));
    expect(sl.columns.map((c) => c.title)).toEqual(["序号", "板块名称"]);
    expect(sl.unit).toBe("个板块");
    const vm = view("sector_stocks");
    const ss = table(vm);
    expect(ss.columns.map((c) => c.title)).toEqual(["序号", "标的代码", "名称", "市场"]);
    expect(cell(ss, 0, "name").text).toBe("浦发银行");
    expect(cell(ss, 2, "name").text).toBe("--");
    expect(filterRows(ss.rows, "平安", null)).toHaveLength(1);
    expect(cell(ss, 0, "market")).toEqual({ text: "上交所", title: "SH" });
    expect(cell(ss, 1, "market").text).toBe("深交所");
    expect(kpi(vm, "symbols 后缀").text).toBe("1 / 2");
    expect(vm.kpis.some((s) => s.rawKey === "names")).toBe(false);
  });

  it("trading_dates：星期列 + 年月过滤（2026-11 / 202611）", () => {
    const vm = view("trading_dates");
    const t = table(vm);
    expect(cell(t, 3, "d").text).toBe("2026-12-04");
    expect(cell(t, 3, "wd").text).toBe("周五");
    expect(filterRows(t.rows, "2026-11", null)).toHaveLength(2);
    expect(filterRows(t.rows, "202611", null)).toHaveLength(2);
    expect(kpi(vm, "market").text).toBe("上交所 (SH)");
    expect(kpi(vm, "dates[0] ~ dates[-1]").text).toBe("2026-10-30 ~ 2026-12-04");
  });

  it("reconcile / can_cancel_order / sys.ping", () => {
    const rc = view("reconcile");
    expect(kpi(rc, "result")).toMatchObject({ text: "正常", tone: "ok", as: "dot" });
    expect(kpi(rc, "changed_orders").tone).toBe("accent");
    expect(kvItem(kv(rc), "trigger")).toMatchObject({ text: "手动", title: "manual" });
    const cc = view("can_cancel_order");
    expect(kpi(cc, "cancellable").text).toBe("当前可撤单");
    expect(kvItem(kv(cc), "cancellable")).toMatchObject({ text: "可撤", as: "tag", tone: "ok" });
    const pg = view("sys.ping");
    expect(kpi(pg, "instance_id")).toEqual({ text: "abcdef01…", title: "abcdef0123456789", mono: true });
  });

  it("get_instrument_detail：KPI + 基础资料 + 原始合约字段表", () => {
    const vm = view("get_instrument_detail");
    expect(vm.tabs.map((t) => t.label)).toEqual(["基础资料", "原始合约字段 (4)"]);
    expect(kpi(vm, "suspended")).toMatchObject({ text: "正常", tone: "ok" });
    expect(kpi(vm, "up_limit_e4")).toEqual({ text: "4.384", tone: "up" });
    expect(kvItem(kv(vm), "exchange").text).toBe("上交所 (SH)");
    expect(kvItem(kv(vm), "float_volume").text).toBe("1,000,000 股");
    const raw = table(vm, 1);
    expect(raw.rows.map((r) => r.key)).toEqual(["InstrumentName", "IsTrading", "OpenDate", "PriceTick"]);
    expect(filterRows(raw.rows, "tick", null)).toHaveLength(1);
  });
});

describe("SKIP / FAIL 提示与 error.data 结构化", () => {
  it("普通账户查两融负债 → 跳过提示", () => {
    const vm = buildProbeView(mkResp("query_debts", null, { status: "SKIP", summary: "普通账户无两融负债" }));
    expect(vm.notice).toEqual({ tone: "skip", title: "已跳过", code: null, msg: "普通账户无两融负债" });
    expect(vm.tabs).toEqual([]);
  });

  it("download_history FAIL：error.data.failed 渲染失败明细表（含名称列且 names 不进错误详情）", () => {
    const vm = buildProbeView(
      mkResp("download_history", null, {
        status: "FAIL",
        error: {
          code: "E_QMT_EXCEPTION",
          msg: "download job j failed",
          data: {
            failed: [["000001.SZ", "E_X", "no data"], ["600000.SH", "E_Y", "timeout"]],
            names: { "000001.SZ": "平安银行" },
            hint: "retry",
          },
        },
      }),
    );
    expect(vm.notice).toMatchObject({ tone: "danger", code: "E_QMT_EXCEPTION", msg: "download job j failed" });
    expect(vm.tabs.map((t) => t.label)).toEqual(["失败明细 (2)", "错误详情"]);
    const t = table(vm);
    expect(t.columns.map((c) => c.title)).toEqual(["标的", "名称", "错误码", "失败原因"]);
    expect(cell(t, 0, "name").text).toBe("平安银行");
    expect(cell(t, 1, "name").text).toBe("--");
    expect(cell(t, 1, "msg").text).toBe("timeout");
    expect(filterRows(t.rows, "平安", null)).toHaveLength(1);
    expect(kvItem(kv(vm, 1), "hint").text).toBe("retry");
    expect(kv(vm, 1).groups.flatMap((g) => g.items).some((i) => i.rawKey === "names")).toBe(false);
  });

  it("download_history OK 且有失败项：第 2 标签「失败明细」", () => {
    const vm = view("download_history");
    expect(vm.tabs.map((t) => t.label)).toEqual(["任务状态", "失败明细 (1)"]);
  });
});

describe("表格交互纯函数", () => {
  it("filterRows 无条件时返回同一引用（避免无谓重置滚动）", () => {
    const t = table(view("query_positions"));
    expect(filterRows(t.rows, "  ", null)).toBe(t.rows);
    expect(filterRows(t.rows, "", { id: "all", label: "全部" })).toBe(t.rows);
    expect(orderRows(t.rows, "asc")).toBe(t.rows);
  });

  it("virtualWindow：定高窗口 + 上下缓冲 + 越界夹紧", () => {
    expect(virtualWindow(5000, 28 * 1000, 420)).toEqual({ start: 985, end: 1030, padTop: 985 * 28, padBottom: (5000 - 1030) * 28 });
    expect(virtualWindow(5000, 0, 420)).toEqual({ start: 0, end: 45, padTop: 0, padBottom: (5000 - 45) * 28 });
    const tail = virtualWindow(5000, 1e9, 420);
    expect(tail.end).toBe(5000);
    expect(tail.padBottom).toBe(0);
    expect(virtualWindow(10, 0, 420)).toEqual({ start: 0, end: 10, padTop: 0, padBottom: 0 });
  });

  it("sumInt：整数求和；溢出 / 非安全整数 → null", () => {
    expect(sumInt([{ a: 1 }, { a: 2 }, { b: 3 }], "a")).toBe(3);
    expect(sumInt([{ b: 1 }], "a")).toBeNull();
    expect(sumInt([{ a: 1.5 }], "a")).toBeNull();
    expect(sumInt([{ a: Number.MAX_SAFE_INTEGER }, { a: 1 }], "a")).toBeNull();
  });

  it("genericCell 兜底：数组 / 布尔 / 8 位日期 / 嵌套对象", () => {
    expect(genericCell("caps", ["a", "b"]).text).toBe("a, b");
    expect(genericCell("flag", true)).toEqual({ text: "是", title: "true" });
    expect(genericCell("trade_date", "20261204")).toEqual({ text: "2026-12-04", title: "20261204" });
    expect(genericCell("obj", { a: 1 })).toEqual({ text: '{"a":1}', title: '{"a":1}', mono: true });
    expect(genericCell("x", null).text).toBe("--");
  });

  it("resolveChip：选中芯片消失（sessionTag 清空）时不过滤且高亮回落首个芯片", () => {
    const withTag = table(view("query_orders", FIXTURES.query_orders, "Q10AB0001Z7"));
    expect(resolveChip(withTag.chips, "session")).toMatchObject({ activeId: "session", chip: { id: "session" } });
    const cleared = table(view("query_orders"));
    expect(resolveChip(cleared.chips, "session")).toEqual({ chip: null, activeId: "all" });
    expect(filterRows(cleared.rows, "", resolveChip(cleared.chips, "session").chip)).toBe(cleared.rows);
    expect(resolveChip(undefined, "session")).toEqual({ chip: null, activeId: null });
  });

  it("nextSort / resolveSort / compareSortValues：三态切换、换列重置、列消失兜底、无 -0", () => {
    // 数值列：null -> desc -> asc -> null
    const s1 = nextSort(null, "market_value_e4", "desc");
    expect(s1).toEqual({ key: "market_value_e4", dir: "desc" });
    const s2 = nextSort(s1, "market_value_e4", "desc");
    expect(s2).toEqual({ key: "market_value_e4", dir: "asc" });
    expect(nextSort(s2, "market_value_e4", "desc")).toBeNull();
    // 换列直接进入新列默认方向
    expect(nextSort(s2, "symbol", "asc")).toEqual({ key: "symbol", dir: "asc" });
    expect(nextSort({ key: "symbol", dir: "asc" }, "symbol", "asc")).toEqual({ key: "symbol", dir: "desc" });
    expect(nextSort({ key: "symbol", dir: "desc" }, "symbol", "asc")).toBeNull();

    // 多账户 -> 单账户隐藏 account_id 列时回退 null
    const singleCols = table(view("query_positions")).columns;
    expect(resolveSort(singleCols, { key: "account_id", dir: "asc" })).toBeNull();
    expect(resolveSort(singleCols, { key: "market_value_e4", dir: "desc" })).toEqual({ key: "market_value_e4", dir: "desc" });
    expect(resolveSort(singleCols, null)).toBeNull();

    // 相等比较恒返回 +0（避免 Object.is(-0, 0) === false）
    expect(compareSortValues(10, 10, "desc")).toBe(0);
    expect(compareSortValues(null, undefined, "desc")).toBe(0);
  });

  it("nextScrollTop：函数式归约，同批次快滚离开再滚回不会被吞（虚拟视口不留白）", () => {
    expect(nextScrollTop(0, VT_ROW_H - 1)).toBe(0);
    expect(nextScrollTop(0, VT_ROW_H * 100)).toBe(VT_ROW_H * 100);
    // 同一 React 批次内两次 onScroll：先滚到第 100 行，再滚回第 0 行 → 最终必须回到第 0 行
    const events = [VT_ROW_H * 100, 5];
    expect(events.reduce((prev, top) => nextScrollTop(prev, top), 0)).toBe(5);
  });

  it("React key 唯一：K 线重复 t_ms / 日志重复 seq 追加下标", () => {
    const bar = FIXTURES.get_market_data.bars[0]!;
    const k = table(view("get_market_data", { ...FIXTURES.get_market_data, bars: [bar, { ...bar }] }));
    expect(new Set(k.rows.map((r) => r.key)).size).toBe(2);
    const lg = table(view("sys.logs", { ...FIXTURES["sys.logs"], records: [[7, OBS_US, "INFO", "a", "x"], [7, OBS_US, "INFO", "a", "y"], ["?"]] }));
    expect(lg.rows.map((r) => r.key)).toEqual(["s7#0", "s7#1", "i2"]);
  });
});

describe("列宽稳定：虚拟化大表全列定宽，换行表短列定宽", () => {
  function fixedCols(t: TableVM): string[] {
    return t.columns.filter((c) => !c.extra && typeof c.width !== "number").map((c) => c.id);
  }

  it("可能超 200 行进入虚拟滚动的表：全部登记列声明 width", () => {
    const multiOrders = [...FIXTURES.query_orders.orders, { ...FIXTURES.query_orders.orders[0], broker_account_id: "88002" }];
    const multiPos = [...FIXTURES.query_positions.positions, { ...FIXTURES.query_positions.positions[0], account_id: "A2" }];
    const stocks = { "600000.SH": { componentName: "浦发银行", componentVolume: 1, cashReplaceFlag: 1, premiumRatio: 0.1, discountRatio: 0, cashReplaceAmount: 1 } };
    const tables: [string, TableVM][] = [
      ["etf_info", table(view("etf_info", { ...FIXTURES.etf_info, constituents_raw: { stocks } }), 1)],
      ["query_positions", table(view("query_positions", { positions: multiPos }))],
      ["query_debts", table(view("query_debts"))],
      ["query_orders", table(view("query_orders", { ...FIXTURES.query_orders, orders: multiOrders }))],
      ["query_trades", table(view("query_trades"))],
      ["divid_factors", table(view("divid_factors"))],
    ];
    for (const [name, t] of tables) {
      expect(t.columns.some((c) => c.wrap), name).toBe(false);
      expect(fixedCols(t), name).toEqual([]);
    }
    expect(tables[0]![1].columns.map((c) => c.id)).toEqual(["symbol", "name", "volume", "flag", "premium", "discount", "amount"]);
  });

  it("换行表：非换行短列定宽，换行列吸收剩余空间", () => {
    const inst = table(view("get_instrument_detail"), 1);
    const bond = table(view("bond_info", { ...FIXTURES.bond_info, field_errors: { rating: "E" } }), 1);
    const failed = table(view("download_history"), 1);
    for (const t of [inst, bond, failed]) {
      expect(t.columns.some((c) => c.wrap)).toBe(true);
      expect(t.columns.filter((c) => !c.wrap && typeof c.width !== "number")).toEqual([]);
    }
  });
});

describe("受控挂撤单闭环：中文状态 / 阶段 / 守卫 / 结构化摘要", () => {
  const STAGES: StageId[] = ["PERSISTED", "SUBMITTED", "ACCEPTED", "TAG_VERIFIED", "CANCEL_SENT", "CANCELLED"];

  it("字典全覆盖：4 状态 / 6 阶段 / 7 守卫 / 10 订单状态", () => {
    expect(Object.keys(LOOP_STATE_META).sort()).toEqual(["ABORTED", "FAILED", "PASSED", "RUNNING"]);
    expect(Object.keys(LOOP_STAGE_META)).toEqual(STAGES);
    expect(STAGES.map((s) => LOOP_STAGE_META[s].index)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(Object.keys(GUARD_META)).toHaveLength(7);
    expect(Object.keys(ORDER_STATE)).toHaveLength(10);
  });

  it("闭环状态徽章：中文 + 语义色 + title=原值", () => {
    expect(loopStateBadge("RUNNING")).toMatchObject({ label: "运行中", tone: "accent", title: "RUNNING" });
    expect(loopStateBadge("PASSED")).toMatchObject({ label: "闭环通过", tone: "ok" });
    expect(loopStateBadge("FAILED")).toMatchObject({ label: "闭环失败", tone: "danger" });
    expect(loopStateBadge("ABORTED")).toMatchObject({ label: "已中止", tone: "warn" });
    expect(loopStateBadge("NEW")).toMatchObject({ label: "NEW", known: false });
  });

  it("守卫中文名，未知 ID 回退原值", () => {
    expect(guardLabel("G_BELOW_BID")).toBe("低于买一98%");
    expect(guardLabel("G_FUTURE")).toBe("G_FUTURE");
  });

  it("阶段节点：序号中文名 + 累计/本步耗时 + title 原始 StageId", () => {
    const s: StageView = { stage: "ACCEPTED", status: "DONE", at_us: OBS_US, t_us: 12_300, dt_us: 4_500, implied: true, detail: null };
    const d = stageDisplay(s);
    expect(d).toMatchObject({ label: "3. 柜台受理", raw: "ACCEPTED", icon: "✓", cum: "累计 12.300 ms", step: "本步 +4.500 ms" });
    expect(d.title).toContain("ACCEPTED · DONE");
    expect(d.title).toContain("隐含推进");
    const p = stageDisplay({ ...s, stage: "CANCELLED", status: "PENDING", t_us: null, dt_us: null, implied: false, detail: "E_X: boom" });
    expect(p).toMatchObject({ label: "6. 已撤终态", icon: "○", cum: "累计 --", step: "本步 --" });
    expect(p.title).toContain("E_X: boom");
  });

  it("阶段耗时：负 dt_us 不拼出「+-」；非整数微秒不抛错", () => {
    const s: StageView = { stage: "SUBMITTED", status: "DONE", at_us: OBS_US, t_us: 12_345.7, dt_us: -1_000, implied: false, detail: null };
    const d = stageDisplay(s);
    expect(d.step).toBe("本步 -1.000 ms");
    expect(d.cum).toBe("累计 12.346 ms");
    expect(stageDisplay({ ...s, dt_us: 0 }).step).toBe("本步 +0.000 ms");
  });

  it("执行结果摘要 8 项（替代 run/tag/order_uid/state/filled 英文碎片）", () => {
    const v: LoopView = {
      run_id: "run-0123456789abcdef", state: "RUNNING", account_id: "A1", agent_id: "qmt-a", symbol: "510300.SH", biz: "BUY",
      qty: 100, price_e4: 35_870, auto_cancel: true, cancel_delay_ms: 500, t0_us: OBS_US, ended_us: null, order_uid: 77,
      client_order_id: "c1", broker_tag: "Q10AB0001Z7", stages: [], tag_check: null,
      order: { state: "ACCEPTED", filled_qty: 0, broker_order_id: "1001" }, error: null,
    };
    const items = loopSummary(v);
    expect(items.map((i) => i.label)).toEqual(["运行编号", "委托 UID", "柜台合同号", "总耗时", "下单明细", "订单状态", "成交数量", "追踪标签"]);
    for (const i of items) expect(i.rawKey).not.toBe("");
    const by = Object.fromEntries(items.map((i) => [i.label, i.value]));
    expect(by["运行编号"]).toEqual({ text: "run-01234567…", title: "run-0123456789abcdef", mono: true });
    expect(by["总耗时"]).toEqual({ text: "进行中", tone: "accent" });
    expect(by["下单明细"]).toEqual({ text: "买入 510300.SH 100股 @ 3.587", title: "买入 510300.SH 100股 @ 3.587 (biz=BUY)" });
    expect(by["订单状态"]).toMatchObject({ text: "已受理", as: "dot", title: "ACCEPTED" });
    expect(by["成交数量"]).toEqual({ text: "0 / 100" });
    const done = loopSummary({ ...v, state: "PASSED", ended_us: OBS_US + 250_000, order: { state: "FILLED", filled_qty: 100 } });
    const d = Object.fromEntries(done.map((i) => [i.label, i.value]));
    expect(d["总耗时"]!.text).toBe("250.000 ms");
    expect(d["成交数量"]!.tone).toBe("danger");
    expect(d["柜台合同号"]!.text).toBe("--");
    const frac = loopSummary({ ...v, t0_us: OBS_US + 0.25, ended_us: OBS_US + 250_001 });
    expect(frac.find((i) => i.label === "总耗时")!.value.text).toBe("250.001 ms");
  });

  it("点测步骤名中文化", () => {
    expect(stepZh("first_tick")).toBe("首帧到达");
    expect(stepZh("query_orders")).toBe("柜台委托");
    expect(stepZh("mystery")).toBe("mystery");
  });
});
