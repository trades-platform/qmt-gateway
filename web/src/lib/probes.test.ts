import { describe, expect, it } from "vitest";

import type { ProbeDef, ProbeId } from "../api/types";
import { hintText, parseProbeParams, selftestDefs } from "./probes";

const ALL_IDS = {
  "sys.ping": true,
  "sys.info": true,
  "sys.dispatch_status": true,
  query_account: true,
  query_positions: true,
  query_debts: true,
  query_orders: true,
  query_trades: true,
  get_instrument_detail: true,
  get_market_data: true,
  quote_snapshot: true,
  reconcile: true,
  "sys.logs": true,
  get_full_tick: true,
  etf_valuation: true,
  etf_info: true,
  sector_list: true,
  sector_stocks: true,
  divid_factors: true,
  trading_dates: true,
  bond_info: true,
  can_cancel_order: true,
  download_history: true,
} satisfies Record<ProbeId, true>;

/** §5.4.1 冻结目录：23 项，17 项 selftest。 */
function def(
  id: ProbeId,
  opts: { selftest: boolean; params_hint?: Record<string, unknown> | null },
): ProbeDef {
  return {
    id,
    label: id,
    scope: "agent",
    credit_only: false,
    needs_symbol: false,
    selftest: opts.selftest,
    params_hint: opts.params_hint ?? null,
  };
}

const CATALOG: ProbeDef[] = [
  // 前 12 项：selftest=true；除 get_market_data（#9 区间参数）外 params_hint=None
  def("sys.ping", { selftest: true }),
  def("sys.info", { selftest: true }),
  def("sys.dispatch_status", { selftest: true }),
  def("query_account", { selftest: true }),
  def("query_positions", { selftest: true }),
  def("query_debts", { selftest: true }),
  def("query_orders", { selftest: true }),
  def("query_trades", { selftest: true }),
  def("get_instrument_detail", { selftest: true }),
  def("get_market_data", { selftest: true, params_hint: { period: "1d", count: 120, start_time: "", end_time: "" } }),
  def("quote_snapshot", { selftest: true }),
  def("reconcile", { selftest: true }),
  // 新增 11 项
  def("sys.logs", { selftest: true, params_hint: { limit: 100, min_level: "INFO", since_seq: 0 } }),
  def("get_full_tick", { selftest: true }),
  def("etf_valuation", { selftest: false }),
  def("etf_info", { selftest: false, params_hint: { include_stocks: false } }),
  def("sector_list", { selftest: true, params_hint: { category: "" } }),
  def("sector_stocks", { selftest: false, params_hint: { sector: "沪深300" } }),
  def("divid_factors", { selftest: true, params_hint: { start_date: "", end_date: "" } }),
  def("trading_dates", { selftest: true, params_hint: { market: "SH", start_date: "", end_date: "" } }),
  def("bond_info", { selftest: false }),
  def("can_cancel_order", { selftest: false, params_hint: { broker_order_id: "" } }),
  def("download_history", { selftest: false, params_hint: { period: "1d", start_date: "", end_date: "" } }),
];

describe("selftestDefs", () => {
  it("目录 id 集合与 ProbeId 联合穷尽一致（satisfies 编译期 + 运行期）", () => {
    expect(Object.keys(ALL_IDS).sort()).toEqual(CATALOG.map((d) => d.id).sort());
  });

  it("23 项目录返回 17 项且保持顺序", () => {
    expect(CATALOG).toHaveLength(23);
    const st = selftestDefs(CATALOG);
    expect(st).toHaveLength(17);
    expect(st.map((d) => d.id)).toEqual([
      "sys.ping",
      "sys.info",
      "sys.dispatch_status",
      "query_account",
      "query_positions",
      "query_debts",
      "query_orders",
      "query_trades",
      "get_instrument_detail",
      "get_market_data",
      "quote_snapshot",
      "reconcile",
      "sys.logs",
      "get_full_tick",
      "sector_list",
      "divid_factors",
      "trading_dates",
    ]);
  });

  it("非 selftest 集合恰为 6 项", () => {
    const manual = CATALOG.filter((d) => !d.selftest).map((d) => d.id);
    expect(manual).toEqual([
      "etf_valuation",
      "etf_info",
      "sector_stocks",
      "bond_info",
      "can_cancel_order",
      "download_history",
    ]);
  });

  it("空目录返回空数组", () => {
    expect(selftestDefs([])).toEqual([]);
  });
});

describe("hintText", () => {
  it("无 hint → 空串", () => {
    expect(hintText(def("sys.ping", { selftest: true }))).toBe("");
  });

  it("有 hint → 2 空格缩进 JSON", () => {
    const d = def("etf_info", { selftest: false, params_hint: { include_stocks: false } });
    expect(hintText(d)).toBe(JSON.stringify({ include_stocks: false }, null, 2));
  });
});

describe("parseProbeParams", () => {
  it("无 hint → params:null（忽略 text）", () => {
    const d = def("sys.ping", { selftest: true });
    expect(parseProbeParams(d, undefined)).toEqual({ ok: true, params: null });
    expect(parseProbeParams(d, "not json")).toEqual({ ok: true, params: null });
  });

  it("有 hint 且 text 为 undefined → 等于 hint 对象", () => {
    const hint = { limit: 100, min_level: "INFO", since_seq: 0 };
    const d = def("sys.logs", { selftest: true, params_hint: hint });
    const r = parseProbeParams(d, undefined);
    expect(r).toEqual({ ok: true, params: hint });
  });

  it("空白 text → params:null", () => {
    const d = def("sector_list", { selftest: true, params_hint: { category: "" } });
    expect(parseProbeParams(d, "")).toEqual({ ok: true, params: null });
    expect(parseProbeParams(d, "  \n ")).toEqual({ ok: true, params: null });
  });

  it("非法 JSON → ok:false", () => {
    const d = def("sys.logs", { selftest: true, params_hint: { limit: 100 } });
    const r = parseProbeParams(d, "{limit:}");
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.error).toContain("params JSON 解析失败");
  });

  it("数组或 null → ok:false", () => {
    const d = def("sys.logs", { selftest: true, params_hint: { limit: 100 } });
    for (const bad of ["[1,2]", "null", "42", '"s"']) {
      const r = parseProbeParams(d, bad);
      expect(r.ok).toBe(false);
      if (!r.ok) expect(r.error).toBe("params 必须是 JSON 对象");
    }
  });

  it("合法 JSON 对象 → ok:true", () => {
    const d = def("sector_stocks", { selftest: false, params_hint: { sector: "沪深300" } });
    const r = parseProbeParams(d, '{"sector":"QGW测试"}');
    expect(r).toEqual({ ok: true, params: { sector: "QGW测试" } });
  });
});
