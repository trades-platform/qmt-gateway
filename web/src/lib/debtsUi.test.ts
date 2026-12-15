import { describe, expect, it } from "vitest";

import type { AccountView, DebtView, DebtsResp } from "../api/types";
import { debtsViewState, formatAgeLabel, staleBannerText } from "./debtsUi";
import { buildDebts, MISSING_RATE_HINT, type TableVM } from "./inspectorSchema";

const STOCK_ACCT: AccountView = {
  account_id: "htsc_stock_01",
  agent_id: "htsc-01",
  provider: "htsc",
  account_type: "STOCK",
  broker_account_mask: "****0001",
  readiness: "READY",
};

const CREDIT_ACCT: AccountView = {
  account_id: "htsc_credit_01",
  agent_id: "htsc-01",
  provider: "htsc",
  account_type: "CREDIT",
  broker_account_mask: "****0002",
  readiness: "READY",
};

const OTHER_CREDIT_ACCT: AccountView = {
  ...CREDIT_ACCT,
  account_id: "htsc_credit_02",
  broker_account_mask: "****0003",
};

const BASE_DEBT: DebtView = {
  compact_id: "C001",
  kind: "FIN",
  symbol: "600000.SH",
  name: "浦发银行",
  open_date: "20261101",
  due_date: "20270501",
  orig_qty: 1000,
  remaining_qty: 1000,
  orig_amount_e4: 100_000_000,
  remaining_amount_e4: 100_000_000,
  interest_e4: 12_300,
  repaid_amount_e4: 0,
  total_interest_e4: 12_300,
  repaid_interest_e4: 0,
  rate_bp: 329,
  renewal_status: 50,
  defer_times: 0,
};

function mkResp(patch: Partial<DebtsResp> = {}): DebtsResp {
  return {
    account_id: CREDIT_ACCT.account_id,
    account_type: "CREDIT",
    broker_account_mask: CREDIT_ACCT.broker_account_mask,
    status: "OK",
    obs_us: 1_796_390_000_000_000,
    age_ms: 12_000,
    server_us: 1_796_390_012_000_000,
    stale_reason: null,
    debts: [BASE_DEBT],
    ...patch,
  };
}

describe("debtsViewState", () => {
  it("覆盖全部 7 种视图状态（未选 / STOCK / loading / OK空 / OK有数据 / STALE / 错误）", () => {
    expect(debtsViewState({ account: null, loading: false, data: null, error: null }).kind).toBe("no-account");

    const stock = debtsViewState({ account: STOCK_ACCT, loading: false, data: null, error: null });
    expect(stock).toMatchObject({ kind: "not-credit", message: "普通账户无两融负债" });

    expect(debtsViewState({ account: CREDIT_ACCT, loading: true, data: null, error: null }).kind).toBe("loading");

    const empty = debtsViewState({
      account: CREDIT_ACCT,
      loading: false,
      data: mkResp({ debts: [] }),
      error: null,
    });
    expect(empty).toMatchObject({ kind: "empty", message: "无未了结两融合约" });

    const ready = debtsViewState({
      account: CREDIT_ACCT,
      loading: false,
      data: mkResp(),
      error: null,
    });
    expect(ready.kind).toBe("ready");

    const stale = debtsViewState({
      account: CREDIT_ACCT,
      loading: false,
      data: mkResp({
        status: "STALE",
        stale_reason: { code: "E_AGENT_OFFLINE", msg: "agent offline", data: null },
      }),
      error: null,
    });
    expect(stale).toMatchObject({
      kind: "stale",
      empty: false,
      reason: { code: "E_AGENT_OFFLINE" },
    });

    const err = debtsViewState({
      account: CREDIT_ACCT,
      loading: false,
      data: null,
      error: { accountId: CREDIT_ACCT.account_id, status: 503, code: "E_AGENT_OFFLINE", msg: "agent offline" },
    });
    expect(err).toMatchObject({ kind: "error", status: 503, code: "E_AGENT_OFFLINE" });
  });

  it("切账户时同时丢弃旧账户的 data 与 error（防串台），且 403 不降级为 STALE", () => {
    const staleOther = debtsViewState({
      account: OTHER_CREDIT_ACCT,
      loading: true,
      data: mkResp({ account_id: CREDIT_ACCT.account_id }),
      error: null,
    });
    expect(staleOther).toMatchObject({ kind: "loading", accountId: "htsc_credit_02" });

    // 切账户当帧清理 effect 尚未运行时，旧账户 A 的 error 绝不渲染在新账户 B 上
    const staleOtherErr = debtsViewState({
      account: OTHER_CREDIT_ACCT,
      loading: false,
      data: null,
      error: { accountId: CREDIT_ACCT.account_id, status: 503, code: "E_AGENT_OFFLINE", msg: "offline" },
    });
    expect(staleOtherErr).toMatchObject({ kind: "loading", accountId: "htsc_credit_02" });

    // 新账户 B 已有自身有效数据时，旧账户 A 的残留 error 也不得把 B 降级成 STALE
    const activeBWithOldAErr = debtsViewState({
      account: OTHER_CREDIT_ACCT,
      loading: false,
      data: mkResp({ account_id: OTHER_CREDIT_ACCT.account_id, broker_account_mask: "****0003" }),
      error: { accountId: CREDIT_ACCT.account_id, status: 503, code: "E_AGENT_OFFLINE", msg: "offline" },
    });
    expect(activeBWithOldAErr.kind).toBe("ready");

    const forbidden = debtsViewState({
      account: CREDIT_ACCT,
      loading: false,
      data: mkResp(),
      error: { accountId: CREDIT_ACCT.account_id, status: 403, code: "E_FORBIDDEN", msg: "denied" },
    });
    expect(forbidden).toMatchObject({ kind: "error", status: 403, code: "E_FORBIDDEN" });
  });

  it("formatAgeLabel 与 staleBannerText 输出清晰时间与错误码", () => {
    expect(formatAgeLabel(0)).toBe("0 秒前");
    expect(formatAgeLabel(12_400)).toBe("12 秒前");
    expect(formatAgeLabel(125_000)).toBe("2 分 5 秒前");
    expect(formatAgeLabel(null)).toBe("--");

    const banner = staleBannerText(
      mkResp({ status: "STALE", age_ms: 15_000 }),
      { code: "E_AGENT_OFFLINE", msg: "offline", data: null },
    );
    expect(banner).toContain("Agent 离线");
    expect(banner).toContain("15 秒前");
    expect(banner).toContain("E_AGENT_OFFLINE");
  });
});

describe("buildDebts（Issue #34 年利率与统计栏语义）", () => {
  it("rate_bp: 329→3.29%，0→0.00%，null→'--' 带不推测 tooltip；区间忽略 null 并统计缺利率 N 条", () => {
    const rows: DebtView[] = [
      { ...BASE_DEBT, compact_id: "C1", symbol: "600000.SH", rate_bp: 329 },
      { ...BASE_DEBT, compact_id: "C2", symbol: "600000.SH", rate_bp: 0 },
      { ...BASE_DEBT, compact_id: null, kind: "SLO", symbol: "600000.SH", orig_qty: 0, remaining_qty: 0, rate_bp: null },
      { ...BASE_DEBT, compact_id: "C4", kind: "SLO", symbol: "510300.SH", rate_bp: null },
    ];
    const parts = buildDebts({ debts: rows });
    const table = parts.tabs[0]!.body as TableVM;

    // 不按 symbol 合并、不过滤 0 数量融券行，行键唯一
    expect(table.rows).toHaveLength(4);
    expect(new Set(table.rows.map((r) => r.key)).size).toBe(4);

    expect(table.rows[0]!.cells["rate_bp"]).toEqual({ text: "3.29%" });
    expect(table.rows[1]!.cells["rate_bp"]).toEqual({ text: "0.00%" });
    expect(table.rows[2]!.cells["rate_bp"]).toEqual({ text: "--", title: MISSING_RATE_HINT });
    expect(table.rows[2]!.cells["remaining_qty"]!.text).toBe("0");

    // 利率区间忽略 null，统计栏包含「缺利率 2 条」
    expect(table.stats.find((s) => s.label === "年利率")?.value.text).toBe("0.00% ~ 3.29%");
    const missingStat = table.stats.find((s) => s.label === "缺利率");
    expect(missingStat?.value).toEqual({ text: "2 条", title: MISSING_RATE_HINT });
  });

  it("全行 rate_bp 为 null 时不输出年利率区间，仅输出缺利率条数", () => {
    const parts = buildDebts({ debts: [{ ...BASE_DEBT, rate_bp: null }] });
    const table = parts.tabs[0]!.body as TableVM;
    expect(table.stats.find((s) => s.label === "年利率")).toBeUndefined();
    expect(table.stats.find((s) => s.label === "缺利率")?.value.text).toBe("1 条");
  });
});
