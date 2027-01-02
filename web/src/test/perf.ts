/* 业绩接口的测试数据：默认是一个现金口径、盘中、各项齐全的策略，用例只写自己关心的差异。 */

import type {
  BasisPerf,
  HistoryBucket,
  HistoryResp,
  Perf,
  PerfGroup,
  PerfRates,
  PerfWindow,
  StrategiesPerformanceResp,
  StrategyPerfView,
  StrategyPnlView,
} from "../api/strategies";

export function perfWindow(over: Partial<PerfWindow> = {}): PerfWindow {
  return {
    key: "all",
    requested_from: null,
    requested_to: "20261225",
    cap_day: "20261224",
    expected_to_day: "20261224",
    to_day: "20261224",
    null_reason: null,
    reasons: [],
    flags: [],
    estimated: false,
    return_ppm: 14_100,
    effective_from: "20261201",
    from_kind: "inception",
    start_anchored: true,
    end_anchored: true,
    complete: true,
    pnl_e4: 50_000,
    pnl_from: "20261201",
    pnl_complete: true,
    inflow_e4: 0,
    outflow_e4: 0,
    days: 18,
    up_days: 10,
    flat_days: 0,
    down_days: 8,
    best_day_ppm: 0,
    worst_day_ppm: 0,
    missing_days: 0,
    bridged_steps: 0,
    flow_days: 0,
    days_complete: true,
    max_drawdown_ppm: 34_200,
    current_drawdown_ppm: 3_600,
    drawdown_from: "20261201",
    drawdown_complete: true,
    dd_peak_day: "20261203",
    dd_trough_day: "20261210",
    dd_recovered_day: null,
    max_drawdown_e4: 0,
    annualized_return_ppm: null,
    annualized_span_days: 24,
    annualized_null_reason: "short_span",
    ...over,
  };
}

export function perfRates(over: Partial<PerfRates> = {}): PerfRates {
  return {
    flags: [],
    nulls: {},
    estimated: [],
    since_limited: [],
    since: {},
    as_of_day: "20261225",
    last_close_day: "20261224",
    live_state: "live",
    live_reason: null,
    anchor_kind: "inception",
    effective_from: "20261201",
    last_funded_day: "20261224",
    nav_e6: 1_000_000,
    nav_estimated: false,
    net_capital_e4: 50_000_000_000,
    position_ratio_ppm: 652_000,
    live: null,
    window: perfWindow(),
    return_today_ppm: 2_800,
    return_month_ppm: 5_000,
    return_year_ppm: 60_000,
    return_total_ppm: 89_100,
    ...over,
  };
}

/** `rates` 为 null 时要给出原因。 */
export function basisPerf(rates: PerfRates | null, sids: string[] = ["s1"], reasons: string[] = []): BasisPerf {
  return {
    status: rates ? "ok" : "unavailable",
    reasons,
    coverage: { sids, ledger_count: sids.length, ledger_hash: "h", series_rev: "r" },
    rates,
  };
}

export function cashPerf(rates: PerfRates | null = perfRates(), reasons: string[] = []): Perf {
  return { ...basisPerf(rates, ["s1"], reasons), basis: "cash", by_basis: null };
}

export function mixedPerf(cash: BasisPerf, credit: BasisPerf): Perf {
  const by_basis = { cash, credit_limit: credit };
  return { status: "partial", reasons: ["mixed_basis"], basis: "mixed", coverage: null, rates: null, by_basis };
}

export function notTrackedPerf(reason: string): Perf {
  return { status: "not_tracked", reasons: [reason], basis: null, coverage: null, rates: null, by_basis: null };
}

export function pnlView(sid: string, over: Partial<StrategyPnlView> = {}): StrategyPnlView {
  return {
    sid,
    status: "ok",
    today_e4: 12_305_000,
    month_e4: 0,
    year_e4: 0,
    total_e4: 3_200_000,
    reasons: [],
    missing_symbols: [],
    ex_rights_symbols: [],
    estimated: [],
    since_limited: [],
    as_of_day: "20261225",
    since_day: "20261201",
    equity_e4: 0,
    basis: "cash",
    accounts: [{ account_id: "acc_a" }],
    ...over,
  };
}

export function perfItem(
  pnl: StrategyPnlView,
  perf: Perf = cashPerf(),
  over: Partial<StrategyPerfView> = {},
): StrategyPerfView {
  return { sid: pnl.sid, status_group: "running", pnl, mv_e4: 0, perf, ...over };
}

export function perfGroup(sids: string[], over: Partial<PerfGroup> = {}, pnl: Partial<PerfGroup["pnl"]> = {}): PerfGroup {
  const basis = { equity_e4: 0, mv_e4: 0, equity_excluded_sids: [], mv_excluded_sids: [] };
  return {
    sids,
    untracked_sids: [],
    excluded: [],
    member_hash: sids.join(),
    pnl: {
      today_e4: 152_205_000,
      month_e4: 0,
      year_e4: 0,
      total_e4: 4_123_000_000,
      today_excluded_sids: [],
      month_excluded_sids: [],
      year_excluded_sids: [],
      total_excluded_sids: [],
      estimated: [],
      as_of_day: "20261225",
      mixed_as_of_day: false,
      by_basis: { cash: basis, credit_limit: basis },
      ...pnl,
    },
    perf: cashPerf(),
    ...over,
  };
}

/** 三个内置组合都用 `group`，省略时包含全部策略。 */
export function perfResp(
  items: StrategyPerfView[],
  group: PerfGroup = perfGroup(items.map((i) => i.sid)),
  over: Partial<StrategiesPerformanceResp> = {},
): StrategiesPerformanceResp {
  const none = { equity_e4: 0, mv_e4: 0 };
  return {
    ts_us: Date.parse("2026-12-25T10:32:05+08:00") * 1000,
    gen_id: 1,
    method: "twr",
    membership_policy: "current_snapshot",
    window: "all",
    today: "20261225",
    closed_date: "20261224",
    closed_through: "20261224",
    warming: false,
    items,
    groups: { running: group, active: group, all: group, selected: null },
    not_running_with_capital: {
      sids: [],
      unknown_sids: [],
      untracked_sids: [],
      by_basis: { cash: none, credit_limit: none },
    },
    ...over,
  };
}

/** `key` 为 YYYYMMDD 时是日桶，YYYYMM、YYYY 是月、年桶；默认已结束、各项齐全。 */
export function historyBucket(key: string, over: Partial<HistoryBucket> = {}): HistoryBucket {
  const day = key.length === 8;
  return {
    key,
    kind: day ? "point" : "bucket",
    from_day: day ? key : `${key}01`,
    to_day: day ? key : `${key}28`,
    partial: false,
    ended: true,
    finalized: true,
    estimated: false,
    nav_estimated: false,
    drawdown_estimated: false,
    reasons: [],
    flags: [],
    pnl_e4: 10_000,
    return_ppm: 1_000,
    effective_from: null,
    from_kind: null,
    max_drawdown_ppm: day ? null : 20_000,
    drawdown_ppm: 5_000,
    nav_e6: 1_020_000,
    equity_e4: 1_000_000,
    inflow_e4: 0,
    outflow_e4: 0,
    days: day ? 1 : 20,
    ...over,
  };
}

/** 缺收盘价的日子。 */
export function gapBucket(key: string): HistoryBucket {
  const none = { from_day: null, to_day: null, pnl_e4: null, return_ppm: null, drawdown_ppm: null, nav_e6: null };
  return historyBucket(key, { ...none, kind: "gap", equity_e4: null, days: 0, reasons: ["gap"] });
}

export function historyResp(buckets: HistoryBucket[], over: Partial<HistoryResp> = {}): HistoryResp {
  return {
    ts_us: Date.parse("2026-12-25T10:32:05+08:00") * 1000,
    gen_id: 1,
    method: "twr",
    status: "ok",
    reasons: [],
    target: {
      kind: "strategy",
      key: "s1",
      account_id: null,
      membership_policy: "current_snapshot",
      sids: ["s1"],
      untracked_sids: [],
      excluded: [],
      member_hash: "m",
    },
    basis: "cash",
    basis_available: ["cash"],
    coverage: { sids: ["s1"], ledger_count: 1, ledger_hash: "h", series_rev: "r" },
    period: "day",
    request: { from: "20260927", to: "20261225", page_to: null },
    normalized: { from: "20260927", to: "20261224" },
    page: null,
    closed_date: "20261224",
    closed_through: "20261224",
    series_start: { day: "20261201", kind: "inception" },
    live_state: "live",
    live_reason: null,
    buckets,
    breaks: [],
    truncated: false,
    next_page_to: null,
    live: null,
    range: perfWindow({ key: "custom" }),
    ...over,
  };
}
