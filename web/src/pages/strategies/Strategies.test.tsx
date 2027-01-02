// @vitest-environment happy-dom
import { act, useState, type ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { StaticRouter } from "react-router-dom/server";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";

import { ApiHttpError } from "../../api/client";
import {
  followStrategyLogs,
  newRequestId,
  shouldReconnectLogSse,
  strategiesApi,
  type ExitPlanResp,
  type StrategiesListResp,
  type Perf,
  type PerfGroup,
  type PerfRates,
  type PerfWindow,
  type PerfWindowKey,
  type StrategiesPerformanceResp,
  type StrategyEntrySchema,
  type StrategyPnlView,
  type StrategySummaryView,
} from "../../api/strategies";
import {
  buildDefaultParamsFromSchema,
  EMPTY_LOG_STATE,
  extractEnvVarName,
  formatEnvRef,
  formatStrategyError,
  isPendingRestart,
  launchRevisionOptions,
  mergeEditedStrategyConfig,
  mergeParamsOnEntrySwitch,
  normalizeDescribeEntries,
  reconcileRestoreSelection,
  reduceSseLogEvent,
  resolveParamsProperties,
  strategyRowStatus,
  validateParamsAgainstSchema,
} from "./helpers";
import { mountDom } from "../../test/dom";
import {
  basisPerf,
  cashPerf,
  mixedPerf,
  notTrackedPerf,
  perfGroup,
  perfItem,
  perfRates,
  perfResp,
  perfWindow,
  pnlView,
} from "../../test/perf";
import { ArchiveStrategyDialog } from "../allocations/ExitDialogs";
import { ParamsForm } from "./ParamsForm";
import { annualizedCell, closingCell, filterFactsOf, pnlStateOf, strategyCell, type PerfState } from "./perf";
import { pnlAmount } from "./pnl";
import { StrategiesPage } from "./StrategiesPage";
import { StrategiesContext, type StrategiesState } from "./strategiesContext";
import {
  clearFilters,
  DEFAULT_STRATEGY_FILTER,
  filterMeta,
  filterStrategies,
  UNASSIGNED_ACCOUNT,
  withScope,
  type StrategyFilter,
} from "./strategyFilter";
import { StrategyRunActions } from "./StrategyActions";
import { shutdownStatus } from "./shutdown";
import { shouldCloseModalOnKey } from "../../ui/Modal";
import { ConfirmActionDialog, CredentialOnceModal, StrategyConfigDialog } from "./StrategyDialogs";
import { LOADING_ENTRIES, type StrategyEntriesState } from "./strategyEntries";
import { StrategyLogPanelView } from "./StrategyLogPanel";

const NOOP = (): void => undefined;

function readyEntries(entries: StrategyEntrySchema[]): StrategyEntriesState {
  return { ...LOADING_ENTRIES, status: entries.length > 0 ? "ready" : "empty", entries };
}

const SAMPLE_LIVE: StrategySummaryView = {
  sid: "s_live",
  kind: "managed",
  mode: "live",
  state: "ACTIVE",
  proc_state: "RUNNING",
  connected: true,
  takeover_confirmed: true,
  run_id: "run-abc",
  pid: 12345,
  action: "none",
  action_rev: 3,
  desired: "running",
  config_rev: 1,
  current_rev: 2,
  effective_rev: 1,
  restorable_rev: 1,
  target_rev: 1,
  auto_restore: true,
  auto_restore_version: 2,
  limits_version: 1,
  credential_state: null,
  credential_version: null,
  risk_paused: true,
  last_exit_code: null,
  last_reason: null,
  crash_count_5m: 0,
  allowed_accounts: ["acc_a"],
  can_trade: true,
  entry: "strategies.grid:GridStrategy",
};

const SAMPLE_FAILED: StrategySummaryView = {
  ...SAMPLE_LIVE,
  sid: "s_fail",
  proc_state: "FAILED",
  connected: false,
  takeover_confirmed: false,
  run_id: null,
  pid: null,
  current_rev: 1,
  effective_rev: 1,
  risk_paused: false,
  last_exit_code: 3,
  last_reason: "policy_refused",
  action: "switch_wait",
  target_rev: 2,
};

const LIST_DATA: StrategiesListResp = {
  gen_id: 9,
  runner_enabled: true,
  runner_disabled_reason: null,
  restore_pending: false,
  safe_to_shutdown: {
    safe: false,
    blockers: [
      {
        code: "active_cancel_jobs",
        detail: "1 active cancel job(s) remaining",
        data: { jobs: [{ job_id: 7, kind: "STOP", scope: "STRATEGY", scope_id: "s_fail", state: "OPEN" }] },
      },
    ],
  },
  last_run: {
    restorable: [{ sid: "s_live", rev: 1 }],
    count: 1,
    auto_restore_gate_ok: true,
    auto_restore_gate_reasons: [],
  },
  items: [SAMPLE_LIVE, SAMPLE_FAILED],
};

const NO_PERF: PerfState = { data: null, failed: false, rejectedSids: null };

function withStrategies(over: Partial<StrategiesState>, children: ReactNode): JSX.Element {
  const { data = LIST_DATA, perf = NO_PERF, listFilter = DEFAULT_STRATEGY_FILTER } = over;
  const filterFacts = filterFactsOf(perf.data);
  const state: StrategiesState = {
    data: LIST_DATA,
    loading: false,
    safeMode: false,
    busySid: null,
    error: null,
    pollFailed: false,
    perf,
    pnl: pnlStateOf(perf),
    perfGroup: "running",
    setPerfGroup: NOOP,
    perfWindow: perf.data?.window ?? "all",
    setPerfWindow: NOOP,
    entries: LOADING_ENTRIES,
    refresh: NOOP,
    selectedRestoreSids: new Set(["s_live"]),
    toggleRestoreSid: NOOP,
    restoreSelected: NOOP,
    listScroll: { current: 0 },
    listFilter,
    setListFilter: NOOP,
    filterFacts,
    shown: filterStrategies(data?.items ?? [], listFilter, filterFacts),
    openStopAll: NOOP,
    openCreate: NOOP,
    openConfirm: NOOP,
    openRename: NOOP,
    openEdit: NOOP,
    openLimits: NOOP,
    openCredential: NOOP,
    resume: NOOP,
    cancelApply: NOOP,
    toggleArchive: NOOP,
    ...over,
  };
  return (
    <StaticRouter location="/strategies">
      <StrategiesContext.Provider value={state}>{children}</StrategiesContext.Provider>
    </StaticRouter>
  );
}

// 滚动位置只在浏览器中有意义，静态渲染时 React 会为它逐次告警
const consoleError = console.error;
beforeAll(() => {
  vi.spyOn(console, "error").mockImplementation((...args: unknown[]) => {
    if (!String(args[0]).includes("useLayoutEffect does nothing on the server")) consoleError(...args);
  });
});
afterAll(() => vi.restoreAllMocks());

describe("StrategiesPage、弹窗与 SSE 日志测试 (B10)", () => {
  it("渲染状态徽标、版本指针/待重启、switch_wait、risk_paused、停机状态与上次运行恢复横幅", () => {
    expect(isPendingRestart(SAMPLE_LIVE)).toBe(true);
    expect(isPendingRestart(SAMPLE_FAILED)).toBe(false);

    const html = renderToStaticMarkup(listView(LIST_DATA));
    expect(html).toContain("运行中 (RUNNING)");
    expect(html).toContain("失败 (FAILED)");
    expect(html).toContain("policy_refused · 退出码 3");
    expect(html).toContain("待重启生效");
    expect(html).toContain("风控已暂停");
    expect(html).toContain("switch_wait");
    expect(html).toContain("停机受阻(1)");
    expect(html).toContain("一键恢复上次运行");
    expect(html).toContain("全部停止 (STOP-ALL)");
  });

  function listView(data: StrategiesListResp | null, pollFailed = false, openStopAll = NOOP): JSX.Element {
    return withStrategies({ data, pollFailed, openStopAll }, <StrategiesPage />);
  }

  function renderList(items: StrategySummaryView[], over: Partial<StrategiesListResp> = {}): string {
    return renderToStaticMarkup(listView({ ...LIST_DATA, items, ...over }));
  }

  /** 详情页顶栏的启停按钮，比列表行多「重启」 */
  function renderActions(s: StrategySummaryView, over: Partial<StrategiesListResp> = {}): string {
    return renderToStaticMarkup(
      withStrategies({ data: { ...LIST_DATA, ...over } }, <StrategyRunActions s={s} showRestart />),
    );
  }

  /** 按钮不存在时为 "hidden" */
  function buttonState(html: string, label: string): "enabled" | "disabled" | "hidden" {
    const m = new RegExp(`<button([^>]*)>${label}</button>`).exec(html);
    return !m ? "hidden" : m[1]!.includes('disabled=""') ? "disabled" : "enabled";
  }

  const inState = (proc_state: string, over: Partial<StrategySummaryView> = {}): StrategySummaryView => ({
    ...SAMPLE_LIVE,
    proc_state,
    pid: null,
    ...over,
  });

  function blocked(items: StrategySummaryView[], blockers: Record<string, Record<string, unknown>>): StrategiesListResp {
    return {
      ...LIST_DATA,
      items,
      safe_to_shutdown: {
        safe: false,
        blockers: Object.entries(blockers).map(([code, data]) => ({ code, detail: `raw ${code}`, data })),
      },
    };
  }
  const intent = (action: string) => ({ strategies: [{ sid: "s_live", desired: "running", action }] });
  const proc = (state: string) => ({ strategies: [{ sid: "s_live", state }] });
  const orders = { by_strategy: { s_live: 2 } };
  const waiting = { strategies: ["s_live"] };

  it("策略正常运行只显示「运行中」，不告警，同一策略合并为一项", () => {
    const external = inState("STOPPED", { kind: "external_host" });
    const cases: [string, StrategiesListResp, string[]][] = [
      [
        "running",
        blocked([inState("RUNNING")], {
          open_orders: orders,
          pending_strategy_intent: intent("none"),
          managed_process_active: proc("RUNNING"),
        }),
        ["运行中", "有 2 笔挂单"],
      ],
      [
        "starting",
        blocked([inState("STARTING", { connected: false })], {
          pending_strategy_intent: intent("none"),
          managed_process_active: proc("STARTING"),
        }),
        ["启动中"],
      ],
      [
        "queued",
        blocked([inState("STOPPED", { connected: false })], {
          pending_strategy_intent: intent("none"),
          pending_stagger_restore: waiting,
        }),
        ["排队等待启动"],
      ],
      ["external", blocked([external], { open_orders: orders }), ["有 2 笔挂单"]],
    ];
    for (const [name, data, texts] of cases) {
      const status = shutdownStatus(data, false);
      expect(status.attention, name).toEqual([]);
      expect(status.normal.map((i) => i.text), name).toEqual(texts);
      const html = renderToStaticMarkup(listView(data));
      const badge = /<button[^>]*alert-trigger-accent[^>]*title="点击查看停机检查清单".*?<\/button>/.exec(html)?.[0];
      expect(badge?.replace(/<[^>]*>/g, ""), name).toBe("运行中");
      expect(html, name).not.toContain("banner-warn");
    }
  });

  it("异常、未收尾与无法识别的阻因显示中文黄色横幅，不出现原始 code", () => {
    const up = inState("RUNNING");
    const off = inState("STOPPED", { connected: false, display_name: "网格" });
    const job = (state: string) => ({
      jobs: [{ job_id: 1, kind: "TAKEOVER", scope: "ACCOUNT", scope_id: "9", state }],
    });
    const cases: [StrategySummaryView, Record<string, Record<string, unknown>>, string][] = [
      [off, { open_orders: orders }, "网格（s_live）：已停止，仍有 2 笔挂单未完成"],
      [{ ...up, connected: false }, { open_orders: orders }, "未连接网关，仍有 2 笔挂单未完成"],
      [off, { pending_strategy_intent: intent("none") }, "应当运行，但当前没有运行"],
      [
        inState("BACKOFF"),
        { pending_strategy_intent: intent("none"), managed_process_active: proc("BACKOFF") },
        "异常退出，等待自动重启",
      ],
      [
        up,
        { pending_strategy_intent: intent("switch_wait"), managed_process_active: proc("RUNNING") },
        "等待切换配置",
      ],
      [up, { active_cancel_jobs: job("OPEN") }, "账户 9：接管超时撤单：正在撤单"],
      [up, { active_cancel_jobs: job("WAITING_BROKER") }, "等待柜台确认"],
      [up, { takeover_deadline_active: waiting }, "超时将自动撤单"],
      [up, { disconnect_grace_active: waiting }, "宽限期"],
      [up, { managed_process_active: proc("RUNNING"), added_later: {} }, "未识别的停机阻因"],
      // data 结构变化时不能把已知阻因漏掉
      [up, { managed_process_active: { strategies: [] } }, "有策略进程尚未退出"],
      [up, {}, "网关未给出不能停机的原因"],
    ];
    for (const [row, blockers, text] of cases) {
      const html = renderToStaticMarkup(listView(blocked([row], blockers)));
      const banner = /<div class="banner banner-warn">(.*?)<\/div>/.exec(html)?.[1]?.replace(/<[^>]*>/g, "") ?? "";
      expect(html, text).toContain("停机受阻(1)");
      expect(banner).toContain(text);
      for (const code of Object.keys(blockers)) expect(banner).not.toContain(code);
    }
  });

  it("只有网关确认安全且数据是最新的，才显示可安全停机", () => {
    const safe: StrategiesListResp = { ...LIST_DATA, safe_to_shutdown: { safe: true, blockers: [] } };
    expect(renderToStaticMarkup(listView(safe))).toContain("可安全停机");
    for (const html of [renderToStaticMarkup(listView(null)), renderToStaticMarkup(listView(safe, true))]) {
      expect(html).toContain("停机状态未知");
      expect(html).toContain("alert-trigger-muted");
      expect(html).not.toContain("可安全停机");
    }
  });

  it("点击停机状态展开清单，原始 code 只在技术详情中，并可打开全部停止", async () => {
    const onStopAll = vi.fn();
    const data = blocked([inState("RUNNING", { display_name: "网格" })], {
      managed_process_active: proc("RUNNING"),
      takeover_deadline_active: waiting,
    });
    const dom = await mountDom(listView(data, false, onStopAll));
    await dom.click(dom.button("停机受阻(1)"));
    const pop = dom.find('[aria-label="停机清单"]');
    expect(pop.textContent).toContain("网格（s_live）：运行中");
    expect(pop.querySelector("details")?.open).toBe(false);
    expect(pop.querySelector("details")?.textContent).toContain("[takeover_deadline_active]");
    await dom.click([...pop.querySelectorAll("button")].find((b) => b.textContent === "全部停止")!);
    expect(onStopAll).toHaveBeenCalledOnce();
    expect(dom.host.querySelector('[aria-label="停机清单"]')).toBeNull();
    await dom.unmount();
  });

  const NO_FIGURES = { today_e4: null, month_e4: null, year_e4: null, total_e4: null };

  /** 列表表格和组合面板的文字 */
  function renderPerf(data: StrategiesPerformanceResp, over: Partial<StrategiesState> = {}) {
    const el = document.createElement("div");
    const items = data.items.map((i) => ({ ...SAMPLE_LIVE, sid: i.sid }));
    const perf = { ...NO_PERF, data };
    el.innerHTML = renderToStaticMarkup(
      withStrategies({ data: { ...LIST_DATA, items }, perf, ...over }, <StrategiesPage />),
    );
    const texts = (root: ParentNode, selector: string): (string | null)[] =>
      [...root.querySelectorAll(selector)].map((x) => x.textContent);
    return {
      panel: el.querySelector(".perf")!,
      heads: texts(el, ".strategy-table th"),
      cells: [...el.querySelectorAll(".strategy-table tbody tr")].map((tr) => texts(tr, "td.b10-num")),
      figs: texts(el, ".perf-dl > div"),
      mixed: [...el.querySelectorAll(".perf-mixed tbody tr")].map((tr) => texts(tr, "td")),
    };
  }

  it("收益带正负号并红涨绿跌；附注按重要性只留两条，其余在悬停里", () => {
    expect(pnlAmount(12_305_000)).toEqual({ text: "+1,230.50", cls: "tone-up" });
    expect(pnlAmount(-3_200_000)).toEqual({ text: "-320.00", cls: "tone-down" });
    // 不足一分钱时显示为 0，不能是红色的 +0.00
    for (const v of [0, 49, -49]) expect(pnlAmount(v), String(v)).toEqual({ text: "0.00", cls: "" });

    const today = (pnl: Partial<StrategyPnlView>, rates: Partial<PerfRates> = {}): string => {
      const cell = strategyCell(perfItem(pnlView("s", pnl), cashPerf(perfRates(rates))), "today", "20261224");
      return [...cell.lines.filter((l) => l.plain), ...cell.notes].map((n) => n.text).join(" · ");
    };
    expect(today({})).toBe("");
    expect(today({ estimated: ["today"] })).toBe("估算");
    expect(today({ estimated: ["total"] })).toBe("");
    expect(today({ since_limited: ["today"], since_day: "20251231" })).toBe("自 2025-12-31 起");
    expect(today({ today_e4: null, reasons: ["added_later"] })).toContain("added_later");

    const busy = pnlView("s", {
      today_e4: -12_305_000,
      ex_rights_symbols: ["600000.SH"],
      since_limited: ["today"],
      since_day: "20260914",
      estimated: ["today"],
    });
    const cell = strategyCell(perfItem(busy), "today", "20261224");
    expect(cell.notes.map((n) => n.text)).toEqual(["疑似除权未录入", "自 09-14 起"]);
    for (const text of ["600000.SH", "估算", "一正一负"]) expect(cell.title).toContain(text);
  });

  it("列表和组合面板显示收益；不统计或算不出的策略说明原因，不计作 0", () => {
    const sids = ["s_ok", "s_gap", "s_none", "s_paper", "s_obs"];
    const data = perfResp(
      [
        perfItem(pnlView("s_ok", { estimated: ["today"] })),
        perfItem(
          pnlView("s_gap", { ...NO_FIGURES, status: "unavailable", reasons: ["no_price"], missing_symbols: ["600000.SH"] }),
          cashPerf(null, ["no_price"]),
        ),
        ...["not_shared", "paper", "observe"].map((reason, i) =>
          perfItem(
            pnlView(sids[i + 2]!, { ...NO_FIGURES, status: "not_tracked", reasons: [reason], as_of_day: null }),
            notTrackedPerf(reason),
          ),
        ),
      ],
      perfGroup(
        sids,
        { untracked_sids: sids.slice(2), excluded: [{ sid: "s_gap", basis: "cash", reason: "no_price" }] },
        { estimated: ["today"], today_excluded_sids: ["s_gap"] },
      ),
    );
    const { panel, cells, figs } = renderPerf(data);
    expect(cells).toEqual([
      ["+1,230.50+0.28%估算", "+320.00+8.91%", "3.42%当前 0.36%"],
      ["—缺行情：600000.SH", "—缺行情：600000.SH", "—缺行情"],
      ["— 未启用分账"],
      ["模拟盘暂不统计"],
      ["—"],
    ]);
    expect(figs.slice(0, 2)).toEqual(["今日+15,220.50+0.28%不含 1 个 · 估算", "累计+412,300.00+8.91%自 12-01 起"]);
    expect(panel.textContent).toContain("按当前 5 个策略回看，1 个缺数未计入，3 个不统计");
    const stale = renderPerf(data, { perf: { ...NO_PERF, data, failed: true } });
    expect(stale.panel.textContent).toContain("数据停在 10:32:05");
    expect(stale.cells).toEqual(cells);
  });

  it("金额和收益率一个算不出时不影响另一个；今日未就绪时收盘区间照常显示", () => {
    const nulls = { today: "gap", month: "gap", year: "gap", total: "gap" };
    const noRates = { return_today_ppm: null, return_month_ppm: null, return_year_ppm: null, return_total_ppm: null };
    const rates = (over: Partial<PerfRates>): Perf => cashPerf(perfRates({ window: perfWindow({ key: "90d" }), ...over }));
    const notReady = rates({ ...noRates, nulls, live_state: "unavailable", live_reason: "gap" });
    const data = perfResp(
      [
        perfItem(pnlView("rate_only", { today_e4: null, reasons: ["no_price"], missing_symbols: ["600000.SH"] }), rates({})),
        perfItem(pnlView("amount_only"), notReady),
        perfItem(pnlView("no_money", { today_e4: 0 }), rates({ ...noRates, nulls: { today: "no_capital" } })),
      ],
      perfGroup(["amount_only"], { perf: notReady }),
      { window: "90d" },
    );
    const { panel, cells, figs } = renderPerf(data);
    expect(cells.map((row) => row[0])).toEqual([
      "—+0.28%金额缺行情：600000.SH",
      "+1,230.50收益率缺昨日收盘价",
      "0.00无资金",
    ]);
    expect(cells[1]!.slice(1)).toEqual(["+5.00+1.41%", "3.42%当前 0.36%"]);
    expect(figs).toEqual([
      "今日+15,220.50收益率缺昨日收盘价",
      "累计+412,300.00收益率缺收盘价",
      "区间收益+5.00+1.41%年化 不足 120 天，现 24 天",
      "最大回撤3.42%12-03 至 12-10，未修复",
      "当前回撤0.36%",
      "净投入5,000,000.00权益 0.00收盘仓位 65.20%",
    ]);
    expect(panel.textContent).toContain("今日数据未就绪");

    // 已收盘、只差当日收盘价时，不能说成缺昨日的
    const waiting = renderPerf({ ...data, closed_date: "20261225" });
    expect(waiting.cells[1]![0]).toBe("+1,230.50等待当日收盘价");
  });

  const annualPerf = (over: Partial<PerfWindow>): Perf => {
    const annual = { annualized_return_ppm: 98_864, annualized_span_days: 358, annualized_null_reason: null };
    return cashPerf(perfRates({ window: perfWindow({ ...annual, ...over }) }));
  };
  const showPerf = (perf: Perf, window: PerfWindowKey = "all") =>
    renderPerf(perfResp([perfItem(pnlView("s1"), perf)], perfGroup(["s1"], { perf }), { window }));
  // 亏尽后再注资、末端缺价、含估算：附注有三条，只留得下两条
  const REFUNDED: Partial<PerfWindow> = {
    start_anchored: false,
    end_anchored: false,
    reasons: ["wiped_out", "gap"],
    effective_from: "20261130",
    from_kind: "funding",
    drawdown_from: "20261130",
    drawdown_complete: false,
    annualized_span_days: 349,
    estimated: true,
  };

  it("面板的年化照接口显示：实际天数和再注资说明不会被附注上限挤掉；算不出时写各自的原因", () => {
    const empty = (reason: string, over: Partial<PerfWindow> = {}): Perf =>
      annualPerf({ annualized_return_ppm: null, annualized_null_reason: reason, ...over });
    const noCapital = empty("no_capital", { return_ppm: null, null_reason: "no_capital", annualized_span_days: null });
    const cases: [Perf, string][] = [
      [annualPerf({}), "+9.89%按 358 天折算"],
      [
        annualPerf(REFUNDED),
        "+9.89%按 349 天折算，未满一年自 11-30 再注资起，不含此前亏尽 · 只到 12-24",
      ],
      [annualPerf({ annualized_return_ppm: 0, annualized_span_days: 120 }), "0.00%按 120 天折算，未满一年"],
      // 舍入到 −100% 不等于亏尽
      [annualPerf({ annualized_return_ppm: -1_000_000, annualized_span_days: 365 }), "-100.00%按 365 天折算"],
      [empty("short_span", { annualized_span_days: 24 }), "—不足 120 天，现 24 天"],
      [empty("overflow"), "—数值过大，无法显示"],
      [noCapital, "—无资金"],
    ];
    for (const [perf, text] of cases) expect(showPerf(perf).figs[2]).toBe(`年化收益率${text}`);

    expect(annualizedCell(annualPerf(REFUNDED)).title).toContain("估算");

    // 其他区间接在同一区间的收益率下面；没有收益率时原因已经写过
    expect(showPerf(annualPerf({}), "1y").figs[2]).toBe("区间收益+5.00+1.41%年化 +9.89% 358 天");
    expect(showPerf(noCapital, "1y").figs[2]).not.toContain("年化");

    const both = mixedPerf(basisPerf(annualPerf({}).rates), basisPerf(null, [], ["backfilling"]));
    const { mixed } = showPerf(both);
    expect(mixed[0]!.join()).not.toContain("年化");
    expect(mixed[1]![3]).toBe("+9.89%按 358 天折算");
    expect(mixed[2]!.slice(1)).toEqual(["历史收盘价补算中"]);
  });

  it("列表的年化与最大回撤同列，恒为 8 列；没有年化时不占行，原因在悬停里", () => {
    const yes = showPerf(annualPerf({}));
    expect([yes.heads.length, yes.heads[5]]).toEqual([8, "最大回撤（全部）年化，至 12-24 收盘"]);
    expect(yes.cells[0]!.slice(1)).toEqual(["+320.00+8.91%", "3.42%当前 0.36%年化 +9.89% 358 天"]);
    const no = showPerf(cashPerf());
    expect([no.heads.length, no.heads[5], no.cells[0]![2]]).toEqual([8, "最大回撤（全部）", "3.42%当前 0.36%"]);
    expect(closingCell(cashPerf()).title).toContain("年化：区间不足 120 天，现 24 天");
    const overflow = annualPerf({ annualized_return_ppm: null, annualized_null_reason: "overflow" });
    expect(closingCell(overflow).title).toContain("年化：数值过大");

    // 回撤和年化共用的起止只写一次；回撤从更晚的一天算起时要写明是回撤
    const row = (over: Partial<PerfWindow>): string | null => showPerf(annualPerf(over)).cells[0]![2]!;
    expect(row(REFUNDED)).toBe(
      "3.42%当前 0.36%年化 +9.89% 349 天，未满一年自 11-30 再注资起，不含此前亏尽 · 只到 12-24",
    );
    expect(row({ drawdown_from: "20261208", drawdown_complete: false })).toBe(
      "3.42%当前 0.36%年化 +9.89% 358 天回撤自 12-08 起",
    );
  });

  it("换统计区间时列数不变，第 5 列的标题、金额和收益率一起换", () => {
    const item = perfItem(pnlView("s1"));
    const all = renderPerf(perfResp([item]));
    // 新结果没到之前，标题不能先变
    const switching = renderPerf(perfResp([item]), { perfWindow: "90d" });
    const d90 = renderPerf(perfResp([item], undefined, { window: "90d" }));
    expect([all.heads[4], all.cells[0]![1]]).toEqual(["累计收益（元）", "+320.00+8.91%"]);
    expect(switching.heads).toEqual(all.heads);
    expect([d90.heads[4], d90.cells[0]![1]]).toEqual(["近 90 天收益，至 12-24 收盘", "+5.00+1.41%"]);
    expect([all.heads.length, d90.heads.length]).toEqual([8, 8]);
    expect(renderPerf(perfResp([item], undefined, { window: "90d", closed_through: null })).heads[4]).toContain("至最近收盘");
  });

  it("混合口径只取各口径自己的比率：收盘后今日仍有比率，窗口金额不合计，一侧算不出时写原因", () => {
    const closed = (ppm: number): PerfRates =>
      perfRates({
        live_state: "closed",
        as_of_day: "20261224",
        return_today_ppm: ppm,
        window: perfWindow({ key: "90d", return_ppm: ppm * 2 }),
      });
    const both = mixedPerf(basisPerf(closed(12_300)), basisPerf(closed(-6_400)));
    const oneSide = mixedPerf(basisPerf(closed(12_300)), basisPerf(null, [], ["members_excluded"]));
    const mixedPnl = (sid: string): StrategyPnlView => pnlView(sid, { basis: "mixed" });
    const data = perfResp(
      [perfItem(mixedPnl("both"), both), perfItem(mixedPnl("one"), mixedPerf(oneSide.by_basis!.cash, basisPerf(null, [], ["gap"])))],
      perfGroup(["both", "one"], { perf: both }),
      { window: "90d" },
    );
    const { panel, cells, mixed } = renderPerf(data);
    expect(cells).toEqual([
      ["+1,230.50现金 +1.23%额度 -0.64%", "现金 +2.46%额度 -1.28%", "现金 3.42%额度 3.42%"],
      ["+1,230.50现金 +1.23%额度 缺昨日收盘价", "现金 +2.46%额度 缺收盘价", "现金 3.42%额度 缺收盘价"],
    ]);
    expect(mixed[0]).toEqual(["合计", "+15,220.50", "+412,300.00", "两种口径的比率不合并"]);
    expect(mixed[1]!.slice(0, 4)).toEqual(["现金账户1 个策略", "+1.23%", "+8.91%", "+5.00+2.46%年化 不足 120 天，现 24 天"]);
    expect(mixed[2]!.slice(0, 2)).toEqual(["两融账户1 个策略，按买入额度", "-0.64%"]);
    expect(panel.querySelector(".perf-figs")).toBeNull();

    const partial = renderPerf({ ...data, groups: { ...data.groups, running: perfGroup(["one"], { perf: oneSide }) } });
    expect(partial.mixed[1]![1]).toBe("+1.23%");
    expect(partial.mixed[2]).toEqual(["两融账户0 个策略，按买入额度", "有策略缺数，未计入"]);
  });

  it("行状态用中文区分运行与停止，启停按钮随状态变化", () => {
    const cases: [StrategySummaryView, string, string, string[]][] = [
      [inState("STOPPED"), "已停止 (STOPPED)", "default", ["enabled", "hidden", "hidden"]],
      [inState("FAILED"), "失败 (FAILED)", "danger", ["enabled", "hidden", "hidden"]],
      [inState("RUNNING"), "运行中 (RUNNING)", "ok", ["hidden", "enabled", "enabled"]],
      [inState("STARTING"), "启动中 (STARTING)", "accent", ["hidden", "enabled", "hidden"]],
      [inState("BACKOFF"), "等待自动重启 (BACKOFF)", "warn", ["hidden", "enabled", "enabled"]],
      [inState("RESTART_WAIT"), "等待重启 (RESTART_WAIT)", "warn", ["hidden", "enabled", "hidden"]],
      [inState("STOPPED", { action: "restart_wait" }), "已停止 (STOPPED)", "default", ["hidden", "enabled", "hidden"]],
      [inState("STOPPED", { action: "switch_wait" }), "已停止 (STOPPED)", "default", ["disabled", "hidden", "hidden"]],
    ];
    for (const [s, label, tone, buttons] of cases) {
      const html = renderList([s]);
      const name = `${s.proc_state}/${s.action}`;
      expect(html, name).toContain(label);
      expect(html, name).toContain(`b10-status-${tone}`);
      expect(html.includes("b10-row-running"), name).toBe(s.proc_state === "RUNNING");
      expect(["启动", "停止"].map((b) => buttonState(html, b)), name).toEqual(buttons.slice(0, 2));
      const actions = renderActions(s);
      expect(["启动", "停止", "重启"].map((b) => buttonState(actions, b)), name).toEqual(buttons);
    }
    const stopping = renderList([inState("STOPPING")]);
    expect(buttonState(stopping, "启动")).toBe("hidden");
    expect(buttonState(stopping, "停止中...")).toBe("disabled");
  });

  it("列表行只保留启停、当前需要的恢复操作和详情入口", () => {
    const rowButtons = (s: StrategySummaryView): string[] => {
      const list = withStrategies(
        { data: { ...LIST_DATA, items: [s] }, listFilter: { ...DEFAULT_STRATEGY_FILTER, scope: "all" } },
        <StrategiesPage />,
      );
      const body = /<tbody>(.*?)<\/tbody>/s.exec(renderToStaticMarkup(list))![1]!;
      const cell = body.slice(body.lastIndexOf("<td>"));
      return [...cell.matchAll(/<(?:button|a)[^>]*>(.*?)<\/(?:button|a)>/g)].map((m) => m[1]!);
    };
    expect(rowButtons(inState("RUNNING", { risk_paused: false }))).toEqual(["停止", "详情"]);
    expect(rowButtons(SAMPLE_LIVE)).toEqual(["停止", "恢复风控", "详情"]);
    expect(rowButtons(SAMPLE_FAILED)).toEqual(["启动", "取消切换", "详情"]);
    expect(rowButtons(inState("STOPPED", { kind: "external_host", risk_paused: false }))).toEqual(["应用 rev 2", "详情"]);
    expect(rowButtons(inState("STOPPED", { state: "ARCHIVED" }))).toEqual(["详情"]);
  });

  const healthy = (sid: string, over: Partial<StrategySummaryView> = {}): StrategySummaryView =>
    inState("RUNNING", { sid, risk_paused: false, ...over });
  const archived = (sid: string, over: Partial<StrategySummaryView> = {}): StrategySummaryView =>
    inState("STOPPED", { sid, state: "ARCHIVED", ...over });

  it("筛选按范围、分词搜索、状态与空值取交集；风控暂停仍算运行中，归档排最后", () => {
    const items = [
      archived("grid_old", { allowed_accounts: [] }),
      healthy("grid_run", { display_name: "沪深 网格" }),
      healthy("grid_risk", { risk_paused: true, mode: "paper" }),
      inState("STOPPED", { sid: "ext_on", kind: "external_host", risk_paused: false, entry: "my.pairs:Pairs" }),
      inState("STOPPED", { sid: "idle", risk_paused: false, connected: false, kind: null, mode: null, entry: null }),
      inState("BACKOFF", { sid: "retrying", risk_paused: false, allowed_accounts: ["acc_b"] }),
      inState("STOPPED", { sid: "broken", risk_paused: false, state: "INVALID", allowed_accounts: [] }),
    ];
    const cases: [Partial<StrategyFilter>, string[]][] = [
      [{}, ["grid_run", "grid_risk", "ext_on", "idle", "retrying", "broken"]],
      [{ scope: "archived" }, ["grid_old"]],
      [{ scope: "all", query: "GRID_" }, ["grid_run", "grid_risk", "grid_old"]],
      [{ query: "  网格 沪深 " }, ["grid_run"]],
      [{ query: "pairs" }, ["ext_on"]],
      [{ status: "running" }, ["grid_run", "grid_risk", "ext_on"]],
      [{ status: "idle" }, ["idle"]],
      [{ status: "problem" }, ["retrying", "broken"]],
      [{ status: "risk_paused" }, ["grid_risk"]],
      [{ mode: "none" }, ["idle"]],
      [{ kind: "none" }, ["idle"]],
      [{ account: UNASSIGNED_ACCOUNT }, ["broken"]],
      [{ account: "acc_b", status: "running" }, []],
    ];
    for (const [over, expected] of cases) {
      const got = filterStrategies(items, { ...DEFAULT_STRATEGY_FILTER, ...over }).map((x) => x.sid);
      expect(got, JSON.stringify(over)).toEqual(expected);
    }

    // 状态数量不受所选状态影响，但受其他条件影响；没显示出来的异常策略要能数到
    const f: StrategyFilter = { ...DEFAULT_STRATEGY_FILTER, query: "r", status: "running" };
    const meta = filterMeta(items, filterStrategies(items, f), f);
    expect(meta.scope).toEqual({ active: 6, archived: 1, all: 7 });
    expect(meta.status).toEqual({ "": 5, running: 3, idle: 0, problem: 2, risk_paused: 1, idle_capital: 0 });
    expect(meta.hiddenProblems).toBe(2);
    expect(withScope(f, "archived")).toEqual({ ...f, scope: "archived", status: "" });
    expect(clearFilters({ ...f, scope: "all" })).toEqual({ ...DEFAULT_STRATEGY_FILTER, scope: "all" });
  });

  function FilterablePage({ items, perf = NO_PERF }: { items: StrategySummaryView[]; perf?: PerfState }): JSX.Element {
    const [listFilter, setListFilter] = useState(DEFAULT_STRATEGY_FILTER);
    return withStrategies({ data: { ...LIST_DATA, items }, perf, listFilter, setListFilter }, <StrategiesPage />);
  }

  it("默认不显示已归档；只命中归档策略的搜索可放宽范围查看，重置时保留范围并把焦点交还搜索框", async () => {
    const dom = await mountDom(<FilterablePage items={[healthy("s_on"), archived("s_old")]} />);
    const rows = (): (string | null)[] => [...dom.host.querySelectorAll("tbody .ledger-name")].map((a) => a.textContent);
    const search = (): HTMLInputElement => dom.find('[aria-label="搜索策略"]');
    const scope = (): string | null => dom.find('[aria-label="范围"] [aria-pressed="true"]').textContent;
    expect(rows()).toEqual(["s_on"]);

    await dom.click(dom.button("已归档"));
    expect(rows()).toEqual(["s_old"]);
    expect(dom.host.querySelector('[aria-label="运行状态"]')).toBeNull();

    await dom.click(dom.button("使用中"));
    await dom.change(search(), "old");
    expect(rows()).toEqual([]);
    await dom.click(dom.button("在全部范围中查看 (1)"));
    expect(rows()).toEqual(["s_old"]);

    await dom.change(search(), "nothing");
    await dom.click([...dom.host.querySelectorAll<HTMLElement>(".ledger-empty button")].at(-1)!);
    expect([scope(), search().value, rows()]).toEqual(["全部 2", "", ["s_on", "s_old"]]);
    expect(document.activeElement).toBe(search());

    await dom.change(search(), "on");
    await act(async () => {
      search().dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    });
    expect(search().value).toBe("");
    await dom.unmount();
  });

  it("异常策略被筛掉时给出提醒，点击后只显示异常策略", async () => {
    const dom = await mountDom(
      <FilterablePage items={[healthy("s_on"), inState("FAILED", { sid: "s_bad", risk_paused: false })]} />,
    );
    expect(dom.host.textContent).not.toContain("异常策略未显示");
    await dom.click([...dom.find('[aria-label="运行状态"]').querySelectorAll("button")][1]!);
    expect(dom.find("tbody").textContent).not.toContain("s_bad");
    await dom.click(dom.button("1 个异常策略未显示"));
    expect(dom.find("tbody").textContent).toContain("s_bad");
    expect(dom.find("tbody").textContent).not.toContain("s_on");
    await dom.unmount();
  });

  it("未运行仍有资金的策略可一键筛出，含异常的；两种口径的金额分开写；运行中的策略不因旧数据被改判", async () => {
    const items = [
      healthy("s_on"),
      inState("STOPPED", { sid: "s_money", risk_paused: false, connected: false }),
      inState("FAILED", { sid: "s_unknown", risk_paused: false }),
      inState("STOPPED", { sid: "s_empty", risk_paused: false, connected: false }),
    ];
    const problem = { status_group: "problem" as const };
    const data = perfResp(
      ["s_on", "s_empty"].map((sid) => perfItem(pnlView(sid), cashPerf(), problem)),
      undefined,
      {
        not_running_with_capital: {
          sids: ["s_money"],
          unknown_sids: ["s_unknown"],
          untracked_sids: [],
          by_basis: {
            cash: { equity_e4: 3_200_000_000, mv_e4: 1_824_000_000 },
            credit_limit: { equity_e4: 10_000_000, mv_e4: 0 },
          },
        },
      },
    );
    const perf = { ...NO_PERF, data };
    const dom = await mountDom(<FilterablePage items={items} perf={perf} />);
    const rows = (): (string | null)[] => [...dom.host.querySelectorAll(".ledger-name")].map((a) => a.textContent);
    expect(dom.find(".idle-capital").textContent).toBe(
      "1 个未运行策略仍有资金：现金账户权益 320,000.00 元（持仓 182,400.00 元），" +
        "两融额度权益 1,000.00 元（持仓 0.00 元），另有 1 个算不出权益 查看",
    );
    await dom.click(dom.button("查看"));
    expect(rows()).toEqual(["s_money", "s_unknown"]);
    expect(dom.find('[aria-label="运行状态"] [aria-pressed="true"]').textContent).toBe("未运行有资金 2");
    await dom.unmount();

    const byStatus = (status: StrategyFilter["status"]): string[] =>
      filterStrategies(items, { ...DEFAULT_STRATEGY_FILTER, status }, filterFactsOf(data)).map((s) => s.sid);
    expect(byStatus("running")).toEqual(["s_on"]);
    expect(byStatus("problem")).toEqual(["s_unknown", "s_empty"]);
  });

  it("组合为空、不统计或首次加载时说明情况，不显示 0；列表首次加载和出错分别提示", async () => {
    const item = perfItem(pnlView("s1"));
    const withRunning = (g: PerfGroup): StrategiesPerformanceResp => {
      const data = perfResp([item]);
      return { ...data, groups: { ...data.groups, running: g } };
    };
    const setPerfGroup = vi.fn();
    const empty = { ...NO_PERF, data: withRunning(perfGroup([], { perf: cashPerf(null, ["empty"]) })) };
    const list = { ...LIST_DATA, items: [healthy("s1")] };
    const dom = await mountDom(withStrategies({ data: list, perf: empty, setPerfGroup }, <StrategiesPage />));
    expect(dom.find(".perf").textContent).toContain("没有运行中的策略");
    expect(dom.host.querySelector(".perf-figs")).toBeNull();
    await dom.click(dom.button("查看使用中 (1)"));
    expect(setPerfGroup).toHaveBeenCalledWith("active");
    await dom.unmount();

    const paper = renderPerf(withRunning(perfGroup(["s1"], { perf: notTrackedPerf("paper") })));
    expect(paper.panel.textContent).toContain("这些策略都不统计收益：模拟盘暂不统计");
    expect(paper.figs).toEqual([]);

    const render = (over: Partial<StrategiesState>): string =>
      renderToStaticMarkup(withStrategies(over, <StrategiesPage />));
    expect(render({})).toMatch(/今日<\/dt><dd><span class="perf-val muted">加载中/);
    expect(render({ perf: { ...NO_PERF, failed: true } })).toContain("业绩加载失败，将自动重试");
    expect(render({ data: null })).toContain("正在加载策略列表");
    expect(render({ data: null })).not.toContain("策略列表加载失败");
    expect(render({ data: null, error: "down" })).toContain("策略列表加载失败");
  });

  it("状态说明给出进程号、未连接提示与停止原因；外部策略按连接情况显示", () => {
    expect(strategyRowStatus(inState("RUNNING", { pid: 42, connected: false })).detail).toBe("PID 42 · 尚未连接网关");
    expect(strategyRowStatus(inState("STOPPED", { last_reason: "exited_clean", last_exit_code: 0 })).detail).toBe(
      "策略自行退出 · 退出码 0",
    );
    expect(strategyRowStatus(inState("STOPPED", { last_reason: "manual_stop" })).detail).toBeNull();
    expect(
      strategyRowStatus(inState("BACKOFF", { last_reason: "crash_rc_1", last_exit_code: 1, crash_count_5m: 2 })).detail,
    ).toBe("退出码 1 · 近 5 分钟崩溃 2 次");
    // 策略进程写下的原因原样显示，不能只剩退出码
    const causes: [string, string][] = [
      ["account acc_a requires self_trade guard", "account acc_a requires self_trade guard · 退出码 3"],
      ["exit_4:run.lock held by pid 99", "run.lock held by pid 99 · 退出码 3"],
      ["crash_rc_1:no quote source: htsc-01", "no quote source: htsc-01 · 退出码 3"],
      ["crash_loop:no quote source", "短时间内多次崩溃，已停止自动重启：no quote source · 退出码 3"],
      ["exit_3", "退出码 3"],
    ];
    for (const [last_reason, detail] of causes) {
      expect(strategyRowStatus({ ...SAMPLE_FAILED, last_reason }).detail).toBe(detail);
    }
    const external = inState("STOPPED", { kind: "external_host" });
    expect(strategyRowStatus(external)).toMatchObject({ tone: "ok", running: true });
    expect(strategyRowStatus({ ...external, connected: false }).label).toContain("未连接");
  });

  it("托管不可用时说明原因并禁用启动、重启与恢复，停止仍可用", () => {
    const items = [inState("STOPPED", { sid: "s_off" }), inState("BACKOFF")];
    const labels = ["启动", "停止", "一键恢复上次运行"];
    const states = (html: string): string[] => labels.map((l) => buttonState(html, l));
    expect(states(renderList(items))).toEqual(["enabled", "enabled", "enabled"]);
    for (const [reason, text] of [
      ["disabled_by_config", "strategy_runner.enabled: false"],
      ["no_local_northbound", "northbound.listeners"],
      ["memory_db", "database.path"],
    ] as const) {
      const off = { runner_enabled: false, runner_disabled_reason: reason };
      const html = renderList(items, off);
      expect(html, reason).toContain(text);
      expect(states(html), reason).toEqual(["disabled", "enabled", "disabled"]);
      expect(buttonState(renderActions(items[1]!, off), "重启"), reason).toBe("disabled");
    }
  });

  it("ConfirmActionDialog 要求输入 confirm_sid、展示 CAS 版本与 409 冲突文案，且每次生成全新 request_id", () => {
    const id1 = newRequestId("stop");
    const id2 = newRequestId("stop");
    expect(id1).not.toEqual(id2);

    const casMsg = formatStrategyError(
      new ApiHttpError(409, "E_CONFLICT", "stale", { reason: "stale_rev", resource: "strategy_desired" }, ""),
    );
    expect(casMsg).toContain("409 stale_rev");
    expect(casMsg).toContain("strategy_desired");

    const blocked = formatStrategyError(
      new ApiHttpError(409, "E_CONFLICT", "cannot start", {
        reason: "preflight_blocked",
        blockers: [
          { code: "alloc_enable_pending", message: "m1", account_id: "acc_a" },
          { code: "env_missing", message: "m2", name: "TICKFLOW_TOKEN" },
          { code: "added_later", message: "raw text of a newer gateway" },
        ],
      }, ""),
    );
    for (const part of ["账户 acc_a 的共享分账正在启用", "环境变量 TICKFLOW_TOKEN", "raw text of a newer gateway"]) {
      expect(blocked).toContain(part);
    }

    const html = renderToStaticMarkup(
      <ConfirmActionDialog
        strategy={SAMPLE_LIVE}
        action="stop"
        initialError={casMsg}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(html).toContain('class="modal-mask"');
    expect(html).toContain('class="modal-card"');
    expect(html).toContain("停止策略 s_live");
    expect(html).toContain("action_rev=3");
    expect(html).toContain("409 stale_rev");
    // 未输入 confirm_sid 前提交按钮处于禁用状态
    expect(html).toContain('disabled="">确认执行</button>');
  });

  it("SSE 日志归约（log/gap/seg/end）与纯文本转义（<script> 严禁注入 DOM）", () => {
    let st = EMPTY_LOG_STATE;
    st = reduceSseLogEvent(st, "log", {
      level: "ERROR",
      msg: "<script>alert(1)</script>",
      cursor: "1:42",
    });
    st = reduceSseLogEvent(st, "seg", { seg: 2 });
    st = reduceSseLogEvent(st, "gap", { reason: "lag_exceeded", cursor: "2:100" });
    st = reduceSseLogEvent(st, "end", { reason: "server_stop" });

    expect(st.cursor).toBe("2:100");
    expect(st.segments).toEqual([2]);
    expect(st.gaps).toEqual(["lag_exceeded"]);
    expect(st.endedReason).toBe("server_stop");

    const html = renderToStaticMarkup(
      <StrategyLogPanelView
        sid="s_live"
        stream="app"
        onStreamChange={NOOP}
        level=""
        onLevelChange={NOOP}
        day=""
        onDayChange={NOOP}
        availableDays={[]}
        pastDay={false}
        following={false}
        onToggleFollow={NOOP}
        onPauseFollow={NOOP}
        onReload={NOOP}
        logsStatus="permission_denied"
        remoteStatus="remote-mounted"
        state={{ ...st, truncated: true }}
        error={null}
      />,
    );
    // <script> 必须被转义为 &lt;script&gt;，绝不出现裸 <script> 标签！
    expect(html).toContain("&lt;script&gt;alert(1)&lt;/script&gt;");
    expect(html).not.toContain("<script>alert(1)</script>");
    expect(html).toContain("lag_exceeded");
    expect(html).toContain("切段 #2");
    expect(html).toContain("已截断");
    expect(html).toContain("server_stop");
    expect(html).toContain("permission_denied");
    expect(html).toContain("remote-mounted");
  });

  it("followStrategyLogs 按游标重连，且在收到 end 或 401/403/404/429 时立即停止重连", async () => {
    expect(shouldReconnectLogSse(true, null)).toBe(false);
    for (const status of [401, 403, 404, 429]) {
      expect(shouldReconnectLogSse(false, new ApiHttpError(status, "E_ERR", "x", null, ""))).toBe(false);
    }
    expect(shouldReconnectLogSse(false, new ApiHttpError(503, "E_ERR", "x", null, ""))).toBe(true);

    // 模拟第 1 次断流后按最新游标重连，第 2 次收到 end 停止
    const urls: string[] = [];
    let calls = 0;
    const ac = new AbortController();
    await followStrategyLogs({
      sid: "s_live",
      stream: "app",
      initialCursor: "1:0",
      signal: ac.signal,
      retryDelayMs: 1,
      onEvent: NOOP,
      sseOpener: async (url, opts) => {
        urls.push(url);
        calls += 1;
        if (calls === 1) {
          opts.onEvent("log", { msg: "a", cursor: "1:55" });
          return { ended: false };
        }
        opts.onEvent("end", { reason: "server_stop" });
        return { ended: true };
      },
    });
    expect(urls.length).toBe(2);
    expect(urls[0]).toContain("cursor=1%3A0");
    expect(urls[1]).toContain("cursor=1%3A55");

    // 收到 429 时立即停止，不重连
    let calls429 = 0;
    let fatalSeen = false;
    await followStrategyLogs({
      sid: "s_live",
      stream: "app",
      signal: new AbortController().signal,
      retryDelayMs: 1,
      onEvent: NOOP,
      onError: (_e, fatal) => {
        fatalSeen = fatal;
      },
      sseOpener: async () => {
        calls429 += 1;
        throw new ApiHttpError(429, "E_BUSY", "limit", null, "");
      },
    });
    expect(calls429).toBe(1);
    expect(fatalSeen).toBe(true);
  });

  it("CredentialOnceModal 一次性展示口令与警告，重放 already_issued 不暴露明文", () => {
    const htmlOnce = renderToStaticMarkup(
      <CredentialOnceModal
        sid="s_ext"
        currentVersion={null}
        initialResult={{ sid: "s_ext", credential_version: 1, already_issued: false, secret: "ONCE_SECRET_VALUE_999" }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(htmlOnce).toContain("仅此一次显示");
    expect(htmlOnce).toContain("ONCE_SECRET_VALUE_999");
    expect(htmlOnce).not.toContain('aria-label="关闭"');
    expect(htmlOnce).toContain("我已妥善保存，关闭");
    expect(shouldCloseModalOnKey("Escape", false, false)).toBe(false);

    const htmlReplay = renderToStaticMarkup(
      <CredentialOnceModal
        sid="s_ext"
        currentVersion={1}
        initialResult={{ sid: "s_ext", credential_version: 1, already_issued: true }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(htmlReplay).toContain("already_issued");
    expect(htmlReplay).not.toContain("ONCE_SECRET_VALUE_999");
    expect(htmlReplay).toContain('aria-label="关闭"');
  });

  it("B10-01 & N7: reconcileRestoreSelection 保留取消勾选，列表变化时只移除消失项且仅默认勾选新增项", () => {
    const restorable = [
      { sid: "s_keep", rev: 1 },
      { sid: "s_unchecked", rev: 1 },
    ];
    // 首次加载初始化勾选全部
    const init = reconcileRestoreSelection(new Set(), null, restorable);
    expect(Array.from(init.selected).sort()).toEqual(["s_keep", "s_unchecked"]);

    // 用户取消勾选全部（空集合）后，4s 轮询收到相同列表 -> 必须保持空集合，绝不重新勾选！
    const afterUncheckAll = reconcileRestoreSelection(new Set(), init.knownSids, restorable);
    expect(afterUncheckAll.selected.size).toBe(0);

    // 用户仅勾选 s_keep 并点击恢复后，s_keep 从 restorable 消失 -> s_unchecked 绝不可被重新勾选！
    const afterKeepRestored = reconcileRestoreSelection(
      new Set(["s_keep"]),
      init.knownSids,
      [{ sid: "s_unchecked", rev: 1 }],
    );
    expect(afterKeepRestored.selected.size).toBe(0);

    // 新增 s_new 出现在列表时，仅默认勾选 s_new，s_unchecked 保持未勾选！
    const afterNewAppears = reconcileRestoreSelection(
      afterKeepRestored.selected,
      afterKeepRestored.knownSids,
      [
        { sid: "s_unchecked", rev: 1 },
        { sid: "s_new", rev: 2 },
      ],
    );
    expect(Array.from(afterNewAppears.selected)).toEqual(["s_new"]);

    // 视图在 selectedRestoreSids 为空时禁用「一键恢复上次运行」按钮
    const htmlEmpty = renderToStaticMarkup(
      withStrategies({ data: LIST_DATA, selectedRestoreSids: new Set() }, <StrategiesPage />),
    );
    expect(htmlEmpty).toContain('disabled="">一键恢复上次运行</button>');
  });

  it("B10-02: mergeEditedStrategyConfig 原样保留所有未编辑的安全/访问/运行字段（round-trip 零丢失）", () => {
    const existing: Record<string, unknown> = {
      schema: 1,
      kind: "external_host",
      mode: "live",
      entry: "strategies.grid:GridStrategy",
      allowed_accounts: ["acc_a"],
      can_trade: true,
      cancel_on_disconnect: true,
      takeover_required: true,
      duplicate_session: "replace",
      stop_orders: "leave",
      on_start_orders: "adopt",
      disconnect_grace_ms: 8000,
      allowed_ips: ["10.1.2.3/32"],
      tls_client_cert_sha256: ["deadbeef"],
      zmq_curve_public_keys: ["curve-key-1"],
      max_quote_symbols: 50,
      observe_all: true,
      allow_download: true,
      env_passthrough: ["TICKFLOW_TOKEN"],
      params: { account: "acc_a", symbol: "600519.SH" },
    };

    // 模拟打开弹窗不做任何修改直接保存
    const merged = mergeEditedStrategyConfig(existing, {
      kind: "external_host",
      mode: "live",
      entry: "strategies.grid:GridStrategy",
      allowed_accounts: ["acc_a"],
      can_trade: true,
      cancel_on_disconnect: true,
      takeover_required: true,
      duplicate_session: "replace",
      stop_orders: "leave",
      on_start_orders: "adopt",
      disconnect_grace_ms: 8000,
      env_passthrough: ["TICKFLOW_TOKEN"],
      params: { account: "acc_a", symbol: "600519.SH" },
    });
    expect(merged).toEqual(existing);
  });

  it("B10-03: 消费真实后端 describe 响应 {strategies: {...}}，解析 $ref/$defs 与默认表单渲染", () => {
    // 真实捕获自 `python -m qgw_strategy describe --strategies-dir strategies`
    const realDescribePayload = {
      strategies: {
        "strategies.grid:GridStrategy": {
          doc: "等比网格：每格固定金额，围绕锚价逐格低买高卖，除权后自动缩放继续运行。",
          entry: "strategies.grid:GridStrategy",
          params_schema: {
            $defs: {
              GridParams: {
                additionalProperties: false,
                properties: {
                  account: { type: "string", title: "交易账户" },
                  symbol: { type: "string", title: "标的证券代码" },
                  capital_yuan: { type: "number", title: "网格本金（元）", exclusiveMinimum: 0 },
                  grid_bp: { default: 300, type: "integer", title: "格距（基点）" },
                  rung_pct: { default: 5, type: "integer", title: "每格金额占本金（%）" },
                },
                required: ["account", "symbol", "capital_yuan"],
                title: "GridParams",
                type: "object",
              },
            },
            $ref: "#/$defs/GridParams",
          },
          secret_ref_fields: [],
        },
      },
    };

    const entries = normalizeDescribeEntries(realDescribePayload);
    expect(entries.length).toBe(1);
    expect(entries[0]!.entry).toBe("strategies.grid:GridStrategy");

    const props = resolveParamsProperties(entries[0]!.params_schema);
    expect(Object.keys(props).sort()).toEqual(["account", "capital_yuan", "grid_bp", "rung_pct", "symbol"]);

    const defaults = buildDefaultParamsFromSchema(entries[0]);
    expect(defaults.grid_bp).toBe(300);
    expect(defaults.rung_pct).toBe(5);

    const dlgHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="create"
        existing={null}
        entriesState={readyEntries(entries)}
        onReloadEntries={NOOP}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(dlgHtml).toContain("strategies.grid:GridStrategy");
    expect(dlgHtml).toContain("表单模式");
    expect(dlgHtml).toContain("JSON 源码");
    expect(dlgHtml).toContain("grid_bp");
    expect(dlgHtml).toContain("格距（基点）");
  });

  it("N1 & N5: apply 须二次确认 confirm_sid，start 弹窗允许选择 current/effective/restorable 版本", () => {
    const opts = launchRevisionOptions(SAMPLE_LIVE);
    expect(opts.map((o) => o.rev)).toEqual([2, 1]);
    expect(opts[0]!.label).toContain("current");
    expect(opts[1]!.label).toContain("effective / restorable");

    const startHtml = renderToStaticMarkup(
      <ConfirmActionDialog strategy={SAMPLE_LIVE} action="start" onClose={NOOP} onDone={NOOP} />,
    );
    expect(startHtml).toContain("启动策略 s_live");
    expect(startHtml).toContain("rev 2 (current)");
    expect(startHtml).toContain("rev 1 (effective / restorable)");

    const applyHtml = renderToStaticMarkup(
      <ConfirmActionDialog strategy={SAMPLE_LIVE} action="apply" onClose={NOOP} onDone={NOOP} />,
    );
    expect(applyHtml).toContain("应用外部策略配置 s_live");
    expect(applyHtml).toContain('disabled="">确认执行</button>');
  });

  const exitPlan = (over: Partial<ExitPlanResp> = {}): ExitPlanResp => ({
    sid: "s_live",
    display_name: null,
    state: "ACTIVE",
    action_rev: 7,
    run_id: null,
    ok: true,
    blockers: [],
    accounts: [
      {
        account_id: "acc_a",
        account_type: "STOCK",
        account_state: "ACTIVE",
        members_version: 5,
        owner_version: 2,
        cash_e4: 1_000_000_037,
        fin_debt_e4: 0,
        positions: [
          { symbol: "588000.SH", total_qty: 1000, sellable_qty: 800, cost_e4: 10_500_000 },
          { symbol: "000001.SZ", total_qty: 0, sellable_qty: 0, cost_e4: -25 },
        ],
      },
    ],
    residuals: [],
    ...over,
  });

  it("归档弹窗列出将退回的余额；有阻塞原因时不能提交", async () => {
    const plan = vi.spyOn(strategiesApi, "exitPlan").mockResolvedValue(exitPlan());
    const dom = await mountDom(<ArchiveStrategyDialog sid="s_live" onClose={NOOP} onDone={NOOP} />);
    expect(dom.host.textContent).toContain("资金 100,000.0037 元");
    expect(dom.host.textContent).toContain("588000.SH 1,000 股（其中 200 股暂不可卖）");
    expect(dom.host.textContent).toContain("000001.SZ 残余成本 -0.0025 元（0 股，将清零）");
    expect(dom.button("退回并归档").disabled).toBe(true);

    plan.mockResolvedValue(
      exitPlan({
        ok: false,
        blockers: [{ code: "strategy_running" }, { code: "negative_cash", account_id: "acc_b", cash_e4: -50 }],
      }),
    );
    await dom.unmount();
    const blockedDom = await mountDom(<ArchiveStrategyDialog sid="s_live" onClose={NOOP} onDone={NOOP} />);
    await blockedDom.change(blockedDom.find<HTMLInputElement>('[placeholder="s_live"]'), "s_live");
    expect(blockedDom.button("退回并归档").disabled).toBe(true);
    expect(blockedDom.host.textContent).toContain("等待自动重启");
    expect(blockedDom.host.textContent).toContain("账户 acc_b 的策略资金为 −0.0050 元");

    plan.mockResolvedValue(exitPlan());
    await blockedDom.click(blockedDom.button("重新检查"));
    expect(blockedDom.button("退回并归档").disabled).toBe(false);
    await blockedDom.unmount();
    vi.restoreAllMocks();
  });

  it("归档提交用计划中的版本；结果未知时沿用 request_id 重试，4xx 后换新，余额变化后须重新确认", async () => {
    const plan = vi.spyOn(strategiesApi, "exitPlan").mockResolvedValue(exitPlan());
    const conflict = (data: unknown): ApiHttpError => new ApiHttpError(409, "E_CONFLICT", "raw english", data, "");
    const archive = vi
      .spyOn(strategiesApi, "archive")
      .mockRejectedValueOnce(new TypeError("Failed to fetch"))
      .mockRejectedValueOnce(new ApiHttpError(500, "E_INTERNAL", "read failed", null, ""))
      .mockRejectedValueOnce(conflict({ reason: "active_session" }))
      .mockRejectedValueOnce(conflict({ reason: "stale_rev", resource: "alloc_owner" }))
      .mockResolvedValueOnce({ sid: "s_live", state: "ARCHIVED", action_rev: 9, reclaimed: [] });
    const onDone = vi.fn();
    const dom = await mountDom(<ArchiveStrategyDialog sid="s_live" onClose={NOOP} onDone={onDone} />);
    const confirmInput = (): HTMLInputElement => dom.find('[placeholder="s_live"]');
    const submit = (): Promise<void> => dom.submit(dom.find("form"));
    const idOf = (call: number): string => archive.mock.calls[call]![1].request_id;

    await dom.change(confirmInput(), "s_live");
    await submit();
    expect(archive.mock.calls[0]![1]).toMatchObject({
      confirm_sid: "s_live",
      expected_rev: 7,
      expected_run_id: null,
      reclaim_owner_versions: { acc_a: 2 },
    });
    expect(dom.host.textContent).toContain("可以直接重试");
    await submit();
    await submit();
    expect([idOf(1), idOf(2)]).toEqual([idOf(0), idOf(0)]);
    expect(dom.host.textContent).toContain("策略程序仍连接着网关");

    plan.mockResolvedValue(exitPlan({ action_rev: 8, accounts: [] }));
    await submit();
    expect(idOf(3)).not.toBe(idOf(0));
    expect(dom.host.textContent).toContain("请重新核对");
    expect(confirmInput().value).toBe("");
    expect(dom.button("归档").disabled).toBe(true);

    await dom.change(confirmInput(), "s_live");
    await submit();
    expect(archive.mock.calls[4]![1]).toMatchObject({ expected_rev: 8, reclaim_owner_versions: {} });
    expect(new Set([idOf(0), idOf(3), idOf(4)]).size).toBe(3);
    expect(onDone).toHaveBeenCalledOnce();
    await dom.unmount();
    vi.restoreAllMocks();
  });

  it("归档与退役的 409 全部翻译为中文，不带出服务端英文原文", () => {
    for (const [data, expected] of [
      [{ reason: "strategy_running" }, "请先停止并等待完全退出"],
      [{ reason: "active_session" }, "请先断开"],
      [
        {
          reason: "exit_blocked",
          blockers: [
            { code: "open_orders", account_id: "acc_a", count: 2 },
            { code: "fin_debt", account_id: "acc_a", fin_debt_e4: 12_345 },
          ],
        },
        "暂时不能执行：账户 acc_a 有 2 笔未完成委托，请先撤单并等待结果；账户 acc_a 还有 1.2345 元融资负债",
      ],
      [
        { reason: "reclaim_accounts_mismatch", expected: ["acc_a"], actual: ["acc_a", "acc_b"] },
        "当前共享账户（acc_a、acc_b）超出原操作授权的范围（acc_a）",
      ],
    ] as const) {
      const text = formatStrategyError(new ApiHttpError(409, "E_CONFLICT", "raw english", data, ""));
      expect(text).toContain(expected);
      expect(text).not.toContain("raw english");
    }
  });

  it("StrategyConfigDialog 新建模式为已启用共享账户展开初始资金/持仓与核对；编辑模式不重复划拨且提示未加入成员", () => {
    const FORBIDDEN_JARGON = /\b(V1|V2|v1|v2|R7\.5-C|SA-[1-6]|B10|C4b|E4|CAS)\b/;

    const activeCreditAlloc = {
      account_id: "acc_credit",
      account_type: "CREDIT" as const,
      enabled: true,
      state: "ACTIVE" as const,
      owners: [
        {
          owner: "s_existing",
          state: "ACTIVE" as const,
          trade_suspended: false,
          version: 1,
          cash_e4: 4_000_000_000,
          reserved_cash_e4: 0,
          free_cash_e4: 4_000_000_000,
          unrealized_pnl_e4: 0,
          pnl_stale: false,
          positions: [],
        },
      ],
      unassigned: null,
      deficits: [],
      credit: {
        ready: true,
        thresholds: { r_min_bp: 15000, warn_bp: 16000, due_warn_days: 7 },
        owners: {},
        compacts: [],
        due_soon_compacts: [],
        deviation_alerts: [],
        account: {
          total_asset_e4: 30_000_000_000,
          total_debt_e4: 15_000_000_000,
          available_cash_e4: 1_000_000_000,
          fin_quota_available_e4: 10_000_000_000,
          available_margin_e4: 10_000_000_000,
          maintenance_ratio_bp: 20000,
          broker_maintenance_ratio_bp: 20000,
          delta_l_max_e4: 10_000_000_000,
          capacity_e4: 11_000_000_000,
          sum_strategy_fin_debt_e4: 0,
          has_slo: false,
          fin_compact_count: 0,
          fin_principal_sum_e4: 0,
          fin_interest_sum_e4: 0,
        },
      },
    };

    const precheckCredit = {
      account_id: "acc_credit",
      account_type: "CREDIT" as const,
      ok: true,
      items: [
        {
          code: "CREDIT_CAPACITY",
          ok: true,
          need_e4: 5_000_000_000,
          have_e4: 7_000_000_000,
          detail: "ok",
        },
      ],
      warnings: ["SLO_PRESENT"],
      available_cash_e4: 1_000_000_000,
      delta_l_max_e4: 10_000_000_000,
      capacity_e4: 11_000_000_000,
      total_requested_cash_e4: 5_000_000_000,
      existing_claimed_cash_e4: 4_000_000_000,
      remaining_capacity_e4: 7_000_000_000,
      broker_positions: [],
    };

    const createSharedHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="create"
        existing={null}
        entriesState={readyEntries([])}
        onReloadEntries={NOOP}
        availableAccounts={["acc_credit"]}
        initialSharedAllocs={{ acc_credit: activeCreditAlloc }}
        initialAllocPrechecks={{ acc_credit: precheckCredit }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(createSharedHtml).toContain("共享账户初始资金与持仓划拨（可选）");
    expect(createSharedHtml).toContain("初始资金（元）");
    expect(createSharedHtml).toContain("初始已有持仓（可选）");
    expect(createSharedHtml).toContain(">核对<");
    expect(createSharedHtml).toContain("已有成员占用");
    expect(createSharedHtml).toContain("400,000.00");
    expect(createSharedHtml).toContain("剩余可分配");
    expect(createSharedHtml).toContain("700,000.00");
    expect(createSharedHtml).toContain("融券负债");
    expect(FORBIDDEN_JARGON.test(createSharedHtml)).toBe(false);

    // 编辑模式：不重复展示初始划拨表单；若策略尚未加入已启用共享账户成员，则给出纯中文提醒
    const editUnjoinedHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_other",
          kind: "unmanaged_sdk",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: 1,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: {
            kind: "unmanaged_sdk",
            allowed_accounts: ["acc_credit"],
            can_trade: true,
          },
          effective_config: null,
        }}
        entriesState={readyEntries([])}
        onReloadEntries={NOOP}
        availableAccounts={["acc_credit"]}
        initialSharedAllocs={{ acc_credit: activeCreditAlloc }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(editUnjoinedHtml).not.toContain("共享账户初始资金与持仓划拨（可选）");
    expect(editUnjoinedHtml).toContain("尚未成为有效共享成员");
    expect(editUnjoinedHtml).toContain("前往「共享账户分账」页面添加成员");
    expect(FORBIDDEN_JARGON.test(editUnjoinedHtml)).toBe(false);
  });

  it("ParamsForm：表单渲染（中文标签/必填/可空/秘钥引用与白名单警告/数组/嵌套对象/未知字段清理/无Schema与JSON切换）", () => {
    const richEntry = {
      entry: "strategies.demo:DemoStrategy",
      secret_ref_fields: ["api_key"],
      params_schema: {
        $ref: "#/$defs/DemoParams",
        $defs: {
          RiskCfg: {
            type: "object",
            properties: {
              max_slip_bp: { type: "integer", title: "最大滑点（基点）", default: 20, minimum: 0 },
              dry_run: { type: "boolean", title: "演练开关", default: false },
            },
            required: ["max_slip_bp"],
          },
          DemoParams: {
            type: "object",
            additionalProperties: false,
            required: ["account", "order_mode", "lot_size"],
            properties: {
              account: { type: "string", title: "交易账户", description: "选择下单账户" },
              order_mode: { type: "string", title: "执行方式", enum: ["TWAP", "VWAP"], default: "TWAP" },
              lot_size: { type: "integer", title: "单笔股数", minimum: 100, multipleOf: 100, default: 100 },
              symbols: { type: "array", title: "标的列表", items: { type: "string" }, default: [] },
              risk: { $ref: "#/$defs/RiskCfg", title: "风控子参数" },
              extra_map: { type: "object", title: "自定义权重映射" },
              api_key: {
                anyOf: [{ type: "string" }, { type: "null" }],
                default: null,
                title: "行情接口密钥",
                "x-qgw-secret-ref": true,
              },
              opt_note: { anyOf: [{ type: "string" }, { type: "null" }], default: null, title: "可选备注" },
            },
          },
        },
      },
    };

    // 1. 默认值生成：可空 SecretRef 必须为 null，嵌套对象递归填默认
    const defaults = buildDefaultParamsFromSchema(richEntry);
    expect(defaults.api_key).toBeNull();
    expect(defaults.opt_note).toBeNull();
    expect(defaults.order_mode).toBe("TWAP");
    expect(defaults.risk).toEqual({ max_slip_bp: 20, dry_run: false });

    // 2. 环境变量引用辅助与严格校验（含 env_passthrough 警告、小数拒绝、必填空值拒绝）
    expect(extractEnvVarName("${ENV:TICKFLOW_TOKEN}")).toBe("TICKFLOW_TOKEN");
    expect(formatEnvRef("TICKFLOW_TOKEN")).toBe("${ENV:TICKFLOW_TOKEN}");

    const vBad = validateParamsAgainstSchema(
      {
        account: "",
        order_mode: "TWAP",
        lot_size: 150.5,
        symbols: ["600519.SH"],
        risk: { max_slip_bp: -1, dry_run: false },
        api_key: "${ENV:TICKFLOW_TOKEN}",
        opt_note: null,
      },
      richEntry,
      [], // TICKFLOW_TOKEN 不在白名单
    );
    expect(vBad.errors.account).toContain("必填");
    expect(vBad.errors.lot_size).toContain("整数");
    expect(vBad.errors["risk.max_slip_bp"]).toContain("不能小于 0");
    expect(vBad.envWarnings.api_key).toContain("TICKFLOW_TOKEN");
    expect(vBad.envWarnings.api_key).toContain("透传环境变量白名单");
    expect(vBad.errors.opt_note).toBeUndefined();

    // 3. 表单模式渲染：中文标签 + 灰字键名 + account 下拉 + enum + tag 数组 + 嵌套折叠 + 秘钥白名单告警 + 未知字段黄条
    const formVal: Record<string, unknown> = {
      account: "acc_a",
      order_mode: "VWAP",
      lot_size: 200,
      symbols: ["600519.SH", "000001.SZ"],
      risk: { max_slip_bp: 15, dry_run: true },
      extra_map: { k: 1 },
      api_key: "${ENV:MY_SECRET}",
      opt_note: null,
      legacy_removed_key: 42,
    };
    const formHtml = renderToStaticMarkup(
      <ParamsForm
        entrySchema={richEntry}
        value={formVal}
        rawJsonText={JSON.stringify(formVal, null, 2)}
        mode="form"
        allowedAccounts={["acc_a", "acc_b"]}
        envPassthrough={[]}
        isEditMode={true}
        onModeChange={NOOP}
        onChangeValue={NOOP}
        onChangeRawJson={NOOP}
      />,
    );
    expect(formHtml).toContain("表单模式");
    expect(formHtml).toContain("JSON 源码");
    expect(formHtml).toContain("交易账户");
    expect(formHtml).toContain('<option value="acc_a" selected="">acc_a</option>');
    expect(formHtml).toContain('<option value="acc_b">acc_b</option>');
    expect(formHtml).toContain('<option value="VWAP" selected="">VWAP</option>');
    expect(formHtml).toContain("600519.SH");
    expect(formHtml).toContain("风控子参数");
    expect(formHtml).toContain("最大滑点（基点）");
    expect(formHtml).toContain("已开启");
    expect(formHtml).toContain("${ENV:MY_SECRET}");
    expect(formHtml).toContain("MY_SECRET 尚未加入「透传环境变量白名单」");
    expect(formHtml).toContain("不设置");
    expect(formHtml).toContain("当前未设置（将提交为 null）");
    expect(formHtml).toContain("检测到未在当前参数定义中的已有字段");
    expect(formHtml).toContain("legacy_removed_key");
    expect(formHtml).toContain("一键清理未知字段");

    // 4. JSON 源码模式渲染
    const jsonHtml = renderToStaticMarkup(
      <ParamsForm
        entrySchema={richEntry}
        value={formVal}
        rawJsonText={JSON.stringify(formVal, null, 2)}
        mode="json"
        allowedAccounts={["acc_a"]}
        envPassthrough={[]}
        isEditMode={false}
        onModeChange={NOOP}
        onChangeValue={NOOP}
        onChangeRawJson={NOOP}
      />,
    );
    expect(jsonHtml).toContain("策略参数 JSON 源码");
    expect(jsonHtml).toContain("表单模式");

    // 5. 无 Schema 策略入口自动回退 JSON 模式并显示中文提示
    const noSchemaHtml = renderToStaticMarkup(
      <ParamsForm
        entrySchema={undefined}
        value={{ custom: 1 }}
        rawJsonText='{"custom": 1}'
        mode="form"
        allowedAccounts={[]}
        envPassthrough={[]}
        isEditMode={false}
        onModeChange={NOOP}
        onChangeValue={NOOP}
        onChangeRawJson={NOOP}
      />,
    );
    expect(noSchemaHtml).toContain("该策略入口未提供参数说明，请直接按策略文档以 JSON 格式填写参数");
    expect(noSchemaHtml).not.toContain(">表单模式<");

    // 6. 切换策略入口迁移同名兼容字段并列出移除/新增项
    const sw = mergeParamsOnEntrySwitch(
      { account: "acc_a", old_only: 9, lot_size: "not_int" },
      richEntry,
    );
    expect(sw.merged.account).toBe("acc_a");
    expect(sw.merged.lot_size).toBe(100);
    expect(sw.droppedKeys).toContain("old_only");
    expect(sw.droppedKeys).toContain("lot_size");
    expect(sw.addedKeys).toContain("order_mode");

    // 7. unmanaged_sdk 隐藏策略参数区域
    const sdkHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_sdk_hide",
          kind: "unmanaged_sdk",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: null,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: { kind: "unmanaged_sdk", allowed_accounts: ["acc_a"], params: {} },
          effective_config: null,
        }}
        entriesState={readyEntries([richEntry])}
        onReloadEntries={NOOP}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(sdkHtml).not.toContain("策略参数配置");
  });

  it("P1 回归：编辑态仅含必填字段的最小参数（省略带默认值可选字段）校验 0 错误且不阻断保存", () => {
    const gridEntry = {
      entry: "strategies.grid:GridStrategy",
      secret_ref_fields: [],
      params_schema: {
        $ref: "#/$defs/GridParams",
        $defs: {
          GridParams: {
            type: "object",
            additionalProperties: false,
            required: ["account", "symbol", "capital_yuan"],
            properties: {
              account: { type: "string", title: "交易账户" },
              symbol: { type: "string", title: "标的证券代码" },
              capital_yuan: { type: "number", title: "网格本金（元）", exclusiveMinimum: 0 },
              grid_bp: { type: "integer", title: "格距（基点）", default: 300, minimum: 1, maximum: 5000 },
              rung_pct: { type: "integer", title: "每格金额占本金（%）", default: 5, minimum: 1, maximum: 100 },
              anchor_price: { type: "number", title: "锚价（元）", default: 0, minimum: 0 },
            },
          },
        },
      },
    };

    const minimalParams = { account: "acc_a", symbol: "600519.SH", capital_yuan: 60_000 };
    const vMin = validateParamsAgainstSchema(minimalParams, gridEntry, []);
    expect(vMin.errors).toEqual({});
    expect(vMin.envWarnings).toEqual({});

    // 显式传 null 给非可空可选字段仍必须报错（不弱化校验）
    const vNullNonNullable = validateParamsAgainstSchema(
      { ...minimalParams, grid_bp: null },
      gridEntry,
      [],
    );
    expect(vNullNonNullable.errors.grid_bp).toContain("不可为空");

    // 省略必填字段仍必须报错
    const vMissingReq = validateParamsAgainstSchema({ account: "acc_a" }, gridEntry, []);
    expect(vMissingReq.errors.symbol).toContain("必填");

    // 编辑态渲染最小参数：不出现虚假必填报错，且占位符提示默认值
    const editMinHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_grid_min",
          kind: "managed",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: 1,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: {
            kind: "managed",
            mode: "paper",
            entry: "strategies.grid:GridStrategy",
            allowed_accounts: ["acc_a"],
            params: minimalParams,
          },
          effective_config: null,
        }}
        entriesState={readyEntries([gridEntry])}
        onReloadEntries={NOOP}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(editMinHtml).toContain("格距（基点）");
    expect(editMinHtml).toContain("留空使用默认：300");
    expect(editMinHtml).toContain("留空使用默认：5");
    expect(editMinHtml).not.toContain("该项为必填项，请填写有效值");
  });
});
