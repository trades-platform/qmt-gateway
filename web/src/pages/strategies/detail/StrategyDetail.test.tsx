// @vitest-environment happy-dom
import { act } from "react";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { allocationsApi, type AccountAllocationsResp, type AllocPositionView } from "../../../api/allocations";
import { ApiHttpError, api, setToken } from "../../../api/client";
import * as strategies from "../../../api/strategies";
import type {
  HistoryResp,
  StrategiesPerformanceResp,
  StrategyConfigDetailResp,
  StrategyOrderView,
  StrategyPageResp,
  StrategyPnlDailyResp,
  StrategyPnlView,
  StrategySummaryView,
  StrategyTradeView,
} from "../../../api/strategies";
import { NAV } from "../../../nav";
import { ShellContext, type ShellState } from "../../../shell/context";
import { mountDom, type MountedDom } from "../../../test/dom";
import {
  basisPerf,
  cashPerf,
  historyBucket,
  historyResp,
  mixedPerf,
  notTrackedPerf,
  perfGroup,
  perfItem,
  perfRates,
  perfResp,
  perfWindow,
  pnlView,
} from "../../../test/perf";

import type { ReturnsChartProps } from "../returns/ReturnsChart";

import { rangeStart } from "./pnlSeries";
import { STRATEGY_TABS } from "./tabs";

// 测试环境没有 canvas，只检查传给图表的数据
vi.mock("../returns/ReturnsChart", () => ({
  ReturnsChart: ({ buckets, cum }: ReturnsChartProps) => (
    <div className="chart-stub">{buckets.map((b, i) => `${b.key}:${cum[i]}`).join(" ")}</div>
  ),
}));

const { strategiesApi } = strategies;

function strategy(sid: string, over: Partial<StrategySummaryView> = {}): StrategySummaryView {
  return {
    sid,
    display_name: null,
    kind: "managed",
    mode: "live",
    state: "ACTIVE",
    proc_state: "RUNNING",
    connected: true,
    takeover_confirmed: true,
    run_id: "run-1",
    pid: 42,
    action: "none",
    action_rev: 1,
    desired: "running",
    config_rev: 1,
    current_rev: 2,
    effective_rev: 1,
    restorable_rev: 1,
    target_rev: null,
    auto_restore: false,
    auto_restore_version: 1,
    limits_version: 1,
    credential_state: null,
    credential_version: null,
    risk_paused: false,
    last_exit_code: null,
    last_reason: null,
    crash_count_5m: 0,
    allowed_accounts: ["acc_a"],
    can_trade: true,
    entry: "strategies.grid:GridStrategy",
    ...over,
  };
}

function pnlOf(over: Partial<StrategyPnlView>): StrategyPnlView {
  const amounts = { today_e4: 10_000, month_e4: -20_000, year_e4: 30_000, total_e4: 40_000 };
  return pnlView("s1", { ...amounts, since_day: "20251103", ...over });
}

const performanceOf = (over: Partial<StrategyPnlView>, perf = cashPerf()): StrategiesPerformanceResp =>
  perfResp([perfItem(pnlOf(over), perf)]);

function dailyResp(
  summary: Partial<StrategyPnlView> = {},
  over: Partial<StrategyPnlDailyResp> = {},
): StrategyPnlDailyResp {
  return {
    ts_us: 0,
    sid: "s1",
    from: "20261116",
    to: "20261227",
    summary: pnlOf(summary),
    rows: [],
    rows_truncated: false,
    flows: [],
    flows_truncated: false,
    notes: [],
    ...over,
  };
}

function configResp(params: Record<string, unknown>, over: Partial<StrategyConfigDetailResp> = {}): StrategyConfigDetailResp {
  return {
    sid: "s1",
    kind: "managed",
    state: "ACTIVE",
    current_rev: 2,
    effective_rev: 1,
    restorable_rev: 1,
    action_rev: 1,
    run_id: null,
    action: "none",
    auto_restore: false,
    auto_restore_version: 1,
    limits: { max_daily_buy_notional_e4: null, max_open_orders: null, max_consecutive_rejects: null, version: 1 },
    credential: { state: null, version: null },
    current_config: { entry: "strategies.grid:GridStrategy", params },
    effective_config: { entry: "strategies.grid:GridStrategy", params },
    ...over,
  };
}

function position(symbol: string, over: Partial<AllocPositionView> = {}): AllocPositionView {
  return {
    symbol,
    total_qty: 1000,
    sellable_qty: 600,
    reserved_sell_qty: 0,
    free_sellable_qty: 600,
    cost_e4: 100_000_000, // 总成本 10,000 元，每股 10 元
    last_px_e4: 105_000,
    unrealized_pnl_e4: 5_000_000,
    pnl_stale: false,
    ...over,
  };
}

function allocResp(positions: AllocPositionView[] | null, over: Partial<AccountAllocationsResp> = {}): AccountAllocationsResp {
  const owner = {
    state: "ACTIVE" as const,
    trade_suspended: false,
    version: 1,
    cash_e4: 95_000_000,
    fin_debt_e4: 30_000_000,
    reserved_cash_e4: 15_000_000,
    free_cash_e4: 80_000_000,
    unrealized_pnl_e4: null,
    pnl_stale: false,
  };
  return {
    account_id: "acc_a",
    account_type: "STOCK",
    enabled: positions !== null,
    state: positions === null ? "DISABLED" : "ACTIVE",
    owners:
      positions === null
        ? []
        : [
            { ...owner, owner: "other", cash_e4: 1, free_cash_e4: 1, positions: [position("999999.SH")] },
            { ...owner, owner: "s1", positions },
          ],
    unassigned: null,
    deficits: [],
    ...over,
  };
}

function order(over: Partial<StrategyOrderView> = {}): StrategyOrderView {
  return {
    order_uid: 1,
    account_id: "acc_a",
    symbol: "600000.SH",
    biz: "BUY",
    side: "BUY",
    price_type: "LIMIT",
    price_e4: 105_000,
    qty: 1000,
    state: "ACCEPTED",
    cancel_state: "NONE",
    filled_qty: 0,
    filled_amount_e4: 0,
    created_us: Date.parse("2026-12-22T09:31:05+08:00") * 1000,
    updated_us: 0,
    ...over,
  };
}

function pageOf<T>(items: T[], over: Partial<StrategyPageResp<T>> = {}): StrategyPageResp<T> {
  return { sid: "s1", trading_day: "20261222", items, limit: 200, offset: 0, has_more: false, ...over };
}

const SHELL = { health: null, accounts: [], hasToken: true } as unknown as ShellState;

/** 每条已打开的日志流：断开时 signal 会被 abort。 */
let streams: { url: string; signal: AbortSignal }[];
let dom: MountedDom | null = null;

async function open(path: string, items: StrategySummaryView[], shell = SHELL): Promise<ReturnType<typeof createMemoryRouter>> {
  vi.spyOn(strategiesApi, "list").mockResolvedValue({
    gen_id: 1,
    runner_enabled: true,
    runner_disabled_reason: null,
    restore_pending: false,
    safe_to_shutdown: { safe: true, blockers: [] },
    last_run: { restorable: [], count: 0, auto_restore_gate_ok: true, auto_restore_gate_reasons: [] },
    items,
  });
  const nav = NAV.find((n) => n.path === "/strategies")!;
  const router = createMemoryRouter([{ path: nav.path, element: nav.element, children: nav.children }], {
    initialEntries: [path],
  });
  dom = await mountDom(
    <ShellContext.Provider value={shell}>
      <RouterProvider router={router} />
    </ShellContext.Provider>,
  );
  await settle();
  return router;
}

const settle = (): Promise<void> => act(async () => new Promise((r) => setTimeout(r, 5)));
const tabNames = (): (string | null)[] => [...dom!.host.querySelectorAll('[role="tab"]')].map((t) => t.textContent);
const scopeText = (): string | null => dom!.find('[aria-label="范围"] [aria-pressed="true"]').textContent;
const activeTab = (): string | null | undefined => dom!.host.querySelector('[role="tab"][aria-selected="true"]')?.textContent;
const liveStreams = (): string[] => streams.filter((s) => !s.signal.aborted).map((s) => s.url);

beforeEach(() => {
  streams = [];
  vi.spyOn(strategiesApi, "performance").mockRejectedValue(new Error("no performance"));
  vi.spyOn(strategiesApi, "getConfig").mockResolvedValue(configResp({}));
  vi.spyOn(allocationsApi, "get").mockResolvedValue(allocResp(null));
  vi.spyOn(strategiesApi, "entries").mockResolvedValue({ strategies: {} });
  vi.spyOn(strategiesApi, "status").mockRejectedValue(new Error("no status"));
  vi.spyOn(strategiesApi, "logs").mockImplementation(async (sid) => ({
    sid,
    stream: "app",
    items: [{ msg: `line of ${sid}`, cursor: "1:1" }],
    next_cursor: "1:1",
    prev_cursor: null,
    has_more: false,
    truncated: false,
    available_days: [],
  }));
  vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
    streams.push({ url, signal: init.signal! });
    return new Response(new ReadableStream());
  });
});

afterEach(async () => {
  await dom?.unmount();
  dom = null;
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("策略列表与详情页路由", () => {
  it("列表不连接日志；点策略名或空白处进入详情，切换标签后后退一次即回列表", async () => {
    const router = await open("/strategies", [strategy("s.one", { display_name: "网格" }), strategy("s2")]);
    expect(strategiesApi.logs).not.toHaveBeenCalled();
    expect(streams).toEqual([]);

    await dom!.click(dom!.find('a[href="/strategies/s.one"]'));
    expect(dom!.find("h2").textContent).toBe("网格");
    expect(tabNames()).toEqual(["概览", "收益", "委托与成交", "日志", "配置与版本 待重启生效", "限额与凭证"]);
    expect(activeTab()).toBe("概览");
    await dom!.click(dom!.button("限额与凭证"));
    expect(router.state.location.search).toBe("?tab=limits");
    await act(async () => router.navigate(-1));
    await settle();
    expect(router.state.location.pathname).toBe("/strategies");
    expect(scopeText()).toBe("使用中 2");

    await dom!.click(dom!.find("tbody tr:nth-child(2) td:nth-child(5)"));
    expect(router.state.location.pathname).toBe("/strategies/s2");
  });

  it("列表筛选在轮询和进出详情后保留；新建策略成功后恢复默认，不会挡住新策略", async () => {
    let poll: () => void = () => undefined;
    vi.spyOn(window, "setInterval").mockImplementation(((fn: () => void, ms: number) => {
      if (ms === 4000) poll = fn;
      return 0;
    }) as unknown as typeof window.setInterval);
    const router = await open("/strategies", [strategy("grid"), strategy("sma")]);
    const search = (): HTMLInputElement => dom!.find('[aria-label="搜索策略"]');
    const rows = (): number => dom!.host.querySelectorAll("tbody tr").length;
    await dom!.change(search(), "sma");
    const calls = vi.mocked(strategiesApi.list).mock.calls.length;
    await act(async () => poll());
    await settle();
    expect(vi.mocked(strategiesApi.list).mock.calls.length).toBe(calls + 1);
    expect([search().value, rows()]).toEqual(["sma", 1]);

    await dom!.click(dom!.find('a[href="/strategies/sma"]'));
    await act(async () => router.navigate(-1));
    await settle();
    expect([search().value, rows()]).toEqual(["sma", 1]);

    const create = vi.spyOn(strategiesApi, "create").mockResolvedValue({} as never);
    await dom!.click(dom!.button("+ 新建策略"));
    const kind = [...dom!.host.querySelectorAll("select")].find((el) => el.value === "managed" && el.closest("form"))!;
    await dom!.change(kind, "unmanaged_sdk");
    await dom!.submit(dom!.find("form"));
    await settle();
    expect(create).toHaveBeenCalledOnce();
    expect([search().value, rows()]).toEqual(["", 2]);
  });

  it("离开日志标签或换策略时断开日志流，内容不串到另一个策略", async () => {
    const router = await open("/strategies/s1?tab=logs", [strategy("s1"), strategy("s2")]);
    expect(dom!.host.textContent).toContain("line of s1");
    expect(liveStreams()).toHaveLength(1);

    await act(async () => router.navigate("/strategies/s2?tab=logs"));
    await settle();
    expect(liveStreams()).toHaveLength(1);
    expect(liveStreams()[0]).toContain("/strategies/s2/");
    expect(dom!.host.textContent).not.toContain("line of s1");

    await dom!.click(dom!.button("概览"));
    expect(liveStreams()).toEqual([]);
  });

  it("跟随日志时停在末尾，上翻后停止跟随；已归档策略默认不跟随", async () => {
    await open("/strategies/s1?tab=logs", [strategy("s1")]);
    const pre = dom!.find("pre");
    Object.defineProperties(pre, { scrollHeight: { value: 1000 }, clientHeight: { value: 100 } });
    await act(async () => {
      pre.scrollTop = 900;
      pre.dispatchEvent(new Event("scroll"));
    });
    expect(liveStreams()).toHaveLength(1);
    await act(async () => {
      pre.scrollTop = 500;
      pre.dispatchEvent(new Event("scroll"));
      pre.scrollTop = 400;
      pre.dispatchEvent(new Event("scroll"));
    });
    expect(liveStreams()).toEqual([]);
    expect(pre.scrollTop).toBe(400);
    await dom!.click(dom!.button("开启跟随"));
    expect(pre.scrollTop).toBe(1000);
    expect(liveStreams()).toHaveLength(1);
    await dom!.unmount();

    await open("/strategies/old?tab=logs", [strategy("old", { state: "ARCHIVED", proc_state: "STOPPED" })]);
    expect(dom!.host.textContent).toContain("line of old");
    expect(liveStreams()).toEqual([]);
  });

  it("按天看日志：历史日期不跟随，今天和全部日期恢复跟随，跨零点不混入新一天", async () => {
    vi.useFakeTimers({ toFake: ["Date"], now: Date.parse("2026-12-27T00:30:00+08:00") });
    try {
      const logs = vi.spyOn(strategiesApi, "logs").mockImplementation(async (sid, opts) => ({
        sid,
        stream: "app",
        items: opts?.day === "20261225" ? [] : [{ msg: `day ${opts?.day ?? "all"}`, cursor: "1:1" }],
        next_cursor: "1:1",
        prev_cursor: null,
        has_more: false,
        truncated: false,
        available_days: ["20261227", "20261225"],
      }));
      let push: (text: string) => void = () => undefined;
      vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
        streams.push({ url, signal: init.signal! });
        const body = new ReadableStream<Uint8Array>({
          start: (c) => {
            push = (text) => c.enqueue(new TextEncoder().encode(text));
          },
        });
        return new Response(body, { headers: { "content-type": "text/event-stream" } });
      });
      await open("/strategies/s1?tab=logs", [strategy("s1")]);
      const picker = dom!.find<HTMLSelectElement>('select[aria-label="日志日期"]');
      const pick = async (day: string): Promise<void> => {
        await dom!.change(picker, day);
        await settle();
      };
      expect([...picker.options].map((o) => o.textContent)).toEqual(["全部日期", "2026-12-27", "2026-12-25"]);
      expect(logs.mock.lastCall?.[1]?.day).toBeNull();
      expect(liveStreams()).toHaveLength(1);

      await pick("20261225");
      expect(logs.mock.lastCall?.[1]?.day).toBe("20261225");
      expect(liveStreams()).toEqual([]);
      expect(dom!.button("开启跟随").disabled).toBe(true);
      expect(dom!.find("pre").textContent).toBe("2026-12-25 没有符合条件的日志");

      await pick("");
      expect(liveStreams()).toHaveLength(1);
      await pick("20261227");
      expect(liveStreams()).toHaveLength(1);

      const line = (msg: string, at: string): string =>
        `event: log\ndata: ${JSON.stringify({ msg, ts_us: Date.parse(at) * 1000, cursor: "1:9" })}\n\n`;
      push(line("late", "2026-12-27T23:59:59+08:00") + line("next day", "2026-12-28T00:00:00+08:00"));
      await settle();
      expect(dom!.find("pre").textContent).toBe("day 20261227late");
      expect(liveStreams()).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("未知标签显示概览；加载完仍找不到策略时说明并可返回，不自动跳走", async () => {
    await open("/strategies/s1?tab=later", [strategy("s1")]);
    expect(activeTab()).toBe("概览");
    await dom!.unmount();

    const router = await open("/strategies/gone", [strategy("s1")]);
    expect(router.state.location.pathname).toBe("/strategies/gone");
    expect(dom!.host.textContent).toContain("策略不存在");
    await dom!.click(dom!.find('.banner a[href="/strategies"]'));
    expect(router.state.location.pathname).toBe("/strategies");
  });

  it("标签内容出错时，顶栏仍可停止策略，其他标签仍可用", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const overview = STRATEGY_TABS.find((t) => t.id === "overview")!;
    const original = overview.Component;
    overview.Component = () => {
      throw new Error("boom");
    };
    try {
      await open("/strategies/s1", [strategy("s1")]);
      expect(dom!.host.textContent).toContain("「概览」显示出错：boom");
      await dom!.click(dom!.button("停止"));
      expect(dom!.host.textContent).toContain("停止策略 s1");
      await dom!.click(dom!.button("限额与凭证"));
      expect(dom!.host.textContent).not.toContain("显示出错");
    } finally {
      overview.Component = original;
    }
  });

  it("概览顶部显示四项收益、收益率、最大回撤与口径；混合口径分开写，不统计的策略只说明原因", async () => {
    const perf = vi.spyOn(strategiesApi, "performance").mockResolvedValue(performanceOf({ basis: "credit_limit" }));
    await open("/strategies/s1", [strategy("s1")]);
    const tiles = (): (string | null)[] => [...dom!.host.querySelectorAll(".b10-alloc-tile")].map((t) => t.textContent);
    expect(tiles()).toEqual([
      "今日收益+1.00+0.28%",
      "本月收益-2.00+0.50%期间资金规模变化",
      "今年收益+3.00+6.00%",
      "累计收益+4.00+8.91%自 2025-11-03 起",
    ]);
    expect(dom!.host.textContent).toContain(
      "截至 12-25最大回撤（全部） 3.42%年化收益率（全部，至 12-24 收盘） 不足 120 天，现 24 天",
    );
    expect(dom!.host.textContent).toContain("未扣融资利息");
    await dom!.unmount();

    const year = { annualized_return_ppm: 98_864, annualized_span_days: 358, annualized_null_reason: null };
    const mixed = mixedPerf(basisPerf(perfRates({ window: perfWindow(year) })), basisPerf(null, [], ["backfilling"]));
    perf.mockResolvedValue(performanceOf({ basis: "mixed" }, mixed));
    await open("/strategies/s1", [strategy("s1")]);
    expect(tiles()[0]).toBe("今日收益+1.00现金 +0.28%额度 历史收盘价补算中");
    expect(dom!.host.textContent).toContain("最大回撤（全部） 现金 3.42% · 额度 历史收盘价补算中");
    expect(dom!.host.textContent).toContain("至 12-24 收盘） 现金 +9.89% 358 天曲线与明细");
    await dom!.unmount();

    const paper = { status: "not_tracked", reasons: ["paper"], basis: null, as_of_day: null } as const;
    perf.mockResolvedValue(performanceOf({ ...paper, reasons: ["paper"] }, notTrackedPerf("paper")));
    await open("/strategies/s1", [strategy("s1", { mode: "paper" })]);
    expect(dom!.host.textContent).toContain("模拟盘暂不统计收益");
    expect(dom!.host.querySelector(".b10-alloc-tile")).toBeNull();
  });

  it("概览的核心参数取生效版本，列出标的、primary 参数和周期；标的过多时折叠", async () => {
    const symbols = Array.from({ length: 12 }, (_, i) => `6000${String(i).padStart(2, "0")}.SH`);
    vi.spyOn(strategiesApi, "entries").mockResolvedValue({
      strategies: {
        "strategies.grid:GridStrategy": {
          entry: "strategies.grid:GridStrategy",
          secret_ref_fields: ["token"],
          params_schema: {
            properties: {
              token: { type: "string", title: "密钥", "x-qgw-group": "primary" },
              step: { type: "integer", title: "网格间距", "x-qgw-group": "primary", "x-qgw-unit": "元" },
              bar: { type: "string", title: "K 线周期", enum: ["1m", "5m"], default: "5m", "x-qgw-widget": "period" },
              qty: { type: "integer", title: "单笔股数" },
              pool: { type: "array", title: "股票池", items: { type: "string" }, "x-qgw-widget": "symbol-list" },
            },
          },
        },
      },
    });
    const getConfig = vi.spyOn(strategiesApi, "getConfig").mockResolvedValue(
      configResp(
        { pool: symbols, step: 2, qty: 100, token: "${ENV:T}" },
        { current_config: { entry: "strategies.grid:GridStrategy", params: { pool: ["000001.SZ"] } } },
      ),
    );
    const shown = (): (string | null)[] => [...dom!.host.querySelectorAll(".sd-params > div")].map((d) => d.textContent);
    await open("/strategies/s1", [strategy("s1")]);
    expect(shown()).toEqual([
      `股票池（12 只）${symbols.slice(0, 10).join("")}展开全部 12 只`,
      "网格间距2 元",
      "K 线周期5 分钟",
    ]);
    expect(dom!.host.textContent).toContain("核心参数 · rev 1最新 rev 2 待重启生效");
    await dom!.click(dom!.button("展开全部"));
    expect(shown()[0]).toContain("600011.SH收起");
    await dom!.unmount();

    // 没有策略定义时按常用字段名识别
    const params = { qty: 100, period: "1d", symbol: "600519.SH" };
    getConfig.mockResolvedValue(configResp({}, { effective_config: { entry: "gone:Gone", params } }));
    await open("/strategies/s1", [strategy("s1")]);
    expect(shown()).toEqual(["symbol600519.SH", "period日线"]);
  });

  it("概览按账户显示本策略的资金与持仓；缺行情时不给残缺合计，未启用分账时给出入口", async () => {
    const accounts: Record<string, () => Promise<AccountAllocationsResp>> = {
      // 已清仓的行仍在账本里，不显示
      stock: async () => allocResp([position("600000.SH"), position("000001.SZ", { total_qty: 0, sellable_qty: 0 })]),
      credit: async () =>
        allocResp(
          [
            position("600000.SH", { unrealized_pnl_e4: -5_000_000, last_px_e4: 95_000, reserved_sell_qty: 200 }),
            position("510300.SH", { last_px_e4: null, unrealized_pnl_e4: null, pnl_stale: true }),
          ],
          { account_type: "CREDIT" },
        ),
      flat: async () => allocResp([]),
      plain: async () => allocResp(null),
      down: async () => Promise.reject(new Error("offline")),
    };
    vi.spyOn(allocationsApi, "get").mockImplementation((acc) => accounts[acc]!());
    await open("/strategies/s1", [strategy("s1", { allowed_accounts: Object.keys(accounts) })]);
    const panels = Object.fromEntries(
      [...dom!.host.querySelectorAll<HTMLElement>(".panel")]
        .filter((p) => p.querySelector(".title")?.textContent === "资金与持仓")
        .map((p) => [p.querySelector(".panel-head .mono")!.textContent, p]),
    ) as Record<string, HTMLElement>;
    const tiles = (acc: string): (string | null)[] =>
      [...panels[acc]!.querySelectorAll(".b10-alloc-tile")].map((t) => t.textContent);
    const rows = (acc: string): (string | null)[][] =>
      [...panels[acc]!.querySelectorAll("tbody tr")].map((r) => [...r.querySelectorAll("td")].map((td) => td.textContent));

    // 权益 9,500 + 10,500；其他策略的持仓不计入
    expect(tiles("stock")).toEqual([
      "可用资金（元）8,000.00",
      "冻结资金（元）1,500.00未成交买单占用",
      "持仓总市值（元）10,500.00",
      "策略总权益（元）20,000.00现金 + 市值",
      "仓位占比52.50%市值 / 总权益",
    ]);
    expect(rows("stock")).toEqual([["600000.SH", "1,000", "600", "10.000", "10.50", "10,500.00", "+500.00"]]);
    expect(panels.stock!.querySelector("tbody .tone-up")?.textContent).toBe("+500.00");

    expect(tiles("credit").slice(2)).toEqual([
      "持仓总市值（元）—无法计价：510300.SH",
      "策略总权益（元）—额度 + 市值，不是净资产",
      "仓位占比—市值 / 总权益",
      "融资负债（元）3,000.00本金，不含利息",
    ]);
    expect(rows("credit")).toEqual([
      ["510300.SH", "1,000", "600", "10.000", "—缺行情", "—", "—"],
      ["600000.SH", "1,000", "600卖单占用 200", "10.000", "9.50", "9,500.00", "-500.00"],
    ]);
    expect(panels.credit!.querySelector("tbody .tone-down")?.textContent).toBe("-500.00");

    expect(panels.flat!.textContent).toContain("当前空仓");
    expect(panels.plain!.textContent).toContain("未启用共享分账，无法按策略归属独立资金与持仓");
    expect(panels.plain!.querySelector('a[href="/allocations"]')).not.toBeNull();
    expect(panels.down!.textContent).toContain("读取失败，将自动重试：offline");
  });

  it("持仓、委托和策略名中的代码后面显示证券名称；查询失败不影响业务数据", async () => {
    const CODE = "588200.SH";
    const names = vi.spyOn(api, "instrumentNames").mockRejectedValueOnce(new Error("down"));
    names.mockResolvedValue({ names: { [CODE]: "科创芯片ETF" }, pending: [] });
    vi.spyOn(allocationsApi, "get").mockResolvedValue(allocResp([position(CODE)]));
    vi.spyOn(strategiesApi, "orders").mockResolvedValue(pageOf([order({ symbol: CODE })]));
    vi.spyOn(strategiesApi, "trades").mockResolvedValue(pageOf([]));
    setToken("t");
    try {
      await open("/strategies/s1", [strategy("s1", { display_name: `grid ${CODE}` })]);
      const cells = (): (string | null)[] => [...dom!.host.querySelectorAll("td.sym-col")].map((td) => td.textContent);
      expect(cells()).toEqual([CODE]);
      expect(dom!.find("h2").textContent).toBe(`grid ${CODE}`);
      // 重新登录立即重试，不必等退避
      await act(async () => setToken("t"));
      await settle();
      expect(cells()).toEqual([`${CODE} 科创芯片ETF`]);
      expect(dom!.find("h2").textContent).toBe(`grid ${CODE} 科创芯片ETF`);
      await dom!.click(dom!.button("委托与成交"));
      await settle();
      expect(cells()).toEqual([`${CODE} 科创芯片ETF`, `${CODE} 科创芯片ETF`]);
    } finally {
      sessionStorage.clear();
    }
  });

  it("委托与成交：分别显示活跃挂单、委托与成交；换日期后丢弃晚到的旧响应", async () => {
    const trade: StrategyTradeView = {
      trade_uid: 7,
      account_id: "acc_a",
      symbol: "600000.SH",
      trading_day: "20261222",
      side: "SELL",
      biz: "SELL_TO_REPAY",
      price_e4: 105_000,
      qty: 300,
      amount_e4: 31_500_000,
      broker_trade_id: "T1",
      trade_time: "93110",
      recv_us: 1,
    };
    let releaseToday: (r: StrategyPageResp<StrategyOrderView>) => void = () => undefined;
    const orders = vi.spyOn(strategiesApi, "orders").mockImplementation((_sid, q) => {
      if (q?.active_only) return Promise.resolve(pageOf([order({ cancel_state: "SENT" })], { trading_day: null }));
      if (!q?.trading_day) return new Promise((resolve) => (releaseToday = resolve));
      return Promise.resolve(
        pageOf([
          order({ order_uid: 2, state: "REJECTED", reject_msg: "资金不足" }),
          order({ order_uid: 3, biz: "SELL", side: "SELL", price_type: "SH_BEST5_IOC", state: "FILLED", filled_qty: 1000 }),
        ]),
      );
    });
    const trades = vi
      .spyOn(strategiesApi, "trades")
      .mockImplementation((_sid, q) => Promise.resolve(pageOf(q?.trading_day ? [trade, { ...trade, trade_uid: 6, commission_e4: 50_000 }] : [])));
    await open("/strategies/s1?tab=orders", [strategy("s1")]);
    const panels = (): HTMLElement[] => [...dom!.host.querySelectorAll<HTMLElement>(".panel")];
    const rows = (i: number): (string | null)[][] =>
      [...panels()[i]!.querySelectorAll("tbody tr")].map((r) => [...r.querySelectorAll("td")].map((td) => td.textContent));

    expect(panels()[0]!.textContent).toContain("当前活跃挂单（1）");
    expect(rows(0)).toEqual([
      ["2026-12-22 09:31:05", "acc_a", "600000.SH", "买入", "10.50", "1,000", "0", "已受理撤单已发送", ""],
    ]);
    expect(panels()[1]!.textContent).toContain("正在加载");
    expect(panels()[2]!.textContent).toContain("这一天没有成交");

    await dom!.change(dom!.find('input[type="date"]'), "2026-12-22");
    await settle();
    await act(async () => releaseToday(pageOf([order({ symbol: "999999.SH" })])));
    expect(dom!.host.textContent).not.toContain("999999.SH");
    expect(orders.mock.lastCall![1]).toEqual({ trading_day: "20261222", account_id: "", limit: 200, offset: 0 });
    expect(trades.mock.lastCall![1]?.trading_day).toBe("20261222");
    expect(rows(1)).toEqual([
      ["09:31:05", "acc_a", "600000.SH", "买入", "10.50", "1,000", "0", "已拒单", "资金不足"],
      ["09:31:05", "acc_a", "600000.SH", "卖出", "五档即成剩撤", "1,000", "1,000", "全部成交", ""],
    ]);
    // 券商没有回报费用时不能显示为 0
    expect(rows(2).map((r) => r.slice(0, 1).concat(r.slice(3)))).toEqual([
      ["09:31:10", "卖券还款", "10.50", "300", "3,150.00", "—"],
      ["09:31:10", "卖券还款", "10.50", "300", "3,150.00", "5.00"],
    ]);
  });

  it("全部撤单须确认并说明会暂停策略；安全模式或没有挂单时不可用", async () => {
    const orders = vi.spyOn(strategiesApi, "orders").mockResolvedValue(pageOf([order()]));
    vi.spyOn(strategiesApi, "trades").mockResolvedValue(pageOf([]));
    const pause = vi.spyOn(strategiesApi, "pause").mockResolvedValue({ sid: "s1", paused: true, reason: "" });
    await open("/strategies/s1?tab=orders", [strategy("s1")]);
    await dom!.click(dom!.button("暂停并全部撤单"));
    expect(pause).not.toHaveBeenCalled();
    expect(dom!.host.textContent).toContain("包括卖出平仓");
    expect(dom!.button("确认执行").disabled).toBe(true);
    await dom!.change(dom!.find('input[placeholder="s1"]'), "s1");
    await dom!.submit(dom!.find("form"));
    expect(pause).toHaveBeenCalledWith("s1", expect.objectContaining({ confirm_sid: "s1", cancel_open: true }));
    await dom!.unmount();

    await open("/strategies/s1?tab=orders", [strategy("s1")], { ...SHELL, health: { safe_mode: true } } as ShellState);
    expect(dom!.button("暂停并全部撤单").disabled).toBe(true);
    await dom!.unmount();

    orders.mockResolvedValue(pageOf([]));
    await open("/strategies/s1?tab=orders", [strategy("s1")]);
    expect(dom!.host.textContent).toContain("当前没有活跃挂单");
    expect(dom!.button("暂停并全部撤单").disabled).toBe(true);
  });

  it("时间范围按北京日期推算，含今天", () => {
    // 北京时间 2027-01-01 00:30，UTC 还在前一年
    const now = Date.UTC(2026, 11, 31, 16, 30);
    const starts = (["ytd", "30d", "1y", "all"] as const).map((r) => rangeStart(r, now));
    expect(starts).toEqual(["20270101", "20261203", "20260102", "19900101"]);
  });

  it("点列表的收益金额直达收益标签，显示曲线、明细和本金进出；范围与下钻同时作用于两个接口，不丢标签", async () => {
    const perf = performanceOf({ ex_rights_symbols: ["600000.SH"] });
    vi.spyOn(strategiesApi, "performance").mockResolvedValue({ ...perf, window: "all" });
    const flow = { account_id: "acc_a", trading_day: "20261127", ts_us: 1, request_id: "r1", note: null };
    const daily = vi.spyOn(strategiesApi, "pnlDaily").mockResolvedValue(
      dailyResp(
        { basis: "credit_limit" },
        {
          flows: [
            { ...flow, jid: 2, kind: "TRANSFER", symbol: "600000.SH", qty: -100, cash_e4: 0, price_e4: 105_000, amount_e4: -10_500_000, estimated: true },
            { ...flow, jid: 1, kind: "TRANSFER", symbol: null, qty: 0, cash_e4: 50_000_000, price_e4: null, amount_e4: 50_000_000, estimated: false },
          ],
          notes: [{ code: "credit", text: "收益未扣除融资利息。" }],
        },
      ),
    );
    const days = historyResp([
      historyBucket("20261223", { pnl_e4: 30_000 }),
      historyBucket("20261224", { pnl_e4: 20_000, inflow_e4: 50_000_000, outflow_e4: 10_500_000 }),
    ]);
    const history = vi
      .spyOn(strategiesApi, "performanceHistory")
      .mockImplementation(async (q) => (q.period === "day" ? days : historyResp([historyBucket("202611")], { period: "month" })));
    const sent = (): (string | undefined)[][] => {
      const [h, d] = [history.mock.lastCall![0], daily.mock.lastCall![1]!];
      return [
        [h.from, h.to],
        [d.from, d.to],
      ];
    };
    const router = await open("/strategies", [strategy("s1")]);
    await dom!.click(dom!.find(".strategy-table tbody td.b10-num a > div"));
    await settle();
    expect(router.state.location.pathname + router.state.location.search).toBe("/strategies/s1?tab=pnl");
    expect(activeTab()).toBe("收益");
    expect(sent()).toEqual([["20260927", undefined], ["20260927", undefined]]);
    const text = (): string => dom!.host.textContent ?? "";
    expect(dom!.find(".chart-stub").textContent).toBe("20261223:30000 20261224:50000");
    expect(text()).toContain("疑似除权未录入：600000.SH");
    expect(text()).toContain("收益未扣除融资利息");
    const rows = [...dom!.host.querySelectorAll(".b10-table tbody tr")].map((r) =>
      [...r.querySelectorAll("td")].map((td) => td.textContent),
    );
    expect(rows).toEqual([
      ["2026-12-24", "+2.00", "+0.10%", "0.50%", "1.0200", "100.00", "+5,000.00-1,050.00", ""],
      ["2026-12-23", "+3.00", "+0.10%", "0.50%", "1.0200", "100.00", "—", ""],
      ["2026-11-27", "持仓划出", "600000.SH", "-100", "10.50", "-1,050.00", "估算"],
      ["2026-11-27", "资金划入", "-", "-", "-", "+5,000.00", ""],
    ]);

    await dom!.click([...dom!.find('[aria-label="时间范围"]').querySelectorAll("button")].at(-1)!);
    await settle();
    expect(sent()).toEqual([["all", undefined], ["19900101", undefined]]);

    await dom!.click(dom!.button("每月"));
    await settle();
    const before = history.mock.calls.length;
    await dom!.click([...dom!.host.querySelectorAll("a")].find((a) => a.textContent === "2026-11")!);
    await settle();
    expect(history.mock.calls[before]![0]).toMatchObject({ period: "day", from: "20261101", to: "20261130" });
    expect(sent()).toEqual([["20261101", "20261130"], ["20261101", "20261130"]]);
    expect(router.state.location.search).toContain("tab=pnl");
    expect(activeTab()).toBe("收益");
    // 下钻可以后退，回到月表
    await act(async () => router.navigate(-1));
    await settle();
    expect(router.state.location.search).toBe("?tab=pnl&range=all&period=month");
  });

  it("收益标签在未启用分账、没有流水、历史未补齐和加载失败时给出说明，不画图；本金进出失败不影响回看", async () => {
    const empty = { coverage: null, basis: null, basis_available: [], range: null, series_start: null };
    const cases: [HistoryResp, string][] = [
      [historyResp([], { ...empty, status: "not_tracked", reasons: ["not_shared"] }), "未启用共享分账"],
      [historyResp([], { ...empty, status: "not_tracked", reasons: ["paper"] }), "模拟盘暂不统计"],
      [
        historyResp([], {
          status: "no_capital",
          series_start: null,
          range: perfWindow({ return_ppm: null, null_reason: "no_capital" }),
        }),
        "还没有分账流水",
      ],
      [historyResp([], { ...empty, status: "unavailable", reasons: ["backfilling"] }), "历史收盘价补算中"],
    ];
    vi.spyOn(strategiesApi, "pnlDaily").mockRejectedValue(new Error("audit down"));
    const history = vi.spyOn(strategiesApi, "performanceHistory");
    for (const [resp, text] of cases) {
      history.mockResolvedValue(resp);
      await open("/strategies/s1?tab=pnl", [strategy("s1")]);
      expect(dom!.host.textContent).toContain(text);
      expect(dom!.host.querySelector(".chart-stub"), text).toBeNull();
      expect(dom!.host.querySelector('a[href="/allocations"]') !== null, text).toBe(text === "未启用共享分账");
      await dom!.unmount();
    }
    const two = historyResp([historyBucket("20261223"), historyBucket("20261224")]);
    history.mockRejectedValueOnce(new Error("down")).mockResolvedValue(two);
    await open("/strategies/s1?tab=pnl", [strategy("s1")]);
    expect(dom!.host.textContent).toContain("历史收益加载失败");
    await dom!.click(dom!.button("重试"));
    await settle();
    expect(dom!.host.textContent).not.toContain("历史收益加载失败");
    expect(dom!.host.textContent).toContain("本金进出加载失败");
    expect(dom!.host.querySelector(".chart-stub")).not.toBeNull();
  });

  it("收益单独每 10 秒轮询：晚到的旧响应不覆盖新值，失败保留旧值且不影响列表，未登录不请求", async () => {
    const pending: { resolve: (r: StrategiesPerformanceResp) => void; reject: (e: Error) => void }[] = [];
    const performance = vi
      .spyOn(strategiesApi, "performance")
      .mockImplementation(() => new Promise((resolve, reject) => pending.push({ resolve, reject })));
    const later: (() => void)[] = [];
    const setIntervalSpy = vi.spyOn(window, "setInterval").mockImplementation(((fn: () => void, ms: number) => {
      if (ms === 10_000) later.push(fn);
      return 0;
    }) as unknown as typeof window.setInterval);

    await open("/strategies", [strategy("s1")]);
    expect(performance).toHaveBeenCalledTimes(1);
    expect(setIntervalSpy.mock.calls.map((c) => c[1])).toEqual(expect.arrayContaining([4000, 10_000]));
    // 收益还没返回时，策略列表已经可用
    expect(scopeText()).toBe("使用中 1");
    later[0]!();
    await act(async () => pending[1]!.resolve(performanceOf({ today_e4: 20_000 })));
    await act(async () => pending[0]!.resolve(performanceOf({ today_e4: 10_000 })));
    const today = (): string | null | undefined => dom!.host.querySelector("tbody td.b10-num .mono")?.textContent;
    expect(today()).toBe("+2.00");
    later[0]!();
    await act(async () => pending[2]!.reject(new Error("down")));
    expect(today()).toBe("+2.00");
    expect(dom!.host.textContent).toContain("数据停在 10:32:05");
    expect(dom!.host.querySelector(".banner-danger")).toBeNull();
    await dom!.unmount();

    performance.mockClear();
    await open("/strategies", [], { ...SHELL, hasToken: false });
    expect(performance).not.toHaveBeenCalled();
  });

  it("「当前筛选」按显示的策略汇总：没有策略时不发名单，超限时禁用，名单被拒时去掉名单重取", async () => {
    const calls = (): (readonly string[] | undefined)[] => performance.mock.calls.map(([q]) => q?.sids);
    const answer = (sids?: readonly string[]): StrategiesPerformanceResp => {
      const data = performanceOf({});
      return { ...data, groups: { ...data.groups, selected: sids ? perfGroup([...sids]) : null } };
    };
    const performance = vi.spyOn(strategiesApi, "performance").mockImplementation(async (q) => answer(q?.sids));
    const many = Array.from({ length: 200 }, (_, i) => strategy(`bulk${i}`, { entry: null }));
    await open("/strategies", [strategy("s2"), strategy("s1"), ...many]);
    const search = (text: string): Promise<void> => dom!.change(dom!.find('[aria-label="搜索策略"]'), text);
    const panel = (): string => dom!.find(".perf").textContent ?? "";
    const debounced = (): Promise<void> => act(async () => new Promise((r) => setTimeout(r, 320)));
    expect(panel()).not.toContain("当前筛选");

    // 出现时不自动切过去
    await search("s");
    expect(panel()).toContain("当前筛选 2");
    expect(calls()).toEqual([undefined]);
    await dom!.click(dom!.button("当前筛选"));
    await settle();
    expect(calls().at(-1)).toEqual(["s1", "s2"]);
    expect(panel()).toContain("按当前 2 个策略回看");

    const before = calls().length;
    await search("nothing");
    await debounced();
    expect(panel()).toContain("当前筛选没有策略");
    expect(calls()).toHaveLength(before);

    performance.mockImplementation(async (q) => {
      if (q?.sids) throw new ApiHttpError(422, "E_INVALID_PARAM", "x", { field: "sids", reason: "unknown" }, "");
      return perfResp([perfItem(pnlOf({ today_e4: 20_000 }))]);
    });
    await search("s1");
    await debounced();
    expect(calls().slice(before)).toEqual([["s1"], undefined]);
    expect(panel()).toContain("名单已变化，等待列表刷新");
    expect(dom!.find(".strategy-table td.b10-num .mono").textContent).toBe("+2.00");

    // 筛选清空后回到「运行中」；名单过长时不截断
    await search("");
    expect(dom!.find('[aria-label="组合"] [aria-pressed="true"]').textContent).toContain("运行中");
    await dom!.change(dom!.find('[aria-label="按模式筛选"]'), "live");
    expect(dom!.button("当前筛选").disabled).toBe(true);
    expect(panel()).toContain("最多汇总 200 个策略");
  });

  it("概览列出不能启动的原因；配置页显示未知字段并可回滚", async () => {
    const stopped = strategy("s1", { proc_state: "STOPPED", pid: null, connected: false });
    const preflight = vi.spyOn(strategiesApi, "preflight").mockResolvedValue({
      sid: "s1",
      rev: 2,
      ok: false,
      blockers: [{ code: "alloc_not_enabled", message: "x", account_id: "acc_a" }],
      warnings: [{ code: "agent_offline", message: "x", account_id: "acc_a", name: "htsc-01" }],
    });
    vi.spyOn(strategiesApi, "getConfig").mockResolvedValue({
      sid: "s1",
      kind: "managed",
      state: "ACTIVE",
      current_rev: 2,
      effective_rev: 1,
      restorable_rev: 1,
      action_rev: 1,
      run_id: null,
      action: "none",
      auto_restore: false,
      auto_restore_version: 1,
      limits: { max_daily_buy_notional_e4: null, max_open_orders: 5, max_consecutive_rejects: null, version: 1 },
      credential: { state: null, version: null },
      current_config: { kind: "managed", mode: "live", added_later: 7, params: { fast: 3 } },
      effective_config: { kind: "managed", mode: "paper", params: { fast: 9 } },
    });
    vi.spyOn(strategiesApi, "revisions").mockResolvedValue({
      sid: "s1",
      current_rev: 2,
      effective_rev: 1,
      restorable_rev: 1,
      revisions: [
        { rev: 2, kind: "managed", config: {}, diff: {}, actor: null, note: null, created_us: 0 },
        { rev: 1, kind: "managed", config: {}, diff: {}, actor: null, note: null, created_us: 0 },
      ],
    });
    const rollback = vi.spyOn(strategiesApi, "rollback").mockResolvedValue({});

    await open("/strategies/s1", [stopped]);
    expect(preflight.mock.calls[0]!.slice(0, 2)).toEqual(["s1", 2]);
    expect(dom!.host.textContent).toContain("账户 acc_a 未启用共享分账");
    expect(dom!.host.textContent).toContain("账户 acc_a 的交易端 htsc-01 离线");

    await dom!.click(dom!.button("配置与版本"));
    await settle();
    const rows = (): string[] => [...dom!.host.querySelectorAll(".kv-table tbody tr")].map((r) => r.textContent ?? "");
    expect(rows()).toEqual(expect.arrayContaining(["fast3", "运行模式实盘", "added_later7"]));
    await dom!.click(dom!.button("生效 rev 1"));
    expect(rows()).toEqual(expect.arrayContaining(["fast9", "运行模式模拟盘"]));
    await dom!.click(dom!.button("回滚到此版本"));
    expect(rollback).toHaveBeenCalledWith("s1", expect.objectContaining({ from_rev: 1, expected_config_rev: 2 }));
  });
});
