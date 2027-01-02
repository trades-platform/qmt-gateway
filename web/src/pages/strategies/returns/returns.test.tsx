// @vitest-environment happy-dom
import { act } from "react";
import { createMemoryRouter, Outlet, RouterProvider } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { ApiHttpError } from "../../../api/client";
import {
  strategiesApi,
  type HistoryBreak,
  type HistoryQuery,
  type HistoryResp,
  type PerfLive,
  type StrategySummaryView,
} from "../../../api/strategies";
import { NAV } from "../../../nav";
import { ShellContext, type ShellState } from "../../../shell/context";
import { SideNav } from "../../../shell/SideNav";
import { mountDom, type MountedDom } from "../../../test/dom";
import {
  basisPerf,
  cashPerf,
  gapBucket,
  historyBucket,
  historyResp,
  mixedPerf,
  perfGroup,
  perfItem,
  perfRates,
  perfResp,
  perfWindow,
  pnlView,
} from "../../../test/perf";

import type { ReturnsChartProps } from "./ReturnsChart";
import { ReturnsReview } from "./ReturnsReview";
import { bucketNotes, cumulative, lineShape, parseParams, rateLines } from "./returnsSeries";

// 测试环境没有 canvas，只检查传给图表的数据
vi.mock("./ReturnsChart", () => ({
  ReturnsChart: ({ mode, buckets }: ReturnsChartProps) => <div className="chart-stub">{`${mode} ${buckets.length}`}</div>,
}));

const LIVE: PerfLive = {
  day: "20261225",
  kind: "sample",
  reason: null,
  pnl_e4: 10_000,
  return_ppm: 1_000,
  nav_e6: 1_030_000,
  drawdown_ppm: 4_000,
  position_ratio_ppm: null,
  estimated: false,
  nav_estimated: false,
  drawdown_estimated: false,
};

const segment = (day: string, before = true): HistoryBreak => ({ kind: "segment", day, reason: "gap", before });
const bridge = (day: string): HistoryBreak => ({
  kind: "bridge",
  day,
  reason: "gap",
  from_day: "20261201",
  missing_days: 2,
  span_pnl_e4: 61_200_000,
  span_return_ppm: 1_200,
});
const dayKeys = (n: number): string[] => Array.from({ length: n }, (_, i) => String(20261201 + i));

describe("断线与盘中段", () => {
  it("重新起算处断开净值和回撤，跨缺价日只断回撤；断点再密也逐段断开", () => {
    const buckets = dayKeys(5).map((k) => historyBucket(k));
    const cuts = (breaks: HistoryBreak[]): number[][] => {
      const { nav, drawdown } = rateLines(buckets, breaks, null);
      return [[...nav.cut], [...drawdown.cut]];
    };
    expect(cuts([segment("20261203")])).toEqual([[1], [1]]);
    expect(cuts([segment("20261203", false)])).toEqual([[1], [1]]);
    expect(cuts([bridge("20261203")])).toEqual([[], [1]]);
    // 不在已取到的页里的断点忽略
    expect(cuts([segment("20251203")])).toEqual([[], []]);

    // 断点前是缺价日时，透明的是再往前的那个有值点
    expect([...lineShape([1, null, 2, 3], [2]).cut]).toEqual([0]);

    const n = 1000;
    const dense = lineShape(
      Array.from({ length: n }, () => 1),
      Array.from({ length: n / 2 - 1 }, (_, i) => 2 * i + 2),
    );
    expect([dense.cut.size, dense.dots.length]).toEqual([n / 2 - 1, 0]);
  });

  it("两侧都断开的点画成圆点；接着盘中虚线的不算", () => {
    expect(lineShape([1, 1, 1, 1], [1, 2]).dots).toEqual([0, 1]);
    expect(lineShape([1, 1, 1], [2]).dots).toEqual([2]);
    expect(lineShape([1, 1, 1], [2], true).dots).toEqual([]);
    expect(lineShape([null, 1, null], []).dots).toEqual([1]);
  });

  it("净值和回撤各自判断能否接盘中虚线，任一端缺值或亏尽后都不接", () => {
    const dashed = (last: Parameters<typeof historyBucket>[1], live: Partial<PerfLive> = {}): boolean[] => {
      const { nav, drawdown } = rateLines([historyBucket("20261224", last)], [], { ...LIVE, ...live });
      return [nav.dashed, drawdown.dashed];
    };
    expect(dashed({})).toEqual([true, true]);
    expect(dashed({ nav_e6: 0 })).toEqual([false, false]);
    expect(dashed({ drawdown_ppm: null })).toEqual([true, false]);
    expect(dashed({}, { nav_e6: null })).toEqual([false, true]);
    expect(dashed({}, { kind: "idle" })).toEqual([false, false]);
  });
});

describe("累计金额", () => {
  const start = { day: "20261201", kind: "inception" } as const;

  it("两端都可推，中间推不出的留空；没取到最早一页时不从前往后推", () => {
    const buckets = [
      historyBucket("20261201", { pnl_e4: 10 }),
      historyBucket("20261202", { pnl_e4: 20 }),
      gapBucket("20261203"),
      historyBucket("20261204", { pnl_e4: null }),
      historyBucket("20261205", { pnl_e4: 5 }),
    ];
    const range = perfWindow({ pnl_e4: 100, to_day: "20261205", pnl_from: "20261201" });
    expect(cumulative(buckets, range, start, true)).toEqual([10, 30, null, 95, 100]);
    expect(cumulative(buckets, range, start, false)).toEqual([null, null, null, 95, 100]);
  });

  it("首桶金额为空时不误记为 0：桶末不是金额锚，或锚是起点日之前的虚拟零点", () => {
    // 上年末缺价，金额从 1 月 1 日收盘起算，1 月末已经累计 +50
    const months = [
      historyBucket("202601", { from_day: "20260101", to_day: "20260130", pnl_e4: null }),
      historyBucket("202602", { from_day: "20260202", to_day: "20260227", pnl_e4: 20 }),
    ];
    const year = perfWindow({ pnl_e4: 70, to_day: "20260227", pnl_from: "20260101", pnl_complete: false });
    expect(cumulative(months, year, { day: "20251210", kind: "inception" }, true)).toEqual([50, 70]);

    // 首条流水落在日历未知日，起点日 7 日的 +10 要计入
    const days = [historyBucket("20260107", { pnl_e4: null }), historyBucket("20260108", { pnl_e4: 5 })];
    const all = perfWindow({ pnl_e4: 15, to_day: "20260108", pnl_from: "20260107", pnl_complete: true });
    expect(cumulative(days, all, { day: "20260107", kind: "inception" }, true)).toEqual([10, 15]);

    // 反过来，锚确实是首桶的收盘点时记 0，即使推不到区间末
    const rebased = [...days, gapBucket("20260109")];
    const open = perfWindow({ pnl_e4: null, to_day: null, pnl_from: "20260107" });
    expect(cumulative(rebased, open, { day: "20260107", kind: "rebased" }, true)).toEqual([0, 5, null]);
  });

  it("混合口径没有区间统计，从第一个有金额的桶开始加", () => {
    const buckets = [historyBucket("202610", { pnl_e4: null }), historyBucket("202611", { pnl_e4: 7 }), historyBucket("202612", { pnl_e4: -2 })];
    expect(cumulative(buckets, null, null, false)).toEqual([null, 7, 5]);
  });
});

it("说明按重要性排序；跨缺价日写整段金额；下钻起止不成对或非法时忽略", () => {
  const busy = historyBucket("202612", {
    max_drawdown_ppm: null,
    partial: true,
    effective_from: "20261202",
    from_kind: "close",
    finalized: false,
    flags: ["flow_pairing_mismatch"],
    pnl_e4: -10_000,
  });
  const notes = bucketNotes(busy, "month", undefined, "20261224");
  expect(notes.slice(0, 2)).toEqual(["含跨缺价日，期内回撤无法计算", "自 12-02 收盘起"]);
  expect(notes).toHaveLength(5);
  const crossed = historyBucket("20261204", { pnl_e4: null, return_ppm: null, reasons: ["gap"] });
  expect(bucketNotes(crossed, "day", bridge("20261204") as never, "20261224")).toEqual([
    "12-01 收盘至今日跨 2 个缺价日，共 +6,120.00 元，+0.12%",
  ]);

  for (const q of ["from=20261101", "from=20261131&to=20261201", "from=20261201&to=20261101", "from=x&to=y"]) {
    expect(parseParams(new URLSearchParams(q)).drill, q).toBeNull();
  }
});

describe("ReturnsReview", () => {
  let dom: MountedDom | null = null;
  let tick: () => void = () => undefined;

  afterEach(async () => {
    await dom?.unmount();
    dom = null;
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  const settle = (): Promise<void> => act(async () => new Promise((r) => setTimeout(r, 5)));
  const text = (): string => dom!.host.textContent ?? "";
  const heads = (): (string | null)[] => [...dom!.host.querySelectorAll(".ret-table th")].map((th) => th.textContent);
  const refresh = async (): Promise<void> => {
    await act(async () => tick());
    await settle();
  };

  async function open(
    search: string,
    answer: (q: HistoryQuery) => HistoryResp | Promise<HistoryResp>,
    knownMixed = false,
  ) {
    vi.spyOn(window, "setInterval").mockImplementation(((fn: () => void) => {
      tick = fn;
      return 0;
    }) as unknown as typeof window.setInterval);
    const history = vi.spyOn(strategiesApi, "performanceHistory").mockImplementation(async (q) => answer(q));
    const review = <ReturnsReview target={{ sid: "s1" }} today="20261225" knownMixed={knownMixed} nameOf={(s) => s} />;
    const router = createMemoryRouter([{ path: "/", element: review }], { initialEntries: [`/${search}`] });
    dom = await mountDom(<RouterProvider router={router} />);
    await settle();
    return { history, router };
  }

  /** 两页各 60 天；`snapshot` 决定四元组和数字，同一快照里的页才对得上 */
  function paged(snapshot: () => { to?: string; rev?: string; nav: number }) {
    return (q: HistoryQuery): HistoryResp => {
      const { to = "20261224", rev = "r", nav } = snapshot();
      const month = q.page_to ? "2026-10" : "2026-12";
      const days = Array.from({ length: 30 }, (_, i) => `${month.replace("-", "")}${String(i + 1).padStart(2, "0")}`);
      return historyResp(days.map((d) => historyBucket(d, { nav_e6: nav })), {
        coverage: { sids: ["s1"], ledger_count: 1, ledger_hash: "h", series_rev: rev },
        normalized: { from: null, to },
        next_page_to: q.page_to ? null : "20261130",
      });
    };
  }
  const navs = (): Set<string | null> =>
    new Set([...dom!.host.querySelectorAll(".ret-table tbody td:nth-child(5)")].map((td) => td.textContent));

  it("翻页中跨 15:01：丢弃混页整套重取，取齐之前旧数据照常显示，页数不变；翻页带首页回显的 to", async () => {
    let now = { to: "20261224", nav: 1_000_000 };
    let hold: Promise<void> = Promise.resolve();
    const answer = paged(() => now);
    const { history } = await open("?range=all", async (q) => {
      await hold;
      return answer(q);
    });
    expect(history.mock.calls[0]![0]).toMatchObject({ from: "all", to: undefined });
    expect(text()).toContain("已显示 30 / 30+");

    // 首页之后、第二页之前收盘，两个指纹不变
    now = { to: "20261225", nav: 2_000_000 };
    let release: () => void = () => undefined;
    hold = new Promise((r) => (release = r));
    await dom!.click(dom!.button("显示更早的记录"));
    await settle();
    expect([...navs()]).toEqual(["1.0000"]);
    expect(text()).toContain("加载中");
    await act(async () => release());
    await settle();
    expect(history.mock.calls.map(([q]) => [q.to, q.page_to]).slice(1)).toEqual([
      ["20261225", "20261130"],
      [undefined, undefined],
      ["20261225", "20261130"],
    ]);
    expect([...navs()]).toEqual(["2.0000"]);
    expect(text()).toContain("已显示 60 / 60");
    expect(text()).not.toContain("重新计算");

    // 定时刷新遇到修订：两页都换成新的，并说明原因
    now = { to: "20261225", nav: 3_000_000 };
    history.mockImplementation(async (q) => paged(() => ({ ...now, rev: "r2" }))(q));
    await refresh();
    expect([...navs()]).toEqual(["3.0000"]);
    expect(text()).toContain("已显示 60 / 60");
    expect(text()).toContain("历史数据已修订，已于 10:32 重新计算");
  });

  it("三次都读不到同一份快照时保留旧数据并提示；请求失败同样保留", async () => {
    let rev = 0;
    let changing = false;
    const { history } = await open("?range=all", (q) => paged(() => ({ nav: 1_000_000, rev: changing ? String(rev++) : "r" }))(q));
    changing = true;
    history.mockClear();
    await dom!.click(dom!.button("显示更早的记录"));
    await settle();
    // 先试追加一页，再整套取三次，每次两页
    expect(history).toHaveBeenCalledTimes(1 + 3 * 2);
    expect(text()).toContain("数据正在更新，暂时读不完整，将自动重试");
    expect(text()).toContain("已显示 30 / 30+");

    history.mockRejectedValue(new Error("down"));
    await refresh();
    expect(text()).toContain("更新失败，显示的是 10:32:05 的结果");
    expect(text()).toContain("已显示 30 / 30+");
  });

  it("三个估算标记互不带动；盘中行单列，数字照常着色", async () => {
    const day = (k: string, over = {}) => historyBucket(k, over);
    await open("", () =>
      historyResp(
        [day("20261222", { estimated: true }), day("20261223", { nav_estimated: true }), day("20261224", { drawdown_estimated: true })],
        { live: LIVE },
      ),
    );
    const marks = [...dom!.host.querySelectorAll(".ret-table tbody tr:not(.ret-live)")].map((tr) =>
      [...tr.querySelectorAll(".est")].map((e) => (e.textContent ? 1 : 0)).join(""),
    );
    // 收益、收益率、回撤、净值、期末权益；最新在前
    expect(marks).toEqual(["00100", "00010", "11001"]);
    const live = dom!.find(".ret-table tbody tr");
    expect(live.textContent).toContain("盘中，收盘后并入明细");
    expect(live.querySelector(".tone-up")?.textContent).toBe("+1.00");
    expect(text()).toContain("已显示 3 / 3");
  });

  it("混合口径默认看现金；合计只有金额；名单变成单一口径后按响应显示，并清除网址参数", async () => {
    const buckets = [historyBucket("20261223"), historyBucket("20261224")];
    const both = ["cash", "credit_limit"] as const;
    const mixed = historyResp(
      buckets.map((b) => ({ ...b, return_ppm: null, nav_e6: null, drawdown_ppm: null, reasons: ["mixed_basis"] })),
      { basis: "mixed", basis_available: [...both], range: null, series_start: null, reasons: ["mixed_basis"] },
    );
    const answer = (q: HistoryQuery): HistoryResp =>
      q.basis ? historyResp(buckets, { basis: q.basis, basis_available: [...both] }) : mixed;
    const { history, router } = await open("?tab=pnl", answer);
    expect(history.mock.calls.map(([q]) => q.basis)).toEqual([undefined, "cash"]);
    expect(router.state.location.search).toBe("?tab=pnl&basis=cash");
    expect(heads()).toContain("收益率");

    await dom!.click(dom!.button("合计金额"));
    await settle();
    expect(history.mock.lastCall![0].basis).toBeUndefined();
    expect(heads()).toEqual(["日期", "收益（元）", "本金进出（元）", "说明"]);
    expect(dom!.find(".chart-stub").textContent).toBe("amount 2");
    expect(text()).toContain("请选一种口径查看");

    history.mockImplementation(async () => historyResp(buckets));
    const before = history.mock.calls.length;
    await refresh();
    expect(heads()).toContain("收益率");
    expect(router.state.location.search).toBe("?tab=pnl");
    expect(history.mock.calls.length).toBe(before + 1);
  });

  it("口径已不可用时去掉口径重取，不报错，也不再听信业绩响应里的旧口径", async () => {
    const gone = new ApiHttpError(422, "E_INVALID_PARAM", "x", { field: "basis", reason: "basis_unavailable" }, "");
    const { history, router } = await open(
      "?basis=credit_limit",
      (q) => {
        if (q.basis) throw gone;
        return historyResp([historyBucket("20261223"), historyBucket("20261224")]);
      },
      true,
    );
    expect(history.mock.calls.map(([q]) => q.basis)).toEqual(["credit_limit", undefined]);
    expect(router.state.location.search).toBe("");
    expect(dom!.host.querySelector(".banner")).toBeNull();
    expect(text()).toContain("已显示 2 / 2");
  });
});

describe("组合页", () => {
  let dom: MountedDom | null = null;

  afterEach(async () => {
    await dom?.unmount();
    dom = null;
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  const settle = (): Promise<void> => act(async () => new Promise((r) => setTimeout(r, 5)));
  const text = (selector = ".app-main"): string => dom!.find(selector).textContent ?? "";
  const link = (label: string): HTMLElement => [...dom!.host.querySelectorAll("a")].find((a) => a.textContent === label)!;
  const pressed = (label: string): string | null | undefined =>
    dom!.host.querySelector(`[aria-label="${label}"] [aria-checked="true"]`)?.textContent;
  /** 仪表带里的一项，含附注 */
  const fig = (label: string): string | null | undefined =>
    [...dom!.host.querySelectorAll(".perf-dl > div")].find((d) => d.querySelector("dt")?.textContent === label)?.textContent;

  const window90 = perfWindow({ key: "90d", pnl_e4: 964_000_000, return_ppm: 18_200, dd_recovered_day: "20261221" });
  const both = mixedPerf(basisPerf(perfRates(), ["a", "b"]), basisPerf(perfRates(), ["b"]));

  async function open(path: string, sids: string[], answer?: (q: HistoryQuery) => HistoryResp) {
    const strategy = (sid: string) =>
      ({
        sid,
        kind: "managed",
        mode: "live",
        state: "ACTIVE",
        proc_state: "RUNNING",
        allowed_accounts: [],
        current_rev: 1,
        effective_rev: 1,
      }) as unknown as StrategySummaryView;
    vi.spyOn(strategiesApi, "list").mockResolvedValue({
      gen_id: 1,
      runner_enabled: true,
      runner_disabled_reason: null,
      restore_pending: false,
      safe_to_shutdown: { safe: true, blockers: [] },
      last_run: { restorable: [], count: 0, auto_restore_gate_ok: true, auto_restore_gate_reasons: [] },
      items: sids.map(strategy),
    });
    vi.spyOn(strategiesApi, "entries").mockResolvedValue({ strategies: {} });
    vi.spyOn(strategiesApi, "pnlDaily").mockRejectedValue(new Error("no audit"));
    vi.spyOn(strategiesApi, "performance").mockImplementation(async (q) => {
      const rated = cashPerf(perfRates({ window: { ...window90, key: q?.window ?? "all" } }));
      const data = perfResp(
        sids.map((sid) => perfItem(pnlView(sid), sid === "b" ? both : { ...rated, coverage: { ...rated.coverage!, sids: [sid] } })),
        perfGroup(sids, { perf: rated }),
        { window: q?.window ?? "all" },
      );
      return { ...data, groups: { ...data.groups, selected: q?.sids ? perfGroup([...q.sids], { perf: rated }) : null } };
    });
    const history = vi.spyOn(strategiesApi, "performanceHistory").mockImplementation(async (q) => {
      if (answer) return answer(q);
      const buckets = q.period === "month" ? [historyBucket("202611")] : [historyBucket("20261223"), historyBucket("20261224")];
      return historyResp(buckets, { period: q.period, range: { ...window90, key: "custom" } });
    });
    const nav = NAV.find((n) => n.path === "/strategies")!;
    const shell = { health: null, accounts: [], hasToken: true } as unknown as ShellState;
    const layout = (
      <>
        <SideNav onOpenSettings={() => undefined} />
        <main className="app-main">
          <Outlet />
        </main>
      </>
    );
    const router = createMemoryRouter(
      [{ path: "/", element: layout, children: [{ path: nav.path, element: nav.element, children: nav.children }] }],
      { initialEntries: [path] },
    );
    dom = await mountDom(
      <ShellContext.Provider value={shell}>
        <RouterProvider router={router} />
      </ShellContext.Provider>,
    );
    await settle();
    return { history, router };
  }

  it("直接打开网址就是组合页，导航保持高亮；叫 portfolio、performance 的策略仍打开自己的详情", async () => {
    for (const [path, title] of [
      ["/strategies/~portfolio", "历史收益"],
      ["/strategies/%7Eportfolio?group=all", "历史收益"],
      ["/strategies/portfolio?tab=pnl", "portfolio"],
      ["/strategies/performance?tab=pnl", "performance"],
    ] as const) {
      await open(path, ["portfolio", "performance"]);
      expect(text("h2"), path).toBe(title);
      expect(dom!.find(".sidenav-item.active").getAttribute("href"), path).toBe("/strategies");
      await dom!.unmount();
    }
  });

  it("从面板进入时区间收益和最大回撤逐字相同；下钻后退回月表，再退回列表", async () => {
    const { history, router } = await open("/strategies", ["a", "c"]);
    await dom!.click(dom!.button("近 90 天"));
    await settle();
    const panel = [fig("区间收益"), fig("最大回撤")];
    expect(panel).toEqual([
      "区间收益+96,400.00+1.82%年化 不足 120 天，现 24 天",
      "最大回撤3.42%12-03 至 12-10，12-21 修复",
    ]);

    await dom!.click(link("历史收益"));
    await settle();
    expect(router.state.location.pathname + router.state.location.search).toBe(
      "/strategies/~portfolio?group=running&range=90d",
    );
    expect(history.mock.lastCall![0]).toMatchObject({ target: { group: "running" }, period: "day", from: "20260927" });
    expect([fig("区间收益"), fig("最大回撤")]).toEqual(panel);
    expect(text()).toContain("按当前名单回看，名单变动后整条历史随之变化");

    await dom!.click(dom!.button("每月"));
    await settle();
    await dom!.click(link("2026-11"));
    await settle();
    expect(history.mock.lastCall![0]).toMatchObject({ target: { group: "running" }, from: "20261101", to: "20261130" });
    await act(async () => router.navigate(-1));
    await settle();
    expect(pressed("周期")).toBe("每月");
    await act(async () => router.navigate(-1));
    await settle();
    expect(router.state.location.pathname).toBe("/strategies");
    expect(pressed("统计区间")).toBe("近 90 天");
  });

  it("「当前筛选」带固定名单进入，不随筛选变化；名单里有已删除的策略时可去掉后查看", async () => {
    const { router } = await open("/strategies", ["a1", "a2", "c"]);
    await dom!.change(dom!.find('[aria-label="搜索策略"]'), "a");
    await dom!.click(dom!.button("当前筛选"));
    await settle();
    await dom!.click(link("历史收益"));
    await settle();
    expect(router.state.location.search).toBe("?sids=a1,a2&range=all");
    expect(text("h2")).toBe("所选 2 个策略");
    expect(pressed("组合")).toBeUndefined();

    await dom!.unmount();
    vi.restoreAllMocks();
    const { history } = await open("/strategies/~portfolio?sids=a1,a2&group=all", ["a1", "c"], (q) => {
      if (q.target.sids?.includes("a2")) {
        throw new ApiHttpError(422, "E_INVALID_PARAM", "x", { field: "sids", reason: "unknown" }, "");
      }
      return historyResp([historyBucket("20261223"), historyBucket("20261224")]);
    });
    expect(text()).toContain("名单中有策略已不存在：a2");
    expect(text()).not.toContain("加载失败");
    await dom!.click(dom!.button("去掉后查看"));
    await settle();
    expect(history.mock.lastCall![0].target).toEqual({ sids: ["a1"] });
    expect(text("h2")).toBe("所选 1 个策略");
    expect(text()).toContain("已显示 2 / 2");
  });

  it("口径控件写明各口径的策略数；换组合时清掉口径和下钻；空组合说明并可改看使用中", async () => {
    const available = { basis_available: ["cash", "credit_limit"] as const };
    const { history, router } = await open(
      "/strategies/~portfolio?sids=a,b&basis=credit_limit&from=20261101&to=20261130",
      ["a", "b"],
      (q) =>
        q.target.sids
          ? historyResp([historyBucket("20261123")], { basis: q.basis ?? "mixed", basis_available: [...available.basis_available] })
          : historyResp([], { status: "unavailable", reasons: ["empty"], basis: null, coverage: null, range: null }),
    );
    expect([...dom!.find('[aria-label="口径"]').children].map((b) => b.textContent)).toEqual(["现金 2", "两融 1", "合计金额"]);
    await dom!.click(dom!.button("运行中"));
    await settle();
    expect(router.state.location.search).toBe("");
    expect(history.mock.lastCall![0]).toMatchObject({ target: { group: "running" }, to: undefined });
    expect(text()).toContain("没有运行中的策略");
    await dom!.click(dom!.button("查看使用中 (2)"));
    await settle();
    expect(history.mock.lastCall![0].target).toEqual({ group: "active" });
  });
});
