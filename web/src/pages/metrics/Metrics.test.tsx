// @vitest-environment happy-dom
import { act } from "react";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiHttpError } from "../../api/client";
import {
  metricsApi,
  type AttentionView,
  type HistogramView,
  type HistoryQuery,
  type HistoryResp,
  type MetricsResp,
  type Quality,
} from "../../api/metrics";
import { strategiesApi } from "../../api/strategies";
import { NAV } from "../../nav";
import { ShellContext, type ShellState } from "../../shell/context";
import { mountDom, type MountedDom } from "../../test/dom";

import { buildModel, loadHistory, parseCn, planRange, sessionSpans } from "./history";
import { mergeLatency } from "./live";
import { MetricsPage } from "./MetricsPage";

/** 2026-12-31（周四）14:32，北京时间 */
const NOW = parseCn("2026-12-31T14:32")!;
const at = (text: string): number => parseCn(text)!;

const CALM: AttentionView = {
  as_of_us: NOW * 1e6,
  available: true,
  unknown: { count: 0, oldest_age_ms: null, groups: [], groups_truncated: false },
  unconfirmed: {
    threshold_ms: 10_000,
    no_evidence: 0,
    over_threshold: 0,
    oldest_no_evidence_ms: null,
    pending_sysid: 0,
    oldest_pending_sysid_ms: null,
    inherited: 0,
    groups: [],
    groups_truncated: false,
  },
};

const ALARM: AttentionView = {
  ...CALM,
  unknown: {
    count: 1,
    oldest_age_ms: 95_000,
    groups: [
      { account: "acct-1", strategy: "grid", origin: "strategy", count: 1, oldest_age_ms: 95_000, escalated_from_timeout: 1 },
    ],
    groups_truncated: false,
  },
  unconfirmed: {
    ...CALM.unconfirmed,
    no_evidence: 3,
    over_threshold: 2,
    oldest_no_evidence_ms: 107_000,
    groups: [
      { account: "acc_b", strategy: "wb_probe", origin: "diag", no_evidence: 3, over_threshold: 2, pending_sysid: 0, oldest_age_ms: 107_000, inherited: 0 },
    ],
  },
};

function hist(name: string, labels: Record<string, string>, counts: Record<number, number>, p50: number | null = null): HistogramView {
  const buckets = Array.from({ length: 18 }, (_, i) => counts[i] ?? 0);
  const n = buckets.reduce((a, b) => a + b, 0);
  return { name, labels, n, sum_us: 0, p50, p95: null, p99: null, max_le: null, over: false, buckets };
}

function metrics(over: Partial<MetricsResp> = {}): MetricsResp {
  return {
    server_us: NOW * 1e6,
    started_us: NOW * 1e6 - 9e9,
    attention: CALM,
    store: {
      state: "ok",
      reason: null,
      last_ok_us: NOW * 1e6 - 18e6,
      pending: 0,
      dropped_batches: 0,
      failed_batches: 0,
      skipped_batches: 0,
      oldest_us: at("2026-12-08T08:00") * 1e6,
      live_bytes: 41_234_432,
      max_bytes: 536_870_912,
      retention_days: 30,
    },
    window: "5m",
    window_ms: 300_000,
    covered_ms: 300_000,
    uncovered_ms: 0,
    partial: false,
    partial_reasons: [],
    origin: "real",
    accounts: { "acct-1": "主账户" },
    counters: [],
    gauges: [],
    histograms: [],
    dropped_series: 0,
    ...over,
  };
}

const SHELL: ShellState = {
  health: null,
  agents: [],
  accounts: [],
  agentId: null,
  accountId: null,
  setAgentId: () => undefined,
  setAccountId: () => undefined,
  agent: null,
  account: null,
  hasToken: true,
  refresh: () => undefined,
};

let mounted: MountedDom | null = null;

async function open(path = "/metrics"): Promise<MountedDom> {
  const router = createMemoryRouter(
    [
      { path: "/metrics", element: <MetricsPage /> },
      { path: "*", element: <div /> },
    ],
    { initialEntries: [path] },
  );
  mounted = await mountDom(
    <ShellContext.Provider value={SHELL}>
      <RouterProvider router={router} />
    </ShellContext.Provider>,
  );
  return mounted;
}

const advance = (ms: number): Promise<void> => act(async () => void (await vi.advanceTimersByTimeAsync(ms)));
const bar = (ui: MountedDom): HTMLElement => ui.find(".mx-alarm");

beforeEach(() => {
  vi.useFakeTimers({ now: NOW * 1000 });
  vi.spyOn(strategiesApi, "list").mockResolvedValue({ items: [] } as never);
});

afterEach(async () => {
  await mounted?.unmount();
  mounted = null;
  vi.useRealTimers();
  vi.restoreAllMocks();
});

it("调用监控与工作台是两个独立的导航入口", () => {
  expect(NAV.filter((n) => ["/workbench", "/metrics"].includes(n.path)).map((n) => n.label)).toEqual([
    "联调与延时测试",
    "调用监控",
  ]);
});

describe("当前异常订单", () => {
  it("列出账户、策略和时长；测试单指向工作台", async () => {
    vi.spyOn(metricsApi, "live").mockResolvedValue(metrics({ attention: ALARM }));
    const ui = await open();
    expect(bar(ui).classList.contains("hot")).toBe(true);
    const text = bar(ui).textContent!;
    for (const part of ["下单结果不明", "主账户，grid，最久 1 分 35 秒", "1 笔先是超时未确认", "1:47", "acc_b，测试单", "10 秒告警线", "另有 1 笔在等"]) {
      expect(text).toContain(part);
    }
    expect([...bar(ui).querySelectorAll("a.btn")].map((a) => a.getAttribute("href"))).toEqual([
      "/strategies/grid?tab=orders",
      "/workbench",
    ]);
  });

  it("读取失败、后端无法检查、长时间没有响应，都显示无法确认而不是正常", async () => {
    const live = vi.spyOn(metricsApi, "live").mockResolvedValue(metrics());
    const ui = await open();
    expect(bar(ui).querySelectorAll(".dot-ok")).toHaveLength(2);

    const unavailable = { ...CALM, available: false, unknown: { ...CALM.unknown, count: null } };
    const cases: [string, () => Promise<MetricsResp>][] = [
      ["请求失败", () => Promise.reject(new TypeError("network"))],
      ["扫描失败", () => Promise.resolve(metrics({ attention: unavailable }))],
    ];
    for (const [name, impl] of cases) {
      live.mockImplementation(impl);
      await advance(5_000);
      expect(bar(ui).textContent, name).toContain("无法确认");
      expect(bar(ui).textContent, name).toContain("当时没有异常");
      expect(bar(ui).querySelector(".dot-ok"), name).toBeNull();
      live.mockResolvedValue(metrics());
      await advance(5_000);
      expect(bar(ui).textContent, name).toContain("没有结果不明的订单");
    }

    live.mockReturnValue(new Promise(() => undefined));
    await advance(16_000);
    expect(bar(ui).textContent).toContain("无法确认");
  });

  it("停在历史页签时仍持续更新，只取异常订单", async () => {
    vi.spyOn(metricsApi, "history").mockReturnValue(new Promise(() => undefined));
    const live = vi.spyOn(metricsApi, "live").mockResolvedValue(metrics());
    const attention = vi.spyOn(metricsApi, "attention").mockResolvedValue(metrics({ attention: ALARM }));
    const ui = await open("/metrics?view=history&range=30d");
    expect(bar(ui).textContent).toContain("没有结果不明的订单");
    await advance(5_000);
    expect(bar(ui).textContent).toContain("主账户");
    expect([live.mock.calls.length, attention.mock.calls.length]).toEqual([1, 1]);
  });
});

describe("实时视图", () => {
  const VIEW = metrics({
    counters: [
      { name: "agent_rpc_total", labels: { agent: "a1", method: "get_asset", origin: "strategy", outcome: "ok" }, total: 9, delta: 9 },
      { name: "agent_rpc_total", labels: { agent: "a1", method: "get_asset", origin: "web", outcome: "timeout" }, total: 2, delta: 2 },
      { name: "agent_rpc_total", labels: { agent: "a1", method: "get_asset", origin: "diag", outcome: "ok" }, total: 500, delta: 500 },
    ],
    histograms: [hist("agent_rpc_latency_us", { agent: "a1", method: "get_asset", origin: "strategy" }, { 7: 9 }, 25_000)],
  });
  const row = (ui: MountedDom): (string | null)[] =>
    [...[...ui.host.querySelectorAll("tr")].find((r) => r.textContent?.startsWith("get_asset"))!.cells]
      .slice(1, 8)
      .map((c) => c.textContent);

  it("默认不含探测，手动打开才计入；样本不足的分位数为“—”并说明样本数", async () => {
    const live = vi.spyOn(metricsApi, "live").mockResolvedValue(VIEW);
    const ui = await open();
    expect(live).toHaveBeenLastCalledWith("5m", "real");
    expect(row(ui)).toEqual(["11", "2", "0", "0", "25 ms", "—", "—"]);
    const dash = [...ui.host.querySelectorAll("td")].find((c) => c.title.includes("9 个样本"))!;
    expect(dash.textContent).toBe("—");

    live.mockResolvedValue({ ...VIEW, origin: "all" });
    await ui.click(ui.button("探测"));
    expect(live).toHaveBeenLastCalledWith("5m", "all");
    expect(row(ui)[0]).toBe("511");
    await ui.click(ui.button("恢复默认"));
    expect(row(ui)[0]).toBe("11");
  });

  it("多条耗时序列先合桶再取分位数，样本门槛与后端一致", () => {
    // 分别看 p50 是 1 ms 和 100 ms；合起来 30 个样本里有 24 个在 1 ms
    const fast = hist("x", {}, { 3: 24 }, 1_000);
    const slow = hist("x", {}, { 9: 6 }, 100_000);
    expect(mergeLatency([fast, slow])).toEqual({ n: 30, p50: 1_000, p95: 100_000, p99: null });
    expect(mergeLatency([hist("x", {}, { 3: 2 }), hist("x", {}, { 3: 2 })])).toEqual({ n: 4, p50: null, p95: null, p99: null });
  });
});

/** 按查询条件生成响应：`quality(t)` 决定每点的状态 */
function respond(q: HistoryQuery, quality: (t: number) => Quality, over: Partial<HistoryResp> = {}): HistoryResp {
  const step = { "5m": 300, "30m": 1800, "1d": 86_400 }[q.step];
  // 与后端一样，起止时刻向外对齐到步长（从北京时间零点数起）
  const lo = Math.floor((q.from + 28_800) / step) * step - 28_800;
  const t = Array.from({ length: Math.ceil((q.to - lo) / step) }, (_, i) => lo + i * step);
  const states = t.map(quality);
  const values = (v: number | null): (number | null)[] => states.map((s) => (s === "gap" || s === "other_epoch" ? null : v));
  const latency = q.name.endsWith("latency_us") || q.name === "loop_lag_us";
  return {
    available: true,
    step_ms: step * 1000,
    epoch: "e1",
    epochs: [{ epoch: "e1" }],
    t,
    covered_ms: states.map((s) => (s === "ok" ? step * 1000 : s === "partial" ? step * 500 : 0)),
    quality: states,
    restarts: [],
    gaps: [],
    gaps_truncated: false,
    series: latency
      ? [{ labels: {}, n: values(8), p50: values(50_000), p95: values(null), p99: values(null) }]
      : [{ labels: { origin: "strategy", outcome: "timeout" }, delta: values(1), max: values(0) }],
    oldest_us: at("2026-12-08T08:00") * 1e6,
    ...over,
  };
}

describe("历史视图", () => {
  const GAP = { from_us: at("2026-12-31T10:42") * 1e6, to_us: at("2026-12-31T10:53") * 1e6, reason: "downtime" as const };
  const quality = (t: number): Quality =>
    t === at("2026-12-31T10:45") ? "gap" : t === at("2026-12-31T10:40") || t === at("2026-12-31T10:50") ? "partial" : "ok";
  const over: Partial<HistoryResp> = {
    gaps: [GAP],
    restarts: [{ ts_us: GAP.to_us, prev_boot: 1, epoch_changed: false }],
  };

  it("十字线同步六张图，并区分未采集、数据不全、零次和样本太少", async () => {
    vi.spyOn(metricsApi, "live").mockResolvedValue(metrics());
    vi.spyOn(metricsApi, "history").mockImplementation((q) =>
      Promise.resolve({ ...respond(q, quality, over), ...(q.name === "nb_busy_total" && { series: [] }) }),
    );
    const ui = await open("/metrics?view=history");
    await advance(0);
    const read = (id: string): string => ui.find(`[data-chart="${id}"] .v`).textContent!;
    const note = (id: string): string => ui.find(`[data-chart="${id}"] .s`).textContent!;
    expect(ui.host.querySelectorAll(".mx-ch")).toHaveLength(6);
    // 9:15–11:30、13:00–14:30 共 45 点，缺 1 点；未采集的不画柱子，也不计入合计
    expect(read("orders")).toBe("44");
    expect(ui.host.querySelectorAll('[data-chart="orders"] rect.bar')).toHaveLength(44);
    expect(ui.host.querySelectorAll('[data-chart="orders"] .mx-hatch')).toHaveLength(1);
    expect(ui.host.querySelectorAll('[data-chart="orders"] .mx-restart')).toHaveLength(1);
    expect(ui.find('[data-chart="ack"] path.sub').getAttribute("d")!.match(/M/g), "缺口两侧不连线").toHaveLength(2);
    expect(ui.find(".mx-cov").textContent).toContain("95.1%");
    expect(ui.find(".mx-gaps").textContent).toContain("12-31 10:42 – 10:53 网关没有运行或正在重启，缺 11 分");

    const plots = ui.find(".mx-plots");
    const press = (key: string): Promise<void> =>
      act(async () => void plots.dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true })));
    for (let i = 0; i < 19; i++) await press("ArrowRight"); // 9:15 起第 19 点 = 10:45
    expect(["orders", "ack", "bad", "busy", "rows", "loop"].map(read)).toEqual(Array(6).fill("未采集"));
    await press("ArrowLeft");
    expect([read("orders"), read("busy"), read("ack"), read("loop")]).toEqual(["1", "0", "样本太少", "样本太少"]);
    expect(note("orders")).toBe("12-31 10:40，数据不全");
    expect(note("ack")).toContain("12-31 10:30–11:00，样本 8");
    await press("ArrowLeft");
    expect(note("orders")).toBe("12-31 10:35");
  });

  it("完整度只看交易时段：夜里停机不算，监控启用前不计，最近没写入的不算缺口", () => {
    const plan = planRange("30d", NOW)!;
    const q: HistoryQuery = { ...plan, name: "loop_lag_us" };
    const day = (d: string): number => at(d);
    const model = (gaps: HistoryResp["gaps"]) => {
      const resp = respond(q, (t) => (t < day("2026-12-08") ? "gap" : "partial"), { gaps });
      const base = {
        available: true,
        epoch: "e1",
        epochs: ["e1"],
        gaps,
        gapsTruncated: false,
        restarts: [],
        oldestUs: null,
        points: resp.t.map((t, i) => ({
          t,
          epoch: "e1",
          has: resp.quality[i] !== "gap",
          inexact: true,
          cell: { n: 1, p50: null, p95: null, p99: null },
        })),
      };
      return buildModel(plan, NOW, base, {}, {});
    };
    const us = (a: string, b: string, reason: HistoryResp["gaps"][number]["reason"]) => ({
      from_us: at(a) * 1e6,
      to_us: at(b) * 1e6,
      reason,
    });
    const before = us("2026-12-02", "2026-12-08T08:00", "before_retention");
    const clean = model([
      before,
      us("2026-12-10T20:00", "2026-12-11T08:00", "downtime"),
      us("2026-12-31T14:31", "2026-12-31T14:32", "not_yet_committed"),
    ]);
    expect(clean.coverage).toBe(1);
    expect(clean.points.map((p) => p.state).filter((s) => s === "before")).toHaveLength(4); // 12-02、03、04、07
    expect(clean.points).toHaveLength(22); // 不含周末
    expect(new Set(clean.points.slice(4).map((p) => p.state)), "个别分钟切分不准，不算全天数据不全").toEqual(new Set(["ok"]));
    expect(clean.gaps[0]!.to).toBe(at("2026-12-08T08:00"));
    expect(clean.gaps.map((g) => g.reason)).toEqual(["before_retention"]);

    const halfDay = model([before, us("2026-12-17T12:00", "2026-12-17T20:00", "downtime")]);
    const hit = halfDay.points.find((p) => p.t === day("2026-12-17"))!;
    expect([hit.state, hit.coveredS, hit.expectedS]).toEqual(["partial", 2.25 * 3600, 4.75 * 3600]);
  });

  it("超出扫描量时按整天拆开再拼；数据库恢复前的代次另查并补进空点", async () => {
    const calls: HistoryQuery[] = [];
    vi.spyOn(metricsApi, "history").mockImplementation((q) => {
      calls.push(q);
      if (q.name === "agent_rpc_total" && q.to - q.from > 20 * 86_400) {
        return Promise.reject(new ApiHttpError(413, "E_PAYLOAD_TOO_LARGE", "too much", { reason: "scan" }, ""));
      }
      const restored = at("2026-12-20");
      const old = q.epoch === "e0";
      return Promise.resolve(
        respond(q, (t) => (t < restored === old ? "ok" : "other_epoch"), {
          epoch: old ? "e0" : "e1",
          epochs: [{ epoch: "e0" }, { epoch: "e1" }],
        }),
      );
    });
    const plan = planRange("30d", NOW)!;
    const { chart } = await loadHistory(plan, NOW, ["strategy"], true, new AbortController().signal);
    expect(chart.failed).toEqual({});
    expect(chart.points.map((p) => p.values.bad?.n)).toEqual(Array(22).fill(1));
    expect([...new Set(chart.points.map((p) => p.epoch))]).toEqual(["e0", "e1"]);
    const split = calls.filter((c) => c.name === "agent_rpc_total" && c.epoch === undefined);
    expect(split.map((c) => [c.from, c.to])).toEqual([
      [plan.from, plan.to],
      [plan.from, at("2026-12-16")],
      [at("2026-12-16"), plan.to],
    ]);
  });

  it("时间段决定粒度，周末和未到开盘没有可看的时段", () => {
    const step = (range: Parameters<typeof planRange>[0], opts = {}): string | undefined => planRange(range, NOW, opts)?.step;
    expect([step("today"), step("yesterday"), step("7d"), step("30d")]).toEqual(["5m", "5m", "30m", "1d"]);
    expect(step("custom", { from: "2026-12-29T09:30", to: "2026-12-31T14:30" })).toBe("30m");
    expect(planRange("custom", NOW, { from: "2026-12-31T10:00", to: "2026-12-31T09:00" })).toBeNull();
    expect(planRange("today", at("2026-12-31T08:00"))).toBeNull();
    expect(sessionSpans(at("2026-12-26"), at("2026-12-28"))).toEqual([]);
  });
});
