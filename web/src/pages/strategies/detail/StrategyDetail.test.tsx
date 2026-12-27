// @vitest-environment happy-dom
import { act } from "react";
import { createMemoryRouter, RouterProvider } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import * as strategies from "../../../api/strategies";
import type { StrategiesPnlResp, StrategyPnlView, StrategySummaryView } from "../../../api/strategies";
import { NAV } from "../../../nav";
import { ShellContext, type ShellState } from "../../../shell/context";
import { mountDom, type MountedDom } from "../../../test/dom";

import { STRATEGY_TABS } from "./tabs";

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
    entry: "strategies.sma:Sma",
    ...over,
  };
}

function pnlResp(over: Partial<StrategyPnlView>): StrategiesPnlResp {
  const item: StrategyPnlView = {
    sid: "s1",
    status: "ok",
    today_e4: 10_000,
    month_e4: -20_000,
    year_e4: 30_000,
    total_e4: 40_000,
    reasons: [],
    missing_symbols: [],
    ex_rights_symbols: [],
    estimated: [],
    since_limited: [],
    as_of_day: "20261225",
    since_day: "20251103",
    equity_e4: 0,
    basis: "cash",
    accounts: [{ account_id: "acc_a" }],
    ...over,
  };
  const { today_e4, month_e4, year_e4, total_e4 } = item;
  return {
    ts_us: 0,
    items: [item],
    totals: {
      today_e4,
      month_e4,
      year_e4,
      total_e4,
      today_excluded_sids: [],
      month_excluded_sids: [],
      year_excluded_sids: [],
      total_excluded_sids: [],
    },
  };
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
const activeTab = (): string | null | undefined => dom!.host.querySelector('[role="tab"][aria-selected="true"]')?.textContent;
const liveStreams = (): string[] => streams.filter((s) => !s.signal.aborted).map((s) => s.url);

beforeEach(() => {
  streams = [];
  vi.spyOn(strategiesApi, "pnl").mockRejectedValue(new Error("no pnl"));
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
    const router = await open("/strategies", [strategy("s.one", { display_name: "均线" }), strategy("s2")]);
    expect(strategiesApi.logs).not.toHaveBeenCalled();
    expect(streams).toEqual([]);

    await dom!.click(dom!.find('a[href="/strategies/s.one"]'));
    expect(dom!.find("h2").textContent).toBe("均线");
    expect(tabNames()).toEqual(["概览", "日志", "配置与版本 待重启生效", "限额与凭证"]);
    expect(activeTab()).toBe("概览");
    await dom!.click(dom!.button("限额与凭证"));
    expect(router.state.location.search).toBe("?tab=limits");
    await act(async () => router.navigate(-1));
    await settle();
    expect(router.state.location.pathname).toBe("/strategies");
    expect(dom!.host.textContent).toContain("策略列表 (2)");

    await dom!.click(dom!.find("tbody tr:nth-child(2) td:nth-child(5)"));
    expect(router.state.location.pathname).toBe("/strategies/s2");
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

  it("概览顶部显示四项收益、数据日期与口径；不统计的策略只说明原因", async () => {
    const pnl = vi.spyOn(strategiesApi, "pnl").mockResolvedValue(pnlResp({ basis: "credit_limit" }));
    await open("/strategies/s1", [strategy("s1")]);
    const tiles = [...dom!.host.querySelectorAll(".b10-alloc-tile")].map((t) => t.textContent);
    expect(tiles).toEqual(["今日收益+1.00", "本月收益-2.00", "今年收益+3.00", "累计收益+4.00自 2025-11-03 起"]);
    expect(dom!.host.textContent).toContain("截至 12-25");
    expect(dom!.host.textContent).toContain("未扣融资利息");
    await dom!.unmount();

    pnl.mockResolvedValue(pnlResp({ status: "not_tracked", reasons: ["paper"], basis: null, as_of_day: null }));
    await open("/strategies/s1", [strategy("s1", { mode: "paper" })]);
    expect(dom!.host.textContent).toContain("模拟盘暂不统计收益");
    expect(dom!.host.querySelector(".b10-alloc-tile")).toBeNull();
  });

  it("收益单独每 10 秒轮询：晚到的旧响应不覆盖新值，失败保留旧值且不影响列表，未登录不请求", async () => {
    const pending: { resolve: (r: StrategiesPnlResp) => void; reject: (e: Error) => void }[] = [];
    const pnl = vi
      .spyOn(strategiesApi, "pnl")
      .mockImplementation(() => new Promise((resolve, reject) => pending.push({ resolve, reject })));
    const later: (() => void)[] = [];
    const setIntervalSpy = vi.spyOn(window, "setInterval").mockImplementation(((fn: () => void, ms: number) => {
      if (ms === 10_000) later.push(fn);
      return 0;
    }) as unknown as typeof window.setInterval);

    await open("/strategies", [strategy("s1")]);
    expect(pnl).toHaveBeenCalledTimes(1);
    expect(setIntervalSpy.mock.calls.map((c) => c[1])).toEqual(expect.arrayContaining([4000, 10_000]));
    // 收益还没返回时，策略列表已经可用
    expect(dom!.host.textContent).toContain("策略列表 (1)");
    later[0]!();
    await act(async () => pending[1]!.resolve(pnlResp({ today_e4: 20_000 })));
    await act(async () => pending[0]!.resolve(pnlResp({ today_e4: 10_000 })));
    const today = (): string | null | undefined => dom!.host.querySelector("tbody td.b10-num")?.textContent;
    expect(today()).toBe("+2.00");
    later[0]!();
    await act(async () => pending[2]!.reject(new Error("down")));
    expect(today()).toBe("+2.00");
    expect(dom!.host.textContent).toContain("收益数据可能过期");
    expect(dom!.host.querySelector(".banner-danger")).toBeNull();
    await dom!.unmount();

    pnl.mockClear();
    await open("/strategies", [], { ...SHELL, hasToken: false });
    expect(pnl).not.toHaveBeenCalled();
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
