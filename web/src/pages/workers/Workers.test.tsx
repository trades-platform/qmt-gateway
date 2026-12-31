// @vitest-environment happy-dom
import { act, type ReactNode } from "react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiHttpError } from "../../api/client";
import type { ParamsFieldSchema } from "../../api/strategies";
import type { AccountView } from "../../api/types";
import {
  workersApi,
  type SchedulePreview,
  type TriggerRule,
  type WorkerEntry,
  type WorkerRunView,
  type WorkersResp,
  type WorkerTaskView,
  type WorkerView,
} from "../../api/workers";
import { ShellContext, type ShellState } from "../../shell/context";
import { mountDom, type MountedDom } from "../../test/dom";

import { runReasonText, workerErrorText, workerStatus } from "./texts";
import { WorkerDetailPage } from "./WorkerDetailPage";
import { workerControls } from "./workersContext";
import { WorkersLayout } from "./WorkersLayout";
import { WorkersPage } from "./WorkersPage";

const NOW = Date.UTC(2027, 0, 4, 7, 0) * 1000; // 北京时间 2027-01-04 15:00

const RUN: WorkerRunView = {
  run_id: "run-1",
  worker_id: "w1",
  task: "sync",
  source: "TIMES",
  state: "RUNNING",
  reason: null,
  slot_us: NOW,
  last_slot_us: null,
  skip_count: 0,
  attempt: 1,
  catch_up: false,
  not_before_us: NOW,
  deadline_us: NOW + 600e6,
  queued_us: NOW,
  started_us: NOW,
  finished_us: null,
  actor: "system",
  result: null,
};

const TASK: WorkerTaskView = {
  task: "sync",
  title: "盘后同步",
  enabled: true,
  missing: false,
  version: 3,
  settings: {
    triggers: [{ kind: "times", times: ["09:00", "11:35", "15:10"], days: "all", weekdays: [], month_days: [] }],
    timeout_s: 1800,
    start_deadline_s: 600,
    max_attempts: 1,
    retry_interval_s: 60,
    params: {},
  },
  rule_texts: ["每天，09:00、11:35、15:10"],
  next_fire_us: NOW + 600e6,
  next_confirmed: true,
  waiting_calendar_until_us: null,
  active: null,
  queued: null,
  last: null,
};

function worker(over: Partial<WorkerView> = {}, task: Partial<WorkerTaskView> = {}): WorkerView {
  return {
    worker_id: "w1",
    display_name: "日报",
    archived: false,
    desired: "running",
    state: "RUNNING",
    reason: "user",
    detail: null,
    proc_id: "p1",
    pid: 42,
    rss_bytes: 50.25 * 1024 * 1024,
    started_us: NOW - 60e6,
    ready_us: NOW - 59e6,
    restart_in_s: null,
    crashes: 0,
    bad_messages: 0,
    max_parallel: 1,
    entry: "workers.demo:Demo",
    params: {},
    env_passthrough: [],
    gateway_access: null,
    current_rev: 1,
    effective_rev: 1,
    unapplied_changes: false,
    sched_paused: false,
    tasks: [{ ...TASK, ...task }],
    ...over,
  };
}

function resp(w: WorkerView | null, over: Partial<WorkersResp> = {}): WorkersResp {
  return {
    available: true,
    unavailable_reason: null,
    restore_pending: false,
    now_us: NOW,
    timezone: "Asia/Shanghai",
    calendar: { day: "20270104", trading_day: true, closed_days_missing: false },
    items: w ? [w] : [],
    ...over,
  };
}

const conflict = (reason: string): ApiHttpError => new ApiHttpError(409, "E_CONFLICT", "changed", { reason }, "");
const flush = (ms = 0): Promise<unknown> => act(() => vi.advanceTimersByTimeAsync(ms));
const text = (dom: MountedDom): string => dom.host.textContent ?? "";
const input = (dom: MountedDom, label: string): HTMLInputElement => dom.find(`[aria-label="${label}"]`);

async function open(path: string, accounts: AccountView[] = []): Promise<MountedDom> {
  const shell = { hasToken: true, health: null, accounts } as unknown as ShellState;
  const node: ReactNode = (
    <ShellContext.Provider value={shell}>
      <MemoryRouter initialEntries={[path]}>
        <Routes>
          <Route path="/workers" element={<WorkersLayout />}>
            <Route index element={<WorkersPage />} />
            <Route path=":workerId" element={<WorkerDetailPage />} />
          </Route>
        </Routes>
      </MemoryRouter>
    </ShellContext.Provider>
  );
  const dom = await mountDom(node);
  await flush();
  return dom;
}

beforeEach(() => {
  vi.useFakeTimers();
  vi.spyOn(workersApi, "entries").mockResolvedValue({ entries: {}, errors: {}, env_allowlist: [] });
});
afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
  document.body.replaceChildren();
});

describe("后台服务的刷新与列表", () => {
  it("较早请求的响应不覆盖较新的结果；刷新失败时保留内容，恢复后提示消失", async () => {
    const answers: { resolve: (r: WorkersResp) => void; reject: (e: unknown) => void }[] = [];
    vi.spyOn(workersApi, "list").mockImplementation(
      () => new Promise((resolve, reject) => answers.push({ resolve, reject })),
    );
    const dom = await open("/workers");
    await flush(4000);
    expect(answers).toHaveLength(2);
    answers[1]!.resolve(resp(worker({ display_name: "较新" })));
    await flush();
    answers[0]!.resolve(resp(worker({ display_name: "较旧" })));
    await flush();
    expect(text(dom)).toContain("较新");
    expect(text(dom)).not.toContain("较旧");

    await flush(4000);
    answers[2]!.reject(new Error("网络断开"));
    await flush();
    expect(text(dom)).toContain("刷新失败");
    expect(text(dom)).toContain("较新");
    await flush(4000);
    answers[3]!.resolve(resp(worker({ display_name: "恢复了" })));
    await flush();
    expect(text(dom)).toContain("恢复了");
    expect(text(dom)).not.toContain("刷新失败");
    await dom.unmount();
  });

  it("没有服务时显示新建入口；等待交易日历与未配置休市日有明确说明", async () => {
    const list = vi.spyOn(workersApi, "list").mockResolvedValue(resp(null));
    let dom = await open("/workers");
    expect(text(dom)).toContain("还没有后台服务");
    expect(dom.button("新建服务").disabled).toBe(false);
    await dom.unmount();

    list.mockResolvedValue(
      resp(worker({}, { next_fire_us: NOW - 60e6, next_confirmed: false, waiting_calendar_until_us: NOW + 540e6 }), {
        calendar: { day: "20270104", trading_day: null, closed_days_missing: true },
      }),
    );
    dom = await open("/workers");
    expect(text(dom)).toContain("正在等待交易日历确认 14:59:00，最晚到 15:09:00");
    expect(text(dom)).toContain("2027 年没有配置休市日");
    await dom.unmount();
  });

  it("列表与详情显示声明的访问范围与内存；没有进程时不显示内存", async () => {
    const access = { accounts: ["credit_a", "credit_b"], allow_download: true };
    const list = vi.spyOn(workersApi, "list");
    for (const path of ["/workers", "/workers/w1"]) {
      list.mockResolvedValue(resp(worker({ gateway_access: access })));
      let dom = await open(path);
      expect(text(dom)).toContain("只读访问 credit_a、credit_b，可下载历史数据");
      expect(text(dom)).toContain("内存 50.3 MB");
      await dom.unmount();
      list.mockResolvedValue(resp(worker({ state: "STOPPED", proc_id: null, pid: null, started_us: null, rss_bytes: null })));
      dom = await open(path);
      expect(text(dom)).toContain("不访问网关数据");
      expect(text(dom)).not.toContain("MB");
      await dom.unmount();
    }
  });

  it("没有进程时只提供启动，不提供重启与强制终止；未收录的原因显示原始代码", () => {
    for (const state of ["BACKOFF", "FAILED"] as const) {
      const w = worker({ state, proc_id: null, reason: "brand_new", restart_in_s: state === "BACKOFF" ? 9.2 : null });
      expect(workerControls(w)).toEqual({ start: true, stop: true, restart: false, kill: false, archive: false });
      expect(workerStatus(w).detail).toBe(state === "BACKOFF" ? "10 秒后重启：brand_new" : "brand_new");
    }
    expect(workerControls(worker({ state: "STOPPING" })).kill).toBe(true);
    expect(workerControls(worker()).kill).toBe(false);
    expect(runReasonText("brand_new")).toBe("brand_new");
    expect(
      workerErrorText(
        new ApiHttpError(
          422, "E_INVALID_PARAM", "triggers[1].windows[0]: must start before it ends, on the same day",
          { field: "triggers[1].windows[0]" }, "",
        ),
      ),
    ).toBe("第 2 条规则，时段 1：开始须早于结束，且不能跨过零点");
  });
});

describe("停止与取消", () => {
  it("停止前列出将被中断的运行，确认后才带着所见的进程标识提交", async () => {
    vi.spyOn(workersApi, "list").mockResolvedValue(resp(worker({}, { active: RUN })));
    const stop = vi.spyOn(workersApi, "processAction").mockResolvedValue(worker({ state: "STOPPING" }));
    const dom = await open("/workers/w1");
    await dom.click(dom.button("停止服务"));
    const dialog = dom.find<HTMLElement>('[role="dialog"]');
    expect(dialog.querySelector('[role="alert"]')?.textContent).toContain("「盘后同步」");
    expect(stop).not.toHaveBeenCalled();
    await dom.submit(dialog.querySelector("form")!);
    expect(stop).toHaveBeenCalledTimes(1);
    expect(stop).toHaveBeenCalledWith("w1", "stop", "p1");
    await dom.unmount();
  });

  it("取消没有响应时说明原因，并提供重启服务", async () => {
    const list = vi
      .spyOn(workersApi, "list")
      .mockResolvedValue(resp(worker({}, { active: { ...RUN, state: "CANCELLING", reason: "user_cancel" } })));
    const dom = await open("/workers/w1");
    expect(text(dom)).toContain("正在取消");
    expect(text(dom)).not.toContain("没有响应取消");
    list.mockResolvedValue(resp(worker({}, { active: { ...RUN, state: "CANCELLING", cancel_unanswered: true } })));
    await flush(2000);
    expect(text(dom)).toContain("任务没有响应取消");
    await dom.click(dom.button("重启服务"));
    expect(dom.find('[role="dialog"]').textContent).toContain("将被中断");
    await dom.unmount();
  });
});

it("日志中的 HTML 按文本显示，日志已清理时给出说明", async () => {
  vi.spyOn(workersApi, "list").mockResolvedValue(resp(worker({ archived: true, state: "STOPPED" })));
  const logs = vi.spyOn(workersApi, "logs").mockResolvedValue({
    items: [{ ts_us: NOW, level: "INFO", msg: "<script>alert(1)</script>", rows: 3 }],
    next_cursor: "1:9",
    prev_cursor: "1:0",
    has_more: false,
    truncated: false,
    available_days: [],
    pruned: true,
  });
  const dom = await open("/workers/w1?tab=logs&run=run-1");
  const lines = dom.find('[data-testid="worker-log-lines"]');
  expect(lines.textContent).toBe("2027-01-04 15:00:00 [INFO] <script>alert(1)</script> rows=3");
  expect(dom.host.querySelector("script")).toBeNull();
  expect(logs.mock.calls[0]![1]).toMatchObject({ run_id: "run-1" });
  expect(text(dom)).toContain("日志已被清理");
  await dom.unmount();
});

describe("网关访问范围", () => {
  const account = (account_id: string, account_type: AccountView["account_type"]): AccountView => ({
    account_id, account_type, agent_id: "a1", provider: "htsc", broker_account_mask: "888***01", readiness: "READY",
  });
  const ACCOUNTS = [account("stock_a", "STOCK"), account("credit_a", "CREDIT"), account("credit_b", "CREDIT")];
  const DOWNLOAD = '[aria-label="允许下载历史数据"]';

  function entry(accounts: ParamsFieldSchema = {}, download: ParamsFieldSchema = {}): WorkerEntry {
    const access: ParamsFieldSchema = {
      type: "object",
      required: ["accounts"],
      properties: {
        accounts: {
          title: "账户", type: "array", items: { type: "string" }, minItems: 1, "x-qgw-widget": "account-list", ...accounts,
        },
        allow_download: { title: "允许下载历史数据", type: "boolean", default: false, ...download },
      },
    };
    return {
      title: "巡检", doc: "", max_parallel: 1, tasks: [],
      params_schema: {
        $ref: "#/$defs/P",
        $defs: {
          P: { type: "object", required: ["gateway_access"], properties: { gateway_access: { $ref: "#/$defs/A" } } },
          A: access,
        },
      },
    };
  }
  const CREDIT_ONLY = entry({ "x-qgw-account-type": "CREDIT" }, { const: false });

  const mockEntry = (spec: WorkerEntry): unknown =>
    vi.mocked(workersApi.entries).mockResolvedValue({ entries: { "workers.demo:Demo": spec }, errors: {}, env_allowlist: [] });
  const options = (dom: MountedDom): string[] =>
    [...dom.find<HTMLSelectElement>('[aria-label="添加 账户"]').options].map((o) => o.value).filter(Boolean);

  async function openCreate(accounts: AccountView[]): Promise<MountedDom> {
    vi.spyOn(workersApi, "list").mockResolvedValue(resp(null));
    const dom = await open("/workers", accounts);
    await dom.click(dom.button("新建服务"));
    await flush();
    await dom.change(input(dom, "服务入口"), "workers.demo:Demo");
    await dom.change(input(dom, "服务标识"), "rates");
    return dom;
  }

  it("只限信用账户的服务：新建时从信用账户中选择，不显示下载开关并提交 false", async () => {
    mockEntry(CREDIT_ONLY);
    const create = vi.spyOn(workersApi, "create").mockResolvedValue(worker());
    const dom = await openCreate(ACCOUNTS);
    expect(dom.host.querySelector(DOWNLOAD)).toBeNull();
    expect(options(dom)).toEqual(["credit_a", "credit_b"]);
    expect(dom.find('[aria-label="添加 账户"]').textContent).toContain("credit_a · 888***01 · 信用账户（CREDIT）");

    await dom.submit(dom.find('[role="dialog"] form'));
    expect(create).not.toHaveBeenCalled();
    await dom.change(input(dom, "添加 账户"), "credit_a");
    await dom.change(input(dom, "添加 账户"), "credit_b");
    expect(options(dom)).toEqual([]);
    await dom.click(input(dom, "移除 credit_a"));
    await dom.submit(dom.find('[role="dialog"] form'));
    expect(create.mock.lastCall![0].params).toEqual({ gateway_access: { accounts: ["credit_b"], allow_download: false } });
    await dom.unmount();
  });

  it("没有信用账户时给出提示；没有这些限制的服务仍可选择普通账户并允许下载", async () => {
    mockEntry(CREDIT_ONLY);
    let dom = await openCreate([ACCOUNTS[0]!]);
    expect(text(dom)).toContain("网关中没有可用的信用账户");
    await dom.unmount();

    mockEntry(entry());
    const create = vi.spyOn(workersApi, "create").mockResolvedValue(worker());
    dom = await openCreate(ACCOUNTS);
    await dom.change(input(dom, "添加 账户"), "stock_a");
    await dom.click(dom.find(DOWNLOAD));
    await dom.submit(dom.find('[role="dialog"] form'));
    expect(create.mock.lastCall![0].params).toEqual({ gateway_access: { accounts: ["stock_a"], allow_download: true } });
    await dom.unmount();
  });

  it("编辑时保留不在列表中的账户，可以移除；以前保存的 true 改为 false，JSON 中也不能改回", async () => {
    mockEntry(CREDIT_ONLY);
    const saved = worker({ params: { gateway_access: { accounts: ["gone", "credit_a"], allow_download: true } } });
    vi.spyOn(workersApi, "list").mockResolvedValue(resp(saved));
    const save = vi.spyOn(workersApi, "saveParams").mockResolvedValue(saved);
    const dom = await open("/workers/w1?tab=params", ACCOUNTS);
    const submitted = async (): Promise<unknown> => {
      await dom.submit(dom.button("保存为新版本").closest("form")!);
      return save.mock.lastCall![1].params;
    };
    expect(dom.host.querySelector(DOWNLOAD)).toBeNull();
    expect(text(dom)).toContain("不在网关账户列表中");
    expect(options(dom)).toEqual(["credit_b"]);
    expect(await submitted()).toEqual({ gateway_access: { accounts: ["gone", "credit_a"], allow_download: false } });

    await dom.click(input(dom, "移除 gone"));
    expect(await submitted()).toEqual({ gateway_access: { accounts: ["credit_a"], allow_download: false } });

    await dom.click(dom.button("JSON 源码"));
    const area = dom.find<HTMLTextAreaElement>("textarea");
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(
        area, '{"gateway_access": {"accounts": ["credit_b"], "allow_download": true}}',
      );
      area.dispatchEvent(new Event("input", { bubbles: true }));
    });
    expect(await submitted()).toEqual({ gateway_access: { accounts: ["credit_b"], allow_download: false } });
    await dom.unmount();
  });
});

describe("编辑触发规则", () => {
  const PREVIEW: SchedulePreview = {
    summaries: ["网关给出的摘要"],
    day: "20270105",
    day_count: 777,
    upcoming: [{ slot_us: NOW, source: "TIMES", confirmed: false }],
    warnings: [],
  };

  const timeOf = (dom: MountedDom, label: string): string =>
    `${input(dom, `${label} 时`).value}:${input(dom, `${label} 分`).value}`;
  const withTimes = (times: string[]): Partial<WorkerTaskView> => ({
    settings: { ...TASK.settings, triggers: [{ ...TASK.settings.triggers[0]!, times } as TriggerRule] },
  });

  async function openEditor(task: Partial<WorkerTaskView> = {}): Promise<MountedDom> {
    vi.spyOn(workersApi, "list").mockResolvedValue(resp(worker({}, task)));
    const dom = await open("/workers/w1");
    await dom.click(dom.button("编辑"));
    return dom;
  }

  it("切换方式后切回保留内容，只提交选中的方式；预览次数来自接口", async () => {
    const preview = vi.spyOn(workersApi, "preview").mockResolvedValue(PREVIEW);
    const save = vi.spyOn(workersApi, "saveTask").mockResolvedValue(TASK);
    const dom = await openEditor();
    await flush(500);
    const panel = dom.find('[aria-label="触发预览"]');
    expect(panel.textContent).toContain("网关给出的摘要");
    expect(panel.textContent).toContain("777");
    expect(panel.textContent).toContain("待确认");

    await dom.click(dom.button("周期"));
    await dom.change(input(dom, "规则 1 间隔"), "10");
    await dom.click(dom.button("+ 时段"));
    expect([timeOf(dom, "规则 1 时段 1 开始"), timeOf(dom, "规则 1 时段 1 结束")]).toEqual(["09:30", "15:00"]);
    await dom.change(input(dom, "规则 1 时段 1 开始 分"), "35");
    await dom.change(input(dom, "规则 1 时段 1 结束 时"), "11");
    await flush(500);
    const every = {
      kind: "every", every_s: 600, windows: [["09:35", "11:00"]], days: "all", weekdays: [], month_days: [],
    };
    expect(preview.mock.lastCall![0].triggers).toEqual([every]);

    await dom.click(dom.button("日终对账后"));
    await flush(500);
    expect(preview.mock.lastCall![0].triggers).toEqual([{ kind: "eod" }]);

    await dom.click(dom.button("定点"));
    expect([1, 2, 3].map((i) => timeOf(dom, `规则 1 时刻 ${i}`))).toEqual(["09:00", "11:35", "15:10"]);
    await dom.click(dom.button("周期"));
    expect(timeOf(dom, "规则 1 时段 1 开始")).toBe("09:35");
    await dom.submit(dom.find('[role="dialog"] form'));
    expect(save).toHaveBeenCalledTimes(1);
    expect(save).toHaveBeenCalledWith("w1", "sync", {
      base_version: 3,
      enabled: true,
      settings: { ...TASK.settings, triggers: [every] },
    });
    await dom.unmount();
  });

  it("定点快捷按钮按先后插入，不重复添加；新时刻接在最晚时刻之后；无效的旧值可以重新选择", async () => {
    const preview = vi.spyOn(workersApi, "preview").mockResolvedValue(PREVIEW);
    const dom = await openEditor(withTimes(["9:30", "25:10"]));
    const submitted = async (): Promise<unknown> => {
      await flush(500);
      return preview.mock.lastCall![0].triggers[0];
    };
    expect(text(dom)).toContain("「25:10」无效");
    expect(timeOf(dom, "规则 1 时刻 2")).toBe(":10");
    await dom.change(input(dom, "规则 1 时刻 2 时"), "15");
    await dom.click(dom.button("开盘 09:30"));
    await dom.click(dom.button("午休 11:35"));
    await dom.click(dom.button("午休 11:35"));
    await dom.click(dom.button("+ 时刻"));
    expect(await submitted()).toMatchObject({ times: ["09:30", "11:35", "15:10", "15:30"] });
    await dom.unmount();
  });

  it("周期快捷按钮替换时段并刷新预览；新时段不与已有时段相接；全天清空时段", async () => {
    const preview = vi.spyOn(workersApi, "preview").mockResolvedValue(PREVIEW);
    const dom = await openEditor();
    const windows = async (): Promise<unknown> => {
      await flush(500);
      const rule = preview.mock.lastCall![0].triggers[0]!;
      return rule.kind === "every" ? rule.windows : null;
    };
    await dom.click(dom.button("周期"));
    await dom.click(dom.button("盘后 15:05–17:00"));
    expect(await windows()).toEqual([["15:05", "17:00"]]);
    await dom.click(dom.button("A 股交易时段"));
    expect(await windows()).toEqual([["09:30", "11:30"], ["13:00", "15:00"]]);
    await dom.click(dom.button("+ 时段"));
    expect(await windows()).toEqual([["09:30", "11:30"], ["13:00", "15:00"], ["15:05", "17:05"]]);
    await dom.click(dom.button("全天"));
    expect(await windows()).toEqual([]);
    await dom.unmount();
  });

  it("保存返回 409 时保留输入，重新加载后以最新版本为准", async () => {
    vi.spyOn(workersApi, "preview").mockResolvedValue(PREVIEW);
    const save = vi.spyOn(workersApi, "saveTask").mockRejectedValue(conflict("stale_rev"));
    const dom = await openEditor();
    await dom.change(input(dom, "规则 1 时刻 3 分"), "20");
    const latest = { ...TASK.settings, triggers: [{ ...TASK.settings.triggers[0]!, times: ["08:00"] }] };
    vi.mocked(workersApi.list).mockResolvedValue(
      resp(worker({}, { version: 4, settings: latest as WorkerTaskView["settings"] })),
    );
    await dom.submit(dom.find('[role="dialog"] form'));
    await flush();
    expect(text(dom)).toContain("内容已被他人修改");
    expect(timeOf(dom, "规则 1 时刻 3")).toBe("15:20");

    await dom.click(dom.button("重新加载"));
    expect(timeOf(dom, "规则 1 时刻 1")).toBe("08:00");
    save.mockResolvedValue(TASK);
    await dom.submit(dom.find('[role="dialog"] form'));
    expect(save.mock.lastCall![2].base_version).toBe(4);
    await dom.unmount();
  });
});
