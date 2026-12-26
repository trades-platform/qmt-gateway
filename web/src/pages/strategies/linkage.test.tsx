// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";

import { allocationsApi, type AccountAllocationsResp } from "../../api/allocations";
import {
  strategiesApi,
  type ParamsFieldSchema,
  type StrategyConfigDetailResp,
  type StrategyEntrySchema,
} from "../../api/strategies";
import { mountDom, type MountedDom } from "../../test/dom";

import { linkedAccountKey, resolveParamsSchema, syncLinkedAccount } from "./helpers";
import { holdingsToBringIn, suggestIdentity, unassignedHoldings } from "./linkage";
import { entriesStateFromResp } from "./strategyEntries";
import { StrategyConfigDialog } from "./StrategyDialogs";

const NOOP = (): void => undefined;
const SYMBOL: ParamsFieldSchema = { type: "string", title: "代码", "x-qgw-widget": "symbol" };
const SYMBOLS: ParamsFieldSchema = {
  type: "array",
  title: "代码列表",
  items: { type: "string", "x-qgw-widget": "symbol" },
  "x-qgw-widget": "symbol-list",
};

function entryOf(
  entry: string,
  properties: Record<string, ParamsFieldSchema>,
  extra: Partial<StrategyEntrySchema> = {},
): StrategyEntrySchema {
  return { entry, params_schema: { type: "object", properties }, ...extra };
}

const GRID = entryOf("strategies.grid:Grid", { symbol: SYMBOL }, { two_sided_orders: true });
const ROTATION = entryOf("strategies.rotation:Rotation", { symbols: SYMBOLS });

function sharedAccount(selfTrade: string, positions: [string, number, number][]): AccountAllocationsResp {
  return {
    account_id: "acc_s",
    account_type: "STOCK",
    enabled: true,
    state: "ACTIVE",
    config_rev: 3,
    config: { schema: 1, self_trade: selfTrade, drift_confirm_runs: 5, workbench: "forbid" },
    owners: [],
    unassigned: {
      owner: "UNASSIGNED",
      cash_e4: 0,
      positions: positions.map(([symbol, total_qty, sellable_qty]) => ({
        symbol,
        total_qty,
        sellable_qty,
        locked_qty: total_qty - sellable_qty,
        last_px_e4: null,
        pnl_stale: true,
      })),
    },
    deficits: [],
  };
}

function mountCreate(entry: StrategyEntrySchema, account: AccountAllocationsResp): Promise<MountedDom> {
  return mountDom(
    <StrategyConfigDialog
      mode="create"
      existing={null}
      existingSids={["grid_600519_SH"]}
      entriesState={entriesStateFromResp({ strategies: { [entry.entry]: entry } })}
      onReloadEntries={NOOP}
      availableAccounts={["acc_s"]}
      initialSharedAllocs={{ acc_s: account }}
      onClose={NOOP}
      onDone={NOOP}
    />,
  );
}

const SID = "input[required]";
const NAME = 'input[placeholder="如 沪深300双均线"]';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("策略 ID 与名称建议", () => {
  it("单代码含代码，列表用序号；避开已有 ID 与保留前缀", () => {
    const suggest = (e: StrategyEntrySchema, params: Record<string, unknown>, taken: string[] = []): string =>
      suggestIdentity(e.entry, resolveParamsSchema(e.params_schema), params, taken).sid;
    expect(suggest(GRID, { symbol: "600519.SH" })).toBe("grid_600519_SH");
    expect(suggest(GRID, { symbol: "600519.SH" }, ["GRID_600519_sh", "grid_600519_SH_2"])).toBe("grid_600519_SH_3");
    expect(suggest(GRID, { symbol: "600519" })).toBe("");
    expect(suggest(ROTATION, { symbols: ["600519.SH"] }, ["rotation_01"])).toBe("rotation_02");
    expect(suggest(entryOf("strategies.wb_x:X", {}), {})).toBe("s_wb_x_01");
  });

  it("建议随代码更新，用户改过的值不再覆盖", async () => {
    const dom = await mountCreate(GRID, sharedAccount("reject_crossable", []));
    const sid = dom.find<HTMLInputElement>(SID);
    const name = dom.find<HTMLInputElement>(NAME);
    const code = dom.find<HTMLInputElement>('input[aria-label="代码"]');
    await dom.change(code, "000001.SZ");
    expect([sid.value, name.value]).toEqual(["grid_000001_SZ", "grid 000001.SZ"]);

    await dom.change(sid, "my_grid");
    await dom.change(name, "");
    await dom.change(code, "600519.SH");
    expect([sid.value, name.value]).toEqual(["my_grid", ""]);
    await dom.unmount();
  });
});

describe("未分配持仓带入", () => {
  it("不覆盖已有行，不产生 0 股行，不带入策略以外的代码", () => {
    const account = sharedAccount("reject_any", [
      ["600519.SH", 1000, 800],
      ["000001.SZ", 500, 500],
      ["510300.SH", 0, 0],
      ["159915.SZ", 300, 300],
    ]);
    const held = unassignedHoldings(["acc_s"], { acc_s: account });
    expect(held.map((h) => h.symbol)).toEqual(["000001.SZ", "159915.SZ", "600519.SH"]);
    const rows = [{ symbol: "000001.SZ", qty: "100", sellableQty: "100" }];
    expect(holdingsToBringIn("acc_s", ["600519.SH", "000001.SZ", "510300.SH"], held, rows)).toEqual([
      { symbol: "600519.SH", qty: "1000", sellableQty: "800" },
    ]);
  });

  it("勾选持仓加入代码列表，再一键带入为初始持仓并随创建提交", async () => {
    const create = vi.spyOn(strategiesApi, "create").mockRejectedValue(new Error("stop here"));
    const dom = await mountCreate(
      ROTATION,
      sharedAccount("reject_any", [
        ["600519.SH", 1000, 800],
        ["000001.SZ", 500, 500],
      ]),
    );
    expect(dom.host.textContent).not.toContain("一键带入策略标的");
    await dom.click(dom.button("全选"));
    await dom.click(dom.button("一键带入策略标的（2 个）"));
    expect(dom.host.textContent).not.toContain("一键带入策略标的");

    // 之后移除代码不会删掉划拨行，只提示
    await dom.click(dom.find('button[aria-label="移除 000001.SZ"]'));
    expect(dom.host.textContent).toContain("000001.SZ 不在策略代码中");
    await dom.click(dom.button("全选"));
    expect(dom.host.textContent).not.toContain("不在策略代码中");

    await dom.submit(dom.find("form"));
    const body = create.mock.lastCall![0];
    expect(body.sid).toBe("rotation_01");
    expect(body.config.params).toEqual({ symbols: ["600519.SH", "000001.SZ"] });
    expect(body.initial_allocations).toEqual([
      {
        account_id: "acc_s",
        cash_e4: 0,
        holdings: [
          { symbol: "000001.SZ", qty: 500, sellable_qty: 500 },
          { symbol: "600519.SH", qty: 1000, sellable_qty: 800 },
        ],
      },
    ]);
    await dom.unmount();
  });
});

describe("双向挂单与账户自成交设置", () => {
  const WARNING = "禁止任何反向委托。";

  it("冲突时提示并可就地修改普通股账户设置，保留其他配置且不含两融字段", async () => {
    const update = vi.spyOn(allocationsApi, "updateConfig").mockResolvedValue({});
    vi.spyOn(allocationsApi, "get").mockResolvedValue(sharedAccount("reject_crossable", []));
    const dom = await mountCreate(GRID, sharedAccount("reject_any", []));
    expect(dom.host.textContent).toContain(WARNING);
    expect(update).not.toHaveBeenCalled();

    await dom.click(dom.button("修改该账户的自成交设置"));
    const settings = dom.find('[role="dialog"][aria-label*="分账设置"]');
    expect(settings.textContent).not.toContain("担保比例");
    await dom.change(settings.querySelector("select")!, "reject_crossable");
    await dom.change(settings.querySelector<HTMLInputElement>('input[placeholder="acc_s"]')!, "acc_s");
    await dom.submit(settings.querySelector("form")!);

    expect(update.mock.lastCall![1]).toMatchObject({
      expected_alloc_config_rev: 3,
      config: { schema: 1, self_trade: "reject_crossable", drift_confirm_runs: 5, workbench: "forbid" },
    });
    expect(update.mock.lastCall![1].config).not.toHaveProperty("credit");
    expect(dom.host.textContent).not.toContain(WARNING);
    await dom.unmount();
  });

  it("策略不双向挂单，或账户已放宽时不提示", async () => {
    for (const [entry, mode] of [
      [ROTATION, "reject_any"],
      [GRID, "reject_crossable"],
    ] as const) {
      const dom = await mountCreate(entry, sharedAccount(mode, []));
      expect(dom.host.textContent, entry.entry).not.toContain(WARNING);
      await dom.unmount();
    }
  });
});

it("实盘使用未启用分账的账户时提示并可就地启用，启用后出现初始划拨", async () => {
  const plain: AccountAllocationsResp = { ...sharedAccount("reject_any", []), enabled: false, state: "DISABLED" };
  const enable = vi.spyOn(allocationsApi, "enable").mockResolvedValue({});
  vi.spyOn(allocationsApi, "get").mockResolvedValue(sharedAccount("reject_any", []));
  const dom = await mountCreate(ROTATION, plain);
  const HINT = "尚未启用共享分账，实盘策略无法在该账户启动";
  expect(dom.host.textContent).not.toContain(HINT);
  expect(dom.host.textContent).not.toContain("独占账户");
  const mode = [...dom.host.querySelectorAll("select")].find((s) => [...s.options].some((o) => o.value === "live"))!;
  await dom.change(mode, "live");
  expect(dom.host.textContent).toContain(HINT);
  expect(dom.host.textContent).not.toContain("共享账户初始资金与持仓划拨");

  await dom.click(dom.button("启用共享分账..."));
  const dialog = dom.find('[role="dialog"][aria-label*="启用共享分账"]');
  await dom.change(dialog.querySelector<HTMLInputElement>('input[placeholder="acc_s"]')!, "acc_s");
  await dom.submit(dialog.querySelector("form")!);
  expect(enable.mock.lastCall![0]).toBe("acc_s");
  expect(dom.host.textContent).not.toContain(HINT);
  expect(dom.host.textContent).toContain("共享账户初始资金与持仓划拨");
  await dom.unmount();
});

it("实盘断线宽限超过上限时阻止保存并展开高级设置，默认值可直接提交", async () => {
  const create = vi.spyOn(strategiesApi, "create").mockRejectedValue(new Error("stop here"));
  const dom = await mountCreate(ROTATION, sharedAccount("reject_any", [["600519.SH", 100, 100]]));
  await dom.click(dom.button("全选"));
  const mode = [...dom.host.querySelectorAll("select")].find((s) => [...s.options].some((o) => o.value === "live"))!;
  await dom.change(mode, "live");
  const grace = [...dom.host.querySelectorAll("label")]
    .find((l) => l.textContent?.includes("断线宽限（毫秒）"))!
    .querySelector("input")!;
  const advanced = grace.closest("details")!;

  await dom.change(grace, "30000");
  await dom.submit(dom.find("form"));
  expect(create).not.toHaveBeenCalled();
  expect(advanced.open).toBe(true);
  expect(advanced.textContent).toContain("实盘策略的断线宽限须为 500 到 10000");

  await dom.change(grace, "");
  await dom.submit(dom.find("form"));
  expect(create.mock.lastCall![0].config).toMatchObject({ mode: "live", disconnect_grace_ms: 3000 });
  await dom.unmount();
});

it("分账信息未返回时切换账户，会重新查询原账户", async () => {
  const get = vi.spyOn(allocationsApi, "get").mockReturnValue(new Promise(() => undefined));
  const dom = await mountDom(
    <StrategyConfigDialog
      mode="create"
      existing={null}
      entriesState={entriesStateFromResp({ strategies: { [GRID.entry]: GRID } })}
      onReloadEntries={NOOP}
      availableAccounts={["acc_a", "acc_b"]}
      onClose={NOOP}
      onDone={NOOP}
    />,
  );
  await dom.change(dom.find<HTMLSelectElement>('select[aria-label="选择授权账户"]'), "acc_b");
  expect(get.mock.calls.map((c) => c[0])).toEqual(["acc_a", "acc_a", "acc_b"]);
  await dom.unmount();
});

describe("唯一账户字段跟随唯一授权账户", () => {
  const ACCOUNT: ParamsFieldSchema = { type: "string", title: "交易账户" };
  const SINGLE = entryOf("strategies.single:Single", { account: ACCOUNT });
  const FOLLOWING = "已自动跟随唯一授权账户";
  const PICKER = 'select[aria-label="选择授权账户"]';
  const FIELD = 'select[aria-label="交易账户"]';

  function mount(entry: StrategyEntrySchema, saved?: { allowed: string[]; params: Record<string, unknown> }): Promise<MountedDom> {
    vi.spyOn(allocationsApi, "get").mockRejectedValue(new Error("offline"));
    const existing = saved && {
      sid: "s1",
      kind: "managed",
      state: "ACTIVE",
      current_rev: 1,
      current_config: { kind: "managed", mode: "paper", entry: entry.entry, allowed_accounts: saved.allowed, params: saved.params },
    };
    return mountDom(
      <StrategyConfigDialog
        mode={saved ? "edit" : "create"}
        existing={(existing as unknown as StrategyConfigDetailResp) ?? null}
        entriesState={entriesStateFromResp({ strategies: { [entry.entry]: entry } })}
        onReloadEntries={NOOP}
        availableAccounts={["acc_a", "acc_b"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
  }

  it("切换唯一授权账户时跟随，授权多个时恢复下拉框，JSON 源码同步", async () => {
    const create = vi.spyOn(strategiesApi, "create").mockRejectedValue(new Error("stop here"));
    const dom = await mount(SINGLE);
    const shown = (): string | null => dom.find("output").textContent;
    expect(shown()).toBe("acc_a");
    expect(dom.host.textContent).toContain(FOLLOWING);

    await dom.change(dom.find<HTMLSelectElement>(PICKER), "acc_b");
    expect(dom.host.textContent).not.toContain(FOLLOWING);
    const field = dom.find<HTMLSelectElement>(FIELD);
    expect([...field.options].map((o) => o.value)).toEqual(["", "acc_a", "acc_b"]);

    await dom.click(dom.find('button[aria-label="移除授权账户 acc_a"]'));
    expect(shown()).toBe("acc_b");

    await dom.click(dom.button("JSON 源码"));
    await dom.change(dom.find<HTMLSelectElement>(PICKER), "acc_a");
    await dom.click(dom.find('button[aria-label="移除授权账户 acc_b"]'));
    expect(JSON.parse(dom.find<HTMLTextAreaElement>("textarea").value)).toEqual({ account: "acc_a" });
    await dom.submit(dom.find("form"));
    expect(create.mock.lastCall![0].config).toMatchObject({ allowed_accounts: ["acc_a"], params: { account: "acc_a" } });
    await dom.unmount();
  });

  it("编辑时替换不在授权列表中的旧账户并说明，保留可选账户的“不设置”", async () => {
    const dom = await mount(SINGLE, { allowed: ["acc_b"], params: { account: "acc_a" } });
    expect(dom.find("output").textContent).toBe("acc_b");
    expect(dom.host.textContent).toContain("原值 acc_a 不在授权账户内");
    await dom.unmount();

    const optional = entryOf("strategies.opt:Opt", {
      account: { anyOf: [{ type: "string" }, { type: "null" }], default: null, title: "交易账户" },
    });
    const unset = await mount(optional, { allowed: ["acc_b"], params: { account: null } });
    expect(unset.host.textContent).not.toContain(FOLLOWING);
    await unset.unmount();
    const fresh = await mount(optional);
    expect(fresh.find("output").textContent).toBe("acc_a");
    await fresh.unmount();
  });

  it("没有或有多个账户字段（含嵌套）时不联动", () => {
    const nested: ParamsFieldSchema = { type: "array", items: { type: "object", properties: { account: ACCOUNT } } };
    for (const props of [
      { hedge: { ...ACCOUNT, "x-qgw-widget": "account" }, account: ACCOUNT },
      { account: ACCOUNT, legs: nested },
      { legs: nested },
      { symbol: SYMBOL },
    ] as Record<string, ParamsFieldSchema>[]) {
      const schema = resolveParamsSchema({ type: "object", properties: props });
      expect(linkedAccountKey(schema), Object.keys(props).join()).toBeNull();
      const params = { account: "" };
      expect(syncLinkedAccount(params, schema, ["acc_a"], true)).toBe(params);
    }
  });
});
