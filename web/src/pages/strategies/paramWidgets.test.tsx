// @vitest-environment happy-dom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, describe, expect, it, vi } from "vitest";

import { ApiHttpError } from "../../api/client";
import { allocationsApi } from "../../api/allocations";
import { strategiesApi, type ParamsFieldSchema, type StrategyEntrySchema } from "../../api/strategies";

import { ConfirmImpact } from "./ConfirmImpact";
import { confirmRequiredFrom, fillSingleAccount, resolveParamsSchema, validateParamsAgainstSchema } from "./helpers";
import { choicesOf, SymbolPastePreview } from "./paramWidgets";
import { ParamsFields } from "./ParamsForm";
import {
  entriesStateFromError,
  entriesStateFromResp,
  LOADING_ENTRIES,
  shouldReloadEntries,
  type StrategyEntriesState,
} from "./strategyEntries";
import { StrategyConfigDialog } from "./StrategyDialogs";
import { checkSymbol, parseSymbolPaste } from "./symbolInput";

const NOOP = (): void => undefined;
const SYMBOL: ParamsFieldSchema = {
  type: "string",
  pattern: "^[0-9]{6}\\.(SH|SZ)$(?!\\n)",
  "x-qgw-widget": "symbol",
  "x-qgw-group": "primary",
};

function entryOf(properties: Record<string, ParamsFieldSchema>, required: string[] = []): StrategyEntrySchema {
  return { entry: "strategies.demo:Demo", params_schema: { type: "object", properties, required } };
}

const ROTATION = entryOf(
  {
    account: { type: "string", title: "交易账户" },
    qty: { type: "integer", title: "每格股数", default: 100, "x-qgw-unit": "股" },
    period: {
      enum: ["5m", "15m", "30m"],
      title: "K 线周期",
      default: "15m",
      "x-qgw-widget": "period",
      "x-qgw-group": "primary",
    },
    symbols: {
      type: "array",
      title: "代码列表",
      items: SYMBOL,
      minItems: 1,
      uniqueItems: true,
      "x-qgw-widget": "symbol-list",
      "x-qgw-group": "primary",
    },
  },
  ["account", "symbols"],
);

function renderFields(
  entry: StrategyEntrySchema,
  value: Record<string, unknown>,
  opts: { submitAttempted?: boolean } = {},
): string {
  return renderToStaticMarkup(
    <ParamsFields
      entrySchema={entry}
      value={value}
      groups={["primary", "params", "advanced"]}
      allowedAccounts={["acc_a"]}
      envPassthrough={[]}
      isEditMode={false}
      onChange={NOOP}
      {...opts}
    />,
  );
}

function renderCreateDialog(entriesState: StrategyEntriesState): string {
  return renderToStaticMarkup(
    <StrategyConfigDialog
      mode="create"
      existing={null}
      entriesState={entriesState}
      onReloadEntries={NOOP}
      availableAccounts={["acc_a"]}
      onClose={NOOP}
      onDone={NOOP}
    />,
  );
}

describe("证券代码输入", () => {
  it("规范化大小写与空白，裸码只给建议，无法判断或不支持的不给建议", () => {
    expect(checkSymbol(" 600519.sh ")).toEqual({ kind: "ok", symbol: "600519.SH" });
    for (const [raw, symbol] of [
      ["600519", "600519.SH"],
      ["510300", "510300.SH"],
      ["159915", "159915.SZ"],
      ["000001", "000001.SZ"],
    ] as const) {
      expect(checkSymbol(raw), raw).toMatchObject({ kind: "suggest", symbol });
    }
    for (const raw of ["430047", "600519.BJ", "999999", "60051", "AAPL"]) {
      expect(checkSymbol(raw).kind, raw).toBe("invalid");
    }
  });

  it("批量粘贴：混合分隔符、去重、保持顺序，无法识别的单独列出；超限时不能加入", () => {
    const paste = parseSymbolPaste("000001\n510300.sh，600519；600519.SH 6005", ["510300.SH"]);
    expect(paste).toEqual({
      additions: ["000001.SZ", "600519.SH"],
      suggested: [
        { raw: "000001", symbol: "000001.SZ" },
        { raw: "600519", symbol: "600519.SH" },
      ],
      duplicates: ["510300.SH", "600519.SH"],
      invalid: ["6005"],
    });
    const html = renderToStaticMarkup(<SymbolPastePreview paste={paste} room={1} onAccept={NOOP} onCancel={NOOP} />);
    expect(html).toContain("000001 → 000001.SZ");
    expect(html).toContain("超出上限 1 个");
    expect(html).toMatch(/<button[^>]*disabled=""[^>]*>加入 2 个/);
  });
});

describe("参数校验", () => {
  const errorsOf = (entry: StrategyEntrySchema, params: Record<string, unknown>): Record<string, string> =>
    validateParamsAgainstSchema(params, entry).errors;

  it("数组逐项校验，错误路径与服务端 field 一致", () => {
    const ok = { account: "acc_a" };
    expect(errorsOf(ROTATION, { ...ok, symbols: ["600519.SH", "000001.SZ"] })).toEqual({});
    expect(Object.keys(errorsOf(ROTATION, { ...ok, symbols: [] }))).toEqual(["symbols"]);
    const errs = errorsOf(ROTATION, { ...ok, symbols: ["600519.SH", "600519", "600519.SH"] });
    expect(errs["symbols[1]"]).toContain("600519.SH");
    expect(errs["symbols[2]"]).toContain("与第 1 项重复");

    const many = Array.from({ length: 501 }, (_, i) => `${String(i).padStart(6, "0")}.SZ`);
    expect(errorsOf(ROTATION, { ...ok, symbols: many }).symbols).toContain("最多 500 项");

    const legs = entryOf({ legs: { type: "array", items: { type: "object", properties: { symbol: SYMBOL }, required: ["symbol"] } } });
    expect(Object.keys(errorsOf(legs, { legs: [{ symbol: "600519.SH" }, {}] }))).toEqual(["legs[1].symbol"]);
  });

  it("执行 pattern；浏览器不支持的规则留给服务端", () => {
    const entry = entryOf({ tag: { type: "string", pattern: "^[a-z]+$" }, py: { type: "string", pattern: "(?P<x>a)" } });
    expect(Object.keys(errorsOf(entry, { tag: "A1", py: "b" }))).toEqual(["tag"]);
  });
});

describe("参数控件", () => {
  it("按 Schema 选择控件与分区，只渲染声明过的字段，周期保持声明顺序", () => {
    const html = renderFields(ROTATION, { account: "acc_a", qty: 100, period: "15m", symbols: ["600519.SH"] });
    expect(html.indexOf("5 分钟")).toBeLessThan(html.indexOf("15 分钟"));
    expect(html.indexOf("15 分钟")).toBeLessThan(html.indexOf("30 分钟"));
    expect(html).toMatch(/aria-checked="true"[^>]*>15 分钟/);
    // 核心参数在前，其中代码字段最先
    expect(html.indexOf("代码列表")).toBeLessThan(html.indexOf("K 线周期"));
    expect(html.indexOf("K 线周期")).toBeLessThan(html.indexOf("交易账户"));
    expect(html).toContain("已添加 1 / 500");
    expect(html).toContain("单位：股");

    const plain = renderFields(entryOf({ qty: { type: "integer", title: "股数" } }), { qty: 1 });
    expect(plain).not.toMatch(/代码|周期|账户/);
  });

  it("选项以 enum 为准，x-qgw-options 只提供顺序与文案", () => {
    const base: ParamsFieldSchema = {
      enum: ["daily", "weekly", "monthly"],
      "x-qgw-options": [
        { value: "weekly", label: "每周", hint: "周一开盘" },
        { value: "hourly", label: "每小时" },
      ],
    };
    expect(choicesOf(base).map((c) => c.label)).toEqual(["每周", "daily", "monthly"]);
  });

  it("未知控件或类型不符时降级为普通输入", () => {
    for (const widget of ["hologram", "constructor", "period", "symbol-list"]) {
      const html = renderFields(entryOf({ x: { type: "string", title: "字段", "x-qgw-widget": widget } }), { x: "v" });
      expect(html, widget).toMatch(/<input type="text" aria-label="字段"[^>]* value="v"/);
    }
  });

  it("新建时不标红，提交后才显示错误", () => {
    const value = { account: "", qty: 100, period: "15m", symbols: [] };
    expect(renderFields(ROTATION, value)).not.toContain("data-invalid");
    const html = renderFields(ROTATION, value, { submitAttempted: true });
    expect(html).toContain("请至少添加 1 项");
    expect(html).toContain("该项为必填项");
  });

  it("只授权一个账户时填入空的账户参数，不覆盖已有值", () => {
    const schema = resolveParamsSchema(ROTATION.params_schema);
    expect(fillSingleAccount({ account: "" }, schema, ["acc_a"])).toEqual({ account: "acc_a" });
    expect(fillSingleAccount({ account: "acc_b" }, schema, ["acc_a"])).toEqual({ account: "acc_b" });
    expect(fillSingleAccount({ account: "" }, schema, ["acc_a", "acc_b"])).toEqual({ account: "" });
  });
});

describe("策略定义加载", () => {
  const failure = new ApiHttpError(422, "E_INVALID_PARAM", "describe timed out", null, "");

  it("加载中、失败、为空时说明原因并可重试，不退回 JSON", () => {
    const failed = entriesStateFromError(LOADING_ENTRIES, failure);
    const cases: [StrategyEntriesState, string][] = [
      [LOADING_ENTRIES, "正在读取策略参数"],
      [failed, "describe timed out"],
      [entriesStateFromResp({ strategies: {}, strategies_dir: "/srv/strategies" }), "/srv/strategies"],
    ];
    for (const [state, text] of cases) {
      const html = renderCreateDialog(state);
      expect(html, state.status).toContain(text);
      expect(html, state.status).not.toContain("<textarea");
      expect(html, state.status).toMatch(/<button[^>]*type="submit"[^>]*disabled=""/);
    }
    expect(renderCreateDialog(failed)).toContain("重试");
  });

  it("就绪后复用；有错误才重新加载；刷新失败保留已有定义", () => {
    const ready = entriesStateFromResp({ strategies: { [ROTATION.entry]: ROTATION } });
    expect(shouldReloadEntries(ready)).toBe(false);
    const partial = entriesStateFromResp({
      strategies: { [ROTATION.entry]: ROTATION },
      errors: { "strategies.broken": "ImportError: x" },
    });
    expect(shouldReloadEntries(partial)).toBe(true);
    expect(renderCreateDialog(partial)).toContain("ImportError: x");

    const stale = entriesStateFromError(ready, failure);
    expect(stale).toMatchObject({ status: "ready", entries: ready.entries });
    expect(shouldReloadEntries(stale)).toBe(true);
  });
});

it("需要确认的修改列出遗留持仓与委托", () => {
  const data = {
    field: "confirm_sid",
    reason: "symbols_removed",
    changed: [],
    removed: ["600519.SH"],
    added: ["000001.SZ"],
    positions: [{ account_id: "acc_a", symbol: "600519.SH", total_qty: 1000, scope: "account" }],
    positions_unavailable: ["acc_b"],
    open_orders: [{ account_id: "acc_a", symbol: "600519.SH", count: 2, without_broker_id: 1 }],
  };
  const impact = confirmRequiredFrom(new ApiHttpError(422, "E_INVALID_PARAM", "x", data, ""));
  const html = renderToStaticMarkup(<ConfirmImpact sid="s1" impact={impact} value="" onChange={NOOP} />);
  for (const text of ["1,000 股", "无法区分是否属于本策略", "2 笔", "1 笔还没有券商委托号", "acc_b"]) {
    expect(html).toContain(text);
  }
  expect(confirmRequiredFrom(new ApiHttpError(422, "E", "x", { field: "params.symbol" }, ""))).toBeNull();
});

describe("可空代码列表的未提交输入", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    document.body.innerHTML = "";
  });

  it("未添加的代码阻止提交；改为「不设置」或「恢复默认」后不再阻止，也不留下错误", async () => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    vi.spyOn(allocationsApi, "get").mockRejectedValue(new Error("offline"));
    const create = vi.spyOn(strategiesApi, "create").mockRejectedValue(new Error("stop here"));
    const entry = entryOf({
      symbols: {
        anyOf: [{ type: "array", items: SYMBOL, minItems: 1, "x-qgw-widget": "symbol-list" }, { type: "null" }],
        default: ["000001.SZ"],
        title: "代码列表",
      },
    });
    const host = document.body.appendChild(document.createElement("div"));
    const root = createRoot(host);
    const find = <T extends Element>(selector: string): T => {
      const el = host.querySelector<T>(selector);
      if (!el) throw new Error(`not found: ${selector}`);
      return el;
    };
    const type = (selector: string, text: string): void => {
      const input = find<HTMLInputElement>(selector);
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, text);
      input.dispatchEvent(new Event("input", { bubbles: true }));
    };
    const click = (el: HTMLElement): Promise<void> => act(async () => el.click());
    const submit = (): Promise<void> =>
      act(async () => {
        find("form").dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
      });
    const DRAFT = 'input[aria-label="添加 代码列表"]';
    const UNSET = 'input[aria-label="代码列表 不设置"]';
    const PENDING = "输入框中还有未添加的代码";

    await act(async () =>
      root.render(
        <StrategyConfigDialog
          mode="create"
          existing={null}
          entriesState={entriesStateFromResp({ strategies: { [entry.entry]: entry } })}
          onReloadEntries={NOOP}
          availableAccounts={["acc_a"]}
          onClose={NOOP}
          onDone={NOOP}
        />,
      ),
    );
    await act(async () => type("input[required]", "s_new"));
    await act(async () => type(DRAFT, "600519"));
    await submit();
    expect(create).not.toHaveBeenCalled();
    expect(host.textContent).toContain(PENDING);

    await click(find(UNSET));
    expect(host.textContent).not.toContain(PENDING);
    await submit();
    expect(create.mock.lastCall![0].config.params).toEqual({ symbols: null });

    // 恢复默认不卸载字段，输入框也要一并清空，否则未添加的代码会被静默丢弃
    await click(find(UNSET));
    await act(async () => type(DRAFT, "600519"));
    await click(find('button[aria-label="移除 000001.SZ"]'));
    await click([...host.querySelectorAll("button")].find((b) => b.textContent === "恢复默认")!);
    expect(find<HTMLInputElement>(DRAFT).value).toBe("");
    await submit();
    expect(create).toHaveBeenCalledTimes(2);
    expect(create.mock.lastCall![0].config.params).toEqual({ symbols: ["000001.SZ"] });

    await act(async () => root.unmount());
  });
});
