// @vitest-environment happy-dom
import { act, type ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

import { api, setToken } from "../api/client";
import type { HealthView } from "../api/types";
import { useAnnotate } from "../lib/symbolNames";
import { CellView } from "../pages/workbench/inspector/CellView";
import { HealthBadge } from "../shell/HealthBadge";
import { mountDom, type MountedDom } from "../test/dom";
import { SymbolEcho, SymbolLabel, SymbolsMentioned, SymbolText } from "./SymbolLabel";

const NAMES: Record<string, string> = { "588000.SH": "科创50ETF", "600519.SH": "贵州茅台" };
const ask = vi.spyOn(api, "instrumentNames");

let dom: MountedDom | null = null;
const settle = (): Promise<void> => act(async () => new Promise((r) => setTimeout(r, 5)));
const texts = (selector: string): (string | null)[] =>
  [...dom!.host.querySelectorAll(selector)].map((x) => x.textContent);

beforeEach(() => {
  ask.mockReset().mockImplementation(async (codes) => ({
    names: Object.fromEntries(codes.flatMap((c) => (NAMES[c] ? [[c, NAMES[c]]] : []))),
    pending: [],
  }));
});

afterEach(async () => {
  await dom?.unmount();
  dom = null;
  sessionStorage.clear();
});

const TEXTS: [raw: string, named: string][] = [
  ["缺行情：588000.SH、000001.SZ", "缺行情：588000.SH 科创50ETF、000001.SZ"],
  ["grid 588000.SH（grid_588000_SH）", "grid 588000.SH 科创50ETF（grid_588000_SH）"],
  ["opposite SELL order open on A1 for 600519.SH", "opposite SELL order open on A1 for 600519.SH 贵州茅台"],
  // 已有名称：在代码前、代码后、带空格
  ["科创50 ETF(588000.SH)", "科创50 ETF(588000.SH)"],
  ["600519.SH 贵州茅台：年利率 8%", "600519.SH 贵州茅台：年利率 8%"],
  ["600519.SH_v2 1600519.SH", "600519.SH_v2 1600519.SH"],
];

function Options(): ReactNode {
  const annotate = useAnnotate(TEXTS.map(([raw]) => raw));
  return (
    <select>
      {TEXTS.map(([raw]) => (
        <option key={raw}>{annotate(raw)}</option>
      ))}
    </select>
  );
}

it("名称未知时文字与只有代码时完全相同，到达后补在代码后面；接口已有的名称不再查询", async () => {
  // 服务端渲染也要可用：多个页面测试用它
  expect(renderToStaticMarkup(<SymbolLabel symbol="588000.SH" />)).toBe(
    '<span class="sym-label"><span class="mono">588000.SH</span></span>',
  );
  dom = await mountDom(
    <>
      <b>
        <SymbolLabel symbol="588000.SH" />
      </b>
      <b>
        <SymbolLabel symbol="510300.SH" name="沪深300ETF" />
      </b>
      {TEXTS.map(([raw]) => (
        <p key={raw}>
          <SymbolText>{raw}</SymbolText>
        </p>
      ))}
      <Options />
    </>,
  );
  const raws = TEXTS.map(([raw]) => raw);
  expect([texts("b")[0], texts("p"), texts("option")]).toEqual(["588000.SH", raws, raws]);

  await act(async () => setToken("t"));
  await settle();
  const named = TEXTS.map(([, n]) => n);
  expect([texts("b"), texts("p"), texts("option")]).toEqual([
    ["588000.SH 科创50ETF", "510300.SH 沪深300ETF"],
    named,
    named,
  ]);
  expect(ask.mock.calls.flat(2).sort()).toEqual(["000001.SZ", "588000.SH", "600519.SH"]);
});

it("输入框只在代码完整且有名称时回显；JSON 上方列出涉及的标的", async () => {
  await act(async () => setToken("t"));
  const show = async (value: string): Promise<(string | null)[]> => {
    await dom?.unmount();
    dom = await mountDom(
      <>
        <i>
          <SymbolEcho value={value} />
        </i>
        <b>
          <SymbolsMentioned text={JSON.stringify({ symbols: [value, "1d"] })} />
        </b>
      </>,
    );
    await settle();
    return [...texts("i"), ...texts("b")];
  };
  expect(await show("58800")).toEqual(["", ""]);
  expect(await show(" 588000.sh ")).toEqual(["科创50ETF", ""]);
  expect(await show("588000.SH")).toEqual(["科创50ETF", "涉及标的：588000.SH 科创50ETF"]);
  expect(await show("999999.SH")).toEqual(["", "涉及标的：999999.SH"]);
});

it("折叠的芯片展开后才查名", async () => {
  await act(async () => setToken("t"));
  const codes = Array.from({ length: 300 }, (_, i) => `${300_000 + i}.SZ`);
  dom = await mountDom(
    <CellView cell={{ text: "300 个", chips: codes.map((text) => ({ text, codes: true as const })) }} />,
  );
  await settle();
  expect(ask.mock.calls.flat(2)).toEqual(codes.slice(0, 12));
  const details = dom.find<HTMLDetailsElement>("details");
  await act(async () => {
    details.open = true;
    details.dispatchEvent(new Event("toggle"));
  });
  await settle();
  expect(ask.mock.calls.flat(2)).toHaveLength(300);
});

it("告警正文没有写出标的时，补上附带数据中的标的", async () => {
  await act(async () => setToken("t"));
  const alert = (msg: string) => ({ ts_us: 1, level: "WARNING", code: "X", msg, data: { symbol: "600519.SH" } });
  const health = {
    db_uuid: "db",
    node_id: "1",
    server_us: 2,
    recent_alerts: [alert("order #7 settle conflict"), alert("order #8 overfill on 600519.SH")],
  } as unknown as HealthView;
  dom = await mountDom(<HealthBadge health={health} />);
  await dom.click(dom.find(".alert-trigger"));
  await settle();
  expect(texts(".alert-msg")).toEqual([
    "order #7 settle conflict 600519.SH 贵州茅台",
    "order #8 overfill on 600519.SH 贵州茅台",
  ]);
});
