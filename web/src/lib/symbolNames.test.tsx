// @vitest-environment happy-dom
import { act, type ReactNode } from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

import { api, ApiHttpError, setToken } from "../api/client";
import { mountDom, type MountedDom } from "../test/dom";
import { useSymbolNames } from "./symbolNames";

function Label({ code }: { code: string }): ReactNode {
  return <i>{`${code}=${useSymbolNames([code])(code) ?? ""};`}</i>;
}
const labels = (codes: string[]): ReactNode => codes.map((c, i) => <Label key={i} code={c} />);

let dom: MountedDom | null = null;
const ask = vi.spyOn(api, "instrumentNames");
const wait = (ms: number): Promise<void> =>
  act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });
const login = (): Promise<void> => act(async () => setToken("t"));

beforeEach(() => {
  vi.useFakeTimers();
  sessionStorage.clear();
  ask.mockReset();
});

afterEach(async () => {
  await dom?.unmount();
  dom = null;
  expect(vi.getTimerCount()).toBe(0);
  vi.useRealTimers();
});

it("未登录不请求也不留定时器；登录后合并成一次请求，按间隔重试，令牌失效后停止，重新登录后恢复", async () => {
  const [A, B] = ["600000.SH", "600001.SH"] as const;
  dom = await mountDom(<>{labels(Array.from({ length: 30 }, (_, i) => (i % 2 ? B : A)))}</>);
  await wait(600_000);
  expect(ask).not.toHaveBeenCalled();
  expect(vi.getTimerCount()).toBe(0);

  ask.mockResolvedValueOnce({ names: { [A]: "甲" }, pending: [B] });
  await login();
  await wait(0);
  expect(ask.mock.calls).toEqual([[[A, B]]]);
  expect(dom.host.textContent).toContain(`${A}=甲;${B}=;`);

  ask.mockRejectedValueOnce(new Error("offline"));
  await wait(999);
  expect(ask).toHaveBeenCalledTimes(1);
  await wait(1);
  expect(ask.mock.calls[1]).toEqual([[B]]);

  ask.mockRejectedValueOnce(new ApiHttpError(401, "E_AUTH_FAILED", "expired", null, ""));
  await wait(3_000);
  expect(ask).toHaveBeenCalledTimes(3);
  await wait(600_000);
  expect(ask).toHaveBeenCalledTimes(3);

  ask.mockResolvedValueOnce({ names: { [B]: "乙" }, pending: [] });
  await login();
  await wait(0);
  expect(dom.host.textContent).toContain(`${A}=甲;${B}=乙;`);
});

it("一直显示的名称每小时刷新；短时间内重新打开页面不重复请求", async () => {
  await login();
  ask.mockResolvedValueOnce({ names: { "600002.SH": "丙" }, pending: [] });
  dom = await mountDom(<Label code="600002.SH" />);
  await wait(0);
  await dom.unmount();
  dom = await mountDom(<Label code="600002.SH" />);
  expect(dom.host.textContent).toBe("600002.SH=丙;");
  await wait(3_599_000);
  expect(ask).toHaveBeenCalledTimes(1);

  ask.mockResolvedValueOnce({ names: { "600002.SH": "ST丙" }, pending: [] });
  await wait(1_000);
  expect(dom.host.textContent).toBe("600002.SH=ST丙;");
});

it("超过 200 个代码时分批", async () => {
  await login();
  ask.mockResolvedValue({ names: {}, pending: [] });
  dom = await mountDom(<>{labels(Array.from({ length: 450 }, (_, i) => `${100_000 + i}.SZ`))}</>);
  await wait(0);
  expect(ask.mock.calls.map(([codes]) => codes.length)).toEqual([200, 200, 50]);
});
