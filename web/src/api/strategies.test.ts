import { afterEach, expect, it, vi } from "vitest";
import { strategiesApi } from "./strategies";

afterEach(() => vi.unstubAllGlobals());

it("业绩请求区分空名单与不传名单，翻页参数原样发出", async () => {
  const urls: URL[] = [];
  vi.stubGlobal("fetch", async (url: string) => {
    urls.push(new URL(url, "http://test"));
    return new Response("{}");
  });
  const sent = () => Object.fromEntries(urls.pop()!.searchParams);

  await strategiesApi.performance();
  expect(sent()).toEqual({});
  await strategiesApi.performance({ window: "90d", sids: [] });
  expect(sent()).toEqual({ window: "90d", sids: "" });
  await strategiesApi.performanceHistory({ target: { sids: [] }, period: "day", from: "all" });
  expect(sent()).toEqual({ sids: "", period: "day", from: "all" });
  await strategiesApi.performanceHistory({
    target: { sids: ["a", "b"] },
    period: "month",
    from: "all",
    to: "20270107",
    page_to: "20070131",
    basis: undefined,
  });
  expect(sent()).toEqual({ sids: "a,b", period: "month", from: "all", to: "20270107", page_to: "20070131" });
});
