import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { ProbeId, ProbeResp } from "../../../api/types";
import type { RightLayout } from "../../../lib/inspectorUi";
import { ResultPane } from "./ResultPane";

function mkResp(probe: ProbeId, result: unknown, patch: Partial<ProbeResp> = {}): ProbeResp {
  return {
    probe,
    status: "OK",
    agent_id: "qmt-a",
    account_id: "A1",
    symbol: null,
    started_us: 1_796_390_000_000_000,
    latency_us: 1234,
    steps: [],
    summary: `${probe} ok`,
    result,
    error: null,
    ...patch,
  };
}

function render(resp: ProbeResp, layout: RightLayout = "split"): string {
  return renderToStaticMarkup(
    <ResultPane selection={{ resp, raw: "{}" }} sessionTag={null} layout={layout} onLayout={() => undefined} />,
  );
}

describe("ResultPane", () => {
  it("空 K 线（bars: []）不挂载图表画布，显示「无 K 线数据」", () => {
    const html = render(mkResp("get_market_data", { symbol: "510300.SH", period: "1d", bars: [], n_bars: 0 }));
    expect(html).toContain("无 K 线数据");
    expect(html).not.toContain("kline-chart-slot");
  });

  it("非整数 latency_us（浮点耗时）不抛错，按毫秒 3 位展示", () => {
    const resp = mkResp("sys.ping", { pong: true }, { latency_us: 1234.7, steps: [{ name: "first_tick", latency_us: 30_450.45 }] });
    const html = render(resp);
    expect(html).toContain("1.235 ms");
    expect(html).toContain("30.450 ms");
  });

  it("头部布局按钮：双栏 = 最大化结果；结果独占 = 恢复双栏；被收起 = 展开", () => {
    const resp = mkResp("sys.ping", { pong: true });
    expect(render(resp, "split")).toContain('aria-label="最大化结果面板"');
    expect(render(resp, "result-max")).toContain('aria-label="恢复双栏布局"');
    expect(render(resp, "loop-max")).toContain('aria-label="展开结果面板"');
    expect(render(resp, "split")).not.toContain("收起结果面板");
  });

  it("query_positions 表头挂载可点击排序按钮并保留冻结首列与原始键 title", () => {
    const html = render(
      mkResp("query_positions", {
        positions: [
          { account_id: "A1", symbol: "510300.SH", total_qty: 1000, available_qty: 1000, market_value_e4: 39_850_000, obs_us: 1_796_390_000_000_000 },
        ],
      }),
    );
    expect(html).toContain('class="mono sticky-left sortable"');
    expect(html).toContain('title="market_value_e4" aria-sort="none"');
    expect(html).toContain('class="th-sort-btn"');
  });
});
