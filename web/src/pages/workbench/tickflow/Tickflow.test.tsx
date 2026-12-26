import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { TickflowSettings } from "../../../api/systemSettings";
import type { TickflowBenchView } from "../../../api/tickflowBench";
import { TickflowBenchResult } from "./TickflowBenchResult";
import { TickflowConfigState, isTestable } from "./TickflowSection";

const SETTINGS = {
  config: { enabled: false, base_url: "https://api.tickflow.org" },
  config_valid: true,
  has_api_key: true,
  api_key_mask: "tfk1****GHIJ",
} as TickflowSettings;

const renderConfig = (s: TickflowSettings): string =>
  renderToStaticMarkup(<TickflowConfigState settings={s} error={null} onOpenSettings={() => undefined} />);

describe("模式 4 · TickFlow 行情", () => {
  it("未配置密钥或设置损坏时禁止测试并引导到设置；未启用仍可测试", () => {
    for (const patch of [{ has_api_key: false }, { config_valid: false }]) {
      const s = { ...SETTINGS, ...patch };
      expect(isTestable(s)).toBe(false);
      expect(renderConfig(s)).toContain("前往设置");
    }
    expect(isTestable(SETTINGS)).toBe(true);
    expect(renderConfig(SETTINGS)).toContain("备用行情未启用，仍可测试");
  });

  it("展示成功次数、延时统计与两侧成交量对照", () => {
    const stats = {
      n: 2, min_us: 180_000, avg_us: 190_000, p50_us: 180_000, p90_us: 200_000, p95_us: 200_000, p99_us: 200_000,
      max_us: 200_000, stddev_us: 1, ops_per_s: 1.5,
    };
    const result: TickflowBenchView = {
      symbols: ["600519.SH"],
      rounds: 2,
      interval_ms: 500,
      started_us: 1_764_640_800_000_000,
      wall_us: 1,
      stop_reason: null,
      quotes: { ok_count: 2, error_count: 0, samples_us: [180_000, 200_000], stats },
      depth: { ok_count: 0, error_count: 1, samples_us: [], stats: null },
      errors: [{ i: 1, api: "depth", kind: "permission" }],
      samples: [
        {
          symbol: "600519.SH", exch_ts_ms: 1_764_640_800_000, last_e4: 100_000, amount_e4: 50_000_000_000,
          raw_volume: 5_000, bid_px_e4: [], ask_px_e4: [], qmt_last_e4: 100_000, qmt_amount_e4: 50_000_000_000,
          qmt_volume: 500_000,
        },
      ],
    };
    const html = renderToStaticMarkup(<TickflowBenchResult result={result} />);
    for (const text of ["五档不可用", "成功 2 · 失败 0", "180.000 ms", "5,000（手）", "500,000（股）", "五档 · 套餐没有此权限"]) {
      expect(html).toContain(text);
    }
  });
});
