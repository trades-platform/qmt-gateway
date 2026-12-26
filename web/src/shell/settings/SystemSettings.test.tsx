import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { FallbackStatus, TickflowSettings } from "../../api/systemSettings";
import { settingsToForm } from "../../lib/quoteFallback";
import { QuoteFallbackNotice } from "../QuoteFallbackNotice";
import { SETTINGS_SECTIONS } from "./sections";
import { SystemSettingsDialog } from "./SystemSettingsDialog";
import { TickflowSettingsForm } from "./TickflowPanel";
import { TickflowTestReport } from "./TickflowTestReport";

const noop = (): void => undefined;

const SETTINGS: TickflowSettings = {
  section: "quote_fallback.tickflow",
  version: 1,
  updated_us: 1,
  updated_by: "web:operator",
  config: {
    enabled: true,
    base_url: "https://api.tickflow.org",
    request_timeout_ms: 5000,
    poll_interval_ms: 3000,
    batch_size: 100,
    link_down_debounce_ms: 5000,
    stall_timeout_ms: 15000,
    recover_stable_ms: 30000,
  },
  config_valid: true,
  has_api_key: true,
  api_key_mask: "tfk1****GHIJ",
};

const ACTIVE: FallbackStatus = {
  mode: "FALLBACK_TICKFLOW",
  state: "ACTIVE",
  off_reason: null,
  active_source: "tickflow",
  primary_agent_id: null,
  reason: "link_down",
  since_us: 1_764_640_800_000_000,
  recover_remaining_ms: null,
  trade_blocked: true,
  source_health: "degraded",
  last_error: "rate_limited",
  last_ok_us: null,
  consecutive_errors: 2,
  covered: 3,
  desired: 4,
  depth_available: false,
  webhook_count: 0,
  server_us: 1,
};

function renderForm(props: Partial<Parameters<typeof TickflowSettingsForm>[0]> = {}): string {
  return renderToStaticMarkup(
    <TickflowSettingsForm
      settings={SETTINGS}
      status={null}
      statusError={false}
      onSaved={noop}
      onReload={async () => undefined}
      onDirtyChange={noop}
      onBusyChange={noop}
      {...props}
    />,
  );
}

function button(html: string, label: string): string {
  return new RegExp(`<button[^>]*>${label}</button>`).exec(html)?.[0] ?? "";
}

describe("系统设置弹窗", () => {
  it("列出全部分类，并只显示选中分类的内容", () => {
    for (const s of SETTINGS_SECTIONS) {
      const html = renderToStaticMarkup(<SystemSettingsDialog initialSection={s.id} onClose={noop} />);
      for (const other of SETTINGS_SECTIONS) expect(html).toContain(other.title);
      expect(html.match(/aria-current="page"/g)).toHaveLength(1);
      expect(html).toContain(`<section class="settings-panel" aria-label="${s.title}">`);
      expect(html.includes("正在读取设置")).toBe(s.Panel !== undefined);
      if (s.description) expect(html).toContain(s.description);
    }
  });
});

describe("TickFlow 面板", () => {
  it("已存密钥只以掩码占位出现；未修改时不能保存，但可以测试", () => {
    const html = renderForm();
    expect(html).toMatch(/<input[^>]*type="password"[^>]*placeholder="已配置 tfk1\*\*\*\*GHIJ"[^>]*value=""/);
    expect(html).toContain("留空则保留已存的密钥");
    expect(button(html, "保存并生效")).toContain("disabled");
    expect(button(html, "测试连接")).not.toContain("disabled");
  });

  it("更换服务地址后提示重输密钥，并禁止保存与测试", () => {
    const html = renderForm({ initialForm: { ...settingsToForm(SETTINGS), baseUrl: "https://proxy.example" } });
    expect(html).toContain("更换服务地址后需重新输入 API Key");
    expect(button(html, "保存并生效")).toContain("disabled");
    expect(button(html, "测试连接")).toContain("disabled");
  });

  it("状态卡显示切换原因、时间、最近错误与缺少外部通知", () => {
    const html = renderForm({ status: ACTIVE });
    for (const text of ["备用行情", "QMT 断线", "2025-12-02 10:00:00", "请求过于频繁", "3 / 4 · 无五档", "未配置外部通知"]) {
      expect(html).toContain(text);
    }
  });

  it("测试结果区分五档缺权限，并给出原始成交量诊断", () => {
    const html = renderToStaticMarkup(
      <TickflowTestReport
        result={{
          ok: true,
          latency_ms: 182,
          quotes: { ok: true, error: null },
          depth: { ok: false, error: "permission" },
          sample: {
            symbol: "600000.SH",
            exch_ts_ms: 1_764_640_800_000,
            last_e4: 97_200,
            amount_e4: 4_224_305_000_000,
            raw_volume: 426_585,
            bid_px_e4: [],
            ask_px_e4: [],
            qmt_last_e4: null,
            qmt_amount_e4: null,
            qmt_volume: null,
          },
        }}
      />,
    );
    for (const text of ["套餐没有此权限", "182 ms", "426,585", "<td>手</td>", "无法对照"]) expect(html).toContain(text);
  });
});

describe("备用行情顶栏提示", () => {
  it("仅在实盘下单暂停期间显示", () => {
    const html = renderToStaticMarkup(
      <QuoteFallbackNotice status={{ ...ACTIVE, source_health: "ok" }} onOpen={noop} />,
    );
    expect(html).toContain("当前使用 TickFlow 备用行情，实盘下单已暂停");
    expect(html).toContain("10:00:00 起");
    expect(
      renderToStaticMarkup(
        <QuoteFallbackNotice status={{ ...ACTIVE, state: "IDLE", trade_blocked: false }} onOpen={noop} />,
      ),
    ).toBe("");
  });
});
