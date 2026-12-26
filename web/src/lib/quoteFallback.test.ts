import { describe, expect, it } from "vitest";

import { ApiHttpError } from "../api/client";
import type { FallbackStatus, TickflowSettings } from "../api/systemSettings";
import {
  buildTestReq,
  buildUpdateReq,
  classifySaveError,
  describeError,
  describeStatus,
  inferVolumeUnit,
  isDirty,
  parseForm,
  settingsToForm,
  standbyNotice,
  type TickflowForm,
} from "./quoteFallback";

const SAVED: TickflowSettings = {
  section: "quote_fallback.tickflow",
  version: 3,
  updated_us: 1,
  updated_by: "web:operator",
  config: {
    enabled: true,
    base_url: "https://api.tickflow.org",
    request_timeout_ms: 5000,
    poll_interval_ms: 1500,
    batch_size: 100,
    link_down_debounce_ms: 5000,
    stall_timeout_ms: 15000,
    recover_stable_ms: 30000,
  },
  config_valid: true,
  has_api_key: true,
  api_key_mask: "tfk1****GHIJ",
};
const NEW_KEY = "tfk2_0123456789";

function edit(patch: Partial<TickflowForm>): TickflowForm {
  return { ...settingsToForm(SAVED), ...patch };
}

function putBody(form: TickflowForm, confirm = false): unknown {
  const { config, errors } = parseForm(form, SAVED);
  expect(errors).toEqual({});
  return buildUpdateReq(config!, form, SAVED, confirm);
}

describe("备用行情表单", () => {
  it("秒与毫秒往返无损，未修改时不算脏", () => {
    const form = settingsToForm(SAVED);
    expect(form.numbers.poll_interval_ms).toBe("1.5");
    expect(form.numbers.batch_size).toBe("100");
    expect(isDirty(form, SAVED)).toBe(false);
    expect(putBody(form)).toEqual({ expected_version: 3, config: SAVED.config });
  });

  it("密钥：留空不提交，填写则更新，清除须显式且只在停用时可用", () => {
    expect(putBody(edit({ apiKey: "  " }))).not.toHaveProperty("api_key");
    expect(putBody(edit({ apiKey: ` ${NEW_KEY} ` }))).toMatchObject({ api_key: NEW_KEY });
    expect(putBody(edit({ enabled: false, clearKey: true }))).toMatchObject({ clear_api_key: true });
    expect(parseForm(edit({ clearKey: true }), SAVED).errors.api_key).toContain("启用前");
    expect(parseForm(edit({ apiKey: "短 key" }), SAVED).config).toBeNull();
  });

  it("更换主机或端口须重输密钥，保存与测试都不得发出；等价写法不受影响", () => {
    for (const baseUrl of ["https://proxy.example", "https://api.tickflow.org:8443"]) {
      const form = edit({ baseUrl });
      expect(parseForm(form, SAVED).errors.api_key, baseUrl).toContain("重新输入");
      expect(buildTestReq(form, SAVED), baseUrl).toContain("重新输入");
      expect(buildTestReq({ ...form, apiKey: NEW_KEY }, SAVED), baseUrl).toMatchObject({ api_key: NEW_KEY });
    }
    expect(putBody(edit({ baseUrl: "https://API.tickflow.org:443/" }))).toMatchObject({
      config: { base_url: "https://api.tickflow.org" },
    });
    expect(parseForm(settingsToForm(SAVED), { ...SAVED, config_valid: false }).errors.api_key).toContain("重新输入");
    for (const baseUrl of ["http://api.tickflow.org", "https://a@b.example", "https://a.example/v1", "https://a.b?x=1"]) {
      expect(parseForm(edit({ baseUrl }), SAVED).errors.base_url, baseUrl).toBeDefined();
    }
  });

  it("数值越界或格式错误时给出范围", () => {
    for (const [key, value] of [["poll_interval_ms", "9"], ["batch_size", "1.5"], ["stall_timeout_ms", ""]] as const) {
      const form = settingsToForm(SAVED);
      form.numbers[key] = value;
      expect(parseForm(form, SAVED).errors[key], key).toMatch(/^请输入 /);
    }
  });
});

describe("保存失败分流", () => {
  const err = (status: number, code: string, data: unknown = null): ApiHttpError =>
    new ApiHttpError(status, code, "msg", data, "");

  it("区分停用确认、版本冲突、字段错误与 SAFE_MODE", () => {
    expect(classifySaveError(err(409, "E_CONFLICT", { reason: "standby_active" }))).toEqual({ kind: "confirm_disable" });
    expect(classifySaveError(err(409, "E_CONFLICT", { reason: "stale_version" }))).toEqual({ kind: "stale" });
    expect(classifySaveError(err(422, "E_INVALID_PARAM", { field: "batch_size" }))).toMatchObject({
      kind: "field",
      field: "batch_size",
    });
    expect(classifySaveError(err(503, "E_SAFE_MODE"))).toMatchObject({ kind: "other" });
    expect(describeError(err(503, "E_SAFE_MODE"))).toContain("安全模式");
    expect(describeError(new TypeError("Failed to fetch"))).toContain("无法连接 Gateway");
    // 确认后以同一内容重试
    expect(putBody(edit({ enabled: false }), true)).toMatchObject({
      config: { enabled: false },
      confirm_disable_active: true,
    });
  });
});

describe("状态与诊断文案", () => {
  it("下单暂停期间始终提示，两侧行情都异常时升级为严重", () => {
    const base = { mode: "FALLBACK_TICKFLOW", state: "ACTIVE", trade_blocked: true, since_us: 1 } as const;
    expect(standbyNotice({ ...base, source_health: "ok" })).toEqual({
      tone: "warn",
      text: "当前使用 TickFlow 备用行情，实盘下单已暂停",
    });
    expect(standbyNotice({ ...base, state: "RECOVERING", source_health: "ok" })?.text).toContain("仍暂停");
    expect(standbyNotice({ ...base, source_health: "auth_failed" })?.tone).toBe("danger");
    expect(
      standbyNotice({ mode: "PRIMARY_QMT", state: "IDLE", trade_blocked: false, since_us: null, source_health: "ok" }),
    ).toBeNull();
  });

  it("QMT 未连接时不得显示为主行情正常", () => {
    const idle = { state: "IDLE", primary_agent_id: "q1" } as FallbackStatus;
    expect(describeStatus(idle).tone).toBe("ok");
    expect(describeStatus({ ...idle, primary_agent_id: null }).label).toBe("QMT 未连接");
  });

  it("由成交额推算成交量单位", () => {
    expect(inferVolumeUnit(4_224_305_000_000, 97_200, 426_585)).toBe("手");
    expect(inferVolumeUnit(4_224_305_000_000, 97_200, 42_658_500)).toBe("股");
    expect(inferVolumeUnit(4_224_305_000_000, 97_200, 0)).toBe("无法判断");
  });
});
