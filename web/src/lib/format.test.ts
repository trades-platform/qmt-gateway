import { describe, expect, it } from "vitest";

import {
  classifyNumKey,
  DURATION_MS_KEYS,
  DURATION_US_KEYS,
  e4DefaultDp,
  e4ToInput,
  EPOCH_MS_KEYS,
  EPOCH_US_KEYS,
  fmtBp,
  fmtByKey,
  fmtDate8,
  fmtE4,
  fmtE8,
  fmtEpochMs,
  fmtEpochUs,
  fmtFloat,
  fmtMsDur,
  fmtSignedBp,
  fmtSignedE4,
  fmtTime6,
  fmtUs,
  fmtUsFloat,
  inferE4Dp,
  isEpochMsKey,
  isEpochUsKey,
  parseE4Input,
  priceDp,
  signTone,
  weekdayFromDate8,
} from "./format";

describe("fmtE4", () => {
  it("null/undefined → --", () => {
    expect(fmtE4(null)).toBe("--");
    expect(fmtE4(undefined)).toBe("--");
  });

  it("整数部分千分位 + 2 位小数", () => {
    expect(fmtE4(39820)).toBe("3.98");
    expect(fmtE4(42860000_000)).toBe("4,286,000.00");
    expect(fmtE4(16800000)).toBe("1,680.00");
    expect(fmtE4(0)).toBe("0.00");
  });

  it("负数", () => {
    expect(fmtE4(-12345)).toBe("-1.23");
    expect(fmtE4(-123456789)).toBe("-12,345.68");
    expect(fmtE4(-1)).toBe("-0.00");
  });

  it("四舍五入与进位（整数运算）", () => {
    expect(fmtE4(12345, 2)).toBe("1.23"); // 0.2345 → 0.23（5 入）
    expect(fmtE4(12355, 2)).toBe("1.24");
    expect(fmtE4(19999, 2)).toBe("2.00"); // 9999 → 进位到整数
    expect(fmtE4(-19999, 2)).toBe("-2.00");
    expect(fmtE4(99996, 2)).toBe("10.00");
  });

  it("不同小数位", () => {
    expect(fmtE4(35840, 3)).toBe("3.584");
    expect(fmtE4(35845, 3)).toBe("3.585");
    expect(fmtE4(35845, 4)).toBe("3.5845");
    expect(fmtE4(35845, 0)).toBe("4");
  });

  it("大值（安全整数上限附近）", () => {
    expect(fmtE4(90071992547409)).toBe("9,007,199,254.74");
    expect(fmtE4(Number.MAX_SAFE_INTEGER - 1)).toBe("900,719,925,474.10");
  });

  it("非安全整数抛错", () => {
    expect(() => fmtE4(1.5)).toThrow();
    expect(() => fmtE4(Number.MAX_SAFE_INTEGER + 1)).toThrow();
    expect(() => fmtE4(Number.NaN)).toThrow();
  });
});

describe("fmtBp", () => {
  it("万分比 → 百分比 2 位", () => {
    expect(fmtBp(23500)).toBe("235.00%");
    expect(fmtBp(50)).toBe("0.50%");
    expect(fmtBp(0)).toBe("0.00%");
    expect(fmtBp(-12345)).toBe("-123.45%");
  });

  it("null → --", () => {
    expect(fmtBp(null)).toBe("--");
  });
});

describe("priceDp", () => {
  it("tick ≥100 → 2；10 → 3；否则 4", () => {
    expect(priceDp(100)).toBe(2);
    expect(priceDp(1000)).toBe(2);
    expect(priceDp(10)).toBe(3);
    expect(priceDp(1)).toBe(4);
    expect(priceDp(null)).toBe(4);
  });
});

describe("fmtUs", () => {
  it("微秒 → 毫秒 3 位", () => {
    expect(fmtUs(1234)).toBe("1.234");
    expect(fmtUs(1_000_000)).toBe("1000.000");
    expect(fmtUs(999)).toBe("0.999");
    expect(fmtUs(null)).toBe("--");
  });
});

describe("fmtUsFloat", () => {
  it("整数与 fmtUs 一致", () => {
    expect(fmtUsFloat(1234)).toBe("1.234");
    expect(fmtUsFloat(0)).toBe("0.000");
    expect(fmtUsFloat(null)).toBe("--");
    expect(fmtUsFloat(undefined)).toBe("--");
  });

  it("浮点（直方图分箱边界）不抛错，3 位小数", () => {
    expect(fmtUsFloat(32.35)).toBe("0.032");
    expect(fmtUsFloat(30450.45)).toBe("30.450");
    expect(fmtUsFloat(-1234.5)).toBe("-1.234");
  });

  it("非有限值 → --", () => {
    expect(fmtUsFloat(Number.NaN)).toBe("--");
    expect(fmtUsFloat(Number.POSITIVE_INFINITY)).toBe("--");
  });
});

describe("parseE4Input / e4ToInput", () => {
  it("十进制字符串 → e4（无浮点误差）", () => {
    expect(parseE4Input("3.585")).toBe(35850);
    expect(parseE4Input("3.5845")).toBe(35845);
    expect(parseE4Input("1680")).toBe(16800000);
    expect(parseE4Input("-1.23")).toBe(-12300);
    expect(parseE4Input("0.0001")).toBe(1);
  });

  it("非法输入 → null", () => {
    expect(parseE4Input("")).toBe(null);
    expect(parseE4Input("abc")).toBe(null);
    expect(parseE4Input("1.23456")).toBe(null);
    expect(parseE4Input("1.")).toBe(null);
  });

  it("e4 → 输入框文本（去尾零）", () => {
    expect(e4ToInput(35850)).toBe("3.585");
    expect(e4ToInput(16800000)).toBe("1680");
    expect(e4ToInput(1)).toBe("0.0001");
    expect(e4ToInput(null)).toBe("");
  });
});

describe("fmtE8（dr_e8 / gugai_e8 定点）", () => {
  it("1e8 定点 → 6 位小数", () => {
    expect(fmtE8(100_000_000)).toBe("1.000000");
    expect(fmtE8(102_150_000)).toBe("1.021500");
    expect(fmtE8(0)).toBe("0.000000");
    expect(fmtE8(-50_000_000)).toBe("-0.500000");
  });

  it("整数部分千分位", () => {
    expect(fmtE8(123_456_789_012)).toBe("1,234.567890");
  });

  it("四舍五入与进位（整数运算）", () => {
    expect(fmtE8(123_456_789, 4)).toBe("1.2346");
    expect(fmtE8(199_999_999, 2)).toBe("2.00");
    expect(fmtE8(-199_999_999, 2)).toBe("-2.00");
    expect(fmtE8(150_000_000, 0)).toBe("2");
    expect(fmtE8(123_456_789, 8)).toBe("1.23456789");
  });

  it("null/undefined → --；非安全整数抛错（与 fmtE4 同契约）", () => {
    expect(fmtE8(null)).toBe("--");
    expect(fmtE8(undefined)).toBe("--");
    expect(() => fmtE8(1.5)).toThrow();
    expect(() => fmtE8(Number.MAX_SAFE_INTEGER + 1)).toThrow();
  });
});

describe("fmtSignedE4 / fmtSignedBp", () => {
  it("正数加 +，负数保留 -，零无符号", () => {
    expect(fmtSignedE4(12_345_000, 2)).toBe("+1,234.50");
    expect(fmtSignedE4(-12_345_000, 2)).toBe("-1,234.50");
    expect(fmtSignedE4(0, 2)).toBe("0.00");
    expect(fmtSignedE4(null)).toBe("--");
    expect(fmtSignedBp(17)).toBe("+0.17%");
    expect(fmtSignedBp(-250)).toBe("-2.50%");
    expect(fmtSignedBp(0)).toBe("0.00%");
    expect(fmtSignedBp(undefined)).toBe("--");
  });
});

describe("inferE4Dp（列级统一价格精度）", () => {
  it("股票 2 位 / ETF 3 位 / 4 位精度混排取最大", () => {
    expect(inferE4Dp([40_000, 41_000])).toBe(2);
    expect(inferE4Dp([35_840])).toBe(3);
    expect(inferE4Dp([35_845])).toBe(4);
    expect(inferE4Dp([40_000, 35_840])).toBe(3);
    expect(inferE4Dp([40_000, 35_840, 35_845])).toBe(4);
  });

  it("跳过 null / 非安全整数；空集合返回 minDp", () => {
    expect(inferE4Dp([null, undefined, 1.5, 40_000])).toBe(2);
    expect(inferE4Dp([])).toBe(2);
    expect(inferE4Dp([40_000], 4)).toBe(4);
  });
});

describe("fmtEpochMs / fmtEpochUs（固定 +08:00 北京时间）", () => {
  // 2026-06-15T16:30:05.123Z → 北京 2026-06-16 00:30:05.123（跨 UTC 午夜）
  const MS = Date.UTC(2026, 5, 15, 16, 30, 5, 123);

  it("与宿主时区无关的 UTC+8 输出（跨日边界）", () => {
    expect(MS).toBe(1_781_541_005_123);
    expect(fmtEpochMs(MS)).toBe("2026-06-16 00:30:05.123");
    expect(fmtEpochMs(MS, "date")).toBe("2026-06-16");
    expect(fmtEpochMs(MS, "datetime_hm")).toBe("2026-06-16 00:30");
    expect(fmtEpochMs(MS, "datetime")).toBe("2026-06-16 00:30:05");
    expect(fmtEpochMs(MS, "time")).toBe("00:30:05");
    expect(fmtEpochMs(MS, "time_ms")).toBe("00:30:05.123");
  });

  it("微秒按毫秒向下取整", () => {
    expect(fmtEpochUs(MS * 1000 + 999)).toBe("2026-06-16 00:30:05.123");
    expect(fmtEpochUs(1_796_390_000_000_000, "datetime")).toBe("2026-12-04 21:13:20");
  });

  it("0 / 负数 / null / NaN / ∞ → --，绝不输出 1970-01-01", () => {
    for (const v of [0, -1, null, undefined, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(fmtEpochMs(v)).toBe("--");
      expect(fmtEpochUs(v)).toBe("--");
    }
  });

  it("超出 Date 范围 → --", () => {
    expect(fmtEpochMs(9e15)).toBe("--");
  });
});

describe("fmtDate8 / fmtTime6 / weekdayFromDate8", () => {
  it("8 位日期 → YYYY-MM-DD；其他格式原样；空 → --", () => {
    expect(fmtDate8("20260615")).toBe("2026-06-15");
    expect(fmtDate8(20260615)).toBe("2026-06-15");
    expect(fmtDate8("2026-06-15")).toBe("2026-06-15");
    expect(fmtDate8("")).toBe("--");
    expect(fmtDate8(null)).toBe("--");
  });

  it("5/6 位时间补零；8/9 位带毫秒；含冒号透传", () => {
    expect(fmtTime6("93005")).toBe("09:30:05");
    expect(fmtTime6("093005")).toBe("09:30:05");
    expect(fmtTime6(93005)).toBe("09:30:05");
    expect(fmtTime6("093005123")).toBe("09:30:05.123");
    expect(fmtTime6("93005123")).toBe("09:30:05.123");
    expect(fmtTime6("09:30:05")).toBe("09:30:05");
    expect(fmtTime6(undefined)).toBe("--");
  });

  it("星期一至星期日（Date.UTC，不依赖本地时区）", () => {
    const week = ["20260615", "20260616", "20260617", "20260618", "20260619", "20260620", "20260621"].map(weekdayFromDate8);
    expect(week).toEqual(["周一", "周二", "周三", "周四", "周五", "周六", "周日"]);
    expect(weekdayFromDate8("20261204")).toBe("周五");
    expect(weekdayFromDate8("20260230")).toBe("--");
    expect(weekdayFromDate8("2026-06-15")).toBe("--");
  });
});

describe("数值键分类（epoch vs duration）", () => {
  it("白名单互斥", () => {
    for (const k of EPOCH_US_KEYS) expect(DURATION_US_KEYS.has(k)).toBe(false);
    for (const k of EPOCH_MS_KEYS) expect(DURATION_MS_KEYS.has(k)).toBe(false);
  });

  it("显式白名单优先", () => {
    expect(classifyNumKey("obs_us")).toBe("us-epoch");
    expect(classifyNumKey("boot_us")).toBe("us-epoch");
    expect(classifyNumKey("t_recv_us")).toBe("us-epoch");
    expect(classifyNumKey("latency_us")).toBe("us-dur");
    // 启动同步退订耗时：即便数值巨大也按耗时
    expect(classifyNumKey("boot_inline_unsub_us", 2_000_000_000_000_000)).toBe("us-dur");
    expect(classifyNumKey("exch_ts_ms")).toBe("ms-epoch");
    expect(classifyNumKey("quote_age_ms")).toBe("ms-dur");
    expect(classifyNumKey("price_e4")).toBe("e4");
    expect(classifyNumKey("dr_e8")).toBe("e8");
    expect(classifyNumKey("maintenance_ratio_bp")).toBe("bp");
    expect(classifyNumKey("total_qty")).toBe("int");
  });

  it("未登记 *_us / *_ms 键按量级兜底", () => {
    expect(isEpochUsKey("foo_us", 1_796_390_000_000_000)).toBe(true);
    expect(isEpochUsKey("foo_us", 1234)).toBe(false);
    expect(classifyNumKey("foo_us", 1234)).toBe("us-dur");
    expect(isEpochMsKey("bar_ms", 1_796_390_000_000)).toBe(true);
    expect(classifyNumKey("bar_ms", 500)).toBe("ms-dur");
  });

  it("金额类 *_e4 → 2 位，价格类 → 4 位", () => {
    expect(e4DefaultDp("total_asset_e4")).toBe(2);
    expect(e4DefaultDp("commission_e4")).toBe(2);
    expect(e4DefaultDp("price_e4")).toBe(4);
  });
});

describe("fmtByKey（Bug B 回归：未登记字段兜底格式化）", () => {
  it("epoch 微秒不再被当成耗时输出 1,796,390,000,000.000", () => {
    const s = fmtByKey("obs_us", 1_796_390_000_000_000);
    expect(s).toBe("2026-12-04 21:13:20.000");
    expect(s).not.toContain("1,796,390");
  });

  it("dr_e8 不再被 fmtInt 成 100,000,000", () => {
    expect(fmtByKey("dr_e8", 100_000_000)).toBe("1.000000");
  });

  it("耗时 / 时刻 / 金额 / 万分比 / 整数", () => {
    expect(fmtByKey("latency_us", 1234)).toBe("1.234 ms");
    expect(fmtByKey("exch_ts_ms", 0)).toBe("--");
    expect(fmtByKey("first_t_ms", 1_781_541_005_123)).toBe("2026-06-16 00:30:05");
    expect(fmtByKey("quote_age_ms", 15)).toBe("15 ms");
    expect(fmtByKey("price_e4", 35_845)).toBe("3.5845");
    expect(fmtByKey("total_asset_e4", 12_345_678)).toBe("1,234.57");
    expect(fmtByKey("max_cash_ratio_bp", 5000)).toBe("50.00%");
    expect(fmtByKey("aseq_at", 1_234_567)).toBe("1,234,567");
  });

  it("Agent 浮点诊断字段不击穿整页（不抛错）", () => {
    expect(fmtByKey("weird_e4", 1.5)).toBe("1.5");
    expect(fmtByKey("pump_jitter_p99_ms", 1.234)).toBe("1.23 ms");
    expect(fmtByKey("x", Number.NaN)).toBe("--");
  });
});

describe("fmtFloat / fmtMsDur / signTone", () => {
  it("fmtFloat：去尾零 + 千分位", () => {
    expect(fmtFloat(1234.5)).toBe("1,234.5");
    expect(fmtFloat(3.58, 2)).toBe("3.58");
    expect(fmtFloat(-0.125, 2)).toBe("-0.13");
    expect(fmtFloat(42)).toBe("42");
    expect(fmtFloat(null)).toBe("--");
  });

  it("fmtFloat：dp=0 不得把整数部分的 0 当尾零截掉", () => {
    expect(fmtFloat(1000.4, 0)).toBe("1,000");
    expect(fmtFloat(100.0001, 0)).toBe("100");
    expect(fmtFloat(2500.5, 0)).toBe("2,501");
  });

  it("fmtFloat：仅去小数部分尾零（含整零小数）", () => {
    expect(fmtFloat(100.0001, 2)).toBe("100");
    expect(fmtFloat(10.05, 4)).toBe("10.05");
    expect(fmtFloat(1000.4, 4)).toBe("1,000.4");
  });

  it("fmtFloat：舍入后为零的负数输出 0（无 -0 / -NaN）", () => {
    expect(fmtFloat(-0.4, 0)).toBe("0");
    expect(fmtFloat(-0.00001, 4)).toBe("0");
    expect(fmtFloat(-0.00006, 4)).toBe("-0.0001");
  });

  it("fmtFloat：|v| ≥ 1e21（DBL_MAX 哨兵）走科学计数法，绝不显示为 1,000 / 10", () => {
    expect(fmtFloat(1e30, 4)).toBe("1.0000e+30");
    expect(fmtFloat(1e100, 4)).toBe("1.0000e+100");
    expect(fmtFloat(-1.7976931348623157e308)).toBe("-1.7977e+308");
    expect(fmtFloat(1e30, 12)).toBe("1.000000e+30");
    expect(fmtFloat(1e20 + 0.5, 2)).toBe("100,000,000,000,000,000,000");
  });

  it("fmtMsDur：整数千分位 / 浮点 2 位", () => {
    expect(fmtMsDur(1500)).toBe("1,500 ms");
    expect(fmtMsDur(30.456)).toBe("30.46 ms");
    expect(fmtMsDur(null)).toBe("--");
  });

  it("signTone：>0 up（红），<0 down（绿），0/null 不着色", () => {
    expect(signTone(1)).toBe("up");
    expect(signTone(-1)).toBe("down");
    expect(signTone(0)).toBeUndefined();
    expect(signTone(null)).toBeUndefined();
  });
});
