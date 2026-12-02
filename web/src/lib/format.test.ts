import { describe, expect, it } from "vitest";

import { e4ToInput, fmtBp, fmtE4, fmtUs, fmtUsFloat, parseE4Input, priceDp } from "./format";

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
