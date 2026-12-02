import { describe, expect, it } from "vitest";

import { fmtUsFloat } from "./format";
import { binSamples } from "./hist";

describe("binSamples", () => {
  it("空样本 → null", () => {
    expect(binSamples([])).toBe(null);
  });

  it("等宽分箱：1..100 分 20 箱，每箱 5 个", () => {
    const samples = Array.from({ length: 100 }, (_, i) => i + 1);
    const h = binSamples(samples, 20);
    expect(h).not.toBe(null);
    expect(h!.counts).toHaveLength(20);
    expect(h!.counts.every((c) => c === 5)).toBe(true);
    expect(h!.min).toBe(1);
    expect(h!.max).toBe(100);
    expect(h!.edges).toHaveLength(21);
    expect(h!.binWidth).toBeCloseTo((100 - 1) / 20);
  });

  it("max 值落入最后一箱（右闭）", () => {
    const h = binSamples([0, 10], 10);
    expect(h!.counts.reduce((a, b) => a + b, 0)).toBe(2);
    expect(h!.counts[9]).toBe(1);
    expect(h!.counts[0]).toBe(1);
  });

  it("min==max → 1 箱", () => {
    const h = binSamples([7, 7, 7], 20);
    expect(h).not.toBe(null);
    expect(h!.counts).toEqual([3]);
    expect(h!.binWidth).toBe(0);
    expect(h!.edges).toEqual([7, 7]);
  });

  it("极差非 20 整除时边界为浮点，fmtUsFloat 可安全格式化（P0-1 回归）", () => {
    // 极差 32345-30450=1895 不能被 20 整除（1895/20=94.75），edges 必为浮点
    const samples = [30450, 32345, 31000, 30800];
    const h = binSamples(samples, 20)!;
    expect(h.edges).toHaveLength(21);
    expect(h.edges.some((e) => !Number.isSafeInteger(e))).toBe(true);
    // 渲染路径（HistChart <title>）不得抛 not a safe integer
    for (const e of h.edges) {
      expect(() => fmtUsFloat(e)).not.toThrow();
      expect(fmtUsFloat(e)).toMatch(/^\d+\.\d{3}$/);
    }
    expect(() => fmtUsFloat(h.min)).not.toThrow();
    expect(() => fmtUsFloat(h.max)).not.toThrow();
  });

  it("非均匀样本计数守恒", () => {
    const samples = [1, 1, 1, 2, 3, 50, 99, 100];
    const h = binSamples(samples, 4);
    expect(h!.counts.reduce((a, b) => a + b, 0)).toBe(samples.length);
    expect(h!.counts).toHaveLength(4);
  });
});
