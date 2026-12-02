/* 直方图等宽分箱（§7.6）：[min,max] 等宽 20 箱；min==max → 1 箱。 */

export interface Histogram {
  min: number;
  max: number;
  binWidth: number;
  counts: number[];
  /** 长度 = counts.length + 1 */
  edges: number[];
}

export function binSamples(samples: readonly number[], binCount = 20): Histogram | null {
  if (samples.length === 0) return null;
  let min = samples[0]!;
  let max = samples[0]!;
  for (const s of samples) {
    if (s < min) min = s;
    if (s > max) max = s;
  }
  if (min === max) {
    return { min, max, binWidth: 0, counts: [samples.length], edges: [min, max] };
  }
  const n = Math.max(1, Math.trunc(binCount));
  const w = (max - min) / n;
  const counts = new Array<number>(n).fill(0);
  for (const s of samples) {
    let idx = Math.floor((s - min) / w);
    if (idx >= n) idx = n - 1;
    if (idx < 0) idx = 0;
    counts[idx]! += 1;
  }
  const edges = Array.from({ length: n + 1 }, (_, i) => min + w * i);
  return { min, max, binWidth: w, counts, edges };
}
