import { describe, expect, it } from "vitest";

import type { AlertView } from "../api/types";
import {
  advanceSeen,
  alertCountLabel,
  alertKeys,
  alertPanelReduce,
  alertRank,
  alertTone,
  effectiveSeen,
  fmtAlertTime,
  headlineAlert,
  latestTsUs,
  parseSeen,
  seenStorageKey,
  unseenAlerts,
  worstTone,
} from "./alerts";

function al(level: string, ts_us: number, code = `C${ts_us}`): AlertView {
  return { ts_us, code, level, msg: `${level} ${code}`, data: null };
}

describe("alertRank / alertTone", () => {
  it("CRITICAL/ERROR → danger，且 CRITICAL 高于 ERROR", () => {
    expect(alertRank("CRITICAL")).toBeGreaterThan(alertRank("ERROR"));
    expect(alertTone("CRITICAL")).toBe("danger");
    expect(alertTone("ERROR")).toBe("danger");
  });

  it("WARNING/warn/空白包裹 → warn（大小写/空白不敏感）", () => {
    for (const lv of ["WARNING", "warn", " Warning "]) expect(alertTone(lv)).toBe("warn");
  });

  it("INFO/DEBUG/空串/未知 → muted", () => {
    for (const lv of ["INFO", "DEBUG", "", "FOO"]) {
      expect(alertRank(lv)).toBe(0);
      expect(alertTone(lv)).toBe("muted");
    }
  });
});

describe("worstTone", () => {
  it("空 → muted；取最严重", () => {
    expect(worstTone([])).toBe("muted");
    expect(worstTone([al("INFO", 1), al("WARNING", 2)])).toBe("warn");
    expect(worstTone([al("WARNING", 1), al("CRITICAL", 2), al("INFO", 3)])).toBe("danger");
  });
});

describe("headlineAlert", () => {
  it("空 → null", () => {
    expect(headlineAlert([])).toBeNull();
  });

  it("严重度优先于新旧", () => {
    const old = al("ERROR", 1, "OLD_ERR");
    expect(headlineAlert([al("WARNING", 9), old, al("INFO", 10)])).toBe(old);
  });

  it("同级取 ts_us 最大；同级同时间取先出现者", () => {
    const a = al("ERROR", 5, "A");
    const b = al("ERROR", 7, "B");
    const c = al("ERROR", 7, "C");
    expect(headlineAlert([a, b, c])).toBe(b);
  });
});

describe("unseenAlerts / latestTsUs", () => {
  const xs = [al("ERROR", 30), al("WARNING", 20), al("INFO", 10)];

  it("seenUs=null → 全量且为新数组", () => {
    const r = unseenAlerts(xs, null);
    expect(r).toEqual(xs);
    expect(r).not.toBe(xs);
  });

  it("仅返回 ts_us > seenUs，保持顺序", () => {
    expect(unseenAlerts(xs, 10).map((a) => a.ts_us)).toEqual([30, 20]);
    expect(unseenAlerts(xs, 30)).toEqual([]);
  });

  it("latestTsUs：空 → null；否则最大值", () => {
    expect(latestTsUs([])).toBeNull();
    expect(latestTsUs([al("INFO", 20), al("INFO", 30), al("INFO", 10)])).toBe(30);
  });
});

describe("alertCountLabel", () => {
  it("< 20 原样；≥ 20 → 20+", () => {
    expect(alertCountLabel(3)).toBe("3");
    expect(alertCountLabel(20)).toBe("20+");
    expect(alertCountLabel(25)).toBe("20+");
  });
});

describe("fmtAlertTime", () => {
  it("固定 +08:00 MM-DD HH:MM:SS", () => {
    expect(fmtAlertTime(1764639000500000)).toBe("12-02 09:30:00");
    expect(fmtAlertTime(1767196799000000)).toBe("12-31 23:59:59");
  });

  it("非有限值 → --", () => {
    expect(fmtAlertTime(Number.NaN)).toBe("--");
    expect(fmtAlertTime(Number.POSITIVE_INFINITY)).toBe("--");
  });

  it("有限但超出 Date 范围 → --（而非 NaN-NaN）", () => {
    expect(fmtAlertTime(8.64e18)).toBe("--");
    expect(fmtAlertTime(-9e18)).toBe("--");
    expect(fmtAlertTime(Number.MAX_VALUE)).toBe("--");
  });
});

describe("已读水位：实例隔离 / 解析 / 自愈", () => {
  it("storage key 按 db_uuid 隔离", () => {
    expect(seenStorageKey("u-1")).toBe("qgw.alerts.seen_us.u-1");
    expect(seenStorageKey("u-1")).not.toBe(seenStorageKey("u-2"));
  });

  it("parseSeen：null/空白/非安全整数/≤0 → null", () => {
    for (const raw of [null, "", "   ", "0", "-5", "1.5", "abc", "9007199254740993", "Infinity"]) {
      expect(parseSeen(raw)).toBeNull();
    }
    expect(parseSeen("1764639000500000")).toBe(1764639000500000);
    expect(parseSeen(" 42 ")).toBe(42);
  });

  it("水位超前于 server_us → 失效（null）；否则原样", () => {
    expect(effectiveSeen(2_000, 1_000)).toBeNull();
    expect(effectiveSeen(1_000, 1_000)).toBe(1_000);
    expect(effectiveSeen(500, 1_000)).toBe(500);
    expect(effectiveSeen(null, 1_000)).toBeNull();
    expect(effectiveSeen(2_000, Number.NaN)).toBe(2_000);
  });

  it("advanceSeen 只增不减", () => {
    expect(advanceSeen([al("INFO", 20), al("INFO", 30)], 10)).toBe(30);
    expect(advanceSeen([al("INFO", 20)], 30)).toBe(30);
    expect(advanceSeen([], 30)).toBe(30);
    expect(advanceSeen([], null)).toBeNull();
  });
});

describe("alertPanelReduce", () => {
  const closed = { open: false, seenUs: 10, openBaseline: null };

  it("开窗：推进水位到最新，基线取开窗前水位", () => {
    expect(alertPanelReduce(closed, "toggle", [al("ERROR", 30), al("INFO", 20)])).toEqual({
      open: true,
      seenUs: 30,
      openBaseline: 10,
    });
  });

  it("开窗期间到达的新告警：按钮/Esc/外部点击关窗时一并标为已读", () => {
    const opened = alertPanelReduce(closed, "toggle", [al("ERROR", 30)]);
    const polled = [al("CRITICAL", 40), al("ERROR", 30)];
    for (const action of ["toggle", "close"] as const) {
      const next = alertPanelReduce(opened, action, polled);
      expect(next.open).toBe(false);
      expect(next.seenUs).toBe(40);
      expect(unseenAlerts(polled, next.seenUs)).toEqual([]);
    }
  });

  it("未开窗时 close 为空操作", () => {
    expect(alertPanelReduce(closed, "close", [al("ERROR", 99)])).toBe(closed);
  });
});

describe("alertKeys", () => {
  it("不含数组下标：顶部插入新告警不改变既有行 key", () => {
    const xs = [al("ERROR", 30, "X"), al("WARNING", 20, "Y")];
    const withNew = [al("CRITICAL", 40, "Z"), ...xs];
    expect(alertKeys(withNew).slice(1)).toEqual(alertKeys(xs));
    expect(alertKeys(xs)).toEqual(["30:X", "20:Y"]);
  });

  it("同 (ts_us, code) 重复 → 局部序号去重", () => {
    const keys = alertKeys([al("ERROR", 30, "X"), al("ERROR", 30, "X"), al("INFO", 30, "Y")]);
    expect(keys).toEqual(["30:X", "30:X#1", "30:Y"]);
    expect(new Set(keys).size).toBe(keys.length);
  });
});
