import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { RestoreStatusResp } from "../../api/restore";
import { computeRestoreBlockers, RestoreView } from "./RestorePage";

const NOOP = (): void => undefined;

const LOCKED_STATUS: RestoreStatusResp = {
  restore_pending: true,
  batch_id: "eod-20261222-abcd",
  batch_mismatch: false,
  batch_mismatch_reason: null,
  actual_global_paused: true,
  actual_global_reason: "RESTORE_PENDING",
  restore_prev_global: { paused: false, reason: null },
  restore_target_global: { batch_id: "eod-20261222-abcd", paused: true, reason: "emergency_halt" },
  self_audit_ok: true,
  self_audit_errors: [],
  unreconciled_accounts: ["acc_a"],
  unresolved_orphans_count: 1,
  open_items_count: 2,
  open_intents_count: 1,
  can_unlock: false,
  items: [
    {
      id: "OP:op-1",
      batch_id: "eod-20261222-abcd",
      kind: "OP",
      item_key: "op-1",
      ord: 1,
      state: "OPEN",
      detail: { op: "pause", params: { scope: "GLOBAL", scope_id: "*", reason: "emergency_halt" } },
      actor: null,
      note: null,
      updated_us: 1,
    },
    {
      id: "CREDENTIAL:s_ext",
      batch_id: "eod-20261222-abcd",
      kind: "CREDENTIAL",
      item_key: "s_ext",
      ord: 1,
      state: "OPEN",
      detail: { sid: "s_ext", kind: "external_host" },
      actor: null,
      note: null,
      updated_us: 1,
    },
  ],
  intents: [
    {
      strategy_id: "s_ext",
      client_order_id: "cid-1",
      seq_epoch: "ep-1",
      account_id: "acc_a",
      symbol: "600519.SH",
      side: "BUY",
      qty: 100,
      price_e4: 100000,
      state: "OPEN",
      actor: null,
      note: null,
      created_us: 1,
      resolved_us: null,
    },
  ],
};

describe("RestorePage 恢复核对清单与 R3 规则 ① 渲染测试 (B10)", () => {
  it("计算全部解锁阻塞项，展示 REDO/SKIP/REISSUE、目标 GLOBAL 预览并禁用解锁按钮", () => {
    const blockers = computeRestoreBlockers(LOCKED_STATUS);
    expect(blockers.length).toBe(4);
    expect(blockers.some((b) => b.includes("acc_a"))).toBe(true);
    expect(blockers.some((b) => b.includes("ORPHAN"))).toBe(true);

    const html = renderToStaticMarkup(
      <RestoreView
        status={LOCKED_STATUS}
        safeMode={false}
        loading={false}
        busyId={null}
        error={null}
        reissuedSecret={{ sid: "s_ext", version: 2, secret: "REISSUED_SECRET_XYZ" }}
        onDismissSecret={NOOP}
        onRefresh={NOOP}
        onResolveItem={NOOP}
        onResolveIntent={NOOP}
        onUnlock={NOOP}
      />,
    );
    expect(html).toContain("eod-20261222-abcd");
    expect(html).toContain("保持暂停 (emergency_halt)");
    expect(html).toContain("REDO");
    expect(html).toContain("SKIP");
    expect(html).toContain("REISSUE");
    expect(html).toContain("NOT_SENT");
    expect(html).toContain("ACCOUNTED");
    expect(html).toContain("RESTORE-OK");
    expect(html).toContain("REISSUED_SECRET_XYZ");
    expect(html).toContain('disabled="">解除恢复锁</button>');
  });

  it("所有门控清零后 computeRestoreBlockers 返回空数组", () => {
    const ready: RestoreStatusResp = {
      ...LOCKED_STATUS,
      unreconciled_accounts: [],
      unresolved_orphans_count: 0,
      open_items_count: 0,
      open_intents_count: 0,
      can_unlock: true,
      items: [],
      intents: [],
    };
    expect(computeRestoreBlockers(ready)).toEqual([]);
  });
});
