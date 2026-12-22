import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { AccountAllocationsResp } from "../../api/allocations";
import { AllocActionDialog } from "./AllocationDialogs";
import { AllocationsView } from "./AllocationsPage";

const NOOP = (): void => undefined;

const SAMPLE_ALLOC: AccountAllocationsResp = {
  account_id: "acc_s",
  enabled: true,
  state: "ACTIVE",
  account_day: "20261222",
  config_rev: 2,
  members_version: 3,
  fee_ver: 1,
  owners: [
    {
      owner: "s1",
      state: "ACTIVE",
      trade_suspended: false,
      version: 4,
      cash_e4: 500_000_000,
      reserved_cash_e4: 100_000_000,
      free_cash_e4: 400_000_000,
      unrealized_pnl_e4: 8_000_000,
      pnl_stale: false,
      positions: [
        {
          symbol: "600519.SH",
          total_qty: 400,
          sellable_qty: 300,
          reserved_sell_qty: 100,
          free_sellable_qty: 200,
          cost_e4: 40_000_000,
          last_px_e4: 120_000,
          unrealized_pnl_e4: 8_000_000,
          pnl_stale: false,
        },
      ],
    },
    {
      owner: "s2",
      state: "RETIRED",
      trade_suspended: true,
      version: 2,
      cash_e4: -50_000,
      reserved_cash_e4: 0,
      free_cash_e4: -50_000,
      unrealized_pnl_e4: null,
      pnl_stale: true,
      positions: [
        {
          symbol: "000001.SZ",
          total_qty: 100,
          sellable_qty: 100,
          reserved_sell_qty: 0,
          free_sellable_qty: 100,
          cost_e4: 1_000_000,
          last_px_e4: null,
          unrealized_pnl_e4: null,
          pnl_stale: true,
        },
      ],
    },
  ],
  unassigned: {
    owner: "UNASSIGNED",
    cash_e4: 500_000_000,
    positions: [{ symbol: "600519.SH", total_qty: 600, sellable_qty: 600, locked_qty: 0, last_px_e4: 120_000, pnl_stale: false }],
  },
  deficits: [{ owner: "s2", kind: "cash", symbol: null, value: -50_000 }],
  freezes: [
    { symbol: "*", reason: "DRIFT", side: "BOTH", ts_us: 1 },
    { symbol: "600519.SH", reason: "SETTLE_CONFLICT", side: "SELL", ts_us: 2 },
  ],
};

describe("AllocationsPage 与确认弹窗测试 (B10)", () => {
  it("展示 UNASSIGNED、独立隔离负账缺口、按原因解冻清单、RETIRED/suspended 与 stale 浮盈标记", () => {
    const html = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={SAMPLE_ALLOC}
        feeSchedules={[{ fee_ver: 1, params: { commission_ppm: 250, min_commission_e4: 50000, stamp_duty_ppm: 500, transfer_fee_ppm: 10 } }]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(html).toContain("UNASSIGNED 未分配公共池");
    expect(html).toContain("负账缺口（独立隔离");
    expect(html).toContain("-5.00");
    expect(html).toContain("解冻 (DRIFT)");
    expect(html).toContain("解冻 (SETTLE_CONFLICT)");
    expect(html).toContain("RETIRED");
    expect(html).toContain("suspended");
    expect(html).toContain("stale");
    expect(html).toContain("800.00");
  });

  it("AllocActionDialog 要求 confirm_account_id 二次确认并在未确认前禁用提交按钮，同时展示阻塞错误", () => {
    const html = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="unfreeze"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        preset={{ symbol: "*", reason: "DRIFT" }}
        initialError="冲突 (E_CONFLICT): cannot unfreeze while non-terminal orders exist"
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(html).toContain("按原因显式解冻 (UNFREEZE)");
    expect(html).toContain("acc_s");
    expect(html).toContain("cannot unfreeze while non-terminal orders exist");
    expect(html).toContain('disabled="">确认执行</button>');
  });
});
