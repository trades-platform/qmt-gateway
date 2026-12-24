import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { AccountAllocationsResp, AllocOwnerView, CreditPreflightResp } from "../../api/allocations";
import { AllocActionDialog } from "./AllocationDialogs";
import { AllocationsView } from "./AllocationsPage";
import { CreditEnableWizard } from "./CreditEnableWizard";
import {
  bpToPctLabel,
  buildCreditCapsPayload,
  buildOwnerSelectOptions,
  computeBatchTargetPlan,
  computePositionMarketValueE4,
  computeTotalCostE4,
  CREDIT_ENABLE_ACK_BROKER,
  CREDIT_ENABLE_ACK_TEST,
  e4ToYuanInput,
  executeBatchTransfers,
  formatFeeScheduleOption,
  initCreditCapDrafts,
  maintRatioLabel,
  maintRatioTone,
  ppmToWanLabel,
  resolveCreditThresholds,
  signedYuanToE4,
  summarizeUnassignedPositions,
  sumPositiveOwnerCashE4,
  wanToPpm,
  yuanToE4,
} from "./helpers";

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
    expect(html).toContain("未归属余量（手工持仓 / 新入金，策略不可动用）");
    expect(html).toContain("未归属空闲资金（元）");
    expect(html).toContain("成员正权益现金合计（元）");
    expect(html).toContain("可手工动用 / 银证转出上限");
    expect(html).toContain("触发 DRIFT 冻结");
    expect(html).toContain("批量设置目标金额");
    // 正向认领 Σ max(0, owner.cash_e4) = 50,000.00（绝不扣除 s2 的 -5.00 负账缺口！）
    expect(html).toContain("成员正权益现金合计（元）</span><strong class=\"b10-alloc-tile-val mono\">50,000.00</strong>");
    expect(html).toContain("账户现金守恒合计 100,000.00 元");
    expect(html).toContain("1 只");
    expect(html).toContain("7,200.00"); // 600 * 120_000 e4 = 72_000_000 e4 = 7,200.00 元
    expect(html).toContain("b10-table-scroll");
    expect(html).toContain("总持仓（股）");
    expect(html).toContain("今日锁定（股）");
    expect(html).toContain("参考市值（元）");
    expect(html).not.toContain("total=600 · sellable=600");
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

  it("yuanToE4 / e4ToYuanInput 纯字符串精确转换（无浮点误差，拒绝非法与溢出输入）", () => {
    expect(yuanToE4("0")).toBe(0);
    expect(yuanToE4("0.1")).toBe(1000);
    expect(yuanToE4("19.99")).toBe(199_900);
    expect(yuanToE4("100000.0001")).toBe(1_000_000_001);
    expect(yuanToE4("  200000.5  ")).toBe(2_000_005_000);

    expect(yuanToE4("1.23456")).toBeNull();
    expect(yuanToE4("1e5")).toBeNull();
    expect(yuanToE4("-1")).toBeNull();
    expect(yuanToE4("NaN")).toBeNull();
    expect(yuanToE4("")).toBeNull();
    expect(yuanToE4("900719925475")).toBeNull(); // > MAX_SAFE_INTEGER after * 10000

    expect(e4ToYuanInput(0)).toBe("0");
    expect(e4ToYuanInput(1000)).toBe("0.1");
    expect(e4ToYuanInput(199_900)).toBe("19.99");
    expect(e4ToYuanInput(1_000_000_001)).toBe("100000.0001");
    expect(e4ToYuanInput(-50_000)).toBe("-5");

    expect(computeTotalCostE4(100_000, 400)).toBe(40_000_000);
    expect(computeTotalCostE4(Number.MAX_SAFE_INTEGER, 2)).toBeNull();
  });

  it("computeBatchTargetPlan 正确计算划入/划回/跳过、阻断超上限与占用划回、忽略负账与 RETIRED 成员", () => {
    const owners: AllocOwnerView[] = [
      { ...SAMPLE_ALLOC.owners[0]!, owner: "s1", state: "ACTIVE", cash_e4: 500_000_000, reserved_cash_e4: 100_000_000, free_cash_e4: 400_000_000 },
      { ...SAMPLE_ALLOC.owners[0]!, owner: "s3", state: "ACTIVE", cash_e4: 100_000_000, reserved_cash_e4: 0, free_cash_e4: 100_000_000 },
      { ...SAMPLE_ALLOC.owners[1]!, owner: "s2", state: "RETIRED", cash_e4: -50_000, free_cash_e4: -50_000 },
    ];
    // 正向认领不扣除 s2 负账
    expect(sumPositiveOwnerCashE4(owners)).toBe(600_000_000);

    // 正常组合：s1 划回 30000 元 (300_000_000)，s3 划入 60000 元 (600_000_000)，净划出 30000 <= U_cash (40000)
    // 顺序必须先划回 s1 再划入 s3！
    const okPlan = computeBatchTargetPlan(owners, { s1: "20000", s3: "70000" }, 400_000_000);
    expect(okPlan.canExecute).toBe(true);
    expect(okPlan.exceedsUnassigned).toBe(false);
    expect(okPlan.totalClawbackE4).toBe(300_000_000);
    expect(okPlan.totalDrawE4).toBe(600_000_000);
    expect(okPlan.netDrawE4).toBe(300_000_000);
    expect(okPlan.orderedTransfers.map((t) => `${t.fromOwner}->${t.toOwner}:${t.amountE4}`)).toEqual([
      "s1->UNASSIGNED:300000000",
      "UNASSIGNED->s3:600000000",
    ]);

    // 留空与目标等于当前值均跳过
    const skipPlan = computeBatchTargetPlan(owners, { s1: "", s3: "10000" }, 400_000_000);
    expect(skipPlan.orderedTransfers).toEqual([]);
    expect(skipPlan.canExecute).toBe(false);

    // 净划出超 U_cash 阻断
    const overCap = computeBatchTargetPlan(owners, { s3: "60000" }, 400_000_000);
    expect(overCap.exceedsUnassigned).toBe(true);
    expect(overCap.canExecute).toBe(false);

    // 划回超过 free_cash_e4（s1 有 10000 元挂单占用，试图设为 0 需划回 50000 > free 40000）阻断
    const overFree = computeBatchTargetPlan(owners, { s1: "0" }, 400_000_000);
    expect(overFree.hasRowError).toBe(true);
    expect(overFree.rows[0]!.error).toContain("挂单占用不可划回");
    expect(overFree.canExecute).toBe(false);
  });

  it("executeBatchTransfers 顺序执行并在重试时绝不重复提交已成功行", async () => {
    const transfers = [
      { owner: "s1", fromOwner: "UNASSIGNED", toOwner: "s1", amountE4: 100_000_000, deltaE4: 100_000_000 },
      { owner: "s3", fromOwner: "UNASSIGNED", toOwner: "s3", amountE4: 200_000_000, deltaE4: 200_000_000 },
    ];
    let seq = 0;
    const calls: string[] = [];
    const run1 = await executeBatchTransfers(transfers, {}, {
      makeRequestId: (o) => `req-${o}-${++seq}`,
      submitOne: async (item, reqId) => {
        calls.push(`${item.owner}:${reqId}`);
        if (item.owner === "s3") throw new Error("temporary conflict");
      },
      formatError: (e) => (e instanceof Error ? e.message : String(e)),
    });
    expect(run1.succeededNow).toBe(1);
    expect(run1.failedOwners).toEqual(["s3"]);
    expect(run1.results.s1?.status).toBe("succeeded");
    expect(run1.results.s3?.status).toBe("failed");

    // 重试：仅执行失败行 s3，生成新 request_id，绝不重发 s1
    const run2 = await executeBatchTransfers(transfers, run1.results, {
      makeRequestId: (o) => `req-${o}-${++seq}`,
      submitOne: async (item, reqId) => {
        calls.push(`${item.owner}:${reqId}`);
      },
      formatError: (e) => String(e),
    });
    expect(run2.attempted).toBe(1);
    expect(run2.failedOwners).toEqual([]);
    expect(run2.results.s3?.status).toBe("succeeded");
    expect(calls).toEqual(["s1:req-s1-1", "s3:req-s3-2", "s3:req-s3-3"]);
  });

  it("单笔划拨与批量目标金额弹窗渲染成员下拉、元输入与非原子顺序提示", () => {
    const opts = buildOwnerSelectOptions(SAMPLE_ALLOC.owners);
    expect(opts.map((o) => o.value)).toEqual(["UNASSIGNED", "s1", "s2"]);

    const transferHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="transfer"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(transferHtml).toContain('aria-label="转出方"');
    expect(transferHtml).toContain('aria-label="转入方"');
    expect(transferHtml).toContain('<option value="UNASSIGNED" selected="">未归属余量（手工/新入金）</option>');
    expect(transferHtml).toContain('<option value="s1" selected="">s1</option>');
    expect(transferHtml).toContain('<option value="s2">s2（已退役）</option>');
    expect(transferHtml).toContain("<span>金额（元）</span>");

    const batchHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="batch_target"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(batchHtml).toContain("批量设置目标金额");
    expect(batchHtml).toContain("按行顺序提交（非原子，每行独立 request_id）");
    expect(batchHtml).toContain("当前可划拨上限 U_cash");
    expect(batchHtml).toContain('aria-label="s1 目标金额（元）"');
    expect(batchHtml).not.toContain('aria-label="s2 目标金额（元）"'); // RETIRED 成员不出现在批量设置表
  });

  it("wanToPpm / ppmToWanLabel / signedYuanToE4 与费率模板文案精确转换", () => {
    expect(wanToPpm("2.5")).toBe(250);
    expect(wanToPpm("0.1")).toBe(10);
    expect(wanToPpm("5")).toBe(500);
    expect(wanToPpm("0")).toBe(0);
    expect(wanToPpm("0.01")).toBe(1);
    expect(wanToPpm("1.234")).toBeNull();
    expect(wanToPpm("-1")).toBeNull();
    expect(wanToPpm("1e2")).toBeNull();
    expect(wanToPpm("NaN")).toBeNull();

    expect(ppmToWanLabel(250)).toBe("万2.5");
    expect(ppmToWanLabel(10)).toBe("万0.1");
    expect(ppmToWanLabel(500)).toBe("万5");
    expect(ppmToWanLabel(0)).toBe("0");

    expect(signedYuanToE4("1000")).toBe(10_000_000);
    expect(signedYuanToE4("-500.25")).toBe(-5_002_500);
    expect(signedYuanToE4("+0.1")).toBe(1000);
    expect(signedYuanToE4("-0")).toBe(0);
    expect(signedYuanToE4("1.23456")).toBeNull();
    expect(signedYuanToE4("1e4")).toBeNull();

    const fs = {
      fee_ver: 1,
      params: { commission_ppm: 250, min_commission_e4: 50000, stamp_duty_ppm: 500, transfer_fee_ppm: 10 },
    };
    expect(formatFeeScheduleOption(fs)).toBe("v1（佣金 万2.5 / 最低 5元 / 印花税 万5 / 过户费 万0.1）");
  });

  it("启用分账且 unassigned === null 时显式展示等待完整快照告警卡（且置顶于成员表之前）", () => {
    const html = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={{ ...SAMPLE_ALLOC, unassigned: null }}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(html).toContain("未归属余量（等待券商完整快照）");
    expect(html).toContain("尚未获取到该账户的完整资产与持仓快照");
    expect(html.indexOf("未归属余量（等待券商完整快照）")).toBeLessThan(html.indexOf("共享成员台账"));
  });

  it("费率模板、股票代码与 adjust/corp_action/unfreeze/settle_order 单位展示清晰", () => {
    const fsList = [
      {
        fee_ver: 1,
        params: { commission_ppm: 250, min_commission_e4: 50000, stamp_duty_ppm: 500, transfer_fee_ppm: 10 },
      },
    ];
    const feeHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="fee_schedule"
        alloc={SAMPLE_ALLOC}
        feeSchedules={fsList}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(feeHtml).toContain("佣金（万分之几）");
    expect(feeHtml).toContain("最低佣金（元）");
    expect(feeHtml).toContain("印花税（万分之几）");
    expect(feeHtml).toContain("过户费（万分之几）");
    expect(feeHtml).toContain("免五填 0");

    const enableHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="enable"
        alloc={SAMPLE_ALLOC}
        feeSchedules={fsList}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(enableHtml).toContain("v1（佣金 万2.5 / 最低 5元 / 印花税 万5 / 过户费 万0.1）");

    const adjustHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="adjust"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(adjustHtml).toContain("股票代码（仅调现金请留空）");
    expect(adjustHtml).toContain("如 600519.SH");
    expect(adjustHtml).toContain("现金调整（元，正增负减）");
    expect(adjustHtml).toContain("总持仓调整（股，正增负减）");

    const corpHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="corp_action"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(corpHtml).toContain("<span>股票代码</span>");
    expect(corpHtml).toContain("每股分红（元）");
    expect(corpHtml).toContain("10 送转 3 股");

    const unfreezeHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="unfreeze"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(unfreezeHtml).toContain("股票代码（整户填 *）");
    expect(unfreezeHtml).toContain("填具体代码仅解冻该标的");

    const settleHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="settle_order"
        alloc={SAMPLE_ALLOC}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(settleHtml).toContain("人工核销数量（股）");
    expect(settleHtml).toContain("人工核销金额（元）");
  });

  it("未归属持仓表格：BigInt 精确市值汇总、缺失/滞后行情展示 — + stale 标签与滚动容器", () => {
    expect(computePositionMarketValueE4(600, 120_000)).toBe(72_000_000);
    expect(computePositionMarketValueE4(100, null)).toBeNull();
    expect(computePositionMarketValueE4(Number.MAX_SAFE_INTEGER, 2)).toBeNull();

    const mixedPositions = [
      { symbol: "159518.SZ", total_qty: 1000, sellable_qty: 800, locked_qty: 200, last_px_e4: 12_350, pnl_stale: false },
      { symbol: "600519.SH", total_qty: 100, sellable_qty: 100, locked_qty: 0, last_px_e4: 15_000_000, pnl_stale: true },
      { symbol: "000001.SZ", total_qty: 500, sellable_qty: 500, locked_qty: 0, last_px_e4: null, pnl_stale: true },
    ];
    const summary = summarizeUnassignedPositions(mixedPositions);
    expect(summary).toEqual({
      count: 3,
      pricedCount: 2,
      missingPriceCount: 1,
      anyStale: true,
      totalMarketValueE4: 1_512_350_000, // 1000*12350 + 100*15000000
    });

    const html = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={{
          ...SAMPLE_ALLOC,
          unassigned: { owner: "UNASSIGNED", cash_e4: 500_000_000, positions: mixedPositions },
        }}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(html).toContain("3 只");
    expect(html).toContain("151,235.00");
    expect(html).toContain("缺失行情 1 只不计入");
    expect(html).toContain("159518.SZ");
    expect(html).toContain("1.235"); // ETF 3 位小数对齐
    expect(html).toContain("1,235.00");
    expect(html).toContain("000001.SZ");
    expect(html).toContain(">— <span"); // 缺失行情显示 — + stale Tag
    expect(html).toContain("b10-table-scroll");
    expect(html).toContain("b10-table-sticky");
  });

  it("分账页成员表、负账缺口、单笔划拨下拉与批量目标弹窗均展示 display_name（sid）", () => {
    const namedAlloc: AccountAllocationsResp = {
      ...SAMPLE_ALLOC,
      owners: [
        { ...SAMPLE_ALLOC.owners[0]!, display_name: "红利低波" },
        { ...SAMPLE_ALLOC.owners[1]!, display_name: "旧动量" },
      ],
    };
    const opts = buildOwnerSelectOptions(namedAlloc.owners);
    expect(opts).toEqual([
      { value: "UNASSIGNED", label: "未归属余量（手工/新入金）" },
      { value: "s1", label: "红利低波（s1）" },
      { value: "s2", label: "旧动量（s2）（已退役）" },
    ]);

    const pageHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={namedAlloc}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(pageHtml).toContain("红利低波（s1）");
    expect(pageHtml).toContain("旧动量（s2）");

    const xferHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="transfer"
        alloc={namedAlloc}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(xferHtml).toContain('<option value="s1" selected="">红利低波（s1）</option>');
    expect(xferHtml).toContain('<option value="s2">旧动量（s2）（已退役）</option>');

    const batchHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="batch_target"
        alloc={namedAlloc}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(batchHtml).toContain("红利低波（s1）");
  });

  it("C4b：bpToPctLabel 与四线维保色阶边界（null 显示待核实，严禁强转 0）", () => {
    expect(bpToPctLabel(15000)).toBe("150.00%");
    expect(bpToPctLabel(13050)).toBe("130.50%");
    expect(bpToPctLabel(0)).toBe("0.00%");
    expect(bpToPctLabel(null)).toBe("待核实");
    expect(bpToPctLabel(undefined)).toBe("待核实");

    expect(maintRatioTone(null)).toBe("unknown");
    expect(maintRatioTone(14999)).toBe("danger");
    expect(maintRatioTone(15000)).toBe("warn");
    expect(maintRatioTone(15999)).toBe("warn");
    expect(maintRatioTone(16000)).toBe("ok");
  });

  it("C4b：STOCK 账户不渲染任何两融面板、扩展列或融资额度选项（零回归）", () => {
    const stockHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={{ ...SAMPLE_ALLOC, credit: null }}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(stockHtml).not.toContain("两融融资共享概览");
    expect(stockHtml).not.toContain("两融阻断清单");
    expect(stockHtml).not.toContain("已分融资额度（元）");
    expect(stockHtml).not.toContain("融资合约台账");

    const stockXferHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_s"
        kind="transfer"
        alloc={{ ...SAMPLE_ALLOC, credit: null }}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(stockXferHtml).not.toContain('value="fin_limit"');
  });

  it("C4b：CREDIT 账户完整渲染概览卡片（空值待核实）、四线维保、阻断卡片、扩展成员列、合约表与融资额度划拨", () => {
    const creditAlloc: AccountAllocationsResp = {
      ...SAMPLE_ALLOC,
      account_id: "acc_credit",
      owners: [
        { ...SAMPLE_ALLOC.owners[0]!, display_name: "核心融资策略" },
        { ...SAMPLE_ALLOC.owners[1]!, display_name: "担保品策略" },
      ],
      credit: {
        stage: "S1",
        debt_owner: "s1",
        risk_rev: 7,
        caps_version: 2,
        snapshot_key: "snap-c4b-1",
        ready: true,
        lock: { kind: "ORDER", holder_order_uid: 42, admin_request_id: null, acquired_us: 100 },
        blocks: [
          {
            reason: "NO_REPAY_EXIT",
            scope_key: "*",
            severity: "TRANSIENT",
            blocked_ops: ["27"],
            evidence_key: "ev-1",
            actor: "system",
            ts_us: 101,
          },
        ],
        block_reasons: ["NO_REPAY_EXIT"],
        contracts: [
          {
            contract_key: "K-2026-01",
            owner: "s1",
            symbol: "600519.SH",
            open_day: "20261221",
            due_day: "20270621",
            state: "OPEN",
            principal_e4: 400_000_000,
            interest_e4: 1_200_000,
            fee_e4: 50_000,
            margin_bp: 10000,
            version: 1,
            last_fact_id: 3,
          },
        ],
        owners: {
          s1: {
            fin_limit_e4: 1_000_000_000,
            principal_debt_e4: 400_000_000,
            interest_e4: 1_200_000,
            fee_e4: 50_000,
            pending_net_e4: 0,
            free_limit_e4: 600_000_000,
            cover_e4: 598_750_000,
          },
          s2: {
            fin_limit_e4: 0,
            principal_debt_e4: null,
            interest_e4: null,
            fee_e4: null,
            pending_net_e4: null,
            free_limit_e4: 0,
            cover_e4: null,
          },
        },
        account: {
          fin_quota_available_e4: 1_500_000_000,
          available_margin_e4: null, // null -> 待核实
          maintenance_ratio_bp: 14500, // < 15000 -> danger 低于阻断线
        },
        unassigned: {
          u_cash_e4: 500_000_000,
          u_limit_e4: 1_000_000_000,
          u_principal_e4: 0,
          u_interest_e4: 0,
          u_fee_e4: 0,
          missing_compact_ids: [],
        },
      },
    };

    const html = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_credit"]}
        selectedAcc="acc_credit"
        onSelectAcc={NOOP}
        data={creditAlloc}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(html).toContain("两融融资共享概览");
    expect(html).toContain("S1 单主体 · 已就绪");
    expect(html).toContain("券商当前可融（元）");
    expect(html).toContain("150,000.00");
    expect(html).toContain("可用保证金（元）");
    expect(html).toContain("待核实");
    expect(html).toContain("145.00%");
    expect(html).toContain("低于阻断线");
    expect(html).toContain("风险版本 v7");
    expect(html).toContain("订单锁 #42");
    expect(html).toContain("核心融资策略（s1）");
    expect(html).toContain("两融阻断清单 (1)");
    expect(html).toContain("缺少可用还款出口（禁止融资买入）（NO_REPAY_EXIT）");
    expect(html).toContain("解除阻断");
    expect(html).toContain("已分融资额度（元）");
    expect(html).toContain("保证金覆盖（元）");
    expect(html).toContain("融资合约台账 (1)");
    expect(html).toContain("K-2026-01");
    expect(html).toContain("未结清");

    const xferHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_credit"
        kind="transfer"
        alloc={creditAlloc}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(xferHtml).toContain('<option value="fin_limit">融资额度（元）</option>');

    const unblockHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_credit"
        kind="credit_unblock"
        alloc={creditAlloc}
        feeSchedules={[]}
        preset={{ creditReason: "NO_REPAY_EXIT", creditScopeKey: "*" }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(unblockHtml).toContain("解除两融阻断 (CAS)");
    expect(unblockHtml).toContain("当前 v7");
  });

  it("E4 / Issue #46：DISABLED 的 CREDIT 账户展示「启用两融共享分账」入口（非通用 STOCK 启用），STOCK 保持原入口且通用弹窗防御非 STOCK", () => {
    const disabledCredit: AccountAllocationsResp = {
      account_id: "acc_c",
      account_type: "CREDIT",
      enabled: false,
      state: "DISABLED",
      owners: [],
      unassigned: null,
      deficits: [],
      freezes: [],
      credit: null,
    };
    const creditHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_c"]}
        selectedAcc="acc_c"
        onSelectAcc={NOOP}
        data={disabledCredit}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(creditHtml).toContain(">启用两融共享分账<");
    expect(creditHtml).not.toContain(">启用共享分账<");
    expect(creditHtml).not.toContain("暂不支持在页面启用共享分账");

    const disabledStock: AccountAllocationsResp = {
      ...disabledCredit,
      account_id: "acc_s",
      account_type: "STOCK",
    };
    const stockHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={disabledStock}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(stockHtml).toContain(">启用共享分账<");
    expect(stockHtml).not.toContain(">启用两融共享分账<");

    // 防御性校验：通用 enable 弹窗仍严格禁止非 STOCK 账户提交
    const enableDialogHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_c"
        kind="enable"
        alloc={disabledCredit}
        feeSchedules={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(enableDialogHtml).toContain("仅普通股票账户（STOCK）支持在页面启用共享分账");
  });

  it("E4：三步两融启用向导 — 预检阻断、全 BROKER 生产模式 vs TEST 受限模式及 caps 负载校验", () => {
    const basePreflight: CreditPreflightResp = {
      account_id: "acc_credit",
      account_type: "CREDIT",
      alloc_state: "DISABLED",
      broker: {
        total_debt_e4: 0,
        fin_debt_e4: 0,
        slo_debt_e4: 0,
        open_compacts: 0,
        fin_quota_max_e4: 3_000_000_000,
        fin_quota_available_e4: 2_000_000_000,
      },
      snapshot: { status: "BLOCK", reasons: ["missing_sandwich_digest"], t2_us: null, age_ms: null },
      flow: { mode: "snapshot_diff", cutoff_us: 1_797_818_400_000_000, gap: false },
      open_orders: { non_terminal: 0, unproven: 0 },
      pre_enable_external_today: { orders: 1, trades: 1, order_ids: ["EXT-1"], trade_ids: ["TR-1"] },
      suggested_caps: {
        cash_formula: { value: "available", source: "DEFAULT_CONSERVATIVE", why: "保守采用可用资金口径" },
        cash_flow_atomic: { value: false, source: "RULE", why: "snapshot_diff 模式下强制 false" },
        asset_trade_atomic: { value: false, source: "DEFAULT_CONSERVATIVE", why: "保守扣减" },
        maint_scale_verified: { value: 1.0, source: "AUTO", why: "量纲" },
        debt_includes_interest: { value: true, source: "OPERATOR", why: "含息" },
        contract_link_key: { value: "single_flight", source: "RULE", why: "单飞" },
        repay_cash_encoding: { value: "amount", source: "AUTO", why: "金额编码" },
        flow_mode: { value: "snapshot_diff", source: "RULE", why: "夹读差分" },
        flow_retention_days: { value: 30, source: "OPERATOR", why: "保留天数" },
        external_identify: { value: true, source: "OPERATOR", why: "识别外部单" },
        exclusive_broker_entry: { value: true, source: "OPERATOR", why: "独占入口" },
        recovery_retention_days: { value: 30, source: "OPERATOR", why: "恢复窗口" },
      },
      blockers: ["SNAPSHOT_NOT_VALID"],
      can_enable: false,
      existing_debt: {
        total_debt_e4: 500_150_000,
        compacts: [
          {
            compact_id: "K-OLD-1",
            symbol: "600519.SH",
            principal_e4: 300_000_000,
            interest_e4: 100_000,
            open_date: "20260601",
            due_date: "20261201",
            due_soon: true,
            overdue: true,
          },
          {
            compact_id: "K-OLD-2",
            symbol: "000001.SZ",
            principal_e4: 200_000_000,
            interest_e4: 50_000,
            open_date: "20261101",
            due_date: "20270501",
            due_soon: false,
            overdue: false,
          },
        ],
        adopt_ids: ["K-OLD-1", "K-OLD-2"],
        requires_debt_owner: true,
      },
    };

    // Step 1：存在快照阻断项（中文原因）+ 存量融资负债表 + 逾期警告 + 一键「立即全量对账」，下一步禁用
    const step1Html = renderToStaticMarkup(
      <CreditEnableWizard
        accountId="acc_credit"
        feeSchedules={[]}
        initialPreflight={basePreflight}
        initialStep={1}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(step1Html).toContain("存在 1 项阻断");
    expect(step1Html).toContain("SNAPSHOT_NOT_VALID");
    expect(step1Html).toContain("尚未完成夹读对账，请先点击「立即全量对账」");
    expect(step1Html).toContain("立即全量对账");
    expect(step1Html).toContain("存量融资负债（共 2 笔，本金合计 50,000.00 元");
    expect(step1Html).toContain("K-OLD-1");
    expect(step1Html).toContain("已逾期");
    expect(step1Html).toContain("当日启用前检测到 1 笔非网关委托、1 笔非网关成交");
    expect(step1Html).toContain('disabled="">下一步：核对能力证据</button>');

    // Step 2 & 3（全 BROKER 凭证）：生产模式，无红色测试条，有存量负债时债务主必选且显示承接确认勾选
    const okPreflight: CreditPreflightResp = {
      ...basePreflight,
      snapshot: { status: "VALID", reasons: [], t2_us: 1_797_818_400_000_000, age_ms: 50 },
      blockers: [],
      can_enable: true,
    };
    const brokerDrafts = initCreditCapDrafts({ suggested: okPreflight.suggested_caps });
    const builtBroker = buildCreditCapsPayload(brokerDrafts);
    expect(builtBroker.errors).toEqual([]);
    expect(builtBroker.hasTestEvidence).toBe(false);
    expect("credit_enabled" in builtBroker.caps).toBe(false);

    const step2BrokerHtml = renderToStaticMarkup(
      <CreditEnableWizard
        accountId="acc_credit"
        feeSchedules={[]}
        initialPreflight={okPreflight}
        initialStep={2}
        initialDrafts={brokerDrafts}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(step2BrokerHtml).toContain("声明为券商核验（生产模式）");
    expect(step2BrokerHtml).not.toContain("含测试凭证（TEST）— 受限测试模式");

    const step3BrokerHtml = renderToStaticMarkup(
      <CreditEnableWizard
        accountId="acc_credit"
        feeSchedules={[]}
        initialPreflight={okPreflight}
        initialStep={3}
        initialDrafts={brokerDrafts}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(step3BrokerHtml).toContain(CREDIT_ENABLE_ACK_BROKER);
    expect(step3BrokerHtml).toContain("存在存量负债，必选");
    expect(step3BrokerHtml).toContain("承接全部存量融资负债（共 2 笔，本金 50,000.00 元）");
    expect(step3BrokerHtml).not.toContain("测试模式新增融资额度上限（元）");

    // Step 3（含 TEST 凭证）：红色受限测试横幅 + 新增融资额度上限/有效期字段 + TEST 确认口令
    const testDrafts = {
      ...brokerDrafts,
      debt_includes_interest: { ...brokerDrafts.debt_includes_interest!, evidenceClass: "TEST" as const },
    };
    const builtTest = buildCreditCapsPayload(testDrafts, { testExpiresUs: 1_800_000_000_000_000 });
    expect(builtTest.hasTestEvidence).toBe(true);
    expect(builtTest.testFields).toEqual(["debt_includes_interest"]);

    const step3TestHtml = renderToStaticMarkup(
      <CreditEnableWizard
        accountId="acc_credit"
        feeSchedules={[]}
        initialPreflight={okPreflight}
        initialStep={3}
        initialDrafts={testDrafts}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(step3TestHtml).toContain("受限测试凭证模式（含 1 项 TEST 凭证）");
    expect(step3TestHtml).toContain("测试模式新增融资额度上限（元）");
    expect(step3TestHtml).toContain("测试模式有效期（天，1–7 天）");
    expect(step3TestHtml).toContain(CREDIT_ENABLE_ACK_TEST);

    // buildCreditCapsPayload 拦截 snapshot_diff + cash_flow_atomic=true 与空 evidence_key
    const badDrafts = {
      ...brokerDrafts,
      cash_flow_atomic: { ...brokerDrafts.cash_flow_atomic!, valueStr: "true" },
      cash_formula: { ...brokerDrafts.cash_formula!, evidenceKey: "" },
    };
    const builtBad = buildCreditCapsPayload(badDrafts);
    expect(builtBad.errors.some((e) => e.includes("缺少凭证编号"))).toBe(true);
    expect(builtBad.errors.some((e) => e.includes("snapshot_diff"))).toBe(true);
  });

  it("E4：活跃 CREDIT 管理界面（测试横幅、配置驱动维保色阶、流水水位、未决信用单表与全部管理弹窗）", () => {
    const customThresholds = {
      emergency_bp: 14000,
      block_bp: 17000,
      warn_bp: 19000,
      margin_bp_default: 10000,
      buffer_e4: 0,
      due_warn_days: 7,
    };
    expect(resolveCreditThresholds({ thresholds: customThresholds })).toEqual(customThresholds);
    // 16500 在默认阈值下为正常，但在自定义 block_bp=17000 下必须判定为 danger「低于阻断线」（修复 C4b N1）
    expect(maintRatioTone(16500, customThresholds.block_bp, customThresholds.warn_bp)).toBe("danger");
    expect(maintRatioLabel(16500, customThresholds)).toBe("低于阻断线");
    expect(maintRatioLabel(13500, customThresholds)).toBe("跌破紧急线");

    const activeCreditAlloc: AccountAllocationsResp = {
      ...SAMPLE_ALLOC,
      account_id: "acc_credit",
      account_type: "CREDIT",
      credit: {
        stage: "S1",
        debt_owner: "s1",
        risk_rev: 9,
        caps_version: 3,
        snapshot_key: "snap-e4-9",
        ready: true,
        has_test_evidence: true,
        test_evidence_fields: ["debt_includes_interest"],
        test_mode: {
          max_fin_limit_e4: 100_000_000,
          max_order_notional_e4: 50_000_000,
          expires_us: 1_798_423_200_000_000,
        },
        flow_mode: "snapshot_diff",
        flow_wm: { mode: "snapshot_diff", cutoff_us: 1_797_818_400_000_000 },
        thresholds: customThresholds,
        lock: { kind: "ORDER", holder_order_uid: 88, admin_request_id: null, acquired_us: 100 },
        blocks: [],
        block_reasons: [],
        contracts: [],
        unsettled_orders: [
          {
            order_uid: 88,
            strategy_id: "s1",
            symbol: "600519.SH",
            biz: "MARGIN_BUY",
            side: "BUY",
            state: "PARTIAL_FILLED",
            state_source: "BROKER",
            qty: 1000,
            filled_qty: 500,
            price_e4: 100_000,
            amount_e4: null,
            credit_phase: "WAIT",
            proved_debit_e4: 0,
            proved_not_exec_e4: 0,
            proved_financed_e4: 50_000_000,
            proved_financed_qty: 500,
            unproven_qty: 0,
            created_us: 100,
            updated_us: 200,
          },
        ],
        owners: {},
        account: {
          fin_quota_available_e4: 2_000_000_000,
          available_margin_e4: 1_500_000_000,
          maintenance_ratio_bp: 16500, // < custom block_bp 17000 -> 低于阻断线
        },
        unassigned: {
          u_cash_e4: 500_000_000,
          u_limit_e4: 1_000_000_000,
          u_principal_e4: 0,
          u_interest_e4: 0,
          u_fee_e4: 0,
          missing_compact_ids: [],
        },
      },
    };

    const pageHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_credit"]}
        selectedAcc="acc_credit"
        onSelectAcc={NOOP}
        data={activeCreditAlloc}
        feeSchedules={[]}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
      />,
    );
    expect(pageHtml).toContain("受限测试凭证模式生效中（TEST）");
    expect(pageHtml).toContain("debt_includes_interest");
    expect(pageHtml).toContain("10,000.00");
    expect(pageHtml).toContain("更新能力证据");
    expect(pageHtml).toContain("切换债务主");
    expect(pageHtml).toContain("补录信用事实");
    expect(pageHtml).toContain("停用两融共享");
    expect(pageHtml).toContain("165.00%");
    expect(pageHtml).toContain("低于阻断线");
    expect(pageHtml).toContain("快照键：snap-e4-9");
    expect(pageHtml).toContain("未决信用单 (1)");
    expect(pageHtml).toContain("#88");
    expect(pageHtml).toContain("融资买入 (27)");
    expect(pageHtml).toContain("补录事实");
    expect(pageHtml).toContain("人工核销");

    // 5 个新增两融管理弹窗均正常渲染且使用 CAS / 纯中文文案
    for (const [kind, expectText] of [
      ["credit_caps", "更新两融能力证据 (CAS)"],
      ["credit_debt_owner", "切换融资债务主 (CAS)"],
      ["credit_disable", "停用两融共享分账前须确保"],
      ["credit_fact", "补录信用事实 (CAS)"],
      ["credit_settle_order", "信用未决单人工核销 (CAS)"],
    ] as const) {
      const dHtml = renderToStaticMarkup(
        <AllocActionDialog
          accountId="acc_credit"
          kind={kind}
          alloc={activeCreditAlloc}
          feeSchedules={[]}
          preset={{ orderUid: 88 }}
          onClose={NOOP}
          onDone={NOOP}
        />,
      );
      expect(dHtml).toContain(expectText);
      expect(dHtml).toContain('disabled="">确认执行</button>');
    }
  });
});
