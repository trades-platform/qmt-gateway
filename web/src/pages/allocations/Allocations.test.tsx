// @vitest-environment happy-dom
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";

import {
  allocationsApi,
  type AccountAllocationsResp,
  type AccountFeesResp,
  type AllocOwnerView,
  type AllocPrecheckResp,
} from "../../api/allocations";
import { strategiesApi } from "../../api/strategies";
import { mountDom } from "../../test/dom";
import { shouldCloseModalOnKey } from "../../ui/Modal";
import { AccountFeesDialog } from "./AccountFeesDialog";
import { AllocActionDialog } from "./AllocationDialogs";
import { AllocationsView } from "./AllocationsPage";
import { reclaimedSummary, RetireOwnerDialog } from "./ExitDialogs";
import {
  bpToPctInput,
  bpToPctLabel,
  buildOwnerSelectOptions,
  computeBatchTargetPlan,
  computePositionMarketValueE4,
  computeTotalCostE4,
  e4ToYuanInput,
  executeBatchTransfers,
  maintRatioLabel,
  maintRatioTone,
  parseAccountFeeTiersForm,
  pctToBp,
  ppmToWanInput,
  ppmToWanLabel,
  precheckWarningLabel,
  resolveCreditThresholds,
  signedYuanToE4,
  summarizeUnassignedPositions,
  sumPositiveOwnerCashE4,
  tiersViewToForm,
  wanToPpm,
  yuanToE4,
} from "./helpers";

const NOOP = (): void => undefined;

const SAMPLE_ALLOC: AccountAllocationsResp = {
  account_id: "acc_s",
  account_type: "STOCK",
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
    positions: [
      {
        symbol: "600519.SH",
        total_qty: 600,
        sellable_qty: 600,
        locked_qty: 0,
        last_px_e4: 120_000,
        pnl_stale: false,
      },
    ],
  },
  deficits: [{ owner: "s2", kind: "cash", symbol: null, value: -50_000 }],
  default_confirm_traders: ["s_legacy"],
};

const FORBIDDEN_JARGON = /\b(V1|V2|v1|v2|R7\.5-C|SA-[1-6]|B10|C4b|E4|CAS)\b/;

describe("共享账户分账页面与统一弹窗测试", () => {
  it("STOCK 账户展示未归属余量、负账提示、成员台账且不渲染任何冻结/解冻与两融卡片", () => {
    const html = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={SAMPLE_ALLOC}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
      />,
    );
    expect(html).toContain("未归属余量（手工持仓 / 新入金，策略不可动用）");
    expect(html).toContain("未归属空闲资金（元）");
    expect(html).toContain("成员正权益现金合计（元）");
    expect(html).toContain("50,000.00");
    expect(html).toContain("账户现金守恒合计 100,000.00 元");
    expect(html).toContain("负账缺口提示");
    expect(html).toContain("已退役");
    expect(html).toContain("已暂停");
    expect(html).toContain("滞后");
    expect(html).not.toContain("分账冻结清单");
    expect(html).not.toContain("解除冻结");
    expect(html).not.toContain("解除阻断");
    expect(html).not.toContain("两融账户总览");
    expect(html).toContain("分账设置");
    expect(FORBIDDEN_JARGON.test(html)).toBe(false);
  });

  it("退役弹窗提交计划中的两个版本号；成本残余行不计入退回的持仓只数", async () => {
    const positions = [
      { symbol: "588000.SH", total_qty: 100, sellable_qty: 100, cost_e4: 1 },
      { symbol: "000001.SZ", total_qty: 0, sellable_qty: 0, cost_e4: 3 },
    ];
    vi.spyOn(strategiesApi, "exitPlan").mockResolvedValue({
      sid: "s1",
      display_name: null,
      state: "ACTIVE",
      action_rev: 0,
      run_id: null,
      ok: true,
      blockers: [],
      accounts: [
        {
          account_id: "acc_s",
          account_type: "STOCK",
          account_state: "ACTIVE",
          members_version: 3,
          owner_version: 4,
          cash_e4: 37,
          fin_debt_e4: 0,
          positions,
        },
      ],
      residuals: [],
    });
    const reclaimed = { account_id: "acc_s", members_version: 4, cash_e4: 37, positions };
    const retire = vi
      .spyOn(allocationsApi, "retireOwner")
      .mockResolvedValue({ account_id: "acc_s", sid: "s1", state: "RETIRED", members_version: 4, reclaimed });
    const dom = await mountDom(<RetireOwnerDialog accountId="acc_s" sid="s1" onClose={NOOP} onDone={NOOP} />);
    await dom.change(dom.find<HTMLInputElement>('[placeholder="acc_s"]'), "acc_s");
    await dom.submit(dom.find("form"));
    expect(strategiesApi.exitPlan).toHaveBeenCalledWith("s1", "acc_s", expect.anything());
    expect(retire).toHaveBeenCalledWith(
      "acc_s",
      expect.objectContaining({ sid: "s1", expected_members_version: 3, reclaim_owner_version: 4 }),
    );
    expect(reclaimedSummary("已退役", [reclaimed])).toBe("已退役，已退回 0.0037 元、1 只持仓");
    await dom.unmount();
    vi.restoreAllMocks();
  });

  it("DISABLED 的 STOCK 与 CREDIT 账户均展示统一「启用共享分账」按钮（无历史禁用提示）", () => {
    for (const accType of ["STOCK", "CREDIT"] as const) {
      const disabledData: AccountAllocationsResp = {
        account_id: accType === "CREDIT" ? "acc_c" : "acc_s",
        account_type: accType,
        enabled: false,
        state: "DISABLED",
        owners: [],
        unassigned: null,
        deficits: [],
        credit: null,
      };
      const html = renderToStaticMarkup(
        <AllocationsView
          accounts={[disabledData.account_id]}
          selectedAcc={disabledData.account_id}
          onSelectAcc={NOOP}
          data={disabledData}
          safeMode={false}
          loading={false}
          error={null}
          onRefresh={NOOP}
          onOpenAction={NOOP}
          onRetire={NOOP}
        />,
      );
      expect(html).toContain(">启用共享分账<");
      expect(html).not.toContain("暂不支持在页面启用共享分账");
      expect(FORBIDDEN_JARGON.test(html)).toBe(false);
    }

    // ENABLING / DISABLING 文案顺口化：启用中 / 停用中 / 取消启用
    const enablingHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={{
          account_id: "acc_s",
          account_type: "STOCK",
          enabled: true,
          state: "ENABLING",
          owners: [],
          unassigned: null,
          deficits: [],
          credit: null,
        }}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
      />,
    );
    expect(enablingHtml).toContain("启用中");
    expect(enablingHtml).toContain("取消启用");
    expect(enablingHtml).not.toContain("启用过渡中");
    expect(enablingHtml).not.toContain("取消启用过渡");

    const disablingHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_s"]}
        selectedAcc="acc_s"
        onSelectAcc={NOOP}
        data={{
          account_id: "acc_s",
          account_type: "STOCK",
          enabled: true,
          state: "DISABLING",
          owners: [],
          unassigned: null,
          deficits: [],
          credit: null,
        }}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
      />,
    );
    expect(disablingHtml).toContain("停用中");
    expect(disablingHtml).not.toContain("停用过渡中");
  });

  it("统一「启用共享分账」弹窗支持两融最低维持担保比例、核对结果与可用现金+担保比新增融资=合计容量展示", () => {
    const disabledCredit: AccountAllocationsResp = {
      account_id: "acc_credit",
      account_type: "CREDIT",
      enabled: false,
      state: "DISABLED",
      owners: [],
      unassigned: null,
      deficits: [],
      credit: null,
    };
    const precheck: AllocPrecheckResp = {
      account_id: "acc_credit",
      account_type: "CREDIT",
      ok: true,
      items: [
        {
          code: "CREDIT_CAPACITY",
          ok: true,
          need_e4: 10_000_000_000,
          have_e4: 21_000_000_000,
          detail: "ok",
        },
        {
          code: "HOLDING_TOTAL:600519.SH",
          ok: true,
          need_e4: 500,
          have_e4: 1000,
          detail: "ok",
        },
      ],
      warnings: ["SLO_PRESENT", "EXTERNAL_OPEN_ORDERS"],
      external_open_orders: {
        count: 2,
        symbols: ["600000.SH", "000001.SZ"],
        message: "当前存在 2 笔外部手动未成交委托（如 600000.SH、000001.SZ），不会阻止启用，但请注意勿与策略同标的反向成交",
      },
      available_cash_e4: 1_000_000_000,
      delta_l_max_e4: 20_000_000_000,
      capacity_e4: 21_000_000_000,
      total_requested_cash_e4: 10_000_000_000,
      broker_positions: [],
      credit_overview: {
        total_asset_e4: 30_000_000_000,
        total_debt_e4: 8_948_069_800,
        fin_debt_e4: 8_948_069_800,
        slo_debt_e4: 0,
        fin_quota_available_e4: 20_000_000_000,
        computed_maint_bp: 33526,
        fin_compact_count: 68,
        fin_principal_sum_e4: 8_948_069_800,
        fin_interest_sum_e4: 3_450_000,
        has_slo: false,
      },
    };
    const html = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_credit"
        kind="enable"
        alloc={disabledCredit}
        strategies={[
          {
            sid: "s1",
            display_name: "红利策略",
            kind: "unmanaged_sdk",
            mode: "live",
            state: "ACTIVE",
            proc_state: "running",
            connected: true,
            takeover_confirmed: true,
            run_id: null,
            pid: null,
            action: "none",
            action_rev: 1,
            desired: "running",
            config_rev: 1,
            current_rev: 1,
            effective_rev: 1,
            restorable_rev: 1,
            target_rev: null,
            auto_restore: false,
            auto_restore_version: 1,
            limits_version: 1,
            credential_state: "ACTIVE",
            credential_version: 1,
            risk_paused: false,
            last_exit_code: null,
            last_reason: null,
            crash_count_5m: 0,
            allowed_accounts: ["acc_credit"],
            can_trade: true,
            entry: null,
          },
        ]}
        initialPrecheck={precheck}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(html).toContain("启用共享分账");
    expect(html).toContain("原有的手工持仓与融资合约完全独立保留");
    // 启用弹窗已与策略选择解耦：不再展示策略多选、手动策略编号输入或初始成员表格
    expect(html).not.toContain("选择参与共享分账的策略");
    expect(html).not.toContain("手动输入策略编号");
    expect(html).not.toContain("红利策略（s1）");
    expect(html).toContain("最低维持担保比例（%）");
    expect(html).toContain("可用现金");
    expect(html).toContain("100,000.00");
    expect(html).toContain("按担保比可新增融资");
    expect(html).toContain("2,000,000.00");
    expect(html).toContain("合计容量");
    expect(html).toContain("2,100,000.00");
    expect(html).toContain("存量融资合约 68 笔");
    expect(html).toContain("可分配资金容量");
    expect(html).toContain("持仓总量校验（600519.SH）");
    expect(html).toContain("融券负债");
    expect(html).toContain("核对通过，可以启用");
    expect(html).toContain("当前存在 2 笔外部手动未成交委托（如 600000.SH、000001.SZ），不会阻止启用");
    expect(precheckWarningLabel("EXTERNAL_OPEN_ORDERS")).toContain("不会阻止启用");
    expect(FORBIDDEN_JARGON.test(html)).toBe(false);

    // 普通股票账户 0 成员启用弹窗（不传任何策略）也应干净渲染且无内部术语
    const disabledStock: AccountAllocationsResp = {
      account_id: "acc_stock",
      account_type: "STOCK",
      enabled: false,
      state: "DISABLED",
      owners: [],
      unassigned: null,
      deficits: [],
      credit: null,
    };
    const stockHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_stock"
        kind="enable"
        alloc={disabledStock}
        strategies={[]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(stockHtml).toContain("启用共享分账");
    expect(stockHtml).toContain("可在「新建策略」或本页随时为策略划拨资金与持仓");
    expect(stockHtml).not.toContain("选择参与共享分账的策略");
    expect(stockHtml).not.toContain("手动输入策略编号");
    expect(FORBIDDEN_JARGON.test(stockHtml)).toBe(false);
  });

  it("活跃 CREDIT 页面展示账户级只读总览、68 笔折叠合约表、偏差告警、修改担保比按钮及停用自动回填", () => {
    const creditAlloc: AccountAllocationsResp = {
      ...SAMPLE_ALLOC,
      account_id: "acc_credit",
      account_type: "CREDIT",
      owners: [
        { ...SAMPLE_ALLOC.owners[0]!, fin_debt_e4: 100_000_000, display_name: "核心策略" },
        { ...SAMPLE_ALLOC.owners[1]!, state: "ACTIVE", trade_suspended: false, cash_e4: 200_000_000, fin_debt_e4: 50_000_000 },
      ],
      deficits: [],
      credit: {
        ready: true,
        thresholds: { r_min_bp: 15000, warn_bp: 16000, due_warn_days: 7 },
        owners: {
          s1: { fin_debt_e4: 100_000_000, principal_debt_e4: 100_000_000, interest_e4: 0, fee_e4: 0 },
          s2: { fin_debt_e4: 50_000_000, principal_debt_e4: 50_000_000, interest_e4: 0, fee_e4: 0 },
        },
        compacts: [
          {
            compact_id: "MANUAL-001",
            kind: "FIN",
            symbol: "600519.SH",
            principal_e4: 894_806_9800,
            interest_e4: 3_450_000,
            open_date: "20260701",
            due_date: "20261225",
            due_soon: true,
            overdue: false,
          },
        ],
        due_soon_compacts: [
          {
            compact_id: "MANUAL-001",
            kind: "FIN",
            symbol: "600519.SH",
            principal_e4: 894_806_9800,
            interest_e4: 3_450_000,
            open_date: "20260701",
            due_date: "20261225",
            due_soon: true,
            overdue: false,
          },
        ],
        deviation_alerts: [
          { code: "ALLOC_MAINT_BELOW_R_MIN", level: "WARNING", maint_bp: 14500, r_min_bp: 15000 },
          { code: "ALLOC_COMPACT_DUE_SOON", level: "WARNING", count: 1 },
        ],
        account: {
          total_asset_e4: 14_500_000_000,
          total_debt_e4: 10_000_000_000,
          available_cash_e4: 1_000_000_000,
          fin_quota_available_e4: 2_000_000_000,
          available_margin_e4: 1_000_000_000,
          maintenance_ratio_bp: 14500,
          broker_maintenance_ratio_bp: 14500,
          delta_l_max_e4: 0,
          capacity_e4: 1_000_000_000,
          sum_strategy_fin_debt_e4: 150_000_000,
          has_slo: false,
          fin_compact_count: 68,
          fin_principal_sum_e4: 8_948_069_800,
          fin_interest_sum_e4: 3_450_000,
        },
      },
    };

    const pageHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_credit"]}
        selectedAcc="acc_credit"
        onSelectAcc={NOOP}
        data={creditAlloc}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
      />,
    );
    expect(pageHtml).toContain("分账设置");
    expect(pageHtml).toContain("偏差与风险告警 (2) — 仅提醒，不冻结其他策略");
    expect(pageHtml).toContain("已暂停新买单与融资买入，卖出与还款正常放行");
    expect(pageHtml).toContain("两融账户总览（账户级只读监控，与策略账本独立）");
    expect(pageHtml).toContain("145.00%");
    expect(pageHtml).toContain("低于最低担保比（暂停买入）");
    expect(pageHtml).toContain("68 笔");
    expect(pageHtml).toContain("策略融资负债（元）");
    expect(pageHtml).toContain("10,000.00");
    expect(pageHtml).toContain("MANUAL-001");
    expect(pageHtml).not.toContain("解除阻断");
    expect(pageHtml).not.toContain("解除冻结");
    expect(pageHtml).not.toContain("融资债务主");
    expect(FORBIDDEN_JARGON.test(pageHtml)).toBe(false);

    // 可融资额度不能当作可转出的现金展示
    const budgetHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc_credit"]}
        selectedAcc="acc_credit"
        onSelectAcc={NOOP}
        data={{
          ...creditAlloc,
          unassigned: { owner: "UNASSIGNED", cash_e4: 1_234_560_000, positions: [] },
          credit: {
            ...creditAlloc.credit!,
            deviation_alerts: [
              {
                code: "ALLOC_CREDIT_BUDGET_EXCEEDED",
                level: "WARNING",
                claims_e4: 1_000_000_000,
                actual_e4: 880_006_100,
                inflight_buy_e4: 0,
                gap_e4: 119_993_900,
              },
              { code: "ALLOC_CREDIT_CAPACITY_UNKNOWN", level: "WARNING", claims_e4: 1_000_000_000 },
            ],
          },
        }}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
      />,
    );
    expect(budgetHtml).toMatch(/剩余可分配额度（元）.*?123,456\.00.*?不能银证转出.*?实际现金（元）.*?100,000\.00.*?银证转出参考/s);
    expect(budgetHtml).not.toContain("未归属空闲资金（元）");
    expect(budgetHtml).not.toContain("账户现金守恒合计");
    expect(budgetHtml).toContain("（100,000.00 元）超过账户可分配容量（88,000.61 元），差额 11,999.39 元");
    expect(budgetHtml).toContain("暂时无法核对策略份额合计");
    expect(budgetHtml).not.toContain("ALLOC_CREDIT_");

    // 修改担保比弹窗
    const cfgHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_credit"
        kind="update_config"
        alloc={creditAlloc}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(cfgHtml).toContain("防自成交");
    expect(cfgHtml).toContain("跌破该比例时暂停买入与融资买入");
    expect(FORBIDDEN_JARGON.test(cfgHtml)).toBe(false);

    // 停用弹窗自动填入 default_confirm_traders
    const disHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_credit"
        kind="disable"
        alloc={creditAlloc}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(disHtml).toContain('value="s_legacy"');
    expect(FORBIDDEN_JARGON.test(disHtml)).toBe(false);

    // 人工调整弹窗含融资负债调整字段
    const adjHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc_credit"
        kind="adjust"
        alloc={creditAlloc}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(adjHtml).toContain("融资负债调整（元，正增负减）");
    expect(FORBIDDEN_JARGON.test(adjHtml)).toBe(false);
  });

  it("纯整数转换与批量目标金额计划辅助函数边界准确", async () => {
    expect(yuanToE4("19.99")).toBe(199_900);
    expect(yuanToE4("1e5")).toBeNull();
    expect(e4ToYuanInput(199_900)).toBe("19.99");
    expect(signedYuanToE4("-500.25")).toBe(-5_002_500);
    expect(wanToPpm("2.5")).toBe(250);
    expect(ppmToWanLabel(250)).toBe("万2.5");
    expect(pctToBp("150")).toBe(15000);
    expect(pctToBp("155.5")).toBe(15550);
    expect(bpToPctInput(15550)).toBe("155.5");
    expect(bpToPctLabel(15000)).toBe("150.00%");
    expect(bpToPctLabel(null)).toBe("待核实");
    expect(resolveCreditThresholds({ thresholds: { r_min_bp: 14000, warn_bp: 15500, due_warn_days: 5 } })).toEqual({
      r_min_bp: 14000,
      warn_bp: 15500,
      due_warn_days: 5,
    });
    expect(maintRatioTone(13999, 14000, 15500)).toBe("danger");
    expect(maintRatioLabel(13999, { r_min_bp: 14000, warn_bp: 15500 })).toBe("低于最低担保比（暂停买入）");
    expect(computeTotalCostE4(100_000, 400)).toBe(40_000_000);
    expect(computePositionMarketValueE4(600, 120_000)).toBe(72_000_000);
    expect(ppmToWanInput(250)).toBe("2.5");
    expect(ppmToWanInput(10)).toBe("0.1");
    expect(precheckWarningLabel("FEE_DEFAULTED")).toContain("核对");
    expect(summarizeUnassignedPositions(SAMPLE_ALLOC.unassigned!.positions).totalMarketValueE4).toBe(72_000_000);
    expect(sumPositiveOwnerCashE4(SAMPLE_ALLOC.owners)).toBe(500_000_000);
    expect(buildOwnerSelectOptions(SAMPLE_ALLOC.owners).map((o) => o.value)).toEqual(["UNASSIGNED", "s1", "s2"]);

    const owners: AllocOwnerView[] = [
      { ...SAMPLE_ALLOC.owners[0]!, owner: "s1", state: "ACTIVE", cash_e4: 500_000_000, reserved_cash_e4: 100_000_000, free_cash_e4: 400_000_000 },
      { ...SAMPLE_ALLOC.owners[0]!, owner: "s3", state: "ACTIVE", cash_e4: 100_000_000, reserved_cash_e4: 0, free_cash_e4: 100_000_000 },
    ];
    const plan = computeBatchTargetPlan(owners, { s1: "20000", s3: "70000" }, 400_000_000);
    expect(plan.canExecute).toBe(true);
    expect(plan.orderedTransfers.map((t) => `${t.fromOwner}->${t.toOwner}:${t.amountE4}`)).toEqual([
      "s1->UNASSIGNED:300000000",
      "UNASSIGNED->s3:600000000",
    ]);

    const calls: string[] = [];
    const exec = await executeBatchTransfers(plan.orderedTransfers, {}, {
      makeRequestId: (o) => `r-${o}`,
      submitOne: async (it, rid) => {
        calls.push(`${it.owner}:${rid}`);
      },
      formatError: (e) => String(e),
    });
    expect(exec.succeededNow).toBe(2);
    expect(calls).toEqual(["s1:r-s1", "s3:r-s3"]);
  });

  it("未启用账户保留账户费率入口、启用弹窗无费率下拉、默认/旧版横幅展示及三档表单换算", () => {
    const defaultFees: AccountFeesResp = {
      account_id: "acc1",
      account_type: "STOCK",
      configured: false,
      rev: 0,
      source: "DEFAULT",
      tiers: {
        stock: { fee_ver: null, commission_ppm: 250, min_commission_e4: 50_000, stamp_duty_ppm: 500, transfer_fee_ppm: 10 },
        fund: { fee_ver: null, commission_ppm: 250, min_commission_e4: 50_000, stamp_duty_ppm: 0, transfer_fee_ppm: 0 },
        bond: { fee_ver: null, commission_ppm: 250, min_commission_e4: 50_000, stamp_duty_ppm: 0, transfer_fee_ppm: 0 },
      },
      actor: null,
      note: null,
      created_us: null,
      history: [],
    };
    const disabledData: AccountAllocationsResp = {
      account_id: "acc1",
      account_type: "STOCK",
      enabled: false,
      state: "DISABLED",
      owners: [],
      unassigned: null,
      deficits: [],
    };

    // 未启用账户仍有「账户费率」入口，顶部显示「默认费率 · 待核对」，且无启用态横幅
    const disHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc1"]}
        selectedAcc="acc1"
        onSelectAcc={NOOP}
        data={disabledData}
        accountFees={defaultFees}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
        onOpenFees={NOOP}
      />,
    );
    expect(disHtml).toContain(">账户费率<");
    expect(disHtml).toContain("默认费率 · 待核对");
    expect(disHtml).not.toContain("当前使用默认费率，请按券商协议核对");

    // 启用弹窗中无费率下拉框
    const enHtml = renderToStaticMarkup(
      <AllocActionDialog
        accountId="acc1"
        kind="enable"
        alloc={disabledData}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(enHtml).not.toContain("<select");

    // 已启用 + DEFAULT / LEGACY 分别展示对应核对横幅；OPERATOR 显示费率版本且无横幅
    const defBannerHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc1"]}
        selectedAcc="acc1"
        onSelectAcc={NOOP}
        data={SAMPLE_ALLOC}
        accountFees={{ ...defaultFees, configured: true, rev: 1, source: "DEFAULT" }}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
        onOpenFees={NOOP}
      />,
    );
    expect(defBannerHtml).toContain("当前使用默认费率，请按券商协议核对");
    expect(defBannerHtml).toContain("未归属持仓明细（1 只）");
    expect(defBannerHtml).toContain('aria-expanded="true"');

    const legBannerHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc1"]}
        selectedAcc="acc1"
        onSelectAcc={NOOP}
        data={SAMPLE_ALLOC}
        accountFees={{ ...defaultFees, configured: true, rev: 1, source: "LEGACY" }}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
        onOpenFees={NOOP}
      />,
    );
    expect(legBannerHtml).toContain("旧版统一费率，基金和债券也按股票收税费");

    const opHtml = renderToStaticMarkup(
      <AllocationsView
        accounts={["acc1"]}
        selectedAcc="acc1"
        onSelectAcc={NOOP}
        data={SAMPLE_ALLOC}
        accountFees={{ ...defaultFees, configured: true, rev: 3, source: "OPERATOR" }}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenAction={NOOP}
        onRetire={NOOP}
        onOpenFees={NOOP}
      />,
    );
    expect(opHtml).toContain("费率 v3");
    expect(opHtml).not.toContain("请按券商协议核对");

    // AccountFeesDialog 渲染三档行与预保存说明，表单文本换算为精确整数请求
    const dlgHtml = renderToStaticMarkup(
      <AccountFeesDialog
        accountId="acc1"
        fees={defaultFees}
        allocEnabled={false}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(dlgHtml).toContain('class="modal-mask"');
    expect(dlgHtml).toContain('class="modal-card modal-xl"');
    expect(dlgHtml).toContain('role="dialog" aria-modal="true"');
    expect(dlgHtml).toContain("股票");
    expect(dlgHtml).toContain("基金（ETF / LOF / REIT）");
    expect(dlgHtml).toContain("可转债 / 可交换债");
    expect(dlgHtml).toContain("当前账户未启用共享分账，费率先保存，启用后生效");
    expect(enHtml).toContain('class="modal-mask"');
    expect(enHtml).toContain('class="modal-card modal-xl"');
    expect(shouldCloseModalOnKey("Escape", false)).toBe(true);
    expect(shouldCloseModalOnKey("Escape", true)).toBe(false);

    const form = tiersViewToForm(defaultFees.tiers);
    form.stock = { commWan: "1.5", minCommYuan: "5", stampWan: "5", xferWan: "0.1" };
    form.fund = { commWan: "0.5", minCommYuan: "0", stampWan: "0", xferWan: "0" };
    form.bond = { commWan: "0.4", minCommYuan: "0.1", stampWan: "0", xferWan: "0" };
    const parsed = parseAccountFeeTiersForm(form);
    expect(parsed.tiers).toEqual({
      stock: { commission_ppm: 150, min_commission_e4: 50_000, stamp_duty_ppm: 500, transfer_fee_ppm: 10 },
      fund: { commission_ppm: 50, min_commission_e4: 0, stamp_duty_ppm: 0, transfer_fee_ppm: 0 },
      bond: { commission_ppm: 40, min_commission_e4: 1_000, stamp_duty_ppm: 0, transfer_fee_ppm: 0 },
    });
    const bad = parseAccountFeeTiersForm({ ...form, bond: { ...form.bond, commWan: "-1" } });
    expect(bad.tiers).toBeNull();
    expect(bad.errors.bond).toBeTruthy();
  });
});
