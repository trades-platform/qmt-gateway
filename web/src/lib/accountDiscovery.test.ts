import { describe, expect, it } from "vitest";

import { ApiHttpError } from "../api/client";
import type { AccountMappingView } from "../api/types";
import {
  effectiveStatusMeta,
  formatApiConflictError,
  initialApproveForm,
  initialModifyForm,
  isTypeMismatch,
  lastRegisterMeta,
  suggestAccountId,
  validateApproveForm,
  validateModifyForm,
} from "./accountDiscovery";

const SAMPLE_OVERLAY_MAPPING: AccountMappingView = {
  account_id: "htsc_credit_03",
  agent_id: "htsc-01",
  provider: "htsc",
  broker_account_mask: "****0003",
  account_type: "CREDIT",
  direct_repay_symbol: "",
  source: "APPROVED",
  overlay_redundant: false,
  state: "ACTIVE",
  effective: false,
  pending_restart: true,
  readiness: null,
  risk_configured: false,
  referenced_by_strategies: [],
  version: 1,
  discovery_id: 10,
  created_by: "web:workbench:ops",
  created_us: 1_000_000,
  updated_by: "web:workbench:ops",
  updated_us: 1_000_000,
};

describe("accountDiscovery 纯函数与不变量校验", () => {
  it("不变量 #2：initialApproveForm 绝不预填 account_type 或 confirm_account_type", () => {
    const form = initialApproveForm("ops_alice");
    expect(form.accountType).toBeNull();
    expect(form.confirmAccountType).toBeNull();
    expect(form.ackTypeMismatch).toBe(false);
    expect(form.operator).toBe("ops_alice");
  });

  it("approve 校验：缺类型 / 二次确认不一致 / 与上报不符未勾选 ack 均拦截", () => {
    const base = { ...initialApproveForm("ops_alice"), accountId: "htsc_credit_03" };
    expect(validateApproveForm(base, ["CREDIT"])).toContain("请手动选择账户类型（STOCK / CREDIT）");

    const mismatchConfirm = { ...base, accountType: "CREDIT" as const, confirmAccountType: "STOCK" as const };
    expect(validateApproveForm(mismatchConfirm, ["CREDIT"])).toContain("两次选择的账户类型不一致");

    const unackedOverride = { ...base, accountType: "STOCK" as const, confirmAccountType: "STOCK" as const };
    expect(isTypeMismatch("STOCK", ["CREDIT"])).toBe(true);
    expect(validateApproveForm(unackedOverride, ["CREDIT"])).toContain("所选类型与 Agent 声明值不同，请勾选覆盖确认");

    const ackedOverride = { ...unackedOverride, ackTypeMismatch: true };
    expect(validateApproveForm(ackedOverride, ["CREDIT"])).toEqual([]);

    const exactMatch = { ...base, accountType: "CREDIT" as const, confirmAccountType: "CREDIT" as const };
    expect(validateApproveForm(exactMatch, ["CREDIT"])).toEqual([]);
  });

  it("approve 校验：非法 account_id / 非法 operator / STOCK 填 direct_repay_symbol 拦截", () => {
    const bad = {
      ...initialApproveForm("bad op!"),
      accountId: "BAD-ID",
      accountType: "STOCK" as const,
      confirmAccountType: "STOCK" as const,
      directRepaySymbol: "511880.SH",
    };
    const errs = validateApproveForm(bad, ["STOCK"]);
    expect(errs).toContain("逻辑账户 ID 须匹配 ^[a-z0-9_]{1,32}$");
    expect(errs).toContain("仅 CREDIT 账户允许配置 direct_repay_symbol");
    expect(errs).toContain("操作人须匹配 ^[A-Za-z0-9_.@-]{1,32}$");
  });

  it("modify 校验：开启改类型时无默认选中且须双重确认 + ack；已生效映射拒绝改类型", () => {
    const init = initialModifyForm(SAMPLE_OVERLAY_MAPPING, "ops_alice");
    expect(init.changeType).toBe(false);
    expect(init.accountType).toBeNull();
    expect(init.confirmAccountType).toBeNull();
    expect(validateModifyForm(init, SAMPLE_OVERLAY_MAPPING)).toContain("未做任何字段修改");

    const changing = {
      ...init,
      changeType: true,
      accountType: "STOCK" as const,
      confirmAccountType: "STOCK" as const,
    };
    expect(validateModifyForm(changing, SAMPLE_OVERLAY_MAPPING)).toContain("变更账户类型须勾选风险确认");
    expect(validateModifyForm({ ...changing, ackTypeChange: true }, SAMPLE_OVERLAY_MAPPING)).toEqual([]);

    const effectiveMapping = { ...SAMPLE_OVERLAY_MAPPING, effective: true, pending_restart: false };
    expect(validateModifyForm({ ...changing, ackTypeChange: true }, effectiveMapping)).toContain(
      "映射已生效进入 accounts 表，不可原地修改账户类型",
    );
  });

  it("formatApiConflictError 精确解码 409 冲突与 503 SAFE_MODE", () => {
    const histErr = new ApiHttpError(
      409,
      "E_CONFLICT",
      "conflict",
      { reason: "physical_history_conflict", historical_account_id: "htsc_old_01", historical_agent_id: "htsc-01" },
      "{}",
    );
    const histFmt = formatApiConflictError(histErr);
    expect(histFmt.historicalAccountId).toBe("htsc_old_01");
    expect(histFmt.message).toContain("htsc_old_01");

    const takenErr = new ApiHttpError(
      409,
      "E_CONFLICT",
      "conflict",
      { reason: "physical_taken", agent_id: "htsc-02", account_id: "htsc2_01" },
      "{}",
    );
    expect(formatApiConflictError(takenErr).message).toContain("htsc2_01");

    const staleErr = new ApiHttpError(409, "E_CONFLICT", "conflict", { reason: "stale_version" }, "{}");
    expect(formatApiConflictError(staleErr).message).toContain("版本已变更");

    const safeErr = new ApiHttpError(503, "E_SAFE_MODE", "safe mode", null, "{}");
    expect(formatApiConflictError(safeErr).message).toContain("SAFE_MODE");
  });

  it("辅助元信息与命名建议", () => {
    expect(suggestAccountId("htsc", "CREDIT", "8880003")).toBe("htsc_credit_0003");
    expect(effectiveStatusMeta("APPROVED_PENDING_RESTART").label).toContain("待重启生效");
    expect(lastRegisterMeta("REJECTED_ACCOUNT_MISMATCH", 1, 2).label).toContain("多报 2 / 少报 1");
  });
});
