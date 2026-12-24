/* 共享账户分账运维确认弹窗集合（统一普通股与两融启用、参数阈值修改、划拨、调整与停用）。 */

import { useState, type FormEvent, type ReactNode } from "react";

import {
  allocationsApi,
  type AccountAllocationsResp,
  type AllocEnableMemberInput,
  type AllocPrecheckResp,
} from "../../api/allocations";
import { newRequestId, strategiesApi, type FeeScheduleView, type StrategySummaryView } from "../../api/strategies";
import { fmtE4, fmtInt } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { formatStrategyError, formatStrategyLabel } from "../strategies/helpers";
import {
  bpToPctInput,
  buildOwnerSelectOptions,
  computeBatchTargetPlan,
  computeTotalCostE4,
  e4ToYuanInput,
  executeBatchTransfers,
  fmtE4OrPending,
  formatFeeScheduleOption,
  pctToBp,
  precheckItemLabel,
  precheckWarningLabel,
  resolveCreditThresholds,
  signedYuanToE4,
  UNASSIGNED_OWNER,
  wanToPpm,
  yuanToE4,
  type BatchRowExecResult,
} from "./helpers";

export type AllocDialogKind =
  | "enable"
  | "disable"
  | "cancel_enable"
  | "add_owner"
  | "retire_owner"
  | "reactivate_owner"
  | "transfer"
  | "batch_target"
  | "adjust"
  | "corp_action"
  | "settle_order"
  | "reconcile"
  | "fee_schedule"
  | "update_config";

export interface EnableHoldingDraft {
  symbol: string;
  qty: string;
  sellableQty: string;
}

export interface EnableMemberDraft {
  sid: string;
  cashYuan: string;
  holdings: EnableHoldingDraft[];
}

export interface AllocActionDialogProps {
  accountId: string;
  kind: AllocDialogKind;
  alloc: AccountAllocationsResp | null;
  feeSchedules: FeeScheduleView[];
  strategies?: StrategySummaryView[];
  preset?: {
    sid?: string;
    symbol?: string;
  };
  initialError?: string | null;
  initialPrecheck?: AllocPrecheckResp | null;
  onClose: () => void;
  onDone: () => void;
}

const DIALOG_TITLES: Record<AllocDialogKind, string> = {
  enable: "启用共享分账",
  disable: "停用共享分账",
  cancel_enable: "取消启用过渡",
  add_owner: "添加共享成员",
  retire_owner: "退役共享成员",
  reactivate_owner: "重新激活成员",
  transfer: "资金 / 持仓划拨",
  batch_target: "批量设置目标金额",
  adjust: "人工账本调整",
  corp_action: "公司行为分配",
  settle_order: "未决订单人工核销",
  reconcile: "触发账户全量对账",
  fee_schedule: "创建费率模板",
  update_config: "修改担保比 / 告警阈值",
};

export function AllocActionDialog({
  accountId,
  kind,
  alloc,
  feeSchedules,
  strategies = [],
  preset,
  initialError = null,
  initialPrecheck = null,
  onClose,
  onDone,
}: AllocActionDialogProps): ReactNode {
  const isCreditAcc = alloc?.account_type === "CREDIT" || Boolean(alloc?.credit);
  const hasCredit = Boolean(alloc?.credit);
  const initThresholds = resolveCreditThresholds(alloc?.credit ?? null, alloc?.config ?? null);

  const [confirmAcc, setConfirmAcc] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [note, setNote] = useState("");

  // Unified STOCK + CREDIT enable state
  const candidateStrategies = strategies.filter(
    (s) => s.state === "ACTIVE" && (s.allowed_accounts.length === 0 || s.allowed_accounts.includes(accountId)),
  );
  const [enableMembers, setEnableMembers] = useState<EnableMemberDraft[]>(() =>
    candidateStrategies.length > 0
      ? candidateStrategies.map((s) => ({ sid: s.sid, cashYuan: "0", holdings: [] }))
      : [],
  );
  const [manualSidInput, setManualSidInput] = useState("");
  const [rMinPct, setRMinPct] = useState(bpToPctInput(initThresholds.r_min_bp));
  const [warnPct, setWarnPct] = useState(bpToPctInput(initThresholds.warn_bp));
  const [dueWarnDays, setDueWarnDays] = useState(String(initThresholds.due_warn_days));
  const [precheckRes, setPrecheckRes] = useState<AllocPrecheckResp | null>(initialPrecheck);
  const [prechecking, setPrechecking] = useState(false);
  const [quickReconciling, setQuickReconciling] = useState(false);
  const [needsReconcileHint, setNeedsReconcileHint] = useState(false);

  // Lifecycle / Transfer / Adjust / Fee fields
  const [feeVer, setFeeVer] = useState<string>(String(alloc?.fee_ver ?? feeSchedules[0]?.fee_ver ?? ""));
  const [confirmTraders, setConfirmTraders] = useState<string>(() =>
    (alloc?.default_confirm_traders ?? []).join(","),
  );
  const [sid, setSid] = useState(preset?.sid ?? "");
  const [transferKind, setTransferKind] = useState<"cash" | "position">("cash");
  const [fromOwner, setFromOwner] = useState(UNASSIGNED_OWNER);
  const [toOwner, setToOwner] = useState(
    alloc?.owners.find((o) => o.state === "ACTIVE")?.owner ?? alloc?.owners[0]?.owner ?? "",
  );
  const [amountYuan, setAmountYuan] = useState("");
  const [symbol, setSymbol] = useState(preset?.symbol ?? "");
  const [sellableQty, setSellableQty] = useState("0");
  const [lockedQty, setLockedQty] = useState("0");
  const [costYuan, setCostYuan] = useState("");
  const [batchTargets, setBatchTargets] = useState<Record<string, string>>({});
  const [batchResults, setBatchResults] = useState<Record<string, BatchRowExecResult>>({});
  const [cashDeltaYuan, setCashDeltaYuan] = useState("0");
  const [debtDeltaYuan, setDebtDeltaYuan] = useState("0");
  const [qtyDelta, setQtyDelta] = useState("0");
  const [sellableDelta, setSellableDelta] = useState("0");
  const [costDeltaYuan, setCostDeltaYuan] = useState("0");
  const [recordDay, setRecordDay] = useState("");
  const [bonusNum, setBonusNum] = useState("0");
  const [bonusDen, setBonusDen] = useState("1");
  const [divYuan, setDivYuan] = useState("0");
  const [orderUid, setOrderUid] = useState("");
  const [manualQty, setManualQty] = useState("0");
  const [manualAmtYuan, setManualAmtYuan] = useState("0");

  // Fee schedule fields
  const [commWan, setCommWan] = useState("2.5");
  const [minCommYuan, setMinCommYuan] = useState("5");
  const [stampWan, setStampWan] = useState("5");
  const [xferWan, setXferWan] = useState("0.1");

  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(initialError);

  const ownerOptions = buildOwnerSelectOptions(alloc?.owners ?? [], [fromOwner, toOwner]);
  const sameOwnerError = kind === "transfer" && fromOwner.trim() === toOwner.trim() ? "转出方与转入方不能相同" : null;

  const parsedCashE4 = transferKind === "cash" ? yuanToE4(amountYuan) : null;
  const cashAmountError =
    kind === "transfer" && transferKind === "cash"
      ? amountYuan.trim() === ""
        ? null
        : parsedCashE4 === null || parsedCashE4 <= 0
          ? "请输入大于 0 的有效金额（元，最多 4 位小数）"
          : null
      : null;

  const sellQtyNum = Number(sellableQty);
  const lockQtyNum = Number(lockedQty);
  const totalPosQty =
    Number.isInteger(sellQtyNum) && Number.isInteger(lockQtyNum) && sellQtyNum >= 0 && lockQtyNum >= 0
      ? sellQtyNum + lockQtyNum
      : 0;
  const parsedUnitCostE4 = transferKind === "position" && costYuan.trim() !== "" ? yuanToE4(costYuan) : null;
  const computedTotalCostE4 =
    parsedUnitCostE4 !== null && totalPosQty > 0 ? computeTotalCostE4(parsedUnitCostE4, totalPosQty) : null;
  const posCostError =
    kind === "transfer" && transferKind === "position" && costYuan.trim() !== ""
      ? parsedUnitCostE4 === null
        ? "请输入有效的非负成本价（元/股，最多 4 位小数）"
        : totalPosQty > 0 && computedTotalCostE4 === null
          ? "总成本超出安全整数范围"
          : null
      : null;

  const transferValid =
    kind !== "transfer" ||
    (!sameOwnerError &&
      fromOwner.trim().length > 0 &&
      toOwner.trim().length > 0 &&
      (transferKind === "cash"
        ? parsedCashE4 !== null && parsedCashE4 > 0
        : symbol.trim().length > 0 && totalPosQty > 0 && !posCostError));

  const uCashE4 = alloc?.unassigned?.cash_e4 ?? null;
  const batchPlan =
    kind === "batch_target" ? computeBatchTargetPlan(alloc?.owners ?? [], batchTargets, uCashE4) : null;
  const pendingBatchTransfers = batchPlan
    ? batchPlan.orderedTransfers.filter((t) => batchResults[t.owner]?.status !== "succeeded")
    : [];
  const failedBatchCount = Object.values(batchResults).filter((r) => r.status === "failed").length;
  const batchValid =
    kind !== "batch_target" ||
    (batchPlan !== null && !batchPlan.hasRowError && !batchPlan.exceedsUnassigned && pendingBatchTransfers.length > 0);

  const parsedCommPpm = kind === "fee_schedule" ? wanToPpm(commWan) : null;
  const parsedMinCommE4 = kind === "fee_schedule" ? yuanToE4(minCommYuan) : null;
  const parsedStampPpm = kind === "fee_schedule" ? wanToPpm(stampWan) : null;
  const parsedXferPpm = kind === "fee_schedule" ? wanToPpm(xferWan) : null;
  const feeScheduleValid =
    kind !== "fee_schedule" ||
    (parsedCommPpm !== null && parsedMinCommE4 !== null && parsedStampPpm !== null && parsedXferPpm !== null);

  const parsedCashDeltaE4 = kind === "adjust" ? signedYuanToE4(cashDeltaYuan) : null;
  const parsedDebtDeltaE4 = kind === "adjust" ? signedYuanToE4(debtDeltaYuan) : 0;
  const parsedCostDeltaE4 = kind === "adjust" ? signedYuanToE4(costDeltaYuan) : null;
  const adjustValid =
    kind !== "adjust" ||
    (toOwner.trim().length > 0 &&
      parsedCashDeltaE4 !== null &&
      parsedDebtDeltaE4 !== null &&
      parsedCostDeltaE4 !== null);

  const parsedDivE4 = kind === "corp_action" ? yuanToE4(divYuan) : null;
  const corpActionValid = kind !== "corp_action" || parsedDivE4 !== null;

  const parsedManualAmtE4 = kind === "settle_order" ? yuanToE4(manualAmtYuan) : null;
  const settleOrderValid = kind !== "settle_order" || parsedManualAmtE4 !== null;

  const parsedRMinBp = pctToBp(rMinPct);
  const parsedWarnBp = pctToBp(warnPct);
  const parsedDueDays = Number.parseInt(dueWarnDays, 10);
  const creditRMinValid =
    !isCreditAcc ||
    (parsedRMinBp !== null && parsedRMinBp >= 11000 && parsedRMinBp <= 100000);
  const updateConfigValid =
    kind !== "update_config" ||
    (parsedRMinBp !== null &&
      parsedRMinBp >= 11000 &&
      parsedRMinBp <= 100000 &&
      parsedWarnBp !== null &&
      parsedWarnBp >= parsedRMinBp &&
      parsedWarnBp <= 100000 &&
      Number.isInteger(parsedDueDays) &&
      parsedDueDays >= 0 &&
      parsedDueDays <= 365);

  function buildEnableMembersPayload(): { members: AllocEnableMemberInput[]; err: string | null } {
    const out: AllocEnableMemberInput[] = [];
    for (const m of enableMembers) {
      const cE4 = yuanToE4(m.cashYuan.trim() || "0");
      if (cE4 === null) {
        return { members: [], err: `策略 ${m.sid} 初始资金格式非法（需为非负数且最多 4 位小数）` };
      }
      const holdings: AllocEnableMemberInput["holdings"] = [];
      for (const h of m.holdings) {
        const sym = h.symbol.trim().toUpperCase();
        if (!sym) continue;
        const q = Number.parseInt(h.qty, 10);
        const s = Number.parseInt(h.sellableQty, 10);
        if (!Number.isInteger(q) || q <= 0 || !Number.isInteger(s) || s < 0 || s > q) {
          return { members: [], err: `策略 ${m.sid} 持仓 ${sym} 股数非法（须满足 0 ≤ 可卖 ≤ 总股数）` };
        }
        holdings.push({ symbol: sym, qty: q, sellable_qty: s });
      }
      out.push({ sid: m.sid, cash_e4: cE4, holdings });
    }
    return { members: out, err: null };
  }

  function buildEnableConfig(): Record<string, unknown> {
    if (!isCreditAcc || parsedRMinBp === null) return {};
    const effWarn = Math.max(parsedRMinBp, parsedRMinBp + 1000);
    return {
      credit: {
        r_min_bp: parsedRMinBp,
        warn_bp: Math.min(100000, effWarn),
        due_warn_days: 7,
      },
    };
  }

  async function runPrecheck(): Promise<void> {
    const { members, err } = buildEnableMembersPayload();
    if (err) {
      setError(err);
      return;
    }
    if (!creditRMinValid) {
      setError("最低维持担保比例须在 110% 至 1000% 之间");
      return;
    }
    setPrechecking(true);
    setError(null);
    setNeedsReconcileHint(false);
    try {
      const res = await allocationsApi.precheck(accountId, {
        members,
        config: buildEnableConfig(),
      });
      setPrecheckRes(res);
    } catch (e) {
      const msg = formatStrategyError(e);
      setError(msg);
      if (msg.includes("reconcile") || msg.includes("snapshot") || msg.includes("对账") || msg.includes("409")) {
        setNeedsReconcileHint(true);
      }
    } finally {
      setPrechecking(false);
    }
  }

  async function handleQuickReconcile(): Promise<void> {
    setQuickReconciling(true);
    setError(null);
    try {
      await allocationsApi.reconcile(accountId, {
        confirm_account_id: accountId,
        actor: operator.trim() || "web:operator",
      });
      toast("已完成全量对账，正在重新核对", "ok");
      setNeedsReconcileHint(false);
      await runPrecheck();
    } catch (e) {
      setError(formatStrategyError(e));
    } finally {
      setQuickReconciling(false);
    }
  }

  function toggleStrategySelection(targetSid: string, checked: boolean): void {
    setPrecheckRes(null);
    setEnableMembers((prev) => {
      if (checked) {
        if (prev.some((m) => m.sid === targetSid)) return prev;
        return [...prev, { sid: targetSid, cashYuan: "0", holdings: [] }];
      }
      return prev.filter((m) => m.sid !== targetSid);
    });
  }

  function addManualStrategy(): void {
    const clean = manualSidInput.trim();
    if (!clean) return;
    toggleStrategySelection(clean, true);
    setManualSidInput("");
  }

  const enableValid =
    kind !== "enable" ||
    (enableMembers.length > 0 && creditRMinValid && (precheckRes === null || precheckRes.ok));

  const needsConfirmAcc = kind !== "fee_schedule";
  const needsNote = kind === "adjust" || kind === "settle_order";
  const canSubmit =
    !submitting &&
    (!needsConfirmAcc || confirmAcc === accountId) &&
    operator.trim().length > 0 &&
    (!needsNote || note.trim().length > 0) &&
    enableValid &&
    transferValid &&
    batchValid &&
    feeScheduleValid &&
    adjustValid &&
    corpActionValid &&
    settleOrderValid &&
    updateConfigValid;

  const mv = alloc?.members_version ?? 0;

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (!canSubmit) return;
    setSubmitting(true);
    setError(null);
    const reqId = newRequestId(`alloc-${kind}`);
    const actor = operator.trim();
    try {
      if (kind === "fee_schedule") {
        await strategiesApi.createFeeSchedule({
          commission_ppm: parsedCommPpm ?? 0,
          min_commission_e4: parsedMinCommE4 ?? 0,
          stamp_duty_ppm: parsedStampPpm ?? 0,
          transfer_fee_ppm: parsedXferPpm ?? 0,
        });
      } else if (kind === "enable") {
        const { members, err } = buildEnableMembersPayload();
        if (err) {
          setError(err);
          return;
        }
        await allocationsApi.enable(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          members,
          owners: members.map((m) => m.sid),
          fee_ver: feeVer.trim() ? Number(feeVer) : null,
          config: buildEnableConfig(),
          actor,
          note: note.trim() || null,
        });
      } else if (kind === "update_config") {
        const curCfg = (alloc?.config ?? {}) as Record<string, unknown>;
        await allocationsApi.updateConfig(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          expected_alloc_config_rev: alloc?.config_rev ?? 1,
          fee_ver: alloc?.fee_ver ?? 1,
          config: {
            ...curCfg,
            credit: {
              r_min_bp: parsedRMinBp ?? 15000,
              warn_bp: parsedWarnBp ?? 16000,
              due_warn_days: parsedDueDays,
            },
          },
          actor,
          note: note.trim() || null,
        });
      } else if (kind === "disable") {
        await allocationsApi.disable(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          expected_members_version: mv,
          confirm_traders: confirmTraders
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean),
          actor,
        });
      } else if (kind === "cancel_enable") {
        await allocationsApi.cancelEnable(accountId, {
          confirm_account_id: confirmAcc,
          expected_members_version: mv,
          request_id: reqId,
          actor,
        });
      } else if (kind === "add_owner") {
        await allocationsApi.addOwner(accountId, {
          confirm_account_id: confirmAcc,
          expected_members_version: mv,
          sid: sid.trim(),
          request_id: reqId,
          actor,
        });
      } else if (kind === "retire_owner") {
        await allocationsApi.retireOwner(accountId, {
          confirm_account_id: confirmAcc,
          expected_members_version: mv,
          sid: sid.trim(),
          request_id: reqId,
          actor,
        });
      } else if (kind === "reactivate_owner") {
        await allocationsApi.reactivateOwner(accountId, {
          confirm_account_id: confirmAcc,
          expected_members_version: mv,
          sid: sid.trim(),
          request_id: reqId,
          actor,
        });
      } else if (kind === "transfer") {
        await allocationsApi.transfer(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          kind: transferKind,
          from_owner: fromOwner.trim(),
          to_owner: toOwner.trim(),
          amount_e4: transferKind === "cash" ? (parsedCashE4 ?? 0) : 0,
          symbol: transferKind === "position" ? symbol.trim().toUpperCase() : null,
          sellable_qty: transferKind === "position" ? sellQtyNum : 0,
          locked_qty: transferKind === "position" ? lockQtyNum : 0,
          cost_e4: transferKind === "position" && costYuan.trim() !== "" ? computedTotalCostE4 : null,
          actor,
          note: note.trim() || null,
        });
      } else if (kind === "batch_target" && batchPlan) {
        const exec = await executeBatchTransfers(batchPlan.orderedTransfers, batchResults, {
          makeRequestId: () => newRequestId("alloc-batch"),
          submitOne: (item, itemReqId) =>
            allocationsApi.transfer(accountId, {
              confirm_account_id: confirmAcc,
              request_id: itemReqId,
              kind: "cash",
              from_owner: item.fromOwner,
              to_owner: item.toOwner,
              amount_e4: item.amountE4,
              actor,
              note: note.trim() || null,
            }),
          formatError: formatStrategyError,
        });
        setBatchResults(exec.results);
        if (exec.succeededNow > 0) {
          onDone();
        }
        if (exec.failedOwners.length > 0) {
          setError(
            `批量划拨部分失败（${exec.failedOwners.length} 行失败，已成功行已保留）：请检查失败原因后点击「重试失败行」。`,
          );
          return;
        }
        toast(`批量目标金额已生效（共完成 ${exec.succeededNow} 笔划拨）`, "ok");
        onClose();
        return;
      } else if (kind === "adjust") {
        await allocationsApi.adjust(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          owner: toOwner.trim(),
          symbol: symbol.trim() ? symbol.trim().toUpperCase() : null,
          cash_delta_e4: parsedCashDeltaE4 ?? 0,
          debt_delta_e4: hasCredit ? (parsedDebtDeltaE4 ?? 0) : 0,
          qty_delta: Number(qtyDelta),
          sellable_delta: Number(sellableDelta),
          cost_delta_e4: parsedCostDeltaE4 ?? 0,
          note: note.trim(),
          actor,
        });
      } else if (kind === "corp_action") {
        await allocationsApi.corpAction(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          symbol: symbol.trim().toUpperCase(),
          record_day: recordDay.trim(),
          bonus_num: Number(bonusNum),
          bonus_den: Number(bonusDen),
          dividend_e4_per_share: parsedDivE4 ?? 0,
          note: note.trim(),
          actor,
        });
      } else if (kind === "settle_order") {
        await allocationsApi.settleOrder(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          order_uid: Number(orderUid),
          manual_qty: Number(manualQty),
          manual_amount_e4: parsedManualAmtE4 ?? 0,
          note: note.trim(),
          actor,
        });
      } else if (kind === "reconcile") {
        await allocationsApi.reconcile(accountId, {
          confirm_account_id: confirmAcc,
          actor,
        });
      }
      toast(`${DIALOG_TITLES[kind]} 已完成`, "ok");
      onDone();
      onClose();
    } catch (err) {
      const msg = formatStrategyError(err);
      setError(msg);
      if (kind === "enable" && (msg.includes("reconcile") || msg.includes("snapshot") || msg.includes("409"))) {
        setNeedsReconcileHint(true);
      }
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className={kind === "batch_target" || kind === "enable" ? "modal b10-modal-wide" : "modal"}>
        <div className="modal-head">
          <span className="title">
            {DIALOG_TITLES[kind]} · {accountId}
          </span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          {error && <div className="banner banner-danger">{error}</div>}

          {kind === "enable" && (
            <>
              {isCreditAcc && (
                <div className="b10-hint">
                  账户内您原有的手工持仓与融资合约完全独立保留，不会归属给任何策略，也不会阻断启用；多个策略可各自独立分配初始资金与持仓。
                </div>
              )}

              <div className="b10-field">
                <span>选择参与共享分账的策略（可多选）</span>
                {candidateStrategies.length > 0 && (
                  <div className="b10-actions">
                    {candidateStrategies.map((st) => {
                      const checked = enableMembers.some((m) => m.sid === st.sid);
                      return (
                        <label key={st.sid} className="b10-check-row">
                          <input
                            type="checkbox"
                            checked={checked}
                            onChange={(e) => toggleStrategySelection(st.sid, e.target.checked)}
                          />{" "}
                          <span className="mono">{formatStrategyLabel(st.sid, st.display_name)}</span>
                        </label>
                      );
                    })}
                  </div>
                )}
                <div className="b10-actions">
                  <input
                    type="text"
                    placeholder="手动输入策略编号（如 s1）"
                    value={manualSidInput}
                    onChange={(e) => setManualSidInput(e.target.value)}
                  />
                  <Button type="button" size="sm" onClick={addManualStrategy}>
                    + 加入策略
                  </Button>
                </div>
              </div>

              {enableMembers.length > 0 && (
                <div className="b10-table-scroll">
                  <table className="b10-table">
                    <thead>
                      <tr>
                        <th>策略</th>
                        <th>初始资金（元）</th>
                        <th>初始已有持仓（可选）</th>
                      </tr>
                    </thead>
                    <tbody>
                      {enableMembers.map((m, mIdx) => (
                        <tr key={m.sid}>
                          <td className="mono">
                            <strong>{m.sid}</strong>
                          </td>
                          <td>
                            <input
                              type="text"
                              inputMode="decimal"
                              aria-label={`${m.sid} 初始资金（元）`}
                              placeholder="如 100000"
                              value={m.cashYuan}
                              onChange={(e) => {
                                const v = e.target.value;
                                setPrecheckRes(null);
                                setEnableMembers((prev) =>
                                  prev.map((row, idx) => (idx === mIdx ? { ...row, cashYuan: v } : row)),
                                );
                              }}
                            />
                          </td>
                          <td>
                            {m.holdings.map((h, hIdx) => (
                              <div key={hIdx} className="b10-actions">
                                <input
                                  type="text"
                                  placeholder="代码 如 600519.SH"
                                  value={h.symbol}
                                  onChange={(e) => {
                                    const v = e.target.value;
                                    setPrecheckRes(null);
                                    setEnableMembers((prev) =>
                                      prev.map((row, idx) =>
                                        idx === mIdx
                                          ? {
                                              ...row,
                                              holdings: row.holdings.map((hr, hi) =>
                                                hi === hIdx ? { ...hr, symbol: v } : hr,
                                              ),
                                            }
                                          : row,
                                      ),
                                    );
                                  }}
                                />
                                <input
                                  type="number"
                                  placeholder="总股数"
                                  min={0}
                                  value={h.qty}
                                  onChange={(e) => {
                                    const v = e.target.value;
                                    setPrecheckRes(null);
                                    setEnableMembers((prev) =>
                                      prev.map((row, idx) =>
                                        idx === mIdx
                                          ? {
                                              ...row,
                                              holdings: row.holdings.map((hr, hi) =>
                                                hi === hIdx ? { ...hr, qty: v } : hr,
                                              ),
                                            }
                                          : row,
                                      ),
                                    );
                                  }}
                                />
                                <input
                                  type="number"
                                  placeholder="可卖股数"
                                  min={0}
                                  value={h.sellableQty}
                                  onChange={(e) => {
                                    const v = e.target.value;
                                    setPrecheckRes(null);
                                    setEnableMembers((prev) =>
                                      prev.map((row, idx) =>
                                        idx === mIdx
                                          ? {
                                              ...row,
                                              holdings: row.holdings.map((hr, hi) =>
                                                hi === hIdx ? { ...hr, sellableQty: v } : hr,
                                              ),
                                            }
                                          : row,
                                      ),
                                    );
                                  }}
                                />
                                <Button
                                  type="button"
                                  size="sm"
                                  variant="ghost"
                                  onClick={() => {
                                    setPrecheckRes(null);
                                    setEnableMembers((prev) =>
                                      prev.map((row, idx) =>
                                        idx === mIdx
                                          ? { ...row, holdings: row.holdings.filter((_, hi) => hi !== hIdx) }
                                          : row,
                                      ),
                                    );
                                  }}
                                >
                                  删除
                                </Button>
                              </div>
                            ))}
                            <Button
                              type="button"
                              size="sm"
                              onClick={() => {
                                setPrecheckRes(null);
                                setEnableMembers((prev) =>
                                  prev.map((row, idx) =>
                                    idx === mIdx
                                      ? {
                                          ...row,
                                          holdings: [...row.holdings, { symbol: "", qty: "0", sellableQty: "0" }],
                                        }
                                      : row,
                                  ),
                                );
                              }}
                            >
                              + 添加持仓
                            </Button>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}

              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>费率模板</span>
                  <select value={feeVer} onChange={(e) => setFeeVer(e.target.value)}>
                    <option value="">默认模板</option>
                    {feeSchedules.map((fs) => (
                      <option key={fs.fee_ver} value={String(fs.fee_ver)}>
                        {formatFeeScheduleOption(fs)}
                      </option>
                    ))}
                  </select>
                </label>

                {isCreditAcc && (
                  <label className="b10-field">
                    <span>最低维持担保比例（%）</span>
                    <input
                      type="text"
                      inputMode="decimal"
                      aria-label="最低维持担保比例（%）"
                      placeholder="默认 150"
                      value={rMinPct}
                      onChange={(e) => {
                        setPrecheckRes(null);
                        setRMinPct(e.target.value);
                      }}
                    />
                    {!creditRMinValid ? (
                      <span className="b10-hint warn">请输入 110 至 1000 之间的百分比数值</span>
                    ) : (
                      <span className="b10-hint">
                        用于核定按担保比可新增融资上限，并在运行中跌破该比例时暂停新买入（卖出与还款照常放行）。
                      </span>
                    )}
                  </label>
                )}
              </div>

              <div className="b10-actions">
                <Button type="button" size="sm" variant="primary" onClick={() => void runPrecheck()} disabled={prechecking || quickReconciling}>
                  {prechecking ? <Spinner /> : "核对"}
                </Button>
                {needsReconcileHint && (
                  <Button type="button" size="sm" onClick={() => void handleQuickReconcile()} disabled={quickReconciling || prechecking}>
                    {quickReconciling ? <Spinner /> : "立即全量对账"}
                  </Button>
                )}
                {precheckRes && (
                  <Tag tone={precheckRes.ok ? "ok" : "danger"}>
                    {precheckRes.ok ? "核对通过，可以启用" : "核对未通过，请调整分配额"}
                  </Tag>
                )}
              </div>

              {precheckRes && (
                <>
                  {precheckRes.account_type === "CREDIT" && (
                    <div className="b10-batch-summary mono">
                      <div>
                        可用现金 <strong>{fmtE4OrPending(precheckRes.available_cash_e4)}</strong> 元 + 按担保比可新增融资{" "}
                        <strong>{fmtE4OrPending(precheckRes.delta_l_max_e4)}</strong> 元 = 合计容量{" "}
                        <strong>{fmtE4OrPending(precheckRes.capacity_e4)}</strong> 元
                      </div>
                      {precheckRes.credit_overview && (
                        <div className="muted">
                          券商账户总资产 {fmtE4OrPending(precheckRes.credit_overview.total_asset_e4)} 元 · 总负债{" "}
                          {fmtE4OrPending(precheckRes.credit_overview.total_debt_e4)} 元 · 存量融资合约{" "}
                          {precheckRes.credit_overview.fin_compact_count} 笔（策略账本完全不计入存量负债）
                        </div>
                      )}
                    </div>
                  )}

                  {precheckRes.warnings.length > 0 && (
                    <div className="banner banner-warn">
                      <ul className="b10-list">
                        {precheckRes.warnings.map((w) => (
                          <li key={w}>{precheckWarningLabel(w)}</li>
                        ))}
                      </ul>
                    </div>
                  )}

                  <table className="b10-table">
                    <thead>
                      <tr>
                        <th>核对项</th>
                        <th className="b10-num">需要</th>
                        <th className="b10-num">可用</th>
                        <th>结果</th>
                      </tr>
                    </thead>
                    <tbody>
                      {precheckRes.items.map((it) => {
                        const isQty = it.code.startsWith("HOLDING_");
                        return (
                          <tr key={it.code}>
                            <td>{precheckItemLabel(it.code)}</td>
                            <td className="mono b10-num">
                              {isQty ? `${fmtInt(it.need_e4)} 股` : `${fmtE4OrPending(it.need_e4)} 元`}
                            </td>
                            <td className="mono b10-num">
                              {isQty ? `${fmtInt(it.have_e4)} 股` : `${fmtE4OrPending(it.have_e4)} 元`}
                            </td>
                            <td>
                              <Tag tone={it.ok ? "ok" : "danger"}>{it.ok ? "通过" : "超出上限"}</Tag>
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </>
              )}
            </>
          )}

          {kind === "update_config" && (
            <>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>最低维持担保比例（%）</span>
                  <input
                    type="text"
                    inputMode="decimal"
                    aria-label="最低维持担保比例（%）"
                    value={rMinPct}
                    onChange={(e) => setRMinPct(e.target.value)}
                    required
                  />
                  <span className="b10-hint">跌破该比例时暂停买入与融资买入，卖出与还款照常放行（立即生效）。</span>
                </label>
                <label className="b10-field">
                  <span>预警担保比例（%）</span>
                  <input
                    type="text"
                    inputMode="decimal"
                    aria-label="预警担保比例（%）"
                    value={warnPct}
                    onChange={(e) => setWarnPct(e.target.value)}
                    required
                  />
                  <span className="b10-hint">须不低于最低维持担保比例，低于该线时界面高亮预警。</span>
                </label>
                <label className="b10-field">
                  <span>存量合约到期提醒天数（天）</span>
                  <input
                    type="number"
                    min={0}
                    max={365}
                    value={dueWarnDays}
                    onChange={(e) => setDueWarnDays(e.target.value)}
                    required
                  />
                </label>
              </div>
              {!updateConfigValid && (
                <span className="b10-hint warn">请确保 110% ≤ 最低维持担保比例 ≤ 预警担保比例 ≤ 1000%，天数在 0–365。</span>
              )}
            </>
          )}

          {kind === "disable" && (
            <>
              <div className="banner banner-warn">
                仅要求当前无未终结委托即可随时停用；停用将自动清零各策略虚拟资金与持仓台账，不影响您在券商账户中原有的手工持仓与融资合约。
              </div>
              <label className="b10-field">
                <span>停用后仍具交易权策略确认列表（逗号分隔，已按当前配置自动填入）</span>
                <input type="text" value={confirmTraders} onChange={(e) => setConfirmTraders(e.target.value)} />
              </label>
            </>
          )}

          {(kind === "add_owner" || kind === "retire_owner" || kind === "reactivate_owner") && (
            <label className="b10-field">
              <span>策略编号</span>
              <input type="text" value={sid} onChange={(e) => setSid(e.target.value)} required />
            </label>
          )}

          {kind === "transfer" && (
            <>
              <label className="b10-field">
                <span>划拨维度</span>
                <select
                  value={transferKind}
                  onChange={(e) => setTransferKind(e.target.value as "cash" | "position")}
                >
                  <option value="cash">资金</option>
                  <option value="position">持仓</option>
                </select>
              </label>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>转出方</span>
                  <select aria-label="转出方" value={fromOwner} onChange={(e) => setFromOwner(e.target.value)}>
                    {ownerOptions.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="b10-field">
                  <span>转入方</span>
                  <select aria-label="转入方" value={toOwner} onChange={(e) => setToOwner(e.target.value)}>
                    {ownerOptions.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </label>
              </div>
              {sameOwnerError && <span className="b10-hint warn">{sameOwnerError}</span>}
              {transferKind === "cash" ? (
                <label className="b10-field">
                  <span>金额（元）</span>
                  <input
                    type="text"
                    inputMode="decimal"
                    placeholder="例如 200000"
                    value={amountYuan}
                    onChange={(e) => setAmountYuan(e.target.value)}
                    required
                  />
                  {cashAmountError ? (
                    <span className="b10-hint warn">{cashAmountError}</span>
                  ) : (
                    <span className="b10-hint">按元输入（最多 4 位小数）。</span>
                  )}
                </label>
              ) : (
                <>
                  <label className="b10-field">
                    <span>股票代码</span>
                    <input
                      type="text"
                      placeholder="如 600519.SH 或 000001.SZ"
                      value={symbol}
                      onChange={(e) => setSymbol(e.target.value)}
                      required
                    />
                    <span className="b10-hint">带交易所后缀：上交所 .SH，深交所 .SZ。</span>
                  </label>
                  <div className="b10-grid-2">
                    <label className="b10-field">
                      <span>可卖数量（股）</span>
                      <input type="number" value={sellableQty} onChange={(e) => setSellableQty(e.target.value)} />
                    </label>
                    <label className="b10-field">
                      <span>锁定数量（股）</span>
                      <input type="number" value={lockedQty} onChange={(e) => setLockedQty(e.target.value)} />
                    </label>
                  </div>
                  <label className="b10-field">
                    <span>成本价（元/股，从未归属转入时留空取柜台成本价）</span>
                    <input
                      type="text"
                      inputMode="decimal"
                      placeholder="留空取柜台成本价"
                      value={costYuan}
                      onChange={(e) => setCostYuan(e.target.value)}
                    />
                    {posCostError ? (
                      <span className="b10-hint warn">{posCostError}</span>
                    ) : computedTotalCostE4 !== null ? (
                      <span className="b10-hint mono">
                        预计划拨总成本：{fmtE4(computedTotalCostE4)} 元（{totalPosQty} 股）
                      </span>
                    ) : (
                      <span className="b10-hint">从成员转出时自动按比例结转持仓成本，无需填写。</span>
                    )}
                  </label>
                </>
              )}
            </>
          )}

          {kind === "batch_target" && batchPlan && (
            <>
              <div className="banner banner-warn">
                按行顺序提交（先执行划回再执行划出）。若某行失败，已成功行保留，可单独重试失败行。
              </div>
              <table className="b10-table">
                <thead>
                  <tr>
                    <th>成员</th>
                    <th>当前现金 / 可用（元）</th>
                    <th>目标金额（元）</th>
                    <th>预计划拨 / 状态</th>
                  </tr>
                </thead>
                <tbody>
                  {batchPlan.rows.map((r) => {
                    const execRes = batchResults[r.owner];
                    const isSucceeded = execRes?.status === "succeeded";
                    return (
                      <tr key={r.owner}>
                        <td className="mono">
                          <strong>{formatStrategyLabel(r.owner, r.displayName)}</strong>
                        </td>
                        <td className="mono">
                          {fmtE4(r.currentCashE4)} / {fmtE4(r.freeCashE4)}
                        </td>
                        <td>
                          <input
                            type="text"
                            inputMode="decimal"
                            className="b10-batch-input mono"
                            aria-label={`${r.owner} 目标金额（元）`}
                            placeholder={`当前 ${e4ToYuanInput(r.currentCashE4)}`}
                            value={batchTargets[r.owner] ?? ""}
                            disabled={submitting || isSucceeded}
                            onChange={(e) => {
                              const val = e.target.value;
                              setBatchTargets((prev) => ({ ...prev, [r.owner]: val }));
                              if (execRes?.status === "failed") {
                                setBatchResults((prev) => {
                                  const next = { ...prev };
                                  delete next[r.owner];
                                  return next;
                                });
                              }
                            }}
                          />
                        </td>
                        <td className="mono">
                          {isSucceeded ? (
                            <Tag tone="ok">已成功</Tag>
                          ) : execRes?.status === "failed" ? (
                            <div>
                              <Tag tone="danger">失败</Tag>{" "}
                              <span className="b10-hint warn">{execRes.error}</span>
                            </div>
                          ) : r.error ? (
                            <span className="b10-hint warn">{r.error}</span>
                          ) : r.kind === "draw" ? (
                            <span>+{fmtE4(r.amountE4)} 元（从未归属划入）</span>
                          ) : r.kind === "clawback" ? (
                            <span>-{fmtE4(r.amountE4)} 元（划回未归属）</span>
                          ) : (
                            <span className="muted">不变</span>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
              <div className="b10-batch-summary mono">
                <div>
                  {batchPlan.netDrawE4 >= 0 ? (
                    <>
                      总需从未归属划出：<strong>{fmtE4(batchPlan.netDrawE4)}</strong> 元
                    </>
                  ) : (
                    <>
                      预计划回未归属：<strong>{fmtE4(-batchPlan.netDrawE4)}</strong> 元
                    </>
                  )}{" "}
                  <span className="muted">
                    （划入 {fmtE4(batchPlan.totalDrawE4)} / 划回 {fmtE4(batchPlan.totalClawbackE4)}，共{" "}
                    {pendingBatchTransfers.length} 笔待执行）
                  </span>
                </div>
                <div>
                  当前可划拨上限：<strong>{fmtE4(uCashE4)}</strong> 元
                </div>
                {batchPlan.exceedsUnassigned && (
                  <span className="b10-hint warn">
                    净划出金额超过当前可划拨上限，请调低目标金额或先增加划回。
                  </span>
                )}
              </div>
            </>
          )}

          {kind === "adjust" && (
            <>
              <div className="muted">提示：锁定转可卖只需保持总持仓调整为 0，并将可卖持仓调整填为正股数。</div>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>成员</span>
                  <input type="text" value={toOwner} onChange={(e) => setToOwner(e.target.value)} required />
                </label>
                <label className="b10-field">
                  <span>股票代码（仅调资金/负债请留空）</span>
                  <input type="text" placeholder="如 600519.SH" value={symbol} onChange={(e) => setSymbol(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>资金调整（元，正增负减）</span>
                  <input
                    type="text"
                    inputMode="decimal"
                    placeholder="如 1000 或 -500"
                    value={cashDeltaYuan}
                    onChange={(e) => setCashDeltaYuan(e.target.value)}
                  />
                  {parsedCashDeltaE4 === null && (
                    <span className="b10-hint warn">请输入有效金额（元，支持正负号，最多 4 位小数）</span>
                  )}
                </label>
                {hasCredit && (
                  <label className="b10-field">
                    <span>融资负债调整（元，正增负减）</span>
                    <input
                      type="text"
                      inputMode="decimal"
                      placeholder="如 0 或 -5000"
                      value={debtDeltaYuan}
                      onChange={(e) => setDebtDeltaYuan(e.target.value)}
                    />
                    {parsedDebtDeltaE4 === null && (
                      <span className="b10-hint warn">请输入有效金额（元，支持正负号，最多 4 位小数）</span>
                    )}
                  </label>
                )}
                <label className="b10-field">
                  <span>总持仓调整（股，正增负减）</span>
                  <input type="number" value={qtyDelta} onChange={(e) => setQtyDelta(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>可卖持仓调整（股，正增负减）</span>
                  <input type="number" value={sellableDelta} onChange={(e) => setSellableDelta(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>成本调整（元，正增负减）</span>
                  <input
                    type="text"
                    inputMode="decimal"
                    placeholder="如 5000 或 -1000"
                    value={costDeltaYuan}
                    onChange={(e) => setCostDeltaYuan(e.target.value)}
                  />
                  {parsedCostDeltaE4 === null && (
                    <span className="b10-hint warn">请输入有效金额（元，支持正负号，最多 4 位小数）</span>
                  )}
                </label>
              </div>
            </>
          )}

          {kind === "corp_action" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>股票代码</span>
                <input type="text" placeholder="如 600519.SH" value={symbol} onChange={(e) => setSymbol(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>权益登记日（YYYYMMDD）</span>
                <input type="text" placeholder="如 20261221" value={recordDay} onChange={(e) => setRecordDay(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>送转股分子</span>
                <input type="number" value={bonusNum} onChange={(e) => setBonusNum(e.target.value)} />
                <span className="b10-hint">如 10 送转 3 股：分子填 3，分母填 10。</span>
              </label>
              <label className="b10-field">
                <span>送转股分母</span>
                <input type="number" value={bonusDen} onChange={(e) => setBonusDen(e.target.value)} min={1} />
                <span className="b10-hint">无送转时保持分子 0、分母 1。</span>
              </label>
              <label className="b10-field">
                <span>每股分红（元）</span>
                <input
                  type="text"
                  inputMode="decimal"
                  placeholder="如 0.5"
                  value={divYuan}
                  onChange={(e) => setDivYuan(e.target.value)}
                />
                {parsedDivE4 === null ? (
                  <span className="b10-hint warn">请输入有效非负金额（元，最多 4 位小数）</span>
                ) : (
                  <span className="b10-hint">按权益登记日持股数乘以每股分红分配现金。</span>
                )}
              </label>
            </div>
          )}

          {kind === "settle_order" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>订单号</span>
                <input type="number" value={orderUid} onChange={(e) => setOrderUid(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>人工核销数量（股）</span>
                <input type="number" value={manualQty} onChange={(e) => setManualQty(e.target.value)} min={0} required />
              </label>
              <label className="b10-field">
                <span>人工核销金额（元）</span>
                <input
                  type="text"
                  inputMode="decimal"
                  placeholder="如 12500.5"
                  value={manualAmtYuan}
                  onChange={(e) => setManualAmtYuan(e.target.value)}
                  required
                />
                {parsedManualAmtE4 === null ? (
                  <span className="b10-hint warn">请输入有效非负金额（元，最多 4 位小数）</span>
                ) : (
                  <span className="b10-hint">填写最终确认的成交总额（元），撤单/废单核销填 0。</span>
                )}
              </label>
            </div>
          )}

          {kind === "fee_schedule" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>佣金（万分之几）</span>
                <input
                  type="text"
                  inputMode="decimal"
                  placeholder="如 2.5"
                  value={commWan}
                  onChange={(e) => setCommWan(e.target.value)}
                />
                {parsedCommPpm === null ? (
                  <span className="b10-hint warn">请输入非负数（最多 2 位小数，如 2.5）</span>
                ) : (
                  <span className="b10-hint">按成交额双向收取；填 2.5 表示万分之 2.5。</span>
                )}
              </label>
              <label className="b10-field">
                <span>最低佣金（元）</span>
                <input
                  type="text"
                  inputMode="decimal"
                  placeholder="如 5（免五填 0）"
                  value={minCommYuan}
                  onChange={(e) => setMinCommYuan(e.target.value)}
                />
                {parsedMinCommE4 === null ? (
                  <span className="b10-hint warn">请输入有效非负金额（元，最多 4 位小数）</span>
                ) : (
                  <span className="b10-hint">单笔佣金低于此值时按此值收取；填 0 表示免五。</span>
                )}
              </label>
              <label className="b10-field">
                <span>印花税（万分之几）</span>
                <input
                  type="text"
                  inputMode="decimal"
                  placeholder="如 5"
                  value={stampWan}
                  onChange={(e) => setStampWan(e.target.value)}
                />
                {parsedStampPpm === null ? (
                  <span className="b10-hint warn">请输入非负数（最多 2 位小数，如 5）</span>
                ) : (
                  <span className="b10-hint">仅卖出收取；填 5 表示万分之 5。</span>
                )}
              </label>
              <label className="b10-field">
                <span>过户费（万分之几）</span>
                <input
                  type="text"
                  inputMode="decimal"
                  placeholder="如 0.1"
                  value={xferWan}
                  onChange={(e) => setXferWan(e.target.value)}
                />
                {parsedXferPpm === null ? (
                  <span className="b10-hint warn">请输入非负数（最多 2 位小数，如 0.1）</span>
                ) : (
                  <span className="b10-hint">填 0.1 表示十万分之一。</span>
                )}
              </label>
            </div>
          )}

          <div className="b10-grid-2">
            <label className="b10-field">
              <span>操作人</span>
              <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} required />
            </label>
            <label className="b10-field">
              <span>原因 / 备注 {needsNote ? "（必填）" : "（可选）"}</span>
              <input type="text" value={note} onChange={(e) => setNote(e.target.value)} required={needsNote} />
            </label>
          </div>

          {needsConfirmAcc && (
            <label className="b10-field">
              <span>
                二次确认：请输入账户编号 <code className="mono">{accountId}</code>
              </span>
              <input
                type="text"
                placeholder={accountId}
                value={confirmAcc}
                onChange={(e) => setConfirmAcc(e.target.value)}
                required
              />
            </label>
          )}

          <div className="modal-foot">
            <Button type="button" onClick={onClose}>
              取消
            </Button>
            <Button
              type="submit"
              variant={kind === "disable" || kind === "cancel_enable" ? "danger" : "primary"}
              disabled={!canSubmit}
            >
              {submitting
                ? "提交中…"
                : kind === "batch_target" && failedBatchCount > 0
                  ? "重试失败行"
                  : kind === "enable"
                    ? "确认启用"
                    : "确认执行"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
