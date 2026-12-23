/* 共享账户分账运维确认弹窗集合：全部要求 confirm_account_id + request_id + operator + reason。 */

import { useState, type FormEvent, type ReactNode } from "react";

import { allocationsApi, type AccountAllocationsResp, type FreezeReason } from "../../api/allocations";
import { newRequestId, strategiesApi, type FeeScheduleView } from "../../api/strategies";
import { fmtE4 } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { formatStrategyError, formatStrategyLabel } from "../strategies/helpers";
import {
  buildOwnerSelectOptions,
  computeBatchTargetPlan,
  computeTotalCostE4,
  creditBlockReasonLabel,
  e4ToYuanInput,
  executeBatchTransfers,
  formatFeeScheduleOption,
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
  | "unfreeze"
  | "credit_unblock"
  | "settle_order"
  | "reconcile"
  | "fee_schedule";

export interface AllocActionDialogProps {
  accountId: string;
  kind: AllocDialogKind;
  alloc: AccountAllocationsResp | null;
  feeSchedules: FeeScheduleView[];
  preset?: {
    sid?: string;
    symbol?: string;
    reason?: FreezeReason;
    creditReason?: string;
    creditScopeKey?: string;
  };
  initialError?: string | null;
  onClose: () => void;
  onDone: () => void;
}

const DIALOG_TITLES: Record<AllocDialogKind, string> = {
  enable: "启用共享分账",
  disable: "停用共享分账",
  cancel_enable: "取消启用过渡 (ENABLING → DISABLED)",
  add_owner: "添加共享成员",
  retire_owner: "退役共享成员",
  reactivate_owner: "重新激活成员",
  transfer: "资金 / 持仓划拨",
  batch_target: "批量设置目标金额",
  adjust: "人工账本调整 (ADJUST)",
  corp_action: "公司行为分配 (CORP_ACTION)",
  unfreeze: "按原因显式解冻 (UNFREEZE)",
  credit_unblock: "解除两融阻断 (CAS)",
  settle_order: "未决订单人工核销 (SETTLE_ORDER)",
  reconcile: "触发账户全量对账",
  fee_schedule: "创建费率模板",
};

export function AllocActionDialog({
  accountId,
  kind,
  alloc,
  feeSchedules,
  preset,
  initialError = null,
  onClose,
  onDone,
}: AllocActionDialogProps): ReactNode {
  const [confirmAcc, setConfirmAcc] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [note, setNote] = useState("");

  // Transfer / Adjust / Lifecycle / Fee fields
  const [ownersText, setOwnersText] = useState("");
  const [feeVer, setFeeVer] = useState<string>(String(alloc?.fee_ver ?? feeSchedules[0]?.fee_ver ?? ""));
  const [confirmTraders, setConfirmTraders] = useState("");
  const [sid, setSid] = useState(preset?.sid ?? "");
  const [transferKind, setTransferKind] = useState<"cash" | "position" | "fin_limit">("cash");
  const [fromOwner, setFromOwner] = useState(UNASSIGNED_OWNER);
  const [toOwner, setToOwner] = useState(
    alloc?.owners.find((o) => o.state === "ACTIVE")?.owner ?? alloc?.owners[0]?.owner ?? "",
  );
  const [amountYuan, setAmountYuan] = useState("");
  const [creditReason, setCreditReason] = useState(preset?.creditReason ?? "MANUAL");
  const [creditScopeKey, setCreditScopeKey] = useState(preset?.creditScopeKey ?? "*");
  const [symbol, setSymbol] = useState(preset?.symbol ?? "");
  const [sellableQty, setSellableQty] = useState("0");
  const [lockedQty, setLockedQty] = useState("0");
  const [costYuan, setCostYuan] = useState("");
  const [batchTargets, setBatchTargets] = useState<Record<string, string>>({});
  const [batchResults, setBatchResults] = useState<Record<string, BatchRowExecResult>>({});
  const [cashDeltaYuan, setCashDeltaYuan] = useState("0");
  const [qtyDelta, setQtyDelta] = useState("0");
  const [sellableDelta, setSellableDelta] = useState("0");
  const [costDeltaYuan, setCostDeltaYuan] = useState("0");
  const [recordDay, setRecordDay] = useState("");
  const [bonusNum, setBonusNum] = useState("0");
  const [bonusDen, setBonusDen] = useState("1");
  const [divYuan, setDivYuan] = useState("0");
  const [freezeReason, setFreezeReason] = useState<FreezeReason>(preset?.reason ?? "MANUAL");
  const [orderUid, setOrderUid] = useState("");
  const [manualQty, setManualQty] = useState("0");
  const [manualAmtYuan, setManualAmtYuan] = useState("0");

  // Fee schedule fields（前端按万分之几 / 元展示，提交时精确换算为 ppm / e4）
  const [commWan, setCommWan] = useState("2.5");
  const [minCommYuan, setMinCommYuan] = useState("5");
  const [stampWan, setStampWan] = useState("5");
  const [xferWan, setXferWan] = useState("0.1");

  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(initialError);

  const hasCredit = Boolean(alloc?.credit);
  const ownerOptions = buildOwnerSelectOptions(alloc?.owners ?? [], [fromOwner, toOwner]);
  const sameOwnerError = kind === "transfer" && fromOwner.trim() === toOwner.trim() ? "转出方与转入方不能相同" : null;
  const finLimitEndpointError =
    kind === "transfer" &&
    transferKind === "fin_limit" &&
    fromOwner.trim() !== UNASSIGNED_OWNER &&
    toOwner.trim() !== UNASSIGNED_OWNER
      ? "融资额度仅支持在未归属余量 (UNASSIGNED) 与成员之间双向划拨"
      : null;

  const isAmountTransfer = transferKind === "cash" || transferKind === "fin_limit";
  const parsedCashE4 = isAmountTransfer ? yuanToE4(amountYuan) : null;
  const cashAmountError =
    kind === "transfer" && isAmountTransfer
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
      !finLimitEndpointError &&
      fromOwner.trim().length > 0 &&
      toOwner.trim().length > 0 &&
      (isAmountTransfer
        ? parsedCashE4 !== null && parsedCashE4 > 0
        : symbol.trim().length > 0 && totalPosQty > 0 && !posCostError));

  const uCashE4 = alloc?.unassigned?.cash_e4 ?? null;
  const batchPlan =
    kind === "batch_target"
      ? computeBatchTargetPlan(alloc?.owners ?? [], batchTargets, uCashE4)
      : null;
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
  const parsedCostDeltaE4 = kind === "adjust" ? signedYuanToE4(costDeltaYuan) : null;
  const adjustValid =
    kind !== "adjust" || (toOwner.trim().length > 0 && parsedCashDeltaE4 !== null && parsedCostDeltaE4 !== null);

  const parsedDivE4 = kind === "corp_action" ? yuanToE4(divYuan) : null;
  const corpActionValid = kind !== "corp_action" || parsedDivE4 !== null;

  const parsedManualAmtE4 = kind === "settle_order" ? yuanToE4(manualAmtYuan) : null;
  const settleOrderValid = kind !== "settle_order" || parsedManualAmtE4 !== null;

  const needsConfirmAcc = kind !== "fee_schedule";
  const needsNote = kind === "adjust" || kind === "settle_order" || kind === "unfreeze" || kind === "credit_unblock";
  const enableBlockedByAccountType =
    kind === "enable" && alloc?.account_type !== undefined && alloc.account_type !== "STOCK";
  const canSubmit =
    !submitting &&
    !enableBlockedByAccountType &&
    (!needsConfirmAcc || confirmAcc === accountId) &&
    operator.trim().length > 0 &&
    (!needsNote || note.trim().length > 0) &&
    transferValid &&
    batchValid &&
    feeScheduleValid &&
    adjustValid &&
    corpActionValid &&
    settleOrderValid;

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
        await allocationsApi.enable(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          owners: ownersText
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean),
          fee_ver: feeVer.trim() ? Number(feeVer) : null,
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
        if (transferKind === "fin_limit") {
          await allocationsApi.creditLimitTransfer(accountId, {
            confirm_account_id: confirmAcc,
            request_id: reqId,
            from_owner: fromOwner.trim(),
            to_owner: toOwner.trim(),
            amount_e4: parsedCashE4 ?? 0,
            expected_risk_rev: alloc?.credit?.risk_rev ?? null,
            expected_snapshot_key: alloc?.credit?.snapshot_key ?? null,
            actor,
            note: note.trim() || null,
          });
        } else {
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
        }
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
      } else if (kind === "unfreeze") {
        await allocationsApi.unfreeze(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          symbol: symbol.trim() || "*",
          reason: freezeReason,
          note: note.trim(),
          actor,
        });
      } else if (kind === "credit_unblock") {
        await allocationsApi.creditUnblock(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          reason: creditReason.trim(),
          scope_key: creditScopeKey.trim() || "*",
          expected_risk_rev: alloc?.credit?.risk_rev ?? null,
          expected_snapshot_key: alloc?.credit?.snapshot_key ?? null,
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
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className={kind === "batch_target" ? "modal b10-modal-wide" : "modal"}>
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
              {enableBlockedByAccountType && (
                <div className="banner banner-warn">
                  当前账户为两融账户（CREDIT），仅普通股票账户（STOCK）支持在页面启用共享分账。
                </div>
              )}
              <label className="b10-field">
                <span>初始成员 sid 列表（逗号分隔）</span>
                <input type="text" placeholder="s1,s2" value={ownersText} onChange={(e) => setOwnersText(e.target.value)} />
              </label>
              <label className="b10-field">
                <span>费率模板 (fee_ver)</span>
                <select value={feeVer} onChange={(e) => setFeeVer(e.target.value)}>
                  <option value="">默认模板</option>
                  {feeSchedules.map((fs) => (
                    <option key={fs.fee_ver} value={String(fs.fee_ver)}>
                      {formatFeeScheduleOption(fs)}
                    </option>
                  ))}
                </select>
              </label>
            </>
          )}

          {kind === "disable" && (
            <label className="b10-field">
              <span>停用后仍具交易权策略确认列表 (confirm_traders，逗号分隔，须精确匹配)</span>
              <input type="text" value={confirmTraders} onChange={(e) => setConfirmTraders(e.target.value)} />
            </label>
          )}

          {(kind === "add_owner" || kind === "retire_owner" || kind === "reactivate_owner") && (
            <label className="b10-field">
              <span>策略 ID (sid)</span>
              <input type="text" value={sid} onChange={(e) => setSid(e.target.value)} required />
            </label>
          )}

          {kind === "transfer" && (
            <>
              <label className="b10-field">
                <span>划拨维度</span>
                <select
                  value={transferKind}
                  onChange={(e) => setTransferKind(e.target.value as "cash" | "position" | "fin_limit")}
                >
                  <option value="cash">资金 (cash)</option>
                  <option value="position">持仓 (position)</option>
                  {hasCredit && <option value="fin_limit">融资额度（元）</option>}
                </select>
              </label>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>转出方 (from_owner)</span>
                  <select aria-label="转出方" value={fromOwner} onChange={(e) => setFromOwner(e.target.value)}>
                    {ownerOptions.map((opt) => (
                      <option key={opt.value} value={opt.value}>
                        {opt.label}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="b10-field">
                  <span>转入方 (to_owner)</span>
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
              {finLimitEndpointError && <span className="b10-hint warn">{finLimitEndpointError}</span>}
              {isAmountTransfer ? (
                <label className="b10-field">
                  <span>{transferKind === "fin_limit" ? "融资额度（元）" : "金额（元）"}</span>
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
                  ) : transferKind === "fin_limit" ? (
                    <span className="b10-hint">
                      S1 仅允许单一融资债务主（{alloc?.credit?.debt_owner ?? "未指定"}）持有正融资额度；划出至未归属余量不得超过该成员剩余可用融资额度（free_limit），划入需具备有效券商快照。
                    </span>
                  ) : (
                    <span className="b10-hint">
                      按元输入（最多 4 位小数），提交时自动转换为定点整数 e4。
                    </span>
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
                    <span>成本价（元/股，从 UNASSIGNED 转入时留空取柜台成本价）</span>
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
                      <span className="b10-hint">从成员转出时后端自动按比例结转持仓成本，无需填写。</span>
                    )}
                  </label>
                </>
              )}
            </>
          )}

          {kind === "batch_target" && batchPlan && (
            <>
              <div className="banner banner-warn">
                按行顺序提交（非原子，每行独立 request_id）；先执行划回再执行划出。若某行失败，已成功行保留，可单独重试失败行。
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
                  当前可划拨上限 U_cash：<strong>{fmtE4(uCashE4)}</strong> 元
                </div>
                {batchPlan.exceedsUnassigned && (
                  <span className="b10-hint warn">
                    净划出金额超过当前可划拨上限 U_cash，请调低目标金额或先增加划回。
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
                  <span>成员 (owner)</span>
                  <input type="text" value={toOwner} onChange={(e) => setToOwner(e.target.value)} required />
                </label>
                <label className="b10-field">
                  <span>股票代码（仅调现金请留空）</span>
                  <input type="text" placeholder="如 600519.SH" value={symbol} onChange={(e) => setSymbol(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>现金调整（元，正增负减）</span>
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
                <span>权益登记日 (YYYYMMDD)</span>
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

          {kind === "unfreeze" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>股票代码（整户填 *）</span>
                <input type="text" placeholder="如 600519.SH 或 *" value={symbol} onChange={(e) => setSymbol(e.target.value)} required />
                <span className="b10-hint">填具体代码仅解冻该标的，填 * 解冻整个账户/资金维度。</span>
              </label>
              <label className="b10-field">
                <span>冻结原因 (reason，仅解除指定原因)</span>
                <select value={freezeReason} onChange={(e) => setFreezeReason(e.target.value as FreezeReason)}>
                  <option value="DRIFT">DRIFT</option>
                  <option value="NEGATIVE">NEGATIVE</option>
                  <option value="OVERFILL">OVERFILL</option>
                  <option value="SETTLE_CONFLICT">SETTLE_CONFLICT</option>
                  <option value="ROLLOVER_UNCONFIRMED">ROLLOVER_UNCONFIRMED</option>
                  <option value="MANUAL">MANUAL</option>
                </select>
              </label>
            </div>
          )}

          {kind === "credit_unblock" && (
            <>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>阻断原因</span>
                  <input
                    type="text"
                    value={creditReason}
                    onChange={(e) => setCreditReason(e.target.value)}
                    required
                  />
                  <span className="b10-hint">{creditBlockReasonLabel(creditReason)}</span>
                </label>
                <label className="b10-field">
                  <span>作用范围 (scope_key)</span>
                  <input
                    type="text"
                    value={creditScopeKey}
                    onChange={(e) => setCreditScopeKey(e.target.value)}
                    required
                  />
                  <span className="b10-hint">整户填 *，单成员填 owner:&lt;sid&gt;，单合约填 contract:&lt;key&gt;。</span>
                </label>
              </div>
              <div className="b10-hint">
                解除阻断走管理锁 + 风险版本 CAS（当前 v{alloc?.credit?.risk_rev ?? 0}），不受现有阻断拦截；重启不会自动清除任何阻断。
              </div>
            </>
          )}

          {kind === "settle_order" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>订单号 (order_uid)</span>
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
                  <span className="b10-hint">按成交额双向收取；填 2.5 表示万2.5（后台换算为 250 ppm）。</span>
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
                  <span className="b10-hint">仅卖出收取；填 5 表示万5（后台换算为 500 ppm）。</span>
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
                  <span className="b10-hint">填 0.1 表示十万分之一（10 ppm）。</span>
                )}
              </label>
            </div>
          )}

          <div className="b10-grid-2">
            <label className="b10-field">
              <span>操作人 (operator)</span>
              <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} required />
            </label>
            <label className="b10-field">
              <span>原因 / 备注 {needsNote ? "(必填)" : "(可选)"}</span>
              <input type="text" value={note} onChange={(e) => setNote(e.target.value)} required={needsNote} />
            </label>
          </div>

          {needsConfirmAcc && (
            <label className="b10-field">
              <span>
                二次确认：请输入账户 ID <code className="mono">{accountId}</code>
              </span>
              <input
                type="text"
                placeholder={accountId}
                value={confirmAcc}
                onChange={(e) => setConfirmAcc(e.target.value)}
              />
            </label>
          )}

          <div className="modal-foot">
            <Button onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button type="submit" variant="primary" disabled={!canSubmit}>
              {submitting
                ? "提交中..."
                : kind === "batch_target" && failedBatchCount > 0
                  ? `重试失败行 (${failedBatchCount})`
                  : "确认执行"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
