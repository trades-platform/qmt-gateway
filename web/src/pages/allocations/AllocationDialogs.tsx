/* 共享账户分账运维确认弹窗集合：全部要求 confirm_account_id + request_id + operator + reason。 */

import { useState, type FormEvent, type ReactNode } from "react";

import { allocationsApi, type AccountAllocationsResp, type FreezeReason } from "../../api/allocations";
import { newRequestId, strategiesApi, type FeeScheduleView } from "../../api/strategies";
import { Button } from "../../ui/Button";
import { toast } from "../../ui/Toast";

import { formatStrategyError } from "../strategies/helpers";

export type AllocDialogKind =
  | "enable"
  | "disable"
  | "cancel_enable"
  | "add_owner"
  | "retire_owner"
  | "reactivate_owner"
  | "transfer"
  | "adjust"
  | "corp_action"
  | "unfreeze"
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
  adjust: "人工账本调整 (ADJUST)",
  corp_action: "公司行为分配 (CORP_ACTION)",
  unfreeze: "按原因显式解冻 (UNFREEZE)",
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
  const [transferKind, setTransferKind] = useState<"cash" | "position">("cash");
  const [fromOwner, setFromOwner] = useState("UNASSIGNED");
  const [toOwner, setToOwner] = useState(alloc?.owners[0]?.owner ?? "");
  const [amountE4, setAmountE4] = useState("0");
  const [symbol, setSymbol] = useState(preset?.symbol ?? "");
  const [sellableQty, setSellableQty] = useState("0");
  const [lockedQty, setLockedQty] = useState("0");
  const [costE4, setCostE4] = useState("");
  const [cashDeltaE4, setCashDeltaE4] = useState("0");
  const [qtyDelta, setQtyDelta] = useState("0");
  const [sellableDelta, setSellableDelta] = useState("0");
  const [costDeltaE4, setCostDeltaE4] = useState("0");
  const [recordDay, setRecordDay] = useState("");
  const [bonusNum, setBonusNum] = useState("0");
  const [bonusDen, setBonusDen] = useState("1");
  const [divE4, setDivE4] = useState("0");
  const [freezeReason, setFreezeReason] = useState<FreezeReason>(preset?.reason ?? "MANUAL");
  const [orderUid, setOrderUid] = useState("");
  const [manualQty, setManualQty] = useState("0");
  const [manualAmtE4, setManualAmtE4] = useState("0");

  // Fee schedule fields
  const [commPpm, setCommPpm] = useState("250");
  const [minCommE4, setMinCommE4] = useState("50000");
  const [stampPpm, setStampPpm] = useState("500");
  const [xferPpm, setXferPpm] = useState("10");

  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(initialError);

  const needsConfirmAcc = kind !== "fee_schedule";
  const needsNote = kind === "adjust" || kind === "settle_order" || kind === "unfreeze";
  const canSubmit =
    !submitting &&
    (!needsConfirmAcc || confirmAcc === accountId) &&
    operator.trim().length > 0 &&
    (!needsNote || note.trim().length > 0);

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
          commission_ppm: Number(commPpm),
          min_commission_e4: Number(minCommE4),
          stamp_duty_ppm: Number(stampPpm),
          transfer_fee_ppm: Number(xferPpm),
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
        await allocationsApi.transfer(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          kind: transferKind,
          from_owner: fromOwner.trim(),
          to_owner: toOwner.trim(),
          amount_e4: transferKind === "cash" ? Number(amountE4) : 0,
          symbol: transferKind === "position" ? symbol.trim().toUpperCase() : null,
          sellable_qty: transferKind === "position" ? Number(sellableQty) : 0,
          locked_qty: transferKind === "position" ? Number(lockedQty) : 0,
          cost_e4: transferKind === "position" && costE4.trim() ? Number(costE4) : null,
          actor,
          note: note.trim() || null,
        });
      } else if (kind === "adjust") {
        await allocationsApi.adjust(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          owner: toOwner.trim(),
          symbol: symbol.trim() ? symbol.trim().toUpperCase() : null,
          cash_delta_e4: Number(cashDeltaE4),
          qty_delta: Number(qtyDelta),
          sellable_delta: Number(sellableDelta),
          cost_delta_e4: Number(costDeltaE4),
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
          dividend_e4_per_share: Number(divE4),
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
      } else if (kind === "settle_order") {
        await allocationsApi.settleOrder(accountId, {
          confirm_account_id: confirmAcc,
          request_id: reqId,
          order_uid: Number(orderUid),
          manual_qty: Number(manualQty),
          manual_amount_e4: Number(manualAmtE4),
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
      <div className="modal">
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
                      v{fs.fee_ver} (佣金 {fs.params.commission_ppm}ppm / 最低 {fs.params.min_commission_e4}e4)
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
                <select value={transferKind} onChange={(e) => setTransferKind(e.target.value as "cash" | "position")}>
                  <option value="cash">资金 (cash)</option>
                  <option value="position">持仓 (position)</option>
                </select>
              </label>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>转出方 (from_owner)</span>
                  <input type="text" value={fromOwner} onChange={(e) => setFromOwner(e.target.value)} required />
                </label>
                <label className="b10-field">
                  <span>转入方 (to_owner)</span>
                  <input type="text" value={toOwner} onChange={(e) => setToOwner(e.target.value)} required />
                </label>
              </div>
              {transferKind === "cash" ? (
                <label className="b10-field">
                  <span>金额 (amount_e4，整数定点 1 元 = 10000)</span>
                  <input type="number" value={amountE4} onChange={(e) => setAmountE4(e.target.value)} required />
                </label>
              ) : (
                <>
                  <label className="b10-field">
                    <span>标的 (symbol)</span>
                    <input type="text" placeholder="600519.SH" value={symbol} onChange={(e) => setSymbol(e.target.value)} required />
                  </label>
                  <div className="b10-grid-2">
                    <label className="b10-field">
                      <span>可卖数量 (sellable_qty)</span>
                      <input type="number" value={sellableQty} onChange={(e) => setSellableQty(e.target.value)} />
                    </label>
                    <label className="b10-field">
                      <span>锁定数量 (locked_qty)</span>
                      <input type="number" value={lockedQty} onChange={(e) => setLockedQty(e.target.value)} />
                    </label>
                  </div>
                  <label className="b10-field">
                    <span>成本 (cost_e4，UNASSIGNED 转入时留空取柜台成本价)</span>
                    <input type="number" value={costE4} onChange={(e) => setCostE4(e.target.value)} />
                  </label>
                </>
              )}
            </>
          )}

          {kind === "adjust" && (
            <>
              <div className="muted">提示：锁定转可卖只需保持 qty_delta=0 并设置 sellable_delta &gt; 0。</div>
              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>成员 (owner)</span>
                  <input type="text" value={toOwner} onChange={(e) => setToOwner(e.target.value)} required />
                </label>
                <label className="b10-field">
                  <span>标的 (symbol，纯现金调整留空)</span>
                  <input type="text" value={symbol} onChange={(e) => setSymbol(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>现金增量 (cash_delta_e4)</span>
                  <input type="number" value={cashDeltaE4} onChange={(e) => setCashDeltaE4(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>总持仓增量 (qty_delta)</span>
                  <input type="number" value={qtyDelta} onChange={(e) => setQtyDelta(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>可卖增量 (sellable_delta)</span>
                  <input type="number" value={sellableDelta} onChange={(e) => setSellableDelta(e.target.value)} />
                </label>
                <label className="b10-field">
                  <span>成本增量 (cost_delta_e4)</span>
                  <input type="number" value={costDeltaE4} onChange={(e) => setCostDeltaE4(e.target.value)} />
                </label>
              </div>
            </>
          )}

          {kind === "corp_action" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>标的 (symbol)</span>
                <input type="text" value={symbol} onChange={(e) => setSymbol(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>权益登记日 (YYYYMMDD)</span>
                <input type="text" placeholder="20261221" value={recordDay} onChange={(e) => setRecordDay(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>送转分子 (bonus_num)</span>
                <input type="number" value={bonusNum} onChange={(e) => setBonusNum(e.target.value)} />
              </label>
              <label className="b10-field">
                <span>送转分母 (bonus_den)</span>
                <input type="number" value={bonusDen} onChange={(e) => setBonusDen(e.target.value)} min={1} />
              </label>
              <label className="b10-field">
                <span>每股分红 (dividend_e4_per_share)</span>
                <input type="number" value={divE4} onChange={(e) => setDivE4(e.target.value)} />
              </label>
            </div>
          )}

          {kind === "unfreeze" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>标的 (symbol 或 *)</span>
                <input type="text" value={symbol} onChange={(e) => setSymbol(e.target.value)} required />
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

          {kind === "settle_order" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>订单号 (order_uid)</span>
                <input type="number" value={orderUid} onChange={(e) => setOrderUid(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>人工核销数量 (manual_qty)</span>
                <input type="number" value={manualQty} onChange={(e) => setManualQty(e.target.value)} required />
              </label>
              <label className="b10-field">
                <span>人工核销金额 (manual_amount_e4)</span>
                <input type="number" value={manualAmtE4} onChange={(e) => setManualAmtE4(e.target.value)} required />
              </label>
            </div>
          )}

          {kind === "fee_schedule" && (
            <div className="b10-grid-2">
              <label className="b10-field">
                <span>佣金 (commission_ppm)</span>
                <input type="number" value={commPpm} onChange={(e) => setCommPpm(e.target.value)} />
              </label>
              <label className="b10-field">
                <span>最低佣金 (min_commission_e4)</span>
                <input type="number" value={minCommE4} onChange={(e) => setMinCommE4(e.target.value)} />
              </label>
              <label className="b10-field">
                <span>印花税 (stamp_duty_ppm)</span>
                <input type="number" value={stampPpm} onChange={(e) => setStampPpm(e.target.value)} />
              </label>
              <label className="b10-field">
                <span>过户费 (transfer_fee_ppm)</span>
                <input type="number" value={xferPpm} onChange={(e) => setXferPpm(e.target.value)} />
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
              {submitting ? "提交中..." : "确认执行"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
