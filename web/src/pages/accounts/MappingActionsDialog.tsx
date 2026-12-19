import { useState, type FormEvent, type ReactNode } from "react";

import { api } from "../../api/client";
import type { AccountMappingView, AccountType } from "../../api/types";
import {
  formatApiConflictError,
  initialModifyForm,
  loadSavedOperator,
  MAX_NOTE_LEN,
  OPERATOR_RE,
  saveOperator,
  validateModifyForm,
  type FormattedConflictError,
  type ModifyFormState,
} from "../../lib/accountDiscovery";
import { Button } from "../../ui/Button";
import { Segmented } from "../../ui/Segmented";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

const TYPE_OPTIONS: readonly { value: AccountType; label: string }[] = [
  { value: "STOCK", label: "STOCK（普通证券）" },
  { value: "CREDIT", label: "CREDIT（两融信用）" },
];

export interface MappingActionsDialogProps {
  mode: "modify" | "revoke";
  mapping: AccountMappingView;
  safeMode: boolean;
  onClose: () => void;
  onDone: (updated: AccountMappingView) => void;
}

export function MappingActionsDialog({
  mode,
  mapping,
  safeMode,
  onClose,
  onDone,
}: MappingActionsDialogProps): ReactNode {
  const [modForm, setModForm] = useState<ModifyFormState>(() => initialModifyForm(mapping, loadSavedOperator()));
  const [revOperator, setRevOperator] = useState<string>(() => loadSavedOperator());
  const [revReason, setRevReason] = useState<string>("");
  const [submitting, setSubmitting] = useState(false);
  const [err, setErr] = useState<FormattedConflictError | null>(null);

  const expectedVersion = mapping.version ?? 0;

  if (mode === "revoke") {
    const canRevoke =
      !safeMode &&
      !submitting &&
      expectedVersion > 0 &&
      OPERATOR_RE.test(revOperator.trim()) &&
      revReason.trim().length > 0 &&
      revReason.trim().length <= MAX_NOTE_LEN;

    const handleRevoke = async (e: FormEvent): Promise<void> => {
      e.preventDefault();
      if (!canRevoke) return;
      setSubmitting(true);
      setErr(null);
      try {
        saveOperator(revOperator);
        const updated = await api.revokeAccountMapping(mapping.account_id, {
          operator: revOperator.trim(),
          expected_version: expectedVersion,
          reason: revReason.trim(),
        });
        toast(
          mapping.overlay_redundant
            ? `已清理 ${mapping.account_id} 的冗余 DB 覆盖层`
            : `已撤销覆盖层映射 ${mapping.account_id}（重启网关后生效）`,
          "ok",
        );
        onDone(updated);
      } catch (e2: unknown) {
        setErr(formatApiConflictError(e2));
      } finally {
        setSubmitting(false);
      }
    };

    return (
      <div className="modal-mask" role="dialog" aria-modal="true" aria-label="撤销映射">
        <div className="modal-card">
          <div className="modal-head">
            <h3>{mapping.overlay_redundant ? "清理已固化的冗余覆盖层" : "撤销 DB 覆盖层映射"}</h3>
            <Button size="sm" variant="ghost" onClick={onClose}>
              关闭
            </Button>
          </div>
          <form className="modal-body" onSubmit={(e) => void handleRevoke(e)}>
            {safeMode && (
              <div className="banner banner-danger">
                当前处于 <strong>SAFE_MODE</strong>，禁止执行撤销操作。
              </div>
            )}
            <div className="acct-fact-box">
              <div className="acct-fact-row">
                <span className="muted">逻辑账户 ID</span>
                <span className="mono">{mapping.account_id}</span>
              </div>
              <div className="acct-fact-row">
                <span className="muted">Agent / 资金号 / 类型</span>
                <span className="mono">
                  {mapping.agent_id} · {mapping.broker_account_mask} · {mapping.account_type}
                </span>
              </div>
            </div>

            {mapping.overlay_redundant ? (
              <div className="banner banner-ok">
                该映射已完整固化在 <code className="mono">gateway.yaml</code> 中；清理冗余覆盖层不会影响线上路由，也无需重启。
              </div>
            ) : (
              <div className="banner banner-warn">
                撤销后该覆盖层映射标记为 <Tag tone="danger">REVOKED</Tag>，并在<strong>重启网关后失效</strong>
                （若存在未终态委托或仍被 <code className="mono">allowed_accounts</code> /{" "}
                <code className="mono">risk.accounts</code> 引用，后端将拒绝撤销）。
              </div>
            )}

            <div className="form-field">
              <label htmlFor="rev-operator">
                操作人（写入审计日志）<span className="req">*</span>
              </label>
              <input
                id="rev-operator"
                type="text"
                placeholder="例如 ops_bob"
                value={revOperator}
                disabled={safeMode || submitting}
                onChange={(e) => setRevOperator(e.target.value)}
              />
            </div>

            <div className="form-field">
              <label htmlFor="rev-reason">
                撤销原因（必填，≤200 字）<span className="req">*</span>
              </label>
              <input
                id="rev-reason"
                type="text"
                placeholder={mapping.overlay_redundant ? "已固化到 gateway.yaml" : "停用该账户"}
                value={revReason}
                disabled={safeMode || submitting}
                onChange={(e) => setRevReason(e.target.value)}
              />
            </div>

            {err && <div className="banner banner-danger">{err.message}</div>}

            <div className="modal-foot">
              <Button variant="ghost" onClick={onClose} disabled={submitting}>
                取消
              </Button>
              <Button variant="danger" type="submit" disabled={!canRevoke}>
                {submitting ? "提交中..." : "确认撤销"}
              </Button>
            </div>
          </form>
        </div>
      </div>
    );
  }

  const modErrors = validateModifyForm(modForm, mapping);
  const canModify = !safeMode && !submitting && expectedVersion > 0 && modErrors.length === 0;
  const effectiveType: AccountType =
    modForm.changeType && modForm.accountType !== null ? modForm.accountType : mapping.account_type;

  const handleModify = async (e: FormEvent): Promise<void> => {
    e.preventDefault();
    if (!canModify) return;
    setSubmitting(true);
    setErr(null);
    try {
      saveOperator(modForm.operator);
      const repayTrimmed = modForm.directRepaySymbol.trim();
      const updated = await api.modifyAccountMapping(mapping.account_id, {
        operator: modForm.operator.trim(),
        expected_version: expectedVersion,
        account_type: modForm.changeType ? modForm.accountType : null,
        confirm_account_type: modForm.changeType ? modForm.confirmAccountType : null,
        ack_type_change: modForm.changeType ? modForm.ackTypeChange : false,
        direct_repay_symbol: effectiveType === "CREDIT" ? repayTrimmed : null,
        note: modForm.note.trim(),
      });
      toast(`已更新覆盖层映射 ${mapping.account_id}（重启网关后生效）`, "ok");
      onDone(updated);
    } catch (e2: unknown) {
      setErr(formatApiConflictError(e2));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="modal-mask" role="dialog" aria-modal="true" aria-label="修改覆盖层映射">
      <div className="modal-card modal-wide">
        <div className="modal-head">
          <h3>修改覆盖层映射 · {mapping.account_id}</h3>
          <Button size="sm" variant="ghost" onClick={onClose}>
            关闭
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleModify(e)}>
          {safeMode && (
            <div className="banner banner-danger">
              当前处于 <strong>SAFE_MODE</strong>，禁止修改映射。
            </div>
          )}

          <div className="acct-fact-box">
            <div className="acct-fact-row">
              <span className="muted">Agent / 资金号 / 当前类型</span>
              <span className="mono">
                {mapping.agent_id} · {mapping.broker_account_mask} · {mapping.account_type}
              </span>
            </div>
            <div className="acct-fact-row">
              <span className="muted">生效状态</span>
              <span>
                {mapping.effective ? (
                  <Tag tone="ok">已生效（禁止修改类型）</Tag>
                ) : (
                  <Tag tone="accent">尚未激活（允许修改类型）</Tag>
                )}
              </span>
            </div>
          </div>

          {!mapping.effective && (
            <div className="form-field">
              <label className="checkbox-line">
                <input
                  type="checkbox"
                  checked={modForm.changeType}
                  disabled={safeMode || submitting}
                  onChange={(e) =>
                    setModForm((f) => ({
                      ...f,
                      changeType: e.target.checked,
                      accountType: null,
                      confirmAccountType: null,
                      ackTypeChange: false,
                    }))
                  }
                />
                <span>修改账户类型（仅在从未激活进入 accounts 表且无历史订单/成交时允许）</span>
              </label>
            </div>
          )}

          {modForm.changeType && !mapping.effective && (
            <>
              <div className="form-field">
                <label>
                  新账户类型 <span className="req">*</span>
                  <span className="muted">（无默认选中）</span>
                </label>
                <Segmented
                  ariaLabel="新账户类型"
                  options={TYPE_OPTIONS}
                  value={modForm.accountType}
                  disabled={safeMode || submitting}
                  onChange={(v) => setModForm((f) => ({ ...f, accountType: v }))}
                />
              </div>
              <div className="form-field">
                <label>
                  再次确认新账户类型 <span className="req">*</span>
                </label>
                <Segmented
                  ariaLabel="确认新账户类型"
                  options={TYPE_OPTIONS}
                  value={modForm.confirmAccountType}
                  disabled={safeMode || submitting}
                  onChange={(v) => setModForm((f) => ({ ...f, confirmAccountType: v }))}
                />
              </div>
              {modForm.accountType !== null && modForm.accountType !== mapping.account_type && (
                <div className="banner banner-warn">
                  <label className="checkbox-line">
                    <input
                      type="checkbox"
                      checked={modForm.ackTypeChange}
                      disabled={safeMode || submitting}
                      onChange={(e) => setModForm((f) => ({ ...f, ackTypeChange: e.target.checked }))}
                    />
                    <span>
                      确认将类型从 <strong>{mapping.account_type}</strong> 修改为{" "}
                      <strong>{modForm.accountType}</strong>（操作将写入审计日志）。
                    </span>
                  </label>
                </div>
              )}
            </>
          )}

          {effectiveType === "CREDIT" && (
            <div className="form-field">
              <label htmlFor="mod-repay-sym">direct_repay_symbol（两融直接还款标的，可留空）</label>
              <input
                id="mod-repay-sym"
                type="text"
                value={modForm.directRepaySymbol}
                disabled={safeMode || submitting}
                onChange={(e) => setModForm((f) => ({ ...f, directRepaySymbol: e.target.value }))}
              />
            </div>
          )}

          <div className="form-row-2">
            <div className="form-field">
              <label htmlFor="mod-operator">
                操作人（写入审计日志）<span className="req">*</span>
              </label>
              <input
                id="mod-operator"
                type="text"
                placeholder="例如 ops_alice"
                value={modForm.operator}
                disabled={safeMode || submitting}
                onChange={(e) => setModForm((f) => ({ ...f, operator: e.target.value }))}
              />
            </div>
            <div className="form-field">
              <label htmlFor="mod-note">修改备注（可选，≤200 字）</label>
              <input
                id="mod-note"
                type="text"
                value={modForm.note}
                disabled={safeMode || submitting}
                onChange={(e) => setModForm((f) => ({ ...f, note: e.target.value }))}
              />
            </div>
          </div>

          {err && <div className="banner banner-danger">{err.message}</div>}

          <div className="modal-foot">
            <Button variant="ghost" onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button variant="primary" type="submit" disabled={!canModify}>
              {submitting ? "提交中..." : "确认保存修改"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
