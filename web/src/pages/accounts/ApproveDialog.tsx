import { useEffect, useState, type FormEvent, type ReactNode } from "react";

import { api } from "../../api/client";
import type {
  AccountType,
  ApproveResp,
  DiscoveredAccountDetailResp,
  DiscoveredAccountView,
} from "../../api/types";
import {
  formatApiConflictError,
  initialApproveForm,
  isTypeMismatch,
  loadSavedOperator,
  saveOperator,
  suggestAccountId,
  validateApproveForm,
  type ApproveFormState,
  type FormattedConflictError,
} from "../../lib/accountDiscovery";
import { Button } from "../../ui/Button";
import { Segmented } from "../../ui/Segmented";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

const TYPE_OPTIONS: readonly { value: AccountType; label: string }[] = [
  { value: "STOCK", label: "STOCK（普通证券）" },
  { value: "CREDIT", label: "CREDIT（两融信用）" },
];

export interface ApproveDialogProps {
  item: DiscoveredAccountView;
  safeMode: boolean;
  initialDetail?: DiscoveredAccountDetailResp | null;
  initialError?: FormattedConflictError | null;
  onClose: () => void;
  onApproved: (resp: ApproveResp) => void;
}

export function ApproveDialog({
  item,
  safeMode,
  initialDetail = null,
  initialError = null,
  onClose,
  onApproved,
}: ApproveDialogProps): ReactNode {
  const [detail, setDetail] = useState<DiscoveredAccountDetailResp | null>(initialDetail);
  const [loading, setLoading] = useState<boolean>(initialDetail === null);
  const [loadErr, setLoadErr] = useState<string | null>(null);
  const [form, setForm] = useState<ApproveFormState>(() => initialApproveForm(loadSavedOperator()));
  const [submitting, setSubmitting] = useState(false);
  const [submitErr, setSubmitErr] = useState<FormattedConflictError | null>(initialError);
  const [approvedResp, setApprovedResp] = useState<ApproveResp | null>(null);

  useEffect(() => {
    if (initialDetail !== null) return;
    const ctrl = new AbortController();
    setLoading(true);
    setLoadErr(null);
    void api
      .accountDiscoveryDetail(item.discovery_id, ctrl.signal)
      .then((res) => {
        setDetail(res);
      })
      .catch((err: unknown) => {
        if (ctrl.signal.aborted) return;
        setLoadErr(formatApiConflictError(err).message);
      })
      .finally(() => {
        if (!ctrl.signal.aborted) setLoading(false);
      });
    return () => ctrl.abort();
  }, [item.discovery_id, initialDetail]);

  const currentItem = detail?.item ?? item;
  const reportedTypes = currentItem.reported_account_types;
  const mismatch = isTypeMismatch(form.accountType, reportedTypes);
  const validationErrors = validateApproveForm(form, reportedTypes);
  const canSubmit = !safeMode && !submitting && !loading && validationErrors.length === 0;

  const handleSubmit = async (e: FormEvent): Promise<void> => {
    e.preventDefault();
    if (!canSubmit || form.accountType === null || form.confirmAccountType === null) return;
    setSubmitting(true);
    setSubmitErr(null);
    try {
      saveOperator(form.operator);
      const resp = await api.approveDiscoveredAccount(currentItem.discovery_id, {
        operator: form.operator.trim(),
        expected_version: currentItem.version,
        account_id: form.accountId.trim(),
        account_type: form.accountType,
        confirm_account_type: form.confirmAccountType,
        ack_type_mismatch: mismatch ? form.ackTypeMismatch : false,
        direct_repay_symbol: form.accountType === "CREDIT" ? form.directRepaySymbol.trim() : "",
        note: form.note.trim(),
      });
      setApprovedResp(resp);
      toast(`已审批映射 ${resp.mapping.account_id}（重启网关后生效）`, "ok");
      onApproved(resp);
    } catch (err: unknown) {
      setSubmitErr(formatApiConflictError(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="modal-mask" role="dialog" aria-modal="true" aria-label="账户映射审批">
      <div className="modal-card modal-wide">
        <div className="modal-head">
          <h3>映射审批 · 待映射声明账户</h3>
          <Button size="sm" variant="ghost" onClick={onClose}>
            关闭
          </Button>
        </div>

        {approvedResp ? (
          <div className="modal-body">
            <div className="banner banner-ok">
              <strong>审批已入库并记入审计日志</strong>
              <div>
                逻辑账户 <code className="mono">{approvedResp.mapping.account_id}</code>（
                <Tag tone={approvedResp.mapping.account_type === "CREDIT" ? "accent" : "default"}>
                  {approvedResp.mapping.account_type}
                </Tag>
                ）已写入 <code className="mono">gateway.db</code> 覆盖层，当前状态为
                <Tag tone="accent">待重启生效</Tag>。
              </div>
            </div>
            <div className="acct-steps">
              <div className="acct-steps-title">后续激活步骤</div>
              <ol>
                <li>
                  重启 <code className="mono">qmt-gateway</code> / <code className="mono">qmt-gateway-web</code>{" "}
                  激活本次审批映射；该账户已由 Agent 声明，重启后 Agent 将自动重连通过。
                </li>
                <li>
                  本审批<strong>不会</strong>自动修改策略的 <code className="mono">allowed_accounts</code>
                  ；如需对策略开放此账户，请前往 Web「策略控制与配置」（<code className="mono">/strategies</code>
                  ）编辑策略配置并应用/重启。
                </li>
                <li>
                  建议在 <code className="mono">gateway.yaml</code> 的{" "}
                  <code className="mono">risk.accounts.{approvedResp.mapping.account_id}</code>{" "}
                  中配置独立风控限额（未配置时仅受全局默认规则约束）。
                </li>
              </ol>
            </div>
            <div className="modal-foot">
              <Button variant="primary" onClick={onClose}>
                完成
              </Button>
            </div>
          </div>
        ) : (
          <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
            {safeMode && (
              <div className="banner banner-danger">
                当前处于 <strong>SAFE_MODE</strong>，数据库只读保护已启用，禁止提交映射审批。
              </div>
            )}

            <div className="acct-fact-box">
              <div className="acct-fact-row">
                <span className="muted">Agent / 券商</span>
                <span className="mono">
                  {currentItem.agent_id} ({currentItem.provider})
                </span>
              </div>
              <div className="acct-fact-row">
                <span className="muted">资金账号（核对用）</span>
                <span className="mono">
                  {loading ? (
                    <Spinner />
                  ) : detail ? (
                    detail.broker_account_id
                  ) : (
                    currentItem.broker_account_mask
                  )}
                </span>
              </div>
              <div className="acct-fact-row">
                <span className="muted">声明来源与可信度</span>
                <span>
                  <Tag tone="warn">UNVERIFIED · 未经验证</Tag>{" "}
                  <span className="muted">来源：Agent register.accounts 声明</span>
                </span>
              </div>
              <div className="acct-fact-row">
                <span className="muted">Agent 声明类型（仅供参考）</span>
                <span>
                  {reportedTypes.length > 0 ? (
                    reportedTypes.map((t) => (
                      <Tag key={t} tone="warn">
                        agent.json 声明: {t}（未经验证）
                      </Tag>
                    ))
                  ) : (
                    <Tag tone="default">未声明</Tag>
                  )}
                </span>
              </div>
            </div>

            {loadErr && <p className="err-text">{loadErr}</p>}

            {detail && detail.history.length > 0 && (
              <div className="banner banner-warn">
                <div>
                  <strong>检测到历史逻辑账户（D12 台账连续性）</strong>：同券商同资金号曾在{" "}
                  <code className="mono">accounts</code> 表绑定以下逻辑账户，同类型重新启用须复用原 ID：
                </div>
                <div className="acct-hist-list">
                  {detail.history.map((h) => (
                    <span key={h.account_id} className="acct-hist-chip">
                      <code className="mono">{h.account_id}</code> ({h.account_type} / {h.agent_id} /{" "}
                      {h.enabled ? "启用" : "停用"})
                      <Button
                        size="sm"
                        disabled={safeMode}
                        onClick={() => setForm((f) => ({ ...f, accountId: h.account_id }))}
                      >
                        填入此 ID
                      </Button>
                    </span>
                  ))}
                </div>
              </div>
            )}

            <div className="form-field">
              <label>
                1. 人工选择账户类型 <span className="req">*</span>
                <span className="muted">（严禁默认信任上报值，无默认选项）</span>
              </label>
              <Segmented
                ariaLabel="账户类型"
                options={TYPE_OPTIONS}
                value={form.accountType}
                disabled={safeMode || submitting}
                onChange={(v) =>
                  setForm((f) => ({
                    ...f,
                    accountType: v,
                    ackTypeMismatch: false,
                    directRepaySymbol: v === "CREDIT" ? f.directRepaySymbol : "",
                  }))
                }
              />
              {form.accountType === null && (
                <span className="field-hint warn-text">
                  STOCK 与 CREDIT 台账、两融负债和报单规则完全不同，请核对券商柜台后手动点选。
                </span>
              )}
            </div>

            <div className="form-field">
              <label>
                2. 再次确认账户类型 <span className="req">*</span>
              </label>
              <Segmented
                ariaLabel="确认账户类型"
                options={TYPE_OPTIONS}
                value={form.confirmAccountType}
                disabled={safeMode || submitting}
                onChange={(v) => setForm((f) => ({ ...f, confirmAccountType: v }))}
              />
              {form.accountType !== null &&
                form.confirmAccountType !== null &&
                form.accountType !== form.confirmAccountType && (
                  <span className="err-text">两次选择的账户类型不一致</span>
                )}
            </div>

            {mismatch && (
              <div className="banner banner-danger">
                <label className="checkbox-line">
                  <input
                    type="checkbox"
                    checked={form.ackTypeMismatch}
                    disabled={safeMode || submitting}
                    onChange={(e) => setForm((f) => ({ ...f, ackTypeMismatch: e.target.checked }))}
                  />
                  <span>
                    所选类型 <strong>{form.accountType}</strong> 与 Agent 声明值{" "}
                    <strong>{reportedTypes.join(", ")}</strong> 不一致；我已核对券商柜台真实类型并确认覆盖。
                  </span>
                </label>
              </div>
            )}

            <div className="form-field">
              <label htmlFor="approve-account-id">
                3. 逻辑账户 ID（<code className="mono">^[a-z0-9_]&#123;1,32&#125;$</code>）{" "}
                <span className="req">*</span>
              </label>
              <div className="field-inline">
                <input
                  id="approve-account-id"
                  type="text"
                  placeholder="例如 htsc_credit_03"
                  value={form.accountId}
                  disabled={safeMode || submitting}
                  onChange={(e) => setForm((f) => ({ ...f, accountId: e.target.value }))}
                />
                {form.accountType !== null && detail && (
                  <Button
                    size="sm"
                    disabled={safeMode || submitting}
                    onClick={() =>
                      setForm((f) => ({
                        ...f,
                        accountId: suggestAccountId(
                          currentItem.provider,
                          form.accountType!,
                          detail.broker_account_id,
                        ),
                      }))
                    }
                  >
                    建议命名
                  </Button>
                )}
              </div>
            </div>

            {form.accountType === "CREDIT" && (
              <div className="form-field">
                <label htmlFor="approve-repay-sym">直接还款标的 direct_repay_symbol（可选）</label>
                <input
                  id="approve-repay-sym"
                  type="text"
                  placeholder="默认留空，例如 511880.SH"
                  value={form.directRepaySymbol}
                  disabled={safeMode || submitting}
                  onChange={(e) => setForm((f) => ({ ...f, directRepaySymbol: e.target.value }))}
                />
              </div>
            )}

            <div className="form-row-2">
              <div className="form-field">
                <label htmlFor="approve-operator">
                  操作人（写入审计日志）<span className="req">*</span>
                </label>
                <input
                  id="approve-operator"
                  type="text"
                  placeholder="例如 ops_alice"
                  value={form.operator}
                  disabled={safeMode || submitting}
                  onChange={(e) => setForm((f) => ({ ...f, operator: e.target.value }))}
                />
              </div>
              <div className="form-field">
                <label htmlFor="approve-note">审批备注（可选，≤200 字）</label>
                <input
                  id="approve-note"
                  type="text"
                  placeholder="核对来源 / 工单号"
                  value={form.note}
                  disabled={safeMode || submitting}
                  onChange={(e) => setForm((f) => ({ ...f, note: e.target.value }))}
                />
              </div>
            </div>

            {submitErr && (
              <div className="banner banner-danger">
                <div>{submitErr.message}</div>
                {submitErr.historicalAccountId && (
                  <div style={{ marginTop: 6 }}>
                    <Button
                      size="sm"
                      disabled={safeMode}
                      onClick={() =>
                        setForm((f) => ({ ...f, accountId: submitErr.historicalAccountId ?? f.accountId }))
                      }
                    >
                      复用历史逻辑 ID：{submitErr.historicalAccountId}
                    </Button>
                  </div>
                )}
              </div>
            )}

            <div className="modal-note muted">
              审批只写入 <code className="mono">gateway.db</code> 覆盖层并落审计，
              <strong>重启网关后生效</strong>，且<strong>不修改</strong>任何策略的{" "}
              <code className="mono">allowed_accounts</code>。
            </div>

            <div className="modal-foot">
              <Button variant="ghost" onClick={onClose} disabled={submitting}>
                取消
              </Button>
              <Button variant="primary" type="submit" disabled={!canSubmit}>
                {submitting ? "提交中..." : "确认批准映射"}
              </Button>
            </div>
          </form>
        )}
      </div>
    </div>
  );
}
