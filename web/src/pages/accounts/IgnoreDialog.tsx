import { useState, type FormEvent, type ReactNode } from "react";

import { api } from "../../api/client";
import type { DiscoveredAccountView } from "../../api/types";
import {
  formatApiConflictError,
  loadSavedOperator,
  MAX_NOTE_LEN,
  OPERATOR_RE,
  saveOperator,
  type FormattedConflictError,
} from "../../lib/accountDiscovery";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

export interface IgnoreDialogProps {
  mode: "ignore" | "unignore";
  item: DiscoveredAccountView;
  safeMode: boolean;
  onClose: () => void;
  onDone: (updated: DiscoveredAccountView) => void;
}

export function IgnoreDialog({ mode, item, safeMode, onClose, onDone }: IgnoreDialogProps): ReactNode {
  const [operator, setOperator] = useState<string>(() => loadSavedOperator());
  const [note, setNote] = useState<string>("");
  const [submitting, setSubmitting] = useState(false);
  const [err, setErr] = useState<FormattedConflictError | null>(null);

  const isIgnore = mode === "ignore";
  const opValid = OPERATOR_RE.test(operator.trim());
  const noteValid = note.trim().length <= MAX_NOTE_LEN;
  const canSubmit = !safeMode && !submitting && opValid && noteValid;

  const handleSubmit = async (e: FormEvent): Promise<void> => {
    e.preventDefault();
    if (!canSubmit) return;
    setSubmitting(true);
    setErr(null);
    try {
      saveOperator(operator);
      const req = {
        operator: operator.trim(),
        expected_version: item.version,
        note: note.trim(),
      };
      const updated = isIgnore
        ? await api.ignoreDiscoveredAccount(item.discovery_id, req)
        : await api.unignoreDiscoveredAccount(item.discovery_id, req);
      toast(isIgnore ? "已忽略该声明账户（已落审计）" : "已恢复为待审批状态（已落审计）", "ok");
      onDone(updated);
    } catch (e2: unknown) {
      setErr(formatApiConflictError(e2));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="modal-mask" role="dialog" aria-modal="true" aria-label={isIgnore ? "忽略声明账户" : "恢复待审批"}>
      <div className="modal-card">
        <div className="modal-head">
          <h3>{isIgnore ? "忽略待映射账户" : "恢复为待审批"}</h3>
          <Button size="sm" variant="ghost" onClick={onClose}>
            关闭
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          {safeMode && (
            <div className="banner banner-danger">
              当前处于 <strong>SAFE_MODE</strong>，禁止执行写入操作。
            </div>
          )}

          <div className="acct-fact-box">
            <div className="acct-fact-row">
              <span className="muted">Agent / 资金号</span>
              <span className="mono">
                {item.agent_id} · {item.broker_account_mask}
              </span>
            </div>
            <div className="acct-fact-row">
              <span className="muted">声明类型</span>
              <span>
                <Tag tone="warn">UNVERIFIED</Tag>{" "}
                {item.reported_account_types.length > 0 ? item.reported_account_types.join(", ") : "未声明"}
              </span>
            </div>
          </div>

          <p className="muted" style={{ margin: "4px 0" }}>
            {isIgnore
              ? "忽略后该账户不会因后续注册重复回到「待审批」，仍可在「已忽略」中查看或手工恢复；本次操作写入审计日志。"
              : "恢复后该账户重新进入「待审批」列表，可再次执行映射审批；本次操作写入审计日志。"}
          </p>

          <div className="form-field">
            <label htmlFor="ign-operator">
              操作人（写入审计日志）<span className="req">*</span>
            </label>
            <input
              id="ign-operator"
              type="text"
              placeholder="例如 ops_alice"
              value={operator}
              disabled={safeMode || submitting}
              onChange={(e) => setOperator(e.target.value)}
            />
          </div>

          <div className="form-field">
            <label htmlFor="ign-note">原因 / 备注（可选，≤200 字）</label>
            <input
              id="ign-note"
              type="text"
              placeholder={isIgnore ? "例如：测试账户暂不接入" : "例如：准备接入交易"}
              value={note}
              disabled={safeMode || submitting}
              onChange={(e) => setNote(e.target.value)}
            />
          </div>

          {err && <div className="banner banner-danger">{err.message}</div>}

          <div className="modal-foot">
            <Button variant="ghost" onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button variant={isIgnore ? "danger" : "primary"} type="submit" disabled={!canSubmit}>
              {submitting ? "提交中..." : isIgnore ? "确认忽略" : "确认恢复"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
