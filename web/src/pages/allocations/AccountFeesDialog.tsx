/* 账户分档费率配置弹窗（股票 / 基金 / 可转债三档，支持未启用共享预配与 409 stale_rev 对照重提）。 */

import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";

import {
  allocationsApi,
  type AccountFeesResp,
  type FeeSource,
} from "../../api/allocations";
import { ApiHttpError } from "../../api/client";
import { newRequestId } from "../../api/strategies";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { formatStrategyError } from "../strategies/helpers";
import {
  formatFeeTierSummary,
  parseAccountFeeTiersForm,
  tiersViewToForm,
  type AccountFeeTiersForm,
  type FeeTierFormRow,
  type FeeTierKey,
} from "./helpers";

export interface AccountFeesDialogProps {
  accountId: string;
  fees: AccountFeesResp | null;
  feesError?: string | null;
  allocEnabled: boolean;
  onClose: () => void;
  onDone: () => void;
}

const TIER_ROWS: ReadonlyArray<{ key: FeeTierKey; label: string }> = [
  { key: "stock", label: "股票" },
  { key: "fund", label: "基金（ETF / LOF / REIT）" },
  { key: "bond", label: "可转债 / 可交换债" },
];

const FALLBACK_FORM: AccountFeeTiersForm = {
  stock: { commWan: "2.5", minCommYuan: "5", stampWan: "5", xferWan: "0.1" },
  fund: { commWan: "2.5", minCommYuan: "5", stampWan: "0", xferWan: "0" },
  bond: { commWan: "2.5", minCommYuan: "5", stampWan: "0", xferWan: "0" },
};

function feeSourceLabel(source: FeeSource): string {
  if (source === "OPERATOR") return "已核对";
  if (source === "LEGACY") return "旧版统一";
  return "默认";
}

function isStaleRevError(err: unknown): boolean {
  if (!(err instanceof ApiHttpError) || err.status !== 409) return false;
  if (err.data && typeof err.data === "object" && "reason" in err.data) {
    return (err.data as { reason?: unknown }).reason === "stale_rev";
  }
  return false;
}

export function AccountFeesDialog({
  accountId,
  fees,
  feesError = null,
  allocEnabled,
  onClose,
  onDone,
}: AccountFeesDialogProps): ReactNode {
  const [loadedFees, setLoadedFees] = useState<AccountFeesResp | null>(fees);
  const [loadingFees, setLoadingFees] = useState<boolean>(fees === null);
  const [loadError, setLoadError] = useState<string | null>(fees === null ? feesError : null);
  const [expectedRev, setExpectedRev] = useState<number>(fees?.rev ?? 0);
  const [form, setForm] = useState<AccountFeeTiersForm>(() =>
    fees ? tiersViewToForm(fees.tiers) : FALLBACK_FORM,
  );
  const [conflictLatest, setConflictLatest] = useState<AccountFeesResp | null>(null);
  const [confirmAcc, setConfirmAcc] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [note, setNote] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const fetchLatest = useCallback(
    async (overwriteForm: boolean) => {
      setLoadingFees(true);
      setLoadError(null);
      try {
        const latest = await allocationsApi.getFees(accountId);
        setLoadedFees(latest);
        setExpectedRev(latest.rev);
        if (overwriteForm) {
          setForm(tiersViewToForm(latest.tiers));
        } else {
          setConflictLatest(latest);
        }
      } catch (err) {
        setLoadError(formatStrategyError(err));
      } finally {
        setLoadingFees(false);
      }
    },
    [accountId],
  );

  useEffect(() => {
    if (fees === null) {
      void fetchLatest(true);
    }
  }, [fees, fetchLatest]);

  function updateCell(tier: FeeTierKey, field: keyof FeeTierFormRow, value: string): void {
    setForm((prev) => ({
      ...prev,
      [tier]: { ...prev[tier], [field]: value },
    }));
  }

  const parsed = parseAccountFeeTiersForm(form);
  const tierErrorMessages = Object.values(parsed.errors).filter((v): v is string => Boolean(v));
  const ready = loadedFees !== null && !loadingFees;
  const canSubmit =
    ready &&
    !submitting &&
    parsed.tiers !== null &&
    confirmAcc === accountId &&
    operator.trim().length > 0;

  const history = conflictLatest?.history ?? loadedFees?.history ?? [];

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (!canSubmit || !parsed.tiers) return;
    setSubmitting(true);
    setError(null);
    const reqId = newRequestId("acct-fees");
    try {
      await allocationsApi.updateFees(accountId, {
        confirm_account_id: confirmAcc,
        request_id: reqId,
        expected_rev: expectedRev,
        tiers: parsed.tiers,
        actor: operator.trim(),
        note: note.trim() || null,
      });
      toast("账户费率已保存", "ok");
      onDone();
      onClose();
    } catch (err) {
      if (isStaleRevError(err)) {
        setError("费率已被他人修改，以下已刷新当前版本供对照；您的输入已保留，确认无误后请再次点击保存。");
        await fetchLatest(false);
      } else {
        setError(formatStrategyError(err));
      }
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal b10-modal-wide">
        <div className="modal-head">
          <span className="title">
            账户费率配置 · {accountId}
            {loadedFees?.configured ? ` (v${loadedFees.rev})` : ""}
          </span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          <div className="b10-hint">
            仅影响保存后的新订单，已有订单按原费率计算。费率用于策略分账记账，不改变券商实际扣费。
          </div>
          {!allocEnabled && (
            <div className="banner banner-warn">
              当前账户未启用共享分账，费率先保存，启用后生效。
            </div>
          )}
          {loadError && (
            <div className="banner banner-danger">
              费率读取失败：{loadError}{" "}
              <Button type="button" size="sm" onClick={() => void fetchLatest(loadedFees === null)}>
                重试读取
              </Button>
            </div>
          )}
          {error && <div className="banner banner-danger">{error}</div>}

          {conflictLatest && (
            <div className="banner banner-warn">
              <strong>当前已保存版本 v{conflictLatest.rev}（{feeSourceLabel(conflictLatest.source)}）：</strong>
              <ul className="b10-list mono">
                {TIER_ROWS.map((r) => (
                  <li key={r.key}>
                    {r.label}：{formatFeeTierSummary(conflictLatest.tiers[r.key])}
                  </li>
                ))}
              </ul>
            </div>
          )}

          {loadingFees && loadedFees === null ? (
            <div className="b10-hint">
              <Spinner /> 正在加载账户费率…
            </div>
          ) : (
            <table className="b10-table">
              <thead>
                <tr>
                  <th>标的类别</th>
                  <th>佣金（万分之）</th>
                  <th>最低佣金（元）</th>
                  <th>印花税（万分之，仅卖出）</th>
                  <th>过户费（万分之）</th>
                </tr>
              </thead>
              <tbody>
                {TIER_ROWS.map(({ key, label }) => {
                  const row = form[key];
                  return (
                    <tr key={key}>
                      <td>
                        <strong>{label}</strong>
                      </td>
                      <td>
                        <input
                          type="text"
                          inputMode="decimal"
                          className="mono"
                          aria-label={`${label} 佣金（万分之）`}
                          value={row.commWan}
                          onChange={(e) => updateCell(key, "commWan", e.target.value)}
                        />
                      </td>
                      <td>
                        <input
                          type="text"
                          inputMode="decimal"
                          className="mono"
                          aria-label={`${label} 最低佣金（元）`}
                          value={row.minCommYuan}
                          onChange={(e) => updateCell(key, "minCommYuan", e.target.value)}
                        />
                      </td>
                      <td>
                        <input
                          type="text"
                          inputMode="decimal"
                          className="mono"
                          aria-label={`${label} 印花税（万分之，仅卖出）`}
                          value={row.stampWan}
                          onChange={(e) => updateCell(key, "stampWan", e.target.value)}
                        />
                      </td>
                      <td>
                        <input
                          type="text"
                          inputMode="decimal"
                          className="mono"
                          aria-label={`${label} 过户费（万分之）`}
                          value={row.xferWan}
                          onChange={(e) => updateCell(key, "xferWan", e.target.value)}
                        />
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          )}

          {tierErrorMessages.length > 0 && (
            <span className="b10-hint warn">{tierErrorMessages[0]}</span>
          )}

          <div className="b10-grid-2">
            <label className="b10-field">
              <span>操作人</span>
              <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} required />
            </label>
            <label className="b10-field">
              <span>原因 / 备注（可选）</span>
              <input type="text" value={note} onChange={(e) => setNote(e.target.value)} />
            </label>
          </div>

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

          {history.length > 0 && (
            <details>
              <summary className="b10-hint">查看历史版本（最近 {history.length} 条）</summary>
              <div className="b10-table-scroll">
                <table className="b10-table">
                  <thead>
                    <tr>
                      <th>版本</th>
                      <th>来源</th>
                      <th>费率摘要</th>
                      <th>操作人 / 备注</th>
                    </tr>
                  </thead>
                  <tbody>
                    {history.map((h) => (
                      <tr key={h.rev}>
                        <td className="mono">v{h.rev}</td>
                        <td>
                          <Tag tone={h.source === "OPERATOR" ? "ok" : "warn"}>
                            {feeSourceLabel(h.source)}
                          </Tag>
                        </td>
                        <td className="mono">
                          <div>股票：{formatFeeTierSummary(h.tiers.stock)}</div>
                          <div>基金：{formatFeeTierSummary(h.tiers.fund)}</div>
                          <div>债券：{formatFeeTierSummary(h.tiers.bond)}</div>
                        </td>
                        <td>
                          {h.actor}
                          {h.note ? ` · ${h.note}` : ""}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </details>
          )}

          <div className="modal-foot">
            <Button type="button" onClick={onClose}>
              取消
            </Button>
            <Button type="submit" variant="primary" disabled={!canSubmit}>
              {submitting ? "保存中…" : "保存账户费率"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}
