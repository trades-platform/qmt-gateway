/* 归档策略 / 退役共享成员：先显示将退回的余额与阻塞原因，确认一次后由网关在同一事务内完成。 */

import { useCallback, useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";

import { allocationsApi } from "../../api/allocations";
import { ApiHttpError } from "../../api/client";
import {
  newRequestId,
  strategiesApi,
  type ExitAccountView,
  type ExitBlockerView,
  type ExitPlanResp,
  type ReclaimedView,
} from "../../api/strategies";
import { fmtE4Exact, fmtInt } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Modal } from "../../ui/Modal";
import { Spinner } from "../../ui/Spinner";
import { SymbolLabel, SymbolText } from "../../ui/SymbolLabel";
import { toast } from "../../ui/Toast";

import { exitBlockerText, formatStrategyError } from "../strategies/helpers";

export interface ExitPlanState {
  plan: ExitPlanResp | null;
  /** 随计划生成；结果未知的失败必须沿用它重试，网关据此不会重复入账。 */
  requestId: string;
  loading: boolean;
  error: string | null;
  reload: () => void;
  renewRequestId: () => void;
  setBlockers: (blockers: ExitBlockerView[]) => void;
}

/** 读取归档计划；给出 `accountId` 时读取该账户的退役计划。 */
export function useExitPlan(sid: string, accountId?: string): ExitPlanState {
  const makeId = useCallback(() => newRequestId(accountId ? "alloc-retire" : "strat-archive"), [accountId]);
  const [plan, setPlan] = useState<ExitPlanResp | null>(null);
  const [requestId, setRequestId] = useState(makeId);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const abortRef = useRef<AbortController | null>(null);

  const reload = useCallback(() => {
    abortRef.current?.abort();
    const ac = new AbortController();
    abortRef.current = ac;
    setPlan(null);
    setLoading(true);
    setError(null);
    strategiesApi
      .exitPlan(sid, accountId, ac.signal)
      .then((resp) => {
        if (ac.signal.aborted) return;
        setPlan(resp);
        setRequestId(makeId());
        setLoading(false);
      })
      .catch((err: unknown) => {
        if (ac.signal.aborted) return;
        setError(formatStrategyError(err));
        setLoading(false);
      });
  }, [sid, accountId, makeId]);

  useEffect(() => {
    reload();
    return () => abortRef.current?.abort();
  }, [reload]);

  return {
    plan,
    requestId,
    loading,
    error,
    reload,
    renewRequestId: () => setRequestId(makeId()),
    setBlockers: (blockers) => setPlan((p) => p && { ...p, ok: blockers.length === 0, blockers }),
  };
}

function hasReclaimable(plan: ExitPlanResp | null): boolean {
  return (plan?.accounts ?? []).some((a) => a.cash_e4 > 0 || a.positions.some((p) => p.total_qty > 0));
}

/** 「已归档，已退回 100,000.0037 元、1 只持仓」；为零的部分省略。 */
export function reclaimedSummary(done: string, reclaimed: readonly ReclaimedView[]): string {
  const cash = reclaimed.reduce((sum, r) => sum + r.cash_e4, 0);
  const held = reclaimed.reduce((n, r) => n + r.positions.filter((p) => p.total_qty > 0).length, 0);
  const parts = [cash > 0 ? `${fmtE4Exact(cash)} 元` : "", held > 0 ? `${held} 只持仓` : ""].filter(Boolean);
  return parts.length > 0 ? `${done}，已退回 ${parts.join("、")}` : done;
}

function AccountBalance({ account }: { account: ExitAccountView }): ReactNode {
  return (
    <li>
      <strong className="mono">{account.account_id}</strong>
      {account.cash_e4 !== 0 && (
        <div>
          资金 <span className="mono">{fmtE4Exact(account.cash_e4)}</span> 元
        </div>
      )}
      {account.positions.map((p) => {
        const locked = p.total_qty - p.sellable_qty;
        return (
          <div key={p.symbol}>
            <SymbolLabel symbol={p.symbol} />{" "}
            {p.total_qty === 0
              ? `残余成本 ${fmtE4Exact(p.cost_e4)} 元（0 股，将清零）`
              : `${fmtInt(p.total_qty)} 股${locked > 0 ? `（其中 ${fmtInt(locked)} 股暂不可卖）` : ""}`}
          </div>
        );
      })}
    </li>
  );
}

/** 计划内容：退回明细、退役后遗留余额与阻塞原因。 */
export function ExitPlanView({ state }: { state: ExitPlanState }): ReactNode {
  const { plan, loading, error, reload } = state;
  if (loading) {
    return (
      <div className="muted">
        <Spinner /> 正在核对余额…
      </div>
    );
  }
  if (!plan) {
    return (
      <div className="banner banner-danger">
        <SymbolText>{error ?? "读取失败"}</SymbolText>{" "}
        <Button size="sm" onClick={reload}>
          重试
        </Button>
      </div>
    );
  }
  const empty = plan.accounts.every((a) => a.cash_e4 === 0 && a.positions.length === 0);
  return (
    <>
      {plan.blockers.length > 0 && (
        <div className="banner banner-danger">
          <strong>暂时不能执行，请先处理：</strong>
          <ul className="b10-list">
            {plan.blockers.map((b, i) => (
              <li key={`${b.code}-${i}`}>
                <SymbolText>{exitBlockerText(b)}</SymbolText>
              </li>
            ))}
          </ul>
          <Button size="sm" onClick={reload}>
            重新检查
          </Button>
        </div>
      )}
      {plan.accounts.length > 0 && (
        <div>
          {empty ? "没有需要退回的资金或持仓，将退出共享账户：" : "将退回「未归属余量」，并退出共享账户："}
          <ul className="b10-list">
            {plan.accounts.map((a) => (
              <AccountBalance key={a.account_id} account={a} />
            ))}
          </ul>
          {!empty && (
            <div className="b10-hint">
              以上是分给该策略的份额，包括创建时分配的初始资金。只调整网关内部账本：不会卖出持仓，也不会从券商账户转出资金。
            </div>
          )}
        </div>
      )}
      {plan.residuals.map((r) => (
        <div key={r.account_id} className="banner banner-warn">
          账户 {r.account_id} 仍有退役后留下的余额，本次归档不会处理，请到分账页处置。
        </div>
      ))}
    </>
  );
}

function ExitDialog({
  title,
  state,
  confirmTarget,
  confirmLabel,
  verb,
  before,
  notes,
  submit,
  onClose,
  onDone,
}: {
  title: string;
  state: ExitPlanState;
  confirmTarget: string;
  confirmLabel: string;
  verb: string;
  before?: ReactNode;
  notes: ReactNode;
  /** 提交并返回成功提示。 */
  submit: (plan: ExitPlanResp, actor: string) => Promise<string>;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const [confirm, setConfirm] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const { plan } = state;
  const canSubmit =
    !submitting && plan !== null && plan.ok && confirm === confirmTarget && operator.trim().length > 0;

  function handleFailure(err: unknown): void {
    if (!(err instanceof ApiHttpError) || err.status < 400 || err.status >= 500) {
      // 网关可能已经提交，必须沿用原 request_id
      setError(`${formatStrategyError(err)}。可以直接重试，不会重复执行。`);
      return;
    }
    state.renewRequestId();
    const d = (err.data && typeof err.data === "object" ? err.data : {}) as Record<string, unknown>;
    if (d.reason === "stale_rev") {
      setConfirm("");
      setError("余额或状态刚刚有变化，请重新核对");
      state.reload();
    } else if (d.reason === "exit_blocked" && Array.isArray(d.blockers)) {
      state.setBlockers(d.blockers as ExitBlockerView[]);
    } else {
      setError(formatStrategyError(err));
    }
  }

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (!canSubmit || !plan) return;
    setSubmitting(true);
    setError(null);
    try {
      toast(await submit(plan, operator.trim()), "ok");
      onDone();
      onClose();
    } catch (err) {
      handleFailure(err);
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <Modal title={title} ariaLabel={title} size="md" busy={submitting} onClose={onClose}>
      <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
        {error && (
          <div className="banner banner-danger">
            <SymbolText>{error}</SymbolText>
          </div>
        )}
        {before}
        <ExitPlanView state={state} />
        <div className="banner banner-warn">{notes}</div>
        <label className="b10-field">
          <span>操作人</span>
          <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} required />
        </label>
        <label className="b10-field">
          <span>
            {confirmLabel} <code className="mono">{confirmTarget}</code>
          </span>
          <input
            type="text"
            aria-label={confirmLabel}
            placeholder={confirmTarget}
            value={confirm}
            onChange={(e) => setConfirm(e.target.value)}
          />
        </label>
        <div className="modal-foot">
          <Button onClick={onClose} disabled={submitting}>
            取消
          </Button>
          <Button type="submit" variant="danger" disabled={!canSubmit}>
            {submitting ? "提交中..." : hasReclaimable(plan) ? `退回并${verb}` : verb}
          </Button>
        </div>
      </form>
    </Modal>
  );
}

export function ArchiveStrategyDialog({
  sid,
  onClose,
  onDone,
}: {
  sid: string;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const state = useExitPlan(sid);
  return (
    <ExitDialog
      title={`归档策略 ${sid}`}
      state={state}
      confirmTarget={sid}
      confirmLabel="请输入策略 ID 确认"
      verb="归档"
      notes={
        <>
          归档会关闭自动恢复，并<strong>立即吊销</strong>策略口令。
        </>
      }
      submit={async (plan, actor) => {
        const res = await strategiesApi.archive(sid, {
          confirm_sid: sid,
          expected_rev: plan.action_rev,
          expected_run_id: plan.run_id,
          request_id: state.requestId,
          reclaim_owner_versions: Object.fromEntries(plan.accounts.map((a) => [a.account_id, a.owner_version])),
          actor,
        });
        return reclaimedSummary("已归档", res.reclaimed ?? []);
      }}
      onClose={onClose}
      onDone={onDone}
    />
  );
}

export function RetireOwnerDialog({
  accountId,
  sid,
  onClose,
  onDone,
}: {
  accountId: string;
  sid: string;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const state = useExitPlan(sid, accountId);
  return (
    <ExitDialog
      title="退役共享成员"
      state={state}
      confirmTarget={accountId}
      confirmLabel="请输入账户编号确认"
      verb="退役"
      before={
        <label className="b10-field">
          <span>策略编号</span>
          <input type="text" value={sid} readOnly />
        </label>
      }
      notes="策略不会被归档；如仍要在其他账户运行，请先保存不含本账户的配置。"
      submit={async (plan, actor) => {
        const account = plan.accounts[0];
        if (!account) throw new Error("退役计划缺少账户，请重新检查");
        const res = await allocationsApi.retireOwner(accountId, {
          confirm_account_id: accountId,
          expected_members_version: account.members_version,
          reclaim_owner_version: account.owner_version,
          sid,
          request_id: state.requestId,
          actor,
        });
        return reclaimedSummary("已退役", res.reclaimed ? [res.reclaimed] : []);
      }}
      onClose={onClose}
      onDone={onDone}
    />
  );
}
