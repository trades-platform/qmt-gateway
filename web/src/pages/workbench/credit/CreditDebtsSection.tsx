import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import { api, ApiHttpError } from "../../../api/client";
import type { DebtsResp } from "../../../api/types";
import { debtsViewState, formatAgeLabel, staleBannerText, type DebtsFetchError } from "../../../lib/debtsUi";
import { fmtEpochUs } from "../../../lib/format";
import { buildDebts, type TableVM } from "../../../lib/inspectorSchema";
import { useShell } from "../../../shell/context";
import { Button } from "../../../ui/Button";
import { Dot } from "../../../ui/Dot";
import { Spinner } from "../../../ui/Spinner";
import { TableView } from "../inspector/ResultPane";

const POLL_INTERVAL_MS = 30_000;

function isAbortError(err: unknown): boolean {
  return err instanceof DOMException && err.name === "AbortError";
}

function toFetchError(accountId: string, err: unknown): DebtsFetchError {
  if (err instanceof ApiHttpError) {
    return { accountId, status: err.status, code: err.code, msg: err.message };
  }
  return { accountId, status: 0, code: "E_NETWORK", msg: err instanceof Error ? err.message : String(err) };
}

/** 模式 3：信用负债合约与年利率。常驻挂载，仅在可见且选中 CREDIT 账户时按需拉取与 30s 温和轮询。 */
export function CreditDebtsSection({ visible }: { visible: boolean }): ReactNode {
  const { account, hasToken } = useShell();
  const [data, setData] = useState<DebtsResp | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<DebtsFetchError | null>(null);

  const reqSeqRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const activeAccountIdRef = useRef<string | null>(account?.account_id ?? null);
  activeAccountIdRef.current = account?.account_id ?? null;

  const isCredit = account?.account_type === "CREDIT";
  const accountId = account?.account_id ?? null;

  const fetchDebts = useCallback((targetAccountId: string, refresh: boolean): void => {
    abortRef.current?.abort();
    const ac = new AbortController();
    abortRef.current = ac;
    const seq = ++reqSeqRef.current;

    setLoading(true);
    if (refresh) setError(null);

    void api
      .debts(targetAccountId, { refresh, signal: ac.signal })
      .then((resp) => {
        if (ac.signal.aborted || seq !== reqSeqRef.current || activeAccountIdRef.current !== targetAccountId) {
          return;
        }
        setData(resp);
        setError(null);
      })
      .catch((err: unknown) => {
        if (isAbortError(err) || ac.signal.aborted || seq !== reqSeqRef.current) return;
        if (activeAccountIdRef.current !== targetAccountId) return;
        setError(toFetchError(targetAccountId, err));
      })
      .finally(() => {
        if (seq === reqSeqRef.current) {
          setLoading(false);
        }
      });
  }, []);

  // 切账户时立即中止在途请求并清空旧账户状态，防止串台
  useEffect(() => {
    abortRef.current?.abort();
    abortRef.current = null;
    reqSeqRef.current += 1;
    setData(null);
    setError(null);
    setLoading(false);
  }, [accountId]);

  // 仅在可见、已鉴权且选中 CREDIT 账户时立即拉取一次并开启 30s 温和轮询（refresh=0）
  useEffect(() => {
    if (!visible || !hasToken || !isCredit || !accountId) {
      abortRef.current?.abort();
      abortRef.current = null;
      return;
    }
    fetchDebts(accountId, false);
    const timer = window.setInterval(() => {
      fetchDebts(accountId, false);
    }, POLL_INTERVAL_MS);
    return () => {
      window.clearInterval(timer);
      abortRef.current?.abort();
      abortRef.current = null;
    };
  }, [visible, hasToken, isCredit, accountId, fetchDebts]);

  const view = useMemo(
    () => debtsViewState({ account, loading, data, error }),
    [account, loading, data, error],
  );

  const tableVm = useMemo<TableVM | null>(() => {
    if (view.kind !== "ready" && view.kind !== "stale") return null;
    const parts = buildDebts({ debts: view.data.debts });
    const body = parts.tabs[0]?.body;
    return body && body.kind === "table" ? body : null;
  }, [view]);

  const activeResp =
    view.kind === "ready" || view.kind === "empty" || view.kind === "stale" ? view.data : null;

  const handleManualRefresh = useCallback(() => {
    if (!accountId || !isCredit) return;
    fetchDebts(accountId, true);
  }, [accountId, isCredit, fetchDebts]);

  return (
    <div className="wb-credit" style={{ display: visible ? "flex" : "none" }}>
      <div className="panel credit-panel">
        <div className="panel-head">
          <span className="title">信用负债合约</span>
          {account && (
            <>
              <span className="mono">{account.account_id}</span>
              <span className="mono muted" title="掩码券商资金账号">
                {activeResp?.broker_account_mask ?? account.broker_account_mask}
              </span>
            </>
          )}
          {activeResp && (
            <>
              <span className="status-inline" title={`status=${activeResp.status}`}>
                <Dot tone={activeResp.status === "OK" ? "ok" : "warn"} />
                <span>{activeResp.status === "OK" ? "正常" : "缓存降级"}</span>
              </span>
              <span className="muted num" title="缓存观测时间（北京时间）">
                数据时间 {fmtEpochUs(activeResp.obs_us, "datetime")}
                {activeResp.age_ms !== null ? `（${formatAgeLabel(activeResp.age_ms)}）` : ""}
              </span>
            </>
          )}
          <span className="spacer" />
          {loading && <Spinner />}
          <Button
            size="sm"
            variant="ghost"
            disabled={!isCredit || !accountId || loading}
            onClick={handleManualRefresh}
            title="向 Agent 强制刷新最新两融负债（refresh=1）"
          >
            刷新
          </Button>
        </div>

        <div className="panel-body flush result-body">
          {view.kind === "no-account" && <div className="table-empty">{view.message}</div>}

          {view.kind === "not-credit" && (
            <div className="table-empty">
              {view.message}（{view.accountId} · {view.brokerMask}）
            </div>
          )}

          {view.kind === "loading" && (
            <div className="credit-state">
              <Spinner />
              <span>正在查询两融负债合约…</span>
            </div>
          )}

          {view.kind === "error" && (
            <div className="credit-error-wrap">
              <div className="notice notice-danger" role="alert">
                <Dot tone="danger" />
                <span className="notice-title">查询失败</span>
                <span className="mono notice-code" title={`HTTP ${view.status}`}>
                  {view.code}
                </span>
                <span className="notice-msg" title={view.msg}>
                  {view.msg}
                </span>
                <span className="spacer" />
                <Button size="sm" onClick={handleManualRefresh}>
                  重试
                </Button>
              </div>
            </div>
          )}

          {view.kind === "empty" && (
            <div className="table-empty">
              {view.message}（数据时间 {fmtEpochUs(view.data.obs_us, "datetime")}）
            </div>
          )}

          {view.kind === "stale" && (
            <>
              <div className="notice notice-warn" role="status">
                <Dot tone="warn" />
                <span className="notice-title">缓存降级</span>
                <span className="notice-msg" title={view.reason?.msg ?? ""}>
                  {staleBannerText(view.data, view.reason)}
                </span>
                <span className="spacer" />
                <Button size="sm" variant="ghost" disabled={view.refreshing} onClick={handleManualRefresh}>
                  重试刷新
                </Button>
              </div>
              {view.empty ? (
                <div className="table-empty">
                  无未了结两融合约（缓存时间 {fmtEpochUs(view.data.obs_us, "datetime")}）
                </div>
              ) : (
                tableVm && <TableView key={view.data.account_id} vm={tableVm} />
              )}
            </>
          )}

          {view.kind === "ready" && tableVm && <TableView key={view.data.account_id} vm={tableVm} />}
        </div>
      </div>
    </div>
  );
}
