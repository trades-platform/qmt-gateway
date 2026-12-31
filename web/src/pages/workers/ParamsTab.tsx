/* 服务参数：保存产生新版本，用户启动或重启后生效。 */

import { useEffect, useState, type FormEvent, type ReactNode } from "react";

import { workersApi } from "../../api/workers";
import { Button } from "../../ui/Button";
import { toast } from "../../ui/Toast";

import { EntriesNotice, EnvPicker, serverParamErrors } from "./EntryFields";
import { ParamsEditor } from "./ParamsEditor";
import { errorReason, workerErrorText } from "./texts";
import { useWorkers } from "./workersContext";
import type { WorkerTabProps } from "./WorkerDetailPage";

export function ParamsTab({ w }: WorkerTabProps): ReactNode {
  const { entries, loadEntries, refresh } = useWorkers();
  const [base, setBase] = useState(w.current_rev);
  const [params, setParams] = useState(w.params);
  const [env, setEnv] = useState<string[]>(w.env_passthrough);
  const [formKey, setFormKey] = useState(0);
  const [attempted, setAttempted] = useState(false);
  const [bad, setBad] = useState(false);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<unknown>(null);
  const owner = entries.data?.entries[w.entry];
  const changed = JSON.stringify([params, env]) !== JSON.stringify([w.params, w.env_passthrough]);

  useEffect(() => loadEntries(), [loadEntries]);

  function reset(next: typeof w): void {
    setBase(next.current_rev);
    setParams(next.params);
    setEnv(next.env_passthrough);
    setFormKey((n) => n + 1);
    setFailure(null);
    setAttempted(false);
  }

  async function onSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    setAttempted(true);
    if (bad) return;
    setBusy(true);
    setFailure(null);
    try {
      const saved = await workersApi.saveParams(w.worker_id, { base_rev: base, params, env_passthrough: env });
      toast(saved.unapplied_changes ? "已保存，重启服务后生效" : "已保存，启动后生效", "ok");
      reset(saved);
    } catch (err) {
      setFailure(err);
    } finally {
      setBusy(false);
      refresh();
    }
  }

  return (
    <form className="sd-stack" onSubmit={(e) => void onSubmit(e)}>
      <div className="b10-hint">
        入口 <code className="mono">{w.entry}</code>，最新版本 {w.current_rev}
        {w.effective_rev !== null && `，当前生效版本 ${w.effective_rev}`}。自动重启沿用生效版本，只有你启动或重启时才会换用最新版本。
      </div>
      <EntriesNotice />
      {entries.data && !owner && (
        <div className="banner banner-warn">服务代码中找不到这个入口，只能以 JSON 查看参数，暂时无法保存或启动。</div>
      )}
      <EnvPicker allowed={entries.data?.env_allowlist ?? []} value={env} onChange={setEnv} />
      {(entries.data || entries.error) && (
        <ParamsEditor
          key={`${formKey}|${owner !== undefined}`}
          owner={owner}
          entry={w.entry}
          subject="服务"
          value={params}
          envNames={entries.data?.env_allowlist ?? []}
          isEditMode
          submitAttempted={attempted}
          serverErrors={serverParamErrors(failure, "params")}
          onChange={setParams}
          onInvalid={setBad}
        />
      )}
      {failure !== null && (
        <div className="banner banner-danger" role="alert">
          {workerErrorText(failure)}
          {errorReason(failure) === "stale_rev" && (
            <>
              {" "}你填写的内容仍保留在这里。{" "}
              <Button size="sm" onClick={() => reset(w)}>
                重新加载（放弃我的修改）
              </Button>
            </>
          )}
        </div>
      )}
      {attempted && bad && <div className="b10-hint warn">参数有误，请检查标出的字段</div>}
      {!w.archived && (
        <div>
          <Button type="submit" variant="primary" disabled={busy || !changed}>
            {busy ? "保存中..." : "保存为新版本"}
          </Button>
        </div>
      )}
    </form>
  );
}
