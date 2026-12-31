/* 新建服务：选入口、起标识、填参数。新建后为停止状态，任务全部停用。 */

import { useState, type FormEvent, type ReactNode } from "react";

import { workersApi, type WorkerView } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Modal } from "../../ui/Modal";
import { toast } from "../../ui/Toast";
import { buildDefaultParamsFromSchema } from "../strategies/helpers";

import { EntriesNotice, EnvPicker, serverParamErrors } from "./EntryFields";
import { ParamsEditor } from "./ParamsEditor";
import { workerErrorText } from "./texts";
import { useWorkers } from "./workersContext";

const WORKER_ID_RE = /^[A-Za-z][A-Za-z0-9_.-]{0,60}$/;

export function CreateDialog({
  onClose,
  onCreated,
}: {
  onClose: () => void;
  onCreated: (w: WorkerView) => void;
}): ReactNode {
  const { entries } = useWorkers();
  const [entry, setEntry] = useState("");
  const [workerId, setWorkerId] = useState("");
  const [displayName, setDisplayName] = useState("");
  const [params, setParams] = useState<Record<string, unknown>>({});
  const [env, setEnv] = useState<string[]>([]);
  const [attempted, setAttempted] = useState(false);
  const [badParams, setBadParams] = useState(false);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<unknown>(null);
  const known = Object.entries(entries.data?.entries ?? {});
  const chosen = entries.data?.entries[entry];
  const badId = !WORKER_ID_RE.test(workerId);

  function choose(next: string): void {
    const spec = entries.data?.entries[next];
    setEntry(next);
    setParams(buildDefaultParamsFromSchema(spec && { entry: next, ...spec }));
    setFailure(null);
  }

  async function onSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    setAttempted(true);
    if (!chosen || badId || badParams) return;
    setBusy(true);
    setFailure(null);
    try {
      const made = await workersApi.create({
        worker_id: workerId,
        display_name: displayName.trim() || null,
        entry,
        params,
        env_passthrough: env,
      });
      toast(`已新建服务 ${made.worker_id}`, "ok");
      onCreated(made);
    } catch (err) {
      setFailure(err);
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal title="新建后台服务" size="wide" busy={busy} onClose={onClose}>
      <form className="modal-body" onSubmit={(e) => void onSubmit(e)}>
        <EntriesNotice />
        {entries.data && known.length === 0 && (
          <div className="banner banner-warn">
            没有找到可用的服务。请把服务代码放入仓库的 <code className="mono">workers/</code> 目录，再重新打开。
          </div>
        )}
        <label className="b10-field">
          <span>服务入口</span>
          <select aria-label="服务入口" value={entry} disabled={known.length === 0} onChange={(e) => choose(e.target.value)}>
            <option value="">请选择…</option>
            {known.map(([id, spec]) => (
              <option key={id} value={id}>
                {spec.title}（{id}）
              </option>
            ))}
          </select>
          {attempted && !chosen && <span className="b10-hint warn">请选择服务入口</span>}
          {chosen && <span className="b10-hint">任务：{chosen.tasks.map((t) => t.title || t.name).join("、") || "无"}</span>}
        </label>
        <label className="b10-field">
          <span>服务标识</span>
          <input
            type="text"
            className="mono"
            aria-label="服务标识"
            placeholder="例如 daily-report"
            value={workerId}
            onChange={(e) => setWorkerId(e.target.value.trim())}
          />
          <span className={attempted && badId ? "b10-hint warn" : "b10-hint"}>
            字母开头，只含字母、数字和 _ . -，最多 61 个字符。创建后不能修改，归档后也不能再次使用。
          </span>
        </label>
        <label className="b10-field">
          <span>显示名称（可选）</span>
          <input type="text" maxLength={64} value={displayName} onChange={(e) => setDisplayName(e.target.value)} />
        </label>
        {chosen && (
          <>
            <EnvPicker allowed={entries.data?.env_allowlist ?? []} value={env} onChange={setEnv} />
            <ParamsEditor
              key={entry}
              owner={chosen}
              entry={entry}
              subject="服务"
              value={params}
              envNames={entries.data?.env_allowlist ?? []}
              isEditMode={false}
              submitAttempted={attempted}
              serverErrors={serverParamErrors(failure, "params")}
              onChange={setParams}
              onInvalid={setBadParams}
            />
          </>
        )}
        <div className="b10-dialog-foot">
          {failure !== null && (
            <div className="banner banner-danger" role="alert">
              {workerErrorText(failure)}
            </div>
          )}
          {attempted && chosen && badParams && <div className="b10-hint warn">服务参数有误，请检查标出的字段</div>}
          <div className="modal-foot">
            <span className="b10-hint b10-grow">新建后不会启动，任务也都是停用状态。</span>
            <Button disabled={busy} onClick={onClose}>
              取消
            </Button>
            <Button type="submit" variant="primary" disabled={busy}>
              {busy ? "校验中..." : "新建"}
            </Button>
          </div>
        </div>
      </form>
    </Modal>
  );
}
