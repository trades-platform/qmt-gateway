/* 编辑任务：触发规则与预览、超时与重试、任务参数。 */

import { useState, type FormEvent, type ReactNode } from "react";

import { workersApi, type WorkerTaskView, type WorkerView } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Modal } from "../../ui/Modal";
import { toast } from "../../ui/Toast";
import { resolveParamsSchema } from "../strategies/helpers";

import { serverParamErrors } from "./EntryFields";
import { ParamsEditor } from "./ParamsEditor";
import { draftProblem, isWholeNumber, NUMBER_FIELDS, ruleOf, settingsOf, taskDraftOf, type TaskDraft } from "./ruleDraft";
import { RulesEditor } from "./RulesEditor";
import { SchedulePreviewPanel } from "./SchedulePreviewPanel";
import { errorReason, workerErrorText } from "./texts";
import { useWorkers } from "./workersContext";

export function TaskDialog({
  worker,
  task,
  tz,
  onClose,
  onDone,
}: {
  worker: WorkerView;
  /** 最新内容；编辑以打开或重新加载时的版本为准 */
  task: WorkerTaskView;
  tz: string;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const { entries } = useWorkers();
  const [base, setBase] = useState(task.version);
  const [draft, setDraft] = useState<TaskDraft>(() => taskDraftOf(task.enabled, task.settings));
  const [formKey, setFormKey] = useState(0);
  const [attempted, setAttempted] = useState(false);
  const [badParams, setBadParams] = useState(false);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<unknown>(null);
  const owner = entries.data?.entries[worker.entry]?.tasks.find((t) => t.name === task.task);
  const hasParams =
    Object.keys(task.settings.params).length > 0 ||
    Object.keys(resolveParamsSchema(owner?.params_schema).properties).length > 0;

  const problem = draftProblem(draft.rules);
  const badNumber = NUMBER_FIELDS.find((f) => !isWholeNumber(draft.numbers[f.key]));
  const stale = errorReason(failure) === "stale_rev";
  const set = (patch: Partial<TaskDraft>): void => setDraft((d) => ({ ...d, ...patch }));

  function reload(): void {
    setBase(task.version);
    setDraft(taskDraftOf(task.enabled, task.settings));
    setFormKey((n) => n + 1);
    setFailure(null);
    setAttempted(false);
  }

  async function onSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    setAttempted(true);
    if (problem !== null || badNumber || badParams) return;
    setBusy(true);
    setFailure(null);
    try {
      await workersApi.saveTask(worker.worker_id, task.task, {
        base_version: base,
        enabled: draft.enabled,
        settings: settingsOf(draft),
      });
      toast(`任务「${task.title}」已保存，立即生效`, "ok");
      onDone();
      onClose();
    } catch (err) {
      setFailure(err);
      onDone(); // 取得最新版本，供重新加载使用
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal title={`编辑任务「${task.title}」`} size="xl" busy={busy} onClose={onClose}>
      <form className="modal-body" onSubmit={(e) => void onSubmit(e)}>
        <label className="b10-check">
          <input type="checkbox" checked={draft.enabled} onChange={(e) => set({ enabled: e.target.checked })} />
          <span>启用：按下面的规则自动执行</span>
        </label>
        <h4 className="b10-section-title">触发规则</h4>
        <RulesEditor rules={draft.rules} onChange={(rules) => set({ rules })} />
        <SchedulePreviewPanel
          triggers={draft.rules.map(ruleOf)}
          timeoutS={isWholeNumber(draft.numbers.timeout_s) ? Number(draft.numbers.timeout_s) : null}
          problem={problem}
          tz={tz}
        />
        <h4 className="b10-section-title">执行设置</h4>
        <div className="b10-grid-2 wk-grid">
          {NUMBER_FIELDS.map((f) => (
            <label key={f.key} className="b10-field">
              <span>{f.label}</span>
              <input
                type="text"
                inputMode="numeric"
                value={draft.numbers[f.key]}
                onChange={(e) => set({ numbers: { ...draft.numbers, [f.key]: e.target.value } })}
              />
              <span className="b10-hint">{f.hint}</span>
              {!isWholeNumber(draft.numbers[f.key]) && <span className="b10-hint warn">请输入整数</span>}
            </label>
          ))}
        </div>
        {hasParams && (
          <ParamsEditor
            // 参数定义较晚到达，或重新加载后，需要重建表单
            key={`${formKey}|${owner !== undefined}`}
            owner={owner}
            entry={worker.entry}
            subject="任务"
            value={draft.params}
            envNames={worker.env_passthrough}
            isEditMode
            submitAttempted={attempted}
            serverErrors={serverParamErrors(failure, `tasks.${task.task}`)}
            onChange={(params) => set({ params })}
            onInvalid={setBadParams}
          />
        )}
        <div className="b10-dialog-foot">
          {failure !== null && (
            <div className="banner banner-danger" role="alert">
              {workerErrorText(failure)}
              {stale && (
                <>
                  {" "}你填写的内容仍保留在这里。{" "}
                  <Button size="sm" onClick={reload}>
                    重新加载（放弃我的修改）
                  </Button>
                </>
              )}
            </div>
          )}
          {attempted && (problem !== null || badNumber || badParams) && (
            <div className="b10-hint warn">{problem ?? (badNumber ? `「${badNumber.label}」请输入整数` : "任务参数有误，请检查标出的字段")}</div>
          )}
          <div className="modal-foot">
            <span className="b10-hint b10-grow">保存后立即生效，不会重启服务。正在执行的运行不受影响，按旧规则等待的运行会取消。</span>
            <Button disabled={busy} onClick={onClose}>
              取消
            </Button>
            <Button type="submit" variant="primary" disabled={busy}>
              {busy ? "保存中..." : "保存"}
            </Button>
          </div>
        </div>
      </form>
    </Modal>
  );
}
