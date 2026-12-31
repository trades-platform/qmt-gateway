/* 停止、重启、暂停、停用、取消等操作的确认：说明影响范围，并列出将被中断的运行。 */

import { useState, type FormEvent, type ReactNode } from "react";

import { workersApi, type WorkerView } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Modal } from "../../ui/Modal";
import { toast } from "../../ui/Toast";

import { workerErrorText } from "./texts";
import { activeTasks, taskTitle, workerName, type ConfirmAction } from "./workersContext";

interface Texts {
  title: string;
  effect: string;
  button: string;
  done: string;
}

function textsOf(w: WorkerView, action: ConfirmAction): Texts {
  const name = workerName(w);
  switch (action.type) {
    case "stop":
      return {
        title: `停止「${name}」`,
        effect: "进程结束，任务不再触发；停止期间错过的不补跑。",
        button: "停止",
        done: "已请求停止",
      };
    case "restart":
      return {
        title: `重启「${name}」`,
        effect: "使用最新保存的参数；重启期间到点的任务，在启动截止时间内补跑。",
        button: "重启",
        done: "已请求重启",
      };
    case "kill":
      return {
        title: `强制终止「${name}」`,
        effect: "立即结束进程和全部子进程，正在写入的数据可能不完整。",
        button: "强制终止",
        done: "已请求强制终止",
      };
    case "archive":
      return {
        title: `归档「${name}」`,
        effect: "不能再启动，标识不能再用；历史与日志保留。",
        button: "归档",
        done: "已归档",
      };
    case "pause":
      return {
        title: `暂停「${name}」的定时`,
        effect: "全部任务不再自动触发，错过的不补跑；正在执行的不受影响，仍可手动运行。",
        button: "暂停定时",
        done: "定时已暂停",
      };
    case "disable":
      return {
        title: `停用「${taskTitle(w, action.task)}」`,
        effect: "不再自动触发，错过的不补跑；正在执行的不受影响，仍可手动运行。",
        button: "停用",
        done: "任务已停用",
      };
    case "cancel":
      return {
        title: `取消「${taskTitle(w, action.task)}」本次运行`,
        effect: "之后照常触发；任务可能不会立即停止。",
        button: "取消运行",
        done: "已请求取消",
      };
  }
}

async function submit(w: WorkerView, action: ConfirmAction, seenProc: string | null): Promise<void> {
  if (action.type === "stop" || action.type === "restart" || action.type === "kill") {
    await workersApi.processAction(w.worker_id, action.type, seenProc);
  } else if (action.type === "cancel") {
    await workersApi.cancelRun(w.worker_id, action.runId);
  } else if (action.type === "disable") {
    const version = w.tasks.find((t) => t.task === action.task)!.version;
    await workersApi.saveTask(w.worker_id, action.task, { base_version: version, enabled: false });
  } else {
    await workersApi.action(w.worker_id, action.type);
  }
}

export function ConfirmDialog({
  worker,
  action,
  onClose,
  onDone,
}: {
  /** 随刷新更新，因此列出的运行是最新的 */
  worker: WorkerView;
  action: ConfirmAction;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  // 以打开弹窗时看到的进程为准：之后换了进程则由网关拒绝
  const [seenProc] = useState(worker.proc_id);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const texts = textsOf(worker, action);
  const endsProcess = action.type === "stop" || action.type === "restart" || action.type === "kill";
  const interrupted = endsProcess ? activeTasks(worker) : [];
  const waiting = action.type === "stop" ? worker.tasks.filter((t) => t.queued !== null) : [];

  async function onSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      await submit(worker, action, seenProc);
      toast(texts.done, "ok");
      onDone();
      onClose();
    } catch (err) {
      setError(workerErrorText(err));
      onDone();
    } finally {
      setBusy(false);
    }
  }

  return (
    <Modal title={texts.title} busy={busy} onClose={onClose}>
      <form className="modal-body" onSubmit={(e) => void onSubmit(e)}>
        <div>{texts.effect}</div>
        {interrupted.length > 0 && (
          <div className="banner banner-warn" role="alert">
            以下任务将被中断：
            <ul className="b10-list">
              {interrupted.map((t) => (
                <li key={t.task}>「{t.title}」</li>
              ))}
            </ul>
          </div>
        )}
        {waiting.length > 0 && (
          <div className="banner banner-warn">等待中的不再执行：{waiting.map((t) => `「${t.title}」`).join("、")}</div>
        )}
        {error && <div className="banner banner-danger">{error}</div>}
        <div className="modal-foot">
          <Button disabled={busy} onClick={onClose}>
            返回
          </Button>
          <Button type="submit" variant={action.type === "pause" || action.type === "restart" ? "primary" : "danger"} disabled={busy}>
            {busy ? "提交中..." : texts.button}
          </Button>
        </div>
      </form>
    </Modal>
  );
}
