/* 后台服务页外层：列表与详情共用的轮询、操作与弹窗。列表 4 秒、详情 2 秒刷新一次。 */

import { useCallback, useRef, useState, type ReactNode } from "react";
import { Outlet, useNavigate, useParams } from "react-router-dom";

import { workersApi } from "../../api/workers";
import { useShell } from "../../shell/context";
import { toast } from "../../ui/Toast";

import { ConfirmDialog } from "./ConfirmDialog";
import { CreateDialog } from "./CreateDialog";
import { TaskDialog } from "./TaskDialog";
import { unavailableText, workerErrorText } from "./texts";
import { usePolled } from "./usePolled";
import {
  WorkersContext,
  workerName,
  workerPath,
  type ConfirmAction,
  type WorkerEntriesState,
  type WorkersState,
} from "./workersContext";

const LIST_MS = 4000;
const DETAIL_MS = 2000;

type ActiveModal =
  | { type: "create" }
  | { type: "confirm"; workerId: string; action: ConfirmAction }
  | { type: "task"; workerId: string; task: string };

export function WorkersLayout(): ReactNode {
  const { health, hasToken } = useShell();
  const { workerId: shown } = useParams();
  const navigate = useNavigate();
  const { data, error, refresh } = usePolled(() => workersApi.list(), shown ? DETAIL_MS : LIST_MS, hasToken);
  const [actionError, setActionError] = useState<{ page: string | undefined; text: string } | null>(null);
  const [busy, setBusy] = useState(false);
  const [modal, setModal] = useState<ActiveModal | null>(null);
  const [entries, setEntries] = useState<WorkerEntriesState>({ data: null, loading: false, error: null });
  const entriesRef = useRef(entries);
  entriesRef.current = entries;
  const loadingRef = useRef(false);

  const loadEntries = useCallback((force = false): void => {
    if (loadingRef.current || (!force && entriesRef.current.data !== null)) return;
    loadingRef.current = true;
    setEntries((prev) => ({ ...prev, loading: true, error: null }));
    workersApi
      .entries()
      .then((resp) => setEntries({ data: resp, loading: false, error: null }))
      .catch((err: unknown) => setEntries((prev) => ({ ...prev, loading: false, error: workerErrorText(err) })))
      .finally(() => {
        loadingRef.current = false;
      });
  }, []);

  async function run(done: string, action: () => Promise<unknown>): Promise<void> {
    setBusy(true);
    setActionError(null);
    try {
      await action();
      toast(done, "ok");
    } catch (err) {
      setActionError({ page: shown, text: workerErrorText(err) });
    } finally {
      setBusy(false);
      void refresh();
    }
  }

  let blocked: string | null = null;
  if (data && !data.available) blocked = `后台服务不可用：${unavailableText(data.unavailable_reason ?? "")}`;
  else if (health?.safe_mode) blocked = "网关处于 SAFE_MODE，暂不能启动服务或执行任务。";
  else if (data?.restore_pending) blocked = "网关处于恢复锁定：在「备份恢复清单」中解锁之前，不启动服务也不执行任务。";

  const state: WorkersState = {
    data,
    pollError: error === null ? null : workerErrorText(error),
    actionError: actionError !== null && actionError.page === shown ? actionError.text : null,
    blocked,
    busy,
    entries,
    loadEntries,
    refresh: () => {
      setActionError(null);
      void refresh();
    },
    start: (w) => void run(`正在启动「${workerName(w)}」`, () => workersApi.action(w.worker_id, "start")),
    resume: (w) => void run("定时已恢复，从现在开始计算", () => workersApi.action(w.worker_id, "resume")),
    enableTask: (w, t) =>
      void run(`任务「${t.title}」已启用`, () =>
        workersApi.saveTask(w.worker_id, t.task, { base_version: t.version, enabled: true }),
      ),
    runNow: (w, t) => void run(`已提交「${t.title}」`, () => workersApi.runNow(w.worker_id, t.task)),
    confirm: (w, action) => setModal({ type: "confirm", workerId: w.worker_id, action }),
    editTask: (w, t) => {
      loadEntries();
      setModal({ type: "task", workerId: w.worker_id, task: t.task });
    },
    openCreate: () => {
      loadEntries(true); // 新放入的代码文件要能看到
      setModal({ type: "create" });
    },
  };

  const close = (): void => setModal(null);
  const done = (): void => void refresh();
  const target = modal !== null && modal.type !== "create" ? data?.items.find((w) => w.worker_id === modal.workerId) : undefined;
  const task = modal?.type === "task" ? target?.tasks.find((t) => t.task === modal.task) : undefined;

  return (
    <WorkersContext.Provider value={state}>
      <Outlet />
      {modal?.type === "create" && (
        <CreateDialog
          onClose={close}
          onCreated={(w) => {
            close();
            void refresh().then(() => navigate(workerPath(w.worker_id)));
          }}
        />
      )}
      {modal?.type === "confirm" && target && (
        <ConfirmDialog worker={target} action={modal.action} onClose={close} onDone={done} />
      )}
      {modal?.type === "task" && target && task && data && (
        <TaskDialog worker={target} task={task} tz={data.timezone} onClose={close} onDone={done} />
      )}
    </WorkersContext.Provider>
  );
}
