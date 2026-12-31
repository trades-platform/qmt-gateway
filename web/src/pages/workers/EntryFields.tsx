/* 新建服务与修改参数共用：环境变量选择、入口读取失败的提示、网关返回的字段错误。 */

import type { ReactNode } from "react";

import { ApiHttpError } from "../../api/client";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";

import { useWorkers } from "./workersContext";

/** 422 的 `data.field` 如 `params.keep`，转为表单内的路径。 */
export function serverParamErrors(err: unknown, prefix: string): Record<string, string> | undefined {
  const field = err instanceof ApiHttpError ? (err.data as { field?: unknown } | null)?.field : null;
  if (!(err instanceof ApiHttpError) || typeof field !== "string" || !field.startsWith(`${prefix}.`)) return undefined;
  return { [field.slice(prefix.length + 1)]: err.message };
}

export function EnvPicker({
  allowed,
  value,
  onChange,
}: {
  allowed: readonly string[];
  value: readonly string[];
  onChange: (next: string[]) => void;
}): ReactNode {
  const names = [...new Set([...allowed, ...value])];
  return (
    <div className="b10-field">
      <span>传给服务的环境变量</span>
      {names.length === 0 ? (
        <span className="b10-hint">
          没有可用的变量。需要时在 gateway.yaml 的 <code className="mono">worker_runner.env_allowlist</code> 中添加。
        </span>
      ) : (
        <div className="b10-check-row">
          {names.map((name) => (
            <label key={name} className="b10-check mono">
              <input
                type="checkbox"
                checked={value.includes(name)}
                onChange={(e) => onChange(e.target.checked ? [...value, name] : value.filter((v) => v !== name))}
              />
              <span>{name}</span>
            </label>
          ))}
        </div>
      )}
    </div>
  );
}

export function EntriesNotice(): ReactNode {
  const { entries, loadEntries } = useWorkers();
  const failed = Object.entries(entries.data?.errors ?? {});
  if (entries.loading) {
    return (
      <div className="muted" role="status">
        <Spinner /> 正在读取服务代码…
      </div>
    );
  }
  return (
    <>
      {entries.error !== null && (
        <div className="banner banner-danger" role="alert">
          读取服务代码失败：{entries.error}{" "}
          <Button size="sm" onClick={() => loadEntries(true)}>
            重试
          </Button>
        </div>
      )}
      {failed.length > 0 && (
        <div className="banner banner-warn">
          以下文件无法加载，修复后请重新读取：
          <ul className="b10-list">
            {failed.map(([mod, why]) => (
              <li key={mod}>
                <code className="mono">{mod}</code>：{why}
              </li>
            ))}
          </ul>
          <Button size="sm" onClick={() => loadEntries(true)}>
            重新读取
          </Button>
        </div>
      )}
    </>
  );
}
