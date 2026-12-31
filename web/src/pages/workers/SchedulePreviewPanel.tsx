/* 规则预览：次数与时刻全部来自网关，与实际触发是同一套计算。 */

import { useEffect, useState, type ReactNode } from "react";

import { workersApi, type SchedulePreview, type TriggerRule } from "../../api/workers";
import { fmtDate8, fmtInt } from "../../lib/format";
import { Tag } from "../../ui/Tag";

import { timeText, workerErrorText } from "./texts";

const DEBOUNCE_MS = 400;

export function SchedulePreviewPanel({
  triggers,
  timeoutS,
  problem,
  tz,
}: {
  triggers: readonly TriggerRule[];
  timeoutS: number | null;
  /** 还不能提交给网关的原因 */
  problem: string | null;
  tz: string;
}): ReactNode {
  const [state, setState] = useState<{ key: string; preview: SchedulePreview | null; error: string | null }>({
    key: "",
    preview: null,
    error: null,
  });
  const key = JSON.stringify({ triggers, timeout_s: timeoutS });
  const idle = triggers.length === 0 || problem !== null;

  useEffect(() => {
    if (idle) return;
    const ac = new AbortController();
    const timer = window.setTimeout(() => {
      workersApi
        .preview(JSON.parse(key) as { triggers: TriggerRule[]; timeout_s: number | null }, ac.signal)
        .then((preview) => {
          if (!ac.signal.aborted) setState({ key, preview, error: null });
        })
        .catch((err: unknown) => {
          if (!ac.signal.aborted) setState({ key, preview: null, error: workerErrorText(err) });
        });
    }, DEBOUNCE_MS);
    return () => {
      window.clearTimeout(timer);
      ac.abort();
    };
  }, [key, idle]);

  const { preview } = state;
  let body: ReactNode;
  if (problem !== null) body = <div className="b10-hint warn">{problem}</div>;
  else if (triggers.length === 0) body = <div className="b10-hint">没有规则，不会自动触发。</div>;
  else if (state.error !== null) body = <div className="b10-hint warn">{state.error}</div>;
  else if (preview === null) body = <div className="b10-hint">正在计算…</div>;
  else {
    body = (
      <>
        <ul className="b10-list">
          {preview.summaries.map((s, i) => (
            <li key={i}>{s}</li>
          ))}
        </ul>
        {preview.day !== null && (
          <div>
            生效日 {fmtDate8(preview.day)} 共触发 <strong>{fmtInt(preview.day_count)}</strong> 次
          </div>
        )}
        <div className="wk-upcoming">
          {preview.upcoming.map((f) => (
            <span key={f.slot_us} className="mono">
              {timeText(f.slot_us, tz)}
              {!f.confirmed && <Tag tone="warn">待确认</Tag>}
            </span>
          ))}
        </div>
        {preview.upcoming.some((f) => !f.confirmed) && (
          <div className="b10-hint">「待确认」：还不知道当天是否开市，到时按交易日历决定。</div>
        )}
        {preview.warnings.map((w) => (
          <div key={w} className="b10-hint warn">
            {w}
          </div>
        ))}
      </>
    );
  }
  return (
    <section
      className={`b10-section wk-preview${!idle && state.key !== key ? " stale" : ""}`}
      aria-label="触发预览"
      aria-busy={!idle && state.key !== key}
    >
      <h4 className="b10-section-title">
        触发预览 <span className="muted">未保存，由网关计算</span>
      </h4>
      {body}
    </section>
  );
}
