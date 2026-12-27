/* 日志：挂载即连接，离开标签即断开。 */

import type { ReactNode } from "react";

import { strategiesApi } from "../../../api/strategies";
import { StrategyLogPanel } from "../StrategyLogPanel";

import type { StrategyTabContext } from "./tabs";
import { useResource } from "./useResource";

export function LogsTab({ s }: StrategyTabContext): ReactNode {
  // 只为日志目录是否可读等提示；取不到不影响看日志
  const { data } = useResource((signal) => strategiesApi.status(s.sid, signal), `${s.run_id}|${s.proc_state}`);
  return (
    <StrategyLogPanel
      sid={s.sid}
      initialFollowing={s.state !== "ARCHIVED"}
      logsStatus={data?.logs_status}
      remoteStatus={data?.remote_status}
    />
  );
}
