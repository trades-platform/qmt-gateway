/* 核心参数：不切标签就能看到策略跑什么标的、什么周期。 */

import { useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import { strategiesApi } from "../../../api/strategies";
import { Button } from "../../../ui/Button";
import { SymbolLabel, SymbolText } from "../../../ui/SymbolLabel";
import { Tag } from "../../../ui/Tag";
import { isPendingRestart } from "../helpers";
import { strategyPath, useStrategies } from "../strategiesContext";

import { coreParams } from "./coreParams";
import type { StrategyTabContext } from "./tabs";
import { useResource } from "./useResource";

const COLLAPSED_SYMBOLS = 10;

function SymbolChips({ symbols }: { symbols: readonly string[] }): ReactNode {
  const [expanded, setExpanded] = useState(false);
  if (symbols.length === 0) return <span className="muted">未设置</span>;
  return (
    <span className="sd-chips">
      {(expanded ? symbols : symbols.slice(0, COLLAPSED_SYMBOLS)).map((c) => (
        <Tag key={c}>
          <SymbolLabel symbol={c} />
        </Tag>
      ))}
      {symbols.length > COLLAPSED_SYMBOLS && (
        <Button size="sm" variant="ghost" aria-expanded={expanded} onClick={() => setExpanded((v) => !v)}>
          {expanded ? "收起" : `展开全部 ${symbols.length} 只`}
        </Button>
      )}
    </span>
  );
}

export function CoreParamsPanel({ s }: StrategyTabContext): ReactNode {
  const { entries } = useStrategies();
  const { data, error } = useResource(
    (signal) => strategiesApi.getConfig(s.sid, signal),
    [s.current_rev, s.effective_rev].join("|"),
  );
  // 以生效版本为准：最新版本可能还没有重启生效
  const config = data?.effective_config ?? data?.current_config;
  const rev = data?.effective_config ? data.effective_rev : data?.current_rev;
  const params = config ? coreParams(config, entries.entries.find((e) => e.entry === config.entry)) : [];
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">核心参数{config && ` · rev ${rev}`}</span>
        {config && isPendingRestart(s) && <Tag tone="warn">最新 rev {s.current_rev} 待重启生效</Tag>}
        <span className="spacer" />
        <Link to={strategyPath(s.sid, "config")} replace>
          全部参数
        </Link>
      </div>
      <div className="panel-body sd-stack">
        {error && <div className="banner banner-warn">核心参数读取失败：<SymbolText>{error}</SymbolText></div>}
        {!config && !error && <div className="muted">{data ? "没有配置内容" : "正在加载参数..."}</div>}
        {config && params.length === 0 && (
          <div className="muted">这个策略没有标明核心参数，请在「配置与版本」查看全部参数。</div>
        )}
        {params.length > 0 && (
          <dl className="sd-params">
            {params.map((p) => (
              <div key={p.key}>
                <dt title={p.key}>
                  {p.label}
                  {p.symbols && p.symbols.length > 1 && `（${p.symbols.length} 只）`}
                </dt>
                <dd>{p.symbols ? <SymbolChips symbols={p.symbols} /> : <span className="mono">{p.text}</span>}</dd>
              </div>
            ))}
          </dl>
        )}
      </div>
    </div>
  );
}
