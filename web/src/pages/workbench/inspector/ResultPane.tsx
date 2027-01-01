import { lazy, Suspense, useCallback, useMemo, useState, type ReactNode } from "react";

import { fmtInt, fmtUsFloat } from "../../../lib/format";
import {
  buildProbeView,
  type BodyVM,
  type ColSpec,
  filterRows,
  type KlineVM,
  type KvGroupVM,
  type KvVM,
  nextSort,
  type NoticeVM,
  orderRows,
  type ProbeVM,
  resolveChip,
  resolveSort,
  type RowVM,
  sortRows,
  type SortState,
  type TableVM,
} from "../../../lib/inspectorSchema";
import { resultLayoutButton, type RightLayout } from "../../../lib/inspectorUi";
import { PROBE_STATUS, PROBE_TITLE, stepZh } from "../../../lib/qmtEnums";
import { Button } from "../../../ui/Button";
import { DataTable, type Column } from "../../../ui/DataTable";
import { Dot } from "../../../ui/Dot";
import { KvTable } from "../../../ui/KvTable";
import { Segmented } from "../../../ui/Segmented";
import { SymbolText } from "../../../ui/SymbolLabel";
import { Tabs } from "../../../ui/Tabs";
import { CellView, StatStrip } from "./CellView";
import { JsonViewer } from "./JsonViewer";
import { Level1Book } from "./Level1Book";
import type { ProbeSelection } from "./ProbeList";

export type { RightLayout } from "../../../lib/inspectorUi";

// lightweight-charts 仅 K 线点测使用：按需加载，主包不背图表库
const KlineMini = lazy(() => import("./KlineMini").then((m) => ({ default: m.KlineMini })));

function colTooltip(c: ColSpec): string {
  return c.hint ? `${c.rawKey} · ${c.hint}` : c.rawKey;
}

function toColumns(cols: readonly ColSpec[]): Column<RowVM>[] {
  return cols.map((c) => ({
    key: c.id,
    title: c.title,
    titleTooltip: colTooltip(c),
    numeric: c.numeric,
    mono: c.mono,
    width: c.width,
    sticky: c.sticky ? "left" : undefined,
    wrap: c.wrap,
    sortable: c.defaultSort !== undefined,
    render: (row: RowVM) => <CellView cell={row.cells[c.id]} />,
  }));
}

/** 工具栏（行数 / 汇总 / 芯片 / 排序 / 检索，flex:none 永不随表格滚动）+ 唯一滚动视口 .table-scroll。 */
export function TableView({
  vm,
  leading,
  above,
  hideTable,
}: {
  vm: TableVM;
  leading?: ReactNode;
  above?: ReactNode;
  hideTable?: boolean;
}): ReactNode {
  const [query, setQuery] = useState("");
  const [chipId, setChipId] = useState<string | null>(vm.chips?.[0]?.id ?? null);
  const [order, setOrder] = useState<"asc" | "desc">(vm.order?.default ?? "asc");
  const [sort, setSort] = useState<SortState | null>(null);
  const { chip, activeId } = resolveChip(vm.chips, chipId);
  const activeSort = resolveSort(vm.columns, sort);
  const hasSortable = useMemo(() => vm.columns.some((c) => c.defaultSort !== undefined), [vm.columns]);
  const columns = useMemo(() => toColumns(vm.columns), [vm.columns]);
  const shown = useMemo(() => {
    const filteredRows = filterRows(vm.rows, query, chip);
    return activeSort ? sortRows(filteredRows, activeSort) : orderRows(filteredRows, order);
  }, [vm.rows, query, chip, activeSort, order]);
  const handleSort = useCallback(
    (colKey: string) => {
      const col = vm.columns.find((c) => c.id === colKey);
      if (!col?.defaultSort) return;
      const initialDir = col.defaultSort;
      setSort((prev) => nextSort(resolveSort(vm.columns, prev), colKey, initialDir));
    },
    [vm.columns],
  );
  const total = vm.rows.length;
  const filtered = shown.length !== total;

  return (
    <div className="view-pane">
      <div className="view-toolbar">
        {leading}
        <span className="vt-count">
          {filtered ? `命中 ${fmtInt(shown.length)} / 共 ${fmtInt(total)} ${vm.unit}` : `共 ${fmtInt(total)} ${vm.unit}`}
        </span>
        <StatStrip items={vm.stats} className="vt-stats" />
        {vm.chips && vm.chips.length > 0 && (
          <span className="chip-filters" role="group" aria-label="快捷筛选">
            {vm.chips.map((c) => (
              <button
                key={c.id}
                type="button"
                className={`filter-chip${c.id === activeId ? " active" : ""}`}
                aria-pressed={c.id === activeId}
                title={c.title}
                onClick={() => setChipId(c.id)}
              >
                {c.label}
              </button>
            ))}
          </span>
        )}
        <span className="spacer" />
        {vm.order && !hideTable && (
          <Segmented<"asc" | "desc">
            options={[
              { value: "desc", label: vm.order.desc },
              { value: "asc", label: vm.order.asc },
            ]}
            value={order}
            onChange={(o) => {
              setSort(null);
              setOrder(o);
            }}
          />
        )}
        {vm.searchPlaceholder && !hideTable && (
          <input
            type="text"
            className="vt-search"
            placeholder={vm.searchPlaceholder}
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            aria-label="表格检索"
          />
        )}
      </div>
      {above}
      {!hideTable && (
        <DataTable
          columns={columns}
          rows={shown}
          rowKey={(r) => r.key}
          highlight={(r) => r.highlight}
          empty={filtered ? "无匹配行" : vm.empty}
          virtualize={vm.virtualize}
          sort={activeSort}
          onSort={hasSortable ? handleSort : undefined}
        />
      )}
    </div>
  );
}

type KlineLayout = "split" | "chart" | "table";

function KlineView({ vm }: { vm: KlineVM }): ReactNode {
  const [layout, setLayout] = useState<KlineLayout>("split");
  // 空 K 线不挂载图表画布（避免空白 canvas + 无意义的分栏切换）
  if (vm.bars.length === 0) return <div className="table-empty">无 K 线数据</div>;
  return (
    <TableView
      vm={vm.table}
      hideTable={layout === "chart"}
      leading={
        <Segmented<KlineLayout>
          options={[
            { value: "split", label: "分栏" },
            { value: "chart", label: "仅图" },
            { value: "table", label: "仅表" },
          ]}
          value={layout}
          onChange={setLayout}
        />
      }
      above={
        layout !== "table" ? (
          <div className={`kline-chart-slot${layout === "chart" ? " fill" : ""}`}>
            <Suspense fallback={<div className="table-empty">图表加载中…</div>}>
              <KlineMini bars={vm.bars} tickE4={vm.tickE4} />
            </Suspense>
          </div>
        ) : null
      }
    />
  );
}

function kvGroups(groups: readonly KvGroupVM[]): ReactNode {
  return (
    <KvTable
      groups={groups.map((g) => ({
        id: g.id,
        title: g.title,
        titleTooltip: g.id,
        rows: g.items.map((it) => ({ k: it.label, title: it.rawKey, v: <CellView cell={it.value} /> })),
      }))}
    />
  );
}

function KvView({ vm }: { vm: KvVM }): ReactNode {
  return (
    <div className="kv-scroll">
      {kvGroups(vm.groups)}
      {vm.note && <div className="kv-note">{vm.note}</div>}
    </div>
  );
}

function RawRow({ row }: { row: unknown[] }): ReactNode {
  return (
    <details className="raw-collapse">
      <summary title="get_full_tick rows[0]">原始 tick 行（{row.length} 元）</summary>
      <div className="raw-body">
        <table className="kv-table">
          <tbody>
            {row.map((v, i) => (
              <tr key={i}>
                <td className="k mono" title={`row[${i}]`}>
                  [{i}]
                </td>
                <td className="v">{v === null || v === undefined ? "null" : typeof v === "object" ? JSON.stringify(v) : String(v)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}

function BodyView({ body }: { body: BodyVM }): ReactNode {
  switch (body.kind) {
    case "table":
      return <TableView vm={body} />;
    case "kv":
      return <KvView vm={body} />;
    case "kline":
      return <KlineView vm={body} />;
    case "quote":
      return (
        <Level1Book vm={body}>
          {body.l2 && kvGroups(body.l2.groups)}
          {body.rawRow && <RawRow row={body.rawRow} />}
        </Level1Book>
      );
    default:
      return <div className="table-empty">{body.text}</div>;
  }
}

function NoticeBlock({ n }: { n: NoticeVM }): ReactNode {
  return (
    <div className={`notice notice-${n.tone}`}>
      <Dot tone={n.tone === "skip" ? "skip" : "danger"} />
      <span className="notice-title">{n.title}</span>
      {n.code && (
        <span className="mono notice-code" title="error.code">
          {n.code}
        </span>
      )}
      <span className="notice-msg" title={n.msg}>
        {n.msg}
      </span>
    </div>
  );
}

function StructuredView({ vm }: { vm: ProbeVM }): ReactNode {
  const [tabId, setTabId] = useState<string>(vm.tabs[0]?.id ?? "");
  const active = vm.tabs.find((t) => t.id === tabId) ?? vm.tabs[0];
  return (
    <>
      {vm.notice && <NoticeBlock n={vm.notice} />}
      <StatStrip items={vm.kpis} />
      {vm.tabs.length > 1 && active && (
        <div className="sub-tabs-bar">
          <Tabs items={vm.tabs.map((t) => ({ id: t.id, label: t.label }))} active={active.id} onChange={setTabId} />
        </div>
      )}
      {active ? (
        <BodyView key={active.id} body={active.body} />
      ) : (
        !vm.notice && <div className="table-empty">无结果</div>
      )}
    </>
  );
}

/** 模式 1 右上：结构化 / 原始 JSON 双视图。 */
export function ResultPane({
  selection,
  sessionTag,
  layout = "split",
  onLayout,
}: {
  selection: ProbeSelection | null;
  sessionTag: string | null;
  layout?: RightLayout;
  onLayout?: (l: RightLayout) => void;
}): ReactNode {
  const [tab, setTab] = useState<"structured" | "raw">("structured");
  const resp = selection?.resp ?? null;
  const vm = useMemo(() => (resp ? buildProbeView(resp, { sessionTag }) : null), [resp, sessionTag]);
  const collapsed = layout === "loop-max";
  const layoutBtn = resultLayoutButton(layout);

  return (
    <div className={`panel result-pane${collapsed ? " collapsed" : ""}`}>
      <div className="panel-head">
        <span className="title">结果</span>
        {resp && (
          <>
            <span className="status-inline" title={resp.status}>
              <Dot tone={resp.status === "OK" ? "ok" : resp.status === "FAIL" ? "danger" : "skip"} />
              <span>{PROBE_STATUS[resp.status]}</span>
            </span>
            <span className="probe-name">{PROBE_TITLE[resp.probe] ?? resp.probe}</span>
            <span className="muted mono">{resp.probe}</span>
            <span className="num muted" title="latency_us">
              {fmtUsFloat(resp.latency_us)} ms
            </span>
          </>
        )}
        <span className="spacer" />
        {!collapsed && (
          <Tabs
            items={[
              { id: "structured", label: "结构化" },
              { id: "raw", label: "原始 JSON" },
            ]}
            active={tab}
            onChange={(id) => setTab(id as "structured" | "raw")}
          />
        )}
        {onLayout && (
          <Button
            size="sm"
            variant="ghost"
            aria-label={layoutBtn.ariaLabel}
            title={layoutBtn.title}
            onClick={() => onLayout(layoutBtn.next)}
          >
            {layoutBtn.label}
          </Button>
        )}
      </div>
      {resp && (
        <div className="result-summary">
          <span className="rs-summary" title={resp.summary}>
            <SymbolText>{resp.summary}</SymbolText>
          </span>
          {resp.error && (
            <span className="err-text" title={`${resp.error.code}: ${resp.error.msg}`}>
              {resp.error.code}: {resp.error.msg}
            </span>
          )}
          {resp.steps.length > 0 && (
            <span className="muted rs-steps">
              <span title="steps">阶段耗时：</span>
              {resp.steps.map((s, i) => (
                <span key={`${s.name}:${i}`} title={s.name}>
                  {i > 0 ? " / " : ""}
                  {stepZh(s.name)} {fmtUsFloat(s.latency_us)} ms
                </span>
              ))}
            </span>
          )}
        </div>
      )}
      <div className={`panel-body flush${tab === "structured" ? " result-body" : ""}`}>
        {selection === null ? (
          <div className="table-empty">运行左侧点测后在此查看结果</div>
        ) : tab === "structured" ? (
          vm && resp ? (
            <StructuredView key={`${resp.probe}:${resp.started_us}`} vm={vm} />
          ) : (
            <div className="table-empty">请求失败（HTTP 级）</div>
          )
        ) : (
          <JsonViewer raw={selection.raw} />
        )}
      </div>
    </div>
  );
}
