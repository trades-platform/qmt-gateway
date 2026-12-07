import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import { DataTable, type Column } from "./DataTable";

interface Row {
  k: string;
  v: string;
}

function render(wrap: boolean): string {
  const columns: Column<Row>[] = [
    { key: "k", title: "字段", width: 180, render: (r) => r.k },
    { key: "v", title: "值", width: 240, wrap, render: (r) => r.v },
  ];
  return renderToStaticMarkup(<DataTable columns={columns} rows={[{ k: "a", v: "long text" }]} rowKey={(r) => r.k} />);
}

describe("DataTable 换行表 / 定宽列", () => {
  it("存在换行列 → table 带 has-wrap（收窄至视口宽度，换行列才能真正折行）", () => {
    expect(render(true)).toContain('<table class="data-table has-wrap">');
    expect(render(false)).toContain('<table class="data-table">');
  });

  it("定宽列同时写 width + min-width；换行列的 width 仅作 min-width 保底", () => {
    const wrapped = render(true);
    expect(wrapped).toContain('<th class="" style="width:180px;min-width:180px">字段</th>');
    expect(wrapped).toContain('<th class="cell-wrap" style="min-width:240px">值</th>');
    expect(render(false)).toContain('<th class="" style="width:240px;min-width:240px">值</th>');
  });

  it("可排序表头：渲染按钮、aria-sort 与固定指示符；未传 onSort 时保持纯文本表头", () => {
    const cols: Column<Row>[] = [
      { key: "k", title: "标的", sticky: "left", sortable: true, render: (r) => r.k },
      { key: "v", title: "市值(元)", numeric: true, sortable: true, render: (r) => r.v },
    ];
    const rows = [{ k: "510300.SH", v: "3,985.00" }];
    const unsorted = renderToStaticMarkup(<DataTable columns={cols} rows={rows} rowKey={(r) => r.k} onSort={() => undefined} />);
    expect(unsorted).toContain('aria-sort="none"');
    expect(unsorted).toContain('<span class="th-sort-icon" aria-hidden="true">↕</span>');

    const desc = renderToStaticMarkup(
      <DataTable columns={cols} rows={rows} rowKey={(r) => r.k} sort={{ key: "v", dir: "desc" }} onSort={() => undefined} />,
    );
    expect(desc).toContain('<th class="num sortable sorted" aria-sort="descending">');
    expect(desc).toContain('<span class="th-sort-icon" aria-hidden="true">↓</span>');
    expect(desc).toContain('<th class="sticky-left sortable" aria-sort="none">');

    const passive = renderToStaticMarkup(<DataTable columns={cols} rows={rows} rowKey={(r) => r.k} />);
    expect(passive).not.toContain("th-sort-btn");
    expect(passive).not.toContain("aria-sort");
  });
});
