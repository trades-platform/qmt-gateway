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
});
