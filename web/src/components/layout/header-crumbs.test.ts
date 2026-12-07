import { describe, expect, it } from "vitest";
import { headerCrumbs } from "./header-crumbs";

const workflows = [{ workflow_id: "wf_1", name: "订单流程" }];

describe("headerCrumbs", () => {
  it("列表页只有栏目名", () => {
    expect(headerCrumbs("/", [])).toEqual([{ label: "仪表盘" }]);
    expect(headerCrumbs("/workflows", [])).toEqual([{ label: "工作流" }]);
    expect(headerCrumbs("/runs", [])).toEqual([{ label: "运行记录" }]);
    expect(headerCrumbs("/settings/foo", [])).toEqual([{ label: "设置" }]);
  });

  it("工作流子页是工作流 / 名称 / 当前页，名称缺失时用 id", () => {
    expect(headerCrumbs("/workflows/wf_1/versions", workflows)).toEqual([
      { label: "工作流", to: "/workflows" },
      { label: "订单流程", to: "/workflows/wf_1" },
      { label: "版本" },
    ]);
    expect(headerCrumbs("/workflows/missing/permissions", [])).toEqual([
      { label: "工作流", to: "/workflows" },
      { label: "missing", to: "/workflows/missing" },
      { label: "权限" },
    ]);
  });
});
