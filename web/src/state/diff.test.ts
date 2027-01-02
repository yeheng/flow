import { describe, expect, it } from "vitest";
import { diffDefinitions, isEmptyDiff } from "./diff";
import type { Definition } from "../types";

function def(
  nodes: {
    id: string;
    type?: string;
    name?: string;
    params?: Record<string, unknown>;
    x?: number;
  }[],
  edges: { from: string; to: string; port?: string }[] = [],
): Definition {
  return {
    nodes: nodes.map((n) => ({
      id: n.id,
      type: n.type ?? "script",
      name: n.name,
      position: { x: n.x ?? 0, y: 0 },
      params: n.params ?? {},
    })),
    edges,
  };
}

describe("diffDefinitions", () => {
  it("相同定义产生空 diff；空定义边界", () => {
    const a = def([{ id: "n", params: { code: "1" } }]);
    const b = def([{ id: "n", params: { code: "1" } }]);
    expect(isEmptyDiff(diffDefinitions(a, b))).toBe(true);
    expect(isEmptyDiff(diffDefinitions(def([]), def([])))).toBe(true);
  });

  it("新增/删除节点", () => {
    const a = def([{ id: "a" }, { id: "b" }]);
    const b = def([{ id: "b" }, { id: "c" }]);
    const d = diffDefinitions(a, b);
    expect(d.nodesAdded).toEqual(["c"]);
    expect(d.nodesRemoved).toEqual(["a"]);
    expect(d.nodesChanged).toEqual([]);
  });

  it("字段级变更：type / name / params 逐键，未变字段不列出", () => {
    const a = def([
      { id: "n", name: "旧名", params: { code: "1", retries: 2, same: "x" } },
      { id: "m", params: { keep: true } },
    ]);
    const b = def([
      { id: "n", type: "condition", name: "新名", params: { code: "2", same: "x", extra: [1, 2] } },
      { id: "m", params: { keep: true } },
    ]);
    const d = diffDefinitions(a, b);
    expect(d.nodesChanged).toHaveLength(1);
    const changes = d.nodesChanged[0].changes;
    expect(changes).toContainEqual({ field: "type", from: "script", to: "condition" });
    expect(changes).toContainEqual({ field: "name", from: "旧名", to: "新名" });
    expect(changes).toContainEqual({ field: "params.code", from: "1", to: "2" });
    expect(changes).toContainEqual({ field: "params.retries", from: 2, to: undefined });
    expect(changes).toContainEqual({ field: "params.extra", from: undefined, to: [1, 2] });
    expect(changes.some((c) => c.field === "params.same")).toBe(false);
  });

  it("params 深比较：对象内容相同但键序不同不算变更", () => {
    const a = def([{ id: "n", params: { cfg: { x: 1, y: [1, 2] } } }]);
    const b = def([{ id: "n", params: { cfg: { y: [1, 2], x: 1 } } }]);
    expect(isEmptyDiff(diffDefinitions(a, b))).toBe(true);
  });

  it("位置变化不算变更", () => {
    const a = def([{ id: "n", x: 0 }]);
    const b = def([{ id: "n", x: 500 }]);
    expect(isEmptyDiff(diffDefinitions(a, b))).toBe(true);
  });

  it("工作流权限、执行环境、语义和输入输出约束单独变化时也有差异", () => {
    const base = def([]);
    const settings = {
      permissions: { version: 1, mode: "plan", allow: [] },
      runs_on: { tags: ["mac"] },
      semantics: 2,
      input_schema: { required: ["id"] },
      output_schema: { type: "number" },
    };
    for (const [field, to] of Object.entries(settings)) {
      const next = { ...base, [field]: to };
      const diff = diffDefinitions(base, next);
      expect(isEmptyDiff(diff)).toBe(false);
      expect(diff.workflowChanges).toEqual([{ field, from: undefined, to }]);
      expect(diffDefinitions(next, base).workflowChanges).toEqual([{ field, from: to, to: undefined }]);
    }
  });

  it("节点权限收紧即使参数不变也应显示", () => {
    const a = def([{ id: "n" }]);
    const b = def([{ id: "n" }]);
    b.nodes[0].permissions = { mode: "restrict", allow: [] };
    expect(diffDefinitions(a, b).nodesChanged).toEqual([
      { id: "n", changes: [{ field: "permissions", from: undefined, to: b.nodes[0].permissions }] },
    ]);
  });

  it("节点 ID 包含分隔符时能区分不同连线", () => {
    const a = def([], [{ from: "a->b", to: "c" }]);
    const b = def([], [{ from: "a", to: "b->c" }]);
    const diff = diffDefinitions(a, b);
    expect(diff.edgesAdded).toEqual(b.edges);
    expect(diff.edgesRemoved).toEqual(a.edges);
  });

  it("边增删按 from/to/port 配对", () => {
    const a = def(
      [],
      [
        { from: "a", to: "b" },
        { from: "c", to: "d", port: "true" },
      ],
    );
    const b = def(
      [],
      [
        { from: "a", to: "b" },
        { from: "c", to: "d", port: "false" },
        { from: "e", to: "f" },
      ],
    );
    const d = diffDefinitions(a, b);
    expect(d.edgesAdded).toHaveLength(2);
    expect(d.edgesRemoved).toHaveLength(1);
    expect(d.edgesRemoved[0]).toEqual({ from: "c", to: "d", port: "true" });
  });
});
