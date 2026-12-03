import { beforeEach, describe, expect, it } from "vitest";
import { conditionCasesError, conditionPorts, editableCases, isLegacyCondition } from "./condition";
import { addNode, editor, nodeSourcePorts, setConditionCases, type EditorNode } from "./editor";
import { resetHistory, undo } from "./history";
import type { NodeTypeDesc } from "../types";

// 与服务端 nodetypes.list 对齐的类型级 ports：condition 只列恒存在的入与兜底
const conditionType: NodeTypeDesc = {
  type: "condition",
  label: "条件分支",
  category: "control",
  ports: [
    { id: "in", label: "入" },
    { id: "else", label: "否则" },
  ],
  params_schema: {
    type: "object",
    required: ["cases"],
    properties: {
      cases: {
        type: "array",
        default: [{ id: "case_1", label: "条件 1", expr: "true" }],
      },
    },
  },
};

const scriptType: NodeTypeDesc = {
  type: "script",
  label: "脚本",
  category: "compute",
  ports: [
    { id: "in", label: "入" },
    { id: "out", label: "出" },
  ],
  params_schema: { type: "object" },
};

function conditionNode(params: Record<string, unknown>): EditorNode {
  return {
    id: "c",
    type: "flow",
    position: { x: 0, y: 0 },
    data: { name: "c", nodeType: conditionType, params },
  };
}

beforeEach(() => {
  editor.nodes = [];
  editor.edges = [];
  resetHistory();
});

describe("condition 出端口按节点参数推导", () => {
  it("多分支：分支 id + 兜底 else；label 缺省用 id", () => {
    expect(
      conditionPorts({
        cases: [
          { id: "big", label: "大额", expr: "1" },
          { id: "mid", expr: "0" },
        ],
      }),
    ).toEqual([
      { id: "big", label: "大额" },
      { id: "mid", label: "mid" },
      { id: "else", label: "否则" },
    ]);
  });

  it("旧版单条件（仅 expr）固定为 true/false；分支不合法时至少留兜底端口", () => {
    expect(isLegacyCondition({ expr: "input.ok" })).toBe(true);
    expect(conditionPorts({ expr: "input.ok" })).toEqual([
      { id: "true", label: "真" },
      { id: "false", label: "假" },
    ]);
    expect(conditionPorts({})).toEqual([{ id: "else", label: "否则" }]);
    expect(conditionPorts({ cases: "bad" })).toEqual([{ id: "else", label: "否则" }]);
  });

  it("非 condition 类型仍由类型级 ports 决定", () => {
    expect(nodeSourcePorts({ nodeType: scriptType, params: { code: "1" } })).toEqual([
      { id: "out", label: "出" },
    ]);
    expect(nodeSourcePorts({ nodeType: conditionType, params: { expr: "x" } })).toHaveLength(2);
  });

  it("编辑器初值：旧版单条件显示为一条 id 为 true 的分支", () => {
    expect(editableCases({ expr: "input.n > 1" })).toEqual([
      { id: "true", label: "真", expr: "input.n > 1" },
    ]);
    expect(editableCases({ cases: [{ id: "a", expr: "1" }] })).toEqual([{ id: "a", expr: "1" }]);
    expect(editableCases({})).toEqual([]);
  });
});

describe("condition 分支预校验", () => {
  it("合法的多分支与旧版写法都通过", () => {
    expect(
      conditionCasesError({
        cases: [
          { id: "a", expr: "1" },
          { id: "b", label: "B", expr: "0" },
        ],
      }),
    ).toBeNull();
    expect(conditionCasesError({ expr: "input.ok" })).toBeNull();
  });

  it("缺失 / 空数组 / 非数组 / 两种写法并存 / 保留名 / 重复 / 空 id / 缺 expr", () => {
    expect(conditionCasesError({})).toContain("缺少参数");
    expect(conditionCasesError({ cases: [] })).toContain("至少需要一条分支");
    expect(conditionCasesError({ cases: "a" })).toContain("必须是数组");
    expect(conditionCasesError({ expr: "  " })).toContain("不能为空");
    expect(conditionCasesError({ cases: [{ id: "else", expr: "1" }] })).toContain("保留名");
    expect(conditionCasesError({ cases: [{ id: "in", expr: "1" }] })).toContain("保留名");
    expect(
      conditionCasesError({
        cases: [
          { id: "a", expr: "1" },
          { id: "a", expr: "0" },
        ],
      }),
    ).toContain("重复");
    expect(conditionCasesError({ cases: [{ id: "a b", expr: "1" }] })).toContain("合法的 id");
    expect(conditionCasesError({ cases: [{ id: "a", expr: "  " }] })).toContain("缺少表达式");
  });
});

describe("新建 condition 节点", () => {
  it("从 schema default 带一条分支：两个出口（case_1 + else）", () => {
    editor.nodeTypes = [conditionType];
    expect(addNode("condition", { x: 0, y: 0 })).toBe(true);
    const node = editor.nodes[0]!;
    expect(node.data.params).toEqual({
      cases: [{ id: "case_1", label: "条件 1", expr: "true" }],
    });
    expect(nodeSourcePorts(node.data).map((p) => p.id)).toEqual(["case_1", "else"]);
  });
});

describe("setConditionCases：端口变了出边跟着走", () => {
  it("旧版单条件首次编辑升级为 cases：false 出边改接 else，true 出边保留，expr 删除", () => {
    const node = conditionNode({ expr: "input.ok" });
    editor.nodes = [node];
    editor.edges = [
      { id: "e_c_true_t", source: "c", target: "t", sourceHandle: "true", label: "真" },
      { id: "e_c_false_f", source: "c", target: "f", sourceHandle: "false", label: "假" },
      { id: "e_other_out_x", source: "other", target: "x", sourceHandle: "out" },
    ];
    setConditionCases(node, [{ id: "true", expr: "input.ok" }]);
    expect(node.data.params).toEqual({ cases: [{ id: "true", expr: "input.ok" }] });
    expect(editor.edges).toEqual([
      { id: "e_c_true_t", source: "c", target: "t", sourceHandle: "true", label: "true" },
      { id: "e_c_else_f", source: "c", target: "f", sourceHandle: "else", label: "否则" },
      { id: "e_other_out_x", source: "other", target: "x", sourceHandle: "out" },
    ]);
    // 整批改动一条 undo（undo 用快照克隆替换节点对象，从 editor 读回）
    undo();
    expect(editor.nodes[0]!.data.params).toEqual({ expr: "input.ok" });
    expect(editor.edges.map((e) => e.sourceHandle)).toEqual(["true", "false", "out"]);
  });

  it("改名按位置对应到新端口并刷新边标签；删分支删掉指向它的边", () => {
    const node = conditionNode({
      cases: [
        { id: "a", label: "A", expr: "1" },
        { id: "b", expr: "0" },
      ],
    });
    editor.nodes = [node];
    editor.edges = [
      { id: "e_c_a_t", source: "c", target: "t", sourceHandle: "a", label: "A" },
      { id: "e_c_b_u", source: "c", target: "u", sourceHandle: "b", label: "b" },
    ];
    setConditionCases(node, [
      { id: "big", label: "大额", expr: "1" },
      { id: "b", label: "中等", expr: "0" },
    ]);
    expect(editor.edges).toEqual([
      { id: "e_c_big_t", source: "c", target: "t", sourceHandle: "big", label: "大额" },
      { id: "e_c_b_u", source: "c", target: "u", sourceHandle: "b", label: "中等" },
    ]);
    setConditionCases(node, [{ id: "b", label: "中等", expr: "0" }]);
    expect(editor.edges).toEqual([
      { id: "e_c_b_u", source: "c", target: "u", sourceHandle: "b", label: "中等" },
    ]);
  });

  it("改名撞上已有边（同端口同目标）时不产生重复边", () => {
    const node = conditionNode({
      cases: [
        { id: "a", expr: "1" },
        { id: "b", expr: "0" },
      ],
    });
    editor.nodes = [node];
    editor.edges = [
      { id: "e_c_a_t", source: "c", target: "t", sourceHandle: "a", label: "a" },
      { id: "e_c_b_t", source: "c", target: "t", sourceHandle: "b", label: "b" },
    ];
    setConditionCases(node, [
      { id: "b", expr: "1" },
      { id: "c", expr: "0" },
    ]);
    expect(editor.edges).toEqual([
      { id: "e_c_b_t", source: "c", target: "t", sourceHandle: "b", label: "b" },
    ]);
  });
});
