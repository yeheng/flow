/**
 * condition 节点的出端口按节点自己的分支参数推导（其余类型由 ports 元数据决定）。
 *
 * 多分支写法：每条 case 一个端口（id 即端口名，label 缺省用 id），末尾是隐式
 * 兜底端口 else；旧版单条件写法（仅 expr）固定为 true/false 两个端口——历史定义
 * 的出边按这两个名字落库，画布必须原样渲染。
 *
 * 这份规则与服务端 `flow_domain::condition_ports` 同源：改一处必须同步另一处。
 */
import type { PortDesc } from "../types";

export const CONDITION_ELSE_PORT = "else";

export interface ConditionCase {
  id: string;
  label?: string;
  expr: string;
}

/** 旧版单条件写法：没有 cases、只有 expr。 */
export function isLegacyCondition(params: Record<string, unknown> | undefined): boolean {
  return !params?.cases && typeof params?.expr === "string";
}

/** 分支表（cases 数组）；形态不对或旧版写法返回 null。 */
export function conditionCases(
  params: Record<string, unknown> | undefined,
): ConditionCase[] | null {
  const raw = params?.cases;
  if (raw === undefined || raw === null) return null;
  if (!Array.isArray(raw)) return null;
  return raw.map((item) => caseOf(item));
}

function caseOf(item: unknown): ConditionCase {
  const record = typeof item === "object" && item !== null ? (item as Record<string, unknown>) : {};
  return {
    id: typeof record.id === "string" ? record.id : "",
    label: typeof record.label === "string" ? record.label : undefined,
    expr: typeof record.expr === "string" ? record.expr : "",
  };
}

/** 参数面板的分支编辑器初始值：旧版单条件也显示为一条（id 为 true）分支，编辑即升级。 */
export function editableCases(params: Record<string, unknown> | undefined): ConditionCase[] {
  const cases = conditionCases(params);
  if (cases) return cases;
  if (isLegacyCondition(params)) return [{ id: "true", label: "真", expr: params?.expr as string }];
  return [];
}

/** condition 的全部出端口：分支端口 + 兜底；旧版写法为 true/false。 */
export function conditionPorts(params: Record<string, unknown> | undefined): PortDesc[] {
  if (isLegacyCondition(params)) {
    return [
      { id: "true", label: "真" },
      { id: "false", label: "假" },
    ];
  }
  const cases = conditionCases(params) ?? [];
  return [
    ...cases.map((c) => ({ id: c.id, label: c.label?.trim() || c.id })),
    { id: CONDITION_ELSE_PORT, label: "否则" },
  ];
}

/**
 * 分支表的前端预校验（对齐服务端 validate_condition）：非空数组、每项 id 非空无空白
 * 且唯一、不用保留名 in/else、expr 非空；旧版写法只认非空 expr。返回错误文案，合法为空。
 */
export function conditionCasesError(params: Record<string, unknown> | undefined): string | null {
  if (isLegacyCondition(params)) {
    return (params?.expr as string).trim() === "" ? "条件表达式不能为空" : null;
  }
  const cases = conditionCases(params);
  if (!cases) return params?.cases === undefined ? "缺少参数 分支" : "分支必须是数组";
  if (cases.length === 0) return "至少需要一条分支";
  const seen = new Set<string>();
  for (const [index, c] of cases.entries()) {
    const n = index + 1;
    const id = c.id;
    if (!id || /\s/.test(id) || new TextEncoder().encode(id).length > 64) {
      return `第 ${n} 条分支缺少合法的 id（非空、无空白、不超过 64 字节）`;
    }
    if (id === "in" || id === CONDITION_ELSE_PORT) {
      return `第 ${n} 条分支的 id 不能用保留名 ${id}`;
    }
    if (seen.has(id)) return `分支 id 重复：${id}`;
    seen.add(id);
    if (c.expr.trim() === "") return `分支 ${id} 缺少表达式`;
  }
  return null;
}
