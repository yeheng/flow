import type { Definition, DefinitionEdge } from "../types";

export interface FieldChange {
  /** 工作流或节点字段，参数用 params.<key> */
  field: string;
  from: unknown;
  to: unknown;
}

export interface NodeChange {
  id: string;
  changes: FieldChange[];
}

export interface DefinitionDiff {
  workflowChanges: FieldChange[];
  /** 节点 id 列表（b 相对 a） */
  nodesAdded: string[];
  nodesRemoved: string[];
  nodesChanged: NodeChange[];
  edgesAdded: DefinitionEdge[];
  edgesRemoved: DefinitionEdge[];
}

export function edgeId(edge: DefinitionEdge): string {
  return JSON.stringify([edge.from, edge.port ?? null, edge.to]);
}

/** JSON 值深比较（键序无关） */
export function jsonEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const ka = Object.keys(a as object);
  const kb = Object.keys(b as object);
  if (ka.length !== kb.length) return false;
  return ka.every((k) =>
    jsonEqual((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]),
  );
}

function changedFields(a: Record<string, unknown>, b: Record<string, unknown>, prefix = "") {
  const changes: FieldChange[] = [];
  for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
    const from = Object.prototype.hasOwnProperty.call(a, key) ? a[key] : undefined;
    const to = Object.prototype.hasOwnProperty.call(b, key) ? b[key] : undefined;
    if (!jsonEqual(from, to)) changes.push({ field: prefix + key, from, to });
  }
  return changes;
}

/** 节点按 id 配对，忽略画布坐标。 */
export function diffDefinitions(a: Definition, b: Definition): DefinitionDiff {
  const { nodes: aNodes, edges: aEdges, ...aOptions } = a;
  const { nodes: bNodes, edges: bEdges, ...bOptions } = b;
  const workflowChanges = changedFields(aOptions, bOptions);
  const oldNodes = new Map(aNodes.map((n) => [n.id, n]));
  const newIds = new Set(bNodes.map((n) => n.id));

  const nodesAdded = bNodes.filter((n) => !oldNodes.has(n.id)).map((n) => n.id);
  const nodesRemoved = aNodes.filter((n) => !newIds.has(n.id)).map((n) => n.id);

  const nodesChanged: NodeChange[] = [];
  for (const bn of bNodes) {
    const an = oldNodes.get(bn.id);
    if (!an) continue;
    const { position: _a, params: aParams, ...aFields } = an;
    const { position: _b, params: bParams, ...bFields } = bn;
    aFields.name ??= "";
    bFields.name ??= "";
    const changes = changedFields(aFields, bFields).concat(
      changedFields(aParams ?? {}, bParams ?? {}, "params."),
    );
    if (changes.length > 0) nodesChanged.push({ id: bn.id, changes });
  }

  const oldEdges = new Set(aEdges.map(edgeId));
  const newEdges = new Set(bEdges.map(edgeId));
  const edgesAdded = bEdges.filter((e) => !oldEdges.has(edgeId(e)));
  const edgesRemoved = aEdges.filter((e) => !newEdges.has(edgeId(e)));

  return { workflowChanges, nodesAdded, nodesRemoved, nodesChanged, edgesAdded, edgesRemoved };
}

/** diff 是否为空（两个版本内容一致） */
export function isEmptyDiff(d: DefinitionDiff): boolean {
  return (
    d.workflowChanges.length === 0 &&
    d.nodesAdded.length === 0 &&
    d.nodesRemoved.length === 0 &&
    d.nodesChanged.length === 0 &&
    d.edgesAdded.length === 0 &&
    d.edgesRemoved.length === 0
  );
}
