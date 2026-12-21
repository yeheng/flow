import { jsonEqual } from "./diff";
import type { Definition, DefinitionEdge, DefinitionNode } from "../types";

export function parseRawDefinition(text: string): Definition {
  const document = JSON.parse(text);
  const value =
    document &&
    typeof document === "object" &&
    !Array.isArray(document) &&
    !("nodes" in document) &&
    "definition" in document
      ? document.definition
      : document;
  if (
    !value ||
    typeof value !== "object" ||
    Array.isArray(value) ||
    !Array.isArray(value.nodes) ||
    !Array.isArray(value.edges)
  ) {
    throw new Error("工作流须为包含 nodes 和 edges 数组的 JSON 对象");
  }
  for (const node of value.nodes) {
    if (
      !node ||
      typeof node.id !== "string" ||
      !node.id.trim() ||
      typeof node.type !== "string" ||
      !node.type.trim() ||
      (node.params !== undefined &&
        (!node.params || typeof node.params !== "object" || Array.isArray(node.params)))
    ) {
      throw new Error("每个节点须包含 id、type，params 须为对象");
    }
  }
  for (const edge of value.edges) {
    if (
      !edge ||
      typeof edge.from !== "string" ||
      typeof edge.to !== "string" ||
      (edge.port !== undefined && typeof edge.port !== "string")
    )
      throw new Error("每条连线需要 from 和 to");
  }
  return value as Definition;
}

export function responseText(output: unknown): string {
  if (typeof output === "string") return output;
  if (output && typeof output === "object") {
    const obj = output as Record<string, unknown>;
    for (const key of ["text", "stdout", "response", "answer", "result"]) {
      if (typeof obj[key] === "string") return obj[key];
    }
  }
  return JSON.stringify(output, null, 2) ?? "（空回复）";
}

function candidates(text: string) {
  return [
    text,
    ...Array.from(
      text.matchAll(/^ *```(?:json)?[ \t]*\r?\n([\s\S]*?)^ *```[ \t]*\r?$/gim),
      (m) => m[1],
    ),
  ];
}
export function extractDefinition(text: string) {
  for (const candidate of candidates(text)) {
    try {
      return JSON.stringify(parseRawDefinition(candidate), null, 2);
    } catch {
      /* Try the next block. */
    }
  }
  throw new Error("回复中没有完整的工作流 JSON");
}

const edgeId = (edge: DefinitionEdge) => JSON.stringify([edge.from, edge.port ?? null, edge.to]);
function indexed(d: Definition) {
  const nodes = new Map(d.nodes.map((n) => [n.id, n]));
  const edges = new Map(d.edges.map((e) => [edgeId(e), e]));
  if (nodes.size !== d.nodes.length || edges.size !== d.edges.length)
    throw new Error("节点 ID 或连线重复");
  return { nodes, edges };
}
function checkGraph(d: Definition) {
  const { nodes } = indexed(d);
  if (d.edges.some((e) => !nodes.has(e.from) || !nodes.has(e.to)))
    throw new Error("连线缺少端点，请同时选择相关节点和连线。");
  return d;
}

// The model can address only these fields. Never resolve arbitrary property paths.
export function assistantDefinition(base: string, text: string): string {
  for (const candidate of candidates(text)) {
    let doc;
    try {
      doc = JSON.parse(candidate);
    } catch {
      continue;
    }
    if (!Array.isArray(doc?.operations)) continue;
    const d = parseRawDefinition(base);
    const { nodes, edges } = indexed(d);
    for (const item of doc.operations) {
      const { op, id, key, value } = item ?? {};
      const n = nodes.get(id);
      if (op === "addNode" && value?.id && !nodes.has(value.id)) nodes.set(value.id, value);
      else if (op === "removeNode" && n) nodes.delete(id);
      else if (op === "addEdge" && value && !edges.has(edgeId(value)))
        edges.set(edgeId(value), value);
      else if (op === "removeEdge" && value && edges.delete(edgeId(value))) continue;
      else if (op === "rename" && n && typeof value === "string") n.name = value;
      else if (op === "setParam" && n && typeof key === "string" && key && value !== undefined)
        n.params = { ...n.params, [key]: value };
      else if (
        op === "removeParam" &&
        n &&
        typeof key === "string" &&
        n.params &&
        Object.prototype.hasOwnProperty.call(n.params, key)
      )
        delete n.params[key];
      else throw new Error("无效操作或目标不存在 · " + op);
    }
    d.nodes = Array.from(nodes.values());
    d.edges = Array.from(edges.values());
    return JSON.stringify(checkGraph(parseRawDefinition(JSON.stringify(d))));
  }
  return extractDefinition(text);
}

export interface DefinitionChange {
  path: string;
  before?: string;
  after?: string;
  permission: boolean;
  selected: boolean;
  apply: (d: Definition) => void;
}
function field(target: object, key: string, value: unknown) {
  if (value === undefined) Reflect.deleteProperty(target, key);
  else
    Object.defineProperty(target, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
}
export function definitionChanges(base: string, next: string): DefinitionChange[] {
  const a = parseRawDefinition(base),
    b = parseRawDefinition(next);
  const old = indexed(a),
    fresh = indexed(b);
  const changes: DefinitionChange[] = [];
  const segment = (s: string) => s.replace(/~/g, "~0").replace(/\//g, "~1");
  function add(
    path: string,
    before: unknown,
    after: unknown,
    apply: DefinitionChange["apply"],
    permission = false,
  ) {
    if (jsonEqual(before, after)) return;
    changes.push({
      path,
      before: JSON.stringify(before),
      after: JSON.stringify(after),
      apply,
      permission,
      selected: !permission,
    });
  }
  function keys<T extends object>(x: T, y: T) {
    return [...new Set([...Object.keys(x), ...Object.keys(y)])] as (keyof T & string)[];
  }
  for (const key of keys(a, b)) {
    if (key === "nodes" || key === "edges") continue;
    add("/" + segment(key), a[key], b[key], (d) => field(d, key, b[key]), key === "permissions");
  }
  for (const id of new Set([...old.nodes.keys(), ...fresh.nodes.keys()])) {
    const x = old.nodes.get(id),
      y = fresh.nodes.get(id);
    const path = "/nodes/" + segment(id);
    if (!x || !y) {
      add(
        path,
        x,
        y,
        (d) => {
          if (y) d.nodes.push(y);
          else d.nodes = d.nodes.filter((n) => n.id !== id);
        },
        !!(x?.permissions || y?.permissions),
      );
      continue;
    }
    const node = (d: Definition) => d.nodes.find((n) => n.id === id)!;
    for (const k of keys(x, y)) {
      if (k === "params") continue;
      add(path + "/" + segment(k), x[k], y[k], (d) => field(node(d), k, y[k]), k === "permissions");
    }
    const left = x.params ?? {},
      right = y.params ?? {};
    for (const key of keys(left, right)) {
      const get = (params: DefinitionNode["params"]) =>
        Object.prototype.hasOwnProperty.call(params, key) ? params[key] : undefined;
      add(path + "/params/" + segment(key), get(left), get(right), (d) =>
        field((node(d).params ??= {}), key, get(right)),
      );
    }
  }
  for (const key of new Set([...old.edges.keys(), ...fresh.edges.keys()])) {
    const x = old.edges.get(key),
      y = fresh.edges.get(key);
    add("/edges/" + segment(key), x, y, (d) => {
      if (x) d.edges = d.edges.filter((e) => edgeId(e) !== key);
      if (y) d.edges.push(y);
    });
  }
  return changes;
}
export function selectedDefinition(base: string, changes: DefinitionChange[]) {
  const d = parseRawDefinition(base);
  for (const change of changes) if (change.selected) change.apply(d);
  return JSON.stringify(checkGraph(d), null, 2);
}
