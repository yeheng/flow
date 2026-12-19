import type { Definition } from "../types";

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
      typeof node.type !== "string" ||
      (node.params !== undefined &&
        (!node.params || typeof node.params !== "object" || Array.isArray(node.params)))
    ) {
      throw new Error("每个节点须包含 id、type，params 须为对象");
    }
  }
  for (const edge of value.edges) {
    if (!edge || typeof edge.from !== "string" || typeof edge.to !== "string")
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

export function extractDefinition(text: string): string {
  const blocks = [...text.matchAll(/^ *```(?:json)?[ \t]*\r?\n([\s\S]*?)^ *```[ \t]*\r?$/gim)].map(
    (m) => m[1]!,
  );
  for (const candidate of [text, ...blocks]) {
    try {
      return JSON.stringify(parseRawDefinition(candidate), null, 2);
    } catch {
      /* Try next complete JSON block. */
    }
  }
  throw new Error("回复中没有完整的工作流 JSON，请让助手返回包含 nodes 和 edges 的完整定义");
}

export interface DefinitionChange {
  path: string;
  before?: string;
  after?: string;
}

// JSON Pointer keeps keys with dots and slashes unambiguous.
export function definitionChanges(base: string, next: string): DefinitionChange[] {
  const changes: DefinitionChange[] = [];
  function visit(a: unknown, b: unknown, path: string) {
    if (a === b) return;
    if (
      a &&
      b &&
      typeof a === "object" &&
      typeof b === "object" &&
      Array.isArray(a) === Array.isArray(b)
    ) {
      const left = new Map(Object.entries(a));
      const right = new Map(Object.entries(b));
      for (const key of new Set([...left.keys(), ...right.keys()])) {
        visit(
          left.get(key),
          right.get(key),
          path + "/" + key.replace(/~/g, "~0").replace(/\//g, "~1"),
        );
      }
    } else {
      changes.push({ path, before: JSON.stringify(a), after: JSON.stringify(b) });
    }
  }
  visit(parseRawDefinition(base), parseRawDefinition(next), "");
  return changes;
}
