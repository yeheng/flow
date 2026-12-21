import { expect, it } from "vitest";
import { contextFor, assistantPrompt, assistantWorkflow, diagnose } from "./assistant";
import { definitionChanges, assistantDefinition, selectedDefinition } from "./raw-definition";
import type { Timeline, HarnessAgentConfig } from "../types";
const graph = {
  nodes: [
    { id: "start", type: "start" },
    {
      id: "task",
      type: "script",
      params: { code: "private body", api_key: "KEY_NAME", timeout_ms: 2000 },
    },
    { id: "end", type: "end" },
  ],
  edges: [
    { from: "start", to: "task" },
    { from: "task", to: "end" },
  ],
};
const base = JSON.stringify(graph);
function operations(...operations: unknown[]) {
  return assistantDefinition(base, JSON.stringify({ operations }));
}
it("compares IDs, ignoring array reordering and preserving unselected param values", () => {
  const next = JSON.stringify({
    ...graph,
    nodes: [...graph.nodes].reverse().concat([{ id: "one", type: "script" }]),
    edges: [...graph.edges].reverse(),
  });
  expect(definitionChanges(base, next).map((c) => c.path)).toEqual(["/nodes/one"]);
  const changes = definitionChanges(
    base,
    operations(
      { op: "rename", id: "task", value: "new" },
      { op: "setParam", id: "task", key: "timeout_ms", value: 4000 },
    ),
  );
  changes.find((c) => c.path.endsWith("/name"))!.selected = false;
  const merged = JSON.parse(selectedDefinition(base, changes));
  expect(merged.nodes[1]).toEqual({
    ...graph.nodes[1],
    params: { ...graph.nodes[1].params, timeout_ms: 4000 },
  });
});
it("requires explicit approval for permission changes and rejects dangling edges", () => {
  const changes = definitionChanges(
    base,
    JSON.stringify({ ...graph, permissions: { mode: "bypass", version: 1, allow: [] } }),
  );
  expect(changes[0]).toMatchObject({ permission: true, selected: false });
  expect(JSON.parse(selectedDefinition(base, changes))).toEqual(graph);
  const patched = operations(
    { op: "removeEdge", value: graph.edges[0] },
    { op: "removeEdge", value: graph.edges[1] },
    { op: "removeNode", id: "task" },
    { op: "addEdge", value: { from: "start", to: "end" } },
  );
  const changes2 = definitionChanges(base, patched);
  expect(JSON.parse(selectedDefinition(base, changes2)).nodes).toHaveLength(2);
  changes2.find((c) => c.before?.includes('"from":"task"'))!.selected = false;
  expect(() => selectedDefinition(base, changes2)).toThrow("端点");
  expect(() => operations({ op: "rename", id: "missing", value: "bad" })).toThrow();
  expect(() => operations({ op: "addNode", value: graph.nodes[1] })).toThrow();
});
it("limits transmitted context and compares failed nodes without payloads", () => {
  const current = {
    workflow_version: 3,
    status: "failed",
    nodes: [
      {
        id: "task",
        type: "script",
        state: "failed",
        attempts: 2,
        error: "timeout private error",
        input: "private input",
        output: "private output",
        duration_ms: 900,
      },
    ],
  } as Timeline;
  const result = diagnose(current, {
    ...current,
    workflow_version: 2,
    nodes: [{ ...current.nodes[0], duration_ms: 400 }],
  });
  expect(result.nodes[0]).toMatchObject({ reason: "超时", previousMs: 400 });
  const context = contextFor(base, "start");
  expect(context).not.toContain('"end"');
  const prompt = assistantPrompt(context, ["private old", "a", "b", "c"], JSON.stringify(result));
  expect(prompt).not.toMatch(/private|KEY_NAME/);
  expect(() => assistantWorkflow({ base_url: null } as HarnessAgentConfig, "key")).toThrow();
});
