import * as api from "../api/flow";
import { definitionToFlow, editor, flowToDefinition } from "./editor";
import { commit } from "./history";
import { parseRawDefinition } from "./raw-definition";

export function canvasSource(): string {
  return JSON.stringify(flowToDefinition(), null, 2);
}

// Both sources must still match when the RPC returns. A drag or an undo can
// change the canvas independently of the JSON being validated.
export async function applyDefinition(source: string, current: () => boolean): Promise<void> {
  const workflow = editor.workflowId;
  const base = canvasSource();
  const definition = parseRawDefinition(source);
  const result = await api.validateWorkflow(definition);
  if (workflow !== editor.workflowId || !current() || base !== canvasSource())
    throw new Error("工作流或草稿已更改，请重新检查修改。");
  if (!result.valid) {
    const missing = result.missing_secrets
      .map(({ node_id, name }) => node_id + " 缺少密钥 " + name)
      .join("；");
    throw new Error(missing || "工作流校验未通过");
  }
  const converted = definitionToFlow(definition);
  const { nodes: _nodes, edges: _edges, ...options } = definition;
  commit();
  editor.nodes = converted.nodes;
  editor.edges = converted.edges;
  editor.definitionOptions = options;
  editor.selectedNodeId = null;
}
