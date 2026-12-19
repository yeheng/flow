import { flushPromises, shallowMount } from "@vue/test-utils";
import { expect, it, vi } from "vitest";
import EditorView from "./EditorView.vue";
import WorkflowAssistant from "../components/WorkflowAssistant.vue";
import { resetHistory, undo } from "../state/history";
import RawWorkflowEditor from "../components/RawWorkflowEditor.vue";
import AppButton from "../components/AppButton.vue";
import { editor } from "../state/editor";
import * as api from "../api/flow";

vi.mock("vue-router", () => ({
  useRoute: () => ({ params: { id: "raw-save" }, query: {} }),
  useRouter: () => ({}),
  onBeforeRouteLeave: vi.fn(),
  onBeforeRouteUpdate: vi.fn(),
}));
vi.mock("../api/flow", () => ({
  listSecrets: vi.fn(),
  listWorkflows: vi.fn(),
  updateWorkflow: vi.fn(),
  validateWorkflow: vi.fn(),
}));
vi.mock("../components/CodeEditor.vue", () => ({
  default: {
    props: ["modelValue"],
    emits: ["update:modelValue"],
    template:
      '<textarea :value="modelValue" @input="$emit(\'update:modelValue\', $event.target.value)" />',
  },
}));

it.each(["toolbar", "shortcut"])("saves a pending Raw JSON draft through the %s", async (entry) => {
  vi.clearAllMocks();
  editor.workflowId = "raw-save";
  editor.version = 0;
  editor.nodes = [];
  editor.edges = [];
  editor.definitionOptions = {};
  editor.nodeTypes = ["start", "end"].map((type) => ({
    type,
    label: type,
    category: "control",
    params_schema: { type: "object" },
    ports: type === "start" ? [{ id: "out", label: "out" }] : [{ id: "in", label: "in" }],
  }));
  vi.mocked(api.listWorkflows).mockResolvedValue([]);
  vi.mocked(api.listSecrets).mockResolvedValue([]);
  vi.mocked(api.validateWorkflow).mockResolvedValue({ valid: true, missing_secrets: [] });
  vi.mocked(api.updateWorkflow).mockResolvedValue(1);

  const w = shallowMount(EditorView, {
    global: { stubs: { RawWorkflowEditor, AppButton, CodeEditor: false, RouterLink: true } },
  });
  try {
    await w
      .findAll("button")
      .find((button) => button.text() === "Raw JSON")!
      .trigger("click");
    await flushPromises();
    const definition = {
      nodes: [
        { id: "start", type: "start", name: "Raw edit" },
        { id: "end", type: "end" },
      ],
      edges: [{ from: "start", to: "end" }],
    };
    await w.get(".json-pane textarea").setValue(JSON.stringify(definition));
    if (entry === "toolbar") {
      const button = w.get('button[title="保存 (⌘S)"]');
      expect(button.attributes("disabled")).toBeUndefined();
      await button.trigger("click");
    } else {
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "s", metaKey: true }));
    }
    await flushPromises();
    expect(api.validateWorkflow).toHaveBeenCalledWith(definition);
    expect(api.updateWorkflow).toHaveBeenCalledWith(
      "raw-save",
      expect.objectContaining({
        nodes: expect.arrayContaining([expect.objectContaining({ id: "start", name: "Raw edit" })]),
      }),
    );
    expect(editor.version).toBe(1);
  } finally {
    w.unmount();
  }
});

it("checks the assistant base, validates on the canvas, and stages JSON edits separately", async () => {
  editor.workflowId = "raw-save";
  editor.nodes = [];
  editor.edges = [];
  editor.definitionOptions = {};
  resetHistory();
  vi.mocked(api.listWorkflows).mockResolvedValue([]);
  vi.mocked(api.listSecrets).mockResolvedValue([]);
  vi.mocked(api.validateWorkflow).mockResolvedValue({ valid: true, missing_secrets: [] });
  const w = shallowMount(EditorView, {
    global: { stubs: { RawWorkflowEditor, AppButton, CodeEditor: false, RouterLink: true } },
  });
  try {
    const assistant = w.getComponent(WorkflowAssistant);
    const source = assistant.props("source");
    const accept = assistant.props("accept");
    const base = source();
    const next = JSON.stringify({ ...JSON.parse(base), semantics: 2 });
    await accept(base, next);
    expect(editor.definitionOptions.semantics).toBe(2);
    await expect(accept(base, next)).rejects.toThrow("工作流已更改");
    undo();
    expect(source()).toBe(base);
    vi.mocked(api.validateWorkflow).mockResolvedValueOnce({ valid: false, missing_secrets: [] });
    await expect(accept(base, next)).rejects.toThrow("校验未通过");
    expect(source()).toBe(base);
    await w
      .findAll("button")
      .find((b) => b.text() === "Raw JSON")!
      .trigger("click");
    await flushPromises();
    await accept(base, next);
    expect((w.get(".json-pane textarea").element as HTMLTextAreaElement).value).toBe(next);
    expect(editor.definitionOptions).toEqual({});
  } finally {
    w.unmount();
  }
});
