import { openOverlay, topOverlay } from "../../state/overlays";

export interface CommandItem {
  id: string;
  title: string;
  to: string;
  group: "页面" | "工作流";
}

const PAGES: CommandItem[] = [
  { id: "dashboard", title: "仪表盘", to: "/", group: "页面" },
  { id: "workflows", title: "工作流", to: "/workflows", group: "页面" },
  { id: "agents", title: "Agent 节点", to: "/agents", group: "页面" },
  { id: "runs", title: "运行记录", to: "/runs", group: "页面" },
  { id: "journal", title: "事件审计", to: "/journal", group: "页面" },
  { id: "settings", title: "设置", to: "/settings", group: "页面" },
];

export function commandItems(
  workflows: { workflow_id: string; name: string }[],
  query: string,
): CommandItem[] {
  const q = query.trim().toLowerCase();
  const pages = PAGES.filter((item) => !q || item.title.toLowerCase().includes(q));
  const flows = workflows
    .filter(
      (item) =>
        !q ||
        item.name.toLowerCase().includes(q) ||
        item.workflow_id.toLowerCase().includes(q),
    )
    .map((item) => ({
      id: `workflow:${item.workflow_id}`,
      title: item.name || item.workflow_id,
      to: `/workflows/${item.workflow_id}`,
      group: "工作流" as const,
    }));
  return [...pages, ...flows];
}

export function isCommandShortcut(event: KeyboardEvent): boolean {
  return (event.metaKey || event.ctrlKey) && !event.altKey && !event.shiftKey && event.key.toLowerCase() === "k";
}

/** 其他弹层、输入框和 Monaco 里不抢 ⌘K。命令面板自己开着时允许再按一次关掉。 */
export function commandShortcutIgnored(target: EventTarget | null, overlayKind: string | null): boolean {
  if (overlayKind && overlayKind !== "command") return true;
  if (overlayKind === "command") return false;
  return (
    target instanceof Element &&
    target.closest("input, textarea, select, [contenteditable], .monaco-editor") !== null
  );
}

export function openCommandMenu(): void {
  if (topOverlay.value?.kind === "command") {
    topOverlay.value.close();
    return;
  }
  if (topOverlay.value) return;
  openOverlay("command", null);
}
