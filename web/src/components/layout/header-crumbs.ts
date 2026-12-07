export interface Crumb {
  label: string;
  to?: string;
}

const WORKFLOW_PAGES: Record<string, string> = {
  versions: "版本",
  triggers: "触发器",
  permissions: "权限",
  runs: "运行",
};

const SECTIONS: { prefix: string; label: string }[] = [
  { prefix: "/runs", label: "运行记录" },
  { prefix: "/agents", label: "Agent 节点" },
  { prefix: "/journal", label: "事件审计" },
  { prefix: "/settings", label: "设置" },
];

/** 顶栏只放祖先和当前页短名。列表页一层；工作流子页三层。 */
export function headerCrumbs(
  path: string,
  workflows: { workflow_id: string; name: string }[],
): Crumb[] {
  const normalized = path.length > 1 && path.endsWith("/") ? path.slice(0, -1) : path;
  if (normalized === "/" || normalized === "") return [{ label: "仪表盘" }];
  if (normalized === "/workflows") return [{ label: "工作流" }];

  const workflow = normalized.match(/^\/workflows\/([^/]+)(?:\/([^/]+))?$/);
  if (workflow) {
    const id = decodeURIComponent(workflow[1]);
    const name = workflows.find((item) => item.workflow_id === id)?.name || id;
    const page = WORKFLOW_PAGES[workflow[2] ?? ""];
    if (!page) return [{ label: "工作流", to: "/workflows" }, { label: name }];
    return [
      { label: "工作流", to: "/workflows" },
      { label: name, to: `/workflows/${id}` },
      { label: page },
    ];
  }

  const section = SECTIONS.find(
    (item) => normalized === item.prefix || normalized.startsWith(`${item.prefix}/`),
  );
  return section ? [{ label: section.label }] : [];
}
