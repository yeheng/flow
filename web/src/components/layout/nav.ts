import type { Component } from "vue";
import { LayoutDashboard, ScrollText, Settings, ListTree, Workflow, Server } from "@lucide/vue";

export interface NavLinkItem {
  title: string;
  url: string;
  icon?: Component;
  badge?: string;
}

export interface NavItem {
  title: string;
  url?: string;
  icon?: Component;
  badge?: string;
  items?: NavLinkItem[];
}

export interface NavGroupData {
  title: string;
  items: NavItem[];
}

/** 两组跟着对象走：工作是日常入口，记录与系统是事后和配置。 */
export const navGroups: NavGroupData[] = [
  {
    title: "工作",
    items: [
      { title: "仪表盘", url: "/", icon: LayoutDashboard },
      { title: "工作流", url: "/workflows", icon: Workflow },
      { title: "Agent 节点", url: "/agents", icon: Server },
    ],
  },
  {
    title: "记录与系统",
    items: [
      { title: "运行记录", url: "/runs", icon: ListTree },
      { title: "事件审计", url: "/journal", icon: ScrollText },
      { title: "设置", url: "/settings", icon: Settings },
    ],
  },
];

/** `/` 精确命中，其余按路径前缀。 */
export function navActive(path: string, url: string): boolean {
  return url === "/" ? path === "/" : path === url || path.startsWith(`${url}/`);
}
