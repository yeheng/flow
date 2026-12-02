import { afterEach, describe, expect, it } from "vitest";
import { mount, flushPromises } from "@vue/test-utils";
import { defineComponent, h } from "vue";
import ConfigDrawer from "./ConfigDrawer.vue";
import { SidebarProvider } from "@/components/ui/sidebar";
import { applyTheme, themeChoice } from "./theme";

afterEach(() => {
  document.body.innerHTML = "";
  applyTheme("system");
});

/** 抽屉挂在 body 上（DialogPortal），所以要从 document 里找。 */
function openDrawer() {
  const w = mount(
    defineComponent({
      setup: () => () => h(SidebarProvider, () => h(ConfigDrawer)),
    }),
    { attachTo: document.body },
  );
  const trigger = w.get("button[aria-label='打开主题设置']");
  return { w, trigger };
}

describe("ConfigDrawer：主题入口合并为一个按钮", () => {
  it("触发器只有一个，点了从右侧展开主题抽屉", async () => {
    const { w, trigger } = openDrawer();
    expect(w.findAll("button[aria-label='打开主题设置']")).toHaveLength(1);
    // 合并后的按钮直接是主题图标（没有独立的齿轮设置按钮）。
    expect(w.findAll("button[aria-label='切换主题']")).toHaveLength(0);

    await trigger.trigger("click");
    await flushPromises();
    const content = document.querySelector("[data-slot='sheet-content']");
    expect(content).not.toBeNull();
    expect(content?.className).toContain("right-0");
    expect(content?.textContent).toContain("主题");
    w.unmount();
  });

  it("抽屉里的主题选项仍然生效", async () => {
    const { w, trigger } = openDrawer();
    await trigger.trigger("click");
    await flushPromises();
    const dark = document.querySelector("button[aria-label='深色']") as HTMLElement;
    expect(dark).not.toBeNull();
    dark.click();
    await flushPromises();
    expect(themeChoice.value).toBe("dark");
    expect(document.documentElement.classList.contains("dark")).toBe(true);
    w.unmount();
  });
});
