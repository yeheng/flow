import { describe, expect, it } from "vitest";
import { mount } from "@vue/test-utils";
import DataTable from "./DataTable.vue";

describe("DataTable", () => {
  it("表格外框只用 table-shell，避免和 data-table 叠两层边框", () => {
    const w = mount(DataTable, {
      props: { tableLabel: "示例", total: 1 },
      slots: {
        head: "<tr><th>名</th></tr>",
        default: "<tr><td>甲</td></tr>",
      },
    });
    const table = w.get("table.data-table");
    expect(table.attributes("aria-label")).toBe("示例");
    const shell = table.element.parentElement;
    expect(shell?.classList.contains("table-shell")).toBe(true);
    expect(shell?.classList.contains("border")).toBe(false);
  });
});
