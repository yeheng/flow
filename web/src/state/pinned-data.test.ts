import { afterEach, expect, it } from "vitest";
import { pinOutput, clearPins, unpin, pinned } from "./pinned-data";
afterEach(clearPins);
it("detaches debugger samples and respects condition branches and node types", () => {
  const data = { amount: 9 };
  pinOutput("n", { type: "condition", origin: "sample", branch: "yes", data });
  data.amount = 10;
  expect(pinned("n", "condition", "yes")?.data).toEqual({ amount: 9 });
  expect(pinned("n", "condition", "no")).toBeUndefined();
  expect(pinned("n", "script")).toBeUndefined();
  unpin("n");
  expect(pinned("n", "condition")).toBeUndefined();
});
it("keeps a bounded session cache", () => {
  expect(() =>
    pinOutput("n", { type: "script", origin: "sample", data: "x".repeat(262145) }),
  ).toThrow();
  pinOutput("n", { type: "script", origin: "sample", data: null });
  clearPins();
  expect(pinned("n", "script")).toBeUndefined();
});
