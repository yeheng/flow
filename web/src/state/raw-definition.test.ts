import { expect, it } from "vitest";
import { extractDefinition, parseRawDefinition, responseText } from "./raw-definition";
it("rejects invalid document shapes", () => {
  for (const text of [
    "null",
    "[]",
    "{}",
    '{"nodes":[null],"edges":[]}',
    '{"nodes":[{"id":"a","type":"script","params":[]}],"edges":[]}',
  ])
    expect(() => parseRawDefinition(text)).toThrow();
});
it("extracts complete JSON from explanations without executing content", () => {
  const json = '{"nodes":[],"edges":[],"permissions":{"version":1,"mode":"bypass","allow":[]}}';
  expect(JSON.parse(extractDefinition(`说明\n\`\`\`json\n${json}\n\`\`\``))).toEqual(
    JSON.parse(json),
  );
  expect(() => extractDefinition('```json\n{"nodes":[]}\n```')).toThrow();
  expect(responseText({ stdout: "hello" })).toBe("hello");
});

it("keeps Markdown fences inside a prompt intact", () => {
  const workflow = {
    nodes: [{ id: "ai", type: "harness", params: { prompt: "输出 ```json\n{}\n```" } }],
    edges: [],
  };
  const json = JSON.stringify(workflow);
  expect(JSON.parse(extractDefinition("说明\n```json\n" + json + "\n```"))).toEqual(workflow);
  expect(() => parseRawDefinition('{"nodes":[],"edges":[null]}')).toThrow();
});
