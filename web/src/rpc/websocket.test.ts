import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { RpcError } from "./errors";
import { DEFAULT_CALL_TIMEOUT_MS, WebSocketClient } from "./websocket";

type Handler = ((ev: { data: string }) => void) | null;

class MockWebSocket {
  static OPEN = 1;
  static CLOSED = 3;
  static instances: MockWebSocket[] = [];

  readyState = 0;
  sent: string[] = [];
  onopen: (() => void) | null = null;
  onmessage: Handler = null;
  onclose: (() => void) | null = null;
  onerror: ((ev: unknown) => void) | null = null;

  constructor(public url: string) {
    MockWebSocket.instances.push(this);
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(): void {
    this.readyState = MockWebSocket.CLOSED;
    this.onclose?.();
  }

  open(): void {
    this.readyState = MockWebSocket.OPEN;
    this.onopen?.();
  }

  receiveRaw(raw: string): void {
    this.onmessage?.({ data: raw });
  }

  receive(msg: unknown): void {
    this.receiveRaw(JSON.stringify(msg));
  }

  lastSent(): { id: number; method: string; params: unknown } {
    return JSON.parse(this.sent[this.sent.length - 1]);
  }
}

function freshClient(): WebSocketClient {
  MockWebSocket.instances = [];
  return new WebSocketClient("ws://test/rpc");
}

describe("WebSocketClient.call：超时上界与畸形帧可观测", () => {
  beforeEach(() => {
    vi.stubGlobal("WebSocket", MockWebSocket);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("服务端连接活着但不回：call 在超时点 reject，不再挂到断开", async () => {
    const client = freshClient();
    vi.useFakeTimers();
    const started = Date.now();
    const p = client.call("workflow.list", {}, 60);
    const rejection = expect(p).rejects.toThrow(/超时/);
    const settled = vi.fn();
    void p.then(settled, settled);
    const ws = MockWebSocket.instances[0];
    ws.open();
    await vi.advanceTimersByTimeAsync(59);
    expect(ws.sent).toHaveLength(1);
    expect(settled).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(settled).toHaveBeenCalledOnce();
    await rejection;
    expect(Date.now() - started).toBeLessThan(DEFAULT_CALL_TIMEOUT_MS);
    await expect(p).rejects.toBeInstanceOf(RpcError);
    // 超时后清理 pending：迟到的响应被忽略，不再触发 resolve。
    ws.receive({ jsonrpc: "2.0", id: ws.lastSent().id, result: { ok: true } });
    client.close();
  });

  it("连接始终未建立：call 同样在超时点有界", async () => {
    const client = freshClient();
    const p = client.call("workflow.list", {}, 60);
    await expect(p).rejects.toThrow(/超时/);
    client.close();
  });

  it("正常响应在超时前 resolve", async () => {
    const client = freshClient();
    const p = client.call<{ workflows: unknown[] }>("workflow.list", {}, 5_000);
    const ws = MockWebSocket.instances[0];
    ws.open();
    await vi.waitFor(() => expect(ws.sent).toHaveLength(1));
    ws.receive({ jsonrpc: "2.0", id: ws.lastSent().id, result: { workflows: [] } });
    await expect(p).resolves.toEqual({ workflows: [] });
    client.close();
  });

  it("畸形帧触发 warn（带原始帧片段），不静默丢弃", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const client = freshClient();
    const p = client.call("workflow.list", {}, 5_000);
    const ws = MockWebSocket.instances[0];
    ws.open();
    ws.receiveRaw("{not json");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0][1])).toContain("{not json");
    client.close();
    await expect(p).rejects.toThrow();
  });
});

for (const connect of [false, true]) {
  it(`subscription times out when ${connect ? "ACK" : "connection"} stays silent`, async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", MockWebSocket);
    const client = freshClient();
    try {
      const pending = client.subscribe("run.subscribe", {}, () => {});
      const rejection = expect(pending).rejects.toThrow(/订阅超时/);
      if (connect) {
        MockWebSocket.instances[0]!.open();
        await Promise.resolve();
        expect(MockWebSocket.instances[0]!.sent).toHaveLength(1);
      }
      await vi.advanceTimersByTimeAsync(DEFAULT_CALL_TIMEOUT_MS);
      await rejection;
    } finally {
      client.close();
      vi.useRealTimers();
      vi.unstubAllGlobals();
    }
  });
}

it("subscribes once before opening and re-establishes after reconnect", async () => {
  vi.useFakeTimers();
  vi.stubGlobal("WebSocket", MockWebSocket);
  const client = freshClient();
  try {
    const events = vi.fn();
    const pending = client.subscribe("run.subscribe", {}, events);
    const first = MockWebSocket.instances[0]!;
    first.open();
    await Promise.resolve();
    expect(first.sent).toHaveLength(1);
    first.receive({ jsonrpc: "2.0", id: first.lastSent().id, result: "old" });
    const unsubscribe = await pending;
    first.close();
    await vi.advanceTimersByTimeAsync(500);
    const second = MockWebSocket.instances[1]!;
    second.open();
    await Promise.resolve();
    expect(second.sent).toHaveLength(1);
    second.receive({ jsonrpc: "2.0", id: second.lastSent().id, result: "new" });
    second.receive({ jsonrpc: "2.0", method: "run.event", params: { subscription: "new", result: { ok: true } } });
    expect(events).toHaveBeenCalledWith({ ok: true });
    const closing = unsubscribe();
    await Promise.resolve();
    second.receive({ jsonrpc: "2.0", id: second.lastSent().id, result: true });
    await closing;
  } finally {
    client.close();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  }
});

it.each(["cancel", "expired", "before-send"])("resumes service cursor and handles %s", async (mode) => {
  vi.useFakeTimers();
  vi.stubGlobal("WebSocket", MockWebSocket);
  const client = freshClient();
  try {
    const onEvent = vi.fn();
    const pending = client.subscribe("services.subscribe", { after: "0" }, onEvent);
    const first = MockWebSocket.instances[0]!;
    first.open();
    await Promise.resolve();
    first.receive({ id: first.lastSent().id, result: "old" });
    const stop = await pending;
    const sequence = "9007199254740993";
    first.receive({ method: "services.event", params: { subscription: "old", result: { sequence } } });
    first.close();
    await vi.advanceTimersByTimeAsync(500);
    const second = MockWebSocket.instances[1]!;
    second.open();
    if (mode === "before-send") {
      await stop();
      expect(second.sent).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(DEFAULT_CALL_TIMEOUT_MS);
      expect(client.connected.value).toBe(true);
      return;
    }
    await Promise.resolve();
    const { id, params } = second.lastSent();
    expect(params).toEqual({ after: sequence });
    if (mode === "expired") {
      second.receive({ id, error: { code: -32602, message: "resync_required" } });
      await vi.advanceTimersByTimeAsync(0);
      expect(onEvent).toHaveBeenLastCalledWith({ type: "resync_required" });
    } else {
      await stop();
      second.receive({ id, result: "late" });
      await Promise.resolve();
      expect(second.lastSent()).toMatchObject({ method: "services.unsubscribe", params: ["late"] });
      second.receive({ id: second.lastSent().id, result: true });
    }
  } finally {
    client.close();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  }
});
