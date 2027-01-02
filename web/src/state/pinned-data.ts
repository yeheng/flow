// Only redacted debugger outputs enter this session-local map. No persistence or definition writes.
import { shallowReactive } from "vue";
interface Pin {
  type: string;
  data: unknown;
  branch?: string | null;
  origin: string;
}
const pins = shallowReactive(new Map<string, Pin>());
export function clearPins() {
  pins.clear();
}
export function unpin(id: string) {
  pins.delete(id);
}
export function pinOutput(id: string, pin: Pin) {
  const raw = JSON.stringify(pin);
  if (raw.length > 256 * 1024 || (!pins.has(id) && pins.size >= 32))
    throw Error("固定数据最多 32 个节点，每个最多 256K 字符");
  pins.set(id, JSON.parse(raw));
}
export function pinned(id: string, type: string, port?: string) {
  const pin = pins.get(id);
  if (!pin || type !== pin.type || (port && pin.branch !== port)) return;
  return pin;
}
