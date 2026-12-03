/**
 * 出端口推导：类型级 ports 元数据 + 按节点参数推导的 condition 分支端口。
 * 独立成模块（不依赖 editor 状态），validation / 画布 / 连线规则共用，避免循环引用。
 */
import type { NodeTypeDesc, PortDesc } from "../types";
import { conditionPorts } from "./condition";

/** 出端口（source）；协议约定 id 为 "in" 的是入端口，其余都是出端口 */
export function sourcePortsOf(desc: NodeTypeDesc): PortDesc[] {
  return desc.ports.filter((p) => p.id !== "in");
}

/**
 * 节点实际可用的出端口：condition 按自身分支参数推导（分支 id + 兜底 else，
 * 旧版单条件为 true/false），其余类型由 ports 元数据决定。
 * 分支参数不合法时至少留出兜底端口，画布不至于无法连线；错误由预校验标红。
 */
export function nodeSourcePorts(data: {
  nodeType: NodeTypeDesc;
  params: Record<string, unknown>;
}): PortDesc[] {
  if (data.nodeType.type === "condition") {
    return conditionPorts(data.params);
  }
  return sourcePortsOf(data.nodeType);
}
