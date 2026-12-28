# Flow Custom Node 设计评审

> 后续进展　七项发现已在工作区修复。下文保留修复前的评审基线。升级前请阅读[权限审核与旧授权处理](../features/custom-node-services.md#从旧部署继续运行)。

2026-12-20 · 分支 `v2` · 基线 `cb35e48` · 范围包括当前工作区的设置页。评审只新增本文，未修改运行逻辑。

## 决策摘要

**保留现有进程模型、共享目录库和发布机制。建议先修通用节点的执行约束与权限契约，再扩大第三方包接入。** 现状适合由管理员审核、与宿主互信的节点包。独立进程提供故障隔离，文件、命令和网络的实际访问仍受宿主账号和 OS 策略约束。应用层的能力声明无法替代操作系统隔离。

最值得保留的设计是将安装、授权、派发和运行时身份分开。当前主要问题出现在这些环节之间。同一个包可能已经加载，却无法按最小权限启用。即使普通运行成功，同版本回归也可能失败。

## 架构判断

| 环节 | 现有设计 | 评审判断 |
| --- | --- | --- |
| 包与目录 | [清单](../../crates/product/flow-config/src/custom_node_manifest.rs)声明类型、方法、表单、能力和服务角色。[Catalog](../../crates/custom-nodes/flow-custom-node-catalog/src/lib.rs#L209)统一扫描并处理冲突 | 保留单一发现规则。重复包 ID 全部禁用，不同包抢同一类型按既有占用和目录顺序处理。受管理安装会提前拒绝类型冲突 |
| 发布与升级 | [封存](../../crates/workflow/flow-backend/src/custom_node_bundle.rs#L55)、[操作回执和恢复](../../crates/workflow/flow-backend/src/custom_node_operation.rs#L482)、[运行排空](../../crates/workflow/flow-backend/src/custom_node_lifecycle.rs#L131)共同保护在途任务 | 设计较完整，覆盖未来子流程。保持整包发布摘要与运行授权身份的用途分离 |
| 执行 | [执行槽路由](../../crates/execution/flow-node-runtime/src/task.rs#L799)将 LLM、Harness Agent、通用 invoke 分流。[SDK](../../crates/custom-nodes/flow-custom-node-sdk/src/lib.rs)只负责传输与协议 | 保留专用适配器。LLM 有出站数据校验，Agent 有工具审批。应共享超时、协商和结果持久化约束 |
| 常驻服务 | [服务调用](../../crates/workflow/flow-backend/src/resident_service.rs#L400)校验实例、方法、载荷，限制并发并设 30 秒等待上限。[页面桥](../../web/src/components/ResidentServiceFrame.vue)使用隔离 iframe 和 MessageChannel | 保留独立服务角色。关闭页面与停止服务有不同语义。临时事件窗口不能充当持久业务状态，关键交互继续走 Journal |
| 远程部署 | [Agent 就绪检查](../../crates/workflow/flow-backend/src/execution/remote.rs#L394)核对发布代际与节点身份 | 适合支持跨主机锁和原子重命名的共享目录。发布完成与指定 Agent 可调度应继续分开表达。独立目录仍需单独分发 |

## 按影响排序的发现

P1 建议在扩大第三方接入前解决。P2 可跟随下一个兼容性版本。复现使用临时目录、独立 Journal、真实本地执行器和仓库 [Python Echo 示例](../../crates/custom-nodes/flow-custom-node-sdk/tests/fixtures/python/echo_node.py)的临时副本。测试流程为 start → echo → end。

### P1-1　通用节点的超时没有约束实际调用

**已复现。** Echo 收到调用后等待 450 ms，节点参数为 `timeout_ms=50`，运行仍返回 `succeeded`。若子进程持续无响应，执行器仍能发送心跳，任务可能长期占用执行槽，相关升级排空也会被拖住。

[通用 invoke](../../crates/execution/flow-node-runtime/src/task/custom_nodes.rs#L275)解析了超时，在第 323 行丢弃该值。[收包循环](../../crates/execution/flow-node-runtime/src/custom_node_session.rs#L275)持续等响应。[Master 的生命周期截止时间](../../crates/workflow/flow-backend/src/execution/dispatch.rs#L436)只为 Harness Agent 设置。远程空闲检查遇到心跳会重置。

**建议与验收**　由宿主明确管理调用预算，区分审批等待、握手与执行，支持取消和有界进程回收。已发出请求而无法确认副作用时应进入 `Uncertain`。用单槽执行器连续跑慢节点和正常节点，确认超时可释放槽位、无残留进程、无隐式重试。迁移时明确第三方同名参数的含义。

### P1-2　内置包自动授权需要独立的来源判断

**静态审查。** [产品启动](../../crates/product/flow-rpc/src/lib.rs#L280)将自动授予限定于受信分发包的设计意图写入注释。[自动授予](../../crates/workflow/flow-backend/src/journal_permissions.rs#L735)按内置 ID 查找当前身份，[解析函数](../../crates/workflow/flow-backend/src/custom_node_registry.rs#L414)优先返回显式部署的包。当前身份记录包含内容哈希和声明，未区分受信分发来源与用户安装来源。新哈希会进入自动授予判断，不能单靠包名证明分发来源。该判断仅涉及安装授予层，工作流和节点仍有单独裁决。

**建议与验收**　把自动授予限定于可验证的发行产物，显式部署且内容变化的包保持待审核。用发行原件、显式安装、升级、重启四类场景验证授权状态，保留已有人工决定。对历史记录先生成核对清单，避免静默改变运行中的授权。

### P1-3　声明的必需能力与握手结果没有统一校验

**已复现。** 临时 Echo 清单声明 `master-permit-v1`，示例握手返回空能力列表，完成显式安装授予后仍可在 `execute` 工作流成功运行。[协议要求](../protocol/wire.md#33-能力目录闭集)规定受管场景必须协商这一能力。[运行时](../../crates/execution/flow-node-runtime/src/custom_node_session.rs#L129)发出该能力，但返回时只按需检查 `BinaryBlocks`。内置 [LLM 清单](../../custom-nodes/llm/node/custom-node.toml#L28)也声明了该要求，[实现](../../custom-nodes/llm/node/src/main.rs#L171)仅返回二进制能力。

**建议与验收**　区分宿主预授权与节点反向请求这两种能力，明确每个角色的必需集合。先对齐 LLM、Harness、Playwright 和示例，再由 SDK 统一检查所需能力。测试缺少必需能力时在 invoke 前明确拒绝，已支持的内置节点正常运行，旧清单沿用明确的兼容路径。

### P1-4　受管节点无法表达“拒绝全部可选能力”

**已复现。** 两种清单都能被识别，一种声明空能力集，另一种只声明一项可选能力。管理员明确提交空的 `capability_ids`，两者均收到 `-32602 malformed plugin grant`。[授权构造](../../crates/workflow/flow-backend/src/journal_permissions.rs#L790)允许得到空集，[Journal 应用规则](../../crates/core/flow-domain/src/journal_state.rs#L1495)拒绝所有非 legacy 的空集。

**建议与验收**　区分未授权、已允许调用且无附加能力、已授予部分能力和旧包人工确认。缺失必需项或选中未知 ID 时应在命令层返回具体原因。拒绝所有可选项后仍能运行纯计算节点，重启重放后保持零附加能力。明确禁止把空集合解释为无限制。

### P2-1　通用节点成功结果无法用于同版本回归

**已复现。** 成功 Echo 的事件中有 `operation_authorized` 和 `node_completed`，缺少 `operation_outcome`。对同一版本调用 `run.regress`，节点失败并返回 `external operations are disabled in regression`。现有保护阻止了真实重调，普通运行的节点输出也正常保存。

[通用节点](../../crates/execution/flow-node-runtime/src/task/custom_nodes.rs#L191)只在非回归路径读取旧结果，且只接受内联值。[成功分支](../../crates/execution/flow-node-runtime/src/task/custom_nodes.rs#L324)保存输出后直接结束。[回归录制](../../crates/workflow/flow-backend/src/regression.rs#L86)只收录已经捕获的操作结果。[授权入口](../../crates/execution/flow-node-runtime/src/task.rs#L1464)在回归时拒绝真实操作。

**建议与验收**　沿用现有操作结果事件与持久化确认，按请求指纹匹配回归数据，兼容内联值及引用值。相同请求回归应成功且不启动插件，参数变化或旧基线缺少数据应给出具体原因。保持现有不确定操作的人工裁决规则。

### P2-2　合法 JSON 空值和缺失字段被混同

**已复现。** 示例明确返回 `{"output":null}` 后，运行进入 `awaiting_resume`，等待类型为 `uncertain`。[调用契约](../../crates/execution/flow-node-runtime/src/task/custom_nodes.rs#L180)允许任意 JSON，[取值分支](../../crates/execution/flow-node-runtime/src/task/custom_nodes.rs#L312)使用 `is_null()` 判断字段缺失。没有结果的正常业务动作也会触发人工排查。

**建议与验收**　用字段是否存在区分缺失和显式空值。覆盖缺失、`null`、`false`、`0`、空数组和空对象。真正缺失结果时保留当前保守处理。

### P2-3　安装到首次运行之间缺少授权操作入口

**静态审查。** [设置页](../../web/src/views/SettingsView.vue#L761)显示加载状态和原始 `grant_state`，该列表只提供卸载操作。管理员能看到待授权，但无法在此完成 [已有授权 RPC](../../crates/product/flow-rpc/src/journal_v2.rs#L1107) 的选择。服务角色与工作流节点的启用条件也不同。

**建议与验收**　分开展示“已加载”“待授权”“可调度”和“服务运行中”。为管理员提供能力审核，展示必需项、可选项、内容变化和旧包提示。只提供服务的包单独展示启动条件。验收以管理员从安装第三方 Echo 到首次成功执行全程无需手写 RPC 为准。

## 建议实施顺序

1. **先保障执行槽可回收**。补超时和取消测试，并在同一轮明确空值响应契约。
2. **再统一授权与兼容规则**。先对齐内置适配器和 SDK，再落实来源判断、握手要求与空授权语义。把兼容测试作为发布条件。
3. **补齐回归和管理员流程**。实现结果录制、回归指纹核验和设置页审核入口，用一个第三方示例贯穿安装、执行、回归、升级和卸载。

本轮没有证据要求拆分控制面、重写 SDK 或引入新的节点分发服务。若未来要接入不受信任的第三方代码，应另行明确 OS 隔离、资源配额和制品来源要求。

## 验证记录

| 检查范围 | 通过数 |
| --- | ---: |
| Catalog 与 SDK，包括 Python 互操作 | 34 |
| 安装、崩溃恢复、在途 Run 排空 | 4 |
| Runtime 自定义节点相关单测 | 13 |
| 常驻服务相关单测 | 4 |
| 本机清单派发和动态类型端到端 | 2 |
| 远程部署换代端到端 | 1 |
| **合计** | **58** |

以上均为仓库已有定向测试。临时复现单独执行，未计入 58 项，也未写入仓库测试集。可用以下命令复跑已有检查。

```sh
cargo build --offline --locked -p flow-llm-node -p flow-cli -p flow-rpc -p flow-agent -p flow-node-runtime -p flow-harness-node --bins
cargo test --offline --locked -p flow-custom-node-catalog -p flow-custom-node-sdk
cargo test --offline --locked -p flow-backend --test plugin_lifecycle --test plugin_crash_recovery --test plugin_run_drain
cargo test --offline --locked -p flow-node-runtime --lib custom_node
cargo test --offline --locked -p flow-backend --lib resident_service
cargo test --offline --locked -p flow-e2e --test plugin_manifest_dispatch --test plugin_node_type_e2e
cargo test --offline --locked -p flow-remote-e2e --test plugin_deploy_rotation
```

未做全仓回归、跨机器共享文件系统故障测试、桌面原生窗口验收或长时间压力测试。来源判断和设置页结论来自代码审查。本次没有实施修复。
