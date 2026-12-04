//! 工作流定义模型：节点类型词汇表、图结构、参数校验与邻接索引。
//!
//! 本模块是「定义面」的唯一权威：节点有哪些类型、每种类型有哪些参数、
//! 什么样的图算合法，全部在这里定义。前端拖拽面板与引擎共用这份定义，
//! 后端校验与 RPC 能力清单也共用同一份。
//!
//! 它守护的核心不变量有两条：
//! ① **单一来源**——`NODE_TYPE_TABLE` 派生 `as_str` / `parse` / `ALL` /
//!    `descriptor` / `has_side_effect`；分开手写时漏改的那几处不会编译
//!    报错，只在运行期表现为「类型不认识」或面板少一项。
//! ② **不可变版本快照**——`Definition` 是落库的版本内容，序列化字节
//!    决定 checksum 与版本复用，所以缓存（邻接索引）绝不进入序列化。
//!
//! 不这样做的代价：定义能画出来、能存进去，却直到执行期才失败；而失败
//! 点与画布对不上，排查时无法判断是「画错了」还是「引擎不认」。
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{LazyLock, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 节点类型。前端拖拽面板与引擎共用这一份定义。
///
/// 变体清单的唯一权威是下方的 `NODE_TYPE_TABLE`；本枚举只声明形状。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeType {
    /// 入口节点：有且只有一个，无入边。
    Start,
    /// 收口节点：输出计入 run 输出，无出边。
    End,
    /// QuickJS 沙箱内执行的一段 JS 函数体。
    Script,
    /// 真值判定节点：按顺序逐条求值 `cases`，首个为真的分支被选中，
    /// 全部不命中走 `else` 端口。旧版单条件写法（仅 `expr`）等价于
    /// 一个 `true` 分支加 `false` 兜底。
    Condition,
    /// 任意出站 HTTP 调用（需走授权路径）。
    HttpCall,
    /// 人工任务节点：挂起等 `run.signal` 交付。
    HumanTask,
    /// 输入收集：run 输入已含声明字段（或有默认值）时直接放行输出，
    /// 否则挂起等用户填写表单（signal 交付）后继续
    Input,
    /// 调用另一个已发布工作流作为子 run，等待其终态并透传输出
    SubWorkflow,
    /// 外部 agent CLI（kimi / claude / codex 等）：prompt 经 stdin 传入，stdout 作为输出
    Harness,
    /// 经 HTTP API（Resend 兼容格式）发邮件
    Email,
    /// One recorded model request. Tool effects remain separate workflow nodes.
    Llm,
}

/// Where a node runs. Mode is read only here; callers match the slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionSlot {
    /// In-process control, compute, and harness command.
    Inline,
    /// One recorded HTTP call: `http_call`, `email`, and `llm`.
    Egress,
    /// Harness agent turn in the agent plugin.
    Agent,
    /// A node type owned by an installed manifest.
    Plugin,
}

/// 节点类型与其字符串名的对应表：**变体清单的唯一来源**。
///
/// `as_str` / `parse` / `ALL` / `descriptor` 的下标 / `has_side_effect` 全部
/// 由这一张表派生。**新增节点类型只改这张表与 enum**：这些面各自手写时，
/// 漏改的那几处不会编译报错，只在运行期表现为「类型不认识」或前端面板少一项。
///
/// 表用 `(变体, 字符串)` 而不是靠 `as_str` 反推：字符串是 wire 格式与落库内容，
/// 让它显式出现在表里，改名时编译器与快照测试一起响。
const NODE_TYPE_TABLE: [(NodeType, &str); 11] = [
    (NodeType::Start, "start"),
    (NodeType::End, "end"),
    (NodeType::Script, "script"),
    (NodeType::Condition, "condition"),
    (NodeType::HttpCall, "http_call"),
    (NodeType::HumanTask, "human_task"),
    (NodeType::Input, "input"),
    (NodeType::SubWorkflow, "sub_workflow"),
    (NodeType::Harness, "harness"),
    (NodeType::Email, "email"),
    (NodeType::Llm, "llm"),
];

impl NodeType {
    /// 全部节点类型，顺序 = 表的顺序 = `nodetypes.list` 响应顺序 = 前端面板顺序。
    pub const ALL: [NodeType; 11] = [
        NodeType::Start,
        NodeType::End,
        NodeType::Script,
        NodeType::Condition,
        NodeType::HttpCall,
        NodeType::HumanTask,
        NodeType::Input,
        NodeType::SubWorkflow,
        NodeType::Harness,
        NodeType::Email,
        NodeType::Llm,
    ];

    /// 节点类型 → wire 字符串名（落库与线协议里的样子）。
    ///
    /// # Panics
    /// 若变体不在 `NODE_TYPE_TABLE` 中则 panic——这是**编程错误**而非
    /// 运行时输入问题；`node_type_table_is_exhaustive` 钉住这条不变量。
    pub fn as_str(self) -> &'static str {
        NODE_TYPE_TABLE
            .iter()
            .find(|(kind, _)| *kind == self)
            .map(|(_, name)| *name)
            .expect("NodeType 的每个变体都在 NODE_TYPE_TABLE 里（node_type_table_is_exhaustive）")
    }

    /// wire 字符串名 → 节点类型；未知名字返回 `None`（不 panic）。
    ///
    /// 未知类型是**用户输入**（存量的定义、外部导入的片段），属于正常
    /// 的错误分支：调用方据此给出「类型未知」诊断，而不是崩掉整个进程。
    pub fn parse(s: &str) -> Option<NodeType> {
        NODE_TYPE_TABLE
            .iter()
            .find(|(_, name)| *name == s)
            .map(|(kind, _)| *kind)
    }

    /// 崩溃后是否不可安全重放：有外部副作用的节点必须人工裁决。
    pub fn has_side_effect(self) -> bool {
        matches!(
            self,
            NodeType::HttpCall | NodeType::Harness | NodeType::Email | NodeType::Llm
        )
    }

    /// Schema and execution metadata for the built-in node.
    fn descriptor_body(self) -> Value {
        match self {
            NodeType::Start => serde_json::json!({
                "max_instances": 1,
                "ports": [{"id": "out"}],
                "params_schema": {"type": "object", "properties": {}}
            }),
            NodeType::End => serde_json::json!({
                "ports": [{"id": "in"}],
                "params_schema": {"type": "object", "properties": {}}
            }),
            NodeType::Script => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "required": ["code"],
                    "properties": {
                        "code": {"type": "string", "x-opaque": true},
                        "timeout_ms": {"type": "integer", "default": 2000}
                    }
                },
                "supports_retry": true
            }),
            NodeType::Condition => serde_json::json!({
                // 出端口按节点动态：每条 case 一个端口（id 即端口名），加隐式
                // 兜底端口；这里只列恒存在的两个，前端按 params.cases 推导其余。
                "ports": [{"id": "in"}, {"id": "else"}],
                "params_schema": {
                    "type": "object",
                    "required": ["cases"],
                    "properties": {
                        // 新节点默认带一条分支：与旧版 if/else 等价的两个出口
                        // （case_1 + else），前端创建节点时从 default 落进 params。
                        "cases": {
                            "type": "array",
                            "minItems": 1,
                            "default": [{"id": "case_1", "label": "条件 1", "expr": "true"}],
                            "x-opaque": true,
                            "x-widget": "condition-cases"
                        },
                        "expr": {"type": "string", "x-opaque": true, "x-hidden": true},
                        "timeout_ms": {"type": "integer", "default": 2000}
                    }
                }
            }),
            NodeType::HttpCall => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "required": ["url"],
                    "properties": {
                        "method": {"type": "string", "enum": HTTP_METHODS, "default": "GET"},
                        "url": {"type": "string"},
                        "headers": {"default": {}},
                        "body": {},
                        "proxy": {"type": "string"},
                        "timeout_ms": {"type": "integer", "default": 30000}
                    }
                },
                "supports_retry": true,
                "side_effect": true
            }),
            NodeType::HumanTask => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "properties": {
                        "prompt": {"type": "string"}
                    }
                }
            }),
            NodeType::Input => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "required": ["fields"],
                    "properties": {
                        "fields": {"type": "array"}
                    }
                }
            }),
            NodeType::SubWorkflow => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "required": ["workflow_id"],
                    "properties": {
                        "workflow_id": {"type": "string"},
                        "version":{"type":"integer"},
                        "input_mapping": {}
                    }
                },
                "supports_retry": true
            }),
            NodeType::Harness => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "required": ["prompt"],
                    "properties": {
                        "mode": {"type": "string", "enum": ["command", "agent"], "default": "command"},
                        "prompt": {"type": "string"},
                        "command": {"type": "string"},
                        "args": {"type": "array", "items": {"type": "string"}},
                        "workdir": {"type": "string"},
                        "timeout_ms": {"type": "number", "default": 300000},
                        "api_key": {"type": "string", "x-secret": true}
                    }
                },
                "supports_retry": true,
                "side_effect": true
            }),
            NodeType::Llm => serde_json::json!({
                "side_effect":true, "supports_retry":false,
                "ports":[{"id":"in"},{"id":"out"}],
                "params_schema":{"type":"object","required":["url","body"],"properties":{
                    "url":{"type":"string"},
                    "body":{"type":"object"},
                    "headers":{"default":{}},
                    "credential":{"type":"object"},
                    "response_schema":{"type":"object"},
                    "timeout_ms":{"type":"integer","default":30000}
                }}
            }),
            NodeType::Email => serde_json::json!({
                "ports": [{"id": "in"}, {"id": "out"}],
                "params_schema": {
                    "type": "object",
                    "required": ["api_key", "from", "to", "subject", "body"],
                    "properties": {
                        "endpoint": {"type": "string", "default": "https://api.resend.com/emails"},
                        "api_key": {"type": "string", "x-secret": true},
                        "from": {"type": "string"},
                        "to": {"type": "string"},
                        "subject": {"type": "string"},
                        "body": {"type": "string"}
                    }
                },
                "supports_retry": true,
                "side_effect": true
            }),
        }
    }

    /// 节点图结构、参数 schema 和执行元数据。内容由 [`Self::descriptor_body`]
    /// 决定，`"type"` 从 [`NODE_TYPE_TABLE`] 注入。
    ///
    /// 一次性构建 + 缓存：每次调用重跑一遍 `json!` 纯属浪费——构造出来的
    /// 那棵 20 行 schema 树没人改动。返回 `&'static Value` 而非 clone，
    /// 调用方（RPC 的 `node_types`）本来就只要拼进响应里。
    ///
    /// 下标用 `self as usize` 依赖「enum 声明序 == `ALL` 序」；两者都由
    /// [`NODE_TYPE_TABLE`] 的顺序与 enum 声明共同决定，
    /// `node_type_table_is_exhaustive` 钉住这条。
    pub fn descriptor(self) -> &'static Value {
        static DESCRIPTORS: LazyLock<[Value; 11]> = LazyLock::new(|| {
            std::array::from_fn(|i| {
                let kind = NodeType::ALL[i];
                let mut body = kind.descriptor_body();
                if kind != NodeType::Start {
                    body["params_schema"]["properties"]["join"] =
                        serde_json::json!({"type":"string","enum":["selected","all"]});
                }
                if kind.has_side_effect() {
                    body["supports_retry"] = serde_json::json!(true);
                    body["retry_scope"] = serde_json::json!("declared_repeatable_only");
                    body["params_schema"]["properties"]["effect_policy"] = serde_json::json!({"type":"string","enum":["manual","repeatable"],"default":"manual"});
                }
                body["trace_granularity"] = serde_json::json!(match kind {
                    NodeType::Harness => "process",
                    NodeType::Llm => "model_call",
                    NodeType::HttpCall | NodeType::Email => "external_call",
                    _ => "node",
                });
                body.as_object_mut()
                    .expect("descriptor_body 顶层必为对象")
                    .insert("type".into(), Value::String(kind.as_str().into()));
                body
            })
        });
        &DESCRIPTORS[self as usize]
    }

    /// `params_schema.required` 里的参数名（建图期必填校验的依据）。
    ///
    /// **从 descriptor 派生**，不另写一份清单：`required` 是前端渲染表单与
    /// 后端校验共用的同一份事实，两处手写时改一处漏另一处的症状是
    /// 「前端把可选参数渲染成必填框」或反之。
    ///
    /// 返回 `Vec<&str>` 而非 `&'static [...]`：descriptor 是 `LazyLock` 里的
    /// `Value`。调用点是建图校验与 `workflow.update`
    /// （每次保存一次），分配成本无关紧要。
    pub fn required_params(self) -> Vec<&'static str> {
        self.descriptor()
            .pointer("/params_schema/required")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default()
    }

    /// params_schema 中标记 `x-secret` 的参数名。definition 里这些参数只存
    /// 密钥**名称**，真值在执行前按名称从 `FLOW_SECRET_<名称>` 环境变量注入
    /// （见 secrets.rs）。
    ///
    /// **从 descriptor 派生**（扫 `properties` 找 `x-secret: true`）：x-secret
    /// 标记是给前端的渲染指令，派生后「标记了但执行期不注入」这种半配置状态
    /// 不可能存在——分开维护时一个测试代替不了一处真相。
    ///
    /// 代价（可接受）：调用点 `resolve_node_secrets` 在每个节点执行上、
    /// `missing_secrets` 在每次 `workflow.update` 上，各扫一遍 20 行的
    /// `properties`。descriptor 已缓存为 `&'static`，扫的是内存里的树，
    /// 不涉及序列化。
    pub fn secret_params(self) -> Vec<&'static str> {
        self.descriptor()
            .pointer("/params_schema/properties")
            .and_then(Value::as_object)
            .map(|props| {
                props
                    .iter()
                    .filter(|(_, schema)| schema.get("x-secret") == Some(&Value::Bool(true)))
                    .map(|(key, _)| key.as_str())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// 该类型 params 中**不可**被 `${}` 模板展开的「代码承载字段」。
    ///
    /// `script.code` / `condition.cases`（及其旧版 `expr`）是用户 JS：其中的
    /// `${}` 是 JS 模板字面量，不是 flow 模板，展开会破坏用户代码。其余参数
    /// 一律在执行前统一展开（与 http_call 同一份 `expr::expand_templates`，
    /// DESIGN.md §10）。`cases` 整体声明 opaque：展开器只按顶层键摘除，
    /// 数组内嵌套的 `expr` 字符串无法单独豁免——分支的 `label` 只是展示名，
    /// 不需要模板，整体不展开没有损失。
    ///
    /// **从 descriptor 的 `x-opaque: true` 派生**，不另写一张表。不能用
    /// `x-widget: "code"` 代替——那只是「前端用代码编辑器渲染」的 UI 提示，
    /// `harness.prompt` 与 `email.body` 同样是 `x-widget: code`，但它们**要**被展开
    /// （用户在提示词里写 `${input.x}`）。`x-opaque` 是「这段内容是 flow 自己
    /// 的语法，不参与展开」的显式声明。
    ///
    /// 词汇表的默认行为（全展开）对纯参数类型正确，所以新增类型通常无需声明。
    pub fn opaque_params(self) -> Vec<&'static str> {
        self.descriptor()
            .pointer("/params_schema/properties")
            .and_then(Value::as_object)
            .map(|props| {
                props
                    .iter()
                    .filter(|(_, schema)| schema.get("x-opaque") == Some(&Value::Bool(true)))
                    .map(|(key, _)| key.as_str())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// http_call 允许的方法。validate 与前端能力清单（nodetypes.list）共用这一份，
/// 校验按大小写不敏感处理（与执行层 to_uppercase 后解析一致）。
pub const HTTP_METHODS: [&str; 5] = ["GET", "POST", "PUT", "PATCH", "DELETE"];

/// condition 多分支写法的隐式兜底端口：所有分支都不命中时走的出边。
pub const CONDITION_ELSE_PORT: &str = "else";
/// condition 旧版单条件写法（仅 `expr`）的两个端口：`expr` 为真走 `true`，
/// 否则走 `false`。历史定义的出边按这两个名字落库，必须原样可执行。
pub const CONDITION_LEGACY_TRUE_PORT: &str = "true";
/// 旧版写法的兜底端口名。
pub const CONDITION_LEGACY_FALSE_PORT: &str = "false";
/// 分支 id（即出端口名）的 UTF-8 长度上限：端口名会进边、画布 handle
/// 选择器与 journal，不该是无界文本。
const CONDITION_PORT_MAX_BYTES: usize = 64;

/// condition 节点的一条分支：`id` 即出端口名，`expr` 是判定表达式。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConditionCase {
    pub id: String,
    pub expr: String,
}

/// 按定义顺序解析 condition 的分支；旧版单条件写法（仅 `expr`）等价于
/// 唯一一条 `true` 分支。参数形态不合法时返回 `None`：建图期校验已经拒掉
/// 这种定义，这里兜底只为让执行层把「不合法」与「无分支」区分开，
/// 不去猜一个默认值。
pub fn condition_cases(params: &Value) -> Option<Vec<ConditionCase>> {
    if let Some(cases) = params.get("cases") {
        return cases
            .as_array()?
            .iter()
            .map(|case| {
                Some(ConditionCase {
                    id: case.get("id")?.as_str()?.to_owned(),
                    expr: case.get("expr")?.as_str()?.to_owned(),
                })
            })
            .collect();
    }
    let expr = params.get("expr")?.as_str()?;
    Some(vec![ConditionCase {
        id: CONDITION_LEGACY_TRUE_PORT.to_owned(),
        expr: expr.to_owned(),
    }])
}

/// condition 的兜底端口名：旧版单条件写法为 `false`，多分支写法为 `else`。
pub fn condition_default_port(params: &Value) -> &'static str {
    if params.get("cases").is_some() {
        CONDITION_ELSE_PORT
    } else {
        CONDITION_LEGACY_FALSE_PORT
    }
}

/// condition 的全部出端口（分支 id + 兜底端口），即其出边 `port` 的合法取值。
pub fn condition_ports(params: &Value) -> Option<Vec<String>> {
    let mut ports: Vec<String> = condition_cases(params)?
        .into_iter()
        .map(|case| case.id)
        .collect();
    ports.push(condition_default_port(params).to_owned());
    Some(ports)
}

/// 画布坐标。纯展示用，不参与任何执行语义。
///
/// 两个分量都允许缺省（`#[serde(default)]`）：老版本定义存的位置不完整，
/// 缺失时按 0 处理比整份定义反序列化失败更合理。
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// 横坐标。
    #[serde(default)]
    pub x: f64,
    /// 纵坐标。
    #[serde(default)]
    pub y: f64,
}

/// 图中的一个节点。
///
/// `node_type` 存的是 wire 字符串而不是 `NodeType` 枚举：定义是落库与
/// 线协议的内容，序列化字节必须稳定（checksum 与版本复用依赖它），
/// 枚举的内部表示不构成契约。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    /// 节点 id，图内唯一；同时是上游输出的寻址键。
    pub id: String,
    /// 节点类型（wire 名，如 `script`）。
    #[serde(rename = "type")]
    pub node_type: String,
    /// 展示名；缺失时按 id 兜底。
    #[serde(default)]
    pub name: String,
    /// 画布坐标，可缺省。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<Position>,
    /// 节点参数；形状由节点类型决定。
    #[serde(default)]
    pub params: Value,
    /// 宿主执行定义的节点权限（09 §3.5）：不属于自定义节点包 params schema，不得被
    /// raw params 编辑覆盖。缺省 = Inherit（工作流有权限块时）；legacy 定义
    /// 不得出现。`skip_none` 保证旧定义序列化字节不变（checksum 契约）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<flow_dto::permission::NodePermissions>,
}

impl Node {
    /// 解析节点类型；类型未知返回 `None`。
    pub fn kind(&self) -> Option<NodeType> {
        NodeType::parse(&self.node_type)
    }

    /// The only place that reads harness `mode`.
    pub fn execution_slot(&self) -> ExecutionSlot {
        match self.kind() {
            Some(NodeType::HttpCall | NodeType::Email | NodeType::Llm) => ExecutionSlot::Egress,
            Some(NodeType::Harness)
                if self
                    .param_str("mode")
                    .is_some_and(|mode| mode.trim() == "agent") =>
            {
                ExecutionSlot::Agent
            }
            Some(_) => ExecutionSlot::Inline,
            None => ExecutionSlot::Plugin,
        }
    }

    /// Agent mode is a validated literal, so scheduling never evaluates user JS.
    pub fn is_harness_agent(&self) -> bool {
        self.execution_slot() == ExecutionSlot::Agent
    }

    /// Plugin identity to freeze. `llm` stays here because its bytes move
    /// through the bundled egress plugin; the authorize/outcome path is still
    /// the shared recorded HTTP call.
    pub fn plugin_type(&self) -> Option<&str> {
        match self.execution_slot() {
            ExecutionSlot::Agent | ExecutionSlot::Plugin => Some(self.node_type.as_str()),
            ExecutionSlot::Egress if self.kind() == Some(NodeType::Llm) => {
                Some(self.node_type.as_str())
            }
            _ => None,
        }
    }

    /// 读一个字符串参数；缺省或类型不符返回 `None`。
    pub fn param_str(&self, key: &str) -> Option<&str> {
        self.params.get(key).and_then(Value::as_str)
    }

    /// 读一个无符号整数参数；缺省、非数字或为负返回 `None`。
    pub fn param_u64(&self, key: &str) -> Option<u64> {
        self.params.get(key).and_then(Value::as_u64)
    }

    /// 本节点的重试策略；未配置 `retry` 时用缺省值（不重试）。
    pub fn retry(&self) -> RetryPolicy {
        RetryPolicy::from_params(&self.params)
    }
}

/// 节点的重试策略。
///
/// 缺省**不重试**（`max_attempts = 1`）：重试只对「重做一次大概率成功」
/// 的场景有意义，默认重试会让参数错误这类确定性失败反复消耗时间。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// 最大尝试次数（含首次），至少为 1。
    pub max_attempts: u32,
    /// 每次重试前的等待毫秒数。
    pub backoff_ms: u64,
}

/// 缺省重试策略：不重试、不退避。
impl Default for RetryPolicy {
    /// 返回缺省策略（尝试 1 次、无退避）。
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 1,
            backoff_ms: 0,
        }
    }
}

impl RetryPolicy {
    /// 从节点 params 的 `retry` 段解析重试策略。
    ///
    /// `max_attempts` 至少为 1（0 次尝试等于节点从未执行，语义上无意义）；
    /// 超出 u32 范围的值被夹到 u32::MAX，而不是溢出或回绕。
    pub fn from_params(params: &Value) -> RetryPolicy {
        let retry = params.get("retry");
        RetryPolicy {
            max_attempts: retry
                .and_then(|r| r.get("max_attempts"))
                .and_then(Value::as_u64)
                .unwrap_or(1)
                .clamp(1, u32::MAX as u64) as u32,
            backoff_ms: retry
                .and_then(|r| r.get("backoff_ms"))
                .and_then(Value::as_u64)
                .unwrap_or(0),
        }
    }
}

/// 图中的一条有向边。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Edge {
    /// 起点节点 id。
    pub from: String,
    /// 终点节点 id。
    pub to: String,
    /// condition 节点的出口端口：分支 id 或兜底端口 `else`（旧版写法为
    /// "true" / "false"）；其余节点的出边不得带端口
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
}

/// 工作流图。前端拖拽的产物，整体作为一个不可变版本存入数据库。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Definition {
    #[serde(flatten)]
    data: DefinitionData,
    /// 邻接索引，一次构建。**必须 skip**：Definition 是落库的版本快照，
    /// `flow_store` 还按它的序列化字节算 checksum 决定是否复用版本号
    /// （store/src/lib.rs）。让索引进入序列化就等于给每个 definition 的
    /// checksum 掺入缓存内容，版本复用契约当场失效。`skip` 保持字节不变。
    ///
    /// 私有字段顺带强制了「只能经 `serde_json::from_value` 构造」——全仓库
    /// 确实没有任何调用方用结构体字面量构造 `Definition`。
    #[serde(skip)]
    adj: OnceLock<DefinitionIndex>,
}

/// Editable definition DTO. Compile an edited copy to obtain a fresh indexed graph.
///
/// 可编辑副本：编辑后必须 `compile()` 得到新的 `Definition`，这样邻接索引
/// 与图内容必然一致——不允许「改了节点但索引还指着旧数组」。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DefinitionData {
    /// Missing means the original all-success dependency contract.
    ///
    /// 缺省即 v1 语义：全部前驱必须成功。显式写 2 才是 v2 的
    /// 「选中路径」语义；历史定义没有该字段，必须按 v1 解释。
    #[serde(
        default = "legacy_semantics",
        skip_serializing_if = "is_legacy_semantics"
    )]
    pub semantics: u32,
    /// Select a registered agent for the entire run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs_on: Option<AgentSelection>,
    /// 工作流层能力上限（09 §3.4）。缺省 = legacy（不等于 Inherit 或 Auto）：
    /// 含副作用节点的 legacy 定义不能启动新 run，必须由 admin 显式迁移。
    /// 闭集解析在 flow-dto（未知版本/字段/动作一律拒绝）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<flow_dto::permission::WorkflowPermissions>,
    /// 输入契约（受限 JSON Schema 子集）；缺省表示不校验。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    /// 输出契约（受限 JSON Schema 子集）；缺省表示不校验。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    /// 节点列表。
    pub nodes: Vec<Node>,
    /// 边列表。
    #[serde(default)]
    pub edges: Vec<Edge>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSelection {
    #[serde(default)]
    pub tags: Vec<String>,
}

/// 缺省语义版本 = 1（历史定义的解释方式）。
fn legacy_semantics() -> u32 {
    1
}

/// 序列化时省略语义字段：当且仅当它是缺省的 v1，保持落库字节稳定。
fn is_legacy_semantics(value: &u32) -> bool {
    *value == 1
}

/// `Definition` 解引用到它的数据部分，让调用方可以直接读 `nodes`/`edges`。
impl std::ops::Deref for Definition {
    type Target = DefinitionData;
    /// 返回内部数据部分的引用。
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl DefinitionData {
    /// 编译成带索引的不可变定义。
    ///
    /// 编译即校验：非法定义在这里被拒，不会带着「半个合法」的形态进入
    /// 执行路径。
    ///
    /// # Errors
    /// 图结构或参数规则不合法时返回错误文本（见 [`Definition::validate`]）。
    pub fn compile(self) -> Result<Definition, String> {
        let definition = Definition {
            data: self,
            adj: OnceLock::new(),
        };
        definition.validate()?;
        Ok(definition)
    }

    /// 会产生外部操作的节点：内置副作用类型（http/email/llm/harness）与
    /// 动态自定义节点包类型（节点包进程副作用面不可枚举，一律按副作用对待——方案
    /// 已确认决策 2）。
    ///
    /// legacy 静态门用它：含这些节点的 legacy 定义不能启动新 run（09 §3.5
    /// 「首次新执行前由 admin 显式迁移」）；纯计算 legacy 照常运行。
    pub fn side_effect_nodes(&self) -> Vec<&Node> {
        self.nodes
            .iter()
            .filter(|node| node.kind().is_none_or(NodeType::has_side_effect))
            .collect()
    }

    /// 保存期的「明显越界」诊断（09 §3.5：给诊断，执行时逐请求取交集为准）。
    ///
    /// 不是错误：节点能力超出 workflow 上限只会在运行时被稳定拒绝，未授权
    /// 动作可存在于定义中。首版只做 Action 级粗判（任意 matcher 的集合包含
    /// 算法不在首版范围），外加「workflow Ask 覆盖 node Auto」的提示。
    pub fn permission_diagnostics(&self) -> Vec<String> {
        use flow_dto::permission::{Approval, NodePermissions};
        let Some(workflow) = &self.permissions else {
            return Vec::new();
        };
        let mut diagnostics = Vec::new();
        for node in &self.nodes {
            let Some(NodePermissions::Restrict { allow }) = &node.permissions else {
                continue;
            };
            for capability in allow {
                let action = capability.pattern.action();
                let same_action: Vec<_> = workflow
                    .allow
                    .iter()
                    .filter(|c| c.pattern.action() == action)
                    .collect();
                if same_action.is_empty() {
                    diagnostics.push(format!(
                        "节点 {} 的能力 {}（{}）未被 workflow 授予：运行时将被拒绝",
                        node.id, capability.id, action
                    ));
                } else if capability.approval == Approval::Auto
                    && same_action.iter().all(|c| c.approval == Approval::Ask)
                {
                    diagnostics.push(format!(
                        "节点 {} 的能力 {} 标记 auto，但 workflow 同类能力要求 ask：最终仍需审批",
                        node.id, capability.id
                    ));
                }
            }
        }
        diagnostics
    }
}

/// 邻接索引：按 id 预分组入边/出边 + 节点直查。
///
/// 存在理由：`incoming()` / `outgoing()` 若每次全扫 `edges` 并**分配一个
/// Vec**，则 `check_acyclic_and_reachable`（为算入度给每个节点分配 Vec 只为取
/// `.len()`）、`Driver::plan` 与 `prepare_inputs`（一个 run 的生命周期里对每个
/// 节点各调一次）都是 O(N·E) + 每调用一次分配。
///
/// **收益从约 200 节点起才为正**（release 实测 `validate` 一次，索引 vs 全扫
/// incoming 的比值）：10 节点 0.1x（索引更慢，要先建表）、50 节点 0.4x、
/// 200 节点 0.8x、1000 节点 4.9x、2000 节点 6.7x。小图上索引是净开销——
/// 但小图本身就只花几十微秒，付得起。`examples/` 里最大的定义是 5 节点。
#[derive(Debug, Clone, Default)]
struct DefinitionIndex {
    by_id: HashMap<String, usize>,
    incoming: HashMap<String, Vec<usize>>,
    outgoing: HashMap<String, Vec<usize>>,
}

/// 相等性只看图本身：邻接索引是纯缓存（且被 `serde(skip)` 排除），
/// 「两个定义相等」= 它们的序列化字节相等——这正是版本复用按 checksum 判定的
/// 那条契约。
impl PartialEq for Definition {
    /// 相等性只看图数据，不看缓存索引。
    fn eq(&self, other: &Self) -> bool {
        self.data == other.data
    }
}

impl Definition {
    /// Editable copy; modifications become visible only by compiling a new definition.
    pub fn editable(&self) -> DefinitionData {
        self.data.clone()
    }

    /// The cached index is bound to private immutable data; no DerefMut is provided.
    fn index(&self) -> &DefinitionIndex {
        self.adj.get_or_init(|| {
            let mut by_id = HashMap::with_capacity(self.nodes.len());
            for (i, node) in self.nodes.iter().enumerate() {
                // 重复 id 保留第一个：validate 会拒绝重复 id，索引这里
                // 的选择只影响「非法定义」的读数，不构成正确性依赖。
                by_id.entry(node.id.clone()).or_insert(i);
            }
            let mut incoming: HashMap<String, Vec<usize>> = HashMap::new();
            let mut outgoing: HashMap<String, Vec<usize>> = HashMap::new();
            for (i, edge) in self.edges.iter().enumerate() {
                incoming.entry(edge.to.clone()).or_default().push(i);
                outgoing.entry(edge.from.clone()).or_default().push(i);
            }
            DefinitionIndex {
                by_id,
                incoming,
                outgoing,
            }
        })
    }

    /// 按 id 查节点；不存在返回 `None`。
    pub fn node(&self, id: &str) -> Option<&Node> {
        self.index().by_id.get(id).map(|i| &self.nodes[*i])
    }

    /// 按 id 查节点类型；节点不存在或类型未知返回 `None`。
    pub fn node_type(&self, id: &str) -> Option<NodeType> {
        self.node(id).and_then(Node::kind)
    }

    /// 列出某节点的入边（保持定义中的先后顺序）。
    pub fn incoming(&self, id: &str) -> Vec<&Edge> {
        match self.index().incoming.get(id) {
            Some(edges) => edges.iter().map(|i| &self.edges[*i]).collect(),
            None => Vec::new(),
        }
    }

    /// 列出某节点的出边（保持定义中的先后顺序）。
    pub fn outgoing(&self, id: &str) -> Vec<&Edge> {
        match self.index().outgoing.get(id) {
            Some(edges) => edges.iter().map(|i| &self.edges[*i]).collect(),
            None => Vec::new(),
        }
    }

    /// 入边条数：不必物化 `Vec<&Edge>`（校验入度、判定 start/end 走这条）。
    pub fn incoming_count(&self, id: &str) -> usize {
        self.index().incoming.get(id).map_or(0, Vec::len)
    }

    /// 出边条数：不物化 `Vec<&Edge>`，供「end 不得有出边」等判定使用。
    pub fn outgoing_count(&self, id: &str) -> usize {
        self.index().outgoing.get(id).map_or(0, Vec::len)
    }

    /// 找出唯一的 start 节点；定义非法时可能找不到。
    pub fn start_node(&self) -> Option<&Node> {
        self.nodes
            .iter()
            .find(|n| n.kind() == Some(NodeType::Start))
    }

    /// 建图即校验：拖拽生成的图在发布前必须过这一关。
    ///
    /// 覆盖四类规则：schema 合法性、节点身份与参数、边与端口的合法性、
    /// 以及图结构（唯一 start、无环、全可达）。
    ///
    /// # Errors
    /// 返回第一条违反的规则的错误文本，供 RPC 直接回给用户。
    /// Admit externally declared node types while retaining built-in rules.
    /// The host validates extension parameters against their declared schema.
    pub fn validate_with_dynamic(
        &self,
        dynamic_types: &std::collections::BTreeSet<String>,
    ) -> Result<(), String> {
        self.validate_inner(Some(dynamic_types))
    }

    pub fn validate(&self) -> Result<(), String> {
        self.validate_inner(None)
    }

    /// 校验主体：`dynamic_types` 为自定义节点包声明类型的逃生集合（None = 纯
    /// 枚举世界，即既有语义）。
    fn validate_inner(
        &self,
        dynamic_types: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<(), String> {
        if let Some(selection) = &self.runs_on {
            if self.semantics != 2 {
                return Err("runs_on requires workflow semantics 2".into());
            }
            let mut unique = std::collections::BTreeSet::new();
            if selection.tags.len() > 128
                || selection.tags.iter().any(|tag| {
                    tag.len() > 256
                        || !tag.split_once(':').is_some_and(|(key, value)| {
                            [key, value].iter().all(|part| {
                                !part.is_empty()
                                    && part.len() <= 128
                                    && part.as_bytes()[0].is_ascii_alphanumeric()
                                    && part.bytes().all(|byte| {
                                        byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'
                                    })
                            })
                        })
                        || !unique.insert(tag)
                })
            {
                return Err("runs_on.tags must contain unique capability tags".into());
            }
        }
        let is_dynamic = |name: &str| {
            dynamic_types.is_some_and(|set| set.contains(name)) && NodeType::parse(name).is_none()
        };
        // 输入/输出 schema 先过受限子集检查：越界的 schema 必须在
        // 保存期被拒，不能等到建 run 时才失败。
        for schema in [&self.input_schema, &self.output_schema]
            .into_iter()
            .flatten()
        {
            crate::schema::check(schema)?;
        }
        // 语义版本只认 1 与 2：未知版本意味着解释规则未知，
        // 宁可拒绝也不能按旧语义猜。
        if !matches!(self.semantics, 1 | 2) {
            return Err("unsupported workflow semantics".into());
        }
        if self.nodes.is_empty() {
            return Err("工作流没有任何节点".into());
        }
        // 权限块随 run 本身冻结（RunStarted 快照，G2），不依赖 v2 执行快照：
        // v1/v2 语义都可声明。节点层权限必须挂在工作流权限块之下。
        if self.permissions.is_none() {
            if let Some(node) = self.nodes.iter().find(|n| n.permissions.is_some()) {
                return Err(format!(
                    "节点 {} 声明了 permissions，但工作流未声明 permissions 块",
                    node.id
                ));
            }
        }

        let mut seen = HashSet::new();
        for node in &self.nodes {
            if node.id.trim().is_empty() {
                return Err("存在空的节点 id".into());
            }
            // v5 transfer keys share the in: namespace. Reject ambiguous identities
            // rather than silently renaming nodes in existing definitions.
            if matches!(node.id.as_str(), "run-input" | "prepared-params") {
                return Err(format!(
                    "节点 id 使用了传输协议保留名：{}；请创建使用新 id 的定义版本",
                    node.id
                ));
            }
            if node.id.len() > 253 {
                return Err("节点 id 的 UTF-8 编码不得超过 253 字节（含 in: 前缀总长 256）".into());
            }
            if !seen.insert(node.id.as_str()) {
                return Err(format!("节点 id 重复：{}", node.id));
            }
            if !is_dynamic(&node.node_type) {
                let kind = node
                    .kind()
                    .ok_or_else(|| format!("节点 {} 的类型未知：{}", node.id, node.node_type))?;
                validate_params(node, kind)?;
                // v1 定义没有执行快照，agent 配置无处冻结——保存/发布期直接拒绝，
                // 不留「运行期恒 Business 且报错误导」的缺口。
                if self.semantics == 1
                    && kind == NodeType::Harness
                    && node.param_str("mode").is_some_and(|m| m.trim() == "agent")
                {
                    return Err(format!(
                        "节点 {}：semantics=1 不支持内置 agent（无执行快照），请升级工作流语义",
                        node.id
                    ));
                }
            }
            if let Some(join) = node.params.get("join") {
                if !matches!(join.as_str(), Some("all" | "selected")) {
                    return Err(format!("node {}: join must be all | selected", node.id));
                }
            }
        }

        // start 必须唯一：它是整张图的调度起点，两个 start 等于
        // 两套互不知情的初始状态。
        let starts = self
            .nodes
            .iter()
            .filter(|n| n.kind() == Some(NodeType::Start))
            .count();
        if starts != 1 {
            return Err(format!("必须且只能有一个 start 节点，当前有 {starts} 个"));
        }
        // 至少一个 end：没有收口节点就没有 run 输出可取。
        if !self.nodes.iter().any(|n| n.kind() == Some(NodeType::End)) {
            return Err("至少需要一个 end 节点".into());
        }

        // 重复边判定把端口算进键：同一对 (from,to) 用不同端口是合法的
        // 分支，不算重复。
        let mut edge_keys = HashSet::new();
        // condition 出边的目标集合：同一目标不得被两个端口同时指向（见下方规则）
        let mut condition_targets: HashMap<&str, HashSet<&str>> = HashMap::new();
        for edge in &self.edges {
            if self.node(&edge.from).is_none() {
                return Err(format!("边的起点不存在：{}", edge.from));
            }
            if self.node(&edge.to).is_none() {
                return Err(format!("边的终点不存在：{}", edge.to));
            }
            if edge.from == edge.to {
                return Err(format!("节点 {} 存在自环", edge.from));
            }
            if !edge_keys.insert((edge.from.as_str(), edge.to.as_str(), edge.port.as_deref())) {
                return Err(format!("重复的边：{} -> {}", edge.from, edge.to));
            }

            // 动态（自定义节点包声明）类型的出边端口不枚举判定：单入单出缺省，
            // 端口规则待 manifest 声明端口那天再收。
            let Some(from_type) = self.node_type(&edge.from) else {
                continue;
            };
            match from_type {
                NodeType::Condition => {
                    // 合法端口 = 该节点自己的分支 id + 兜底端口（按节点参数
                    // 推导，不是类型级常量）。
                    let ports = self
                        .node(&edge.from)
                        .and_then(|node| condition_ports(&node.params))
                        .ok_or_else(|| {
                            format!("节点 {}（condition）的分支参数不合法", edge.from)
                        })?;
                    match edge.port.as_deref() {
                        Some(port) if ports.iter().any(|p| p == port) => {}
                        other => {
                            return Err(format!(
                                "condition 节点 {} 的出边端口必须是 {}，当前为 {:?}",
                                edge.from,
                                ports.join("/"),
                                other
                            ))
                        }
                    }
                    // 同一 condition 的多个端口不得指向同一节点：AND-join 语义
                    // （§6.2）下，未被选中的那条出边判为 Unsatisfied，会把**整个**
                    // 目标节点跳过——于是「走 true 分支」反而把 true 分支的下游
                    // 跳掉，run 仍记成功。这是错误建模，不是分支合流：真要合流
                    // 应指向不同节点，或引入显式 join 策略。建图期拒掉，别让运行期
                    // 静默跳过。
                    if self.semantics == 1
                        && !condition_targets
                            .entry(edge.from.as_str())
                            .or_default()
                            .insert(edge.to.as_str())
                    {
                        return Err(format!(
                            "condition 节点 {} 的多个端口不能指向同一节点 {}\
                             （未被选中的端口会让该节点被跳过）",
                            edge.from, edge.to
                        ));
                    }
                }
                _ => {
                    if edge.port.is_some() {
                        return Err(format!("非 condition 节点 {} 的出边不能带端口", edge.from));
                    }
                }
            }
        }

        // 端口与可达性相关的形状检查：start 无入边、end 无出边、
        // 其余节点必有入边（否则永远触发不了）。
        for node in &self.nodes {
            if is_dynamic(&node.node_type) {
                // 动态类型：缺省单入单出，按普通节点做可达性检查。
                if self.incoming_count(&node.id) == 0 {
                    return Err(format!("节点 {} 没有入边（永远无法触发）", node.id));
                }
                continue;
            }
            let Some(kind) = node.kind() else {
                return Err(format!("节点 {} 的类型未知：{}", node.id, node.node_type));
            };
            match kind {
                NodeType::Start => {
                    if self.incoming_count(&node.id) > 0 {
                        return Err(format!("start 节点 {} 不能有入边", node.id));
                    }
                }
                NodeType::End => {
                    if self.outgoing_count(&node.id) > 0 {
                        return Err(format!("end 节点 {} 不能有出边", node.id));
                    }
                }
                _ => {
                    if self.incoming_count(&node.id) == 0 {
                        return Err(format!("节点 {} 没有入边，永远无法触发", node.id));
                    }
                }
            }
        }

        self.check_acyclic_and_reachable()
    }

    /// 环检测与可达性检测。
    ///
    /// 两步都基于邻接索引，因此整体是 O(N+E)：
    /// ① 拓扑排序（Kahn）判环——排不完说明有环；
    /// ② 从 start 出发做可达性遍历，找出走不到的节点。
    ///
    /// # Errors
    /// 存在环时返回「工作流存在环，必须是 DAG」；存在从 start 不可达的
    /// 节点时返回这些节点的 id 列表。
    fn check_acyclic_and_reachable(&self) -> Result<(), String> {
        // 入度来自索引而不是全扫：validate 对每个节点都要问一次入度。
        let mut indegree: HashMap<&str, usize> = self
            .nodes
            .iter()
            .map(|n| (n.id.as_str(), self.incoming_count(&n.id)))
            .collect();

        // Kahn 算法的初始队列：所有入度为 0 的节点（正常只有 start）。
        let mut queue: VecDeque<&str> = indegree
            .iter()
            .filter(|(_, d)| **d == 0)
            .map(|(id, _)| *id)
            .collect();
        let mut sorted = 0usize;
        while let Some(id) = queue.pop_front() {
            sorted += 1;
            for edge in self.outgoing(id) {
                if let Some(d) = indegree.get_mut(edge.to.as_str()) {
                    *d -= 1;
                    if *d == 0 {
                        queue.push_back(edge.to.as_str());
                    }
                }
            }
        }
        // 排出的节点数少于总数 ⇒ 有环（环上的节点入度永远降不到 0）
        if sorted != self.nodes.len() {
            return Err("工作流存在环，必须是 DAG".into());
        }

        let Some(start) = self.start_node() else {
            return Err("必须且只能有一个 start 节点".into());
        };
        // 可达性用显式栈做 DFS：节点数可达上限由图大小决定，不用递归
        // 免得深图把栈打爆。
        let mut visited: HashSet<&str> = HashSet::new();
        let mut stack = vec![start.id.as_str()];
        while let Some(id) = stack.pop() {
            if !visited.insert(id) {
                continue;
            }
            for edge in self.outgoing(id) {
                stack.push(edge.to.as_str());
            }
        }
        let unreachable: Vec<&str> = self
            .nodes
            .iter()
            .map(|n| n.id.as_str())
            .filter(|id| !visited.contains(id))
            .collect();
        if !unreachable.is_empty() {
            return Err(format!(
                "存在从 start 不可达的节点：{}",
                unreachable.join(", ")
            ));
        }

        Ok(())
    }
}

/// 按类型校验节点参数。
///
/// **必填清单从 [`NodeType::required_params`] 读**（即 descriptor 的
/// `params_schema.required`），不在这里重写一份：前端表单与后端校验共用同一份
/// 「哪些参数必填」，两处手写时改一处漏另一处的症状是「前端把可选参数渲染成
/// 必填框」或「后端拒掉前端允许留空的参数」。
///
/// 下面 match 只放**无法表达在 `required` 里的规则**：枚举白名单、类型约束、
/// 「`${}` 模板放行到执行期判定」。纯参数类型（start/end/human_task）没有
/// 额外规则，`required` 为空即通过——新增这类类型不用碰这个函数。
///
/// `pub`：整图校验（`validate`）与节点模板的**逐节点**校验共用这一份——
/// 模板片段不是完整 Definition，不能跑整图规则，但参数规则必须同源。
pub fn validate_params(node: &Node, kind: NodeType) -> Result<(), String> {
    if let Some(schema) = node.params.get("response_schema") {
        crate::schema::check(schema)?;
    }
    if let Some(policy) = node.params.get("effect_policy") {
        if !kind.has_side_effect() || !matches!(policy.as_str(), Some("manual" | "repeatable")) {
            return Err("effect_policy must be manual | repeatable on an external node".into());
        }
    }
    // condition 的必填有两种写法（多分支 `cases` / 旧版单条件 `expr`），
    // 通用的「required 清单」表达不了「二选一」，整份规则由它自己说了算。
    if kind == NodeType::Condition {
        return validate_condition(node);
    }
    for key in kind.required_params() {
        // `${}` 模板放行到执行期判定（DESIGN.md §10.2）：展开后才知道是不是
        // 整数/非空串，建图期一律认它「填了」。先判模板再判类型，顺序反了会把
        // `qty: "${input.count}"` 这类整数值模板误拒。
        if node.param_str(key).is_some_and(|v| v.contains("${")) {
            continue;
        }
        // 按 schema 声明的类型判「必填」，不能一律当字符串查：integer /
        // number 声明的值是数字，`param_str` 恒为 None——用字符串判会让所有
        // 数值必填参数在建图期被误拒。
        let schema_type = kind
            .descriptor()
            .pointer(&format!("/params_schema/properties/{key}/type"))
            .and_then(Value::as_str)
            .unwrap_or("string");
        let missing = match schema_type {
            "integer" | "number" => node.params.get(key).and_then(Value::as_u64).is_none(),
            "boolean" => node.params.get(key).and_then(Value::as_bool).is_none(),
            // 数组必填（input.fields）：值必须是数组，字符串形态只在含 ${} 时由上面的模板规则放行
            "array" => node.params.get(key).and_then(Value::as_array).is_none(),
            "object" => node.params.get(key).is_none_or(|v| !v.is_object()),
            // 字符串必填：空串与纯空白都算「没填」
            _ => node.param_str(key).is_none_or(|v| v.trim().is_empty()),
        };
        if missing {
            return Err(format!(
                "节点 {}（{}）缺少参数 {}",
                node.id,
                kind.as_str(),
                key
            ));
        }
    }
    // `required` 只表达「必须有非空字符串」；下面按类型补其余约束。
    match kind {
        NodeType::HttpCall => match node.param_str("method") {
            Some(method) if method.trim().is_empty() => {
                Err(format!("节点 {} 的 method 不能为空", node.id))
            }
            // ${} 模板 method 执行期展开后才能判定，放行；执行层按同一份
            // HTTP_METHODS 再验一次（exec::run_http），两层共用一个词汇表
            Some(method) if method.contains("${") => Ok(()),
            Some(method) if !HTTP_METHODS.contains(&method.trim().to_uppercase().as_str()) => {
                Err(format!(
                    "节点 {} 的 method 非法：{method:?}（允许 {}）",
                    node.id,
                    HTTP_METHODS.join("/")
                ))
            }
            _ => Ok(()),
        },
        NodeType::SubWorkflow => {
            // input_mapping 省略 = 沿用旧语义（父 run 输入快照，DESIGN.md §8.1）
            match node.params.get("input_mapping") {
                None | Some(serde_json::Value::Null) => Ok(()),
                Some(serde_json::Value::Object(_)) => Ok(()),
                Some(serde_json::Value::String(s)) if !s.trim().is_empty() => Ok(()),
                Some(_) => Err(format!(
                    "节点 {}（sub_workflow）的 input_mapping 必须是对象或 ${{}} 模板字符串",
                    node.id
                )),
            }
        }
        NodeType::Input => match node.params.get("fields") {
            // ${} 模板放行到执行期判定（required 检查同样放行）
            Some(Value::String(s)) if s.contains("${") => Ok(()),
            Some(Value::Array(items)) => {
                let bad = items.iter().any(|f| {
                    f.get("key")
                        .and_then(Value::as_str)
                        .is_none_or(|k| k.trim().is_empty())
                });
                if bad {
                    Err(format!(
                        "节点 {}（input）的 fields 每项都要含非空 key 字符串",
                        node.id
                    ))
                } else {
                    Ok(())
                }
            }
            // 值存在但形态非法（缺失已由上面的 required 检查先报）
            Some(_) => Err(format!("节点 {}（input）的 fields 必须是数组", node.id)),
            None => Ok(()),
        },
        NodeType::Harness => {
            // mode：缺省 command；分支选择是结构事实，不接受 ${} 模板
            // （模板会让「哪个参数必填」在保存期无法判定）。
            let agent_mode = match node.param_str("mode").map(str::trim) {
                None | Some("") | Some("command") => false,
                Some("agent") => true,
                Some(other) => {
                    return Err(format!(
                        "节点 {}（harness）的 mode 非法：{other:?}（允许 command | agent，不接受 ${{}} 模板）",
                        node.id
                    ));
                }
            };
            let filled = |key: &str| node.param_str(key).is_some_and(|v| !v.trim().is_empty());
            if agent_mode {
                // workdir 可选：缺省 = executor 为本次 run 建随机临时沙箱
                // （用完即删）。配置了才做字面量校验（非模板/绝对路径）；
                // 存在性由 executor 授权前在本机验证——remote 模式下
                // master 看不到远端路径，保存期判存在会误拒合法定义。
                if let Some(workdir) = node.param_str("workdir").filter(|v| !v.trim().is_empty()) {
                    if workdir.contains("${") {
                        return Err(format!(
                            "节点 {}（harness）mode=agent 的 workdir 不接受 ${{}} 模板（回归指纹需要确定路径）",
                            node.id
                        ));
                    }
                    if !std::path::Path::new(workdir).is_absolute() {
                        return Err(format!(
                            "节点 {}（harness）mode=agent 的 workdir 必须是绝对路径：{workdir:?}",
                            node.id
                        ));
                    }
                }
                if !filled("api_key") {
                    return Err(format!(
                        "节点 {}（harness）缺少参数 api_key（mode=agent 必填，填密钥名称）",
                        node.id
                    ));
                }
                // 跨模式参数不静默忽略：填了就报错，别让用户以为它生效。
                if filled("command") {
                    return Err(format!(
                        "节点 {}（harness）mode=agent 不接受 command（跨模式参数）",
                        node.id
                    ));
                }
                if node
                    .params
                    .get("args")
                    .and_then(Value::as_array)
                    .is_some_and(|items| !items.is_empty())
                {
                    return Err(format!(
                        "节点 {}（harness）mode=agent 不接受 args（跨模式参数）",
                        node.id
                    ));
                }
            } else {
                // command 从 required 移到按模式校验（agent 模式下禁止）。
                if !filled("command") {
                    return Err(format!(
                        "节点 {}（harness）缺少参数 command（mode=command 必填）",
                        node.id
                    ));
                }
                if filled("api_key") {
                    return Err(format!(
                        "节点 {}（harness）mode=command 不接受 api_key（跨模式参数）",
                        node.id
                    ));
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// condition 的参数规则：多分支 `cases` 与旧版单条件 `expr` 二选一。
///
/// `cases` 每项 `{id, expr, label?}`：`id` 是出端口名——非空、无空白、
/// 不超过 [`CONDITION_PORT_MAX_BYTES`]、节点内唯一，且不得占用入端口 `in`
/// 与兜底端口 `else`（撞上会让「哪个端口出边」产生歧义）；`expr` 是非空
/// 表达式。旧版写法只认一个非空 `expr`；两种写法同时出现即拒，不猜哪个算数。
fn validate_condition(node: &Node) -> Result<(), String> {
    let id = &node.id;
    match (node.params.get("cases"), node.params.get("expr")) {
        (Some(_), Some(expr)) if !expr.is_null() => Err(format!(
            "节点 {id}（condition）的 cases 与旧版 expr 不能同时出现"
        )),
        (None, Some(expr)) => match expr.as_str() {
            Some(expr) if !expr.trim().is_empty() => Ok(()),
            _ => Err(format!("节点 {id}（condition）缺少参数 expr")),
        },
        (Some(Value::Array(cases)), _) => {
            if cases.is_empty() {
                return Err(format!(
                    "节点 {id}（condition）至少需要一条分支（cases 不能为空）"
                ));
            }
            let mut seen = HashSet::new();
            for (index, case) in cases.iter().enumerate() {
                let Some(case) = case.as_object() else {
                    return Err(format!(
                        "节点 {id}（condition）的第 {} 条分支必须是对象",
                        index + 1
                    ));
                };
                let port = case.get("id").and_then(Value::as_str);
                let valid_port = port.is_some_and(|port| {
                    !port.is_empty()
                        && port.len() <= CONDITION_PORT_MAX_BYTES
                        && !port.chars().any(char::is_whitespace)
                });
                let Some(port) = port.filter(|_| valid_port) else {
                    return Err(format!(
                        "节点 {id}（condition）的第 {} 条分支缺少合法的 id（非空、无空白、≤ {CONDITION_PORT_MAX_BYTES} 字节）",
                        index + 1
                    ));
                };
                if port == "in" || port == CONDITION_ELSE_PORT {
                    return Err(format!(
                        "节点 {id}（condition）的分支 id 不能用保留名 {port:?}（in 是入端口，else 是兜底端口）"
                    ));
                }
                if !seen.insert(port) {
                    return Err(format!("节点 {id}（condition）的分支 id 重复：{port}"));
                }
                if case
                    .get("expr")
                    .and_then(Value::as_str)
                    .is_none_or(|e| e.trim().is_empty())
                {
                    return Err(format!(
                        "节点 {id}（condition）的分支 {port} 缺少表达式 expr"
                    ));
                }
                if case
                    .get("label")
                    .is_some_and(|label| !label.is_null() && !label.is_string())
                {
                    return Err(format!(
                        "节点 {id}（condition）的分支 {port} 的 label 必须是字符串"
                    ));
                }
            }
            Ok(())
        }
        (Some(_), _) => Err(format!(
            "节点 {id}（condition）的 cases 必须是数组（每项 {{id, expr, label?}}）"
        )),
        (None, None) => Err(format!("节点 {id}（condition）缺少参数 cases")),
    }
}

/// 图校验 / 重试策略 / 词汇表的表驱动单测。
///
/// `validate` 是「建图即校验」的判官（DESIGN.md §4）。黑盒覆盖要起进程才知道
/// 一句「工作流存在环」，而规则本身是纯函数——在这按表驱动逐条钉住。
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// 一个带合法默认参数的节点。用它的前提是想验证**图结构**规则，
    /// 不想被「缺参数」提前挡下——所以按类型补上必填参数。
    ///
    /// （本用例自身的断言是：编辑后的定义重新编译会得到一套全新的邻接
    /// 索引，原定义的索引与序列化字节都不受影响。）
    #[test]
    fn edited_definition_recompiles_without_stale_index() {
        let definition: Definition = serde_json::from_value(serde_json::json!({
            "nodes":[{"id":"s","type":"start"},{"id":"e","type":"end"}],
            "edges":[{"from":"s","to":"e"}]
        }))
        .unwrap();
        assert_eq!(definition.incoming_count("e"), 1);
        let original = serde_json::to_value(&definition).unwrap();
        let mut edited = definition.editable();
        edited.nodes[1].id = "new".into();
        edited.edges[0].to = "new".into();
        let compiled = edited.compile().unwrap();
        assert_eq!(compiled.incoming_count("e"), 0);
        assert_eq!(compiled.incoming_count("new"), 1);
        assert!(compiled.node("e").is_none());
        assert_eq!(serde_json::to_value(&definition).unwrap(), original);
        assert_eq!(definition.incoming_count("e"), 1);
    }

    /// 传输协议的节点 id 约束必须在定义边界处生效：保留名与超长 id
    /// 都要在建图期被拒，而不是等到派发时才发现 id 撞车。
    #[test]
    fn transport_identity_limits_are_checked_at_definition_boundary() {
        for id in [
            "run-input".to_string(),
            "prepared-params".to_string(),
            "x".repeat(254),
            "界".repeat(85),
        ] {
            let definition: Definition = serde_json::from_value(serde_json::json!({
                "nodes":[{"id":"s","type":"start"},{"id":id,"type":"end"}],
                "edges":[{"from":"s","to":id}]
            }))
            .unwrap();
            assert!(definition.validate().is_err());
        }
        let id = "x".repeat(253);
        let definition: Definition = serde_json::from_value(serde_json::json!({
            "nodes":[{"id":"s","type":"start"},{"id":id,"type":"end"}],
            "edges":[{"from":"s","to":id}]
        }))
        .unwrap();
        definition.validate().unwrap();
    }

    /// 构造一个带指定 id 与类型的节点，参数按类型补齐合法默认值。
    fn node(id: &str, kind: &str) -> Value {
        let params = match kind {
            "script" => json!({"code": "return 1;"}),
            "condition" => json!({"cases": [{"id": "yes", "expr": "true"}]}),
            "sub_workflow" => json!({"workflow_id": "child"}),
            "http_call" => json!({"url": "http://127.0.0.1:1"}),
            _ => json!({}),
        };
        json!({"id": id, "type": kind, "params": params})
    }

    /// 由节点/边 JSON 构造一个定义（语义缺省为 v1）。
    fn def(nodes: Vec<Value>, edges: Vec<Value>) -> Definition {
        serde_json::from_value(json!({"nodes": nodes, "edges": edges}))
            .expect("测试定义应可反序列化")
    }

    /// 同 [`def`]，但显式带 semantics（缺省反序列化为 1，无法事后修改——
    /// Definition 是编译后的不可变形态）。
    fn def_with_semantics(nodes: Vec<Value>, edges: Vec<Value>, semantics: u32) -> Definition {
        serde_json::from_value(json!({"nodes": nodes, "edges": edges, "semantics": semantics}))
            .expect("测试定义应可反序列化")
    }

    /// start → n → end 的一条直线。
    fn linear() -> Definition {
        def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![
                json!({"from": "s", "to": "n"}),
                json!({"from": "n", "to": "e"}),
            ],
        )
    }

    /// 线性图 start → script → end 应当通过校验。
    #[test]
    fn linear_graph_passes() {
        assert!(linear().validate().is_ok());
    }

    /// 空图、缺 start、多个 start、缺 end 四种形状都要被拒。
    #[test]
    fn empty_graph_and_start_end_shape() {
        assert_eq!(
            def(vec![], vec![]).validate().unwrap_err(),
            "工作流没有任何节点"
        );
        // 没有 start
        let no_start = def(
            vec![node("n", "script"), node("e", "end")],
            vec![json!({"from":"n","to":"e"})],
        );
        assert!(no_start.validate().unwrap_err().contains("start 节点"));
        // 两个 start
        let two_starts = def(
            vec![node("s1", "start"), node("s2", "start"), node("e", "end")],
            vec![json!({"from":"s1","to":"e"}), json!({"from":"s2","to":"e"})],
        );
        assert!(two_starts.validate().unwrap_err().contains("start 节点"));
        // 没有 end
        let no_end = def(
            vec![node("s", "start"), node("n", "script")],
            vec![json!({"from":"s","to":"n"})],
        );
        assert!(no_end.validate().unwrap_err().contains("end 节点"));
    }

    /// 重复 id、空白 id、未知类型都要在建图期被拒。
    #[test]
    fn duplicate_ids_blank_ids_and_unknown_types_are_rejected() {
        let dup = def(
            vec![
                node("s", "start"),
                node("n", "script"),
                node("n", "human_task"),
            ],
            vec![],
        );
        assert!(
            dup.validate().unwrap_err().contains("id 重复"),
            "{:?}",
            dup.validate()
        );
        let blank = def(
            vec![node(" ", "start"), node("e", "end")],
            vec![json!({"from":" ","to":"e"})],
        );
        assert!(blank.validate().unwrap_err().contains("空的节点 id"));
        let unknown = def(
            vec![node("s", "start"), node("x", "wat"), node("e", "end")],
            vec![],
        );
        assert!(unknown.validate().unwrap_err().contains("类型未知"));
    }

    /// 悬空端点、自环、重复边都要被拒。
    #[test]
    fn edges_must_reference_existing_nodes_and_be_unique() {
        let dangling = def(
            vec![node("s", "start"), node("e", "end")],
            vec![json!({"from": "s", "to": "nope"})],
        );
        assert!(dangling.validate().unwrap_err().contains("终点不存在"));

        let self_loop = def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![
                json!({"from":"s","to":"n"}),
                json!({"from":"n","to":"n"}),
                json!({"from":"n","to":"e"}),
            ],
        );
        assert!(self_loop.validate().unwrap_err().contains("自环"));

        let dupe = def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![
                json!({"from":"s","to":"n"}),
                json!({"from":"n","to":"e"}),
                json!({"from":"n","to":"e"}),
            ],
        );
        assert!(dupe.validate().unwrap_err().contains("重复的边"));
    }

    /// 端口只允许出现在 condition 节点上，且取值必须是该节点自己的分支 id
    /// 或兜底端口（旧版写法 true/false，多分支写法 cases[].id + else）。
    #[test]
    fn condition_ports_only_on_condition_nodes() {
        // 旧版单条件写法：expr 为真走 true，否则 false——历史定义原样可过。
        let legacy = def(
            vec![
                node("s", "start"),
                json!({"id": "c", "type": "condition", "params": {"expr": "input.ok"}}),
                node("t", "script"),
                node("e", "end"),
            ],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"t","port":"true"}),
                json!({"from":"t","to":"e"}),
            ],
        );
        assert!(legacy.validate().is_ok(), "{:?}", legacy.validate());

        let with_ends = def(
            vec![
                node("s", "start"),
                node("c", "condition"),
                node("t", "script"),
                node("e", "end"),
            ],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"t","port":"yes"}),
                json!({"from":"t","to":"e"}),
            ],
        );
        assert!(with_ends.validate().is_ok(), "{:?}", with_ends.validate());

        let bad_port = def(
            vec![
                node("s", "start"),
                node("c", "condition"),
                node("t", "script"),
                node("e", "end"),
            ],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"t","port":"maybe"}),
                json!({"from":"t","to":"e"}),
            ],
        );
        let err = bad_port.validate().unwrap_err();
        assert!(
            err.contains("端口必须是 yes/else"),
            "报错应列出该节点全部合法端口：{err}"
        );

        let stray_port = def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![
                json!({"from":"s","to":"n","port":"true"}),
                json!({"from":"n","to":"e"}),
            ],
        );
        assert!(stray_port.validate().unwrap_err().contains("不能带端口"));
    }

    /// start 不得有入边，end 不得有出边。
    #[test]
    fn start_has_no_incoming_and_end_has_no_outgoing() {
        let bad_start = def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![json!({"from":"n","to":"s"}), json!({"from":"s","to":"e"})],
        );
        assert!(bad_start.validate().unwrap_err().contains("start 节点"));

        // end 出边也违规
        let bad_end = def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![
                json!({"from":"s","to":"n"}),
                json!({"from":"n","to":"e"}),
                json!({"from":"e","to":"n"}),
            ],
        );
        assert!(bad_end.validate().unwrap_err().contains("end 节点"));
    }

    /// 环与不可达节点都要被拒；孤岛形状由「没有入边」或「环」拦下。
    #[test]
    fn cycles_and_unreachable_nodes_are_rejected() {
        let cyclic = def(
            vec![node("s", "start"), node("n", "script"), node("e", "end")],
            vec![
                json!({"from":"s","to":"n"}),
                json!({"from":"n","to":"n"}), // 自环：先被自环规则拦下
                json!({"from":"n","to":"e"}),
            ],
        );
        assert!(cyclic.validate().unwrap_err().contains("自环"));

        // 两节点互成环（nodes_scope 那一类用例的形状）
        let two_loop = def(
            vec![
                node("s", "start"),
                node("n", "script"),
                node("m", "script"),
                node("e", "end"),
            ],
            vec![
                json!({"from":"s","to":"n"}),
                json!({"from":"n","to":"m"}),
                json!({"from":"m","to":"n"}),
                json!({"from":"m","to":"e"}),
            ],
        );
        assert!(two_loop.validate().unwrap_err().contains("环"));

        // 中间节点没有入边：永远触发不了
        let no_incoming = def(
            vec![node("s", "start"), node("dead", "script"), node("e", "end")],
            vec![json!({"from":"s","to":"e"})],
        );
        assert!(no_incoming.validate().unwrap_err().contains("没有入边"));

        // 「不可达」分支其实是防御性的：非 start 节点都被要求有一条入边，所以
        // 任何不可达节点沿入边往上走必然撞到环（跑不出有限图）或被「没有入边」
        // 先拦下。两种形状各验一条，钉住这个结论——日后若有人加出第三条漏网的
        // 形状，这里会响。
        let acyclic_island = def(
            vec![
                node("s", "start"),
                node("e", "end"),
                node("a", "script"),
                node("b", "script"),
            ],
            vec![json!({"from":"s","to":"e"}), json!({"from":"a","to":"b"})],
        );
        assert!(
            acyclic_island.validate().unwrap_err().contains("没有入边"),
            "无环孤岛必被「没有入边」拦下"
        );
        let cyclic_island = def(
            vec![
                node("s", "start"),
                node("e", "end"),
                node("a", "script"),
                node("b", "script"),
            ],
            vec![
                json!({"from":"s","to":"e"}),
                json!({"from":"a","to":"b"}),
                json!({"from":"b","to":"a"}),
            ],
        );
        assert!(
            cyclic_island.validate().unwrap_err().contains("环"),
            "成环孤岛必被「环」拦下"
        );
    }

    /// 参数校验按类型生效：缺必填被拒，http method 白名单大小写不敏感。
    #[test]
    fn node_params_are_validated_per_kind() {
        for (kind, params, needle) in [
            ("script", json!({}), "code"),
            ("condition", json!({}), "cases"),
            ("sub_workflow", json!({}), "workflow_id"),
        ] {
            let d = def(
                vec![
                    node("s", "start"),
                    json!({"id": "n", "type": kind, "params": params}),
                    node("e", "end"),
                ],
                vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
            );
            assert!(
                d.validate().unwrap_err().contains(needle),
                "{kind} 应缺 {needle}"
            );
        }

        // http_call：url 必填，method 大小写不敏感且受白名单约束
        for method in ["GET", "get", "Put", "delete"] {
            let d = def(
                vec![
                    node("s", "start"),
                    json!({"id":"n","type":"http_call",
                           "params":{"url":"http://x","method":method}}),
                    node("e", "end"),
                ],
                vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
            );
            assert!(d.validate().is_ok(), "{method} 应被接受");
        }
        for method in ["HEAD", "FETCH", ""] {
            let d = def(
                vec![
                    node("s", "start"),
                    json!({"id":"n","type":"http_call",
                           "params":{"url":"http://x","method":method}}),
                    node("e", "end"),
                ],
                vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
            );
            assert!(d.validate().is_err(), "{method:?} 应被拒绝");
        }
    }

    /// `${}` 模板参数在建图期放行、执行期判定（DESIGN.md §10.2、§10）：
    /// 模板 method 通过；标量 mapping 仍被拒绝。
    #[test]
    fn template_params_pass_validation_while_ambiguous_forms_are_rejected() {
        /// 校验一个指定类型与参数的节点定义，返回校验结果。
        fn check(kind: &str, params: Value) -> Result<(), String> {
            let d = def(
                vec![
                    node("s", "start"),
                    json!({"id": "n", "type": kind, "params": params}),
                    node("e", "end"),
                ],
                vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
            );
            d.validate()
        }

        assert!(check(
            "http_call",
            json!({"url": "http://x", "method": "${input.m}"})
        )
        .is_ok());

        // input_mapping：对象 / 非空模板串放行，其余拒绝
        assert!(check(
            "sub_workflow",
            json!({"workflow_id": "c", "input_mapping": {"a": "${input.x}"}})
        )
        .is_ok());
        assert!(check(
            "sub_workflow",
            json!({"workflow_id": "c", "input_mapping": "${nodes.n1}"})
        )
        .is_ok());
        assert!(check(
            "sub_workflow",
            json!({"workflow_id": "c", "input_mapping": 7})
        )
        .is_err());
        assert!(check(
            "sub_workflow",
            json!({"workflow_id": "c", "input_mapping": ""})
        )
        .is_err());
    }

    /// condition 的多个端口不得指向同一节点。
    ///
    /// 这个形状曾被 validate 放行，运行期后果是**静默数据丢失**：condition 求值
    /// 为真、走了 true 分支，但目标节点因 false 那条出边判为 Unsatisfied 而被
    /// 整个跳过（§6.2 的 AND-join 规则），run 仍记 `succeeded`、输出为 null。
    /// 建图期拒掉。互斥分支指向**不同**节点后合流是另一回事，见
    /// `and_join_skips_when_one_branch_skipped`。
    #[test]
    fn condition_ports_must_target_distinct_nodes() {
        let dup = def(
            vec![node("s", "start"), node("c", "condition"), node("e", "end")],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"e","port":"yes"}),
                json!({"from":"c","to":"e","port":"else"}),
            ],
        );
        let err = dup.validate().unwrap_err();
        assert!(
            err.contains("多个端口不能指向同一节点"),
            "condition 两端口指同一节点应在建图期被拒：{err}"
        );

        // 端口指向不同节点是合法形状（普通 if/else）
        let distinct = def(
            vec![
                node("s", "start"),
                node("c", "condition"),
                node("t", "script"),
                node("f", "script"),
                node("e", "end"),
            ],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"t","port":"yes"}),
                json!({"from":"c","to":"f","port":"else"}),
                json!({"from":"t","to":"e"}),
            ],
        );
        assert!(distinct.validate().is_ok(), "{:?}", distinct.validate());
        // 旧版写法的两个端口同样不得指向同一节点
        let legacy_dup = def(
            vec![
                node("s", "start"),
                json!({"id": "c", "type": "condition", "params": {"expr": "true"}}),
                node("e", "end"),
            ],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"e","port":"true"}),
                json!({"from":"c","to":"e","port":"false"}),
            ],
        );
        assert!(legacy_dup
            .validate()
            .unwrap_err()
            .contains("多个端口不能指向同一节点"));

        // 同一对 (from,to) 重复边仍由「重复的边」规则先拦下（port 不同故不算重复）
        let same_target_same_port = def(
            vec![node("s", "start"), node("c", "condition"), node("e", "end")],
            vec![
                json!({"from":"s","to":"c"}),
                json!({"from":"c","to":"e","port":"yes"}),
                json!({"from":"c","to":"e","port":"yes"}),
            ],
        );
        assert!(
            same_target_same_port
                .validate()
                .unwrap_err()
                .contains("重复的边"),
            "同端口重复边仍归「重复的边」规则"
        );
    }

    /// 多分支 condition 的参数规则：cases 非空、id 合法且唯一、不占保留名、
    /// expr 非空；旧版 expr 写法与 cases 互斥。
    #[test]
    fn condition_cases_are_validated() {
        let check = |params: Value| -> Result<(), String> {
            validate_params(
                &serde_json::from_value(json!({"id": "c", "type": "condition", "params": params}))
                    .unwrap(),
                NodeType::Condition,
            )
        };
        // 合法：多分支 + 可选 label
        assert!(check(json!({"cases": [
            {"id": "big", "label": "大额", "expr": "input.amount > 1000"},
            {"id": "mid", "expr": "input.amount > 100"}
        ]}))
        .is_ok());
        // 合法：旧版单条件写法
        assert!(check(json!({"expr": "input.ok"})).is_ok());
        // 缺失 / 空数组 / 非数组 / 两种写法并存
        assert!(check(json!({})).unwrap_err().contains("缺少参数 cases"));
        assert!(check(json!({"cases": []}))
            .unwrap_err()
            .contains("至少需要一条分支"));
        assert!(check(json!({"cases": "big"}))
            .unwrap_err()
            .contains("必须是数组"));
        assert!(
            check(json!({"cases": [{"id": "a", "expr": "true"}], "expr": "true"}))
                .unwrap_err()
                .contains("不能同时出现")
        );
        assert!(check(json!({"expr": "  "}))
            .unwrap_err()
            .contains("缺少参数 expr"));
        // 分支项形态：非对象 / 缺 id / id 非法 / 保留名 / 重复 / 缺 expr / label 类型
        assert!(check(json!({"cases": ["big"]}))
            .unwrap_err()
            .contains("必须是对象"));
        assert!(check(json!({"cases": [{"expr": "true"}]}))
            .unwrap_err()
            .contains("缺少合法的 id"));
        assert!(check(json!({"cases": [{"id": "  ", "expr": "true"}]}))
            .unwrap_err()
            .contains("缺少合法的 id"));
        assert!(check(json!({"cases": [{"id": "a b", "expr": "true"}]}))
            .unwrap_err()
            .contains("缺少合法的 id"));
        assert!(
            check(json!({"cases": [{"id": "x".repeat(65), "expr": "true"}]}))
                .unwrap_err()
                .contains("缺少合法的 id")
        );
        assert!(check(json!({"cases": [{"id": "in", "expr": "true"}]}))
            .unwrap_err()
            .contains("保留名"));
        assert!(check(json!({"cases": [{"id": "else", "expr": "true"}]}))
            .unwrap_err()
            .contains("保留名"));
        assert!(check(
            json!({"cases": [{"id": "a", "expr": "true"}, {"id": "a", "expr": "false"}]})
        )
        .unwrap_err()
        .contains("id 重复"));
        assert!(check(json!({"cases": [{"id": "a"}]}))
            .unwrap_err()
            .contains("缺少表达式"));
        assert!(
            check(json!({"cases": [{"id": "a", "expr": "true", "label": 7}]}))
                .unwrap_err()
                .contains("label 必须是字符串")
        );
    }

    /// 端口推导与参数形态一致：多分支 = 分支 id + else；旧版 = true/false。
    #[test]
    fn condition_ports_follow_the_declared_cases() {
        let multi = json!({"cases": [{"id": "big", "expr": "1"}, {"id": "mid", "expr": "0"}]});
        assert_eq!(
            condition_cases(&multi),
            Some(vec![
                ConditionCase {
                    id: "big".into(),
                    expr: "1".into()
                },
                ConditionCase {
                    id: "mid".into(),
                    expr: "0".into()
                },
            ])
        );
        assert_eq!(
            condition_ports(&multi),
            Some(vec!["big".into(), "mid".into(), "else".into()])
        );
        let legacy = json!({"expr": "input.ok"});
        assert_eq!(
            condition_ports(&legacy),
            Some(vec!["true".into(), "false".into()])
        );
        // 不合法的形态不猜端口：留给建图期校验报错
        assert_eq!(condition_ports(&json!({"cases": "big"})), None);
        assert_eq!(condition_ports(&json!({})), None);
    }

    /// 重试策略的缺省值与夹取：至少一次、超大值夹到 u32::MAX。
    #[test]
    fn retry_policy_defaults_and_clamps() {
        assert_eq!(
            RetryPolicy::from_params(&json!({"retry":{"max_attempts":1u64 << 40}})).max_attempts,
            u32::MAX
        );

        // 无 retry：1 次不重试、0 退避
        assert_eq!(
            RetryPolicy::from_params(&json!({})),
            RetryPolicy {
                max_attempts: 1,
                backoff_ms: 0
            }
        );
        assert_eq!(
            RetryPolicy::default(),
            RetryPolicy {
                max_attempts: 1,
                backoff_ms: 0
            }
        );
        // 0 被抬到 1：max_attempts 永远至少一次
        assert_eq!(
            RetryPolicy::from_params(&json!({"retry": {"max_attempts": 0, "backoff_ms": 9}})),
            RetryPolicy {
                max_attempts: 1,
                backoff_ms: 9
            }
        );
        // 缺 backoff_ms 用 0
        assert_eq!(
            RetryPolicy::from_params(&json!({"retry": {"max_attempts": 5}})),
            RetryPolicy {
                max_attempts: 5,
                backoff_ms: 0
            }
        );
    }

    /// 节点类型词汇表：wire 名往返、ALL 登记齐全、副作用标记正确。
    #[test]
    fn node_type_vocabulary_round_trips_and_flags_side_effects() {
        for kind in [
            "start",
            "end",
            "script",
            "condition",
            "http_call",
            "human_task",
            "input",
            "sub_workflow",
            "harness",
            "email",
            "llm",
        ] {
            let parsed = NodeType::parse(kind).unwrap_or_else(|| panic!("{kind} 应可解析"));
            assert_eq!(parsed.as_str(), kind, "{kind} 应原样往返");
        }
        assert_eq!(NodeType::ALL.len(), 11, "新类型必须登记进 ALL");
        for kind in NodeType::ALL {
            assert_eq!(
                kind.descriptor()["type"],
                json!(kind.as_str()),
                "{kind:?} 的 descriptor.type 必须与词汇表一致"
            );
        }
        assert!(NodeType::parse("nope").is_none());
        assert!(NodeType::parse("").is_none());
        // 已删除的内置类型不再是词汇表成员：存量定义按「类型未知」诊断。
        assert!(NodeType::parse("delay").is_none());
        assert!(NodeType::parse("parallel").is_none());

        // http_call / harness / email 有外部副作用（崩溃后不可安全重放）
        for kind in [
            NodeType::HttpCall,
            NodeType::Harness,
            NodeType::Email,
            NodeType::Llm,
        ] {
            assert!(kind.has_side_effect(), "{kind:?} 应有副作用");
        }
        for kind in [
            NodeType::Start,
            NodeType::End,
            NodeType::Script,
            NodeType::Condition,
            NodeType::HumanTask,
            NodeType::Input,
            NodeType::SubWorkflow,
        ] {
            assert!(!kind.has_side_effect(), "{kind:?} 不该有副作用");
        }
    }

    #[test]
    fn execution_slot_routes_egress_agent_and_plugins_without_a_second_table() {
        let node = |kind: &str, params: serde_json::Value| -> Node {
            serde_json::from_value(json!({"id":"n","type":kind,"params":params})).unwrap()
        };
        assert_eq!(
            node("http_call", json!({})).execution_slot(),
            ExecutionSlot::Egress
        );
        assert_eq!(
            node("email", json!({})).execution_slot(),
            ExecutionSlot::Egress
        );
        let llm = node("llm", json!({}));
        assert_eq!(llm.execution_slot(), ExecutionSlot::Egress);
        assert_eq!(llm.plugin_type(), Some("llm"));
        let command = node("harness", json!({"mode":"command"}));
        assert_eq!(command.execution_slot(), ExecutionSlot::Inline);
        assert_eq!(command.plugin_type(), None);
        assert!(!command.is_harness_agent());
        let agent = node("harness", json!({"mode":"agent"}));
        assert_eq!(agent.execution_slot(), ExecutionSlot::Agent);
        assert_eq!(agent.plugin_type(), Some("harness"));
        assert!(agent.is_harness_agent());
        let condition = node("condition", json!({"cases": [{"id": "a", "expr": "true"}]}));
        assert_eq!(condition.execution_slot(), ExecutionSlot::Inline);
        assert_eq!(condition.plugin_type(), None);
        assert!(!condition.kind().unwrap().has_side_effect());
        let dynamic = node("playwright", json!({}));
        assert_eq!(dynamic.execution_slot(), ExecutionSlot::Plugin);
        assert_eq!(dynamic.plugin_type(), Some("playwright"));
    }

    /// x-secret 参数只在 email 与 harness 上，键名都是 `api_key`。
    ///
    /// 清单已从 descriptor 派生（`x-secret: true` 扫描），所以这里断言的是
    /// 「哪些类型该有密钥」这个业务事实，而不是「派生是否一致」——后者已由
    /// 派生本身保证，再写一遍只是同义反复。
    #[test]
    fn secret_params_are_the_expected_keys() {
        assert_eq!(NodeType::Email.secret_params(), vec!["api_key"]);
        assert_eq!(NodeType::Harness.secret_params(), vec!["api_key"]);
        for kind in NodeType::ALL {
            let expected = matches!(kind, NodeType::Email | NodeType::Harness);
            assert_eq!(
                !kind.secret_params().is_empty(),
                expected,
                "{} 的密钥参数清单与预期不符",
                kind.as_str()
            );
        }
    }

    /// `required` 与 `validate_params` 共用一份：建图期拒掉的参数，必须正好是
    /// descriptor 声明为 required 且节点没填的那些。
    ///
    /// 必填清单已从 descriptor 派生，所以「一致」不需要测；这里测的是**派生之后
    /// 校验规则仍成立**：逐个把 required 参数挖空，都必须被拒。
    ///
    /// 校验在第一个缺失处就返回（不逐条报全），所以断言的是「被拒 + 报错点名了
    /// 某个 required 参数」，而不是恰好是当前挖空的那个。
    #[test]
    fn required_params_are_actually_enforced_by_validate() {
        for kind in NodeType::ALL {
            if matches!(kind, NodeType::Start | NodeType::End) {
                continue;
            }
            for key in kind.required_params() {
                // 只带 start / end 与本节点（params 为空）：所有 required 都缺
                let bare = def(
                    vec![
                        node("s", "start"),
                        json!({"id":"n","type":kind.as_str(),"params":{}}),
                        node("e", "end"),
                    ],
                    vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
                );
                let err = bare
                    .validate()
                    .expect_err(&format!("{}({key}) 缺失时必须被拒", kind.as_str()));
                assert!(
                    kind.required_params().iter().any(|k| err.contains(k)),
                    "{}({key}) 缺失时的报错应点名某个 required 参数，实际：{err}",
                    kind.as_str()
                );
            }
        }
    }

    /// `opaque_params`（不参与 `${}` 展开的代码字段）只有 script.code 与
    /// condition 的 cases / 旧版 expr——harness.prompt / email.body 虽是
    /// `x-widget: code`，但**要**被展开，所以不能带 `x-opaque`。
    #[test]
    fn opaque_params_are_exactly_the_js_bearing_fields() {
        assert_eq!(NodeType::Script.opaque_params(), vec!["code"]);
        let mut condition = NodeType::Condition.opaque_params();
        condition.sort_unstable();
        assert_eq!(condition, vec!["cases", "expr"]);
        for kind in NodeType::ALL {
            let is_js_host = matches!(kind, NodeType::Script | NodeType::Condition);
            assert_eq!(
                !kind.opaque_params().is_empty(),
                is_js_host,
                "{} 的 opaque 字段清单与预期不符：{:?}",
                kind.as_str(),
                kind.opaque_params()
            );
        }
        // 带 x-widget: code 但要展开的两个字段，不得被误标为 opaque
        for (kind, key) in [(NodeType::Harness, "prompt"), (NodeType::Email, "body")] {
            assert!(
                !kind.opaque_params().contains(&key),
                "{kind:?}.{key} 是用户数据（要展开），不能标 x-opaque"
            );
        }
    }

    /// `NODE_TYPE_TABLE` 是变体清单的唯一来源：与 enum 双向覆盖，且字符串唯一。
    ///
    /// `ALL` 的长度与 enum 变体数都由类型标注编译期保证；这条守的是**内容**——
    /// 表里漏一个变体会让 `as_str` 对它 panic，重复会让 `parse` 少认一个类型。
    #[test]
    fn node_type_table_is_exhaustive() {
        // 表 → ALL：每项都在，且顺序一致（descriptor 用下标取值，顺序错了会串）
        let from_table: Vec<NodeType> = NODE_TYPE_TABLE.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            from_table,
            NodeType::ALL.to_vec(),
            "表与 ALL 的内容或顺序不一致"
        );
        // 字符串唯一：重复会让 parse 静默丢掉后面的类型
        let mut names: Vec<&str> = NODE_TYPE_TABLE.iter().map(|(_, n)| *n).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), NODE_TYPE_TABLE.len(), "表里有重复的类型名");
        // ALL → 表：每个变体都能查到自己的名字（as_str 的 expect 不该触发）
        for kind in NodeType::ALL {
            let name = kind.as_str();
            assert_eq!(NodeType::parse(name), Some(kind), "{kind:?} 的往返断了");
            // descriptor 的 type 字段由表注入，必须等于 as_str
            assert_eq!(
                kind.descriptor()["type"].as_str(),
                Some(name),
                "{} 的 descriptor.type 与 as_str 不一致",
                kind.as_str()
            );
        }
        assert_eq!(NodeType::parse("nope"), None);
    }

    /// harness / email 的必填参数校验。
    #[test]
    fn harness_and_email_require_their_params() {
        let harness = def(
            vec![
                node("s", "start"),
                json!({"id": "n", "type": "harness", "params": {"command": "kimi"}}),
                node("e", "end"),
            ],
            vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
        );
        let err = harness.validate().unwrap_err();
        assert!(err.contains("prompt"), "{err}");

        let ok = def(
            vec![
                node("s", "start"),
                json!({"id": "n", "type": "harness", "params": {"command": "kimi", "prompt": "p"}}),
                node("e", "end"),
            ],
            vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
        );
        assert!(ok.validate().is_ok());

        let email = def(
            vec![
                node("s", "start"),
                json!({"id": "n", "type": "email", "params": {"api_key": "K", "from": "a@b.c"}}),
                node("e", "end"),
            ],
            vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
        );
        let err = email.validate().unwrap_err();
        assert!(err.contains("to"), "{err}");
    }

    /// harness 模式契约：mode 枚举、条件必填、跨模式参数拒绝、
    /// workdir 字面量约束、semantics=1 拒绝 agent。
    #[test]
    fn harness_mode_validation() {
        let harness_def = |params: Value, semantics: u32| {
            def_with_semantics(
                vec![
                    node("s", "start"),
                    json!({"id": "n", "type": "harness", "params": params}),
                    node("e", "end"),
                ],
                vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
                semantics,
            )
        };
        // mode 模板 / 未知值拒绝
        for mode in ["${input.x}", "agentic", "Command"] {
            let err = harness_def(json!({"mode": mode, "command": "kimi", "prompt": "p"}), 2)
                .validate()
                .unwrap_err();
            assert!(err.contains("mode"), "{err}");
        }
        // command 模式缺 command（required 已不含它）
        let err = harness_def(json!({"prompt": "p"}), 2)
            .validate()
            .unwrap_err();
        assert!(err.contains("command"), "{err}");
        // command 模式带 api_key：跨模式拒绝
        let err = harness_def(json!({"command": "kimi", "prompt": "p", "api_key": "K"}), 2)
            .validate()
            .unwrap_err();
        assert!(err.contains("api_key"), "{err}");
        // agent 模式：缺 api_key / 相对路径 / 模板 workdir / 带 command / 带非空 args
        //（workdir 可选：缺省 = executor 的随机临时沙箱）
        assert!(
            harness_def(json!({"mode": "agent", "prompt": "p", "api_key": "K"}), 2)
                .validate()
                .is_ok(),
            "缺省 workdir 应合法（临时沙箱）"
        );
        let err = harness_def(
            json!({"mode": "agent", "prompt": "p", "workdir": "/tmp/w"}),
            2,
        )
        .validate()
        .unwrap_err();
        assert!(err.contains("api_key"), "{err}");
        let err = harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "tmp/w"}),
            2,
        )
        .validate()
        .unwrap_err();
        assert!(err.contains("绝对"), "{err}");
        let err = harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "${input.w}"}),
            2,
        )
        .validate()
        .unwrap_err();
        assert!(err.contains("模板"), "{err}");
        let err = harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "/tmp/w", "command": "kimi"}),
            2,
        )
        .validate()
        .unwrap_err();
        assert!(err.contains("command"), "{err}");
        let err = harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "/tmp/w", "args": ["-x"]}),
            2,
        )
        .validate()
        .unwrap_err();
        assert!(err.contains("args"), "{err}");
        // 合法 agent 节点（semantics=2）
        assert!(harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "/tmp/w"}),
            2
        )
        .validate()
        .is_ok());
        // 空 args 在 agent 模式下可容忍（等价未设置）
        assert!(harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "/tmp/w", "args": []}),
            2
        )
        .validate()
        .is_ok());

        // semantics=1 + agent 节点：保存期拒绝
        let err = harness_def(
            json!({"mode": "agent", "prompt": "p", "api_key": "K", "workdir": "/tmp/w"}),
            1,
        )
        .validate()
        .unwrap_err();
        assert!(err.contains("semantics=1"), "{err}");
        // semantics=1 + command 节点不受影响
        assert!(harness_def(json!({"command": "kimi", "prompt": "p"}), 1)
            .validate()
            .is_ok());
    }

    /// input 节点的 fields：必填、必须是数组、每项含非空 key。
    #[test]
    fn input_node_fields_validation() {
        let input_def = |fields: Value| {
            def(
                vec![
                    node("s", "start"),
                    json!({"id": "n", "type": "input", "params": {"fields": fields}}),
                    node("e", "end"),
                ],
                vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
            )
        };
        // 缺 fields / 形态非法 / 空 key 都被拒
        let bare = def(
            vec![
                node("s", "start"),
                json!({"id": "n", "type": "input", "params": {}}),
                node("e", "end"),
            ],
            vec![json!({"from":"s","to":"n"}), json!({"from":"n","to":"e"})],
        );
        assert!(bare.validate().unwrap_err().contains("fields"));
        assert!(input_def(json!("not-array")).validate().is_err());
        assert!(input_def(json!([{"label": "无 key"}])).validate().is_err());
        assert!(input_def(json!([{"key": "  "}])).validate().is_err());
        // 合法：key + 可选 label/default；${} 模板放行到执行期
        assert!(
            input_def(json!([{"key": "token", "label": "令牌"}, {"key": "n", "default": 1}]))
                .validate()
                .is_ok()
        );
        assert!(input_def(json!("${input.fields}")).validate().is_ok());
    }

    /// 各类图访问器：节点直查、类型查询、起止节点与出入边。
    #[test]
    fn graph_accessors_and_lookup() {
        let d = linear();
        assert_eq!(d.node("n").unwrap().kind(), Some(NodeType::Script));
        assert!(d.node("nope").is_none());
        assert_eq!(d.node_type("n"), Some(NodeType::Script));
        assert_eq!(d.start_node().unwrap().id, "s");
        assert_eq!(d.incoming("n").len(), 1);
        assert_eq!(d.outgoing("s").len(), 1);
        assert_eq!(d.incoming("s").len(), 0, "start 没有入边");
        assert_eq!(d.outgoing("e").len(), 0, "end 没有出边");
    }

    /// 邻接索引是纯缓存：**绝不进入序列化**。
    ///
    /// `flow_journal::query::definition_checksum` 按 `serde_json::to_vec(definition)`
    /// 算 checksum 决定「相同定义复用版本号」。索引一旦进了序列化，每个
    /// definition 的 checksum 都会掺入缓存内容，版本复用契约当场失效。
    #[test]
    fn adjacency_index_never_enters_serialization() {
        let d = linear();
        // 先访问一次把索引建出来（有缓存的实例 vs 干净实例）
        assert_eq!(d.incoming_count("n"), 1);
        assert_eq!(d.outgoing_count("s"), 1);
        let after_cache = serde_json::to_string(&d).unwrap();

        let fresh = linear(); // 全新反序列化，索引未建
        let before_cache = serde_json::to_string(&fresh).unwrap();
        assert_eq!(
            before_cache, after_cache,
            "建索引前后序列化字节必须完全一致"
        );
        // 反序列化回来仍然相等（PartialEq 手动实现，不含缓存）
        assert_eq!(fresh, d);
    }

    /// 索引访问器与全扫描实现必须给出同一答案（邻接分组最容易写错的形状：
    /// 入/出边搞反、重复边、指向不存在节点的边）。
    #[test]
    fn indexed_accessors_match_linear_scan() {
        let d = def(
            vec![
                node("s", "start"),
                node("a", "script"),
                node("b", "script"),
                node("c", "condition"),
                node("e", "end"),
            ],
            vec![
                json!({"from": "s", "to": "a"}),
                json!({"from": "a", "to": "b"}),
                json!({"from": "b", "to": "c"}),
                json!({"from": "c", "to": "e", "port": "true"}),
                json!({"from": "c", "to": "a", "port": "false"}),
            ],
        );
        for id in ["s", "a", "b", "c", "e", "nope"] {
            let linear_in: Vec<_> = d.edges.iter().filter(|e| e.to == id).collect();
            let linear_out: Vec<_> = d.edges.iter().filter(|e| e.from == id).collect();
            assert_eq!(d.incoming(id), linear_in, "incoming({id}) 不一致");
            assert_eq!(d.outgoing(id), linear_out, "outgoing({id}) 不一致");
            assert_eq!(d.incoming_count(id), linear_in.len());
            assert_eq!(d.outgoing_count(id), linear_out.len());
            assert_eq!(d.node(id).is_some(), d.nodes.iter().any(|n| n.id == id));
        }
        // 重复边也要两条都在（去重是 validate 的职责，不是索引的）
        let dup = def(
            vec![node("s", "start"), node("a", "script"), node("e", "end")],
            vec![
                json!({"from": "s", "to": "a"}),
                json!({"from": "s", "to": "a"}),
                json!({"from": "a", "to": "e"}),
            ],
        );
        assert_eq!(dup.incoming_count("a"), 2, "重复边不应被索引悄悄去重");
    }

    /// 防回退护栏：`validate` 不得退回 O(N·E) 全扫描。1000 节点 / 2000 边
    /// 的宽图，全扫描版本要跑百万次边比较；带索引的版本是线性的。
    #[test]
    fn validate_scales_linearly_on_a_wide_graph() {
        const N: usize = 2000; // script 节点数，另有 start 与 end
        let mut nodes: Vec<Value> = vec![json!({"id": "s", "type": "start"})];
        for i in 0..N {
            nodes.push(json!({"id": format!("n{i}"), "type": "script",
                             "params": {"code": "return 1;"}}));
        }
        nodes.push(json!({"id": "e", "type": "end"}));

        let mut edges: Vec<Value> = vec![json!({"from": "s", "to": "n0"})];
        for i in 0..N {
            if i + 1 < N {
                // 链式（保证可达）+ 短程扇出（保证入度/出度都非平凡），
                // 边一律从小 id 指向大 id → 无环
                edges.push(json!({"from": format!("n{i}"), "to": format!("n{}", i + 1)}));
                for j in 2..=3 {
                    if i + j < N {
                        edges.push(json!({"from": format!("n{i}"), "to": format!("n{}", i + j)}));
                    }
                }
            } else {
                edges.push(json!({"from": format!("n{i}"), "to": "e"}));
            }
        }

        let d = def(nodes, edges);
        assert!(d.validate().is_ok(), "宽图应当是合法 DAG");
        let started = std::time::Instant::now();
        assert!(d.validate().is_ok());
        let elapsed = started.elapsed();
        // release 实测：N=2000 时带索引约 2.3ms、全扫 incoming 约 15.3ms；
        // debug 下两者都慢一个量级。阈值取 250ms：既能真的红（去掉索引后
        // debug 宽图远超它），又不随机器波动误报。守的是「索引没被绕过」，
        // 不是绝对性能。
        assert!(
            elapsed.as_millis() < 250,
            "validate 在 {N} 节点宽图上耗时 {elapsed:?}——邻接索引被绕过了？"
        );
    }

    // ---- 权限块（09 §3.5）：字段兼容、保存期校验与诊断 ----

    fn permissions_block(allow: Value) -> Value {
        json!({"version": 1, "mode": "execute", "allow": allow})
    }

    #[test]
    fn permissions_field_roundtrips_without_touching_legacy_bytes() {
        // legacy 定义反序列化 → 再序列化，字节不含 permissions（checksum 契约）。
        let legacy = json!({
            "semantics": 2,
            "nodes": [
                {"id": "s", "type": "start"},
                {"id": "c", "type": "script", "params": {"code": "return 1;"}},
                {"id": "e", "type": "end"}
            ],
            "edges": [
                {"from": "s", "to": "c"}, {"from": "c", "to": "e"}
            ]
        });
        let definition: Definition = serde_json::from_value(legacy).unwrap();
        assert!(definition.permissions.is_none());
        let encoded = serde_json::to_value(&definition).unwrap();
        assert!(encoded.get("permissions").is_none(), "{encoded}");
        for node in encoded["nodes"].as_array().unwrap() {
            assert!(node.get("permissions").is_none(), "{node}");
        }
        // 编码幂等：再解析再编码字节一致（版本复用依赖它）。
        let again: Definition = serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(serde_json::to_value(&again).unwrap(), encoded);

        // 带权限块的定义解析成功并保留节点层。
        let governed = json!({
            "semantics": 2,
            "permissions": permissions_block(json!([
                {"id": "api", "action": "net", "methods": ["POST"],
                 "url_prefix": "https://api.example.com/", "approval": "auto"}
            ])),
            "nodes": [
                {"id": "s", "type": "start"},
                {"id": "h", "type": "http_call", "params": {
                    "url": "https://api.example.com/x", "method": "POST"},
                 "permissions": {"mode": "inherit"}},
                {"id": "e", "type": "end"}
            ],
            "edges": [
                {"from": "s", "to": "h"}, {"from": "h", "to": "e"}
            ]
        });
        let definition: Definition = serde_json::from_value(governed).unwrap();
        assert_eq!(definition.permissions.as_ref().unwrap().allow.len(), 1);
        assert_eq!(
            definition
                .node("h")
                .unwrap()
                .permissions
                .as_ref()
                .unwrap()
                .clone(),
            flow_dto::permission::NodePermissions::Inherit
        );
        assert!(definition.validate().is_ok());
    }

    #[test]
    fn permissions_need_a_workflow_block_and_closed_sets() {
        // semantics=1 + 权限块：策略随 run 冻结，v1 语义同样可声明。
        let mut v1 = json!({
            "nodes": [{"id": "s", "type": "start"}, {"id": "e", "type": "end"}],
            "edges": [{"from": "s", "to": "e"}],
            "permissions": permissions_block(json!([]))
        });
        v1["semantics"] = json!(1);
        let definition: Definition = serde_json::from_value(v1).unwrap();
        assert!(definition.validate().is_ok());

        // 节点权限但工作流无权限块：拒绝。
        let orphan = json!({
            "semantics": 2,
            "nodes": [
                {"id": "s", "type": "start"},
                {"id": "c", "type": "script", "params": {"code": "return 1;"},
                 "permissions": {"mode": "inherit"}},
                {"id": "e", "type": "end"}
            ],
            "edges": [{"from": "s", "to": "c"}, {"from": "c", "to": "e"}]
        });
        let definition: Definition = serde_json::from_value(orphan).unwrap();
        let err = definition.validate().unwrap_err();
        assert!(err.contains("工作流未声明 permissions"), "{err}");

        // 未知版本 / 未知动作：解析期拒绝（flow-dto 闭集）。
        let bad_version = json!({
            "semantics": 2,
            "permissions": {"version": 99, "mode": "execute"},
            "nodes": [{"id": "s", "type": "start"}, {"id": "e", "type": "end"}],
            "edges": [{"from": "s", "to": "e"}]
        });
        assert!(serde_json::from_value::<Definition>(bad_version).is_err());
        let bad_action = json!({
            "semantics": 2,
            "permissions": permissions_block(json!(
                [{"id": "x", "action": "teleport", "approval": "auto"}]
            )),
            "nodes": [{"id": "s", "type": "start"}, {"id": "e", "type": "end"}],
            "edges": [{"from": "s", "to": "e"}]
        });
        assert!(serde_json::from_value::<Definition>(bad_action).is_err());
    }

    #[test]
    fn side_effect_nodes_cover_builtin_and_dynamic() {
        let definition = def(
            vec![
                json!({"id": "s", "type": "start"}),
                json!({"id": "h", "type": "http_call", "params": {
                    "url": "https://a.b/", "method": "GET"}}),
                json!({"id": "c", "type": "script", "params": {"code": "return 1;"}}),
                json!({"id": "p", "type": "echo", "params": {}}),
                json!({"id": "e", "type": "end"}),
            ],
            vec![
                json!({"from": "s", "to": "h"}),
                json!({"from": "h", "to": "c"}),
                json!({"from": "c", "to": "p"}),
                json!({"from": "p", "to": "e"}),
            ],
        );
        let ids: Vec<&str> = definition
            .side_effect_nodes()
            .iter()
            .map(|n| n.id.as_str())
            .collect();
        // 动态自定义节点与内置副作用同等待遇（决策 2：legacy 门一并拒绝）。
        assert_eq!(ids, vec!["h", "p"]);
    }

    #[test]
    fn permission_diagnostics_flag_overreach_and_ask_override() {
        let definition: Definition = serde_json::from_value(json!({
            "semantics": 2,
            "permissions": permissions_block(json!([
                {"id": "api-ask", "action": "net", "methods": ["POST"],
                 "url_prefix": "https://api.example.com/", "approval": "ask"},
                {"id": "key", "action": "secret", "names": ["k"], "approval": "auto"}
            ])),
            "nodes": [
                {"id": "s", "type": "start"},
                {"id": "h", "type": "http_call", "params": {
                    "url": "https://api.example.com/x", "method": "POST"},
                 "permissions": {"mode": "restrict", "allow": [
                    {"id": "n1", "action": "net", "methods": ["POST"],
                     "url_prefix": "https://api.example.com/", "approval": "auto"},
                    {"id": "n2", "action": "secret", "names": ["other"], "approval": "auto"},
                    {"id": "n3", "action": "file_write", "path": "out.txt", "approval": "auto"}
                 ]}},
                {"id": "e", "type": "end"}
            ],
            "edges": [{"from": "s", "to": "h"}, {"from": "h", "to": "e"}]
        }))
        .unwrap();
        let diagnostics = definition.permission_diagnostics();
        let joined = diagnostics.join("\n");
        // file_write 未被 workflow 授予。
        assert!(
            joined.contains("n3") && joined.contains("未被 workflow 授予"),
            "{joined}"
        );
        // node auto 不覆盖 workflow ask。
        assert!(
            joined.contains("n1") && joined.contains("仍需审批"),
            "{joined}"
        );
        // secret 两层都有 → 无越界诊断（n2 是同 Action 且 workflow 有 key）。
        assert!(!joined.contains("n2"), "{joined}");
    }
}
