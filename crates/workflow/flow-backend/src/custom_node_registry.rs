//! 自定义节点包注册（master 侧）：manifest 发现、动态节点类型与参数校验。
//!
//! 与运行时注册表（flow-node-runtime/custom_node_registry）的分工：
//! - 运行时按 manifest **路由派发**（spawn 节点包进程）；
//! - master 按同一份 manifest **接受/校验定义**（publish 期动态类型逃生）、
//!   合并 `nodetypes.list`、暴露 `custom_nodes.list`。
//!
//! 两侧同源（自定义节点目录与自带节点包），规则一致：显式部署
//! 胜过内置副本；解析失败 loud。

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use flow_config::custom_node_manifest::ParamsFormDecl;
use flow_config::custom_node_manifest::{parse, CustomNodeManifest, FieldDecl, Widget};
use serde_json::{json, Value};

pub use flow_custom_node_catalog::{content_hash, DiscoveredCustomNode};
use flow_custom_node_catalog::{content_hash_path, default_routes, BUNDLED_ROUTES};

/// 扫描自定义节点目录（FLOW_CUSTOM_NODES_DIR → <FLOW_HOME>/custom-nodes）。
///
/// 目录扫描只返回显式部署。管理清单另行展示执行器可用的随附节点。
impl crate::journal::JournalBackend {
    pub(crate) fn custom_node_executor(&self) -> Option<std::path::PathBuf> {
        self.plugin_executor_program
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// Defaults match the actual IPC executor program; remote/unstarted hosts add none.
    pub fn custom_node_defaults(&self) -> BTreeMap<String, String> {
        default_routes(self.custom_node_executor().as_deref(), |name| {
            std::env::var_os(name)
        })
    }
    pub fn plugin_snapshot(&self) -> crate::custom_node_catalog::CustomNodeSnapshot {
        installed_snapshot_with_defaults(&self.custom_node_defaults())
    }
}
pub fn installed_snapshot() -> crate::custom_node_catalog::CustomNodeSnapshot {
    installed_snapshot_with_defaults(&BTreeMap::new())
}
pub fn installed_snapshot_with_defaults(
    defaults: &BTreeMap<String, String>,
) -> crate::custom_node_catalog::CustomNodeSnapshot {
    snapshot_with_defaults(defaults, false)
}
pub fn installed_snapshot_cached_with_defaults(
    defaults: &BTreeMap<String, String>,
) -> crate::custom_node_catalog::CustomNodeSnapshot {
    snapshot_with_defaults(defaults, true)
}
fn snapshot_with_defaults(
    defaults: &BTreeMap<String, String>,
    cached: bool,
) -> crate::custom_node_catalog::CustomNodeSnapshot {
    let mut snapshot = directory_snapshot(defaults, cached);
    if defaults.contains_key("playwright") {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(dir) = exe.parent() {
                snapshot.add_desktop_playwright(dir);
            }
        }
    }
    snapshot
}

fn directory_snapshot(
    defaults: &BTreeMap<String, String>,
    cached: bool,
) -> crate::custom_node_catalog::CustomNodeSnapshot {
    let empty = || crate::custom_node_catalog::CustomNodeSnapshot { rows: Vec::new() };
    let Some(root) = flow_config::custom_node_fs::custom_nodes_root() else {
        return empty();
    };
    if !root.exists() {
        return empty();
    }
    match if cached {
        crate::custom_node_catalog::scan_cached(&root, defaults)
    } else {
        crate::custom_node_catalog::scan(&root, defaults)
    } {
        Ok(snapshot) => snapshot,
        Err(error) => {
            tracing::warn!(%error, ?root, "custom-node scan failed");
            empty()
        }
    }
}

pub fn discover_custom_nodes() -> Vec<DiscoveredCustomNode> {
    installed_snapshot()
        .rows
        .into_iter()
        .filter_map(|row| row.plugin)
        .collect()
}

/// 动态节点类型集合：已部署 manifest 声明且**不在**编译枚举内的类型名。
pub fn dynamic_node_types() -> BTreeSet<String> {
    discover_custom_nodes()
        .into_iter()
        .flat_map(|plugin| plugin.manifest.package.node_types)
        .filter(|name| flow_domain::NodeType::parse(name).is_none())
        .collect()
}

/// 各动态类型的参数表单（校验与 listing 共用）。
pub fn dynamic_params_forms() -> BTreeMap<String, Vec<FieldDecl>> {
    let mut forms = BTreeMap::new();
    for plugin in discover_custom_nodes() {
        for form in plugin.manifest.ui.params_forms {
            if flow_domain::NodeType::parse(&form.node_type).is_none() {
                forms.insert(form.node_type.clone(), form.fields);
            }
        }
    }
    forms
}

/// 动态节点的参数校验（publish 期）：按 manifest 表单校验已声明字段。
///
/// 规则与 engine `validate_params` 同精神：`${}` 模板放行（执行期展开
/// 后才可判定）；未声明字段放行（节点参数可携带 join/retry 等元数据，
/// 与内置类型一致）。类型级错误在发布时拒绝——这是「坏参数在发布时
/// 爆，而不是凌晨三点的 run 里」的 manifest 版。
pub fn validate_dynamic_params(
    node: &flow_domain::Node,
    forms: &BTreeMap<String, Vec<FieldDecl>>,
) -> Result<(), String> {
    let Some(fields) = forms.get(&node.node_type) else {
        return Ok(());
    };
    for field in fields {
        let Some(value) = node.params.get(&field.key) else {
            if field.required {
                return Err(format!(
                    "节点 {}（{}）缺少参数 {}",
                    node.id, node.node_type, field.key
                ));
            }
            continue;
        };
        // 模板放行：展开后才知道真值（与引擎同一条规则）。
        if value.as_str().is_some_and(|text| text.contains("${")) {
            continue;
        }
        let reject = |reason: String| {
            Err(format!(
                "节点 {}（{}）的参数 {} {reason}",
                node.id, node.node_type, field.key
            ))
        };
        match &field.widget {
            Widget::Text { .. } | Widget::Code { .. } => {
                if field.required && value.as_str().is_none_or(|text| text.trim().is_empty()) {
                    return reject("必填项不能为空".into());
                }
            }
            Widget::Number { min, max } => {
                let Some(number) = value.as_f64() else {
                    return reject("必须是数值".into());
                };
                if let Some(min) = min {
                    if number < *min {
                        return reject(format!("低于下限 {min}"));
                    }
                }
                if let Some(max) = max {
                    if number > *max {
                        return reject(format!("超过上限 {max}"));
                    }
                }
            }
            Widget::Boolean => {
                if value.as_bool().is_none() {
                    return reject("必须是布尔值".into());
                }
            }
            Widget::Enum { values } => {
                let Some(text) = value.as_str() else {
                    return reject("必须是字符串".into());
                };
                if !values.iter().any(|allowed| allowed == text) {
                    return reject(format!(
                        "值 {text:?} 不在枚举闭集内（允许 {}）",
                        values.join(" | ")
                    ));
                }
            }
            Widget::Secret => {
                if field.required && value.as_str().is_none_or(|text| text.trim().is_empty()) {
                    return reject("必填引用不能为空".into());
                }
            }
        }
    }
    Ok(())
}

/// manifest 条目 → NodeTypeDesc 形状（listing 合并用）。
///
/// 端口缺省单入单出（自定义节点暂不声明多端口；需要那天在 manifest [ui]
/// 加 ports 声明，宿主版本）。params_schema 由表单字段转 JSON-Schema 子集
/// （x-widget/x-secret 与既有 ModalFields 渲染约定一致）。
pub fn manifest_to_node_type_desc(manifest: &CustomNodeManifest, form: &ParamsFormDecl) -> Value {
    let mut properties = serde_json::Map::new();
    let mut required = Vec::new();
    for field in &form.fields {
        let mut property = serde_json::Map::new();
        match &field.widget {
            Widget::Text { max_len } => {
                property.insert("type".into(), json!("string"));
                let _ = max_len;
            }
            Widget::Code { format, .. } => {
                property.insert("type".into(), json!("string"));
                property.insert("x-widget".into(), json!("code"));
                property.insert(
                    "x-format".into(),
                    json!(match format {
                        flow_config::custom_node_manifest::CodeFormat::Text => "text",
                        flow_config::custom_node_manifest::CodeFormat::Js => "js",
                        flow_config::custom_node_manifest::CodeFormat::Json => "json",
                        flow_config::custom_node_manifest::CodeFormat::Shell => "shell",
                    }),
                );
            }
            Widget::Number { min, max } => {
                property.insert("type".into(), json!("number"));
                if let Some(min) = min {
                    property.insert("minimum".into(), json!(min));
                }
                if let Some(max) = max {
                    property.insert("maximum".into(), json!(max));
                }
            }
            Widget::Boolean => {
                property.insert("type".into(), json!("boolean"));
            }
            Widget::Enum { values } => {
                property.insert("type".into(), json!("string"));
                property.insert("enum".into(), json!(values));
            }
            Widget::Secret => {
                property.insert("type".into(), json!("string"));
                property.insert("x-secret".into(), json!(true));
            }
        }
        if let Some(default) = &field.default {
            let value = match field.widget {
                Widget::Boolean => default.parse::<bool>().ok().map(Value::Bool),
                Widget::Number { .. } => default.parse().ok().map(Value::Number),
                _ => Some(json!(default)),
            };
            if let Some(value) = value {
                property.insert("default".into(), value);
            }
        }
        if field.required {
            required.push(field.key.clone());
        }
        properties.insert(field.key.clone(), Value::Object(property));
    }
    json!({
        "type": form.node_type,
        "label": if manifest.package.name.is_empty() || manifest.package.name == manifest.package.id || manifest.package.node_types.len() != 1 {
            form.node_type.clone()
        } else {
            manifest.package.name.clone()
        },
        "category": manifest.ui.palette.as_ref()
            .map(|palette| palette.category.clone())
            .unwrap_or_else(|| "plugin".into()),
        "ports": [{"id": "in", "label": "入"}, {"id": "out", "label": "出"}],
        "params_schema": {
            "type": "object",
            "required": required,
            "properties": Value::Object(properties),
        },
        // 自定义节点包标记：前端/诊断可区分「编译内置」与「自定义节点包提供」。
        "x-plugin": manifest.package.id,
    })
}

/// `custom_nodes.list` 的条目形状。
pub fn custom_node_list_entry(plugin: &DiscoveredCustomNode) -> Value {
    custom_node_list_entry_with_grant(plugin, None, false)
}

/// 带授予状态的列表条目（grant = 当前内容哈希命中的授予记录；
/// hash_mismatch = 该自定义节点包存在旧哈希的授予 → 升级后待重授予）。
pub fn custom_node_list_entry_with_grant(
    plugin: &DiscoveredCustomNode,
    grant: Option<&flow_domain::journal_state::PluginGrant>,
    hash_mismatch: bool,
) -> Value {
    let manifest = &plugin.manifest;
    json!({
        "id": manifest.package.id,
        "name": if manifest.package.name.is_empty() {
            manifest.package.id.clone()
        } else {
            manifest.package.name.clone()
        },
        "version": manifest.package.version,
        "node_types": manifest.package.node_types,
        "invoke": manifest.methods.invoke,
        "protocol": manifest.package.protocol,
        "config_fields": manifest.config_fields.iter().map(field_summary).collect::<Vec<_>>(),
        "ui": serde_json::to_value(manifest.ui_projection()).unwrap_or(Value::Null),
        "source": plugin.source.display().to_string(),
        // 09 §7：内容身份与授予状态（UI 授予页的唯一数据源）。
        "content_hash": plugin.content_hash,
        "permissions": manifest.permissions_projection().unwrap_or_else(|| json!({
            "legacy": true,
        })),
        "grant": grant.map(|grant| json!({
            "content_hash": grant.content_hash,
            "capabilities": grant.capabilities.iter()
                .map(flow_dto::permission::Capability::to_json).collect::<Vec<_>>(),
            "legacy_confirmed": grant.legacy_confirmed,
            "granted_at": grant.granted_at,
        })),
        "paused": grant.is_some_and(|g| g.paused),
        "grant_state": if grant.is_some() {
            "granted"
        } else if hash_mismatch {
            "hash_changed"
        } else {
            "pending"
        },
    })
}

fn field_summary(field: &FieldDecl) -> Value {
    let widget = match &field.widget {
        Widget::Text { .. } => "text",
        Widget::Code { .. } => "code",
        Widget::Number { .. } => "number",
        Widget::Boolean => "boolean",
        Widget::Enum { .. } => "enum",
        Widget::Secret => "secret",
    };
    json!({
        "key": field.key,
        "type": widget,
        "required": field.required,
        "default": field.default,
    })
}

pub fn custom_nodes_for_definition(
    definition: &Value,
) -> Vec<flow_domain::journal_state::AgentPluginSnapshot> {
    custom_nodes_for_definition_with_catalog(definition, discover_custom_nodes())
}
pub fn custom_nodes_for_definition_with_catalog(
    definition: &Value,
    plugins: Vec<DiscoveredCustomNode>,
) -> Vec<flow_domain::journal_state::AgentPluginSnapshot> {
    let nodes = definition["nodes"].as_array().cloned().unwrap_or_default();
    let mut wanted: BTreeSet<String> = BTreeSet::new();
    for node in nodes {
        if let Some(node_type) = node["type"].as_str() {
            if flow_domain::NodeType::parse(node_type).is_none() {
                wanted.insert(node_type.to_string());
            }
        }
    }
    plugins
        .into_iter()
        .filter(|plugin| {
            plugin
                .manifest
                .package
                .node_types
                .iter()
                .any(|node_type| wanted.contains(node_type))
        })
        .map(|plugin| {
            let DiscoveredCustomNode {
                manifest,
                source: _,
                content_hash,
            } = plugin;
            let ui = serde_json::to_value(manifest.ui_projection()).ok();
            flow_domain::journal_state::AgentPluginSnapshot {
                id: manifest.package.id.clone(),
                version: manifest.package.version.clone(),
                ui,
                permissions: manifest.permissions_projection(),
                content_hash: Some(content_hash),
            }
        })
        .collect()
}

/// 自定义节点包的授予身份：内容哈希 + 声明能力（legacy 自定义节点包无声明）。
pub struct CustomNodeIdentity {
    pub plugin_id: String,
    pub content_hash: String,
    pub legacy: bool,
    pub capabilities: Option<Vec<flow_config::custom_node_manifest::ManifestCapability>>,
}

/// manifest 权限段的来源标记（内置副本 vs 部署目录）。
pub enum ManifestPermissionsSource {
    Bundled,
    Discovered,
}

/// 按节点类型反查包 ID（动态类型 + 内置 llm/harness）。
pub fn bundled_or_discovered_by_type(node_type: &str) -> Option<String> {
    if let Some(found) = discover_custom_nodes().into_iter().find(|plugin| {
        plugin
            .manifest
            .package
            .node_types
            .iter()
            .any(|t| t == node_type)
    }) {
        return Some(found.manifest.package.id);
    }
    BUNDLED_ROUTES
        .iter()
        .find(|route| route.node_type == node_type)
        .map(|route| route.plugin_id.to_owned())
}

/// 按包 ID 取授予身份：部署目录优先（发现结果带内容哈希）；内置副本
/// （harness 嵌入 manifest / llm 嵌入 manifest + 入口二进制）兜底——两者
/// 必须算出与执行器侧一致的哈希（manifest 字节 ‖ entry 字节）。
pub fn bundled_or_discovered(plugin_id: &str) -> Option<CustomNodeIdentity> {
    bundled_or_discovered_with_plugins(plugin_id, &discover_custom_nodes())
}
pub fn bundled_or_discovered_with_plugins(
    plugin_id: &str,
    plugins: &[DiscoveredCustomNode],
) -> Option<CustomNodeIdentity> {
    resolved_identity(plugin_id, plugins, None)
}

pub(crate) fn executor_node(
    route: &flow_custom_node_catalog::BundledRoute,
    executor: &std::path::Path,
) -> Option<(&'static str, DiscoveredCustomNode)> {
    let override_path = route.binary_override(|name| std::env::var_os(name));
    let distributed = override_path.is_none()
        && std::env::current_exe()
            .ok()
            .is_some_and(|exe| exe.parent() == executor.parent());
    let entry = route.binary(Some(executor), override_path)?;
    let raw = route.manifest_for_binary(&entry);
    let manifest = parse(raw).ok()?;
    let content_hash = content_hash_path(raw.as_bytes(), &entry).ok()?;
    let origin = if distributed && !entry.is_symlink() {
        "bundled"
    } else {
        "override"
    };
    Some((
        origin,
        DiscoveredCustomNode {
            source: entry,
            manifest,
            content_hash,
        },
    ))
}

/// Local admission and review must use exactly the binary shown in the catalog.
/// Remote workers retain the controller's expected distribution identity.
pub(crate) fn resolved_identity(
    plugin_id: &str,
    plugins: &[DiscoveredCustomNode],
    executor: Option<&std::path::Path>,
) -> Option<CustomNodeIdentity> {
    if let Some(found) = plugins.iter().find(|p| p.manifest.package.id == plugin_id) {
        return Some(identity(&found.manifest, found.content_hash.clone()));
    }
    if let Some(executor) = executor {
        let route = BUNDLED_ROUTES.iter().find(|r| r.plugin_id == plugin_id)?;
        let (_, node) = executor_node(route, executor)?;
        return Some(identity(&node.manifest, node.content_hash));
    }
    bundled_identity(plugin_id, ManifestPermissionsSource::Discovered)
}

/// Automatic grants use the embedded manifest and distribution binary only.
pub(crate) fn bundled_identity(
    plugin_id: &str,
    source: ManifestPermissionsSource,
) -> Option<CustomNodeIdentity> {
    let route = BUNDLED_ROUTES
        .iter()
        .find(|route| route.plugin_id == plugin_id)?;
    // 入口定位：env → 从 current_exe 向上找到 profile 目录里的兄弟文件。
    // 部署布局是同目录。cargo test 的最终 bin 在 target/[<triple>/]debug/。
    // Cargo 1.100 把测试二进制放在 build/<pkg>/<hash>/out/，固定上溯两级
    // 会停在 hash 目录。
    let override_path = match source {
        ManifestPermissionsSource::Bundled => None,
        ManifestPermissionsSource::Discovered => {
            route.binary_override(|name| std::env::var_os(name))
        }
    };
    let entry = override_path.map(std::path::PathBuf::from).or_else(|| {
        let exe = std::env::current_exe().ok()?;
        let dir = exe.parent()?;
        let sibling = route.sibling_binary(dir);
        // Cargo integration tests live under target/<profile>/{deps,build}/...
        if sibling.is_some() || !cfg!(debug_assertions) {
            return sibling;
        }
        let profile = dir
            .ancestors()
            .find(|p| p.ends_with("debug") || p.ends_with("release"))?;
        route.sibling_binary(profile)
    })?;
    if matches!(source, ManifestPermissionsSource::Bundled) && entry.is_symlink() {
        return None;
    }
    let manifest_text = route.manifest_for_binary(&entry);
    let manifest = match parse(manifest_text) {
        Ok(manifest) => manifest,
        Err(error) => {
            tracing::warn!(plugin = plugin_id, %error, "内置 manifest 解析失败");
            return None;
        }
    };
    let content_hash = content_hash_path(manifest_text.as_bytes(), &entry).ok()?;
    Some(identity(&manifest, content_hash))
}

fn identity(manifest: &CustomNodeManifest, content_hash: String) -> CustomNodeIdentity {
    use flow_config::custom_node_manifest::ManifestPermissions;
    let capabilities = match &manifest.permissions {
        ManifestPermissions::Legacy => None,
        ManifestPermissions::Declared(section) => Some(section.capabilities.clone()),
    };
    CustomNodeIdentity {
        plugin_id: manifest.package.id.clone(),
        content_hash,
        legacy: capabilities.is_none(),
        capabilities,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(node_type: &str, params: Value) -> flow_domain::Node {
        serde_json::from_value(json!({
            "id": "n1",
            "type": node_type,
            "params": params,
        }))
        .unwrap()
    }

    fn forms() -> BTreeMap<String, Vec<FieldDecl>> {
        let text = r#"
[plugin]
id = "echo-plugin"
version = "0.1.0"
entry = "bin/x"
protocol = 2
node_types = ["echo"]

[methods]
invoke = "node/invoke"

[[ui.params]]
for = "echo"
[[ui.params.field]]
key = "text"
type = "code"
format = "text"
required = true
[[ui.params.field]]
key = "times"
type = "number"
min = 1
max = 5
default = "1"
[[ui.params.field]]
key = "mode"
type = "enum"
values = ["upper", "lower"]
default = "upper"
"#;
        let manifest = parse(text).unwrap();
        let mut forms = BTreeMap::new();
        for form in manifest.ui.params_forms {
            forms.insert(form.node_type.clone(), form.fields);
        }
        forms
    }

    #[test]
    fn dynamic_params_validation_table() {
        let forms = forms();
        // 模板放行 + 合法值通过。
        assert!(validate_dynamic_params(
            &node("echo", json!({"text": "${input.x}", "times": 3})),
            &forms
        )
        .is_ok());
        // 必填缺失 / 空白。
        assert!(validate_dynamic_params(&node("echo", json!({})), &forms)
            .unwrap_err()
            .contains("text"));
        assert!(
            validate_dynamic_params(&node("echo", json!({"text": "  "})), &forms)
                .unwrap_err()
                .contains("空")
        );
        // 数值边界与类型。
        assert!(
            validate_dynamic_params(&node("echo", json!({"text": "a", "times": 6})), &forms)
                .unwrap_err()
                .contains("上限")
        );
        assert!(
            validate_dynamic_params(&node("echo", json!({"text": "a", "times": "3"})), &forms)
                .unwrap_err()
                .contains("数值")
        );
        // 枚举闭集（拒绝不回退）。
        assert!(validate_dynamic_params(
            &node("echo", json!({"text": "a", "mode": "title"})),
            &forms
        )
        .unwrap_err()
        .contains("闭集"));
        // 未声明字段放行（join/retry 元数据与内置类型同规则）。
        assert!(validate_dynamic_params(
            &node("echo", json!({"text": "a", "join": "all"})),
            &forms
        )
        .is_ok());
    }

    #[test]
    fn manifest_entry_becomes_node_type_desc() {
        let text = r#"
[plugin]
id = "echo-plugin"
name = "Echo"
version = "0.1.0"
entry = "bin/x"
protocol = 2
node_types = ["echo"]

[methods]
invoke = "node/invoke"

[[ui.params]]
for = "echo"
[[ui.params.field]]
key = "text"
type = "code"
format = "text"
required = true
"#;
        let manifest = parse(text).unwrap();
        let desc = manifest_to_node_type_desc(&manifest, &manifest.ui.params_forms[0]);
        assert_eq!(desc["type"], "echo");
        assert_eq!(desc["label"], "Echo");
        assert_eq!(desc["category"], "plugin");
        assert_eq!(desc["x-plugin"], "echo-plugin");
        assert_eq!(desc["params_schema"]["required"][0], "text");
        assert_eq!(
            desc["params_schema"]["properties"]["text"]["x-widget"],
            "code"
        );
    }
}

#[cfg(test)]
mod executor_default_tests {
    use super::*;
    #[tokio::test]
    async fn manual_grant_and_pause_follow_the_listed_executor_sibling() {
        let dir = tempfile::tempdir().unwrap();
        let backend =
            crate::journal::JournalBackend::open(&dir.path().join("journal"), Default::default())
                .await
                .unwrap();
        let entry = dir
            .path()
            .join(format!("flow-llm-node{}", std::env::consts::EXE_SUFFIX));
        std::fs::write(&entry, b"distinct external executor sibling").unwrap();
        *backend.plugin_executor_program.write().unwrap() = Some(dir.path().join("flow-executor"));
        let row = backend
            .custom_nodes_view()
            .await
            .into_iter()
            .find(|r| r["id"] == "llm")
            .unwrap();
        assert_ne!(row["grant_state"], "granted");
        let hash = row["content_hash"].as_str().unwrap();
        backend
            .plugin_grant_checked("llm", None, false, "grant", Some(hash))
            .await
            .unwrap();
        backend
            .set_custom_node_enabled(
                "llm",
                hash,
                false,
                "pause",
                flow_dto::permission::Principal::LocalAdmin,
            )
            .await
            .unwrap();
        let frozen =
            crate::policy::freeze_custom_nodes(&backend, BTreeSet::from(["llm".to_string()]), None)
                .await
                .unwrap();
        assert_eq!(frozen.paused.as_deref(), Some("llm"));
        backend.close().await.unwrap();
    }
    #[test]
    fn defaults_follow_actual_executor_and_explicit_missing_override_does_not_fall_back() {
        let temp = tempfile::tempdir().unwrap();
        let executor_dir = temp.path().join("executor");
        let journal_dir = temp.path().join("journal");
        std::fs::create_dir(&executor_dir).unwrap();
        std::fs::create_dir(&journal_dir).unwrap();
        std::fs::write(executor_dir.join("flow-harness-node"), b"executor sibling").unwrap();
        std::fs::write(journal_dir.join("flow-llm-node"), b"wrong sibling").unwrap();
        let program = executor_dir.join("flow-executor");
        let defaults = default_routes(Some(&program), |_| None);
        assert_eq!(
            defaults.get("harness").map(String::as_str),
            Some("harness-agent")
        );
        assert!(!defaults.contains_key("llm"));
        let defaults = default_routes(Some(&program), |name| {
            (name == "FLOW_AGENT_PLUGIN_BIN").then(|| temp.path().join("missing").into_os_string())
        });
        assert!(!defaults.contains_key("harness"));
        assert!(default_routes(None, |_| Some(
            executor_dir.join("flow-harness-node").into_os_string()
        ))
        .is_empty());
    }
}
