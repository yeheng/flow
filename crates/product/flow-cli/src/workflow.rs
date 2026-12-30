//! `flow-cli workflow`：工作流定义的 CRUD 与导入导出。
//!
//! 与服务端方法的对应关系（DESIGN.md §11，一份实现两种后端通用）：
//!
//! | 子命令 | RPC 方法 |
//! |---|---|
//! | `list` / `get` / `versions` | `workflow.list` / `workflow.get` / `workflow.versions` |
//! | `create` / `update` / `publish` / `delete` | 同名方法（update 与 publish 都强制 validate） |
//! | `import` | `workflow.import`（upsert + 版本 + 发布同一事务） |
//! | `export` | `workflow.get`（+ `workflow.list` 反查 name） |
//!
//! **导入是单一原子方法**：`workflow.import` 在服务端同一事务内完成按 name
//! upsert、版本追加与发布，客户端不再编排 create/update/publish。导出复用
//! `workflow.get.view` 与 `workflow.list.view` 反查 name。
//!
//! 写命令服务端返回 `CommandReceipt`，客户端 `call` 在 `committed=true` 时解包出
//! 内层 `result`，因此这里的调用方直接看到业务结果。

use std::path::Path;

use jsonrpsee::ws_client::WsClient;
use serde_json::{json, Value};

use crate::cli::{WorkflowCommand, WorkflowIo};
use crate::client::{call, object};
use crate::error::CliError;
use crate::output::{local_time, note, parse_json, print_json, read_text, table, truncate_chars};

/// 分派 workflow 子命令到各自的实现。
///
/// 每个子命令先解析 name/id（除 create 外），再执行对应的 RPC。
pub async fn dispatch(
    client: &WsClient,
    json: bool,
    command: WorkflowCommand,
) -> Result<(), CliError> {
    match command {
        WorkflowCommand::List => list(client, json).await,
        WorkflowCommand::Get {
            workflow_id,
            version,
        } => {
            let id = resolve_workflow_id(client, &workflow_id).await?;
            get(client, json, &id, version).await
        }
        WorkflowCommand::Versions { workflow_id } => {
            let id = resolve_workflow_id(client, &workflow_id).await?;
            versions(client, json, &id).await
        }
        WorkflowCommand::Create { name } => create(client, json, &name).await,
        WorkflowCommand::Update { workflow_id, file } => {
            let id = resolve_workflow_id(client, &workflow_id).await?;
            update(client, json, &id, &file).await
        }
        WorkflowCommand::Publish {
            workflow_id,
            version,
        } => {
            let id = resolve_workflow_id(client, &workflow_id).await?;
            publish(client, json, &id, version).await
        }
        WorkflowCommand::Delete { workflow_id, yes } => {
            let id = resolve_workflow_id(client, &workflow_id).await?;
            delete(client, json, &id, yes).await
        }
        WorkflowCommand::Io(WorkflowIo::Validate { file }) => {
            let definition = load_definition(&file)?;
            let result = call(
                client,
                "workflow.validate",
                object(vec![("definition", definition)]),
            )
            .await?;
            if json {
                print_json(&result);
            }
            if result["valid"] != true {
                return Err(CliError::local(format!(
                    "校验未通过，缺少密钥：{}",
                    result["missing_secrets"]
                )));
            }
            if !json {
                note("校验通过，未写入工作流");
            }
            Ok(())
        }
        WorkflowCommand::Io(WorkflowIo::Import {
            file,
            name,
            no_publish,
        }) => import(client, json, &file, name.as_deref(), no_publish).await,
        WorkflowCommand::Io(WorkflowIo::Export {
            workflow_id,
            version,
            output,
        }) => {
            let id = resolve_workflow_id(client, &workflow_id).await?;
            export(client, json, &id, version, output.as_deref()).await
        }
    }
}

/// name 或 workflow_id → workflow_id。全部子命令共用：用户不该记 uuid，
/// 但 id 也照常可用。两者都不中时**原样返回**（当 id 用），让服务端的
/// -32011 做最终裁决——CLI 不预判存在性，避免两套「不存在」语义。
pub async fn resolve_workflow_id(client: &WsClient, name_or_id: &str) -> Result<String, CliError> {
    let listed = call(client, "workflow.list.view", object(vec![])).await?;
    let rows = listed["workflows"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    workflow_id_from_rows(rows, name_or_id).map(str::to_owned)
}

fn workflow_id_from_rows<'a>(rows: &'a [Value], key: &'a str) -> Result<&'a str, CliError> {
    if rows
        .iter()
        .any(|row| row["workflow_id"].as_str() == Some(key))
    {
        return Ok(key);
    }
    let mut ids = rows
        .iter()
        .filter(|row| row["name"].as_str() == Some(key))
        .filter_map(|row| row["workflow_id"].as_str());
    let id = ids.next().unwrap_or(key);
    if ids.next().is_some() {
        return Err(CliError::local(format!(
            "多个工作流名为「{key}」，请用 list 查看并指定 ID"
        )));
    }
    Ok(id)
}

/// 列出全部工作流（人类模式打表格，`--json` 打原始结果）。
async fn list(client: &WsClient, json: bool) -> Result<(), CliError> {
    let result = call(client, "workflow.list.view", object(vec![])).await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    let workflows = result["workflows"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let rows: Vec<Vec<String>> = workflows
        .iter()
        .map(|workflow| {
            vec![
                workflow["workflow_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                workflow["name"].as_str().unwrap_or_default().to_string(),
                format!(
                    "v{}",
                    workflow["latest_version"].as_i64().unwrap_or_default()
                ),
                workflow["published_version"]
                    .as_i64()
                    .map(|version| format!("v{version}"))
                    .unwrap_or_else(|| "-".to_string()),
                local_time(workflow["created_at"].as_str().unwrap_or_default()),
            ]
        })
        .collect();
    note(format!("共 {} 个工作流", workflows.len()));
    println!(
        "{}",
        table(
            &["WORKFLOW_ID", "NAME", "LATEST", "PUBLISHED", "CREATED AT"],
            &rows
        )
    );
    Ok(())
}

/// 查看某个版本的定义。
///
/// stdout 只输出 definition（可重定向成纯 JSON 文件），
/// 说明性信息一律走 stderr。
async fn get(
    client: &WsClient,
    json: bool,
    workflow_id: &str,
    version: Option<i64>,
) -> Result<(), CliError> {
    let mut params = vec![("workflow_id", json!(workflow_id))];
    if let Some(version) = version {
        params.push(("version", json!(version)));
    }
    let result = call(client, "workflow.get.view", object(params)).await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    // 说明走 stderr，stdout 只留 definition：`flow-cli workflow get X > def.json` 即纯 JSON
    let published = result["published_version"]
        .as_i64()
        .map(|version| format!("v{version}"))
        .unwrap_or_else(|| "无".to_string());
    note(format!(
        "# workflow {} v{}（{}｜最新已发布 {}）",
        workflow_id,
        result["version"].as_i64().unwrap_or_default(),
        result["status"].as_str().unwrap_or_default(),
        published
    ));
    print_json(result.get("definition").unwrap_or(&Value::Null));
    Ok(())
}

/// 列出工作流的所有版本（倒序元数据，不含定义体）。
async fn versions(client: &WsClient, json: bool, workflow_id: &str) -> Result<(), CliError> {
    let result = call(
        client,
        "workflow.versions",
        object(vec![("workflow_id", json!(workflow_id))]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    let versions = result["versions"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let rows: Vec<Vec<String>> = versions
        .iter()
        .map(|version| {
            vec![
                format!("v{}", version["version"].as_i64().unwrap_or_default()),
                version["status"].as_str().unwrap_or_default().to_string(),
                truncate_chars(version["checksum"].as_str().unwrap_or_default(), 12),
                local_time(version["created_at"].as_str().unwrap_or_default()),
            ]
        })
        .collect();
    note(format!(
        "workflow {workflow_id} 共 {} 个版本",
        versions.len()
    ));
    println!(
        "{}",
        table(&["VERSION", "STATUS", "CHECKSUM", "CREATED AT"], &rows)
    );
    Ok(())
}

/// 创建一个空壳工作流（还没有定义，暂时不可执行）。
async fn create(client: &WsClient, json: bool, name: &str) -> Result<(), CliError> {
    let result = call(
        client,
        "workflow.create",
        object(vec![("name", json!(name))]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!(
        "已创建 workflow {}（还没有定义：workflow update --file … 再 publish）",
        result["workflow_id"].as_str().unwrap_or_default()
    ));
    Ok(())
}

/// 保存定义为一个新版本（服务端落库即校验）。
async fn update(
    client: &WsClient,
    json: bool,
    workflow_id: &str,
    file: &str,
) -> Result<(), CliError> {
    let definition = load_definition(file)?;
    let result = call(
        client,
        "workflow.update",
        object(vec![
            ("workflow_id", json!(workflow_id)),
            ("definition", definition),
        ]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!(
        "已保存 workflow {} v{}（还需 publish 才能执行）",
        workflow_id,
        result["version"].as_i64().unwrap_or_default()
    ));
    Ok(())
}

/// 发布指定版本；只有 published 的版本能被 run 引用。
async fn publish(
    client: &WsClient,
    json: bool,
    workflow_id: &str,
    version: i64,
) -> Result<(), CliError> {
    let result = call(
        client,
        "workflow.publish",
        object(vec![
            ("workflow_id", json!(workflow_id)),
            ("version", json!(version)),
        ]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!("已发布 workflow {workflow_id} v{version}"));
    Ok(())
}

/// 软删除工作流：列表隐藏、触发器移除、禁止新运行，历史保留；重复删除幂等。
async fn delete(
    client: &WsClient,
    json: bool,
    workflow_id: &str,
    yes: bool,
) -> Result<(), CliError> {
    if !yes && !crate::output::confirm(&format!("删除 workflow {workflow_id}？"))? {
        return Err(CliError::local("已取消"));
    }
    let result = call(
        client,
        "workflow.delete",
        object(vec![("workflow_id", json!(workflow_id))]),
    )
    .await?;
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!("已删除 workflow {workflow_id}"));
    Ok(())
}

/// 导入：按 name upsert（定义变化时追加版本，相同时复用最新版本），默认发布。
async fn import(
    client: &WsClient,
    json: bool,
    file: &str,
    name_override: Option<&str>,
    no_publish: bool,
) -> Result<(), CliError> {
    let text = read_text(file)?;
    let document = parse_json(&text, &format!("定义文件 {file}"))?;
    let (name, definition) = split_document(&document, file, name_override)?;

    // Validation, name upsert and publication share one server transaction.
    let result = call(
        client,
        "workflow.import",
        object(vec![
            ("name", json!(name)),
            ("definition", definition),
            ("publish", json!(!no_publish)),
        ]),
    )
    .await?;
    let workflow_id = result["workflow_id"].as_str().unwrap_or_default();
    let version = result["version"].as_i64().unwrap_or_default();
    let created = result["created"].as_bool().unwrap_or_default();
    if json {
        print_json(&result);
        return Ok(());
    }
    note(format!(
        "导入 {name} → workflow {workflow_id} v{version}（{}{}）",
        if created { "新建" } else { "同名工作流" },
        if result["status"] == "published" {
            "，已发布"
        } else {
            "，未发布（draft）"
        }
    ));
    Ok(())
}

/// 导出：`{name, definition}` 信封（外加 version/status 元数据，import 时忽略）。
/// 信封格式与 `examples/*.workflow.json` 一致，
/// 导出的文件可以再次 import。
async fn export(
    client: &WsClient,
    json: bool,
    workflow_id: &str,
    version: Option<i64>,
    output: Option<&str>,
) -> Result<(), CliError> {
    let mut params = vec![("workflow_id", json!(workflow_id))];
    if let Some(version) = version {
        params.push(("version", json!(version)));
    }
    let mut detail = call(client, "workflow.get.view", object(params)).await?;

    // workflow.get 不返回 name；从 list 反查（RPC 面没有 by-id 单查），
    // 查不到（并发删除）时退回用 id 当 name，导出不因此失败。
    let listed = call(client, "workflow.list.view", object(vec![])).await?;
    let name = listed["workflows"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .find(|workflow| workflow["workflow_id"].as_str() == Some(workflow_id))
        .and_then(|workflow| workflow["name"].as_str())
        .unwrap_or(workflow_id)
        .to_string();

    let document = if json {
        detail["name"] = json!(name);
        detail
    } else {
        json!({
            "name": name,
            "workflow_id": detail["workflow_id"],
            "version": detail["version"],
            "status": detail["status"],
            "definition": detail["definition"],
        })
    };
    let text = format!(
        "{}\n",
        serde_json::to_string_pretty(&document).unwrap_or_default()
    );
    let output = output.filter(|path| *path != "-");
    crate::output::write_document(output, &text)?;
    if output.is_none() {
        // 写到 stdout 时提示走 stderr，管道里不混进文档
        note(format!(
            "# workflow {} v{}（{}）",
            workflow_id,
            document["version"].as_i64().unwrap_or_default(),
            document["status"].as_str().unwrap_or_default()
        ));
    }
    Ok(())
}

/// 读一份定义文件并做最浅的形状检查（对象 + nodes 数组）。
/// 真正的规则仍在服务端 `Definition::validate`（单一裁决），这里只把
/// 「把字符串当定义传上去」这类明显用法错误挡在本地。
fn load_definition(file: &str) -> Result<Value, CliError> {
    let text = read_text(file)?;
    let document = parse_json(&text, &format!("定义文件 {file}"))?;
    let definition = document.get("definition").unwrap_or(&document).clone();
    check_definition_shape(&definition)?;
    Ok(definition)
}

/// 最浅的定义形状检查：必须是对象且含 nodes/edges 数组。
///
/// 真正的规则由服务端 `Definition::validate` 裁决，这里只挡明显的用法错误。
fn check_definition_shape(definition: &Value) -> Result<(), CliError> {
    let Some(object) = definition.as_object() else {
        return Err(CliError::local(
            "定义必须是 JSON 对象：{ \"nodes\": [...], \"edges\": [...] }",
        ));
    };
    if !object.get("nodes").is_some_and(Value::is_array) {
        return Err(CliError::local(
            "定义缺少 nodes 数组：{ \"nodes\": [...], \"edges\": [...] }",
        ));
    }
    if !object.get("edges").is_some_and(Value::is_array) {
        return Err(CliError::local(
            "定义缺少 edges 数组：{ \"nodes\": [...], \"edges\": [...] }",
        ));
    }
    Ok(())
}

/// 拆导入文件：`{name, definition}` 信封（examples 的格式）或裸 definition。
/// name 解析优先级：--name > 信封 name > 文件名去扩展名（`-` 读 stdin 时无名字可用）。
fn split_document(
    document: &Value,
    file: &str,
    name_override: Option<&str>,
) -> Result<(String, Value), CliError> {
    let definition = match document.get("definition") {
        Some(definition) => definition.clone(),
        None => document.clone(),
    };
    check_definition_shape(&definition)?;

    let name = name_override
        .map(str::to_string)
        .or_else(|| {
            document
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .or_else(|| file_stem(file))
        .ok_or_else(|| {
            CliError::local(format!(
                "无法确定工作流名：文件 {file} 没有 name 字段且 stdin 无文件名，请用 --name 指定"
            ))
        })?;
    Ok((name, definition))
}

/// `github-trending.workflow.json` → `github-trending`。
fn file_stem(file: &str) -> Option<String> {
    if file == "-" {
        return None;
    }
    let file_name = Path::new(file).file_name()?.to_string_lossy().to_string();
    let stem = file_name
        .strip_suffix(".json")
        .unwrap_or(file_name.as_str());
    let stem = stem.strip_suffix(".workflow").unwrap_or(stem);
    Some(stem.to_string())
}

#[cfg(test)]
/// 导入文件解析的回归测试。
///
/// 这些用例守的是 name 的解析优先级与 stdin 的报错行为——
/// 它们决定了用户的导入命令在各种文件形态下的行为。
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn id_wins_over_a_conflicting_name() {
        let mut rows = [
            json!({"workflow_id":"a","name":"b"}),
            json!({"workflow_id":"b","name":"other"}),
        ];
        for _ in 0..2 {
            assert_eq!(workflow_id_from_rows(&rows, "b").unwrap(), "b");
            assert_eq!(workflow_id_from_rows(&rows, "other").unwrap(), "b");
            rows.reverse();
        }
        rows[0]["name"] = json!("other");
        assert!(workflow_id_from_rows(&rows, "other").is_err());
    }

    fn definition() -> Value {
        json!({
            "nodes": [{"id": "start", "type": "start"}, {"id": "end", "type": "end"}],
            "edges": [{"from": "start", "to": "end"}]
        })
    }

    #[test]
    fn envelope_document_yields_name_and_definition() {
        let doc = json!({"name": "demo", "definition": definition(), "version": 7});
        let (name, definition) = split_document(&doc, "x.json", None).unwrap();
        assert_eq!(name, "demo");
        assert_eq!(definition["nodes"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn bare_definition_falls_back_to_file_stem() {
        let (name, definition) = split_document(&definition(), "demo.workflow.json", None).unwrap();
        assert_eq!(name, "demo");
        assert_eq!(definition["nodes"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn name_override_beats_envelope_name() {
        let doc = json!({"name": "from-file", "definition": definition()});
        let (name, _) = split_document(&doc, "x.json", Some("from-flag")).unwrap();
        assert_eq!(name, "from-flag");
    }

    #[test]
    fn stdin_without_name_is_an_error_not_a_silent_default() {
        let err = split_document(&definition(), "-", None).unwrap_err();
        assert!(err.to_string().contains("--name"), "{err}");
    }

    #[test]
    fn non_object_definition_is_rejected_locally() {
        let err = split_document(&json!("not an object"), "x.json", Some("n")).unwrap_err();
        assert!(err.to_string().contains("nodes"), "{err}");
    }

    #[test]
    fn truncation_is_display_only() {
        // 说明性文字里的截断不参与逻辑，纯展示
        assert_eq!(truncate_chars("0123456789abcdef", 12), "0123456789a…");
    }
}
