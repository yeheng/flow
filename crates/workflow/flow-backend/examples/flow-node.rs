//! Local developer commands. No journal, network credentials or running Flow instance required.
use clap::Parser;
use flow_backend::custom_node_bundle::{capture, SealedBundle};
use std::{
    env::consts::EXE_SUFFIX,
    fs,
    path::{Path, PathBuf},
    process::Command,
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
#[command(name = "cargo flow-node")]
enum Task {
    /// Create a standalone Rust node with an example workflow.
    New { id: String },
    /// Compile a trusted project and print its installable directory.
    Build { project: PathBuf },
    /// Validate an installable directory without running its code.
    Check { directory: PathBuf },
}

fn main() -> Result<()> {
    match Task::parse() {
        Task::New { id } => create(&id, Path::new(&id))?,
        Task::Build { project } => println!("{}", build(&project)?.display()),
        Task::Check { directory } => {
            let bundle = check(&directory)?;
            println!(
                "{} {} · {:?}\n{}",
                bundle.manifest.package.id,
                bundle.manifest.package.version,
                bundle.manifest.package.node_types,
                bundle.bundle_digest
            );
        }
    }
    Ok(())
}

fn create(id: &str, project: &Path) -> Result<()> {
    if id.len() > 64
        || !id.starts_with(|c: char| c.is_ascii_lowercase())
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || flow_domain::NodeType::parse(id).is_some()
    {
        return Err("请使用小写字母开头的短横线名称，避开内置类型".into());
    }
    let manifest = format!(
        r#"[custom_node]
id = "{id}"
name = "{id}"
version = "0.1.0"
entry = "bin/node{EXE_SUFFIX}"
protocol = 2
node_types = ["{id}"]

[methods]
invoke = "node/invoke"

[[ui.params]]
for = "{id}"
[[ui.params.field]]
key = "text"
type = "text"
required = true

[permissions]
schema = 1
required_features = ["master-permit-v1"]
"#
    );
    flow_config::custom_node_manifest::parse(&manifest)?;
    let sdk = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../custom-nodes/flow-custom-node-sdk")
        .canonicalize()?;
    fs::create_dir(project)?;
    fs::create_dir(project.join("src"))?;
    fs::write(project.join("custom-node.toml"), manifest)?;
    fs::write(
        project.join("Cargo.toml"),
        format!(
            r#"[workspace]

[package]
name = "flow-node-{id}"
version = "0.1.0"
edition = "2021"

[dependencies]
flow-custom-node-sdk = {{ path = {sdk:?} }}
serde_json = "1"
"#
        ),
    )?;
    fs::write(
        project.join("src/main.rs"),
        r#"use serde_json::{json, Value};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    flow_custom_node_sdk::serve_node(env!("CARGO_PKG_NAME"), |params: Value| {
        let text = params["text"].as_str().ok_or("需要输入文本")?;
        Ok(json!({ "message": text.to_uppercase() }))
    })
}
"#,
    )?;
    let workflow = serde_json::json!({"name":format!("试用 {id}"),"definition":{
        "semantics":2,"permissions":{"version":1,"mode":"execute","allow":[]},
        "nodes":[{"id":"s","type":"start"},{"id":"n","type":id,"params":{"text":"hello flow"}},{"id":"e","type":"end"}],
        "edges":[{"from":"s","to":"n"},{"from":"n","to":"e"}]
    }});
    fs::write(
        project.join("example.workflow.json"),
        serde_json::to_vec_pretty(&workflow)?,
    )?;
    fs::write(project.join(".gitignore"), "/target/\n")?;
    println!("已创建 {id}，编辑 src/main.rs 后运行 cargo flow-node build {id}");
    Ok(())
}

fn check(directory: &Path) -> Result<SealedBundle> {
    let scratch = tempfile::tempdir()?;
    let bundle = capture(directory, &scratch.path().join("package"), scratch.path())?;
    if !bundle.entry_executable {
        return Err("节点入口缺少执行权限".into());
    }
    Ok(bundle)
}

fn build(project: &Path) -> Result<PathBuf> {
    let project = project.canonicalize()?;
    let manifest = project.join("custom-node.toml");
    let text = fs::read_to_string(&manifest)?;
    let package = flow_config::custom_node_manifest::parse(&text)?.package;
    if package.entry != format!("bin/node{EXE_SUFFIX}") {
        return Err("模板项目的 entry 必须指向当前平台的 bin/node 或 bin/node.exe".into());
    }
    let target = project.join("target");
    let bin = format!("flow-node-{}", package.id);
    if !Command::new("cargo")
        .current_dir(&project)
        .args(["build", "--release", "--bin", &bin, "--target-dir"])
        .arg(&target)
        .status()?
        .success()
    {
        return Err("节点编译失败".into());
    }
    let stage = tempfile::tempdir_in(&target)?;
    fs::create_dir(stage.path().join("bin"))?;
    fs::write(stage.path().join("custom-node.toml"), text)?;
    fs::copy(
        target.join("release").join(format!("{bin}{EXE_SUFFIX}")),
        stage.path().join(package.entry),
    )?;
    let bundle = check(stage.path())?;
    let destination = target.join(format!("{}-{}", package.id, &bundle.bundle_digest[..16]));
    if destination.try_exists()? {
        if check(&destination)?.bundle_digest != bundle.bundle_digest {
            return Err("已有构建目录被修改，未覆盖".into());
        }
    } else {
        fs::rename(stage.path(), &destination)?;
    }
    Ok(destination)
}

#[test]
fn new_keeps_existing_projects_and_matches_the_example_workflow() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let project = dir.path().join("hello-flow");
    for invalid in ["../unsafe", "start", "hello world", ""] {
        assert!(create(invalid, &project).is_err());
        assert!(!project.exists());
    }
    create("hello-flow", &project)?;
    let manifest = flow_config::custom_node_manifest::parse(&fs::read_to_string(
        project.join("custom-node.toml"),
    )?)?;
    let example: serde_json::Value =
        serde_json::from_slice(&fs::read(project.join("example.workflow.json"))?)?;
    assert_eq!(
        example["definition"]["nodes"][1]["type"],
        manifest.package.node_types[0]
    );
    let main = project.join("src/main.rs");
    fs::write(&main, "user code")?;
    assert!(create("hello-flow", &project).is_err());
    assert_eq!(fs::read_to_string(main)?, "user code");
    Ok(())
}
