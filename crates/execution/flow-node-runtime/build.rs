use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

fn files(root: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn main() {
    let root = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap()).join("../../..");
    let mut paths = Vec::new();
    // 溯源哈希覆盖（T5/T7）：引擎共享契约、自定义节点运行时、
    // 内置实现库、自定义节点 SDK 协议与 harness 方法协议——这些源码共同决定
    // 执行行为身份。纯目录搬迁不改 RUNTIME_ID 的兼容版本（上方 version
    // 常量），但任何实现的修改都必须改变 BUILD_ID。
    for dir in [
        "crates/execution/flow-engine/src",
        "crates/execution/flow-dispatcher/src",
        "crates/core/flow-domain/src",
        "crates/contracts/flow-dto/src",
        "crates/core/flow-facts/src",
        "crates/execution/flow-node-runtime/src",
        "crates/custom-nodes/flow-custom-node-catalog/src",
        "crates/execution/flow-builtin-nodes/src",
        "crates/custom-nodes/flow-custom-node-sdk/src",
        "custom-nodes/harness/protocol/src",
    ] {
        println!("cargo:rerun-if-changed={}", root.join(dir).display());
        files(&root.join(dir), &mut paths);
    }
    for name in [
        "Cargo.lock",
        "Cargo.toml",
        "crates/execution/flow-engine/Cargo.toml",
        "crates/execution/flow-node-runtime/Cargo.toml",
        "crates/execution/flow-node-runtime/build.rs",
        // 自定义节点清单：声明即行为（路由键/方法名/协议快筛）
        "custom-nodes/harness/node/custom-node.toml",
        "custom-nodes/llm/node/custom-node.toml",
        "crates/custom-nodes/flow-custom-node-catalog/src/legacy/harness.toml",
        "crates/custom-nodes/flow-custom-node-catalog/src/legacy/llm.toml",
    ] {
        paths.push(root.join(name));
    }
    paths.sort();
    let mut hash = Sha256::new();
    for path in paths {
        println!("cargo:rerun-if-changed={}", path.display());
        let name = path.strip_prefix(&root).unwrap().to_string_lossy();
        let bytes = std::fs::read(&path).unwrap();
        hash.update((name.len() as u64).to_le_bytes());
        hash.update(name.as_bytes());
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    let identity = hex(&hash.finalize());
    println!("cargo:rustc-env=FLOW_BUILD_ID={identity}");
}
