//! One immutable discovery result shared by list, routing and validation.
use flow_config::custom_node_manifest::{manifest_path, parse, CustomNodeManifest, FieldDecl};
use flow_domain::NodeType;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Read},
    path::{Path, PathBuf},
};

/// Route admitted by the scan, including the identity used for grants and spawn checks.
#[derive(Debug, Clone)]
pub struct DiscoveredCustomNode {
    pub manifest: CustomNodeManifest,
    pub source: PathBuf,
    pub content_hash: String,
}

impl DiscoveredCustomNode {
    pub fn entry(&self) -> PathBuf {
        self.source.join(&self.manifest.package.entry)
    }
}

/// Read the exact bytes used for parsing and content identity, with a fixed budget.
pub fn read_manifest(path: &Path) -> io::Result<Vec<u8>> {
    const MAX_BYTES: usize = 256 * 1024;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_BYTES {
        return Err(io::Error::other("manifest exceeds 256 KiB"));
    }
    Ok(bytes)
}

/// Content identity used by grants: SHA-256(manifest bytes followed by entry bytes).
pub fn content_hash(manifest: &[u8], entry: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(manifest);
    hash.update(entry);
    hex::encode(hash.finalize())
}

pub fn content_hash_path(manifest: &[u8], entry: &Path) -> io::Result<String> {
    let mut hash = Sha256::new();
    hash.update(manifest);
    let mut file = std::fs::File::open(entry)?;
    let mut buffer = [0; 65536];
    loop {
        let size = file.read(&mut buffer)?;
        if size == 0 {
            break;
        }
        hash.update(&buffer[..size]);
    }
    Ok(hex::encode(hash.finalize()))
}

/// Compatibility registrations for bundled plugins. External plugins use manifests.
pub struct BundledRoute {
    pub node_type: &'static str,
    pub plugin_id: &'static str,
    binary_env: &'static str,
    legacy_binary_env: &'static str,
    pub sibling: &'static str,
    pub invoke: &'static str,
    pub manifest: &'static str,
    legacy_sibling: &'static str,
    legacy_manifest: &'static str,
}

pub const BUNDLED_ROUTES: &[BundledRoute] = &[
    BundledRoute {
        node_type: "harness",
        plugin_id: "harness-agent",
        binary_env: "FLOW_HARNESS_NODE_BIN",
        legacy_binary_env: "FLOW_AGENT_PLUGIN_BIN",
        sibling: "flow-harness-node",
        invoke: "agent/runTurn",
        manifest: include_str!("../../../../custom-nodes/harness/node/custom-node.toml"),
        legacy_sibling: "flow-agent-plugin",
        legacy_manifest: include_str!("legacy/harness.toml"),
    },
    BundledRoute {
        node_type: "llm",
        plugin_id: "llm",
        binary_env: "FLOW_LLM_NODE_BIN",
        legacy_binary_env: "FLOW_LLM_PLUGIN_BIN",
        sibling: "flow-llm-node",
        invoke: "llm/invoke",
        manifest: include_str!("../../../../custom-nodes/llm/node/custom-node.toml"),
        legacy_sibling: "flow-llm-plugin",
        legacy_manifest: include_str!("legacy/llm.toml"),
    },
];

impl BundledRoute {
    pub fn manifest_for_binary(&self, binary: &Path) -> &'static str {
        if binary
            .file_stem()
            .is_some_and(|name| name == self.legacy_sibling)
        {
            self.legacy_manifest
        } else {
            self.manifest
        }
    }

    pub fn sibling_binary(&self, directory: &Path) -> Option<PathBuf> {
        [self.sibling, self.legacy_sibling]
            .iter()
            .map(|name| directory.join(format!("{name}{}", std::env::consts::EXE_SUFFIX)))
            .find(|candidate| candidate.is_file())
    }

    pub fn binary_override(
        &self,
        environment: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Option<std::ffi::OsString> {
        environment(self.binary_env).or_else(|| environment(self.legacy_binary_env))
    }

    /// Match the actual executor environment and its sibling binary layout.
    pub fn binary(
        &self,
        executor: Option<&Path>,
        override_path: Option<std::ffi::OsString>,
    ) -> Option<PathBuf> {
        let path = override_path
            .map(PathBuf::from)
            .or_else(|| self.sibling_binary(executor?.parent()?))?;
        path.is_file().then_some(path)
    }
}

pub fn default_routes(
    program: Option<&Path>,
    environment: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> BTreeMap<String, String> {
    if program.is_none() {
        return BTreeMap::new();
    }
    let mut routes: BTreeMap<_, _> = BUNDLED_ROUTES
        .iter()
        .filter(|route| {
            route
                .binary(program, route.binary_override(&environment))
                .is_some()
        })
        .map(|route| (route.node_type.into(), route.plugin_id.into()))
        .collect();
    if let Some(files) = program
        .and_then(Path::parent)
        .and_then(flow_config::custom_node_fs::DesktopPlaywright::locate)
    {
        let host = std::env::current_exe()
            .ok()
            .and_then(|exe| exe.parent()?.canonicalize().ok());
        if host.as_deref() == files.entry.parent() {
            routes.insert("playwright".into(), "playwright".into());
        }
    }
    routes
}

/// A desktop sidecar is a dynamic node, never an automatically granted built-in.
pub fn desktop_playwright(dir: &Path) -> Option<DiscoveredCustomNode> {
    let files = flow_config::custom_node_fs::DesktopPlaywright::locate(dir)?;
    let raw = include_str!("../../../../custom-nodes/playwright/node/custom-node.toml").replace(
        r#"program = "node""#,
        &format!("executable = {}", json!(files.executable()?)),
    );
    let mut manifest = parse(&raw).ok()?;
    manifest.package.entry = files.entry.to_str()?.to_owned();
    // Hash the installed JS as well as the lockfile, including the CLI used for downloads.
    fn add_runtime(dir: &Path, identity: &mut Vec<u8>) -> Option<()> {
        let mut entries = dir.read_dir().ok()?.collect::<io::Result<Vec<_>>>().ok()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let kind = entry.file_type().ok()?;
            identity.extend(entry.file_name().as_encoded_bytes());
            identity.push(0);
            if kind.is_dir() {
                add_runtime(&entry.path(), identity)?;
                identity.push(0);
            } else if kind.is_file() {
                identity.extend(content_hash_path(&[], &entry.path()).ok()?.as_bytes());
            } else {
                return None;
            }
        }
        Some(())
    }
    let mut identity = raw.into_bytes();
    identity.extend(content_hash_path(&[], &files.node).ok()?.as_bytes());
    add_runtime(&files.root.join("runtime"), &mut identity)?;
    let content_hash = content_hash_path(&identity, &files.entry).ok()?;
    Some(DiscoveredCustomNode {
        source: files.root,
        manifest,
        content_hash,
    })
}

#[derive(Clone)]
pub struct ScanRow {
    pub bundled: bool,
    pub id: String,
    pub directory_name: String,
    pub source: PathBuf,
    pub load_state: &'static str,
    pub load_error: Option<String>,
    pub entry_contained: bool,
    pub entry_symlink: bool,
    pub entry_oversize: bool,
    pub manifest: Option<CustomNodeManifest>,
    pub plugin: Option<DiscoveredCustomNode>,
}
impl ScanRow {
    pub fn annotate(&self, mut value: Value) -> Value {
        value["id"] = json!(self.id);
        value["source"] = json!(self.source);
        value["directory_name"] = json!(self.directory_name);
        value["id_matches_directory"] = json!(self.id == self.directory_name);
        value["load_state"] = json!(self.load_state);
        value["load_error"] = json!(self.load_error);
        value["entry_contained"] = json!(self.entry_contained);
        value["entry_symlink"] = json!(self.entry_symlink);
        value["entry_oversize"] = json!(self.entry_oversize);
        value["service"] = json!(self.manifest.as_ref().is_some_and(|m| m.service.is_some()));
        value
    }
}
#[derive(Clone)]
pub struct CustomNodeSnapshot {
    pub rows: Vec<ScanRow>,
}
impl CustomNodeSnapshot {
    pub fn add_desktop_playwright(&mut self, dir: &Path) {
        if self.rows.iter().any(|r| r.id == "playwright") {
            return;
        }
        if let Some(plugin) = desktop_playwright(dir) {
            self.rows.push(ScanRow {
                bundled: true,
                id: plugin.manifest.package.id.clone(),
                directory_name: String::new(),
                source: plugin.source.clone(),
                load_state: "loaded",
                load_error: None,
                entry_contained: false,
                entry_symlink: false,
                entry_oversize: false,
                manifest: Some(plugin.manifest.clone()),
                plugin: Some(plugin),
            });
        }
    }

    pub fn dynamic_types(&self) -> BTreeSet<String> {
        self.rows
            .iter()
            .filter_map(|r| r.plugin.as_ref())
            .flat_map(|p| p.manifest.package.node_types.iter().cloned())
            .filter(|name| NodeType::parse(name).is_none())
            .collect()
    }
    pub fn forms(&self) -> BTreeMap<String, Vec<FieldDecl>> {
        self.rows
            .iter()
            .filter_map(|r| r.plugin.as_ref())
            .flat_map(|p| p.manifest.ui.params_forms.iter())
            .filter(|f| NodeType::parse(&f.node_type).is_none())
            .map(|f| (f.node_type.clone(), f.fields.clone()))
            .collect()
    }
}
/// Blocking, caller must already own a publication lease. `defaults` describes actual executor defaults.
pub fn scan_unlocked(
    root: &Path,
    defaults: &BTreeMap<String, String>,
) -> io::Result<CustomNodeSnapshot> {
    let mut directories = std::fs::read_dir(root)?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<Vec<_>>>()?;
    directories.retain(|p| {
        p.is_dir()
            && !p
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .starts_with('.')
    });
    directories.sort();
    let mut rows = Vec::new();
    for directory in directories {
        let path = manifest_path(&directory);
        if !path.is_file() {
            continue;
        }
        let name = directory
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let mut row = ScanRow {
            bundled: false,
            id: name.clone(),
            directory_name: name,
            source: directory.clone(),
            load_state: "broken",
            load_error: None,
            entry_contained: false,
            entry_symlink: false,
            entry_oversize: false,
            manifest: None,
            plugin: None,
        };
        let result = (|| -> Result<DiscoveredCustomNode, String> {
            let bytes = read_manifest(&path).map_err(|e| e.to_string())?;
            let manifest = parse(std::str::from_utf8(&bytes).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
            row.id = manifest.package.id.clone();
            row.manifest = Some(manifest.clone());
            if manifest.package.protocol >> 16 != flow_custom_node_sdk::PROTOCOL_VERSION >> 16 {
                return Err("protocol major mismatch".into());
            }
            if manifest.package.node_types.iter().any(|name| {
                NodeType::parse(name).is_some()
                    && !BUNDLED_ROUTES.iter().any(|route| route.node_type == name)
            }) {
                return Err("node_types contains builtin type".into());
            }
            let entry = PathBuf::from(&manifest.package.entry);
            let entry = if entry.is_absolute() {
                entry
            } else {
                directory.join(entry)
            };
            let metadata = std::fs::metadata(&entry).map_err(|e| e.to_string())?;
            if !metadata.is_file() {
                return Err("entry is not a file".into());
            }
            row.entry_symlink = std::fs::symlink_metadata(&entry)
                .map_err(|e| e.to_string())?
                .file_type()
                .is_symlink();
            row.entry_contained = entry
                .canonicalize()
                .map_err(|e| e.to_string())?
                .starts_with(directory.canonicalize().map_err(|e| e.to_string())?);
            row.entry_oversize = metadata.len() > 256 * 1024 * 1024;
            let content_hash = content_hash_path(&bytes, &entry).map_err(|e| e.to_string())?;
            Ok(DiscoveredCustomNode {
                manifest,
                source: directory,
                content_hash,
            })
        })();
        match result {
            Ok(plugin) => {
                row.load_state = "loaded";
                row.plugin = Some(plugin);
            }
            Err(e) => row.load_error = Some(e),
        }
        rows.push(row);
    }
    let mut counts = BTreeMap::new();
    for row in &rows {
        if row.manifest.is_some() {
            *counts.entry(row.id.clone()).or_insert(0usize) += 1;
        }
    }
    let mut occupied = defaults.clone();
    for row in &mut rows {
        if counts.get(&row.id).is_some_and(|n| *n > 1) {
            row.load_state = "conflict";
            row.load_error = Some("duplicate plugin id".into());
            row.plugin = None;
            continue;
        }
        let Some(plugin) = &row.plugin else {
            continue;
        };
        if let Some(other) = plugin
            .manifest
            .package
            .node_types
            .iter()
            .filter_map(|n| occupied.get(n))
            .find(|id| *id != &row.id)
        {
            row.load_state = "broken";
            row.load_error = Some(format!("node type overlaps plugin {other}"));
            row.plugin = None;
            continue;
        }
        for name in &plugin.manifest.package.node_types {
            occupied.insert(name.clone(), row.id.clone());
        }
    }
    Ok(CustomNodeSnapshot { rows })
}
pub fn scan(root: &Path, defaults: &BTreeMap<String, String>) -> io::Result<CustomNodeSnapshot> {
    let _lease = flow_config::custom_node_fs::RootLease::shared(root)?;
    scan_unlocked(root, defaults)
}

#[derive(Clone, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: std::time::SystemTime,
}
#[derive(Clone, PartialEq, Eq)]
struct ScanStamp {
    manifest: PathBuf,
    manifest_stamp: Option<FileStamp>,
    entry: Option<(PathBuf, Option<FileStamp>)>,
}
#[derive(Clone)]
struct CachedSnapshot {
    defaults: BTreeMap<String, String>,
    stamps: Vec<ScanStamp>,
    snapshot: CustomNodeSnapshot,
}
static SNAPSHOTS: std::sync::OnceLock<std::sync::Mutex<BTreeMap<PathBuf, CachedSnapshot>>> =
    std::sync::OnceLock::new();
fn cache() -> &'static std::sync::Mutex<BTreeMap<PathBuf, CachedSnapshot>> {
    SNAPSHOTS.get_or_init(Default::default)
}
fn stamp(path: &Path) -> io::Result<Option<FileStamp>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(FileStamp {
            len: metadata.len(),
            modified: metadata.modified()?,
        })),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
fn scan_stamps(root: &Path, snapshot: &CustomNodeSnapshot) -> io::Result<Vec<ScanStamp>> {
    let mut stamps = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let directory = entry?.path();
        if !directory.is_dir()
            || directory
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .starts_with('.')
        {
            continue;
        }
        let manifest = manifest_path(&directory);
        let entry = snapshot
            .rows
            .iter()
            .find(|row| row.source == directory)
            .and_then(|row| row.manifest.as_ref())
            .map(|m| {
                let path = directory.join(&m.package.entry);
                stamp(&path).map(|value| (path, value))
            })
            .transpose()?;
        stamps.push(ScanStamp {
            manifest_stamp: stamp(&manifest)?,
            manifest,
            entry,
        });
    }
    stamps.sort_by(|a, b| a.manifest.cmp(&b.manifest));
    Ok(stamps)
}
/// Listing/recheck optimization only. Same-length writes preserving timestamps
/// can be missed. Never use this cache to authorize a spawn or managed publication.
pub fn scan_cached(
    root: &Path,
    defaults: &BTreeMap<String, String>,
) -> io::Result<CustomNodeSnapshot> {
    let root = root.canonicalize()?;
    let _lease = flow_config::custom_node_fs::RootLease::shared(&root)?;
    let old = cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&root)
        .cloned();
    if let Some(old) = old {
        if old.defaults == *defaults
            && scan_stamps(&root, &old.snapshot).ok().as_ref() == Some(&old.stamps)
        {
            return Ok(old.snapshot);
        }
    }
    let snapshot = scan_unlocked(&root, defaults)?;
    if let Ok(stamps) = scan_stamps(&root, &snapshot) {
        cache().lock().unwrap_or_else(|e| e.into_inner()).insert(
            root,
            CachedSnapshot {
                defaults: defaults.clone(),
                stamps,
                snapshot: snapshot.clone(),
            },
        );
    }
    Ok(snapshot)
}
pub fn invalidate(root: &Path) {
    if let Ok(root) = root.canonicalize() {
        cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&root);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundled_binary_override_prefers_the_custom_node_variable() {
        use std::ffi::OsString;

        for (route, current, legacy) in [
            (
                &BUNDLED_ROUTES[0],
                "FLOW_HARNESS_NODE_BIN",
                "FLOW_AGENT_PLUGIN_BIN",
            ),
            (
                &BUNDLED_ROUTES[1],
                "FLOW_LLM_NODE_BIN",
                "FLOW_LLM_PLUGIN_BIN",
            ),
        ] {
            let current_path = Some(OsString::from("current"));
            let legacy_path = Some(OsString::from("legacy"));
            assert_eq!(
                route.binary_override(|key| match key {
                    key if key == current => current_path.clone(),
                    key if key == legacy => legacy_path.clone(),
                    _ => None,
                }),
                current_path
            );
            assert_eq!(
                route.binary_override(|key| (key == legacy).then(|| OsString::from("legacy"))),
                legacy_path
            );
        }
    }
    fn plugin(root: &Path, directory: &str, id: &str, node: &str) {
        let path = root.join(directory);
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("entry"), b"plugin bytes").unwrap();
        std::fs::write(path.join("plugin.toml"),format!("[plugin]\nid={id:?}\nversion=\"1\"\nentry=\"entry\"\nprotocol=2\nnode_types=[{node:?}]\n[methods]\ninvoke=\"invoke\"\n")).unwrap();
    }
    #[test]
    fn desktop_playwright_tracks_runtime_changes_and_yields_to_installed_packages() {
        let bin = tempfile::tempdir().unwrap();
        let dir = bin.path();
        let js = dir.join("playwright/runtime/node_modules/playwright/cli.js");
        std::fs::create_dir_all(js.parent().unwrap()).unwrap();
        for name in ["flow-playwright-node", "flow-playwright-js"] {
            std::fs::write(
                dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX)),
                b"bin",
            )
            .unwrap();
        }
        std::fs::write(dir.join("playwright/runtime/wrapper.js"), b"wrapper").unwrap();
        assert!(desktop_playwright(dir).is_none());
        std::fs::write(&js, b"cli").unwrap();
        let bundled = desktop_playwright(dir).unwrap();
        assert_eq!(
            bundled.entry().parent().unwrap(),
            dir.canonicalize().unwrap()
        );
        std::fs::write(js, b"new cli").unwrap();
        assert_ne!(
            desktop_playwright(dir).unwrap().content_hash,
            bundled.content_hash
        );

        let root = tempfile::tempdir().unwrap();
        plugin(root.path(), "playwright", "playwright", "playwright");
        let mut snapshot = scan(root.path(), &BTreeMap::new()).unwrap();
        snapshot.add_desktop_playwright(dir);
        assert_eq!(snapshot.rows.len(), 1);
        assert!(!snapshot.rows[0].bundled);
        assert!(snapshot.rows[0].plugin.is_some());
    }

    #[test]
    fn duplicate_ids_disable_both_and_different_ids_keep_first_owner() {
        let root = tempfile::tempdir().unwrap();
        plugin(root.path(), "a", "duplicate", "first-node");
        plugin(root.path(), "b", "duplicate", "second-node");
        plugin(root.path(), "c", "first", "shared-node");
        plugin(root.path(), "d", "second", "shared-node");
        let snapshot = scan(root.path(), &BTreeMap::new()).unwrap();
        assert_eq!(
            snapshot
                .rows
                .iter()
                .map(|r| r.load_state)
                .collect::<Vec<_>>(),
            vec!["conflict", "conflict", "loaded", "broken"]
        );
        assert_eq!(
            snapshot.dynamic_types(),
            BTreeSet::from(["shared-node".into()])
        );
        let loaded = snapshot.rows[2].plugin.as_ref().unwrap();
        assert_eq!(
            loaded.content_hash,
            content_hash(
                &std::fs::read(root.path().join("c/plugin.toml")).unwrap(),
                b"plugin bytes"
            )
        );
    }
    #[test]
    fn malformed_and_oversized_manifests_are_visible_and_hidden_directories_ignored() {
        let root = tempfile::tempdir().unwrap();
        plugin(root.path(), "a", "valid", "custom-node");
        plugin(root.path(), ".hidden", "hidden", "hidden-node");
        std::fs::create_dir(root.path().join("broken")).unwrap();
        std::fs::write(root.path().join("broken/plugin.toml"), b"invalid").unwrap();
        std::fs::create_dir(root.path().join("large")).unwrap();
        std::fs::write(root.path().join("large/plugin.toml"), vec![b'x'; 262145]).unwrap();
        let snapshot = scan(
            root.path(),
            &BTreeMap::from([("custom-node".into(), "default-owner".into())]),
        )
        .unwrap();
        assert_eq!(snapshot.rows.len(), 3);
        assert!(snapshot.rows.iter().all(|r| r.plugin.is_none()));
        assert!(snapshot.rows[0]
            .load_error
            .as_ref()
            .unwrap()
            .contains("default-owner"));
        assert!(snapshot.rows[2]
            .load_error
            .as_ref()
            .unwrap()
            .contains("256 KiB"));
    }
    #[test]
    fn listing_cache_is_best_effort_and_explicit_invalidation_forces_new_hash() {
        let root = tempfile::tempdir().unwrap();
        plugin(root.path(), "demo", "demo", "custom");
        let first = scan_cached(root.path(), &BTreeMap::new()).unwrap();
        let old_hash = first.rows[0].plugin.as_ref().unwrap().content_hash.clone();
        let entry = root.path().join("demo/entry");
        let modified = std::fs::metadata(&entry).unwrap().modified().unwrap();
        let size = std::fs::metadata(&entry).unwrap().len();
        std::fs::write(&entry, vec![b'x'; size as usize]).unwrap();
        std::fs::File::open(&entry)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(modified))
            .unwrap();
        let cached = scan_cached(root.path(), &BTreeMap::new()).unwrap();
        assert_eq!(
            cached.rows[0].plugin.as_ref().unwrap().content_hash,
            old_hash
        );
        // Start/install use uncached scanning even when the listing stamp matches.
        let fresh = scan(root.path(), &BTreeMap::new()).unwrap();
        assert_ne!(
            fresh.rows[0].plugin.as_ref().unwrap().content_hash,
            old_hash
        );
        invalidate(root.path());
        let refreshed = scan_cached(root.path(), &BTreeMap::new()).unwrap();
        assert_eq!(
            refreshed.rows[0].plugin.as_ref().unwrap().content_hash,
            fresh.rows[0].plugin.as_ref().unwrap().content_hash
        );
        plugin(root.path(), "new", "new", "other");
        assert_eq!(
            scan_cached(root.path(), &BTreeMap::new())
                .unwrap()
                .rows
                .len(),
            2
        );
    }
    #[cfg(unix)]
    #[test]
    fn legacy_external_entry_is_annotated_without_removing_its_route() {
        let root = tempfile::tempdir().unwrap();
        plugin(root.path(), "legacy", "legacy", "legacy-node");
        let entry = root.path().join("legacy/entry");
        std::fs::remove_file(&entry).unwrap();
        std::fs::write(root.path().join("external"), b"legacy").unwrap();
        std::os::unix::fs::symlink("../external", entry).unwrap();
        let snapshot = scan(root.path(), &BTreeMap::new()).unwrap();
        let row = &snapshot.rows[0];
        assert!(row.plugin.is_some());
        assert!(row.entry_symlink);
        assert!(!row.entry_contained);
    }
}
