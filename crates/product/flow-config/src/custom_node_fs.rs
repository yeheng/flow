//! Cooperative cross-process publication leases. Never unlink or replace the lock file.
use fs2::FileExt;
use std::{
    fs::{File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

pub fn custom_nodes_root() -> Option<PathBuf> {
    std::env::var_os("FLOW_CUSTOM_NODES_DIR")
        .or_else(|| std::env::var_os("FLOW_PLUGINS_DIR"))
        .map(PathBuf::from)
        .or_else(|| {
            crate::flow_home().map(|home| {
                let current = home.join("custom-nodes");
                let legacy = home.join("plugins");
                if !current.exists() && legacy.exists() {
                    legacy
                } else {
                    current
                }
            })
        })
}

pub const PUBLICATION_REVISION: &str = ".publish-revision";

/// The writer replaces this small file atomically after changing the live tree.
pub fn publication_revision() -> io::Result<Option<String>> {
    let Some(root) = custom_nodes_root() else {
        return Ok(None);
    };
    match std::fs::read_to_string(root.join(PUBLICATION_REVISION)) {
        Ok(value) => serde_json::from_str(&value)
            .map(Some)
            .map_err(io::Error::other),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
pub struct RootLease {
    file: File,
}
impl RootLease {
    fn open(root: &Path, name: &str, exclusive: bool) -> io::Result<Self> {
        let root = root.canonicalize()?;
        let path = root.join(name);
        let open_existing = || -> io::Result<File> {
            let metadata = std::fs::symlink_metadata(&path)?;
            if !metadata.is_file() || metadata.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "publication lock must be a regular file",
                ));
            }
            OpenOptions::new().read(true).write(exclusive).open(&path)
        };
        let file = match open_existing() {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                match OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&path)
                {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => open_existing()?,
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        if exclusive {
            FileExt::lock_exclusive(&file)?;
        } else {
            FileExt::lock_shared(&file)?;
        }
        Ok(Self { file })
    }
    /// Blocking: callers on an async runtime must acquire through spawn_blocking.
    pub fn shared(root: &Path) -> io::Result<Self> {
        Self::open(root, ".publish.lock", false)
    }
    pub fn exclusive(root: &Path) -> io::Result<Self> {
        Self::open(root, ".publish.lock", true)
    }
    /// Short receipt read/create/update critical sections only; never hold during copying.
    pub fn operations(root: &Path) -> io::Result<Self> {
        Self::open(root, ".ops.lock", true)
    }
}
impl Drop for RootLease {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

/// Tauri keeps sidecars next to the executable and resources in a platform-specific directory.
pub struct DesktopPlaywright {
    pub entry: PathBuf,
    pub node: PathBuf,
    pub root: PathBuf,
}

impl DesktopPlaywright {
    pub fn locate(dir: &Path) -> Option<Self> {
        // The host and executor can see the same macOS path as /var and /private/var.
        let dir = dir.canonicalize().ok()?;
        let binary = |name: &str| dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
        let entry = binary("flow-playwright-node");
        let node = binary("flow-playwright-js");
        if !entry.is_file() || !node.is_file() || entry.is_symlink() || node.is_symlink() {
            return None;
        }
        let root = [
            #[cfg(target_os = "macos")]
            dir.join("../Resources/playwright"),
            #[cfg(target_os = "linux")]
            dir.join("../lib/Flow/playwright"),
            #[cfg(target_os = "linux")]
            dir.join("../lib/flow-desktop/playwright"),
            #[cfg(target_os = "linux")]
            dir.join("../lib/flow/playwright"),
            dir.join("playwright"),
        ]
        .into_iter()
        .find(|root| {
            root.join("runtime/wrapper.js").is_file()
                && root
                    .join("runtime/node_modules/playwright/cli.js")
                    .is_file()
        })?;
        Some(Self { entry, node, root })
    }

    pub fn executable(&self) -> Option<String> {
        let path = self.node.to_str()?;
        #[cfg(windows)]
        return Some(path.trim_start_matches(r"\\?\").replace('\\', "/"));
        #[cfg(not(windows))]
        Some(path.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn readers_exclude_publication_and_release_on_drop() {
        let root = std::env::temp_dir().join(format!(
            "flow-root-lease-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&root).unwrap();
        let a = RootLease::shared(&root).unwrap();
        let b = RootLease::shared(&root).unwrap();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(".publish.lock"))
            .unwrap();
        assert_eq!(
            FileExt::try_lock_exclusive(&file).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(a);
        assert!(FileExt::try_lock_exclusive(&file).is_err());
        drop(b);
        FileExt::try_lock_exclusive(&file).unwrap();
        FileExt::unlock(&file).unwrap();
        drop(file);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[cfg(unix)]
    #[test]
    fn rejects_symbolic_lock_file() {
        let root = std::env::temp_dir().join(format!("flow-lock-link-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        std::os::unix::fs::symlink("missing", root.join(".publish.lock")).unwrap();
        assert!(RootLease::shared(&root).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
