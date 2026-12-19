//! Versioned environment bundles. Credentials are persisted only through the encrypted store.
use crate::{secrets::SecretSource, secrets_store::SecretFileStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, path::Path, sync::Mutex};

pub use flow_domain::EnvironmentBinding;
#[derive(Serialize, Deserialize)]
struct Revision {
    name: String,
    config: Value,
    secrets: BTreeMap<String, String>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Index {
    // A new generation prevents reuse of files left by an interrupted deletion.
    revisions: BTreeMap<String, (u128, usize)>,
}
#[derive(Default)]
struct Data {
    index: Index,
    environments: BTreeMap<String, Vec<Revision>>,
}
pub struct EnvironmentStore {
    path: std::path::PathBuf,
    encrypted: SecretFileStore,
    data: Mutex<Data>,
}

fn revision_path(path: &Path, generation: u128, number: usize) -> std::path::PathBuf {
    path.join(format!("revision-{generation:032x}-{number}.json"))
}

impl EnvironmentStore {
    pub fn open(path: &Path) -> Result<Self, String> {
        if path.is_dir()
            && !path
                .join("secrets.json")
                .try_exists()
                .map_err(|e| e.to_string())?
        {
            for entry in std::fs::read_dir(path).map_err(|e| e.to_string())? {
                if entry
                    .map_err(|e| e.to_string())?
                    .file_name()
                    .to_string_lossy()
                    .starts_with("revision-")
                {
                    return Err("missing encrypted environment index".into());
                }
            }
        }
        let encrypted = SecretFileStore::open(path)?;
        let mut data = Data::default();
        if let Some(value) = encrypted.get("ENVIRONMENTS") {
            if let Ok(index) = serde_json::from_str::<Index>(&value) {
                for (id, &(generation, count)) in &index.revisions {
                    if count == 0 {
                        return Err("empty environment history".into());
                    }
                    let mut versions = Vec::new();
                    for number in 1..=count {
                        let text =
                            encrypted.read_revision(&revision_path(path, generation, number))?;
                        let (owner, slot, revision): (u128, usize, Revision) =
                            serde_json::from_str(&text)
                                .map_err(|_| "invalid environment revision")?;
                        if (owner, slot) != (generation, number) {
                            return Err("environment revision mismatch".into());
                        }
                        versions.push(revision);
                    }
                    data.environments.insert(id.clone(), versions);
                }
                data.index = index;
            } else {
                #[derive(Deserialize)]
                struct Legacy {
                    environments: BTreeMap<String, Vec<Revision>>,
                }
                data.environments = serde_json::from_str::<Legacy>(&value)
                    .map_err(|_| "invalid environment data")?
                    .environments;
                // Publish the index only after every legacy revision is durable.
                for (id, versions) in &data.environments {
                    if versions.is_empty() {
                        return Err("empty environment history".into());
                    }
                    let generation = uuid::Uuid::now_v7().as_u128();
                    for (i, revision) in versions.iter().enumerate() {
                        Self::write_revision(path, &encrypted, generation, i + 1, revision)?;
                    }
                    data.index
                        .revisions
                        .insert(id.clone(), (generation, versions.len()));
                }
                encrypted.set(
                    "ENVIRONMENTS",
                    &serde_json::to_string(&data.index).map_err(|e| e.to_string())?,
                )?;
            }
        } else if !encrypted.names().is_empty() {
            return Err("cannot decrypt environment data".into());
        } else {
            encrypted.set(
                "ENVIRONMENTS",
                &serde_json::to_string(&data.index).map_err(|e| e.to_string())?,
            )?;
        }
        Ok(Self {
            path: path.into(),
            encrypted,
            data: Mutex::new(data),
        })
    }

    fn write_revision(
        path: &Path,
        encrypted: &SecretFileStore,
        generation: u128,
        number: usize,
        revision: &Revision,
    ) -> Result<(), String> {
        let text =
            serde_json::to_string(&(generation, number, revision)).map_err(|e| e.to_string())?;
        encrypted.write_revision(&revision_path(path, generation, number), &text)
    }

    pub fn list(&self) -> Vec<Value> {
        self.data.lock().unwrap().environments.iter().map(|(id, versions)| {
            let r = versions.last().unwrap();
            serde_json::json!({"id":id,"name":r.name,"revision":versions.len(),"config":r.config,"secrets":r.secrets.keys().collect::<Vec<_>>()})
        }).collect()
    }
    pub fn save(
        &self,
        id: &str,
        name: &str,
        config: Value,
        secret: Option<(&str, Option<&str>)>,
        expected: u64,
    ) -> Result<EnvironmentBinding, String> {
        if id == "default"
            || id.is_empty()
            || id.len() > 64
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err("invalid environment id".into());
        }
        if name.trim().is_empty()
            || name.len() > 128
            || !config.is_object()
            || serde_json::to_vec(&config)
                .map_err(|e| e.to_string())?
                .len()
                > 65536
        {
            return Err("invalid environment name or config".into());
        }
        if let Some((key, value)) = secret {
            if key.is_empty()
                || key.len() > 64
                || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                || value.is_some_and(|v| v.is_empty() || v.len() > 8192)
            {
                return Err("invalid secret name or value".into());
            }
        }
        let mut guard = self.data.lock().unwrap();
        let (generation, count) = guard
            .index
            .revisions
            .get(id)
            .copied()
            .unwrap_or_else(|| (uuid::Uuid::now_v7().as_u128(), 0));
        if count as u64 != expected {
            return Err("environment revision conflict".into());
        }
        let mut r = Revision {
            name: name.into(),
            config: config.clone(),
            secrets: guard
                .environments
                .get(id)
                .and_then(|v| v.last())
                .map(|r| r.secrets.clone())
                .unwrap_or_default(),
        };
        if let Some((key, value)) = secret {
            if let Some(value) = value {
                r.secrets.insert(key.into(), value.into());
            } else {
                r.secrets.remove(key);
            }
        }
        let number = count + 1;
        let revision = number as u64;
        let mut index = guard.index.clone();
        index.revisions.insert(id.into(), (generation, number));
        let json = serde_json::to_string(&index).map_err(|e| e.to_string())?;
        Self::write_revision(&self.path, &self.encrypted, generation, number, &r)?;
        self.encrypted.set_and_commit("ENVIRONMENTS", &json, || {
            guard.index = index;
            guard.environments.entry(id.into()).or_default().push(r);
        })?;
        Ok(EnvironmentBinding {
            id: id.into(),
            revision,
            config,
        })
    }
    pub fn delete(&self, id: &str, expected: u64) -> Result<(), String> {
        let mut guard = self.data.lock().unwrap();
        let mut index = guard.index.clone();
        let (generation, count) = index.revisions.remove(id).ok_or("environment not found")?;
        if count as u64 != expected {
            return Err("environment revision conflict".into());
        }
        let json = serde_json::to_string(&index).map_err(|e| e.to_string())?;
        self.encrypted.set_and_commit("ENVIRONMENTS", &json, || {
            guard.index = index;
            guard.environments.remove(id);
        })?;
        for number in 1..=count {
            if let Err(e) = std::fs::remove_file(revision_path(&self.path, generation, number)) {
                tracing::warn!(%e, "环境已删除，清理历史密文失败");
            }
        }
        Ok(())
    }

    pub fn bind(&self, id: &str) -> Result<EnvironmentBinding, String> {
        let guard = self.data.lock().unwrap();
        let versions = guard.environments.get(id).ok_or("environment not found")?;
        Ok(EnvironmentBinding {
            id: id.into(),
            revision: versions.len() as u64,
            config: versions.last().unwrap().config.clone(),
        })
    }
    pub fn credentials(
        &self,
        binding: &EnvironmentBinding,
    ) -> Result<BTreeMap<String, String>, String> {
        self.data
            .lock()
            .unwrap()
            .environments
            .get(&binding.id)
            .and_then(|v| {
                binding
                    .revision
                    .checked_sub(1)
                    .and_then(|i| v.get(i as usize))
            })
            .map(|v| v.secrets.clone())
            .ok_or_else(|| "environment revision missing".into())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn migrates_legacy_and_never_rewrites_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        SecretFileStore::open(path).unwrap().set("ENVIRONMENTS",
            r#"{"environments":{"dev":[{"name":"Dev","config":{},"secrets":{"K":"original"}}]}}"#).unwrap();
        let store = EnvironmentStore::open(path).unwrap();
        let binding = store.bind("dev").unwrap();
        let generation = store.data.lock().unwrap().index.revisions["dev"].0;
        let file = revision_path(path, generation, 1);
        let original = std::fs::read(&file).unwrap();
        store
            .save(
                "dev",
                "New",
                serde_json::json!({}),
                Some(("K", Some("updated"))),
                1,
            )
            .unwrap();
        assert_eq!(original, std::fs::read(&file).unwrap());
        drop(store);
        let store = EnvironmentStore::open(path).unwrap();
        assert_eq!(store.credentials(&binding).unwrap()["K"], "original");
        assert_eq!(
            store.credentials(&store.bind("dev").unwrap()).unwrap()["K"],
            "updated"
        );
        store.delete("dev", 2).unwrap();
        assert!(!file.exists());
        assert!(EnvironmentStore::open(path).unwrap().list().is_empty());
    }

    #[test]
    fn missing_index_or_revision_rejects_incomplete_restore() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let store = EnvironmentStore::open(path).unwrap();
        store
            .save("dev", "Dev", serde_json::json!({}), None, 0)
            .unwrap();
        let generation = store.data.lock().unwrap().index.revisions["dev"].0;
        drop(store);
        let index = path.join("secrets.json");
        let backup = path.join("backup");
        std::fs::rename(&index, &backup).unwrap();
        assert!(EnvironmentStore::open(path).is_err());
        assert!(!index.exists());
        std::fs::rename(backup, index).unwrap();
        std::fs::remove_file(revision_path(path, generation, 1)).unwrap();
        assert!(EnvironmentStore::open(path).is_err());
    }

    #[test]
    fn isolation_versions_and_reopen() {
        let path = std::env::temp_dir().join(format!("flow-env-{}", uuid::Uuid::now_v7()));
        let s = EnvironmentStore::open(&path).unwrap();
        let a = s
            .save(
                "dev",
                "Development",
                serde_json::json!({"url":"dev"}),
                Some(("KEY", Some("old"))),
                0,
            )
            .unwrap();
        s.save(
            "dev",
            "Development",
            serde_json::json!({"url":"new"}),
            Some(("KEY", Some("new"))),
            1,
        )
        .unwrap();
        let b = s
            .save("prod", "Production", serde_json::json!({}), None, 0)
            .unwrap();
        assert_eq!(s.credentials(&a).unwrap()["KEY"], "old");
        assert!(s.credentials(&b).unwrap().is_empty());
        assert!(s
            .save("dev", "bad", serde_json::json!({}), None, 1)
            .is_err());
        assert!(!serde_json::to_string(&s.list()).unwrap().contains("old"));
        drop(s);
        assert_eq!(
            EnvironmentStore::open(&path)
                .unwrap()
                .credentials(&a)
                .unwrap()["KEY"],
            "old"
        );
        std::fs::remove_dir_all(path).unwrap();
    }
}
