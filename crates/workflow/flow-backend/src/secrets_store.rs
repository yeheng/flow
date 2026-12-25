//! 持久化密钥的加密文件存储（web 设置页管理的密钥落这里）。
//!
//! 两条边界（与 [`crate::secrets`] 的机制边界一致）：
//! - 名称列表对前端公开，**真值永不出进程内存**——RPC 永远不回显 value；
//! - 真值 AES-256-GCM 加密落盘，主密钥在 `<data_dir>/secret.key`（随机
//!   32 字节，unix 下 0600）。
//!
//! 实际防护边界（诚实声明）：密钥与密文分属两个文件，防的是**单文件**
//! 泄露——只拿到 secrets.json 解不出真值，只拿到 secret.key 也无密文可解。
//! 但两个文件同在 `data_dir`：**整目录泄露（备份/同步盘）会同时拿到两者，
//! 加密即失效**；它也防不了本机 root（进程内存里有主密钥）。若部署上需要
//! 「目录泄露仍保密」，须把 secret.key 放到 data_dir 之外或改用口令派生
//! 密钥（当前未实现）。
//!
//! 与环境变量（`FLOW_SECRET_*`）的关系：**stored 优先，env 兜底**。界面
//! 删除某个 stored 密钥后，同名 env 变量（若设过）重新生效。
//!
//! 为什么落盘形态要单独设计：主密钥与密文分开存，单文件泄露（只有密文
//! 或只有密钥）拿不到真值；两者同在 data_dir，整目录泄露仍会全泄——
//! 这是当前接受的边界，见上方声明。

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use aes_gcm::aead::{Aead, KeyInit, OsRng};
use aes_gcm::{Aes256Gcm, Nonce};
use serde::{Deserialize, Serialize};

use crate::secrets::SecretSource;

/// 单条密文的落盘形态（nonce 每条随机，hex 编码）。
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    /// 该条密文的随机 nonce（hex）。
    nonce: String,
    /// 密文（hex）。
    value: String,
}

/// 密钥文件的整体形态。
///
/// 带 `version` 是为了将来换算法或换 KDF 时能识别旧文件；当前只有
/// v1，写入时固定填 1。
#[derive(Debug, Default, Serialize, Deserialize)]
struct FileBody {
    /// 文件格式版本。
    version: u32,
    /// 名称 → 密文条目。
    secrets: BTreeMap<String, Entry>,
}

/// 基于文件的加密密钥存储。
///
/// 线程安全靠内部 `Mutex` 串行化「改内存 + 落盘」：并发写同一目录时，
/// 否则会出现内存与文件分叉（后写覆盖先写）。
pub struct SecretFileStore {
    /// secrets.json 路径（原子写：tmp + rename）。
    path: PathBuf,
    /// AES-256-GCM 加密器（密钥在进程内存中，仅此一处持有）。
    cipher: Aes256Gcm,
    /// 见 [`SecretFileStore::invocation_key`]。
    invocation_key: String,
    /// 名称 → 密文条目。
    inner: Mutex<BTreeMap<String, Entry>>,
}

impl SecretFileStore {
    /// 打开（或初始化）`<dir>` 下的密钥存储：secret.key + secrets.json。
    ///
    /// 仅首次初始化时随机生成主密钥并落盘：每个密钥条目用独立随机 nonce 加密，
    /// 密钥与密文分属两个文件，单文件泄露无法还原真值（整目录泄露
    /// 不在此防护范围，见模块声明）。
    ///
    /// # Errors
    /// 目录不可创建、主密钥长度非法、密钥文件不可读或解析失败时返回
    /// 错误——解析失败不静默重来：宁可启动失败，也不要带着空清单继续，
    /// 那会让界面显示「密钥已清空」。
    pub fn open(dir: &Path) -> Result<SecretFileStore, String> {
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("创建密钥目录 {} 失败：{e}", dir.display()))?;
        let path = dir.join("secrets.json");
        let inner = match std::fs::read(&path) {
            Ok(bytes) => {
                let body: FileBody = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("解析 {} 失败：{e}", path.display()))?;
                body.secrets
            }
            // 首次启动还没有密钥文件：空清单起步。
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => return Err(format!("读取 {} 失败：{err}", path.display())),
        };
        let key_path = dir.join("secret.key");
        let key: [u8; 32] = match std::fs::read(&key_path) {
            // 长度必须正好 32 字节（AES-256）：截断或超长都说明文件被改过。
            Ok(bytes) => bytes
                .try_into()
                .map_err(|_| format!("密钥主文件 {} 长度非法（须 32 字节）", key_path.display()))?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !inner.is_empty() {
                    return Err(format!(
                        "已有密文但缺少 {}，请恢复原主密钥",
                        key_path.display()
                    ));
                }
                // 首次初始化：随机主密钥，0600 落盘（unix）。
                let mut key = [0u8; 32];
                use aes_gcm::aead::rand_core::RngCore;
                OsRng.fill_bytes(&mut key);
                write_private(&key_path, &key)?;
                sync_parent(&key_path)?;
                key
            }
            Err(err) => return Err(format!("读取 {} 失败：{err}", key_path.display())),
        };
        Ok(SecretFileStore {
            path,
            cipher: Aes256Gcm::new((&key).into()),
            invocation_key: flow_facts::codec::digest(
                &[b"flow.invocation.key.v1\0".as_slice(), &key].concat(),
            ),
            inner: Mutex::new(inner),
        })
    }

    /// 签发 `/invocations` 能力令牌的密钥，由主密钥派生：随数据目录搬家，
    /// 又不受管理令牌轮换影响。
    pub fn invocation_key(&self) -> &str {
        &self.invocation_key
    }

    /// 加密一条真值，返回可落盘的密文条目。
    ///
    /// 每条独立随机 nonce：同一密钥多次加密的密文不同，泄露一条密文
    /// 推不出其他条，也看不出「哪些条目值相同」。
    fn encrypt(&self, value: &str) -> Result<Entry, String> {
        let mut nonce_bytes = [0u8; 12];
        use aes_gcm::aead::rand_core::RngCore;
        OsRng.fill_bytes(&mut nonce_bytes);
        let ciphertext = self
            .cipher
            .encrypt(Nonce::from_slice(&nonce_bytes), value.as_bytes())
            .map_err(|e| format!("密钥加密失败：{e}"))?;
        Ok(Entry {
            nonce: hex::encode(nonce_bytes),
            value: hex::encode(ciphertext),
        })
    }

    /// 解密一条密文；任何异常（hex 非法、长度不对、认证失败）都返回
    /// `None`，与「未配置」同义。
    ///
    /// 认证失败包含「主密钥换了一把」的情况：此时不该把损坏当成致命错误，
    /// 只需让该密钥表现为未配置，界面可以重新写入。
    fn decrypt(&self, entry: &Entry) -> Option<String> {
        let nonce: [u8; 12] = hex::decode(&entry.nonce).ok()?.try_into().ok()?;
        let ciphertext = hex::decode(&entry.value).ok()?;
        let plaintext = self
            .cipher
            .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
            .ok()?;
        String::from_utf8(plaintext).ok()
    }

    pub(super) fn write_revision(&self, path: &Path, value: &str) -> Result<(), String> {
        let bytes = serde_json::to_vec(&self.encrypt(value)?).map_err(|e| e.to_string())?;
        write_private(path, &bytes)?;
        sync_parent(path)
    }

    pub(super) fn read_revision(&self, path: &Path) -> Result<String, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let entry = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        self.decrypt(&entry)
            .ok_or_else(|| "cannot decrypt environment revision".into())
    }

    /// 把整份密钥表原子落盘。
    fn persist(&self, secrets: &BTreeMap<String, Entry>) -> Result<(), String> {
        let body = FileBody {
            version: 1,
            secrets: secrets.clone(),
        };
        let json =
            serde_json::to_vec_pretty(&body).map_err(|e| format!("密钥文件序列化失败：{e}"))?;
        write_private(&self.path, &json)
    }

    /// 写入（或覆盖）一个密钥。值不出本进程。
    ///
    /// 替换前失败回滚内存，替换后同步失败则保留已经生效的值。
    pub fn set(&self, name: &str, value: &str) -> Result<(), String> {
        self.set_and_commit(name, value, || {})
    }

    pub(super) fn set_and_commit(
        &self,
        name: &str,
        value: &str,
        committed: impl FnOnce(),
    ) -> Result<(), String> {
        let entry = self.encrypt(value)?;
        let mut secrets = self.inner.lock().unwrap();
        let previous = secrets.insert(name.to_string(), entry);
        let result = self.persist(&secrets);
        if result.is_err() {
            // 落盘失败回滚内存，避免「界面显示已保存、重启后消失」
            if let Some(previous) = previous {
                secrets.insert(name.to_string(), previous);
            } else {
                secrets.remove(name);
            }
            return result;
        }
        committed();
        sync_parent(&self.path)
    }

    /// 删除一个密钥；返回是否真的删了（env 来源的名字不在这里，返回 false）。
    ///
    /// 返回值让调用方能区分「删掉了」与「本来就没有」：界面据此提示，
    /// 而不是把两者都报成成功。
    pub fn delete(&self, name: &str) -> Result<bool, String> {
        let mut secrets = self.inner.lock().unwrap();
        let Some(removed) = secrets.remove(name) else {
            return Ok(false);
        };
        let result = self.persist(&secrets);
        if result.is_err() {
            secrets.insert(name.to_string(), removed);
        }
        result?;
        sync_parent(&self.path)?;
        Ok(true)
    }
}

impl SecretSource for SecretFileStore {
    /// 取真值：解密失败与未配置同义（`None`）。
    fn get(&self, name: &str) -> Option<String> {
        let secrets = self.inner.lock().unwrap();
        secrets.get(name).and_then(|entry| self.decrypt(entry))
    }

    /// 列出已配置的名称（不含值）。
    fn names(&self) -> Vec<String> {
        self.inner.lock().unwrap().keys().cloned().collect()
    }
}

#[cfg(test)]
thread_local! { static FAIL_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

fn sync_parent(path: &Path) -> Result<(), String> {
    #[cfg(test)]
    if FAIL_SYNC.replace(false) {
        return Err("injected directory sync failure".into());
    }
    #[cfg(unix)]
    {
        let dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::File::open(dir)
            .and_then(|file| file.sync_all())
            .map_err(|e| format!("{} 已替换，目录同步失败，持久性未确认：{e}", path.display()))?;
    }
    Ok(())
}

/// 0600 写入（unix；其他平台尽力而为）。tmp + rename 原子落盘。
///
/// tmp + rename 是为了避免「写一半的密钥文件」：崩溃留下的半文件会被
/// 解析成整体损坏，rename 则保证读者只看到旧版本或新版本。
fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let failed = |e: std::io::Error| format!("写入 {} 失败：{e}", path.display());
    let mut tmp = tempfile::NamedTempFile::new_in(parent).map_err(failed)?;
    tmp.write_all(bytes).map_err(failed)?;
    tmp.as_file().sync_all().map_err(failed)?;
    tmp.persist(path).map_err(|e| failed(e.error))?;
    Ok(())
}

/// 加密存储的落盘一致性测试。
#[cfg(test)]
mod tests {
    use super::*;

    /// 造一个本次运行独占的临时目录（并发测试不互相干扰）。
    fn tempdir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "flow-secrets-test-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn missing_key_never_replaces_existing_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let store = SecretFileStore::open(dir.path()).unwrap();
        store.set("K", "saved").unwrap();
        let key = dir.path().join("secret.key");
        #[cfg(unix)]
        for path in [&key, &dir.path().join("secrets.json")] {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        std::fs::rename(&key, dir.path().join("backup")).unwrap();
        assert!(SecretFileStore::open(dir.path()).is_err());
        assert!(!key.exists());
    }

    #[test]
    fn interrupted_environment_migration_can_retry_from_legacy_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let legacy = r#"{"environments":{"dev":[{"name":"Dev","config":{},"secrets":{}}]}}"#;
        SecretFileStore::open(path)
            .unwrap()
            .set("ENVIRONMENTS", legacy)
            .unwrap();
        FAIL_SYNC.set(true);
        assert!(crate::environments::EnvironmentStore::open(path).is_err());
        assert_eq!(
            SecretFileStore::open(path)
                .unwrap()
                .get("ENVIRONMENTS")
                .as_deref(),
            Some(legacy)
        );
        let store = crate::environments::EnvironmentStore::open(path).unwrap();
        assert_eq!(store.bind("dev").unwrap().revision, 1);
    }

    #[test]
    fn sync_failure_keeps_installed_changes() {
        let dir = tempfile::tempdir().unwrap();
        let store = SecretFileStore::open(dir.path()).unwrap();
        store.set("K", "old").unwrap();
        FAIL_SYNC.set(true);
        assert!(store.set("K", "new").is_err());
        assert_eq!(store.get("K").as_deref(), Some("new"));
        assert_eq!(
            store.get("K"),
            SecretFileStore::open(dir.path()).unwrap().get("K")
        );
        FAIL_SYNC.set(true);
        assert!(store.delete("K").is_err());
        assert_eq!(store.get("K"), None);
        assert_eq!(
            store.get("K"),
            SecretFileStore::open(dir.path()).unwrap().get("K")
        );
    }

    /// 落盘失败必须回滚内存：界面不能显示「已保存」而重启后消失。
    #[test]
    fn failed_writes_restore_existing_and_absent_entries() {
        let dir = tempdir();
        let store = SecretFileStore::open(&dir).unwrap();
        store.set("K", "original").unwrap();
        std::fs::rename(dir.join("secrets.json"), dir.join("saved.json")).unwrap();
        std::fs::create_dir(dir.join("secrets.json")).unwrap();
        assert!(store.set("K", "replacement").is_err());
        assert_eq!(store.get("K").as_deref(), Some("original"));
        assert!(store.set("NEW", "value").is_err());
        assert_eq!(store.get("NEW"), None);
        assert!(store.delete("K").is_err());
        assert_eq!(store.names(), vec!["K".to_owned()]);
        std::fs::remove_dir(dir.join("secrets.json")).unwrap();
        std::fs::rename(dir.join("saved.json"), dir.join("secrets.json")).unwrap();
        let reopened = SecretFileStore::open(&dir).unwrap();
        assert_eq!(reopened.get("K").as_deref(), Some("original"));
        store.set("K", "replacement").unwrap();
        assert_eq!(
            SecretFileStore::open(&dir).unwrap().get("K").as_deref(),
            Some("replacement")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// 损坏条目不得 panic、不得毒化整个存储：只让该条目表现为未配置。
    #[test]
    fn corrupt_entries_never_panic_or_poison_the_store() {
        let dir = tempdir();
        let store = SecretFileStore::open(&dir).unwrap();
        store.set("VALID", "value").unwrap();
        for nonce in [
            "".to_owned(),
            "0".to_owned(),
            "00".repeat(11),
            "00".repeat(12),
            "00".repeat(13),
            "invalid hex".to_owned(),
        ] {
            store.inner.lock().unwrap().insert(
                "BAD".into(),
                Entry {
                    nonce,
                    value: "00".into(),
                },
            );
            store.persist(&store.inner.lock().unwrap()).unwrap();
            let reopened = SecretFileStore::open(&dir).unwrap();
            assert_eq!(reopened.get("BAD"), None);
            assert_eq!(reopened.get("VALID").as_deref(), Some("value"));
            assert_eq!(reopened.names().len(), 2);
            reopened.set("BAD", "fixed").unwrap();
            assert_eq!(reopened.get("BAD").as_deref(), Some("fixed"));
            assert!(reopened.delete("BAD").unwrap());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// 写入→读取→删除的往返，以及重启后仍在；磁盘上不得出现明文。
    #[test]
    fn set_get_delete_roundtrip_survives_reopen() {
        let dir = tempdir();
        let store = SecretFileStore::open(&dir).unwrap();
        store.set("OPENAI_KEY", "s3cret-value").unwrap();
        assert_eq!(store.get("OPENAI_KEY").as_deref(), Some("s3cret-value"));
        assert_eq!(store.names(), vec!["OPENAI_KEY".to_string()]);

        // 密文不落明文
        let raw = std::fs::read_to_string(dir.join("secrets.json")).unwrap();
        assert!(!raw.contains("s3cret-value"));

        // 重开（模拟重启）后仍在
        drop(store);
        let store = SecretFileStore::open(&dir).unwrap();
        assert_eq!(store.get("OPENAI_KEY").as_deref(), Some("s3cret-value"));

        assert!(store.delete("OPENAI_KEY").unwrap());
        assert_eq!(store.get("OPENAI_KEY"), None);
        assert!(!store.delete("OPENAI_KEY").unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 换一把主密钥后旧密文不可解：表现为「未配置」而不是崩溃。
    #[test]
    fn wrong_key_file_cannot_decrypt() {
        let dir = tempdir();
        let store = SecretFileStore::open(&dir).unwrap();
        store.set("K", "v").unwrap();
        drop(store);
        // 换一把主密钥：解密失败视为未配置（None），不炸
        std::fs::write(dir.join("secret.key"), [7u8; 32]).unwrap();
        let store = SecretFileStore::open(&dir).unwrap();
        assert_eq!(store.get("K"), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 存储要能经 `SecretSource` trait 使用（进程入口就是按 trait 装的）。
    #[test]
    fn works_through_secret_source_trait() {
        let dir = tempdir();
        let store = SecretFileStore::open(&dir).unwrap();
        store.set("A", "1").unwrap();
        let source: std::sync::Arc<dyn SecretSource> = std::sync::Arc::new(store);
        assert_eq!(source.get("A").as_deref(), Some("1"));
        assert_eq!(source.names(), vec!["A".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
