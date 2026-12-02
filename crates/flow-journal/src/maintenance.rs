//! SQLite verification, consistent backups and explicit offline maintenance.
//!
//! 本模块负责「离线维护」：全量校验、索引重建、一致性备份与格式升级。所有
//! 动作都在写者停机并持有数据目录排他锁的前提下执行。
//! 核心不变量：维护动作绝不修改源库；备份与升级只发布验证过的成品，失败
//! 现场原样保留，目标目录要么是成品要么什么都不是。
//! 需要它的原因：权威库的完整性必须能被独立验证，备份必须是一致快照——
//! 边写边拷出来的库没有可用的提交水位。
use crate::storage::{private_dir, private_file, sync_dir, Recovery};
use crate::{invalid, Error, Result};
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

pub const WORKFLOW_DISPATCH_DATABASE: &str = "workflow-dispatch.sqlite";

/// 原子写入一个文件：先写临时文件并 fsync，再改名并 fsync 父目录。
///
/// 直接就地写会在崩溃后留下半截文件；临时文件 + 改名保证读者要么看到旧
/// 内容，要么看到完整的新内容。
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| invalid("cache path without parent"))?;
    let temp = parent.join(format!(".{}.tmp", uuid::Uuid::now_v7()));
    let mut file = private_file(&temp, true)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&temp, path)?;
    sync_dir(parent)
}

/// Full database structure, application checksums and published-value verification.
///
/// 全量校验：SQLite 结构与外键、每笔事务的事件身份与摘要、每条当前行的摘要，
/// 以及已发布值的分块连续性与摘要。
///
/// # Errors
/// 结构损坏、外键违例、当前行摘要不符等硬错误直接返回；事实层面的问题
/// 记为 `fault` 并返回已验证的前缀。
pub fn verify(root: &Path) -> Result<Recovery> {
    let conn = crate::sqlite::read_connection(root)?;
    conn.execute_batch("BEGIN").map_err(crate::sqlite::db)?;
    let result: String = conn
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .map_err(crate::sqlite::db)?;
    if result != "ok" {
        return Err(invalid(format!("SQLite integrity check: {result}")));
    }
    let foreign: bool = conn
        .prepare("PRAGMA foreign_key_check")
        .map_err(crate::sqlite::db)?
        .exists([])
        .map_err(crate::sqlite::db)?;
    if foreign {
        return Err(invalid("SQLite foreign key violation"));
    }
    let (identity, upper) = crate::sqlite::metadata(&conn)?;
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM transactions", [], |r| r.get(0))
        .map_err(crate::sqlite::db)?;
    // 事务条数必须与水位一致：LSN 连续无空洞，因此条数等于水位。
    if count != upper as i64 {
        return Err(invalid("SQLite fact count and commit watermark mismatch"));
    }
    // 哈希链顺链校验（09 §10.2）：链首 prev=""，逐帧 chain == SHA-256(prev ‖ digest)。
    // 改任何一帧的 body / digest / 链列，都会让该帧或其后全部失配。
    {
        let mut statement = conn
            .prepare("SELECT lsn, prev_digest, digest, chain_digest FROM transactions ORDER BY lsn")
            .map_err(crate::sqlite::db)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .map_err(crate::sqlite::db)?;
        let mut expected_prev = String::new();
        for row in rows {
            let (lsn, prev, digest, chain) = row.map_err(crate::sqlite::db)?;
            let expected = crate::sqlite::chain_digest(&expected_prev, &digest);
            if prev != expected_prev || chain != expected {
                return Err(invalid(format!(
                    "transaction hash chain broken at lsn {lsn}"
                )));
            }
            expected_prev = chain;
        }
    }
    let mut report = Recovery {
        journal_id: identity,
        last_lsn: 0,
        ..Default::default()
    };
    for lsn in 1..=upper {
        match crate::sqlite::transaction(&conn, &report.journal_id, lsn) {
            Ok(_) => report.last_lsn = lsn,
            Err(error) => {
                report.fault = Some(crate::ScanFault {
                    lsn,
                    reason: error.to_string(),
                });
                return Ok(report);
            }
        }
    }
    let mut rows = conn
        .prepare("SELECT kind,key,body,digest FROM current_entities")
        .map_err(crate::sqlite::db)?;
    let mut rows = rows.query([]).map_err(crate::sqlite::db)?;
    // 当前行的摘要必须与内容相符：投影被改坏却不被发现，错误会一路传到
    // 产品读面。
    while let Some(row) = rows.next().map_err(crate::sqlite::db)? {
        let kind: String = row.get(0).map_err(crate::sqlite::db)?;
        let key: String = row.get(1).map_err(crate::sqlite::db)?;
        let body: String = row.get(2).map_err(crate::sqlite::db)?;
        let digest: String = row.get(3).map_err(crate::sqlite::db)?;
        if crate::sqlite::entity_digest(&kind, &key, &body) != digest {
            return Err(invalid("current entity checksum mismatch"));
        }
    }
    let mut publications = conn
        .prepare("SELECT body FROM current_entities WHERE kind='published'")
        .map_err(crate::sqlite::db)?;
    let mut publications = publications.query([]).map_err(crate::sqlite::db)?;
    while let Some(row) = publications.next().map_err(crate::sqlite::db)? {
        let body: String = row.get(0).map_err(crate::sqlite::db)?;
        let record: serde_json::Value = serde_json::from_str(&body)?;
        let value = serde_json::from_value(record["value"].clone())?;
        // 已发布值必须能被完整读回并通过摘要校验：描述符在、字节不在（或
        // 字节被改）都算损坏。
        crate::value::read_value(root, upper, &value, true, &mut std::io::sink())?;
    }
    Ok(report)
}

/// 发布目标前置检查（backup / upgrade 共用）。不变量：目标要么空、要么已含
/// 发布成品——失败残骸不算占用。已发布主文件或外来内容 → Conflict 且现场
/// 原样不动；仅自家 staging 残骸（`.backup-*` / `.upgrade-*`，上次失败或进程
/// 崩溃留下）→ 清理后视为空目标，同路径直接重试，无需人工清理。
/// 返回 true 表示目录由本次调用创建。
fn prepare_destination(destination: &Path, staging_prefix: &str, label: &str) -> Result<bool> {
    let meta = match fs::symlink_metadata(destination) {
        Ok(meta) => meta,
        Err(_) => {
            private_dir(destination)?;
            return Ok(true);
        }
    };
    if !meta.is_dir() || fs::symlink_metadata(destination.join(crate::sqlite::DATABASE)).is_ok() {
        return Err(Error::Conflict(format!(
            "{label} destination already exists"
        )));
    }
    let mut leftovers = Vec::new();
    for entry in fs::read_dir(destination)? {
        let path = entry?.path();
        let ours = path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(staging_prefix));
        if !ours {
            // 有任何外来内容就整体拒绝：自家残骸也原样保留，不动现场。
            return Err(Error::Conflict(format!("{label} destination not empty")));
        }
        leftovers.push(path);
    }
    for leftover in leftovers {
        if fs::symlink_metadata(&leftover)?.file_type().is_dir() {
            fs::remove_dir_all(leftover)?;
        } else {
            fs::remove_file(leftover)?;
        }
    }
    Ok(false)
}

/// staging 清理守卫：发布成功后解除；任何中途失败 best-effort 清掉 staging
/// 与本次创建的空目标目录——目标要么是验证过的成品，要么什么都不是。
struct StagingGuard<'a> {
    destination: &'a Path,
    staging: &'a Path,
    created: bool,
    armed: bool,
}

impl Drop for StagingGuard<'_> {
    /// 发布成功后解除武装；任何中途失败都 best-effort 清掉 staging 与本次
    /// 创建的空目标目录。
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let _ = fs::remove_dir_all(self.staging);
        if self.created {
            let _ = fs::remove_dir(self.destination);
        }
    }
}

/// Back up one journal SQLite read snapshot, including state, receipts, facts and BLOBs.
/// Use [backup_offline] for a complete Master backup.
/// A requested old prefix is rejected: its corresponding current state is not retained.
/// u64::MAX selects the current snapshot. No destination is overwritten, and a
/// failed attempt leaves nothing behind: the same destination can be retried.
///
/// 备份一个 SQLite 一致快照，含当前状态、永久回执、事实与正文。
/// 请求历史前缀会被拒绝：对应的当前状态并不随快照保留，拿旧 LSN 起步会
/// 得到一份没有当前行的库。`u64::MAX` 表示备份当前快照。
/// 目标目录不会被覆盖，失败不留下残骸：同一目标可以原样重试。
///
/// # Errors
/// 目标不合法、复制或校验失败时返回错误，源库始终不变。
pub fn backup(root: &Path, destination: &Path, upper_lsn: u64) -> Result<Recovery> {
    backup_snapshot(root, destination, upper_lsn, false)
}

/// Back up all Master databases under the stopped writer's exclusive directory lock.
pub fn backup_offline(root: &Path, destination: &Path) -> Result<Recovery> {
    let _lock = offline_lock(root)?;
    let include_dispatch = match fs::symlink_metadata(root.join(WORKFLOW_DISPATCH_DATABASE)) {
        Ok(meta) if meta.is_file() => true,
        Ok(_) => return Err(invalid("workflow dispatch database must be a regular file")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    backup_snapshot(root, destination, u64::MAX, include_dispatch)
}

fn backup_snapshot(
    root: &Path,
    destination: &Path,
    upper_lsn: u64,
    include_dispatch: bool,
) -> Result<Recovery> {
    let source = crate::sqlite::read_connection(root)?;
    source.execute_batch("BEGIN").map_err(crate::sqlite::db)?;
    let (journal_id, last_lsn) = crate::sqlite::metadata(&source)?;
    if upper_lsn != u64::MAX && upper_lsn != last_lsn {
        return Err(Error::Conflict(
            "backup boundary changed or is historical; select a current snapshot".into(),
        ));
    }
    let created = prepare_destination(destination, ".backup-", "backup")?;
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = if include_dispatch {
        parent
    } else {
        destination
    }
    .join(format!(".backup-{}", uuid::Uuid::now_v7()));
    let mut guard = StagingGuard {
        destination,
        staging: &staging,
        created,
        armed: true,
    };
    private_dir(&staging)?;
    let path = staging.join(crate::sqlite::DATABASE);
    copy_snapshot(&source, &path)?;
    if include_dispatch {
        let dispatch = rusqlite::Connection::open_with_flags(
            root.join(WORKFLOW_DISPATCH_DATABASE),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(crate::sqlite::db)?;
        let path = staging.join(WORKFLOW_DISPATCH_DATABASE);
        copy_snapshot(&dispatch, &path)?;
        verify_dispatch(&path)?;
    }
    let report = verify(&staging)?;
    if report.fault.is_some() || report.journal_id != journal_id || report.last_lsn != last_lsn {
        return Err(invalid("backup verification failed"));
    }
    if include_dispatch {
        // Publish both databases together. Windows cannot rename over an empty directory.
        sync_dir(&staging)?;
        fs::remove_dir(destination)?;
        fs::rename(&staging, destination)?;
    } else {
        fs::hard_link(&path, destination.join(crate::sqlite::DATABASE))?;
        fs::remove_dir_all(&staging)?;
        sync_dir(destination)?;
    }
    guard.armed = false;
    sync_dir(parent)?;
    Ok(report)
}

fn copy_snapshot(source: &rusqlite::Connection, path: &Path) -> Result<()> {
    drop(private_file(path, true)?);
    let mut target = rusqlite::Connection::open(path).map_err(crate::sqlite::db)?;
    rusqlite::backup::Backup::new(source, &mut target)
        .map_err(crate::sqlite::db)?
        .run_to_completion(128, std::time::Duration::from_millis(1), None)
        .map_err(|error| Error::Unavailable(format!("copy SQLite snapshot: {error}")))?;
    target
        .execute_batch("PRAGMA journal_mode=DELETE;")
        .map_err(crate::sqlite::db)?;
    drop(target);
    File::open(path)?.sync_all()?;
    Ok(())
}

fn verify_dispatch(path: &Path) -> Result<()> {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(crate::sqlite::db)?;
    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .map_err(crate::sqlite::db)?;
    if integrity != "ok"
        || conn
            .prepare("PRAGMA foreign_key_check")
            .map_err(crate::sqlite::db)?
            .exists([])
            .map_err(crate::sqlite::db)?
    {
        return Err(invalid(
            "workflow dispatch database failed integrity checks",
        ));
    }
    Ok(())
}

/// Indexes are native SQLite indexes; rebuilding never creates an application index file.
///
/// 重建 SQLite 自有索引。索引是 SQLite 原生结构，重建不产生应用级索引文件，
/// 也不改变事实语义。
///
/// # Errors
/// 校验失败或水位不匹配时返回错误，不做任何重建。
pub fn rebuild_index(root: &Path, upper_lsn: u64) -> Result<Recovery> {
    let report = verify(root)?;
    if report.fault.is_some() || (upper_lsn != u64::MAX && upper_lsn != report.last_lsn) {
        return Err(invalid("cannot rebuild indexes at this boundary"));
    }
    let conn = rusqlite::Connection::open(root.join(crate::sqlite::DATABASE))
        .map_err(crate::sqlite::db)?;
    conn.execute_batch("PRAGMA synchronous=FULL; REINDEX;")
        .map_err(crate::sqlite::db)?;
    Ok(report)
}

/// v3/v4 → v5 链列迁移（离线 upgrade 工具在备份库上执行）：无链列时
/// ALTER 补列，顺链回填 prev/chain 摘要；此后改任何一帧，其后全部链断。
/// 幂等：列已在（降级标记的 v5 库）时只回填。
fn migrate_chain_columns(conn: &mut rusqlite::Connection) -> Result<()> {
    // 幂等：v3（无链列）补列；已被降级标记的 v5 库（列已在）只回填。
    let has_prev: bool = {
        let mut statement = conn
            .prepare(
                "SELECT COUNT(*) FROM pragma_table_info('transactions') WHERE name='prev_digest'",
            )
            .map_err(crate::sqlite::db)?;
        statement
            .query_row([], |r| r.get::<_, i64>(0))
            .map_err(crate::sqlite::db)?
            > 0
    };
    if !has_prev {
        conn.execute_batch(
            "ALTER TABLE transactions ADD COLUMN prev_digest TEXT NOT NULL DEFAULT '';
             ALTER TABLE transactions ADD COLUMN chain_digest TEXT NOT NULL DEFAULT '';",
        )
        .map_err(crate::sqlite::db)?;
    }
    let rows: Vec<(String, String)> = {
        let mut statement = conn
            .prepare("SELECT lsn, digest FROM transactions ORDER BY lsn")
            .map_err(crate::sqlite::db)?;
        let mapped = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(crate::sqlite::db)?;
        mapped
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(crate::sqlite::db)?
    };
    let mut prev = String::new();
    for (lsn, digest) in rows {
        let chain = crate::sqlite::chain_digest(&prev, &digest);
        conn.execute(
            "UPDATE transactions SET prev_digest = ?1, chain_digest = ?2 WHERE lsn = ?3",
            rusqlite::params![prev, chain, lsn],
        )
        .map_err(crate::sqlite::db)?;
        prev = chain;
    }
    Ok(())
}

/// 离线升级：把格式 3 源库的一致副本升级为 v5（备份 → 补链列 → 顺链回填
/// → 写 user_version=5）。源库只读、绝不改写；产物经 verify 顺链校验。
/// 打开路径不再做任何原地迁移（v4 库直接拒绝）；需要保留旧数据只有这一条路。
///
/// # Errors
/// 源格式不是 3、目标不合法或升级副本校验失败时返回错误，源库始终不变。
pub fn upgrade(source: &Path, destination: &Path) -> Result<Recovery> {
    let database = source.join(crate::sqlite::DATABASE);
    if fs::symlink_metadata(&database)?.file_type().is_symlink() {
        return Err(invalid("symlink source database"));
    }
    let source =
        rusqlite::Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(crate::sqlite::db)?;
    let version: i64 = source
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(crate::sqlite::db)?;
    if version != 3 {
        return Err(invalid("upgrade supports only SQLite format 3"));
    }
    let created = prepare_destination(destination, ".upgrade-", "upgrade")?;
    let staging = destination.join(format!(".upgrade-{}", uuid::Uuid::now_v7()));
    let mut guard = StagingGuard {
        destination,
        staging: &staging,
        created,
        armed: true,
    };
    private_dir(&staging)?;
    let path = staging.join(crate::sqlite::DATABASE);
    drop(private_file(&path, true)?);
    let mut target = rusqlite::Connection::open(&path).map_err(crate::sqlite::db)?;
    rusqlite::backup::Backup::new(&source, &mut target)
        .map_err(crate::sqlite::db)?
        .run_to_completion(128, std::time::Duration::from_millis(1), None)
        .map_err(crate::sqlite::db)?;
    // v5（09 §10.2 哈希链）：备份后建链（ALTER 补列 + 顺链回填）再升版本，
    // verify 会顺链校验产物。
    migrate_chain_columns(&mut target)?;
    target
        .execute_batch(
            "PRAGMA synchronous=FULL; PRAGMA user_version=5; PRAGMA journal_mode=DELETE;",
        )
        .map_err(crate::sqlite::db)?;
    drop(target);
    File::open(&path)?.sync_all()?;
    let report = verify(&staging)?;
    if report.fault.is_some() {
        return Err(invalid(
            "upgraded copy failed verification; source unchanged",
        ));
    }
    fs::hard_link(&path, destination.join(crate::sqlite::DATABASE))?;
    sync_dir(destination)?;
    fs::remove_dir_all(&staging)?;
    sync_dir(destination)?;
    sync_dir(destination.parent().unwrap_or(Path::new(".")))?;
    guard.armed = false;
    Ok(report)
}

/// 对 WAL 做一次被动 checkpoint，把已提交页回写主库文件。
///
/// 被动模式不打断正在进行的写者；它是空间回收手段，不影响提交语义。
pub fn checkpoint(root: &Path) -> Result<()> {
    let conn = rusqlite::Connection::open_with_flags(
        root.join(crate::sqlite::DATABASE),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
    )
    .map_err(crate::sqlite::db)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(crate::sqlite::db)?;
    conn.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA checkpoint_fullfsync=ON; PRAGMA wal_checkpoint(PASSIVE);",
    )
    .map_err(crate::sqlite::db)?;
    Ok(())
}

/// 取得数据目录的排他锁，用于离线维护。
///
/// 离线动作必须先拿锁：没有锁就可能与写者同时操作同一份库，备份出来的
/// 快照将没有可解释的提交水位。
///
/// # Errors
/// 写者仍在运行时返回 `Conflict`。
pub fn offline_lock(root: &Path) -> Result<File> {
    let file = File::open(root)?;
    fs2::FileExt::try_lock_exclusive(&file)
        .map_err(|e| Error::Conflict(format!("offline tool requires stopped writer: {e}")))?;
    Ok(file)
}
