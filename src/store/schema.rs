//! Embedded, ordered migrations (DESIGN 7.2). `PRAGMA user_version` is the schema version; before
//! migrating an existing store the hub writes `VACUUM INTO <backup>/cataly-v<N>.db`. Each migration
//! says whether it is additive; a non-additive one raises the lowest schema a binary must know to open
//! the store (`meta.min_reader`). No down-migrations.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension};

use super::StoreError;

struct Migration {
    sql: &'static str,
    additive: bool,
}

const DELIVERY_RETRY: &str = include_str!("migrations/0016_delivery_retry.sql");
const RESTART_FOLLOW_UPS: &str = include_str!("migrations/0017_restart_follow_ups.sql");

const MIGRATIONS: [Migration; 25] = [
    Migration {
        sql: include_str!("migrations/0001_init.sql"),
        additive: false,
    },
    Migration {
        sql: include_str!("migrations/0002_sessions.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0003_relay.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0004_lead.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0005_lanes.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0006_coord.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0007_relays.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0008_event_fields.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0009_receipt_sessions.sql"),
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0010_outbox_destinations.sql"),
        // Old readers do not honor destination pins or in-flight uncertainty.
        additive: false,
    },
    Migration {
        sql: include_str!("migrations/0011_lead_anchor.sql"),
        additive: false,
    },
    Migration {
        sql: include_str!("migrations/0012_outbox_turns.sql"),
        // An old reader posts a later turn's parts like answer parts after the answer; the reader
        // floor stays at 11.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0013_lead_anchor_history.sql"),
        // Clears or rewords an 0011 ambiguity hold only; old readers see a plain anchor.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0014_outbox_files.sql"),
        // An old reader posts a files part's line without its files.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0015_lane_run_index.sql"),
        // Indexes only; SQLite keeps them current for old writers too.
        additive: true,
    },
    Migration {
        sql: DELIVERY_RETRY,
        additive: true,
    },
    Migration {
        sql: RESTART_FOLLOW_UPS,
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0018_arrival_queue_bytes.sql"),
        // Index only; SQLite keeps it current for old writers too.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0019_superkit_owner_proof.sql"),
        // Old writers name the reply columns and leave proof NULL.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0020_posted_parts.sql"),
        // New receipts only; the outbox keeps its existing columns and write contract.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0021_promise_notices.sql"),
        // Old outbox writers name the columns they populate.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0022_model_changes.sql"),
        // The old reader floor is retained except while a model change is pending.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0023_output_cleanup.sql"),
        // Existing rows read unchanged, and normal writers create fresh output paths.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0024_delivery_order.sql"),
        // Only the key order changes. Older writers maintain the index too.
        additive: true,
    },
    Migration {
        sql: include_str!("migrations/0025_thread_owner_text.sql"),
        // Older writers name their columns and leave thread proof NULL.
        additive: true,
    },
];

type SchemaItem = (String, String, String);
type ColumnSpec = (String, String, bool, i64);

/// The newest schema this binary knows.
pub(crate) fn latest() -> i64 {
    i64::try_from(MIGRATIONS.len()).unwrap_or(i64::MAX)
}

pub(crate) fn migrate(conn: &mut Connection, backup_dir: &Path) -> Result<(), StoreError> {
    let current: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if current < 0 {
        return Err(StoreError::Sql(format!(
            "invalid store schema version {current}"
        )));
    }
    let latest = latest();
    if current > 0 {
        check_reader(conn, current, latest, backup_dir)?;
    }
    if current > latest {
        return Ok(());
    }
    // The web branch used v16 and v17 for unrelated tables. A subsequent release could
    // advance user_version all the way to latest without ever running one or both steps.
    // Only fill those gaps on a known web store; never rewind or replay later migrations.
    let (retry, follow_ups) = web_gaps(conn, current)?.unwrap_or_default();
    if current == latest && !retry && !follow_ups {
        return Ok(());
    }
    if current > 0 {
        backup(conn, current, backup_dir)?;
    }
    if retry || follow_ups {
        let tx = conn.transaction()?;
        if retry {
            tx.execute_batch(DELIVERY_RETRY)?;
        }
        if follow_ups {
            tx.execute_batch(RESTART_FOLLOW_UPS)?;
        }
        tx.commit()?;
        if current == latest {
            return Ok(());
        }
    }
    // A version-zero file can already hold data. Check for an empty schema in
    // the transaction that will populate it, not by file size or version alone.
    let mut tx = conn.transaction()?;
    let bootstrap = current == 0
        && tx.query_row(
            "SELECT NOT EXISTS (SELECT 1 FROM main.sqlite_schema)",
            [],
            |r| r.get::<_, bool>(0),
        )?;
    for (index, migration) in MIGRATIONS.iter().enumerate() {
        let version = i64::try_from(index).unwrap_or(i64::MAX) + 1;
        if version <= current {
            continue;
        }
        tx.execute_batch(migration.sql)?;
        if !migration.additive {
            tx.execute(
                "INSERT INTO meta (key, value) VALUES ('min_reader', ?1) \
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                [version.to_string()],
            )?;
        }
        tx.execute_batch(&format!("PRAGMA user_version = {version}"))?;
        // Only a fresh store is all-or-nothing. On upgrades a later failure
        // must leave the last successful version durable for the next start.
        if !bootstrap && version < latest {
            tx.commit()?;
            tx = conn.transaction()?;
        }
    }
    tx.commit()?;
    Ok(())
}

// `None` unless this is a web store at v16 or later; otherwise whether v16 and v17 are missing.
fn web_gaps(conn: &Connection, version: i64) -> Result<Option<(bool, bool)>, StoreError> {
    if version < 16 {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT NOT EXISTS (SELECT 1 FROM pragma_table_info('event_deliveries')
                                WHERE name = 'retry_done'),
                    ?1 >= 17 AND NOT EXISTS (SELECT 1 FROM main.sqlite_schema
                                            WHERE type = 'table' AND name = 'restart_follow_ups')
             FROM main.sqlite_schema WHERE type = 'table' AND name = 'web_rooms'",
            [version],
            |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()?)
}

fn check_reader(
    conn: &Connection,
    current: i64,
    latest: i64,
    backup_dir: &Path,
) -> Result<(), StoreError> {
    let min_reader: i64 = conn
        .query_row("SELECT value FROM meta WHERE key = 'min_reader'", [], |r| {
            r.get::<_, String>(0)
        })
        .optional()?
        .and_then(|v| v.parse().ok())
        .unwrap_or(current);
    if min_reader > latest {
        return Err(StoreError::TooNew {
            found: current,
            known: latest,
            backup: verified_compatible_backup(backup_dir, latest),
        });
    }
    Ok(())
}

fn verified_compatible_backup(backup_dir: &Path, known: i64) -> Option<PathBuf> {
    if known < 1 || crate::sys::fs::check_private_dir(backup_dir).is_err() {
        return None;
    }
    crate::sys::install::store_copies(backup_dir)
        .into_iter()
        .find(|(schema, path)| {
            (1..=latest()).contains(schema)
                && path.file_name().and_then(OsStr::to_str) == Some(&format!("cataly-v{schema}.db"))
                && verify_backup_path(path, *schema, known).unwrap_or(false)
        })
        .map(|(_, path)| path)
}

fn backup(conn: &Connection, version: i64, backup_dir: &Path) -> Result<(), StoreError> {
    static NEXT_TMP: AtomicU64 = AtomicU64::new(0);

    if !(1..=latest()).contains(&version) {
        return Err(StoreError::Sql(format!(
            "unsupported backup schema v{version}"
        )));
    }
    crate::sys::fs::ensure_private_dir(backup_dir).map_err(|e| StoreError::Io(e.to_string()))?;
    let target = backup_dir.join(format!("cataly-v{version}.db"));
    if verify_backup_path(&target, version, version)? {
        return verify_schema(conn, version);
    }
    check_backup_sidecars(&target)?;
    let tmp = loop {
        let candidate = backup_dir.join(format!(
            ".cataly-v{version}.db.{}.{}.tmp",
            std::process::id(),
            NEXT_TMP.fetch_add(1, Ordering::Relaxed)
        ));
        match crate::sys::fs::create_private(&candidate) {
            Ok(file) => {
                drop(file);
                break candidate;
            }
            Err(crate::sys::fs::FsError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(StoreError::Io(e.to_string())),
        }
    };
    let result = vacuum_and_publish(conn, version, &tmp, &target);
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn vacuum_and_publish(
    conn: &Connection,
    version: i64,
    tmp: &Path,
    target: &Path,
) -> Result<(), StoreError> {
    let text = tmp
        .to_str()
        .ok_or_else(|| StoreError::Io("backup path is not UTF-8".into()))?;
    conn.execute("VACUUM INTO ?1", [text])?;
    #[cfg(windows)]
    crate::sys::fs::set_owner_only(tmp).map_err(|e| StoreError::Io(e.to_string()))?;
    if !verify_backup_path(tmp, version, version)? {
        return Err(StoreError::Io(format!(
            "{}: backup copy missing",
            tmp.display()
        )));
    }
    fs::OpenOptions::new()
        .write(true)
        .open(tmp)
        .and_then(|file| file.sync_all())
        .map_err(|e| StoreError::Io(format!("{}: {e}", tmp.display())))?;
    publish_backup(tmp, target)
}

#[cfg(unix)]
fn publish_backup(tmp: &Path, target: &Path) -> Result<(), StoreError> {
    let dir = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // Linux implements NOREPLACE with renameat2 and macOS with renameatx_np(RENAME_EXCL).
    rustix::fs::renameat_with(
        rustix::fs::CWD,
        tmp,
        rustix::fs::CWD,
        target,
        rustix::fs::RenameFlags::NOREPLACE,
    )
    .map_err(|e| StoreError::Io(format!("{}: {e}", target.display())))?;
    crate::sys::fs::sync_dir(dir).map_err(|e| StoreError::Io(e.to_string()))
}

#[cfg(windows)]
fn publish_backup(tmp: &Path, target: &Path) -> Result<(), StoreError> {
    let tmp = crate::sys::fs::windows_local_path(tmp)
        .map_err(|e| StoreError::Io(format!("{}: {e}", tmp.display())))?;
    let target = crate::sys::fs::windows_local_path(target)
        .map_err(|e| StoreError::Io(format!("{}: {e}", target.display())))?;
    atomicwrites::move_atomic(&tmp, &target)
        .map_err(|e| StoreError::Io(format!("{}: {e}", target.display())))
}

const SQLITE_HEADER_LEN: usize = 100;
const SQLITE_HEADER_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const SQLITE_LEGACY_JOURNAL_VERSION: u8 = 1;

fn verify_backup_path(
    path: &Path,
    expected_version: i64,
    max_reader: i64,
) -> Result<bool, StoreError> {
    let reader = crate::sys::fs::private_reader(path).map_err(|e| StoreError::Io(e.to_string()))?;
    let Some((mut file, meta)) = reader else {
        return Ok(false);
    };
    let header_check = check_standalone_sqlite_file(path, &mut file, meta.len());
    drop(file);
    header_check?;
    check_backup_sidecars(path)?;
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_millis(250))?;
    conn.execute_batch("PRAGMA query_only=ON;")?;
    let found: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if found != expected_version || !(1..=latest()).contains(&found) {
        return Err(StoreError::Sql(format!(
            "store schema v{found} does not match expected v{expected_version}"
        )));
    }
    let min_reader = match conn
        .query_row(
            "SELECT value FROM main.meta WHERE key = 'min_reader'",
            [],
            |r| r.get::<_, String>(0),
        )
        .optional()?
    {
        Some(value) => value
            .parse::<i64>()
            .ok()
            .filter(|&floor| (1..=found).contains(&floor))
            .ok_or_else(|| StoreError::Sql(format!("invalid meta.min_reader {value:?}")))?,
        None => found,
    };
    if min_reader > max_reader {
        return Err(StoreError::Sql(format!(
            "store schema v{found} requires reader v{min_reader} (max v{max_reader})"
        )));
    }
    verify_schema(&conn, found)?;
    let integrity: String = conn.query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))?;
    if integrity != "ok" {
        return Err(StoreError::Sql(format!(
            "store integrity check failed: {integrity}"
        )));
    }
    Ok(true)
}

// Inspect the 100-byte SQLite header on the already-validated file before opening rusqlite:
// opening a WAL-marked header, even read-only, can create `-wal` or `-shm` sidecars in the backup
// directory, and SQLite's Unix VFS zero-pads a short final page read instead of failing.
fn check_standalone_sqlite_file(
    path: &Path,
    file: &mut fs::File,
    file_len: u64,
) -> Result<(), StoreError> {
    let mut header = [0u8; SQLITE_HEADER_LEN];
    file.read_exact(&mut header).map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            StoreError::Sql(format!("{}: truncated SQLite header", path.display()))
        } else {
            StoreError::Io(format!("{}: {e}", path.display()))
        }
    })?;
    if !header.starts_with(SQLITE_HEADER_MAGIC) {
        return Err(StoreError::Sql(format!(
            "{}: invalid SQLite header magic",
            path.display()
        )));
    }
    let write_version = header.get(18).copied().unwrap_or_default();
    let read_version = header.get(19).copied().unwrap_or_default();
    if write_version != SQLITE_LEGACY_JOURNAL_VERSION
        || read_version != SQLITE_LEGACY_JOURNAL_VERSION
    {
        return Err(StoreError::Sql(format!(
            "{}: non-standalone SQLite journal header ({write_version}/{read_version})",
            path.display()
        )));
    }
    let raw_page_size = header
        .get(16..18)
        .and_then(|b| <[u8; 2]>::try_from(b).ok())
        .map_or(0, u16::from_be_bytes);
    let page_size = match raw_page_size {
        1 => 65_536,
        n if n >= 512 && n.is_power_of_two() => u64::from(n),
        _ => {
            return Err(StoreError::Sql(format!(
                "{}: invalid SQLite page size {raw_page_size}",
                path.display()
            )));
        }
    };
    let page_count = header
        .get(28..32)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map_or(0, u32::from_be_bytes);
    if page_count == 0 || page_size.checked_mul(u64::from(page_count)) != Some(file_len) {
        return Err(StoreError::Sql(format!(
            "{}: file size {file_len} does not match {page_count} pages of {page_size} bytes",
            path.display()
        )));
    }
    Ok(())
}

fn check_backup_sidecars(path: &Path) -> Result<(), StoreError> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        let sidecar = Path::new(&sidecar);
        #[cfg(unix)]
        let checked = crate::sys::fs::private_reader(sidecar);
        #[cfg(windows)]
        let checked = crate::sys::fs::open_checked_sidecar(sidecar);
        let found = checked.map_err(|e| StoreError::Io(e.to_string()))?;
        if found.is_some() {
            return Err(StoreError::Io(format!(
                "{}: standalone backup must not have sidecar files",
                sidecar.display()
            )));
        }
    }
    Ok(())
}

fn verify_schema(conn: &Connection, version: i64) -> Result<(), StoreError> {
    let count = usize::try_from(version)
        .ok()
        .filter(|c| (1..=MIGRATIONS.len()).contains(c))
        .ok_or_else(|| StoreError::Sql(format!("unsupported store schema v{version}")))?;
    let web = web_gaps(conn, version)?;
    let gaps = web.unwrap_or_default();
    let expected = replay(count, gaps, None)?;
    let expected_items = schema_items(&expected)?;
    // Triggers have their own name space in SQLite; tables, views and indexes share the other one.
    let space = |(kind, name, _): &SchemaItem| (kind == "trigger", name.clone());
    let full_names: BTreeSet<(bool, String)> =
        if count == MIGRATIONS.len() && gaps == (false, false) {
            expected_items.iter().map(space).collect()
        } else {
            schema_items(&replay(MIGRATIONS.len(), (false, false), None)?)?
                .iter()
                .map(space)
                .collect()
        };
    let actual_items = schema_items(conn)?;
    for item in &expected_items {
        if !actual_items.contains(item) {
            return Err(StoreError::Sql(format!(
                "store schema v{version} is missing {} {}",
                item.0, item.1
            )));
        }
    }
    for item in &actual_items {
        if full_names.contains(&space(item)) && !expected_items.contains(item) {
            return Err(StoreError::Sql(format!(
                "store schema v{version} has unexpected {} {}",
                item.0, item.1
            )));
        }
    }
    for (kind, name, _) in &expected_items {
        match kind.as_str() {
            "table" if table_columns(conn, name)? != table_columns(&expected, name)? => {
                return Err(StoreError::Sql(format!(
                    "store schema v{version} has mismatched columns on {name}"
                )));
            }
            "index" if index_columns(conn, name)? != index_columns(&expected, name)? => {
                return Err(StoreError::Sql(format!(
                    "store schema v{version} has mismatched index {name}"
                )));
            }
            _ => {}
        }
    }
    check_definitions(conn, &expected, count, web)?;
    // integrity_check does not read foreign keys. Check only the tables the migrations own.
    for (kind, name, _) in &expected_items {
        if kind == "table"
            && conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM pragma_foreign_key_check(?1))",
                [name],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(StoreError::Sql(format!(
                "store schema v{version} has a foreign key violation in {name}"
            )));
        }
    }
    Ok(())
}

// Builds the schema the first `count` migrations leave, run as `migrate` runs them: a web store
// skips the v16/v17 gaps it still has, and one repaired at version `repaired` ran both there.
fn replay(
    count: usize,
    (skip_16, skip_17): (bool, bool),
    repaired: Option<usize>,
) -> Result<Connection, StoreError> {
    let conn = Connection::open_in_memory()?;
    let mut late = Vec::new();
    for (idx, migration) in MIGRATIONS.iter().take(count).enumerate() {
        match idx {
            15 if skip_16 => {}
            16 if skip_17 => {}
            15 | 16 if repaired.is_some() => late.push(migration.sql),
            _ => conn.execute_batch(migration.sql)?,
        }
        if repaired == Some(idx + 1) {
            for sql in late.drain(..) {
                conn.execute_batch(sql)?;
            }
        }
    }
    Ok(conn)
}

// pragma_table_info does not report CHECK, DEFAULT or foreign key clauses, so compare each CREATE
// text SQLite stored for a migration object. A web store repaired at v21 or later has the v16
// columns after the v21 one on outbox_parts; accept that order only where `migrate` made it.
fn check_definitions(
    conn: &Connection,
    expected: &Connection,
    count: usize,
    web: Option<(bool, bool)>,
) -> Result<(), StoreError> {
    let actual = definitions(conn)?;
    let mismatch = |replayed: &Connection| -> Result<Option<String>, StoreError> {
        Ok(definitions(replayed)?
            .into_iter()
            .find(|(key, sql)| actual.get(key) != Some(sql))
            .map(|((_, name), _)| name))
    };
    let Some(name) = mismatch(expected)? else {
        return Ok(());
    };
    if let Some(gaps) = web {
        for repaired in 17..=count {
            if mismatch(&replay(count, gaps, Some(repaired))?)?.is_none() {
                return Ok(());
            }
        }
    }
    Err(StoreError::Sql(format!(
        "store schema v{count} has a mismatched definition of {name}"
    )))
}

// Keyed by (type, name): an owner trigger may share a migration table's name.
fn definitions(
    conn: &Connection,
) -> Result<BTreeMap<(String, String), Option<String>>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT type, name, sql FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*'")?;
    let rows = stmt.query_map([], |r| Ok(((r.get(0)?, r.get(1)?), r.get(2)?)))?;
    rows.collect::<rusqlite::Result<BTreeMap<_, _>>>()
        .map_err(StoreError::from)
}

fn schema_items(conn: &Connection) -> Result<BTreeSet<SchemaItem>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT type, name, tbl_name FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*'",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    rows.collect::<rusqlite::Result<BTreeSet<_>>>()
        .map_err(StoreError::from)
}

fn table_columns(conn: &Connection, table: &str) -> Result<Vec<ColumnSpec>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT name, upper(coalesce(type, '')), [notnull], pk \
         FROM pragma_table_info(?1) ORDER BY name",
    )?;
    let rows = stmt.query_map([table], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0, r.get(3)?))
    })?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(StoreError::from)
}

fn index_columns(conn: &Connection, index: &str) -> Result<Vec<Option<String>>, StoreError> {
    let mut stmt = conn.prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")?;
    let rows = stmt.query_map([index], |r| r.get::<_, Option<String>>(0))?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(StoreError::from)
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;

    use super::*;
    use crate::sys::fs::tests::scratch;

    #[test]
    fn fresh_store_reaches_latest_and_reopens() {
        let dir = scratch("schema");
        let path = dir.join("s.db");
        let mut conn = Connection::open(&path).unwrap();
        migrate(&mut conn, &dir.join("backup")).unwrap();
        let v: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, latest());
        migrate(&mut conn, &dir.join("backup")).unwrap();
        assert!(!dir.join("backup").exists(), "no backup for a fresh store");
    }

    #[test]
    fn a_full_disk_during_bootstrap_leaves_an_empty_retryable_store() {
        let dir = scratch("schema-full");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        // Room for the first tables, not for the complete schema.
        conn.execute_batch("PRAGMA page_size=4096; PRAGMA max_page_count=48;")
            .unwrap();
        let backup = dir.join("backup");
        assert!(migrate(&mut conn, &backup).is_err());
        let count: i64 = conn
            .query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        conn.execute_batch("PRAGMA max_page_count=10000;").unwrap();
        migrate(&mut conn, &backup).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            latest()
        );
        assert!(!backup.exists());
    }

    #[test]
    fn unversioned_owner_data_keeps_completed_steps_after_a_later_conflict() {
        let dir = scratch("schema-unversioned");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        // Version two would create sessions. This file is v0, but not empty.
        conn.execute_batch("CREATE TABLE sessions(x); INSERT INTO sessions VALUES (7);")
            .unwrap();
        assert!(migrate(&mut conn, &dir.join("backup")).is_err());
        let state = conn
            .query_row(
                "SELECT user_version, x FROM pragma_user_version, sessions",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .unwrap();
        assert_eq!(state, (1, 7));
        conn.execute_batch("DROP TABLE sessions;").unwrap();
        migrate(&mut conn, &dir.join("backup")).unwrap();
        assert!(dir.join("backup/cataly-v1.db").exists());
    }

    #[test]
    fn the_additive_later_migrations_keep_the_reader_floor_at_the_lead_anchor() {
        let dir = scratch("schema-floor");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        migrate(&mut conn, &dir.join("backup")).unwrap();
        let floor: String = conn
            .query_row("SELECT value FROM meta WHERE key = 'min_reader'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!((latest(), floor.as_str()), (25, "11"));
    }

    // Web stores shared the first fifteen migrations. A release opening a web v17 store
    // applied v18 onward, then failed when startup first read the missing delivery state.
    fn web_store(version: usize) -> Connection {
        web_store_from(MIGRATIONS[0].sql, version)
    }

    fn web_store_from(init: &str, version: usize) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(init).unwrap();
        for migration in MIGRATIONS.iter().take(15).skip(1) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(
            "CREATE TABLE web_rooms (room TEXT PRIMARY KEY);
             INSERT INTO web_rooms VALUES ('kept');
             INSERT INTO meta VALUES ('min_reader', '11');
             INSERT INTO events (at_ms, job, subject, kind, severity, text, urgent, dry)
             VALUES (1, 'job', 'subject', 'kind', 'info', 'text', 0, 0);
             INSERT INTO event_deliveries (event_id, destination, state, updated_ms)
             VALUES (1, 'dest', 'uncertain', 1);
             INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, state, created_ms,
               updated_ms, destination, uncertain)
             VALUES ('discord', 'room', 'msg', 0, 'answer', 'nonce', 'pending', 1, 1, 'room', 1);",
        )
        .unwrap();
        for migration in MIGRATIONS.iter().take(version).skip(17) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(&format!("PRAGMA user_version = {version}"))
            .unwrap();
        conn
    }

    #[test]
    fn web_schema_collisions_are_backed_up_and_repaired_before_startup() {
        use crate::store::{Reads, lead};

        for version in [16, 17, 18, MIGRATIONS.len()] {
            let dir = scratch("schema-web");
            let mut conn = web_store(version);
            let backup = dir.join("backup");
            migrate(&mut conn, &backup).unwrap();
            let copy = Connection::open(backup.join(format!("cataly-v{version}.db"))).unwrap();
            assert!(
                copy.prepare("SELECT retry_done FROM event_deliveries")
                    .is_err()
            );
            let state: String = copy
                .query_row("SELECT state FROM event_deliveries", [], |r| r.get(0))
                .unwrap();
            assert_eq!(state, "uncertain");
            check_reader(&conn, latest(), 11, &backup).unwrap();
            // A repair at v24 put the v16 outbox_parts columns after the v21 one. A later
            // backup of the repaired store is still written, then reused, with its web table.
            let repaired = dir.join("repaired");
            super::backup(&conn, latest(), &repaired).unwrap();
            super::backup(&conn, latest(), &repaired).unwrap();
            let repaired_copy =
                Connection::open(repaired.join(format!("cataly-v{}.db", latest()))).unwrap();
            let room: String = repaired_copy
                .query_row("SELECT room FROM web_rooms", [], |r| r.get(0))
                .unwrap();
            assert_eq!(room, "kept");
            drop(repaired_copy);
            let tx = conn.transaction().unwrap();
            assert_eq!(
                lead::write(&tx, &lead::LeadWrite::DispatchRestartFollowUps, 2).unwrap(),
                lead::LeadDone::Count(0)
            );
            tx.commit().unwrap();
            let reads = Reads(conn);
            let deliveries = reads.waiting_deliveries(10).unwrap();
            assert_eq!(deliveries.len(), 1);
            assert!(deliveries[0].uncertain && !deliveries[0].retry_done);
            let parts = reads.parts("discord", "room", "msg").unwrap();
            assert_eq!(parts[0].text, "answer");
            assert!(parts[0].uncertain && !parts[0].retry_done);

            let mut conn = reads.0;
            conn.execute("UPDATE event_deliveries SET retry_done = 1", [])
                .unwrap();
            migrate(&mut conn, &dir.join("reopen")).unwrap();
            assert!(!dir.join("reopen").exists());
            let room: String = conn
                .query_row("SELECT room FROM web_rooms", [], |r| r.get(0))
                .unwrap();
            assert_eq!(room, "kept");
            assert_eq!(Reads(conn).waiting_deliveries(10).unwrap().len(), 0);
        }
    }

    #[test]
    fn web_repair_respects_the_reader_floor_and_existing_retry_decisions() {
        let dir = scratch("schema-web-floor");
        let mut conn = web_store(18);
        conn.execute_batch(DELIVERY_RETRY).unwrap();
        conn.execute_batch(
            "UPDATE event_deliveries SET retry_done = 1;
             UPDATE meta SET value = '99' WHERE key = 'min_reader';",
        )
        .unwrap();
        let backup = dir.join("backup");
        assert!(matches!(
            migrate(&mut conn, &backup),
            Err(StoreError::TooNew { .. })
        ));
        assert!(!backup.exists());
        assert!(conn.prepare("SELECT * FROM restart_follow_ups").is_err());
        conn.execute("UPDATE meta SET value = '11' WHERE key = 'min_reader'", [])
            .unwrap();
        migrate(&mut conn, &backup).unwrap();
        let reads = crate::store::Reads(conn);
        assert_eq!(reads.waiting_deliveries(10).unwrap().len(), 0);
        assert_eq!(reads.restart_results_pending("discord").unwrap().len(), 0);
    }

    #[test]
    fn superkit_upgrade_does_not_turn_legacy_owed_words_into_proof() {
        use crate::host::inbox::LEAD;
        use crate::store::Reads;

        let dir = scratch("schema-superkit-owner");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        for migration in MIGRATIONS.iter().take(18) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 18;
             INSERT INTO meta (key, value) VALUES ('min_reader', '11');",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO handoffs (relay, room, message, seq, target, request_id, digest, state, \
             answer, created_ms, updated_ms) VALUES ('slack', 'room', 'original', 1, ?1, 'r1', \
             'd', 'delivered', 'waiting', 123, 123), \
             ('slack', 'room', 'rollback', 2, ?1, 'r2', 'd', 'delivered', 'waiting', 124, 124)",
            [LEAD],
        )
        .unwrap();
        // Both the pre-upgrade writer and the rolled-back writer use the old named-column insert.
        let insert = "INSERT INTO owed_replies (relay, room, message, admitted_ms, text) \
                      VALUES ('slack', 'room', ?1, 123, 'Turn off Superkit for Cataly')";
        conn.execute(insert, ["original"]).unwrap();
        let backup_dir = dir.join("backup");
        migrate(&mut conn, &backup_dir).unwrap();
        check_reader(&conn, latest(), 18, &backup_dir).unwrap();
        conn.execute(insert, ["rollback"]).unwrap();
        let reads = Reads(conn);
        for message in ["original", "rollback"] {
            assert_eq!(
                reads.owner_word("slack", "room", message, LEAD).unwrap(),
                Some(("Turn off Superkit for Cataly".into(), 123))
            );
            assert_eq!(
                reads.original_owner_word("slack", "room", message).unwrap(),
                None
            );
        }
    }

    #[tokio::test]
    async fn an_upgrade_does_not_opt_the_owner_into_superkit_release_checks() {
        let mut config = crate::config::Config::default();
        let exe = std::env::current_exe().unwrap();
        config.omp.path = exe.display().to_string();
        for choice in [None, Some("on"), Some("off")] {
            let dir = scratch("upgrade-superkit-choice");
            let db = dir.join("cataly.db");
            crate::sys::fs::create_private(&db).unwrap();
            let old = Connection::open(&db).unwrap();
            for migration in MIGRATIONS.iter().take(18) {
                old.execute_batch(migration.sql).unwrap();
            }
            old.execute_batch(
                "PRAGMA user_version=18; INSERT INTO meta VALUES ('min_reader','11');",
            )
            .unwrap();
            if let Some(value) = choice {
                old.execute("INSERT INTO meta VALUES ('superkit.enabled',?1)", [value])
                    .unwrap();
            }
            drop(old);
            let (store, writer) = crate::store::Store::open(&db, &dir.join("backup")).unwrap();
            assert_eq!(
                crate::omp::superkit::update_omp(&store, &config)
                    .await
                    .unwrap()
                    .as_ref(),
                (choice == Some("on")).then_some(&exe),
                "release lookup after schema-18 upgrade with saved choice {choice:?}"
            );
            drop(store);
            writer.join().unwrap().unwrap();
        }
    }

    #[test]
    fn arrival_queue_byte_sum_is_covered_after_upgrade() {
        const SUM: &str = "SELECT COALESCE(SUM(bytes), 0) FROM arrival_queue WHERE relay = ?1";
        let dir = scratch("schema-arrival-bytes");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        for migration in MIGRATIONS.iter().take(17) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 17;
             INSERT INTO meta (key, value) VALUES ('min_reader', '11');
             INSERT INTO arrival_queue (relay, room, message, seq, position_at, raw, bytes, created_ms)
             VALUES ('discord', 'room', '1', 1, 0, '{}', 2, 0),
                    ('discord', 'room', '2', 2, 0, 'raw', 3, 0),
                    ('slack', 'room', '1', 1, 0, 'data', 4, 0);",
        )
        .unwrap();

        let backup_dir = dir.join("backup");
        migrate(&mut conn, &backup_dir).unwrap();
        assert!(backup_dir.join("cataly-v17.db").exists());
        check_reader(&conn, latest(), 17, &backup_dir).unwrap();

        let plan: String = conn
            .query_row(&format!("EXPLAIN QUERY PLAN {SUM}"), ["discord"], |r| {
                r.get(3)
            })
            .unwrap();
        assert!(
            plan.contains("USING COVERING INDEX arrival_queue_relay_bytes"),
            "{plan}"
        );
        let used = |relay: &str| -> i64 { conn.query_row(SUM, [relay], |r| r.get(0)).unwrap() };
        assert_eq!(used("discord"), 5);
        assert_eq!(used("slack"), 4);

        // Unchanged insert and delete statements, including those in the previous binary,
        // keep the covering index current.
        conn.execute_batch(
            "DELETE FROM arrival_queue WHERE relay = 'discord' AND room = 'room' AND message = '1';
             INSERT INTO arrival_queue (relay, room, message, seq, position_at, raw, bytes, created_ms)
             VALUES ('discord', 'room', '3', 3, 0, 'other', 5, 0);",
        )
        .unwrap();
        assert_eq!(used("discord"), 8);
        assert_eq!(used("slack"), 4);
        assert_eq!(used("telegram"), 0);
    }

    #[test]
    fn posted_part_upgrade_keeps_legacy_replies_without_backdating_receipts() {
        let dir = scratch("schema-posted-parts");
        let conn = Connection::open(dir.join("s.db")).unwrap();
        for migration in MIGRATIONS.iter().take(18) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 18;
             INSERT INTO meta (key, value) VALUES ('min_reader', '11');
             INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, state, created_ms,
               updated_ms, destination)
             VALUES ('discord', 'request', '42', 0, 'initial', 'n0', 'confirmed', 1, 2, 'thread'),
                    ('discord', 'request', '42~later', 0, 'later', 'n1', 'pending', 3, 3, 'thread');",
        )
        .unwrap();
        let reads = crate::store::Reads(conn);
        let original = reads.parts("discord", "request", "42").unwrap();
        let mut conn = reads.0;
        let backup_dir = dir.join("backup");
        migrate(&mut conn, &backup_dir).unwrap();
        check_reader(&conn, latest(), 18, &backup_dir).unwrap();
        let reads = crate::store::Reads(conn);
        assert_eq!(reads.parts("discord", "request", "42").unwrap(), original);
        assert_eq!(reads.last_post_id().unwrap(), 0);
        assert!(
            !reads
                .timer_follow_up("discord", "request", "42", 0)
                .unwrap()
        );

        // The confirmation update continues to work for an older writer without any new arguments.
        reads
            .0
            .execute(
                "UPDATE outbox_parts SET state = 'confirmed', remote = '123', linked = 0, \
             updated_ms = 4, uncertain = 0 WHERE relay = 'discord' AND room = 'request' \
             AND source = '42~later' AND idx = 0",
                [],
            )
            .unwrap();
        let posts = reads.pending_posts(10).unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].at_ms, 4);
        assert!(
            !reads
                .timer_follow_up("discord", "request", "42", 0)
                .unwrap()
        );
        let mut conn = reads.0;
        let tx = conn.transaction().unwrap();
        super::super::promise::mark_read(&tx, posts[0].id).unwrap();
        tx.commit().unwrap();
        let reads = crate::store::Reads(conn);
        assert!(
            reads
                .timer_follow_up("discord", "request", "42", 0)
                .unwrap()
        );
    }

    #[test]
    fn receipt_store_can_upgrade_and_use_notices() {
        let dir = scratch("schema-promise-notices");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        for migration in MIGRATIONS.iter().take(20) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 20; INSERT INTO meta VALUES ('min_reader', '11');",
        )
        .unwrap();
        let backup = dir.join("backup");
        migrate(&mut conn, &backup).unwrap();
        check_reader(&conn, latest(), 20, &backup).unwrap();
        conn.execute(
            "INSERT INTO promise_notices VALUES (1, 'slack', 'room:123.456', 'registered', 4)",
            [],
        )
        .unwrap();
        let reads = crate::store::Reads(conn);
        let notices = reads.promise_notices("slack", 10).unwrap();
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].destination, "room:123.456");
    }

    #[test]
    fn newer_incompatible_store_is_refused_with_backup_name() {
        let dir = scratch("schema-new");
        let backup_dir = dir.join("backup");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        migrate(&mut conn, &backup_dir).unwrap();
        let staged_v24 = dir.join("staged-v24.db");
        conn.execute("VACUUM INTO ?1", [staged_v24.to_str().unwrap()])
            .unwrap();

        conn.execute_batch(
            "PRAGMA user_version = 99; UPDATE meta SET value = '99' WHERE key = 'min_reader';",
        )
        .unwrap();
        let err = migrate(&mut conn, &backup_dir).unwrap_err();
        let text = err.to_string();
        let (found, known, backup) = unwrap_too_new(err);
        assert_eq!((found, known, backup), (99, latest(), None));
        assert!(
            text.contains("no verified compatible backup was found to restore"),
            "{text}"
        );
        let missing_name = format!("cataly-v{}.db", latest());
        assert!(!text.contains(&missing_name));
        assert!(!backup_dir.exists(), "lookup must not create backup folder");

        crate::sys::fs::ensure_private_dir(&backup_dir).unwrap();
        let verified = backup_dir.join(format!("cataly-v{}.db", latest()));
        fs::copy(&staged_v24, &verified).unwrap();
        crate::sys::fs::set_owner_only(&verified).unwrap();
        let err = migrate(&mut conn, &backup_dir).unwrap_err();
        let text = err.to_string();
        let (found, known, backup) = unwrap_too_new(err);
        assert_eq!((found, known), (99, latest()));
        assert_eq!(backup.as_ref(), Some(&verified));
        assert!(
            text.contains(&format!("or restore {}", verified.display())),
            "{text}"
        );

        // A newer store whose changes were additive stays readable.
        conn.execute_batch("UPDATE meta SET value = '1' WHERE key = 'min_reader';")
            .unwrap();
        migrate(&mut conn, &backup_dir).unwrap();
    }

    #[test]
    fn legacy_pending_parts_are_pinned_and_old_readers_are_refused() {
        let dir = scratch("schema-destinations");
        let mut conn = Connection::open(dir.join("s.db")).unwrap();
        for migration in MIGRATIONS.iter().take(9) {
            conn.execute_batch(migration.sql).unwrap();
        }
        conn.execute_batch(
            "PRAGMA user_version = 9;
             INSERT INTO outbox_parts (relay, room, source, idx, text, nonce, state, created_ms, updated_ms)
             VALUES ('discord', 'room', 'source', 0, 'one', 'n0', 'confirmed', 0, 0),
                    ('discord', 'room', 'source', 1, 'two', 'n1', 'pending', 0, 0);",
        )
        .unwrap();
        migrate(&mut conn, &dir.join("backup")).unwrap();
        let mut rows = conn
            .prepare("SELECT destination, uncertain FROM outbox_parts ORDER BY idx")
            .unwrap();
        let pins: Vec<(String, bool)> = rows
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(pins, vec![("room".into(), false), ("room".into(), true)]);
        assert!(
            conn.execute(
                "UPDATE outbox_parts SET destination = 'elsewhere' WHERE idx = 1",
                [],
            )
            .is_err(),
            "uncertain parts cannot move at the storage boundary"
        );
        let err = check_reader(&conn, latest(), 9, &dir.join("backup")).unwrap_err();
        let (_, _, backup) = unwrap_too_new(err);
        assert_eq!(backup, Some(dir.join("backup/cataly-v9.db")));
    }

    #[test]
    fn backup_is_written_before_migrating_an_older_store() {
        let dir = scratch("schema-old");
        let db = dir.join("s.db");
        write_cataly_store_at(&db, 1, "live-v1");
        let mut conn = Connection::open(&db).unwrap();
        let backup_dir = dir.join("backup");
        migrate(&mut conn, &backup_dir).unwrap();
        let copy_path = backup_dir.join("cataly-v1.db");
        assert!(verify_backup_path(&copy_path, 1, 1).unwrap());
        assert_eq!(read_marker(&copy_path), Some("live-v1".into()));
        assert_eq!(fs::read_dir(&backup_dir).unwrap().count(), 1);

        let unversioned = Connection::open(dir.join("unversioned.db")).unwrap();
        unversioned
            .execute_batch("CREATE TABLE t (x); PRAGMA user_version = 0;")
            .unwrap();
        assert!(backup(&unversioned, 0, &dir.join("unversioned-backup")).is_err());
        assert!(!dir.join("unversioned-backup/cataly-v0.db").exists());
    }

    fn open_store(
        dir: &crate::sys::fs::tests::Scratch,
        db: &Path,
        backup_dir: &Path,
    ) -> Result<(), StoreError> {
        let (store, writer) = crate::store::Store::open_in_scratch(dir, db, backup_dir)?;
        drop(store);
        writer.join().unwrap()
    }

    fn unwrap_too_new(err: StoreError) -> (i64, i64, Option<PathBuf>) {
        match err {
            StoreError::TooNew {
                found,
                known,
                backup,
            } => (found, known, backup),
            other => panic!("expected TooNew, got {other:?}"),
        }
    }

    fn set_meta_floor(path: &Path, floor: &str, user_version: Option<i64>) {
        let conn = Connection::open(path).unwrap();
        conn.execute(
            "UPDATE meta SET value = ?1 WHERE key = 'min_reader'",
            [floor],
        )
        .unwrap();
        if let Some(version) = user_version {
            conn.execute_batch(&format!("PRAGMA user_version = {version};"))
                .unwrap();
        }
        drop(conn);
        crate::sys::fs::set_owner_only(path).unwrap();
    }

    fn write_cataly_store_at(path: &Path, version: usize, marker: &str) {
        write_store_at(path, MIGRATIONS[0].sql, version, marker);
    }

    // The v1 schema with the same columns: without 'error' in events.severity (a narrower writer)
    // or with another job_runs.kept DEFAULT. Any other case keeps the migration text.
    fn altered_init(case: &str) -> String {
        let (from, to) = match case {
            "narrowed-check" => (", 'error'", ""),
            "changed-default" => ("NOT NULL DEFAULT 1", "NOT NULL DEFAULT 0"),
            _ => return MIGRATIONS[0].sql.to_owned(),
        };
        let sql = MIGRATIONS[0].sql.replacen(from, to, 1);
        assert_ne!(sql, MIGRATIONS[0].sql);
        sql
    }

    fn variant_index(case: &str) -> Option<&'static str> {
        match case {
            "plain-index" | "not-unique" | "changed-partial" => Some("questions_bound"),
            "changed-expression" => Some("lanes_handle"),
            _ => None,
        }
    }

    // An index variant needs a version that has the migration creating that index.
    fn case_applies(version: usize, case: &str) -> bool {
        variant_index(case).is_none_or(|name| {
            let create = format!("INDEX {name} ON");
            MIGRATIONS[..version]
                .iter()
                .any(|m| m.sql.contains(&create))
        })
    }

    // A store at `version` that differs from the migrations only in `case`.
    fn write_variant_at(path: &Path, case: &str, version: usize, is_web: bool) {
        let init = altered_init(case);
        if is_web {
            write_web_store_at(path, &init, version, case);
        } else {
            write_store_at(path, &init, version, case);
        }
        alter_store(path, case);
    }

    // Recreates a migration index under its name and columns from other CREATE text, or adds a
    // delivery of a missing event. pragma_index_info and integrity_check still match the original.
    // Other cases are left as written.
    fn alter_store(path: &Path, case: &str) {
        if variant_index(case).is_none() && case != "orphan-row" {
            return;
        }
        let conn = Connection::open(path).unwrap();
        if let Some(name) = variant_index(case) {
            let sql: String = conn
                .query_row(
                    "SELECT sql FROM main.sqlite_schema WHERE type = 'index' AND name = ?1",
                    [name],
                    |r| r.get(0),
                )
                .unwrap();
            let edited = match case {
                "plain-index" => {
                    let plain = sql.replacen("UNIQUE ", "", 1);
                    plain.split(" WHERE").next().unwrap().trim_end().to_owned()
                }
                "not-unique" => sql.replacen("UNIQUE ", "", 1),
                "changed-partial" => sql.replacen("state = 'open'", "state = 'chosen'", 1),
                _ => sql.replacen("'$.handle'", "'$.key'", 1),
            };
            assert_ne!(edited, sql, "{case}");
            conn.execute_batch(&format!("DROP INDEX {name}; {edited};"))
                .unwrap();
        } else {
            // The bundled SQLite enforces foreign keys by default; a writer without it did not.
            conn.execute_batch(
                "PRAGMA foreign_keys = OFF; \
                 INSERT INTO event_deliveries (event_id, destination, state, updated_ms) \
                 VALUES (99, 'orphan-dest', 'sent', 1);",
            )
            .unwrap();
        }
        drop(conn);
        crate::sys::fs::set_owner_only(path).unwrap();
    }

    fn write_store_at(path: &Path, init: &str, version: usize, marker: &str) {
        let mut conn = Connection::open(path).unwrap();
        let tx = conn.transaction().unwrap();
        for (idx, migration) in MIGRATIONS.iter().take(version).enumerate() {
            tx.execute_batch(if idx == 0 { init } else { migration.sql })
                .unwrap();
            if !migration.additive {
                tx.execute(
                    "INSERT INTO meta (key, value) VALUES ('min_reader', ?1) \
                     ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                    [(idx + 1).to_string()],
                )
                .unwrap();
            }
        }
        tx.execute(
            "INSERT INTO meta (key, value) VALUES ('marker', ?1) \
             ON CONFLICT (key) DO UPDATE SET value = excluded.value",
            [marker],
        )
        .unwrap();
        tx.execute_batch(&format!("PRAGMA user_version = {version};"))
            .unwrap();
        tx.commit().unwrap();
        drop(conn);
        crate::sys::fs::set_owner_only(path).unwrap();
    }

    fn write_web_store_at(path: &Path, init: &str, version: usize, marker: &str) {
        let mem = web_store_from(init, version);
        mem.execute(
            "INSERT INTO meta (key, value) VALUES ('marker', ?1)",
            [marker],
        )
        .unwrap();
        mem.execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        drop(mem);
        crate::sys::fs::set_owner_only(path).unwrap();
    }

    fn write_unrelated_db(path: &Path, version: i64, with_meta: bool) {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(&format!(
            "CREATE TABLE foreign_app (k INT PRIMARY KEY, v TEXT); \
             INSERT INTO foreign_app VALUES (7, 'untouched'); \
             PRAGMA user_version = {version};"
        ))
        .unwrap();
        if with_meta {
            conn.execute_batch(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT; \
                 INSERT INTO meta VALUES ('min_reader', '1');",
            )
            .unwrap();
        }
        drop(conn);
        crate::sys::fs::set_owner_only(path).unwrap();
    }

    fn read_marker(path: &Path) -> Option<String> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        Connection::open_with_flags(path, flags)
            .ok()?
            .query_row("SELECT value FROM meta WHERE key = 'marker'", [], |r| {
                r.get(0)
            })
            .ok()
    }

    fn loosen_permissions(path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        #[cfg(windows)]
        crate::sys::fs::tests::grant_world_read(path);
    }

    fn write_wal_header_copy(target: &Path, version: usize) {
        let stage_dir = scratch("seed-wal-header");
        let staged = stage_dir.join("wal.db");
        write_cataly_store_at(&staged, version, "wal-header");
        let conn = Connection::open(&staged).unwrap();
        let mode: String = conn
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode.to_ascii_lowercase(), "wal");
        drop(conn);
        let bytes = fs::read(&staged).unwrap();
        assert_eq!(bytes.get(18..20), Some([2u8, 2].as_slice()));
        crate::sys::fs::write_atomic(target, &bytes).unwrap();
    }

    fn write_tail_truncated_copy(target: &Path, version: usize) {
        write_cataly_store_at(target, version, "tail-truncated");
        let mut bytes = fs::read(target).unwrap();
        assert!(bytes.pop().is_some());
        crate::sys::fs::write_atomic(target, &bytes).unwrap();
    }

    fn seed_backup_case(backup_dir: &Path, version: usize, case: &str) -> Option<Vec<u8>> {
        let v_i64 = i64::try_from(version).unwrap();
        let target = backup_dir.join(format!("cataly-v{version}.db"));
        if case != "absent" {
            crate::sys::fs::ensure_private_dir(backup_dir).unwrap();
        }
        match case {
            "absent" => return None,
            "stale-tmp" => {
                let pid = std::process::id();
                for (n, bytes) in [
                    (0, b"".as_slice()),
                    (1, b"SQLite format 3\0part".as_slice()),
                ] {
                    let tmp = backup_dir.join(format!(".cataly-v{version}.db.{pid}.{n}.tmp"));
                    crate::sys::fs::write_atomic(&tmp, bytes).unwrap();
                }
                return None;
            }
            "valid-existing" => write_cataly_store_at(&target, version, "kept-existing"),
            // An altered copy differs from the valid one only in a CHECK or DEFAULT clause. The
            // owner's trigger shares a migration table's name in its own name space.
            "valid-web-custom" | "narrowed-check" | "changed-default" => {
                let init = altered_init(case);
                if version >= 16 {
                    write_web_store_at(&target, &init, version, "kept-existing");
                } else {
                    write_store_at(&target, &init, version, "kept-existing");
                }
                let conn = Connection::open(&target).unwrap();
                if version == MIGRATIONS.len() {
                    conn.execute_batch(DELIVERY_RETRY).unwrap();
                    conn.execute_batch(RESTART_FOLLOW_UPS).unwrap();
                }
                conn.execute_batch(
                    "CREATE TABLE owner_custom (note TEXT NOT NULL); \
                     CREATE TRIGGER events AFTER INSERT ON owner_custom BEGIN SELECT 1; END;",
                )
                .unwrap();
                drop(conn);
                crate::sys::fs::set_owner_only(&target).unwrap();
            }
            "plain-index" | "not-unique" | "changed-partial" | "changed-expression"
            | "orphan-row" => write_variant_at(&target, case, version, false),
            "empty" => crate::sys::fs::write_atomic(&target, b"").unwrap(),
            "truncated" => {
                write_cataly_store_at(&target, version, "truncated");
                let mut bytes = fs::read(&target).unwrap();
                bytes.truncate(128);
                crate::sys::fs::write_atomic(&target, &bytes).unwrap();
            }
            "tail-truncated" => write_tail_truncated_copy(&target, version),
            "wal-header" => write_wal_header_copy(&target, version),
            "v0" => write_unrelated_db(&target, 0, false),
            "wrong-version" => {
                write_cataly_store_at(&target, if version == 1 { 2 } else { 1 }, "wrong-version");
            }
            "spoofed-version" => {
                let other = if version == MIGRATIONS.len() {
                    MIGRATIONS.len() - 1
                } else {
                    MIGRATIONS.len()
                };
                write_cataly_store_at(&target, other, "spoofed");
                set_meta_floor(&target, "1", Some(v_i64));
            }
            "spoofed-low" => {
                write_cataly_store_at(&target, if version == 1 { 2 } else { 1 }, "spoofed-low");
                set_meta_floor(&target, "1", Some(v_i64));
            }
            "unrelated" => write_unrelated_db(&target, v_i64, false),
            "unrelated-meta" => write_unrelated_db(&target, v_i64, true),
            "corrupt" => {
                write_cataly_store_at(&target, version, "corrupt");
                let mut bytes = fs::read(&target).unwrap();
                let half = bytes.len() / 2;
                if let Some(tail) = bytes.get_mut(half..) {
                    tail.fill(0xFF);
                }
                crate::sys::fs::write_atomic(&target, &bytes).unwrap();
            }
            "high-floor" => {
                write_cataly_store_at(&target, version, "high-floor");
                set_meta_floor(&target, "99", None);
            }
            "loose-perms" => {
                write_cataly_store_at(&target, version, "loose");
                loosen_permissions(&target);
            }
            other => panic!("unknown backup test case {other}"),
        }
        Some(fs::read(&target).unwrap())
    }

    fn check_upgraded_and_reopen(
        dir: &crate::sys::fs::tests::Scratch,
        db: &Path,
        backup_dir: &Path,
        version: i64,
        seeded: Option<&[u8]>,
    ) {
        let target = backup_dir.join(format!("cataly-v{version}.db"));
        let upgraded = Connection::open(db).unwrap();
        assert_eq!(
            upgraded
                .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            latest()
        );
        upgraded
            .prepare("SELECT retry_done FROM event_deliveries WHERE 0")
            .unwrap();
        upgraded
            .prepare("SELECT 1 FROM restart_follow_ups WHERE 0")
            .unwrap();
        drop(upgraded);
        assert_eq!(read_marker(db), Some("from-source".into()));
        assert!(verify_backup_path(&target, version, version).unwrap());
        #[cfg(unix)]
        assert_eq!(fs::symlink_metadata(&target).unwrap().nlink(), 1);
        let expected_marker = if let Some(bytes) = seeded {
            assert_eq!(fs::read(&target).unwrap(), bytes);
            "kept-existing"
        } else {
            "from-source"
        };
        assert_eq!(read_marker(&target), Some(expected_marker.into()));
        let saved_backup = fs::read(&target).unwrap();
        open_store(dir, db, backup_dir).unwrap();
        assert_eq!(fs::read(&target).unwrap(), saved_backup);
    }

    #[test]
    fn backup_table_reuses_valid_copies_and_preserves_bad_files_in_both_orders() {
        let sources = [(1usize, false), (17, true), (MIGRATIONS.len(), true)];
        let states = [
            ("absent", true),
            ("stale-tmp", true),
            ("valid-existing", true),
            ("valid-web-custom", true),
            ("empty", false),
            ("truncated", false),
            ("tail-truncated", false),
            ("wal-header", false),
            ("v0", false),
            ("wrong-version", false),
            ("spoofed-version", false),
            ("spoofed-low", false),
            ("unrelated", false),
            ("unrelated-meta", false),
            ("corrupt", false),
            ("high-floor", false),
            ("loose-perms", false),
            ("narrowed-check", false),
            ("changed-default", false),
            ("plain-index", false),
            ("not-unique", false),
            ("changed-partial", false),
            ("changed-expression", false),
            ("orphan-row", false),
        ];
        let mut table = Vec::with_capacity(sources.len() * states.len());
        for source in sources {
            for state in states {
                if case_applies(source.0, state.0) {
                    table.push((source, state));
                }
            }
        }
        for reverse in [false, true] {
            let mut rows = table.clone();
            if reverse {
                rows.reverse();
            }
            for ((version, is_web), (case, ok)) in rows {
                let dir = scratch("backup-table");
                let db = dir.join("cataly.db");
                let backup_dir = dir.join("backup");
                if is_web {
                    write_web_store_at(&db, MIGRATIONS[0].sql, version, "from-source");
                } else {
                    write_cataly_store_at(&db, version, "from-source");
                }
                let v_i64 = i64::try_from(version).unwrap();
                let target = backup_dir.join(format!("cataly-v{version}.db"));
                let seeded = seed_backup_case(&backup_dir, version, case);
                let before = snapshot_dir(&backup_dir);
                let opened = open_store(&dir, &db, &backup_dir);
                if ok {
                    opened.unwrap_or_else(|e| {
                        panic!("expected v{version} (web={is_web}) {case} (rev={reverse}): {e}")
                    });
                    let expected_files = if case == "stale-tmp" { 3 } else { 1 };
                    assert_eq!(fs::read_dir(&backup_dir).unwrap().count(), expected_files);
                    check_upgraded_and_reopen(&dir, &db, &backup_dir, v_i64, seeded.as_deref());
                } else {
                    assert!(opened.is_err(), "v{version} {case} (rev={reverse})");
                    assert_eq!(snapshot_dir(&backup_dir), before);
                    assert_eq!(fs::read(&target).unwrap(), seeded.unwrap());
                    let untouched = Connection::open(&db).unwrap();
                    assert_eq!(
                        untouched
                            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                            .unwrap(),
                        v_i64
                    );
                    if is_web {
                        assert!(
                            untouched
                                .prepare("SELECT retry_done FROM event_deliveries")
                                .is_err()
                        );
                    }
                    drop(untouched);
                    fs::rename(&target, backup_dir.join("preserved.bad")).unwrap();
                    open_store(&dir, &db, &backup_dir).unwrap();
                    check_upgraded_and_reopen(&dir, &db, &backup_dir, v_i64, None);
                }
            }
        }
    }

    fn snapshot_dir(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let Ok(entries) = fs::read_dir(dir) else {
            return Vec::new();
        };
        let mut files: Vec<(String, Vec<u8>)> = entries
            .filter_map(Result::ok)
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    fs::read(e.path()).unwrap(),
                )
            })
            .collect();
        files.sort_by(|a, b| a.0.cmp(&b.0));
        files
    }

    fn write_too_new_source(path: &Path, kind: usize) -> i64 {
        let (version, is_web, user_version) = match kind % 4 {
            0 => (MIGRATIONS.len(), false, Some(99)),
            1 => (MIGRATIONS.len(), false, None),
            2 => (18, true, None),
            _ => (12, false, None),
        };
        if is_web {
            write_web_store_at(path, MIGRATIONS[0].sql, version, "src");
        } else {
            write_cataly_store_at(path, version, "src");
        }
        set_meta_floor(path, "99", user_version);
        user_version.unwrap_or_else(|| i64::try_from(version).unwrap())
    }

    struct TooNewTemplates {
        sources: Vec<(Vec<u8>, i64)>,
        backups: BTreeMap<(usize, &'static str), Vec<u8>>,
    }

    impl TooNewTemplates {
        fn build(slots: &[(&'static str, bool)]) -> Self {
            let dir = scratch("too-new-templates");
            let mut sources = Vec::with_capacity(4);
            for kind in 0..4 {
                let path = dir.join(format!("source-{kind}.db"));
                let found = write_too_new_source(&path, kind);
                sources.push((fs::read(&path).unwrap(), found));
            }
            let mut backups = BTreeMap::new();
            for version in [1usize, MIGRATIONS.len()] {
                for &(case, _) in slots {
                    if case != "absent" && case_applies(version, case) {
                        let case_dir = dir.join(format!("v{version}-{case}"));
                        if let Some(bytes) = seed_backup_case(&case_dir, version, case) {
                            backups.insert((version, case), bytes);
                        }
                    }
                }
            }
            Self { sources, backups }
        }

        fn write_source(&self, path: &Path, kind: usize) -> i64 {
            let (bytes, found) = self.sources.get(kind % self.sources.len()).unwrap();
            crate::sys::fs::write_atomic(path, bytes).unwrap();
            *found
        }

        fn seed_backup(&self, backup_dir: &Path, version: usize, case: &'static str) {
            match case {
                "absent" => {}
                "stale-tmp" => {
                    let _ = seed_backup_case(backup_dir, version, case);
                }
                _ => {
                    crate::sys::fs::ensure_private_dir(backup_dir).unwrap();
                    let target = backup_dir.join(format!("cataly-v{version}.db"));
                    let bytes = self.backups.get(&(version, case)).unwrap();
                    crate::sys::fs::write_atomic(&target, bytes).unwrap();
                    if case == "loose-perms" {
                        loosen_permissions(&target);
                    }
                }
            }
        }
    }

    fn assert_too_new_row(
        templates: &TooNewTemplates,
        idx: usize,
        reverse: bool,
        (v24_case, v24_ok): (&'static str, bool),
        (v1_case, v1_ok): (&'static str, bool),
    ) {
        let dir = scratch("too-new-table");
        let db = dir.join("cataly.db");
        let backup_dir = dir.join("backup");
        let expected_found = templates.write_source(&db, idx);
        crate::sys::fs::ensure_private_dir(&backup_dir).unwrap();
        templates.seed_backup(&backup_dir, MIGRATIONS.len(), "stale-tmp");
        if reverse {
            templates.seed_backup(&backup_dir, 1, v1_case);
            templates.seed_backup(&backup_dir, MIGRATIONS.len(), v24_case);
        } else {
            templates.seed_backup(&backup_dir, MIGRATIONS.len(), v24_case);
            templates.seed_backup(&backup_dir, 1, v1_case);
        }
        let before = snapshot_dir(&backup_dir);
        let expected = if v24_ok {
            Some(backup_dir.join(format!("cataly-v{}.db", latest())))
        } else if v1_ok {
            Some(backup_dir.join("cataly-v1.db"))
        } else {
            None
        };

        let err = open_store(&dir, &db, &backup_dir).unwrap_err();
        let text = err.to_string();
        let (found, known, backup) = unwrap_too_new(err);
        assert_eq!(
            (found, known, backup),
            (expected_found, latest(), expected.clone())
        );
        if let Some(path) = expected {
            assert!(
                text.contains(&format!("or restore {}", path.display())),
                "{text}"
            );
        } else {
            assert!(
                text.contains("no verified compatible backup was found to restore"),
                "{text}"
            );
            assert!(!text.contains("or restore"), "{text}");
            assert!(!text.contains("cataly-v"), "{text}");
        }
        assert_eq!(snapshot_dir(&backup_dir), before);
    }

    #[test]
    fn too_new_table_offers_only_verified_compatible_backups_in_both_orders() {
        let slots = [
            ("absent", false),
            ("empty", false),
            ("truncated", false),
            ("tail-truncated", false),
            ("wal-header", false),
            ("v0", false),
            ("unrelated", false),
            ("spoofed-version", false),
            ("corrupt", false),
            ("high-floor", false),
            ("loose-perms", false),
            ("narrowed-check", false),
            ("changed-default", false),
            ("plain-index", false),
            ("not-unique", false),
            ("changed-partial", false),
            ("changed-expression", false),
            ("orphan-row", false),
            ("valid-existing", true),
            ("valid-web-custom", true),
        ];
        let templates = TooNewTemplates::build(&slots);
        for kind in 0..4 {
            let dir = scratch("too-new-no-dir");
            let db = dir.join("cataly.db");
            let missing_dir = dir.join("backup");
            let found = templates.write_source(&db, kind);
            let err = open_store(&dir, &db, &missing_dir).unwrap_err();
            assert_eq!(unwrap_too_new(err), (found, latest(), None));
            assert!(!missing_dir.exists());
        }

        let fallbacks = [
            ("absent", false),
            ("corrupt", false),
            ("valid-existing", true),
        ];
        let mut pairs = Vec::with_capacity(slots.len() * fallbacks.len() * 2);
        for slot in slots {
            for fallback in fallbacks {
                pairs.push((slot, fallback));
                if case_applies(1, slot.0) {
                    pairs.push((fallback, slot));
                }
            }
        }
        for reverse in [false, true] {
            let mut rows = pairs.clone();
            if reverse {
                rows.reverse();
            }
            for (idx, (v24, v1)) in rows.into_iter().enumerate() {
                assert_too_new_row(&templates, idx, reverse, v24, v1);
            }
        }
    }

    #[test]
    fn publication_race_and_non_regular_targets_preserve_existing_owner_files() {
        let dir = scratch("backup-race");
        let backup_dir = dir.join("backup");
        crate::sys::fs::ensure_private_dir(&backup_dir).unwrap();

        let tmp = backup_dir.join(".cataly-v1.db.race.tmp");
        let target = backup_dir.join("cataly-v1.db");
        write_cataly_store_at(&tmp, 1, "staged-candidate");
        let staged = fs::read(&tmp).unwrap();
        crate::sys::fs::write_atomic(&target, b"owner-won-race").unwrap();
        let before = snapshot_dir(&backup_dir);
        assert!(publish_backup(&tmp, &target).is_err());
        assert_eq!(snapshot_dir(&backup_dir), before);
        assert_eq!(fs::read(&target).unwrap(), b"owner-won-race");
        #[cfg(unix)]
        {
            assert_eq!(fs::symlink_metadata(&target).unwrap().nlink(), 1);
            assert_eq!(fs::symlink_metadata(&tmp).unwrap().nlink(), 1);
        }
        fs::rename(&target, backup_dir.join("owner-won-race.kept")).unwrap();
        publish_backup(&tmp, &target).unwrap();
        assert!(!tmp.exists());
        assert_eq!(fs::read(&target).unwrap(), staged);
        assert!(verify_backup_path(&target, 1, 1).unwrap());
        #[cfg(unix)]
        assert_eq!(fs::symlink_metadata(&target).unwrap().nlink(), 1);
        let sidecar = backup_dir.join("cataly-v1.db-wal");
        crate::sys::fs::write_atomic(&sidecar, b"sidecar").unwrap();
        assert!(verify_backup_path(&target, 1, 1).is_err());
        fs::remove_file(&sidecar).unwrap();
        assert!(verify_backup_path(&target, 1, 1).unwrap());

        let dir_case = scratch("backup-dir-target");
        let db = dir_case.join("cataly.db");
        write_cataly_store_at(&db, 1, "source-v1");
        let bad_backups = dir_case.join("backup");
        let dir_target = bad_backups.join("cataly-v1.db");
        crate::sys::fs::ensure_private_dir(&dir_target).unwrap();
        crate::sys::fs::write_atomic(&dir_target.join("keep"), b"inside").unwrap();
        assert!(open_store(&dir_case, &db, &bad_backups).is_err());
        assert_eq!(fs::read(dir_target.join("keep")).unwrap(), b"inside");
        let conn = Connection::open(&db).unwrap();
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );

        #[cfg(unix)]
        {
            let link_case = scratch("backup-symlink-target");
            let db = link_case.join("cataly.db");
            write_cataly_store_at(&db, 1, "source-v1");
            let real_file = link_case.join("elsewhere.db");
            write_cataly_store_at(&real_file, 1, "elsewhere");
            let backups = link_case.join("backup");
            crate::sys::fs::ensure_private_dir(&backups).unwrap();
            let link_target = backups.join("cataly-v1.db");
            std::os::unix::fs::symlink(&real_file, &link_target).unwrap();
            assert!(open_store(&link_case, &db, &backups).is_err());
            assert!(
                fs::symlink_metadata(&link_target)
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
            assert_eq!(read_marker(&real_file), Some("elsewhere".into()));
        }
    }

    #[test]
    fn extra_user_tables_and_invalid_sources_preserve_contracts() {
        for initial_version in [0usize, 1] {
            let dir = scratch("owner-extra-tables");
            let db = dir.join("cataly.db");
            if initial_version > 0 {
                write_cataly_store_at(&db, initial_version, "owner-v1");
            }
            let conn = Connection::open(&db).unwrap();
            // The owner's trigger shares a migration table's name in its own name space.
            conn.execute_batch(
                "CREATE TABLE owner_custom (note TEXT NOT NULL); \
                 CREATE TRIGGER events AFTER INSERT ON owner_custom BEGIN SELECT 1; END; \
                 INSERT INTO owner_custom VALUES ('preserved');",
            )
            .unwrap();
            drop(conn);
            crate::sys::fs::set_owner_only(&db).unwrap();
            let backup_dir = dir.join("backup");
            open_store(&dir, &db, &backup_dir).unwrap();
            assert_eq!(backup_dir.exists(), initial_version > 0);
            let check = Connection::open(&db).unwrap();
            let preserved: (i64, String) = check
                .query_row(
                    "SELECT user_version, note FROM pragma_user_version, owner_custom",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(preserved, (latest(), "preserved".into()));
        }

        for bad_version in [-1i64, 5] {
            let dir = scratch("spoofed-source");
            let db = dir.join("cataly.db");
            write_cataly_store_at(&db, 1, "v1-spoofed");
            set_meta_floor(&db, "1", Some(bad_version));
            let backup_dir = dir.join("backup");
            crate::sys::fs::ensure_private_dir(&backup_dir).unwrap();
            crate::sys::fs::write_atomic(&backup_dir.join(".keep.tmp"), b"keep").unwrap();
            let before = snapshot_dir(&backup_dir);
            assert!(open_store(&dir, &db, &backup_dir).is_err());
            assert_eq!(snapshot_dir(&backup_dir), before);
        }

        for with_meta in [false, true] {
            for preseeded_backup in [false, true] {
                let dir = scratch("unrelated-v1-source");
                let db = dir.join("cataly.db");
                write_unrelated_db(&db, 1, with_meta);
                let backup_dir = dir.join("backup");
                crate::sys::fs::ensure_private_dir(&backup_dir).unwrap();
                crate::sys::fs::write_atomic(&backup_dir.join(".keep.tmp"), b"keep").unwrap();
                if preseeded_backup {
                    write_cataly_store_at(&backup_dir.join("cataly-v1.db"), 1, "keep-backup");
                }
                let before = snapshot_dir(&backup_dir);
                assert!(open_store(&dir, &db, &backup_dir).is_err());
                let after = Connection::open(&db).unwrap();
                let state: (i64, String) = after
                    .query_row(
                        "SELECT user_version, v FROM pragma_user_version, foreign_app WHERE k = 7",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .unwrap();
                assert_eq!(state, (1, "untouched".into()));
                assert!(after.prepare("SELECT 1 FROM sessions").is_err());
                assert_eq!(snapshot_dir(&backup_dir), before);
            }
        }
    }

    // Each case keeps the original's schema items, columns, index columns and integrity_check.
    const VARIANT_CASES: [&str; 7] = [
        "narrowed-check",
        "changed-default",
        "plain-index",
        "not-unique",
        "changed-partial",
        "changed-expression",
        "orphan-row",
    ];

    // The refusal names only the migration object, never its CREATE text or a row.
    fn variant_error(case: &str) -> String {
        match (case, variant_index(case)) {
            (_, Some(name)) => format!("mismatched definition of {name}"),
            ("narrowed-check", _) => "mismatched definition of events".into(),
            ("changed-default", _) => "mismatched definition of job_runs".into(),
            _ => "foreign key violation in event_deliveries".into(),
        }
    }

    fn assert_variant_refused(err: &str, case: &str) {
        assert!(err.contains(&variant_error(case)), "{case}: {err}");
        assert!(
            !err.contains("CREATE") && !err.contains("orphan-dest"),
            "{case}: {err}"
        );
    }

    #[test]
    fn schema_variants_are_refused_although_columns_and_integrity_match() {
        for version in [1usize, MIGRATIONS.len()] {
            let v_i64 = i64::try_from(version).unwrap();
            let dir = scratch("schema-variants");
            let original = dir.join("original.db");
            write_cataly_store_at(&original, version, "original");
            assert!(verify_backup_path(&original, v_i64, v_i64).unwrap());
            let good = Connection::open(&original).unwrap();
            let items = schema_items(&good).unwrap();
            for case in VARIANT_CASES
                .into_iter()
                .filter(|c| case_applies(version, c))
            {
                let path = dir.join(format!("{case}.db"));
                write_variant_at(&path, case, version, false);
                let bad = Connection::open(&path).unwrap();
                assert_eq!(items, schema_items(&bad).unwrap(), "{case}");
                for (kind, name, _) in &items {
                    match kind.as_str() {
                        "table" => assert_eq!(
                            table_columns(&good, name).unwrap(),
                            table_columns(&bad, name).unwrap()
                        ),
                        "index" => assert_eq!(
                            index_columns(&good, name).unwrap(),
                            index_columns(&bad, name).unwrap()
                        ),
                        _ => {}
                    }
                }
                let integrity: String = bad
                    .query_row("PRAGMA integrity_check(1)", [], |r| r.get(0))
                    .unwrap();
                assert_eq!(integrity, "ok", "{case}");
                if case == "orphan-row" {
                    let violation: (String, String, i64) = bad
                        .query_row(
                            "SELECT \"table\", parent, fkid FROM pragma_foreign_key_check",
                            [],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                        )
                        .unwrap();
                    assert_eq!(violation, ("event_deliveries".into(), "events".into(), 0));
                }
                let err = verify_backup_path(&path, v_i64, v_i64).unwrap_err();
                assert_variant_refused(&err.to_string(), case);
                if case == "narrowed-check" {
                    let write_error = "INSERT INTO events \
                        (at_ms, job, subject, kind, severity, text, urgent, dry) \
                        VALUES (1, 'job', 'subject', 'kind', 'error', 'text', 0, 0)";
                    good.execute(write_error, []).unwrap();
                    match bad.execute(write_error, []) {
                        Err(rusqlite::Error::SqliteFailure(e, _)) => {
                            assert_eq!(e.extended_code, rusqlite::ffi::SQLITE_CONSTRAINT_CHECK);
                        }
                        other => panic!("expected a CHECK failure, got {other:?}"),
                    }
                }
            }
        }

        // A variant source is refused before a new backup is published or a valid one reused.
        for case in VARIANT_CASES {
            for (version, is_web) in [(1usize, false), (MIGRATIONS.len(), true)] {
                if !case_applies(version, case) {
                    continue;
                }
                for preseeded in [false, true] {
                    let dir = scratch("variant-source");
                    let db = dir.join("cataly.db");
                    write_variant_at(&db, case, version, is_web);
                    let backup_dir = dir.join("backup");
                    if preseeded {
                        seed_backup_case(&backup_dir, version, "valid-web-custom");
                    }
                    let before = snapshot_dir(&backup_dir);
                    let err = open_store(&dir, &db, &backup_dir).unwrap_err();
                    assert_variant_refused(&err.to_string(), case);
                    assert_eq!(snapshot_dir(&backup_dir), before, "{case} v{version}");
                    let source = Connection::open(&db).unwrap();
                    let found: i64 = source
                        .query_row("PRAGMA user_version", [], |r| r.get(0))
                        .unwrap();
                    assert_eq!(found, i64::try_from(version).unwrap(), "{case}");
                    if is_web {
                        assert!(
                            source
                                .prepare("SELECT retry_done FROM event_deliveries")
                                .is_err()
                        );
                    }
                }
            }
        }
    }
}
