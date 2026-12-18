use std::fmt;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

use clap::ValueEnum;

use crate::error::{StoreError, StoreResult, io_err};
use crate::model::{
    AgentRecord, DiskUsage, LineWindow, VirtualDir, VirtualEntry, VirtualPath, VirtualStat,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub const CHUNK_TARGET_BYTES: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ValueEnum)]
pub enum BackendKind {
    RawRecords,
    IndexedRows,
    ChunkedBlob,
    TieredChunks,
    DbFileCache,
    RawFiles,
}

impl BackendKind {
    pub const ALL: [Self; 6] = [
        Self::RawRecords,
        Self::IndexedRows,
        Self::ChunkedBlob,
        Self::TieredChunks,
        Self::DbFileCache,
        Self::RawFiles,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RawRecords => "raw-records",
            Self::IndexedRows => "indexed-rows",
            Self::ChunkedBlob => "chunked-blob",
            Self::TieredChunks => "tiered-chunks",
            Self::DbFileCache => "db-file-cache",
            Self::RawFiles => "raw-files",
        }
    }
}

impl fmt::Display for BackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub trait AgentStore: Send {
    fn kind(&self) -> BackendKind;

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>>;

    fn append_batch<'a>(&'a mut self, records: &'a [AgentRecord])
    -> BoxFuture<'a, StoreResult<()>>;

    fn write_archived<'a>(
        &'a mut self,
        name: &'a str,
        content: &'a [u8],
    ) -> BoxFuture<'a, StoreResult<()>>;

    fn list(&self, dir: VirtualDir) -> BoxFuture<'_, StoreResult<Vec<VirtualEntry>>>;

    fn stat<'a>(&'a self, path: &'a VirtualPath) -> BoxFuture<'a, StoreResult<VirtualStat>>;

    fn read_range<'a>(
        &'a self,
        path: &'a VirtualPath,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, StoreResult<Vec<u8>>>;

    fn read_lines<'a>(
        &'a self,
        path: &'a VirtualPath,
        offset: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<LineWindow>>;

    fn replay_all(&self) -> BoxFuture<'_, StoreResult<Vec<AgentRecord>>>;

    fn replay_task<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<AgentRecord>>>;

    fn checkpoint_and_size(&mut self) -> BoxFuture<'_, StoreResult<DiskUsage>>;
}

pub async fn open_turso_for_test(path: &Path) -> StoreResult<(turso::Database, turso::Connection)> {
    open_turso(path).await
}

pub(crate) async fn open_turso(path: &Path) -> StoreResult<(turso::Database, turso::Connection)> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| io_err(parent, source))?;
    }
    let name = path.to_str().ok_or_else(|| {
        StoreError::Corrupt(format!("database path must be valid utf-8: {path:?}"))
    })?;
    let database = turso::Builder::new_local(name).build().await?;
    let conn = database.connect()?;
    conn.busy_timeout(Duration::from_secs(5))?;
    Ok((database, conn))
}

pub(crate) async fn checkpoint_turso(conn: &turso::Connection) -> StoreResult<()> {
    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
    while rows.next().await?.is_some() {}
    Ok(())
}

pub(crate) fn turso_disk_usage(db_path: &Path) -> DiskUsage {
    let db_bytes = file_len(db_path);
    let wal_path = sidecar_path(db_path, "-wal");
    let shm_path = sidecar_path(db_path, "-shm");
    let wal_bytes = file_len(&wal_path) + file_len(&shm_path);
    DiskUsage {
        db_bytes,
        wal_bytes,
        cache_bytes: 0,
        raw_bytes: 0,
    }
}

pub(crate) fn file_len(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |meta| meta.len())
}

pub(crate) fn dir_bytes_recursive(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let entry_path = entry.path();
        if let Ok(meta) = entry.metadata() {
            if meta.is_dir() {
                total += dir_bytes_recursive(&entry_path);
            } else {
                total += meta.len();
            }
        }
    }
    total
}

pub(crate) fn sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

pub(crate) fn slice_bytes(data: &[u8], offset: u64, len: u64) -> Vec<u8> {
    if len == 0 {
        return Vec::new();
    }
    let Ok(start) = usize::try_from(offset) else {
        return Vec::new();
    };
    if start >= data.len() {
        return Vec::new();
    }
    let length = usize::try_from(len).unwrap_or(usize::MAX);
    let end = data.len().min(start.saturating_add(length));
    data[start..end].to_vec()
}

pub(crate) fn resolve_line_window(
    total_lines: usize,
    offset: i64,
    limit: usize,
) -> Option<(usize, usize)> {
    if total_lines == 0 || limit == 0 {
        return None;
    }
    let first = match offset.cmp(&0) {
        std::cmp::Ordering::Equal => 1,
        std::cmp::Ordering::Greater => {
            let first = usize::try_from(offset).unwrap_or(usize::MAX);
            if first > total_lines {
                return None;
            }
            first
        }
        std::cmp::Ordering::Less => {
            let back = usize::try_from(offset.unsigned_abs()).unwrap_or(usize::MAX);
            total_lines.saturating_sub(back) + 1
        }
    };
    let last = first
        .saturating_add(limit.saturating_sub(1))
        .min(total_lines);
    Some((first, last))
}

pub(crate) fn slice_lines_from_bytes(bytes: &[u8], offset: i64, limit: usize) -> LineWindow {
    let text = String::from_utf8_lossy(bytes);
    let all = text
        .split_terminator('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line))
        .collect::<Vec<_>>();
    let total_lines = all.len();
    let Some((first, last)) = resolve_line_window(total_lines, offset, limit) else {
        return LineWindow {
            total_lines,
            first_line: 0,
            lines: Vec::new(),
        };
    };
    let lines = all[first - 1..last]
        .iter()
        .map(|line| String::from(*line))
        .collect::<Vec<_>>();
    LineWindow {
        total_lines,
        first_line: first,
        lines,
    }
}

pub(crate) fn signed(value: u64) -> StoreResult<i64> {
    i64::try_from(value)
        .map_err(|_| StoreError::Corrupt(format!("integer out of sqlite i64 range: {value}")))
}

pub(crate) fn unsigned(value: i64) -> StoreResult<u64> {
    u64::try_from(value)
        .map_err(|_| StoreError::Corrupt(format!("expected non-negative integer, found {value}")))
}

pub(crate) fn build_root_entries(
    history_size: Option<u64>,
    has_subagents: bool,
    has_archived: bool,
) -> Vec<VirtualEntry> {
    let mut entries = Vec::new();
    if let Some(size) = history_size {
        entries.push(VirtualEntry {
            name: String::from("history.jsonl"),
            stat: VirtualStat {
                kind: crate::model::EntryKind::File,
                size,
            },
            description: Some(String::from("Main agent conversation transcript")),
        });
    }
    if has_subagents {
        entries.push(VirtualEntry {
            name: String::from("subagent"),
            stat: VirtualStat {
                kind: crate::model::EntryKind::Directory,
                size: 0,
            },
            description: Some(String::from("Child sub-agent conversation transcripts")),
        });
    }
    if has_archived {
        entries.push(VirtualEntry {
            name: String::from("archived"),
            stat: VirtualStat {
                kind: crate::model::EntryKind::Directory,
                size: 0,
            },
            description: Some(String::from("Offloaded tool outputs and archived segments")),
        });
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    entries
}
