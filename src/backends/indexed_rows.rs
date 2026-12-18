use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};

use crate::backends::common::{
    BASE_SCHEMA, insert_record, list_archived_files, list_streams_root, list_streams_subagents,
    read_archived_range, replay_all_records, replay_task_records, stat_archived_file, stat_stream,
    write_archived_file,
};
use crate::error::{StoreError, StoreResult};
use crate::model::{
    AgentRecord, DiskUsage, EntryKind, LineWindow, VirtualDir, VirtualEntry, VirtualPath,
    VirtualStat, project_jsonl_line,
};
use crate::store::{
    AgentStore, BackendKind, BoxFuture, checkpoint_turso, open_turso, resolve_line_window, signed,
    slice_lines_from_bytes, turso_disk_usage, unsigned,
};

const INDEXED_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS streams (
    stream_id   TEXT    PRIMARY KEY,
    total_bytes INTEGER NOT NULL,
    line_count  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS jsonl_lines (
    stream_id   TEXT    NOT NULL,
    line_no     INTEGER NOT NULL,
    byte_offset INTEGER NOT NULL,
    byte_end    INTEGER NOT NULL,
    content     TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jsonl_lines_line_no
    ON jsonl_lines (stream_id, line_no);

CREATE INDEX IF NOT EXISTS idx_jsonl_lines_byte_end
    ON jsonl_lines (stream_id, byte_end);
";

pub struct IndexedRowsStore {
    _database: turso::Database,
    conn: turso::Connection,
    db_path: PathBuf,
}

impl IndexedRowsStore {
    pub async fn open(root_dir: &Path, ulid: &str) -> StoreResult<Self> {
        let db_path = root_dir.join(format!("{ulid}.agent.sq"));
        let (database, conn) = open_turso(&db_path).await?;
        conn.execute_batch(BASE_SCHEMA).await?;
        conn.execute_batch(INDEXED_SCHEMA).await?;
        Ok(Self {
            _database: database,
            conn,
            db_path,
        })
    }

    async fn read_stream_state(&self, stream_id: &str) -> StoreResult<(u64, u64)> {
        let mut rows = self
            .conn
            .query(
                "SELECT total_bytes, line_count FROM streams WHERE stream_id = ?1",
                (stream_id,),
            )
            .await?;
        match rows.next().await? {
            Some(row) => Ok((unsigned(row.get::<i64>(0)?)?, unsigned(row.get::<i64>(1)?)?)),
            None => Ok((0, 0)),
        }
    }

    async fn insert_jsonl_line(
        &self,
        stream_id: &str,
        line_no: u64,
        byte_offset: u64,
        byte_end: u64,
        line: &str,
    ) -> StoreResult<()> {
        self.conn
            .execute(
                "INSERT INTO jsonl_lines (stream_id, line_no, byte_offset, byte_end, content) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                (
                    stream_id,
                    signed(line_no)?,
                    signed(byte_offset)?,
                    signed(byte_end)?,
                    line,
                ),
            )
            .await?;
        Ok(())
    }

    async fn upsert_stream(
        &self,
        stream_id: &str,
        total_bytes: u64,
        line_count: u64,
    ) -> StoreResult<()> {
        self.conn
            .execute(
                "INSERT OR REPLACE INTO streams (stream_id, total_bytes, line_count) \
                 VALUES (?1, ?2, ?3)",
                (stream_id, signed(total_bytes)?, signed(line_count)?),
            )
            .await?;
        Ok(())
    }
}

impl fmt::Debug for IndexedRowsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedRowsStore")
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl AgentStore for IndexedRowsStore {
    fn kind(&self) -> BackendKind {
        BackendKind::IndexedRows
    }

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let projected = project_jsonl_line(record);
            if let Some(line) = projected {
                self.conn.execute("BEGIN", ()).await?;
                let result = async {
                    insert_record(&self.conn, record).await?;
                    let (total_bytes, line_count) = self.read_stream_state(&record.task_id).await?;
                    let next_line = line_count + 1;
                    let next_end = total_bytes + u64::try_from(line.len()).unwrap_or(0);
                    self.insert_jsonl_line(&record.task_id, next_line, total_bytes, next_end, &line)
                        .await?;
                    self.upsert_stream(&record.task_id, next_end, next_line)
                        .await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        self.conn.execute("COMMIT", ()).await?;
                        Ok(())
                    }
                    Err(err) => {
                        let _ = self.conn.execute("ROLLBACK", ()).await;
                        Err(err)
                    }
                }
            } else {
                insert_record(&self.conn, record).await
            }
        })
    }

    fn append_batch<'a>(
        &'a mut self,
        records: &'a [AgentRecord],
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            self.conn.execute("BEGIN", ()).await?;
            let result = async {
                let mut states = HashMap::<String, (u64, u64)>::new();
                for record in records {
                    insert_record(&self.conn, record).await?;
                    if let Some(line) = project_jsonl_line(record) {
                        let state = if let Some(existing) = states.get_mut(&record.task_id) {
                            existing
                        } else {
                            let loaded = self.read_stream_state(&record.task_id).await?;
                            states.entry(record.task_id.clone()).or_insert(loaded)
                        };
                        let byte_offset = state.0;
                        let line_no = state.1 + 1;
                        let byte_end = byte_offset + u64::try_from(line.len()).unwrap_or(0);
                        self.insert_jsonl_line(
                            &record.task_id,
                            line_no,
                            byte_offset,
                            byte_end,
                            &line,
                        )
                        .await?;
                        *state = (byte_end, line_no);
                    }
                }
                for (stream_id, (total_bytes, line_count)) in states {
                    self.upsert_stream(&stream_id, total_bytes, line_count)
                        .await?;
                }
                Ok(())
            }
            .await;
            match result {
                Ok(()) => {
                    self.conn.execute("COMMIT", ()).await?;
                    Ok(())
                }
                Err(err) => {
                    let _ = self.conn.execute("ROLLBACK", ()).await;
                    Err(err)
                }
            }
        })
    }

    fn write_archived<'a>(
        &'a mut self,
        name: &'a str,
        content: &'a [u8],
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move { write_archived_file(&self.conn, name, content).await })
    }

    fn list(&self, dir: VirtualDir) -> BoxFuture<'_, StoreResult<Vec<VirtualEntry>>> {
        Box::pin(async move {
            match dir {
                VirtualDir::Root => list_streams_root(&self.conn).await,
                VirtualDir::Subagents => list_streams_subagents(&self.conn).await,
                VirtualDir::Archived => list_archived_files(&self.conn).await,
            }
        })
    }

    fn stat<'a>(&'a self, path: &'a VirtualPath) -> BoxFuture<'a, StoreResult<VirtualStat>> {
        Box::pin(async move {
            match path {
                VirtualPath::Archived(name) => stat_archived_file(&self.conn, name).await,
                VirtualPath::History | VirtualPath::Subagent(_) => {
                    let stream_id = path
                        .stream_id()
                        .ok_or_else(|| StoreError::NotFound(path.display_path()))?;
                    let (total_bytes, _) = stat_stream(&self.conn, stream_id).await?;
                    Ok(VirtualStat {
                        kind: EntryKind::File,
                        size: total_bytes,
                    })
                }
            }
        })
    }

    fn read_range<'a>(
        &'a self,
        path: &'a VirtualPath,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, StoreResult<Vec<u8>>> {
        Box::pin(async move {
            match path {
                VirtualPath::Archived(name) => {
                    read_archived_range(&self.conn, name, offset, len).await
                }
                VirtualPath::History | VirtualPath::Subagent(_) => {
                    let stream_id = path
                        .stream_id()
                        .ok_or_else(|| StoreError::NotFound(path.display_path()))?;
                    let (total_bytes, _) = stat_stream(&self.conn, stream_id).await?;
                    if len == 0 || offset >= total_bytes {
                        return Ok(Vec::new());
                    }
                    let end_exclusive = offset.saturating_add(len).min(total_bytes);
                    let expected = usize::try_from(end_exclusive - offset).unwrap_or(0);
                    let mut out = Vec::with_capacity(expected);
                    let mut rows = self
                        .conn
                        .query(
                            "SELECT byte_offset, content FROM jsonl_lines \
                             INDEXED BY idx_jsonl_lines_byte_end \
                             WHERE stream_id = ?1 AND byte_end > ?2 \
                             ORDER BY byte_end",
                            (stream_id, signed(offset)?),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let row_offset = unsigned(row.get::<i64>(0)?)?;
                        if row_offset >= end_exclusive {
                            break;
                        }
                        let content = row.get::<String>(1)?;
                        let bytes = content.as_bytes();
                        let row_end = row_offset + u64::try_from(bytes.len()).unwrap_or(0);
                        let slice_start = usize::try_from(offset.saturating_sub(row_offset)).unwrap_or(0);
                        let slice_end =
                            usize::try_from(end_exclusive.min(row_end) - row_offset).unwrap_or(0);
                        if slice_start < slice_end {
                            out.extend_from_slice(&bytes[slice_start..slice_end]);
                        }
                        if row_end >= end_exclusive {
                            break;
                        }
                    }
                    Ok(out)
                }
            }
        })
    }

    fn read_lines<'a>(
        &'a self,
        path: &'a VirtualPath,
        offset: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<LineWindow>> {
        Box::pin(async move {
            match path {
                VirtualPath::Archived(name) => {
                    let bytes = read_archived_range(&self.conn, name, 0, u64::MAX).await?;
                    Ok(slice_lines_from_bytes(&bytes, offset, limit))
                }
                VirtualPath::History | VirtualPath::Subagent(_) => {
                    let stream_id = path
                        .stream_id()
                        .ok_or_else(|| StoreError::NotFound(path.display_path()))?;
                    let (_, line_count) = stat_stream(&self.conn, stream_id).await?;
                    let total_lines = usize::try_from(line_count).unwrap_or(usize::MAX);
                    let Some((first, last)) = resolve_line_window(total_lines, offset, limit)
                    else {
                        return Ok(LineWindow {
                            total_lines,
                            first_line: 0,
                            lines: Vec::new(),
                        });
                    };
                    let mut rows = self
                        .conn
                        .query(
                            "SELECT content FROM jsonl_lines \
                             INDEXED BY idx_jsonl_lines_line_no \
                             WHERE stream_id = ?1 AND line_no >= ?2 AND line_no <= ?3 \
                             ORDER BY line_no",
                            (
                                stream_id,
                                signed(u64::try_from(first).unwrap_or(0))?,
                                signed(u64::try_from(last).unwrap_or(0))?,
                            ),
                        )
                        .await?;
                    let mut lines = Vec::with_capacity(last - first + 1);
                    while let Some(row) = rows.next().await? {
                        let mut line = row.get::<String>(0)?;
                        if line.ends_with('\n') {
                            line.pop();
                        }
                        if line.ends_with('\r') {
                            line.pop();
                        }
                        lines.push(line);
                    }
                    Ok(LineWindow {
                        total_lines,
                        first_line: first,
                        lines,
                    })
                }
            }
        })
    }

    fn replay_all(&self) -> BoxFuture<'_, StoreResult<Vec<AgentRecord>>> {
        Box::pin(async move { replay_all_records(&self.conn).await })
    }

    fn replay_task<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<AgentRecord>>> {
        Box::pin(async move { replay_task_records(&self.conn, task_id).await })
    }

    fn checkpoint_and_size(&mut self) -> BoxFuture<'_, StoreResult<DiskUsage>> {
        Box::pin(async move {
            checkpoint_turso(&self.conn).await?;
            Ok(turso_disk_usage(&self.db_path))
        })
    }
}
