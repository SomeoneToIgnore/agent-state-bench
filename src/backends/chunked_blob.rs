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
    AgentStore, BackendKind, BoxFuture, CHUNK_TARGET_BYTES, checkpoint_turso, open_turso,
    resolve_line_window, signed, slice_lines_from_bytes, turso_disk_usage, unsigned,
};

const CHUNKED_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS streams (
    stream_id      TEXT    PRIMARY KEY,
    total_bytes    INTEGER NOT NULL,
    line_count     INTEGER NOT NULL,
    last_chunk_idx INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS jsonl_chunks (
    stream_id   TEXT    NOT NULL,
    chunk_idx   INTEGER NOT NULL,
    byte_offset INTEGER NOT NULL,
    byte_end    INTEGER NOT NULL,
    line_start  INTEGER NOT NULL,
    line_end    INTEGER NOT NULL,
    data        BLOB    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_jsonl_chunks_chunk_idx
    ON jsonl_chunks (stream_id, chunk_idx);

CREATE INDEX IF NOT EXISTS idx_jsonl_chunks_byte_end
    ON jsonl_chunks (stream_id, byte_end);

CREATE INDEX IF NOT EXISTS idx_jsonl_chunks_line_end
    ON jsonl_chunks (stream_id, line_end);
";

struct ChunkStreamState {
    total_bytes: u64,
    line_count: u64,
    last_chunk_idx: i64,
}

struct PendingChunk {
    chunk_idx: i64,
    byte_offset: u64,
    line_start: u64,
    line_end: u64,
    data: Vec<u8>,
    is_update: bool,
}

pub struct ChunkedBlobStore {
    _database: turso::Database,
    conn: turso::Connection,
    db_path: PathBuf,
}

impl ChunkedBlobStore {
    pub async fn open(root_dir: &Path, ulid: &str) -> StoreResult<Self> {
        let db_path = root_dir.join(format!("{ulid}.agent.sq"));
        let (database, conn) = open_turso(&db_path).await?;
        conn.execute_batch(BASE_SCHEMA).await?;
        conn.execute_batch(CHUNKED_SCHEMA).await?;
        Ok(Self {
            _database: database,
            conn,
            db_path,
        })
    }

    async fn load_stream_state(&self, stream_id: &str) -> StoreResult<ChunkStreamState> {
        let mut rows = self
            .conn
            .query(
                "SELECT total_bytes, line_count, last_chunk_idx FROM streams WHERE stream_id = ?1",
                (stream_id,),
            )
            .await?;
        match rows.next().await? {
            Some(row) => Ok(ChunkStreamState {
                total_bytes: unsigned(row.get::<i64>(0)?)?,
                line_count: unsigned(row.get::<i64>(1)?)?,
                last_chunk_idx: row.get::<i64>(2)?,
            }),
            None => Ok(ChunkStreamState {
                total_bytes: 0,
                line_count: 0,
                last_chunk_idx: -1,
            }),
        }
    }

    async fn load_tail_chunk(
        &self,
        stream_id: &str,
        chunk_idx: i64,
    ) -> StoreResult<Option<PendingChunk>> {
        if chunk_idx < 0 {
            return Ok(None);
        }
        let mut rows = self
            .conn
            .query(
                "SELECT byte_offset, line_start, line_end, data FROM jsonl_chunks \
                 INDEXED BY idx_jsonl_chunks_chunk_idx \
                 WHERE stream_id = ?1 AND chunk_idx = ?2",
                (stream_id, chunk_idx),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        Ok(Some(PendingChunk {
            chunk_idx,
            byte_offset: unsigned(row.get::<i64>(0)?)?,
            line_start: unsigned(row.get::<i64>(1)?)?,
            line_end: unsigned(row.get::<i64>(2)?)?,
            data: row.get::<Vec<u8>>(3)?,
            is_update: true,
        }))
    }

    async fn flush_chunk(&self, stream_id: &str, chunk: &PendingChunk) -> StoreResult<()> {
        let byte_end = chunk.byte_offset + u64::try_from(chunk.data.len()).unwrap_or(0);
        if chunk.is_update {
            self.conn
                .execute(
                    "UPDATE jsonl_chunks SET byte_end = ?3, line_end = ?4, data = ?5 \
                     WHERE stream_id = ?1 AND chunk_idx = ?2",
                    (
                        stream_id,
                        chunk.chunk_idx,
                        signed(byte_end)?,
                        signed(chunk.line_end)?,
                        chunk.data.clone(),
                    ),
                )
                .await?;
        } else {
            self.conn
                .execute(
                    "INSERT INTO jsonl_chunks \
                     (stream_id, chunk_idx, byte_offset, byte_end, line_start, line_end, data) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    (
                        stream_id,
                        chunk.chunk_idx,
                        signed(chunk.byte_offset)?,
                        signed(byte_end)?,
                        signed(chunk.line_start)?,
                        signed(chunk.line_end)?,
                        chunk.data.clone(),
                    ),
                )
                .await?;
        }
        Ok(())
    }

    async fn upsert_stream(&self, stream_id: &str, state: &ChunkStreamState) -> StoreResult<()> {
        self.conn
            .execute(
                "INSERT OR REPLACE INTO streams \
                 (stream_id, total_bytes, line_count, last_chunk_idx) \
                 VALUES (?1, ?2, ?3, ?4)",
                (
                    stream_id,
                    signed(state.total_bytes)?,
                    signed(state.line_count)?,
                    state.last_chunk_idx,
                ),
            )
            .await?;
        Ok(())
    }
}

impl fmt::Debug for ChunkedBlobStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkedBlobStore")
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl AgentStore for ChunkedBlobStore {
    fn kind(&self) -> BackendKind {
        BackendKind::ChunkedBlob
    }

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let projected = project_jsonl_line(record);
            if let Some(line) = projected {
                self.conn.execute("BEGIN", ()).await?;
                let result = async {
                    insert_record(&self.conn, record).await?;
                    let mut state = self.load_stream_state(&record.task_id).await?;
                    let bytes = line.as_bytes();
                    let next_line = state.line_count + 1;
                    let tail = self
                        .load_tail_chunk(&record.task_id, state.last_chunk_idx)
                        .await?;
                    if let Some(mut chunk) = tail
                        && chunk.data.len() + bytes.len() <= CHUNK_TARGET_BYTES
                    {
                        chunk.data.extend_from_slice(bytes);
                        chunk.line_end = next_line;
                        self.flush_chunk(&record.task_id, &chunk).await?;
                    } else {
                        let new_idx = state.last_chunk_idx + 1;
                        let chunk = PendingChunk {
                            chunk_idx: new_idx,
                            byte_offset: state.total_bytes,
                            line_start: next_line,
                            line_end: next_line,
                            data: Vec::from(bytes),
                            is_update: false,
                        };
                        self.flush_chunk(&record.task_id, &chunk).await?;
                        state.last_chunk_idx = new_idx;
                    }
                    state.total_bytes += u64::try_from(bytes.len()).unwrap_or(0);
                    state.line_count = next_line;
                    self.upsert_stream(&record.task_id, &state).await?;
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
                let mut states = HashMap::<String, (ChunkStreamState, Option<PendingChunk>)>::new();
                for record in records {
                    insert_record(&self.conn, record).await?;
                    let Some(line) = project_jsonl_line(record) else {
                        continue;
                    };
                    if !states.contains_key(&record.task_id) {
                        let st = self.load_stream_state(&record.task_id).await?;
                        let tail = self
                            .load_tail_chunk(&record.task_id, st.last_chunk_idx)
                            .await?;
                        states.insert(record.task_id.clone(), (st, tail));
                    }
                    let Some((state, active)) = states.get_mut(&record.task_id) else {
                        continue;
                    };
                    let bytes = line.as_bytes();
                    let next_line = state.line_count + 1;
                    let fits = active
                        .as_ref()
                        .is_some_and(|chunk| chunk.data.len() + bytes.len() <= CHUNK_TARGET_BYTES);
                    if fits {
                        if let Some(chunk) = active.as_mut() {
                            chunk.data.extend_from_slice(bytes);
                            chunk.line_end = next_line;
                        }
                    } else {
                        if let Some(chunk) = active.take() {
                            self.flush_chunk(&record.task_id, &chunk).await?;
                        }
                        let new_idx = state.last_chunk_idx + 1;
                        state.last_chunk_idx = new_idx;
                        *active = Some(PendingChunk {
                            chunk_idx: new_idx,
                            byte_offset: state.total_bytes,
                            line_start: next_line,
                            line_end: next_line,
                            data: Vec::from(bytes),
                            is_update: false,
                        });
                    }
                    state.total_bytes += u64::try_from(bytes.len()).unwrap_or(0);
                    state.line_count = next_line;
                }
                for (stream_id, (state, active)) in states {
                    if let Some(chunk) = active {
                        self.flush_chunk(&stream_id, &chunk).await?;
                    }
                    self.upsert_stream(&stream_id, &state).await?;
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
                            "SELECT byte_offset, data FROM jsonl_chunks \
                             INDEXED BY idx_jsonl_chunks_byte_end \
                             WHERE stream_id = ?1 AND byte_end > ?2 \
                             ORDER BY byte_end",
                            (stream_id, signed(offset)?),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let chunk_offset = unsigned(row.get::<i64>(0)?)?;
                        if chunk_offset >= end_exclusive {
                            break;
                        }
                        let data = row.get::<Vec<u8>>(1)?;
                        let chunk_end = chunk_offset + u64::try_from(data.len()).unwrap_or(0);
                        let slice_start =
                            usize::try_from(offset.saturating_sub(chunk_offset)).unwrap_or(0);
                        let slice_end =
                            usize::try_from(end_exclusive.min(chunk_end) - chunk_offset)
                                .unwrap_or(0);
                        if slice_start < slice_end {
                            out.extend_from_slice(&data[slice_start..slice_end]);
                        }
                        if chunk_end >= end_exclusive {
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
                            "SELECT line_start, data FROM jsonl_chunks \
                             INDEXED BY idx_jsonl_chunks_line_end \
                             WHERE stream_id = ?1 AND line_end >= ?2 \
                             ORDER BY line_end",
                            (stream_id, signed(u64::try_from(first).unwrap_or(0))?),
                        )
                        .await?;
                    let mut lines = Vec::with_capacity(last - first + 1);
                    while let Some(row) = rows.next().await? {
                        let line_start = usize::try_from(unsigned(row.get::<i64>(0)?)?)
                            .unwrap_or(usize::MAX);
                        if line_start > last {
                            break;
                        }
                        let data = row.get::<Vec<u8>>(1)?;
                        let text = String::from_utf8_lossy(&data);
                        for (idx, line) in text.split_terminator('\n').enumerate() {
                            let line_no = line_start + idx;
                            if line_no > last {
                                break;
                            }
                            if line_no >= first {
                                lines.push(String::from(line.strip_suffix('\r').unwrap_or(line)));
                            }
                        }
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
