use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};

use crate::backends::common::{
    BASE_SCHEMA, insert_record, list_archived_files, list_streams_root, list_streams_subagents,
    read_archived_range, replay_all_records, replay_task_records, stat_archived_file,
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

const TIERED_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS streams (
    stream_id   TEXT    PRIMARY KEY,
    total_bytes INTEGER NOT NULL,
    line_count  INTEGER NOT NULL,
    chunk_count INTEGER NOT NULL,
    tail_bytes  INTEGER NOT NULL,
    tail_lines  INTEGER NOT NULL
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

CREATE UNIQUE INDEX IF NOT EXISTS idx_tiered_chunks_chunk_idx
    ON jsonl_chunks (stream_id, chunk_idx);

CREATE INDEX IF NOT EXISTS idx_tiered_chunks_byte_end
    ON jsonl_chunks (stream_id, byte_end);

CREATE INDEX IF NOT EXISTS idx_tiered_chunks_line_end
    ON jsonl_chunks (stream_id, line_end);

CREATE TABLE IF NOT EXISTS jsonl_tail (
    stream_id   TEXT    NOT NULL,
    line_no     INTEGER NOT NULL,
    byte_offset INTEGER NOT NULL,
    byte_end    INTEGER NOT NULL,
    content     TEXT    NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tiered_tail_line_no
    ON jsonl_tail (stream_id, line_no);

CREATE INDEX IF NOT EXISTS idx_tiered_tail_byte_end
    ON jsonl_tail (stream_id, byte_end);
";

#[derive(Clone, Copy)]
struct TieredStreamState {
    total_bytes: u64,
    line_count: u64,
    chunk_count: u64,
    tail_bytes: u64,
    tail_lines: u64,
}

struct NewChunk<'a> {
    stream_id: &'a str,
    chunk_idx: u64,
    byte_offset: u64,
    byte_end: u64,
    line_start: u64,
    line_end: u64,
    data: Vec<u8>,
}

type PendingTailRows = Vec<(u64, u64, u64, String)>;

pub struct TieredChunksStore {
    _database: turso::Database,
    conn: turso::Connection,
    db_path: PathBuf,
}

impl TieredChunksStore {
    pub async fn open(root_dir: &Path, ulid: &str) -> StoreResult<Self> {
        let db_path = root_dir.join(format!("{ulid}.agent.sq"));
        let (database, conn) = open_turso(&db_path).await?;
        conn.execute_batch(BASE_SCHEMA).await?;
        conn.execute_batch(TIERED_SCHEMA).await?;
        Ok(Self {
            _database: database,
            conn,
            db_path,
        })
    }

    async fn load_stream_state(&self, stream_id: &str) -> StoreResult<Option<TieredStreamState>> {
        let mut rows = self
            .conn
            .query(
                "SELECT total_bytes, line_count, chunk_count, tail_bytes, tail_lines \
                 FROM streams WHERE stream_id = ?1",
                (stream_id,),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        Ok(Some(TieredStreamState {
            total_bytes: unsigned(row.get::<i64>(0)?)?,
            line_count: unsigned(row.get::<i64>(1)?)?,
            chunk_count: unsigned(row.get::<i64>(2)?)?,
            tail_bytes: unsigned(row.get::<i64>(3)?)?,
            tail_lines: unsigned(row.get::<i64>(4)?)?,
        }))
    }

    async fn upsert_stream(&self, stream_id: &str, state: TieredStreamState) -> StoreResult<()> {
        self.conn
            .execute(
                "INSERT OR REPLACE INTO streams \
                 (stream_id, total_bytes, line_count, chunk_count, tail_bytes, tail_lines) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                (
                    stream_id,
                    signed(state.total_bytes)?,
                    signed(state.line_count)?,
                    signed(state.chunk_count)?,
                    signed(state.tail_bytes)?,
                    signed(state.tail_lines)?,
                ),
            )
            .await?;
        Ok(())
    }

    async fn insert_chunk(&self, chunk: NewChunk<'_>) -> StoreResult<()> {
        self.conn
            .execute(
                "INSERT INTO jsonl_chunks \
                 (stream_id, chunk_idx, byte_offset, byte_end, line_start, line_end, data) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                (
                    chunk.stream_id,
                    signed(chunk.chunk_idx)?,
                    signed(chunk.byte_offset)?,
                    signed(chunk.byte_end)?,
                    signed(chunk.line_start)?,
                    signed(chunk.line_end)?,
                    chunk.data,
                ),
            )
            .await?;
        Ok(())
    }

    async fn load_or_init_batch_stream(
        &self,
        stream_id: &str,
    ) -> StoreResult<(TieredStreamState, PendingTailRows)> {
        let state = self
            .load_stream_state(stream_id)
            .await?
            .unwrap_or(TieredStreamState {
                total_bytes: 0,
                line_count: 0,
                chunk_count: 0,
                tail_bytes: 0,
                tail_lines: 0,
            });
        let mut pending = Vec::new();
        if state.tail_lines > 0 {
            let mut rows = self
                .conn
                .query(
                    "SELECT line_no, byte_offset, byte_end, content \
                     FROM jsonl_tail INDEXED BY idx_tiered_tail_line_no \
                     WHERE stream_id = ?1 ORDER BY line_no",
                    (stream_id,),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                pending.push((
                    unsigned(row.get::<i64>(0)?)?,
                    unsigned(row.get::<i64>(1)?)?,
                    unsigned(row.get::<i64>(2)?)?,
                    row.get::<String>(3)?,
                ));
            }
            self.clear_tail(stream_id).await?;
        }
        Ok((state, pending))
    }

    async fn flush_batch_chunk(
        &self,
        stream_id: &str,
        state: &mut TieredStreamState,
        pending: &mut PendingTailRows,
    ) -> StoreResult<()> {
        let chunk_offset = pending.first().map_or(0, |row| row.1);
        let chunk_end = pending.last().map_or(0, |row| row.2);
        let line_start = pending.first().map_or(0, |row| row.0);
        let line_end = pending.last().map_or(0, |row| row.0);
        let mut data = Vec::with_capacity(usize::try_from(chunk_end - chunk_offset).unwrap_or(0));
        for (_, _, _, content) in pending.drain(..) {
            data.extend_from_slice(content.as_bytes());
        }
        self.insert_chunk(NewChunk {
            stream_id,
            chunk_idx: state.chunk_count,
            byte_offset: chunk_offset,
            byte_end: chunk_end,
            line_start,
            line_end,
            data,
        })
        .await?;
        state.chunk_count += 1;
        state.tail_bytes = 0;
        state.tail_lines = 0;
        Ok(())
    }

    async fn insert_tail_row(
        &self,
        stream_id: &str,
        line_no: u64,
        byte_offset: u64,
        byte_end: u64,
        content: &str,
    ) -> StoreResult<()> {
        self.conn
            .execute(
                "INSERT INTO jsonl_tail (stream_id, line_no, byte_offset, byte_end, content) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                (
                    stream_id,
                    signed(line_no)?,
                    signed(byte_offset)?,
                    signed(byte_end)?,
                    content,
                ),
            )
            .await?;
        Ok(())
    }

    async fn collect_tail_bytes(&self, stream_id: &str) -> StoreResult<Vec<u8>> {
        let mut rows = self
            .conn
            .query(
                "SELECT content FROM jsonl_tail INDEXED BY idx_tiered_tail_line_no \
                 WHERE stream_id = ?1 ORDER BY line_no",
                (stream_id,),
            )
            .await?;
        let mut buf = Vec::with_capacity(CHUNK_TARGET_BYTES);
        while let Some(row) = rows.next().await? {
            let content = row.get::<String>(0)?;
            buf.extend_from_slice(content.as_bytes());
        }
        Ok(buf)
    }

    async fn clear_tail(&self, stream_id: &str) -> StoreResult<()> {
        self.conn
            .execute("DELETE FROM jsonl_tail WHERE stream_id = ?1", (stream_id,))
            .await?;
        Ok(())
    }
}

impl fmt::Debug for TieredChunksStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TieredChunksStore")
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl AgentStore for TieredChunksStore {
    fn kind(&self) -> BackendKind {
        BackendKind::TieredChunks
    }

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let projected = project_jsonl_line(record);
            if let Some(line) = projected {
                self.conn.execute("BEGIN", ()).await?;
                let result = async {
                    insert_record(&self.conn, record).await?;
                    let mut state = self.load_stream_state(&record.task_id).await?.unwrap_or(
                        TieredStreamState {
                            total_bytes: 0,
                            line_count: 0,
                            chunk_count: 0,
                            tail_bytes: 0,
                            tail_lines: 0,
                        },
                    );
                    let line_len = u64::try_from(line.len()).unwrap_or(0);
                    let next_line = state.line_count + 1;
                    let next_total = state.total_bytes + line_len;
                    let target = u64::try_from(CHUNK_TARGET_BYTES).unwrap_or(u64::MAX);

                    if state.tail_bytes + line_len >= target {
                        let cold_bytes = state.total_bytes - state.tail_bytes;
                        let cold_lines = state.line_count - state.tail_lines;
                        let mut data = if state.tail_lines > 0 {
                            self.collect_tail_bytes(&record.task_id).await?
                        } else {
                            Vec::with_capacity(line.len())
                        };
                        data.extend_from_slice(line.as_bytes());
                        self.insert_chunk(NewChunk {
                            stream_id: &record.task_id,
                            chunk_idx: state.chunk_count,
                            byte_offset: cold_bytes,
                            byte_end: next_total,
                            line_start: cold_lines + 1,
                            line_end: next_line,
                            data,
                        })
                        .await?;
                        if state.tail_lines > 0 {
                            self.clear_tail(&record.task_id).await?;
                        }
                        state.chunk_count += 1;
                        state.tail_bytes = 0;
                        state.tail_lines = 0;
                    } else {
                        self.insert_tail_row(
                            &record.task_id,
                            next_line,
                            state.total_bytes,
                            next_total,
                            &line,
                        )
                        .await?;
                        state.tail_bytes += line_len;
                        state.tail_lines += 1;
                    }

                    state.total_bytes = next_total;
                    state.line_count = next_line;
                    self.upsert_stream(&record.task_id, state).await?;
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
                let mut streams = HashMap::<String, (TieredStreamState, PendingTailRows)>::new();
                let target = u64::try_from(CHUNK_TARGET_BYTES).unwrap_or(u64::MAX);
                for record in records {
                    insert_record(&self.conn, record).await?;
                    let Some(line) = project_jsonl_line(record) else {
                        continue;
                    };
                    if !streams.contains_key(&record.task_id) {
                        let loaded = self.load_or_init_batch_stream(&record.task_id).await?;
                        streams.insert(record.task_id.clone(), loaded);
                    }
                    let Some((state, pending)) = streams.get_mut(&record.task_id) else {
                        continue;
                    };
                    let line_len = u64::try_from(line.len()).unwrap_or(0);
                    let next_line = state.line_count + 1;
                    let byte_offset = state.total_bytes;
                    let byte_end = byte_offset + line_len;
                    pending.push((next_line, byte_offset, byte_end, line));
                    state.total_bytes = byte_end;
                    state.line_count = next_line;
                    state.tail_bytes += line_len;
                    state.tail_lines += 1;

                    if state.tail_bytes >= target {
                        self.flush_batch_chunk(&record.task_id, state, pending)
                            .await?;
                    }
                }
                for (stream_id, (state, pending)) in streams {
                    for (line_no, byte_offset, byte_end, content) in pending {
                        self.insert_tail_row(&stream_id, line_no, byte_offset, byte_end, &content)
                            .await?;
                    }
                    self.upsert_stream(&stream_id, state).await?;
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
                    let Some(state) = self.load_stream_state(stream_id).await? else {
                        return Err(StoreError::NotFound(path.display_path()));
                    };
                    Ok(VirtualStat {
                        kind: EntryKind::File,
                        size: state.total_bytes,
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
                    let Some(state) = self.load_stream_state(stream_id).await? else {
                        return Err(StoreError::NotFound(path.display_path()));
                    };
                    if len == 0 || offset >= state.total_bytes {
                        return Ok(Vec::new());
                    }
                    let end_exclusive = offset.saturating_add(len).min(state.total_bytes);
                    let cold_bytes = state.total_bytes - state.tail_bytes;
                    let expected = usize::try_from(end_exclusive - offset).unwrap_or(0);
                    let mut out = Vec::with_capacity(expected);

                    if offset < cold_bytes {
                        let mut rows = self
                            .conn
                            .query(
                                "SELECT byte_offset, data FROM jsonl_chunks \
                                 INDEXED BY idx_tiered_chunks_byte_end \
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
                    }

                    if end_exclusive > cold_bytes {
                        let tail_start = offset.max(cold_bytes);
                        let mut rows = self
                            .conn
                            .query(
                                "SELECT byte_offset, content FROM jsonl_tail \
                                 INDEXED BY idx_tiered_tail_byte_end \
                                 WHERE stream_id = ?1 AND byte_end > ?2 \
                                 ORDER BY byte_end",
                                (stream_id, signed(tail_start)?),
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
                            let slice_start =
                                usize::try_from(offset.saturating_sub(row_offset)).unwrap_or(0);
                            let slice_end =
                                usize::try_from(end_exclusive.min(row_end) - row_offset)
                                    .unwrap_or(0);
                            if slice_start < slice_end {
                                out.extend_from_slice(&bytes[slice_start..slice_end]);
                            }
                            if row_end >= end_exclusive {
                                break;
                            }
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
                    let Some(state) = self.load_stream_state(stream_id).await? else {
                        return Err(StoreError::NotFound(path.display_path()));
                    };
                    let total_lines = usize::try_from(state.line_count).unwrap_or(usize::MAX);
                    let Some((first, last)) = resolve_line_window(total_lines, offset, limit)
                    else {
                        return Ok(LineWindow {
                            total_lines,
                            first_line: 0,
                            lines: Vec::new(),
                        });
                    };
                    let cold_lines =
                        usize::try_from(state.line_count - state.tail_lines).unwrap_or(0);
                    let mut lines = Vec::with_capacity(last - first + 1);

                    if first <= cold_lines {
                        let mut rows = self
                            .conn
                            .query(
                                "SELECT line_start, data FROM jsonl_chunks \
                                 INDEXED BY idx_tiered_chunks_line_end \
                                 WHERE stream_id = ?1 AND line_end >= ?2 \
                                 ORDER BY line_end",
                                (stream_id, signed(u64::try_from(first).unwrap_or(0))?),
                            )
                            .await?;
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
                                    lines.push(String::from(
                                        line.strip_suffix('\r').unwrap_or(line),
                                    ));
                                }
                            }
                        }
                    }

                    if last > cold_lines {
                        let tail_first = first.max(cold_lines + 1);
                        let mut rows = self
                            .conn
                            .query(
                                "SELECT content FROM jsonl_tail \
                                 INDEXED BY idx_tiered_tail_line_no \
                                 WHERE stream_id = ?1 AND line_no >= ?2 AND line_no <= ?3 \
                                 ORDER BY line_no",
                                (
                                    stream_id,
                                    signed(u64::try_from(tail_first).unwrap_or(0))?,
                                    signed(u64::try_from(last).unwrap_or(0))?,
                                ),
                            )
                            .await?;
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
