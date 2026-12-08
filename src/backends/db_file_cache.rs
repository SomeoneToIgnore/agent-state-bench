use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::backends::common::{
    BASE_SCHEMA, insert_record, list_archived_files, list_streams_root, list_streams_subagents,
    read_archived_range, replay_all_records, replay_task_records, stat_archived_file, stat_stream,
    write_archived_file,
};
use crate::error::{StoreError, StoreResult, io_err};
use crate::model::{
    AgentRecord, DiskUsage, EntryKind, LineWindow, VirtualDir, VirtualEntry, VirtualPath,
    VirtualStat, project_jsonl_line,
};
use crate::store::{
    AgentStore, BackendKind, BoxFuture, checkpoint_turso, dir_bytes_recursive, file_len,
    open_turso, resolve_line_window, signed, slice_lines_from_bytes, turso_disk_usage, unsigned,
};

const CACHE_INDEX_SCHEMA: &str = "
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
    content     TEXT    NOT NULL,
    PRIMARY KEY (stream_id, line_no)
);
";

#[must_use]
pub fn cache_dir_for(root_dir: &Path, ulid: &str) -> PathBuf {
    root_dir.join(".cache").join(ulid)
}

pub struct DbFileCacheStore {
    _database: turso::Database,
    conn: turso::Connection,
    db_path: PathBuf,
    cache_dir: PathBuf,
}

impl DbFileCacheStore {
    pub async fn open(root_dir: &Path, ulid: &str) -> StoreResult<Self> {
        let db_path = root_dir.join(format!("{ulid}.agent.sq"));
        let cache_dir = cache_dir_for(root_dir, ulid);
        let (database, conn) = open_turso(&db_path).await?;
        conn.execute_batch(BASE_SCHEMA).await?;
        conn.execute_batch(CACHE_INDEX_SCHEMA).await?;
        Ok(Self {
            _database: database,
            conn,
            db_path,
            cache_dir,
        })
    }

    fn stream_cache_path(&self, stream_id: &str) -> PathBuf {
        self.cache_dir.join(format!("{stream_id}.jsonl"))
    }

    fn stream_meta_path(&self, stream_id: &str) -> PathBuf {
        self.cache_dir.join(format!("{stream_id}.meta"))
    }

    fn read_meta(&self, stream_id: &str) -> Option<(u64, u64)> {
        let bytes = fs::read(self.stream_meta_path(stream_id)).ok()?;
        if bytes.len() != 16 {
            return None;
        }
        let lines = u64::from_le_bytes(bytes[0..8].try_into().ok()?);
        let size = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
        Some((lines, size))
    }

    fn write_meta(&self, stream_id: &str, lines: u64, size: u64) -> StoreResult<()> {
        fs::create_dir_all(&self.cache_dir).map_err(|source| io_err(&self.cache_dir, source))?;
        let mut buf = [0u8; 16];
        buf[0..8].copy_from_slice(&lines.to_le_bytes());
        buf[8..16].copy_from_slice(&size.to_le_bytes());
        let path = self.stream_meta_path(stream_id);
        fs::write(&path, buf).map_err(|source| io_err(&path, source))
    }

    async fn ensure_cache_synced(
        &self,
        stream_id: &str,
        target_bytes: u64,
        target_lines: u64,
    ) -> StoreResult<PathBuf> {
        let cache_path = self.stream_cache_path(stream_id);
        let meta = self.read_meta(stream_id);
        let actual_len = file_len(&cache_path);

        if let Some((synced_lines, synced_bytes)) = meta
            && synced_lines == target_lines
            && synced_bytes == target_bytes
            && actual_len == target_bytes
        {
            return Ok(cache_path);
        }

        fs::create_dir_all(&self.cache_dir).map_err(|source| io_err(&self.cache_dir, source))?;

        if let Some((synced_lines, synced_bytes)) = meta
            && synced_lines < target_lines
            && synced_bytes <= target_bytes
            && actual_len == synced_bytes
        {
            let file = OpenOptions::new()
                .append(true)
                .open(&cache_path)
                .map_err(|source| io_err(&cache_path, source))?;
            let mut writer = BufWriter::new(file);
            let mut rows = self
                .conn
                .query(
                    "SELECT content FROM jsonl_lines \
                     WHERE stream_id = ?1 AND line_no > ?2 ORDER BY line_no",
                    (stream_id, signed(synced_lines)?),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let content = row.get::<String>(0)?;
                writer
                    .write_all(content.as_bytes())
                    .map_err(|source| io_err(&cache_path, source))?;
            }
            writer
                .flush()
                .map_err(|source| io_err(&cache_path, source))?;
            self.write_meta(stream_id, target_lines, target_bytes)?;
            return Ok(cache_path);
        }

        let file = File::create(&cache_path).map_err(|source| io_err(&cache_path, source))?;
        let mut writer = BufWriter::new(file);
        let mut rows = self
            .conn
            .query(
                "SELECT content FROM jsonl_lines WHERE stream_id = ?1 ORDER BY line_no",
                (stream_id,),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            let content = row.get::<String>(0)?;
            writer
                .write_all(content.as_bytes())
                .map_err(|source| io_err(&cache_path, source))?;
        }
        writer
            .flush()
            .map_err(|source| io_err(&cache_path, source))?;
        self.write_meta(stream_id, target_lines, target_bytes)?;
        Ok(cache_path)
    }

    fn append_to_hot_cache(
        &self,
        stream_id: &str,
        prev_lines: u64,
        prev_bytes: u64,
        next_lines: u64,
        next_bytes: u64,
        bytes: &[u8],
    ) -> StoreResult<()> {
        let cache_path = self.stream_cache_path(stream_id);
        let meta = self.read_meta(stream_id);
        let hot = match meta {
            Some((lines, size)) => {
                lines == prev_lines && size == prev_bytes && file_len(&cache_path) == prev_bytes
            }
            None => prev_lines == 0 && prev_bytes == 0,
        };
        if !hot {
            return Ok(());
        }
        fs::create_dir_all(&self.cache_dir).map_err(|source| io_err(&self.cache_dir, source))?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&cache_path)
            .map_err(|source| io_err(&cache_path, source))?;
        file.write_all(bytes)
            .map_err(|source| io_err(&cache_path, source))?;
        self.write_meta(stream_id, next_lines, next_bytes)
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

impl fmt::Debug for DbFileCacheStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DbFileCacheStore")
            .field("db_path", &self.db_path)
            .field("cache_dir", &self.cache_dir)
            .finish_non_exhaustive()
    }
}

impl AgentStore for DbFileCacheStore {
    fn kind(&self) -> BackendKind {
        BackendKind::DbFileCache
    }

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let projected = project_jsonl_line(record);
            if let Some(line) = projected {
                self.conn.execute("BEGIN", ()).await?;
                let prev = self.read_stream_state(&record.task_id).await?;
                let next_line = prev.1 + 1;
                let next_bytes = prev.0 + u64::try_from(line.len()).unwrap_or(0);
                let result = async {
                    insert_record(&self.conn, record).await?;
                    self.insert_jsonl_line(&record.task_id, next_line, prev.0, next_bytes, &line)
                        .await?;
                    self.upsert_stream(&record.task_id, next_bytes, next_line)
                        .await?;
                    Ok(())
                }
                .await;
                match result {
                    Ok(()) => {
                        self.conn.execute("COMMIT", ()).await?;
                        self.append_to_hot_cache(
                            &record.task_id,
                            prev.1,
                            prev.0,
                            next_line,
                            next_bytes,
                            line.as_bytes(),
                        )?;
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
            let mut initial = HashMap::<String, (u64, u64)>::new();
            let mut states = HashMap::<String, (u64, u64)>::new();
            let mut buffers = HashMap::<String, Vec<u8>>::new();
            let result = async {
                for record in records {
                    insert_record(&self.conn, record).await?;
                    let Some(line) = project_jsonl_line(record) else {
                        continue;
                    };
                    if !states.contains_key(&record.task_id) {
                        let loaded = self.read_stream_state(&record.task_id).await?;
                        initial.insert(record.task_id.clone(), loaded);
                        states.insert(record.task_id.clone(), loaded);
                    }
                    let Some(state) = states.get_mut(&record.task_id) else {
                        continue;
                    };
                    let byte_offset = state.0;
                    let line_no = state.1 + 1;
                    let byte_end = byte_offset + u64::try_from(line.len()).unwrap_or(0);
                    self.insert_jsonl_line(&record.task_id, line_no, byte_offset, byte_end, &line)
                        .await?;
                    buffers
                        .entry(record.task_id.clone())
                        .or_default()
                        .extend_from_slice(line.as_bytes());
                    *state = (byte_end, line_no);
                }
                for (stream_id, (total_bytes, line_count)) in &states {
                    self.upsert_stream(stream_id, *total_bytes, *line_count)
                        .await?;
                }
                Ok(())
            }
            .await;
            match result {
                Ok(()) => {
                    self.conn.execute("COMMIT", ()).await?;
                    for (stream_id, (next_bytes, next_lines)) in states {
                        let (prev_bytes, prev_lines) =
                            initial.get(&stream_id).copied().unwrap_or((0, 0));
                        if let Some(buf) = buffers.get(&stream_id) {
                            self.append_to_hot_cache(
                                &stream_id, prev_lines, prev_bytes, next_lines, next_bytes, buf,
                            )?;
                        }
                    }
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
                    let (total_bytes, line_count) = stat_stream(&self.conn, stream_id).await?;
                    if len == 0 || offset >= total_bytes {
                        return Ok(Vec::new());
                    }
                    let cache_path = self
                        .ensure_cache_synced(stream_id, total_bytes, line_count)
                        .await?;
                    let to_read = usize::try_from((total_bytes - offset).min(len)).unwrap_or(0);
                    let mut file =
                        File::open(&cache_path).map_err(|source| io_err(&cache_path, source))?;
                    file.seek(SeekFrom::Start(offset))
                        .map_err(|source| io_err(&cache_path, source))?;
                    let mut out = vec![0u8; to_read];
                    file.read_exact(&mut out)
                        .map_err(|source| io_err(&cache_path, source))?;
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
            let mut usage = turso_disk_usage(&self.db_path);
            usage.cache_bytes = dir_bytes_recursive(&self.cache_dir);
            Ok(usage)
        })
    }
}
