use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

use crate::backends::common::{
    BASE_SCHEMA, decode_record_row, has_archived_files, insert_record, list_archived_files,
    read_archived_range, replay_all_records, replay_task_records, stat_archived_file,
    write_archived_file,
};
use crate::error::{StoreError, StoreResult};
use crate::model::{
    AgentRecord, DiskUsage, EntryKind, LineWindow, MAIN_TASK_ID, VirtualDir, VirtualEntry,
    VirtualPath, VirtualStat, project_jsonl_line,
};
use crate::store::{
    AgentStore, BackendKind, BoxFuture, build_root_entries, checkpoint_turso, open_turso,
    slice_bytes, slice_lines_from_bytes, turso_disk_usage,
};

pub struct RawRecordsStore {
    _database: turso::Database,
    conn: turso::Connection,
    db_path: PathBuf,
}

impl RawRecordsStore {
    pub async fn open(root_dir: &Path, ulid: &str) -> StoreResult<Self> {
        let db_path = root_dir.join(format!("{ulid}.agent.sq"));
        let (database, conn) = open_turso(&db_path).await?;
        conn.execute_batch(BASE_SCHEMA).await?;
        Ok(Self {
            _database: database,
            conn,
            db_path,
        })
    }

    async fn materialize_stream(&self, stream_id: &str) -> StoreResult<Option<Vec<u8>>> {
        let mut rows = self
            .conn
            .query(
                "SELECT seq, task_id, task_seq, timestamp_ms, kind, payload \
                 FROM records \
                 WHERE task_id = ?1 \
                 AND kind IN ('inbox_message', 'assistant_reply', 'assistant_tool_calls', 'tool_result') \
                 ORDER BY seq",
                (stream_id,),
            )
            .await?;
        let mut out = Vec::new();
        let mut found = false;
        while let Some(row) = rows.next().await? {
            let record = decode_record_row(&row)?;
            if let Some(line) = project_jsonl_line(&record) {
                found = true;
                out.extend_from_slice(line.as_bytes());
            }
        }
        Ok(found.then_some(out))
    }

    async fn stream_sizes(&self) -> StoreResult<BTreeMap<String, u64>> {
        let mut rows = self
            .conn
            .query(
                "SELECT seq, task_id, task_seq, timestamp_ms, kind, payload \
                 FROM records \
                 WHERE kind IN ('inbox_message', 'assistant_reply', 'assistant_tool_calls', 'tool_result') \
                 ORDER BY seq",
                (),
            )
            .await?;
        let mut sizes = BTreeMap::<String, u64>::new();
        while let Some(row) = rows.next().await? {
            let record = decode_record_row(&row)?;
            if let Some(line) = project_jsonl_line(&record) {
                let len = u64::try_from(line.len()).unwrap_or(0);
                *sizes.entry(record.task_id).or_insert(0) += len;
            }
        }
        Ok(sizes)
    }
}

impl fmt::Debug for RawRecordsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawRecordsStore")
            .field("db_path", &self.db_path)
            .finish_non_exhaustive()
    }
}

impl AgentStore for RawRecordsStore {
    fn kind(&self) -> BackendKind {
        BackendKind::RawRecords
    }

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move { insert_record(&self.conn, record).await })
    }

    fn append_batch<'a>(
        &'a mut self,
        records: &'a [AgentRecord],
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            self.conn.execute("BEGIN", ()).await?;
            for record in records {
                if let Err(err) = insert_record(&self.conn, record).await {
                    let _ = self.conn.execute("ROLLBACK", ()).await;
                    return Err(err);
                }
            }
            self.conn.execute("COMMIT", ()).await?;
            Ok(())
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
                VirtualDir::Root => {
                    let sizes = self.stream_sizes().await?;
                    let history_size = sizes.get(MAIN_TASK_ID).copied();
                    let has_subagents = sizes.keys().any(|key| key != MAIN_TASK_ID);
                    let has_archived = has_archived_files(&self.conn).await?;
                    Ok(build_root_entries(
                        history_size,
                        has_subagents,
                        has_archived,
                    ))
                }
                VirtualDir::Subagents => {
                    let sizes = self.stream_sizes().await?;
                    let mut entries = sizes
                        .into_iter()
                        .filter(|(task_id, _)| task_id != MAIN_TASK_ID)
                        .map(|(task_id, size)| VirtualEntry {
                            name: format!("{task_id}.jsonl"),
                            stat: VirtualStat {
                                kind: EntryKind::File,
                                size,
                            },
                            description: None,
                        })
                        .collect::<Vec<_>>();
                    entries.sort_by(|a, b| a.name.cmp(&b.name));
                    Ok(entries)
                }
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
                    let Some(bytes) = self.materialize_stream(stream_id).await? else {
                        return Err(StoreError::NotFound(path.display_path()));
                    };
                    Ok(VirtualStat {
                        kind: EntryKind::File,
                        size: u64::try_from(bytes.len()).unwrap_or(0),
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
                    let Some(bytes) = self.materialize_stream(stream_id).await? else {
                        return Err(StoreError::NotFound(path.display_path()));
                    };
                    Ok(slice_bytes(&bytes, offset, len))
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
            let bytes = self.read_range(path, 0, u64::MAX).await?;
            Ok(slice_lines_from_bytes(&bytes, offset, limit))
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
