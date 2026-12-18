use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{StoreError, StoreResult, io_err};
use crate::model::{
    AgentRecord, DiskUsage, EntryKind, LineWindow, MAIN_TASK_ID, VirtualDir, VirtualEntry,
    VirtualPath, VirtualStat, project_jsonl_line,
};
use crate::store::{
    AgentStore, BackendKind, BoxFuture, build_root_entries, dir_bytes_recursive,
    slice_lines_from_bytes,
};

#[derive(Debug)]
pub struct RawFilesStore {
    agent_dir: PathBuf,
}

impl RawFilesStore {
    pub fn open(root_dir: &Path, ulid: &str) -> StoreResult<Self> {
        let agent_dir = root_dir.join(ulid);
        fs::create_dir_all(&agent_dir).map_err(|source| io_err(&agent_dir, source))?;
        Ok(Self { agent_dir })
    }

    fn replay_path(&self) -> PathBuf {
        self.agent_dir.join("replay.jsonl")
    }

    fn subagent_dir(&self) -> PathBuf {
        self.agent_dir.join("subagent")
    }

    fn archived_dir(&self) -> PathBuf {
        self.agent_dir.join("archived")
    }

    fn path_for(&self, virtual_path: &VirtualPath) -> PathBuf {
        match virtual_path {
            VirtualPath::History => self.agent_dir.join("history.jsonl"),
            VirtualPath::Subagent(task_id) => self.subagent_dir().join(format!("{task_id}.jsonl")),
            VirtualPath::Archived(name) => self.archived_dir().join(name),
        }
    }

    fn stream_path(&self, task_id: &str) -> PathBuf {
        if task_id == MAIN_TASK_ID {
            self.agent_dir.join("history.jsonl")
        } else {
            self.subagent_dir().join(format!("{task_id}.jsonl"))
        }
    }

    fn read_replay_filtered(&self, task_filter: Option<&str>) -> StoreResult<Vec<AgentRecord>> {
        let path = self.replay_path();
        if !path.exists() {
            return Ok(Vec::new());
        }
        let file = File::open(&path).map_err(|source| io_err(&path, source))?;
        let reader = BufReader::new(file);
        let mut records = Vec::new();
        for line in reader.lines() {
            let line = line.map_err(|source| io_err(&path, source))?;
            if line.is_empty() {
                continue;
            }
            let record = serde_json::from_str::<AgentRecord>(&line)?;
            if task_filter.is_none_or(|wanted| record.task_id == wanted) {
                records.push(record);
            }
        }
        Ok(records)
    }

    fn list_files_in(dir: &Path) -> StoreResult<Vec<VirtualEntry>> {
        if !dir.exists() {
            return Ok(Vec::new());
        }
        let mut entries = Vec::new();
        let read_dir = fs::read_dir(dir).map_err(|source| io_err(dir, source))?;
        for entry in read_dir {
            let entry = entry.map_err(|source| io_err(dir, source))?;
            let meta = entry
                .metadata()
                .map_err(|source| io_err(entry.path(), source))?;
            if meta.is_file() {
                let name = entry.file_name().to_string_lossy().into_owned();
                entries.push(VirtualEntry {
                    name,
                    stat: VirtualStat {
                        kind: EntryKind::File,
                        size: meta.len(),
                    },
                    description: None,
                });
            }
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }
}

impl AgentStore for RawFilesStore {
    fn kind(&self) -> BackendKind {
        BackendKind::RawFiles
    }

    fn append_record<'a>(&'a mut self, record: &'a AgentRecord) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let replay_path = self.replay_path();
            let mut replay = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&replay_path)
                .map_err(|source| io_err(&replay_path, source))?;
            let mut replay_line = serde_json::to_string(record)?;
            replay_line.push('\n');
            replay
                .write_all(replay_line.as_bytes())
                .map_err(|source| io_err(&replay_path, source))?;
            replay
                .flush()
                .map_err(|source| io_err(&replay_path, source))?;

            if let Some(line) = project_jsonl_line(record) {
                let stream_path = self.stream_path(&record.task_id);
                if let Some(parent) = stream_path.parent() {
                    fs::create_dir_all(parent).map_err(|source| io_err(parent, source))?;
                }
                let mut stream = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&stream_path)
                    .map_err(|source| io_err(&stream_path, source))?;
                stream
                    .write_all(line.as_bytes())
                    .map_err(|source| io_err(&stream_path, source))?;
                stream
                    .flush()
                    .map_err(|source| io_err(&stream_path, source))?;
            }
            Ok(())
        })
    }

    fn append_batch<'a>(
        &'a mut self,
        records: &'a [AgentRecord],
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let replay_path = self.replay_path();
            let replay_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&replay_path)
                .map_err(|source| io_err(&replay_path, source))?;
            let mut replay_writer = BufWriter::new(replay_file);
            let mut stream_buffers = HashMap::<String, Vec<u8>>::new();

            for record in records {
                let replay_line = serde_json::to_string(record)?;
                replay_writer
                    .write_all(replay_line.as_bytes())
                    .map_err(|source| io_err(&replay_path, source))?;
                replay_writer
                    .write_all(b"\n")
                    .map_err(|source| io_err(&replay_path, source))?;
                if let Some(line) = project_jsonl_line(record) {
                    stream_buffers
                        .entry(record.task_id.clone())
                        .or_default()
                        .extend_from_slice(line.as_bytes());
                }
            }
            replay_writer
                .flush()
                .map_err(|source| io_err(&replay_path, source))?;

            for (task_id, bytes) in stream_buffers {
                let stream_path = self.stream_path(&task_id);
                if let Some(parent) = stream_path.parent() {
                    fs::create_dir_all(parent).map_err(|source| io_err(parent, source))?;
                }
                let mut stream = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&stream_path)
                    .map_err(|source| io_err(&stream_path, source))?;
                stream
                    .write_all(&bytes)
                    .map_err(|source| io_err(&stream_path, source))?;
                stream
                    .flush()
                    .map_err(|source| io_err(&stream_path, source))?;
            }
            Ok(())
        })
    }

    fn write_archived<'a>(
        &'a mut self,
        name: &'a str,
        content: &'a [u8],
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let dir = self.archived_dir();
            fs::create_dir_all(&dir).map_err(|source| io_err(&dir, source))?;
            let path = dir.join(name);
            fs::write(&path, content).map_err(|source| io_err(&path, source))
        })
    }

    fn list(&self, dir: VirtualDir) -> BoxFuture<'_, StoreResult<Vec<VirtualEntry>>> {
        Box::pin(async move {
            match dir {
                VirtualDir::Root => {
                    let history_path = self.agent_dir.join("history.jsonl");
                    let history_size = fs::metadata(&history_path).ok().map(|meta| meta.len());
                    let has_subagents = !Self::list_files_in(&self.subagent_dir())?.is_empty();
                    let has_archived = !Self::list_files_in(&self.archived_dir())?.is_empty();
                    Ok(build_root_entries(
                        history_size,
                        has_subagents,
                        has_archived,
                    ))
                }
                VirtualDir::Subagents => Self::list_files_in(&self.subagent_dir()),
                VirtualDir::Archived => Self::list_files_in(&self.archived_dir()),
            }
        })
    }

    fn stat<'a>(&'a self, path: &'a VirtualPath) -> BoxFuture<'a, StoreResult<VirtualStat>> {
        Box::pin(async move {
            let os_path = self.path_for(path);
            let meta = fs::metadata(&os_path).map_err(|err| {
                if err.kind() == std::io::ErrorKind::NotFound {
                    StoreError::NotFound(path.display_path())
                } else {
                    io_err(&os_path, err)
                }
            })?;
            Ok(VirtualStat {
                kind: EntryKind::File,
                size: meta.len(),
            })
        })
    }

    fn read_range<'a>(
        &'a self,
        path: &'a VirtualPath,
        offset: u64,
        len: u64,
    ) -> BoxFuture<'a, StoreResult<Vec<u8>>> {
        Box::pin(async move {
            let os_path = self.path_for(path);
            let meta = fs::metadata(&os_path).map_err(|err| {
                if err.kind() == std::io::ErrorKind::NotFound {
                    StoreError::NotFound(path.display_path())
                } else {
                    io_err(&os_path, err)
                }
            })?;
            let size = meta.len();
            if len == 0 || offset >= size {
                return Ok(Vec::new());
            }
            let to_read = usize::try_from((size - offset).min(len)).unwrap_or(0);
            let mut file = File::open(&os_path).map_err(|source| io_err(&os_path, source))?;
            file.seek(SeekFrom::Start(offset))
                .map_err(|source| io_err(&os_path, source))?;
            let mut out = vec![0u8; to_read];
            file.read_exact(&mut out)
                .map_err(|source| io_err(&os_path, source))?;
            Ok(out)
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
        Box::pin(async move { self.read_replay_filtered(None) })
    }

    fn replay_task<'a>(&'a self, task_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<AgentRecord>>> {
        Box::pin(async move { self.read_replay_filtered(Some(task_id)) })
    }

    fn checkpoint_and_size(&mut self) -> BoxFuture<'_, StoreResult<DiskUsage>> {
        Box::pin(async move {
            Ok(DiskUsage {
                db_bytes: 0,
                wal_bytes: 0,
                cache_bytes: 0,
                raw_bytes: dir_bytes_recursive(&self.agent_dir),
            })
        })
    }
}
