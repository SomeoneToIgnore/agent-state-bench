use serde_json::Value;

use crate::error::{StoreError, StoreResult};
use crate::model::{AgentRecord, EntryKind, MAIN_TASK_ID, RecordKind, VirtualEntry, VirtualStat};
use crate::store::{build_root_entries, signed, slice_bytes, unsigned};

pub(crate) const BASE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS records (
    seq          INTEGER PRIMARY KEY,
    task_id      TEXT    NOT NULL,
    task_seq     INTEGER NOT NULL,
    timestamp_ms INTEGER NOT NULL,
    kind         TEXT    NOT NULL,
    payload      TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_records_task_seq
    ON records (task_id, seq);

CREATE TABLE IF NOT EXISTS archived_files (
    name     TEXT    PRIMARY KEY,
    byte_len INTEGER NOT NULL,
    content  BLOB    NOT NULL
);
";

pub(crate) async fn insert_record(
    conn: &turso::Connection,
    record: &AgentRecord,
) -> StoreResult<()> {
    let payload = serde_json::to_string(&record.payload)?;
    conn.execute(
        "INSERT INTO records (seq, task_id, task_seq, timestamp_ms, kind, payload) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        (
            signed(record.seq)?,
            record.task_id.as_str(),
            i64::from(record.task_seq),
            record.timestamp_ms,
            record.kind.as_str(),
            payload,
        ),
    )
    .await?;
    Ok(())
}

pub(crate) async fn replay_all_records(conn: &turso::Connection) -> StoreResult<Vec<AgentRecord>> {
    let mut rows = conn
        .query(
            "SELECT seq, task_id, task_seq, timestamp_ms, kind, payload \
             FROM records ORDER BY seq",
            (),
        )
        .await?;
    collect_records(&mut rows).await
}

pub(crate) async fn replay_task_records(
    conn: &turso::Connection,
    task_id: &str,
) -> StoreResult<Vec<AgentRecord>> {
    let mut rows = conn
        .query(
            "SELECT seq, task_id, task_seq, timestamp_ms, kind, payload \
             FROM records WHERE task_id = ?1 ORDER BY seq",
            (task_id,),
        )
        .await?;
    collect_records(&mut rows).await
}

pub(crate) async fn write_archived_file(
    conn: &turso::Connection,
    name: &str,
    content: &[u8],
) -> StoreResult<()> {
    let byte_len = signed(u64::try_from(content.len()).unwrap_or(u64::MAX))?;
    conn.execute(
        "INSERT OR REPLACE INTO archived_files (name, byte_len, content) VALUES (?1, ?2, ?3)",
        (name, byte_len, content.to_vec()),
    )
    .await?;
    Ok(())
}

pub(crate) async fn stat_archived_file(
    conn: &turso::Connection,
    name: &str,
) -> StoreResult<VirtualStat> {
    let mut rows = conn
        .query(
            "SELECT byte_len FROM archived_files WHERE name = ?1",
            (name,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(StoreError::NotFound(format!("archived/{name}")));
    };
    Ok(VirtualStat {
        kind: EntryKind::File,
        size: unsigned(row.get::<i64>(0)?)?,
    })
}

pub(crate) async fn list_archived_files(
    conn: &turso::Connection,
) -> StoreResult<Vec<VirtualEntry>> {
    let mut rows = conn
        .query(
            "SELECT name, byte_len FROM archived_files ORDER BY name",
            (),
        )
        .await?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next().await? {
        let name = row.get::<String>(0)?;
        let size = unsigned(row.get::<i64>(1)?)?;
        entries.push(VirtualEntry {
            name,
            stat: VirtualStat {
                kind: EntryKind::File,
                size,
            },
            description: None,
        });
    }
    Ok(entries)
}

pub(crate) async fn has_archived_files(conn: &turso::Connection) -> StoreResult<bool> {
    let mut rows = conn
        .query("SELECT 1 FROM archived_files LIMIT 1", ())
        .await?;
    Ok(rows.next().await?.is_some())
}

pub(crate) async fn read_archived_range(
    conn: &turso::Connection,
    name: &str,
    offset: u64,
    len: u64,
) -> StoreResult<Vec<u8>> {
    let mut rows = conn
        .query(
            "SELECT byte_len, content FROM archived_files WHERE name = ?1",
            (name,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(StoreError::NotFound(format!("archived/{name}")));
    };
    let byte_len = unsigned(row.get::<i64>(0)?)?;
    if len == 0 || offset >= byte_len {
        return Ok(Vec::new());
    }
    let content = row.get::<Vec<u8>>(1)?;
    Ok(slice_bytes(&content, offset, len))
}

pub(crate) async fn list_streams_root(conn: &turso::Connection) -> StoreResult<Vec<VirtualEntry>> {
    let mut rows = conn
        .query("SELECT stream_id, total_bytes FROM streams", ())
        .await?;
    let mut history_size = None;
    let mut has_subagents = false;
    while let Some(row) = rows.next().await? {
        let stream_id = row.get::<String>(0)?;
        let size = unsigned(row.get::<i64>(1)?)?;
        if stream_id == MAIN_TASK_ID {
            history_size = Some(size);
        } else {
            has_subagents = true;
        }
    }
    let has_archived = has_archived_files(conn).await?;
    Ok(build_root_entries(
        history_size,
        has_subagents,
        has_archived,
    ))
}

pub(crate) async fn list_streams_subagents(
    conn: &turso::Connection,
) -> StoreResult<Vec<VirtualEntry>> {
    let mut rows = conn
        .query(
            "SELECT stream_id, total_bytes FROM streams WHERE stream_id != ?1 ORDER BY stream_id",
            (MAIN_TASK_ID,),
        )
        .await?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next().await? {
        let task_id = row.get::<String>(0)?;
        let size = unsigned(row.get::<i64>(1)?)?;
        entries.push(VirtualEntry {
            name: format!("{task_id}.jsonl"),
            stat: VirtualStat {
                kind: EntryKind::File,
                size,
            },
            description: None,
        });
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(entries)
}

pub(crate) async fn stat_stream(
    conn: &turso::Connection,
    stream_id: &str,
) -> StoreResult<(u64, u64)> {
    let mut rows = conn
        .query(
            "SELECT total_bytes, line_count FROM streams WHERE stream_id = ?1",
            (stream_id,),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(StoreError::NotFound(String::from(stream_id)));
    };
    Ok((unsigned(row.get::<i64>(0)?)?, unsigned(row.get::<i64>(1)?)?))
}

pub(crate) fn decode_record_row(row: &turso::Row) -> StoreResult<AgentRecord> {
    let seq = unsigned(row.get::<i64>(0)?)?;
    let task_id = row.get::<String>(1)?;
    let task_seq_raw = row.get::<i64>(2)?;
    let task_seq = u32::try_from(task_seq_raw)
        .map_err(|_| StoreError::Corrupt(format!("invalid task_seq: {task_seq_raw}")))?;
    let timestamp_ms = row.get::<i64>(3)?;
    let kind_text = row.get::<String>(4)?;
    let kind = RecordKind::parse(&kind_text)
        .ok_or_else(|| StoreError::Corrupt(format!("unknown record kind: {kind_text:?}")))?;
    let payload_text = row.get::<String>(5)?;
    let payload = serde_json::from_str::<Value>(&payload_text)?;
    Ok(AgentRecord {
        seq,
        task_id,
        task_seq,
        timestamp_ms,
        kind,
        payload,
    })
}

async fn collect_records(rows: &mut turso::Rows) -> StoreResult<Vec<AgentRecord>> {
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(decode_record_row(&row)?);
    }
    Ok(out)
}
