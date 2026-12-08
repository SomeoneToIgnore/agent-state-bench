use std::path::Path;
use std::time::{Duration, Instant};

use crate::error::StoreResult;
use crate::model::{AgentRecord, project_jsonl_line};
use crate::store::{checkpoint_turso, open_turso, turso_disk_usage};

const SINGLE_BLOB_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS single_blob (
    stream_id TEXT PRIMARY KEY,
    data      TEXT NOT NULL
);
";

#[derive(Debug, Clone)]
pub struct SingleBlobProbeReport {
    pub lines_appended: usize,
    pub total_bytes: usize,
    pub first_100_avg_us: f64,
    pub last_100_avg_us: f64,
    pub total_elapsed: Duration,
    pub disk_bytes_after_checkpoint: u64,
}

pub async fn run_single_blob_probe(
    root_dir: &Path,
    records: &[AgentRecord],
    max_lines: usize,
) -> StoreResult<SingleBlobProbeReport> {
    let db_path = root_dir.join("single-blob-probe.agent.sq");
    let (_database, conn) = open_turso(&db_path).await?;
    conn.execute_batch(SINGLE_BLOB_SCHEMA).await?;
    conn.execute(
        "INSERT INTO single_blob (stream_id, data) VALUES ('0', '')",
        (),
    )
    .await?;

    let lines = records
        .iter()
        .filter_map(project_jsonl_line)
        .take(max_lines)
        .collect::<Vec<_>>();

    let mut per_append_us = Vec::with_capacity(lines.len());
    let mut total_bytes = 0usize;
    let total_start = Instant::now();

    for line in &lines {
        let start = Instant::now();
        conn.execute(
            "UPDATE single_blob SET data = data || ?1 WHERE stream_id = '0'",
            (line.as_str(),),
        )
        .await?;
        per_append_us.push(start.elapsed().as_secs_f64() * 1_000_000.0);
        total_bytes += line.len();
    }

    let total_elapsed = total_start.elapsed();
    checkpoint_turso(&conn).await?;
    let usage = turso_disk_usage(&db_path);

    let sample = per_append_us.len().min(100);
    let first_100_avg_us = if sample == 0 {
        0.0
    } else {
        per_append_us[..sample].iter().sum::<f64>() / f64::from(u32::try_from(sample).unwrap_or(1))
    };
    let last_100_avg_us = if sample == 0 {
        0.0
    } else {
        per_append_us[per_append_us.len() - sample..]
            .iter()
            .sum::<f64>()
            / f64::from(u32::try_from(sample).unwrap_or(1))
    };

    Ok(SingleBlobProbeReport {
        lines_appended: lines.len(),
        total_bytes,
        first_100_avg_us,
        last_100_avg_us,
        total_elapsed,
        disk_bytes_after_checkpoint: usage.total_bytes(),
    })
}
