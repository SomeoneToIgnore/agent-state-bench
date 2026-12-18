use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use clap::ValueEnum;
use regex::Regex;
use serde_json::Value;

use crate::backends::db_file_cache::cache_dir_for;
use crate::backends::open_store;
use crate::backends::single_blob_probe::{SingleBlobProbeReport, run_single_blob_probe};
use crate::error::StoreResult;
use crate::model::{
    DiskUsage, GeneratedAgent, MAX_PLUGIN_READ_BYTES, VirtualDir, VirtualPath,
    generate_agent_workload, project_jsonl_line,
};
use crate::store::BackendKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BenchScale {
    Quick,
    Medium,
    Full,
}

#[derive(Debug, Clone, Copy)]
pub struct ScaleConfig {
    pub live_append_records: usize,
    pub single_stream_target_bytes: usize,
    pub workspace_agent_count: usize,
    pub workspace_agent_bytes: usize,
    pub workspace_subagents: usize,
    pub workspace_archived_per_agent: usize,
    pub single_blob_probe_lines: usize,
}

impl BenchScale {
    #[must_use]
    pub const fn config(self) -> ScaleConfig {
        match self {
            Self::Quick => ScaleConfig {
                live_append_records: 360,
                single_stream_target_bytes: 3 * 1024 * 1024,
                workspace_agent_count: 5,
                workspace_agent_bytes: 512 * 1024,
                workspace_subagents: 3,
                workspace_archived_per_agent: 2,
                single_blob_probe_lines: 400,
            },
            Self::Medium => ScaleConfig {
                live_append_records: 900,
                single_stream_target_bytes: 12 * 1024 * 1024,
                workspace_agent_count: 10,
                workspace_agent_bytes: 1_200 * 1024,
                workspace_subagents: 4,
                workspace_archived_per_agent: 3,
                single_blob_probe_lines: 600,
            },
            Self::Full => ScaleConfig {
                live_append_records: 1_200,
                single_stream_target_bytes: 48 * 1024 * 1024,
                workspace_agent_count: 20,
                workspace_agent_bytes: 2_500 * 1024,
                workspace_subagents: 4,
                workspace_archived_per_agent: 4,
                single_blob_probe_lines: 800,
            },
        }
    }
}

#[derive(Debug, Clone)]
pub struct BackendMetrics {
    pub kind: BackendKind,
    pub live_append_total: Duration,
    pub live_append_p50_us: f64,
    pub live_append_p95_us: f64,
    pub live_append_p99_us: f64,
    pub live_first_quarter_us: f64,
    pub live_last_quarter_us: f64,
    pub batch_ingest_big: Duration,
    pub big_stream_bytes: u64,
    pub big_stat_us: f64,
    pub big_read_16m_ms: f64,
    pub big_seek_head_us: f64,
    pub big_seek_mid_us: f64,
    pub big_seek_tail_64k_us: f64,
    pub big_lines_tail_10_us: f64,
    pub big_lines_mid_50_us: f64,
    pub big_replay_all_ms: f64,
    pub big_replay_subagent_ms: f64,
    pub big_disk_usage: DiskUsage,
    pub cache_rebuild_ms: Option<f64>,
    pub ws_cold_open_list_ms: f64,
    pub ws_grep_ms: f64,
    pub ws_grep_matches: usize,
    pub ws_jq_rank_ms: f64,
    pub ws_jq_lines: usize,
    pub ws_disk_usage: DiskUsage,
    pub interleaved_append_read_ms: f64,
}

#[derive(Debug, Clone)]
pub struct BenchmarkReport {
    pub scale: BenchScale,
    pub config: ScaleConfig,
    pub raw_big_jsonl_bytes: u64,
    pub raw_big_replay_bytes: u64,
    pub raw_ws_jsonl_bytes: u64,
    pub single_blob_probe: SingleBlobProbeReport,
    pub metrics: Vec<BackendMetrics>,
}

pub async fn run_benchmarks(
    work_dir: &Path,
    scale: BenchScale,
    backends: &[BackendKind],
) -> StoreResult<BenchmarkReport> {
    let config = scale.config();

    let live_agent = generate_agent_workload(1, config.live_append_records * 1_800, 3, 2);
    let live_records =
        &live_agent.records[..live_agent.records.len().min(config.live_append_records)];

    let big_agent = generate_agent_workload(100, config.single_stream_target_bytes, 4, 4);
    let raw_big_jsonl_bytes = jsonl_total_bytes(&big_agent);
    let raw_big_replay_bytes = replay_total_bytes(&big_agent);

    let mut workspace_agents = Vec::with_capacity(config.workspace_agent_count);
    let mut raw_ws_jsonl_bytes = 0u64;
    for idx in 0..config.workspace_agent_count {
        let agent = generate_agent_workload(
            u64::try_from(idx + 200).unwrap_or(200),
            config.workspace_agent_bytes,
            config.workspace_subagents,
            config.workspace_archived_per_agent,
        );
        raw_ws_jsonl_bytes += jsonl_total_bytes(&agent);
        workspace_agents.push(agent);
    }

    let probe_dir = work_dir.join("probe-single-blob");
    let single_blob_probe = run_single_blob_probe(
        &probe_dir,
        &big_agent.records,
        config.single_blob_probe_lines,
    )
    .await?;

    let mut metrics = Vec::with_capacity(backends.len());
    for &kind in backends {
        let result =
            benchmark_backend(work_dir, kind, live_records, &big_agent, &workspace_agents).await?;
        metrics.push(result);
    }

    Ok(BenchmarkReport {
        scale,
        config,
        raw_big_jsonl_bytes,
        raw_big_replay_bytes,
        raw_ws_jsonl_bytes,
        single_blob_probe,
        metrics,
    })
}

struct LiveBenchResult {
    live_append_total: Duration,
    live_append_p50_us: f64,
    live_append_p95_us: f64,
    live_append_p99_us: f64,
    live_first_quarter_us: f64,
    live_last_quarter_us: f64,
    interleaved_append_read_ms: f64,
}

struct BigBenchResult {
    batch_ingest_big: Duration,
    big_stream_bytes: u64,
    big_stat_us: f64,
    big_read_16m_ms: f64,
    big_seek_head_us: f64,
    big_seek_mid_us: f64,
    big_seek_tail_64k_us: f64,
    big_lines_tail_10_us: f64,
    big_lines_mid_50_us: f64,
    big_replay_all_ms: f64,
    big_replay_subagent_ms: f64,
    big_disk_usage: DiskUsage,
    cache_rebuild_ms: Option<f64>,
}

struct WorkspaceBenchResult {
    cold_open_list_ms: f64,
    grep_ms: f64,
    grep_matches: usize,
    jq_rank_ms: f64,
    jq_lines: usize,
    disk_usage: DiskUsage,
}

async fn benchmark_backend(
    work_dir: &Path,
    kind: BackendKind,
    live_records: &[crate::model::AgentRecord],
    big_agent: &GeneratedAgent,
    workspace_agents: &[GeneratedAgent],
) -> StoreResult<BackendMetrics> {
    let live = bench_live_and_interleaved(work_dir, kind, live_records).await?;
    let big = bench_big_stream(work_dir, kind, big_agent).await?;
    let ws = bench_workspace(work_dir, kind, workspace_agents).await?;

    Ok(BackendMetrics {
        kind,
        live_append_total: live.live_append_total,
        live_append_p50_us: live.live_append_p50_us,
        live_append_p95_us: live.live_append_p95_us,
        live_append_p99_us: live.live_append_p99_us,
        live_first_quarter_us: live.live_first_quarter_us,
        live_last_quarter_us: live.live_last_quarter_us,
        batch_ingest_big: big.batch_ingest_big,
        big_stream_bytes: big.big_stream_bytes,
        big_stat_us: big.big_stat_us,
        big_read_16m_ms: big.big_read_16m_ms,
        big_seek_head_us: big.big_seek_head_us,
        big_seek_mid_us: big.big_seek_mid_us,
        big_seek_tail_64k_us: big.big_seek_tail_64k_us,
        big_lines_tail_10_us: big.big_lines_tail_10_us,
        big_lines_mid_50_us: big.big_lines_mid_50_us,
        big_replay_all_ms: big.big_replay_all_ms,
        big_replay_subagent_ms: big.big_replay_subagent_ms,
        big_disk_usage: big.big_disk_usage,
        cache_rebuild_ms: big.cache_rebuild_ms,
        ws_cold_open_list_ms: ws.cold_open_list_ms,
        ws_grep_ms: ws.grep_ms,
        ws_grep_matches: ws.grep_matches,
        ws_jq_rank_ms: ws.jq_rank_ms,
        ws_jq_lines: ws.jq_lines,
        ws_disk_usage: ws.disk_usage,
        interleaved_append_read_ms: live.interleaved_append_read_ms,
    })
}

async fn bench_live_and_interleaved(
    work_dir: &Path,
    kind: BackendKind,
    live_records: &[crate::model::AgentRecord],
) -> StoreResult<LiveBenchResult> {
    let live_dir = work_dir.join(format!("bench-{kind}-live"));
    let mut live_store = open_store(kind, &live_dir, "01LIVE00000000000000000000").await?;
    let mut append_samples = Vec::with_capacity(live_records.len());
    let live_start = Instant::now();
    for record in live_records {
        let t0 = Instant::now();
        live_store.append_record(record).await?;
        append_samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let live_append_total = live_start.elapsed();
    let quarter = (append_samples.len() / 4).max(1);
    let live_first_quarter_us = mean(&append_samples[..quarter]);
    let live_last_quarter_us = mean(&append_samples[append_samples.len() - quarter..]);
    let mut sorted_samples = append_samples;
    sorted_samples.sort_by(f64::total_cmp);

    let interleaved_start = Instant::now();
    let reader = open_store(kind, &live_dir, "01LIVE00000000000000000000").await?;
    for step in 0..40usize {
        let template = &live_records[step % live_records.len()];
        let mut next = template.clone();
        next.seq = u64::try_from(live_records.len() + step).unwrap_or(0);
        next.task_seq = u32::try_from(10_000 + step).unwrap_or(0);
        live_store.append_record(&next).await?;
        let st = reader.stat(&VirtualPath::History).await?;
        let tail_off = st.size.saturating_sub(4_096);
        let _ = reader
            .read_range(&VirtualPath::History, tail_off, 4_096)
            .await?;
        let _ = reader.read_lines(&VirtualPath::History, -10, 10).await?;
    }
    let interleaved_append_read_ms = interleaved_start.elapsed().as_secs_f64() * 1_000.0;

    Ok(LiveBenchResult {
        live_append_total,
        live_append_p50_us: percentile(&sorted_samples, 0.50),
        live_append_p95_us: percentile(&sorted_samples, 0.95),
        live_append_p99_us: percentile(&sorted_samples, 0.99),
        live_first_quarter_us,
        live_last_quarter_us,
        interleaved_append_read_ms,
    })
}

async fn bench_big_stream(
    work_dir: &Path,
    kind: BackendKind,
    big_agent: &GeneratedAgent,
) -> StoreResult<BigBenchResult> {
    let big_dir = work_dir.join(format!("bench-{kind}-big"));
    let mut big_store = open_store(kind, &big_dir, &big_agent.ulid).await?;
    let ingest_start = Instant::now();
    big_store.append_batch(&big_agent.records).await?;
    for artifact in &big_agent.archived {
        big_store
            .write_archived(&artifact.name, &artifact.content)
            .await?;
    }
    let batch_ingest_big = ingest_start.elapsed();
    let big_disk_usage = big_store.checkpoint_and_size().await?;
    drop(big_store);

    let big_reader = open_store(kind, &big_dir, &big_agent.ulid).await?;
    let stat_iters = if kind == BackendKind::RawRecords {
        1
    } else {
        20
    };
    let stat_t0 = Instant::now();
    let mut big_stream_bytes = 0u64;
    for _ in 0..stat_iters {
        big_stream_bytes = big_reader.stat(&VirtualPath::History).await?.size;
    }
    let big_stat_us = (stat_t0.elapsed().as_secs_f64() * 1_000_000.0) / f64::from(stat_iters);

    let read_16m_iters = if kind == BackendKind::RawRecords {
        1
    } else {
        3
    };
    let read_16m_t0 = Instant::now();
    for _ in 0..read_16m_iters {
        let _ = big_reader
            .read_range(&VirtualPath::History, 0, MAX_PLUGIN_READ_BYTES)
            .await?;
    }
    let big_read_16m_ms =
        (read_16m_t0.elapsed().as_secs_f64() * 1_000.0) / f64::from(read_16m_iters);

    let seek_iters = if kind == BackendKind::RawRecords {
        1
    } else {
        20
    };
    let big_seek_head_us = measure_range(&*big_reader, 0, 4_096, seek_iters).await?;
    let big_seek_mid_us =
        measure_range(&*big_reader, big_stream_bytes / 2, 4_096, seek_iters).await?;
    let big_seek_tail_64k_us = measure_range(
        &*big_reader,
        big_stream_bytes.saturating_sub(65_536),
        65_536,
        seek_iters,
    )
    .await?;

    let line_iters = if kind == BackendKind::RawRecords || kind == BackendKind::RawFiles {
        1
    } else {
        20
    };
    let big_lines_tail_10_us = measure_lines(&*big_reader, -10, 10, line_iters).await?;
    let total_lines = big_reader
        .read_lines(&VirtualPath::History, 1, 1)
        .await?
        .total_lines;
    let mid_line = i64::try_from((total_lines / 2).max(1)).unwrap_or(1);
    let big_lines_mid_50_us = measure_lines(&*big_reader, mid_line, 50, line_iters).await?;

    let replay_all_t0 = Instant::now();
    let _ = big_reader.replay_all().await?;
    let big_replay_all_ms = replay_all_t0.elapsed().as_secs_f64() * 1_000.0;

    let replay_sub_t0 = Instant::now();
    let _ = big_reader.replay_task("0.1").await?;
    let big_replay_subagent_ms = replay_sub_t0.elapsed().as_secs_f64() * 1_000.0;

    let cache_rebuild_ms =
        measure_cache_rebuild(kind, &big_dir, &big_agent.ulid, &*big_reader).await?;

    Ok(BigBenchResult {
        batch_ingest_big,
        big_stream_bytes,
        big_stat_us,
        big_read_16m_ms,
        big_seek_head_us,
        big_seek_mid_us,
        big_seek_tail_64k_us,
        big_lines_tail_10_us,
        big_lines_mid_50_us,
        big_replay_all_ms,
        big_replay_subagent_ms,
        big_disk_usage,
        cache_rebuild_ms,
    })
}

async fn measure_cache_rebuild(
    kind: BackendKind,
    big_dir: &Path,
    ulid: &str,
    reader: &dyn crate::store::AgentStore,
) -> StoreResult<Option<f64>> {
    if kind != BackendKind::DbFileCache {
        return Ok(None);
    }
    let cache_dir = cache_dir_for(big_dir, ulid);
    if cache_dir.exists() {
        fs::remove_dir_all(&cache_dir)
            .map_err(|source| crate::error::io_err(&cache_dir, source))?;
    }
    let rebuild_t0 = Instant::now();
    let _ = reader.read_range(&VirtualPath::History, 0, 4_096).await?;
    Ok(Some(rebuild_t0.elapsed().as_secs_f64() * 1_000.0))
}

async fn measure_range(
    store: &dyn crate::store::AgentStore,
    offset: u64,
    len: u64,
    iters: u32,
) -> StoreResult<f64> {
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = store.read_range(&VirtualPath::History, offset, len).await?;
    }
    Ok((t0.elapsed().as_secs_f64() * 1_000_000.0) / f64::from(iters))
}

async fn measure_lines(
    store: &dyn crate::store::AgentStore,
    offset: i64,
    limit: usize,
    iters: u32,
) -> StoreResult<f64> {
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = store
            .read_lines(&VirtualPath::History, offset, limit)
            .await?;
    }
    Ok((t0.elapsed().as_secs_f64() * 1_000_000.0) / f64::from(iters))
}

async fn bench_workspace(
    work_dir: &Path,
    kind: BackendKind,
    workspace_agents: &[GeneratedAgent],
) -> StoreResult<WorkspaceBenchResult> {
    let ws_dir = work_dir.join(format!("bench-{kind}-ws"));
    let mut ws_disk_usage = DiskUsage::default();
    for agent in workspace_agents {
        let mut store = open_store(kind, &ws_dir, &agent.ulid).await?;
        store.append_batch(&agent.records).await?;
        for artifact in &agent.archived {
            store
                .write_archived(&artifact.name, &artifact.content)
                .await?;
        }
        let usage = store.checkpoint_and_size().await?;
        ws_disk_usage.db_bytes += usage.db_bytes;
        ws_disk_usage.wal_bytes += usage.wal_bytes;
        ws_disk_usage.cache_bytes += usage.cache_bytes;
        ws_disk_usage.raw_bytes += usage.raw_bytes;
    }

    let cold_list_t0 = Instant::now();
    let mut ws_handles = Vec::with_capacity(workspace_agents.len());
    for agent in workspace_agents {
        let store = open_store(kind, &ws_dir, &agent.ulid).await?;
        let _ = store.list(VirtualDir::Root).await?;
        let _ = store.list(VirtualDir::Subagents).await?;
        let _ = store.list(VirtualDir::Archived).await?;
        ws_handles.push(store);
    }
    let ws_cold_open_list_ms = cold_list_t0.elapsed().as_secs_f64() * 1_000.0;

    let needle_re = Regex::new(r"NEEDLE_(SESSION|ARCHIVE)_[0-9]+_[A-Z0-9_]+")
        .map_err(|err| crate::error::StoreError::Corrupt(err.to_string()))?;
    let grep_t0 = Instant::now();
    let mut ws_grep_matches = 0usize;
    for store in &ws_handles {
        let hist = store
            .read_range(&VirtualPath::History, 0, MAX_PLUGIN_READ_BYTES)
            .await?;
        ws_grep_matches += count_regex_lines(&needle_re, &hist);
        for entry in store.list(VirtualDir::Subagents).await? {
            if let Some(stem) = entry.name.strip_suffix(".jsonl") {
                let bytes = store
                    .read_range(
                        &VirtualPath::Subagent(String::from(stem)),
                        0,
                        MAX_PLUGIN_READ_BYTES,
                    )
                    .await?;
                ws_grep_matches += count_regex_lines(&needle_re, &bytes);
            }
        }
        for entry in store.list(VirtualDir::Archived).await? {
            let bytes = store
                .read_range(&VirtualPath::Archived(entry.name), 0, MAX_PLUGIN_READ_BYTES)
                .await?;
            ws_grep_matches += count_regex_lines(&needle_re, &bytes);
        }
    }
    let ws_grep_ms = grep_t0.elapsed().as_secs_f64() * 1_000.0;

    let jq_t0 = Instant::now();
    let mut ws_jq_lines = 0usize;
    for store in &ws_handles {
        let hist = store
            .read_range(&VirtualPath::History, 0, MAX_PLUGIN_READ_BYTES)
            .await?;
        let text = String::from_utf8_lossy(&hist);
        for line in text.split_terminator('\n') {
            if let Ok(val) = serde_json::from_str::<Value>(line)
                && val.get("kind").and_then(Value::as_str) == Some("tool_result")
            {
                ws_jq_lines += 1;
            }
        }
    }
    let ws_jq_rank_ms = jq_t0.elapsed().as_secs_f64() * 1_000.0;

    Ok(WorkspaceBenchResult {
        cold_open_list_ms: ws_cold_open_list_ms,
        grep_ms: ws_grep_ms,
        grep_matches: ws_grep_matches,
        jq_rank_ms: ws_jq_rank_ms,
        jq_lines: ws_jq_lines,
        disk_usage: ws_disk_usage,
    })
}

pub fn print_report(report: &BenchmarkReport) {
    println!(
        "\n=== Agent State DB <-> JSONL Storage Benchmark ({:?}) ===",
        report.scale
    );
    println!(
        "Single-stream corpus: raw JSONL = {:.2} MiB, raw full replay = {:.2} MiB",
        mib(report.raw_big_jsonl_bytes),
        mib(report.raw_big_replay_bytes),
    );
    println!(
        "Workspace corpus: {} agents, raw JSONL = {:.2} MiB (+ {} x 160 KiB archived/agent)",
        report.config.workspace_agent_count,
        mib(report.raw_ws_jsonl_bytes),
        report.config.workspace_archived_per_agent,
    );
    print_probe_section(&report.single_blob_probe);
    print_write_table(report);
    print_read_table(report);
    print_workspace_table(report);
}

fn print_probe_section(probe: &SingleBlobProbeReport) {
    println!("\n--- Diagnostic: Naive Single-Blob UPDATE (data = data || line) ---");
    let ratio = if probe.first_100_avg_us > 0.0 {
        probe.last_100_avg_us / probe.first_100_avg_us
    } else {
        0.0
    };
    println!(
        "lines={} total={:.2} MiB wall={:.1} ms | first-100 avg={:.0} us -> last-100 avg={:.0} us ({ratio:.1}x slowdown) | disk={:.2} MiB",
        probe.lines_appended,
        mib(u64::try_from(probe.total_bytes).unwrap_or(0)),
        probe.total_elapsed.as_secs_f64() * 1_000.0,
        probe.first_100_avg_us,
        probe.last_100_avg_us,
        mib(probe.disk_bytes_after_checkpoint),
    );
}

fn print_write_table(report: &BenchmarkReport) {
    println!(
        "\n--- 1. Live Append & Interleaved Read (n={} committed appends) ---",
        report.config.live_append_records
    );
    println!(
        "{:<14} {:>9} {:>9} {:>9} {:>9} {:>10} {:>10} {:>12} {:>10}",
        "backend",
        "total_ms",
        "p50_us",
        "p95_us",
        "p99_us",
        "q1_avg_us",
        "q4_avg_us",
        "interlv_ms",
        "ingest_ms"
    );
    for m in &report.metrics {
        println!(
            "{:<14} {:>9.1} {:>9.0} {:>9.0} {:>9.0} {:>10.0} {:>10.0} {:>12.1} {:>10.1}",
            m.kind.as_str(),
            m.live_append_total.as_secs_f64() * 1_000.0,
            m.live_append_p50_us,
            m.live_append_p95_us,
            m.live_append_p99_us,
            m.live_first_quarter_us,
            m.live_last_quarter_us,
            m.interleaved_append_read_ms,
            m.batch_ingest_big.as_secs_f64() * 1_000.0,
        );
    }
}

fn print_read_table(report: &BenchmarkReport) {
    let stream_mib = mib(report.metrics.first().map_or(0, |m| m.big_stream_bytes));
    println!("\n--- 2. Single-Stream Reads & Seeks (history.jsonl = {stream_mib:.2} MiB) ---");
    println!(
        "{:<14} {:>9} {:>10} {:>10} {:>10} {:>11} {:>11} {:>11} {:>11}",
        "backend",
        "stat_us",
        "read16M_ms",
        "head4K_us",
        "mid4K_us",
        "tail64K_us",
        "lines-10_us",
        "linesMid_us",
        "rebuild_ms"
    );
    for m in &report.metrics {
        let rebuild = m
            .cache_rebuild_ms
            .map_or_else(|| String::from("-"), |val| format!("{val:.1}"));
        println!(
            "{:<14} {:>9.1} {:>10.2} {:>10.1} {:>10.1} {:>11.1} {:>11.1} {:>11.1} {:>11}",
            m.kind.as_str(),
            m.big_stat_us,
            m.big_read_16m_ms,
            m.big_seek_head_us,
            m.big_seek_mid_us,
            m.big_seek_tail_64k_us,
            m.big_lines_tail_10_us,
            m.big_lines_mid_50_us,
            rebuild,
        );
    }
}

fn print_workspace_table(report: &BenchmarkReport) {
    println!("\n--- 3. Multi-Agent Workspace, Replay & Disk Footprint ---");
    println!(
        "{:<14} {:>11} {:>9} {:>9} {:>10} {:>10} {:>10} {:>8}",
        "backend",
        "coldList_ms",
        "grep_ms",
        "jq_ms",
        "repAll_ms",
        "repSub_ms",
        "bigDiskMB",
        "amp_vs_rep"
    );
    for m in &report.metrics {
        let total = m.big_disk_usage.total_bytes();
        let amp = if report.raw_big_replay_bytes > 0 {
            f64_from_u64(total) / f64_from_u64(report.raw_big_replay_bytes)
        } else {
            0.0
        };
        println!(
            "{:<14} {:>11.2} {:>9.1} {:>9.1} {:>10.1} {:>10.2} {:>10.2} {:>7.2}x",
            m.kind.as_str(),
            m.ws_cold_open_list_ms,
            m.ws_grep_ms,
            m.ws_jq_rank_ms,
            m.big_replay_all_ms,
            m.big_replay_subagent_ms,
            mib(total),
            amp,
        );
    }
    if let Some(first) = report.metrics.first() {
        println!(
            "\nCross-check counts: grep_matches={} jq_tool_results={}",
            first.ws_grep_matches, first.ws_jq_lines
        );
    }
}

fn jsonl_total_bytes(agent: &GeneratedAgent) -> u64 {
    let mut total = 0u64;
    for record in &agent.records {
        if let Some(line) = project_jsonl_line(record) {
            total += u64::try_from(line.len()).unwrap_or(0);
        }
    }
    total
}

fn replay_total_bytes(agent: &GeneratedAgent) -> u64 {
    let mut total = 0u64;
    for record in &agent.records {
        if let Ok(line) = serde_json::to_string(record) {
            total += u64::try_from(line.len() + 1).unwrap_or(0);
        }
    }
    for artifact in &agent.archived {
        total += u64::try_from(artifact.content.len()).unwrap_or(0);
    }
    total
}

fn count_regex_lines(re: &Regex, bytes: &[u8]) -> usize {
    let text = String::from_utf8_lossy(bytes);
    text.split_terminator('\n')
        .filter(|line| re.is_match(line))
        .count()
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / f64::from(u32::try_from(values.len()).unwrap_or(1))
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "percentile index is bounded by sorted.len()"
    )]
    let idx = ((sorted.len().saturating_sub(1)) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn mib(bytes: u64) -> f64 {
    f64_from_u64(bytes) / (1024.0 * 1024.0)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "display formatting of byte counts in MiB tolerates f64 precision"
)]
fn f64_from_u64(value: u64) -> f64 {
    value as f64
}
