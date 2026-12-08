use std::fs;
use std::path::Path;

use serde_json::json;

use crate::backends::db_file_cache::cache_dir_for;
use crate::backends::open_store;
use crate::error::{StoreError, StoreResult};
use crate::model::{
    AgentRecord, ArchivedArtifact, MAIN_TASK_ID, RecordKind, VirtualDir, VirtualPath,
    generate_agent_workload, generate_archived_multiline, make_ulid,
};
use crate::store::{AgentStore, BackendKind, CHUNK_TARGET_BYTES};

#[derive(Debug, Clone)]
pub struct VerificationSummary {
    pub backends_checked: usize,
    pub assertions_passed: usize,
}

pub async fn verify_all_backends(
    work_dir: &Path,
    backends: &[BackendKind],
) -> StoreResult<VerificationSummary> {
    let (records, archived) = build_adversarial_corpus();
    let ulid = make_ulid(777);

    let oracle_dir = work_dir.join("verify-oracle");
    let mut oracle = open_store(BackendKind::RawFiles, &oracle_dir, &ulid).await?;
    populate_mixed(&mut *oracle, &records, &archived).await?;

    let mut assertions = 0usize;
    for &kind in backends {
        let mixed_dir = work_dir.join(format!("verify-{kind}-mixed"));
        let mut store = open_store(kind, &mixed_dir, &ulid).await?;
        populate_mixed(&mut *store, &records, &archived).await?;
        assertions += compare_stores(&*oracle, &*store, kind, "mixed-live").await?;

        drop(store);
        let reopened = open_store(kind, &mixed_dir, &ulid).await?;
        assertions += compare_stores(&*oracle, &*reopened, kind, "cold-reopen").await?;

        if kind == BackendKind::DbFileCache {
            let cache_path = cache_dir_for(&mixed_dir, &ulid);
            if cache_path.exists() {
                fs::remove_dir_all(&cache_path)
                    .map_err(|source| crate::error::io_err(&cache_path, source))?;
            }
            assertions += compare_stores(&*oracle, &*reopened, kind, "cache-rebuild").await?;
        }
        drop(reopened);

        let single_dir = work_dir.join(format!("verify-{kind}-single"));
        let mut single_store = open_store(kind, &single_dir, &ulid).await?;
        for record in records.iter().take(120) {
            single_store.append_record(record).await?;
        }
        let oracle_single_dir = work_dir.join(format!("verify-oracle-single-{kind}"));
        let mut oracle_single =
            open_store(BackendKind::RawFiles, &oracle_single_dir, &ulid).await?;
        for record in records.iter().take(120) {
            oracle_single.append_record(record).await?;
        }
        assertions +=
            compare_stores(&*oracle_single, &*single_store, kind, "single-append").await?;

        let reader = open_store(kind, &single_dir, &ulid).await?;
        for record in records.iter().skip(120).take(25) {
            single_store.append_record(record).await?;
            oracle_single.append_record(record).await?;
        }
        assertions += compare_stores(&*oracle_single, &*reader, kind, "concurrent-reader").await?;
    }

    Ok(VerificationSummary {
        backends_checked: backends.len(),
        assertions_passed: assertions,
    })
}

fn build_adversarial_corpus() -> (Vec<AgentRecord>, Vec<ArchivedArtifact>) {
    let mut generated = generate_agent_workload(42, 220_000, 3, 2);
    let mut next_seq = generated.records.last().map_or(0, |rec| rec.seq + 1);

    generated.records.push(AgentRecord {
        seq: next_seq,
        task_id: String::from("0.9"),
        task_seq: 0,
        timestamp_ms: 1_764_850_999_000,
        kind: RecordKind::Thinking,
        payload: json!({ "round": 1, "reasoning": "thinking only task" }),
    });
    next_seq += 1;

    generated.records.push(AgentRecord {
        seq: next_seq,
        task_id: String::from("0.9"),
        task_seq: 1,
        timestamp_ms: 1_764_850_999_100,
        kind: RecordKind::Metrics,
        payload: json!({ "round": 1, "input_tokens": 500, "output_tokens": 50 }),
    });
    next_seq += 1;

    let huge_text = "Ω_chunk_overflow_line_日本語_".repeat(4_500);
    generated.records.push(AgentRecord {
        seq: next_seq,
        task_id: String::from(MAIN_TASK_ID),
        task_seq: 9_999,
        timestamp_ms: 1_764_850_999_200,
        kind: RecordKind::ToolResult,
        payload: json!({
            "call_id": "huge_line",
            "tool": "bash/shell",
            "text": huge_text,
        }),
    });
    next_seq += 1;

    for idx in 0..8u32 {
        generated.records.push(AgentRecord {
            seq: next_seq,
            task_id: String::from(MAIN_TASK_ID),
            task_seq: 10_000 + idx,
            timestamp_ms: 1_764_850_999_300 + i64::from(idx),
            kind: RecordKind::AssistantReply,
            payload: json!({
                "round": 900 + idx,
                "text": format!("Post-huge tail line {idx} — café 🚀"),
            }),
        });
        next_seq += 1;
    }

    generated.archived.push(ArchivedArtifact {
        name: String::from("0003-small.txt"),
        content: b"line 1\nline 2 utf8 \xE2\x9C\x93\nline 3\n".to_vec(),
    });
    generated.archived.push(ArchivedArtifact {
        name: String::from("0004-big.txt"),
        content: generate_archived_multiline(99, 163_840),
    });

    (generated.records, generated.archived)
}

async fn populate_mixed(
    store: &mut dyn AgentStore,
    records: &[AgentRecord],
    archived: &[ArchivedArtifact],
) -> StoreResult<()> {
    let split = (records.len() * 7) / 10;
    store.append_batch(&records[..split]).await?;
    for record in &records[split..] {
        store.append_record(record).await?;
    }
    for artifact in archived {
        store
            .write_archived(&artifact.name, &artifact.content)
            .await?;
    }
    Ok(())
}

async fn compare_stores(
    oracle: &dyn AgentStore,
    candidate: &dyn AgentStore,
    kind: BackendKind,
    phase: &str,
) -> StoreResult<usize> {
    let mut checks = 0usize;

    for dir in [
        VirtualDir::Root,
        VirtualDir::Subagents,
        VirtualDir::Archived,
    ] {
        let expected = oracle.list(dir).await?;
        let actual = candidate.list(dir).await?;
        ensure_eq(&expected, &actual, kind, phase, &format!("list({dir:?})"))?;
        checks += 1;
    }

    let mut paths = vec![VirtualPath::History];
    for entry in oracle.list(VirtualDir::Subagents).await? {
        if let Some(stem) = entry.name.strip_suffix(".jsonl") {
            paths.push(VirtualPath::Subagent(String::from(stem)));
        }
    }
    for entry in oracle.list(VirtualDir::Archived).await? {
        paths.push(VirtualPath::Archived(entry.name));
    }

    for path in &paths {
        checks += compare_path(oracle, candidate, kind, phase, path).await?;
    }

    for missing in [
        VirtualPath::Subagent(String::from("0.9")),
        VirtualPath::Subagent(String::from("missing")),
        VirtualPath::Archived(String::from("missing.txt")),
    ] {
        let actual = candidate.stat(&missing).await;
        if !matches!(actual, Err(StoreError::NotFound(_))) {
            return Err(StoreError::Corrupt(format!(
                "{kind} [{phase}] stat({missing}) expected NotFound, got {actual:?}"
            )));
        }
        checks += 1;
    }

    let expected_replay = oracle.replay_all().await?;
    let actual_replay = candidate.replay_all().await?;
    ensure_eq(&expected_replay, &actual_replay, kind, phase, "replay_all")?;
    checks += 1;

    for task_id in ["0", "0.1", "0.9", "nonexistent"] {
        let expected_task = oracle.replay_task(task_id).await?;
        let actual_task = candidate.replay_task(task_id).await?;
        ensure_eq(
            &expected_task,
            &actual_task,
            kind,
            phase,
            &format!("replay_task({task_id})"),
        )?;
        checks += 1;
    }

    Ok(checks)
}

async fn compare_path(
    oracle: &dyn AgentStore,
    candidate: &dyn AgentStore,
    kind: BackendKind,
    phase: &str,
    path: &VirtualPath,
) -> StoreResult<usize> {
    let mut checks = 0usize;
    let expected_stat = oracle.stat(path).await?;
    let actual_stat = candidate.stat(path).await?;
    ensure_eq(
        &expected_stat,
        &actual_stat,
        kind,
        phase,
        &format!("stat({path})"),
    )?;
    checks += 1;

    let expected_full = oracle.read_range(path, 0, u64::MAX).await?;
    let actual_full = candidate.read_range(path, 0, u64::MAX).await?;
    ensure_eq(
        &expected_full,
        &actual_full,
        kind,
        phase,
        &format!("read_full({path})"),
    )?;
    checks += 1;

    let size = expected_stat.size;
    let chunk = u64::try_from(CHUNK_TARGET_BYTES).unwrap_or(65_536);
    let probes = [
        (0, 0),
        (0, 1),
        (0, 17),
        (13, 37),
        (size / 2, 129),
        (size.saturating_sub(1), 1),
        (size.saturating_sub(19), 100),
        (size.saturating_sub(10), u64::MAX),
        (size, 0),
        (size, 10),
        (size.saturating_add(50), 10),
        (u64::MAX, 10),
        (chunk.saturating_sub(7), 23),
        (chunk.saturating_sub(1), 2),
        (chunk, 64),
        (chunk.saturating_mul(2).saturating_sub(100), 500),
    ];

    for (offset, len) in probes {
        let expected = oracle.read_range(path, offset, len).await?;
        let actual = candidate.read_range(path, offset, len).await?;
        ensure_eq(
            &expected,
            &actual,
            kind,
            phase,
            &format!("read_range({path}, {offset}, {len})"),
        )?;
        checks += 1;
    }

    let line_probes = [
        (0_i64, 5_usize),
        (1, 1),
        (1, 15),
        (10, 25),
        (-1, 1),
        (-10, 10),
        (-100_000, 5),
        (999_999, 5),
        (1, 0),
    ];
    for (offset, limit) in line_probes {
        let expected = oracle.read_lines(path, offset, limit).await?;
        let actual = candidate.read_lines(path, offset, limit).await?;
        ensure_eq(
            &expected,
            &actual,
            kind,
            phase,
            &format!("read_lines({path}, {offset}, {limit})"),
        )?;
        checks += 1;
    }

    Ok(checks)
}

fn ensure_eq<T: PartialEq + std::fmt::Debug>(
    expected: &T,
    actual: &T,
    kind: BackendKind,
    phase: &str,
    label: &str,
) -> StoreResult<()> {
    if expected != actual {
        return Err(StoreError::Corrupt(format!(
            "mismatch on backend={kind} phase={phase} check={label}: expected={expected:?} actual={actual:?}"
        )));
    }
    Ok(())
}
