use tempfile::TempDir;

use agent_state_bench::backends::single_blob_probe::run_single_blob_probe;
use agent_state_bench::bench::{BenchScale, run_benchmarks};
use agent_state_bench::model::generate_agent_workload;
use agent_state_bench::store::BackendKind;
use agent_state_bench::verify::verify_all_backends;

#[tokio::test]
async fn all_backends_match_oracle_byte_for_byte() {
    let dir = TempDir::new().unwrap();
    let summary = verify_all_backends(dir.path(), &BackendKind::ALL)
        .await
        .unwrap();
    assert_eq!(summary.backends_checked, BackendKind::ALL.len());
    assert!(summary.assertions_passed > 500);
}

#[tokio::test]
async fn single_blob_probe_runs_and_records_timings() {
    let dir = TempDir::new().unwrap();
    let agent = generate_agent_workload(7, 80_000, 1, 0);
    let report = run_single_blob_probe(dir.path(), &agent.records, 40)
        .await
        .unwrap();
    assert_eq!(report.lines_appended, 40);
    assert!(report.total_bytes > 0);
    assert!(report.disk_bytes_after_checkpoint > 0);
}

#[tokio::test]
async fn quick_benchmark_pipeline_completes_with_consistent_counts() {
    let dir = TempDir::new().unwrap();
    let subset = [
        BackendKind::RawRecords,
        BackendKind::IndexedRows,
        BackendKind::ChunkedBlob,
        BackendKind::TieredChunks,
        BackendKind::DbFileCache,
        BackendKind::RawFiles,
    ];
    let report = run_benchmarks(dir.path(), BenchScale::Quick, &subset)
        .await
        .unwrap();
    assert_eq!(report.metrics.len(), subset.len());
    let expected_matches = report.metrics[0].ws_grep_matches;
    let expected_jq = report.metrics[0].ws_jq_lines;
    let expected_stream_bytes = report.metrics[0].big_stream_bytes;
    assert!(expected_matches > 0);
    assert!(expected_jq > 0);
    for metric in &report.metrics {
        assert_eq!(metric.ws_grep_matches, expected_matches);
        assert_eq!(metric.ws_jq_lines, expected_jq);
        assert_eq!(metric.big_stream_bytes, expected_stream_bytes);
    }
}
