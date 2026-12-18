use tempfile::TempDir;

use agent_state_bench::backends::chunked_blob::ChunkedBlobStore;
use agent_state_bench::backends::indexed_rows::IndexedRowsStore;
use agent_state_bench::backends::tiered_chunks::TieredChunksStore;
use agent_state_bench::model::generate_agent_workload;
use agent_state_bench::store::{AgentStore, open_turso_for_test};

#[tokio::test]
async fn indexed_by_eliminates_turso_sorters_on_reopened_dbs() {
    let dir = TempDir::new().unwrap();
    let agent = generate_agent_workload(1, 200_000, 2, 0);

    let indexed_dir = dir.path().join("indexed");
    let mut indexed = IndexedRowsStore::open(&indexed_dir, &agent.ulid)
        .await
        .unwrap();
    indexed.append_batch(&agent.records).await.unwrap();
    indexed.checkpoint_and_size().await.unwrap();
    drop(indexed);
    let (_db, conn) = open_turso_for_test(&indexed_dir.join(format!("{}.agent.sq", agent.ulid)))
        .await
        .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT byte_offset, content FROM jsonl_lines INDEXED BY idx_jsonl_lines_byte_end WHERE stream_id = '0' AND byte_end > 1000 ORDER BY byte_end",
        "SEARCH jsonl_lines USING INDEX idx_jsonl_lines_byte_end (stream_id=? AND byte_end>?)",
    )
    .await
    .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT content FROM jsonl_lines INDEXED BY idx_jsonl_lines_line_no WHERE stream_id = '0' AND line_no >= 10 AND line_no <= 20 ORDER BY line_no",
        "SEARCH jsonl_lines USING INDEX idx_jsonl_lines_line_no (stream_id=? AND line_no>=? AND line_no<=?)",
    )
    .await
    .unwrap();

    let chunked_dir = dir.path().join("chunked");
    let mut chunked = ChunkedBlobStore::open(&chunked_dir, &agent.ulid)
        .await
        .unwrap();
    chunked.append_batch(&agent.records).await.unwrap();
    chunked.checkpoint_and_size().await.unwrap();
    drop(chunked);
    let (_db, conn) = open_turso_for_test(&chunked_dir.join(format!("{}.agent.sq", agent.ulid)))
        .await
        .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT byte_offset, data FROM jsonl_chunks INDEXED BY idx_jsonl_chunks_byte_end WHERE stream_id = '0' AND byte_end > 1000 ORDER BY byte_end",
        "SEARCH jsonl_chunks USING INDEX idx_jsonl_chunks_byte_end (stream_id=? AND byte_end>?)",
    )
    .await
    .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT line_start, data FROM jsonl_chunks INDEXED BY idx_jsonl_chunks_line_end WHERE stream_id = '0' AND line_end >= 10 ORDER BY line_end",
        "SEARCH jsonl_chunks USING INDEX idx_jsonl_chunks_line_end (stream_id=? AND line_end>=?)",
    )
    .await
    .unwrap();

    let tiered_dir = dir.path().join("tiered");
    let mut tiered = TieredChunksStore::open(&tiered_dir, &agent.ulid)
        .await
        .unwrap();
    tiered.append_batch(&agent.records).await.unwrap();
    tiered.checkpoint_and_size().await.unwrap();
    drop(tiered);
    let (_db, conn) = open_turso_for_test(&tiered_dir.join(format!("{}.agent.sq", agent.ulid)))
        .await
        .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT byte_offset, data FROM jsonl_chunks INDEXED BY idx_tiered_chunks_byte_end WHERE stream_id = '0' AND byte_end > 1000 ORDER BY byte_end",
        "SEARCH jsonl_chunks USING INDEX idx_tiered_chunks_byte_end (stream_id=? AND byte_end>?)",
    )
    .await
    .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT line_start, data FROM jsonl_chunks INDEXED BY idx_tiered_chunks_line_end WHERE stream_id = '0' AND line_end >= 10 ORDER BY line_end",
        "SEARCH jsonl_chunks USING INDEX idx_tiered_chunks_line_end (stream_id=? AND line_end>=?)",
    )
    .await
    .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT byte_offset, content FROM jsonl_tail INDEXED BY idx_tiered_tail_byte_end WHERE stream_id = '0' AND byte_end > 1000 ORDER BY byte_end",
        "SEARCH jsonl_tail USING INDEX idx_tiered_tail_byte_end (stream_id=? AND byte_end>?)",
    )
    .await
    .unwrap();
    assert_exact_plan(
        &conn,
        "EXPLAIN QUERY PLAN SELECT content FROM jsonl_tail INDEXED BY idx_tiered_tail_line_no WHERE stream_id = '0' AND line_no >= 1 AND line_no <= 10 ORDER BY line_no",
        "SEARCH jsonl_tail USING INDEX idx_tiered_tail_line_no (stream_id=? AND line_no>=? AND line_no<=?)",
    )
    .await
    .unwrap();
}

async fn assert_exact_plan(
    conn: &turso::Connection,
    sql: &str,
    expected: &str,
) -> agent_state_bench::error::StoreResult<()> {
    let mut rows = conn.query(sql, ()).await?;
    let mut lines = Vec::new();
    while let Some(row) = rows.next().await? {
        lines.push(row.get::<String>(3).unwrap_or_default());
    }
    assert_eq!(lines, vec![String::from(expected)]);
    Ok(())
}
