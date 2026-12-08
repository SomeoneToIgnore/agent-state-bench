# Agent State DB <-> JSONL Storage Benchmark & Decision Record

This repository is the standalone Turso (`=0.7.2`) benchmark and differential verification suite for Step 1 of the [Unified Design Report: VFS-Projected Agent State, Context Offloading, and Replay](https://gist.github.com/vinniefalco/6101f658e5b7a05cced7dbc5f8ec3b8f).
It evaluates six storage architectures plus one diagnostic write-amplification probe across realistic multi-agent Runvil workloads to select the backing layout for per-tab `<ulid>.agent.sq` databases projected into the `/@/` virtual filesystem.

## Executive Decision

**Choose `tiered-chunks` inside a single `<ulid>.agent.sq` Turso database, paired with an `archived_files` table for multi-line offloaded tool outputs and mandatory `INDEXED BY` hints on every range query.**

- It is 3.6x to 4.5x faster than `indexed-rows` on `read_range(0, 16 MiB)`, which is the exact full-prefix read path executed by `plugin-std` (`Read`, `Grep`) and `plugin-bashkit` (`Shell`/`jq`).
- It matches `chunked-blob` on read throughput and disk size (`1.80x` vs raw full-fidelity replay) while avoiding 64 KiB tail-BLOB rewrites on every live turn, cutting live single-append median latency from `153–161 µs` to `103–121 µs`.
- It keeps every session self-contained in one portable `.agent.sq` file with zero sidecar cache files, zero cache invalidation logic, and zero cold-rebuild latency (`db-file-cache` suffers a `215–237 ms` rebuild cliff on first read after copying a database and takes `2.54x` disk space).
- It serves `stat` in `14–20 µs`, random byte-range seeks in `34–87 µs`, line-window reads (`offset = -10` or mid-stream) in `26–158 µs`, 20-agent cold workspace `list` in `14–32 ms`, and indexed sub-agent replay in `15–19 ms`.
- It stays within ~1.2x–1.7x of raw OS files on workspace-wide `grep` and `jq` scans while beating raw OS files by 4x–5x on sub-agent replay and by >100x on line-windowed reads over a 36 MiB transcript.

## Problem Context & Live Runvil Constraints

The target architecture stores one append-only Turso/SQLite file per agent session (`~/.runvil/<workspace-name>/agents/<ulid>.agent.sq`) and projects it into the run's VFS under `/@/agents/<ulid>/` (`history.jsonl`, `subagent/<task_id>.jsonl`, and `archived/<name>`).
Every candidate design must satisfy five constraints verified directly against the live Runvil repositories:

1. **Engine pin (`turso = "=0.7.2"`):**
   `run-journal/Cargo.toml` and `runvil-workshop/Cargo.toml` both pin `turso = { version = "=0.7.2", default-features = false }`.
   Benchmarks and SQL query plans must hold on Turso `0.7.2` specifically, not C SQLite.
2. **Dual-fidelity split:**
   Full-fidelity replay for Workshop UI tabs and sub-agent mini-replay cards requires `Thinking` blocks, `Metrics`/`Usage`, and complete tool call payloads.
   The VFS `.jsonl` projection omits `Thinking` and `Metrics` so models only read `InboxMessage`, `AssistantReply`, `AssistantToolCalls`, and `ToolResult`.
3. **Actual `VfsAccess` surface (`runvil-harness/crates/runvil-internal/vfs/src/traits.rs`):**
   Backends implement synchronous `stat`, `list` (returning exact byte sizes per entry), `read`, and `read_range(path, offset, len)`.
4. **Actual tool access patterns (`runvil-plugin-std` and `runvil-plugin-bashkit`):**
   - `plugin-std` `Read` (`src/read.rs:96-105`, `src/source.rs:48-50`) calls `stat(path)` followed by `read_range(path, 0, 16_777_217)` and refuses any file larger than `16,777,216` bytes (`MAX_FILE_BYTES`).
   - `plugin-std` `Read` caps a single rendered window at `BYTE_CAP = 100_000` bytes (`src/read.rs:29`), so packing a 160 KiB spilled tool output onto one JSONL line makes bytes past `100 KB` unreachable via `offset`.
   - `plugin-std` `Grep` (`src/grep/find.rs:215-221`, `247-305`) walks directories with `list`, skips entries whose `stat.len > max_file_size`, and reads each matching file from byte `0` via `read_range(path, 0, max_file_size + 1)`.
   - `plugin-bashkit` (`src/files.rs:36`, `142-151`) similarly calls `read_range(path, 0, 16_777_217)` when shell scripts (`jq`, `grep`, `awk`) open files in `/@/`.
5. **Forward compatibility with large histories and windowed reads:**
   A long session can exceed 16 MiB.
   The backing layout should serve both today's full-prefix `read_range(0, 16 MiB)` scans and future `O(log N)` byte-range seeks and line-window reads (`offset = -10`, mid-file windows) without a schema rewrite.

## Storage Approaches Evaluated

All five Turso backends share the same base tables for replay and offloaded tool outputs (`src/backends/common.rs`):

```sql
CREATE TABLE IF NOT EXISTS records (
    seq          INTEGER PRIMARY KEY,
    task_id      TEXT    NOT NULL,
    task_seq     INTEGER NOT NULL,
    timestamp_ms INTEGER NOT NULL,
    kind         TEXT    NOT NULL,
    payload      TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_records_task_seq ON records (task_id, seq);

CREATE TABLE IF NOT EXISTS archived_files (
    name     TEXT    PRIMARY KEY,
    byte_len INTEGER NOT NULL,
    content  BLOB    NOT NULL
);
```

Spilled tool outputs (`archived/<name>`) are stored as plain multi-line byte blobs in `archived_files` so `Read(offset, limit)` and `Grep` can slice them inside the 100 KB per-call cap.

### 1. `raw-records` (`src/backends/raw_records.rs`)

- **Layout:** Only `records` and `archived_files`; no materialized JSONL or byte-offset metadata.
- **Write path:** Single `INSERT INTO records` per event (`O(1)`).
- **Read / `stat` / `list` path:** Queries `records` filtered by visible kinds, re-serializes every matching row with `serde_json`, computes byte lengths on the fly, and slices in memory (`O(N)` for every call).
- **Strengths:** Lowest disk usage (`1.20x` vs raw replay), fastest pure write path, zero duplication.
- **Weaknesses:** Unusable for VFS; `stat` on a 36 MiB stream takes `167–198 ms`, 20-agent cold `list` takes `362–466 ms`, and every seek rescans the entire history.

### 2. `indexed-rows` — Gist Option A (`src/backends/indexed_rows.rs`)

- **Layout:** Adds `streams(stream_id, total_bytes, line_count)` and `jsonl_lines(stream_id, line_no, byte_offset, byte_end, content)` with named unique index `idx_jsonl_lines_line_no (stream_id, line_no)` and secondary index `idx_jsonl_lines_byte_end (stream_id, byte_end)`.
- **Write path:** For each JSONL-visible record, runs one transaction inserting into `records`, appending one row to `jsonl_lines` with cumulative `(byte_offset, byte_end)`, and upserting `streams`.
- **Read / `stat` / `list` path:** `stat` and `list` read `streams` in `O(1)`.
  `read_range` seeks via `INDEXED BY idx_jsonl_lines_byte_end WHERE stream_id = ?1 AND byte_end > ?2 ORDER BY byte_end` and breaks in Rust once `row_offset >= end_exclusive`.
  `read_lines` seeks via `INDEXED BY idx_jsonl_lines_line_no WHERE stream_id = ?1 AND line_no BETWEEN ?2 AND ?3`.
- **Strengths:** Simple mental model, fast live appends (`97–106 µs` p50), sub-100 µs byte and line seeks, single portable file.
- **Weaknesses:** Full 16 MiB scans fetch tens of thousands of individual SQLite rows (`24.7–36.1 ms`, 3.6x–4.5x slower than chunked scans), slower bulk ingest, and largest single-file DB footprint (`1.95x` vs replay) due to per-line B-tree index overhead.

### 3. `chunked-blob` — Gist Option B (`src/backends/chunked_blob.rs`)

- **Layout:** Adds `streams(stream_id, total_bytes, line_count, last_chunk_idx)` and `jsonl_chunks(stream_id, chunk_idx, byte_offset, byte_end, line_start, line_end, data BLOB)` with 64 KiB target chunks (`CHUNK_TARGET_BYTES = 65_536`) and named indexes on `(stream_id, chunk_idx)`, `(stream_id, byte_end)`, and `(stream_id, line_end)`.
- **Write path:** Loads the tail chunk; if `tail.len() + line.len() <= 64 KiB`, appends in memory and `UPDATE`s the tail row; otherwise `INSERT`s a new chunk row.
- **Read / `stat` / `list` path:** `stat` and `list` are `O(1)`.
  A 16 MiB full scan reads only ~256 BLOB rows instead of ~30,000 line rows (`7.6–8.4 ms`).
  `read_range` and `read_lines` seek via `INDEXED BY` on `byte_end` or `line_end` and slice only the overlapping 64 KiB chunk(s).
- **Strengths:** Fast 16 MiB full scans, fast workspace `grep`/`jq`, fast bulk ingest, lower disk overhead (`1.80x`), single portable file.
- **Weaknesses:** Every single live turn rewrites up to 64 KiB of the active tail BLOB inside WAL, adding write amplification and pushing live append p50 to `153–161 µs` (`1.5x` slower than `indexed-rows` and `tiered-chunks`).

### 4. `tiered-chunks` — Hybrid Option A+B (`src/backends/tiered_chunks.rs`)

- **Layout:** Combines `streams(stream_id, total_bytes, line_count, chunk_count, tail_bytes, tail_lines)`, immutable 64 KiB `jsonl_chunks(...)`, and a small hot `jsonl_tail(stream_id, line_no, byte_offset, byte_end, content)` table holding only the unrolled tail (`< 64 KiB` per stream).
- **Write path:** Each live visible turn inserts one small row into `jsonl_tail` (`O(1)`, zero 64 KiB BLOB rewrite).
  Once `tail_bytes + line.len() >= 64 KiB` (roughly once every 100–300 turns, or immediately for a single `>= 64 KiB` line), one transaction concatenates `jsonl_tail` + the new line into a single immutable `jsonl_chunks` row and deletes those tail rows.
- **Read / `stat` / `list` path:** `stat` and `list` read `streams` in `O(1)`.
  Cold ranges `[0 .. total_bytes - tail_bytes)` query `jsonl_chunks` (`INDEXED BY idx_tiered_chunks_byte_end` or `idx_tiered_chunks_line_end`); hot tail ranges query `jsonl_tail` (`INDEXED BY idx_tiered_tail_byte_end` or `idx_tiered_tail_line_no`).
- **Strengths:** Combines `indexed-rows` live append latency (`103–121 µs` p50, zero tail-BLOB write amplification) with `chunked-blob` full-scan throughput (`6.9–8.1 ms` per 16 MiB) and compact disk footprint (`1.80x` vs replay), all inside one portable `.agent.sq` file.
- **Weaknesses:** Slightly more query code than `indexed-rows` because reads span cold chunks and the small hot tail.

### 5. `db-file-cache` — Gist Option C (`src/backends/db_file_cache.rs`)

- **Layout:** Stores `records`, `archived_files`, `streams`, and `jsonl_lines` in `.agent.sq`, plus an ephemeral OS sidecar directory `.cache/<ulid>/<stream_id>.jsonl` and 16-byte `<stream_id>.meta` watermark (`synced_lines`, `synced_bytes`).
- **Write path:** Commits durably to `.agent.sq`, then appends directly to the hot sidecar file and updates `.meta`.
- **Read / `stat` / `list` path:** `stat` and `list` read `streams` in `O(1)`.
  `read_range` checks `streams` against `.meta` + file length, catches up incrementally from `jsonl_lines WHERE line_no > synced_lines` (or rebuilds from scratch if missing), and performs OS `File::seek` + `read_exact`.
  `read_lines` queries `jsonl_lines` directly via `PRIMARY KEY (stream_id, line_no)`.
- **Strengths:** Fastest warm `read_range(0, 16 MiB)` (`2.4–2.9 ms`) and fastest warm workspace `grep` (`43 ms`).
- **Weaknesses:** Highest live append latency (`216–286 µs` p50, dual DB + file + meta writes), highest disk usage (`2.54x` vs replay), `215–237 ms` cold cache rebuild penalty when `.agent.sq` is moved or copied without `.cache`, and ongoing cache-directory lifecycle management.

### 6. `raw-files` — Baseline & Oracle (`src/backends/raw_files.rs`)

- **Layout:** Plain OS files under `<dir>/<ulid>/`: `replay.jsonl`, `history.jsonl`, `subagent/<task_id>.jsonl`, and `archived/<name>`.
- **Role:** Provides the hardware/OS ceiling for sequential file I/O and serves as the independent byte-for-byte correctness oracle in `src/verify.rs`.
- **Weaknesses as a production store:** No single-file portability, no atomic multi-stream transactions, slow sub-agent replay (`74–77 ms` full scan of `replay.jsonl` vs `13–19 ms` indexed SQLite), and slow line-window reads (`17.6–18.5 ms` full-file scan vs `25–158 µs` indexed SQLite).

### Diagnostic Probe: Naive `single-blob` (`src/backends/single_blob_probe.rs`)

- **Layout:** Single row per stream updated with `UPDATE single_blob SET data = data || ?1 WHERE stream_id = '0'`.
- **Result:** Confirmed `O(N^2)` write blowup; after just 800 lines (`0.63 MiB`), average per-append latency rose 4.9x–6.0x (`102–132 µs` for the first 100 appends -> `608–647 µs` for the last 100 appends, `274–298 ms` wall time for `0.63 MiB`).
  This rules out single-row BLOB/TEXT concatenation immediately.

## Methodology & Verification

- **Host environment:** Apple M3 Max, 128 GiB RAM, Darwin arm64, `rustc 1.99.1 (58cf8f9c3 2026-10-13)`, `turso = "=0.7.2"` (`default-features = false`), release profile.
- **Deterministic workload (`src/model.rs`):** Generates realistic agent turns containing `InboxMessage`, `Thinking` (~1.8 KiB reasoning, replay-only), `AssistantToolCalls`, `ToolResult` (400 B to 6 KiB inline, plus 160 KiB multi-line spilled outputs written to `archived/` with 4,000-char previews), `AssistantReply` with `[Title](<ulid>)` citations, and `Metrics` (replay-only), interleaved across main task `"0"` and nested subagents (`"0.1"`, `"0.1.1"`, `"0.1.2"`, `"0.4"`), with multi-byte UTF-8 and deterministic grep needles.
- **Scales (`src/bench.rs`):**
  - `quick`: 360 live appends, 3 MiB single stream, 5-agent workspace (~2.5 MiB JSONL).
  - `medium`: 900 live appends, 12 MiB single stream, 10-agent workspace (~11.7 MiB JSONL).
  - `full`: 1,200 live appends, 48 MiB single agent (35.96 MiB main `history.jsonl`, 80.78 MiB raw full replay, 4 subagents, 4 x 160 KiB archived files), and a 20-agent workspace (48.95 MiB raw JSONL + 80 x 160 KiB archived files).
- **Differential verification (`src/verify.rs`, `tests/differential.rs`):** Runs 4,379 assertions comparing every backend byte-for-byte against `raw-files` across mixed batch+live writes, pure single-append writes, cold reopen, concurrent second-handle reads during live appends, `db-file-cache` deletion/rebuild, a 120 KB single JSONL line crossing the 64 KiB chunk boundary, a thinking-only task (`"0.9"`) that must appear in `replay_task` but not in `subagent/`, mid-UTF-8 byte slices, chunk-boundary straddles, `u64::MAX` overflow slices, and negative/out-of-bounds line offsets.
- **Query plan regression (`tests/planner_probe.rs`):** Reopens populated `indexed-rows`, `chunked-blob`, and `tiered-chunks` databases and asserts exact `EXPLAIN QUERY PLAN` output confirming zero `USE SORTER`.

## Benchmark Data (`--scale full`)

### Impact of Turso `=0.7.2` Planner Fix (`INDEXED BY`)

Before adding named indexes and `INDEXED BY` hints, Turso `=0.7.2` silently selected the wrong composite index on reopened databases and inserted `USE SORTER FOR ORDER BY`:

| Backend & Query (35.96 MiB `history.jsonl`) | Before `INDEXED BY` (`µs`) | After `INDEXED BY` (`µs`) | Speedup |
| ------------------------------------------- | -------------------------: | ------------------------: | ------: |
| `indexed-rows` `read_lines(-10, 10)`        |                   44,195.4 |                      25.5 |  1,733x |
| `indexed-rows` `read_lines(mid, 50)`        |                   46,638.7 |                      58.2 |    801x |
| `chunked-blob` `read_lines(-10, 10)`        |                   14,542.8 |                      32.7 |    445x |
| `chunked-blob` `read_lines(mid, 50)`        |                   20,981.1 |                      89.8 |    234x |
| `tiered-chunks` `read_lines(mid, 50)`       |                   22,192.3 |                     157.5 |    141x |

### Full-Scale Run 1 (Quiet Disk I/O, Final Code)

Single-stream corpus: `48.00 MiB` raw JSONL (`35.96 MiB` `history.jsonl`), `80.78 MiB` raw full replay.
Workspace corpus: 20 agents, `48.95 MiB` raw JSONL, 80 x 160 KiB archived files (`grep_matches=3600`, `jq_tool_results=11620`).
Single-blob probe: `800` lines, `0.63 MiB`, `273.5 ms` wall, `102 µs -> 608 µs` (`6.0x` slowdown), `1.28 MiB` disk.

#### 1. Live Append & Interleaved Read (`n = 1,200` committed appends)

| Backend         | `total_ms` | `p50_us` | `p95_us` | `p99_us` | `q1_avg_us` | `q4_avg_us` | `interlv_ms` | `ingest_ms` |
| --------------- | ---------: | -------: | -------: | -------: | ----------: | ----------: | -----------: | ----------: |
| `raw-records`   |       88.5 |       64 |       78 |      122 |          63 |          76 |        278.1 |     1,252.8 |
| `indexed-rows`  |      144.7 |      106 |      228 |      567 |         111 |         140 |          9.3 |     2,352.2 |
| `chunked-blob`  |      200.1 |      161 |      281 |      767 |         158 |         173 |         11.0 |     1,525.3 |
| `tiered-chunks` |      139.8 |      103 |      168 |      578 |         140 |         106 |          7.5 |     1,584.7 |
| `db-file-cache` |      257.3 |      216 |      482 |      797 |         239 |         209 |         12.9 |     2,375.5 |
| `raw-files`     |       85.8 |       70 |      124 |      236 |          76 |          70 |         13.0 |       279.5 |

#### 2. Single-Stream Reads & Seeks (`history.jsonl = 35.96 MiB`)

| Backend         | `stat_us` | `read16M_ms` | `head4K_us` | `mid4K_us` | `tail64K_us` | `lines-10_us` | `linesMid_us` | `rebuild_ms` |
| --------------- | --------: | -----------: | ----------: | ---------: | -----------: | ------------: | ------------: | -----------: |
| `raw-records`   | 198,027.4 |       184.89 |   206,128.4 |  225,248.5 |    178,554.9 |     201,000.7 |     267,258.0 |            - |
| `indexed-rows`  |      12.4 |        36.11 |        78.3 |       61.5 |         83.2 |          25.5 |          58.2 |            - |
| `chunked-blob`  |      12.3 |         8.36 |        35.5 |       42.5 |         49.8 |          32.7 |          89.8 |            - |
| `tiered-chunks` |      14.2 |         8.10 |        34.4 |       45.5 |         86.8 |          27.7 |         157.5 |            - |
| `db-file-cache` |      13.9 |         2.91 |        67.5 |       66.7 |         78.6 |          29.0 |          54.6 |        236.9 |
| `raw-files`     |       1.5 |         1.93 |        23.9 |       22.4 |         23.5 |      18,208.2 |      18,525.3 |            - |

#### 3. Multi-Agent Workspace, Replay & Disk Footprint

| Backend         | `coldList_ms` | `grep_ms` | `jq_ms` | `repAll_ms` | `repSub_ms` | `bigDiskMB` | `amp_vs_rep` |
| --------------- | ------------: | --------: | ------: | ----------: | ----------: | ----------: | -----------: |
| `raw-records`   |        465.95 |     442.4 |   240.0 |       194.1 |       27.45 |       96.75 |        1.20x |
| `indexed-rows`  |         15.22 |     136.6 |   100.1 |       172.3 |       13.94 |      157.84 |        1.95x |
| `chunked-blob`  |         12.55 |      65.3 |    61.3 |       182.8 |       13.28 |      145.47 |        1.80x |
| `tiered-chunks` |         14.08 |      79.5 |    60.8 |       196.9 |       18.79 |      145.19 |        1.80x |
| `db-file-cache` |         13.37 |      42.9 |    54.9 |       173.5 |       24.58 |      204.86 |        2.54x |
| `raw-files`     |          3.05 |      64.8 |    54.2 |        82.4 |       76.63 |      128.78 |        1.59x |

### Full-Scale Run 2 (Repeat Run Showing APFS Flush Jitter)

Single-blob probe: `800` lines, `0.63 MiB`, `298.3 ms` wall, `132 µs -> 647 µs` (`4.9x` slowdown), `1.28 MiB` disk.
Note that macOS APFS sync spikes affect `p99_us` across all disk-backed stores (including `raw-files`), while `p50_us`, read speeds, grep/jq times, and disk sizes remain consistent with Run 1:

| Backend         | `p50_us` | `p99_us` | `interlv_ms` | `read16M_ms` | `lines-10_us` | `linesMid_us` | `coldList_ms` | `grep_ms` | `jq_ms` | `repSub_ms` | `bigDiskMB` |
| --------------- | -------: | -------: | -----------: | -----------: | ------------: | ------------: | ------------: | --------: | ------: | ----------: | ----------: |
| `raw-records`   |       72 |    1,619 |        406.3 |       168.44 |     181,367.5 |     176,324.6 |        362.34 |     371.8 |   186.8 |       13.04 |       96.75 |
| `indexed-rows`  |       97 |      328 |          8.3 |        24.67 |          25.3 |          56.7 |         23.38 |      98.0 |    80.4 |       13.21 |      157.84 |
| `chunked-blob`  |      153 |    4,237 |         10.9 |         7.61 |          37.7 |         120.0 |         32.41 |      76.1 |    70.2 |       13.47 |      145.47 |
| `tiered-chunks` |      121 |    4,051 |          8.7 |         6.91 |          25.6 |         146.1 |         32.37 |      66.7 |    68.8 |       15.26 |      145.18 |
| `db-file-cache` |      286 |    5,373 |         29.4 |         2.41 |          50.5 |         106.6 |         20.94 |      43.1 |    54.6 |       31.11 |      204.86 |
| `raw-files`     |       86 |    4,415 |         24.3 |         1.71 |      17,639.4 |      17,911.5 |          3.72 |      39.2 |    53.4 |       73.85 |      128.78 |

## Decision Analysis & Trade-Off Bounds

- **`tiered-chunks` vs `indexed-rows`:**
  `indexed-rows` pays per-row SQLite VM and B-tree decoding overhead on every `read_range(0, 16 MiB)` scan (`24.7–36.1 ms` vs `6.9–8.1 ms`), every workspace `grep` (`98–137 ms` vs `67–80 ms`), and every `jq` pass (`80–100 ms` vs `61–69 ms`).
  Because `plugin-std` and `plugin-bashkit` perform `read_range(0, 16 MiB)` on every `Read`, `Grep`, and `Shell` file open, cutting row count by ~100x with 64 KiB chunks yields a 3.6x–4.5x speedup on the hot path while saving 8% on disk.
- **`tiered-chunks` vs `chunked-blob`:**
  Both deliver nearly identical read, grep, jq, and disk figures, because both scan ~256 cold 64 KiB BLOBs per 16 MiB.
  `chunked-blob` pays up to 64 KiB of WAL rewrite on every single committed append (worst-case write amplification ~200x for a 300-byte turn), whereas `tiered-chunks` writes each line once to `jsonl_tail` and rolls up once per 64 KiB (amortized ~2x write amplification, bounded at 64 KiB per rollup).
- **`tiered-chunks` vs `db-file-cache`:**
  Warm OS sidecar reads save only `4.5–5.2 ms` per 16 MiB read (`2.4–2.9 ms` vs `6.9–8.1 ms`) and `24–37 ms` across a 20-agent 49 MiB grep (`43 ms` vs `67–80 ms`).
  That small warm-read delta is outweighed by double the live append latency, 41% more disk space (`2.54x` vs `1.80x`), a `215–237 ms` cold rebuild cliff when moving `.agent.sq` across workspaces, and sidecar lifecycle complexity.
  If a read cache is ever wanted later for extreme workspace sizes (hundreds of sessions), `tiered-chunks` remains the superior durable backing format because rebuilding a cache from 64 KiB chunks is ~4x faster than from per-line rows.
- **Explicit numeric bounds of `tiered-chunks`:**
  - Maximum unrolled tail size per stream: `< 65,536` bytes (`CHUNK_TARGET_BYTES`).
  - Maximum extra data scanned during a single-line or 4 KiB byte seek: `<= 64 KiB` (one chunk) unless an individual JSONL line itself exceeds 64 KiB.
  - Disk amplification on a realistic workload with ~40% replay-only `Thinking`+`Metrics` bytes: `1.80x` vs raw replay JSONL (`1.50x` vs a bare `raw-records` Turso DB).
  - Worst-case disk amplification if a session contains zero `Thinking`/`Metrics` rows: `~2.2x` vs raw JSONL (storing both structured `records` and projected `jsonl_chunks` + indexes).

## Implementation Pitfalls & Runvil Integration Context

1. **Turso `=0.7.2` query planner nondeterminism (must-fix trap):**
   When a table has multiple composite indexes sharing a leading equality column (`stream_id`), Turso `=0.7.2` can select the wrong index depending on schema load order on reopen and fall back to `USE SORTER FOR ORDER BY`.
   Avoid composite `PRIMARY KEY (stream_id, ...)` autoindexes (which have unportable generated names) on range-queried tables; instead declare explicit named `UNIQUE INDEX`es and attach `INDEXED BY <index_name>` to every `byte_end`, `line_end`, and `line_no` query.
   Keep an `EXPLAIN QUERY PLAN` regression test (as in `tests/planner_probe.rs`) in CI so a future Turso upgrade or schema edit cannot silently regress seeks by 1,000x.
2. **Stop range scans in Rust, not via a second range predicate in SQL:**
   For `read_range(offset, len)`, query `WHERE stream_id = ?1 AND byte_end > ?2 ORDER BY byte_end` and `break` in Rust as soon as `chunk_offset >= offset + len`.
   Adding `AND byte_offset < ?3` in SQL forces SQLite/Turso to scan all remaining rows where `byte_end > ?2` because the planner does not know `byte_offset` is monotonic with `byte_end`.
3. **Subagent filename sorting differs from `task_id` sorting:**
   Differential testing caught that `ORDER BY stream_id` places `"0.1"` before `"0.1.1"`, whereas sorting VFS filenames places `"0.1.1.jsonl"` before `"0.1.jsonl"` (`'.'`/`'1'` < `'j'`).
   Always sort `VfsAccess::list` entries by their rendered filename.
4. **Synchronous `VfsAccess` vs async `turso::Connection`:**
   `runvil_vfs::VfsAccess` methods are synchronous (`fn read_range(&self, ...)`), while `turso = "=0.7.2"` is async.
   When wiring the `/@/agents/` VFS overlay in `runvil-workshop`, bridge calls through a dedicated actor or runtime handle off the async worker thread (matching `workshop-workspace/src/workspace_file/actor.rs`) and keep `stat`/`list` cheap by caching open read-only `streams` handles or using one lightweight actor per open workspace.
5. **16 MiB tool ceiling and single-line `100 KB` cap:**
   Both `plugin-std` and `plugin-bashkit` currently reject single files larger than `16,777,216` bytes because they issue `read_range(path, 0, 16_777_217)`.
   Storing spilled tool outputs in multi-line `archived/<id>.txt` files keeps them cleanly readable and greppable under both caps, while `tiered-chunks` already exposes `O(log C)` byte and line seeks if `Read` or VFS later supports windowed reads on >16 MiB transcripts.
6. **Optional future optimizations (not needed for v1):**
   If disk footprint ever becomes a concern, compressing immutable cold 64 KiB chunks in `jsonl_chunks` (for example with zstd) would cut `bigDiskMB` well below `raw-files` at the cost of a small decompression overhead on reads.
   If a workspace accumulates hundreds of agent tabs, `list("/@/agents")` can derive agent directory metadata without opening every `.agent.sq` eagerly, opening a database only when a tool enters `/@/agents/<ulid>/` or greps `/@/agents/`.

## Running Tests & Benchmarks

```sh
cargo test --release
cargo run --release -- --scale quick
cargo run --release -- --scale medium
cargo run --release -- --scale full
cargo run --release -- --scale full --backends indexed-rows,tiered-chunks,raw-files
cargo run --release -- --verify-only
```
