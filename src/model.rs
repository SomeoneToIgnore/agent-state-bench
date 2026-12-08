use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const MAIN_TASK_ID: &str = "0";
pub const MAX_PLUGIN_READ_BYTES: u64 = 16_777_216;
pub const ARCHIVED_SPILL_BYTES: usize = 163_840;
pub const ARCHIVED_PREVIEW_CHARS: usize = 4_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordKind {
    InboxMessage,
    Thinking,
    AssistantReply,
    AssistantToolCalls,
    ToolResult,
    Metrics,
}

impl RecordKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InboxMessage => "inbox_message",
            Self::Thinking => "thinking",
            Self::AssistantReply => "assistant_reply",
            Self::AssistantToolCalls => "assistant_tool_calls",
            Self::ToolResult => "tool_result",
            Self::Metrics => "metrics",
        }
    }

    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "inbox_message" => Some(Self::InboxMessage),
            "thinking" => Some(Self::Thinking),
            "assistant_reply" => Some(Self::AssistantReply),
            "assistant_tool_calls" => Some(Self::AssistantToolCalls),
            "tool_result" => Some(Self::ToolResult),
            "metrics" => Some(Self::Metrics),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_jsonl_visible(self) -> bool {
        match self {
            Self::InboxMessage
            | Self::AssistantReply
            | Self::AssistantToolCalls
            | Self::ToolResult => true,
            Self::Thinking | Self::Metrics => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRecord {
    pub seq: u64,
    pub task_id: String,
    pub task_seq: u32,
    pub timestamp_ms: i64,
    pub kind: RecordKind,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum VirtualPath {
    History,
    Subagent(String),
    Archived(String),
}

impl VirtualPath {
    #[must_use]
    pub fn stream_id(&self) -> Option<&str> {
        match self {
            Self::History => Some(MAIN_TASK_ID),
            Self::Subagent(task_id) => Some(task_id.as_str()),
            Self::Archived(_) => None,
        }
    }

    #[must_use]
    pub fn display_path(&self) -> String {
        match self {
            Self::History => String::from("history.jsonl"),
            Self::Subagent(task_id) => format!("subagent/{task_id}.jsonl"),
            Self::Archived(name) => format!("archived/{name}"),
        }
    }
}

impl fmt::Display for VirtualPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_path())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VirtualDir {
    Root,
    Subagents,
    Archived,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryKind {
    File,
    Directory,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualStat {
    pub kind: EntryKind,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VirtualEntry {
    pub name: String,
    pub stat: VirtualStat,
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineWindow {
    pub total_lines: usize,
    pub first_line: usize,
    pub lines: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DiskUsage {
    pub db_bytes: u64,
    pub wal_bytes: u64,
    pub cache_bytes: u64,
    pub raw_bytes: u64,
}

impl DiskUsage {
    #[must_use]
    pub const fn total_bytes(self) -> u64 {
        self.db_bytes + self.wal_bytes + self.cache_bytes + self.raw_bytes
    }
}

#[derive(Debug, Clone)]
pub struct ArchivedArtifact {
    pub name: String,
    pub content: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct GeneratedAgent {
    pub ulid: String,
    pub records: Vec<AgentRecord>,
    pub archived: Vec<ArchivedArtifact>,
}

#[must_use]
pub fn project_jsonl_line(record: &AgentRecord) -> Option<String> {
    if !record.kind.is_jsonl_visible() {
        return None;
    }
    let projected = json!({
        "seq": record.seq,
        "task_id": record.task_id,
        "task_seq": record.task_seq,
        "at": record.timestamp_ms,
        "kind": record.kind.as_str(),
        "payload": record.payload,
    });
    let mut line = serde_json::to_string(&projected).unwrap_or_default();
    line.push('\n');
    Some(line)
}

#[must_use]
pub fn make_ulid(index: u64) -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let ts_ms: u64 = 1_764_850_000_000_u64.saturating_add(index.saturating_mul(60_000));
    let mut out = String::with_capacity(26);
    for shift in (0..10).rev() {
        let bits = usize::try_from((ts_ms >> (shift * 5)) & 0x1F).unwrap_or(0);
        out.push(char::from(ALPHABET[bits]));
    }
    let mut state = index
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(0xBF58_476D_1CE4_E5B9);
    for _ in 0..16 {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        let bits = usize::try_from((state >> 59) & 0x1F).unwrap_or(0);
        out.push(char::from(ALPHABET[bits]));
    }
    out
}

#[must_use]
pub fn generate_archived_multiline(seed: u64, target_bytes: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(target_bytes + 256);
    let mut line_no: u64 = 1;
    while out.len() < target_bytes {
        let tag = if line_no.is_multiple_of(97) {
            format!("NEEDLE_ARCHIVE_{seed:04}_{line_no:05}")
        } else {
            format!("trace_frame_{:06}", line_no.wrapping_mul(31) ^ seed)
        };
        let line = format!(
            "{line_no:06} | src/runtime/scheduler/tool_call.rs:{line_no} | {tag} | \
             elapsed_us={} bytes={} status=ok payload=alpha_beta_gamma_delta_epsilon\n",
            (line_no * 17 + seed) % 9_999,
            (line_no * 113 + seed) % 65_536,
        );
        out.extend_from_slice(line.as_bytes());
        line_no += 1;
    }
    out
}

#[must_use]
pub fn generate_agent_workload(
    agent_index: u64,
    target_jsonl_bytes: usize,
    subagent_count: usize,
    archived_count: usize,
) -> GeneratedAgent {
    let ulid = make_ulid(agent_index);
    let mut state = GeneratorState {
        agent_index,
        ulid: ulid.clone(),
        base_ts: 1_764_850_000_000_i64 + i64::try_from(agent_index).unwrap_or(0) * 60_000,
        records: Vec::new(),
        archived: Vec::new(),
        task_seqs: std::collections::HashMap::new(),
        seq: 0,
        jsonl_bytes: 0,
        archived_limit: archived_count,
    };

    let subagent_ids = (0..subagent_count)
        .map(|idx| match idx % 3 {
            0 => format!("0.{}", idx + 1),
            1 => format!("0.{idx}.1"),
            _ => format!("0.{}.2", idx.saturating_sub(1).max(1)),
        })
        .collect::<Vec<_>>();

    let mut turn: u64 = 0;
    while state.jsonl_bytes < target_jsonl_bytes {
        let task_id = if !subagent_ids.is_empty() && turn % 4 == 2 {
            let slot = usize::try_from(turn / 4).unwrap_or(0) % subagent_ids.len();
            subagent_ids[slot].as_str()
        } else {
            MAIN_TASK_ID
        };
        state.push_turn(task_id, turn);
        turn += 1;
    }

    while state.archived.len() < archived_count {
        state.push_archived_file();
    }

    GeneratedAgent {
        ulid,
        records: state.records,
        archived: state.archived,
    }
}

struct GeneratorState {
    agent_index: u64,
    ulid: String,
    base_ts: i64,
    records: Vec<AgentRecord>,
    archived: Vec<ArchivedArtifact>,
    task_seqs: std::collections::HashMap<String, u32>,
    seq: u64,
    jsonl_bytes: usize,
    archived_limit: usize,
}

impl GeneratorState {
    fn push(&mut self, task_id: &str, kind: RecordKind, payload: Value) {
        let task_seq_entry = self.task_seqs.entry(String::from(task_id)).or_insert(0);
        let task_seq = *task_seq_entry;
        *task_seq_entry += 1;
        let record = AgentRecord {
            seq: self.seq,
            task_id: String::from(task_id),
            task_seq,
            timestamp_ms: self.base_ts + i64::try_from(self.seq).unwrap_or(0) * 250,
            kind,
            payload,
        };
        self.jsonl_bytes += project_jsonl_line(&record).map_or(0, |line| line.len());
        self.records.push(record);
        self.seq += 1;
    }

    fn push_archived_file(&mut self) -> (String, String) {
        let idx = self.archived.len();
        let file_name = format!("{:04}-tool-output.txt", idx + 1);
        let full = generate_archived_multiline(
            self.agent_index * 100 + u64::try_from(idx).unwrap_or(0),
            ARCHIVED_SPILL_BYTES,
        );
        let preview_end = full.len().min(ARCHIVED_PREVIEW_CHARS);
        let preview = String::from_utf8_lossy(&full[..preview_end]).into_owned();
        self.archived.push(ArchivedArtifact {
            name: file_name.clone(),
            content: full,
        });
        (file_name, preview)
    }

    fn push_turn(&mut self, task_id: &str, turn: u64) {
        let agent_index = self.agent_index;
        let ulid = self.ulid.clone();
        let needle = if turn.is_multiple_of(23) {
            format!("NEEDLE_SESSION_{agent_index:03}_TURN_{turn:05}")
        } else {
            format!("topic_{agent_index}_{turn}")
        };
        let utf8_sample = if turn.is_multiple_of(11) {
            " — vérifié 日本語 🚀 Δt=42µs"
        } else {
            ""
        };
        self.push(
            task_id,
            RecordKind::InboxMessage,
            json!({
                "role": "user",
                "text": format!("Investigate {needle} in VFS overlay and verify compaction boundaries{utf8_sample}."),
            }),
        );
        let reasoning = build_repeated_block("reasoning_step", agent_index, turn, 1_800);
        self.push(
            task_id,
            RecordKind::Thinking,
            json!({ "round": turn + 1, "reasoning": reasoning }),
        );
        let tool_name = match turn % 4 {
            0 => "std/read",
            1 => "std/grep",
            2 => "bash/shell",
            _ => "std/dir",
        };
        let call_id = format!("call_{agent_index}_{turn}");
        self.push(
            task_id,
            RecordKind::AssistantToolCalls,
            json!({
                "round": turn + 1,
                "calls": [{
                    "id": call_id,
                    "name": tool_name,
                    "arguments": {
                        "path": format!("/@/agents/{ulid}/history.jsonl"),
                        "offset": -20,
                        "limit": 20,
                        "pattern": needle,
                    }
                }]
            }),
        );
        let result_text = if self.archived.len() < self.archived_limit && turn % 7 == 3 {
            let (file_name, preview) = self.push_archived_file();
            format!(
                "Here are the first {ARCHIVED_PREVIEW_CHARS} characters of the tool results; \
                 read the rest from /@/agents/{ulid}/archived/{file_name} using Read or Grep.\n\
                 {preview}"
            )
        } else {
            let body_size = match turn % 5 {
                0 => 400,
                1 => 1_200,
                2 => 3_200,
                3 => 900,
                _ => 6_000,
            };
            build_repeated_block(&needle, agent_index, turn, body_size)
        };
        self.push(
            task_id,
            RecordKind::ToolResult,
            json!({
                "call_id": call_id,
                "tool": tool_name,
                "is_error": false,
                "text": result_text,
            }),
        );
        self.push(
            task_id,
            RecordKind::AssistantReply,
            json!({
                "round": turn + 1,
                "text": format!(
                    "Checked {needle} via {tool_name}{utf8_sample}. \
                     See prior discussion in [VFS Storage Notes]({ulid}) and confirmed byte range alignment."
                ),
            }),
        );
        self.push(
            task_id,
            RecordKind::Metrics,
            json!({
                "round": turn + 1,
                "input_tokens": 12_000 + (turn % 50) * 400,
                "output_tokens": 350 + (turn % 20) * 45,
                "cache_read_tokens": 9_500,
                "latency_ms": 620 + (turn % 15) * 30,
            }),
        );
    }
}

fn build_repeated_block(tag: &str, agent_index: u64, turn: u64, target_len: usize) -> String {
    let mut text = String::with_capacity(target_len + 128);
    let mut part = 0u64;
    while text.len() < target_len {
        let segment = format!(
            "[{tag} a={agent_index} t={turn} p={part}] src/vfs/overlay.rs:{} offset={} len={} status=ok; ",
            (part * 13 + turn) % 1_200,
            part * 256,
            (part * 37) % 4_096,
        );
        text.push_str(&segment);
        part += 1;
    }
    text
}
