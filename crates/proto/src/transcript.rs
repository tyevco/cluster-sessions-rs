//! Reading Claude Code transcripts: where a safe upload ends, and what
//! catalog metadata the new lines carry.
//!
//! A transcript is JSON Lines. The fields used here, as written by current
//! builds (2026-12):
//!
//! | `type` | fields read |
//! |---|---|
//! | `user`, `assistant`, `system`, `attachment` | `cwd`, `gitBranch`, `timestamp`, `isSidechain` |
//! | `user` | `message.content` (first prompt, as a fallback summary) |
//! | `assistant` | `message.model` |
//! | `ai-title` | `aiTitle` |
//! | `custom-title` | `customTitle` (the user's `/rename`) |
//! | `agent-name` | `agentName` |
//!
//! [`usage_lines`] reads `message.id`, `message.model` and `message.usage`
//! from `assistant` lines, sidechains included.
//!
//! Every other line, and any line that does not parse, is skipped: the
//! format changes between builds, and backup must never stop on it.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The length of the longest prefix of `buf` that ends on a newline. Only
/// that much is uploaded, so a line Claude Code is still writing is never
/// split across chunks.
pub fn complete_prefix_len(buf: &[u8]) -> usize {
    buf.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1)
}

/// Longest summary kept from a first prompt.
const SUMMARY_MAX_CHARS: usize = 200;

/// Catalog fields learned from new transcript lines. Each field is the latest
/// value seen; `None` means the lines said nothing about it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMetaUpdate {
    pub cwd: Option<String>,
    pub git_branch: Option<String>,
    /// Claude Code's generated title.
    pub title: Option<String>,
    /// The title the user gave the session (`/rename`).
    #[serde(default)]
    pub custom_title: Option<String>,
    /// The session's agent name (a slug like `fix-the-build`).
    #[serde(default)]
    pub agent_name: Option<String>,
    /// The first user prompt, when no title has been seen yet.
    pub first_prompt: Option<String>,
    pub model: Option<String>,
    /// Main-thread user and assistant lines (subagent sidechains excluded).
    pub messages_added: u64,
    pub last_timestamp: Option<DateTime<Utc>>,
}

impl SessionMetaUpdate {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Folds every complete line of `chunk` in.
    pub fn observe_chunk(&mut self, chunk: &[u8]) {
        for line in chunk.split(|&b| b == b'\n') {
            self.observe_line(line);
        }
    }

    /// Folds one transcript line in. Blank or unparsable lines are ignored.
    pub fn observe_line(&mut self, line: &[u8]) {
        let Ok(v) = serde_json::from_slice::<Value>(line) else {
            return;
        };
        let str_field = |key: &str| v.get(key).and_then(Value::as_str).map(str::to_owned);

        match v.get("type").and_then(Value::as_str) {
            Some("ai-title") => {
                if let Some(t) = str_field("aiTitle") {
                    self.title = Some(t);
                }
                return;
            }
            Some("custom-title") => {
                if let Some(t) = str_field("customTitle").filter(|t| !t.trim().is_empty()) {
                    self.custom_title = Some(t);
                }
                return;
            }
            Some("agent-name") => {
                if let Some(t) = str_field("agentName").filter(|t| !t.trim().is_empty()) {
                    self.agent_name = Some(t);
                }
                return;
            }
            Some("user" | "assistant" | "system" | "attachment") => {}
            _ => return,
        }
        let kind = v["type"].as_str().unwrap_or_default();
        let sidechain = v.get("isSidechain").and_then(Value::as_bool) == Some(true);

        if let Some(cwd) = str_field("cwd") {
            self.cwd = Some(cwd);
        }
        if let Some(branch) = str_field("gitBranch").filter(|b| !b.is_empty()) {
            self.git_branch = Some(branch);
        }
        if let Some(ts) = str_field("timestamp").and_then(|t| t.parse().ok()) {
            self.last_timestamp = Some(ts);
        }
        if sidechain {
            return;
        }
        match kind {
            "user" => {
                self.messages_added += 1;
                if self.first_prompt.is_none() {
                    self.first_prompt = prompt_text(&v["message"]["content"]);
                }
            }
            "assistant" => {
                self.messages_added += 1;
                if let Some(m) = v["message"]["model"].as_str() {
                    self.model = Some(m.to_owned());
                }
            }
            _ => {}
        }
    }
}

/// The token usage one assistant line reports. Claude Code writes one line
/// per content block of a reply, each with the reply's `message.id` and its
/// usage, so a reply's usage is counted once per `message_id`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageLine {
    pub message_id: String,
    pub timestamp: Option<DateTime<Utc>>,
    pub model: Option<String>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_creation_input_tokens: u64,
    pub cache_read_input_tokens: u64,
}

/// The usage of every assistant line in `chunk` that has a `message.id` and
/// a `message.usage` (subagent sidechains too). Not deduplicated.
pub fn usage_lines(chunk: &[u8]) -> Vec<UsageLine> {
    chunk
        .split(|&b| b == b'\n')
        .filter_map(|line| {
            // Cheap filter before parsing: most lines carry no usage.
            if !contains(line, b"\"usage\"") {
                return None;
            }
            let v: Value = serde_json::from_slice(line).ok()?;
            if v.get("type").and_then(Value::as_str) != Some("assistant") {
                return None;
            }
            let m = v.get("message")?;
            let u = m.get("usage")?.as_object()?;
            let n = |k: &str| u.get(k).and_then(Value::as_u64).unwrap_or(0);
            Some(UsageLine {
                message_id: m.get("id")?.as_str().filter(|s| !s.is_empty())?.to_owned(),
                timestamp: v
                    .get("timestamp")
                    .and_then(Value::as_str)
                    .and_then(|t| t.parse().ok()),
                model: m.get("model").and_then(Value::as_str).map(str::to_owned),
                input_tokens: n("input_tokens"),
                output_tokens: n("output_tokens"),
                cache_creation_input_tokens: n("cache_creation_input_tokens"),
                cache_read_input_tokens: n("cache_read_input_tokens"),
            })
        })
        .collect()
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    hay.windows(needle.len()).any(|w| w == needle)
}

/// The text of a user message, trimmed and shortened, or `None` when it is
/// only tool results or empty.
fn prompt_text(content: &Value) -> Option<String> {
    let text = match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter(|p| p["type"] == "text")
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => return None,
    };
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    Some(text.chars().take(SUMMARY_MAX_CHARS).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_stops_at_last_newline() {
        assert_eq!(complete_prefix_len(b""), 0);
        assert_eq!(complete_prefix_len(b"{\"a\":1"), 0);
        assert_eq!(complete_prefix_len(b"{}\n{\"a\""), 3);
        assert_eq!(complete_prefix_len(b"{}\n{}\n"), 6);
    }

    #[test]
    fn collects_metadata_and_skips_noise() {
        let lines = concat!(
            r#"{"type":"mode","mode":"normal","sessionId":"s"}"#,
            "\n",
            "not json\n",
            r#"{"type":"user","cwd":"/workspace/app","gitBranch":"main","isSidechain":false,"timestamp":"2026-12-04T17:56:30.000Z","message":{"role":"user","content":"  fix the build  "}}"#,
            "\n",
            r#"{"type":"assistant","cwd":"/workspace/app","gitBranch":"main","isSidechain":false,"message":{"model":"claude-opus-5-5","content":[]}}"#,
            "\n",
            r#"{"type":"user","cwd":"/workspace/app","isSidechain":true,"message":{"content":"subagent prompt"}}"#,
            "\n",
            r#"{"type":"user","cwd":"/workspace/app","gitBranch":"fix","isSidechain":false,"message":{"content":[{"type":"tool_result","content":"ok"}]}}"#,
            "\n",
            r#"{"type":"ai-title","aiTitle":"Fix the build","sessionId":"s"}"#,
            "\n",
            r#"{"type":"agent-name","agentName":"fix-the-build","sessionId":"s"}"#,
            "\n",
            r#"{"type":"custom-title","customTitle":"build fixer","sessionId":"s"}"#,
            "\n",
            r#"{"type":"custom-title","customTitle":"  ","sessionId":"s"}"#,
            "\n",
        );
        let mut m = SessionMetaUpdate::default();
        m.observe_chunk(lines.as_bytes());

        assert_eq!(m.cwd.as_deref(), Some("/workspace/app"));
        assert_eq!(m.git_branch.as_deref(), Some("fix"));
        assert_eq!(m.first_prompt.as_deref(), Some("fix the build"));
        assert_eq!(m.title.as_deref(), Some("Fix the build"));
        assert_eq!(m.agent_name.as_deref(), Some("fix-the-build"));
        assert_eq!(m.custom_title.as_deref(), Some("build fixer"));
        assert_eq!(m.model.as_deref(), Some("claude-opus-5-5"));
        assert_eq!(m.messages_added, 3);
        assert!(m.last_timestamp.is_some());
    }

    #[test]
    fn usage_comes_from_assistant_lines_with_an_id() {
        let lines = concat!(
            r#"{"type":"assistant","timestamp":"2026-12-04T17:56:30.000Z","isSidechain":false,"message":{"id":"msg_1","model":"claude-opus-5-5","usage":{"input_tokens":2,"output_tokens":10,"cache_creation_input_tokens":300,"cache_read_input_tokens":4000,"service_tier":"standard"}}}"#,
            "\n",
            // A second content block of the same reply: same id, same usage.
            r#"{"type":"assistant","isSidechain":false,"message":{"id":"msg_1","model":"claude-opus-5-5","usage":{"input_tokens":2,"output_tokens":10}}}"#,
            "\n",
            r#"{"type":"assistant","isSidechain":true,"message":{"id":"msg_2","model":"claude-haiku-4-5","usage":{"input_tokens":5,"output_tokens":1}}}"#,
            "\n",
            r#"{"type":"assistant","message":{"model":"m","usage":{"input_tokens":5}}}"#,
            "\n",
            r#"{"type":"user","message":{"id":"msg_3","usage":{"input_tokens":5}}}"#,
            "\n",
            "{\"usage\": not json\n",
        );
        let u = usage_lines(lines.as_bytes());
        assert_eq!(u.len(), 3);
        assert_eq!(
            u[0],
            UsageLine {
                message_id: "msg_1".into(),
                timestamp: Some("2026-12-04T17:56:30Z".parse().unwrap()),
                model: Some("claude-opus-5-5".into()),
                input_tokens: 2,
                output_tokens: 10,
                cache_creation_input_tokens: 300,
                cache_read_input_tokens: 4000,
            }
        );
        assert_eq!(u[1].message_id, "msg_1");
        assert_eq!(u[2].message_id, "msg_2");
        assert_eq!(u[2].model.as_deref(), Some("claude-haiku-4-5"));
    }

    #[test]
    fn first_prompt_skips_tool_results_and_is_capped() {
        let mut m = SessionMetaUpdate::default();
        m.observe_line(br#"{"type":"user","message":{"content":[{"type":"tool_result"}]}}"#);
        assert_eq!(m.first_prompt, None);
        let long = "x".repeat(500);
        m.observe_line(
            format!(
                r#"{{"type":"user","message":{{"content":[{{"type":"text","text":"{long}"}}]}}}}"#
            )
            .as_bytes(),
        );
        assert_eq!(m.first_prompt.map(|p| p.len()), Some(SUMMARY_MAX_CHARS));
    }
}
