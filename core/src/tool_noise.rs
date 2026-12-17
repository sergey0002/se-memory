//! Tool-noise normalization policy (task 19, source §3.2/§5.6).
//!
//! Full text is always preserved in `events.json`; `messages.text_body`
//! keeps the original projection and `messages.normalized_body` stores the
//! search/budget projection:
//! - user messages: complete;
//! - assistant decisions: complete (priority);
//! - `tool_use` arguments: short summary (budget);
//! - file/tool dumps: head snippet + truncation marker within budget;
//! - test logs: only error/warning/fatal lines + tail (budget);
//! - repeated large outputs: deduplicated with a pointer to the first event
//!   (`metadata.duplicate_of`).

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::NormalizationConfig;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedBody {
    /// Search/budget projection stored in `messages.normalized_body`.
    pub text: String,
    /// `user|decision|assistant|tool_use_args|tool_result|test_log|file_dump|duplicate|attachment|system`.
    pub class: String,
    pub truncated: bool,
    /// Hash of the full tool output when dedup applies.
    pub content_hash: Option<String>,
    /// First event with the same output (repeated output dedup).
    pub duplicate_of: Option<String>,
}

fn truncate_chars(text: &str, budget: usize) -> (String, bool) {
    let count = text.chars().count();
    if count <= budget {
        return (text.to_string(), false);
    }
    let kept: String = text.chars().take(budget).collect();
    (kept, true)
}

/// Stable hash for repeated-output detection (full unnormalized tool text).
pub fn tool_output_hash(role: &str, kind: &str, text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(role.as_bytes());
    hasher.update(b":");
    hasher.update(kind.as_bytes());
    hasher.update(b":");
    hasher.update(text.as_bytes());
    hex::encode(hasher.finalize())
}

fn looks_like_test_log(text: &str) -> bool {
    let lower = text.to_lowercase();
    let head: String = lower.chars().take(8000).collect();
    let markers = [
        "test result:",
        "running ",
        "tests failed",
        "failures:",
        "pytest",
        "cargo test",
        "error[",
        "--- fail:",
    ];
    markers
        .iter()
        .filter(|marker| head.contains(**marker))
        .count()
        >= 2
        || head.contains("test result:")
        || head.contains("failures:")
}

fn normalize_test_log(text: &str, budget: usize) -> (String, bool) {
    let lines: Vec<&str> = text.lines().collect();
    let total = lines.len();
    let mut selected: Vec<String> = Vec::new();
    for line in &lines {
        let lower = line.to_lowercase();
        if [
            "error",
            "fail",
            "panic",
            "assert",
            "warning",
            "exception",
            "traceback",
            "fatal",
            "abort",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
        {
            selected.push((*line).to_string());
        }
    }
    let tail_start = total.saturating_sub(20);
    for line in &lines[tail_start..] {
        if !selected.iter().any(|existing| existing == line) {
            selected.push((*line).to_string());
        }
    }
    let header = format!(
        "[test log normalized: {}/{} lines (errors + tail), full text in events.json]",
        selected.len(),
        total
    );
    let mut result = header;
    let mut truncated = false;
    for line in selected {
        if result.chars().count() + line.chars().count() + 1 > budget {
            truncated = true;
            break;
        }
        result.push('\n');
        result.push_str(&line);
    }
    if truncated {
        result.push_str("\n…[truncated test log; full text in events.json]");
    }
    (result, truncated || total > 0)
}

/// Normalize one message for `messages.normalized_body`. Pure/deterministic;
/// repeated-output lookup across events is supplied via `duplicate_of`.
pub fn normalize_message(
    role: &str,
    kind: &str,
    text: &str,
    cfg: &NormalizationConfig,
    duplicate_of: Option<&str>,
) -> NormalizedBody {
    let full_len = text.chars().count();
    if let Some(first) = duplicate_of {
        let hash = if role == "tool" && full_len >= cfg.repeated_min_chars {
            Some(tool_output_hash(role, kind, text))
        } else {
            None
        };
        return NormalizedBody {
            text: format!("[repeated output; first seen in event {first}]"),
            class: "duplicate".to_string(),
            truncated: true,
            content_hash: hash,
            duplicate_of: Some(first.to_string()),
        };
    }

    match (role, kind) {
        ("user", _) => NormalizedBody {
            text: text.to_string(),
            class: "user".to_string(),
            truncated: false,
            content_hash: None,
            duplicate_of: None,
        },
        ("assistant", "decision") => NormalizedBody {
            text: text.to_string(),
            class: "decision".to_string(),
            truncated: false,
            content_hash: None,
            duplicate_of: None,
        },
        ("assistant", "tool_use") => {
            let (kept, truncated) = truncate_chars(text, cfg.tool_args_budget_chars);
            let body = if truncated {
                format!(
                    "{kept}…[truncated tool args: {full_len} chars total; full text in events.json]"
                )
            } else {
                kept
            };
            NormalizedBody {
                text: body,
                class: "tool_use_args".to_string(),
                truncated,
                content_hash: None,
                duplicate_of: None,
            }
        }
        ("assistant", _) => NormalizedBody {
            text: text.to_string(),
            class: "assistant".to_string(),
            truncated: false,
            content_hash: None,
            duplicate_of: None,
        },
        ("tool", _) => {
            let hash =
                (full_len >= cfg.repeated_min_chars).then(|| tool_output_hash(role, kind, text));
            if looks_like_test_log(text) {
                let (body, truncated) = normalize_test_log(text, cfg.test_log_budget_chars);
                return NormalizedBody {
                    text: body,
                    class: "test_log".to_string(),
                    truncated,
                    content_hash: hash,
                    duplicate_of: None,
                };
            }
            let numeric_hash = hash;
            if full_len > cfg.dump_budget_chars {
                let kept: String = text.chars().take(cfg.dump_budget_chars).collect();
                let omitted = full_len.saturating_sub(cfg.dump_budget_chars);
                let body = format!(
                    "{kept}\n…[truncated dump: {omitted} chars omitted, {full_len} chars total; full text in events.json]"
                );
                NormalizedBody {
                    text: body,
                    class: "file_dump".to_string(),
                    truncated: true,
                    content_hash: numeric_hash,
                    duplicate_of: None,
                }
            } else {
                let class = if kind == "attachment" {
                    "attachment"
                } else if kind == "system" {
                    "system"
                } else {
                    "tool_result"
                };
                NormalizedBody {
                    text: text.to_string(),
                    class: class.to_string(),
                    truncated: false,
                    content_hash: numeric_hash,
                    duplicate_of: None,
                }
            }
        }
        _ => NormalizedBody {
            text: text.to_string(),
            class: "assistant".to_string(),
            truncated: false,
            content_hash: None,
            duplicate_of: None,
        },
    }
}

/// Build the full derived metadata object for a message row. Existing
/// ingest metadata (including `content` and flattened transcript fields) is
/// preserved.
pub fn derived_metadata(
    existing: Option<&str>,
    role: &str,
    kind: &str,
    normalized: &NormalizedBody,
    token_count: usize,
    salience: f64,
    estimator_meta: Value,
) -> Value {
    let mut object = existing
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    object.insert("role".to_string(), json!(role));
    object.insert("kind".to_string(), json!(kind));
    object.insert("noise_class".to_string(), json!(normalized.class));
    object.insert(
        "normalized_truncated".to_string(),
        json!(normalized.truncated),
    );
    object.insert(
        "normalized_chars".to_string(),
        json!(normalized.text.chars().count()),
    );
    object.insert("token_count".to_string(), json!(token_count));
    object.insert("salience".to_string(), json!(salience));
    if let Some(hash) = &normalized.content_hash {
        object.insert("content_hash".to_string(), json!(hash));
    }
    if let Some(first) = &normalized.duplicate_of {
        object.insert("duplicate_of".to_string(), json!(first));
    }
    if let Some(extra) = estimator_meta.as_object() {
        for (key, value) in extra {
            object.insert(key.clone(), value.clone());
        }
    }
    Value::Object(object)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> NormalizationConfig {
        NormalizationConfig {
            dump_budget_chars: 200,
            test_log_budget_chars: 150,
            tool_args_budget_chars: 40,
            repeated_min_chars: 100,
        }
    }

    #[test]
    fn user_and_decision_are_kept_complete_while_tool_args_are_short() {
        let long = "x".repeat(500);
        let user = normalize_message("user", "message", &long, &cfg(), None);
        assert_eq!(user.text, long);
        assert!(!user.truncated);
        let decision = normalize_message("assistant", "decision", &long, &cfg(), None);
        assert_eq!(decision.text, long);
        let args = normalize_message("assistant", "tool_use", &long, &cfg(), None);
        assert_eq!(args.class, "tool_use_args");
        assert!(args.truncated);
        assert!(args.text.chars().count() < 200);
    }

    #[test]
    fn dump_is_truncated_and_duplicate_references_first_event() {
        let dump = format!("HEAD-SNIPPET {}", "noise ".repeat(200));
        let first = normalize_message("tool", "tool_result", &dump, &cfg(), None);
        assert_eq!(first.class, "file_dump");
        assert!(first.text.starts_with("HEAD-SNIPPET"));
        assert!(first.text.contains("truncated dump"));
        assert!(first.content_hash.is_some());
        let second = normalize_message("tool", "tool_result", &dump, &cfg(), Some("ev-1"));
        assert_eq!(second.class, "duplicate");
        assert_eq!(second.duplicate_of.as_deref(), Some("ev-1"));
        assert!(second.text.contains("ev-1"));
    }

    #[test]
    fn test_log_keeps_errors_and_tail_only() {
        let mut log = String::from("running 3 tests\n");
        for index in 0..100 {
            log.push_str(&format!("test case_{index} ... ok\n"));
        }
        log.push_str("FAILED test_broken\n");
        let normalized = normalize_message("tool", "tool_result", &log, &cfg(), None);
        assert_eq!(normalized.class, "test_log");
        assert!(normalized.text.contains("FAILED test_broken"));
        assert!(!normalized.text.contains("case_10 "));
        assert!(normalized.text.chars().count() <= 400);
    }
}
