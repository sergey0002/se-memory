//! Claude Code bulk JSONL importer (task 22, spec §8.3, FR-1.5).
//!
//! Walks an entire `~/.claude/projects/**/*.jsonl` tree (including
//! `subagents/agent-*.jsonl`) with no Matrix-replay 20-pair cap. It reuses the
//! task-19 [`TranscriptParser`] and its deterministic
//! `sha256(session_id:uuid|ordinal)` event ids, registers every session through
//! the task-18 `SessionRegistry`, preserves original timestamps and keeps the
//! same event ids as the live tailer so bulk and live overlap deduplicates
//! safely in both orders (audit B5).

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use serde_json::Map;

use crate::transcript::{
    CompactionRecord, HARNESS_CLAUDE_CODE, ParsedItem, TranscriptMessage, TranscriptParser,
};

use super::common::{
    ImportError, ImportOptions, ParsedExport, ParsedMessage, ParsedRecord, ParticipantSpec,
    PostCommitInfo, SessionSpec, collect_jsonl_files, expand_tilde,
};

enum BoundedLine {
    Eof,
    Line(Vec<u8>),
    Oversized,
}

fn read_bounded_line(
    reader: &mut BufReader<std::fs::File>,
    max: usize,
) -> std::io::Result<BoundedLine> {
    let mut line = Vec::new();
    let mut oversized = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if oversized {
                BoundedLine::Oversized
            } else if line.is_empty() {
                BoundedLine::Eof
            } else {
                BoundedLine::Line(line)
            });
        }
        if let Some(position) = available.iter().position(|byte| *byte == b'\n') {
            let chunk = &available[..position];
            if !oversized && line.len() + chunk.len() <= max {
                line.extend_from_slice(chunk);
            } else {
                oversized = true;
            }
            reader.consume(position + 1);
            return Ok(if oversized {
                BoundedLine::Oversized
            } else {
                BoundedLine::Line(line)
            });
        }
        let length = available.len();
        if !oversized && line.len() + length <= max {
            line.extend_from_slice(available);
        } else {
            oversized = true;
            line.clear();
        }
        reader.consume(length);
    }
}

fn merge_session(specs: &mut HashMap<String, SessionSpec>, spec: SessionSpec) {
    specs
        .entry(spec.external_session_id.clone())
        .and_modify(|existing| {
            if existing.parent_external_session_id.is_none() {
                existing.parent_external_session_id = spec.parent_external_session_id.clone();
            }
            if (existing.agent_kind.is_none() || existing.agent_kind.as_deref() == Some("main"))
                && spec.agent_kind.is_some()
            {
                existing.agent_kind = spec.agent_kind.clone();
            }
            if existing.cwd.is_none() {
                existing.cwd = spec.cwd.clone();
            }
            if existing.model.is_none() {
                existing.model = spec.model.clone();
            }
            if spec.started_ts > 0
                && (existing.started_ts == 0 || spec.started_ts < existing.started_ts)
            {
                existing.started_ts = spec.started_ts;
            }
            if existing.title.is_none() {
                existing.title = spec.title.clone();
            }
        })
        .or_insert(spec);
}

fn session_spec_for_message(message: &TranscriptMessage) -> SessionSpec {
    let title = message
        .session_id
        .rsplit('/')
        .next()
        .unwrap_or(&message.session_id)
        .to_string();
    SessionSpec {
        harness: message.harness.clone(),
        external_session_id: message.session_id.clone(),
        parent_external_session_id: message.parent_session_id.clone(),
        agent_kind: message.agent_kind.clone(),
        cwd: message.cwd.clone(),
        model: message.model.clone(),
        started_ts: message.ts,
        title: Some(title),
    }
}

fn session_spec_for_compaction(marker: &CompactionRecord) -> SessionSpec {
    let title = marker
        .session_id
        .rsplit('/')
        .next()
        .unwrap_or(&marker.session_id)
        .to_string();
    SessionSpec {
        harness: marker.harness.clone(),
        external_session_id: marker.session_id.clone(),
        parent_external_session_id: marker.parent_session_id.clone(),
        agent_kind: marker.agent_kind.clone(),
        cwd: None,
        model: None,
        started_ts: marker.ts,
        title: Some(title),
    }
}

fn parsed_from_message(message: &TranscriptMessage) -> ParsedMessage {
    let normalized = message.to_normalized_event(&message.session_id);
    let mut parsed = ParsedMessage::message(
        message.session_id.clone(),
        message.record_key.clone(),
        normalized.ts,
        normalized.json.clone(),
    );
    parsed.event_id_override = Some(normalized.event_id.clone());
    parsed.event_type = normalized.event_type;
    parsed.sender = normalized.sender.map(|role| {
        let mut spec = ParticipantSpec::new(role.clone());
        spec.display_name = Some(role);
        spec
    });
    if let Some(content) = normalized.content.as_object() {
        parsed.msg_type = content
            .get("msgtype")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        parsed.body = content
            .get("body")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        if let Some(transcript) = content.get("transcript") {
            parsed
                .extra_content
                .insert("transcript".to_string(), transcript.clone());
        }
    }
    parsed.post_commit = Some(PostCommitInfo::Transcript(message.clone()));
    parsed
}

fn parsed_from_compaction(marker: &CompactionRecord) -> ParsedMessage {
    let normalized = marker.to_normalized_event(&marker.session_id);
    let mut parsed = ParsedMessage::message(
        marker.session_id.clone(),
        marker.record_key.clone(),
        normalized.ts,
        normalized.json.clone(),
    );
    parsed.event_id_override = Some(normalized.event_id.clone());
    parsed.event_type = normalized.event_type;
    parsed.msg_type = None;
    parsed.body = None;
    parsed.sender = normalized.sender.map(|role| {
        let mut spec = ParticipantSpec::new(role.clone());
        spec.display_name = Some(role);
        spec
    });
    parsed.extra_content = normalized
        .content
        .as_object()
        .cloned()
        .unwrap_or_else(Map::new);
    parsed.post_commit = Some(PostCommitInfo::Compaction(marker.clone()));
    parsed
}

pub(crate) fn parse_export(options: &ImportOptions) -> Result<ParsedExport, ImportError> {
    let raw_path = options.path.to_string_lossy();
    let path = expand_tilde(&raw_path).ok_or_else(|| {
        ImportError::InvalidPath(format!(
            "cannot expand import path '{}'",
            options.path.display()
        ))
    })?;
    let explicit_file = path.is_file();
    let files: Vec<PathBuf> = if explicit_file {
        if path.extension().and_then(|ext| ext.to_str()) != Some("jsonl") {
            return Err(ImportError::InvalidInput(format!(
                "claude-jsonl import expects a .jsonl file or directory, got {}",
                path.display()
            )));
        }
        vec![path]
    } else if path.is_dir() {
        let mut files = Vec::new();
        collect_jsonl_files(&path, &mut files);
        if files.is_empty() {
            return Err(ImportError::InvalidInput(format!(
                "no .jsonl transcript files found under {}",
                path.display()
            )));
        }
        // Main session files first so a subagent never races ahead of its
        // parent when both are present; the SessionRegistry still creates a
        // parent placeholder if only a subagent file exists.
        files.sort_by(|left, right| {
            let left_sub = left
                .components()
                .any(|component| component.as_os_str() == "subagents");
            let right_sub = right
                .components()
                .any(|component| component.as_os_str() == "subagents");
            (left_sub, left).cmp(&(right_sub, right))
        });
        files
    } else {
        return Err(ImportError::InvalidPath(format!(
            "path does not exist: {}",
            path.display()
        )));
    };

    let mut export = ParsedExport {
        ..ParsedExport::default()
    };
    let mut sessions: HashMap<String, SessionSpec> = HashMap::new();
    for file in files {
        export.files += 1;
        let handle = match std::fs::File::open(&file) {
            Ok(handle) => handle,
            Err(error) => {
                export
                    .errors
                    .push(format!("open {}: {error}", file.display()));
                continue;
            }
        };
        let mut reader = BufReader::new(handle);
        let mut parser = TranscriptParser::new(HARNESS_CLAUDE_CODE, Some(&file));
        let mut line_number = 0usize;
        loop {
            let line = match read_bounded_line(&mut reader, options.max_line_bytes) {
                Ok(line) => line,
                Err(error) => {
                    export
                        .errors
                        .push(format!("read {}: {error}", file.display()));
                    break;
                }
            };
            match line {
                BoundedLine::Eof => break,
                BoundedLine::Oversized => {
                    line_number += 1;
                    export.errors.push(format!(
                        "{}:{}: line exceeds max_line_bytes ({})",
                        file.display(),
                        line_number,
                        options.max_line_bytes
                    ));
                }
                BoundedLine::Line(mut bytes) => {
                    line_number += 1;
                    if bytes.ends_with(b"\r") {
                        bytes.pop();
                    }
                    let text = match std::str::from_utf8(&bytes) {
                        Ok(text) => text,
                        Err(error) => {
                            export.errors.push(format!(
                                "{}:{}: non-UTF8 line: {error}",
                                file.display(),
                                line_number
                            ));
                            continue;
                        }
                    };
                    if text.trim().is_empty() {
                        continue;
                    }
                    match parser.parse_line(text) {
                        Ok(items) => {
                            for item in items {
                                match item {
                                    ParsedItem::Message(message) => {
                                        merge_session(
                                            &mut sessions,
                                            session_spec_for_message(&message),
                                        );
                                        export.records.push(ParsedRecord::Message(
                                            parsed_from_message(&message),
                                        ));
                                    }
                                    ParsedItem::Compaction(marker) => {
                                        merge_session(
                                            &mut sessions,
                                            session_spec_for_compaction(&marker),
                                        );
                                        export.records.push(ParsedRecord::Message(
                                            parsed_from_compaction(&marker),
                                        ));
                                    }
                                }
                            }
                        }
                        Err(error) => export.errors.push(format!(
                            "{}:{}: {error}",
                            file.display(),
                            line_number
                        )),
                    }
                }
            }
        }
    }
    if explicit_file && !export.errors.is_empty() {
        return Err(ImportError::InvalidInput(
            export.errors.first().cloned().unwrap_or_default(),
        ));
    }
    let mut session_list: Vec<SessionSpec> = sessions.into_values().collect();
    session_list.sort_by(|a, b| a.external_session_id.cmp(&b.external_session_id));
    export.sessions = session_list;
    Ok(export)
}
