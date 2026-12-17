//! Telegram Desktop `result.json` importer (task 22, spec §8.3, FR-1.5).
//!
//! Supports both a single-chat `result.json` (`messages` at the root) and a
//! full export with `chats.list` where each chat carries its own `messages`.
//! The full raw message object is kept verbatim in `events.json`; only known
//! fields are projected into the Matrix-shaped content (audit C8).

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use super::common::{
    ChatSpec, ImportError, ImportOptions, MediaKind, MediaSpec, ParsedExport, ParsedMessage,
    ParsedRecord, ParticipantSpec, collect_files_with_name, expand_tilde, json_id_string,
    parse_timestamp_ms, resolve_safe_relative, value_string,
};

fn normalize_chat_type(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.contains("saved") {
        "saved".to_string()
    } else if lower.contains("channel") {
        "channel".to_string()
    } else if lower.contains("group") {
        "group".to_string()
    } else if lower.is_empty()
        || lower.contains("personal")
        || lower.contains("private")
        || lower.contains("bot")
        || lower.contains("user")
    {
        "private".to_string()
    } else {
        let truncated: String = lower.chars().take(32).collect();
        truncated
    }
}

fn join_text(value: Option<&Value>) -> (String, Option<Value>) {
    match value {
        None | Some(Value::Null) => (String::new(), None),
        Some(Value::String(text)) => (text.clone(), None),
        Some(Value::Array(parts)) => {
            let mut text = String::new();
            for part in parts {
                match part {
                    Value::String(chunk) => text.push_str(chunk),
                    Value::Object(object) => {
                        if let Some(chunk) = object.get("text").and_then(Value::as_str) {
                            text.push_str(chunk);
                        } else if let Some(chunk) = object.get("plain_text").and_then(Value::as_str)
                        {
                            text.push_str(chunk);
                        }
                    }
                    other => {
                        if let Some(chunk) = other.as_str() {
                            text.push_str(chunk);
                        }
                    }
                }
            }
            (text, Some(Value::Array(parts.clone())))
        }
        Some(Value::Object(object)) => (
            object
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            None,
        ),
        Some(other) => (other.to_string(), None),
    }
}

fn action_text(action: Option<&Value>) -> String {
    let Some(action) = action else {
        return String::new();
    };
    match action {
        Value::String(text) => text.clone(),
        Value::Object(object) => {
            let kind = object
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("service");
            let mut parts = Vec::new();
            for key in ["text", "title", "members", "message", "reason"] {
                if let Some(value) = object.get(key) {
                    match value {
                        Value::String(text) if !text.trim().is_empty() => parts.push(text.clone()),
                        Value::Array(items) => {
                            let names: Vec<String> = items
                                .iter()
                                .filter_map(|item| match item {
                                    Value::String(text) => Some(text.clone()),
                                    Value::Object(obj) => obj
                                        .get("name")
                                        .or_else(|| obj.get("text"))
                                        .and_then(Value::as_str)
                                        .map(str::to_string),
                                    _ => None,
                                })
                                .collect();
                            if !names.is_empty() {
                                parts.push(names.join(", "));
                            }
                        }
                        _ => {}
                    }
                }
            }
            if parts.is_empty() {
                kind.to_string()
            } else {
                format!("{kind}: {}", parts.join(" "))
            }
        }
        other => other.to_string(),
    }
}

fn media_from_path(
    base_dir: &Path,
    raw_path: &str,
    filename: Option<String>,
    mime_hint: Option<String>,
    kind: MediaKind,
    size_hint: Option<i64>,
) -> Option<MediaSpec> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.starts_with('(') {
        return None;
    }
    let resolved_path = resolve_safe_relative(base_dir, trimmed);
    let filename = filename.or_else(|| {
        Path::new(trimmed)
            .file_name()
            .and_then(|name| name.to_str())
            .map(str::to_string)
    });
    Some(MediaSpec {
        source_path: trimmed.to_string(),
        resolved_path,
        filename,
        mime_hint,
        kind,
        size_hint,
    })
}

fn media_kind_from_hint(hint: Option<&str>, path: &str) -> MediaKind {
    let lower_hint = hint.unwrap_or("").to_ascii_lowercase();
    let lower_path = path.to_ascii_lowercase();
    if lower_hint.contains("photo")
        || lower_hint.contains("image")
        || lower_hint.contains("sticker")
        || lower_path.ends_with(".jpg")
        || lower_path.ends_with(".jpeg")
        || lower_path.ends_with(".png")
        || lower_path.ends_with(".webp")
    {
        MediaKind::Image
    } else if lower_hint.contains("video")
        || lower_path.ends_with(".mp4")
        || lower_path.ends_with(".mov")
    {
        MediaKind::Video
    } else if lower_hint.contains("audio")
        || lower_hint.contains("voice")
        || lower_path.ends_with(".ogg")
        || lower_path.ends_with(".mp3")
        || lower_path.ends_with(".wav")
    {
        MediaKind::Audio
    } else {
        MediaKind::File
    }
}

fn push_media(media: &mut Vec<MediaSpec>, spec: Option<MediaSpec>) {
    if let Some(spec) = spec
        && !media
            .iter()
            .any(|existing| existing.source_path == spec.source_path)
    {
        media.push(spec);
    }
}

fn extract_media(
    value: &Map<String, Value>,
    base_dir: &Path,
    media_type: Option<&str>,
) -> Vec<MediaSpec> {
    let mut media = Vec::new();
    for (key, kind) in [
        ("photo", MediaKind::Image),
        ("video_file", MediaKind::Video),
        ("audio_file", MediaKind::Audio),
        ("voice_message", MediaKind::Audio),
        ("video_message", MediaKind::Video),
        ("sticker", MediaKind::Image),
    ] {
        if let Some(raw) = value_string(value.get(key)) {
            push_media(
                &mut media,
                media_from_path(base_dir, &raw, None, None, kind, None),
            );
        }
    }
    if let Some(raw) = value_string(value.get("file")) {
        let kind = media_kind_from_hint(media_type, &raw);
        push_media(
            &mut media,
            media_from_path(
                base_dir,
                &raw,
                value_string(value.get("file_name"))
                    .or_else(|| value_string(value.get("file_unique_id"))),
                value_string(value.get("mime_type")),
                kind,
                value.get("file_size").and_then(Value::as_i64),
            ),
        );
    }
    for (key, kind) in [
        ("media_path", MediaKind::File),
        ("attachment", MediaKind::File),
    ] {
        if let Some(raw) = value_string(value.get(key)) {
            push_media(
                &mut media,
                media_from_path(base_dir, &raw, None, None, kind, None),
            );
        }
    }
    media
}

fn sender_for_message(value: &Map<String, Value>) -> Option<ParticipantSpec> {
    let from_id = value.get("from_id").and_then(json_id_string);
    let from_name = value_string(value.get("from"));
    let actor_id = value.get("actor_id").and_then(json_id_string);
    let actor_name = value_string(value.get("actor"));
    let external_id = from_id
        .or_else(|| actor_id.clone())
        .or_else(|| from_name.clone())
        .or_else(|| actor_name.clone())?;
    let display_name = from_name.or(actor_name);
    let mut spec = ParticipantSpec::new(external_id.clone());
    spec.display_name = display_name;
    spec.username = value_string(value.get("username"));
    Some(spec)
}

fn message_mentions(value: &Map<String, Value>) -> Vec<ParticipantSpec> {
    let mut mentions = Vec::new();
    let mut push_spec = |id: String, name: Option<String>| {
        let id = id.trim().to_string();
        if id.is_empty() {
            return;
        }
        let mut spec = ParticipantSpec::new(id);
        spec.display_name = name;
        if !mentions
            .iter()
            .any(|existing: &ParticipantSpec| existing.external_id == spec.external_id)
        {
            mentions.push(spec);
        }
    };
    let mut process_entities = |items: &[Value]| {
        for item in items {
            let Some(object) = item.as_object() else {
                continue;
            };
            let entity_type = object.get("type").and_then(Value::as_str).unwrap_or("");
            if entity_type != "text_mention" && entity_type != "mention" {
                continue;
            }
            let user = object.get("user");
            let id = if entity_type == "mention" {
                object.get("user_id").and_then(json_id_string).or_else(|| {
                    object
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|text| text.starts_with('@'))
                        .map(str::to_string)
                })
            } else {
                user.and_then(|user| user.get("id"))
                    .and_then(json_id_string)
                    .or_else(|| object.get("user_id").and_then(json_id_string))
                    .or_else(|| {
                        object
                            .get("text")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|text| !text.is_empty())
                            .map(str::to_string)
                    })
            };
            let name = user
                .and_then(|user| {
                    user.get("first_name")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| user.get("name").and_then(Value::as_str).map(str::to_string))
                })
                .or_else(|| {
                    object
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                });
            if let Some(id) = id {
                push_spec(id, name);
            }
        }
    };
    if let Some(entities) = value.get("text_entities").and_then(Value::as_array) {
        process_entities(entities);
    }
    if let Some(entities) = value.get("entities").and_then(Value::as_array) {
        process_entities(entities);
    }
    // Real Telegram Desktop `text` entity-array stores entity objects inline
    // (`{"type":"mention",...}`) alongside plain strings.
    if let Some(parts) = value.get("text").and_then(Value::as_array) {
        let entity_objects: Vec<Value> = parts
            .iter()
            .filter(|part| part.is_object())
            .cloned()
            .collect();
        process_entities(&entity_objects);
    }
    if let Some(mentions_value) = value.get("mentions").and_then(Value::as_array) {
        for item in mentions_value {
            match item {
                Value::String(text) => push_spec(text.clone(), None),
                Value::Object(object) => {
                    let id = object
                        .get("user_id")
                        .or_else(|| object.get("id"))
                        .or_else(|| object.get("user"))
                        .and_then(json_id_string)
                        .or_else(|| object.get("name").and_then(json_id_string));
                    let name = object
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    if let Some(id) = id {
                        push_spec(id, name);
                    }
                }
                _ => {}
            }
        }
    }
    mentions
}

fn parse_local_timestamp_ms(value: &Value) -> Option<i64> {
    if let Some(ts) = parse_timestamp_ms(Some(value)) {
        return Some(ts);
    }
    if let Value::String(text) = value {
        let trimmed = text.trim();
        for format in [
            "%Y-%m-%dT%H:%M:%S%.f",
            "%Y-%m-%d %H:%M:%S%.f",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
        ] {
            if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(trimmed, format) {
                return Some(naive.and_utc().timestamp_millis());
            }
        }
    }
    None
}

fn edited_timestamp_ms(object: &Map<String, Value>) -> Option<i64> {
    // Telegram Desktop exports `edited_unixtime` (Unix seconds) alongside a
    // local ISO `edited` string without timezone; prefer the unambiguous
    // unixtime and fall back to parsing local `edited` / `edit_date`.
    if let Some(unixtime) = object
        .get("edited_unixtime")
        .filter(|value| !value.is_null())
        && let Some(ts) = parse_timestamp_ms(Some(unixtime))
    {
        return Some(ts);
    }
    if let Some(edited) = object.get("edited").filter(|value| !value.is_null())
        && let Some(ts) = parse_local_timestamp_ms(edited)
    {
        return Some(ts);
    }
    object
        .get("edit_date")
        .filter(|value| !value.is_null())
        .and_then(|value| parse_timestamp_ms(Some(value)))
}

fn parse_message(
    value: &Value,
    chat_external_id: &str,
    base_dir: &Path,
    index: usize,
    errors: &mut Vec<String>,
) -> Option<ParsedRecord> {
    let Some(object) = value.as_object() else {
        errors.push(format!(
            "telegram chat {chat_external_id}: message #{index} is not an object"
        ));
        return None;
    };
    let Some(message_id) = object.get("id").and_then(json_id_string) else {
        errors.push(format!(
            "telegram chat {chat_external_id}: message #{index} has no id"
        ));
        return None;
    };
    let external_id = format!("{chat_external_id}:{message_id}");
    let ts = parse_timestamp_ms(object.get("date"))
        .or_else(|| parse_timestamp_ms(object.get("date_unixtime")))
        .or_else(|| parse_timestamp_ms(object.get("edit_date")))
        .unwrap_or(0);
    let message_type = object
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("message");
    let sender = sender_for_message(object);
    let mut raw = Value::Object(object.clone());
    let mut parsed = ParsedMessage::message(chat_external_id, external_id, ts, raw.clone());
    parsed.sender = sender;
    parsed.mentions = message_mentions(object);
    let (text, entities) = join_text(object.get("text"));
    if let Some(entities) = &entities {
        parsed
            .extra_content
            .insert("text_entities".to_string(), entities.clone());
    }
    if message_type == "service" {
        let action = object.get("action");
        let text = action_text(action);
        parsed.msg_type = Some("m.system".to_string());
        parsed.body = Some(if text.is_empty() {
            "[service]".to_string()
        } else {
            text
        });
        if let Some(action) = action {
            parsed
                .extra_content
                .insert("service_action".to_string(), action.clone());
        }
        parsed.extra_content.insert(
            "telegram_message_type".to_string(),
            Value::String("service".to_string()),
        );
    } else {
        let media_type = object.get("media_type").and_then(Value::as_str);
        parsed.media = extract_media(object, base_dir, media_type);
        let msg_type = if let Some(first) = parsed.media.first() {
            first.kind.msg_type().to_string()
        } else {
            "m.text".to_string()
        };
        parsed.msg_type = Some(msg_type);
        let body = if !text.is_empty() {
            text
        } else if let Some(first) = parsed.media.first() {
            first
                .filename
                .clone()
                .or_else(|| Some(first.source_path.clone()))
                .unwrap_or_default()
        } else {
            String::new()
        };
        parsed.body = Some(body);
        if let Some(media_type) = media_type {
            parsed.extra_content.insert(
                "telegram_media_type".to_string(),
                Value::String(media_type.to_string()),
            );
        }
        if let Some(reply_id) = object
            .get("reply_to_message_id")
            .and_then(json_id_string)
            .or_else(|| {
                object
                    .get("reply_to_message")
                    .and_then(|reply| reply.get("id"))
                    .and_then(json_id_string)
            })
        {
            parsed.reply_to_external_id = Some(format!("{chat_external_id}:{reply_id}"));
        }
        for key in [
            "forwarded_from",
            "forward_from",
            "forward_origin",
            "forward_date",
            "forwarded_from_chat",
        ] {
            if let Some(forward) = object.get(key) {
                parsed
                    .extra_content
                    .entry("import_forward".to_string())
                    .or_insert_with(|| json!({}));
                if let Some(map) = parsed
                    .extra_content
                    .get_mut("import_forward")
                    .and_then(Value::as_object_mut)
                {
                    map.insert(key.to_string(), forward.clone());
                }
            }
        }
        let edited_value = object
            .get("edited")
            .filter(|value| !value.is_null())
            .or_else(|| {
                object
                    .get("edited_unixtime")
                    .filter(|value| !value.is_null())
            })
            .or_else(|| object.get("edit_date").filter(|value| !value.is_null()))
            .cloned();
        if let Some(edited_value) = edited_value {
            parsed
                .extra_content
                .insert("import_edited".to_string(), edited_value);
        }
        parsed.edited_ts = edited_timestamp_ms(object);
    }
    if !raw.is_null() {
        // keep the raw object untouched (lossless events.json)
        raw = Value::Object(object.clone());
        parsed.raw = raw;
    }
    Some(ParsedRecord::Message(parsed))
}

fn parse_chat_participants(
    chat: &Map<String, Value>,
    chat_external_id: &str,
    export: &mut ParsedExport,
) {
    if let Some(participants) = chat.get("participants").and_then(Value::as_array) {
        for item in participants {
            match item {
                Value::String(name) => {
                    let name = name.trim();
                    if !name.is_empty() {
                        export
                            .chat_participants
                            .push((chat_external_id.to_string(), ParticipantSpec::new(name)));
                    }
                }
                Value::Object(obj) => {
                    let id = obj
                        .get("id")
                        .or_else(|| obj.get("user_id"))
                        .and_then(json_id_string)
                        .or_else(|| obj.get("name").and_then(json_id_string));
                    if let Some(id) = id {
                        let mut spec = ParticipantSpec::new(id);
                        spec.display_name = value_string(obj.get("name"))
                            .or_else(|| value_string(obj.get("first_name")));
                        spec.username = value_string(obj.get("username"));
                        spec.is_bot = obj.get("is_bot").and_then(Value::as_bool).unwrap_or(false);
                        export
                            .chat_participants
                            .push((chat_external_id.to_string(), spec));
                    }
                }
                _ => {}
            }
        }
    }
}

fn parse_chat_object(
    chat: &Map<String, Value>,
    base_dir: &Path,
    fallback_id: &str,
    export: &mut ParsedExport,
) {
    let raw_type = chat
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("private");
    let chat_external_id = chat
        .get("id")
        .or_else(|| chat.get("chat_id"))
        .and_then(json_id_string)
        .or_else(|| value_string(chat.get("name")))
        .unwrap_or_else(|| fallback_id.to_string());
    let title = value_string(chat.get("name")).or_else(|| value_string(chat.get("title")));
    let mut metadata = Map::new();
    metadata.insert(
        "telegram_type".to_string(),
        Value::String(raw_type.to_string()),
    );
    for (key, value) in chat {
        if key == "messages" {
            continue;
        }
        metadata.insert(key.clone(), value.clone());
    }
    export.chats.push(ChatSpec {
        external_id: chat_external_id.clone(),
        chat_type: normalize_chat_type(raw_type),
        title,
        topic: value_string(chat.get("about")),
        metadata: Some(Value::Object(metadata)),
    });
    parse_chat_participants(chat, &chat_external_id, export);
    if let Some(messages) = chat.get("messages").and_then(Value::as_array) {
        for (index, message) in messages.iter().enumerate() {
            if let Some(record) = parse_message(
                message,
                &chat_external_id,
                base_dir,
                index,
                &mut export.errors,
            ) {
                export.records.push(record);
            }
        }
    }
}

fn parse_result_value(root: &Value, path: &Path, export: &mut ParsedExport) {
    let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let Some(object) = root.as_object() else {
        export.errors.push(format!(
            "{}: top-level JSON is not an object",
            path.display()
        ));
        return;
    };
    let mut parsed_any_chat = false;
    if let Some(chats) = object.get("chats") {
        let list: Vec<&Value> = match chats {
            Value::Array(items) => items.iter().collect(),
            Value::Object(chats_obj) => match chats_obj.get("list") {
                Some(Value::Array(items)) => items.iter().collect(),
                Some(other) => other
                    .as_array()
                    .map(|items| items.iter().collect())
                    .unwrap_or_default(),
                None => chats_obj
                    .values()
                    .filter(|value| value.is_object())
                    .collect(),
            },
            _ => Vec::new(),
        };
        for (index, item) in list.into_iter().enumerate() {
            if let Some(chat) = item.as_object() {
                let fallback = format!(
                    "{}:{}",
                    path.file_stem()
                        .and_then(|name| name.to_str())
                        .unwrap_or("chat"),
                    index
                );
                parse_chat_object(chat, base_dir, &fallback, export);
                parsed_any_chat = true;
            } else {
                export.errors.push(format!(
                    "{}: chats.list entry #{index} is not an object",
                    path.display()
                ));
            }
        }
    }
    if let Some(messages) = object.get("messages").and_then(Value::as_array) {
        // Single-chat export (or a root chat alongside chats metadata).
        let fallback = path
            .parent()
            .and_then(|dir| dir.file_name())
            .and_then(|name| name.to_str())
            .or_else(|| path.file_stem().and_then(|name| name.to_str()))
            .unwrap_or("telegram");
        let mut chat = object.clone();
        chat.remove("messages");
        parse_chat_for_root(&chat, messages, base_dir, fallback, export);
        parsed_any_chat = true;
    }
    if !parsed_any_chat {
        export.errors.push(format!(
            "{}: no chats.list or messages array found",
            path.display()
        ));
    }
}

fn parse_chat_for_root(
    chat: &Map<String, Value>,
    messages: &[Value],
    base_dir: &Path,
    fallback_id: &str,
    export: &mut ParsedExport,
) {
    let raw_type = chat
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("private");
    let chat_external_id = chat
        .get("id")
        .or_else(|| chat.get("chat_id"))
        .and_then(json_id_string)
        .or_else(|| value_string(chat.get("name")))
        .unwrap_or_else(|| fallback_id.to_string());
    let title = value_string(chat.get("name")).or_else(|| value_string(chat.get("title")));
    let mut metadata = Map::new();
    metadata.insert(
        "telegram_type".to_string(),
        Value::String(raw_type.to_string()),
    );
    for (key, value) in chat {
        metadata.insert(key.clone(), value.clone());
    }
    export.chats.push(ChatSpec {
        external_id: chat_external_id.clone(),
        chat_type: normalize_chat_type(raw_type),
        title,
        topic: value_string(chat.get("about")),
        metadata: Some(Value::Object(metadata)),
    });
    parse_chat_participants(chat, &chat_external_id, export);
    for (index, message) in messages.iter().enumerate() {
        if let Some(record) = parse_message(
            message,
            &chat_external_id,
            base_dir,
            index,
            &mut export.errors,
        ) {
            export.records.push(record);
        }
    }
}

pub(crate) fn parse_export(options: &ImportOptions) -> Result<ParsedExport, ImportError> {
    let raw_path = options.path.to_string_lossy();
    let path = expand_tilde(&raw_path).ok_or_else(|| {
        ImportError::InvalidPath(format!(
            "cannot expand import path '{}'",
            options.path.display()
        ))
    })?;
    let files: Vec<PathBuf> = if path.is_file() {
        vec![path]
    } else if path.is_dir() {
        let direct = path.join("result.json");
        if direct.is_file() {
            vec![direct]
        } else {
            let found = collect_files_with_name(&path, "result.json");
            if found.is_empty() {
                return Err(ImportError::InvalidInput(format!(
                    "no result.json found under {}",
                    path.display()
                )));
            }
            found
        }
    } else {
        return Err(ImportError::InvalidPath(format!(
            "path does not exist: {}",
            path.display()
        )));
    };
    let mut export = ParsedExport {
        ..ParsedExport::default()
    };
    for file in files {
        export.files += 1;
        let contents = match std::fs::read_to_string(&file) {
            Ok(contents) => contents,
            Err(error) => {
                export
                    .errors
                    .push(format!("read {}: {error}", file.display()));
                continue;
            }
        };
        match serde_json::from_str::<Value>(&contents) {
            Ok(value) => parse_result_value(&value, &file, &mut export),
            Err(error) => export
                .errors
                .push(format!("parse {}: {error}", file.display())),
        }
    }
    // Deduplicate chat specs by external id, keeping the first/last with
    // richer title.
    let mut chats: HashMap<String, ChatSpec> = HashMap::new();
    for chat in export.chats.drain(..) {
        chats
            .entry(chat.external_id.clone())
            .and_modify(|existing| {
                if existing.title.is_none() {
                    existing.title = chat.title.clone();
                }
                if existing.metadata.is_none() {
                    existing.metadata = chat.metadata.clone();
                }
                existing.chat_type = chat.chat_type.clone();
                existing.topic = existing.topic.clone().or(chat.topic.clone());
            })
            .or_insert(chat);
    }
    let mut chats: Vec<ChatSpec> = chats.into_values().collect();
    chats.sort_by(|a, b| a.external_id.cmp(&b.external_id));
    export.chats = chats;
    if export.files > 0
        && export.records.is_empty()
        && !export.errors.is_empty()
        && export.chats.is_empty()
    {
        let first = export.errors.first().cloned().unwrap_or_default();
        return Err(ImportError::InvalidInput(first));
    }
    Ok(export)
}
