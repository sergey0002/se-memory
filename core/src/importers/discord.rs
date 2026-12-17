//! DiscordChatExporter JSON importer (task 22, spec §8.3, FR-1.5).
//!
//! Supports the single-channel export (`{guild, channel, messages}`) and
//! multi-channel files (`{channels: [...]}` plus a directory of `.json`
//! exports). Reactions become `m.reaction` events projected into `reactions`,
//! mentions are attached to the import content and projected into `mentions`
//! by ingest, embeds/stickers/reference stay in `messages.metadata`, and the
//! raw source message object is preserved verbatim in `events.json`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use crate::ingest::deterministic_import_event_id;

use super::common::{
    ChatSpec, ImportError, ImportOptions, MediaKind, MediaSpec, ParsedExport, ParsedMessage,
    ParsedReaction, ParsedRecord, ParticipantSpec, expand_tilde, json_id_string,
    parse_timestamp_ms, resolve_safe_relative, value_string,
};

fn normalize_channel_type(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    if lower.contains("groupdm") || lower.contains("group_dm") || lower.contains("group dm") {
        "group".to_string()
    } else if lower == "dm"
        || lower.contains("direct")
        || lower.contains("private")
        || lower == "private_dm"
    {
        "private".to_string()
    } else {
        "channel".to_string()
    }
}

fn is_remote_url(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn author_spec(value: &Value) -> Option<ParticipantSpec> {
    let object = value.as_object()?;
    let id = object
        .get("id")
        .and_then(json_id_string)
        .or_else(|| object.get("name").and_then(json_id_string))?;
    let mut spec = ParticipantSpec::new(id);
    spec.display_name = value_string(object.get("nickname"))
        .or_else(|| value_string(object.get("displayName")))
        .or_else(|| value_string(object.get("name")));
    spec.username = value_string(object.get("name"));
    spec.is_bot = object
        .get("isBot")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    spec.metadata = Some(value.clone());
    Some(spec)
}

fn user_spec_from_object(object: &Map<String, Value>) -> Option<ParticipantSpec> {
    let id = object
        .get("id")
        .and_then(json_id_string)
        .or_else(|| object.get("name").and_then(json_id_string))?;
    let mut spec = ParticipantSpec::new(id);
    spec.display_name = value_string(object.get("nickname"))
        .or_else(|| value_string(object.get("displayName")))
        .or_else(|| value_string(object.get("name")));
    spec.username = value_string(object.get("name"));
    spec.is_bot = object
        .get("isBot")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Some(spec)
}

fn extract_mention_ids(text: &str) -> Vec<String> {
    let mut ids = Vec::new();
    let bytes = text.as_bytes();
    let mut index = 0usize;
    while index + 2 < bytes.len() {
        if bytes[index] == b'<' && bytes[index + 1] == b'@' {
            let mut start = index + 2;
            if start < bytes.len() && bytes[start] == b'!' {
                start += 1;
            }
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end > start && end < bytes.len() && bytes[end] == b'>' {
                let id = &text[start..end];
                if !ids.contains(&id.to_string()) {
                    ids.push(id.to_string());
                }
                index = end + 1;
                continue;
            }
        }
        index += 1;
    }
    ids
}

fn embed_fallback(embeds: &[Value]) -> String {
    let mut lines = Vec::new();
    for embed in embeds {
        if let Some(object) = embed.as_object() {
            let mut parts = Vec::new();
            for key in ["title", "description", "url"] {
                if let Some(value) = value_string(object.get(key)) {
                    parts.push(value);
                }
            }
            if !parts.is_empty() {
                lines.push(parts.join(" - "));
            }
        }
    }
    lines.join("\n")
}

fn attachment_specs(
    message: &Map<String, Value>,
    channel_ext: &str,
    base_dir: &Path,
) -> Vec<MediaSpec> {
    let mut specs = Vec::new();
    let Some(attachments) = message.get("attachments").and_then(Value::as_array) else {
        return specs;
    };
    for attachment in attachments {
        let Some(object) = attachment.as_object() else {
            continue;
        };
        let filename = value_string(object.get("fileName"))
            .or_else(|| value_string(object.get("filename")))
            .or_else(|| value_string(object.get("name")));
        let mime = value_string(object.get("contentType"))
            .or_else(|| value_string(object.get("content_type")))
            .or_else(|| value_string(object.get("mimeType")))
            .or_else(|| value_string(object.get("mime_type")));
        let url = value_string(object.get("url"));
        let local_candidates = [
            value_string(object.get("localPath")),
            value_string(object.get("local_path")),
            value_string(object.get("path")),
            value_string(object.get("filePath")),
            url.clone().filter(|value| !is_remote_url(value)),
        ];
        let mut resolved = None;
        let mut source_path = None;
        for candidate in local_candidates.into_iter().flatten() {
            if let Some(path) = resolve_safe_relative(base_dir, &candidate) {
                resolved = Some(path);
                source_path = Some(candidate);
                break;
            }
            if source_path.is_none() {
                source_path = Some(candidate);
            }
        }
        if source_path.is_none() {
            source_path = url.clone().or_else(|| filename.clone());
        }
        let Some(source_path) = source_path else {
            continue;
        };
        if resolved.is_none() && is_remote_url(&source_path) {
            // Remote CDN URL: metadata-only, no network fetch during import.
        }
        let lower_name = filename
            .clone()
            .unwrap_or_else(|| source_path.clone())
            .to_ascii_lowercase();
        let lower_mime = mime.clone().unwrap_or_default().to_ascii_lowercase();
        let kind = if lower_mime.starts_with("image/")
            || lower_name.ends_with(".png")
            || lower_name.ends_with(".jpg")
            || lower_name.ends_with(".jpeg")
            || lower_name.ends_with(".gif")
            || lower_name.ends_with(".webp")
        {
            MediaKind::Image
        } else if lower_mime.starts_with("video/")
            || lower_name.ends_with(".mp4")
            || lower_name.ends_with(".mov")
            || lower_name.ends_with(".webm")
        {
            MediaKind::Video
        } else if lower_mime.starts_with("audio/")
            || lower_name.ends_with(".mp3")
            || lower_name.ends_with(".ogg")
            || lower_name.ends_with(".wav")
        {
            MediaKind::Audio
        } else {
            MediaKind::File
        };
        let size_hint = object
            .get("fileSizeBytes")
            .or_else(|| object.get("size"))
            .and_then(Value::as_i64);
        let mut media_filename = filename;
        if media_filename.is_none() {
            media_filename = Path::new(&source_path)
                .file_name()
                .and_then(|name| name.to_str())
                .map(str::to_string);
        }
        specs.push(MediaSpec {
            source_path,
            resolved_path: resolved,
            filename: media_filename,
            mime_hint: mime,
            kind,
            size_hint,
        });
    }
    let _ = channel_ext;
    specs
}

fn parse_channel(
    channel: &Map<String, Value>,
    guild: Option<&Value>,
    messages: &[Value],
    base_dir: &Path,
    source_db_id: &str,
    fallback_id: &str,
    export: &mut ParsedExport,
) {
    let channel_id = channel
        .get("id")
        .and_then(json_id_string)
        .or_else(|| channel.get("channelId").and_then(json_id_string))
        .unwrap_or_else(|| fallback_id.to_string());
    let raw_type = channel
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("GuildText");
    let title = value_string(channel.get("name")).or_else(|| {
        guild.and_then(|guild| {
            guild
                .get("name")
                .and_then(Value::as_str)
                .map(|name| format!("{name} / {channel_id}"))
        })
    });
    let guild_id = guild
        .and_then(|guild| guild.get("id"))
        .and_then(json_id_string);
    let guild_name = guild.and_then(|guild| value_string(guild.get("name")));
    let category_id = value_string(channel.get("categoryId"))
        .or_else(|| value_string(channel.get("category_id")));
    let category = value_string(channel.get("category"));
    let mut metadata = Map::new();
    metadata.insert(
        "discord_channel_type".to_string(),
        Value::String(raw_type.to_string()),
    );
    if let Some(guild_id) = &guild_id {
        metadata.insert("guild_id".to_string(), Value::String(guild_id.clone()));
    }
    if let Some(guild_name) = &guild_name {
        metadata.insert("guild_name".to_string(), Value::String(guild_name.clone()));
    }
    if let Some(category_id) = &category_id {
        metadata.insert(
            "category_id".to_string(),
            Value::String(category_id.clone()),
        );
    }
    if let Some(category) = &category {
        metadata.insert("category".to_string(), Value::String(category.clone()));
    }
    if let Some(parent_id) = channel.get("parentId").and_then(json_id_string) {
        metadata.insert("parent_id".to_string(), Value::String(parent_id));
    }
    let mut raw_channel = Map::new();
    for (key, value) in channel {
        raw_channel.insert(key.clone(), value.clone());
    }
    metadata.insert("channel".to_string(), Value::Object(raw_channel));
    export.chats.push(ChatSpec {
        external_id: channel_id.clone(),
        chat_type: normalize_channel_type(raw_type),
        title,
        topic: value_string(channel.get("topic")),
        metadata: Some(Value::Object(metadata)),
    });

    for (index, message_value) in messages.iter().enumerate() {
        let Some(message) = message_value.as_object() else {
            export.errors.push(format!(
                "discord channel {channel_id}: message #{index} is not an object"
            ));
            continue;
        };
        let Some(message_id) = message.get("id").and_then(json_id_string) else {
            export.errors.push(format!(
                "discord channel {channel_id}: message #{index} has no id"
            ));
            continue;
        };
        let external_id = format!("{channel_id}:{message_id}");
        let ts = parse_timestamp_ms(message.get("timestamp")).unwrap_or(0);
        let raw = Value::Object(message.clone());
        let mut parsed = ParsedMessage::message(&channel_id, &external_id, ts, raw);
        parsed.sender = message.get("author").and_then(author_spec);
        parsed.msg_type = Some("m.text".to_string());

        let text = value_string(message.get("content")).unwrap_or_default();
        let mut mentions: Vec<ParticipantSpec> = Vec::new();
        let mut mention_ids: HashSet<String> = HashSet::new();
        if let Some(mentioned) = message.get("mentions").and_then(Value::as_array) {
            for mention in mentioned {
                if let Some(object) = mention.as_object() {
                    if let Some(spec) = user_spec_from_object(object) {
                        mention_ids.insert(spec.external_id.clone());
                        mentions.push(spec);
                    } else if let Some(id) = json_id_string(mention) {
                        mention_ids.insert(id.clone());
                        mentions.push(ParticipantSpec::new(id));
                    }
                } else if let Some(id) = mention.as_str() {
                    let id = id.trim();
                    if !id.is_empty() {
                        mention_ids.insert(id.to_string());
                        mentions.push(ParticipantSpec::new(id.to_string()));
                    }
                }
            }
        }
        for id in extract_mention_ids(&text) {
            if mention_ids.insert(id.clone()) {
                mentions.push(ParticipantSpec::new(id));
            }
        }
        parsed.mentions = mentions;

        let media = attachment_specs(message, &channel_id, base_dir);
        parsed.media = media.clone();

        let embeds = message
            .get("embeds")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let stickers = message
            .get("stickers")
            .and_then(Value::as_array)
            .cloned()
            .or_else(|| {
                message
                    .get("sticker")
                    .filter(|value| !value.is_null())
                    .map(|value| vec![value.clone()])
            })
            .unwrap_or_default();

        let body = if !text.is_empty() {
            text
        } else if let Some(first) = media.first() {
            first
                .filename
                .clone()
                .or_else(|| Some(first.source_path.clone()))
                .unwrap_or_default()
        } else {
            let embed_text = embed_fallback(&embeds);
            if !embed_text.is_empty() {
                embed_text
            } else if !stickers.is_empty() {
                let names: Vec<String> = stickers
                    .iter()
                    .filter_map(|sticker| {
                        sticker
                            .get("name")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .collect();
                if names.is_empty() {
                    "[sticker]".to_string()
                } else {
                    names.join(", ")
                }
            } else {
                String::new()
            }
        };
        parsed.msg_type = Some(if let Some(first) = media.first() {
            if message
                .get("content")
                .and_then(Value::as_str)
                .is_some_and(|text| !text.is_empty())
            {
                "m.text".to_string()
            } else {
                first.kind.msg_type().to_string()
            }
        } else {
            "m.text".to_string()
        });
        parsed.body = Some(body);

        if let Some(reference) = message.get("reference").and_then(Value::as_object) {
            let target_id = reference
                .get("messageId")
                .or_else(|| reference.get("message_id"))
                .or_else(|| reference.get("id"))
                .and_then(json_id_string);
            let target_channel = reference
                .get("channelId")
                .or_else(|| reference.get("channel_id"))
                .and_then(json_id_string)
                .unwrap_or_else(|| channel_id.clone());
            if let Some(target_id) = target_id {
                parsed.reply_to_external_id = Some(format!("{target_channel}:{target_id}"));
            }
            parsed.extra_content.insert(
                "discord_reference".to_string(),
                Value::Object(reference.clone()),
            );
        }
        if !embeds.is_empty() {
            parsed
                .extra_content
                .insert("embeds".to_string(), Value::Array(embeds));
        }
        if !stickers.is_empty() {
            parsed
                .extra_content
                .insert("stickers".to_string(), Value::Array(stickers));
        }
        if let Some(message_type) = message.get("type") {
            parsed
                .extra_content
                .insert("discord_type".to_string(), message_type.clone());
        }
        if let Some(pinned) = message.get("isPinned") {
            parsed
                .extra_content
                .insert("is_pinned".to_string(), pinned.clone());
        }
        if let Some(edited) = message
            .get("timestampEdited")
            .filter(|value| !value.is_null())
        {
            parsed
                .extra_content
                .insert("import_edited".to_string(), edited.clone());
            parsed.edited_ts = parse_timestamp_ms(Some(edited));
        }
        if let Some(interaction) = message.get("interaction").filter(|value| !value.is_null()) {
            parsed
                .extra_content
                .insert("discord_interaction".to_string(), interaction.clone());
        }
        if let Some(components) = message.get("components").filter(|value| !value.is_null()) {
            parsed
                .extra_content
                .insert("components".to_string(), components.clone());
        }
        export.records.push(ParsedRecord::Message(parsed));

        // Reactions are projected as separate m.reaction events targeting the
        // message event. They follow the message in stream order so the FK on
        // reactions.event_id is always satisfied inside the same ingest.
        if let Some(reactions) = message.get("reactions").and_then(Value::as_array) {
            let target_event_id =
                deterministic_import_event_id(source_db_id, &format!("{channel_id}:{message_id}"));
            for reaction in reactions {
                let Some(reaction_obj) = reaction.as_object() else {
                    continue;
                };
                let emoji_value = reaction_obj.get("emoji");
                let emoji = emoji_value
                    .and_then(|emoji| match emoji {
                        Value::String(text) => Some(text.clone()),
                        Value::Object(object) => value_string(object.get("name"))
                            .or_else(|| value_string(object.get("id"))),
                        _ => None,
                    })
                    .unwrap_or_default();
                if emoji.trim().is_empty() {
                    continue;
                }
                let count = reaction_obj
                    .get("count")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let users = reaction_obj
                    .get("users")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                for user in users {
                    let Some(user_obj) = user.as_object() else {
                        continue;
                    };
                    let Some(sender) = user_spec_from_object(user_obj) else {
                        continue;
                    };
                    let reaction_external = format!(
                        "reaction:{channel_id}:{message_id}:{}:{}",
                        sender.external_id, emoji
                    );
                    let raw_reaction = json!({
                        "message_id": message_id,
                        "channel_id": channel_id,
                        "emoji": emoji_value.cloned().unwrap_or(Value::Null),
                        "count": count,
                        "user": user,
                    });
                    export.records.push(ParsedRecord::Reaction(ParsedReaction {
                        chat_external_id: channel_id.clone(),
                        external_id: reaction_external,
                        target_event_id: target_event_id.clone(),
                        sender,
                        emoji: emoji.clone(),
                        ts,
                        raw: raw_reaction,
                    }));
                }
            }
        }
    }
}

fn channel_map_from_item(item: &Value) -> (Map<String, Value>, Option<Value>, Vec<Value>) {
    let Some(object) = item.as_object() else {
        return (Map::new(), None, Vec::new());
    };
    let messages = object
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let guild = object.get("guild").cloned();
    if let Some(channel) = object.get("channel").and_then(Value::as_object) {
        let mut channel = channel.clone();
        if !channel.contains_key("messages") {
            channel.remove("messages");
        }
        return (channel, guild, messages);
    }
    let mut channel = object.clone();
    channel.remove("messages");
    channel.remove("guild");
    (channel, guild, messages)
}

fn parse_root_object(
    root: &Map<String, Value>,
    path: &Path,
    source_db_id: &str,
    export: &mut ParsedExport,
) {
    let base_dir = path.parent().unwrap_or_else(|| Path::new("."));
    let fallback = path
        .file_stem()
        .and_then(|name| name.to_str())
        .unwrap_or("discord-channel");
    let root_guild = root.get("guild");
    let mut parsed_any = false;

    if let Some(channels) = root.get("channels") {
        let items: Vec<&Value> = match channels {
            Value::Array(items) => items.iter().collect(),
            Value::Object(obj) => match obj.get("list") {
                Some(Value::Array(items)) => items.iter().collect(),
                None => obj.values().filter(|value| value.is_object()).collect(),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        for (index, item) in items.into_iter().enumerate() {
            let (channel, guild, messages) = channel_map_from_item(item);
            if channel.is_empty() && messages.is_empty() {
                export.errors.push(format!(
                    "{}: channels entry #{index} is not a channel object",
                    path.display()
                ));
                continue;
            }
            let fallback_id = format!("{fallback}-{index}");
            let guild_ref = guild.as_ref().or(root_guild);
            parse_channel(
                &channel,
                guild_ref,
                &messages,
                base_dir,
                source_db_id,
                &fallback_id,
                export,
            );
            parsed_any = true;
        }
    }
    if let Some(messages) = root.get("messages").and_then(Value::as_array) {
        let channel = root
            .get("channel")
            .and_then(Value::as_object)
            .cloned()
            .or_else(|| {
                root.get("channelId").and_then(json_id_string).map(|id| {
                    let mut map = Map::new();
                    map.insert("id".to_string(), Value::String(id));
                    map.insert("name".to_string(), Value::String(fallback.to_string()));
                    map
                })
            })
            .unwrap_or_else(|| {
                let mut map = Map::new();
                map.insert("id".to_string(), Value::String(fallback.to_string()));
                map.insert("type".to_string(), Value::String("GuildText".to_string()));
                map
            });
        parse_channel(
            &channel,
            root_guild,
            messages,
            base_dir,
            source_db_id,
            fallback,
            export,
        );
        parsed_any = true;
    }
    if !parsed_any {
        export.errors.push(format!(
            "{}: no messages/channels found in DiscordChatExporter JSON",
            path.display()
        ));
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
        let mut files = Vec::new();
        fn walk_json(dir: &Path, out: &mut Vec<PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                if file_type.is_symlink() {
                    continue;
                }
                if file_type.is_dir() {
                    walk_json(&path, out);
                } else if file_type.is_file()
                    && path.extension().and_then(|ext| ext.to_str()) == Some("json")
                {
                    out.push(path);
                }
            }
        }
        walk_json(&path, &mut files);
        files.sort();
        if files.is_empty() {
            return Err(ImportError::InvalidInput(format!(
                "no .json Discord exports found under {}",
                path.display()
            )));
        }
        files
    } else {
        return Err(ImportError::InvalidPath(format!(
            "path does not exist: {}",
            path.display()
        )));
    };
    let source_db_id = options.source_id.trim().to_string();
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
        let value: Value = match serde_json::from_str(&contents) {
            Ok(value) => value,
            Err(error) => {
                export
                    .errors
                    .push(format!("parse {}: {error}", file.display()));
                continue;
            }
        };
        match &value {
            Value::Object(object) => parse_root_object(object, &file, &source_db_id, &mut export),
            Value::Array(items) => {
                if items.is_empty() {
                    export
                        .errors
                        .push(format!("{}: empty JSON array", file.display()));
                }
                for (index, item) in items.iter().enumerate() {
                    if let Some(object) = item.as_object() {
                        parse_root_object(object, &file, &source_db_id, &mut export);
                    } else {
                        export.errors.push(format!(
                            "{}: array entry #{index} is not an object",
                            file.display()
                        ));
                    }
                }
            }
            _ => export.errors.push(format!(
                "{}: top-level JSON is not an object",
                file.display()
            )),
        }
    }
    let mut chats: HashMap<String, ChatSpec> = HashMap::new();
    for chat in export.chats.drain(..) {
        chats
            .entry(chat.external_id.clone())
            .and_modify(|existing| {
                if existing.title.is_none() {
                    existing.title = chat.title.clone();
                }
                if existing.topic.is_none() {
                    existing.topic = chat.topic.clone();
                }
                if existing.metadata.is_none() {
                    existing.metadata = chat.metadata.clone();
                }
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
        return Err(ImportError::InvalidInput(
            export.errors.first().cloned().unwrap_or_default(),
        ));
    }
    Ok(export)
}
