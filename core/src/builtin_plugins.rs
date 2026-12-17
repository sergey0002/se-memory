//! Compiled-in builtin plugins (audit A1, task 11).
//!
//! A builtin plugin's directory contains only data (manifest, config,
//! schemas, migrations). Executable handlers live here in `core` and are
//! registered explicitly by the binary. The manifest can only bind them when
//! the plugin name is also present in `config.yaml -> builtin_plugins`.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::hooks::{HookPhase, InternalHandler};
use crate::ingest::{HookError, HookTx};
use crate::plugins::{PluginDescriptor, PluginError, PluginLoader, config_get};

/// Builtin demo plugin name.
pub const DEMO_ECHO: &str = "demo_echo";
const MESSAGE_CREATED: &str = "message.created";
const TEXT_PREFIX_CHARS: usize = 64;

/// Register all compiled-in builtin plugin handlers with a loader.
pub fn register_builtin_plugins(loader: &mut PluginLoader) {
    loader.register_builtin_factory(
        DEMO_ECHO,
        MESSAGE_CREATED,
        HookPhase::PreCommit,
        |descriptor| {
            let fail_on_text = demo_echo_fail_on_text(descriptor)?;
            Ok(Arc::new(DemoEchoPreCommit { fail_on_text }))
        },
    );
    loader.register_builtin_factory(
        DEMO_ECHO,
        MESSAGE_CREATED,
        HookPhase::PostCommit,
        |_descriptor| Ok(Arc::new(DemoEchoPostCommit)),
    );
}

fn demo_echo_fail_on_text(descriptor: &PluginDescriptor) -> Result<Option<String>, PluginError> {
    let config = config_get(descriptor, None, None, None)?;
    Ok(config
        .get("fail_on_text")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned))
}

struct DemoEchoPreCommit {
    fail_on_text: Option<String>,
}

#[async_trait]
impl InternalHandler for DemoEchoPreCommit {
    async fn pre_commit(
        &self,
        tx: &mut HookTx<'_>,
        event: &crate::hooks::HookEvent,
    ) -> Result<(), HookError> {
        let event_id = event
            .payload
            .get("event_id")
            .and_then(Value::as_str)
            .or(event.event_id.as_deref())
            .unwrap_or_default();
        let chat_id = event
            .payload
            .get("chat_id")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let text_body = event
            .payload
            .get("text_body")
            .and_then(Value::as_str)
            .unwrap_or_default();

        if self
            .fail_on_text
            .as_deref()
            .is_some_and(|fail| fail == text_body)
        {
            return Err(HookError::new(format!(
                "demo_echo: message text matched fail_on_text ({text_body})"
            )));
        }

        let text_prefix: String = text_body.chars().take(TEXT_PREFIX_CHARS).collect();
        let created_at = chrono::Utc::now().to_rfc3339();
        match tx {
            HookTx::Sqlite(connection) => {
                sqlx::query(
                    "INSERT INTO demo_echo_seen_messages (event_id, chat_id, text_prefix, created_at) VALUES (?, ?, ?, ?)",
                )
                .bind(event_id)
                .bind(chat_id)
                .bind(&text_prefix)
                .bind(&created_at)
                .execute(&mut **connection)
                .await
                .map_err(|error| HookError::new(format!("demo_echo: insert seen message: {error}")))?;
            }
            HookTx::Postgres(connection) => {
                sqlx::query(
                    "INSERT INTO demo_echo_seen_messages (event_id, chat_id, text_prefix, created_at) VALUES ($1, $2, $3, $4)",
                )
                .bind(event_id)
                .bind(chat_id)
                .bind(&text_prefix)
                .bind(&created_at)
                .execute(&mut **connection)
                .await
                .map_err(|error| HookError::new(format!("demo_echo: insert seen message: {error}")))?;
            }
            HookTx::MySql(connection) => {
                sqlx::query(
                    "INSERT INTO demo_echo_seen_messages (event_id, chat_id, text_prefix, created_at) VALUES (?, ?, ?, ?)",
                )
                .bind(event_id)
                .bind(chat_id)
                .bind(&text_prefix)
                .bind(&created_at)
                .execute(&mut **connection)
                .await
                .map_err(|error| HookError::new(format!("demo_echo: insert seen message: {error}")))?;
            }
        }
        Ok(())
    }
}

struct DemoEchoPostCommit;

#[async_trait]
impl InternalHandler for DemoEchoPostCommit {
    async fn post_commit(&self, event: &crate::hooks::HookEvent) -> Result<(), HookError> {
        let event_id = event
            .payload
            .get("event_id")
            .and_then(Value::as_str)
            .or(event.event_id.as_deref());
        let chat_id = event.payload.get("chat_id").and_then(Value::as_str);
        tracing::info!(
            plugin = %DEMO_ECHO,
            hook = %event.name,
            event_id = ?event_id,
            chat_id = ?chat_id,
            "demo_echo observed message"
        );
        Ok(())
    }
}
