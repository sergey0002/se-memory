//! Optional media module (task 25): safe image thumbnails and content-derived
//! metadata stored alongside the CAS rows created by task 06.
//!
//! The whole module is compiled only with the `media` cargo feature. The
//! default build and `--no-default-features` contain neither `image` nor
//! `kamadak-exif` (spec §14, audit B3). Video duration is deliberately not
//! extracted because ffmpeg is never linked (audit B10); `duration_ms` stays
//! NULL for video and for audio formats whose duration is not probed here.

use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use image::{DynamicImage, GenericImageView, ImageFormat, ImageReader, Limits};
use serde_json::Value;
use tokio::task::spawn_blocking;

use crate::db::DbPool;
use crate::hooks::{HookEngine, HookEvent, HookPhase, HookRegistration, InternalHandler};
use crate::ingest::HookError;
use crate::repo::{RepoError, Repository};

/// Maximum CAS input bytes considered for media processing (matches the
/// 20 MiB upload limit in the HS-shim; larger files are skipped without
/// reading their contents into memory).
pub const MAX_INPUT_BYTES: u64 = 20 * 1024 * 1024;
/// Maximum decoded image pixels (zip-bomb guard: 16 MP ~= 64 MiB RGBA).
pub const MAX_IMAGE_PIXELS: u64 = 16_000_000;
/// Maximum width or height accepted by the decoder.
pub const MAX_IMAGE_DIMENSION: u32 = 8_192;
/// Maximum decoder allocation budget passed to `image::Limits`.
pub const MAX_DECODE_ALLOC_BYTES: u64 = 128 * 1024 * 1024;
/// Maximum width/height of the generated WebP thumbnail.
pub const THUMBNAIL_MAX_DIMENSION: u32 = 320;
/// Hook registration plugin name used for the internal media handler.
pub const MEDIA_HOOK_PLUGIN: &str = "media";
/// Event name of the post-commit attachment hook (spec §9.1).
pub const ATTACHMENT_STORED_EVENT: &str = "attachment.stored";

/// Tunable media processing limits. Defaults match the constants above.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaLimits {
    pub max_input_bytes: u64,
    pub max_pixels: u64,
    pub max_dimension: u32,
    pub max_alloc_bytes: u64,
    pub thumb_max_dimension: u32,
}

impl Default for MediaLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: MAX_INPUT_BYTES,
            max_pixels: MAX_IMAGE_PIXELS,
            max_dimension: MAX_IMAGE_DIMENSION,
            max_alloc_bytes: MAX_DECODE_ALLOC_BYTES,
            thumb_max_dimension: THUMBNAIL_MAX_DIMENSION,
        }
    }
}

/// Errors returned by the media processor. Every failure is logged by
/// [`MediaProcessor::process_attachment`]; callers may also inspect the value.
#[derive(Debug, thiserror::Error)]
pub enum MediaError {
    #[error("invalid attachment.stored payload: {0}")]
    InvalidPayload(String),
    #[error("invalid sha256: {0}")]
    InvalidSha256(String),
    #[error("file record not found for sha256 {0}")]
    FileNotFound(String),
    #[error("invalid CAS disk_path for {sha256}: {disk_path}")]
    InvalidDiskPath { sha256: String, disk_path: String },
    #[error("attachment file I/O error: {0}")]
    Io(String),
    #[error("input exceeds byte limit: {size} > {limit}")]
    InputTooLarge { size: u64, limit: u64 },
    #[error("image exceeds pixel limit: {width}x{height} > {limit} pixels")]
    PixelLimitExceeded { width: u32, height: u32, limit: u64 },
    #[error("image exceeds dimension limit: {width}x{height} > {limit}")]
    DimensionLimitExceeded { width: u32, height: u32, limit: u32 },
    #[error("unsupported media format: {0}")]
    UnsupportedFormat(String),
    #[error("failed to decode image: {0}")]
    Decode(String),
    #[error("failed to encode thumbnail: {0}")]
    Encode(String),
    #[error("media processing task failed: {0}")]
    Task(String),
    #[error(transparent)]
    Repo(#[from] RepoError),
}

/// Payload of the `attachment.stored` post-commit hook (spec §9.1):
/// `{attachment_id, event_id, sha256, disk_path, mime}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentStored {
    pub attachment_id: String,
    pub event_id: String,
    pub sha256: String,
    pub disk_path: String,
    pub mime: Option<String>,
}

impl AttachmentStored {
    pub fn from_payload(payload: &Value) -> Result<Self, MediaError> {
        fn string_field(payload: &Value, name: &str) -> Result<String, MediaError> {
            payload
                .get(name)
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    MediaError::InvalidPayload(format!(
                        "missing or non-string non-empty field `{name}`"
                    ))
                })
        }

        let mime = match payload.get("mime") {
            None | Some(Value::Null) => None,
            Some(Value::String(value)) => Some(value.clone()),
            Some(_) => {
                return Err(MediaError::InvalidPayload(
                    "field `mime` must be a string".into(),
                ));
            }
        };
        Ok(Self {
            attachment_id: string_field(payload, "attachment_id")?,
            event_id: string_field(payload, "event_id")?,
            sha256: string_field(payload, "sha256")?,
            disk_path: string_field(payload, "disk_path")?,
            mime,
        })
    }
}

/// Derived metadata written back to the `files` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaMetadata {
    pub mime_type: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub duration_ms: Option<i32>,
    pub thumb_path: Option<String>,
}

/// Result of processing one attachment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaOutcome {
    /// Derived data was written (or a missing thumbnail file was restored).
    Processed(MediaMetadata),
    /// The row already carries matching metadata and thumbnail; nothing changed.
    AlreadyProcessed,
}

/// Media processor over the local CAS (`files_dir` + `files` table).
///
/// Triggered from the post-commit `attachment.stored` hook in a background
/// task; also usable directly via [`MediaProcessor::process_attachment`].
#[derive(Clone)]
pub struct MediaProcessor {
    pool: DbPool,
    files_dir: PathBuf,
    limits: MediaLimits,
}

impl MediaProcessor {
    pub fn new(pool: DbPool, files_dir: impl Into<PathBuf>) -> Self {
        Self {
            pool,
            files_dir: files_dir.into(),
            limits: MediaLimits::default(),
        }
    }

    /// Override resource limits (used by tests and future configuration).
    pub fn with_limits(mut self, limits: MediaLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn limits(&self) -> &MediaLimits {
        &self.limits
    }

    /// Process one stored attachment: derive a WebP thumbnail for supported
    /// images and content-verified metadata (`width`/`height`/`mime_type`/
    /// `duration_ms`) for the `files` row. Failures are logged and never remove
    /// or modify the CAS original; the DB row is left untouched on error.
    pub async fn process_attachment(
        &self,
        attachment: &AttachmentStored,
    ) -> Result<MediaOutcome, MediaError> {
        let result = self.process_attachment_inner(attachment).await;
        match &result {
            Ok(MediaOutcome::Processed(metadata)) => {
                tracing::info!(
                    plugin = "core",
                    module = "media",
                    attachment_id = %attachment.attachment_id,
                    event_id = %attachment.event_id,
                    sha256 = %attachment.sha256,
                    mime_type = %metadata.mime_type,
                    width = ?metadata.width,
                    height = ?metadata.height,
                    duration_ms = ?metadata.duration_ms,
                    thumb_path = ?metadata.thumb_path,
                    "media attachment processed"
                );
            }
            Ok(MediaOutcome::AlreadyProcessed) => {
                tracing::debug!(
                    plugin = "core",
                    module = "media",
                    attachment_id = %attachment.attachment_id,
                    event_id = %attachment.event_id,
                    sha256 = %attachment.sha256,
                    "media attachment already processed"
                );
            }
            Err(error) => {
                tracing::warn!(
                    plugin = "core",
                    module = "media",
                    attachment_id = %attachment.attachment_id,
                    event_id = %attachment.event_id,
                    sha256 = %attachment.sha256,
                    error = %error,
                    "media processing failed"
                );
            }
        }
        result
    }

    async fn process_attachment_inner(
        &self,
        attachment: &AttachmentStored,
    ) -> Result<MediaOutcome, MediaError> {
        if !is_sha256(&attachment.sha256) {
            return Err(MediaError::InvalidSha256(attachment.sha256.clone()));
        }
        let repository = Repository::new(&self.pool);
        let Some(record) = repository.get_file(&attachment.sha256).await? else {
            return Err(MediaError::FileNotFound(attachment.sha256.clone()));
        };
        let expected_disk = cas_relative_path(&attachment.sha256);
        if Path::new(&record.disk_path) != expected_disk
            || Path::new(&attachment.disk_path) != expected_disk
        {
            return Err(MediaError::InvalidDiskPath {
                sha256: attachment.sha256.clone(),
                disk_path: if Path::new(&record.disk_path) == expected_disk {
                    attachment.disk_path.clone()
                } else {
                    record.disk_path.clone()
                },
            });
        }
        let expected_thumb = thumb_relative_path(&attachment.sha256);
        let expected_thumb_display = path_to_slash(&expected_thumb);
        let thumb_present = record.thumb_path.as_deref().is_some_and(|relative| {
            Path::new(relative) == expected_thumb && self.files_dir.join(relative).is_file()
        });
        if record.width.is_some() && record.height.is_some() && thumb_present {
            return Ok(MediaOutcome::AlreadyProcessed);
        }

        let absolute_path = self.files_dir.join(&expected_disk);
        let files_dir = self.files_dir.clone();
        let limits = self.limits.clone();
        let expected_thumb_for_task = expected_thumb.clone();
        let absolute_for_task = absolute_path.clone();
        let processing = spawn_blocking(move || {
            process_cas_file(
                &absolute_for_task,
                &files_dir,
                &expected_thumb_for_task,
                &limits,
            )
        })
        .await
        .map_err(|error| MediaError::Task(error.to_string()))??;

        let is_image = matches!(&processing, ProcessingKind::Image { .. });
        let (mime_type, thumb_path, width, height, duration_ms) = match processing {
            ProcessingKind::Image {
                mime_type,
                width,
                height,
            } => (
                mime_type,
                Some(expected_thumb_display),
                Some(width),
                Some(height),
                record.duration_ms,
            ),
            ProcessingKind::Other {
                mime_type,
                duration_ms,
            } => (
                mime_type,
                record.thumb_path.clone(),
                record.width,
                record.height,
                duration_ms.or(record.duration_ms),
            ),
        };
        let changed = record.thumb_path.as_deref() != thumb_path.as_deref()
            || record.mime_type != mime_type
            || record.width != width
            || record.height != height
            || record.duration_ms != duration_ms;
        if changed
            && !repository
                .update_file_media(
                    &attachment.sha256,
                    &mime_type,
                    thumb_path.as_deref(),
                    width,
                    height,
                    duration_ms,
                )
                .await?
        {
            return Err(MediaError::FileNotFound(attachment.sha256.clone()));
        }
        if !changed && !is_image {
            return Ok(MediaOutcome::AlreadyProcessed);
        }
        Ok(MediaOutcome::Processed(MediaMetadata {
            mime_type,
            width,
            height,
            duration_ms,
            thumb_path,
        }))
    }
}

/// Internal handler registered on the post-commit `attachment.stored` hook.
///
/// The hook dispatcher returns immediately and the media work runs in a
/// spawned background task (never inside the ingest transaction). Errors are
/// logged by the processor and cannot fail or roll back ingest.
pub struct MediaHookHandler {
    processor: Arc<MediaProcessor>,
}

impl MediaHookHandler {
    pub fn new(processor: Arc<MediaProcessor>) -> Self {
        Self { processor }
    }
}

#[async_trait]
impl InternalHandler for MediaHookHandler {
    async fn post_commit(&self, event: &HookEvent) -> Result<(), HookError> {
        match AttachmentStored::from_payload(&event.payload) {
            Ok(attachment) => {
                let processor = Arc::clone(&self.processor);
                // Background task: the hook returns immediately; the ingest
                // transaction is already committed and cannot be affected.
                tokio::spawn(async move {
                    let _ = processor.process_attachment(&attachment).await;
                });
                Ok(())
            }
            Err(error) => {
                tracing::warn!(
                    plugin = "core",
                    module = "media",
                    hook = ATTACHMENT_STORED_EVENT,
                    error = %error,
                    "media hook payload rejected"
                );
                Ok(())
            }
        }
    }
}

/// Register the built-in media processor on `attachment.stored` (post-commit).
/// Returns the shared processor for direct callers/tests.
pub fn register_media_hook(
    engine: &HookEngine,
    pool: DbPool,
    files_dir: impl Into<PathBuf>,
) -> Arc<MediaProcessor> {
    let processor = Arc::new(MediaProcessor::new(pool, files_dir));
    engine.register_internal(
        HookRegistration::new(
            MEDIA_HOOK_PLUGIN,
            ATTACHMENT_STORED_EVENT,
            HookPhase::PostCommit,
        ),
        MediaHookHandler::new(Arc::clone(&processor)),
    );
    processor
}

enum ProcessingKind {
    Image {
        mime_type: String,
        width: i32,
        height: i32,
    },
    Other {
        mime_type: String,
        duration_ms: Option<i32>,
    },
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn cas_relative_path(sha256: &str) -> PathBuf {
    PathBuf::from(&sha256[0..2])
        .join(&sha256[2..4])
        .join(format!("{sha256}.bin"))
}

fn thumb_relative_path(sha256: &str) -> PathBuf {
    PathBuf::from(&sha256[0..2])
        .join(&sha256[2..4])
        .join(format!("{sha256}.thumb.webp"))
}

fn path_to_slash(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn process_cas_file(
    absolute_path: &Path,
    files_dir: &Path,
    thumb_relative: &Path,
    limits: &MediaLimits,
) -> Result<ProcessingKind, MediaError> {
    let metadata = std::fs::metadata(absolute_path)
        .map_err(|error| MediaError::Io(format!("stat {}: {error}", absolute_path.display())))?;
    if metadata.len() > limits.max_input_bytes {
        return Err(MediaError::InputTooLarge {
            size: metadata.len(),
            limit: limits.max_input_bytes,
        });
    }
    let bytes = std::fs::read(absolute_path)
        .map_err(|error| MediaError::Io(format!("read {}: {error}", absolute_path.display())))?;

    if let Ok(format) = image::guess_format(&bytes) {
        if !is_supported_image_format(format) {
            return Err(MediaError::UnsupportedFormat(format!(
                "unsupported image format: {format:?}"
            )));
        }
        let (width, height) = process_image(&bytes, format, files_dir, thumb_relative, limits)?;
        return Ok(ProcessingKind::Image {
            mime_type: format.to_mime_type().to_string(),
            width,
            height,
        });
    }

    let Some(mime) = detect_non_image_mime(&bytes) else {
        return Err(MediaError::UnsupportedFormat(
            "unrecognized or corrupt media content".into(),
        ));
    };
    let duration_ms = if mime == "audio/wav" {
        wav_duration_ms(&bytes)
    } else {
        None
    };
    Ok(ProcessingKind::Other {
        mime_type: mime.to_string(),
        duration_ms,
    })
}

fn is_supported_image_format(format: ImageFormat) -> bool {
    matches!(
        format,
        ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::Gif | ImageFormat::WebP
    )
}

fn process_image(
    bytes: &[u8],
    format: ImageFormat,
    files_dir: &Path,
    thumb_relative: &Path,
    limits: &MediaLimits,
) -> Result<(i32, i32), MediaError> {
    // Probe dimensions with the unconstrained header reader first so our own
    // explicit pixel/dimension guards always report the dedicated limit error
    // before any pixel allocation happens.
    let probe = ImageReader::with_format(Cursor::new(bytes), format);
    let (width, height) = probe
        .into_dimensions()
        .map_err(|error| MediaError::Decode(error.to_string()))?;
    validate_dimensions(width, height, limits)?;

    let decoded = image_reader(bytes, format, limits)
        .decode()
        .map_err(|error| MediaError::Decode(error.to_string()))?;
    let orientation = exif_orientation(bytes);
    let decoded = apply_orientation(decoded, orientation);
    let (oriented_width, oriented_height) = decoded.dimensions();
    // Probe dimensions already passed `validate_dimensions`, which rejects
    // values above i32::MAX; orientation only swaps the two axes.
    let width_i32 = oriented_width as i32;
    let height_i32 = oriented_height as i32;

    let thumbnail = if oriented_width <= limits.thumb_max_dimension
        && oriented_height <= limits.thumb_max_dimension
    {
        decoded
    } else {
        decoded.thumbnail(limits.thumb_max_dimension, limits.thumb_max_dimension)
    };
    let mut cursor = Cursor::new(Vec::new());
    thumbnail
        .write_to(&mut cursor, ImageFormat::WebP)
        .map_err(|error| MediaError::Encode(error.to_string()))?;
    write_thumb_atomic(files_dir, thumb_relative, &cursor.into_inner())?;
    Ok((width_i32, height_i32))
}

fn image_reader<'a>(
    bytes: &'a [u8],
    format: ImageFormat,
    limits: &MediaLimits,
) -> ImageReader<Cursor<&'a [u8]>> {
    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    let mut decode_limits = Limits::default();
    decode_limits.max_image_width = Some(limits.max_dimension);
    decode_limits.max_image_height = Some(limits.max_dimension);
    decode_limits.max_alloc = Some(limits.max_alloc_bytes);
    reader.limits(decode_limits);
    reader
}

fn validate_dimensions(width: u32, height: u32, limits: &MediaLimits) -> Result<(), MediaError> {
    let pixels = u64::from(width).saturating_mul(u64::from(height));
    if pixels > limits.max_pixels {
        return Err(MediaError::PixelLimitExceeded {
            width,
            height,
            limit: limits.max_pixels,
        });
    }
    if width > limits.max_dimension
        || height > limits.max_dimension
        || width > i32::MAX as u32
        || height > i32::MAX as u32
    {
        return Err(MediaError::DimensionLimitExceeded {
            width,
            height,
            limit: limits.max_dimension,
        });
    }
    Ok(())
}

fn exif_orientation(bytes: &[u8]) -> u8 {
    let mut cursor = Cursor::new(bytes);
    let Ok(exif) = exif::Reader::new().read_from_container(&mut cursor) else {
        return 1;
    };
    exif.get_field(exif::Tag::Orientation, exif::In::PRIMARY)
        .and_then(|field| field.value.get_uint(0))
        .and_then(|value| u8::try_from(value).ok())
        .filter(|value| (1..=8).contains(value))
        .unwrap_or(1)
}

fn apply_orientation(image: DynamicImage, orientation: u8) -> DynamicImage {
    match orientation {
        2 => image.fliph(),
        3 => image.rotate180(),
        4 => image.flipv(),
        5 => image.rotate90().fliph(),
        6 => image.rotate90(),
        7 => image.rotate90().flipv(),
        8 => image.rotate270(),
        _ => image,
    }
}

fn write_thumb_atomic(files_dir: &Path, relative: &Path, bytes: &[u8]) -> Result<(), MediaError> {
    let final_path = files_dir.join(relative);
    let parent = final_path
        .parent()
        .ok_or_else(|| MediaError::Io("thumbnail path has no parent directory".into()))?;
    std::fs::create_dir_all(parent)
        .map_err(|error| MediaError::Io(format!("create {}: {error}", parent.display())))?;
    let temp_path = parent.join(format!(".thumb-{}.tmp", crate::new_ulid()));
    let write_result = (|| -> std::io::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)?;
        file.write_all(bytes)?;
        file.sync_all()
    })();
    if let Err(error) = write_result {
        let _ = std::fs::remove_file(&temp_path);
        return Err(MediaError::Io(format!(
            "write thumbnail temp {}: {error}",
            temp_path.display()
        )));
    }
    if let Err(error) = std::fs::rename(&temp_path, &final_path) {
        let _ = std::fs::remove_file(&temp_path);
        return Err(MediaError::Io(format!(
            "publish thumbnail {}: {error}",
            final_path.display()
        )));
    }
    Ok(())
}

fn detect_non_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" {
        match &bytes[8..12] {
            b"WAVE" => return Some("audio/wav"),
            b"AVI " => return Some("video/x-msvideo"),
            _ => {}
        }
    }
    if bytes.starts_with(b"fLaC") {
        return Some("audio/flac");
    }
    if bytes.starts_with(b"OggS") {
        return Some("audio/ogg");
    }
    if bytes.starts_with(b"ID3")
        || (bytes.len() >= 2 && bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0)
    {
        return Some("audio/mpeg");
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return Some("video/mp4");
    }
    if bytes.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return Some("video/webm");
    }
    None
}

/// Best-effort WAV duration from the RIFF `fmt `/`data` chunks. Other audio
/// containers return NULL in v1; video duration is always NULL (audit B10).
fn wav_duration_ms(bytes: &[u8]) -> Option<i32> {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return None;
    }
    let mut offset = 12usize;
    let mut byte_rate: Option<u32> = None;
    let mut data_size: Option<u32> = None;
    while offset.checked_add(8)? <= bytes.len() {
        let id = &bytes[offset..offset + 4];
        let size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().ok()?);
        let data_start = offset.checked_add(8)?;
        let data_end = data_start.checked_add(size as usize)?;
        if data_end > bytes.len() {
            break;
        }
        if id == b"fmt " {
            if size < 16 {
                return None;
            }
            let fmt = &bytes[data_start..data_start + 16];
            byte_rate = Some(u32::from_le_bytes(fmt[8..12].try_into().ok()?));
        } else if id == b"data" {
            data_size = Some(size);
        }
        offset = data_end.checked_add((size as usize) & 1)?;
        if byte_rate.is_some() && data_size.is_some() {
            break;
        }
    }
    let rate = byte_rate?;
    let data = data_size?;
    if rate == 0 {
        return None;
    }
    let duration_ms = (u64::from(data) * 1000) / u64::from(rate);
    Some(i32::try_from(duration_ms).unwrap_or(i32::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{GenericImageView, ImageBuffer, Rgba};
    use serde_json::json;

    fn rgba_image(width: u32, height: u32) -> DynamicImage {
        DynamicImage::ImageRgba8(ImageBuffer::from_fn(width, height, |x, y| {
            Rgba([(x % 255) as u8, (y % 255) as u8, ((x + y) % 255) as u8, 255])
        }))
    }

    #[test]
    fn attachment_payload_parsing_validates_every_field() {
        let payload = json!({
            "attachment_id": "att-1",
            "event_id": "$event",
            "sha256": "a".repeat(64),
            "disk_path": "aa/bb/aa.bin",
            "mime": "image/png"
        });
        let parsed = AttachmentStored::from_payload(&payload).unwrap();
        assert_eq!(parsed.attachment_id, "att-1");
        assert_eq!(parsed.mime.as_deref(), Some("image/png"));

        let mut without_mime = payload.clone();
        without_mime.as_object_mut().unwrap().remove("mime");
        assert_eq!(
            AttachmentStored::from_payload(&without_mime).unwrap().mime,
            None
        );
        let mut null_mime = payload.clone();
        null_mime["mime"] = Value::Null;
        assert_eq!(
            AttachmentStored::from_payload(&null_mime).unwrap().mime,
            None
        );
        let mut bad_mime = payload.clone();
        bad_mime["mime"] = json!(42);
        assert!(matches!(
            AttachmentStored::from_payload(&bad_mime),
            Err(MediaError::InvalidPayload(_))
        ));
        for field in ["attachment_id", "event_id", "sha256", "disk_path"] {
            let mut missing = payload.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                matches!(
                    AttachmentStored::from_payload(&missing),
                    Err(MediaError::InvalidPayload(_))
                ),
                "{field}"
            );
            let mut wrong = payload.clone();
            wrong[field] = json!(7);
            assert!(matches!(
                AttachmentStored::from_payload(&wrong),
                Err(MediaError::InvalidPayload(_))
            ));
            let mut empty = payload.clone();
            empty[field] = json!("");
            assert!(matches!(
                AttachmentStored::from_payload(&empty),
                Err(MediaError::InvalidPayload(_))
            ));
        }
    }

    #[test]
    fn sha_and_cas_paths_follow_the_established_layout() {
        let sha = "0123456789abcdef".repeat(4);
        assert!(is_sha256(&sha));
        assert!(!is_sha256(&sha.to_uppercase()));
        assert!(!is_sha256("short"));
        assert!(!is_sha256(&format!("{sha}g")));
        assert_eq!(
            path_to_slash(&cas_relative_path(&sha)),
            format!("01/23/{sha}.bin")
        );
        assert_eq!(
            path_to_slash(&thumb_relative_path(&sha)),
            format!("01/23/{sha}.thumb.webp")
        );
    }

    #[test]
    fn supported_formats_cover_expected_images_only() {
        for format in [
            ImageFormat::Jpeg,
            ImageFormat::Png,
            ImageFormat::Gif,
            ImageFormat::WebP,
        ] {
            assert!(is_supported_image_format(format), "{format:?}");
        }
        assert!(!is_supported_image_format(ImageFormat::Bmp));
        assert!(!is_supported_image_format(ImageFormat::Tiff));
    }

    #[test]
    fn dimension_validation_enforces_pixel_and_dimension_limits() {
        let limits = MediaLimits::default();
        assert!(validate_dimensions(320, 240, &limits).is_ok());
        assert!(matches!(
            validate_dimensions(10_000, 10_000, &limits),
            Err(MediaError::PixelLimitExceeded { .. })
        ));
        assert!(matches!(
            validate_dimensions(9_000, 1, &limits),
            Err(MediaError::DimensionLimitExceeded { .. })
        ));
        let strict = MediaLimits {
            max_pixels: 100,
            max_dimension: 20,
            ..MediaLimits::default()
        };
        assert!(matches!(
            validate_dimensions(11, 10, &strict),
            Err(MediaError::PixelLimitExceeded { .. })
        ));
        assert!(matches!(
            validate_dimensions(21, 1, &strict),
            Err(MediaError::DimensionLimitExceeded { .. })
        ));
    }

    #[test]
    fn orientation_helper_covers_all_exif_values() {
        let source = rgba_image(3, 2);
        let (w, h) = source.dimensions();
        assert_eq!(apply_orientation(source.clone(), 1).dimensions(), (w, h));
        assert_eq!(apply_orientation(source.clone(), 2).dimensions(), (w, h));
        assert_eq!(apply_orientation(source.clone(), 3).dimensions(), (w, h));
        assert_eq!(apply_orientation(source.clone(), 4).dimensions(), (w, h));
        for orientation in [5, 6, 7, 8] {
            assert_eq!(
                apply_orientation(source.clone(), orientation).dimensions(),
                (h, w)
            );
        }
        assert_eq!(apply_orientation(source.clone(), 9).dimensions(), (w, h));
        assert_eq!(apply_orientation(source, 0).dimensions(), (w, h));

        // Verify orientation 6/8 rotation direction and 5/7 transpose on corners.
        let mut asymmetric = ImageBuffer::from_pixel(2, 1, Rgba([0u8, 0, 0, 255]));
        asymmetric.put_pixel(1, 0, Rgba([255, 0, 0, 255]));
        let img = DynamicImage::ImageRgba8(asymmetric);
        let rotated = apply_orientation(img.clone(), 6);
        assert_eq!(rotated.get_pixel(0, 0).0, [0, 0, 0, 255]);
        assert_eq!(rotated.get_pixel(0, 1).0, [255, 0, 0, 255]);
        let rotated270 = apply_orientation(img.clone(), 8);
        assert_eq!(rotated270.get_pixel(0, 0).0, [255, 0, 0, 255]);
        let transposed = apply_orientation(img.clone(), 5);
        assert_eq!(transposed.get_pixel(0, 0).0, [0, 0, 0, 255]);
        assert_eq!(transposed.get_pixel(0, 1).0, [255, 0, 0, 255]);
        let transverse = apply_orientation(img, 7);
        assert_eq!(transverse.get_pixel(0, 0).0, [255, 0, 0, 255]);
        assert_eq!(transverse.get_pixel(0, 1).0, [0, 0, 0, 255]);
    }

    #[test]
    fn exif_orientation_is_read_from_jpeg_and_ignored_for_plain_input() {
        assert_eq!(exif_orientation(b"not an image"), 1);
        let mut jpeg = Cursor::new(Vec::new());
        rgba_image(2, 1)
            .write_to(&mut jpeg, ImageFormat::Jpeg)
            .unwrap();
        let jpeg = jpeg.into_inner();
        assert_eq!(exif_orientation(&jpeg), 1);

        let jpeg_with_orientation = |orientation: u16| {
            let field = exif::Field {
                tag: exif::Tag::Orientation,
                ifd_num: exif::In::PRIMARY,
                value: exif::Value::Short(vec![orientation]),
            };
            let mut writer = exif::experimental::Writer::new();
            writer.push_field(&field);
            let mut tiff = Cursor::new(Vec::new());
            writer.write(&mut tiff, false).unwrap();
            let mut payload = b"Exif\0\0".to_vec();
            payload.extend_from_slice(&tiff.into_inner());
            let mut with_exif = Vec::new();
            with_exif.extend_from_slice(&jpeg[..2]);
            with_exif.extend_from_slice(&[0xFF, 0xE1]);
            with_exif.extend_from_slice(&u16::try_from(payload.len() + 2).unwrap().to_be_bytes());
            with_exif.extend_from_slice(&payload);
            with_exif.extend_from_slice(&jpeg[2..]);
            with_exif
        };
        assert_eq!(exif_orientation(&jpeg_with_orientation(6)), 6);
        assert_eq!(exif_orientation(&jpeg_with_orientation(1)), 1);
        assert_eq!(exif_orientation(&jpeg_with_orientation(9)), 1);
    }

    #[test]
    fn mime_detection_recognizes_audio_and_video_signatures() {
        let mut wav = b"RIFF".to_vec();
        wav.extend_from_slice(&[0; 4]);
        wav.extend_from_slice(b"WAVE");
        assert_eq!(detect_non_image_mime(&wav), Some("audio/wav"));
        let mut avi = b"RIFF".to_vec();
        avi.extend_from_slice(&[0; 4]);
        avi.extend_from_slice(b"AVI ");
        assert_eq!(detect_non_image_mime(&avi), Some("video/x-msvideo"));
        assert_eq!(detect_non_image_mime(b"fLaC-rest"), Some("audio/flac"));
        assert_eq!(detect_non_image_mime(b"OggS-rest"), Some("audio/ogg"));
        assert_eq!(detect_non_image_mime(b"ID3rest"), Some("audio/mpeg"));
        assert_eq!(
            detect_non_image_mime(&[0xFF, 0xFB, 0, 0]),
            Some("audio/mpeg")
        );
        let mut mp4 = vec![0, 0, 0, 0];
        mp4.extend_from_slice(b"ftypisom");
        assert_eq!(detect_non_image_mime(&mp4), Some("video/mp4"));
        assert_eq!(
            detect_non_image_mime(&[0x1A, 0x45, 0xDF, 0xA3, 0]),
            Some("video/webm")
        );
        assert_eq!(detect_non_image_mime(b"plain text"), None);
        assert_eq!(detect_non_image_mime(b"RIFF"), None);
        assert_eq!(detect_non_image_mime(b"RIFF\0\0\0\0JUNK"), None);
    }

    #[test]
    fn wav_duration_parser_handles_valid_and_malformed_headers() {
        fn wav(byte_rate: u32, data_size: u32, sample_rate: u32) -> Vec<u8> {
            let mut bytes = b"RIFF".to_vec();
            bytes.extend_from_slice(&(36 + data_size).to_le_bytes());
            bytes.extend_from_slice(b"WAVE");
            bytes.extend_from_slice(b"fmt ");
            bytes.extend_from_slice(&16u32.to_le_bytes());
            bytes.extend_from_slice(&1u16.to_le_bytes());
            bytes.extend_from_slice(&1u16.to_le_bytes());
            bytes.extend_from_slice(&sample_rate.to_le_bytes());
            bytes.extend_from_slice(&byte_rate.to_le_bytes());
            bytes.extend_from_slice(&2u16.to_le_bytes());
            bytes.extend_from_slice(&16u16.to_le_bytes());
            bytes.extend_from_slice(b"data");
            bytes.extend_from_slice(&data_size.to_le_bytes());
            bytes.resize(bytes.len() + data_size as usize, 0);
            bytes
        }
        assert_eq!(wav_duration_ms(&wav(16_000, 16_000, 8_000)), Some(1_000));
        assert_eq!(wav_duration_ms(&wav(0, 10, 8_000)), None);
        assert_eq!(wav_duration_ms(&wav(1, 0, 8_000)), Some(0));
        assert_eq!(wav_duration_ms(&wav(1, 2_200_000, 8_000)), Some(i32::MAX));
        assert_eq!(wav_duration_ms(b"short"), None);
        assert_eq!(wav_duration_ms(b"RIFF0000AVI "), None);
        // fmt chunk shorter than 16 bytes
        let mut short_fmt = wav(16_000, 10, 8_000);
        short_fmt[16..20].copy_from_slice(&8u32.to_le_bytes());
        assert_eq!(wav_duration_ms(&short_fmt), None);
        // truncated data chunk
        let mut truncated = wav(16_000, 100, 8_000);
        truncated.truncate(truncated.len() - 50);
        assert_eq!(wav_duration_ms(&truncated), None);
        // missing fmt chunk
        let mut no_fmt = b"RIFF".to_vec();
        no_fmt.extend_from_slice(&0u32.to_le_bytes());
        no_fmt.extend_from_slice(b"WAVE");
        no_fmt.extend_from_slice(b"data");
        no_fmt.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(wav_duration_ms(&no_fmt), None);
        // odd chunk padding is skipped correctly
        let mut odd = b"RIFF".to_vec();
        odd.extend_from_slice(&0u32.to_le_bytes());
        odd.extend_from_slice(b"WAVE");
        odd.extend_from_slice(b"JUNK");
        odd.extend_from_slice(&1u32.to_le_bytes());
        odd.push(0);
        odd.push(0);
        odd.extend_from_slice(&wav(16_000, 16_000, 8_000)[12..]);
        assert_eq!(wav_duration_ms(&odd), Some(1_000));
    }

    #[test]
    fn error_display_messages_are_actionable() {
        let errors = [
            MediaError::InvalidPayload("bad".into()),
            MediaError::InvalidSha256("x".into()),
            MediaError::FileNotFound("x".into()),
            MediaError::InvalidDiskPath {
                sha256: "x".into(),
                disk_path: "y".into(),
            },
            MediaError::Io("io".into()),
            MediaError::InputTooLarge { size: 2, limit: 1 },
            MediaError::PixelLimitExceeded {
                width: 2,
                height: 2,
                limit: 1,
            },
            MediaError::DimensionLimitExceeded {
                width: 2,
                height: 2,
                limit: 1,
            },
            MediaError::UnsupportedFormat("fmt".into()),
            MediaError::Decode("dec".into()),
            MediaError::Encode("enc".into()),
            MediaError::Task("task".into()),
        ];
        for error in errors {
            assert!(!error.to_string().is_empty());
        }
    }
}
